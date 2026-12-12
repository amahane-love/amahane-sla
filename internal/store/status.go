package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/sla"
)

type StatusComponentExt struct {
	sla.ComponentStatus
	InternalID    string `json:"-"`
	QuorumSummary string `json:"quorumSummary,omitempty"`
}

type StatusResponseExt struct {
	GeneratedAt time.Time            `json:"generatedAt"`
	Project     string               `json:"project"`
	Quorum      proto.QuorumMeta     `json:"quorum"`
	Components  []StatusComponentExt `json:"components"`
}

func (s *Store) BuildStatusResponse(ctx context.Context, asOf time.Time, projectName, selfHubID string, expected []config.ProbePeer, peerStaleAfter time.Duration) (StatusResponseExt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	asOf = asOf.UTC()
	query := `SELECT component_id, public_id, kind, name, node_code, operator_status, capacity_state, wings_hold, configured FROM components`
	var args []any
	if strings.TrimSpace(projectName) != "" {
		query += ` WHERE project = ?`
		args = append(args, projectName)
	}
	query += ` ORDER BY CASE kind WHEN 'service' THEN 0 ELSE 1 END, name, component_id`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return StatusResponseExt{}, err
	}
	var inputs []sla.ComponentInput
	type compMeta struct {
		publicID      string
		quorumSummary string
	}
	metaByID := map[string]compMeta{}
	for rows.Next() {
		var c sla.ComponentInput
		var publicID string
		var wingsHoldInt, configuredInt int
		if err := rows.Scan(&c.ID, &publicID, &c.Kind, &c.Name, &c.NodeCode, &c.NodeState, &c.Capacity, &wingsHoldInt, &configuredInt); err != nil {
			rows.Close()
			return StatusResponseExt{}, err
		}
		if c.NodeState == "closed" || c.NodeState == "inactive" {
			continue
		}
		c.Current.OperatorStatus = c.NodeState
		c.Current.WingsHold = wingsHoldInt == 1
		c.Current.Configured = configuredInt == 1
		inputs = append(inputs, c)
		metaByID[c.ID] = compMeta{publicID: publicID}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return StatusResponseExt{}, err
	}

	from24h := asOf.Add(-24 * time.Hour)
	today := asOf.Truncate(24 * time.Hour)
	firstDay := today.AddDate(0, 0, -max(90, s.policy.StatusWindowDays))

	for i := range inputs {
		c := &inputs[i]
		if err := s.loadComponentDataLocked(ctx, c, from24h, firstDay, asOf); err != nil {
			return StatusResponseExt{}, err
		}
		// Keep today's partial day band live even before the periodic rollup runs.
		todayRec := sla.FoldDay(today, asOf, s.policy, c.Epochs, c.Observations, c.Lifecycle)
		if todayRec.ExpectedSec > 0 || todayRec.ObservedSec > 0 || todayRec.MaintenanceSec > 0 {
			replaced := false
			for j := range c.Daily {
				if c.Daily[j].Day.UTC().Truncate(24*time.Hour).Equal(today) {
					c.Daily[j] = todayRec
					replaced = true
					break
				}
			}
			if !replaced {
				c.Daily = append(c.Daily, todayRec)
			}
		}

		latestObs, quorumSummary, err := s.loadLatestQuorumLocked(ctx, c.ID, asOf)
		if err != nil {
			return StatusResponseExt{}, err
		}
		c.Current.Probe = latestObs
		meta := metaByID[c.ID]
		meta.quorumSummary = quorumSummary
		metaByID[c.ID] = meta
	}

	observers, healthyCount, err := s.loadObserverStatusLocked(ctx, asOf, selfHubID, expected, peerStaleAfter)
	if err != nil {
		return StatusResponseExt{}, err
	}
	mode := "quorum"
	if healthyCount < len(expected) && len(expected) > 1 {
		mode = "fallback_single"
	}

	base := sla.BuildResponse(asOf, projectName, inputs, s.policy)
	ext := StatusResponseExt{
		GeneratedAt: base.GeneratedAt,
		Project:     base.Project,
		Quorum: proto.QuorumMeta{
			ObserverCount: len(observers),
			HealthyCount:  healthyCount,
			Mode:          mode,
			Observers:     observers,
		},
		Components: make([]StatusComponentExt, 0, len(base.Components)),
	}
	for i, comp := range base.Components {
		internalID := inputs[i].ID
		meta := metaByID[internalID]
		if comp.Kind == "service" && meta.publicID != "" {
			comp.ID = meta.publicID
		}
		ext.Components = append(ext.Components, StatusComponentExt{
			ComponentStatus: comp,
			InternalID:      internalID,
			QuorumSummary:   meta.quorumSummary,
		})
	}
	return ext, nil
}

func (s *Store) loadObserverStatusLocked(ctx context.Context, asOf time.Time, selfHubID string, expected []config.ProbePeer, staleAfter time.Duration) ([]proto.PeerSummary, int, error) {
	if staleAfter <= 0 {
		staleAfter = 3 * time.Minute
	}
	rows, err := s.db.QueryContext(ctx, `SELECT probe_id, region, role, last_seen_at, last_latency_ms, status FROM observers ORDER BY probe_id`)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	seen := make(map[string]proto.PeerSummary)
	for rows.Next() {
		var p proto.PeerSummary
		var lastRaw string
		if err := rows.Scan(&p.ProbeID, &p.Region, &p.Role, &lastRaw, &p.LatencyMs, &p.Status); err != nil {
			return nil, 0, err
		}
		if p.ProbeID == "origin-bridge" {
			continue
		}
		t, err := parseTime(lastRaw)
		if err == nil {
			p.LastSeenAt = &t
			if asOf.Sub(t) > staleAfter {
				p.Status = "down"
			}
		}
		p.Self = p.ProbeID == selfHubID
		seen[p.ProbeID] = p
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}

	var out []proto.PeerSummary
	used := map[string]bool{}
	healthy := 0
	for _, exp := range expected {
		p, ok := seen[exp.ID]
		if !ok {
			p = proto.PeerSummary{
				ProbeID: exp.ID,
				Region:  exp.Region,
				Role:    exp.Role,
				Status:  "down",
				Self:    exp.ID == selfHubID,
			}
		} else {
			if p.Region == "" {
				p.Region = exp.Region
			}
			if p.Role == "" {
				p.Role = exp.Role
			}
		}
		if p.Status == "ok" {
			healthy++
		}
		used[exp.ID] = true
		out = append(out, p)
	}
	for id, p := range seen {
		if !used[id] {
			if p.Status == "ok" {
				healthy++
			}
			out = append(out, p)
		}
	}
	return out, healthy, nil
}

func (s *Store) loadLatestQuorumLocked(ctx context.Context, componentID string, asOf time.Time) (*sla.ProbeObservation, string, error) {
	var obs sla.ProbeObservation
	var slotRaw, obsRaw string
	var reachInt, latencyMs, obsCount, downVotes, upVotes int
	err := s.db.QueryRowContext(ctx, `
SELECT epoch_id, slot_at, observed_at, source, reachable, latency_ms, error_code, observer_count, down_votes, up_votes
FROM quorum_observations
WHERE component_id = ? AND slot_at <= ? AND observed_at <= ?
ORDER BY slot_at DESC, observed_at DESC LIMIT 1`,
		componentID, formatTime(asOf), formatTime(asOf)).
		Scan(&obs.EpochID, &slotRaw, &obsRaw, &obs.Source, &reachInt, &latencyMs, &obs.ErrorCode, &obsCount, &downVotes, &upVotes)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	obs.ComponentID = componentID
	obs.SlotAt, _ = parseTime(slotRaw)
	obs.ObservedAt, _ = parseTime(obsRaw)
	obs.Reachable = reachInt == 1
	obs.Latency = time.Duration(latencyMs) * time.Millisecond
	summary := fmt.Sprintf("%d/%d ok", upVotes, obsCount)
	if !obs.Reachable {
		summary = fmt.Sprintf("%d/%d down", downVotes, obsCount)
	}
	return &obs, summary, nil
}

func (s *Store) loadComponentDataLocked(ctx context.Context, c *sla.ComponentInput, from24h, firstDay, asOf time.Time) error {
	eRows, err := s.db.QueryContext(ctx, `SELECT epoch_id, started_at, ended_at, interval_sec, phase_sec FROM cadence_epochs WHERE component_id = ? AND started_at <= ? ORDER BY started_at, epoch_id`, c.ID, formatTime(asOf))
	if err != nil {
		return err
	}
	for eRows.Next() {
		var e sla.CadenceEpoch
		var startRaw string
		var endRaw sql.NullString
		var intSec, phaseSec int
		if err := eRows.Scan(&e.EpochID, &startRaw, &endRaw, &intSec, &phaseSec); err != nil {
			eRows.Close()
			return err
		}
		e.ComponentID = c.ID
		e.StartedAt, _ = parseTime(startRaw)
		if endRaw.Valid {
			t, _ := parseTime(endRaw.String)
			e.EndedAt = &t
		}
		e.Interval = time.Duration(intSec) * time.Second
		e.PhaseOffset = time.Duration(phaseSec) * time.Second
		c.Epochs = append(c.Epochs, e)
	}
	eRows.Close()

	oRows, err := s.db.QueryContext(ctx, `SELECT epoch_id, slot_at, observed_at, source, reachable, latency_ms, error_code FROM quorum_observations WHERE component_id = ? AND slot_at >= ? AND slot_at <= ? ORDER BY slot_at`, c.ID, formatTime(from24h.Add(-time.Hour)), formatTime(asOf))
	if err != nil {
		return err
	}
	for oRows.Next() {
		var o sla.ProbeObservation
		var slotRaw, obsRaw string
		var reachInt, latMs int
		if err := oRows.Scan(&o.EpochID, &slotRaw, &obsRaw, &o.Source, &reachInt, &latMs, &o.ErrorCode); err != nil {
			oRows.Close()
			return err
		}
		o.ComponentID = c.ID
		o.SlotAt, _ = parseTime(slotRaw)
		o.ObservedAt, _ = parseTime(obsRaw)
		o.Reachable = reachInt == 1
		o.Latency = time.Duration(latMs) * time.Millisecond
		c.Observations = append(c.Observations, o)
	}
	oRows.Close()

	lRows, err := s.db.QueryContext(ctx, `SELECT operator_status, started_at, ended_at FROM lifecycle_intervals WHERE component_id = ? AND started_at <= ? ORDER BY started_at, id`, c.ID, formatTime(asOf))
	if err != nil {
		return err
	}
	for lRows.Next() {
		var l sla.LifecycleInterval
		var startRaw string
		var endRaw sql.NullString
		if err := lRows.Scan(&l.OperatorStatus, &startRaw, &endRaw); err != nil {
			lRows.Close()
			return err
		}
		l.ComponentID = c.ID
		l.StartedAt, _ = parseTime(startRaw)
		if endRaw.Valid {
			t, _ := parseTime(endRaw.String)
			l.EndedAt = &t
		}
		c.Lifecycle = append(c.Lifecycle, l)
	}
	lRows.Close()

	dRows, err := s.db.QueryContext(ctx, `SELECT day, ok_sec, degraded_sec, down_sec, maintenance_sec, unknown_sec, expected_sec, observed_sec, sample_count, provenance FROM sla_daily_v2 WHERE component_id = ? AND day >= ? ORDER BY day`, c.ID, firstDay.UTC().Format(time.DateOnly))
	if err != nil {
		return err
	}
	for dRows.Next() {
		var d sla.DailyRecord
		var dayStr string
		if err := dRows.Scan(&dayStr, &d.OKSec, &d.DegradedSec, &d.DownSec, &d.MaintenanceSec, &d.UnknownSec, &d.ExpectedSec, &d.ObservedSec, &d.SampleCount, &d.Provenance); err != nil {
			dRows.Close()
			return err
		}
		d.ComponentID = c.ID
		d.Day, _ = time.Parse(time.DateOnly, dayStr)
		c.Daily = append(c.Daily, d)
	}
	dRows.Close()
	return nil
}

func (s *Store) RollupDaily(ctx context.Context, asOf time.Time, daysBack ...int) error {
	lookback := 3
	if len(daysBack) > 0 && daysBack[0] > 0 {
		lookback = daysBack[0]
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	asOf = asOf.UTC()
	today := asOf.Truncate(24 * time.Hour)
	rows, err := s.db.QueryContext(ctx, `SELECT component_id FROM components`)
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	rows.Close()

	for _, id := range ids {
		c := sla.ComponentInput{ID: id}
		if err := s.loadComponentDataLocked(ctx, &c, today.AddDate(0, 0, -lookback), today.AddDate(0, 0, -lookback), asOf); err != nil {
			return err
		}
		for offset := lookback - 1; offset >= 0; offset-- {
			day := today.AddDate(0, 0, -offset)
			var rawPruned int
			err := s.db.QueryRowContext(ctx, `SELECT raw_pruned FROM sla_daily_v2 WHERE component_id = ? AND day = ?`, id, day.Format(time.DateOnly)).Scan(&rawPruned)
			if err == nil && rawPruned == 1 {
				continue
			}
			var dayObs []sla.ProbeObservation
			oRows, err := s.db.QueryContext(ctx, `SELECT epoch_id, slot_at, observed_at, source, reachable, latency_ms, error_code FROM quorum_observations WHERE component_id = ? AND slot_at >= ? AND slot_at < ?`,
				id, formatTime(day.Add(-time.Hour)), formatTime(day.Add(24*time.Hour)))
			if err != nil {
				return err
			}
			for oRows.Next() {
				var o sla.ProbeObservation
				var slotRaw, obsRaw string
				var reachInt, latMs int
				if err := oRows.Scan(&o.EpochID, &slotRaw, &obsRaw, &o.Source, &reachInt, &latMs, &o.ErrorCode); err != nil {
					oRows.Close()
					return err
				}
				o.ComponentID = id
				o.SlotAt, _ = parseTime(slotRaw)
				o.ObservedAt, _ = parseTime(obsRaw)
				o.Reachable = reachInt == 1
				o.Latency = time.Duration(latMs) * time.Millisecond
				dayObs = append(dayObs, o)
			}
			oRows.Close()

			rec := sla.FoldDay(day, asOf, s.policy, c.Epochs, dayObs, c.Lifecycle)
			if rec.ExpectedSec == 0 && rec.ObservedSec == 0 && rec.MaintenanceSec == 0 {
				continue
			}
			if _, err := s.db.ExecContext(ctx, `
INSERT INTO sla_daily_v2 (component_id, day, ok_sec, degraded_sec, down_sec, maintenance_sec, unknown_sec, expected_sec, observed_sec, sample_count, provenance, raw_pruned, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'v2', 0, ?)
ON CONFLICT(component_id, day) DO UPDATE SET
	ok_sec = excluded.ok_sec,
	degraded_sec = excluded.degraded_sec,
	down_sec = excluded.down_sec,
	maintenance_sec = excluded.maintenance_sec,
	unknown_sec = excluded.unknown_sec,
	expected_sec = excluded.expected_sec,
	observed_sec = excluded.observed_sec,
	sample_count = excluded.sample_count,
	updated_at = excluded.updated_at
WHERE raw_pruned = 0`,
				id, day.Format(time.DateOnly), rec.OKSec, rec.DegradedSec, rec.DownSec, rec.MaintenanceSec, rec.UnknownSec, rec.ExpectedSec, rec.ObservedSec, rec.SampleCount, formatTime(asOf)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) PruneOldObservations(ctx context.Context, asOf time.Time, retention time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cutoff := asOf.UTC().Add(-retention)
	cutoffDay := cutoff.Truncate(24 * time.Hour).Format(time.DateOnly)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `UPDATE sla_daily_v2 SET raw_pruned = 1 WHERE day < ?`, cutoffDay); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM raw_probe_samples WHERE slot_at < ?`, formatTime(cutoff)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM quorum_observations WHERE slot_at < ?`, formatTime(cutoff)); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM sync_outbox WHERE created_at < ?`, formatTime(asOf.UTC().Add(-14*24*time.Hour))); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ListOutboxAfter(ctx context.Context, afterSeq int64, limit int) ([]proto.SyncRecord, int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, `SELECT seq, event_id, kind, component_id, probe_id, payload_json, created_at FROM sync_outbox WHERE seq > ? ORDER BY seq ASC LIMIT ?`, afterSeq, limit)
	if err != nil {
		return nil, afterSeq, err
	}
	defer rows.Close()

	var out []proto.SyncRecord
	next := afterSeq
	for rows.Next() {
		var r proto.SyncRecord
		var createdRaw string
		if err := rows.Scan(&r.Seq, &r.EventID, &r.Kind, &r.ComponentID, &r.ProbeID, &r.PayloadJSON, &createdRaw); err != nil {
			return nil, afterSeq, err
		}
		r.CreatedAt, _ = parseTime(createdRaw)
		if r.Seq > next {
			next = r.Seq
		}
		out = append(out, r)
	}
	return out, next, rows.Err()
}

func (s *Store) PeerCursor(ctx context.Context, peerID string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var seq int64
	err := s.db.QueryRowContext(ctx, `SELECT last_seq FROM peer_cursors WHERE peer_id = ?`, peerID).Scan(&seq)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return seq, err
}

func (s *Store) ApplyPeerSync(ctx context.Context, peerID, peerRegion string, nextCursor int64, records []proto.SyncRecord, now time.Time) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
INSERT INTO observers (probe_id, region, role, last_seen_at, last_latency_ms, status)
VALUES (?, ?, 'hub', ?, 0, 'ok')
ON CONFLICT(probe_id) DO UPDATE SET region = excluded.region, last_seen_at = excluded.last_seen_at, status = 'ok'`,
		peerID, peerRegion, formatTime(now)); err != nil {
		return 0, err
	}

	applied := 0
	for _, rec := range records {
		switch rec.Kind {
		case "target":
			var n BridgeNode
			if err := json.Unmarshal([]byte(rec.PayloadJSON), &n); err != nil || n.ComponentID == "" {
				continue
			}
			if n.Project == "" {
				n.Project = "cloud"
			}
			if err := upsertComponentTx(ctx, tx, n.ComponentID, "", n.Project, "node", n.Name, n.NodeCode, n.OperatorStatus, n.CapacityState, n.WingsHold, n.Configured, "bridge", "", "", int(s.policy.NodeInterval/time.Second), 0, "bridge", now); err != nil {
				return 0, err
			}
			applied++
		case "sample":
			var body struct {
				ProbeID string       `json:"probeId"`
				Region  string       `json:"region"`
				Sample  proto.Sample `json:"sample"`
			}
			if err := json.Unmarshal([]byte(rec.PayloadJSON), &body); err != nil {
				continue
			}
			if body.ProbeID == "" {
				body.ProbeID = rec.ProbeID
			}
			if err := s.recordObserverSampleTx(ctx, tx, body.ProbeID, body.Region, body.Sample, now, false); err != nil {
				return 0, err
			}
			applied++
		}
	}

	if _, err := tx.ExecContext(ctx, `
INSERT INTO peer_cursors (peer_id, last_seq, updated_at) VALUES (?, ?, ?)
ON CONFLICT(peer_id) DO UPDATE SET last_seq = MAX(peer_cursors.last_seq, excluded.last_seq), updated_at = excluded.updated_at`,
		peerID, nextCursor, formatTime(now)); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return applied, nil
}

type StateTransition struct {
	ComponentID string
	Name        string
	PrevStatus  string
	NewStatus   string
	Reason      string
}

// ReconcileTransitions applies hysteresis on live component status changes and returns alert-worthy transitions.
func (s *Store) ReconcileTransitions(ctx context.Context, resp StatusResponseExt, now time.Time, cooldown time.Duration) ([]StateTransition, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now = now.UTC()
	var alerts []StateTransition

	for i, comp := range resp.Components {
		compID := comp.InternalID
		if compID == "" {
			compID = comp.ID
		}
		if compID == "" && comp.NodeCode != "" {
			compID = "node:" + comp.NodeCode
		}
		if compID == "" {
			compID = fmt.Sprintf("comp:%d:%s", i, strings.ToLower(comp.Name))
		}
		var prevStatus, lastAlertStatus string
		var failStreak, passStreak int
		var lastAlertRaw sql.NullString
		err := s.db.QueryRowContext(ctx, `SELECT current_status, fail_streak, pass_streak, last_alert_status, last_alert_at FROM component_quorum_state WHERE component_id = ?`, compID).
			Scan(&prevStatus, &failStreak, &passStreak, &lastAlertStatus, &lastAlertRaw)
		if errors.Is(err, sql.ErrNoRows) {
			prevStatus = comp.Status
		} else if err != nil {
			return nil, err
		}

		isBad := comp.Status == sla.StatusDown || comp.Status == sla.StatusDegraded
		if isBad {
			failStreak++
			passStreak = 0
		} else {
			passStreak++
			failStreak = 0
		}

		reqFails := 1
		if resp.Quorum.Mode == "fallback_single" {
			reqFails = 2
		}

		var lastAlertAt time.Time
		if lastAlertRaw.Valid {
			lastAlertAt, _ = parseTime(lastAlertRaw.String)
		}

		shouldAlert := false
		if isBad && failStreak >= reqFails && lastAlertStatus != comp.Status && now.Sub(lastAlertAt) >= cooldown {
			shouldAlert = true
		} else if comp.Status == sla.StatusOK && (lastAlertStatus == sla.StatusDown || lastAlertStatus == sla.StatusDegraded) && passStreak >= 1 {
			shouldAlert = true
		}

		newLastAlertStatus := lastAlertStatus
		newLastAlertAt := lastAlertRaw
		if shouldAlert {
			alerts = append(alerts, StateTransition{
				ComponentID: compID,
				Name:        comp.Name,
				PrevStatus:  lastAlertStatus,
				NewStatus:   comp.Status,
				Reason:      comp.StatusReason,
			})
			newLastAlertStatus = comp.Status
			newLastAlertAt = sql.NullString{String: formatTime(now), Valid: true}

			if isBad {
				_, _ = s.db.ExecContext(ctx, `INSERT INTO incidents (component_id, started_at, peak_status, reason, observers_summary) VALUES (?, ?, ?, ?, ?)`,
					compID, formatTime(now), comp.Status, comp.StatusReason, comp.QuorumSummary)
			} else {
				_, _ = s.db.ExecContext(ctx, `UPDATE incidents SET resolved_at = ? WHERE component_id = ? AND resolved_at IS NULL`, formatTime(now), compID)
			}
		}

		if _, err := s.db.ExecContext(ctx, `
INSERT INTO component_quorum_state (component_id, current_status, fail_streak, pass_streak, last_alert_status, last_alert_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(component_id) DO UPDATE SET
	current_status = excluded.current_status,
	fail_streak = excluded.fail_streak,
	pass_streak = excluded.pass_streak,
	last_alert_status = excluded.last_alert_status,
	last_alert_at = excluded.last_alert_at,
	updated_at = excluded.updated_at`,
			compID, comp.Status, failStreak, passStreak, newLastAlertStatus, newLastAlertAt, formatTime(now)); err != nil {
			return nil, err
		}
	}
	return alerts, nil
}
