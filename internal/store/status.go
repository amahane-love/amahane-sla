package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/sla"
)

type StatusComponentExt struct {
	sla.ComponentStatus
	InternalID    string                `json:"-"`
	LatestProbe   *sla.ProbeObservation `json:"-"`
	QuorumSummary string                `json:"quorumSummary,omitempty"`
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
	observers, expectedHealthy, err := loadObserverStatus(ctx, s.db, asOf, selfHubID, expected, peerStaleAfter)
	if err != nil {
		return StatusResponseExt{}, err
	}
	expectedDirectCount := countDirectExpectedObservers(expected)
	mode := "quorum"
	if fallbackSingle(expectedDirectCount, expectedHealthy) {
		mode = "fallback_single"
	}
	from24h := asOf.Add(-24 * time.Hour)
	today := asOf.Truncate(24 * time.Hour)
	firstDay := today.AddDate(0, 0, -max(90, s.policy.StatusWindowDays))
	query := `SELECT component_id, public_id, project, kind, name, domain, country, target_url, node_code, operator_status, capacity_state, wings_hold, configured, updated_at FROM components`
	var args []any
	allProjects := strings.EqualFold(strings.TrimSpace(projectName), "all")
	if allProjects {
		projectName = "all"
		query += ` ORDER BY CASE project WHEN 'main' THEN 0 WHEN 'cloud' THEN 1 ELSE 2 END, project,`
	} else {
		if strings.TrimSpace(projectName) != "" {
			query += ` WHERE project = ?`
			args = append(args, projectName)
		}
		query += ` ORDER BY`
	}
	query += ` CASE kind WHEN 'service' THEN 0 ELSE 1 END, name, component_id`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return StatusResponseExt{}, err
	}
	var inputs, retiredNodes []sla.ComponentInput
	type compMeta struct {
		publicID      string
		quorumSummary string
	}
	metaByID := map[string]compMeta{}
	for rows.Next() {
		var c sla.ComponentInput
		var publicID, targetURL, updatedAt string
		var wingsHoldInt, configuredInt int
		if err := rows.Scan(&c.ID, &publicID, &c.Project, &c.Kind, &c.Name, &c.Domain, &c.Country, &targetURL, &c.NodeCode, &c.NodeState, &c.Capacity, &wingsHoldInt, &configuredInt, &updatedAt); err != nil {
			rows.Close()
			return StatusResponseExt{}, err
		}
		if c.Kind == "service" && c.Domain == "" {
			c.Domain = safePublicDomain(c.ID, targetURL)
		}
		c.Country = normalizeCountry(c.Country)
		if c.NodeState == "closed" || c.NodeState == "inactive" {
			// A retired node is not currently displayed, but can contribute
			// history to a country that still has active members.
			if allProjects && c.Kind == "node" && strings.TrimSuffix(updatedAt, "Z") >= strings.TrimSuffix(formatTime(firstDay), "Z") {
				retiredNodes = append(retiredNodes, c)
			}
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

	loadHistory := func(c *sla.ComponentInput) error {
		if err := s.loadComponentDataLocked(ctx, c, from24h, firstDay, asOf); err != nil {
			return err
		}
		// Keep today's partial day band live even before the periodic rollup runs.
		todayRec := sla.FoldDay(today, asOf, s.policy, c.Epochs, c.Observations, c.Lifecycle)
		if todayRec.ExpectedSec > 0 || todayRec.ObservedSec > 0 || todayRec.MaintenanceSec > 0 {
			replaced := false
			for j := range c.Daily {
				if c.Daily[j].Day.UTC().Truncate(24 * time.Hour).Equal(today) {
					c.Daily[j] = todayRec
					replaced = true
					break
				}
			}
			if !replaced {
				c.Daily = append(c.Daily, todayRec)
			}
		}

		return nil
	}
	for i := range inputs {
		c := &inputs[i]
		meta := metaByID[c.ID]
		if err := loadHistory(c); err != nil {
			return StatusResponseExt{}, err
		}
		latestObs, quorumSummary, err := s.loadLatestQuorumLocked(ctx, c.ID, asOf, expectedDirectCount)
		if err != nil {
			return StatusResponseExt{}, err
		}
		c.Current.Probe = latestObs
		meta.quorumSummary = quorumSummary
		metaByID[c.ID] = meta
	}

	base := sla.BuildResponse(asOf, projectName, inputs, s.policy)
	ext := StatusResponseExt{
		GeneratedAt: base.GeneratedAt,
		Project:     base.Project,
		Quorum: proto.QuorumMeta{
			ObserverCount: len(observers),
			HealthyCount:  expectedHealthy,
			Mode:          mode,
			Observers:     observers,
		},
		Components: make([]StatusComponentExt, 0, len(base.Components)),
	}
	seenServiceIDs := make(map[string]struct{})
	for i, comp := range base.Components {
		internalID := inputs[i].ID
		meta := metaByID[internalID]
		if comp.Status == sla.StatusMaintenance || (comp.Status == sla.StatusUnknown && comp.StatusReason == sla.ReasonTelemetryStale) {
			meta.quorumSummary = ""
		}
		if comp.Kind == "service" {
			if allProjects {
				prefix := comp.Project + ":"
				if meta.publicID != "" && !strings.HasPrefix(meta.publicID, prefix) {
					comp.ID = prefix + meta.publicID
				}
				if _, seen := seenServiceIDs[comp.ID]; seen {
					comp.ID = internalID
				}
				if _, seen := seenServiceIDs[comp.ID]; seen {
					comp.ID = prefix + internalID
				}
				// Public IDs may contain another service's fallback ID as well.
				fallbackID := comp.ID
				for suffix := 2; ; suffix++ {
					if _, seen := seenServiceIDs[comp.ID]; !seen {
						break
					}
					comp.ID = fmt.Sprintf("%s:%d", fallbackID, suffix)
				}
				seenServiceIDs[comp.ID] = struct{}{}
			} else if meta.publicID != "" {
				comp.ID = meta.publicID
			}
		}
		ext.Components = append(ext.Components, StatusComponentExt{
			ComponentStatus: comp,
			InternalID:      internalID,
			LatestProbe:     inputs[i].Current.Probe,
			QuorumSummary:   meta.quorumSummary,
		})
	}
	if allProjects {
		liveCountries := make(map[string]bool)
		for _, c := range inputs {
			if c.Kind == "node" {
				liveCountries[c.Country] = true
			}
		}
		for _, c := range retiredNodes {
			if liveCountries[c.Country] {
				if err := loadHistory(&c); err != nil {
					return StatusResponseExt{}, err
				}
				inputs = append(inputs, c)
			}
		}
		ext.Components = aggregateCountryNodes(asOf, ext.Components, inputs, s.policy)
	}
	return ext, nil
}

func safePublicDomain(componentID, raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		return ""
	}
	domain := strings.ToLower(u.Hostname())
	host := strings.TrimSuffix(domain, ".")
	if _, err := netip.ParseAddr(host); err == nil || !strings.Contains(host, ".") {
		return ""
	}
	for _, suffix := range []string{".localhost", ".local", ".internal", ".lan", ".home", ".arpa", ".localdomain", ".intranet", ".corp"} {
		if strings.HasSuffix(host, suffix) {
			return ""
		}
	}
	if host == "localhost" {
		return ""
	}
	if componentID == "main:auth" || componentID == "auth" {
		switch strings.TrimSuffix(domain, ".") {
		case "amahane.love", "www.amahane.love":
			return "id.amahane.love"
		case "staging.amahane.love", "www.staging.amahane.love":
			return "id.staging.amahane.love"
		default:
			return domain
		}
	}
	isAPI := componentID == "api" || strings.HasSuffix(componentID, ":api")
	if isAPI && (strings.HasPrefix(u.Path, "/api/") || u.Path == "/api") {
		domain += "/api"
	}
	return domain
}

func fallbackSingle(expectedCount, expectedHealthy int) bool {
	return expectedCount > 1 && expectedHealthy < expectedCount
}

type observerQuerier interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// loadObserverStatus works with a DB or the ingest transaction (which sees this report's heartbeat).
func loadObserverStatus(ctx context.Context, q observerQuerier, asOf time.Time, selfHubID string, expected []config.ProbePeer, staleAfter time.Duration) ([]proto.PeerSummary, int, error) {
	if staleAfter <= 0 {
		staleAfter = 3 * time.Minute
	}
	rows, err := q.QueryContext(ctx, `SELECT probe_id, region, role, last_seen_at, last_latency_ms, status FROM observers ORDER BY probe_id`)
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
	expectedHealthy := 0
	for _, exp := range expected {
		if used[exp.ID] || exp.ID == "" || exp.ID == "origin-bridge" {
			continue
		}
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
			expectedHealthy++
		}
		used[exp.ID] = true
		out = append(out, p)
	}
	for id, p := range seen {
		if !used[id] {
			out = append(out, p)
		}
	}
	return out, expectedHealthy, nil
}

func countDirectExpectedObservers(expected []config.ProbePeer) int {
	ids := make(map[string]struct{}, len(expected))
	for _, peer := range expected {
		if peer.ID != "" && peer.ID != "origin-bridge" {
			ids[peer.ID] = struct{}{}
		}
	}
	return len(ids)
}

func (s *Store) loadLatestQuorumLocked(ctx context.Context, componentID string, asOf time.Time, expectedDirectCount int) (*sla.ProbeObservation, string, error) {
	// Keep showing the last eligible verdict while a newer failure awaits its peer vote.
	// The normal telemetry staleness limit still applies to that older verdict.
	// Slots are whole seconds; strip the UTC suffix from variable-precision observation
	// timestamps so .5Z sorts after Z, not before it.
	var obs sla.ProbeObservation
	var slotRaw, obsRaw string
	var reachInt, latencyMs, obsCount, downVotes, upVotes int
	var hasDirectSample bool
	err := s.db.QueryRowContext(ctx, `
SELECT epoch_id, slot_at, observed_at, source, reachable, latency_ms, error_code, observer_count, down_votes, up_votes,
       EXISTS (SELECT 1 FROM raw_probe_samples r
               WHERE r.component_id = q.component_id AND r.slot_at = q.slot_at AND r.source = q.source
                 AND r.probe_id <> 'origin-bridge')
FROM quorum_observations q
WHERE component_id = ? AND slot_at <= ? AND rtrim(observed_at, 'Z') <= ?
  AND (require_down_quorum = 0 OR reachable = 1 OR down_votes >= 2)
ORDER BY rtrim(observed_at, 'Z') DESC, slot_at DESC LIMIT 1`,
		componentID, formatTime(asOf.Truncate(time.Second)), strings.TrimSuffix(formatTime(asOf), "Z")).
		Scan(&obs.EpochID, &slotRaw, &obsRaw, &obs.Source, &reachInt, &latencyMs, &obs.ErrorCode, &obsCount, &downVotes, &upVotes, &hasDirectSample)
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
	denominator := obsCount
	if hasDirectSample && expectedDirectCount > 0 {
		denominator = max(obsCount, expectedDirectCount)
	}
	summary := fmt.Sprintf("%d/%d ok", upVotes, denominator)
	if !obs.Reachable {
		summary = fmt.Sprintf("%d/%d down", downVotes, denominator)
	}
	return &obs, summary, nil
}

func (s *Store) loadComponentDataLocked(ctx context.Context, c *sla.ComponentInput, from, firstDay, asOf time.Time) error {
	lastSlotTime := formatTime(asOf.Truncate(time.Second))
	eRows, err := s.db.QueryContext(ctx, `SELECT epoch_id, started_at, ended_at, interval_sec, phase_sec FROM cadence_epochs WHERE component_id = ? AND started_at <= ? ORDER BY started_at, epoch_id`, c.ID, lastSlotTime)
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

	oRows, err := s.db.QueryContext(ctx, `
SELECT epoch_id, slot_at, observed_at, source, reachable, latency_ms, error_code
FROM quorum_observations
WHERE component_id = ? AND slot_at >= ? AND slot_at <= ?
  AND (require_down_quorum = 0 OR reachable = 1 OR down_votes >= 2)
ORDER BY slot_at`, c.ID, formatTime(from.Add(-time.Hour).Truncate(time.Second)), lastSlotTime)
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
	if err := oRows.Err(); err != nil {
		return err
	}

	lRows, err := s.db.QueryContext(ctx, `SELECT operator_status, started_at, ended_at FROM lifecycle_intervals WHERE component_id = ? AND rtrim(started_at, 'Z') <= ? ORDER BY rtrim(started_at, 'Z'), id`, c.ID, strings.TrimSuffix(formatTime(asOf), "Z"))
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
	return s.RollupDailyWithQuorum(ctx, asOf, nil, 0, daysBack...)
}

// RollupDailyWithQuorum uses the per-slot policy recorded at ingest, not current observer health.
func (s *Store) RollupDailyWithQuorum(ctx context.Context, asOf time.Time, _ []config.ProbePeer, _ time.Duration, daysBack ...int) error {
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
	if err := rows.Err(); err != nil {
		return err
	}

	firstDay := today.AddDate(0, 0, 1-lookback)
	for _, id := range ids {
		c := sla.ComponentInput{ID: id}
		if err := s.loadComponentDataLocked(ctx, &c, firstDay, firstDay, asOf); err != nil {
			return err
		}
		for offset := lookback - 1; offset >= 0; offset-- {
			day := today.AddDate(0, 0, -offset)
			var rawPruned int
			err := s.db.QueryRowContext(ctx, `SELECT raw_pruned FROM sla_daily_v2 WHERE component_id = ? AND day = ?`, id, day.Format(time.DateOnly)).Scan(&rawPruned)
			if err == nil && rawPruned == 1 {
				continue
			}
			// Slice the already filtered observations, including overlap from the preceding hour.
			start := sort.Search(len(c.Observations), func(i int) bool {
				return !c.Observations[i].SlotAt.Before(day.Add(-time.Hour))
			})
			end := sort.Search(len(c.Observations), func(i int) bool {
				return !c.Observations[i].SlotAt.Before(day.Add(24 * time.Hour))
			})
			rec := sla.FoldDay(day, asOf, s.policy, c.Epochs, c.Observations[start:end], c.Lifecycle)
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
	// Validate target shape without resolving DNS; the runner checks destinations before connecting.
	latestAllowed := now.Add(maxIngestClockSkew)
	targets := make(map[int]BridgeNode)
	for i, rec := range records {
		if rec.Kind != "target" || rec.CreatedAt.IsZero() || rec.CreatedAt.After(latestAllowed) {
			continue
		}
		var n BridgeNode
		if err := json.Unmarshal([]byte(rec.PayloadJSON), &n); err != nil || n.ComponentID == "" {
			continue
		}
		if n.Project == "" {
			n.Project = "cloud"
		}
		s.setBridgeProbeDefaults(&n)
		switch n.ProbeType {
		case "bridge":
		case "http":
			if !s.validBridgeHealthURL(n.ProbeURL) {
				continue
			}
		default:
			continue
		}
		targets[i] = n
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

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
	for i, rec := range records {
		switch rec.Kind {
		case "target":
			n, valid := targets[i]
			if !valid {
				continue
			}
			effectiveAt, err := isNewerBridgeTargetTx(ctx, tx, peerID, rec.Seq, n, rec.CreatedAt)
			if err != nil {
				return 0, err
			}
			if effectiveAt.IsZero() {
				continue
			}
			written, err := upsertBridgeNodeTx(ctx, tx, n, effectiveAt, bridgeTargetVersion{peerID: peerID, peerSeq: rec.Seq})
			if err != nil {
				return 0, err
			}
			if written {
				applied++
			}
		case "sample":
			if rec.CreatedAt.After(latestAllowed) {
				continue
			}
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
			written, err := s.recordObserverSampleTx(ctx, tx, body.ProbeID, body.Region, body.Sample, now, false)
			if err != nil {
				return 0, err
			}
			if written {
				applied++
			}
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

// isNewerBridgeTargetTx returns the effective version time, or zero if the record is not applicable.
func isNewerBridgeTargetTx(ctx context.Context, tx *sql.Tx, peerID string, seq int64, n BridgeNode, createdAt time.Time) (time.Time, error) {
	var updatedRaw, localRaw, origin, currentPeerID string
	var currentPeerSeq int64
	err := tx.QueryRowContext(ctx, `SELECT updated_at, bridge_local_at, source_origin, bridge_peer_id, bridge_peer_seq FROM components WHERE component_id = ?`, n.ComponentID).
		Scan(&updatedRaw, &localRaw, &origin, &currentPeerID, &currentPeerSeq)
	if errors.Is(err, sql.ErrNoRows) {
		return createdAt, nil
	}
	if err != nil || origin != "bridge" {
		return time.Time{}, err
	}
	if seq > 0 && currentPeerID == peerID {
		if seq <= currentPeerSeq {
			return time.Time{}, nil
		}
		return createdAt, nil
	}
	if localRaw == "" {
		localRaw = updatedRaw
	}
	refTime, err := parseTime(localRaw)
	if err != nil {
		return time.Time{}, err
	}
	if createdAt.After(refTime) {
		return createdAt, nil
	}
	if n.OperatorStatus == "closed" && !createdAt.Before(refTime.Add(-maxIngestClockSkew)) {
		// Favor closures within clock skew. The adjusted time is stored locally, not sent to peers.
		return refTime, nil
	}
	return time.Time{}, nil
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
		// Country rows are a public projection, not alert/incident subjects.
		if resp.Project == "all" && comp.Kind == "node" && comp.InternalID == "" && comp.NodeCode == "" {
			continue
		}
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
		var prevStatus, lastAlertStatus, lastSlotRaw string
		var failStreak, passStreak int
		var lastAlertRaw sql.NullString
		err := s.db.QueryRowContext(ctx, `SELECT current_status, fail_streak, pass_streak, last_alert_status, last_alert_at, last_slot_at FROM component_quorum_state WHERE component_id = ?`, compID).
			Scan(&prevStatus, &failStreak, &passStreak, &lastAlertStatus, &lastAlertRaw, &lastSlotRaw)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}

		isBad := comp.Status == sla.StatusDown || comp.Status == sla.StatusDegraded
		prevBad := prevStatus == sla.StatusDown || prevStatus == sla.StatusDegraded
		lastSlot, _ := parseTime(lastSlotRaw)
		operatorBroken := comp.NodeState == "broken"
		if comp.Status == sla.StatusMaintenance {
			if prevStatus != sla.StatusMaintenance {
				if _, err := s.db.ExecContext(ctx, `UPDATE incidents SET resolved_at = ? WHERE component_id = ? AND resolved_at IS NULL`, formatTime(now), compID); err != nil {
					return nil, err
				}
			}
			// Do not send a phantom recovery or suppress a new incident after maintenance.
			lastAlertStatus, lastAlertRaw, lastSlotRaw = "", sql.NullString{}, ""
		}
		if operatorBroken || comp.CheckedAt == nil || comp.LatestProbe == nil || comp.Status == sla.StatusMaintenance {
			// Operator overrides or stale telemetry are not additional probe slots.
			failStreak, passStreak = 0, 0
		} else {
			slot := comp.LatestProbe.SlotAt
			if slot.Before(lastSlot) {
				continue
			}
			if lastSlot.IsZero() || isBad != prevBad {
				failStreak, passStreak = 0, 0
			}
			if slot.After(lastSlot) || isBad != prevBad {
				// A late vote may change the outcome of this slot, but repeated reads cannot count it twice.
				if isBad {
					failStreak++
				} else {
					passStreak++
				}
				lastSlotRaw = formatTime(slot)
			}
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
		if isBad && (failStreak >= reqFails || operatorBroken) && lastAlertStatus != comp.Status && now.Sub(lastAlertAt) >= cooldown {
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
INSERT INTO component_quorum_state (component_id, current_status, fail_streak, pass_streak, last_alert_status, last_alert_at, last_slot_at, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(component_id) DO UPDATE SET
	current_status = excluded.current_status,
	fail_streak = excluded.fail_streak,
	pass_streak = excluded.pass_streak,
	last_alert_status = excluded.last_alert_status,
	last_alert_at = excluded.last_alert_at,
	last_slot_at = excluded.last_slot_at,
	updated_at = excluded.updated_at`,
			compID, comp.Status, failStreak, passStreak, newLastAlertStatus, newLastAlertAt, lastSlotRaw, formatTime(now)); err != nil {
			return nil, err
		}
	}
	return alerts, nil
}

func aggregateCountryNodes(asOf time.Time, components []StatusComponentExt, inputs []sla.ComponentInput, policy sla.Policy) []StatusComponentExt {
	historyByCountry := make(map[string][]sla.ComponentInput)
	for _, in := range inputs {
		if in.Kind == "node" {
			historyByCountry[in.Country] = append(historyByCountry[in.Country], in)
		}
	}
	groups := map[string][]StatusComponentExt{}
	for _, c := range components {
		if c.Kind == "node" {
			groups[c.Country] = append(groups[c.Country], c)
		}
	}
	seen := map[string]bool{}
	out := make([]StatusComponentExt, 0, len(components))
	for _, c := range components {
		if c.Kind != "node" {
			out = append(out, c)
			continue
		}
		country := c.Country
		if seen[country] {
			continue
		}
		seen[country] = true
		members := groups[country]
		agg := StatusComponentExt{ComponentStatus: sla.ComponentStatus{Kind: "node", Project: members[0].Project, Country: country, Name: country}}
		if country == "" {
			agg.Name = "Other"
		}
		active := make([]StatusComponentExt, 0, len(members))
		for _, n := range members {
			if n.Status != sla.StatusMaintenance {
				active = append(active, n)
			}
		}
		checked := members
		if len(active) > 0 {
			checked = active
		}
		for _, n := range checked {
			if n.CheckedAt != nil && (agg.CheckedAt == nil || n.CheckedAt.After(*agg.CheckedAt)) {
				t := *n.CheckedAt
				agg.CheckedAt = &t
			}
		}
		if len(active) == 0 {
			agg.Status = sla.StatusMaintenance
			agg.StatusReason = sla.ReasonMaintenance
		} else {
			down, degraded, unknown := 0, 0, 0
			for _, n := range active {
				switch n.Status {
				case sla.StatusDown:
					down++
				case sla.StatusDegraded:
					degraded++
				case sla.StatusUnknown:
					unknown++
				}
			}
			switch {
			case down == len(active):
				agg.Status = sla.StatusDown
			case down > 0 || degraded > 0:
				agg.Status = sla.StatusDegraded
			case unknown > 0:
				agg.Status = sla.StatusUnknown
			default:
				agg.Status = sla.StatusOK
			}
		}
		agg.Uptime, agg.Coverage, agg.Days = sla.ComputeGroupHistory(asOf, policy, historyByCountry[country])
		out = append(out, agg)
	}
	return out
}
