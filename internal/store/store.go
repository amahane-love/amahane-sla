package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/sla"
	_ "modernc.org/sqlite"
)

const schemaSQL = `
CREATE TABLE IF NOT EXISTS components (
	component_id TEXT PRIMARY KEY,
	public_id TEXT NOT NULL DEFAULT '',
	project TEXT NOT NULL DEFAULT 'cloud',
	kind TEXT NOT NULL CHECK (kind IN ('service', 'node')),
	name TEXT NOT NULL,
	node_code TEXT NOT NULL DEFAULT '',
	operator_status TEXT NOT NULL DEFAULT 'active',
	capacity_state TEXT NOT NULL DEFAULT '',
	wings_hold INTEGER NOT NULL DEFAULT 0,
	configured INTEGER NOT NULL DEFAULT 1,
	probe_type TEXT NOT NULL DEFAULT 'http',
	target_url TEXT NOT NULL DEFAULT '',
	address TEXT NOT NULL DEFAULT '',
	interval_sec INTEGER NOT NULL DEFAULT 60,
	phase_sec INTEGER NOT NULL DEFAULT 0,
	source_origin TEXT NOT NULL DEFAULT 'config',
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS observers (
	probe_id TEXT PRIMARY KEY,
	region TEXT NOT NULL,
	role TEXT NOT NULL DEFAULT 'probe',
	last_seen_at TEXT NOT NULL,
	last_latency_ms INTEGER NOT NULL DEFAULT 0,
	status TEXT NOT NULL DEFAULT 'ok'
);

CREATE TABLE IF NOT EXISTS raw_probe_samples (
	probe_id TEXT NOT NULL,
	component_id TEXT NOT NULL,
	slot_at TEXT NOT NULL,
	observed_at TEXT NOT NULL,
	source TEXT NOT NULL,
	interval_sec INTEGER NOT NULL,
	phase_sec INTEGER NOT NULL,
	reachable INTEGER NOT NULL,
	latency_ms INTEGER NOT NULL,
	http_status INTEGER NOT NULL DEFAULT 0,
	error_code TEXT NOT NULL DEFAULT '',
	tls_valid INTEGER,
	tls_days_left INTEGER,
	created_at TEXT NOT NULL,
	PRIMARY KEY (probe_id, component_id, slot_at)
);
CREATE INDEX IF NOT EXISTS raw_probe_samples_comp_slot_idx ON raw_probe_samples (component_id, slot_at DESC);

CREATE TABLE IF NOT EXISTS cadence_epochs (
	epoch_id INTEGER PRIMARY KEY AUTOINCREMENT,
	component_id TEXT NOT NULL,
	started_at TEXT NOT NULL,
	ended_at TEXT,
	interval_sec INTEGER NOT NULL,
	phase_sec INTEGER NOT NULL,
	source TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS cadence_epochs_comp_idx ON cadence_epochs (component_id, started_at DESC);

CREATE TABLE IF NOT EXISTS quorum_observations (
	component_id TEXT NOT NULL,
	epoch_id INTEGER NOT NULL,
	slot_at TEXT NOT NULL,
	observed_at TEXT NOT NULL,
	source TEXT NOT NULL,
	reachable INTEGER NOT NULL,
	latency_ms INTEGER NOT NULL,
	error_code TEXT NOT NULL DEFAULT '',
	observer_count INTEGER NOT NULL DEFAULT 1,
	down_votes INTEGER NOT NULL DEFAULT 0,
	up_votes INTEGER NOT NULL DEFAULT 0,
	updated_at TEXT NOT NULL,
	PRIMARY KEY (component_id, epoch_id, slot_at)
);
CREATE INDEX IF NOT EXISTS quorum_observations_comp_slot_idx ON quorum_observations (component_id, slot_at DESC);

CREATE TABLE IF NOT EXISTS sla_daily_v2 (
	component_id TEXT NOT NULL,
	day TEXT NOT NULL,
	ok_sec INTEGER NOT NULL DEFAULT 0,
	degraded_sec INTEGER NOT NULL DEFAULT 0,
	down_sec INTEGER NOT NULL DEFAULT 0,
	maintenance_sec INTEGER NOT NULL DEFAULT 0,
	unknown_sec INTEGER NOT NULL DEFAULT 0,
	expected_sec INTEGER NOT NULL DEFAULT 0,
	observed_sec INTEGER NOT NULL DEFAULT 0,
	sample_count INTEGER NOT NULL DEFAULT 0,
	provenance TEXT NOT NULL DEFAULT 'v2',
	raw_pruned INTEGER NOT NULL DEFAULT 0,
	updated_at TEXT NOT NULL,
	PRIMARY KEY (component_id, day)
);

CREATE TABLE IF NOT EXISTS lifecycle_intervals (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	component_id TEXT NOT NULL,
	operator_status TEXT NOT NULL,
	started_at TEXT NOT NULL,
	ended_at TEXT
);
CREATE INDEX IF NOT EXISTS lifecycle_intervals_comp_idx ON lifecycle_intervals (component_id, started_at);

CREATE TABLE IF NOT EXISTS component_quorum_state (
	component_id TEXT PRIMARY KEY,
	current_status TEXT NOT NULL DEFAULT 'unknown',
	fail_streak INTEGER NOT NULL DEFAULT 0,
	pass_streak INTEGER NOT NULL DEFAULT 0,
	last_alert_status TEXT NOT NULL DEFAULT '',
	last_alert_at TEXT,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_outbox (
	seq INTEGER PRIMARY KEY AUTOINCREMENT,
	event_id TEXT NOT NULL UNIQUE,
	kind TEXT NOT NULL,
	component_id TEXT NOT NULL,
	probe_id TEXT NOT NULL DEFAULT '',
	payload_json TEXT NOT NULL,
	created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS peer_cursors (
	peer_id TEXT PRIMARY KEY,
	last_seq INTEGER NOT NULL DEFAULT 0,
	updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS incidents (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	component_id TEXT NOT NULL,
	started_at TEXT NOT NULL,
	resolved_at TEXT,
	peak_status TEXT NOT NULL,
	reason TEXT NOT NULL DEFAULT '',
	observers_summary TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS incidents_comp_idx ON incidents (component_id, started_at DESC);
`

type Store struct {
	db     *sql.DB
	mu     sync.Mutex
	policy sla.Policy
}

func Open(dbPath string, policy sla.Policy) (*Store, error) {
	if dbPath != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(dbPath), 0o750); err != nil {
			return nil, fmt.Errorf("create db dir: %w", err)
		}
	}
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	for _, pragma := range []string{
		"PRAGMA journal_mode = WAL;",
		"PRAGMA synchronous = NORMAL;",
		"PRAGMA busy_timeout = 5000;",
		"PRAGMA foreign_keys = ON;",
	} {
		if _, err := db.Exec(pragma); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("apply %s: %w", pragma, err)
		}
	}
	if _, err := db.Exec(schemaSQL); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrate sqlite schema: %w", err)
	}
	for _, alter := range []string{
		`ALTER TABLE components ADD COLUMN public_id TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE components ADD COLUMN project TEXT NOT NULL DEFAULT 'cloud'`,
	} {
		_, _ = db.Exec(alter)
	}
	return &Store{db: db, policy: policy}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func formatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func parseTime(raw string) (time.Time, error) {
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}

func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

func (s *Store) UpsertConfigTargets(ctx context.Context, defaultProject string, targets []config.TargetConfig, now time.Time) error {
	if defaultProject == "" {
		defaultProject = "cloud"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, t := range targets {
		proj := t.Project
		if proj == "" {
			proj = defaultProject
		}
		pubID := t.PublicID
		if pubID == "" {
			pubID = t.ComponentID
		}
		if err := upsertComponentTx(ctx, tx, t.ComponentID, pubID, proj, t.Kind, t.Name, t.NodeCode, "active", "", false, true, t.ProbeType, t.URL, t.Address, t.IntervalSec, t.PhaseSec, "config", now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

type BridgeNode struct {
	ComponentID    string `json:"componentId"`
	Project        string `json:"project,omitempty"`
	Name           string `json:"name"`
	NodeCode       string `json:"nodeCode"`
	OperatorStatus string `json:"operatorStatus"`
	CapacityState  string `json:"capacityState"`
	WingsHold      bool   `json:"wingsHold"`
	Configured     bool   `json:"configured"`
	LastCheckedAt  *time.Time `json:"lastCheckedAt,omitempty"`
	Reachable      *bool  `json:"reachable,omitempty"`
	LatencyMs      int    `json:"latencyMs,omitempty"`
	ErrorCode      string `json:"errorCode,omitempty"`
}

func (s *Store) UpsertBridgeNodes(ctx context.Context, project string, nodes []BridgeNode, now time.Time) error {
	if project == "" {
		project = "cloud"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	seen := make(map[string]struct{}, len(nodes))
	for _, n := range nodes {
		if n.Project == "" {
			n.Project = project
		}
		seen[n.ComponentID] = struct{}{}
		if err := upsertComponentTx(ctx, tx, n.ComponentID, "", n.Project, "node", n.Name, n.NodeCode, n.OperatorStatus, n.CapacityState, n.WingsHold, n.Configured, "bridge", "", "", int(s.policy.NodeInterval/time.Second), 0, "bridge", now); err != nil {
			return err
		}
		if payloadBytes, merr := json.Marshal(n); merr == nil {
			sum := sha256.Sum256([]byte(fmt.Sprintf("tgt|%s|%s|%s|%s|%v|%v|%s", n.ComponentID, n.Name, n.OperatorStatus, n.CapacityState, n.WingsHold, n.Configured, now.UTC().Truncate(time.Minute).Format(time.RFC3339))))
			eventID := "tgt_" + hex.EncodeToString(sum[:16])
			_, _ = tx.ExecContext(ctx, `INSERT OR IGNORE INTO sync_outbox (event_id, kind, component_id, probe_id, payload_json, created_at) VALUES (?, 'target', ?, 'origin-bridge', ?, ?)`,
				eventID, n.ComponentID, string(payloadBytes), formatTime(now))
		}
		if n.LastCheckedAt != nil && n.Reachable != nil {
			interval := max(time.Minute, s.policy.NodeInterval)
			slotAt := sla.NormalizeSlot(n.LastCheckedAt.UTC(), interval, 0)
			if err := s.recordObserverSampleTx(ctx, tx, "origin-bridge", "origin", proto.Sample{
				ComponentID: n.ComponentID,
				Kind:        "node",
				Source:      sla.SourceWings,
				SlotAt:      slotAt,
				ObservedAt:  n.LastCheckedAt.UTC(),
				IntervalSec: int(interval / time.Second),
				PhaseSec:    0,
				Reachable:   *n.Reachable,
				LatencyMs:   n.LatencyMs,
				ErrorCode:   n.ErrorCode,
			}, now, true); err != nil {
				return err
			}
		}
	}
	// Mark bridge-sourced nodes no longer present in the live roster as closed (without deleting history).
	rows, err := tx.QueryContext(ctx, `SELECT component_id FROM components WHERE kind = 'node' AND source_origin = 'bridge' AND project = ?`, project)
	if err != nil {
		return err
	}
	var toClose []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		if _, ok := seen[id]; !ok {
			toClose = append(toClose, id)
		}
	}
	rows.Close()
	for _, id := range toClose {
		if _, err := tx.ExecContext(ctx, `UPDATE components SET operator_status = 'closed', updated_at = ? WHERE component_id = ?`, formatTime(now), id); err != nil {
			return err
		}
		if err := ensureLifecycleTx(ctx, tx, id, "closed", now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func upsertComponentTx(ctx context.Context, tx *sql.Tx, id, publicID, project, kind, name, nodeCode, opStatus, capacity string, wingsHold, configured bool, probeType, targetURL, addr string, intervalSec, phaseSec int, origin string, now time.Time) error {
	if opStatus == "" {
		opStatus = "active"
	}
	if project == "" {
		project = "cloud"
	}
	if intervalSec <= 0 {
		intervalSec = 60
	}
	_, err := tx.ExecContext(ctx, `
INSERT INTO components (component_id, public_id, project, kind, name, node_code, operator_status, capacity_state, wings_hold, configured, probe_type, target_url, address, interval_sec, phase_sec, source_origin, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(component_id) DO UPDATE SET
	public_id = CASE WHEN excluded.public_id <> '' THEN excluded.public_id ELSE components.public_id END,
	project = excluded.project,
	kind = excluded.kind,
	name = excluded.name,
	node_code = CASE WHEN excluded.node_code <> '' THEN excluded.node_code ELSE components.node_code END,
	operator_status = CASE WHEN excluded.source_origin = 'bridge' THEN excluded.operator_status ELSE components.operator_status END,
	capacity_state = CASE WHEN excluded.source_origin = 'bridge' THEN excluded.capacity_state ELSE components.capacity_state END,
	wings_hold = CASE WHEN excluded.source_origin = 'bridge' THEN excluded.wings_hold ELSE components.wings_hold END,
	configured = excluded.configured,
	probe_type = excluded.probe_type,
	target_url = excluded.target_url,
	address = excluded.address,
	interval_sec = excluded.interval_sec,
	phase_sec = excluded.phase_sec,
	source_origin = excluded.source_origin,
	updated_at = excluded.updated_at`,
		id, publicID, project, kind, name, nodeCode, opStatus, capacity, boolInt(wingsHold), boolInt(configured), probeType, targetURL, addr, intervalSec, phaseSec, origin, formatTime(now))
	if err != nil {
		return err
	}
	return ensureLifecycleTx(ctx, tx, id, opStatus, now)
}

func ensureLifecycleTx(ctx context.Context, tx *sql.Tx, componentID, status string, at time.Time) error {
	var id int64
	var curStatus string
	err := tx.QueryRowContext(ctx, `SELECT id, operator_status FROM lifecycle_intervals WHERE component_id = ? AND ended_at IS NULL ORDER BY id DESC LIMIT 1`, componentID).Scan(&id, &curStatus)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, `INSERT INTO lifecycle_intervals (component_id, operator_status, started_at) VALUES (?, ?, ?)`, componentID, status, formatTime(at))
		return err
	}
	if err != nil {
		return err
	}
	if curStatus == status {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE lifecycle_intervals SET ended_at = ? WHERE id = ?`, formatTime(at), id); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO lifecycle_intervals (component_id, operator_status, started_at) VALUES (?, ?, ?)`, componentID, status, formatTime(at))
	return err
}

func (s *Store) TouchObserver(ctx context.Context, probeID, region, role, status string, latencyMs int, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `
INSERT INTO observers (probe_id, region, role, last_seen_at, last_latency_ms, status)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(probe_id) DO UPDATE SET
	region = excluded.region,
	role = excluded.role,
	last_seen_at = excluded.last_seen_at,
	last_latency_ms = excluded.last_latency_ms,
	status = excluded.status`, probeID, region, role, formatTime(now), latencyMs, status)
	return err
}

func (s *Store) IngestReport(ctx context.Context, report proto.ProbeReport, role string, now time.Time, emitOutbox bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
INSERT INTO observers (probe_id, region, role, last_seen_at, last_latency_ms, status)
VALUES (?, ?, ?, ?, 0, 'ok')
ON CONFLICT(probe_id) DO UPDATE SET
	region = excluded.region,
	role = excluded.role,
	last_seen_at = excluded.last_seen_at,
	status = 'ok'`, report.ProbeID, report.Region, role, formatTime(now)); err != nil {
		return err
	}
	for _, sample := range report.Samples {
		if err := s.recordObserverSampleTx(ctx, tx, report.ProbeID, report.Region, sample, now, emitOutbox); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func sampleEventID(probeID string, sample proto.Sample) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%s|%s", probeID, sample.ComponentID, sample.SlotAt.UTC().Format(time.RFC3339Nano), sample.Source)))
	return "smp_" + hex.EncodeToString(sum[:16])
}

func (s *Store) recordObserverSampleTx(ctx context.Context, tx *sql.Tx, probeID, region string, sample proto.Sample, now time.Time, emitOutbox bool) error {
	if sample.ComponentID == "" || sample.SlotAt.IsZero() || sample.ObservedAt.IsZero() {
		return nil
	}
	if sample.Source != sla.SourceService && sample.Source != sla.SourceWings {
		return nil
	}
	if sample.IntervalSec <= 0 {
		sample.IntervalSec = 60
	}
	interval := time.Duration(sample.IntervalSec) * time.Second
	phase := time.Duration(max(0, sample.PhaseSec)) * time.Second
	slotAt := sla.NormalizeSlot(sample.SlotAt.UTC(), interval, phase)
	sample.SlotAt = slotAt

	var tlsValid sql.NullInt64
	if sample.TLSValid != nil {
		tlsValid = sql.NullInt64{Int64: int64(boolInt(*sample.TLSValid)), Valid: true}
	}
	var tlsDays sql.NullInt64
	if sample.TLSDaysLeft != nil {
		tlsDays = sql.NullInt64{Int64: int64(*sample.TLSDaysLeft), Valid: true}
	}

	res, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO raw_probe_samples
(probe_id, component_id, slot_at, observed_at, source, interval_sec, phase_sec, reachable, latency_ms, http_status, error_code, tls_valid, tls_days_left, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		probeID, sample.ComponentID, formatTime(slotAt), formatTime(sample.ObservedAt), sample.Source,
		sample.IntervalSec, sample.PhaseSec, boolInt(sample.Reachable), max(0, sample.LatencyMs),
		sample.HTTPStatus, sample.ErrorCode, tlsValid, tlsDays, formatTime(now))
	if err != nil {
		return err
	}
	rowsAff, _ := res.RowsAffected()
	if rowsAff == 0 {
		return nil
	}

	if emitOutbox {
		payloadBytes, err := json.Marshal(struct {
			ProbeID string       `json:"probeId"`
			Region  string       `json:"region"`
			Sample  proto.Sample `json:"sample"`
		}{ProbeID: probeID, Region: region, Sample: sample})
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO sync_outbox (event_id, kind, component_id, probe_id, payload_json, created_at)
VALUES (?, 'sample', ?, ?, ?, ?)`,
			sampleEventID(probeID, sample), sample.ComponentID, probeID, string(payloadBytes), formatTime(now)); err != nil {
			return err
		}
	}

	epochID, err := ensureCadenceEpochTx(ctx, tx, sample.ComponentID, slotAt, sample.IntervalSec, sample.PhaseSec, sample.Source)
	if err != nil {
		return err
	}
	return recomputeSlotQuorumTx(ctx, tx, sample.ComponentID, epochID, slotAt, sample.Source, now)
}

func ensureCadenceEpochTx(ctx context.Context, tx *sql.Tx, componentID string, slotAt time.Time, intervalSec, phaseSec int, source string) (int64, error) {
	var epochID int64
	var startedRaw string
	var curInterval, curPhase int
	var curSource string
	err := tx.QueryRowContext(ctx, `SELECT epoch_id, started_at, interval_sec, phase_sec, source FROM cadence_epochs WHERE component_id = ? AND ended_at IS NULL ORDER BY epoch_id DESC LIMIT 1`, componentID).
		Scan(&epochID, &startedRaw, &curInterval, &curPhase, &curSource)
	if err == nil {
		started, perr := parseTime(startedRaw)
		if perr != nil {
			return 0, perr
		}
		if slotAt.Before(started) {
			var histID int64
			herr := tx.QueryRowContext(ctx, `SELECT epoch_id FROM cadence_epochs WHERE component_id = ? AND started_at <= ? AND (ended_at IS NULL OR ended_at > ?) ORDER BY epoch_id DESC LIMIT 1`,
				componentID, formatTime(slotAt), formatTime(slotAt)).Scan(&histID)
			if herr == nil {
				return histID, nil
			}
			if _, uerr := tx.ExecContext(ctx, `UPDATE cadence_epochs SET started_at = ? WHERE epoch_id = ?`, formatTime(slotAt), epochID); uerr != nil {
				return 0, uerr
			}
			return epochID, nil
		}
		if curInterval == intervalSec && curPhase == phaseSec && curSource == source {
			return epochID, nil
		}
		if _, err := tx.ExecContext(ctx, `UPDATE cadence_epochs SET ended_at = ? WHERE epoch_id = ?`, formatTime(slotAt), epochID); err != nil {
			return 0, err
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}

	res, err := tx.ExecContext(ctx, `INSERT INTO cadence_epochs (component_id, started_at, interval_sec, phase_sec, source) VALUES (?, ?, ?, ?, ?)`,
		componentID, formatTime(slotAt), intervalSec, phaseSec, source)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func recomputeSlotQuorumTx(ctx context.Context, tx *sql.Tx, componentID string, epochID int64, slotAt time.Time, source string, now time.Time) error {
	rows, err := tx.QueryContext(ctx, `SELECT probe_id, observed_at, reachable, latency_ms, error_code
FROM raw_probe_samples WHERE component_id = ? AND slot_at = ? AND source = ?`,
		componentID, formatTime(slotAt), source)
	if err != nil {
		return err
	}
	defer rows.Close()

	type rowSample struct {
		probeID    string
		observedAt time.Time
		reachable  bool
		latencyMs  int
		errorCode  string
	}
	var samples []rowSample
	for rows.Next() {
		var r rowSample
		var obsRaw string
		var reachInt int
		if err := rows.Scan(&r.probeID, &obsRaw, &reachInt, &r.latencyMs, &r.errorCode); err != nil {
			return err
		}
		obsAt, err := parseTime(obsRaw)
		if err != nil {
			return err
		}
		r.observedAt = obsAt
		r.reachable = reachInt == 1
		samples = append(samples, r)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(samples) == 0 {
		return nil
	}

	var upVotes, downVotes int
	var maxObs time.Time
	var sumUpLatency, upLatencyCount int
	var firstErr string
	for _, sm := range samples {
		if sm.observedAt.After(maxObs) {
			maxObs = sm.observedAt
		}
		if sm.reachable {
			upVotes++
			sumUpLatency += sm.latencyMs
			upLatencyCount++
		} else {
			downVotes++
			if firstErr == "" {
				firstErr = sm.errorCode
			}
		}
	}

	// Quorum rule for 2+ observers: reachable wins unless at least 2 observers report down
	// (or all observers report down when only 1 observer exists / peer is down).
	reachable := true
	if upVotes == 0 {
		reachable = false
	} else if len(samples) >= 3 && downVotes >= 2 {
		reachable = false
	} else if len(samples) == 2 && downVotes == 2 {
		reachable = false
	}

	latencyMs := 0
	if upLatencyCount > 0 {
		latencyMs = sumUpLatency / upLatencyCount
	}
	errCode := ""
	if !reachable {
		errCode = firstErr
	}

	_, err = tx.ExecContext(ctx, `
INSERT INTO quorum_observations
(component_id, epoch_id, slot_at, observed_at, source, reachable, latency_ms, error_code, observer_count, down_votes, up_votes, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(component_id, epoch_id, slot_at) DO UPDATE SET
	observed_at = excluded.observed_at,
	reachable = excluded.reachable,
	latency_ms = excluded.latency_ms,
	error_code = excluded.error_code,
	observer_count = excluded.observer_count,
	down_votes = excluded.down_votes,
	up_votes = excluded.up_votes,
	updated_at = excluded.updated_at`,
		componentID, epochID, formatTime(slotAt), formatTime(maxObs), source, boolInt(reachable), latencyMs, errCode,
		len(samples), downVotes, upVotes, formatTime(now))
	return err
}
