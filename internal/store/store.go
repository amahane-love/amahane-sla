package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/prober"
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
	domain TEXT NOT NULL DEFAULT '',
	country TEXT NOT NULL DEFAULT '',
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
	updated_at TEXT NOT NULL,
	bridge_local_at TEXT NOT NULL DEFAULT '',
	bridge_peer_id TEXT NOT NULL DEFAULT '',
	bridge_peer_seq INTEGER NOT NULL DEFAULT 0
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
	require_down_quorum INTEGER NOT NULL DEFAULT 0,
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
	last_slot_at TEXT NOT NULL DEFAULT '',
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
	db           *sql.DB
	mu           sync.Mutex
	policy       sla.Policy
	allowPrivate bool

	selfHubID          string
	expectedObservers  []config.ProbePeer
	observerStaleAfter time.Duration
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
		`ALTER TABLE components ADD COLUMN domain TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE components ADD COLUMN country TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE components ADD COLUMN bridge_local_at TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE components ADD COLUMN bridge_peer_id TEXT NOT NULL DEFAULT ''`,
		`ALTER TABLE components ADD COLUMN bridge_peer_seq INTEGER NOT NULL DEFAULT 0`,
	} {
		if _, err := db.Exec(alter); err != nil && !strings.Contains(err.Error(), "duplicate column name") {
			_ = db.Close()
			return nil, fmt.Errorf("migrate components: %w", err)
		}
	}
	if _, err := db.Exec(`ALTER TABLE component_quorum_state ADD COLUMN last_slot_at TEXT NOT NULL DEFAULT ''`); err != nil && !strings.Contains(err.Error(), "duplicate column name: last_slot_at") {
		_ = db.Close()
		return nil, fmt.Errorf("migrate quorum state: %w", err)
	}
	if _, err := db.Exec(`ALTER TABLE quorum_observations ADD COLUMN require_down_quorum INTEGER NOT NULL DEFAULT 0`); err != nil && !strings.Contains(err.Error(), "duplicate column name: require_down_quorum") {
		_ = db.Close()
		return nil, fmt.Errorf("migrate observation quorum policy: %w", err)
	}
	return &Store{db: db, policy: policy}, nil
}

// SetExpectedObservers configures which observers may vote and when they become stale.
func (s *Store) SetExpectedObservers(selfHubID string, expected []config.ProbePeer, staleAfter time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.selfHubID = selfHubID
	s.observerStaleAfter = staleAfter
	s.expectedObservers = append([]config.ProbePeer(nil), expected...)
}

// canVote is called under s.mu. The synthetic origin can only vote on legacy bridge targets.
func (s *Store) canVote(probeID, probeType string) bool {
	if probeID == "origin-bridge" {
		return probeType == "bridge"
	}
	if len(s.expectedObservers) == 0 {
		return true
	}
	for _, peer := range s.expectedObservers {
		if probeID != "" && peer.ID == probeID {
			return true
		}
	}
	return false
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
		if _, err := upsertComponentTx(ctx, tx, t.ComponentID, pubID, proj, t.Kind, t.Name, t.Domain, t.Country, t.NodeCode, "active", "", false, true, t.ProbeType, t.URL, t.Address, t.IntervalSec, t.PhaseSec, "config", now, bridgeTargetVersion{}); err != nil {
			return err
		}
	}
	return tx.Commit()
}

type BridgeNode struct {
	ComponentID    string     `json:"componentId"`
	Project        string     `json:"project,omitempty"`
	Country        string     `json:"country,omitempty"`
	Name           string     `json:"name"`
	NodeCode       string     `json:"nodeCode"`
	OperatorStatus string     `json:"operatorStatus"`
	CapacityState  string     `json:"capacityState"`
	WingsHold      bool       `json:"wingsHold"`
	Configured     bool       `json:"configured"`
	ProbeType      string     `json:"probeType,omitempty"`
	ProbeURL       string     `json:"probeUrl,omitempty"`
	IntervalSec    int        `json:"intervalSec,omitempty"`
	LastCheckedAt  *time.Time `json:"lastCheckedAt,omitempty"`
	Reachable      *bool      `json:"reachable,omitempty"`
	LatencyMs      int        `json:"latencyMs,omitempty"`
	ErrorCode      string     `json:"errorCode,omitempty"`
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

	version := bridgeTargetVersion{localAt: now}
	seen := make(map[string]struct{}, len(nodes))
	for _, n := range nodes {
		if n.Project == "" {
			n.Project = project
		}
		s.setBridgeProbeDefaults(&n)
		seen[n.ComponentID] = struct{}{}
		written, err := upsertBridgeNodeTx(ctx, tx, n, now, version)
		if err != nil {
			return err
		}
		if !written {
			continue // Config-owned components must not acquire bridge events or votes.
		}
		if err := emitBridgeTargetTx(ctx, tx, n, now); err != nil {
			return err
		}
		if n.ProbeType != "http" && n.LastCheckedAt != nil && n.Reachable != nil {
			interval := max(time.Minute, s.policy.NodeInterval)
			slotAt := sla.NormalizeSlot(n.LastCheckedAt.UTC(), interval, 0)
			if _, err := s.recordObserverSampleTx(ctx, tx, "origin-bridge", "origin", proto.Sample{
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
	// Close missing bridge nodes without deleting their history, and tell peers about the removal.
	rows, err := tx.QueryContext(ctx, `
SELECT component_id, name, country, node_code, capacity_state, wings_hold, probe_type, target_url, interval_sec, configured FROM components
WHERE kind = 'node' AND source_origin = 'bridge' AND project = ? AND operator_status <> 'closed'`, project)
	if err != nil {
		return err
	}
	var toClose []BridgeNode
	for rows.Next() {
		n := BridgeNode{Project: project, OperatorStatus: "closed"}
		if err := rows.Scan(&n.ComponentID, &n.Name, &n.Country, &n.NodeCode, &n.CapacityState, &n.WingsHold,
			&n.ProbeType, &n.ProbeURL, &n.IntervalSec, &n.Configured); err != nil {
			rows.Close()
			return err
		}
		if _, ok := seen[n.ComponentID]; !ok {
			toClose = append(toClose, n)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, n := range toClose {
		if _, err := upsertBridgeNodeTx(ctx, tx, n, now, version); err != nil {
			return err
		}
		if err := emitBridgeTargetTx(ctx, tx, n, now); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func emitBridgeTargetTx(ctx context.Context, tx *sql.Tx, n BridgeNode, at time.Time) error {
	// Health votes are separate events, not part of the roster version.
	n.LastCheckedAt, n.Reachable, n.LatencyMs, n.ErrorCode = nil, nil, 0, ""
	payload, err := json.Marshal(n)
	if err != nil {
		return err
	}
	createdAt := formatTime(at)
	sum := sha256.Sum256(append([]byte(createdAt+"|"), payload...))
	eventID := "tgt_" + hex.EncodeToString(sum[:16])
	_, err = tx.ExecContext(ctx, `INSERT OR IGNORE INTO sync_outbox (event_id, kind, component_id, probe_id, payload_json, created_at) VALUES (?, 'target', ?, 'origin-bridge', ?, ?)`,
		eventID, n.ComponentID, string(payload), createdAt)
	return err
}

func (s *Store) setBridgeProbeDefaults(n *BridgeNode) {
	n.Country = normalizeCountry(n.Country)
	if n.ProbeType == "" {
		n.ProbeType = "bridge"
	}
	if n.ProbeType == "bridge" {
		n.ProbeURL = ""
	}
	if n.IntervalSec <= 0 {
		n.IntervalSec = int(s.policy.NodeInterval / time.Second)
		if n.ProbeType == "http" || n.IntervalSec <= 0 {
			n.IntervalSec = 60
		}
	}
}

// A local poll sets localAt and clears peer ordering; a peer write leaves localAt unchanged.
type bridgeTargetVersion struct {
	localAt time.Time
	peerID  string
	peerSeq int64
}

func upsertBridgeNodeTx(ctx context.Context, tx *sql.Tx, n BridgeNode, at time.Time, version bridgeTargetVersion) (bool, error) {
	return upsertComponentTx(ctx, tx, n.ComponentID, "", n.Project, "node", n.Name, "", n.Country, n.NodeCode, n.OperatorStatus, n.CapacityState,
		n.WingsHold, n.Configured, n.ProbeType, n.ProbeURL, "", n.IntervalSec, 0, "bridge", at, version)
}

func (s *Store) validBridgeHealthURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && strings.HasSuffix(u.EscapedPath(), "/health") && prober.ValidateTargetSyntax(raw, s.allowPrivate) == nil
}

// ListBridgeProbeTargets returns cached nodes with valid direct probes, even if the origin is unavailable.
func (s *Store) ListBridgeProbeTargets(ctx context.Context) ([]config.TargetConfig, error) {
	targets, err := s.readBridgeProbeTargets(ctx)
	if err != nil {
		return nil, err
	}
	// Hostname resolution is deferred to the probe runner, not the roster read.
	valid := targets[:0]
	for _, t := range targets {
		if err := ctx.Err(); err != nil {
			return valid, err
		}
		if s.validBridgeHealthURL(t.URL) {
			valid = append(valid, t)
		}
	}
	return valid, ctx.Err()
}

func (s *Store) readBridgeProbeTargets(ctx context.Context) ([]config.TargetConfig, error) {
	rows, err := s.db.QueryContext(ctx, `
SELECT component_id, public_id, project, kind, name, domain, country, node_code, probe_type, target_url, interval_sec, phase_sec
FROM components
WHERE source_origin = 'bridge' AND probe_type = 'http'
  AND operator_status NOT IN ('closed', 'inactive') AND configured = 1 AND target_url <> ''
ORDER BY component_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var targets []config.TargetConfig
	for rows.Next() {
		var t config.TargetConfig
		if err := rows.Scan(&t.ComponentID, &t.PublicID, &t.Project, &t.Kind, &t.Name, &t.Domain, &t.Country, &t.NodeCode,
			&t.ProbeType, &t.URL, &t.IntervalSec, &t.PhaseSec); err != nil {
			return nil, err
		}
		targets = append(targets, t)
	}
	return targets, rows.Err()
}

func normalizeCountry(raw string) string {
	code := strings.ToUpper(strings.TrimSpace(raw))
	if len(code) != 2 || code[0] < 'A' || code[0] > 'Z' || code[1] < 'A' || code[1] > 'Z' {
		return ""
	}
	return code
}

func upsertComponentTx(ctx context.Context, tx *sql.Tx, id, publicID, project, kind, name, domain, country, nodeCode, opStatus, capacity string, wingsHold, configured bool, probeType, targetURL, addr string, intervalSec, phaseSec int, origin string, at time.Time, version bridgeTargetVersion) (bool, error) {
	if opStatus == "" {
		opStatus = "active"
	}
	if project == "" {
		project = "cloud"
	}
	if intervalSec <= 0 {
		intervalSec = 60
	}
	var localAt string
	if !version.localAt.IsZero() {
		localAt = formatTime(version.localAt)
	}
	err := tx.QueryRowContext(ctx, `
INSERT INTO components (component_id, public_id, project, kind, name, domain, country, node_code, operator_status, capacity_state, wings_hold, configured, probe_type, target_url, address, interval_sec, phase_sec, source_origin, updated_at, bridge_local_at, bridge_peer_id, bridge_peer_seq)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(component_id) DO UPDATE SET
	public_id = CASE WHEN excluded.public_id <> '' THEN excluded.public_id ELSE components.public_id END,
	project = excluded.project,
	kind = excluded.kind,
	name = excluded.name,
	domain = excluded.domain,
	country = CASE WHEN excluded.operator_status = 'closed' AND excluded.country = '' THEN components.country ELSE excluded.country END,
	node_code = CASE WHEN excluded.node_code <> '' THEN excluded.node_code ELSE components.node_code END,
	operator_status = CASE WHEN excluded.source_origin = 'bridge' OR components.source_origin = 'bridge' THEN excluded.operator_status ELSE components.operator_status END,
	capacity_state = CASE WHEN excluded.source_origin = 'bridge' OR components.source_origin = 'bridge' THEN excluded.capacity_state ELSE components.capacity_state END,
	wings_hold = CASE WHEN excluded.source_origin = 'bridge' OR components.source_origin = 'bridge' THEN excluded.wings_hold ELSE components.wings_hold END,
	configured = excluded.configured,
	probe_type = excluded.probe_type,
	target_url = excluded.target_url,
	address = excluded.address,
	interval_sec = excluded.interval_sec,
	phase_sec = excluded.phase_sec,
	source_origin = excluded.source_origin,
	updated_at = excluded.updated_at,
	bridge_local_at = CASE WHEN excluded.source_origin = 'bridge' AND excluded.bridge_local_at = '' THEN components.bridge_local_at ELSE excluded.bridge_local_at END,
	bridge_peer_id = excluded.bridge_peer_id,
	bridge_peer_seq = excluded.bridge_peer_seq
WHERE excluded.source_origin <> 'bridge' OR components.source_origin = 'bridge'
RETURNING operator_status`,
		id, publicID, project, kind, name, domain, normalizeCountry(country), nodeCode, opStatus, capacity, boolInt(wingsHold), boolInt(configured), probeType, targetURL, addr, intervalSec, phaseSec, origin, formatTime(at), localAt, version.peerID, version.peerSeq).Scan(&opStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, ensureLifecycleTx(ctx, tx, id, opStatus, at)
}

func ensureLifecycleTx(ctx context.Context, tx *sql.Tx, componentID, status string, at time.Time) error {
	var id int64
	var curStatus, curStartedRaw string
	err := tx.QueryRowContext(ctx, `SELECT id, operator_status, started_at FROM lifecycle_intervals WHERE component_id = ? AND ended_at IS NULL ORDER BY id DESC LIMIT 1`, componentID).Scan(&id, &curStatus, &curStartedRaw)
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
	curStartedAt, err := parseTime(curStartedRaw)
	if err != nil {
		return err
	}
	// Roster ordering can accept a newer event with an older timestamp.
	if at.Before(curStartedAt) {
		at = curStartedAt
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

const maxIngestClockSkew = 2 * time.Minute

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
		if _, err := s.recordObserverSampleTx(ctx, tx, report.ProbeID, report.Region, sample, now, emitOutbox); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func sampleEventID(probeID string, sample proto.Sample) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s|%s|%s|%s", probeID, sample.ComponentID, sample.SlotAt.UTC().Format(time.RFC3339Nano), sample.Source)))
	return "smp_" + hex.EncodeToString(sum[:16])
}

func (s *Store) recordObserverSampleTx(ctx context.Context, tx *sql.Tx, probeID, region string, sample proto.Sample, now time.Time, emitOutbox bool) (bool, error) {
	latestAllowed := now.Add(maxIngestClockSkew)
	if sample.ComponentID == "" || sample.SlotAt.IsZero() || sample.ObservedAt.IsZero() ||
		sample.ObservedAt.After(latestAllowed) || sample.SlotAt.After(latestAllowed) ||
		sample.IntervalSec < 0 || sample.PhaseSec < 0 {
		return false, nil
	}
	if sample.Source != sla.SourceService && sample.Source != sla.SourceWings {
		return false, nil
	}
	var probeType string
	if probeID == "origin-bridge" || len(s.expectedObservers) >= 2 {
		if err := tx.QueryRowContext(ctx, `SELECT probe_type FROM components WHERE component_id = ?`, sample.ComponentID).Scan(&probeType); err != nil && !errors.Is(err, sql.ErrNoRows) {
			return false, err
		}
	}
	if !s.canVote(probeID, probeType) {
		return false, nil // Untrusted samples must not create cadence epochs or enter the outbox.
	}
	if sample.IntervalSec == 0 {
		sample.IntervalSec = 60
	}
	interval := time.Duration(sample.IntervalSec) * time.Second
	phase := time.Duration(sample.PhaseSec) * time.Second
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
		return false, err
	}
	rowsAff, err := res.RowsAffected()
	if err != nil || rowsAff == 0 {
		return false, err
	}

	if emitOutbox {
		payloadBytes, err := json.Marshal(struct {
			ProbeID string       `json:"probeId"`
			Region  string       `json:"region"`
			Sample  proto.Sample `json:"sample"`
		}{ProbeID: probeID, Region: region, Sample: sample})
		if err != nil {
			return false, err
		}
		if _, err := tx.ExecContext(ctx, `
INSERT OR IGNORE INTO sync_outbox (event_id, kind, component_id, probe_id, payload_json, created_at)
VALUES (?, 'sample', ?, ?, ?, ?)`,
			sampleEventID(probeID, sample), sample.ComponentID, probeID, string(payloadBytes), formatTime(now)); err != nil {
			return false, err
		}
	}

	epochID, err := ensureCadenceEpochTx(ctx, tx, sample.ComponentID, slotAt, sample.IntervalSec, sample.PhaseSec, sample.Source)
	if err != nil {
		return false, err
	}
	return true, s.recomputeSlotQuorumTx(ctx, tx, sample.ComponentID, probeType, epochID, slotAt, sample.Source, now)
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

func (s *Store) recomputeSlotQuorumTx(ctx context.Context, tx *sql.Tx, componentID, probeType string, epochID int64, slotAt time.Time, source string, now time.Time) error {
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
		if !s.canVote(r.probeID, probeType) {
			continue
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
	if err := rows.Close(); err != nil {
		return err
	}
	if len(samples) == 0 {
		return nil
	}
	originOnly := len(samples) == 1 && samples[0].probeID == "origin-bridge"
	if len(samples) > 1 {
		// A historical origin vote and a direct hub vote are not two independent
		// hub votes. Keep origin-only slots for legacy targets, but do not mix them.
		direct := samples[:0]
		for _, sample := range samples {
			if sample.probeID != "origin-bridge" {
				direct = append(direct, sample)
			}
		}
		samples = direct
	}

	// Record the policy with the verdict; later reads must not reinterpret it using
	// current peer health or a newer component probe type.
	requireDownQuorum := false
	if len(s.expectedObservers) >= 2 && probeType != "bridge" && !originOnly {
		_, expectedHealthy, err := loadObserverStatus(ctx, tx, now, s.selfHubID, s.expectedObservers, s.observerStaleAfter)
		if err != nil {
			return err
		}
		requireDownQuorum = expectedHealthy >= 2
	}
	// The same aligned slot can be recomputed into a replacement cadence epoch.
	var priorPolicy int
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(require_down_quorum), 0) FROM quorum_observations WHERE component_id = ? AND slot_at = ? AND source = ?`,
		componentID, formatTime(slotAt), source).Scan(&priorPolicy); err != nil {
		return err
	}
	requireDownQuorum = requireDownQuorum || priorPolicy == 1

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
(component_id, epoch_id, slot_at, observed_at, source, reachable, latency_ms, error_code, observer_count, down_votes, up_votes, require_down_quorum, updated_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON CONFLICT(component_id, epoch_id, slot_at) DO UPDATE SET
	observed_at = excluded.observed_at,
	reachable = excluded.reachable,
	latency_ms = excluded.latency_ms,
	error_code = excluded.error_code,
	observer_count = excluded.observer_count,
	down_votes = excluded.down_votes,
	up_votes = excluded.up_votes,
	require_down_quorum = MAX(quorum_observations.require_down_quorum, excluded.require_down_quorum),
	updated_at = excluded.updated_at`,
		componentID, epochID, formatTime(slotAt), formatTime(maxObs), source, boolInt(reachable), latencyMs, errCode,
		len(samples), downVotes, upVotes, boolInt(requireDownQuorum), formatTime(now))
	return err
}
