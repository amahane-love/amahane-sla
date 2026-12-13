package store

import (
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/sla"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "sla.db")
	st, err := Open(dbPath, sla.DefaultPolicy())
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestWALModeEnabled(t *testing.T) {
	st := openTestStore(t)
	var mode string
	if err := st.db.QueryRow(`PRAGMA journal_mode;`).Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if mode != "wal" {
		t.Fatalf("expected WAL journal_mode, got %q", mode)
	}
}

func TestOpenMigratesExistingQuorumAndRosterState(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	st, err := Open(path, sla.DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.Exec(`ALTER TABLE component_quorum_state DROP COLUMN last_slot_at;
ALTER TABLE quorum_observations DROP COLUMN require_down_quorum;
ALTER TABLE components DROP COLUMN bridge_local_at;
ALTER TABLE components DROP COLUMN bridge_peer_id;
ALTER TABLE components DROP COLUMN bridge_peer_seq;
ALTER TABLE components DROP COLUMN domain;
ALTER TABLE components DROP COLUMN country;
INSERT INTO components (component_id, kind, name, source_origin, updated_at)
VALUES ('node:legacy', 'node', 'Legacy', 'bridge', '2026-12-13T12:00:00Z');
INSERT INTO component_quorum_state (component_id, fail_streak, updated_at) VALUES ('node:legacy', 1, '2026-12-13T12:00:00Z');
INSERT INTO quorum_observations (component_id, epoch_id, slot_at, observed_at, source, reachable, latency_ms, updated_at)
VALUES ('node:legacy', 1, '2026-12-13T12:00:00Z', '2026-12-13T12:00:00Z', 'wings', 0, 0, '2026-12-13T12:00:00Z')`); err != nil {
		_ = st.Close()
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(path, sla.DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var streak int
	var slot string
	if err := st.db.QueryRow(`SELECT fail_streak, last_slot_at FROM component_quorum_state WHERE component_id = 'node:legacy'`).Scan(&streak, &slot); err != nil || streak != 1 || slot != "" {
		t.Fatalf("expected legacy state with a blank slot after migration, got streak=%d slot=%q err=%v", streak, slot, err)
	}
	var policy int
	if err := st.db.QueryRow(`SELECT require_down_quorum FROM quorum_observations WHERE component_id = 'node:legacy'`).Scan(&policy); err != nil || policy != 0 {
		t.Fatalf("legacy observation policy = %d, err=%v; want 0", policy, err)
	}
	var domain, country string
	if err := st.db.QueryRow(`SELECT domain, country FROM components WHERE component_id = 'node:legacy'`).Scan(&domain, &country); err != nil || domain != "" || country != "" {
		t.Fatalf("legacy metadata domain=%q country=%q err=%v; want empty defaults", domain, country, err)
	}
	assertBridgeVersion(t, st, "node:legacy", "active", time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC), bridgeTargetVersion{})
}

func TestDirectQuorumSummaryCountsConfiguredObservers(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	slot := time.Date(2026, 12, 13, 12, 5, 0, 0, time.UTC)
	peers := []config.ProbePeer{{ID: "sla-1"}, {ID: "sla-2"}, {ID: "sla-2"}, {ID: ""}, {ID: "origin-bridge"}}
	st.SetExpectedObservers(peers[0].ID, peers[:2], time.Minute)
	const componentID = "cloud:site"
	if err := st.UpsertConfigTargets(ctx, "cloud", []config.TargetConfig{{
		ComponentID: componentID, PublicID: "site", Kind: "service", ProbeType: "http", URL: "https://example.invalid/", IntervalSec: 60,
	}}, slot); err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"1/2 ok", "2/2 ok"} {
		at := slot.Add(time.Duration(i+2) * time.Second)
		if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: peers[i].ID, Samples: []proto.Sample{{
			ComponentID: componentID, Source: sla.SourceService, IntervalSec: 60, SlotAt: slot, ObservedAt: at, Reachable: true,
		}}}, "hub", at, true); err != nil {
			t.Fatal(err)
		}
		resp, err := st.BuildStatusResponse(ctx, at, "cloud", peers[0].ID, peers, time.Minute)
		if err != nil || len(resp.Components) != 1 {
			t.Fatalf("after vote %d: components=%d, err=%v", i+1, len(resp.Components), err)
		}
		if got := resp.Components[0]; got.Status != sla.StatusOK || got.QuorumSummary != want {
			t.Fatalf("after vote %d: status=%q, summary=%q; want ok, %q", i+1, got.Status, got.QuorumSummary, want)
		}
		var storedVotes int
		if err := st.db.QueryRow(`SELECT observer_count FROM quorum_observations WHERE component_id = ? AND slot_at = ?`, componentID, formatTime(slot)).Scan(&storedVotes); err != nil || storedVotes != i+1 {
			t.Fatalf("after vote %d: stored observer_count=%d, err=%v; want actual vote count", i+1, storedVotes, err)
		}
	}
}

func TestQuorumTwoObserversAndFallbackHysteresis(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 5, 10, 0, time.UTC)

	targets := []config.TargetConfig{
		{ComponentID: "cloud:site", PublicID: "site", Project: "cloud", Kind: "service", Name: "Cloud site", ProbeType: "http", URL: "https://example.invalid/", IntervalSec: 60},
	}
	if err := st.UpsertConfigTargets(ctx, "cloud", targets, now); err != nil {
		t.Fatal(err)
	}

	observers := []config.ProbePeer{
		{ID: "sla-1", Region: "eu-1", Role: "hub"},
		{ID: "sla-2", Region: "eu-2", Role: "hub"},
	}

	st.SetExpectedObservers("sla-1", observers, 3*time.Minute)
	slot := now.Truncate(time.Minute)
	// sla-1 sees down, sla-2 sees up -> quorum stays reachable (1/2 ok)
	if err := st.IngestReport(ctx, proto.ProbeReport{
		ProbeID: "sla-1", Region: "eu-1", SentAt: now,
		Samples: []proto.Sample{{ComponentID: "cloud:site", Kind: "service", Source: sla.SourceService, SlotAt: slot, ObservedAt: now, IntervalSec: 60, Reachable: false, ErrorCode: "timeout"}},
	}, "hub", now, true); err != nil {
		t.Fatal(err)
	}
	if err := st.IngestReport(ctx, proto.ProbeReport{
		ProbeID: "sla-2", Region: "eu-2", SentAt: now,
		Samples: []proto.Sample{{ComponentID: "cloud:site", Kind: "service", Source: sla.SourceService, SlotAt: slot, ObservedAt: now, IntervalSec: 60, Reachable: true, LatencyMs: 42}},
	}, "hub", now, true); err != nil {
		t.Fatal(err)
	}

	resp, err := st.BuildStatusResponse(ctx, now, "cloud", "sla-1", observers, 3*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Quorum.Mode != "quorum" || resp.Quorum.HealthyCount != 2 {
		t.Fatalf("expected active quorum 2/2, got %+v", resp.Quorum)
	}
	if len(resp.Components) != 1 || resp.Components[0].Status != sla.StatusOK || resp.Components[0].ID != "site" {
		t.Fatalf("expected reachable site with public id 'site', got %+v", resp.Components)
	}

	// Both hubs confirm a failing slot, but one transient failure does not lower the badge.
	now2 := now.Add(time.Minute)
	slot2 := now2.Truncate(time.Minute)
	for _, id := range []string{"sla-1", "sla-2"} {
		if err := st.IngestReport(ctx, proto.ProbeReport{
			ProbeID: id, Region: "eu", SentAt: now2,
			Samples: []proto.Sample{{ComponentID: "cloud:site", Kind: "service", Source: sla.SourceService, SlotAt: slot2, ObservedAt: now2, IntervalSec: 60, Reachable: false, ErrorCode: "http_503"}},
		}, "hub", now2, true); err != nil {
			t.Fatal(err)
		}
	}
	resp2, err := st.BuildStatusResponse(ctx, now2, "cloud", "sla-1", observers, 3*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if resp2.Components[0].Status != sla.StatusOK || resp2.Components[0].QuorumSummary != "2/2 down" {
		t.Fatalf("expected one confirmed failure to retain healthy badge, got %+v", resp2.Components[0])
	}

	// Peer sla-2 goes stale -> fallback_single mode requires 2 consecutive fails before alerting
	now3 := now.Add(5 * time.Minute)
	slot3 := now3.Truncate(time.Minute)
	if err := st.UpsertConfigTargets(ctx, "cloud", []config.TargetConfig{
		{ComponentID: "cloud:api", PublicID: "api", Project: "cloud", Kind: "service", Name: "Cloud API", ProbeType: "http", URL: "https://api.example.invalid/", IntervalSec: 60},
	}, now3); err != nil {
		t.Fatal(err)
	}
	if err := st.IngestReport(ctx, proto.ProbeReport{
		ProbeID: "sla-1", Region: "eu-1", SentAt: now3,
		Samples: []proto.Sample{{ComponentID: "cloud:api", Kind: "service", Source: sla.SourceService, SlotAt: slot3, ObservedAt: now3, IntervalSec: 60, Reachable: false, ErrorCode: "http_502"}},
	}, "hub", now3, true); err != nil {
		t.Fatal(err)
	}
	resp3, err := st.BuildStatusResponse(ctx, now3, "cloud", "sla-1", observers, 3*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if resp3.Quorum.Mode != "fallback_single" {
		t.Fatalf("expected fallback_single when peer stale, got %s", resp3.Quorum.Mode)
	}
	tr1, err := st.ReconcileTransitions(ctx, resp3, now3, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, tr := range tr1 {
		if tr.ComponentID == "cloud:api" {
			t.Fatal("expected single fail in fallback_single not to alert immediately")
		}
	}
	for _, delay := range []time.Duration{time.Second, 10 * time.Second, 30 * time.Second} {
		if repeated, err := st.ReconcileTransitions(ctx, resp3, now3.Add(delay), time.Minute); err != nil || len(repeated) != 0 {
			t.Fatalf("reconciling the same failing slot must not alert: %+v, %v", repeated, err)
		}
	}

	// The second failing slot is degraded; only one degraded slot has been seen by reconciliation.
	now4 := now3.Add(time.Minute)
	if err := st.IngestReport(ctx, proto.ProbeReport{
		ProbeID: "sla-1", Region: "eu-1", SentAt: now4,
		Samples: []proto.Sample{{ComponentID: "cloud:api", Kind: "service", Source: sla.SourceService, SlotAt: now4.Truncate(time.Minute), ObservedAt: now4, IntervalSec: 60, ErrorCode: "http_502"}},
	}, "hub", now4, true); err != nil {
		t.Fatal(err)
	}
	resp4, err := st.BuildStatusResponse(ctx, now4, "cloud", "sla-1", observers, 3*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	tr2, err := st.ReconcileTransitions(ctx, resp4, now4, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if got := resp4.Components[0]; got.ID != "api" || got.Status != sla.StatusDegraded || len(tr2) != 0 {
		t.Fatalf("second slot: got %s with alerts %+v; want degraded and no alert yet", got.Status, tr2)
	}
	now5 := now4.Add(time.Minute)
	if err := st.IngestReport(ctx, proto.ProbeReport{
		ProbeID: "sla-1", Region: "eu-1", SentAt: now5,
		Samples: []proto.Sample{{ComponentID: "cloud:api", Kind: "service", Source: sla.SourceService, SlotAt: now5.Truncate(time.Minute), ObservedAt: now5, IntervalSec: 60, ErrorCode: "http_502"}},
	}, "hub", now5, true); err != nil {
		t.Fatal(err)
	}
	resp5, err := st.BuildStatusResponse(ctx, now5, "cloud", "sla-1", observers, 3*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	tr3, err := st.ReconcileTransitions(ctx, resp5, now5, time.Minute)
	if err != nil || len(tr3) != 1 || tr3[0].ComponentID != "cloud:api" || tr3[0].NewStatus != sla.StatusDown {
		t.Fatalf("third slot: alerts=%+v err=%v; want one down alert for cloud:api", tr3, err)
	}
}

func TestPeerSyncAndBridgePreservation(t *testing.T) {
	ctx := context.Background()
	st1 := openTestStore(t)
	st2 := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 10, 0, time.UTC)

	reachable := true
	if err := st1.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{{
		ComponentID: "node:eu-1", Name: "eu-1", NodeCode: "eu-1", Country: " de ",
		OperatorStatus: "active", CapacityState: "open", Configured: true,
		LastCheckedAt: &now, Reachable: &reachable, LatencyMs: 12,
	}}, now); err != nil {
		t.Fatal(err)
	}
	if err := st1.UpsertConfigTargets(ctx, "main", []config.TargetConfig{
		{ComponentID: "main:site", PublicID: "site", Project: "main", Kind: "service", Name: "Main site", ProbeType: "http", URL: "https://example.invalid/", IntervalSec: 60},
	}, now); err != nil {
		t.Fatal(err)
	}
	if err := st1.IngestReport(ctx, proto.ProbeReport{
		ProbeID: "sla-1", Region: "eu-1", SentAt: now,
		Samples: []proto.Sample{{ComponentID: "main:site", Kind: "service", Source: sla.SourceService, SlotAt: now.Truncate(time.Minute), ObservedAt: now, IntervalSec: 60, Reachable: true, LatencyMs: 30}},
	}, "hub", now, true); err != nil {
		t.Fatal(err)
	}

	records, nextCursor, err := st1.ListOutboxAfter(ctx, 0, 100)
	if err != nil || len(records) < 2 {
		t.Fatalf("expected outbox records, got %d err=%v", len(records), err)
	}

	if err := st2.UpsertConfigTargets(ctx, "main", []config.TargetConfig{
		{ComponentID: "main:site", PublicID: "site", Project: "main", Kind: "service", Name: "Main site", ProbeType: "http", URL: "https://example.invalid/", IntervalSec: 60},
	}, now); err != nil {
		t.Fatal(err)
	}
	applied, err := st2.ApplyPeerSync(ctx, "sla-1", "eu-1", nextCursor, records, now)
	if err != nil {
		t.Fatal(err)
	}
	if applied != len(records) {
		t.Fatalf("expected %d applied, got %d", len(records), applied)
	}

	cloudResp, err := st2.BuildStatusResponse(ctx, now, "cloud", "sla-2", nil, 3*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(cloudResp.Components) != 1 || cloudResp.Components[0].NodeCode != "eu-1" || cloudResp.Components[0].Country != "DE" || cloudResp.Components[0].ID != "" {
		t.Fatalf("expected synced bridge node in cloud project with hidden internal ID, got %+v", cloudResp.Components)
	}

	mainResp, err := st2.BuildStatusResponse(ctx, now, "main", "sla-2", nil, 3*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(mainResp.Components) != 1 || mainResp.Components[0].ID != "site" || mainResp.Components[0].Status != sla.StatusOK {
		t.Fatalf("expected isolated main project with public id 'site', got %+v", mainResp.Components)
	}
}

func TestBuildStatusResponseAllProjects(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 10, 0, time.UTC)
	// Insert out of order and reuse public IDs across projects.
	if err := st.UpsertConfigTargets(ctx, "main", []config.TargetConfig{
		{ComponentID: "dns:resolver", PublicID: "dns:already-prefixed", Project: "dns", Kind: "service", Name: "A DNS resolver"},
		{ComponentID: "cloud:site", PublicID: "site", Project: "cloud", Kind: "service", Name: "B Cloud site"},
		{ComponentID: "main:site", PublicID: "site", Project: "main", Kind: "service", Name: "C Main site"},
	}, now); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{
		{ComponentID: "node:eu-1", Name: "A EU-1", NodeCode: "eu-1"},
		{ComponentID: "node:retired", Name: "Retired", NodeCode: "retired", OperatorStatus: "closed"},
	}, now); err != nil {
		t.Fatal(err)
	}
	peers := []config.ProbePeer{{ID: "sla-1", Role: "hub"}, {ID: "sla-2", Role: "hub"}}
	if err := st.TouchObserver(ctx, peers[0].ID, "eu-1", "hub", "ok", 0, now); err != nil {
		t.Fatal(err)
	}
	resp, err := st.BuildStatusResponse(ctx, now, "  AlL  ", peers[0].ID, peers, time.Minute)
	want := []struct{ project, kind, id, nodeCode string }{
		{"main", "service", "main:site", ""},
		{"cloud", "service", "cloud:site", ""},
		{"cloud", "node", "", ""},
		{"dns", "service", "dns:resolver", ""},
	}
	if err != nil || resp.Project != "all" || len(resp.Components) != len(want) {
		t.Fatalf("all-project response: project=%q, components=%d, err=%v", resp.Project, len(resp.Components), err)
	}
	for i, w := range want {
		got := resp.Components[i]
		if got.Project != w.project || got.Kind != w.kind || got.ID != w.id || got.NodeCode != w.nodeCode {
			t.Errorf("component %d: project=%q kind=%q ID=%q nodeCode=%q; want %+v", i, got.Project, got.Kind, got.ID, got.NodeCode, w)
		}
	}
	if q := resp.Quorum; q.ObserverCount != 2 || q.HealthyCount != 1 || len(q.Observers) != 2 ||
		q.Observers[0].ProbeID != "sla-1" || !q.Observers[0].Self || q.Observers[1].ProbeID != "sla-2" {
		t.Fatalf("expected one shared observer list, got %+v", q)
	}
	for _, scope := range []struct{ project, publicID string }{{"main", "site"}, {"dns", "dns:already-prefixed"}} {
		single, err := st.BuildStatusResponse(ctx, now, scope.project, peers[0].ID, peers, time.Minute)
		if err != nil || single.Project != scope.project || len(single.Components) != 1 || single.Components[0].ID != scope.publicID {
			t.Fatalf("single project %q: project=%q components=%+v err=%v", scope.project, single.Project, single.Components, err)
		}
		if !reflect.DeepEqual(single.Quorum, resp.Quorum) {
			t.Errorf("single project %q quorum=%+v; want shared quorum %+v", scope.project, single.Quorum, resp.Quorum)
		}
	}
}

func TestBuildStatusResponseAllProjectsAvoidsServiceIDCollisions(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 10, 0, time.UTC)
	if err := st.UpsertConfigTargets(ctx, "main", []config.TargetConfig{
		{ComponentID: "main:website", PublicID: "site", Kind: "service", Name: "A Website"},
		{ComponentID: "main:blocker", PublicID: "main:site", Kind: "service", Name: "B Blocker"},
		{ComponentID: "main:main:site", PublicID: "main:main:site", Kind: "service", Name: "C Prefixed blocker"},
		{ComponentID: "main:site", PublicID: "main:site", Kind: "service", Name: "D Site"},
	}, now); err != nil {
		t.Fatal(err)
	}
	peers := []config.ProbePeer{{ID: "sla-1"}, {ID: "sla-2"}, {ID: "sla-2"}, {ID: ""}, {ID: "origin-bridge"}}
	for _, peer := range peers[:2] {
		if err := st.TouchObserver(ctx, peer.ID, "eu", "hub", "ok", 0, now); err != nil {
			t.Fatal(err)
		}
	}
	resp, err := st.BuildStatusResponse(ctx, now, "all", peers[0].ID, peers, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if q := resp.Quorum; q.Mode != "quorum" || q.ObserverCount != 2 || q.HealthyCount != 2 || len(q.Observers) != 2 {
		t.Errorf("duplicate and non-direct observers skewed quorum: %+v", q)
	}
	// The last service needs a suffix because both its internal ID and the
	// project-prefixed fallback have already been claimed.
	wantIDs := []string{"main:site", "main:blocker", "main:main:site", "main:main:site:2"}
	if len(resp.Components) != len(wantIDs) {
		t.Fatalf("got %d components; want %d", len(resp.Components), len(wantIDs))
	}
	for i, want := range wantIDs {
		if got := resp.Components[i].ID; got != want {
			t.Errorf("component %d ID = %q; want %q", i, got, want)
		}
	}
}

func TestDirectBridgeTargetsPeerSyncAndQuorumDuringOriginOutage(t *testing.T) {
	ctx := context.Background()
	st1, st2 := openTestStore(t), openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 10, 0, time.UTC)
	observers := []config.ProbePeer{{ID: "sla-1", Region: "eu-1", Role: "hub"}, {ID: "sla-2", Region: "eu-2", Role: "hub"}}
	st1.SetExpectedObservers("sla-1", observers, 3*time.Minute)
	st2.SetExpectedObservers("sla-2", observers, 3*time.Minute)
	originReachable := true
	node := BridgeNode{
		ComponentID: "node:eu-1", NodeCode: "eu-1", Name: "EU 1", OperatorStatus: "active", CapacityState: "open",
		ProbeType: "http", ProbeURL: "https://8.8.8.8/old/health", Configured: true,
		LastCheckedAt: &now, Reachable: &originReachable,
	}
	upsert := func(at time.Time) {
		t.Helper()
		if err := st1.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, at); err != nil {
			t.Fatal(err)
		}
	}
	syncPeer := func(src, dst *Store, peer config.ProbePeer, at time.Time) {
		t.Helper()
		cursor, err := dst.PeerCursor(ctx, peer.ID)
		if err != nil {
			t.Fatal(err)
		}
		records, next, err := src.ListOutboxAfter(ctx, cursor, 100)
		if err != nil {
			t.Fatal(err)
		}
		if applied, err := dst.ApplyPeerSync(ctx, peer.ID, peer.Region, next, records, at); err != nil || applied != len(records) {
			t.Fatalf("sync %s: applied %d of %d, err=%v", peer.ID, applied, len(records), err)
		}
	}
	checkTarget := func(st *Store) {
		t.Helper()
		targets, err := st.ListBridgeProbeTargets(ctx)
		if err != nil || len(targets) != 1 {
			t.Fatalf("expected one cached target, got %+v, %v", targets, err)
		}
		if got := targets[0]; got.ComponentID != node.ComponentID || got.URL != node.ProbeURL || got.Kind != "node" || got.ProbeType != "http" || got.Project != "cloud" || got.IntervalSec != 60 {
			t.Fatalf("unexpected target: %+v", got)
		}
	}
	ingest := func(st *Store, observer config.ProbePeer, at time.Time, up bool) {
		t.Helper()
		targets, err := st.ListBridgeProbeTargets(ctx)
		if err != nil || len(targets) != 1 {
			t.Fatalf("cannot probe targets: %+v, %v", targets, err)
		}
		target := targets[0]
		errCode := ""
		if !up {
			errCode = "http_503"
		}
		if err := st.IngestReport(ctx, proto.ProbeReport{
			ProbeID: observer.ID, Region: observer.Region, SentAt: at,
			Samples: []proto.Sample{{ComponentID: target.ComponentID, Kind: target.Kind, Source: sla.SourceWings,
				SlotAt: at.Truncate(time.Minute), ObservedAt: at, IntervalSec: target.IntervalSec, Reachable: up, ErrorCode: errCode}},
		}, "hub", at, true); err != nil {
			t.Fatal(err)
		}
	}
	status := func(st *Store, observer config.ProbePeer, at time.Time) StatusResponseExt {
		t.Helper()
		resp, err := st.BuildStatusResponse(ctx, at, "cloud", observer.ID, observers, 3*time.Minute)
		if err != nil || len(resp.Components) != 1 {
			t.Fatalf("expected status for one node: %+v, %v", resp, err)
		}
		return resp
	}

	upsert(now)
	syncPeer(st1, st2, observers[0], now)
	checkTarget(st2)
	if resp := status(st2, observers[1], now); resp.Components[0].QuorumSummary != "" {
		t.Fatalf("direct node must not inherit an origin vote: %+v", resp.Components[0])
	}
	// Change only the URL within the same minute. The new outbox event must reach the peer.
	node.ProbeURL = "https://8.8.8.8/new/health"
	upsert(now.Add(time.Second))
	syncPeer(st1, st2, observers[0], now.Add(time.Second))
	checkTarget(st2)

	// The origin is now unavailable: no further roster writes, but both hubs keep probing cached targets.
	for i, want := range []struct{ state, summary string }{{sla.StatusOK, "1/2 ok"}, {sla.StatusOK, "2/2 down"}} {
		at := now.Add(time.Duration(i+1) * time.Minute)
		ingest(st1, observers[0], at, false)
		ingest(st2, observers[1], at, i == 0)
		syncPeer(st1, st2, observers[0], at)
		syncPeer(st2, st1, observers[1], at)
		for j, st := range []*Store{st1, st2} {
			resp := status(st, observers[j], at)
			if comp := resp.Components[0]; resp.Quorum.Mode != "quorum" || resp.Quorum.HealthyCount != 2 || comp.Status != want.state || comp.QuorumSummary != want.summary {
				t.Fatalf("unexpected direct quorum at %s: %+v (%+v)", at, comp, resp.Quorum)
			}
		}
	}
	// If the peer also stops reporting, the local hub requires two consecutive failures to alert.
	for i := range 2 {
		at := now.Add(time.Duration(6+i) * time.Minute)
		ingest(st1, observers[0], at, false)
		resp := status(st1, observers[0], at)
		if resp.Quorum.Mode != "fallback_single" || resp.Components[0].QuorumSummary != "1/2 down" {
			t.Fatalf("unexpected fallback status: %+v", resp)
		}
		transitions, err := st1.ReconcileTransitions(ctx, resp, at, time.Minute)
		if err != nil || len(transitions) != i || (i == 1 && transitions[0].NewStatus != sla.StatusDown) {
			t.Fatalf("attempt %d: unexpected transitions %+v, %v", i+1, transitions, err)
		}
	}

	// Roster metadata still propagates independently of direct probe samples.
	for i, state := range []string{"maintenance", "broken", "active"} {
		at := now.Add(time.Duration(10+i) * time.Minute)
		node.OperatorStatus, node.CapacityState, node.WingsHold = state, "full", true
		upsert(at)
		ingest(st2, observers[1], at, true)
		syncPeer(st1, st2, observers[0], at)
		comp := status(st2, observers[1], at).Components[0]
		if comp.NodeState != state || comp.Capacity != "full" {
			t.Fatalf("node metadata did not sync: %+v", comp)
		}
		if state == "active" && (comp.Status != sla.StatusDegraded || comp.StatusReason != "wings_hold") {
			t.Fatalf("expected synced Wings hold on reachable node, got %+v", comp)
		}
		checkTarget(st2)
	}
}

func TestBridgeProbeTargetsFiltersAndInvalidPeerURL(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{
		{ComponentID: "node:tcp", ProbeType: "tcp", ProbeURL: "8.8.8.8:443", IntervalSec: 120, Configured: true},
		{ComponentID: "node:legacy", Configured: true},
		{ComponentID: "node:empty-url", ProbeType: "http", Configured: true},
		{ComponentID: "node:unconfigured", ProbeType: "http", ProbeURL: "https://8.8.8.8/health"},
		{ComponentID: "node:closed", OperatorStatus: "closed", ProbeType: "http", ProbeURL: "https://8.8.8.8/health", Configured: true},
		{ComponentID: "node:inactive", OperatorStatus: "inactive", ProbeType: "http", ProbeURL: "https://8.8.8.8/health", Configured: true},
		{ComponentID: "node:cached-private", ProbeType: "http", ProbeURL: "http://127.0.0.1/health", Configured: true},
		{ComponentID: "node:cached-wrong-path", ProbeType: "http", ProbeURL: "https://8.8.8.8/not-health", Configured: true},
	}, now); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertConfigTargets(ctx, "cloud", []config.TargetConfig{{ComponentID: "node:fixed", Kind: "node", ProbeType: "http", URL: "https://8.8.8.8/health"}}, now); err != nil {
		t.Fatal(err)
	}
	records := []proto.SyncRecord{
		{Kind: "target", CreatedAt: now, PayloadJSON: `{"componentId":"node:invalid","probeType":"http","probeUrl":"ftp://8.8.8.8/health","configured":true}`},
		{Kind: "target", CreatedAt: now, PayloadJSON: `{"componentId":"node:private","probeType":"http","probeUrl":"http://127.0.0.1/health","configured":true}`},
		{Kind: "target", CreatedAt: now, PayloadJSON: `{"componentId":"node:wrong-path","probeType":"http","probeUrl":"https://8.8.8.8/?q=/health","configured":true}`},
		{Kind: "target", CreatedAt: now, PayloadJSON: `{"componentId":"node:peer-tcp","probeType":"tcp","probeUrl":"8.8.8.8:443","configured":true}`},
		{Kind: "target", CreatedAt: now, PayloadJSON: `{"componentId":"node:peer","probeType":"http","probeUrl":"https://8.8.8.8/wings/health","intervalSec":120,"configured":true}`},
	}
	if applied, err := st.ApplyPeerSync(ctx, "sla-2", "eu-2", int64(len(records)), records, now); err != nil || applied != 1 {
		t.Fatalf("expected only the valid peer target to be applied, got %d, %v", applied, err)
	}
	targets, err := st.ListBridgeProbeTargets(ctx)
	if err != nil || len(targets) != 1 {
		t.Fatalf("expected only valid direct HTTP target, got %+v, %v", targets, err)
	}
	if got := targets[0]; got.ComponentID != "node:peer" || got.IntervalSec != 120 || got.URL != "https://8.8.8.8/wings/health" {
		t.Fatalf("unexpected target: %+v", got)
	}
}

func TestQuorumDefersLoneFailureUntilPeerVote(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	st.policy.NodeInterval = time.Minute
	base := time.Date(2026, 12, 13, 12, 0, 10, 0, time.UTC)
	peers := []config.ProbePeer{{ID: "sla-1", Region: "eu-1", Role: "hub"}, {ID: "sla-2", Region: "eu-2", Role: "hub"}}
	st.SetExpectedObservers("sla-1", peers, 3*time.Minute)
	node := BridgeNode{ComponentID: "node:eu-1", Name: "EU-1", Configured: true, ProbeType: "http", ProbeURL: "https://8.8.8.8/health"}
	// A legacy origin vote already in the migration slot is not a direct hub vote.
	legacy := node
	legacy.ProbeType, legacy.ProbeURL = "bridge", ""
	legacy.LastCheckedAt = &base
	legacy.Reachable = new(bool)
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{legacy}, base); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, base); err != nil {
		t.Fatal(err)
	}
	for _, peer := range peers {
		if err := st.TouchObserver(ctx, peer.ID, peer.Region, peer.Role, "ok", 0, base); err != nil {
			t.Fatal(err)
		}
	}
	vote := func(peer config.ProbePeer, observedAt, receiveAt time.Time, reachable bool) {
		t.Helper()
		if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: peer.ID, Region: peer.Region, Samples: []proto.Sample{{
			ComponentID: node.ComponentID, Kind: "node", Source: sla.SourceWings, SlotAt: observedAt.Truncate(time.Minute),
			ObservedAt: observedAt, IntervalSec: 60, Reachable: reachable,
		}}}, "hub", receiveAt, true); err != nil {
			t.Fatal(err)
		}
	}
	check := func(at time.Time, wantStatus, wantSummary string, wantAlerts int) {
		t.Helper()
		resp, err := st.BuildStatusResponse(ctx, at, "cloud", peers[0].ID, peers, 3*time.Minute)
		if err != nil || resp.Quorum.Mode != "quorum" || len(resp.Components) != 1 {
			t.Fatalf("unexpected status response: %+v, %v", resp, err)
		}
		if got := resp.Components[0]; got.Status != wantStatus || got.QuorumSummary != wantSummary {
			t.Fatalf("at %s: got %s, %q; want %s, %q", at, got.Status, got.QuorumSummary, wantStatus, wantSummary)
		}
		if alerts, err := st.ReconcileTransitions(ctx, resp, at, 0); err != nil || len(alerts) != wantAlerts {
			t.Fatalf("at %s: got alerts %+v, err=%v; want %d", at, alerts, err, wantAlerts)
		}
	}
	vote(peers[0], base, base, false)
	check(base, sla.StatusUnknown, "", 0) // The first slot has only an unconfirmed failure.
	vote(peers[1], base.Add(5*time.Second), base.Add(10*time.Second), true)
	check(base.Add(10*time.Second), sla.StatusOK, "1/2 ok", 0)

	next := base.Add(time.Minute)
	vote(peers[0], next, next, false)
	check(next, sla.StatusOK, "1/2 ok", 0) // Hold the previous confirmed status.
	// Peer ticks in the next slot instead; down votes in different slots do not combine.
	peerNext := next.Add(time.Minute)
	vote(peers[1], peerNext, peerNext, false)
	check(peerNext, sla.StatusOK, "1/2 ok", 0)
	vote(peers[0], peerNext.Add(5*time.Second), peerNext.Add(20*time.Second), false)
	check(peerNext.Add(20*time.Second), sla.StatusOK, "2/2 down", 0) // One confirmed failing slot is held as a transient.
	vote(peers[0], peerNext.Add(time.Minute), peerNext.Add(time.Minute), false)
	check(peerNext.Add(time.Minute), sla.StatusOK, "2/2 down", 0) // Quorum confirmation is visible while current status keeps the transient spike.
}

func TestBridgeClosureSyncDuringAsymmetricOriginOutage(t *testing.T) {
	ctx := context.Background()
	st1, st2 := openTestStore(t), openTestStore(t)
	base := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	node := BridgeNode{ComponentID: "node:eu-1", Project: "cloud", Name: "EU-1", NodeCode: "eu-1", Country: "JP", Configured: true, ProbeType: "http", ProbeURL: "https://8.8.8.8/health", IntervalSec: 90}
	poll := func(st *Store, at time.Time, nodes ...BridgeNode) {
		t.Helper()
		if err := st.UpsertBridgeNodes(ctx, "cloud", nodes, at); err != nil {
			t.Fatal(err)
		}
	}
	outbox := func(after int64) ([]proto.SyncRecord, int64) {
		t.Helper()
		recs, next, err := st1.ListOutboxAfter(ctx, after, 100)
		if err != nil {
			t.Fatal(err)
		}
		return recs, next
	}
	apply := func(records []proto.SyncRecord, next int64, want int) {
		t.Helper()
		if applied, err := st2.ApplyPeerSync(ctx, "sla-1", "eu-1", next, records, base.Add(time.Minute)); err != nil || applied != want {
			t.Fatalf("applied %d records, want %d, err=%v", applied, want, err)
		}
	}
	checkTargets := func(want int, wantURL string) {
		t.Helper()
		targets, err := st2.ListBridgeProbeTargets(ctx)
		if err != nil || len(targets) != want || (want > 0 && (targets[0].URL != wantURL || targets[0].Country != "JP")) {
			t.Fatalf("got targets %+v, %v; want count %d and URL %q", targets, err, want, wantURL)
		}
	}

	poll(st1, base, node)
	local := node
	local.ProbeURL = "https://8.8.8.8/already-updated/health"
	poll(st2, base.Add(500*time.Millisecond), local)
	// st2 then loses origin access, but its peer link stays up. The first peer write predates its local poll.
	recs, cursor := outbox(0)
	apply(recs, cursor, 0)
	checkTargets(1, local.ProbeURL)

	// Both newer transitions arrive in a single sync batch, well after their origin timestamps.
	refreshed := base.Add(time.Second)
	closedAt := refreshed.Add(time.Second)
	poll(st1, refreshed, node)
	poll(st1, closedAt)
	poll(st1, closedAt.Add(time.Second)) // No duplicate tombstone for an already closed node.
	recs, cursor = outbox(cursor)
	if len(recs) != 2 || recs[1].Kind != "target" || !recs[1].CreatedAt.Equal(closedAt) {
		t.Fatalf("expected refresh and exactly one closure target event, got %+v", recs)
	}
	apply(recs, cursor, 2)
	checkTargets(0, "")
	var tombstone BridgeNode
	if err := json.Unmarshal([]byte(recs[1].PayloadJSON), &tombstone); err != nil || tombstone.OperatorStatus != "closed" || tombstone.Country != "JP" || tombstone.ProbeType != node.ProbeType || tombstone.ProbeURL != node.ProbeURL || tombstone.IntervalSec != node.IntervalSec || tombstone.Configured != node.Configured {
		t.Fatalf("closure did not preserve direct probe metadata: %+v, err=%v", tombstone, err)
	}
	var opStatus, updatedAt, probeType, url, country string
	var intervalSec int
	var configured bool
	if err := st2.db.QueryRow(`SELECT operator_status, updated_at, probe_type, target_url, interval_sec, configured, country FROM components WHERE component_id = ?`, node.ComponentID).
		Scan(&opStatus, &updatedAt, &probeType, &url, &intervalSec, &configured, &country); err != nil || opStatus != "closed" || country != "JP" || updatedAt != formatTime(closedAt) || probeType != node.ProbeType || url != node.ProbeURL || intervalSec != node.IntervalSec || configured != node.Configured {
		t.Fatalf("synced closure state=%q updated_at=%q probe=%q %q %d configured=%t, err=%v", opStatus, updatedAt, probeType, url, intervalSec, configured, err)
	}
	apply(recs[:1], cursor, 0) // Replay an older active version after receiving its closure.
	checkTargets(0, "")

	// Reopening with the same URL in the same minute still produces a newer event.
	poll(st1, closedAt.Add(2*time.Second), node)
	reopened, next := outbox(cursor)
	apply(reopened, next, 1)
	checkTargets(1, node.ProbeURL)
	apply(recs[1:], next, 0) // A stale tombstone cannot close a newer active node.
	checkTargets(1, node.ProbeURL)
}

func TestCachedBridgeTargetsAndPeerSyncDoNotResolveHostnames(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	var dnsCalls atomic.Int32
	old := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
			dnsCalls.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	t.Cleanup(func() { net.DefaultResolver = old })

	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{
		{ComponentID: "node:a", ProbeType: "http", ProbeURL: "https://unresolved-a.invalid/health", Configured: true},
		{ComponentID: "node:b", ProbeType: "http", ProbeURL: "https://unresolved-b.invalid/wings/health", Configured: true},
		{ComponentID: "node:private", ProbeType: "http", ProbeURL: "http://127.0.0.1/health", Configured: true},
	}, now); err != nil {
		t.Fatal(err)
	}
	bounded, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	records := []proto.SyncRecord{{Kind: "target", CreatedAt: now, PayloadJSON: `{"componentId":"node:c","probeType":"http","probeUrl":"https://unresolved-c.invalid/health","configured":true}`}}
	if applied, err := st.ApplyPeerSync(bounded, "sla-2", "eu-2", 1, records, now); err != nil || applied != 1 {
		t.Fatalf("hostname-based target did not sync: applied=%d, err=%v", applied, err)
	}
	targets, err := st.ListBridgeProbeTargets(bounded)
	if err != nil || len(targets) != 3 || targets[0].ComponentID != "node:a" || targets[1].ComponentID != "node:b" || targets[2].ComponentID != "node:c" {
		t.Fatalf("expected all hostname targets and no literal private target, got %+v, %v", targets, err)
	}
	if calls := dnsCalls.Load(); calls != 0 {
		t.Fatalf("roster paths must not perform DNS lookups, made %d", calls)
	}
}

func TestUnexpectedObserverCannotHideStaleExpectedPeer(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 5, 10, 0, time.UTC)
	peers := []config.ProbePeer{{ID: "sla-1", Region: "eu-1", Role: "hub"}, {ID: "sla-2", Region: "eu-2", Role: "hub"}}
	st.SetExpectedObservers("sla-1", peers, 3*time.Minute)
	node := BridgeNode{ComponentID: "node:test", Configured: true, ProbeType: "http", ProbeURL: "https://8.8.8.8/health"}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, now.Add(-5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := st.TouchObserver(ctx, "sla-2", "eu-2", "hub", "ok", 0, now.Add(-5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := st.TouchObserver(ctx, "unexpected", "other", "probe", "ok", 0, now); err != nil {
		t.Fatal(err)
	}
	if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: "sla-1", Region: "eu-1", Samples: []proto.Sample{{
		ComponentID: node.ComponentID, Kind: "node", Source: sla.SourceWings, SlotAt: now.Truncate(time.Minute), ObservedAt: now, IntervalSec: 60,
	}}}, "hub", now, true); err != nil {
		t.Fatal(err)
	}
	resp, err := st.BuildStatusResponse(ctx, now, "cloud", "sla-1", peers, 3*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Quorum.Mode != "fallback_single" || resp.Quorum.HealthyCount != 1 || resp.Quorum.ObserverCount != 3 {
		t.Fatalf("expected one healthy configured observer and fallback, got %+v", resp.Quorum)
	}
	if len(resp.Components) != 1 || resp.Components[0].Status != sla.StatusUnknown || resp.Components[0].QuorumSummary != "1/2 down" {
		t.Fatalf("fallback should use the remaining hub’s vote, got %+v", resp.Components)
	}
}

func TestPendingDownExcludedFromUptimeAndDailyRollup(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	st.policy.MinCoverageRatio = 0 // The few samples below are enough to show uptime in this fixture.
	now := time.Date(2026, 12, 13, 12, 5, 0, 0, time.UTC)
	peers := []config.ProbePeer{{ID: "sla-1", Region: "eu-1", Role: "hub"}, {ID: "sla-2", Region: "eu-2", Role: "hub"}}
	st.SetExpectedObservers("sla-1", peers, 3*time.Minute)
	node := BridgeNode{ComponentID: "node:test", Configured: true, ProbeType: "http", ProbeURL: "https://8.8.8.8/health"}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, now.Add(-24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	vote := func(peer config.ProbePeer, slot time.Time, reachable bool) {
		t.Helper()
		at := slot.Add(time.Second)
		if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: peer.ID, Region: peer.Region, Samples: []proto.Sample{{
			ComponentID: node.ComponentID, Kind: "node", Source: sla.SourceWings, SlotAt: slot, ObservedAt: at, IntervalSec: 60, Reachable: reachable,
		}}}, "hub", at, true); err != nil {
			t.Fatal(err)
		}
	}
	vote(peers[0], now.Add(-24*time.Hour), true) // The cadence covers the full 24-hour window.
	vote(peers[1], now.Add(-2*time.Minute), true)
	vote(peers[0], now.Add(-time.Minute), false)

	check := func(want24hObserved, wantDayDown int64, wantFullUptime bool) {
		t.Helper()
		resp, err := st.BuildStatusResponse(ctx, now, "cloud", peers[0].ID, peers, 3*time.Minute)
		if err != nil || resp.Quorum.Mode != "quorum" || len(resp.Components) != 1 {
			t.Fatalf("unexpected status: %+v, %v", resp, err)
		}
		comp := resp.Components[0]
		uptime := comp.Uptime[sla.Window24h]
		if coverage := comp.Coverage[sla.Window24h]; coverage.ObservedSeconds != want24hObserved || uptime == nil || (*uptime == 100) != wantFullUptime {
			t.Fatalf("unexpected 24h uptime or coverage: uptime=%v coverage=%+v", uptime, coverage)
		}
		band := comp.Days[len(comp.Days)-1]
		if band.Uptime == nil || (*band.Uptime == 100) != wantFullUptime {
			t.Fatalf("unexpected current-day band: %+v", band)
		}
		if err := st.RollupDailyWithQuorum(ctx, now, peers, 3*time.Minute, 1); err != nil {
			t.Fatal(err)
		}
		var up, down int64
		if err := st.db.QueryRow(`SELECT ok_sec, down_sec FROM sla_daily_v2 WHERE component_id = ? AND day = ?`, node.ComponentID, now.Format(time.DateOnly)).Scan(&up, &down); err != nil || up != 60 || down != wantDayDown {
			t.Fatalf("unexpected persisted rollup: up=%d down=%d, err=%v", up, down, err)
		}
	}
	check(120, 0, true)
	vote(peers[1], now.Add(-time.Minute), false)
	check(180, 60, false)
}

func TestFutureSkewedTargetDoesNotBlockGenuineClosure(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 5, 0, 0, time.UTC)
	node := BridgeNode{ComponentID: "node:test", Configured: true, ProbeType: "http", ProbeURL: "https://8.8.8.8/health"}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	future := proto.SyncRecord{Kind: "target", CreatedAt: now.Add(5 * time.Minute), PayloadJSON: `{"componentId":"node:test","probeType":"http","probeUrl":"https://1.1.1.1/health","configured":true}`}
	if applied, err := st.ApplyPeerSync(ctx, "sla-2", "eu-2", 1, []proto.SyncRecord{future}, now); err != nil || applied != 0 {
		t.Fatalf("excessively future-dated target was not ignored: applied=%d, err=%v", applied, err)
	}
	targets, err := st.ListBridgeProbeTargets(ctx)
	if err != nil || len(targets) != 1 || targets[0].URL != node.ProbeURL {
		t.Fatalf("future event altered the current target: %+v, %v", targets, err)
	}
	closure := proto.SyncRecord{Kind: "target", CreatedAt: now, PayloadJSON: `{"componentId":"node:test","operatorStatus":"closed","probeType":"bridge"}`}
	if applied, err := st.ApplyPeerSync(ctx, "sla-2", "eu-2", 2, []proto.SyncRecord{closure}, now.Add(time.Second)); err != nil || applied != 1 {
		t.Fatalf("genuine closure did not apply: applied=%d, err=%v", applied, err)
	}
	if targets, err = st.ListBridgeProbeTargets(ctx); err != nil || len(targets) != 0 {
		t.Fatalf("genuine closure did not remove target: %+v, %v", targets, err)
	}
}

func TestSlotQuorumSurvivesPeerRecoveryAndBridgeMigration(t *testing.T) {
	ctx := context.Background()
	peers := []config.ProbePeer{{ID: "sla-1", Role: "hub"}, {ID: "sla-2", Role: "hub"}}
	base := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	for _, legacy := range []bool{false, true} {
		name := "peer recovery"
		if legacy {
			name = "bridge to HTTP migration"
		}
		t.Run(name, func(t *testing.T) {
			st := openTestStore(t)
			st.policy.NodeInterval = time.Minute
			st.policy.MinCoverageRatio = 0
			st.SetExpectedObservers(peers[0].ID, peers, time.Minute)
			direct := BridgeNode{ComponentID: "node:test", Configured: true, ProbeType: "http", ProbeURL: "https://8.8.8.8/health"}
			node := direct
			wantSummary := "1/2 down"
			if legacy {
				node.ProbeType, node.ProbeURL = "bridge", ""
				wantSummary = "1/1 down"
			}
			assertStatus := func(at time.Time, mode, wantStatus string) StatusComponentExt {
				t.Helper()
				resp, err := st.BuildStatusResponse(ctx, at, "cloud", peers[0].ID, peers, time.Minute)
				if err != nil || resp.Quorum.Mode != mode || len(resp.Components) != 1 {
					t.Fatalf("unexpected status mode/components at %s: %+v, %v", at, resp, err)
				}
				got := resp.Components[0]
				if got.Status != wantStatus || got.QuorumSummary != wantSummary {
					t.Fatalf("at %s: got status=%q summary=%q; want %q, %q", at, got.Status, got.QuorumSummary, wantStatus, wantSummary)
				}
				return got
			}
			if legacy {
				for _, peer := range peers {
					if err := st.TouchObserver(ctx, peer.ID, "eu", "hub", "ok", 0, base); err != nil {
						t.Fatal(err)
					}
				}
			}
			for i := range 2 {
				slot := base.Add(time.Duration(i) * time.Minute)
				if legacy {
					node.LastCheckedAt, node.Reachable = &slot, new(bool)
				}
				if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, slot); err != nil {
					t.Fatal(err)
				}
				if !legacy {
					if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: peers[0].ID, Samples: []proto.Sample{{
						ComponentID: node.ComponentID, Source: sla.SourceWings, IntervalSec: 60, SlotAt: slot, ObservedAt: slot,
					}}}, "hub", slot, false); err != nil {
						t.Fatal(err)
					}
					wantStatus := sla.StatusUnknown
					if i == 1 {
						wantStatus = sla.StatusDegraded
					}
					assertStatus(slot, "fallback_single", wantStatus)
					resp, err := st.BuildStatusResponse(ctx, slot, "cloud", peers[0].ID, peers, time.Minute)
					if err != nil {
						t.Fatal(err)
					}
					if alerts, err := st.ReconcileTransitions(ctx, resp, slot, 0); err != nil || len(alerts) != 0 {
						t.Fatalf("fallback slot %d alerts = %+v, err=%v", i, alerts, err)
					}
				}
			}
			// A heartbeat restores quorum without changing either historical probe slot.
			asOf := base.Add(2 * time.Minute)
			for _, peer := range peers {
				if err := st.TouchObserver(ctx, peer.ID, "eu", "hub", "ok", 0, asOf); err != nil {
					t.Fatal(err)
				}
			}
			if legacy {
				if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{direct}, asOf); err != nil {
					t.Fatal(err)
				}
				// A pending direct failure must not invalidate the old bridge slots.
				if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: peers[0].ID, Samples: []proto.Sample{{
					ComponentID: node.ComponentID, Source: sla.SourceWings, IntervalSec: 60, SlotAt: asOf, ObservedAt: asOf,
				}}}, "hub", asOf, false); err != nil {
					t.Fatal(err)
				}
			}
			comp := assertStatus(asOf, "quorum", sla.StatusDegraded)
			band := comp.Days[len(comp.Days)-1]
			coverage := comp.Coverage[sla.Window24h]
			if band.Uptime == nil || *band.Uptime != 0 || coverage.ObservedSeconds != 120 {
				t.Fatalf("historical outage missing from live fold: band=%+v, coverage=%+v", band, coverage)
			}
			if err := st.RollupDailyWithQuorum(ctx, asOf, peers, time.Minute, 1); err != nil {
				t.Fatal(err)
			}
			var down int64
			if err := st.db.QueryRow(`SELECT down_sec FROM sla_daily_v2 WHERE component_id = ? AND day = ?`, node.ComponentID, asOf.Format(time.DateOnly)).Scan(&down); err != nil || down != 120 {
				t.Fatalf("historical down_sec=%d, err=%v; want 120", down, err)
			}
		})
	}
}

func TestOriginVoteCannotDowngradeDirectSlotQuorum(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	st.policy.NodeInterval = time.Minute
	now := time.Date(2026, 12, 13, 12, 0, 10, 0, time.UTC)
	peers := []config.ProbePeer{{ID: "sla-1", Role: "hub"}, {ID: "sla-2", Role: "hub"}}
	st.SetExpectedObservers(peers[0].ID, peers, time.Minute)
	node := BridgeNode{ComponentID: "node:test", ProbeType: "http", ProbeURL: "https://8.8.8.8/health", Configured: true}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, now); err != nil {
		t.Fatal(err)
	}
	if err := st.TouchObserver(ctx, peers[1].ID, "eu", "hub", "ok", 0, now); err != nil {
		t.Fatal(err)
	}
	if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: peers[0].ID, Samples: []proto.Sample{{
		ComponentID: node.ComponentID, Source: sla.SourceWings, SlotAt: now.Truncate(time.Minute), ObservedAt: now, IntervalSec: 60,
	}}}, "hub", now, true); err != nil {
		t.Fatal(err)
	}
	checkPending := func(at time.Time) {
		t.Helper()
		resp, err := st.BuildStatusResponse(ctx, at, "cloud", peers[0].ID, peers, time.Minute)
		if err != nil || resp.Quorum.Mode != "quorum" || len(resp.Components) != 1 ||
			resp.Components[0].Status != sla.StatusUnknown || resp.Components[0].QuorumSummary != "" {
			t.Fatalf("lone direct failure should stay pending: %+v, err=%v", resp, err)
		}
	}
	checkPending(now)

	later := now.Add(5 * time.Second)
	up := true
	node.ProbeType, node.ProbeURL, node.LastCheckedAt, node.Reachable = "bridge", "", &later, &up
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, later); err != nil {
		t.Fatal(err)
	}
	var originSamples, policy, observers, down int
	if err := st.db.QueryRow(`SELECT COUNT(*) FROM raw_probe_samples WHERE component_id = ? AND probe_id = 'origin-bridge' AND slot_at = ?`, node.ComponentID, formatTime(now.Truncate(time.Minute))).Scan(&originSamples); err != nil || originSamples != 1 {
		t.Fatalf("origin votes in direct slot = %d, err=%v; want 1", originSamples, err)
	}
	if err := st.db.QueryRow(`SELECT require_down_quorum, observer_count, down_votes FROM quorum_observations WHERE component_id = ? AND slot_at = ?`,
		node.ComponentID, formatTime(now.Truncate(time.Minute))).Scan(&policy, &observers, &down); err != nil || policy != 1 || observers != 1 || down != 1 {
		t.Fatalf("slot policy=%d observers=%d down=%d, err=%v; want 1, 1, 1", policy, observers, down, err)
	}
	checkPending(later)
}

func TestOriginVoteCannotDowngradeDirectSlotQuorumAcrossEpochs(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	st.policy.NodeInterval = time.Minute
	// The same slot boundary is aligned to both the direct and bridge cadences.
	slot := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	now := slot.Add(10 * time.Second)
	peers := []config.ProbePeer{{ID: "sla-1", Role: "hub"}, {ID: "sla-2", Role: "hub"}}
	st.SetExpectedObservers(peers[0].ID, peers, time.Minute)
	node := BridgeNode{ComponentID: "node:test", ProbeType: "http", ProbeURL: "https://8.8.8.8/health", IntervalSec: 90, Configured: true}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, now); err != nil {
		t.Fatal(err)
	}
	if err := st.TouchObserver(ctx, peers[1].ID, "eu", "hub", "ok", 0, now); err != nil {
		t.Fatal(err)
	}
	if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: peers[0].ID, Samples: []proto.Sample{{
		ComponentID: node.ComponentID, Source: sla.SourceWings, SlotAt: slot, ObservedAt: now, IntervalSec: 90, ErrorCode: "timeout",
	}}}, "hub", now, false); err != nil {
		t.Fatal(err)
	}
	checkPending := func(at time.Time) {
		t.Helper()
		resp, err := st.BuildStatusResponse(ctx, at, "cloud", peers[0].ID, peers, time.Minute)
		if err != nil || resp.Quorum.HealthyCount != 2 || len(resp.Components) != 1 {
			t.Fatalf("expected one component and two healthy observers: components=%d healthy=%d, err=%v", len(resp.Components), resp.Quorum.HealthyCount, err)
		}
		if comp := resp.Components[0]; comp.Status != sla.StatusUnknown || comp.QuorumSummary != "" {
			t.Fatalf("lone direct failure should stay pending: status=%q summary=%q", comp.Status, comp.QuorumSummary)
		}
	}
	checkEpochPolicy := func(interval int) int64 {
		t.Helper()
		var epochID int64
		var policy, observers, down int
		err := st.db.QueryRow(`SELECT q.epoch_id, q.require_down_quorum, q.observer_count, q.down_votes
FROM quorum_observations q JOIN cadence_epochs e ON e.epoch_id = q.epoch_id
WHERE q.component_id = ? AND q.slot_at = ? AND q.source = ? AND e.interval_sec = ? AND e.ended_at IS NULL`,
			node.ComponentID, formatTime(slot), sla.SourceWings, interval).Scan(&epochID, &policy, &observers, &down)
		if err != nil || policy != 1 || observers != 1 || down != 1 {
			t.Fatalf("%ds epoch: slot policy=%d observers=%d down=%d, err=%v; want 1, 1, 1", interval, policy, observers, down, err)
		}
		return epochID
	}
	checkPending(now)
	directEpoch := checkEpochPolicy(90)

	later := now.Add(5 * time.Second)
	up := true
	node.ProbeType, node.ProbeURL, node.IntervalSec = "bridge", "", 60
	node.LastCheckedAt, node.Reachable = &later, &up
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, later); err != nil {
		t.Fatal(err)
	}
	checkPending(later)
	if bridgeEpoch := checkEpochPolicy(60); bridgeEpoch <= directEpoch {
		t.Fatalf("bridge epoch=%d; want newer than direct epoch %d", bridgeEpoch, directEpoch)
	}
}

func TestUnexpectedObserverCannotCastQuorumVote(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	peers := []config.ProbePeer{{ID: "sla-1"}, {ID: "sla-2"}, {ID: "sla-3"}}
	node := BridgeNode{ComponentID: "node:test", Configured: true, ProbeType: "http", ProbeURL: "https://8.8.8.8/health"}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, now); err != nil {
		t.Fatal(err)
	}
	vote := func(id string, at time.Time, up bool) {
		t.Helper()
		if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: id, Samples: []proto.Sample{{
			ComponentID: node.ComponentID, Source: sla.SourceWings, IntervalSec: 60, SlotAt: at, ObservedAt: at, Reachable: up,
		}}}, "hub", at, true); err != nil {
			t.Fatal(err)
		}
	}
	vote("unlisted-old", now, false) // A record on disk from before the allowlist was set.
	st.SetExpectedObservers(peers[0].ID, peers, 3*time.Minute)
	if err := st.TouchObserver(ctx, peers[1].ID, "eu", "hub", "ok", 0, now); err != nil {
		t.Fatal(err)
	}
	vote("unlisted-new", now, true)
	vote(peers[0].ID, now, false)
	check := func(at time.Time, wantStatus, wantSummary string) {
		t.Helper()
		resp, err := st.BuildStatusResponse(ctx, at, "cloud", peers[0].ID, peers, 3*time.Minute)
		if err != nil || len(resp.Components) != 1 || resp.Components[0].Status != wantStatus || resp.Components[0].QuorumSummary != wantSummary {
			t.Fatalf("status with unlisted voters: %+v, err=%v; want %s (%s)", resp.Components, err, wantStatus, wantSummary)
		}
	}
	check(now, sla.StatusUnknown, "")                    // Two healthy expected observers, even if the third is offline.
	check(now.Add(4*time.Minute), sla.StatusUnknown, "") // A pending failure does not become eligible as peers go stale.
	vote(peers[1].ID, now, true)
	check(now, sla.StatusOK, "1/3 ok")
}

func TestFutureSamplesIgnoredAtIngestAndPeerSync(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	peers := []config.ProbePeer{{ID: "sla-1"}, {ID: "sla-2"}}
	st.SetExpectedObservers(peers[0].ID, peers, time.Minute)
	node := BridgeNode{ComponentID: "node:test", Configured: true, ProbeType: "http", ProbeURL: "https://8.8.8.8/health"}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, now); err != nil {
		t.Fatal(err)
	}
	valid := proto.Sample{ComponentID: node.ComponentID, Source: sla.SourceWings, IntervalSec: 60, SlotAt: now, ObservedAt: now, Reachable: true}
	future := valid
	future.ObservedAt = now.Add(2*time.Minute + time.Nanosecond)
	future.Reachable = false
	if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: peers[0].ID, Samples: []proto.Sample{future, valid}}, "hub", now, true); err != nil {
		t.Fatal(err)
	}
	syncRecord := func(sample proto.Sample, createdAt time.Time) proto.SyncRecord {
		t.Helper()
		payload, err := json.Marshal(map[string]any{"probeId": peers[1].ID, "sample": sample})
		if err != nil {
			t.Fatal(err)
		}
		return proto.SyncRecord{Kind: "sample", CreatedAt: createdAt, PayloadJSON: string(payload)}
	}
	if applied, err := st.ApplyPeerSync(ctx, peers[1].ID, "eu", 2, []proto.SyncRecord{
		syncRecord(future, now), syncRecord(valid, future.ObservedAt),
	}, now); err != nil || applied != 0 {
		t.Fatalf("future sample applied: count=%d err=%v", applied, err)
	}
	// A whole-second slot is visible at a fractional asOf within the same second.
	resp, err := st.BuildStatusResponse(ctx, now.Add(500*time.Millisecond), "cloud", peers[0].ID, peers, time.Minute)
	if err != nil || len(resp.Components) != 1 || resp.Components[0].Status != sla.StatusOK || resp.Components[0].QuorumSummary != "1/2 ok" {
		t.Fatalf("future timestamp hid or altered a valid slot: %+v, %v", resp.Components, err)
	}
}

func TestObserverSampleCadenceValidation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		slot     time.Time
		interval int
		phase    int
		wantRows int
	}{
		{"slot beyond two minutes", now.Add(2*time.Minute + time.Nanosecond), 60, 0, 0},
		{"negative interval", now, -1, 0, 0},
		{"negative phase", now, 60, -1, 0},
		{"slot at two minutes and default interval", now.Add(2 * time.Minute), 0, 0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := openTestStore(t)
			sample := proto.Sample{
				ComponentID: "node:test", Source: sla.SourceWings, ObservedAt: now, SlotAt: tc.slot,
				IntervalSec: tc.interval, PhaseSec: tc.phase, Reachable: true,
			}
			if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: "sla-1", Samples: []proto.Sample{sample}}, "hub", now, true); err != nil {
				t.Fatal(err)
			}
			for _, query := range []string{
				`SELECT COUNT(*) FROM raw_probe_samples`, `SELECT COUNT(*) FROM sync_outbox`,
				`SELECT COUNT(*) FROM cadence_epochs`, `SELECT COUNT(*) FROM quorum_observations`,
			} {
				var n int
				if err := st.db.QueryRow(query).Scan(&n); err != nil || n != tc.wantRows {
					t.Fatalf("%s = %d, err=%v; want %d", query, n, err, tc.wantRows)
				}
			}
			if tc.wantRows > 0 {
				var interval int
				if err := st.db.QueryRow(`SELECT interval_sec FROM cadence_epochs`).Scan(&interval); err != nil || interval != 60 {
					t.Fatalf("cadence interval = %d, err=%v; want 60", interval, err)
				}
			}
		})
	}
}

func TestConfigTakeoverResetsBridgeOperatorFields(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	node := BridgeNode{ComponentID: "node:test", OperatorStatus: "broken", CapacityState: "full", WingsHold: true}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, now); err != nil {
		t.Fatal(err)
	}
	takeoverAt := now.Add(time.Minute)
	target := config.TargetConfig{ComponentID: node.ComponentID, Kind: "node", Name: "Static", ProbeType: "http", URL: "https://static.example/health"}
	if err := st.UpsertConfigTargets(ctx, "cloud", []config.TargetConfig{target}, takeoverAt); err != nil {
		t.Fatal(err)
	}
	var origin, status, capacity string
	var hold bool
	if err := st.db.QueryRow(`SELECT source_origin, operator_status, capacity_state, wings_hold FROM components WHERE component_id = ?`, node.ComponentID).
		Scan(&origin, &status, &capacity, &hold); err != nil || origin != "config" || status != "active" || capacity != "" || hold {
		t.Fatalf("after config takeover: origin=%q status=%q capacity=%q hold=%t, err=%v", origin, status, capacity, hold, err)
	}
	var brokenEnd, activeStart string
	if err := st.db.QueryRow(`SELECT ended_at FROM lifecycle_intervals WHERE component_id = ? AND operator_status = 'broken'`, node.ComponentID).
		Scan(&brokenEnd); err != nil || brokenEnd != formatTime(takeoverAt) {
		t.Fatalf("broken interval ended at %q, err=%v; want %s", brokenEnd, err, takeoverAt)
	}
	if err := st.db.QueryRow(`SELECT started_at FROM lifecycle_intervals WHERE component_id = ? AND operator_status = 'active' AND ended_at IS NULL`, node.ComponentID).
		Scan(&activeStart); err != nil || activeStart != formatTime(takeoverAt) {
		t.Fatalf("active interval started at %q, err=%v; want %s", activeStart, err, takeoverAt)
	}
}

func TestConfigTargetOwnershipSurvivesBridgeAndPeerUpdates(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	target := config.TargetConfig{ComponentID: "node:test", Name: "Static", Kind: "node", NodeCode: "test", ProbeType: "http", URL: "https://static.example/health", IntervalSec: 90}
	if err := st.UpsertConfigTargets(ctx, "cloud", []config.TargetConfig{target}, now); err != nil {
		t.Fatal(err)
	}
	node := BridgeNode{ComponentID: target.ComponentID, Project: "cloud", Name: "Bridge", OperatorStatus: "broken", LastCheckedAt: &now, Reachable: new(bool)}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertBridgeNodes(ctx, "cloud", nil, now.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	node.OperatorStatus = "closed"
	payload, err := json.Marshal(node)
	if err != nil {
		t.Fatal(err)
	}
	at := now.Add(time.Minute)
	record := proto.SyncRecord{Kind: "target", CreatedAt: at, PayloadJSON: string(payload)}
	if applied, err := st.ApplyPeerSync(ctx, "sla-2", "eu", 1, []proto.SyncRecord{record}, at); err != nil || applied != 0 {
		t.Fatalf("peer update touched static target: count=%d err=%v", applied, err)
	}
	var source, name, url, status, updatedAt string
	var interval int
	if err := st.db.QueryRow(`SELECT source_origin, name, target_url, operator_status, interval_sec, updated_at FROM components WHERE component_id = ?`, target.ComponentID).
		Scan(&source, &name, &url, &status, &interval, &updatedAt); err != nil || source != "config" || name != target.Name || url != target.URL || status != "active" || interval != target.IntervalSec || updatedAt != formatTime(now) {
		t.Fatalf("static target changed: %q %q %q %q %d %q, err=%v", source, name, url, status, interval, updatedAt, err)
	}
	if records, _, err := st.ListOutboxAfter(ctx, 0, 100); err != nil || len(records) != 0 {
		t.Fatalf("collision emitted a bridge event or sample: %+v, %v", records, err)
	}
}

func TestSkewedBridgeClosureBeatsActiveVersion(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	skewed := now.Add(90 * time.Second)
	node := BridgeNode{ComponentID: "node:test", Project: "cloud", ProbeType: "http", ProbeURL: "https://8.8.8.8/health", IntervalSec: 75, Configured: false, OperatorStatus: "active"}
	active := func(at time.Time) proto.SyncRecord {
		t.Helper()
		payload, err := json.Marshal(node)
		if err != nil {
			t.Fatal(err)
		}
		return proto.SyncRecord{Kind: "target", CreatedAt: at, PayloadJSON: string(payload)}
	}
	for _, local := range []bool{false, true} {
		name := "peer closure"
		if local {
			name = "local missing node"
		}
		t.Run(name, func(t *testing.T) {
			st := openTestStore(t)
			apply := func(rec proto.SyncRecord, want int) {
				t.Helper()
				if got, err := st.ApplyPeerSync(ctx, "sla-2", "eu", 1, []proto.SyncRecord{rec}, now); err != nil || got != want {
					t.Fatalf("target at %s: applied %d, err=%v; want %d", rec.CreatedAt, got, err, want)
				}
			}
			check := func(op string, at time.Time) {
				t.Helper()
				var state, version, probeType, url string
				var interval int
				var configured bool
				if err := st.db.QueryRow(`SELECT operator_status, updated_at, probe_type, target_url, interval_sec, configured FROM components WHERE component_id = ?`, node.ComponentID).
					Scan(&state, &version, &probeType, &url, &interval, &configured); err != nil || state != op || version != formatTime(at) || probeType != node.ProbeType || url != node.ProbeURL || interval != node.IntervalSec || configured != node.Configured {
					t.Fatalf("unexpected target: %s %s %s %s %d %t, err=%v; want %s at %s and original probe settings", state, version, probeType, url, interval, configured, err, op, at)
				}
			}
			apply(active(skewed), 1)
			if local {
				if err := st.UpsertBridgeNodes(ctx, "cloud", nil, now); err != nil {
					t.Fatal(err)
				}
				check("closed", now)
				assertBridgeVersion(t, st, node.ComponentID, "closed", now, bridgeTargetVersion{localAt: now})
				assertLifecycleIntervals(t, st, node.ComponentID, skewed, skewed)
				recs, _, err := st.ListOutboxAfter(ctx, 0, 100)
				if err != nil || len(recs) != 1 || !recs[0].CreatedAt.Equal(now) {
					t.Fatalf("local closure did not emit real timestamp %s: %+v, %v", now, recs, err)
				}
				return
			}
			closed := node
			closed.OperatorStatus = "closed"
			payload, err := json.Marshal(closed)
			if err != nil {
				t.Fatal(err)
			}
			rec := proto.SyncRecord{Kind: "target", CreatedAt: skewed.Add(-2*time.Minute - time.Nanosecond), PayloadJSON: string(payload)}
			apply(rec, 0)
			check("active", skewed)
			rec.CreatedAt = skewed.Add(-2 * time.Minute)
			apply(rec, 1)
			check("closed", skewed)
			apply(active(skewed), 0)
			apply(active(skewed.Add(-time.Second)), 0)
			check("closed", skewed)
			apply(active(skewed.Add(time.Second)), 1)
			check("active", skewed.Add(time.Second))
			assertLifecycleIntervals(t, st, node.ComponentID, skewed, skewed, skewed.Add(time.Second))
		})
	}
}

func TestSkewedSamePeerSequenceReopenKeepsLifecycleMonotonic(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	const peerID = "sla-2"
	node := BridgeNode{ComponentID: "node:test", ProbeType: "bridge"}
	apply := func(seq int64, status string, at time.Time) {
		t.Helper()
		node.OperatorStatus = status
		payload, err := json.Marshal(node)
		if err != nil {
			t.Fatal(err)
		}
		record := proto.SyncRecord{Seq: seq, Kind: "target", CreatedAt: at, PayloadJSON: string(payload)}
		if got, err := st.ApplyPeerSync(ctx, peerID, "eu", seq, []proto.SyncRecord{record}, now); err != nil || got != 1 {
			t.Fatalf("%s sequence %d at %s: got %d applied, err=%v; want 1", status, seq, at, got, err)
		}
	}
	closedAt := now.Add(90 * time.Second)
	reopenedAt := now.Add(30 * time.Second)
	apply(1, "active", now)
	apply(2, "closed", closedAt)
	apply(3, "active", reopenedAt)
	assertBridgeVersion(t, st, node.ComponentID, "active", reopenedAt, bridgeTargetVersion{peerID: peerID, peerSeq: 3})
	assertLifecycleIntervals(t, st, node.ComponentID, now, closedAt, closedAt)
}

func assertLifecycleIntervals(t *testing.T, st *Store, componentID string, wantStarts ...time.Time) {
	t.Helper()
	rows, err := st.db.Query(`SELECT started_at, COALESCE(ended_at, '') FROM lifecycle_intervals WHERE component_id = ? ORDER BY id`, componentID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var previousStart time.Time
	var i int
	for ; rows.Next(); i++ {
		if i >= len(wantStarts) {
			t.Fatalf("unexpected extra lifecycle interval: want %d rows", len(wantStarts))
		}
		var startRaw, endRaw string
		if err := rows.Scan(&startRaw, &endRaw); err != nil {
			t.Fatal(err)
		}
		start, err := parseTime(startRaw)
		if err != nil || start.Before(previousStart) {
			t.Fatalf("interval %d start=%q previousStart=%s, err=%v; want non-decreasing starts", i, startRaw, previousStart, err)
		}
		if endRaw != "" {
			end, err := parseTime(endRaw)
			if err != nil || end.Before(start) {
				t.Fatalf("interval %d has invalid bounds %q to %q, err=%v", i, startRaw, endRaw, err)
			}
		}
		wantEnd := ""
		if i+1 < len(wantStarts) {
			wantEnd = formatTime(wantStarts[i+1])
		}
		if !start.Equal(wantStarts[i]) || endRaw != wantEnd {
			t.Fatalf("interval %d: start=%q end=%q; want start=%s end=%q", i, startRaw, endRaw, wantStarts[i], wantEnd)
		}
		previousStart = start
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if i != len(wantStarts) {
		t.Fatalf("got %d lifecycle intervals, want %d", i, len(wantStarts))
	}
}

func assertBridgeVersion(t *testing.T, st *Store, componentID, wantStatus string, wantUpdated time.Time, wantVersion bridgeTargetVersion) {
	t.Helper()
	var status, updatedAt, localAt, peerID string
	var peerSeq int64
	var wantLocal string
	if !wantVersion.localAt.IsZero() {
		wantLocal = formatTime(wantVersion.localAt)
	}
	if err := st.db.QueryRow(`SELECT operator_status, updated_at, bridge_local_at, bridge_peer_id, bridge_peer_seq FROM components WHERE component_id = ?`, componentID).
		Scan(&status, &updatedAt, &localAt, &peerID, &peerSeq); err != nil || status != wantStatus || updatedAt != formatTime(wantUpdated) ||
		localAt != wantLocal || peerID != wantVersion.peerID || peerSeq != wantVersion.peerSeq {
		t.Fatalf("version for %s: status=%q updated=%q local=%q peer=%q seq=%d, err=%v; want %q %s %q %q %d",
			componentID, status, updatedAt, localAt, peerID, peerSeq, err, wantStatus, wantUpdated, wantLocal, wantVersion.peerID, wantVersion.peerSeq)
	}
}

func TestSlowerPeerClosesLocalRosterAndReopensBySequence(t *testing.T) {
	ctx := context.Background()
	fast, slow := openTestStore(t), openTestStore(t)
	slowAt := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fastAt := slowAt.Add(2 * time.Minute)
	node := BridgeNode{ComponentID: "node:test", Configured: true, OperatorStatus: "active"}
	if err := fast.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, fastAt); err != nil {
		t.Fatal(err)
	}
	if err := slow.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, slowAt.Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := slow.UpsertBridgeNodes(ctx, "cloud", nil, slowAt); err != nil {
		t.Fatal(err)
	}
	closed, cursor, err := slow.ListOutboxAfter(ctx, 0, 100)
	if err != nil || len(closed) != 2 || !closed[1].CreatedAt.Equal(slowAt) {
		t.Fatalf("expected an active event and a real-time tombstone: %+v, err=%v", closed, err)
	}
	receiveAt := fastAt.Add(time.Second)
	apply := func(records []proto.SyncRecord, cursor int64, want int) {
		t.Helper()
		if got, err := fast.ApplyPeerSync(ctx, "slow", "eu", cursor, records, receiveAt); err != nil || got != want {
			t.Fatalf("applied %d records, err=%v; want %d", got, err, want)
		}
	}
	apply(closed, cursor, 1) // The old active event loses to the local poll; the tombstone is exactly 2m older.
	assertBridgeVersion(t, fast, node.ComponentID, "closed", fastAt, bridgeTargetVersion{localAt: fastAt, peerID: "slow", peerSeq: cursor})

	reopenAt := slowAt.Add(time.Second)
	if err := slow.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, reopenAt); err != nil {
		t.Fatal(err)
	}
	reopened, next, err := slow.ListOutboxAfter(ctx, cursor, 100)
	if err != nil || len(reopened) != 1 || next <= cursor || !reopened[0].CreatedAt.Equal(reopenAt) {
		t.Fatalf("expected one newer outbox sequence reopening the node: %+v, err=%v", reopened, err)
	}
	apply(reopened, next, 1) // Newer sequence wins even though the sender timestamp is still behind the local poll.
	version := bridgeTargetVersion{localAt: fastAt, peerID: "slow", peerSeq: next}
	assertBridgeVersion(t, fast, node.ComponentID, "active", reopenAt, version)

	replay := closed[1]
	replay.CreatedAt = receiveAt // A later timestamp cannot override a stale sequence.
	apply([]proto.SyncRecord{replay}, next, 0)
	replay.Seq = next // Neither can a duplicate sequence.
	apply([]proto.SyncRecord{replay}, next, 0)
	assertBridgeVersion(t, fast, node.ComponentID, "active", reopenAt, version)
	assertLifecycleIntervals(t, fast, node.ComponentID, fastAt, fastAt, fastAt)
	if out, _, err := fast.ListOutboxAfter(ctx, 0, 100); err != nil || len(out) != 1 || !out[0].CreatedAt.Equal(fastAt) {
		t.Fatalf("peer records must not be forwarded into the local roster outbox: %+v, err=%v", out, err)
	}
}

func TestLocalBridgeRosterUsesRealTimeAcrossSkewBoundary(t *testing.T) {
	ctx := context.Background()
	fast, slow := openTestStore(t), openTestStore(t)
	slowAt := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	fastAt := slowAt.Add(2 * time.Minute)
	node := BridgeNode{ComponentID: "node:test", Configured: true, OperatorStatus: "active"}
	if err := slow.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, slowAt.Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	applySkewed := func(seq int64, status string, createdAt time.Time, want int) {
		t.Helper()
		peerNode := node
		peerNode.OperatorStatus = status
		payload, err := json.Marshal(peerNode)
		if err != nil {
			t.Fatal(err)
		}
		rec := proto.SyncRecord{Kind: "target", Seq: seq, CreatedAt: createdAt, PayloadJSON: string(payload)}
		if got, err := fast.ApplyPeerSync(ctx, "previous-peer", "eu", seq, []proto.SyncRecord{rec}, fastAt); err != nil || got != want {
			t.Fatalf("applied %d skewed peer versions at %s, err=%v; want %d", got, createdAt, err, want)
		}
	}
	skewed := fastAt.Add(2 * time.Minute)
	applySkewed(1, "closed", skewed.Add(time.Nanosecond), 0)
	applySkewed(2, "closed", skewed, 1)
	if err := fast.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, fastAt); err != nil {
		t.Fatal(err)
	}
	assertBridgeVersion(t, fast, node.ComponentID, "active", fastAt, bridgeTargetVersion{localAt: fastAt})

	applySkewed(3, "active", skewed, 1)
	assertBridgeVersion(t, fast, node.ComponentID, "active", skewed, bridgeTargetVersion{localAt: fastAt, peerID: "previous-peer", peerSeq: 3})
	closeAt := fastAt.Add(time.Second)
	if err := fast.UpsertBridgeNodes(ctx, "cloud", nil, closeAt); err != nil {
		t.Fatal(err)
	}
	assertBridgeVersion(t, fast, node.ComponentID, "closed", closeAt, bridgeTargetVersion{localAt: closeAt})

	recs, cursor, err := fast.ListOutboxAfter(ctx, 0, 100)
	if err != nil || len(recs) != 2 || !recs[0].CreatedAt.Equal(fastAt) || !recs[1].CreatedAt.Equal(closeAt) {
		t.Fatalf("expected real-time local reopen and closure only: %+v, err=%v", recs, err)
	}
	// At exactly +2m on the receiving hub, the tombstone is still ingestible.
	if got, err := slow.ApplyPeerSync(ctx, "fast", "eu", cursor, recs, slowAt.Add(time.Second)); err != nil || got != 2 {
		t.Fatalf("slower hub applied %d records at clock skew boundary, err=%v; want 2", got, err)
	}
	assertBridgeVersion(t, slow, node.ComponentID, "closed", closeAt, bridgeTargetVersion{localAt: slowAt.Add(-time.Second), peerID: "fast", peerSeq: cursor})
}

func TestOperatorBrokenAlertRequiresOperatorState(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	base := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	peers := []config.ProbePeer{{ID: "sla-1"}, {ID: "sla-2"}}
	st.SetExpectedObservers(peers[0].ID, peers, 3*time.Minute)
	node := BridgeNode{ComponentID: "node:test", OperatorStatus: "active", Configured: true, ProbeType: "http", ProbeURL: "https://8.8.8.8/health"}
	upsert := func(at time.Time) {
		t.Helper()
		if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, at); err != nil {
			t.Fatal(err)
		}
	}
	upsert(base)
	status := func(at time.Time, state string) StatusResponseExt {
		t.Helper()
		resp, err := st.BuildStatusResponse(ctx, at, "cloud", peers[0].ID, peers, 3*time.Minute)
		if err != nil || resp.Quorum.Mode != "fallback_single" || len(resp.Components) != 1 {
			t.Fatalf("unexpected status: %+v, %v", resp, err)
		}
		if c := resp.Components[0]; c.NodeState != state || (state == "broken" && (c.Status != sla.StatusDown || c.StatusReason != sla.ReasonOperatorBroken)) || (state == "active" && c.Status != sla.StatusUnknown && c.Status != sla.StatusDegraded) {
			t.Fatalf("unexpected status for node state %q: %+v", state, c)
		}
		return resp
	}
	vote := func(at time.Time) StatusResponseExt {
		t.Helper()
		if err := st.IngestReport(ctx, proto.ProbeReport{ProbeID: peers[0].ID, Samples: []proto.Sample{{
			ComponentID: node.ComponentID, Source: sla.SourceWings, IntervalSec: 60, SlotAt: at, ObservedAt: at, ErrorCode: sla.ReasonOperatorBroken,
		}}}, "hub", at, false); err != nil {
			t.Fatal(err)
		}
		return status(at, "active")
	}
	older := vote(base)
	latest := vote(base.Add(time.Minute))
	reconcile := func(resp StatusResponseExt, offset time.Duration, want int) {
		t.Helper()
		if got, err := st.ReconcileTransitions(ctx, resp, base.Add(offset), 0); err != nil || len(got) != want {
			t.Fatalf("reconcile at offset %s: %+v, %v; want %d alerts", offset, got, err, want)
		}
	}
	reconcile(latest, time.Minute, 0) // A probe error string cannot bypass the fallback streak.
	reconcile(latest, time.Minute+time.Second, 0)
	reconcile(older, time.Minute+2*time.Second, 0)
	node.OperatorStatus = "broken"
	at := base.Add(time.Minute + 3*time.Second)
	upsert(at)
	broken := status(at, "broken")
	if broken.Components[0].CheckedAt != nil {
		t.Fatal("operator override unexpectedly carries a live check timestamp")
	}
	reconcile(broken, at.Sub(base), 1) // The actual operator override alerts even on the same slot.
	reconcile(broken, at.Sub(base)+time.Second, 0)
}

func TestCountryDomainMetadataAndAllProjectNodeAggregation(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	start := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	now := start.Add(time.Minute)
	st.policy.NodeInterval = time.Minute
	if err := st.UpsertConfigTargets(ctx, "main", []config.TargetConfig{
		{ComponentID: "main:explicit", Kind: "service", Name: "Explicit", Domain: "ID.Example.invalid/custom", Country: " gb ", URL: "https://private.invalid/api/auth/providers?token=fixture"},
		{ComponentID: "main:api", Kind: "service", Name: "API", URL: "https://example.invalid:8080/api/auth/providers?token=fixture"},
		{ComponentID: "main:auth", Kind: "service", Name: "Auth", URL: "https://staging.amahane.love/api/auth/providers?token=fixture"},
	}, start); err != nil {
		t.Fatal(err)
	}
	up, down := true, false
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{
		{ComponentID: "node:us-a", Name: "US A", NodeCode: "us-a", Country: " us ", Configured: true, LastCheckedAt: &start, Reachable: &up},
		{ComponentID: "node:us-b", Name: "US B", NodeCode: "us-b", Country: "US", OperatorStatus: "maintenance", Configured: true, LastCheckedAt: &now, Reachable: &down},
		{ComponentID: "node:ca-a", Name: "CA A", NodeCode: "ca-a", Country: "CA", OperatorStatus: "maintenance", Configured: true, LastCheckedAt: &now, Reachable: &down},
		{ComponentID: "node:other-a", Name: "Other A", NodeCode: "other-a"},
		{ComponentID: "node:other-b", Name: "Other B", NodeCode: "other-b", Country: "invalid"},
	}, start); err != nil {
		t.Fatal(err)
	}
	resp, err := st.BuildStatusResponse(ctx, now, "all", "hub", nil, time.Minute)
	if err != nil || len(resp.Components) != 6 {
		t.Fatalf("all-project status returned %d rows, err=%v; want three services and three country rows", len(resp.Components), err)
	}
	countries := make(map[string]StatusComponentExt)
	services := make(map[string]StatusComponentExt)
	for _, c := range resp.Components {
		if c.Kind == "node" {
			if c.ID != "" || c.InternalID != "" || c.NodeCode != "" || c.NodeState != "" || c.Capacity != "" || c.QuorumSummary != "" || c.Project != "cloud" || len(c.Days) != 90 {
				t.Fatalf("invalid public country fields: %+v", c)
			}
			countries[c.Country] = c
		} else {
			services[c.ID] = c
		}
	}
	if c := countries["US"]; c.Name != "US" || c.Status != sla.StatusOK || c.CheckedAt == nil || !c.CheckedAt.Equal(start) || c.Days[89].State != sla.StatusOK || c.Uptime[sla.Window24h] == nil || *c.Uptime[sla.Window24h] != 100 {
		t.Fatalf("US aggregate must report the healthy member and exclude maintenance; status=%q checked=%v uptime=%v", c.Status, c.CheckedAt, c.Uptime[sla.Window24h])
	}
	if c := countries["CA"]; c.Status != sla.StatusMaintenance || c.StatusReason != sla.ReasonMaintenance || c.CheckedAt == nil || !c.CheckedAt.Equal(now) || c.Days[89].State != sla.StatusMaintenance || c.Uptime[sla.Window24h] != nil {
		t.Fatalf("CA aggregate must report maintenance; status=%q reason=%q checked=%v", c.Status, c.StatusReason, c.CheckedAt)
	}
	if c := countries[""]; c.Name != "Other" || c.Status != sla.StatusUnknown {
		t.Fatalf("empty/invalid country codes should aggregate into Other, got name=%q status=%q", c.Name, c.Status)
	}
	for id, want := range map[string]string{"main:explicit": "ID.Example.invalid/custom", "main:api": "example.invalid/api", "main:auth": "id.staging.amahane.love"} {
		if s := services[id]; s.Project != "main" || s.Domain != want || s.Name == "" {
			t.Fatalf("service %q: project=%q, domain=%q; want main, %q", id, s.Project, s.Domain, want)
		}
	}
	var domain, country string
	if err := st.db.QueryRow(`SELECT domain, country FROM components WHERE component_id = 'main:explicit'`).Scan(&domain, &country); err != nil || domain != "ID.Example.invalid/custom" || country != "GB" {
		t.Fatalf("metadata persistence: domain=%q country=%q err=%v", domain, country, err)
	}
	cloud, err := st.BuildStatusResponse(ctx, now, "cloud", "hub", nil, time.Minute)
	if err != nil || len(cloud.Components) != 5 {
		t.Fatalf("cloud status returned %d rows, err=%v; want five individual nodes", len(cloud.Components), err)
	}
	for _, c := range cloud.Components {
		if c.NodeCode == "" || (c.NodeCode == "us-a" && c.Country != "US") {
			t.Fatalf("node metadata not preserved: code=%q country=%q", c.NodeCode, c.Country)
		}
	}
}

func TestMaintenanceClosesIncidentAndSuppressesQuorumSummary(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	base := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	st.policy.NodeInterval = time.Minute
	const id = "node:test-maintenance"
	node := BridgeNode{ComponentID: id, Name: "Maintenance test", NodeCode: "test-maintenance", Configured: true}
	down := false
	upsert := func(at time.Time, opStatus string, reachable *bool) {
		t.Helper()
		node.OperatorStatus, node.LastCheckedAt, node.Reachable = opStatus, &at, reachable
		if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{node}, at); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := func(at time.Time, wantStatus, wantSummary string, wantAlerts int) {
		t.Helper()
		resp, err := st.BuildStatusResponse(ctx, at, "cloud", "hub", nil, time.Minute)
		if err != nil || len(resp.Components) != 1 {
			t.Fatalf("invalid snapshot at %s: %v", at, err)
		}
		if c := resp.Components[0]; c.Status != wantStatus || c.QuorumSummary != wantSummary {
			t.Fatalf("at %s: status=%q quorum=%q; want %q, %q", at, c.Status, c.QuorumSummary, wantStatus, wantSummary)
		}
		alerts, err := st.ReconcileTransitions(ctx, resp, at, 0)
		if err != nil || len(alerts) != wantAlerts {
			t.Fatalf("at %s: alerts=%+v err=%v; want %d alerts", at, alerts, err, wantAlerts)
		}
	}
	upsert(base, "broken", &down)
	snapshot(base, sla.StatusDown, "1/1 down", 1)
	maintenanceStart := base.Add(time.Minute)
	upsert(maintenanceStart, sla.StatusMaintenance, &down)
	snapshot(maintenanceStart, sla.StatusMaintenance, "", 0)
	upsert(base.Add(2*time.Minute), sla.StatusMaintenance, &down)
	snapshot(base.Add(2*time.Minute), sla.StatusMaintenance, "", 0)
	var resolvedAt string
	if err := st.db.QueryRow(`SELECT resolved_at FROM incidents WHERE component_id = ?`, id).Scan(&resolvedAt); err != nil || resolvedAt != formatTime(maintenanceStart) {
		t.Fatalf("resolved_at=%q err=%v; want %s", resolvedAt, err, maintenanceStart)
	}
	upsert(base.Add(3*time.Minute), "active", nil)
	snapshot(base.Add(3*time.Minute), sla.StatusUnknown, "", 0)
	if err := st.RollupDaily(ctx, base.Add(3*time.Minute), 1); err != nil {
		t.Fatal(err)
	}
	var downSec, maintenanceSec, degradedSec int64
	if err := st.db.QueryRow(`SELECT down_sec, maintenance_sec, degraded_sec FROM sla_daily_v2 WHERE component_id = ?`, id).Scan(&downSec, &maintenanceSec, &degradedSec); err != nil || downSec != 60 || maintenanceSec != 120 || degradedSec != 0 {
		t.Fatalf("daily down/maintenance/degraded=%d/%d/%d err=%v; want 60/120/0", downSec, maintenanceSec, degradedSec, err)
	}
	upsert(base.Add(4*time.Minute), "broken", &down)
	snapshot(base.Add(4*time.Minute), sla.StatusDown, "1/1 down", 1)
}

func TestSafePublicDomainAuthAndAPI(t *testing.T) {
	if got := safePublicDomain("main:auth", "https://id.staging.amahane.love/api/id/providers"); got != "id.staging.amahane.love" {
		t.Fatalf("auth domain = %q; want id.staging.amahane.love", got)
	}
	if got := safePublicDomain("cloud:api", "https://cloud.staging.amahane.love/api/currencies"); got != "cloud.staging.amahane.love/api" {
		t.Fatalf("API domain = %q; want cloud.staging.amahane.love/api", got)
	}
}

func TestSafePublicDomainRejectsNonPublicHosts(t *testing.T) {
	for _, host := range []string{
		"127.0.0.1", "10.0.0.1", "192.168.1.20", "::1", "fd00::1", "fe80::1", "8.8.8.8",
		"localhost", "auth.internal", "svc.local", "svc", "box.lan", "nas.home", "router.arpa", "svc.localdomain", "api.intranet", "db.corp",
	} {
		t.Run(host, func(t *testing.T) {
			targetHost := host
			if strings.Contains(host, ":") {
				targetHost = "[" + host + "]"
			}
			if got := safePublicDomain("service", "https://"+targetHost+"/health"); got != "" {
				t.Fatalf("safePublicDomain leaked %q for internal/IP host %q", got, host)
			}
		})
	}
}

func TestBuildStatusDoesNotExposeInternalTargetURLHost(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	if err := st.UpsertConfigTargets(ctx, "cloud", []config.TargetConfig{{
		ComponentID: "cloud:private-service", Kind: "service", Name: "Private service", URL: "http://127.0.0.1:8080/health?token=secret-fixture",
	}}, now); err != nil {
		t.Fatal(err)
	}
	resp, err := st.BuildStatusResponse(ctx, now, "cloud", "hub", nil, time.Minute)
	if err != nil || len(resp.Components) != 1 {
		t.Fatalf("BuildStatusResponse = %+v, %v", resp, err)
	}
	if got := resp.Components[0].Domain; got != "" {
		t.Fatalf("internal target URL produced public domain %q", got)
	}
	encoded, err := json.Marshal(resp)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{"127.0.0.1", "secret-fixture", "/health"} {
		if strings.Contains(string(encoded), forbidden) {
			t.Fatalf("status JSON leaked target URL data %q: %s", forbidden, encoded)
		}
	}
}

func TestCountryHistoryIncludesRecentlyRetiredNodes(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	st.policy.NodeInterval = time.Minute
	base := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	up, down := true, false
	active := BridgeNode{ComponentID: "node:active", Country: "DE", Name: "Active", Configured: true, LastCheckedAt: &base, Reachable: &up}
	retiring := BridgeNode{ComponentID: "node:retiring", Country: "DE", Name: "Retiring", Configured: true, LastCheckedAt: &base, Reachable: &down}
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{active, retiring}, base); err != nil {
		t.Fatal(err)
	}
	now := base.Add(time.Minute)
	if err := st.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{active}, now); err != nil {
		t.Fatal(err)
	}
	resp, err := st.BuildStatusResponse(ctx, now, "all", "hub", nil, time.Minute)
	if err != nil || len(resp.Components) != 1 {
		t.Fatalf("expected one country row after retirement: %v", err)
	}
	c := resp.Components[0]
	if c.Country != "DE" || c.Status != sla.StatusOK || c.Uptime[sla.Window24h] == nil || *c.Uptime[sla.Window24h] != 50 {
		t.Fatalf("retired node must affect history but not current status: %q %q, uptime=%v", c.Country, c.Status, c.Uptime[sla.Window24h])
	}
}
