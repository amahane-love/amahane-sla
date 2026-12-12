package store

import (
	"context"
	"path/filepath"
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

	// Next minute: both sla-1 and sla-2 see down -> status becomes down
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
	if resp2.Components[0].Status != sla.StatusDown || resp2.Components[0].QuorumSummary != "2/2 down" {
		t.Fatalf("expected 2/2 down, got %+v", resp2.Components[0])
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
	// Second consecutive fail triggers alert
	tr2, err := st.ReconcileTransitions(ctx, resp3, now3.Add(time.Minute), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	foundAPI := false
	for _, tr := range tr2 {
		if tr.ComponentID == "cloud:api" && tr.NewStatus == sla.StatusDown {
			foundAPI = true
		}
	}
	if !foundAPI {
		t.Fatalf("expected cloud:api alert on 2nd consecutive fail in fallback_single, got %+v", tr2)
	}
}

func TestPeerSyncAndBridgePreservation(t *testing.T) {
	ctx := context.Background()
	st1 := openTestStore(t)
	st2 := openTestStore(t)
	now := time.Date(2026, 12, 13, 12, 0, 10, 0, time.UTC)

	reachable := true
	if err := st1.UpsertBridgeNodes(ctx, "cloud", []BridgeNode{{
		ComponentID: "node:eu-1", Name: "eu-1", NodeCode: "eu-1",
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
	if len(cloudResp.Components) != 1 || cloudResp.Components[0].NodeCode != "eu-1" || cloudResp.Components[0].ID != "" {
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
