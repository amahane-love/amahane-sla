package web

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/sla"
	"github.com/amahane-love/amahane-sla/internal/store"
)

func TestWebEndpointsAndAuth(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	st, err := store.Open(filepath.Join(t.TempDir(), "web.db"), sla.DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	now := time.Now().UTC()
	cfg := config.HubConfig{
		HubID:       "sla-1",
		HubRegion:   "eu-1",
		ProjectName: "cloud",
		HostProjects: map[string]string{
			"status.cloud.example.invalid": "cloud",
			"status.example.invalid":       "main",
		},
		HMACSecret:     secret,
		SnapshotTTL:    30 * time.Second,
		PeerStaleAfter: 3 * time.Minute,
		Targets: []config.TargetConfig{
			{ComponentID: "cloud:site", PublicID: "site", Project: "cloud", Kind: "service", Name: "Cloud site", ProbeType: "http", URL: "https://cloud.example.invalid/", IntervalSec: 60},
			{ComponentID: "main:site", PublicID: "site", Project: "main", Kind: "service", Name: "Main site", ProbeType: "http", URL: "https://example.invalid/", IntervalSec: 60},
		},
		ExpectedObservers: []config.ProbePeer{{ID: "sla-1", Region: "eu-1", Role: "hub"}},
	}
	if err := st.UpsertConfigTargets(context.Background(), cfg.ProjectName, cfg.Targets, now); err != nil {
		t.Fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	srv := NewServer(cfg, st, logger)
	h := srv.Handler()

	// /healthz
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/healthz returned %d", rec.Code)
	}

	// /status UI
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte("amahane")) {
		t.Fatalf("/ returned %d", rec.Code)
	}

	// Unauthorized ingest fails closed
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/internal/ingest", bytes.NewBufferString("{}")))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unsigned ingest, got %d", rec.Code)
	}

	// Signed ingest succeeds
	reportBody, _ := json.Marshal(proto.ProbeReport{
		ProbeID: "sla-1", Region: "eu-1", SentAt: now,
		Samples: []proto.Sample{{
			ComponentID: "main:site", Kind: "service", Source: sla.SourceService,
			SlotAt: now.Truncate(time.Minute), ObservedAt: now, IntervalSec: 60, Reachable: true, LatencyMs: 15,
		}},
	})
	ts := strconv.FormatInt(now.Unix(), 10)
	req := httptest.NewRequest(http.MethodPost, "/internal/ingest", bytes.NewReader(reportBody))
	req.Header.Set(proto.HeaderTimestamp, ts)
	req.Header.Set(proto.HeaderSignature, proto.SignPayload(secret, ts, reportBody))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 on signed ingest, got %d: %s", rec.Code, rec.Body.String())
	}

	// Host-mapped /api/status resolves "main" and returns status ok
	req = httptest.NewRequest(http.MethodGet, "/api/status", nil)
	req.Host = "status.example.invalid"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("expected 200 + CORS on /api/status, got %d", rec.Code)
	}
	var payload store.StatusResponseExt
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.Project != "main" || len(payload.Components) != 1 || payload.Components[0].Status != sla.StatusOK {
		t.Fatalf("unexpected main status payload: %+v", payload)
	}

	// Signed /internal/sync returns outbox records
	req = httptest.NewRequest(http.MethodGet, "/internal/sync?after=0", nil)
	req.Header.Set(proto.HeaderTimestamp, ts)
	req.Header.Set(proto.HeaderSignature, proto.SignPayload(secret, ts, []byte("after=0")))
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on signed /internal/sync, got %d", rec.Code)
	}
	var syncResp proto.SyncResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &syncResp); err != nil {
		t.Fatal(err)
	}
	if len(syncResp.Records) != 1 {
		t.Fatalf("expected 1 sync record, got %d", len(syncResp.Records))
	}
}
