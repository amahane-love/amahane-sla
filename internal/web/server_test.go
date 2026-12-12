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
	"strings"
	"testing"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/sla"
	"github.com/amahane-love/amahane-sla/internal/store"
)

func TestStatusPage(t *testing.T) {
	h := (&Server{}).Handler()
	for _, requestPath := range []string{"/", "/status"} {
		t.Run(requestPath, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, requestPath, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s: got %d, want 200", requestPath, rec.Code)
			}
			if got := rec.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
				t.Errorf("Content-Type = %q", got)
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Errorf("Cache-Control = %q, want no-store", got)
			}
			body := rec.Body.String()
			for _, want := range []string{
				"amahane.love", "Comfortaa Variable", "Manrope Variable", `href="/assets/favicon.webp"`,
				`<header class="topbar">`, `<footer id="footer" class="footer section-pad">`,
				`href="https://cloud.staging.amahane.love/#top"`, `href="https://cloud.staging.amahane.love/#about"`,
				`href="https://cloud.staging.amahane.love/#pricing"`, `href="https://cloud.staging.amahane.love/#locations"`,
				`href="https://cloud.staging.amahane.love/#faq"`, `href="/" data-i18n="navStatus"`,
				`href="https://cloud.staging.amahane.love/api/auth/id/start?next=%2Faccount%2F"`,
				`href="https://cloud.staging.amahane.love/account/services/new/"`,
				`href="https://cloud.staging.amahane.love/legal/offer/"`, `href="https://cloud.staging.amahane.love/legal/privacy/"`,
				`href="https://cloud.staging.amahane.love/legal/personal-data/"`, `href="#top"`,
				"SLA Observers", "Точки наблюдения (SLA-кластер)",
				`<section class="status-group status-observers"`, `<article class="status-row status-observer-row"`,
				`<div class="status-table">${rows}</div>`, `<div class="status-main status-observer-main">`,
				`safeState(obs?.status === 'healthy' ? 'ok' : obs?.status)`,
				`<time datetime="${esc(rawSeen)}">${esc(seen)}</time>`, `${esc(text.lastSeen)}: ${seenMarkup}`,
				`component.quorumSummary`, `<span class="status-advisory">${esc(summary)}</span>`,
				`${count} SLA confirmed`, `${count} SLA down`, `Подтвердили ${count} SLA`, `Сбой: ${count} SLA`, `SLA: ${summary}`,
			} {
				if !strings.Contains(body, want) {
					t.Errorf("page is missing %q", want)
				}
			}
			body = strings.ToLower(body)
			for _, absent := range []string{
				"quorum-banner", "quorumFull", "quorumFallback", "Наблюдатели в норме",
				"obs-card", "status-observer-card", "status-observer-grid", `class="observers"`,
				"external sla", "External status mirror", "Внешнее зеркало статуса",
			} {
				if strings.Contains(body, strings.ToLower(absent)) {
					t.Errorf("page unexpectedly contains %q", absent)
				}
			}
		})
	}
}

func TestStatusAssets(t *testing.T) {
	h := (&Server{}).Handler()
	for _, asset := range []struct {
		path        string
		contentType string
	}{
		{"/assets/favicon.webp", "image/webp"},
		{"/assets/manrope-latin-wght-normal.woff2", "font/woff2"},
	} {
		t.Run(asset.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, asset.path, nil))
			if rec.Code != http.StatusOK || rec.Body.Len() == 0 {
				t.Fatalf("GET %s: got %d and %d bytes, want 200 and a nonempty asset", asset.path, rec.Code, rec.Body.Len())
			}
			for key, want := range map[string]string{
				"Content-Type":           asset.contentType,
				"Cache-Control":          "public, max-age=31536000, immutable",
				"X-Content-Type-Options": "nosniff",
			} {
				if got := rec.Header().Get(key); got != want {
					t.Errorf("%s = %q, want %q", key, got, want)
				}
			}
		})
	}
	for _, missing := range []string{
		"/assets/", "/assets/missing.woff2", "/assets/missing/", "/assets/../status",
		"/assets/./favicon.webp", "/assets//favicon.webp", "/assets/%2e%2e/status", "/assets/%66avicon.webp",
	} {
		t.Run(missing, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, missing, nil))
			if rec.Code != http.StatusNotFound {
				t.Errorf("GET %s: got %d, want 404", missing, rec.Code)
			}
		})
	}
}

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
	if got := payload.Components[0].QuorumSummary; got != "1/1 ok" {
		t.Errorf("component quorumSummary = %q, want 1/1 ok", got)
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
