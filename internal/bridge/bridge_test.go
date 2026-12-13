package bridge

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/prober"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/sla"
	"github.com/amahane-love/amahane-sla/internal/store"
)

func TestPollNodesParsesRosterAndErrors(t *testing.T) {
	var failMode atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failMode.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"components": [
				{"id":"site","kind":"service","name":"Cloud site","status":"ok"},
				{"kind":"node","name":"eu-01","nodeCode":"eu-01","country":" us ","nodeState":"active","capacity":"open","status":"ok","checkedAt":"2026-12-13T12:00:00Z"},
				{"kind":"node","name":"eu-02","nodeCode":"eu-02","nodeState":"active","capacity":"full","status":"degraded","statusReason":"wings_hold","checkedAt":"2026-12-13T12:00:00Z"},
				{"kind":"node","name":"eu-03","nodeCode":"eu-03","nodeState":"maintenance","status":"maintenance"}
			]
		}`))
	}))
	defer srv.Close()

	client := NewOriginClient(srv.URL, "cloud")
	nodes, err := client.PollNodes(context.Background())
	if err != nil {
		t.Fatalf("PollNodes failed: %v", err)
	}
	if len(nodes) != 3 {
		t.Fatalf("expected 3 nodes, got %d", len(nodes))
	}
	if nodes[0].ComponentID != "node:eu-01" || nodes[0].Country != "US" || nodes[0].CapacityState != "open" || nodes[0].Reachable == nil || !*nodes[0].Reachable {
		t.Fatalf("unexpected node[0]: %+v", nodes[0])
	}
	if !nodes[1].WingsHold || nodes[1].CapacityState != "full" {
		t.Fatalf("unexpected node[1]: %+v", nodes[1])
	}
	if nodes[2].OperatorStatus != "maintenance" || nodes[2].Reachable != nil {
		t.Fatalf("unexpected node[2]: %+v", nodes[2])
	}

	failMode.Store(true)
	if _, err := client.PollNodes(context.Background()); err == nil {
		t.Fatal("expected error when origin returns 503")
	}
}

func TestPollSignedRosterAndKeepCachedTargetsOnError(t *testing.T) {
	ctx := context.Background()
	secret := []byte("test-bridge-roster-secret")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("X-Amahane-Probe-ID") != "sla-1" {
			t.Errorf("unexpected roster method or probe ID: %s %q", r.Method, r.Header.Get("X-Amahane-Probe-ID"))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if err := proto.VerifyRequest(secret, r.Header.Get("X-Amahane-Timestamp"), r.Header.Get("X-Amahane-Signature"), []byte("origin-nodes"), time.Now(), time.Minute); err != nil {
			t.Errorf("invalid roster signature: %v", err)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/nodes":
			_, _ = w.Write([]byte(`{"generatedAt":"2026-12-13T12:00:00Z","project":"cloud","nodes":[
				{"componentId":"node:existing","id":12,"nodeCode":"eu-1","name":"EU 1","country":" de ","nodeState":"maintenance","capacity":"full","wingsHold":true,"configured":true,"wingsUrl":"https://8.8.8.8/wings/"},
				{"nodeCode":"eu-2","name":"EU 2","configured":true,"wingsUrl":"http://10.0.0.1:8080"},
				{"nodeCode":"eu-3","name":"EU 3","configured":false,"wingsUrl":"https://8.8.8.8"},
				{"nodeCode":"eu-4","name":"EU 4","configured":true}
			]}`))
		case "/invalid":
			_, _ = w.Write([]byte(`{"nodes":[`))
		case "/wrong-shape":
			_, _ = w.Write([]byte(`{"components":[]}`))
		case "/unavailable":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/oversized":
			_, _ = fmt.Fprintf(w, `{"nodes":[%s{}]}`, strings.Repeat(`{},`, maxRosterNodes))
		case "/redirect":
			http.Redirect(w, r, "/nodes", http.StatusFound)
		default:
			t.Errorf("unexpected fallback or request path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	client := NewRosterClient(server.URL+"/nodes", server.URL+"/legacy", "sla-1", secret, "cloud", false)
	nodes, err := client.PollNodes(ctx)
	if err != nil || len(nodes) != 4 {
		t.Fatalf("PollNodes got %d nodes, err=%v", len(nodes), err)
	}
	if n := nodes[0]; n.ComponentID != "node:existing" || n.Country != "DE" || n.NodeCode != "eu-1" || n.Project != "cloud" || !n.Configured || n.ProbeType != "http" || n.ProbeURL != "https://8.8.8.8/wings/health" || n.IntervalSec != 60 || n.OperatorStatus != "maintenance" || n.CapacityState != "full" || !n.WingsHold {
		t.Fatalf("unexpected direct node: %+v", n)
	}
	if nodes[1].ComponentID != "node:eu-2" {
		t.Fatalf("expected nodeCode fallback ID, got %+v", nodes[1])
	}
	for _, n := range nodes[1:] {
		if n.Configured || n.ProbeType != "bridge" || n.ProbeURL != "" {
			t.Errorf("blocked or unconfigured node has probe details: %+v", n)
		}
	}
	for _, n := range nodes {
		if n.LastCheckedAt != nil || n.Reachable != nil {
			t.Errorf("roster provided an observation: %+v", n)
		}
	}

	st, err := store.Open(":memory:", sla.DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.UpsertBridgeNodes(ctx, "cloud", nodes, time.Now()); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/invalid", "/wrong-shape", "/unavailable", "/redirect", "/oversized"} {
		if got, err := NewRosterClient(server.URL+path, server.URL+"/legacy", "sla-1", secret, "cloud", false).PollNodes(ctx); err == nil || got != nil {
			t.Errorf("PollNodes(%s) = %+v, %v; want no roster and error", path, got, err)
		}
	}
	server.Close()
	closed := NewRosterClient(server.URL+"/nodes?token=sensitive-fixture-value", "", "sla-1", secret, "cloud", false)
	if got, err := closed.PollNodes(ctx); err == nil || got != nil || strings.Contains(err.Error(), "sensitive-fixture-value") || strings.Contains(err.Error(), server.URL) {
		t.Fatalf("PollNodes after origin shutdown = %+v, %v; want error without endpoint URL", got, err)
	}
	targets, err := st.ListBridgeProbeTargets(ctx)
	if err != nil || len(targets) != 1 || targets[0].URL != nodes[0].ProbeURL {
		t.Fatalf("expected cached target after outage, got %+v, %v", targets, err)
	}
}

func TestPollRosterAllowsAndProbesPrivateFixtureWithOptIn(t *testing.T) {
	ctx := context.Background()
	wings := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.EscapedPath() != "/base%2Fsegment/health" || r.URL.Query().Get("mode") != "test" {
			t.Errorf("unexpected Wings request: %s %s", r.Method, r.URL)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	defer wings.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, `{"nodes":[{"nodeCode":"test","configured":true,"wingsUrl":%q}]}`, wings.URL+"/base%2Fsegment/?mode=test")
	}))
	defer origin.Close()
	client := NewRosterClient(origin.URL, "", "sla-1", []byte("test-bridge-roster-secret"), "cloud", true)
	nodes, err := client.PollNodes(ctx)
	if err != nil || len(nodes) != 1 || nodes[0].ProbeType != "http" || nodes[0].ProbeURL != wings.URL+"/base%2Fsegment/health?mode=test" {
		t.Fatalf("unexpected fixture roster: %+v, %v", nodes, err)
	}
	origin.Close()
	if _, err := client.PollNodes(ctx); err == nil {
		t.Fatal("expected error from offline origin")
	}
	// Exercise the loopback fixture only through the bridge/prober opt-in; SQLite remains strict by default.
	runner := prober.NewRunnerWithOptions(time.Second, time.Second, true)
	sample := runner.ProbeTarget(ctx, config.TargetConfig{ComponentID: nodes[0].ComponentID, Kind: "node", ProbeType: nodes[0].ProbeType,
		URL: nodes[0].ProbeURL, IntervalSec: nodes[0].IntervalSec}, time.Now())
	if !sample.Reachable || sample.Source != sla.SourceWings || sample.HTTPStatus != http.StatusForbidden || sample.ErrorCode != "auth_required" {
		t.Fatalf("unexpected direct Wings sample during origin outage: %+v", sample)
	}
}

func TestOriginClientDoesNotFollowRedirects(t *testing.T) {
	var redirected atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirected.Add(1)
		_, _ = w.Write([]byte(`{"components":[],"nodes":[]}`))
	}))
	defer destination.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusTemporaryRedirect)
	}))
	defer origin.Close()
	for _, tc := range []struct {
		name   string
		client *OriginClient
	}{
		{"status only", NewOriginClient(origin.URL)},
		{"signed roster", NewRosterClient(origin.URL, "", "sla-1", []byte("fixture-signing-key"), "cloud", false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if nodes, err := tc.client.PollNodes(context.Background()); err == nil || !strings.Contains(err.Error(), "HTTP 307") || nodes != nil {
				t.Fatalf("PollNodes() = %+v, %v; want HTTP 307 error", nodes, err)
			}
		})
	}
	if n := redirected.Load(); n != 0 {
		t.Fatalf("unconfigured destination received %d origin requests", n)
	}
}
