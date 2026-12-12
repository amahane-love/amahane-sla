package prober

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
)

func TestProbeHTTPOutcomes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusOK)
		case "/auth":
			w.WriteHeader(http.StatusUnauthorized)
		case "/redirect":
			http.Redirect(w, r, "https://other.invalid/", http.StatusFound)
		case "/missing":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	runner := NewRunner(2*time.Second, 2*time.Second)
	now := time.Date(2026, 12, 13, 12, 0, 15, 0, time.UTC)

	tests := []struct {
		path      string
		reachable bool
		errCode   string
	}{
		{"/ok", true, ""},
		{"/auth", true, "auth_required"},
		{"/redirect", true, ""},
		{"/missing", false, "http_404"},
		{"/fail", false, "http_503"},
	}

	for _, tc := range tests {
		s := runner.ProbeTarget(context.Background(), config.TargetConfig{
			ComponentID: "site",
			Kind:        "service",
			ProbeType:   "http",
			URL:         srv.URL + tc.path,
			IntervalSec: 60,
		}, now)
		if s.Reachable != tc.reachable || s.ErrorCode != tc.errCode {
			t.Fatalf("path %s: got reachable=%v err=%q, want reachable=%v err=%q", tc.path, s.Reachable, s.ErrorCode, tc.reachable, tc.errCode)
		}
	}
}

func TestProbeTCP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	runner := NewRunner(2*time.Second, 1*time.Second)
	now := time.Now().UTC()

	openSample := runner.ProbeTarget(context.Background(), config.TargetConfig{
		ComponentID: "node:1",
		Kind:        "node",
		ProbeType:   "tcp",
		Address:     addr,
		IntervalSec: 60,
	}, now)
	if !openSample.Reachable {
		t.Fatalf("expected open tcp listener to be reachable, got err=%s", openSample.ErrorCode)
	}

	_ = ln.Close()
	closedSample := runner.ProbeTarget(context.Background(), config.TargetConfig{
		ComponentID: "node:1",
		Kind:        "node",
		ProbeType:   "tcp",
		Address:     addr,
		IntervalSec: 60,
	}, now)
	if closedSample.Reachable {
		t.Fatal("expected closed tcp listener to be unreachable")
	}
}
