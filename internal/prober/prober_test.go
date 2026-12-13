package prober

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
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
		case "/forbidden":
			w.WriteHeader(http.StatusForbidden)
		case "/rate-limited":
			w.WriteHeader(http.StatusTooManyRequests)
		case "/redirect":
			http.Redirect(w, r, "https://other.invalid/", http.StatusFound)
		case "/missing":
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	runner := NewRunnerWithOptions(2*time.Second, 2*time.Second, true)
	now := time.Date(2026, 12, 13, 12, 0, 15, 0, time.UTC)

	tests := []struct {
		path      string
		reachable bool
		errCode   string
	}{
		{"/ok", true, ""},
		{"/auth", true, "auth_required"},
		{"/forbidden", true, "auth_required"},
		{"/rate-limited", false, "http_429"},
		{"/redirect", true, ""},
		{"/missing", false, "http_404"},
		{"/fail", false, "http_503"},
	}

	for _, tc := range tests {
		s := runner.ProbeTarget(context.Background(), config.TargetConfig{
			ComponentID: "node:example",
			Kind:        "node",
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
	t.Cleanup(func() { _ = ln.Close() })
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

	runner := NewRunnerWithOptions(2*time.Second, 1*time.Second, true)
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

func TestStrictRunnerBlocksUnsafeTargets(t *testing.T) {
	runner := NewRunner(time.Second, time.Second)
	for _, raw := range []string{
		"http://127.0.0.1", "http://10.0.0.1", "http://172.16.0.1", "http://192.168.1.1",
		"http://169.254.169.254", "http://100.64.0.1", "http://0.0.0.0", "http://224.0.0.1",
		"http://240.0.0.1", "https://192.0.2.1", "http://[::1]", "http://[fc00::1]",
		"http://[fe80::1]", "http://[::ffff:8.8.8.8]", "http://localhost",
		"file:///health", "ftp://8.8.8.8/health", "http://user@8.8.8.8/health",
		"https://8.8.8.8/health#", "https:///health", "https://8.8.8.8/" + strings.Repeat("a", 512),
	} {
		t.Run(raw, func(t *testing.T) {
			if err := ValidateTargetURL(raw, false); !errors.Is(err, ErrAddressBlocked) {
				t.Fatalf("ValidateTargetURL error = %v, want ErrAddressBlocked", err)
			}
			sample := runner.ProbeTarget(context.Background(), config.TargetConfig{Kind: "node", ProbeType: "http", URL: raw}, time.Now())
			if sample.Reachable || sample.ErrorCode != "address_blocked" {
				t.Fatalf("unexpected sample: %+v", sample)
			}
		})
	}
	for _, raw := range []string{"https://8.8.8.8/health", "http://[2606:4700:4700::1111]/health"} {
		if err := ValidateTargetURL(raw, false); err != nil {
			t.Errorf("public address %s rejected: %v", raw, err)
		}
	}
	if !errors.Is(ValidateTargetURL("http://user@127.0.0.1/health", true), ErrAddressBlocked) {
		t.Fatal("allowPrivate should not allow userinfo")
	}
}

func TestStrictRunnerGuardsActualDialAddress(t *testing.T) {
	ctx := context.Background()
	runner := NewRunner(time.Second, time.Second)
	// Exercise the HTTP transport dialer directly, independent of the earlier URL check.
	transport := runner.httpClient.Transport.(*http.Transport)
	conn, err := transport.DialContext(ctx, "tcp", "127.0.0.1:1")
	if conn != nil {
		_ = conn.Close()
	}
	if !errors.Is(err, ErrAddressBlocked) {
		t.Fatalf("HTTP transport dial error = %v, want ErrAddressBlocked", err)
	}
	sample := runner.ProbeTarget(ctx, config.TargetConfig{Kind: "node", ProbeType: "tcp", Address: "127.0.0.1:1"}, time.Now())
	if sample.Reachable || sample.ErrorCode != "address_blocked" {
		t.Fatalf("unexpected TCP sample: %+v", sample)
	}
}

func TestMalformedRedirectDoesNotCountAsReachable(t *testing.T) {
	for _, status := range []int{http.StatusFound, http.StatusMultipleChoices} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/health" {
					t.Errorf("redirect was followed: %s", r.URL.Path)
				}
				w.Header().Set("Location", "/broken%zz")
				w.WriteHeader(status)
			}))
			defer srv.Close()
			runner := NewRunnerWithOptions(time.Second, time.Second, true)
			sample := runner.ProbeTarget(context.Background(), config.TargetConfig{Kind: "node", ProbeType: "http", URL: srv.URL + "/health"}, time.Now())
			if sample.Reachable || sample.ErrorCode == "" {
				t.Fatalf("malformed redirect must fail closed: %+v", sample)
			}
		})
	}
}

func TestValidateTargetURLContextHonorsDeadline(t *testing.T) {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	if err := ValidateTargetURLContext(ctx, "https://localhost/health", false); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected caller deadline error, got %v", err)
	}
}
