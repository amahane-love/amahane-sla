package prober

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/sla"
)

type Runner struct {
	httpClient *http.Client
	tcpTimeout time.Duration
}

func NewRunner(httpTimeout, tcpTimeout time.Duration) *Runner {
	if httpTimeout <= 0 {
		httpTimeout = 5 * time.Second
	}
	if tcpTimeout <= 0 {
		tcpTimeout = 4 * time.Second
	}
	transport := &http.Transport{
		DialContext: (&net.Dialer{Timeout: httpTimeout}).DialContext,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
		},
		TLSHandshakeTimeout: httpTimeout,
		DisableKeepAlives:   true,
	}
	client := &http.Client{
		Timeout:   httpTimeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			// Measure the target edge directly instead of following redirects off-host.
			return http.ErrUseLastResponse
		},
	}
	return &Runner{httpClient: client, tcpTimeout: tcpTimeout}
}

func (r *Runner) ProbeTarget(ctx context.Context, target config.TargetConfig, now time.Time) proto.Sample {
	now = now.UTC()
	interval := time.Duration(max(1, target.IntervalSec)) * time.Second
	phase := time.Duration(max(0, target.PhaseSec)) * time.Second
	slotAt := sla.NormalizeSlot(now, interval, phase)
	source := sla.SourceService
	if target.Kind == "node" {
		source = sla.SourceWings
	}
	sample := proto.Sample{
		ComponentID: target.ComponentID,
		Kind:        target.Kind,
		Source:      source,
		SlotAt:      slotAt,
		ObservedAt:  now,
		IntervalSec: int(interval / time.Second),
		PhaseSec:    int(phase / time.Second),
	}
	if target.ProbeType == "tcp" {
		r.probeTCP(ctx, target.Address, &sample)
		return sample
	}
	r.probeHTTP(ctx, target.URL, &sample)
	return sample
}

func (r *Runner) probeHTTP(ctx context.Context, targetURL string, sample *proto.Sample) {
	started := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		sample.ErrorCode = "request_invalid"
		return
	}
	req.Header.Set("User-Agent", "amahane-sla-probe/1.0")
	resp, err := r.httpClient.Do(req)
	sample.LatencyMs = int(time.Since(started).Milliseconds())
	if err != nil {
		sample.ErrorCode = classifyDialErr(err)
		return
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.TLS != nil && len(resp.TLS.PeerCertificates) > 0 {
		leaf := resp.TLS.PeerCertificates[0]
		now := time.Now().UTC()
		valid := !now.After(leaf.NotAfter) && !now.Before(leaf.NotBefore)
		days := int(leaf.NotAfter.Sub(now).Hours() / 24)
		sample.TLSValid = &valid
		sample.TLSDaysLeft = &days
	}

	sample.HTTPStatus = resp.StatusCode
	sample.Reachable = resp.StatusCode >= 200 && resp.StatusCode < 500 && resp.StatusCode != http.StatusNotFound
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		sample.ErrorCode = "auth_required"
	} else if !sample.Reachable {
		sample.ErrorCode = fmt.Sprintf("http_%d", resp.StatusCode)
	}
}

func (r *Runner) probeTCP(ctx context.Context, address string, sample *proto.Sample) {
	started := time.Now()
	dialer := net.Dialer{Timeout: r.tcpTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	sample.LatencyMs = int(time.Since(started).Milliseconds())
	if err != nil {
		sample.ErrorCode = classifyDialErr(err)
		return
	}
	_ = conn.Close()
	sample.Reachable = true
}

func classifyDialErr(err error) string {
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "timeout") || strings.Contains(msg, "deadline exceeded"):
		return "timeout"
	case strings.Contains(msg, "x509:") || strings.Contains(msg, "tls:"):
		return "tls_error"
	case strings.Contains(msg, "no such host"):
		return "dns_error"
	default:
		return "no_answer"
	}
}
