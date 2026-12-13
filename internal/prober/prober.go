package prober

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/sla"
)

// ErrAddressBlocked indicates that a target URL or dial address violates probe policy.
var ErrAddressBlocked = errors.New("probe address blocked")

var blockedIPv4 = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"), // shared address space (CGNAT)
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
}

var globalIPv6 = netip.MustParsePrefix("2000::/3")

var blockedIPv6 = []netip.Prefix{
	netip.MustParsePrefix("2001::/23"), // special-purpose assignments, including Teredo
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"), // 6to4
	netip.MustParsePrefix("3fff::/20"),
}

func isAddressBlocked(ip netip.Addr) bool {
	if !ip.IsGlobalUnicast() || ip.IsPrivate() || ip.Is4In6() || ip.Zone() != "" {
		return true
	}
	prefixes := blockedIPv4
	if ip.Is6() {
		if !globalIPv6.Contains(ip) {
			return true
		}
		prefixes = blockedIPv6
	}
	for _, prefix := range prefixes {
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}

// ValidateTargetURL checks the URL and, unless opted out, its literal or resolved addresses.
// A DNS failure is left to the dialer, which checks the actual address before connecting.
func ValidateTargetURL(raw string, allowPrivate bool) error {
	return ValidateTargetURLContext(context.Background(), raw, allowPrivate)
}

// ValidateTargetSyntax checks the URL and literal IPs without resolving hostnames.
// It is not a substitute for full validation and dial protection before connecting.
func ValidateTargetSyntax(raw string, allowPrivate bool) error {
	_, _, err := validateTargetSyntax(raw, allowPrivate)
	return err
}

func validateTargetSyntax(raw string, allowPrivate bool) (hostname string, literal bool, err error) {
	if len(raw) > 512 || strings.Contains(raw, "#") {
		return "", false, ErrAddressBlocked
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil {
		return "", false, ErrAddressBlocked
	}
	host := u.Hostname()
	ip, ipErr := netip.ParseAddr(host)
	if ipErr == nil && !allowPrivate && isAddressBlocked(ip) {
		return "", false, ErrAddressBlocked
	}
	return host, ipErr == nil, nil
}

// ValidateTargetURLContext bounds DNS validation by the caller’s deadline and a per-lookup timeout.
func ValidateTargetURLContext(ctx context.Context, raw string, allowPrivate bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	host, literal, err := validateTargetSyntax(raw, allowPrivate)
	if err != nil || allowPrivate || literal {
		return err
	}
	dnsCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ips, err := net.DefaultResolver.LookupNetIP(dnsCtx, "ip", host)
	if err := ctx.Err(); err != nil {
		return err
	}
	if err == nil {
		for _, ip := range ips {
			if isAddressBlocked(ip) {
				return ErrAddressBlocked
			}
		}
	}
	return nil
}

// The dialer passes the selected numeric address, not the original hostname.
func guardedDialControl(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return ErrAddressBlocked
	}
	ip, err := netip.ParseAddr(host)
	if err != nil || isAddressBlocked(ip) {
		return ErrAddressBlocked
	}
	return nil
}

type Runner struct {
	httpClient   *http.Client
	tcpDialer    net.Dialer
	allowPrivate bool
}

func NewRunner(httpTimeout, tcpTimeout time.Duration) *Runner {
	return NewRunnerWithOptions(httpTimeout, tcpTimeout, false)
}

func NewRunnerWithOptions(httpTimeout, tcpTimeout time.Duration, allowPrivate bool) *Runner {
	if httpTimeout <= 0 {
		httpTimeout = 5 * time.Second
	}
	if tcpTimeout <= 0 {
		tcpTimeout = 4 * time.Second
	}
	httpDialer := &net.Dialer{Timeout: httpTimeout}
	runner := &Runner{tcpDialer: net.Dialer{Timeout: tcpTimeout}, allowPrivate: allowPrivate}
	if !allowPrivate {
		httpDialer.Control = guardedDialControl
		runner.tcpDialer.Control = guardedDialControl
	}
	transport := &http.Transport{
		DialContext: httpDialer.DialContext,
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
	runner.httpClient = client
	return runner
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
	ctx, cancel := context.WithTimeout(ctx, r.httpClient.Timeout)
	defer cancel()
	if err := ValidateTargetURLContext(ctx, targetURL, r.allowPrivate); err != nil {
		sample.Reachable = false
		sample.ErrorCode = classifyDialErr(err)
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		sample.ErrorCode = "request_invalid"
		return
	}
	req.Header.Set("User-Agent", "amahane-sla-probe/1.0")
	resp, err := r.httpClient.Do(req)
	sample.LatencyMs = int(time.Since(started).Milliseconds())
	if err != nil {
		sample.Reachable = false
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
	// net/http validates Location for redirect statuses it follows. Also reject
	// malformed locations on other 3xx responses (such as 300).
	if resp.StatusCode >= 300 && resp.StatusCode < 400 && resp.Header.Get("Location") != "" {
		if _, err := resp.Location(); err != nil {
			sample.ErrorCode = "redirect_invalid"
			return
		}
	}
	sample.Reachable = resp.StatusCode >= 200 && resp.StatusCode < 400
	if sample.Source != sla.SourceWings {
		sample.Reachable = resp.StatusCode >= 200 && resp.StatusCode < 500 && resp.StatusCode != http.StatusNotFound
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		sample.Reachable = true
		sample.ErrorCode = "auth_required"
	} else if !sample.Reachable {
		sample.ErrorCode = fmt.Sprintf("http_%d", resp.StatusCode)
	}
}

func (r *Runner) probeTCP(ctx context.Context, address string, sample *proto.Sample) {
	started := time.Now()
	conn, err := r.tcpDialer.DialContext(ctx, "tcp", address)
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
	case errors.Is(err, ErrAddressBlocked):
		return "address_blocked"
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
