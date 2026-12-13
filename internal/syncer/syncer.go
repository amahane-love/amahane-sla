package syncer

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/store"
)

type PeerSyncClient struct {
	hubID   string
	secret  []byte
	peerURL string
	client  *http.Client
	nowFn   func() time.Time
}

func NewPeerSyncClient(hubID string, secret []byte, peerURL string, connectAddr ...string) *PeerSyncClient {
	dialTarget := ""
	if len(connectAddr) > 0 {
		dialTarget = strings.TrimSpace(connectAddr[0])
	}
	transport := &http.Transport{}
	if dialTarget != "" {
		dialer := &net.Dialer{Timeout: 5 * time.Second}
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, dialTarget)
		}
	}
	return &PeerSyncClient{
		hubID:   hubID,
		secret:  secret,
		peerURL: peerURL,
		client: &http.Client{
			Timeout:       8 * time.Second,
			Transport:     transport,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (c *PeerSyncClient) currentTime(startedAt, base time.Time) time.Time {
	if c.nowFn != nil {
		return c.nowFn()
	}
	if base.IsZero() {
		return time.Now().UTC()
	}
	return base.Add(time.Since(startedAt))
}

func (c *PeerSyncClient) SyncOnce(ctx context.Context, st *store.Store, peerID string, now time.Time) (int, error) {
	if c.peerURL == "" {
		return 0, nil
	}
	startedAt := time.Now()
	totalApplied := 0
	for page := 0; page < 50; page++ {
		cursor, err := st.PeerCursor(ctx, peerID)
		if err != nil {
			return totalApplied, err
		}
		url := fmt.Sprintf("%s/internal/sync?after=%d", c.peerURL, cursor)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return totalApplied, err
		}
		ts := strconv.FormatInt(c.currentTime(startedAt, now).Unix(), 10)
		sig := proto.SignPayload(c.secret, ts, []byte(fmt.Sprintf("after=%d", cursor)))
		req.Header.Set(proto.HeaderProbeID, c.hubID)
		req.Header.Set(proto.HeaderTimestamp, ts)
		req.Header.Set(proto.HeaderSignature, sig)

		resp, err := c.client.Do(req)
		if err != nil {
			return totalApplied, err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if readErr != nil {
			return totalApplied, readErr
		}
		receivedAt := c.currentTime(startedAt, now)
		if resp.StatusCode != http.StatusOK {
			return totalApplied, fmt.Errorf("peer sync status %d", resp.StatusCode)
		}
		var payload proto.SyncResponse
		if err := json.Unmarshal(body, &payload); err != nil {
			return totalApplied, err
		}
		if payload.PeerID != "" && payload.PeerID != peerID {
			return totalApplied, fmt.Errorf("peer sync response identifies a different peer")
		}
		if payload.NextCursor < cursor {
			return totalApplied, fmt.Errorf("peer sync cursor moved backwards: %d < %d", payload.NextCursor, cursor)
		}
		lastSeq := cursor
		for _, rec := range payload.Records {
			if rec.Seq <= lastSeq {
				return totalApplied, fmt.Errorf("peer sync record sequence not increasing: %d <= %d", rec.Seq, lastSeq)
			}
			lastSeq = rec.Seq
		}
		if payload.NextCursor != lastSeq {
			return totalApplied, fmt.Errorf("peer sync cursor does not match the last sequence: %d != %d", payload.NextCursor, lastSeq)
		}
		applied, err := st.ApplyPeerSync(ctx, peerID, payload.Region, payload.NextCursor, payload.Records, receivedAt)
		if err != nil {
			return totalApplied, err
		}
		totalApplied += applied
		if len(payload.Records) == 0 || payload.NextCursor <= cursor {
			break
		}
	}
	return totalApplied, nil
}

type ReportSender struct {
	probeID string
	secret  []byte
	client  *http.Client
}

func NewReportSender(probeID string, secret []byte, timeout time.Duration) *ReportSender {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &ReportSender{
		probeID: probeID,
		secret:  secret,
		client: &http.Client{
			Timeout:       timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (s *ReportSender) SendReport(ctx context.Context, hubURL string, report proto.ProbeReport, now time.Time) error {
	body, err := json.Marshal(report)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hubURL+"/internal/ingest", bytes.NewReader(body))
	if err != nil {
		return err
	}
	ts := strconv.FormatInt(now.UTC().Unix(), 10)
	sig := proto.SignPayload(s.secret, ts, body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(proto.HeaderProbeID, s.probeID)
	req.Header.Set(proto.HeaderTimestamp, ts)
	req.Header.Set(proto.HeaderSignature, sig)

	resp, err := s.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("hub %s ingest returned HTTP %d", hubURL, resp.StatusCode)
	}
	return nil
}

// FetchTargets downloads the target list from a hub when configured dynamically.
func FetchTargets(ctx context.Context, syncURL, probeID string, secret []byte, now time.Time) ([]config.TargetConfig, error) {
	if syncURL == "" {
		return nil, nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, syncURL+"/internal/targets", nil)
	if err != nil {
		return nil, err
	}
	ts := strconv.FormatInt(now.UTC().Unix(), 10)
	sig := proto.SignPayload(secret, ts, []byte("targets"))
	req.Header.Set(proto.HeaderProbeID, probeID)
	req.Header.Set(proto.HeaderTimestamp, ts)
	req.Header.Set(proto.HeaderSignature, sig)
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("targets sync returned HTTP %d", resp.StatusCode)
	}
	var payload struct {
		Targets []config.TargetConfig `json:"targets"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&payload); err != nil {
		return nil, err
	}
	return payload.Targets, nil
}
