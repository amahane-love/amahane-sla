package syncer

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/sla"
	"github.com/amahane-love/amahane-sla/internal/store"
)

func TestSyncOnceRejectsInvalidPeerPages(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		peer       string
		nextCursor int64
		seqs       []int64
		wantErr    string
		redirect   int
	}{
		{"wrong peer ID", "wrong-peer", 9, []int64{8, 9}, "different peer", 0},
		{"cursor regression", "remote", 6, nil, "moved backwards", 0},
		{"record before cursor", "remote", 9, []int64{6, 9}, "not increasing", 0},
		{"record at cursor", "remote", 8, []int64{7, 8}, "not increasing", 0},
		{"duplicate sequence", "remote", 8, []int64{8, 8}, "not increasing", 0},
		{"out of order", "remote", 9, []int64{9, 8}, "not increasing", 0},
		{"cursor below last record", "remote", 8, []int64{9}, "does not match the last sequence", 0},
		{"empty advancing page", "remote", 8, nil, "does not match the last sequence", 0},
		{"cursor overshoot", "remote", 9, []int64{8}, "does not match the last sequence", 0},
		{"HTTP 302 redirect", "remote", 8, []int64{8}, "peer sync status 302", http.StatusFound},
		{"HTTP 307 redirect", "remote", 8, []int64{8}, "peer sync status 307", http.StatusTemporaryRedirect},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			st, err := store.Open(":memory:", sla.DefaultPolicy())
			if err != nil {
				t.Fatal(err)
			}
			defer st.Close()
			if _, err := st.ApplyPeerSync(ctx, "remote", "eu", 7, nil, now); err != nil {
				t.Fatal(err)
			}
			payload := proto.SyncResponse{PeerID: tc.peer, Region: "eu", NextCursor: tc.nextCursor}
			for _, seq := range tc.seqs {
				payload.Records = append(payload.Records, proto.SyncRecord{
					Kind: "target", Seq: seq, CreatedAt: now, PayloadJSON: `{"componentId":"node:test","probeType":"bridge"}`,
				})
			}
			peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/redirect-target" {
					t.Error("peer sync followed redirect")
					_ = json.NewEncoder(w).Encode(payload)
					return
				}
				if r.URL.Path != "/internal/sync" || r.URL.Query().Get("after") != "7" {
					t.Errorf("unexpected sync request: %s", r.URL)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if tc.redirect != 0 {
					http.Redirect(w, r, "/redirect-target", tc.redirect)
					return
				}
				_ = json.NewEncoder(w).Encode(payload)
			}))
			defer peer.Close()
			client := NewPeerSyncClient("local", []byte("fixture-signing-key"), peer.URL)
			if n, err := client.SyncOnce(ctx, st, "remote", now); n != 0 || err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("SyncOnce() = %d, %v; want zero and error containing %q", n, err, tc.wantErr)
			}
			for id, want := range map[string]int64{"remote": 7, "wrong-peer": 0} {
				if got, err := st.PeerCursor(ctx, id); err != nil || got != want {
					t.Fatalf("cursor for %s = %d, %v; want %d", id, got, err, want)
				}
			}
			resp, err := st.BuildStatusResponse(ctx, now, "cloud", "local", nil, 0)
			if err != nil || len(resp.Components) != 0 {
				t.Fatalf("invalid page changed components: %+v, %v", resp.Components, err)
			}
		})
	}
}

func TestSyncOnceUsesPostReadClockForLaterPageTombstone(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	clock := base
	st, err := store.Open(":memory:", sla.DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	client := NewPeerSyncClient("local", []byte("fixture-signing-key"), "http://peer.invalid")
	client.nowFn = func() time.Time { return clock }
	client.client.Transport = syncRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		payload := proto.SyncResponse{PeerID: "remote", Region: "eu"}
		var signAt, receivedAt time.Time
		switch r.URL.Query().Get("after") {
		case "0":
			signAt, receivedAt = base, base.Add(time.Second)
			payload.NextCursor = 1
			payload.Records = []proto.SyncRecord{{
				Seq: 1, Kind: "target", CreatedAt: receivedAt.Add(2*time.Minute - time.Second),
				PayloadJSON: `{"componentId":"node:test","probeType":"bridge","operatorStatus":"active"}`,
			}}
		case "1":
			signAt, receivedAt = base.Add(time.Second), base.Add(3*time.Second)
			payload.NextCursor = 2
			// The peer emits this during the pull, just inside +2m at body EOF
			// but outside it when the page was signed or the headers arrived.
			payload.Records = []proto.SyncRecord{{
				Seq: 2, Kind: "target", CreatedAt: receivedAt.Add(2*time.Minute - time.Second),
				PayloadJSON: `{"componentId":"node:test","probeType":"bridge","operatorStatus":"closed"}`,
			}}
		case "2":
			signAt, receivedAt = base.Add(3*time.Second), base.Add(3*time.Second)
			payload.NextCursor = 2
		default:
			t.Fatalf("unexpected sync cursor: %s", r.URL)
		}
		if got, want := r.Header.Get(proto.HeaderTimestamp), strconv.FormatInt(signAt.Unix(), 10); got != want {
			t.Errorf("signing timestamp for %s = %q; want %q", r.URL, got, want)
		}
		body, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(&syncClockedBody{reader: strings.NewReader(string(body)), atEOF: func() { clock = receivedAt }}),
		}, nil
	})
	if n, err := client.SyncOnce(ctx, st, "remote", base); err != nil || n != 2 {
		t.Fatalf("SyncOnce() = %d, %v; want active target and page-2 tombstone applied", n, err)
	}
	if cursor, err := st.PeerCursor(ctx, "remote"); err != nil || cursor != 2 {
		t.Fatalf("peer cursor = %d, %v; want 2", cursor, err)
	}
	resp, err := st.BuildStatusResponse(ctx, clock, "cloud", "local", nil, 0)
	if err != nil || len(resp.Components) != 0 {
		t.Fatalf("tombstoned target still visible: %+v, err=%v", resp.Components, err)
	}
}

type syncRoundTripFunc func(*http.Request) (*http.Response, error)

func (f syncRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type syncClockedBody struct {
	reader *strings.Reader
	atEOF  func()
}

func (b *syncClockedBody) Read(p []byte) (int, error) {
	n, err := b.reader.Read(p)
	if err == io.EOF {
		b.atEOF()
	}
	return n, err
}

func TestReportSenderRejectsRedirects(t *testing.T) {
	for _, tc := range []struct {
		status  int
		wantErr string
	}{
		{http.StatusFound, "ingest returned HTTP 302"},
		{http.StatusTemporaryRedirect, "ingest returned HTTP 307"},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/internal/ingest" {
					t.Errorf("unexpected ingest request: %s %s", r.Method, r.URL)
					w.WriteHeader(http.StatusNoContent)
					return
				}
				http.Redirect(w, r, "/redirect-target", tc.status)
			}))
			defer hub.Close()

			sender := NewReportSender("fixture-probe", []byte("fixture-signing-key"), 0)
			if err := sender.SendReport(context.Background(), hub.URL, proto.ProbeReport{}, time.Now()); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("SendReport() error = %v; want error containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestSyncOnceUsesRequestedPeerForLegacyResponse(t *testing.T) {
	now := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)
	ctx := context.Background()
	st, err := store.Open(":memory:", sla.DefaultPolicy())
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("after") {
		case "0":
			_ = json.NewEncoder(w).Encode(proto.SyncResponse{
				Region: "eu", NextCursor: 3, Records: []proto.SyncRecord{{
					Kind: "target", Seq: 3, CreatedAt: now, PayloadJSON: `{"componentId":"node:test","probeType":"bridge"}`,
				}},
			})
		case "3":
			_ = json.NewEncoder(w).Encode(proto.SyncResponse{PeerID: "remote", Region: "eu", NextCursor: 3})
		default:
			t.Errorf("unexpected sync cursor: %s", r.URL)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer peer.Close()
	client := NewPeerSyncClient("local", []byte("fixture-signing-key"), peer.URL)
	if n, err := client.SyncOnce(ctx, st, "remote", now); err != nil || n != 1 {
		t.Fatalf("SyncOnce() = %d, %v; want one valid record", n, err)
	}
	if cursor, err := st.PeerCursor(ctx, "remote"); err != nil || cursor != 3 {
		t.Fatalf("configured peer cursor = %d, %v; want 3", cursor, err)
	}
	if cursor, err := st.PeerCursor(ctx, ""); err != nil || cursor != 0 {
		t.Fatalf("empty peer cursor = %d, %v; want 0", cursor, err)
	}
}
