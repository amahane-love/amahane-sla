package web

import (
	"context"
	"embed"
	"encoding/json"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/proto"
	"github.com/amahane-love/amahane-sla/internal/store"
)

//go:embed static
var staticFS embed.FS

type cachedSnapshot struct {
	payload []byte
	at      time.Time
}

type Server struct {
	cfg    config.HubConfig
	store  *store.Store
	logger *slog.Logger
	mu     sync.Mutex
	cache  map[string]cachedSnapshot
}

func NewServer(cfg config.HubConfig, st *store.Store, logger *slog.Logger) *Server {
	return &Server{
		cfg:    cfg,
		store:  st,
		logger: logger,
		cache:  make(map[string]cachedSnapshot),
	}
}

func (s *Server) InvalidateCache() {
	s.mu.Lock()
	clear(s.cache)
	s.mu.Unlock()
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /api/status", s.handleStatus)
	mux.HandleFunc("GET /assets/", s.handleAsset)
	mux.HandleFunc("POST /internal/ingest", s.handleIngest)
	mux.HandleFunc("GET /internal/sync", s.handleSync)
	mux.HandleFunc("GET /internal/targets", s.handleTargets)
	mux.HandleFunc("GET /", s.handleIndex)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// ServeMux redirects unclean paths before dispatching, so reject them
		// explicitly in the asset subtree without altering other routes.
		if strings.HasPrefix(r.URL.Path, assetPrefix) && assetName(r.URL) == "" {
			http.NotFound(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (s *Server) resolveProject(r *http.Request) string {
	if q := strings.TrimSpace(r.URL.Query().Get("project")); q != "" {
		return q
	}
	host := strings.ToLower(strings.TrimSpace(r.Host))
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if p, ok := s.cfg.HostProjects[host]; ok && p != "" {
		return p
	}
	return s.cfg.ProjectName
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ping(r.Context()); err != nil {
		http.Error(w, `{"ok":false,"error":"db_unavailable"}`, http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(proto.HeartbeatResponse{
		OK:         true,
		HubID:      s.cfg.HubID,
		Region:     s.cfg.HubRegion,
		ServerTime: time.Now().UTC(),
	})
}

const assetPrefix = "/assets/"

func assetName(u *url.URL) string {
	name, ok := strings.CutPrefix(u.Path, assetPrefix)
	if !ok {
		return ""
	}
	if name == "." || !fs.ValidPath(name) || strings.Contains(name, `\`) || u.EscapedPath() != u.Path {
		return ""
	}
	return name
}

func (s *Server) handleAsset(w http.ResponseWriter, r *http.Request) {
	name := assetName(r.URL)
	var contentType string
	switch path.Ext(name) {
	case ".js":
		contentType = "application/javascript; charset=utf-8"
	case ".css":
		contentType = "text/css; charset=utf-8"
	case ".woff2":
		contentType = "font/woff2"
	case ".webp":
		contentType = "image/webp"
	case ".svg":
		contentType = "image/svg+xml"
	default:
		http.NotFound(w, r)
		return
	}
	data, err := staticFS.ReadFile("static/assets/" + name)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" && r.URL.Path != "/status" {
		http.NotFound(w, r)
		return
	}
	data, err := staticFS.ReadFile("static/index.html")
	if err != nil {
		http.Error(w, "status ui unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	project := s.resolveProject(r)

	s.mu.Lock()
	if entry, ok := s.cache[project]; ok && len(entry.payload) > 0 && now.Sub(entry.at) < s.cfg.SnapshotTTL {
		payload := entry.payload
		s.mu.Unlock()
		s.writeJSONBytes(w, payload)
		return
	}
	s.mu.Unlock()

	resp, err := s.store.BuildStatusResponse(r.Context(), now, project, s.cfg.HubID, s.cfg.ExpectedObservers, s.cfg.PeerStaleAfter)
	if err != nil {
		s.logger.Error("build status response failed", "project", project, "error", err)
		http.Error(w, `{"error":"internal_error"}`, http.StatusInternalServerError)
		return
	}
	payload, err := json.Marshal(resp)
	if err != nil {
		http.Error(w, `{"error":"encode_error"}`, http.StatusInternalServerError)
		return
	}
	s.mu.Lock()
	s.cache[project] = cachedSnapshot{payload: payload, at: now}
	s.mu.Unlock()

	s.writeJSONBytes(w, payload)
}

func (s *Server) writeJSONBytes(w http.ResponseWriter, payload []byte) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload)
}

func (s *Server) handleIngest(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil {
		http.Error(w, `{"error":"bad_body"}`, http.StatusBadRequest)
		return
	}
	ts := r.Header.Get(proto.HeaderTimestamp)
	sig := r.Header.Get(proto.HeaderSignature)
	if err := proto.VerifyRequest(s.cfg.HMACSecret, ts, sig, body, time.Now().UTC(), 2*time.Minute); err != nil {
		http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		return
	}
	var report proto.ProbeReport
	if err := json.Unmarshal(body, &report); err != nil || report.ProbeID == "" {
		http.Error(w, `{"error":"invalid_payload"}`, http.StatusBadRequest)
		return
	}
	role := "probe"
	allowed := len(s.cfg.ExpectedObservers) == 0
	for _, obs := range s.cfg.ExpectedObservers {
		if obs.ID == report.ProbeID {
			allowed = true
			if obs.Role != "" {
				role = obs.Role
			}
			break
		}
	}
	if !allowed {
		http.Error(w, `{"error":"unexpected_observer"}`, http.StatusForbidden)
		return
	}
	if err := s.store.IngestReport(r.Context(), report, role, time.Now().UTC(), true); err != nil {
		s.logger.Error("ingest report failed", "probe", report.ProbeID, "error", err)
		http.Error(w, `{"error":"ingest_failed"}`, http.StatusInternalServerError)
		return
	}
	s.InvalidateCache()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"ok":true}`))
}

func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	afterStr := r.URL.Query().Get("after")
	afterSeq, err := strconv.ParseInt(afterStr, 10, 64)
	if err != nil || afterSeq < 0 {
		afterSeq = 0
	}
	ts := r.Header.Get(proto.HeaderTimestamp)
	sig := r.Header.Get(proto.HeaderSignature)
	if err := proto.VerifyRequest(s.cfg.HMACSecret, ts, sig, []byte("after="+strconv.FormatInt(afterSeq, 10)), time.Now().UTC(), 2*time.Minute); err != nil {
		http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		return
	}
	records, nextCursor, err := s.store.ListOutboxAfter(r.Context(), afterSeq, 300)
	if err != nil {
		http.Error(w, `{"error":"sync_failed"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(proto.SyncResponse{
		PeerID:     s.cfg.HubID,
		Region:     s.cfg.HubRegion,
		ServerTime: time.Now().UTC(),
		NextCursor: nextCursor,
		Records:    records,
	})
}

func (s *Server) handleTargets(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	ts := r.Header.Get(proto.HeaderTimestamp)
	sig := r.Header.Get(proto.HeaderSignature)
	if err := proto.VerifyRequest(s.cfg.HMACSecret, ts, sig, []byte("targets"), time.Now().UTC(), 2*time.Minute); err != nil {
		http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
	defer cancel()
	bridgeTargets, err := s.store.ListBridgeProbeTargets(ctx)
	if err != nil {
		s.logger.Error("load bridge probe targets failed", "error", err)
		http.Error(w, `{"error":"targets_failed"}`, http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(map[string]any{"targets": config.MergeTargets(s.cfg.Targets, bridgeTargets)})
}
