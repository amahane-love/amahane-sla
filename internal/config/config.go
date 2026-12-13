package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

type ProbePeer struct {
	ID     string `json:"id"`
	Region string `json:"region"`
	Role   string `json:"role"`
	URL    string `json:"url,omitempty"`
}

type TargetConfig struct {
	ComponentID string `json:"componentId"`
	PublicID    string `json:"publicId,omitempty"`
	Project     string `json:"project,omitempty"`
	Domain      string `json:"domain,omitempty"`
	Country     string `json:"country,omitempty"`
	Kind        string `json:"kind"` // service | node
	Name        string `json:"name"`
	NodeCode    string `json:"nodeCode,omitempty"`
	ProbeType   string `json:"probeType"` // http | tcp
	URL         string `json:"url"`
	Address     string `json:"address,omitempty"`
	IntervalSec int    `json:"intervalSec"`
	PhaseSec    int    `json:"phaseSec"`
}

// MergeTargets deduplicates targets by component ID, with the first occurrence winning.
func MergeTargets(primary, secondary []TargetConfig) []TargetConfig {
	out := make([]TargetConfig, 0, len(primary)+len(secondary))
	seen := make(map[string]struct{}, cap(out))
	for _, group := range [][]TargetConfig{primary, secondary} {
		for _, t := range group {
			if _, ok := seen[t.ComponentID]; !ok {
				seen[t.ComponentID] = struct{}{}
				out = append(out, t)
			}
		}
	}
	return out
}

type HubConfig struct {
	ListenAddr        string
	DBPath            string
	ProjectName       string
	HostProjects      map[string]string
	HubID             string
	HubRegion         string
	PublicOrigins     []string
	HMACSecret        []byte
	SyncPeerURL       string
	SyncPeerID        string
	SyncPeerRegion    string
	SyncPeerAddr      string
	SyncInterval      time.Duration
	PeerStaleAfter    time.Duration
	SnapshotTTL       time.Duration
	ProbeInterval     time.Duration
	BridgeOrigin      string
	BridgeNodesURL    string
	BridgeSecret      []byte
	BridgeProject     string
	BridgeInterval    time.Duration
	AlertDiscordHook  string
	AlertTelegramBot  string
	AlertTelegramChat string
	AlertCooldown     time.Duration
	ExpectedObservers []ProbePeer
	Targets           []TargetConfig
}

type ProbeConfig struct {
	ProbeID       string
	Region        string
	HMACSecret    []byte
	HubURLs       []string
	Interval      time.Duration
	HTTPTimeout   time.Duration
	TCPTimeout    time.Duration
	QueueCapacity int
	Targets       []TargetConfig
	TargetSyncURL string
}

func LoadHubConfig() (HubConfig, error) {
	secret := strings.TrimSpace(os.Getenv("SLA_HMAC_SECRET"))
	if len(secret) < 16 {
		return HubConfig{}, errors.New("SLA_HMAC_SECRET must be at least 16 characters")
	}
	hubID := strings.TrimSpace(os.Getenv("SLA_HUB_ID"))
	if hubID == "" {
		return HubConfig{}, errors.New("SLA_HUB_ID is required")
	}
	hubRegion := envOr("SLA_HUB_REGION", hubID)
	dbPath := envOr("SLA_DB_PATH", "/var/lib/amahane-sla/sla.db")
	listenAddr := envOr("SLA_LISTEN_ADDR", "127.0.0.1:42210")
	projectName := envOr("SLA_PROJECT_NAME", "cloud")

	hostProjects := map[string]string{}
	if raw := strings.TrimSpace(os.Getenv("SLA_HOST_PROJECTS_JSON")); raw != "" {
		var parsed map[string]string
		if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
			return HubConfig{}, fmt.Errorf("invalid SLA_HOST_PROJECTS_JSON: %w", err)
		}
		for k, v := range parsed {
			hostProjects[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
		}
	}

	var targets []TargetConfig
	if raw := strings.TrimSpace(os.Getenv("SLA_TARGETS_JSON")); raw != "" {
		if err := json.Unmarshal([]byte(raw), &targets); err != nil {
			return HubConfig{}, fmt.Errorf("invalid SLA_TARGETS_JSON: %w", err)
		}
	}
	for i := range targets {
		if targets[i].Project == "" {
			targets[i].Project = projectName
		}
		if err := validateTarget(&targets[i]); err != nil {
			return HubConfig{}, fmt.Errorf("target[%d]: %w", i, err)
		}
	}

	var observers []ProbePeer
	if raw := strings.TrimSpace(os.Getenv("SLA_OBSERVERS_JSON")); raw != "" {
		if err := json.Unmarshal([]byte(raw), &observers); err != nil {
			return HubConfig{}, fmt.Errorf("invalid SLA_OBSERVERS_JSON: %w", err)
		}
	}
	if len(observers) == 0 {
		observers = append(observers, ProbePeer{ID: hubID, Region: hubRegion, Role: "hub"})
		if peerID := strings.TrimSpace(os.Getenv("SLA_PEER_ID")); peerID != "" {
			observers = append(observers, ProbePeer{
				ID:     peerID,
				Region: envOr("SLA_PEER_REGION", peerID),
				Role:   "hub",
				URL:    strings.TrimRight(strings.TrimSpace(os.Getenv("SLA_PEER_URL")), "/"),
			})
		}
	}

	syncPeerURL := strings.TrimRight(strings.TrimSpace(os.Getenv("SLA_PEER_URL")), "/")
	if syncPeerURL != "" {
		if _, err := url.ParseRequestURI(syncPeerURL); err != nil {
			return HubConfig{}, fmt.Errorf("invalid SLA_PEER_URL: %w", err)
		}
	}

	bridgeOrigin := strings.TrimRight(strings.TrimSpace(os.Getenv("SLA_BRIDGE_STATUS_URL")), "/")
	if bridgeOrigin != "" {
		if _, err := url.ParseRequestURI(bridgeOrigin); err != nil {
			return HubConfig{}, errors.New("invalid SLA_BRIDGE_STATUS_URL")
		}
	}

	bridgeNodesURL := strings.TrimSpace(os.Getenv("SLA_BRIDGE_NODES_URL"))
	if bridgeNodesURL != "" {
		u, err := url.ParseRequestURI(bridgeNodesURL)
		if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || strings.Contains(bridgeNodesURL, "#") {
			return HubConfig{}, errors.New("SLA_BRIDGE_NODES_URL must be an absolute HTTPS URL without userinfo or a fragment")
		}
	}
	bridgeSecret := strings.TrimSpace(os.Getenv("SLA_BRIDGE_SECRET"))
	if bridgeSecret == "" {
		bridgeSecret = secret
	} else if len(bridgeSecret) < 16 {
		return HubConfig{}, errors.New("SLA_BRIDGE_SECRET must be at least 16 characters")
	}

	return HubConfig{
		ListenAddr:        listenAddr,
		DBPath:            dbPath,
		ProjectName:       projectName,
		HostProjects:      hostProjects,
		HubID:             hubID,
		HubRegion:         hubRegion,
		PublicOrigins:     splitCSV(os.Getenv("SLA_PUBLIC_ORIGINS")),
		HMACSecret:        []byte(secret),
		SyncPeerURL:       syncPeerURL,
		SyncPeerID:        strings.TrimSpace(os.Getenv("SLA_PEER_ID")),
		SyncPeerRegion:    envOr("SLA_PEER_REGION", strings.TrimSpace(os.Getenv("SLA_PEER_ID"))),
		SyncPeerAddr:      strings.TrimSpace(os.Getenv("SLA_PEER_CONNECT_ADDR")),
		SyncInterval:      envDuration("SLA_SYNC_INTERVAL", 15*time.Second),
		PeerStaleAfter:    envDuration("SLA_PEER_STALE_AFTER", 3*time.Minute),
		SnapshotTTL:       envDuration("SLA_SNAPSHOT_TTL", 30*time.Second),
		ProbeInterval:     envDuration("SLA_PROBE_INTERVAL", time.Minute),
		BridgeOrigin:      bridgeOrigin,
		BridgeNodesURL:    bridgeNodesURL,
		BridgeSecret:      []byte(bridgeSecret),
		BridgeProject:     envOr("SLA_BRIDGE_PROJECT", projectName),
		BridgeInterval:    envDuration("SLA_BRIDGE_INTERVAL", time.Minute),
		AlertDiscordHook:  strings.TrimSpace(os.Getenv("SLA_ALERT_DISCORD_WEBHOOK")),
		AlertTelegramBot:  strings.TrimSpace(os.Getenv("SLA_ALERT_TELEGRAM_BOT_TOKEN")),
		AlertTelegramChat: strings.TrimSpace(os.Getenv("SLA_ALERT_TELEGRAM_CHAT_ID")),
		AlertCooldown:     envDuration("SLA_ALERT_COOLDOWN", 5*time.Minute),
		ExpectedObservers: observers,
		Targets:           targets,
	}, nil
}

func LoadProbeConfig() (ProbeConfig, error) {
	secret := strings.TrimSpace(os.Getenv("SLA_HMAC_SECRET"))
	if len(secret) < 16 {
		return ProbeConfig{}, errors.New("SLA_HMAC_SECRET must be at least 16 characters")
	}
	probeID := strings.TrimSpace(os.Getenv("SLA_PROBE_ID"))
	if probeID == "" {
		return ProbeConfig{}, errors.New("SLA_PROBE_ID is required")
	}
	hubURLs := splitCSV(os.Getenv("SLA_HUB_URLS"))
	if len(hubURLs) == 0 {
		return ProbeConfig{}, errors.New("SLA_HUB_URLS is required")
	}
	for _, u := range hubURLs {
		if _, err := url.ParseRequestURI(u); err != nil {
			return ProbeConfig{}, fmt.Errorf("invalid hub url %q: %w", u, err)
		}
	}
	var targets []TargetConfig
	if raw := strings.TrimSpace(os.Getenv("SLA_TARGETS_JSON")); raw != "" {
		if err := json.Unmarshal([]byte(raw), &targets); err != nil {
			return ProbeConfig{}, fmt.Errorf("invalid SLA_TARGETS_JSON: %w", err)
		}
	}
	for i := range targets {
		if err := validateTarget(&targets[i]); err != nil {
			return ProbeConfig{}, fmt.Errorf("target[%d]: %w", i, err)
		}
	}
	return ProbeConfig{
		ProbeID:       probeID,
		Region:        envOr("SLA_PROBE_REGION", probeID),
		HMACSecret:    []byte(secret),
		HubURLs:       hubURLs,
		Interval:      envDuration("SLA_PROBE_INTERVAL", time.Minute),
		HTTPTimeout:   envDuration("SLA_HTTP_TIMEOUT", 5*time.Second),
		TCPTimeout:    envDuration("SLA_TCP_TIMEOUT", 4*time.Second),
		QueueCapacity: envInt("SLA_QUEUE_CAPACITY", 512),
		Targets:       targets,
		TargetSyncURL: strings.TrimRight(strings.TrimSpace(os.Getenv("SLA_TARGET_SYNC_URL")), "/"),
	}, nil
}

func validateTarget(t *TargetConfig) error {
	if strings.TrimSpace(t.ComponentID) == "" {
		return errors.New("componentId is required")
	}
	if t.Kind == "" {
		t.Kind = "service"
	}
	if t.Kind != "service" && t.Kind != "node" {
		return fmt.Errorf("invalid kind %q", t.Kind)
	}
	if t.Name == "" {
		t.Name = t.ComponentID
	}
	if t.ProbeType == "" {
		t.ProbeType = "http"
	}
	if t.ProbeType != "http" && t.ProbeType != "tcp" {
		return fmt.Errorf("invalid probeType %q", t.ProbeType)
	}
	if t.ProbeType == "http" {
		if _, err := url.ParseRequestURI(t.URL); err != nil {
			return fmt.Errorf("invalid url %q: %w", t.URL, err)
		}
	} else if strings.TrimSpace(t.Address) == "" {
		return errors.New("address is required for tcp target")
	}
	if t.IntervalSec <= 0 {
		t.IntervalSec = 60
	}
	return nil
}

func envOr(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) time.Duration {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return n
		}
	}
	return fallback
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimRight(strings.TrimSpace(p), "/")
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
