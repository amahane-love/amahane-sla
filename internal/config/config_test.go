package config

import (
	"testing"
	"time"
)

func TestLoadHubConfigAndValidation(t *testing.T) {
	t.Setenv("SLA_HMAC_SECRET", "super-secret-token-value-1234")
	t.Setenv("SLA_HUB_ID", "sla-1")
	t.Setenv("SLA_HUB_REGION", "eu-1")
	t.Setenv("SLA_PEER_ID", "sla-2")
	t.Setenv("SLA_PEER_REGION", "eu-2")
	t.Setenv("SLA_PEER_URL", "https://peer.example.invalid/")
	t.Setenv("SLA_PROJECT_NAME", "cloud")
	t.Setenv("SLA_HOST_PROJECTS_JSON", `{"status.cloud.example.invalid":"cloud","status.example.invalid":"main"}`)
	t.Setenv("SLA_TARGETS_JSON", `[{"componentId":"cloud:site","publicId":"site","project":"cloud","kind":"service","name":"Cloud site","probeType":"http","url":"https://cloud.example.invalid/","intervalSec":60}]`)

	cfg, err := LoadHubConfig()
	if err != nil {
		t.Fatalf("LoadHubConfig failed: %v", err)
	}
	if cfg.HubID != "sla-1" || cfg.SyncPeerURL != "https://peer.example.invalid" {
		t.Fatalf("unexpected hub/peer values: %+v", cfg)
	}
	if cfg.HostProjects["status.example.invalid"] != "main" {
		t.Fatalf("expected host project mapping, got: %+v", cfg.HostProjects)
	}
	if len(cfg.ExpectedObservers) != 2 {
		t.Fatalf("expected 2 observers, got %d", len(cfg.ExpectedObservers))
	}
	if cfg.SyncInterval != 15*time.Second {
		t.Fatalf("unexpected sync interval: %s", cfg.SyncInterval)
	}
}

func TestLoadHubConfigRejectsShortSecret(t *testing.T) {
	t.Setenv("SLA_HMAC_SECRET", "short")
	t.Setenv("SLA_HUB_ID", "sla-1")
	if _, err := LoadHubConfig(); err == nil {
		t.Fatal("expected error for short HMAC secret")
	}
}

func TestLoadProbeConfig(t *testing.T) {
	t.Setenv("SLA_HMAC_SECRET", "super-secret-token-value-1234")
	t.Setenv("SLA_PROBE_ID", "sla-probe-2")
	t.Setenv("SLA_HUB_URLS", "https://sla1.example.invalid/,https://sla2.example.invalid")
	t.Setenv("SLA_TARGETS_JSON", `[{"componentId":"node:eu-1","kind":"node","name":"eu-1","probeType":"tcp","address":"127.0.0.1:8080"}]`)

	cfg, err := LoadProbeConfig()
	if err != nil {
		t.Fatalf("LoadProbeConfig failed: %v", err)
	}
	if len(cfg.HubURLs) != 2 || cfg.HubURLs[0] != "https://sla1.example.invalid" {
		t.Fatalf("unexpected hub urls: %+v", cfg.HubURLs)
	}
}
