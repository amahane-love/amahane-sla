// Package sla projects scheduled availability observations into public status.
package sla

import "time"

const (
	StatusOK          = "ok"
	StatusDegraded    = "degraded"
	StatusDown        = "down"
	StatusMaintenance = "maintenance"
	StatusUnknown     = "unknown"
	DayNoData         = "nodata"

	Window24h = "24h"
	Window7d  = "7d"
	Window30d = "30d"
	Window90d = "90d"

	CapacityOpen = "open"
	CapacityFull = "full"

	SourceService = "service"
	SourceWings   = "wings"

	ReasonMaintenance         = "maintenance"
	ReasonOperatorBroken      = "operator_broken"
	ReasonWingsHold           = "wings_hold"
	ReasonSlowProbe           = "slow_probe"
	ReasonProbeFailed         = "probe_failed"
	ReasonTelemetryStale      = "telemetry_stale"
	ReasonUnconfigured        = "unconfigured"
	ReasonInsufficientHistory = "insufficient_history"

	ProvenanceV2 = "v2"
)

type Policy struct {
	ServiceInterval      time.Duration
	NodeInterval         time.Duration
	ServiceStaleAfter    time.Duration
	NodeStaleAfter       time.Duration
	DegradedLatency      time.Duration
	SettlementGrace      time.Duration
	MaxClockSkew         time.Duration
	DayDownDuration      time.Duration // Deprecated: day bands use proportional thresholds.
	DayDownBelowUptime   float64
	DayOKMinUptime       float64
	DayOKMinHealthyRatio float64
	DayMaxUnknownRatio   float64
	MinCoverageRatio     float64
	StatusWindowDays     int
	SnapshotTTL          time.Duration
}

func DefaultPolicy() Policy {
	return Policy{
		ServiceInterval: time.Minute, NodeInterval: 7 * time.Minute,
		ServiceStaleAfter: 5 * time.Minute, NodeStaleAfter: 30 * time.Minute,
		DegradedLatency: 2 * time.Second, SettlementGrace: 90 * time.Second,
		MaxClockSkew: 30 * time.Second, DayDownDuration: 30 * time.Minute,
		DayDownBelowUptime: 95, DayOKMinUptime: 99.9, DayOKMinHealthyRatio: 99, DayMaxUnknownRatio: 0.05,
		MinCoverageRatio: 0.95,
		StatusWindowDays: 90, SnapshotTTL: time.Minute,
	}
}

type ProbeObservation struct {
	ComponentID  string
	EpochID      int64
	SlotAt       time.Time
	ObservedAt   time.Time
	Reachable    bool
	Latency      time.Duration
	ErrorCode    string
	Source       string
	SlotRejected bool
}

type CadenceEpoch struct {
	EpochID     int64
	ComponentID string
	StartedAt   time.Time
	EndedAt     *time.Time
	Interval    time.Duration
	PhaseOffset time.Duration
}

type LifecycleInterval struct {
	ComponentID    string
	OperatorStatus string
	StartedAt      time.Time
	EndedAt        *time.Time
}

type DailyRecord struct {
	ComponentID    string
	Day            time.Time // UTC midnight
	OKSec          int64
	DegradedSec    int64
	DownSec        int64
	MaintenanceSec int64
	UnknownSec     int64
	ExpectedSec    int64
	ObservedSec    int64
	SampleCount    int
	Provenance     string
}

type CoverageSummary struct {
	ObservedSeconds int64   `json:"observedSeconds"`
	ExpectedSeconds int64   `json:"expectedSeconds"`
	Ratio           float64 `json:"ratio"`
	Insufficient    bool    `json:"insufficient,omitempty"`
}

type DayBand struct {
	Day    string   `json:"day"`
	State  string   `json:"state"`
	Uptime *float64 `json:"uptime"`
}

type ComponentStatus struct {
	ID           string                     `json:"id,omitempty"`
	Project      string                     `json:"project,omitempty"`
	Domain       string                     `json:"domain,omitempty"`
	Country      string                     `json:"country,omitempty"`
	Kind         string                     `json:"kind"`
	Name         string                     `json:"name"`
	NodeCode     string                     `json:"nodeCode,omitempty"`
	NodeState    string                     `json:"nodeState,omitempty"`
	Capacity     string                     `json:"capacity,omitempty"`
	Status       string                     `json:"status"`
	StatusReason string                     `json:"statusReason,omitempty"`
	CheckedAt    *time.Time                 `json:"checkedAt,omitempty"`
	Uptime       map[string]*float64        `json:"uptime"`
	Coverage     map[string]CoverageSummary `json:"coverage,omitempty"`
	Days         []DayBand                  `json:"days"`
}

type StatusResponse struct {
	GeneratedAt time.Time         `json:"generatedAt"`
	Project     string            `json:"project"`
	Components  []ComponentStatus `json:"components"`
}

// CurrentInput carries the latest probe for callers without accepted history.
type CurrentInput struct {
	OperatorStatus string
	Configured     bool
	WingsHold      bool
	Probe          *ProbeObservation
}

// ComponentInput contains the history of one component. ID is also the
// storage key (including the "node:" prefix for a node) and is private for nodes.
type ComponentInput struct {
	ID           string
	Project      string `json:"project,omitempty"`
	Domain       string `json:"domain,omitempty"`
	Country      string `json:"country,omitempty"`
	Kind         string
	Name         string
	NodeCode     string
	NodeState    string
	Capacity     string
	Current      CurrentInput
	Observations []ProbeObservation
	Epochs       []CadenceEpoch
	Lifecycle    []LifecycleInterval
	Daily        []DailyRecord
}
