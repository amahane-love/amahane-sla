package sla

import (
	"strings"
	"time"
)

func EvaluateCurrent(asOf time.Time, policy Policy, input CurrentInput) (status string, checkedAt *time.Time, reason string) {
	probe := input.Probe
	// Historical folding tolerates clock skew; the live badge never shows
	// a future check or allows one to mask stale telemetry.
	valid := probe != nil && IsAcceptedObservation(asOf, 0, *probe)
	if input.OperatorStatus == StatusMaintenance {
		if valid {
			at := probe.ObservedAt.UTC()
			checkedAt = &at
		}
		return StatusMaintenance, checkedAt, ReasonMaintenance
	}
	if input.OperatorStatus == "broken" {
		return StatusDown, nil, ReasonOperatorBroken
	}
	if !input.Configured {
		return StatusUnknown, nil, ReasonUnconfigured
	}
	if !valid {
		return StatusUnknown, nil, ReasonTelemetryStale
	}
	staleAfter := policy.ServiceStaleAfter
	if probe.Source == SourceWings {
		staleAfter = policy.NodeStaleAfter
	}
	if asOf.Sub(probe.ObservedAt) > staleAfter {
		return StatusUnknown, nil, ReasonTelemetryStale
	}
	at := probe.ObservedAt.UTC()
	switch {
	case !probe.Reachable:
		return StatusDown, &at, safeProbeReason(probe.ErrorCode)
	case input.WingsHold:
		return StatusDegraded, &at, ReasonWingsHold
	case degradedProbe(*probe, policy):
		return StatusDegraded, &at, ReasonSlowProbe
	default:
		return StatusOK, &at, ""
	}
}

// Probe producers supply machine codes. Never echo raw errors, URLs, or
// diagnostics containing arbitrary words or punctuation.
func safeProbeReason(raw string) string {
	code := strings.TrimSpace(raw)
	if len(code) == 0 || len(code) > 64 {
		return ReasonProbeFailed
	}
	for i, c := range code {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || i > 0 && (c == '_' || c == '-')) {
			return ReasonProbeFailed
		}
	}
	return code
}

// BuildResponse preserves the supplied display order and keeps node storage
// keys and unrecognized capacity values out of the public response.
func BuildResponse(asOf time.Time, project string, components []ComponentInput, policy Policy) StatusResponse {
	response := StatusResponse{GeneratedAt: asOf.UTC(), Project: project, Components: make([]ComponentStatus, 0, len(components))}
	today := asOf.UTC().Truncate(utcDay)
	windowDays := policy.StatusWindowDays
	if windowDays <= 0 {
		windowDays = DefaultPolicy().StatusWindowDays
	}
	for _, input := range components {
		status, checkedAt, reason := EvaluateCurrent(asOf, policy, input.Current)
		uptime, coverage := ComputeRollingWindows(asOf, policy, input.Observations, input.Epochs, input.Lifecycle, input.Daily)
		component := ComponentStatus{
			ID: input.ID, Project: input.Project, Kind: input.Kind, Name: input.Name, NodeCode: input.NodeCode, NodeState: input.NodeState,
			Status: status, StatusReason: reason, CheckedAt: checkedAt, Uptime: uptime, Coverage: coverage,
			Days: make([]DayBand, 0, windowDays),
		}
		if input.Kind == "node" {
			component.ID = ""
		}
		if input.Capacity == CapacityOpen || input.Capacity == CapacityFull {
			component.Capacity = input.Capacity
		}
		daily := v2RecordsByDay(input.ID, input.Daily)
		for day := today.AddDate(0, 0, 1-windowDays); !day.After(today); day = day.Add(utcDay) {
			record, exists := daily[day]
			if !exists {
				record.Day = day
			}
			component.Days = append(component.Days, DayBandFromRecord(record, policy))
		}
		response.Components = append(response.Components, component)
	}
	return response
}
