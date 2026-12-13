package sla

import (
	"sort"
	"strings"
	"time"
)

func EvaluateCurrent(asOf time.Time, policy Policy, input CurrentInput) (status string, checkedAt *time.Time, reason string) {
	probe := input.Probe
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

// EvaluateCurrentWithHistory smooths the live badge without changing the raw
// observations used by daily and rolling uptime calculations.
func EvaluateCurrentWithHistory(asOf time.Time, policy Policy, input CurrentInput, observations []ProbeObservation) (status string, checkedAt *time.Time, reason string) {
	if input.OperatorStatus == "broken" {
		return StatusDown, nil, ReasonOperatorBroken
	}
	maintenance := input.OperatorStatus == StatusMaintenance
	if !maintenance && !input.Configured {
		return StatusUnknown, nil, ReasonUnconfigured
	}
	var newest ProbeObservation
	for _, o := range observations {
		if IsAcceptedObservation(asOf, 0, o) && newerObservation(o, newest) {
			newest = o
		}
	}
	if newest.ObservedAt.IsZero() && input.Probe != nil && IsAcceptedObservation(asOf, 0, *input.Probe) {
		newest = *input.Probe
	}
	if maintenance {
		if !newest.ObservedAt.IsZero() {
			at := newest.ObservedAt.UTC()
			checkedAt = &at
		}
		return StatusMaintenance, checkedAt, ReasonMaintenance
	}
	staleAfter := policy.ServiceStaleAfter
	if newest.Source == SourceWings {
		staleAfter = policy.NodeStaleAfter
	}
	if newest.ObservedAt.IsZero() || asOf.Sub(newest.ObservedAt) > staleAfter {
		return StatusUnknown, nil, ReasonTelemetryStale
	}

	cutoff := asOf.Add(-max(staleAfter*2, 15*time.Minute))
	recent := []ProbeObservation{newest}
	for _, o := range observations {
		if !o.ObservedAt.Before(cutoff) && IsAcceptedObservation(asOf, 0, o) && !o.SlotAt.Equal(newest.SlotAt) {
			recent = append(recent, o)
		}
	}
	sort.SliceStable(recent, func(i, j int) bool { return newerObservation(recent[i], recent[j]) })

	// Only a distinct slot can confirm an outage or a recovery.
	var good, bad, consecutiveFailures, badRuns int
	var previousBad, lastBadReachable bool
	var lastBadReason string
	seen := make(map[time.Time]bool, 6)
	for _, o := range recent {
		if len(seen) == 6 {
			break
		}
		slot := o.SlotAt.UTC()
		if seen[slot] {
			continue
		}
		seen[slot] = true
		if !o.Reachable && consecutiveFailures == len(seen)-1 {
			consecutiveFailures++
		}
		switch {
		case !o.Reachable, degradedProbe(o, policy):
			bad++
			if !previousBad {
				badRuns++
			}
			previousBad = true
			if lastBadReason == "" {
				lastBadReachable = o.Reachable
				lastBadReason = ReasonSlowProbe
				if !o.Reachable {
					lastBadReason = safeProbeReason(o.ErrorCode)
				}
			}
		default:
			if bad == 0 {
				good++ // leading consecutive healthy slots
			}
			previousBad = false
		}
	}
	at := newest.ObservedAt.UTC()
	switch {
	case consecutiveFailures >= 3:
		return StatusDown, &at, lastBadReason
	case input.WingsHold:
		return StatusDegraded, &at, ReasonWingsHold
	case badRuns >= 2, bad >= 2 && good < 2:
		// Separate bad runs indicate flapping. A single outage is cleared by
		// two healthy slots, even while its history is still in the window.
		return StatusDegraded, &at, lastBadReason
	case bad == 1 && good == 1 && len(seen) == 2 && lastBadReachable:
		// With no earlier healthy baseline a lone slow slot was degraded.
		return StatusDegraded, &at, lastBadReason
	case bad == 1 && good == 0 && len(seen) == 1:
		if newest.Reachable {
			return StatusDegraded, &at, lastBadReason
		}
		return StatusUnknown, &at, ReasonInsufficientHistory
	default:
		return StatusOK, &at, ""
	}
}

func newerObservation(a, b ProbeObservation) bool {
	return a.ObservedAt.After(b.ObservedAt) || (a.ObservedAt.Equal(b.ObservedAt) && a.SlotAt.After(b.SlotAt))
}

// Do not apply pre-maintenance verdicts to a component that just resumed.
func liveInputs(asOf time.Time, input ComponentInput) (CurrentInput, []ProbeObservation) {
	var resumedAt time.Time
	for _, l := range input.Lifecycle {
		if sameComponent(input.ID, l.ComponentID) && (l.OperatorStatus == StatusMaintenance || retired(l.OperatorStatus)) &&
			l.EndedAt != nil && !l.EndedAt.After(asOf) && l.EndedAt.After(resumedAt) {
			resumedAt = *l.EndedAt
		}
	}
	current := input.Current
	if resumedAt.IsZero() || current.OperatorStatus == StatusMaintenance {
		return current, input.Observations
	}
	if current.Probe != nil && current.Probe.ObservedAt.Before(resumedAt) {
		current.Probe = nil
	}
	history := make([]ProbeObservation, 0, len(input.Observations))
	for _, o := range input.Observations {
		if !o.ObservedAt.Before(resumedAt) {
			history = append(history, o)
		}
	}
	return current, history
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
		current, history := liveInputs(asOf, input)
		status, checkedAt, reason := EvaluateCurrentWithHistory(asOf, policy, current, history)
		uptime, coverage := ComputeRollingWindows(asOf, policy, input.Observations, input.Epochs, input.Lifecycle, input.Daily)
		component := ComponentStatus{
			ID: input.ID, Project: input.Project, Domain: input.Domain, Country: input.Country, Kind: input.Kind, Name: input.Name, NodeCode: input.NodeCode, NodeState: input.NodeState,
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
