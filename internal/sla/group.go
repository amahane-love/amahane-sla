package sla

import "time"

// ComputeGroupHistory pools node-seconds, not already rounded percentages.
// A node that did not yet exist is not a gap in another node's history.
func ComputeGroupHistory(asOf time.Time, policy Policy, components []ComponentInput) (map[string]*float64, map[string]CoverageSummary, []DayBand) {
	today := asOf.UTC().Truncate(utcDay)
	windowDays := policy.StatusWindowDays
	if windowDays <= 0 {
		windowDays = DefaultPolicy().StatusWindowDays
	}
	type groupDay struct {
		record  DailyRecord
		existed bool
		missing bool
	}
	byDay := make(map[time.Time]groupDay, max(windowDays, 90))
	from := asOf.Add(-utcDay)
	var expected, eligible, observed, up time.Duration
	complete24h := true
	for _, c := range components {
		start := groupHistoryStart(c)
		if begin := later(from, start); begin.Before(asOf) {
			a := foldSpan(c.ID, begin, asOf, asOf, policy, c.Epochs, c.Observations, c.Lifecycle)
			if a.expected != nonRetiredDuration(c.ID, begin, asOf, c.Lifecycle) {
				complete24h = false
			}
			expected += a.expected
			eligible += a.expected - a.maintenance
			observed += a.observed()
			up += a.ok + a.degraded
		}
		records := v2RecordsByDay(c.ID, c.Daily)
		for day := today.AddDate(0, 0, -max(windowDays-1, 90)); !day.After(today); day = day.Add(utcDay) {
			a := byDay[day]
			r, found := records[day]
			if duration := nonRetiredDuration(c.ID, later(day, start), day.Add(utcDay), c.Lifecycle); duration > 0 {
				a.existed = true
				a.missing = a.missing || !found || r.ExpectedSec != seconds(duration)
				a.record.OKSec += r.OKSec
				a.record.DegradedSec += r.DegradedSec
				a.record.DownSec += r.DownSec
				a.record.MaintenanceSec += r.MaintenanceSec
				a.record.UnknownSec += r.UnknownSec
				a.record.ExpectedSec += r.ExpectedSec
				a.record.ObservedSec += r.ObservedSec
				byDay[day] = a
			}
		}
	}

	values := make(map[string]*float64, 4)
	coverage := make(map[string]CoverageSummary, 4)
	values[Window24h], coverage[Window24h] = summarizeWindow(policy, eligible, observed, up, complete24h && expected > 0)
	for _, window := range []struct {
		name string
		days int
	}{{Window7d, 7}, {Window30d, 30}, {Window90d, 90}} {
		var eligible, observed, up int64
		complete := true
		for day := today.AddDate(0, 0, -window.days); day.Before(today); day = day.Add(utcDay) {
			a := byDay[day]
			complete = complete && a.existed && !a.missing
			eligible += a.record.ExpectedSec - a.record.MaintenanceSec
			observed += a.record.ObservedSec
			up += a.record.OKSec + a.record.DegradedSec
		}
		values[window.name], coverage[window.name] = summarizeWindow(policy, time.Duration(eligible)*time.Second, time.Duration(observed)*time.Second, time.Duration(up)*time.Second, complete)
	}
	bands := make([]DayBand, 0, windowDays)
	for day := today.AddDate(0, 0, 1-windowDays); !day.After(today); day = day.Add(utcDay) {
		r := byDay[day].record
		r.Day = day
		bands = append(bands, DayBandFromRecord(r, policy))
	}
	return values, coverage, bands
}

func groupHistoryStart(c ComponentInput) time.Time {
	var start time.Time
	for _, l := range c.Lifecycle {
		if sameComponent(c.ID, l.ComponentID) && (start.IsZero() || l.StartedAt.Before(start)) {
			start = l.StartedAt
		}
	}
	if !start.IsZero() {
		return start
	}
	// Older databases/callers may have no lifecycle metadata.
	for _, e := range c.Epochs {
		if sameComponent(c.ID, e.ComponentID) && (start.IsZero() || e.StartedAt.Before(start)) {
			start = e.StartedAt
		}
	}
	return start
}

func summarizeWindow(policy Policy, eligible, observed, up time.Duration, complete bool) (*float64, CoverageSummary) {
	summary := CoverageSummary{ObservedSeconds: seconds(observed), ExpectedSeconds: seconds(eligible)}
	if eligible > 0 {
		summary.Ratio = float64(observed) / float64(eligible)
	}
	summary.Insufficient = !complete || eligible <= 0 || observed <= 0 || summary.Ratio < policy.MinCoverageRatio
	if summary.Insufficient {
		return nil, summary
	}
	value := float64(up) / float64(observed) * 100
	return &value, summary
}
