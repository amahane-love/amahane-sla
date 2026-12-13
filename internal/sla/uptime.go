package sla

import (
	"sort"
	"time"
)

const utcDay = 24 * time.Hour

func FoldDay(dayUTC, asOf time.Time, policy Policy, epochs []CadenceEpoch, obs []ProbeObservation, lifecycle []LifecycleInterval) DailyRecord {
	day := dayUTC.UTC().Truncate(utcDay)
	id := componentID(epochs, obs, lifecycle)
	a := foldSpan(id, day, day.Add(utcDay), asOf, policy, epochs, obs, lifecycle)
	okSec, degradedSec, downSec := seconds(a.ok), seconds(a.degraded), seconds(a.down)
	// Share out possible subsecond remainders so ObservedSec remains exactly
	// the sum of its persisted buckets after clipping at lifecycle changes.
	if remainder := seconds(a.observed()) - okSec - degradedSec - downSec; remainder > 0 {
		parts := []struct {
			fraction time.Duration
			bucket   *int64
		}{{a.ok % time.Second, &okSec}, {a.degraded % time.Second, &degradedSec}, {a.down % time.Second, &downSec}}
		sort.SliceStable(parts, func(i, j int) bool { return parts[i].fraction > parts[j].fraction })
		for i := int64(0); i < remainder; i++ {
			*parts[i].bucket++
		}
	}
	return DailyRecord{
		ComponentID: id, Day: day, Provenance: ProvenanceV2,
		OKSec: okSec, DegradedSec: degradedSec, DownSec: downSec,
		MaintenanceSec: seconds(a.maintenance), UnknownSec: seconds(a.unknown),
		ExpectedSec: seconds(a.expected), ObservedSec: okSec + degradedSec + downSec, SampleCount: a.samples,
	}
}

func DayBandFromRecord(rec DailyRecord, policy Policy) DayBand {
	band := DayBand{Day: rec.Day.UTC().Format(time.DateOnly)}
	if rec.ExpectedSec == 0 || (rec.ObservedSec == 0 && rec.MaintenanceSec == 0) {
		band.State = DayNoData
		return band
	}
	if rec.ObservedSec == 0 {
		band.State = StatusMaintenance
		return band
	}
	uptime := float64(rec.OKSec+rec.DegradedSec) / float64(rec.ObservedSec) * 100
	healthyRatio := float64(rec.OKSec) / float64(rec.ObservedSec) * 100
	band.Uptime = &uptime
	unknownRatio := float64(rec.UnknownSec) / float64(max(1, rec.ExpectedSec-rec.MaintenanceSec))
	switch {
	case uptime < policy.DayDownBelowUptime:
		band.State = StatusDown
	case uptime < policy.DayOKMinUptime || healthyRatio < policy.DayOKMinHealthyRatio || unknownRatio > policy.DayMaxUnknownRatio:
		band.State = StatusDegraded
	default:
		band.State = StatusOK
	}
	return band
}

// ComputeRollingWindows uses the last exact 24 hours and the last N completed
// UTC dates. The current partial UTC date is used for bands, not long windows.
func ComputeRollingWindows(asOf time.Time, policy Policy, obs24h []ProbeObservation, epochs []CadenceEpoch, lifecycle []LifecycleInterval, daily []DailyRecord) (map[string]*float64, map[string]CoverageSummary) {
	values := make(map[string]*float64, 4)
	coverage := make(map[string]CoverageSummary, 4)
	set := func(window string, eligible, observed, up time.Duration, complete bool) {
		values[window], coverage[window] = summarizeWindow(policy, eligible, observed, up, complete)
	}
	id := componentID(epochs, obs24h, lifecycle)
	if id == "" && len(daily) > 0 {
		id = daily[0].ComponentID
	}
	from := asOf.Add(-utcDay)
	a := foldSpan(id, from, asOf, asOf, policy, epochs, obs24h, lifecycle)
	set(Window24h, a.expected-a.maintenance, a.observed(), a.ok+a.degraded, a.expected == nonRetiredDuration(id, from, asOf, lifecycle))

	byDay := v2RecordsByDay(id, daily)
	end := asOf.UTC().Truncate(utcDay)
	for _, window := range []struct {
		name string
		days int
	}{{Window7d, 7}, {Window30d, 30}, {Window90d, 90}} {
		var eligible, observed, up int64
		complete := true
		for day := end.AddDate(0, 0, -window.days); day.Before(end); day = day.Add(utcDay) {
			r, found := byDay[day]
			if !found || r.ExpectedSec != seconds(nonRetiredDuration(id, day, day.Add(utcDay), lifecycle)) {
				complete = false
			}
			eligible += r.ExpectedSec - r.MaintenanceSec
			observed += r.ObservedSec
			up += r.OKSec + r.DegradedSec
		}
		set(window.name, time.Duration(eligible)*time.Second, time.Duration(observed)*time.Second, time.Duration(up)*time.Second, complete)
	}
	return values, coverage
}

func v2RecordsByDay(id string, records []DailyRecord) map[time.Time]DailyRecord {
	byDay := make(map[time.Time]DailyRecord, len(records))
	for _, r := range records {
		if r.Provenance == ProvenanceV2 && sameComponent(id, r.ComponentID) {
			byDay[r.Day.UTC().Truncate(utcDay)] = r
		}
	}
	return byDay
}

type spanTotals struct {
	ok, degraded, down, maintenance, unknown, expected time.Duration
	samples                                            int
}

func (a spanTotals) observed() time.Duration { return a.ok + a.degraded + a.down }
func seconds(d time.Duration) int64          { return int64(d / time.Second) }

func foldSpan(id string, from, to, asOf time.Time, policy Policy, epochs []CadenceEpoch, obs []ProbeObservation, lifecycle []LifecycleInterval) spanTotals {
	type slotKey struct {
		epoch int64
		at    time.Time
	}
	accepted := make(map[slotKey]ProbeObservation, len(obs))
	for _, o := range obs {
		if !sameComponent(id, o.ComponentID) || !IsAcceptedObservation(asOf, policy.MaxClockSkew, o) {
			continue
		}
		// A failure measured during maintenance does not prove unavailability
		// in the active part of a slot that straddles the transition.
		if (!o.Reachable || degradedProbe(o, policy)) && lifecycleStatusAt(id, o.ObservedAt, lifecycle) == StatusMaintenance {
			continue
		}
		key := slotKey{o.EpochID, o.SlotAt.UTC()}
		if prior, exists := accepted[key]; !exists || o.ObservedAt.Before(prior.ObservedAt) {
			accepted[key] = o
		}
	}
	spans := lifecycleSpans(id, from, to, lifecycle)
	matureThrough := asOf.Add(-policy.SettlementGrace)
	var totals spanTotals
	// Maintenance is defined by lifecycle, not by the existence of a cadence
	// epoch: an unprobed maintenance node has no eligible or outage seconds.
	for _, span := range spans {
		if span.status == StatusMaintenance {
			duration := span.end.Sub(span.start)
			totals.expected += duration
			totals.maintenance += duration
		}
	}
	for _, slot := range ExpectedSlots(epochs, from, to) {
		if !sameComponent(id, slot.ComponentID) {
			continue
		}
		o, observed := accepted[slotKey{slot.EpochID, slot.SlotAt}]
		counted := false
		for _, span := range spans {
			duration := earlier(slot.End, span.end).Sub(later(slot.Start, span.start))
			if duration <= 0 || retired(span.status) || span.status == StatusMaintenance {
				continue
			}
			totals.expected += duration
			switch {
			case !observed:
				if !slot.End.After(matureThrough) {
					totals.unknown += duration
				}
			case !o.Reachable:
				totals.down += duration
				counted = true
			case degradedProbe(o, policy):
				totals.degraded += duration
				counted = true
			default:
				totals.ok += duration
				counted = true
			}
		}
		if counted {
			totals.samples++
		}
	}
	return totals
}

func degradedProbe(o ProbeObservation, p Policy) bool {
	return o.Latency >= p.DegradedLatency || (o.ErrorCode != "" && o.ErrorCode != "auth_required")
}

func componentID(epochs []CadenceEpoch, obs []ProbeObservation, lifecycle []LifecycleInterval) string {
	if len(epochs) > 0 && epochs[0].ComponentID != "" {
		return epochs[0].ComponentID
	}
	if len(obs) > 0 && obs[0].ComponentID != "" {
		return obs[0].ComponentID
	}
	if len(lifecycle) > 0 {
		return lifecycle[0].ComponentID
	}
	return ""
}

func sameComponent(a, b string) bool { return a == "" || b == "" || a == b }
func retired(status string) bool     { return status == "inactive" || status == "closed" }

func lifecycleStatusAt(id string, at time.Time, lifecycle []LifecycleInterval) string {
	var status string
	var since time.Time
	for _, l := range lifecycle {
		if sameComponent(id, l.ComponentID) && !at.Before(l.StartedAt) && (l.EndedAt == nil || at.Before(*l.EndedAt)) && !l.StartedAt.Before(since) {
			status, since = l.OperatorStatus, l.StartedAt
		}
	}
	return status
}

type lifecycleSpan struct {
	start, end time.Time
	status     string
}

func lifecycleSpans(id string, from, to time.Time, lifecycle []LifecycleInterval) []lifecycleSpan {
	if !from.Before(to) {
		return nil
	}
	bounds := []time.Time{from, to}
	var overlaps []LifecycleInterval
	for _, interval := range lifecycle {
		if !sameComponent(id, interval.ComponentID) || !interval.StartedAt.Before(to) ||
			(interval.EndedAt != nil && (!interval.EndedAt.After(from) || !interval.EndedAt.After(interval.StartedAt))) {
			continue
		}
		overlaps = append(overlaps, interval)
		if interval.StartedAt.After(from) {
			bounds = append(bounds, interval.StartedAt)
		}
		if interval.EndedAt != nil && interval.EndedAt.Before(to) {
			bounds = append(bounds, *interval.EndedAt)
		}
	}
	sort.Slice(bounds, func(i, j int) bool { return bounds[i].Before(bounds[j]) })
	spans := make([]lifecycleSpan, 0, len(bounds)-1)
	for i := 0; i+1 < len(bounds); i++ {
		start, end := bounds[i], bounds[i+1]
		if !start.Before(end) {
			continue
		}
		var status string
		var since time.Time
		for _, interval := range overlaps {
			if !start.Before(interval.StartedAt) && (interval.EndedAt == nil || start.Before(*interval.EndedAt)) && !interval.StartedAt.Before(since) {
				status, since = interval.OperatorStatus, interval.StartedAt
			}
		}
		spans = append(spans, lifecycleSpan{start, end, status})
	}
	return spans
}

func nonRetiredDuration(id string, from, to time.Time, lifecycle []LifecycleInterval) time.Duration {
	var total time.Duration
	for _, span := range lifecycleSpans(id, from, to, lifecycle) {
		if !retired(span.status) {
			total += span.end.Sub(span.start)
		}
	}
	return total
}
