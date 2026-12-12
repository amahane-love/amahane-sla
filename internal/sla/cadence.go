package sla

import (
	"sort"
	"time"
)

func IsAcceptedObservation(asOf time.Time, maxSkew time.Duration, obs ProbeObservation) bool {
	if (obs.Source != SourceService && obs.Source != SourceWings) || obs.SlotRejected || obs.SlotAt.IsZero() || obs.ObservedAt.IsZero() {
		return false
	}
	limit := asOf.Add(maxSkew)
	return !obs.SlotAt.After(limit) && !obs.ObservedAt.After(limit)
}

// NormalizeSlot floors ts to a grid with phase measured from the Unix epoch.
func NormalizeSlot(ts time.Time, interval, phase time.Duration) time.Time {
	if ts.IsZero() || interval <= 0 {
		return ts
	}
	// Time.Truncate uses Go's time origin, not Unix zero (important for
	// intervals like seven minutes). Translate the phase between grids.
	anchor := time.Unix(0, 0).UTC().Add(phase % interval)
	offset := anchor.Sub(anchor.Truncate(interval))
	return ts.UTC().Add(-offset).Truncate(interval).Add(offset)
}

// ScheduledSlot carries the observation key and its epoch-clipped span.
// The span is not clipped to the query bounds: maturity depends on its end.
type ScheduledSlot struct {
	EpochID     int64
	ComponentID string
	SlotAt      time.Time
	Start       time.Time
	End         time.Time
}

// ExpectedSlots returns every slot intersecting the half-open [from, to) range.
func ExpectedSlots(epochs []CadenceEpoch, from, to time.Time) []ScheduledSlot {
	if !to.After(from) {
		return nil
	}
	ordered := append([]CadenceEpoch(nil), epochs...)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].ComponentID != ordered[j].ComponentID {
			return ordered[i].ComponentID < ordered[j].ComponentID
		}
		return ordered[i].StartedAt.Before(ordered[j].StartedAt)
	})
	var out []ScheduledSlot
	for i, epoch := range ordered {
		if epoch.Interval <= 0 {
			continue
		}
		start, limit := epoch.StartedAt.UTC(), to
		end := epoch.EndedAt
		if i+1 < len(ordered) && ordered[i+1].ComponentID == epoch.ComponentID {
			next := ordered[i+1].StartedAt
			if end == nil || next.Before(*end) {
				end = &next
			}
		}
		if end != nil && end.Before(limit) {
			limit = *end
		}
		first := later(start, from)
		if !first.Before(limit) {
			continue
		}
		for at := NormalizeSlot(first, epoch.Interval, epoch.PhaseOffset); at.Before(limit); at = at.Add(epoch.Interval) {
			slotEnd := at.Add(epoch.Interval)
			if end != nil {
				slotEnd = earlier(slotEnd, *end)
			}
			out = append(out, ScheduledSlot{epoch.EpochID, epoch.ComponentID, at, later(at, start), slotEnd})
		}
	}
	return out
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
