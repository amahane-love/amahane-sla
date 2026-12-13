package sla

// Deterministic unit tests for the Slice E1 status projection (Issue #129).
//
// Every fixture uses fixed UTC timestamps: no wall clock, no database and no
// network. The reference day is 2025-03-10, so "today" in these tests is a
// stable UTC date.

import (
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"
)

const (
	daySpan       = 24 * time.Hour
	daySeconds    = 86400
	halfHourSecs  = 1800
	testComponent = "svc-1"
)

var (
	referenceDay  = time.Date(2025, 3, 10, 0, 0, 0, 0, time.UTC)
	referenceNoon = referenceDay.Add(12 * time.Hour)
	unixEpoch     = time.Unix(0, 0).UTC()
)

// --- fixture builders -------------------------------------------------------

func tsPtr(t time.Time) *time.Time { return &t }

func floatPtr(v float64) *float64 { return &v }

func hourAt(day time.Time, hour int) time.Time {
	return day.Add(time.Duration(hour) * time.Hour)
}

func newEpoch(componentID string, epochID int64, startedAt time.Time, interval, phase time.Duration, endedAt *time.Time) CadenceEpoch {
	return CadenceEpoch{
		EpochID:     epochID,
		ComponentID: componentID,
		StartedAt:   startedAt,
		EndedAt:     endedAt,
		Interval:    interval,
		PhaseOffset: phase,
	}
}

// newAcceptedProbe builds the canonical accepted observation: service source,
// reachable, fast, observed ten seconds after its slot.
func newAcceptedProbe(componentID string, epochID int64, slotAt time.Time) ProbeObservation {
	return ProbeObservation{
		ComponentID: componentID,
		EpochID:     epochID,
		SlotAt:      slotAt,
		ObservedAt:  slotAt.Add(10 * time.Second),
		Reachable:   true,
		Latency:     50 * time.Millisecond,
		Source:      SourceService,
	}
}

func newLifecycle(componentID, status string, startedAt time.Time, endedAt *time.Time) LifecycleInterval {
	return LifecycleInterval{ComponentID: componentID, OperatorStatus: status, StartedAt: startedAt, EndedAt: endedAt}
}

// acceptAllSlots produces one accepted observation per expected slot in the
// range so folding tests can decide which slots to leave unobserved.
func acceptAllSlots(epochs []CadenceEpoch, from, to time.Time, tweak func(i int, obs *ProbeObservation)) []ProbeObservation {
	slots := ExpectedSlots(epochs, from, to)
	out := make([]ProbeObservation, 0, len(slots))
	for i, slot := range slots {
		obs := newAcceptedProbe(slot.ComponentID, slot.EpochID, slot.SlotAt)
		if tweak != nil {
			tweak(i, &obs)
		}
		out = append(out, obs)
	}
	return out
}

// clippedCoverage sums the parts of the slots that fall inside [from, to) and
// fails on overlapping or non-monotonic slots.
func clippedCoverage(t *testing.T, slots []ScheduledSlot, from, to time.Time) time.Duration {
	t.Helper()
	var total time.Duration
	var previousEnd time.Time
	for i, slot := range slots {
		if !slot.Start.Before(slot.End) {
			t.Fatalf("slot %d (%s) has non-positive span %s..%s", i, slot.SlotAt, slot.Start, slot.End)
		}
		if i > 0 && slot.Start.Before(previousEnd) {
			t.Fatalf("slot %d (%s) overlaps previous span ending %s", i, slot.Start, previousEnd)
		}
		previousEnd = slot.End
		start, end := slot.Start, slot.End
		if start.Before(from) {
			start = from
		}
		if end.After(to) {
			end = to
		}
		if end.After(start) {
			total += end.Sub(start)
		}
	}
	return total
}

func requireUptime(t *testing.T, label string, got *float64, want float64) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s uptime = nil; want %.10f", label, want)
	}
	if math.Abs(*got-want) > 1e-9 {
		t.Fatalf("%s uptime = %.12f; want %.12f", label, *got, want)
	}
}

func requireNilUptime(t *testing.T, label string, got *float64) {
	t.Helper()
	if got != nil {
		t.Fatalf("%s uptime = %.6f; want nil", label, *got)
	}
}

func requireBucketTotals(t *testing.T, rec DailyRecord) {
	t.Helper()
	if sum := rec.OKSec + rec.DegradedSec + rec.DownSec; sum != rec.ObservedSec {
		t.Fatalf("observed %d != ok %d + degraded %d + down %d", rec.ObservedSec, rec.OKSec, rec.DegradedSec, rec.DownSec)
	}
	// Expected time is observed + missing + maintenance + the still unsettled
	// part of the day, so the settled part can never exceed it.
	if settled := rec.ObservedSec + rec.UnknownSec + rec.MaintenanceSec; settled > rec.ExpectedSec {
		t.Fatalf("expected %d is smaller than observed %d + unknown %d + maintenance %d", rec.ExpectedSec, rec.ObservedSec, rec.UnknownSec, rec.MaintenanceSec)
	}
}

// requireFullyAccounted asserts that nothing is pending: every expected second
// is observed, missing or under maintenance.
func requireFullyAccounted(t *testing.T, rec DailyRecord) {
	t.Helper()
	requireBucketTotals(t, rec)
	if sum := rec.ObservedSec + rec.UnknownSec + rec.MaintenanceSec; sum != rec.ExpectedSec {
		t.Fatalf("expected %d != observed %d + unknown %d + maintenance %d", rec.ExpectedSec, rec.ObservedSec, rec.UnknownSec, rec.MaintenanceSec)
	}
}

// --- policy -----------------------------------------------------------------

func TestDefaultPolicyContracts(t *testing.T) {
	p := DefaultPolicy()
	if p.ServiceInterval != time.Minute {
		t.Fatalf("ServiceInterval = %v; want 1m", p.ServiceInterval)
	}
	if p.NodeInterval != 7*time.Minute {
		t.Fatalf("NodeInterval = %v; want 7m", p.NodeInterval)
	}
	if p.ServiceStaleAfter != 5*time.Minute || p.NodeStaleAfter != 30*time.Minute {
		t.Fatalf("stale thresholds = %v/%v; want 5m/30m", p.ServiceStaleAfter, p.NodeStaleAfter)
	}
	if p.DegradedLatency != 2*time.Second {
		t.Fatalf("DegradedLatency = %v; want 2s", p.DegradedLatency)
	}
	if p.SettlementGrace != 90*time.Second {
		t.Fatalf("SettlementGrace = %v; want 90s", p.SettlementGrace)
	}
	if p.MaxClockSkew != 30*time.Second {
		t.Fatalf("MaxClockSkew = %v; want 30s", p.MaxClockSkew)
	}
	if p.DayDownDuration != 30*time.Minute || p.DayDownBelowUptime != 95 {
		t.Fatalf("day thresholds = %v/%.2f; want 30m/95", p.DayDownDuration, p.DayDownBelowUptime)
	}
	if p.MinCoverageRatio != 0.95 {
		t.Fatalf("MinCoverageRatio = %v; want 0.95", p.MinCoverageRatio)
	}
	if p.StatusWindowDays != 90 {
		t.Fatalf("StatusWindowDays = %d; want 90", p.StatusWindowDays)
	}
	if p.SnapshotTTL != time.Minute {
		t.Fatalf("SnapshotTTL = %v; want 1m", p.SnapshotTTL)
	}
}

// --- observation admission --------------------------------------------------

func TestIsAcceptedObservation(t *testing.T) {
	slot := referenceNoon.Add(-time.Minute)
	base := newAcceptedProbe(testComponent, 7, slot)

	skew := DefaultPolicy().MaxClockSkew
	for _, tc := range []struct {
		name  string
		skew  time.Duration
		mut   func(*ProbeObservation)
		want  bool
		notes string
	}{
		{name: "service source", skew: skew, mut: func(o *ProbeObservation) {}, want: true},
		{name: "wings source", skew: skew, mut: func(o *ProbeObservation) { o.Source = SourceWings }, want: true},
		{name: "agent source rejected", skew: skew, mut: func(o *ProbeObservation) { o.Source = "agent" }, want: false},
		{name: "unknown source rejected", skew: skew, mut: func(o *ProbeObservation) { o.Source = "manual" }, want: false},
		{name: "empty source rejected", skew: skew, mut: func(o *ProbeObservation) { o.Source = "" }, want: false},
		{name: "slot rejected flag", skew: skew, mut: func(o *ProbeObservation) { o.SlotRejected = true }, want: false},
		{name: "zero slot time", skew: skew, mut: func(o *ProbeObservation) { o.SlotAt = time.Time{} }, want: false},
		{name: "zero observed time", skew: skew, mut: func(o *ProbeObservation) { o.ObservedAt = time.Time{} }, want: false},
		{name: "slot exactly asOf", skew: skew, mut: func(o *ProbeObservation) { o.SlotAt = referenceNoon }, want: true},
		{name: "slot one nanosecond ahead", skew: 0, mut: func(o *ProbeObservation) { o.SlotAt = referenceNoon.Add(time.Nanosecond) }, want: false},
		{name: "observed exactly asOf", skew: skew, mut: func(o *ProbeObservation) { o.ObservedAt = referenceNoon }, want: true},
		{name: "observed one nanosecond ahead", skew: 0, mut: func(o *ProbeObservation) { o.ObservedAt = referenceNoon.Add(time.Nanosecond) }, want: false},
		{name: "slot inside skew", skew: skew, mut: func(o *ProbeObservation) { o.SlotAt = referenceNoon.Add(30 * time.Second) }, want: true},
		{name: "slot beyond skew", skew: skew, mut: func(o *ProbeObservation) { o.SlotAt = referenceNoon.Add(31 * time.Second) }, want: false},
		{name: "observed inside skew", skew: skew, mut: func(o *ProbeObservation) { o.ObservedAt = referenceNoon.Add(30 * time.Second) }, want: true},
		{name: "observed just beyond skew", skew: skew, mut: func(o *ProbeObservation) { o.ObservedAt = referenceNoon.Add(30*time.Second + time.Nanosecond) }, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obs := base
			tc.mut(&obs)
			if got := IsAcceptedObservation(referenceNoon, tc.skew, obs); got != tc.want {
				t.Fatalf("IsAcceptedObservation(asOf=%s, skew=%v) = %v; want %v", referenceNoon, tc.skew, got, tc.want)
			}
		})
	}
}

// --- slot grid --------------------------------------------------------------

func TestNormalizeSlot(t *testing.T) {
	t.Run("degenerate inputs pass through", func(t *testing.T) {
		if got := NormalizeSlot(time.Time{}, time.Minute, 0); !got.IsZero() {
			t.Fatalf("zero timestamp = %s; want zero", got)
		}
		ts := referenceDay.Add(37 * time.Second)
		if got := NormalizeSlot(ts, 0, 0); !got.Equal(ts) {
			t.Fatalf("interval 0 = %s; want %s", got, ts)
		}
		if got := NormalizeSlot(ts, -time.Minute, 0); !got.Equal(ts) {
			t.Fatalf("negative interval = %s; want %s", got, ts)
		}
	})

	t.Run("one minute cadence floors to the minute", func(t *testing.T) {
		ts := referenceDay.Add(90*time.Second + 750*time.Millisecond)
		if got, want := NormalizeSlot(ts, time.Minute, 0), referenceDay.Add(time.Minute); !got.Equal(want) {
			t.Fatalf("NormalizeSlot(%s) = %s; want %s", ts, got, want)
		}
		if loc := NormalizeSlot(ts, time.Minute, 0).Location(); loc != time.UTC {
			t.Fatalf("location = %s; want UTC", loc)
		}
	})

	t.Run("seven minute cadence with two minute phase", func(t *testing.T) {
		const (
			interval = 7 * time.Minute
			phase    = 2 * time.Minute
		)
		for _, tc := range []struct {
			name string
			ts   time.Time
			want time.Time
		}{
			{"midnight is not a grid point", referenceDay, referenceDay.Add(-4 * time.Minute)},
			{"first grid point after midnight", referenceDay.Add(3 * time.Minute), referenceDay.Add(3 * time.Minute)},
			{"inside a slot floors back", referenceDay.Add(9 * time.Minute), referenceDay.Add(3 * time.Minute)},
			{"last grid point of the day", referenceDay.Add(1438 * time.Minute), referenceDay.Add(1438 * time.Minute)},
			{"next midnight floors to the last slot", referenceDay.Add(daySpan), referenceDay.Add(1438 * time.Minute)},
			{"after next midnight", referenceDay.Add(1443 * time.Minute), referenceDay.Add(1438 * time.Minute)},
		} {
			if got := NormalizeSlot(tc.ts, interval, phase); !got.Equal(tc.want) {
				t.Fatalf("%s: NormalizeSlot(%s) = %s; want %s", tc.name, tc.ts, got, tc.want)
			}
		}
	})

	t.Run("grid invariants across a sweep", func(t *testing.T) {
		const (
			interval = 7 * time.Minute
			phase    = 2 * time.Minute
		)
		for i := 0; i < 2000; i++ {
			ts := referenceDay.Add(time.Duration(i)*37*time.Second + time.Duration(i)*time.Millisecond)
			slot := NormalizeSlot(ts, interval, phase)
			if slot.After(ts) {
				t.Fatalf("slot %s is after input %s", slot, ts)
			}
			if behind := ts.Sub(slot); behind >= interval {
				t.Fatalf("slot %s is %v behind input %s; want < %v", slot, behind, ts, interval)
			}
			if delta := slot.Sub(unixEpoch) - phase; delta%interval != 0 {
				t.Fatalf("slot %s is not congruent to phase %v on a %v grid (remainder %v)", slot, phase, interval, delta%interval)
			}
			if again := NormalizeSlot(slot, interval, phase); !again.Equal(slot) {
				t.Fatalf("NormalizeSlot is not idempotent: %s -> %s", slot, again)
			}
		}
	})

	t.Run("phase is taken modulo the interval", func(t *testing.T) {
		for _, ts := range []time.Time{
			referenceDay,
			referenceDay.Add(11*time.Minute + 17*time.Second),
			referenceDay.Add(23 * time.Hour),
		} {
			got := NormalizeSlot(ts, 7*time.Minute, 9*time.Minute)
			want := NormalizeSlot(ts, 7*time.Minute, 2*time.Minute)
			if !got.Equal(want) {
				t.Fatalf("NormalizeSlot(%s, 7m, 9m) = %s; want %s", ts, got, want)
			}
		}
	})
}

// --- expected slots ---------------------------------------------------------

func TestExpectedSlotsServiceCadence(t *testing.T) {
	epoch := newEpoch(testComponent, 11, referenceDay.AddDate(0, 0, -1), time.Minute, 0, nil)
	from := referenceDay.Add(2 * time.Hour)
	to := from.Add(10 * time.Minute)

	slots := ExpectedSlots([]CadenceEpoch{epoch}, from, to)
	if len(slots) != 10 {
		t.Fatalf("slot count = %d; want 10", len(slots))
	}
	for i, slot := range slots {
		want := from.Add(time.Duration(i) * time.Minute)
		if !slot.SlotAt.Equal(want) || !slot.Start.Equal(want) || !slot.End.Equal(want.Add(time.Minute)) {
			t.Fatalf("slot %d = at %s start %s end %s; want %s/%s/%s", i, slot.SlotAt, slot.Start, slot.End, want, want, want.Add(time.Minute))
		}
		if slot.EpochID != 11 || slot.ComponentID != testComponent {
			t.Fatalf("slot %d identity = (%d, %s); want (11, %s)", i, slot.EpochID, slot.ComponentID, testComponent)
		}
	}
	if covered := clippedCoverage(t, slots, from, to); covered != 10*time.Minute {
		t.Fatalf("covered = %v; want 10m", covered)
	}
}

func TestExpectedSlotsStaggeredWingsCadence(t *testing.T) {
	const (
		interval = 7 * time.Minute
		phase    = 2 * time.Minute
	)
	epoch := newEpoch(testComponent, 12, referenceDay.AddDate(0, 0, -1), interval, phase, nil)
	slots := ExpectedSlots([]CadenceEpoch{epoch}, referenceDay, referenceDay.Add(daySpan))

	if len(slots) != 207 {
		t.Fatalf("slot count = %d; want 207", len(slots))
	}
	for i, slot := range slots {
		if !slot.Start.Equal(slot.SlotAt) {
			t.Fatalf("slot %d start = %s; want slot time %s", i, slot.Start, slot.SlotAt)
		}
		if !slot.End.Equal(slot.SlotAt.Add(interval)) {
			t.Fatalf("slot %d end = %s; want %s", i, slot.End, slot.SlotAt.Add(interval))
		}
		if delta := slot.SlotAt.Sub(unixEpoch) - phase; delta%interval != 0 {
			t.Fatalf("slot %d (%s) is off the 7m grid with 2m phase", i, slot.SlotAt)
		}
		if i > 0 && !slot.Start.Equal(slots[i-1].End) {
			t.Fatalf("slot %d starts at %s but previous ends at %s", i, slot.Start, slots[i-1].End)
		}
	}
	if !slots[0].Start.Before(referenceDay) || !slots[0].End.Equal(referenceDay.Add(3*time.Minute)) {
		t.Fatalf("first straddling slot = %s..%s; want ..%s", slots[0].Start, slots[0].End, referenceDay.Add(3*time.Minute))
	}
	if last := slots[len(slots)-1]; !last.End.Equal(referenceDay.Add(daySpan + 5*time.Minute)) {
		t.Fatalf("last slot end = %s; want %s", last.End, referenceDay.Add(daySpan+5*time.Minute))
	}
	if covered := clippedCoverage(t, slots, referenceDay, referenceDay.Add(daySpan)); covered != daySpan {
		t.Fatalf("covered = %v; want %v", covered, daySpan)
	}
}

func TestExpectedSlotsCadenceTransition(t *testing.T) {
	closedAt := referenceNoon
	seven := newEpoch(testComponent, 21, referenceDay.AddDate(0, 0, -1), 7*time.Minute, 2*time.Minute, &closedAt)
	five := newEpoch(testComponent, 22, referenceNoon, 5*time.Minute, 0, nil)

	from := referenceDay.Add(11 * time.Hour)
	to := referenceDay.Add(13 * time.Hour)
	slots := ExpectedSlots([]CadenceEpoch{seven, five}, from, to)

	if covered := clippedCoverage(t, slots, from, to); covered != 2*time.Hour {
		t.Fatalf("covered = %v; want 2h without gaps or double counting", covered)
	}

	var boundary []ScheduledSlot
	var lastSeven *ScheduledSlot
	for i, slot := range slots {
		if slot.SlotAt.Equal(referenceNoon) {
			boundary = append(boundary, slot)
		}
		if slot.EpochID == 21 {
			lastSeven = &slots[i]
			if !slot.SlotAt.Before(referenceNoon) {
				t.Fatalf("7m epoch produced slot at %s after its end", slot.SlotAt)
			}
			if slot.End.After(referenceNoon) {
				t.Fatalf("7m epoch slot %s extends to %s past the handover", slot.SlotAt, slot.End)
			}
		}
	}
	if len(boundary) != 1 {
		t.Fatalf("boundary slots at %s = %d; want exactly 1", referenceNoon, len(boundary))
	}
	if boundary[0].EpochID != 22 {
		t.Fatalf("boundary slot belongs to epoch %d; want 22 (the new cadence)", boundary[0].EpochID)
	}
	if !boundary[0].Start.Equal(referenceNoon) || !boundary[0].End.Equal(referenceNoon.Add(5*time.Minute)) {
		t.Fatalf("boundary slot span = %s..%s; want %s..%s", boundary[0].Start, boundary[0].End, referenceNoon, referenceNoon.Add(5*time.Minute))
	}
	if lastSeven == nil {
		t.Fatal("no 7m slots before the handover")
	}
	if !lastSeven.SlotAt.Equal(referenceNoon.Add(-3*time.Minute)) || !lastSeven.End.Equal(referenceNoon) {
		t.Fatalf("last 7m slot = %s..%s; want %s..%s", lastSeven.SlotAt, lastSeven.End, referenceNoon.Add(-3*time.Minute), referenceNoon)
	}

	// Input order must not matter: epochs are ordered by start internally.
	reordered := ExpectedSlots([]CadenceEpoch{five, seven}, from, to)
	if !reflect.DeepEqual(slots, reordered) {
		t.Fatal("epoch order changed the slot list")
	}
}

func TestExpectedSlotsEdgeCases(t *testing.T) {
	epoch := newEpoch(testComponent, 13, referenceDay, time.Minute, 0, nil)

	if got := ExpectedSlots([]CadenceEpoch{epoch}, referenceNoon, referenceNoon); got != nil {
		t.Fatalf("empty range returned %d slots; want nil", len(got))
	}
	if got := ExpectedSlots([]CadenceEpoch{epoch}, referenceNoon, referenceNoon.Add(-time.Minute)); got != nil {
		t.Fatalf("reversed range returned %d slots; want nil", len(got))
	}

	zero := newEpoch(testComponent, 14, referenceDay, 0, 0, nil)
	if got := ExpectedSlots([]CadenceEpoch{zero}, referenceDay, referenceDay.Add(time.Hour)); got != nil {
		t.Fatalf("zero interval returned %d slots; want nil", len(got))
	}

	ended := newEpoch(testComponent, 15, referenceDay, time.Minute, 0, tsPtr(hourAt(referenceDay, 1)))
	if got := ExpectedSlots([]CadenceEpoch{ended}, hourAt(referenceDay, 2), hourAt(referenceDay, 3)); got != nil {
		t.Fatalf("epoch that ended before the range returned %d slots; want nil", len(got))
	}

	// Slots come from both epochs, with the gap between them preserved.
	live := newEpoch(testComponent, 16, hourAt(referenceDay, 2), time.Minute, 0, nil)
	slots := ExpectedSlots([]CadenceEpoch{ended, live}, referenceDay, hourAt(referenceDay, 3))
	if len(slots) != 120 {
		t.Fatalf("slot count = %d; want 120", len(slots))
	}
	for i, slot := range slots {
		wantEpoch := int64(15)
		if i >= 60 {
			wantEpoch = 16
		}
		if slot.EpochID != wantEpoch {
			t.Fatalf("slot %d belongs to epoch %d; want epoch %d", i, slot.EpochID, wantEpoch)
		}
		if !slot.SlotAt.Before(hourAt(referenceDay, 3)) {
			t.Fatalf("slot %d at %s is outside the range", i, slot.SlotAt)
		}
	}
	if !slots[0].SlotAt.Equal(referenceDay) || !slots[59].End.Equal(hourAt(referenceDay, 1)) {
		t.Fatalf("closed epoch slots = %s..%s; want %s..%s", slots[0].SlotAt, slots[59].End, referenceDay, hourAt(referenceDay, 1))
	}
	if !slots[60].SlotAt.Equal(hourAt(referenceDay, 2)) {
		t.Fatalf("live epoch starts at %s; want %s", slots[60].SlotAt, hourAt(referenceDay, 2))
	}
}

// --- daily folding ----------------------------------------------------------

func TestFoldDayDeduplicatesObservations(t *testing.T) {
	epoch := newEpoch(testComponent, 2, referenceDay.AddDate(0, 0, -1), time.Hour, 0, nil)
	epochs := []CadenceEpoch{epoch}
	policy := DefaultPolicy()

	slotZero := referenceDay
	slotOne := hourAt(referenceDay, 1)

	t.Run("earliest observation wins", func(t *testing.T) {
		obs := []ProbeObservation{
			newAcceptedProbe(testComponent, 2, slotZero),
			func() ProbeObservation {
				o := newAcceptedProbe(testComponent, 2, slotZero)
				o.Reachable = false
				return o
			}(),
			newAcceptedProbe(testComponent, 2, slotOne),
		}
		// The reachable duplicate is the earlier observation.
		obs[0].ObservedAt = slotZero.Add(10 * time.Second)
		obs[1].ObservedAt = slotZero.Add(50 * time.Second)

		rec := FoldDay(referenceDay, hourAt(referenceDay, 2), policy, epochs, obs, nil)
		if rec.OKSec != 7200 || rec.DownSec != 0 {
			t.Fatalf("ok/down = %d/%d; want 7200/0 (earliest reachable observation)", rec.OKSec, rec.DownSec)
		}
		if rec.SampleCount != 2 {
			t.Fatalf("samples = %d; want 2 (one per slot, duplicates collapsed)", rec.SampleCount)
		}
	})

	t.Run("earliest duplicate can be the failing one", func(t *testing.T) {
		failing := newAcceptedProbe(testComponent, 2, slotZero)
		failing.Reachable = false
		failing.ErrorCode = "timeout"
		failing.ObservedAt = slotZero.Add(10 * time.Second)
		recovered := newAcceptedProbe(testComponent, 2, slotZero)
		recovered.ObservedAt = slotZero.Add(50 * time.Second)

		rec := FoldDay(referenceDay, hourAt(referenceDay, 1), policy, epochs, []ProbeObservation{failing, recovered}, nil)
		if rec.DownSec != 3600 || rec.OKSec != 0 {
			t.Fatalf("down/ok = %d/%d; want 3600/0", rec.DownSec, rec.OKSec)
		}
		if rec.SampleCount != 1 {
			t.Fatalf("samples = %d; want 1", rec.SampleCount)
		}
	})

	t.Run("equal timestamps count once", func(t *testing.T) {
		first := newAcceptedProbe(testComponent, 2, slotZero)
		second := newAcceptedProbe(testComponent, 2, slotZero)
		second.Reachable = false
		rec := FoldDay(referenceDay, hourAt(referenceDay, 1), policy, epochs, []ProbeObservation{first, second}, nil)
		if rec.SampleCount != 1 {
			t.Fatalf("samples = %d; want 1", rec.SampleCount)
		}
		if rec.OKSec+rec.DownSec != 3600 {
			t.Fatalf("ok+down = %d; want one slot worth (3600)", rec.OKSec+rec.DownSec)
		}
	})
}

func TestFoldDayClipsMidnightBoundaries(t *testing.T) {
	policy := DefaultPolicy()
	const (
		interval = 7 * time.Minute
		phase    = 2 * time.Minute
	)
	epoch := newEpoch(testComponent, 31, referenceDay.AddDate(0, 0, -1), interval, phase, nil)
	epochs := []CadenceEpoch{epoch}
	dayEnd := referenceDay.Add(daySpan)

	t.Run("full observed day sums to exactly 24h", func(t *testing.T) {
		obs := acceptAllSlots(epochs, referenceDay, dayEnd, nil)
		rec := FoldDay(referenceDay, dayEnd.Add(10*time.Minute), policy, epochs, obs, nil)

		if rec.ExpectedSec != daySeconds || rec.OKSec != daySeconds || rec.ObservedSec != daySeconds {
			t.Fatalf("expected/ok/observed = %d/%d/%d; want %d", rec.ExpectedSec, rec.OKSec, rec.ObservedSec, daySeconds)
		}
		if rec.UnknownSec != 0 || rec.DownSec != 0 || rec.MaintenanceSec != 0 {
			t.Fatalf("unknown/down/maintenance = %d/%d/%d; want 0", rec.UnknownSec, rec.DownSec, rec.MaintenanceSec)
		}
		if rec.SampleCount != 207 {
			t.Fatalf("samples = %d; want 207", rec.SampleCount)
		}
		if rec.Provenance != ProvenanceV2 || !rec.Day.Equal(referenceDay) || rec.ComponentID != testComponent {
			t.Fatalf("record identity = %+v", rec)
		}
		requireFullyAccounted(t, rec)

		band := DayBandFromRecord(rec, policy)
		if band.State != StatusOK || band.Day != "2025-03-10" {
			t.Fatalf("band = %+v; want ok on 2025-03-10", band)
		}
		requireUptime(t, band.Day, band.Uptime, 100)
	})

	t.Run("slot straddling the start is clipped forward", func(t *testing.T) {
		obs := acceptAllSlots(epochs, referenceDay, dayEnd, nil)
		rec := FoldDay(referenceDay, hourAt(referenceDay, 1), policy, epochs, obs[:1], nil)
		if rec.OKSec != 180 {
			t.Fatalf("ok = %d; want 180 (three minutes of the 23:56 slot)", rec.OKSec)
		}
		if rec.ExpectedSec != daySeconds {
			t.Fatalf("expected = %d; want %d", rec.ExpectedSec, daySeconds)
		}
		if rec.UnknownSec != 2940 {
			t.Fatalf("unknown = %d; want 2940 (matured unobserved slots)", rec.UnknownSec)
		}
		requireBucketTotals(t, rec)
	})

	t.Run("slot straddling the end is clipped backward", func(t *testing.T) {
		obs := acceptAllSlots(epochs, referenceDay, dayEnd, nil)
		rec := FoldDay(referenceDay, dayEnd.Add(10*time.Minute), policy, epochs, obs[len(obs)-1:], nil)
		if rec.OKSec != 120 {
			t.Fatalf("ok = %d; want 120 (two minutes of the 23:58 slot)", rec.OKSec)
		}
		if rec.ExpectedSec != daySeconds || rec.UnknownSec != daySeconds-120 {
			t.Fatalf("expected/unknown = %d/%d; want %d/%d", rec.ExpectedSec, rec.UnknownSec, daySeconds, daySeconds-120)
		}
		requireFullyAccounted(t, rec)
	})
}

func TestFoldDayMaturedMissingSlotsAreUnknown(t *testing.T) {
	policy := DefaultPolicy()
	epoch := newEpoch(testComponent, 32, referenceDay.AddDate(0, 0, -1), time.Hour, 0, nil)
	epochs := []CadenceEpoch{epoch}
	firstSlot := newAcceptedProbe(testComponent, 32, referenceDay)

	t.Run("settled gaps become unknown, never down", func(t *testing.T) {
		rec := FoldDay(referenceDay, hourAt(referenceDay, 6), policy, epochs, []ProbeObservation{firstSlot}, nil)
		if rec.OKSec != 3600 {
			t.Fatalf("ok = %d; want 3600", rec.OKSec)
		}
		if rec.DownSec != 0 {
			t.Fatalf("down = %d; missing slots must not be downtime", rec.DownSec)
		}
		if rec.UnknownSec != 4*3600 {
			t.Fatalf("unknown = %d; want 14400 (four settled empty slots)", rec.UnknownSec)
		}
		if rec.ExpectedSec != daySeconds {
			t.Fatalf("expected = %d; want %d", rec.ExpectedSec, daySeconds)
		}
		requireBucketTotals(t, rec)

		band := DayBandFromRecord(rec, policy)
		if band.State != StatusDegraded {
			t.Fatalf("state = %s; want degraded", band.State)
		}
		requireUptime(t, band.Day, band.Uptime, 100)
	})

	t.Run("in-flight slot is not missing yet", func(t *testing.T) {
		// With asOf at 06:00 the slot 05:00-06:00 ends exactly at the
		// settlement cutoff, so it is still unmatured.
		rec := FoldDay(referenceDay, hourAt(referenceDay, 5), policy, epochs, []ProbeObservation{firstSlot}, nil)
		if rec.UnknownSec != 3*3600 {
			t.Fatalf("unknown = %d; want 10800", rec.UnknownSec)
		}
		if rec.ObservedSec != 3600 {
			t.Fatalf("observed = %d; want 3600", rec.ObservedSec)
		}
	})

	t.Run("maturity boundary is inclusive", func(t *testing.T) {
		// grace 90s: asOf 01:01:30 puts the end of the 00:00 slot exactly on
		// the cutoff, so that unobserved slot is already settled.
		rec := FoldDay(referenceDay, referenceDay.Add(time.Hour+90*time.Second), policy, epochs, nil, nil)
		if rec.UnknownSec != 3600 {
			t.Fatalf("unknown = %d; want 3600 at the settlement boundary", rec.UnknownSec)
		}
		if band := DayBandFromRecord(rec, policy); band.State != DayNoData || band.Uptime != nil {
			t.Fatalf("band = %+v; want nodata without an uptime", band)
		}
	})

	t.Run("one nanosecond before the boundary stays pending", func(t *testing.T) {
		rec := FoldDay(referenceDay, referenceDay.Add(time.Hour+89*time.Second), policy, epochs, nil, nil)
		if rec.UnknownSec != 0 {
			t.Fatalf("unknown = %d; want 0 before settlement", rec.UnknownSec)
		}
		if rec.ObservedSec != 0 {
			t.Fatalf("observed = %d; want 0", rec.ObservedSec)
		}
	})
}

func TestFoldDayIgnoresInadmissibleObservations(t *testing.T) {
	policy := DefaultPolicy()
	epoch := newEpoch(testComponent, 33, referenceDay.AddDate(0, 0, -1), time.Hour, 0, nil)
	epochs := []CadenceEpoch{epoch}

	asOf := referenceDay.Add(2 * time.Hour)

	agent := newAcceptedProbe(testComponent, 33, referenceDay)
	agent.Source = "agent"
	rejected := newAcceptedProbe(testComponent, 33, referenceDay)
	rejected.SlotRejected = true
	future := newAcceptedProbe(testComponent, 33, referenceDay)
	future.ObservedAt = asOf.Add(2 * time.Minute) // dated after asOf
	otherComponent := newAcceptedProbe("someone-else", 33, referenceDay)
	offGrid := newAcceptedProbe(testComponent, 33, referenceDay.Add(90*time.Second))
	good := newAcceptedProbe(testComponent, 33, hourAt(referenceDay, 1))

	rec := FoldDay(referenceDay, asOf, policy, epochs,
		[]ProbeObservation{agent, rejected, future, otherComponent, offGrid, good}, nil)

	if rec.OKSec != 3600 {
		t.Fatalf("ok = %d; want 3600 from the single admissible observation", rec.OKSec)
	}
	if rec.SampleCount != 1 {
		t.Fatalf("samples = %d; want 1", rec.SampleCount)
	}
	// Only the 00:00 slot has settled by now, and it is the one that failed.
	if rec.UnknownSec != 3600 {
		t.Fatalf("unknown = %d; want 3600 for the settled, inadmissible slot", rec.UnknownSec)
	}
	if rec.ExpectedSec != daySeconds {
		t.Fatalf("expected = %d; want %d", rec.ExpectedSec, daySeconds)
	}
	requireBucketTotals(t, rec)
}

func TestFoldDayMaintenanceWindow(t *testing.T) {
	policy := DefaultPolicy()
	epoch := newEpoch(testComponent, 34, referenceDay.AddDate(0, 0, -1), time.Hour, 0, nil)
	epochs := []CadenceEpoch{epoch}
	dayEnd := referenceDay.Add(daySpan)

	maintenance := []LifecycleInterval{
		newLifecycle(testComponent, StatusMaintenance, hourAt(referenceDay, 2), tsPtr(hourAt(referenceDay, 4))),
	}
	obs := acceptAllSlots(epochs, referenceDay, dayEnd, func(i int, o *ProbeObservation) {
		if i == 2 {
			// A failing probe during maintenance must not become downtime.
			o.Reachable = false
			o.ErrorCode = "timeout"
		}
		if i == 3 {
			o.Latency = 5 * time.Second
		}
	})

	rec := FoldDay(referenceDay, dayEnd, policy, epochs, obs, maintenance)
	if rec.ExpectedSec != daySeconds {
		t.Fatalf("expected = %d; want %d (maintenance is expected time)", rec.ExpectedSec, daySeconds)
	}
	if rec.MaintenanceSec != 7200 {
		t.Fatalf("maintenance = %d; want 7200", rec.MaintenanceSec)
	}
	if rec.ObservedSec != daySeconds-7200 || rec.OKSec != daySeconds-7200 {
		t.Fatalf("observed/ok = %d/%d; want %d", rec.ObservedSec, rec.OKSec, daySeconds-7200)
	}
	if rec.DownSec != 0 || rec.DegradedSec != 0 {
		t.Fatalf("down/degraded = %d/%d; maintenance must be excluded from outage math", rec.DownSec, rec.DegradedSec)
	}
	requireFullyAccounted(t, rec)

	band := DayBandFromRecord(rec, policy)
	if band.State != StatusOK {
		t.Fatalf("state = %s; want ok", band.State)
	}
	requireUptime(t, band.Day, band.Uptime, 100)
}

func TestFoldDayFullMaintenanceDay(t *testing.T) {
	policy := DefaultPolicy()
	epoch := newEpoch(testComponent, 35, referenceDay.AddDate(0, 0, -1), time.Hour, 0, nil)
	maintenance := []LifecycleInterval{
		newLifecycle(testComponent, StatusMaintenance, referenceDay, tsPtr(referenceDay.Add(daySpan))),
	}

	rec := FoldDay(referenceDay, referenceDay.Add(daySpan), policy, []CadenceEpoch{epoch}, nil, maintenance)
	if rec.ExpectedSec != daySeconds || rec.MaintenanceSec != daySeconds {
		t.Fatalf("expected/maintenance = %d/%d; want %d/%d", rec.ExpectedSec, rec.MaintenanceSec, daySeconds, daySeconds)
	}
	if rec.ObservedSec != 0 || rec.OKSec != 0 || rec.UnknownSec != 0 || rec.DownSec != 0 {
		t.Fatalf("record = %+v; want a day with no observed or missing time", rec)
	}
	if rec.SampleCount != 0 {
		t.Fatalf("samples = %d; want 0", rec.SampleCount)
	}

	band := DayBandFromRecord(rec, policy)
	if band.State != StatusMaintenance {
		t.Fatalf("state = %s; want maintenance", band.State)
	}
	if band.Uptime != nil {
		t.Fatalf("uptime = %.6f; want nil for a maintenance day", *band.Uptime)
	}
}

func TestFoldDayRetiredLifecycleExcluded(t *testing.T) {
	policy := DefaultPolicy()
	epoch := newEpoch(testComponent, 36, referenceDay.AddDate(0, 0, -1), time.Hour, 0, nil)
	epochs := []CadenceEpoch{epoch}
	dayEnd := referenceDay.Add(daySpan)
	obs := acceptAllSlots(epochs, referenceDay, dayEnd, nil)

	t.Run("closed window leaves expected time", func(t *testing.T) {
		closed := []LifecycleInterval{
			newLifecycle(testComponent, "closed", hourAt(referenceDay, 10), tsPtr(hourAt(referenceDay, 12))),
		}
		rec := FoldDay(referenceDay, dayEnd, policy, epochs, obs, closed)
		if rec.ExpectedSec != 22*3600 {
			t.Fatalf("expected = %d; want 79200 after the closed window", rec.ExpectedSec)
		}
		if rec.OKSec != 22*3600 || rec.ObservedSec != 22*3600 {
			t.Fatalf("ok/observed = %d/%d; want 79200/79200", rec.OKSec, rec.ObservedSec)
		}
		if rec.UnknownSec != 0 || rec.DownSec != 0 {
			t.Fatalf("unknown/down = %d/%d; the closed window must vanish entirely", rec.UnknownSec, rec.DownSec)
		}
		requireFullyAccounted(t, rec)
		if band := DayBandFromRecord(rec, policy); band.State != StatusOK {
			t.Fatalf("state = %s; want ok", band.State)
		}
	})

	t.Run("inactive day has no expected time", func(t *testing.T) {
		inactive := []LifecycleInterval{
			newLifecycle(testComponent, "inactive", referenceDay, tsPtr(referenceDay.Add(daySpan))),
		}
		rec := FoldDay(referenceDay, dayEnd, policy, epochs, obs, inactive)
		if rec.ExpectedSec != 0 || rec.ObservedSec != 0 || rec.UnknownSec != 0 {
			t.Fatalf("record = %+v; want no expected or observed time", rec)
		}
		band := DayBandFromRecord(rec, policy)
		if band.State != DayNoData || band.Uptime != nil {
			t.Fatalf("band = %+v; want nodata without an uptime", band)
		}
	})

	t.Run("retired after the day does not shrink it", func(t *testing.T) {
		later := []LifecycleInterval{
			newLifecycle(testComponent, "closed", dayEnd.Add(time.Hour), nil),
		}
		rec := FoldDay(referenceDay, dayEnd, policy, epochs, obs, later)
		if rec.ExpectedSec != daySeconds {
			t.Fatalf("expected = %d; want %d", rec.ExpectedSec, daySeconds)
		}
	})
}

func TestFoldDayDegradedBuckets(t *testing.T) {
	policy := DefaultPolicy()
	epoch := newEpoch(testComponent, 37, referenceDay.AddDate(0, 0, -1), time.Hour, 0, nil)
	epochs := []CadenceEpoch{epoch}
	obs := acceptAllSlots(epochs, referenceDay, referenceDay.Add(4*time.Hour), func(i int, o *ProbeObservation) {
		switch i {
		case 0:
			o.Latency = 2 * time.Second // exactly the degraded threshold
		case 1:
			o.ErrorCode = "tls_handshake"
		case 2:
			o.ErrorCode = "auth_required" // expected for protected endpoints
		case 3:
			o.Latency = 1999 * time.Millisecond
		}
	})

	rec := FoldDay(referenceDay, referenceDay.Add(4*time.Hour), policy, epochs, obs, nil)
	if rec.ExpectedSec != daySeconds {
		t.Fatalf("expected = %d; want the whole day (%d)", rec.ExpectedSec, daySeconds)
	}
	if rec.DegradedSec != 2*3600 {
		t.Fatalf("degraded = %d; want 7200", rec.DegradedSec)
	}
	if rec.OKSec != 2*3600 {
		t.Fatalf("ok = %d; want 7200", rec.OKSec)
	}
	if rec.ObservedSec != 4*3600 || rec.UnknownSec != 0 {
		t.Fatalf("observed/unknown = %d/%d; want 14400/0", rec.ObservedSec, rec.UnknownSec)
	}
	requireBucketTotals(t, rec)

	band := DayBandFromRecord(rec, policy)
	if band.State != StatusDegraded {
		t.Fatalf("state = %s; want degraded", band.State)
	}
	requireUptime(t, band.Day, band.Uptime, 100)
}

// --- day bands --------------------------------------------------------------

func TestDayBandFromRecord(t *testing.T) {
	policy := DefaultPolicy()
	for _, tc := range []struct {
		name       string
		rec        DailyRecord
		wantState  string
		wantUptime *float64
	}{
		{
			name:      "no data at all",
			rec:       DailyRecord{Day: referenceDay},
			wantState: DayNoData,
		},
		{
			name:      "expected but nothing observed",
			rec:       DailyRecord{Day: referenceDay, ExpectedSec: daySeconds},
			wantState: DayNoData,
		},
		{
			name:      "observed without expected is not data",
			rec:       DailyRecord{Day: referenceDay, ObservedSec: 3600, OKSec: 3600},
			wantState: DayNoData,
		},
		{
			name:      "maintenance only",
			rec:       DailyRecord{Day: referenceDay, ExpectedSec: daySeconds, MaintenanceSec: 7200},
			wantState: StatusMaintenance,
		},
		{
			name:       "clean day",
			rec:        DailyRecord{Day: referenceDay, ExpectedSec: daySeconds, ObservedSec: daySeconds, OKSec: daySeconds},
			wantState:  StatusOK,
			wantUptime: floatPtr(100),
		},
		{
			name:       "degraded share keeps uptime at 100",
			rec:        DailyRecord{Day: referenceDay, ExpectedSec: daySeconds, ObservedSec: daySeconds, OKSec: 82800, DegradedSec: 3600},
			wantState:  StatusDegraded,
			wantUptime: floatPtr(100),
		},
		{
			name:       "thirty minutes down is a degraded day",
			rec:        DailyRecord{Day: referenceDay, ExpectedSec: daySeconds, ObservedSec: daySeconds, OKSec: daySeconds - halfHourSecs, DownSec: halfHourSecs},
			wantState:  StatusDegraded,
			wantUptime: floatPtr(float64(daySeconds-halfHourSecs) / float64(daySeconds) * 100),
		},
		{
			name:       "forty minutes down stays degraded",
			rec:        DailyRecord{Day: referenceDay, ExpectedSec: daySeconds, ObservedSec: daySeconds, OKSec: daySeconds - 2400, DownSec: 2400},
			wantState:  StatusDegraded,
			wantUptime: floatPtr(float64(daySeconds-2400) / float64(daySeconds) * 100),
		},
		{
			name:       "just under thirty minutes stays degraded",
			rec:        DailyRecord{Day: referenceDay, ExpectedSec: daySeconds, ObservedSec: daySeconds, OKSec: daySeconds - 1799, DownSec: 1799},
			wantState:  StatusDegraded,
			wantUptime: floatPtr(float64(daySeconds-1799) / float64(daySeconds) * 100),
		},
		{
			name:       "uptime below 95 percent is down even with a short outage",
			rec:        DailyRecord{Day: referenceDay, ExpectedSec: 1000, ObservedSec: 1000, OKSec: 940, DownSec: 60},
			wantState:  StatusDown,
			wantUptime: floatPtr(94),
		},
		{
			name:       "uptime exactly 95 percent is not a down day",
			rec:        DailyRecord{Day: referenceDay, ExpectedSec: 1000, ObservedSec: 1000, OKSec: 950, DownSec: 50},
			wantState:  StatusDegraded,
			wantUptime: floatPtr(95),
		},
		{
			name:       "small unknown fraction is tolerated",
			rec:        DailyRecord{Day: referenceDay, ExpectedSec: daySeconds, ObservedSec: daySeconds - 600, OKSec: daySeconds - 600, UnknownSec: 600},
			wantState:  StatusOK,
			wantUptime: floatPtr(100),
		},
		{
			name: "day is normalised to UTC midnight",
			rec: DailyRecord{
				Day:         time.Date(2025, 3, 11, 8, 59, 0, 0, time.FixedZone("JST", 9*3600)),
				ExpectedSec: daySeconds, ObservedSec: daySeconds, OKSec: daySeconds,
			},
			wantState:  StatusOK,
			wantUptime: floatPtr(100),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			band := DayBandFromRecord(tc.rec, policy)
			if band.State != tc.wantState {
				t.Fatalf("state = %s; want %s", band.State, tc.wantState)
			}
			if tc.wantUptime == nil {
				if band.Uptime != nil {
					t.Fatalf("uptime = %.6f; want nil", *band.Uptime)
				}
			} else {
				requireUptime(t, band.Day, band.Uptime, *tc.wantUptime)
			}
			if len(band.Day) != len("2025-03-10") || band.Day[4] != '-' || band.Day[7] != '-' {
				t.Fatalf("day = %q; want YYYY-MM-DD", band.Day)
			}
		})
	}

	if got := DayBandFromRecord(DailyRecord{Day: time.Date(2025, 3, 11, 8, 59, 0, 0, time.FixedZone("JST", 9*3600))}, policy); got.Day != "2025-03-10" {
		t.Fatalf("non-UTC day rendered as %q; want 2025-03-10", got.Day)
	}
}

// --- rolling windows --------------------------------------------------------

func TestComputeRollingWindowsCompleteCoverage(t *testing.T) {
	policy := DefaultPolicy()
	asOf := referenceNoon
	from := asOf.Add(-daySpan)
	epoch := newEpoch(testComponent, 41, from.AddDate(0, 0, -1), time.Hour, 0, nil)
	epochs := []CadenceEpoch{epoch}

	obs := acceptAllSlots(epochs, from, asOf, func(i int, o *ProbeObservation) {
		switch i {
		case 5, 6:
			o.Reachable = false
			o.ErrorCode = "timeout"
		case 9:
			o.Latency = 3 * time.Second
		case 10:
			o.ErrorCode = "tls_error"
		}
	})
	if len(obs) != 24 {
		t.Fatalf("fixture slots = %d; want 24", len(obs))
	}

	values, coverage := ComputeRollingWindows(asOf, policy, obs, epochs, nil, nil)
	if len(values) != 4 || len(coverage) != 4 {
		t.Fatalf("windows = %d/%d; want 4/4", len(values), len(coverage))
	}
	for _, window := range []string{Window24h, Window7d, Window30d, Window90d} {
		if _, ok := coverage[window]; !ok {
			t.Fatalf("coverage missing %s", window)
		}
	}

	hourWindow := coverage[Window24h]
	if hourWindow.ExpectedSeconds != daySeconds || hourWindow.ObservedSeconds != daySeconds {
		t.Fatalf("24h coverage = %+v; want 86400/86400", hourWindow)
	}
	if hourWindow.Insufficient {
		t.Fatalf("24h coverage marked insufficient: %+v", hourWindow)
	}
	if math.Abs(hourWindow.Ratio-1) > 1e-9 {
		t.Fatalf("24h ratio = %v; want 1", hourWindow.Ratio)
	}
	requireUptime(t, Window24h, values[Window24h], 22.0/24.0*100)

	// Daily windows have no records in this fixture, so they stay nil.
	for _, window := range []string{Window7d, Window30d, Window90d} {
		requireNilUptime(t, window, values[window])
		if !coverage[window].Insufficient {
			t.Fatalf("%s coverage = %+v; want insufficient without daily rows", window, coverage[window])
		}
	}
}

// dailyHistory builds one v2 record per finished UTC day ending before end.
func dailyHistory(componentID string, end time.Time, days int, mutate func(i int, rec *DailyRecord)) []DailyRecord {
	records := make([]DailyRecord, 0, days)
	for i := 0; i < days; i++ {
		rec := DailyRecord{
			ComponentID: componentID,
			Day:         end.AddDate(0, 0, i-days),
			OKSec:       daySeconds,
			ExpectedSec: daySeconds,
			ObservedSec: daySeconds,
			SampleCount: 1440,
			Provenance:  ProvenanceV2,
		}
		if mutate != nil {
			mutate(i, &rec)
		}
		records = append(records, rec)
	}
	return records
}

func TestComputeRollingWindowsDailyWindows(t *testing.T) {
	policy := DefaultPolicy()
	asOf := referenceNoon
	end := asOf.UTC().Truncate(daySpan)

	// Index 89 is yesterday. Outages are staged so each window differs:
	//   within 7d:  85
	//   within 30d: 65, 70
	//   within 90d: 10, 20, 30, 40
	// A maintenance day at 75 loses 2h of expected and observed time.
	downDays := map[int]bool{85: true, 65: true, 70: true, 10: true, 20: true, 30: true, 40: true}
	daily := dailyHistory(testComponent, end, 90, func(i int, rec *DailyRecord) {
		if downDays[i] {
			rec.OKSec = daySeconds - halfHourSecs
			rec.DownSec = halfHourSecs
			return
		}
		if i == 75 {
			rec.OKSec = daySeconds - 2*3600
			rec.MaintenanceSec = 2 * 3600
			rec.ObservedSec = daySeconds - 2*3600
		}
	})

	values, coverage := ComputeRollingWindows(asOf, policy, nil, nil, nil, daily)

	// 24h needs live slots, so only the daily windows are populated.
	requireNilUptime(t, Window24h, values[Window24h])
	if !coverage[Window24h].Insufficient {
		t.Fatalf("24h coverage = %+v; want insufficient", coverage[Window24h])
	}

	const (
		weekObserved   = 7 * daySeconds
		weekUp         = weekObserved - halfHourSecs
		monthObserved  = 30*daySeconds - 2*3600
		monthUp        = 30*daySeconds - 3*halfHourSecs - 2*3600
		quarterObserve = 90*daySeconds - 2*3600
		quarterUp      = 90*daySeconds - 7*halfHourSecs - 2*3600
	)

	requireUptime(t, Window7d, values[Window7d], float64(weekUp)/float64(weekObserved)*100)
	requireUptime(t, Window30d, values[Window30d], float64(monthUp)/float64(monthObserved)*100)
	requireUptime(t, Window90d, values[Window90d], float64(quarterUp)/float64(quarterObserve)*100)

	for _, tc := range []struct {
		window   string
		expected int64
		observed int64
	}{
		{Window7d, weekObserved, weekObserved},
		{Window30d, monthObserved, monthObserved},
		{Window90d, quarterObserve, quarterObserve},
	} {
		summary := coverage[tc.window]
		if summary.ExpectedSeconds != tc.expected || summary.ObservedSeconds != tc.observed {
			t.Fatalf("%s coverage = %+v; want %d/%d", tc.window, summary, tc.expected, tc.observed)
		}
		if summary.Insufficient {
			t.Fatalf("%s coverage = %+v; want sufficient", tc.window, summary)
		}
		if math.Abs(summary.Ratio-1) > 1e-9 {
			t.Fatalf("%s ratio = %v; want 1", tc.window, summary.Ratio)
		}
	}

	// Maintenance must not be reported as downtime: the maintenance day still
	// contributes a full share of up time for the time it was expected up.
	maintenanceOnly := dailyHistory(testComponent, end, 30, func(i int, rec *DailyRecord) {
		if i == 29 {
			rec.OKSec = daySeconds - 4*3600
			rec.MaintenanceSec = 4 * 3600
			rec.ObservedSec = daySeconds - 4*3600
		}
	})
	values, coverage = ComputeRollingWindows(asOf, policy, nil, nil, nil, maintenanceOnly)
	requireUptime(t, "7d with maintenance", values[Window7d], 100)
	if got, want := coverage[Window7d].ExpectedSeconds, int64(7*daySeconds-4*3600); got != want {
		t.Fatalf("7d expected = %d; want %d (maintenance excluded)", got, want)
	}
}

func TestComputeRollingWindowsInsufficientCoverage(t *testing.T) {
	policy := DefaultPolicy()
	asOf := referenceNoon
	from := asOf.Add(-daySpan)
	end := asOf.UTC().Truncate(daySpan)

	t.Run("empty database", func(t *testing.T) {
		values, coverage := ComputeRollingWindows(asOf, policy, nil, nil, nil, nil)
		for _, window := range []string{Window24h, Window7d, Window30d, Window90d} {
			requireNilUptime(t, window, values[window])
			if !coverage[window].Insufficient {
				t.Fatalf("%s coverage = %+v; want insufficient", window, coverage[window])
			}
		}
	})

	t.Run("partial cadence history is not a full day", func(t *testing.T) {
		epoch := newEpoch(testComponent, 42, from.Add(12*time.Hour), time.Hour, 0, nil)
		epochs := []CadenceEpoch{epoch}
		obs := acceptAllSlots(epochs, from, asOf, nil)

		values, coverage := ComputeRollingWindows(asOf, policy, obs, epochs, nil, nil)
		requireNilUptime(t, Window24h, values[Window24h])
		summary := coverage[Window24h]
		if !summary.Insufficient {
			t.Fatalf("coverage = %+v; want insufficient for a half day of history", summary)
		}
		if summary.ObservedSeconds != 12*3600 || summary.ExpectedSeconds != 12*3600 {
			t.Fatalf("coverage = %+v; want 43200/43200", summary)
		}
		if math.Abs(summary.Ratio-1) > 1e-9 {
			t.Fatalf("ratio = %v; want 1 while still insufficient", summary.Ratio)
		}
	})

	t.Run("coverage ratio boundary", func(t *testing.T) {
		epoch := newEpoch(testComponent, 43, from.AddDate(0, 0, -1), time.Minute, 0, nil)
		epochs := []CadenceEpoch{epoch}
		slots := ExpectedSlots(epochs, from, asOf)
		if len(slots) != 1440 {
			t.Fatalf("minute slots = %d; want 1440", len(slots))
		}

		build := func(missing int) []ProbeObservation {
			out := make([]ProbeObservation, 0, len(slots))
			for i, slot := range slots {
				if i >= 100 && i < 100+missing {
					continue // settled empty slots
				}
				out = append(out, newAcceptedProbe(slot.ComponentID, slot.EpochID, slot.SlotAt))
			}
			return out
		}

		// 72 missing minutes is exactly 5%, right on the threshold.
		values, coverage := ComputeRollingWindows(asOf, policy, build(72), epochs, nil, nil)
		summary := coverage[Window24h]
		if summary.Insufficient {
			t.Fatalf("coverage = %+v; 95%% must still be enough", summary)
		}
		if summary.ObservedSeconds != 82080 || summary.ExpectedSeconds != daySeconds {
			t.Fatalf("coverage = %+v; want 82080/86400", summary)
		}
		requireUptime(t, Window24h, values[Window24h], 100)

		// 90 missing minutes drops below 95%.
		values, coverage = ComputeRollingWindows(asOf, policy, build(90), epochs, nil, nil)
		summary = coverage[Window24h]
		if !summary.Insufficient {
			t.Fatalf("coverage = %+v; 93.75%% must be insufficient", summary)
		}
		requireNilUptime(t, Window24h, values[Window24h])
	})

	t.Run("missing day inside seven days", func(t *testing.T) {
		daily := dailyHistory(testComponent, end, 30, func(i int, rec *DailyRecord) {})
		trimmed := append(append([]DailyRecord{}, daily[:28]...), daily[29:]...)

		values, coverage := ComputeRollingWindows(asOf, policy, nil, nil, nil, trimmed)
		for _, window := range []string{Window7d, Window30d} {
			requireNilUptime(t, window, values[window])
			if !coverage[window].Insufficient {
				t.Fatalf("%s coverage = %+v; want insufficient", window, coverage[window])
			}
			// A hole must never be papered over with a perfect ratio.
			if math.Abs(coverage[window].Ratio-1) > 1e-9 {
				t.Fatalf("%s ratio = %v; want 1 with insufficient flag set", window, coverage[window].Ratio)
			}
		}
	})

	t.Run("missing day only affects the windows that need it", func(t *testing.T) {
		daily := dailyHistory(testComponent, end, 90, func(i int, rec *DailyRecord) {})
		trimmed := append(append([]DailyRecord{}, daily[:40]...), daily[41:]...)

		values, coverage := ComputeRollingWindows(asOf, policy, nil, nil, nil, trimmed)
		requireUptime(t, Window7d, values[Window7d], 100)
		requireUptime(t, Window30d, values[Window30d], 100)
		requireNilUptime(t, Window90d, values[Window90d])
		if !coverage[Window90d].Insufficient {
			t.Fatalf("90d coverage = %+v; want insufficient", coverage[Window90d])
		}
	})

	t.Run("partial expected day is not a complete day", func(t *testing.T) {
		daily := dailyHistory(testComponent, end, 30, func(i int, rec *DailyRecord) {
			if i == 28 {
				rec.ExpectedSec = daySeconds / 2
				rec.ObservedSec = daySeconds / 2
				rec.OKSec = daySeconds / 2
			}
		})
		values, coverage := ComputeRollingWindows(asOf, policy, nil, nil, nil, daily)
		requireNilUptime(t, Window7d, values[Window7d])
		if !coverage[Window7d].Insufficient {
			t.Fatalf("7d coverage = %+v; want insufficient", coverage[Window7d])
		}
	})

	t.Run("legacy rows are ignored", func(t *testing.T) {
		daily := dailyHistory(testComponent, end, 7, nil)
		daily[3].Provenance = "v1_legacy"

		values, coverage := ComputeRollingWindows(asOf, policy, nil, nil, nil, daily)
		requireNilUptime(t, Window7d, values[Window7d])
		if !coverage[Window7d].Insufficient {
			t.Fatalf("7d coverage = %+v; want insufficient with a legacy row", coverage[Window7d])
		}
	})

	t.Run("full maintenance window has no measurable time", func(t *testing.T) {
		epoch := newEpoch(testComponent, 44, from.AddDate(0, 0, -1), time.Hour, 0, nil)
		epochs := []CadenceEpoch{epoch}
		maintenance := []LifecycleInterval{
			newLifecycle(testComponent, StatusMaintenance, from, tsPtr(asOf)),
		}
		values, coverage := ComputeRollingWindows(asOf, policy, nil, epochs, maintenance, nil)
		requireNilUptime(t, Window24h, values[Window24h])
		summary := coverage[Window24h]
		if !summary.Insufficient {
			t.Fatalf("coverage = %+v; want insufficient", summary)
		}
		if summary.ExpectedSeconds != 0 || summary.ObservedSeconds != 0 {
			t.Fatalf("coverage = %+v; want no eligible time", summary)
		}
	})

	t.Run("maintenance is not downtime over a day", func(t *testing.T) {
		epoch := newEpoch(testComponent, 45, from.AddDate(0, 0, -1), time.Hour, 0, nil)
		epochs := []CadenceEpoch{epoch}
		maintenance := []LifecycleInterval{
			newLifecycle(testComponent, StatusMaintenance, from.Add(5*time.Hour), tsPtr(from.Add(7*time.Hour))),
		}
		obs := acceptAllSlots(epochs, from, asOf, nil)

		values, coverage := ComputeRollingWindows(asOf, policy, obs, epochs, maintenance, nil)
		requireUptime(t, Window24h, values[Window24h], 100)
		if summary := coverage[Window24h]; summary.ExpectedSeconds != 22*3600 || summary.ObservedSeconds != 22*3600 {
			t.Fatalf("coverage = %+v; want 79200/79200 excluding maintenance", summary)
		}
	})
}

// --- current status ---------------------------------------------------------

func TestEvaluateCurrent(t *testing.T) {
	policy := DefaultPolicy()
	asOf := referenceNoon

	// at builds a probe whose slot and observation timestamps are both seen,
	// so the expected CheckedAt is exactly seen.
	at := func(seen time.Time) *ProbeObservation {
		obs := newAcceptedProbe(testComponent, 1, seen)
		obs.ObservedAt = seen
		return &obs
	}
	fresh := func(reach bool, latency time.Duration, code, source string) *ProbeObservation {
		obs := at(asOf.Add(-time.Minute))
		obs.Reachable = reach
		obs.Latency = latency
		obs.ErrorCode = code
		obs.Source = source
		return obs
	}

	for _, tc := range []struct {
		name       string
		input      CurrentInput
		wantStatus string
		wantReason string
		wantCheck  *time.Time
	}{
		{
			name:       "maintenance outranks a valid failing probe",
			input:      CurrentInput{OperatorStatus: StatusMaintenance, Configured: true, Probe: fresh(false, 0, "timeout", SourceService)},
			wantStatus: StatusMaintenance, wantReason: ReasonMaintenance,
			wantCheck: tsPtr(asOf.Add(-time.Minute)),
		},
		{
			name:       "maintenance keeps a recent check even past the stale window",
			input:      CurrentInput{OperatorStatus: StatusMaintenance, Configured: true, Probe: at(asOf.Add(-10 * time.Minute))},
			wantStatus: StatusMaintenance, wantReason: ReasonMaintenance,
			wantCheck: tsPtr(asOf.Add(-10 * time.Minute)),
		},
		{
			name:       "maintenance with future probe drops the check",
			input:      CurrentInput{OperatorStatus: StatusMaintenance, Configured: true, Probe: at(asOf.Add(time.Second))},
			wantStatus: StatusMaintenance, wantReason: ReasonMaintenance,
		},
		{name: "maintenance with no probe", input: CurrentInput{OperatorStatus: StatusMaintenance, Configured: true}, wantStatus: StatusMaintenance, wantReason: ReasonMaintenance},
		{
			name: "maintenance with rejected probe",
			input: CurrentInput{OperatorStatus: StatusMaintenance, Configured: true, Probe: func() *ProbeObservation {
				o := fresh(true, 0, "", SourceService)
				o.SlotRejected = true
				return o
			}()},
			wantStatus: StatusMaintenance, wantReason: ReasonMaintenance,
		},
		{name: "maintenance with agent probe", input: CurrentInput{OperatorStatus: StatusMaintenance, Configured: true, Probe: fresh(true, 0, "", "agent")}, wantStatus: StatusMaintenance, wantReason: ReasonMaintenance},
		{name: "broken outranks unconfigured", input: CurrentInput{OperatorStatus: "broken", Configured: false}, wantStatus: StatusDown, wantReason: ReasonOperatorBroken},
		{name: "broken outranks a healthy probe", input: CurrentInput{OperatorStatus: "broken", Configured: true, Probe: fresh(true, 0, "", SourceService)}, wantStatus: StatusDown, wantReason: ReasonOperatorBroken},
		{name: "unconfigured outranks a healthy probe", input: CurrentInput{Configured: false, Probe: fresh(true, 0, "", SourceService)}, wantStatus: StatusUnknown, wantReason: ReasonUnconfigured},
		{name: "missing probe", input: CurrentInput{Configured: true}, wantStatus: StatusUnknown, wantReason: ReasonTelemetryStale},
		{name: "missing probe while wings hold", input: CurrentInput{Configured: true, WingsHold: true}, wantStatus: StatusUnknown, wantReason: ReasonTelemetryStale},
		{name: "stale probe while wings hold", input: CurrentInput{Configured: true, WingsHold: true, Probe: at(asOf.Add(-time.Hour))}, wantStatus: StatusUnknown, wantReason: ReasonTelemetryStale},
		{name: "rejected probe while wings hold", input: CurrentInput{Configured: true, WingsHold: true, Probe: func() *ProbeObservation {
			o := fresh(true, 0, "", SourceService)
			o.SlotRejected = true
			return o
		}()}, wantStatus: StatusUnknown, wantReason: ReasonTelemetryStale},
		{name: "future probe", input: CurrentInput{Configured: true, Probe: at(asOf.Add(time.Nanosecond))}, wantStatus: StatusUnknown, wantReason: ReasonTelemetryStale},
		{name: "future slot", input: CurrentInput{Configured: true, Probe: func() *ProbeObservation {
			o := fresh(true, 0, "", SourceService)
			o.SlotAt = asOf.Add(time.Nanosecond)
			return o
		}()}, wantStatus: StatusUnknown, wantReason: ReasonTelemetryStale},
		{name: "legacy agent source is stale telemetry", input: CurrentInput{Configured: true, Probe: fresh(true, 0, "", "agent")}, wantStatus: StatusUnknown, wantReason: ReasonTelemetryStale},
		{
			name:       "wings hold with a fresh reachable probe",
			input:      CurrentInput{Configured: true, WingsHold: true, Probe: fresh(true, 0, "", SourceService)},
			wantStatus: StatusDegraded, wantReason: ReasonWingsHold,
			wantCheck: tsPtr(asOf.Add(-time.Minute)),
		},
		{
			name:       "wings hold outranks a slow probe",
			input:      CurrentInput{Configured: true, WingsHold: true, Probe: fresh(true, 5*time.Second, "", SourceService)},
			wantStatus: StatusDegraded, wantReason: ReasonWingsHold,
			wantCheck: tsPtr(asOf.Add(-time.Minute)),
		},
		{
			name:       "wings hold does not mask an unreachable probe",
			input:      CurrentInput{Configured: true, WingsHold: true, Probe: fresh(false, 0, "timeout", SourceService)},
			wantStatus: StatusDown, wantReason: "timeout",
			wantCheck: tsPtr(asOf.Add(-time.Minute)),
		},
		{
			name:       "node probe is stale after thirty minutes",
			input:      CurrentInput{Configured: true, Probe: at(asOf.Add(-31 * time.Minute))},
			wantStatus: StatusUnknown, wantReason: ReasonTelemetryStale,
		},
		{
			name:       "node probe exactly at thirty minutes is current",
			input:      CurrentInput{Configured: true, Probe: func() *ProbeObservation { o := at(asOf.Add(-30 * time.Minute)); o.Source = SourceWings; return o }()},
			wantStatus: StatusOK,
			wantCheck:  tsPtr(asOf.Add(-30 * time.Minute)),
		},
		{
			name:       "service probe is stale after five minutes",
			input:      CurrentInput{Configured: true, Probe: at(asOf.Add(-5*time.Minute - time.Second))},
			wantStatus: StatusUnknown, wantReason: ReasonTelemetryStale,
		},
		{
			name:       "service probe exactly at five minutes is current",
			input:      CurrentInput{Configured: true, Probe: at(asOf.Add(-5 * time.Minute))},
			wantStatus: StatusOK,
			wantCheck:  tsPtr(asOf.Add(-5 * time.Minute)),
		},
		{
			name:       "unreachable probe with a safe code",
			input:      CurrentInput{Configured: true, Probe: fresh(false, 0, "dns_timeout-2", SourceService)},
			wantStatus: StatusDown, wantReason: "dns_timeout-2",
			wantCheck: tsPtr(asOf.Add(-time.Minute)),
		},
		{
			name:       "unreachable probe with an unsafe code",
			input:      CurrentInput{Configured: true, Probe: fresh(false, 0, "dial tcp 192.0.2.25:443: refused", SourceService)},
			wantStatus: StatusDown, wantReason: ReasonProbeFailed,
			wantCheck: tsPtr(asOf.Add(-time.Minute)),
		},
		{
			name:       "slow probe at the threshold",
			input:      CurrentInput{Configured: true, Probe: fresh(true, policy.DegradedLatency, "", SourceService)},
			wantStatus: StatusDegraded, wantReason: ReasonSlowProbe,
			wantCheck: tsPtr(asOf.Add(-time.Minute)),
		},
		{
			name:       "fast probe just below the threshold",
			input:      CurrentInput{Configured: true, Probe: fresh(true, policy.DegradedLatency-time.Millisecond, "", SourceService)},
			wantStatus: StatusOK,
			wantCheck:  tsPtr(asOf.Add(-time.Minute)),
		},
		{
			name:       "non-auth error code degrades a reachable probe",
			input:      CurrentInput{Configured: true, Probe: fresh(true, 0, "tls_error", SourceService)},
			wantStatus: StatusDegraded, wantReason: ReasonSlowProbe,
			wantCheck: tsPtr(asOf.Add(-time.Minute)),
		},
		{
			name:       "auth_required is an expected probe outcome",
			input:      CurrentInput{Configured: true, Probe: fresh(true, 0, "auth_required", SourceService)},
			wantStatus: StatusOK,
			wantCheck:  tsPtr(asOf.Add(-time.Minute)),
		},
		{
			name:       "healthy service",
			input:      CurrentInput{Configured: true, Probe: fresh(true, 50*time.Millisecond, "", SourceService)},
			wantStatus: StatusOK,
			wantCheck:  tsPtr(asOf.Add(-time.Minute)),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, checkedAt, reason := EvaluateCurrent(asOf, policy, tc.input)
			if status != tc.wantStatus {
				t.Fatalf("status = %s; want %s", status, tc.wantStatus)
			}
			if reason != tc.wantReason {
				t.Fatalf("reason = %q; want %q", reason, tc.wantReason)
			}
			switch {
			case tc.wantCheck == nil && checkedAt != nil:
				t.Fatalf("checkedAt = %s; want nil", checkedAt)
			case tc.wantCheck != nil && checkedAt == nil:
				t.Fatalf("checkedAt = nil; want %s", tc.wantCheck)
			case tc.wantCheck != nil && !checkedAt.Equal(*tc.wantCheck):
				t.Fatalf("checkedAt = %s; want %s", checkedAt, tc.wantCheck)
			case checkedAt != nil && checkedAt.Location() != time.UTC:
				t.Fatalf("checkedAt location = %s; want UTC", checkedAt.Location())
			}
		})
	}
}

func TestProbeFailureReasonIsSanitised(t *testing.T) {
	policy := DefaultPolicy()
	asOf := referenceNoon
	long65 := strings.Repeat("a", 65)
	long64 := strings.Repeat("a", 64)

	for _, tc := range []struct {
		code string
		want string
	}{
		{"timeout", "timeout"},
		{"a9", "a9"},
		{"dns_timeout-2", "dns_timeout-2"},
		{"timeout\n", "timeout"},
		{"  timeout  ", "timeout"},
		{"", ReasonProbeFailed},
		{"   ", ReasonProbeFailed},
		{"Timeout", ReasonProbeFailed},
		{"HTTP_500", ReasonProbeFailed},
		{"_leading", ReasonProbeFailed},
		{"-leading", ReasonProbeFailed},
		{"two words", ReasonProbeFailed},
		{"bad:code", ReasonProbeFailed},
		{"ok!", ReasonProbeFailed},
		{"https://example.com/health", ReasonProbeFailed},
		{"таймаут", ReasonProbeFailed},
		{long64, long64},
		{long65, ReasonProbeFailed},
	} {
		obs := newAcceptedProbe(testComponent, 1, asOf.Add(-time.Minute))
		obs.Reachable = false
		obs.ErrorCode = tc.code
		status, checkedAt, reason := EvaluateCurrent(asOf, policy, CurrentInput{Configured: true, Probe: &obs})
		if status != StatusDown {
			t.Fatalf("code %q: status = %s; want down", tc.code, status)
		}
		if reason != tc.want {
			t.Fatalf("code %q: reason = %q; want %q", tc.code, reason, tc.want)
		}
		if checkedAt == nil {
			t.Fatalf("code %q: checkedAt = nil; want the observation time", tc.code)
		}
	}
}

// --- public response --------------------------------------------------------

func TestBuildResponseAllProjects(t *testing.T) {
	inputs := []ComponentInput{
		{ID: "main:site", Project: "main", Kind: "service", Name: "Site"},
		{ID: "cloud:site", Project: "cloud", Kind: "service", Name: "Site"},
		{ID: "node:eu-1", Project: "cloud", Kind: "node", Name: "EU-1", NodeCode: "eu-1"},
		{ID: "dns:site", Project: "dns", Kind: "service", Name: "Site"},
	}
	response := BuildResponse(referenceNoon, "all", inputs, DefaultPolicy())
	payload, err := json.Marshal(response)
	if err != nil {
		t.Fatal(err)
	}
	// Decode just the identity fields to check their public names and omission rules.
	var wire struct {
		Project    string `json:"project"`
		Components []struct {
			ID       *string `json:"id"`
			Project  string  `json:"project"`
			NodeCode string  `json:"nodeCode"`
		} `json:"components"`
	}
	if err := json.Unmarshal(payload, &wire); err != nil {
		t.Fatal(err)
	}
	if wire.Project != "all" || len(wire.Components) != len(inputs) {
		t.Fatalf("project=%q, components=%d; want all and %d components", wire.Project, len(wire.Components), len(inputs))
	}
	for i, input := range inputs {
		comp := wire.Components[i]
		if comp.Project != input.Project {
			t.Errorf("component %d wire project=%q; want %q", i, comp.Project, input.Project)
		}
		if input.Kind == "node" {
			if comp.ID != nil || comp.NodeCode != input.NodeCode {
				t.Errorf("node identity = %+v; want omitted ID and nodeCode %q", comp, input.NodeCode)
			}
		} else if comp.ID == nil || *comp.ID != input.ID {
			t.Errorf("service %d wire identity = %+v; want ID %q", i, comp, input.ID)
		}
	}
}

func TestBuildResponseDaysAndIdentity(t *testing.T) {
	policy := DefaultPolicy()
	asOf := referenceNoon

	healthy := CurrentInput{Configured: true, Probe: &ProbeObservation{
		ComponentID: testComponent, EpochID: 1, SlotAt: asOf.Add(-time.Minute), ObservedAt: asOf.Add(-time.Minute),
		Reachable: true, Latency: 50 * time.Millisecond, Source: SourceService,
	}}

	today := asOf.UTC().Truncate(daySpan)
	inputs := []ComponentInput{
		{
			ID: testComponent, Kind: "service", Name: "Public API", Capacity: CapacityOpen,
			Current: healthy,
			Daily: []DailyRecord{{
				ComponentID: testComponent, Day: today,
				OKSec: daySeconds, ExpectedSec: daySeconds, ObservedSec: daySeconds, Provenance: ProvenanceV2,
			}},
		},
		{
			ID: "node:abc", Kind: "node", Name: "wings-1", NodeCode: "abc", NodeState: "ready", Capacity: CapacityFull,
			Current: healthy,
		},
		{ID: "svc-2", Kind: "service", Name: "Legacy", Capacity: "reserved"},
	}

	response := BuildResponse(asOf, "demo-project", inputs, policy)
	if !response.GeneratedAt.Equal(asOf) || response.GeneratedAt.Location() != time.UTC {
		t.Fatalf("generatedAt = %s; want %s in UTC", response.GeneratedAt, asOf)
	}
	if response.Project != "demo-project" {
		t.Fatalf("project = %q; want demo-project", response.Project)
	}
	if len(response.Components) != 3 {
		t.Fatalf("components = %d; want 3", len(response.Components))
	}

	service := response.Components[0]
	if service.ID != testComponent {
		t.Fatalf("service ID = %q; want %q", service.ID, testComponent)
	}
	if service.Capacity != CapacityOpen {
		t.Fatalf("service capacity = %q; want open", service.Capacity)
	}
	if service.Status != StatusOK {
		t.Fatalf("service status = %s; want ok", service.Status)
	}

	node := response.Components[1]
	if node.ID != "" {
		t.Fatalf("node ID = %q; want it omitted", node.ID)
	}
	if node.NodeCode != "abc" || node.NodeState != "ready" || node.Kind != "node" {
		t.Fatalf("node identity fields = %+v", node)
	}
	if node.Capacity != CapacityFull {
		t.Fatalf("node capacity = %q; want full", node.Capacity)
	}

	legacy := response.Components[2]
	if legacy.Capacity != "" {
		t.Fatalf("unrecognised capacity leaked as %q; want empty", legacy.Capacity)
	}
	if legacy.Status != StatusUnknown || legacy.StatusReason != ReasonUnconfigured {
		t.Fatalf("legacy status = %s/%s; want unknown/unconfigured", legacy.Status, legacy.StatusReason)
	}

	for i, component := range response.Components {
		if got := len(component.Days); got != policy.StatusWindowDays {
			t.Fatalf("component %d days = %d; want %d", i, got, policy.StatusWindowDays)
		}
		wantFirst := today.AddDate(0, 0, 1-policy.StatusWindowDays).Format(time.DateOnly)
		if component.Days[0].Day != wantFirst {
			t.Fatalf("component %d first day = %s; want %s", i, component.Days[0].Day, wantFirst)
		}
		if component.Days[len(component.Days)-1].Day != today.Format(time.DateOnly) {
			t.Fatalf("component %d last day = %s; want %s", i, component.Days[len(component.Days)-1].Day, today.Format(time.DateOnly))
		}
		for j := 1; j < len(component.Days); j++ {
			previous, err := time.Parse(time.DateOnly, component.Days[j-1].Day)
			if err != nil {
				t.Fatalf("component %d day %d is not a date: %v", i, j-1, err)
			}
			current, err := time.Parse(time.DateOnly, component.Days[j].Day)
			if err != nil {
				t.Fatalf("component %d day %d is not a date: %v", i, j, err)
			}
			if delta := current.Sub(previous); delta != daySpan {
				t.Fatalf("component %d day %d jumps by %v; want 24h", i, j, delta)
			}
		}
		for _, window := range []string{Window24h, Window7d, Window30d, Window90d} {
			if _, ok := component.Uptime[window]; !ok {
				t.Fatalf("component %d uptime is missing %s", i, window)
			}
			if _, ok := component.Coverage[window]; !ok {
				t.Fatalf("component %d coverage is missing %s", i, window)
			}
		}
	}

	// Today's row is projected; the preceding days stay nodata.
	last := service.Days[len(service.Days)-1]
	if last.State != StatusOK {
		t.Fatalf("today band = %+v; want ok", last)
	}
	requireUptime(t, "today", last.Uptime, 100)
	if previous := service.Days[len(service.Days)-2]; previous.State != DayNoData || previous.Uptime != nil {
		t.Fatalf("yesterday band = %+v; want nodata without uptime", previous)
	}
}

func TestBuildResponseCapacityDoesNotAffectHealth(t *testing.T) {
	policy := DefaultPolicy()
	asOf := referenceNoon

	probe := &ProbeObservation{
		ComponentID: testComponent, EpochID: 1, SlotAt: asOf.Add(-time.Minute), ObservedAt: asOf.Add(-time.Minute),
		Reachable: true, Latency: 50 * time.Millisecond, Source: SourceService,
	}
	build := func(capacity string) ComponentStatus {
		response := BuildResponse(asOf, "demo", []ComponentInput{{
			ID: testComponent, Kind: "service", Name: "API", Capacity: capacity,
			Current: CurrentInput{Configured: true, Probe: probe},
		}}, policy)
		return response.Components[0]
	}

	open := build(CapacityOpen)
	full := build(CapacityFull)
	empty := build("")
	unknown := build("reserved")

	if full.Capacity != CapacityFull || open.Capacity != CapacityOpen {
		t.Fatalf("capacity = %q/%q; want open and full", open.Capacity, full.Capacity)
	}
	for name, component := range map[string]ComponentStatus{"empty": empty, "unknown": unknown} {
		if component.Capacity != "" {
			t.Fatalf("%s capacity = %q; want it omitted", name, component.Capacity)
		}
	}

	if full.Status != open.Status || full.StatusReason != open.StatusReason || !reflect.DeepEqual(full.CheckedAt, open.CheckedAt) {
		t.Fatalf("capacity changed the status: full=%s/%s open=%s/%s", full.Status, full.StatusReason, open.Status, open.StatusReason)
	}
	if !reflect.DeepEqual(full.Uptime, open.Uptime) {
		t.Fatalf("capacity changed uptime: full=%v open=%v", full.Uptime, open.Uptime)
	}
	if !reflect.DeepEqual(full.Coverage, open.Coverage) {
		t.Fatalf("capacity changed coverage: full=%v open=%v", full.Coverage, open.Coverage)
	}
	if !reflect.DeepEqual(full.Days, open.Days) {
		t.Fatal("capacity changed the day bands")
	}

	// The public payload must not leak node keys or unrecognised capacities.
	payload, err := json.Marshal(BuildResponse(asOf, "demo", []ComponentInput{
		{ID: "node:abc", Kind: "node", Name: "wings-1", NodeCode: "abc", Capacity: CapacityFull},
		{ID: testComponent, Kind: "service", Name: "API", Capacity: "reserved"},
	}, policy))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var decoded struct {
		GeneratedAt string                       `json:"generatedAt"`
		Project     string                       `json:"project"`
		Components  []map[string]json.RawMessage `json:"components"`
	}
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(decoded.Components) != 2 {
		t.Fatalf("decoded components = %d; want 2", len(decoded.Components))
	}
	if _, ok := decoded.Components[0]["id"]; ok {
		t.Fatalf("node payload leaked an id: %s", decoded.Components[0]["id"])
	}
	if _, ok := decoded.Components[1]["id"]; !ok {
		t.Fatal("service payload dropped its id")
	}
	if _, ok := decoded.Components[1]["capacity"]; ok {
		t.Fatal("service payload leaked an unrecognised capacity")
	}
	if got := decoded.Components[0]["capacity"]; string(got) != `"full"` {
		t.Fatalf("node capacity = %s; want \"full\"", got)
	}
	if decoded.Project != "demo" || decoded.GeneratedAt == "" {
		t.Fatalf("payload header = %+v", decoded)
	}

	var uptime map[string]*float64
	if err := json.Unmarshal(decoded.Components[1]["uptime"], &uptime); err != nil {
		t.Fatalf("unmarshal uptime: %v", err)
	}
	if len(uptime) != 4 {
		t.Fatalf("uptime keys = %d; want 4", len(uptime))
	}
	for _, window := range []string{Window24h, Window7d, Window30d, Window90d} {
		if value, ok := uptime[window]; !ok || value != nil {
			t.Fatalf("uptime[%s] = %v (present=%v); want an explicit null", window, value, ok)
		}
	}

	var days []DayBand
	if err := json.Unmarshal(decoded.Components[0]["days"], &days); err != nil {
		t.Fatalf("unmarshal days: %v", err)
	}
	if len(days) != policy.StatusWindowDays {
		t.Fatalf("days = %d; want %d", len(days), policy.StatusWindowDays)
	}
}

func TestBuildResponseWindowAndDeterminism(t *testing.T) {
	asOf := time.Date(2025, 3, 10, 23, 30, 0, 0, time.FixedZone("CET", 3600))
	inputs := []ComponentInput{
		{ID: "svc-1", Kind: "service", Name: "One"},
		{ID: "svc-2", Kind: "service", Name: "Two"},
	}

	policy := DefaultPolicy()
	policy.StatusWindowDays = 7
	response := BuildResponse(asOf, "demo", inputs, policy)
	if len(response.Components) != 2 {
		t.Fatalf("components = %d; want 2", len(response.Components))
	}
	if got := len(response.Components[0].Days); got != 7 {
		t.Fatalf("days = %d; want the policys 7", got)
	}
	if response.Components[0].Days[6].Day != "2025-03-10" {
		t.Fatalf("last day = %s; want the UTC day of asOf (2025-03-10)", response.Components[0].Days[6].Day)
	}
	if response.Components[0].Name != "One" || response.Components[1].Name != "Two" {
		t.Fatal("component order was not preserved")
	}

	policy = DefaultPolicy()
	policy.StatusWindowDays = 0
	fallback := BuildResponse(asOf, "demo", inputs, policy)
	if got := len(fallback.Components[0].Days); got != 90 {
		t.Fatalf("days = %d; want the 90 day default", got)
	}

	first := BuildResponse(referenceNoon, "demo", inputs, DefaultPolicy())
	second := BuildResponse(referenceNoon, "demo", inputs, DefaultPolicy())
	if !reflect.DeepEqual(first, second) {
		t.Fatal("BuildResponse is not deterministic for identical inputs")
	}

	empty := BuildResponse(referenceNoon, "demo", nil, DefaultPolicy())
	if empty.Components == nil || len(empty.Components) != 0 {
		t.Fatalf("components = %v; want an empty, non-nil slice", empty.Components)
	}
	if payload, err := json.Marshal(empty); err != nil {
		t.Fatalf("marshal: %v", err)
	} else if !strings.Contains(string(payload), `"components":[]`) {
		t.Fatalf("empty payload = %s; want an empty components array", payload)
	}
}

func TestEvaluateCurrentWithHistoryHysteresis(t *testing.T) {
	policy := DefaultPolicy()
	asOf := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	input := CurrentInput{Configured: true}
	probe := func(minutesAgo int, reachable bool, latency time.Duration) ProbeObservation {
		at := asOf.Add(-time.Duration(minutesAgo) * time.Minute)
		return ProbeObservation{ComponentID: "svc", SlotAt: at, ObservedAt: at, Source: SourceService, Reachable: reachable, Latency: latency, ErrorCode: func() string {
			if reachable {
				return ""
			}
			return "probe_failed"
		}()}
	}
	cases := []struct {
		name    string
		history []ProbeObservation
		want    string
	}{
		{"single transient failure after healthy", []ProbeObservation{probe(1, true, 0), probe(0, false, 0)}, StatusOK},
		{"single transient slow probe after healthy", []ProbeObservation{probe(0, true, policy.DegradedLatency), probe(1, true, 0)}, StatusOK},
		{"two slow probes are degraded", []ProbeObservation{probe(0, true, policy.DegradedLatency), probe(1, true, policy.DegradedLatency)}, StatusDegraded},
		{"one healthy slot after an initially slow slot", []ProbeObservation{probe(0, true, 0), probe(1, true, policy.DegradedLatency)}, StatusDegraded},
		{"two healthy slots after slow slots recover", []ProbeObservation{probe(0, true, 0), probe(1, true, 0), probe(2, true, policy.DegradedLatency), probe(3, true, policy.DegradedLatency)}, StatusOK},
		{"duplicate and future slots do not confirm a failure", []ProbeObservation{probe(0, false, 0), probe(0, false, 0), probe(-1, false, 0), probe(1, true, 0)}, StatusOK},
		{"stale service telemetry", []ProbeObservation{probe(6, true, 0)}, StatusUnknown},
		{"one lone failure waits", []ProbeObservation{probe(0, false, 0)}, StatusUnknown},
		{"two failures are degraded", []ProbeObservation{probe(0, false, 0), probe(1, false, 0)}, StatusDegraded},
		{"three failures are down", []ProbeObservation{probe(0, false, 0), probe(1, false, 0), probe(2, false, 0)}, StatusDown},
		{"one healthy probe is recovery degraded", []ProbeObservation{probe(0, true, 0), probe(1, false, 0), probe(2, false, 0), probe(3, false, 0)}, StatusDegraded},
		{"two healthy probes recover", []ProbeObservation{probe(0, true, 0), probe(1, true, 0), probe(2, false, 0), probe(3, false, 0), probe(4, false, 0)}, StatusOK},
		{"flapping stays degraded", []ProbeObservation{probe(0, true, 0), probe(1, true, 0), probe(2, false, 0), probe(3, true, 0), probe(4, true, policy.DegradedLatency)}, StatusDegraded},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _, _ := EvaluateCurrentWithHistory(asOf, policy, input, tc.history)
			if got != tc.want {
				t.Fatalf("status=%q; want %q", got, tc.want)
			}
		})
	}
	if got, _, _ := EvaluateCurrent(asOf, policy, CurrentInput{Configured: true, Probe: func() *ProbeObservation { o := probe(0, false, 0); return &o }()}); got != StatusDown {
		t.Fatalf("single probe API status=%q; want down", got)
	}
}

func TestDayBandAllowsShortBlip(t *testing.T) {
	r := DailyRecord{Day: referenceDay, ExpectedSec: daySeconds, ObservedSec: daySeconds, OKSec: daySeconds - 60, DownSec: 60}
	if got := DayBandFromRecord(r, DefaultPolicy()).State; got != StatusOK {
		t.Fatalf("60s outage band=%q; want ok", got)
	}
}

func TestGroupHistoryWeightedCoverageExcludesMaintenance(t *testing.T) {
	policy := DefaultPolicy()
	policy.MinCoverageRatio = 0.97
	asOf := referenceDay.Add(utcDay)
	newNode := func(id string, epochID int64) ComponentInput {
		epochs := []CadenceEpoch{newEpoch(id, epochID, referenceDay, time.Hour, 0, nil)}
		return ComponentInput{ID: id, Epochs: epochs, Observations: acceptAllSlots(epochs, referenceDay, asOf, nil),
			Lifecycle: []LifecycleInterval{newLifecycle(id, "active", referenceDay, nil)}}
	}
	first := newNode("node:first", 1)
	second := newNode("node:second", 2)
	second.Observations = second.Observations[1:] // 23/24 observed: below the per-node coverage threshold.
	second.Observations[0].Reachable = false
	maintenance := ComponentInput{ID: "node:maintenance", Lifecycle: []LifecycleInterval{newLifecycle("node:maintenance", StatusMaintenance, referenceDay, nil)}}
	for _, c := range []*ComponentInput{&first, &second, &maintenance} {
		c.Daily = []DailyRecord{FoldDay(referenceDay, asOf, policy, c.Epochs, c.Observations, c.Lifecycle)}
	}
	values, coverage, bands := ComputeGroupHistory(asOf, policy, []ComponentInput{first, second, maintenance})
	if cov := coverage[Window24h]; cov.Insufficient || cov.ExpectedSeconds != 48*3600 || cov.ObservedSeconds != 47*3600 {
		t.Fatalf("group coverage = %+v; want 47 / 48 hours", cov)
	}
	requireUptime(t, Window24h, values[Window24h], 100*46.0/47.0)
	if len(bands) != 90 || bands[len(bands)-2].State != StatusDegraded {
		t.Fatalf("expected 90 days with a degraded pooled band for yesterday")
	}
	_, allMaintenance, maintenanceBands := ComputeGroupHistory(asOf, policy, []ComponentInput{maintenance})
	if allMaintenance[Window24h].ExpectedSeconds != 0 || maintenanceBands[len(maintenanceBands)-2].State != StatusMaintenance {
		t.Fatalf("all-maintenance history was counted as eligible or lost")
	}
	second.Epochs[0].StartedAt = second.Epochs[0].StartedAt.Add(time.Hour)
	values, coverage, _ = ComputeGroupHistory(asOf, policy, []ComponentInput{first, second})
	if !coverage[Window24h].Insufficient || values[Window24h] != nil {
		t.Fatal("missing an hour of cadence on one node must make 24h history incomplete")
	}
}

func TestGroupHistoryCompletenessWithNewAndMissingNodes(t *testing.T) {
	policy := DefaultPolicy()
	asOf := referenceDay.Add(12 * time.Hour)
	older := ComponentInput{ID: "node:older", Daily: dailyHistory("node:older", referenceDay, 90, nil),
		Lifecycle: []LifecycleInterval{newLifecycle("node:older", "active", referenceDay.AddDate(0, 0, -90), nil)}}
	newer := ComponentInput{ID: "node:newer", Lifecycle: []LifecycleInterval{newLifecycle("node:newer", "active", asOf.Add(-time.Hour), nil)}}
	values, coverage, _ := ComputeGroupHistory(asOf, policy, []ComponentInput{older, newer})
	for _, w := range []string{Window7d, Window30d, Window90d} {
		if coverage[w].Insufficient {
			t.Fatalf("new node incorrectly breaks %s completeness: %+v", w, coverage[w])
		}
		requireUptime(t, w, values[w], 100)
	}
	newer.Lifecycle[0].StartedAt = referenceDay.Add(-time.Hour)
	values, coverage, _ = ComputeGroupHistory(asOf, policy, []ComponentInput{older, newer})
	if !coverage[Window7d].Insufficient || values[Window7d] != nil || coverage[Window7d].ObservedSeconds != 7*daySeconds {
		t.Fatalf("missing a record for a node that was present: %+v", coverage[Window7d])
	}
	newer.Daily = []DailyRecord{{ComponentID: newer.ID, Day: referenceDay.Add(-utcDay), ExpectedSec: 3600, MaintenanceSec: 3600, Provenance: ProvenanceV2}}
	values, coverage, _ = ComputeGroupHistory(asOf, policy, []ComponentInput{older, newer})
	requireUptime(t, Window7d, values[Window7d], 100)
	if coverage[Window7d].ExpectedSeconds != 7*daySeconds {
		t.Fatalf("maintenance seconds entered group coverage: %+v", coverage[Window7d])
	}
	older.Daily = older.Daily[1:]
	values, coverage, _ = ComputeGroupHistory(asOf, policy, []ComponentInput{older, newer})
	if !coverage[Window90d].Insufficient || values[Window90d] != nil {
		t.Fatal("an absent country-day should not produce 90d uptime")
	}
}

func TestFailedProbeDuringMaintenanceDoesNotSpillIntoActiveTime(t *testing.T) {
	day := referenceDay
	epochs := []CadenceEpoch{newEpoch(testComponent, 1, day, time.Hour, 0, nil)}
	obs := acceptAllSlots(epochs, day, day.Add(utcDay), func(i int, o *ProbeObservation) {
		if i == 0 {
			o.Reachable = false
		}
	})
	lifecycle := []LifecycleInterval{newLifecycle(testComponent, StatusMaintenance, day, tsPtr(day.Add(30*time.Minute)))}
	r := FoldDay(day, day.Add(utcDay), DefaultPolicy(), epochs, obs, lifecycle)
	if r.DownSec != 0 || r.DegradedSec != 0 || r.MaintenanceSec != 1800 || r.UnknownSec != 1800 {
		t.Fatalf("unexpected boundary buckets: %+v", r)
	}
}
