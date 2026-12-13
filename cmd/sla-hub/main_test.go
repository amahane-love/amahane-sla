package main

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/amahane-love/amahane-sla/internal/config"
	"github.com/amahane-love/amahane-sla/internal/proto"
)

func TestAlignedLoopTickerStartingOneSecondAfterBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const offset = 2 * time.Second
		// The synctest clock starts at midnight UTC.
		time.Sleep(12*time.Hour + time.Second)
		want := time.Date(2000, 1, 1, 12, 0, 2, 0, time.UTC)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ticks := make(chan time.Time, 1)
		done := make(chan struct{})
		go func() {
			defer close(done)
			alignedLoopTicker(ctx, time.Minute, offset, func() { ticks <- time.Now() })
		}()
		select {
		case got := <-ticks:
			if !got.Equal(want) {
				t.Fatalf("first tick = %s; want %s", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("first tick did not fire at the current minute's offset")
		}
		cancel()
		<-done
	})
}

func TestAlignedLoopTickerStaysOnGrid(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const offset = 2 * time.Second
		startSlot := time.Now().UTC().Truncate(time.Minute)
		time.Sleep(17 * time.Second) // The hub starts at an arbitrary point in the slot.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		ticks := make(chan time.Time)
		done := make(chan struct{})
		go func() {
			defer close(done)
			var i int
			alignedLoopTicker(ctx, time.Minute, offset, func() {
				select {
				case ticks <- time.Now():
				case <-ctx.Done():
					return
				}
				i++
				if i == 2 {
					// A slow run crosses the next boundary; do not catch up off-grid.
					time.Sleep(75 * time.Second)
				} else {
					time.Sleep(7 * time.Second)
				}
			})
		}()
		for i, slot := range []int{1, 2, 4, 5} {
			want := startSlot.Add(time.Duration(slot)*time.Minute + offset)
			// The timeout also lets a broken loop report a failure rather than deadlock.
			select {
			case got := <-ticks:
				if !got.Equal(want) {
					t.Errorf("tick %d = %s; want %s", i+1, got, want)
				}
			case <-time.After(3 * time.Minute):
				t.Fatalf("missing tick %d", i+1)
			}
		}
		cancel()
		<-done
	})
}

func TestProbeBatchRotatesPastDeadlineLimitedPrefix(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		targets := make([]config.TargetConfig, 96)
		for i := range targets {
			targets[i].ComponentID = strconv.Itoa(i)
		}
		var start int
		var timedOut atomic.Int32
		batch := func(fast func(int) bool) []proto.Sample {
			t.Helper()
			now := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
			defer cancel()
			got := probeBatch(ctx, targets, now, &start, func(ctx context.Context, target config.TargetConfig, _ time.Time) proto.Sample {
				i, _ := strconv.Atoi(target.ComponentID)
				if !fast(i) {
					<-ctx.Done()
					timedOut.Add(1)
				}
				return proto.Sample{ComponentID: target.ComponentID}
			})
			if ctx.Err() != context.DeadlineExceeded {
				t.Fatalf("probe context error = %v; want deadline exceeded", ctx.Err())
			}
			return got
		}
		first := batch(func(i int) bool { return i < 32 })
		if len(first) != 32 || timedOut.Load() != 32 || start != 32 {
			t.Fatalf("first batch completed %d, canceled %d, next start %d; want 32, 32, 32", len(first), timedOut.Load(), start)
		}
		timedOut.Store(0)
		second := batch(func(i int) bool { return i >= 32 })
		if len(second) != 64 || second[0].ComponentID != "32" || second[63].ComponentID != "95" || timedOut.Load() != 32 || start != 0 {
			t.Fatalf("second batch missed the tail: completed %d, canceled %d, next start %d", len(second), timedOut.Load(), start)
		}
		third := batch(func(int) bool { return false })
		if len(third) != 0 || start != 1 {
			t.Fatalf("fully timed-out batch completed %d; next start=%d, want 1", len(third), start)
		}
	})
}
