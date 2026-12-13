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
