// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"math"
	"testing"
	"time"
)

func TestQuadraticBackoff(t *testing.T) {
	const day = 24 * time.Hour
	for _, tc := range []struct {
		name     string
		failures int
		unit     time.Duration
		limit    time.Duration
		want     time.Duration
	}{
		{"no failure, no wait", 0, day, 30 * day, 0},
		{"a negative count is no failure", -3, day, 30 * day, 0},
		{"the first failure waits one unit", 1, day, 30 * day, day},
		{"the second waits four", 2, day, 30 * day, 4 * day},
		{"the fifth waits twenty-five", 5, day, 30 * day, 25 * day},
		// 6 squared is 36 units, past the limit of 30.
		{"the wait stops at the limit", 6, day, 30 * day, 30 * day},
		{"a square that equals the limit is the limit", 5, day, 25 * day, 25 * day},
		{"one unit past the limit is the limit", 1, 31 * day, 30 * day, 30 * day},
		{"a week as the unit", 2, 7 * day, 30 * day, 28 * day},
		{"a week as the unit, at the limit", 3, 7 * day, 30 * day, 30 * day},
		{"no unit, no wait", 4, 0, 30 * day, 0},
		{"a negative unit is no wait", 4, -time.Second, 30 * day, 0},
		{"no limit, no wait", 4, day, 0, 0},
		{"a negative limit is no wait", 4, day, -day, 0},
		// The product does not fit in an int64; the answer is still the limit.
		{"a count whose square overflows", math.MaxInt32, day, 30 * day, 30 * day},
		{"the largest count", math.MaxInt, time.Nanosecond, 30 * day, 30 * day},
		{"the largest limit", 3, time.Hour, math.MaxInt64, 9 * time.Hour},
		// Count times unit is 2^64: in an int64 it wraps to 0.
		{"a product that would wrap to zero", 1 << 32, 1 << 32, 30 * day, 30 * day},
		// Three times this unit is 2^64 + 2: in an int64 it wraps to 2.
		{"a product that would wrap to a small number", 3, 6148914691236517206, 30 * day, 30 * day},
		{"a product that overflows under the largest limit", math.MaxInt32, math.MaxInt64 / 2, math.MaxInt64, math.MaxInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := QuadraticBackoff(tc.failures, tc.unit, tc.limit); got != tc.want {
				t.Errorf("QuadraticBackoff(%d, %v, %v) = %v, want %v", tc.failures, tc.unit, tc.limit, got, tc.want)
			}
		})
	}
}

// The wait never passes its limit and never shrinks as failures grow, for
// every count a counter can hold in practice and past it.
func TestQuadraticBackoffIsBoundedAndNeverShrinks(t *testing.T) {
	for _, unit := range []time.Duration{time.Minute, time.Hour, 24 * time.Hour, 7 * 24 * time.Hour} {
		for _, limit := range []time.Duration{time.Hour, 7 * 24 * time.Hour, 30 * 24 * time.Hour} {
			prev := time.Duration(0)
			for n := 1; n <= 100_000; n++ {
				got := QuadraticBackoff(n, unit, limit)
				if got > limit || got < prev || got <= 0 {
					t.Fatalf("QuadraticBackoff(%d, %v, %v) = %v after %v: want a wait in (0, limit] that never shrinks", n, unit, limit, got, prev)
				}
				prev = got
			}
		}
	}
}

// The two waits that were written out in Go before this function existed
// (the enrichment lookups' rest and the supply-chain refresh's retry rest)
// are this function with the advisory drain's unit and cap. The old
// arithmetic is repeated here once, as the reference, over every count whose
// product fits in an int64 (1,600 squared hours is the last that does).
func TestQuadraticBackoffEqualsTheWaitsWrittenOutBefore(t *testing.T) {
	lookupRest := func(failures int) time.Duration {
		wait := time.Duration(failures*failures) * AdvisoryFetchBackoffUnit
		if wait > AdvisoryFetchBackoffCap || wait <= 0 {
			wait = AdvisoryFetchBackoffCap
		}
		return wait
	}
	refreshRest := func(failures int, scheduledEvery time.Duration) time.Duration {
		if failures < 1 {
			failures = 1
		}
		rest := time.Duration(failures*failures) * AdvisoryFetchBackoffUnit
		limit := AdvisoryFetchBackoffCap
		if scheduledEvery > 0 && scheduledEvery < limit {
			limit = scheduledEvery
		}
		if rest > limit {
			rest = limit
		}
		return rest
	}
	for n := 1; n <= 1600; n++ {
		if got, want := QuadraticBackoff(n, AdvisoryFetchBackoffUnit, AdvisoryFetchBackoffCap), lookupRest(n); got != want {
			t.Fatalf("%d failures: QuadraticBackoff = %v, the lookups' rest was %v", n, got, want)
		}
		for _, every := range []time.Duration{0, 6 * time.Hour, 24 * time.Hour, 30 * 24 * time.Hour} {
			limit := AdvisoryFetchBackoffCap
			if every > 0 && every < limit {
				limit = every
			}
			if got, want := QuadraticBackoff(n, AdvisoryFetchBackoffUnit, limit), refreshRest(n, every); got != want {
				t.Fatalf("%d failures, a refresh every %v: QuadraticBackoff = %v, the refresh's rest was %v", n, every, got, want)
			}
		}
	}
}
