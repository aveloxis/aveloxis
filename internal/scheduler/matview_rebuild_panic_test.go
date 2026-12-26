// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"strings"
	"testing"
	"time"
)

// The weekly rebuild is queued by an hourly check: it is owed on the
// rebuild day when the last attempt ended more than twenty hours ago. An
// attempt that panicked did not record its time, and it cleared the pending
// flag, so the check queued the rebuild again at every hour of the rebuild
// day. A rebuild is hours of work at fleet scale. A panicked attempt now
// counts as the day's attempt, as one that failed always has.

// startRebuildThatPanics starts the weekly rebuild on a scheduler with no
// store, so that the rebuild panics at its first read of the database, and
// waits for it to end.
func startRebuildThatPanics(t *testing.T, s *Scheduler) {
	t.Helper()
	if MatviewRebuildActive.Load() {
		t.Fatal("MatviewRebuildActive is set before the test: another test left it")
	}
	t.Cleanup(func() { MatviewRebuildActive.Store(false) })
	s.cfg.Workers = 3
	s.matviewPending.Store(true)
	s.maybeStartMatviewRebuild(context.Background(), make(chan struct{}, 3))
	deadline := time.Now().Add(10 * time.Second)
	for s.matviewPending.Load() || MatviewRebuildActive.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("the rebuild did not end in 10s (matviewPending %v, MatviewRebuildActive %v): it was never started, or it no longer panics without a store", s.matviewPending.Load(), MatviewRebuildActive.Load())
		}
		time.Sleep(time.Millisecond)
	}
}

func TestAMatviewRebuildThatPanicsIsNotQueuedAgainThatDay(t *testing.T) {
	s, log := historySweep()
	before := time.Now()
	startRebuildThatPanics(t, s)
	after := time.Now()

	recs := log.records(t)
	if panics := recoverLines(recs); len(panics) != 1 || panics[0]["name"] != "matview-rebuild" {
		t.Fatalf("the recover lines are %v, want the one of the rebuild: the rebuild did not panic", panics)
	}
	ended := s.lastMatviewRebuild()
	if ended.Before(before.Add(-time.Second)) || ended.After(after.Add(time.Second)) {
		t.Fatalf("the rebuild that panicked recorded %v as the end of its attempt, want a time between %v and %v", ended, before, after)
	}

	// The panic is said, with the first moment the hourly check owes a
	// rebuild again. The scheduler rebuilds on the default day, a Saturday.
	var said []map[string]any
	for _, r := range recs {
		if msg, _ := r["msg"].(string); strings.HasPrefix(msg, "weekly matview rebuild panicked") {
			said = append(said, r)
		}
	}
	if len(said) != 1 || said[0]["level"] != "ERROR" {
		t.Fatalf("the ERROR lines of the rebuild that panicked are %v, want one", said)
	}
	text, _ := said[0]["retry_not_before"].(string)
	notBefore, err := time.Parse(time.RFC3339, text)
	if err != nil {
		t.Fatalf("the ERROR gives retry_not_before %q, which is not a time: %v", text, err)
	}
	// The line is right when the check agrees with it: no rebuild is owed
	// at any minute before it, and one is owed from it on. The check is
	// walked minute by minute from the end of the attempt.
	first := firstOwedMinute(t, s, ended)
	if notBefore.After(first) || first.Sub(notBefore) > time.Minute {
		t.Errorf("the ERROR gives retry_not_before %s, and the check first owes a rebuild in the minute that ends at %s: the line does not say what the check does",
			text, first.Format(time.RFC3339))
	}
	if s.matviewRebuildOwed(notBefore.Add(-time.Second)) {
		t.Errorf("a rebuild is owed a second before retry_not_before (%s)", text)
	}
	if !s.matviewRebuildOwed(notBefore.Add(time.Second)) {
		t.Errorf("no rebuild is owed a second after retry_not_before (%s)", text)
	}
	if day := notBefore.In(ended.Location()).Weekday(); day != time.Saturday {
		t.Errorf("retry_not_before (%s) is on a %v, want the rebuild day", text, day)
	}

	// The hourly check on the rebuild day, whichever day the attempt was
	// made on: at the moment the attempt ended, and for the twenty hours
	// after it, no rebuild is owed.
	s.cfg.Collection.MatviewRebuildDay = ended.Weekday().String()
	if s.matviewRebuildOwed(ended) {
		t.Errorf("a rebuild is owed again at the moment the attempt that panicked ended: the hourly check would queue it every hour of the rebuild day")
	}
	// On the next rebuild day it is owed.
	if next := ended.AddDate(0, 0, 7); !s.matviewRebuildOwed(next) {
		t.Errorf("no rebuild is owed a week after the attempt that panicked (%v): the panic must not put the rebuild off for good", next)
	}

}

// firstOwedMinute walks the hourly check minute by minute from the end of
// an attempt, for ten days, and returns the first minute at which it owes
// a rebuild. The scheduler's last attempt is set to the one given.
func firstOwedMinute(t *testing.T, s *Scheduler, ended time.Time) time.Time {
	t.Helper()
	s.matviewLastRebuild.Store(ended.UnixNano())
	at := ended.Truncate(time.Minute)
	for range 10 * 24 * 60 {
		at = at.Add(time.Minute)
		if s.matviewRebuildOwed(at) {
			return at
		}
	}
	t.Fatalf("the check owes no rebuild in the ten days after an attempt that ended at %v", ended)
	return time.Time{}
}

// The hourly check itself: owed on the rebuild day only, and only when the
// last attempt ended more than the spacing ago.
func TestTheHourlyCheckOwesOneRebuildARebuildDay(t *testing.T) {
	// A Saturday at noon, local time.
	saturday := time.Date(2026, time.December, 19, 12, 0, 0, 0, time.Local)
	if saturday.Weekday() != time.Saturday {
		t.Fatalf("%v is a %v, not a Saturday", saturday, saturday.Weekday())
	}
	for name, tc := range map[string]struct {
		day  string
		last time.Time
		now  time.Time
		want bool
	}{
		"the rebuild day, nothing attempted by this process":          {"saturday", time.Time{}, saturday, true},
		"the rebuild day, the default when no day is set":             {"", time.Time{}, saturday, true},
		"another day of the week":                                     {"saturday", time.Time{}, saturday.AddDate(0, 0, 1), false},
		"rebuilds disabled":                                           {"disabled", time.Time{}, saturday, false},
		"the rebuild day, an attempt ended an hour ago":               {"saturday", saturday.Add(-time.Hour), saturday, false},
		"the rebuild day, an attempt ended at this very moment":       {"saturday", saturday, saturday, false},
		"the rebuild day, an attempt ended exactly the spacing ago":   {"saturday", saturday.Add(-matviewRebuildSpacing), saturday, false},
		"the rebuild day, an attempt ended just over the spacing ago": {"saturday", saturday.Add(-matviewRebuildSpacing - time.Second), saturday, true},
		"the rebuild day, last week's attempt":                        {"saturday", saturday.AddDate(0, 0, -7), saturday, true},
	} {
		s, _ := historySweep()
		s.cfg.Collection.MatviewRebuildDay = tc.day
		if !tc.last.IsZero() {
			s.matviewLastRebuild.Store(tc.last.UnixNano())
		}
		if got := s.matviewRebuildOwed(tc.now); got != tc.want {
			t.Errorf("%s: owed = %v, want %v", name, got, tc.want)
		}
	}
	if matviewRebuildSpacing != 20*time.Hour {
		t.Errorf("the spacing of the hourly check is %v, want the 20 hours it has always been", matviewRebuildSpacing)
	}
	// The time read back is the time stored, and none when none was.
	s, _ := historySweep()
	if got := s.lastMatviewRebuild(); !got.IsZero() {
		t.Errorf("a scheduler that has rebuilt nothing reports %v as its last rebuild", got)
	}
	s.matviewLastRebuild.Store(saturday.UnixNano())
	if got := s.lastMatviewRebuild(); !got.Equal(saturday) {
		t.Errorf("the last rebuild reads back as %v, want %v", got, saturday)
	}
}
