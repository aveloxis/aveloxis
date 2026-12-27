// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"fmt"
	"testing"
	"time"
)

// collection.matview_rebuild_day names one day of the week: one rebuild a
// week, on that day. The hourly check asked only whether the last attempt
// had ended more than twenty hours ago, so an attempt that ended before
// 04:00 on the rebuild day was followed by a second one late the same day.
// A rebuild is hours of work at fleet scale, and collection claims wait
// while it runs.
//
// The rule: at most one attempt on a rebuild day, whatever hour it ended.
// An attempt belongs to the day it ended on, read in the clock the check
// reads the weekday in: the location of the time it is asked about, which
// is the process's local time in the run loop.

// rebuildZone is a zone six hours behind UTC, so that a late local hour of
// one day is an early UTC hour of the next: a day boundary read in UTC
// gives other answers than one read in the zone.
var rebuildZone = time.FixedZone("six hours behind UTC", -6*60*60)

// rebuildSaturday is the given clock time on Saturday 19 December 2026 in
// rebuildZone, the rebuild day of these tests. A day offset moves it to
// the days around it.
func rebuildSaturday(dayOffset, hour, minute, second int) time.Time {
	return time.Date(2026, time.December, 19+dayOffset, hour, minute, second, 0, rebuildZone)
}

// owedAfter is the hourly check at now on a scheduler that rebuilds on
// Saturdays and whose last attempt ended at last.
func owedAfter(last, now time.Time) bool {
	s, _ := historySweep()
	s.cfg.Collection.MatviewRebuildDay = "saturday"
	s.matviewLastRebuild.Store(last.UnixNano())
	return s.matviewRebuildOwed(now)
}

func TestNoSecondRebuildIsOwedOnTheDayOneEnded(t *testing.T) {
	if d := rebuildSaturday(0, 12, 0, 0).Weekday(); d != time.Saturday {
		t.Fatalf("the rebuild day of this test is a %v, not a Saturday", d)
	}
	// Every hour an attempt can end at on the rebuild day, against every
	// later hourly check of that day.
	for ended := 0; ended < 24; ended++ {
		last := rebuildSaturday(0, ended, 5, 0)
		for checked := ended; checked < 24; checked++ {
			now := rebuildSaturday(0, checked, 35, 0)
			if owedAfter(last, now) {
				t.Errorf("an attempt ended at %s and a rebuild is owed again at %s, %v later on the same rebuild day",
					last.Format("Mon 15:04"), now.Format("Mon 15:04"), now.Sub(last))
			}
		}
	}
}

func TestTheRebuildDayBoundaryOfTheHourlyCheck(t *testing.T) {
	for name, tc := range map[string]struct {
		last, now time.Time
		want      bool
	}{
		// The day an attempt ended on is closed, from its first second to
		// its last.
		"ended in the first second of the rebuild day, checked in its last": {rebuildSaturday(0, 0, 0, 0), rebuildSaturday(0, 23, 59, 59), false},
		"ended half an hour into the rebuild day, checked 23 hours later":   {rebuildSaturday(0, 0, 30, 0), rebuildSaturday(0, 23, 30, 0), false},
		"ended at 03:59 on the rebuild day, checked at 23:59":               {rebuildSaturday(0, 3, 59, 0), rebuildSaturday(0, 23, 59, 0), false},
		// A rebuild that started on the day before and ended on the rebuild
		// day is the rebuild day's attempt.
		"started on Friday, ended on Saturday at 03:00, checked at 23:30": {rebuildSaturday(0, 3, 0, 0), rebuildSaturday(0, 23, 30, 0), false},
		"started on Friday, ended on Saturday at 03:00, a week later":     {rebuildSaturday(0, 3, 0, 0), rebuildSaturday(7, 0, 30, 0), true},
		// An attempt that ended on the day before leaves the rebuild day
		// open, once the spacing has passed.
		"ended in the last second of Friday, checked 20 hours and a second later":  {rebuildSaturday(-1, 23, 59, 59), rebuildSaturday(0, 20, 0, 0), true},
		"ended in the last second of Friday, checked 20 hours later to the second": {rebuildSaturday(-1, 23, 59, 59), rebuildSaturday(0, 19, 59, 59), false},
		"ended on Friday at 23:30, checked on Saturday at 20:00":                   {rebuildSaturday(-1, 23, 30, 0), rebuildSaturday(0, 20, 0, 0), true},
		"ended on Friday at 23:30, checked on Saturday at 00:30":                   {rebuildSaturday(-1, 23, 30, 0), rebuildSaturday(0, 0, 30, 0), false},
		"ended on Friday at 02:00, checked in the first second of Saturday":        {rebuildSaturday(-1, 2, 0, 0), rebuildSaturday(0, 0, 0, 0), true},
		// A rebuild that started on the rebuild day and ended after
		// midnight: nothing is owed on the days after it, and the next
		// rebuild day is open from its first hour.
		"started on Saturday, ended on Sunday at 02:00, checked on Sunday at 23:00": {rebuildSaturday(1, 2, 0, 0), rebuildSaturday(1, 23, 0, 0), false},
		"started on Saturday, ended on Sunday at 02:00, checked on Friday":          {rebuildSaturday(1, 2, 0, 0), rebuildSaturday(6, 12, 0, 0), false},
		"started on Saturday, ended on Sunday at 02:00, the next Saturday at 00:00": {rebuildSaturday(1, 2, 0, 0), rebuildSaturday(7, 0, 0, 0), true},
		// The day is the whole date. An attempt on the same day of another
		// month, or of another year, is not today's.
		"ended on 19 September, checked on Saturday 19 December":       {time.Date(2026, time.September, 19, 12, 0, 0, 0, rebuildZone), rebuildSaturday(0, 12, 0, 0), true},
		"ended on 19 December a year before, checked on Saturday 19th": {time.Date(2025, time.December, 19, 12, 0, 0, 0, rebuildZone), rebuildSaturday(0, 12, 0, 0), true},
		// The week between two rebuild days.
		"ended in the last second of the rebuild day, the next one's first second": {rebuildSaturday(0, 23, 59, 59), rebuildSaturday(7, 0, 0, 0), true},
		"ended on the rebuild day, checked on the Sunday after":                    {rebuildSaturday(0, 9, 0, 0), rebuildSaturday(1, 9, 0, 0), false},
	} {
		if got := owedAfter(tc.last, tc.now); got != tc.want {
			t.Errorf("%s: the last attempt ended %s, the check at %s (%v later) says owed = %v, want %v",
				name, tc.last.Format("Mon 2 Jan 15:04:05"), tc.now.Format("Mon 2 Jan 15:04:05"), tc.now.Sub(tc.last), got, tc.want)
		}
	}
}

// The day is the one of the clock the check is asked in. The same two
// moments are one Saturday in a zone six hours behind UTC, and a Saturday
// and a Sunday in UTC.
func TestTheRebuildDayIsReadInTheClockOfTheCheck(t *testing.T) {
	last, now := rebuildSaturday(0, 1, 0, 0), rebuildSaturday(0, 23, 0, 0)
	if last.UTC().Weekday() != time.Saturday || now.UTC().Weekday() != time.Sunday {
		t.Fatalf("in UTC the two moments are a %v and a %v, want a Saturday and a Sunday", last.UTC().Weekday(), now.UTC().Weekday())
	}
	if owedAfter(last, now) {
		t.Errorf("an attempt ended at 01:00 on the rebuild day and a rebuild is owed again at 23:00 the same day: the day of the attempt was not read in the zone of the check")
	}
	// The attempt's time is stored as an instant, so the zone it was
	// written in does not matter.
	if owedAfter(last.UTC(), now) {
		t.Errorf("the same attempt, its end given in UTC, is read as another day's")
	}
	// Asked in UTC, the check is on a Sunday: nothing is owed on a
	// scheduler that rebuilds on Saturdays.
	if owedAfter(rebuildSaturday(-7, 1, 0, 0), now.UTC()) {
		t.Errorf("a rebuild is owed at a moment that is a Sunday in the clock it was asked in")
	}
	// A zone ahead of UTC, where an early local hour of the rebuild day is
	// still the day before in UTC: the attempt is the rebuild day's.
	ahead := time.FixedZone("six hours ahead of UTC", 6*60*60)
	early := time.Date(2026, time.December, 19, 0, 30, 0, 0, ahead)
	late := time.Date(2026, time.December, 19, 23, 30, 0, 0, ahead)
	if early.UTC().Weekday() != time.Friday || late.UTC().Weekday() != time.Saturday {
		t.Fatalf("in UTC the two moments are a %v and a %v, want a Friday and a Saturday", early.UTC().Weekday(), late.UTC().Weekday())
	}
	if owedAfter(early, late) {
		t.Errorf("in a zone ahead of UTC, an attempt ended at 00:30 on the rebuild day and a rebuild is owed again at 23:30 the same day")
	}
	// The run loop asks with time.Now(), which is local time.
	if loc := time.Now().Location(); loc != time.Local {
		t.Errorf("time.Now() is in %v, want the process's local zone: the run loop's check reads its day there", loc)
	}
}

// The hourly check over two weeks, as the run loop asks it: a rebuild is
// queued when one is owed and none is pending, and it ends some time
// later. Whatever a rebuild takes, each rebuild day has one attempt.
func TestTheHourlyCheckQueuesOneRebuildARebuildDay(t *testing.T) {
	for _, took := range []time.Duration{0, 5 * time.Minute, 2 * time.Hour, 11 * time.Hour, 26 * time.Hour, 80 * time.Hour} {
		t.Run(fmt.Sprintf("a rebuild of %v", took), func(t *testing.T) {
			s, _ := historySweep()
			s.cfg.Collection.MatviewRebuildDay = "saturday"
			var queued []time.Time
			var runningUntil time.Time
			// From the Monday before the first rebuild day, every hour at
			// seventeen minutes past, for three weeks.
			for at := rebuildSaturday(-5, 0, 17, 0); at.Before(rebuildSaturday(16, 0, 0, 0)); at = at.Add(time.Hour) {
				if !runningUntil.IsZero() && !at.Before(runningUntil) {
					// The rebuild ended: its time is recorded and the
					// pending flag cleared.
					s.matviewLastRebuild.Store(runningUntil.UnixNano())
					runningUntil = time.Time{}
				}
				if !s.matviewRebuildOwed(at) || !runningUntil.IsZero() {
					continue // not owed, or one is pending
				}
				queued = append(queued, at)
				runningUntil = at.Add(took)
				if took == 0 {
					s.matviewLastRebuild.Store(at.UnixNano())
					runningUntil = time.Time{}
				}
			}
			want := []time.Time{rebuildSaturday(0, 0, 17, 0), rebuildSaturday(7, 0, 17, 0), rebuildSaturday(14, 0, 17, 0)}
			if len(queued) != len(want) {
				t.Fatalf("%d rebuilds were queued in three weeks, want one on each of the three Saturdays: %v", len(queued), formatTimes(queued))
			}
			for i := range want {
				if !queued[i].Equal(want[i]) {
					t.Errorf("rebuild %d was queued at %s, want %s", i+1, queued[i].Format("Mon 2 Jan 15:04"), want[i].Format("Mon 2 Jan 15:04"))
				}
			}
		})
	}
}

func formatTimes(ts []time.Time) []string {
	out := make([]string, len(ts))
	for i, at := range ts {
		out[i] = at.Format("Mon 2 Jan 15:04")
	}
	return out
}

// What the rule leaves as it was: the day, the default, the disabled
// schedule and a process that has attempted nothing.
func TestTheHourlyCheckOutsideTheDayRule(t *testing.T) {
	noon := rebuildSaturday(0, 12, 0, 0)
	for name, tc := range map[string]struct {
		day  string
		last time.Time
		now  time.Time
		want bool
	}{
		"nothing attempted, the rebuild day":                  {"saturday", time.Time{}, noon, true},
		"nothing attempted, the first second of the day":      {"saturday", time.Time{}, rebuildSaturday(0, 0, 0, 0), true},
		"nothing attempted, the last second of the day":       {"saturday", time.Time{}, rebuildSaturday(0, 23, 59, 59), true},
		"nothing attempted, the day before":                   {"saturday", time.Time{}, rebuildSaturday(-1, 23, 59, 59), false},
		"nothing attempted, the day after":                    {"saturday", time.Time{}, rebuildSaturday(1, 0, 0, 0), false},
		"nothing attempted, no day set":                       {"", time.Time{}, noon, true},
		"nothing attempted, another rebuild day":              {"sunday", time.Time{}, noon, false},
		"nothing attempted, another rebuild day, on that day": {"sunday", time.Time{}, rebuildSaturday(1, 12, 0, 0), true},
		"rebuilds disabled":                                   {"disabled", time.Time{}, noon, false},
		"rebuilds disabled, an attempt a week ago":            {"off", rebuildSaturday(-7, 12, 0, 0), noon, false},
		"last week's attempt":                                 {"saturday", rebuildSaturday(-7, 12, 0, 0), noon, true},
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
}

// The line of a rebuild that panicked names the first moment the hourly
// check owes a rebuild again. That moment is found by asking the rule the
// check uses, and this test holds the two together: for attempts that end
// at every few hours of nine days, in zones behind and ahead of UTC and in
// zones whose clocks change, the check is walked minute by minute from the
// end of the attempt. No rebuild is owed before the moment named, one is
// owed at it, and the walk finds its first owed minute there.
func TestTheNextOwedMomentIsWhereTheHourlyCheckFirstOwesARebuild(t *testing.T) {
	zones := map[string]*time.Location{
		"six hours behind UTC": rebuildZone,
		"UTC":                  time.UTC,
		"six hours ahead":      time.FixedZone("six hours ahead of UTC", 6*60*60),
	}
	// Zones whose clocks change in the days walked below: New York falls
	// back on Sunday 1 November 2026; Havana's clocks spring forward at
	// midnight on Sunday 8 March 2026, a day with no 00:00.
	for _, name := range []string{"America/New_York", "America/Havana"} {
		loc, err := time.LoadLocation(name)
		if err != nil {
			t.Fatalf("the time zone %s could not be loaded: %v", name, err)
		}
		zones[name] = loc
	}
	starts := map[string][3]int{
		"six hours behind UTC": {2026, 12, 15},
		"UTC":                  {2026, 12, 15},
		"six hours ahead":      {2026, 12, 15},
		"America/New_York":     {2026, 10, 27},
		"America/Havana":       {2026, 3, 3},
	}
	for zone, loc := range zones {
		for _, day := range []string{"saturday", "sunday", "wednesday"} {
			s, _ := historySweep()
			s.cfg.Collection.MatviewRebuildDay = day
			from := time.Date(starts[zone][0], time.Month(starts[zone][1]), starts[zone][2], 0, 30, 0, 0, loc)
			for ended := from; ended.Before(from.AddDate(0, 0, 9)); ended = ended.Add(5*time.Hour + 17*time.Minute) {
				notBefore, ok := s.matviewNotOwedBefore(ended)
				if !ok {
					t.Fatalf("%s, rebuilds on %s: no next moment after an attempt that ended at %v", zone, day, ended)
				}
				// The walk: the first minute after the attempt at which
				// the check owes a rebuild.
				var first time.Time
				for at, i := ended.Truncate(time.Minute), 0; i < 10*24*60; i++ {
					at = at.Add(time.Minute)
					if s.matviewOwedAt(ended, at) {
						first = at
						break
					}
				}
				switch {
				case first.IsZero():
					t.Errorf("%s, rebuilds on %s, an attempt that ended at %v: the check owes no rebuild in ten days", zone, day, ended)
				case notBefore.After(first) || first.Sub(notBefore) >= time.Minute:
					t.Errorf("%s, rebuilds on %s, an attempt that ended at %v: the next owed moment is given as %v, and the check first owes a rebuild in the minute that ends at %v", zone, day, ended, notBefore, first)
				case !s.matviewOwedAt(ended, notBefore):
					t.Errorf("%s, rebuilds on %s, an attempt that ended at %v: no rebuild is owed at the moment given, %v", zone, day, ended, notBefore)
				case s.matviewOwedAt(ended, notBefore.Add(-time.Nanosecond)):
					t.Errorf("%s, rebuilds on %s, an attempt that ended at %v: a rebuild is owed before the moment given, %v", zone, day, ended, notBefore)
				}
			}
		}
	}

	// With rebuilds disabled none is ever owed, and no moment is given.
	s, _ := historySweep()
	s.cfg.Collection.MatviewRebuildDay = "disabled"
	if at, ok := s.matviewNotOwedBefore(rebuildSaturday(0, 12, 0, 0)); ok {
		t.Errorf("with rebuilds disabled a next owed moment is given: %v", at)
	}
	// An attempt on the rebuild day: the next one is owed from the first
	// moment of the rebuild day a week later.
	s.cfg.Collection.MatviewRebuildDay = "saturday"
	if at, want := mustNotBefore(t, s, rebuildSaturday(0, 1, 0, 0)), rebuildSaturday(7, 0, 0, 0); !at.Equal(want) {
		t.Errorf("after an attempt that ended on the rebuild day at 01:00 the next owed moment is %v, want %v, the start of the rebuild day a week later", at, want)
	}
	// An attempt late on the day before: the spacing decides.
	if at, want := mustNotBefore(t, s, rebuildSaturday(-1, 23, 30, 0)), rebuildSaturday(0, 19, 30, 0).Add(time.Nanosecond); !at.Equal(want) {
		t.Errorf("after an attempt that ended on Friday at 23:30 the next owed moment is %v, want %v, the end of the spacing", at, want)
	}
	// An attempt early on the day before: the start of the rebuild day.
	if at, want := mustNotBefore(t, s, rebuildSaturday(-1, 2, 0, 0)), rebuildSaturday(0, 0, 0, 0); !at.Equal(want) {
		t.Errorf("after an attempt that ended on Friday at 02:00 the next owed moment is %v, want %v, the start of the rebuild day", at, want)
	}
}

func mustNotBefore(t *testing.T, s *Scheduler, ended time.Time) time.Time {
	t.Helper()
	at, ok := s.matviewNotOwedBefore(ended)
	if !ok {
		t.Fatalf("no next owed moment after an attempt that ended at %v", ended)
	}
	return at
}

// The first moment of the next day, where the clocks skip midnight: on
// Sunday 8 March 2026 Havana has no 00:00, and the day starts at 01:00.
func TestTheStartOfADayWhoseMidnightTheClocksSkip(t *testing.T) {
	havana, err := time.LoadLocation("America/Havana")
	if err != nil {
		t.Fatalf("the time zone America/Havana could not be loaded: %v", err)
	}
	got := startOfNextDay(time.Date(2026, time.March, 7, 15, 0, 0, 0, havana))
	if y, m, d := got.Date(); y != 2026 || m != time.March || d != 8 || got.Hour() != 1 || got.Minute() != 0 {
		t.Errorf("the day after Saturday 7 March 2026 starts, in Havana, at %v, want 01:00 on Sunday 8 March", got)
	}
	if before := got.Add(-time.Nanosecond); before.Day() != 7 {
		t.Errorf("the moment before the start given is %v, want one on Saturday 7 March", before)
	}
	// An ordinary day starts at 00:00.
	if got := startOfNextDay(time.Date(2026, time.March, 9, 15, 0, 0, 0, havana)); got.Hour() != 0 || got.Day() != 10 {
		t.Errorf("the day after Monday 9 March 2026 starts at %v, want 00:00 on the 10th", got)
	}
}
