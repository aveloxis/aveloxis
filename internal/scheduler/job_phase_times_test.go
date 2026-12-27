// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestJobSlotsTimeEachPhase (0.30.4, worklist §20 item 3, observation only):
// the 2026-12-20 production log sampled 15% of slot time in "prelim" with no
// duration logged anywhere. The slot registry now keeps the time each phase
// took, re-entries added together, with the current phase counted up to the
// moment of asking.
func TestJobSlotsTimeEachPhase(t *testing.T) {
	t0 := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	clock := t0
	js := jobSlots{now: func() time.Time { return clock }}
	js.beginAt(9, t0)
	clock = clock.Add(2 * time.Second)
	js.setPhase(9, "api collection")
	clock = clock.Add(5 * time.Second)
	js.setPhase(9, "facade/analysis")
	clock = clock.Add(1500 * time.Millisecond)
	js.setPhase(9, "commit resolution")
	clock = clock.Add(3 * time.Second)
	js.setPhase(9, "facade/analysis") // a re-entry adds to the earlier time
	clock = clock.Add(500 * time.Millisecond)
	js.setPhase(9, "sbom") // and leaving it again adds once more, never overwrites
	clock = clock.Add(time.Second)

	got := js.phaseTimes(9)
	want := []phaseTime{
		{"prelim", 2 * time.Second},
		{"api collection", 5 * time.Second},
		{"facade/analysis", 2 * time.Second},
		{"commit resolution", 3 * time.Second},
		{"sbom", time.Second},
	}
	if len(got) != len(want) {
		t.Fatalf("phaseTimes = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("phaseTimes[%d] = %v, want %v", i, got[i], want[i])
		}
	}
	if js.phaseTimes(10) != nil {
		t.Error("an unregistered job has no phase times")
	}
}

// TestJobCompleteLineCarriesPhaseTimes: the job-complete line carries each
// phase's time under a "phase" group, in the order the job entered them,
// with keys free of spaces and slashes so a log reader can select one.
func TestJobCompleteLineCarriesPhaseTimes(t *testing.T) {
	var logs strings.Builder
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	repo := &model.Repo{Owner: "o", Name: "r"}
	phases := []phaseTime{{"prelim", 1234 * time.Millisecond}, {"api collection", 3 * time.Second}, {"facade/analysis", 90 * time.Second}}
	logger.Info("job complete", jobCompleteAttrs(7, repo, jobOutcome{success: true}, 95*time.Second, phases)...)
	line := logs.String()
	for _, want := range []string{"phase.prelim=1.234s", "phase.api_collection=3s", "phase.facade_analysis=1m30s"} {
		if !strings.Contains(line, want) {
			t.Errorf("the job-complete line must carry %q:\n%s", want, line)
		}
	}
	if strings.Index(line, "phase.prelim") > strings.Index(line, "phase.facade_analysis") {
		t.Errorf("phases must keep the order the job entered them:\n%s", line)
	}

	logs.Reset()
	logger.Info("job complete", jobCompleteAttrs(7, repo, jobOutcome{success: true}, time.Second, nil)...)
	if strings.Contains(logs.String(), "phase.") {
		t.Errorf("no phase times, no phase group:\n%s", logs.String())
	}

	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/scheduler", "func (s *Scheduler) runJob("))
	if !strings.Contains(body,
		`s.logger.Info("job complete", jobCompleteAttrs(job.RepoID, repo, outcome, duration, phases)...)`) {
		t.Error("runJob must pass the job's phase times to the job-complete line")
	}
	// The phase times end where duration ends (review round 1, A2): read
	// right after duration, before the completion stamp, whose statements
	// would otherwise be counted in the last phase.
	took, dur, stamp := strings.Index(body, "phases := s.slots.phaseTimes(job.RepoID)"), strings.Index(body, "duration := time.Since(start)"), strings.Index(body, "s.completeJobWithShutdownRetry(")
	if took < 0 || dur < 0 || stamp < 0 || !(dur < took && took < stamp) {
		t.Errorf("runJob must take phases := s.slots.phaseTimes(job.RepoID) after duration and before the completion stamp (positions %d, %d, %d)", dur, took, stamp)
	}
}
