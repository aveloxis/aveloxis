// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The wiring: the phase asks about the wait before it queues for a slot or
// borrows tokens, with the configured cycle, and it is the scheduler's only
// path to RunScorecard.
func TestScorecardPhaseAsksAboutTheWaitFirst(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/scheduler", "func (s *Scheduler) runScorecardPhase("))
	ask := strings.Index(body, "collector.CheckScorecardBackoff(ctx, s.store, repoID, cycle, s.logger)")
	slot := strings.Index(body, "s.scorecardSem <- struct{}{}")
	borrow := strings.Index(body, "collector.ScorecardTokens(")
	run := strings.Index(body, "collector.RunScorecard(")
	if ask < 0 || slot < 0 || borrow < 0 || run < 0 {
		t.Fatalf("runScorecardPhase must ask CheckScorecardBackoff, take a slot, borrow tokens and run (ask=%d slot=%d borrow=%d run=%d)", ask, slot, borrow, run)
	}
	if !(ask < slot && slot < borrow && borrow < run) {
		t.Errorf("the order must be: the wait (%d), the slot (%d), the loan (%d), the run (%d)", ask, slot, borrow, run)
	}
	if strings.Count(body, "cycle := s.cfg.Collection.RecollectAfterDuration()") != 1 {
		t.Error("the cycle must be collection.days_until_recollect, read through its accessor at the point of use")
	}
	if strings.Count(body, "CollectionCycle: cycle,") != 1 {
		t.Error("RunScorecard must be given the same cycle, so that its WARN names the next attempt")
	}
	pkg := srctest.StripGoComments(srctest.PackageSource(t, "internal/scheduler", 20))
	if n := strings.Count(pkg, "collector.RunScorecard("); n != 1 {
		t.Errorf("the scheduler calls collector.RunScorecard at %d sites, want one (runScorecardPhase): a second path would run scorecard around the wait", n)
	}
	if n := strings.Count(pkg, "collector.CheckScorecardBackoff("); n != 1 {
		t.Errorf("collector.CheckScorecardBackoff has %d callers in the scheduler, want one", n)
	}
}
