// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

// no_clone_skip_test.go — v0.29.56 wiring pin: when the facade could not
// fetch the repository at all, analysis and scorecard are skipped. Both
// read the clone that does not exist; scorecard's remote mode spent a run
// per repo to be told the repository is unreachable (8 repos in two hours
// of the 2026-09-17 log).

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

func TestNoCloneSkipsAnalysisAndScorecard(t *testing.T) {
	// Comments are taken out first (0.29.223, Copilot on PR #263): the call
	// commented out still stood in the text, and every index below was found.
	body := srctest.StripGoComments(srctest.FuncBody(t, srctest.Read(t, "internal/scheduler/scheduler.go"),
		"func (s *Scheduler) runFacadeAndAnalysis("))
	guard := strings.Index(body, "collector.HasBareClone(")
	// The analysis call is the analysis phases' (collector.AnalysisPhases,
	// the one owner `collect --analysis` shares): the needle moved with it.
	analyze := strings.Index(body, "s.analysisPhases().Analyze(ctx, repoID)")
	scorecard := strings.Index(body, "s.runScorecardPhase(")
	if guard < 0 || analyze < 0 || scorecard < 0 {
		t.Fatal("cannot find the clone guard, the analysis call or the scorecard phase")
	}
	if !(guard < analyze && guard < scorecard) {
		t.Error("the missing-clone guard must come before analysis and the scorecard phase")
	}
	// Item 83: the function's results are named and its returns bare (every
	// return carries the facade's error), so the guard's return is `return`.
	after := body[guard:analyze]
	if !strings.Contains(after, "\n\t\treturn\n") {
		t.Error("the guard must return before analysis when there is no clone")
	}
	// 0.29.160: the guard records, through the analysis's one attempt
	// writer, that the dependency inventory was not refreshed, BEFORE it
	// returns (the analysis that would have recorded it is never entered).
	record := strings.Index(after, "collector.RecordAnalysisSkippedForNoClone(ctx, s.store, s.logger, repoID)")
	ret := strings.LastIndex(after, "\n\t\treturn\n")
	if record < 0 || record > ret {
		t.Error("the guard must call collector.RecordAnalysisSkippedForNoClone before it returns")
	}
}
