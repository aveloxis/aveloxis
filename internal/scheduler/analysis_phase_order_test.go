// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"io"
	"log/slog"
	"reflect"
	"regexp"
	"sort"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// analysisPhaseNames are the three analysis-side phases, as the methods of
// collector.AnalysisPhases name them.
var analysisPhaseNames = []string{"Analyze", "SBOMs", "Scan"}

// jobPhaseCallRE matches, in the scheduler, a call of one analysis phase
// (group 2) or of one of runJob's two wrappers that hold one (group 1).
var jobPhaseCallRE = regexp.MustCompile(`s\.(runFacadeAndAnalysis|generateSBOMs)\(|s\.analysisPhases\(\)\.(Analyze|SBOMs|Scan)\(`)

// runAllPhaseCallRE matches a phase call in AnalysisPhases.RunAll.
var runAllPhaseCallRE = regexp.MustCompile(`p\.(Analyze|SBOMs|Scan)\(`)

// jobPhaseOrder is the order in which the scheduler function with signature
// sig reaches the analysis phases, following runJob's wrappers into their
// own bodies.
func jobPhaseOrder(t *testing.T, sig string) []string {
	t.Helper()
	var order []string
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/scheduler", sig))
	for _, m := range jobPhaseCallRE.FindAllStringSubmatch(body, -1) {
		if m[1] != "" {
			order = append(order, jobPhaseOrder(t, "func (s *Scheduler) "+m[1]+"(")...)
			continue
		}
		order = append(order, m[2])
	}
	return order
}

// TestAnalysisPhaseOrderIsTheSameInTheJobAndRunAll — the order of the three
// analysis-side phases exists in two places: the scheduler's job, which has
// its scorecard and commit-resolution phases between analysis and SBOMs and
// so calls the three methods itself, and collector.AnalysisPhases.RunAll,
// which `aveloxis collect --analysis` runs. Both must reach each phase
// exactly once, in the same relative order.
func TestAnalysisPhaseOrderIsTheSameInTheJobAndRunAll(t *testing.T) {
	job := jobPhaseOrder(t, "func (s *Scheduler) runJob(")

	var runAll []string
	for _, m := range runAllPhaseCallRE.FindAllStringSubmatch(
		srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func (p *AnalysisPhases) RunAll(")), -1) {
		runAll = append(runAll, m[1])
	}

	for name, order := range map[string][]string{"the scheduler's runJob path": job, "AnalysisPhases.RunAll": runAll} {
		once := append([]string(nil), order...)
		sort.Strings(once)
		if !reflect.DeepEqual(once, analysisPhaseNames) {
			t.Errorf("%s reaches the analysis phases as %v; want each of %v exactly once", name, order, analysisPhaseNames)
		}
	}
	if !reflect.DeepEqual(job, runAll) {
		t.Errorf("the analysis phases run as %v in the scheduler's job but as %v in AnalysisPhases.RunAll: `collect --analysis` must run them in the job's order", job, runAll)
	}

	// The job's path above is every phase call the scheduler makes: a call
	// from a function runJob does not reach would be an order nothing reads.
	// (An empty read of the package fails the count below too.)
	all := 0
	for _, m := range jobPhaseCallRE.FindAllStringSubmatch(srctest.StripGoComments(srctest.PackageSource(t, "internal/scheduler", 1)), -1) {
		if m[2] != "" {
			all++
		}
	}
	if all != len(analysisPhaseNames) {
		t.Errorf("the scheduler calls the analysis phases' methods at %d sites; runJob's path accounts for %d", all, len(analysisPhaseNames))
	}
}

// The job's phases retain the analysis clone: the scorecard phase reads it
// and removes it. The two older pins look for the word in the file, which a
// comment satisfies (review of 0.29.281); this asks the value the job uses.
func TestTheJobsAnalysisPhasesRetainTheClone(t *testing.T) {
	s := New(nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), Config{})
	if p := s.analysisPhases(); !p.RetainClone {
		t.Error("the scheduler's analysis phases do not retain the clone: scorecard's local run would get no path")
	}
}
