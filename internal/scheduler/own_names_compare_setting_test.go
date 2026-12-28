// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// collection.own_package_names_compare (0.30.5, measure only): the scheduler
// says its EFFECTIVE value once at start, and builds each job's analysis
// from the same collection config, so the value logged is the value used.
// What the line holds for each value of the key, loaded as serve loads it,
// is tested where the line is written
// (internal/collector, TestTheOwnNamesKeyReachesTheCollectorTheRequestAndTheStartLine);
// this holds the scheduler's two calls to it.

// ownNamesStartCall is the call that writes the start line; ownNamesJobCall
// the construction of a job's analysis phases, which reads the key from the
// same config value.
const (
	ownNamesStartCall = "collector.LogOwnPackageNamesCompare(s.logger, s.cfg.Collection)"
	ownNamesJobCall   = "collector.NewAnalysisPhases(s.store, s.logger, s.cfg.Collection,"
)

// saidOnce reports whether a function's source, comments already taken out,
// makes the call exactly once.
func saidOnce(body, call string) bool {
	return strings.Count(srctest.NormalizeWS(body), srctest.NormalizeWS(call)) == 1
}

func TestTheSchedulerSaysTheOwnNamesSettingOnceAtStart(t *testing.T) {
	run := srctest.StripGoComments(srctest.PackageFunc(t, "internal/scheduler", "func (s *Scheduler) Run("))
	if !saidOnce(run, ownNamesStartCall) {
		t.Errorf("Run does not make the call %s exactly once: the effective value of collection.own_package_names_compare is said once, at start", ownNamesStartCall)
	}
	// The value the jobs use is read from the same config value, in the one
	// place the scheduler builds a job's analysis.
	source := srctest.StripGoComments(srctest.PackageSource(t, "internal/scheduler", 10))
	if !saidOnce(source, ownNamesJobCall) || strings.Count(srctest.NormalizeWS(source), srctest.NormalizeWS(ownNamesStartCall)) != 1 {
		t.Errorf("the scheduler builds its analysis phases from s.cfg.Collection in one place and says the setting in one: the two calls moved")
	}

	// The check itself, on planted sources: a call in a comment is none (the
	// comments are taken out first), a second call is one too many, and a
	// call with another config is another call.
	for name, c := range map[string]struct {
		src  string
		want bool
	}{
		"the call":                    {"func f() {\n\t" + ownNamesStartCall + "\n}", true},
		"the call, spaced otherwise":  {"func f() {\n\tcollector.LogOwnPackageNamesCompare(s.logger,\n\t\ts.cfg.Collection)\n}", true},
		"only in a comment":           {"func f() {\n\t// " + ownNamesStartCall + "\n}", false},
		"only in a block comment":     {"func f() {\n\t/* " + ownNamesStartCall + " */\n}", false},
		"twice":                       {"func f() {\n\t" + ownNamesStartCall + "\n\t" + ownNamesStartCall + "\n}", false},
		"with another config":         {"func f() {\n\tcollector.LogOwnPackageNamesCompare(s.logger, other)\n}", false},
		"with a default config":       {"func f() {\n\tcollector.LogOwnPackageNamesCompare(s.logger, &config.CollectionConfig{})\n}", false},
		"no call":                     {"func f() {}", false},
		"another function's the same": {"func f() {\n\tcollector.LogOwnPackageNamesCompareSetting(s.logger, s.cfg.Collection)\n}", false},
	} {
		if got := saidOnce(srctest.StripGoComments(c.src), ownNamesStartCall); got != c.want {
			t.Errorf("%s: the check says %v, want %v", name, got, c.want)
		}
	}
}
