// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// data-test and `collect --analysis`. A collecting run passes --analysis so
// the comparison covers the tables the analysis-side phases fill (the
// dependency inventory, libyear, lockfile packages, SBOMs, findings). The two
// sides are two different binaries, and a release from before the flag
// refuses it as unknown, so each binary is ASKED (its own `collect --help`)
// and the flag goes only to one that lists it. What each side did is
// recorded in the work dir and stated in the report: when the sides differ,
// those tables are not compared like for like.

// The states of one side's analysis phases in a collecting run.
const (
	// dtAnalysisRan: the side's binary lists --analysis and collected with it.
	dtAnalysisRan = "ran"
	// dtAnalysisNotRun: the side's binary has no --analysis flag.
	dtAnalysisNotRun = "not-run"
	// dtAnalysisUnknown: the work dir holds no record (a --diff-only report
	// over databases a data-test older than the record kept).
	dtAnalysisUnknown = "unknown"
)

// dataTestAnalysis is each side's state, indexed like dataTestSides.
type dataTestAnalysis [len(dataTestSides)]string

// dataTestAnalysisFile records, in the work dir, each side's state as
// "<side>=<state>" lines, for a later --diff-only report.
const dataTestAnalysisFile = "analysis-sides.txt"

// helpListsFlag reports whether a cobra help text DEFINES the long flag
// name: a line of a flag table whose flag column is "--name" (optionally
// after a "-x," shorthand). A mention inside prose or another flag's
// description is not a definition.
func helpListsFlag(help, name string) bool {
	want := "--" + name
	for _, line := range strings.Split(help, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || !strings.HasPrefix(fields[0], "-") {
			continue
		}
		if fields[0] == want {
			return true
		}
		// "-x, --name": the shorthand column ends in a comma.
		if strings.HasSuffix(fields[0], ",") && len(fields) > 1 && fields[1] == want {
			return true
		}
	}
	return false
}

// collectSupportsAnalysis asks a built aveloxis whether its collect has
// --analysis, by its own `collect --help`. The answer is the binary's: a
// binary that cannot be run or exits non-zero is an error, never "no".
func collectSupportsAnalysis(ctx context.Context, binary string) (bool, error) {
	out, err := exec.CommandContext(ctx, binary, "collect", "--help").Output()
	if err != nil {
		return false, fmt.Errorf("asking %s for its collect flags: %w", binary, err)
	}
	return helpListsFlag(string(out), collectAnalysisFlag), nil
}

// probeDataTestAnalysis asks each side's binary and logs the answers: the
// effective state of the run, before anything is collected.
func probeDataTestAnalysis(ctx context.Context, logger *slog.Logger, binaries [len(dataTestSides)]string) (dataTestAnalysis, error) {
	var a dataTestAnalysis
	for i, side := range dataTestSides {
		ok, err := collectSupportsAnalysis(ctx, binaries[i])
		if err != nil {
			return a, fmt.Errorf("%s side: %w", side.name, err)
		}
		a[i] = dtAnalysisNotRun
		if ok {
			a[i] = dtAnalysisRan
		}
		logger.Info("collect --analysis support", "side", side.name, "binary", binaries[i], "supported", ok)
	}
	if !a.likeForLike() {
		logger.Warn("one side's binary has no collect --analysis: the dependency, SBOM and vulnerability tables will NOT be compared like for like (the report says so)",
			dataTestSides[dataTestReleased].name, a[dataTestReleased], dataTestSides[dataTestNew].name, a[dataTestNew])
	}
	return a, nil
}

// likeForLike reports whether every side ran the analysis phases.
func (a dataTestAnalysis) likeForLike() bool {
	for _, state := range a {
		if state != dtAnalysisRan {
			return false
		}
	}
	return true
}

// recordDataTestAnalysis writes the sides' states to the work dir.
func recordDataTestAnalysis(workDir string, a dataTestAnalysis) error {
	var b strings.Builder
	for i, side := range dataTestSides {
		fmt.Fprintf(&b, "%s=%s\n", side.name, a[i])
	}
	if err := os.WriteFile(filepath.Join(workDir, dataTestAnalysisFile), []byte(b.String()), 0o644); err != nil {
		return fmt.Errorf("record the sides' analysis state: %w", err)
	}
	return nil
}

// readDataTestAnalysis reads the record a collecting run left. No file is
// every side unknown; a file that cannot be read, or that names a state the
// harness never writes, is an error.
func readDataTestAnalysis(workDir string) (dataTestAnalysis, error) {
	a := dataTestAnalysis{}
	for i := range a {
		a[i] = dtAnalysisUnknown
	}
	path := filepath.Join(workDir, dataTestAnalysisFile)
	raw, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return a, nil
	}
	if err != nil {
		return a, fmt.Errorf("read the sides' analysis state: %w", err)
	}
	for _, line := range strings.Fields(string(raw)) {
		name, state, _ := strings.Cut(line, "=")
		if state != dtAnalysisRan && state != dtAnalysisNotRun && state != dtAnalysisUnknown {
			return a, fmt.Errorf("%s: unknown analysis state %q for side %q", path, state, name)
		}
		for i, side := range dataTestSides {
			if side.name == name {
				a[i] = state
			}
		}
	}
	return a, nil
}

// writeAnalysisNote writes the report's statement of which sides ran the
// analysis phases, and the warning when they did not all run them.
func writeAnalysisNote(b *strings.Builder, a dataTestAnalysis) {
	var parts []string
	for i, side := range dataTestSides {
		var what string
		switch a[i] {
		case dtAnalysisRan:
			what = "ran with `--analysis`"
		case dtAnalysisNotRun:
			what = "ran WITHOUT `--analysis` (its binary has no such flag)"
		default:
			what = "not recorded"
		}
		parts = append(parts, side.name+": "+what)
	}
	fmt.Fprintf(b, "- **Analysis phases** (dependency analysis, SBOMs, vulnerability scan): %s\n", strings.Join(parts, "; "))
	if a.likeForLike() {
		return
	}
	fmt.Fprintf(b, "\n> **The analysis phases' tables are NOT compared like for like.** The sides did not\n"+
		"> both collect with `collect --analysis`. The tables those phases fill (the\n"+
		"> dependency inventory, libyear, lockfile packages, scc values, SBOMs, vulnerability\n"+
		"> findings) hold rows on one side only, or on neither: a difference in them below\n"+
		"> says which side ran the phases, and equal counts of 0 compare nothing. Compare\n"+
		"> against a release whose `collect` has `--analysis` to test those phases.\n")
}
