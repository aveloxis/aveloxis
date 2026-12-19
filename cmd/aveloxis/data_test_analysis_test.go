// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// releasedCollectHelp is what a binary released before collect had
// --analysis answers `collect --help` with (0.29.276's text).
const releasedCollectHelp = `One-shot collection for specific repos (does not use the queue)

Usage:
  aveloxis collect [repo-urls...] [flags]

Flags:
      --augur-keys   load API keys from Augur's worker_oauth table
      --full         full historical collection
  -h, --help         help for collect

Global Flags:
  -c, --config string   path to config file (default "aveloxis.json")
`

// currentCollectHelp is this binary's `collect --help`.
func currentCollectHelp(t *testing.T) string {
	t.Helper()
	cfgPath := ""
	cmd := collectCmd(&cfgPath)
	var out bytes.Buffer
	cmd.SetOut(&out)
	if err := cmd.Help(); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

// fakeBinary writes an executable that answers every invocation with body
// on standard output and the given exit status: a stand-in for a built
// aveloxis whose `collect --help` the probe reads.
func fakeBinary(t *testing.T, body string, exit int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "aveloxis-fake")
	script := "#!/bin/sh\ncat <<'AVELOXIS_HELP'\n" + body + "\nAVELOXIS_HELP\nexit " + strconv.Itoa(exit) + "\n"
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return path
}

// The probe's reading of a help text: a flag is listed when a line of the
// flag table DEFINES it, never when another flag's description names it.
func TestHelpListsFlagReadsTheFlagTable(t *testing.T) {
	if helpListsFlag(releasedCollectHelp, collectAnalysisFlag) {
		t.Error("a released binary's collect help lists no --analysis")
	}
	if !helpListsFlag(currentCollectHelp(t), collectAnalysisFlag) {
		t.Errorf("this binary's collect help must list --%s (the probe would send the flag to no binary):\n%s", collectAnalysisFlag, currentCollectHelp(t))
	}
	for help, want := range map[string]bool{
		"      --analysis   run the analysis phases":         true,
		"  -a, --analysis   run the analysis phases":         true,
		"      --analysis-depth int   how deep":              false,
		"      --full   full collection (see --analysis)":    false,
		"With --analysis, a repository also gets the phases": false,
		"": false,
	} {
		if got := helpListsFlag(help, collectAnalysisFlag); got != want {
			t.Errorf("helpListsFlag(%q) = %v, want %v", help, got, want)
		}
	}
}

// The probe asks the binary itself: yes for one whose help lists the flag,
// no for one whose help does not, and an ERROR (never "no") for one that
// could not answer.
func TestCollectSupportsAnalysisAsksTheBinary(t *testing.T) {
	ctx := context.Background()
	if ok, err := collectSupportsAnalysis(ctx, fakeBinary(t, currentCollectHelp(t), 0)); err != nil || !ok {
		t.Errorf("a binary whose help lists --analysis: got (%v, %v), want (true, nil)", ok, err)
	}
	if ok, err := collectSupportsAnalysis(ctx, fakeBinary(t, releasedCollectHelp, 0)); err != nil || ok {
		t.Errorf("a binary whose help lists no --analysis: got (%v, %v), want (false, nil)", ok, err)
	}
	if ok, err := collectSupportsAnalysis(ctx, fakeBinary(t, currentCollectHelp(t), 1)); err == nil || ok {
		t.Errorf("a binary that failed to answer: got (%v, %v), want (false, an error)", ok, err)
	}
	if ok, err := collectSupportsAnalysis(ctx, filepath.Join(t.TempDir(), "no-such-binary")); err == nil || ok {
		t.Errorf("a binary that does not exist: got (%v, %v), want (false, an error)", ok, err)
	}
}

// Each side is asked through its own binary, and --analysis goes only to a
// side whose binary said yes.
func TestDataTestPassesAnalysisOnlyToABinaryThatSupportsIt(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	binaries := [len(dataTestSides)]string{
		dataTestReleased: fakeBinary(t, releasedCollectHelp, 0),
		dataTestNew:      fakeBinary(t, currentCollectHelp(t), 0),
	}
	got, err := probeDataTestAnalysis(context.Background(), logger, binaries)
	if err != nil {
		t.Fatal(err)
	}
	if want := (dataTestAnalysis{dataTestReleased: dtAnalysisNotRun, dataTestNew: dtAnalysisRan}); got != want {
		t.Fatalf("probe = %v, want %v", got, want)
	}

	with := dtCollectArgs("cfg.json", "https://github.com/o/r", got[dataTestNew] == dtAnalysisRan)
	if want := []string{"-c", "cfg.json", "collect", "https://github.com/o/r", "--full", "--analysis"}; !reflect.DeepEqual(with, want) {
		t.Errorf("collect args for a supporting binary = %v, want %v", with, want)
	}
	without := dtCollectArgs("cfg.json", "https://github.com/o/r", got[dataTestReleased] == dtAnalysisRan)
	if want := []string{"-c", "cfg.json", "collect", "https://github.com/o/r", "--full"}; !reflect.DeepEqual(without, want) {
		t.Errorf("collect args for a binary without the flag = %v, want %v (it would refuse an unknown flag)", without, want)
	}

	// A side that cannot answer fails the run before anything is collected.
	binaries[dataTestReleased] = fakeBinary(t, releasedCollectHelp, 1)
	if _, err := probeDataTestAnalysis(context.Background(), logger, binaries); err == nil {
		t.Error("a binary that cannot answer the probe must fail the run, not read as 'no analysis'")
	}
}

// The command wires the probe's answer, per side, into that side's collect.
func TestDataTestCmdWiresTheProbeIntoEachSidesCollect(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func dataTestCmd("))
	probe := strings.Index(body, "probeDataTestAnalysis(ctx, logger, binaries)")
	collect := strings.Index(body, "dtRunCollect(ctx, logger, side.name, binary, cfg, repoURL, analysis[i] == dtAnalysisRan)")
	record := strings.Index(body, "recordDataTestAnalysis(workDir, analysis)")
	if probe < 0 || collect < 0 || record < 0 {
		t.Fatal("dataTestCmd must probe both binaries, record the answer in the work dir and hand each side's answer to its collect")
	}
	if !(probe < record && record < collect) {
		t.Error("the probe and its record must come before the first collection")
	}
	run := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func dtRunCollect("))
	if !strings.Contains(run, "exec.CommandContext(ctx, binary, dtCollectArgs(cfgPath, repoURL, analysis)...)") {
		t.Error("dtRunCollect must build its arguments through dtCollectArgs")
	}
	if n := strings.Count(body, "writeReport(reportPath, report, colReport, releasedTag, strings.Join(repoURLs, \", \"), analysis, collectExits)"); n != 2 {
		t.Errorf("both reports (the run's and --diff-only's) must carry the sides' analysis record; found %d", n)
	}
}

// The record survives to a --diff-only report; a work dir without one (kept
// by a data-test older than the record) reads as unknown, not as "ran".
func TestDataTestAnalysisRecordRoundTrips(t *testing.T) {
	dir := t.TempDir()
	got, err := readDataTestAnalysis(dir)
	if err != nil {
		t.Fatal(err)
	}
	if want := (dataTestAnalysis{dtAnalysisUnknown, dtAnalysisUnknown}); got != want {
		t.Errorf("no record: %v, want %v", got, want)
	}
	want := dataTestAnalysis{dataTestReleased: dtAnalysisNotRun, dataTestNew: dtAnalysisRan}
	if err := recordDataTestAnalysis(dir, want); err != nil {
		t.Fatal(err)
	}
	if got, err = readDataTestAnalysis(dir); err != nil || got != want {
		t.Errorf("read back (%v, %v), want %v", got, err, want)
	}
	if err := os.WriteFile(filepath.Join(dir, dataTestAnalysisFile), []byte("released=maybe\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := readDataTestAnalysis(dir); err == nil {
		t.Error("a record with a state the harness never writes must be an error, not a guess")
	}
}

// The report says which sides ran the analysis phases, and when they did
// not both run them, that those tables are not compared like for like.
func TestDataTestReportSaysWhenASideRanWithoutAnalysis(t *testing.T) {
	render := func(a dataTestAnalysis) string {
		path := filepath.Join(t.TempDir(), "report.md")
		if err := writeReport(path, &db.RowCountDiffReport{}, &db.ColumnFillDiffReport{}, "v0.0.0", "https://github.com/o/r", a, nil); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	const warning = "NOT compared like for like"

	both := render(dataTestAnalysis{dtAnalysisRan, dtAnalysisRan})
	if !strings.Contains(both, "released: ran with `--analysis`") || !strings.Contains(both, "new: ran with `--analysis`") {
		t.Errorf("the report must say both sides ran the analysis phases:\n%s", both)
	}
	if strings.Contains(both, warning) {
		t.Error("a like-for-like run must not carry the warning")
	}

	one := render(dataTestAnalysis{dataTestReleased: dtAnalysisNotRun, dataTestNew: dtAnalysisRan})
	if !strings.Contains(one, "released: ran WITHOUT `--analysis`") || !strings.Contains(one, warning) {
		t.Errorf("the report must say the released side ran without analysis and that the tables are not compared like for like:\n%s", one)
	}

	unknown := render(dataTestAnalysis{dtAnalysisUnknown, dtAnalysisUnknown})
	if !strings.Contains(unknown, "released: not recorded") || !strings.Contains(unknown, warning) {
		t.Errorf("an unrecorded side must be reported as such, with the warning:\n%s", unknown)
	}
}
