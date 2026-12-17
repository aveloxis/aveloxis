// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// `aveloxis collect` exits with status 3 when a target failed (0.29.336).
// The data test runs it per side and stops on a failed step, so with that
// status one collected error hours into a large repository WOULD end the
// run before its diff, and only on the side whose binary has it. That never
// happened: collect exited 0 for a failed target until now. This keeps it
// from starting to. A collect that RAN and reported a failed repository is
// recorded and the run goes on to the diff; any other failure of collect,
// and a collect that could not be run at all, still stops it.
func TestDataTestKeepsGoingAfterACollectThatReportedAFailedRepository(t *testing.T) {
	exitWith := func(code int) error {
		return exec.Command("sh", "-c", fmt.Sprintf("exit %d", code)).Run()
	}
	exited := exitWith(collectFailedExitCode)
	var exitErr *exec.ExitError
	if !errors.As(exited, &exitErr) {
		t.Fatalf("the fixture is not an exit error: %v", exited)
	}
	if code, ok := dtCollectExitCode(exited); !ok || code != collectFailedExitCode {
		t.Errorf("collect's failed-repository exit = (%d, %v); want (%d, true): recorded, the run goes on", code, ok, collectFailedExitCode)
	}
	// Any other status is a collect that could not run (no API keys, no
	// database, a schema behind the binary): both sides failing that way
	// would diff two empty databases and read as a pass (review of
	// 0.29.336). The run stops, as it always did.
	for _, code := range []int{1, 2, 127} {
		if _, ok := dtCollectExitCode(exitWith(code)); ok {
			t.Errorf("exit status %d reads as a failed repository: the run must stop on it", code)
		}
	}
	if _, ok := dtCollectExitCode(exec.Command(filepath.Join(t.TempDir(), "no-such-binary")).Run()); ok {
		t.Error("a binary that could not be started reads as a collect that ran: the run must stop")
	}
	if _, ok := dtCollectExitCode(nil); ok {
		t.Error("a successful collect is recorded as an exit")
	}
	// And the two ends agree: collect's failed-target error is that status,
	// every other error is 1.
	if got := exitCodeFor(fmt.Errorf("%w: 1 of 1: x", errCollectFailed)); got != collectFailedExitCode {
		t.Errorf("exitCodeFor(errCollectFailed) = %d, want %d", got, collectFailedExitCode)
	}
	if got := exitCodeFor(errors.New("connecting to database: refused")); got != 1 {
		t.Errorf("exitCodeFor(another error) = %d, want 1", got)
	}

	// The step's decision: record and go on only for a collect that ran,
	// and never while the run itself is being cancelled.
	if code, record := dtCollectStep(exited, false); !record || code != collectFailedExitCode {
		t.Errorf("a collect that reported a failed repository: (%d, %v); want recorded", code, record)
	}
	if _, record := dtCollectStep(exited, true); record {
		t.Error("a cancelled run recorded its killed collect and went on to the diff")
	}
	if _, record := dtCollectStep(exec.Command(filepath.Join(t.TempDir(), "no-such-binary")).Run(), false); record {
		t.Error("a collect that could not be started was recorded: the run must stop")
	}

	// The records survive to a later --diff-only run, and are in the report.
	dir := t.TempDir()
	exits := []dtCollectExit{{Side: "new", RepoURL: "https://github.com/o/r", Code: collectFailedExitCode}}
	if err := writeDataTestCollectExits(dir, exits); err != nil {
		t.Fatal(err)
	}
	got, err := readDataTestCollectExits(dir)
	if err != nil || len(got) != 1 || got[0] != exits[0] {
		t.Fatalf("read back %v, %v; want %v", got, err, exits)
	}
	if none, err := readDataTestCollectExits(t.TempDir()); err != nil || len(none) != 0 {
		t.Errorf("a work dir with no record = %v, %v; want none and no error", none, err)
	}

	render := func(exits []dtCollectExit) string {
		path := filepath.Join(t.TempDir(), "report.md")
		if err := writeReport(path, &db.RowCountDiffReport{}, &db.ColumnFillDiffReport{}, "v0.0.0", "https://github.com/o/r", dataTestAnalysis{}, exits); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	with := render(exits)
	for _, want := range []string{"**Collect exits**", fmt.Sprintf("new: `collect https://github.com/o/r` exited %d", collectFailedExitCode)} {
		if !strings.Contains(with, want) {
			t.Errorf("the report does not carry %q:\n%s", want, with)
		}
	}
	if strings.Contains(render(nil), "exited") {
		t.Error("a run whose collects all exited 0 reports a failed collect")
	}
}

// Wiring: the collect step records and continues; migrate and add-repo
// still stop the run (no comparison is possible without them).
func TestDataTestRecordsACollectExitAndStillDiffs(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func dataTestCmd("))
	for _, want := range []string{
		"code, record := dtCollectStep(err, ctx.Err() != nil)",
		"if !record {",
		"collectExits = append(collectExits, dtCollectExit{",
		"writeDataTestCollectExits(workDir, collectExits)",
		`return fmt.Errorf("runMigrate(%s): %w", side.name, err)`,
		`return fmt.Errorf("dtRunAddRepo(%s): %w", side.name, err)`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the data test's run lacks %q", want)
		}
	}
}
