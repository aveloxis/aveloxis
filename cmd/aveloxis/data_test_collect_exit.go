// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// dtCollectExit is one side's `aveloxis collect` that ran and reported a
// failed repository (exit status collectFailedExitCode). Since 0.29.336
// collect exits that way when a target failed, and the data test RECORDS it
// and goes on to its diff.
//
// This guards a possibility, not something that was seen. Before 0.29.336
// collect exited 0 whatever its targets did, so the harness, which stops on
// a failed step, never met this exit and no report was ever lost to it.
// With the new exit status and no change here, one collected error would
// stop the run before the diff, and only on the side whose binary has it:
// a released binary older than 0.29.336 exits 0 for a failed target, so
// its side is never recorded. How often a collect will report a failed
// repository in a data test is not measured; for scale, on a production
// instance of about 186,000 repositories, 48.7 hours of scheduler logs
// held 61,828 completed collection jobs, every one of them reporting
// success.
//
// Any OTHER non-zero exit still stops the run, as it always did: collect
// could not run (no API keys, an unreachable database, a schema behind the
// binary, a bad config), on either side, and a diff of a database nothing
// was collected into would read as a pass.
type dtCollectExit struct {
	Side    string `json:"side"`
	RepoURL string `json:"repo_url"`
	Code    int    `json:"code"`
}

// dataTestCollectExitsFile is the record a collecting run leaves in its work
// dir, for a later --diff-only run's report.
const dataTestCollectExitsFile = "collect-exits.json"

// dtCollectExitCode reports whether err is a collect that RAN and reported a
// failed repository: its exit status is collectFailedExitCode. A collect
// that exited with any other status, that could not be started, or that a
// signal ended, is not: the run stops on those, as it does for a failed
// migrate or add-repo.
func dtCollectExitCode(err error) (int, bool) {
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != collectFailedExitCode {
		return 0, false
	}
	return exit.ExitCode(), true
}

// dtCollectStep decides what the run does with a failed collect step:
// record it and go on (a collect that ran and reported a failed
// repository), or stop (anything else, or the run itself being cancelled
// whatever the child's exit says).
func dtCollectStep(err error, cancelled bool) (code int, record bool) {
	if cancelled {
		return 0, false
	}
	return dtCollectExitCode(err)
}

// writeDataTestCollectExits writes the record, an empty list included, so a
// rerun in the same work dir does not keep an earlier run's exits.
func writeDataTestCollectExits(workDir string, exits []dtCollectExit) error {
	if exits == nil {
		exits = []dtCollectExit{}
	}
	raw, err := json.MarshalIndent(exits, "", "  ")
	if err != nil {
		return fmt.Errorf("record the sides' collect exits: %w", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, dataTestCollectExitsFile), raw, 0o644); err != nil {
		return fmt.Errorf("record the sides' collect exits: %w", err)
	}
	return nil
}

// readDataTestCollectExits reads the record a collecting run left. No file
// is no recorded exit (a run of a harness older than 0.29.336); a file that
// cannot be read or decoded is an error.
func readDataTestCollectExits(workDir string) ([]dtCollectExit, error) {
	raw, err := os.ReadFile(filepath.Join(workDir, dataTestCollectExitsFile))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the sides' collect exits: %w", err)
	}
	var exits []dtCollectExit
	if err := json.Unmarshal(raw, &exits); err != nil {
		return nil, fmt.Errorf("read the sides' collect exits: %w", err)
	}
	return exits, nil
}

// writeCollectExitsNote adds the report's lines for collects that reported a
// failed repository, and nothing when none did.
func writeCollectExitsNote(b *strings.Builder, exits []dtCollectExit) {
	if len(exits) == 0 {
		return
	}
	fmt.Fprintf(b, "- **Collect exits**: a side's `aveloxis collect` reported a failed repository, so that side's data may be incomplete and a difference below may come from the failed collection, not from the code. Its log says why.\n")
	for _, e := range exits {
		fmt.Fprintf(b, "  - %s: `collect %s` exited %d\n", e.Side, e.RepoURL, e.Code)
	}
}
