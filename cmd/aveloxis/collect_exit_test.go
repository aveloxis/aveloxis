// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"errors"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// `aveloxis collect` returned nil whatever happened: a repository it could
// not store, a collection that returned an error, and a collection that
// recorded errors all exited 0, so a script could not tell a failed run
// from a good one (0.29.336). It exits non-zero when any target failed, and
// still works through every target first.
func TestCollectFailuresMakeTheCommandFail(t *testing.T) {
	var none collectFailures
	if err := none.err(3); err != nil {
		t.Errorf("three targets, none failed: %v", err)
	}

	var some collectFailures
	some.add("https://github.com/o/a", "not stored")
	some.add("https://github.com/o/b", "2 errors recorded")
	err := some.err(3)
	if !errors.Is(err, errCollectFailed) {
		t.Fatalf("two of three failed: %v; want errCollectFailed", err)
	}
	for _, want := range []string{"2 of 3", "https://github.com/o/a", "not stored", "https://github.com/o/b"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the error %q does not carry %q", err, want)
		}
	}
	// A URL with credentials is not echoed.
	var secret collectFailures
	secret.add("https://user:hunter2@example.com/o/r", "not stored")
	if strings.Contains(secret.err(1).Error(), "hunter2") {
		t.Errorf("a credential reached the error: %v", secret.err(1))
	}
}

// What makes ONE collected target a failure: the collection's own error, or
// errors it recorded. Rows collected and not written are not.
func TestCollectTargetFailure(t *testing.T) {
	boom := errors.New("boom")
	for name, tc := range map[string]struct {
		err    error
		result *collector.CollectResult
		failed bool
		want   string
	}{
		"clean":                      {nil, &collector.CollectResult{Issues: 3}, false, ""},
		"the collection errored":     {boom, nil, true, "collection failed: boom"},
		"errors recorded":            {nil, &collector.CollectResult{Errors: []error{boom, boom}}, true, "2 errors recorded, the first: boom"},
		"rows not written, no error": {nil, &collector.CollectResult{FailedRows: 4, FailedChildWrites: 2}, false, ""},
	} {
		reason, failed := collectTargetFailure(tc.err, tc.result)
		if failed != tc.failed || reason != tc.want {
			t.Errorf("%s: (%q, %v); want (%q, %v)", name, reason, failed, tc.want, tc.failed)
		}
	}
}

// Wiring: every way a target can fail in runCollect is counted, the loop
// goes on to the next target, and the function ends on the count.
func TestRunCollectCountsEveryFailedTarget(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func runCollect("))
	if n := strings.Count(body, "failed.add("); n != 3 {
		t.Errorf("%d failure sites are counted, the reviewed count is 3 (client refused, not stored, and the collected target's own outcome)", n)
	}
	if !strings.Contains(body, "if reason, bad := collectTargetFailure(err, result); bad {") {
		t.Error("runCollect does not judge a collected target through collectTargetFailure")
	}
	if !strings.Contains(body, "return failed.err(len(repoURLs))") {
		t.Error("runCollect does not end on the failures it counted")
	}
	if strings.Contains(body, "\treturn nil\n}") {
		t.Error("runCollect still ends with an unconditional nil")
	}
}

// The process exits with what exitCodeFor says: without this, the distinct
// status of a failed repository never leaves the binary.
func TestMainExitsWithTheCommandsExitCode(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func main("))
	if !strings.Contains(body, "os.Exit(exitCodeFor(err))") {
		t.Error("main does not exit with exitCodeFor(err)")
	}
	if collectFailedExitCode == 0 || collectFailedExitCode == 1 {
		t.Errorf("collectFailedExitCode = %d: it must differ from success and from every other failure's 1", collectFailedExitCode)
	}
}
