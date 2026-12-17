// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// Rows that failed to process were counted by the processor, logged, and
// went no further: the job's row said success with no last_error
// (0.29.335). The counts are RECORDED now and the job still succeeds: one
// cycle of these numbers decides whether a non-zero count should fail it.
// A deterministic bad row failing its repository every cycle is the risk
// in enforcing first.
func TestFailedRowsAreRecordedAndDoNotFailTheJob(t *testing.T) {
	s := &Scheduler{}
	for name, tc := range map[string]struct {
		result *collector.CollectResult
		facade *collector.FacadeResult
		want   []string
	}{
		"failed staged rows":    {&collector.CollectResult{Issues: 5, FailedRows: 3}, nil, []string{"3 staged rows"}},
		"failed child writes":   {&collector.CollectResult{Issues: 5, FailedChildWrites: 2}, nil, []string{"2 child writes"}},
		"both":                  {&collector.CollectResult{Issues: 5, FailedRows: 1, FailedChildWrites: 4}, nil, []string{"1 staged row", "4 child writes"}},
		"commit write failures": {&collector.CollectResult{Issues: 5}, &collector.FacadeResult{Commits: 9, CommitWriteFailures: 7}, []string{"7 commit rows"}},
	} {
		t.Run(name, func(t *testing.T) {
			out := s.buildOutcome(true, tc.result, tc.facade, nil, nil, nil, nil)
			if !out.success {
				t.Errorf("the job failed (%q); these counts are recorded, not enforced", out.errMsg)
			}
			for _, w := range tc.want {
				if !strings.Contains(out.errMsg, w) {
					t.Errorf("last_error %q does not carry %q", out.errMsg, w)
				}
			}
		})
	}
	// Nothing failed: nothing recorded.
	if out := s.buildOutcome(true, &collector.CollectResult{Issues: 5}, &collector.FacadeResult{Commits: 9}, nil, nil, nil, nil); out.errMsg != "" || !out.success {
		t.Errorf("a clean job recorded %q, success %v", out.errMsg, out.success)
	}
	// A real error keeps its place: the counts never replace it.
	boom := errors.New("issues: boom")
	out := s.buildOutcome(true, &collector.CollectResult{Issues: 5, FailedRows: 3, Errors: []error{boom}}, nil, nil, nil, nil, nil)
	if out.success || out.errMsg != boom.Error() {
		t.Errorf("an errored job: success %v, last_error %q; want the error itself", out.success, out.errMsg)
	}
}

// A PR batch error arms a full recollect so the next cycle walks the whole
// history. It was read from the FIRST collected error only, so a batch
// error behind any other error (a listing error, since 0.29.334 the common
// first one) armed nothing (0.29.335).
func TestAnyPRBatchErrorArmsAFullRecollect(t *testing.T) {
	s := &Scheduler{}
	batch := fmt.Errorf("pull requests graphql batch: %w: boom", platform.ErrPRBatch)
	other := errors.New("unified listing incomplete after 3 issues and 0 pull requests: boom")
	for name, tc := range map[string]struct {
		errs []error
		want bool
	}{
		"the batch error first":  {[]error{batch, other}, true},
		"the batch error second": {[]error{other, batch}, true},
		"no batch error":         {[]error{other}, false},
	} {
		t.Run(name, func(t *testing.T) {
			out := s.buildOutcome(true, &collector.CollectResult{Issues: 1, Errors: tc.errs}, nil, nil, nil, nil, nil)
			if out.forceFull != tc.want {
				t.Errorf("forceFull = %v, want %v", out.forceFull, tc.want)
			}
			if out.errMsg != tc.errs[0].Error() {
				t.Errorf("last_error = %q; the first error stays the recorded one", out.errMsg)
			}
		})
	}
}

// identifyLeftoverDrainSet kept only the rows it could scan and said nothing
// of the rest, so its repository was left out of the leftover drain without a word (0.29.335). A
// scan cannot be made to fail against a real table, so this is pinned at
// the function: a scan error is returned.
func TestLeftoverDrainSetReturnsAScanError(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/scheduler", "func (s *Scheduler) identifyLeftoverDrainSet("))
	if strings.Contains(body, "rows.Scan(&id); err == nil") {
		t.Error("a row that fails to scan is skipped silently")
	}
	if !strings.Contains(body, "rows.Scan(&id); err != nil") || !strings.Contains(body, "return nil, fmt.Errorf(") {
		t.Error("a scan error is not returned")
	}
}
