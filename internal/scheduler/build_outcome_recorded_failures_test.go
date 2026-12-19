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
			// A FULL collection (0.29.339: an incremental one arms nothing).
			out := s.buildOutcome(false, &collector.CollectResult{Issues: 1, Errors: tc.errs}, nil, nil, nil, nil, nil)
			if out.forceFull != tc.want {
				t.Errorf("forceFull = %v, want %v", out.forceFull, tc.want)
			}
			if out.errMsg != tc.errs[0].Error() {
				t.Errorf("last_error = %q; the first error stays the recorded one", out.errMsg)
			}
		})
	}
}

// Which pull request batch errors arm force_full_collect (0.29.339). In an
// incremental job the failed job's held window is listed again, so a walk
// of the whole history adds nothing; a full collection, gap fill (pull
// requests from outside the window) and the host guard's refusal still arm.
func TestAPRBatchErrorArmsAFullWalkOnlyWhereTheHeldWindowDoesNotCoverIt(t *testing.T) {
	s := &Scheduler{}
	batch := fmt.Errorf("pull requests graphql batch: %w: boom", platform.ErrPRBatch)
	inResult := &collector.CollectResult{Issues: 1, Errors: []error{errors.New("issues: boom"), batch}}
	hostGuard := fmt.Errorf("%w: gitlab.example.org", platform.ErrGitLabHostNotConfigured)
	for name, tc := range map[string]struct {
		incremental           bool
		result                *collector.CollectResult
		collectionErr, gapErr error
		want                  bool
	}{
		"incremental, collected error":  {true, inResult, nil, nil, false},
		"incremental, collection error": {true, nil, batch, nil, false},
		"full, collected error":         {false, inResult, nil, nil, true},
		"full, collection error":        {false, nil, batch, nil, true},
		"incremental, gap fill":         {true, &collector.CollectResult{Issues: 1}, nil, batch, true},
		"full, gap fill":                {false, &collector.CollectResult{Issues: 1}, nil, batch, true},
		// Gap fill runs whenever the collection returned no error, so it
		// can fail beside an error the collection only recorded. Its pull
		// requests are outside the window whatever else went wrong.
		"incremental, collected batch error and gap fill":               {true, inResult, nil, batch, true},
		"incremental, another collected error and gap fill":             {true, &collector.CollectResult{Issues: 1, Errors: []error{errors.New("issues: boom")}}, nil, batch, true},
		"incremental, collected batch error, gap fill failed otherwise": {true, inResult, nil, errors.New("gap fill: boom"), false},
		"incremental, host guard":                                       {true, nil, hostGuard, nil, true},
		"full, host guard":                                              {false, nil, hostGuard, nil, true},
	} {
		t.Run(name, func(t *testing.T) {
			out := s.buildOutcome(tc.incremental, tc.result, nil, nil, tc.collectionErr, tc.gapErr, nil)
			if out.success {
				t.Fatal("the job succeeded; every case here is a failure")
			}
			if out.forceFull != tc.want {
				t.Errorf("forceFull = %v, want %v", out.forceFull, tc.want)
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

// The force_full log line names the error that armed the flag (0.29.339).
// A gap-fill batch error arms beside a main error whose message is the
// recorded one; the line said "GraphQL PR batch error class" and showed the
// main error, which was no batch error.
func TestForceFullLogLineNamesTheErrorThatArmedIt(t *testing.T) {
	s := &Scheduler{}
	batch := fmt.Errorf("gap fill PR batch: %w: boom", platform.ErrPRBatch)
	main := &collector.CollectResult{Issues: 1, Errors: []error{errors.New("issues: 500")}}

	out := s.buildOutcome(true, main, nil, nil, nil, batch, nil)
	if out.errMsg != "issues: 500" {
		t.Fatalf("last_error = %q; the main error stays the recorded one", out.errMsg)
	}
	why, cause := forceFullReason(out, false)
	if !strings.Contains(why, "gap fill") || cause != batch.Error() {
		t.Errorf("reason = %q, error = %q; want gap fill named with its own error %q", why, cause, batch.Error())
	}

	// A full collection's own batch error, and gap fill alone.
	full := s.buildOutcome(false, &collector.CollectResult{Issues: 1, Errors: []error{batch}}, nil, nil, nil, nil, nil)
	if why, cause := forceFullReason(full, false); strings.Contains(why, "gap fill") || cause != full.errMsg {
		t.Errorf("a main batch error: reason = %q, error = %q", why, cause)
	}
	alone := s.buildOutcome(true, &collector.CollectResult{Issues: 1}, nil, nil, nil, batch, nil)
	if why, cause := forceFullReason(alone, false); !strings.Contains(why, "gap fill") || cause != batch.Error() || alone.errMsg != batch.Error() {
		t.Errorf("gap fill alone: reason = %q, error = %q, last_error = %q", why, cause, alone.errMsg)
	}
	if why, _ := forceFullReason(out, true); !strings.Contains(why, "GitLab host") {
		t.Errorf("the host guard's reason = %q", why)
	}

	// 0.30.3 (external review of PR #270, finding 4): a full job whose batch
	// error is NOT the first collected error. The line showed the first
	// error (the listing's), which armed nothing.
	listing := errors.New("unified listing incomplete: page 3: 502")
	second := s.buildOutcome(false, &collector.CollectResult{Issues: 1, Errors: []error{listing, batch}}, nil, nil, nil, nil, nil)
	if !second.forceFull || second.errMsg != listing.Error() {
		t.Fatalf("forceFull = %v, last_error = %q; want armed, with the first error recorded", second.forceFull, second.errMsg)
	}
	if why, cause := forceFullReason(second, false); strings.Contains(why, "gap fill") || cause != batch.Error() {
		t.Errorf("a batch error behind a listing error: reason = %q, error = %q; want the batch error %q", why, cause, batch.Error())
	}
	// And a main collection error that armed it.
	mainErr := fmt.Errorf("collect: %w: boom", platform.ErrPRBatch)
	failed := s.buildOutcome(false, nil, nil, nil, mainErr, nil, nil)
	if why, cause := forceFullReason(failed, false); strings.Contains(why, "gap fill") || cause != mainErr.Error() {
		t.Errorf("a main error: reason = %q, error = %q", why, cause)
	}
}
