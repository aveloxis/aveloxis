// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"fmt"
	"iter"
	"log/slog"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

func childSeq(items []int, err error) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		for _, v := range items {
			if !yield(v, nil) {
				return
			}
		}
		if err != nil {
			yield(0, err)
		}
	}
}

// A per-item child listing (an issue's labels, a pull request's reviewers)
// that errors part-way used to `break` with no log and stage its prefix. The
// store REPLACES labels, assignees and reviewers from the staged set, so a
// prefix deleted the real rows past the error (0.29.334). drainChildren
// answers whether the listing completed; a caller of a replaced kind stages
// the set only then, and the failures are counted for one WARN per
// repository.
func TestDrainChildrenReportsAnIncompleteListing(t *testing.T) {
	var fails childListingFailures
	got, complete := drainChildren(context.Background(), &fails, "pr labels", childSeq([]int{1, 2}, nil))
	if !complete || len(got) != 2 || fails.count != 0 {
		t.Fatalf("a complete listing: %v, complete %v, %d failures", got, complete, fails.count)
	}
	got, complete = drainChildren(context.Background(), &fails, "pr labels", childSeq(nil, nil))
	if !complete || len(got) != 0 || fails.count != 0 {
		t.Fatalf("a complete EMPTY listing must stay complete: %v, %v, %d", got, complete, fails.count)
	}

	cause := fmt.Errorf("labels page 2: %w", platform.ErrTransient)
	got, complete = drainChildren(context.Background(), &fails, "pr labels", childSeq([]int{1, 2}, cause))
	if complete {
		t.Error("a listing that errored part-way reads as complete")
	}
	if len(got) != 2 {
		t.Errorf("the prefix was dropped (%v); kinds the store only adds to keep it", got)
	}
	if fails.count != 1 || fails.kinds["pr labels"] != 1 || fails.first == nil {
		t.Errorf("the failure was not counted: %+v", fails)
	}

	var logs bytes.Buffer
	fails.report(context.Background(), slog.New(slog.NewTextHandler(&logs, nil)), "o", "r")
	if strings.Count(logs.String(), "level=WARN") != 1 || !strings.Contains(logs.String(), "count=1") {
		t.Errorf("want ONE WARN carrying the count, got:\n%s", logs.String())
	}
}

// A definitive answer (the forge says the listing does not exist or may not
// be read: a 404 or 403) is not a failure either. The old loops were silent
// on it, and a WARN per pass for a forge that never serves an endpoint
// would be noise (review round 1, A-5). It still reads as incomplete.
func TestDrainChildrenDoesNotCountADefinitiveAnswer(t *testing.T) {
	var fails childListingFailures
	_, complete := drainChildren(context.Background(), &fails, "pr reviews", childSeq(nil, fmt.Errorf("approvals: %w", platform.ErrNotFound)))
	if complete || fails.count != 0 {
		t.Errorf("a 404: complete %v, %d failures counted", complete, fails.count)
	}
}

// A shutdown is not a failure: nothing is counted and nothing is logged, and
// the listing still reads as incomplete so no replaced set is staged from it.
func TestDrainChildrenIsSilentOnShutdown(t *testing.T) {
	stopped, stop := context.WithCancel(context.Background())
	stop()
	var fails childListingFailures
	_, complete := drainChildren(stopped, &fails, "pr labels", childSeq([]int{1}, context.Canceled))
	if complete || fails.count != 0 {
		t.Errorf("shutdown: complete %v, %d failures counted", complete, fails.count)
	}
	var logs bytes.Buffer
	fails.report(stopped, slog.New(slog.NewTextHandler(&logs, nil)), "o", "r")
	if logs.Len() != 0 {
		t.Errorf("a shutdown logged:\n%s", logs.String())
	}
}

// The class, not the sites found: no per-item child loop in the collector may
// break on its error by hand again. The sweep counts the drainChildren calls
// it examined, so an emptied package cannot pass it.
func TestNoChildListingBreaksOnItsErrorByHand(t *testing.T) {
	code := srctest.StripGoComments(srctest.PackageSource(t, "internal/collector", 20))
	bare := regexp.MustCompile(`(?s)for \w+, \w+ := range [\w.]+\.List(?:Issue|PR)(?:Labels|Assignees|Reviewers|Reviews|Commits|Files)\([^)]*\) \{\s*if \w+ != nil \{\s*break\s*\}`)
	if m := bare.FindString(code); m != "" {
		t.Errorf("a child listing breaks on its error by hand:\n%s", m)
	}
	// A replaced kind is staged ONLY from a complete listing: the one form
	// that checks. `envelope.Labels, _ = drainChildren(...)` would stage a
	// prefix and delete rows (review round 1, A-3).
	guarded := regexp.MustCompile(`if listed, complete := drainChildren\(ctx, &childFails, "(?:issue|pr) (?:labels|assignees|reviewers)", [^;]+\); complete \{\s*envelope\.(?:Labels|Assignees|Reviewers) = listed`)
	if n := len(guarded.FindAllString(code, -1)); n != 15 {
		t.Errorf("%d replaced-kind listings staged only when complete, the reviewed count is 15", n)
	}
	if m := regexp.MustCompile(`envelope\.(?:Labels|Assignees|Reviewers), _ = drainChildren`).FindString(code); m != "" {
		t.Errorf("a replaced kind is staged from a listing whether or not it completed: %s", m)
	}
	if n := strings.Count(code, "drainChildren(ctx, &childFails, "); n != 24 {
		t.Errorf("%d drainChildren calls in the collector, the reviewed count is 24 (staged, refresh and gap fill, 8 each)", n)
	}
}
