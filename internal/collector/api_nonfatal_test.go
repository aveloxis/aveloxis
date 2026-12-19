// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// TestStagedCollectorTreatsNotFoundAndForbiddenAsNonFatal — source-level
// contract for the staged collector's per-phase loops. A single 404 or 403
// on an optional endpoint (contributors on an archived repo, /pulls on a
// repo with PRs disabled, GitLab merge_requests on a private project, etc.)
// must not bubble into result.Errors, which would flip
// buildOutcome.success=false and fail the whole job.
//
// The fix pattern (established for releases in v0.16.4): check
// errors.Is(err, platform.ErrNotFound) / ErrForbidden, log a skip line, and
// break out of the phase without appending to result.Errors.
func TestStagedCollectorTreatsNotFoundAndForbiddenAsNonFatal(t *testing.T) {
	src, err := os.ReadFile("staged.go")
	if err != nil {
		t.Fatal(err)
	}
	code := string(src)

	// Every collectX phase that lists from a single upstream endpoint must
	// guard that list's error with the sentinel check. Pin each by name.
	phases := []string{
		"ListContributors",
		"ListIssues",
		"ListPullRequests",
		"ListRepoEvents",
		"ListIssueComments",
		"ListReviewComments",
	}

	for _, phase := range phases {
		// Look for the actual method call, not any mention (doc
		// comments and inline references should not count). The call
		// form is `client.<phase>(` after `sc.` or `c.` or some prefix.
		callMarker := "." + phase + "("
		idx := strings.Index(code, callMarker)
		if idx < 0 {
			t.Errorf("cannot find %s call in staged.go", phase)
			continue
		}
		// Examine a generous window starting from the phase call. The
		// non-fatal check should appear before the next append to
		// result.Errors or before the next phase.
		end := idx + 800
		if end > len(code) {
			end = len(code)
		}
		window := code[idx:end]
		// Accept either explicit sentinel checks or the helper that bundles
		// them (isOptionalEndpointSkip). The helper is the preferred form
		// because it keeps the 404+403 policy in one place.
		hasSentinels := strings.Contains(window, "ErrNotFound") && strings.Contains(window, "ErrForbidden")
		hasHelper := strings.Contains(window, "isOptionalEndpointSkip")
		if !hasSentinels && !hasHelper {
			t.Errorf("staged.go: the loop over %s must treat 404 AND 403 as "+
				"non-fatal — either call isOptionalEndpointSkip(err) (preferred) "+
				"or inline errors.Is checks for both platform.ErrNotFound and "+
				"platform.ErrForbidden — so a single bad endpoint doesn't fail "+
				"the whole job", phase)
		}
	}

	// And the helper itself must exist. Since v0.18.0 the helper delegates
	// to platform.ClassifyError — the sentinel coverage (ErrNotFound,
	// ErrForbidden, ErrGone, ErrWrongEntityKind) is pinned by tests in the
	// platform package (errors_test.go). We assert the delegation here.
	helperIdx := strings.Index(code, "func isOptionalEndpointSkip(")
	if helperIdx < 0 {
		t.Error("staged.go should define isOptionalEndpointSkip(err) to centralize " +
			"the routine-skip check — otherwise every phase duplicates the " +
			"policy and drift is guaranteed")
	} else {
		helperBody := code[helperIdx:]
		end := strings.Index(helperBody, "\n}\n")
		if end > 0 {
			helperBody = helperBody[:end]
		}
		if !strings.Contains(helperBody, "platform.ClassifyError") ||
			!strings.Contains(helperBody, "platform.ClassSkip") {
			t.Error("isOptionalEndpointSkip must delegate to platform.ClassifyError(err) == platform.ClassSkip " +
				"so new error shapes (ErrWrongEntityKind, GraphQL errors) classify through a single source")
		}
	}
}

// TestHTTPClient403WrapsErrForbidden — a 403 that is no rate limit wraps
// ErrForbidden, so callers can tell "private repo / bad scope / a key the
// forge refuses" from rate-limit and auth-failure cases. Asserted on the
// client's answer (0.30.3): it was a source pin on the error text's distance
// from the sentinel, which naming the key in the message moved.
func TestHTTPClient403WrapsErrForbidden(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"message":"Resource not accessible by integration"}`)
	}))
	t.Cleanup(srv.Close)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := platform.NewHTTPClient(srv.URL, platform.NewKeyPool([]string{"t"}, quiet), quiet, platform.AuthGitHub)
	resp, err := c.Get(t.Context(), "/repos/o/r/issues")
	if resp != nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, platform.ErrForbidden) || platform.ClassifyError(err) != platform.ClassSkip {
		t.Fatalf("err = %v (class %v); a 403 that is no rate limit must wrap ErrForbidden (ClassSkip)", err, platform.ClassifyError(err))
	}
}
