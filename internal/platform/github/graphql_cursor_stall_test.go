// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// A connection that says it has a next page and gives no cursor to reach it,
// or gives the cursor the walk already sent, cannot be advanced. Every
// cursor loop assigned EndCursor and went round again: an empty cursor
// restarts the listing at page 1, a repeated one asks for the same page, and
// both repeat until the job's budget ends, staging the same rows each time
// (0.29.334).
func TestPageInfoStalled(t *testing.T) {
	for name, tc := range map[string]struct {
		pi      prBatchPageInfo
		sent    string
		stalled bool
	}{
		"last page":                {prBatchPageInfo{false, ""}, "c1", false},
		"last page with a cursor":  {prBatchPageInfo{false, "c1"}, "c1", false},
		"advances":                 {prBatchPageInfo{true, "c2"}, "c1", false},
		"advances from the start":  {prBatchPageInfo{true, "c1"}, "", false},
		"more, with no cursor":     {prBatchPageInfo{true, ""}, "c1", true},
		"more, no cursor, page 1":  {prBatchPageInfo{true, ""}, "", true},
		"more, the cursor we sent": {prBatchPageInfo{true, "c1"}, "c1", true},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.pi.stalled(tc.sent)
			if (err != nil) != tc.stalled {
				t.Fatalf("stalled(%q) on %+v = %v", tc.sent, tc.pi, err)
			}
			if err != nil && !errors.Is(err, platform.ErrCursorStalled) {
				t.Errorf("the error is not ErrCursorStalled: %v", err)
			}
		})
	}
}

// The issue listing against a forge that repeats its cursor: the walk must
// stop with the error and the page it read, not ask again.
func TestIssueListingStopsOnARepeatedCursor(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		if calls.Add(1) > 4 {
			// The unfixed loop would never end; let the test finish and fail.
			_, _ = w.Write([]byte(`{"data":{"repository":{"issues":{"nodes":[],"pageInfo":{"hasNextPage":false,"endCursor":"c1"}}}}}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{"repository":{"issues":{"nodes":[{"databaseId":11,"number":1}],"pageInfo":{"hasNextPage":true,"endCursor":"c1"}}}}}`))
	}))
	defer server.Close()

	batch, err := newTestGraphQLClient(t, server.URL).ListIssuesAndPRs(context.Background(), "o", "r", time.Time{})
	if !errors.Is(err, platform.ErrCursorStalled) {
		t.Fatalf("a repeated cursor: error %v after %d requests, want ErrCursorStalled", err, calls.Load())
	}
	if got := calls.Load(); got != 2 {
		t.Errorf("%d requests; want 2 (page 1, then the page whose cursor repeats)", got)
	}
	if batch == nil || len(batch.Issues) == 0 {
		t.Errorf("the pages read before the stall were dropped: %+v", batch)
	}
	if platform.ClassifyError(err) == platform.ClassSkip {
		t.Error("a stalled cursor classifies as a skip: the job would succeed on the prefix")
	}
}

// The class: every `cursor = X.EndCursor` in the GitHub client's cursor
// loops is preceded by X.stalled(cursor). Counts the sites it examined.
func TestEveryCursorAdvanceChecksForAStall(t *testing.T) {
	code := srctest.StripGoComments(srctest.PackageSource(t, "internal/platform/github", 10))
	advance := regexp.MustCompile(`cursor = ([\w.]+)\.EndCursor`)
	sites := advance.FindAllStringSubmatchIndex(code, -1)
	if len(sites) != 12 {
		t.Errorf("%d cursor advances, the reviewed count is 12", len(sites))
	}
	for _, m := range sites {
		pi := code[m[2]:m[3]]
		before := code[max(0, m[0]-160):m[0]]
		if !strings.Contains(before, pi+".stalled(cursor)") {
			t.Errorf("`cursor = %s.EndCursor` is not preceded by %s.stalled(cursor)", pi, pi)
		}
	}
}
