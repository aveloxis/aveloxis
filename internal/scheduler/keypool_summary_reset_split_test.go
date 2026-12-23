// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// TestResetAgreementLineSplitsEarlierAndLaterByDistance: the line's
// "earlier" count could not say whether those answers named a reset a second
// or two before the tracked one (two readings of one window) or minutes
// before it (another window). It now splits "earlier" and "later" into near
// (within two seconds of the tracked reset) and far, per bucket, keeps both
// totals under their old names, and gives the far counts per endpoint.
//
// The counts come from a real pool fed real answers, so the test covers the
// whole path from a response header to the log attribute.
func TestResetAgreementLineSplitsEarlierAndLaterByDistance(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	kp := platform.NewKeyPool([]string{"k"}, slog.New(slog.DiscardHandler))
	kp.RecordResetAgreement()
	key, release, err := kp.Acquire(t.Context(), platform.ResourceCore)
	if err != nil {
		t.Fatal(err)
	}
	release()
	w := time.Now().Add(30 * time.Minute).Truncate(time.Second).Unix()
	answer := func(path, resource string, reset int64) {
		h := http.Header{}
		h.Set("X-RateLimit-Resource", resource)
		h.Set("X-RateLimit-Remaining", "100")
		h.Set("X-RateLimit-Reset", strconv.FormatInt(reset, 10))
		kp.UpdateFromResponse(key, &http.Response{StatusCode: 200, Header: h, Request: &http.Request{URL: &url.URL{Path: path}}})
	}
	const pulls, issues, events = "/repos/o/r/pulls", "/repos/o/r/issues", "/users/x/events"
	answer(pulls, "core", w)      // nothing tracked yet
	answer(pulls, "core", w)      // equal
	answer(pulls, "core", w-1)    // earlier, near
	answer(pulls, "core", w-2)    // earlier, near: two seconds is still near
	answer(issues, "core", w-3)   // earlier, far
	answer(events, "core", w-600) // earlier, far
	answer(events, "core", w-900) // earlier, far
	// A later reset becomes the tracked one, so each step is measured from
	// the one before it.
	answer(pulls, "core", w+1)     // later, near
	answer(pulls, "core", w+3)     // later, near (two seconds on)
	answer(issues, "core", w+6)    // later, far (three seconds on)
	answer(events, "core", w+3600) // later, far
	answer("/graphql", "graphql", w)
	answer("/graphql", "graphql", w-2)   // earlier, near
	answer("/graphql", "graphql", w-120) // earlier, far
	answer("/graphql", "graphql", w+2)   // later, near

	logResetAgreement(logger, kp.DrainResetAgreement())
	var rec map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &rec); err != nil {
		t.Fatalf("one JSON line expected: %v\n%s", err, buf.String())
	}
	if rec["msg"] != "key pool reset agreement" {
		t.Fatalf("msg = %v", rec["msg"])
	}
	for bucket, want := range map[string]map[string]float64{
		"core": {"untracked": 1, "equal": 1,
			"earlier": 5, "earlier_near": 2, "earlier_far": 3,
			"later": 4, "later_near": 2, "later_far": 2},
		"graphql": {"untracked": 1, "equal": 0,
			"earlier": 2, "earlier_near": 1, "earlier_far": 1,
			"later": 1, "later_near": 1, "later_far": 0},
	} {
		got, _ := rec[bucket].(map[string]any)
		if len(got) != len(want) {
			t.Errorf("%s carries %d counts, want %d: %v", bucket, len(got), len(want), got)
		}
		for name, n := range want {
			if got[name] != n {
				t.Errorf("%s.%s = %v, want %v (all of %s: %v)", bucket, name, got[name], n, bucket, got)
			}
		}
	}
	// How near "near" is travels with the counts: they mean nothing
	// without it.
	if got, want := rec["near_within"], float64(2*time.Second); got != want {
		t.Errorf("near_within = %v, want %v (two seconds, in nanoseconds as the JSON handler writes a duration)", got, want)
	}
	// Each endpoint that disagreed keeps its two totals where they were and
	// gains its far counts after them.
	endpoints, _ := rec["disagreeing_endpoints"].(string)
	for _, want := range []string{
		"core /repos/{owner}/{repo}/pulls earlier=2 later=2 earlier_far=0 later_far=0",
		"core /repos/{owner}/{repo}/issues earlier=1 later=1 earlier_far=1 later_far=1",
		"core /users/{login}/events earlier=2 later=1 earlier_far=2 later_far=1",
		"graphql /graphql earlier=2 later=1 earlier_far=1 later_far=0",
	} {
		if !strings.Contains(endpoints, want) {
			t.Errorf("disagreeing_endpoints lacks %q:\n%s", want, endpoints)
		}
	}
}
