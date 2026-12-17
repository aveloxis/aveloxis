// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package gitlab

import (
	"context"
	"net/http"
	"regexp"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// A since time that is not in UTC went into the request as it stood. In a
// zone east of UTC its offset is "+05:30", and an unescaped "+" in a query
// is a space, so the forge read a different (or unreadable) time; the two
// date-only filters sent the LOCAL calendar day, a day off for part of each
// day (0.29.334). Every since is sent in UTC.
func TestSinceIsSentInUTC(t *testing.T) {
	east := time.FixedZone("east", 5*3600+1800)
	// 01:30 on the 2nd in the east zone is 20:00 on the 1st in UTC.
	since := time.Date(2026, 3, 2, 1, 30, 0, 0, east)

	var mu sync.Mutex
	seen := map[string]string{}
	client, _ := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		for _, k := range []string{"updated_after", "after"} {
			if v := r.URL.Query().Get(k); v != "" {
				seen[k] = v
			}
		}
		mu.Unlock()
		_, _ = w.Write([]byte(`[]`))
	}))

	for range client.ListIssues(context.Background(), "g", "p", since) {
	}
	for range client.ListRepoEvents(context.Background(), "g", "p", since) {
	}
	mu.Lock()
	defer mu.Unlock()
	if got := seen["updated_after"]; got != "2026-03-01T20:00:00Z" {
		t.Errorf("updated_after = %q, want the UTC instant 2026-03-01T20:00:00Z", got)
	}
	// The events feed's `after` excludes the day it names, in the server's
	// zone, so two days before since's UTC day is asked for (0.29.337).
	if got := seen["after"]; got != "2026-02-27" {
		t.Errorf("after = %q, want 2026-02-27: two days before since's UTC day (2026-03-01)", got)
	}
}

// The class: no since is formatted into a request without .UTC(). Counts the
// sites it examined in both forge clients.
func TestNoSinceIsFormattedInItsLocalZone(t *testing.T) {
	format := regexp.MustCompile(`since(\.UTC\(\))?(?:\.AddDate\([^)]*\))?\.Format\(`)
	for dir, want := range map[string]int{"internal/platform/gitlab": 6, "internal/platform/github": 4} {
		sites := format.FindAllStringSubmatch(srctest.StripGoComments(srctest.PackageSource(t, dir, 5)), -1)
		if len(sites) != want {
			t.Errorf("%s: %d since.Format sites, the reviewed count is %d", dir, len(sites), want)
		}
		for _, m := range sites {
			if m[1] == "" {
				t.Errorf("%s: a since is formatted without .UTC()", dir)
			}
		}
	}
}
