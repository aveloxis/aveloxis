// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import "testing"

// PageStartOffset is where a page request starts in a listing: what a
// caller compares with a forge's offset limit (the GitLab events feed
// names no next page on the page that STARTS at or past its limit).
func TestPageStartOffset(t *testing.T) {
	for _, c := range []struct {
		path string
		want int
	}{
		{"/projects/1/events?sort=desc&per_page=100", 0},              // no page: the first
		{"/projects/1/events?sort=desc&per_page=100&page=1", 0},       //
		{"/projects/1/events?sort=desc&page=100&per_page=100", 9900},  // gitlab.com names page 101 here
		{"/projects/1/events?sort=desc&page=101&per_page=100", 10000}, // and no successor here
		{"/projects/1/events?per_page=20&page=501", 10000},            //
		{"/projects/1/events?page=3", -1},                             // no page size: unknown
		{"/projects/1/events", -1},                                    //
		{"/projects/1/events?per_page=x&page=2", -1},                  //
		{"/projects/1/events?per_page=100&page=0", -1},                // not a page number: unknown (parsePage's rule)
		{"/projects/1/events?per_page=100&page=x", -1},                //
	} {
		if got := PageStartOffset(c.path); got != c.want {
			t.Errorf("PageStartOffset(%q) = %d, want %d", c.path, got, c.want)
		}
	}
}
