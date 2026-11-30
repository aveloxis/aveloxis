// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/advisory"
)

// Inside one re-link pass an answer or a detail the pass itself fetched is
// used again; one from before the pass is not (it may predate the change
// the pass is there for); and outside a pass a re-link uses none (review
// round 1, B2: each holder of a package asked the same questions again).
func TestRelinkPassUsesWhatItFetched(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	cache := NewOSVCache()
	cache.now = func() time.Time { return clock }
	cache.PutQuery("old-question", []string{"GHSA-old"})
	cache.PutDetail("GHSA-old", &advisory.Record{ID: "GHSA-old"})

	passStart := clock.Add(time.Minute)
	clock = passStart.Add(time.Second)
	cache.PutQuery("asked-in-the-pass", []string{"GHSA-new"})
	cache.PutDetail("GHSA-new", &advisory.Record{ID: "GHSA-new"})

	if cache.queryStoredSince("old-question", passStart) || cache.detailStoredSince("GHSA-old", passStart) {
		t.Error("an entry from before the pass counts as fetched by it")
	}
	if !cache.queryStoredSince("asked-in-the-pass", passStart) || !cache.detailStoredSince("GHSA-new", passStart) {
		t.Error("an entry the pass fetched is not used again")
	}
	// At the very instant the pass began: its own.
	if !cache.queryStoredSince("asked-in-the-pass", clock) {
		t.Error("an entry stored at the instant asked for is not at or after it")
	}
	// No pass: nothing is fresh, so a single re-link bypasses the cache as
	// it did.
	if cache.queryStoredSince("asked-in-the-pass", time.Time{}) || cache.detailStoredSince("GHSA-new", time.Time{}) {
		t.Error("with no pass an entry counts as fresh")
	}
	if cache.queryStoredSince("never-asked", passStart) || (*OSVCache)(nil).queryStoredSince("x", passStart) || (*OSVCache)(nil).detailStoredSince("x", passStart) {
		t.Error("an absent entry, or no cache, counts as fresh")
	}
	// The pass's start travels in the context, and only there.
	if got := RelinkPassStart(WithRelinkPass(context.Background(), passStart)); !got.Equal(passStart) {
		t.Errorf("the pass start read back as %v", got)
	}
	if !RelinkPassStart(context.Background()).IsZero() {
		t.Error("a context with no pass has a pass start")
	}
}
