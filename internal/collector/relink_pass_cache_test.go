// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/advisory"
)

// Inside one re-link pass an answer or a detail the pass itself asked for
// is used again; one asked before the pass is not (it may predate the change
// the pass is there for), however late it was stored; and outside a pass a
// re-link uses none (review round 1, B2: each holder of a package asked the
// same questions again; Copilot's review of PR #264: judged by the asked
// time, not the stored time).
func TestRelinkPassUsesWhatItFetched(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	cache := NewOSVCache()
	cache.now = func() time.Time { return clock }
	passStart := clock.Add(time.Minute)
	before, inPass := clock, passStart.Add(time.Second)
	// Every entry is STORED after the pass began; only the asked time differs.
	clock = passStart.Add(time.Hour)
	cache.putAnswer("old-question", []string{"GHSA-old"}, before)
	cache.putDetail("GHSA-old", &advisory.Record{ID: "GHSA-old"}, before)
	cache.putAnswer("asked-in-the-pass", []string{"GHSA-new"}, inPass)
	cache.putDetail("GHSA-new", &advisory.Record{ID: "GHSA-new"}, inPass)
	cache.putRejectedQuery("refused-in-the-pass", inPass)
	cache.putRejectedQuery("refused-before", before)
	cache.PutQuery("unknown-age", []string{"GHSA-u"})
	cache.PutDetail("GHSA-u", &advisory.Record{ID: "GHSA-u"})

	if cache.queryAskedSince("old-question", passStart) || cache.detailAskedSince("GHSA-old", passStart) || cache.queryAskedSince("refused-before", passStart) {
		t.Error("an entry asked before the pass counts as the pass's own because it was stored after the pass began")
	}
	if !cache.queryAskedSince("asked-in-the-pass", passStart) || !cache.detailAskedSince("GHSA-new", passStart) || !cache.queryAskedSince("refused-in-the-pass", passStart) {
		t.Error("an entry the pass asked for is not used again")
	}
	if cache.queryAskedSince("unknown-age", passStart) || cache.detailAskedSince("GHSA-u", passStart) {
		t.Error("an entry with no asked time counts as the pass's own")
	}
	// Asked at the very instant the pass began: its own.
	if !cache.queryAskedSince("asked-in-the-pass", inPass) || !cache.detailAskedSince("GHSA-new", inPass) {
		t.Error("an entry asked at the instant asked for is not at or after it")
	}
	// No pass: nothing is fresh, so a single re-link bypasses the cache as
	// it did.
	if cache.queryAskedSince("asked-in-the-pass", time.Time{}) || cache.detailAskedSince("GHSA-new", time.Time{}) {
		t.Error("with no pass an entry counts as fresh")
	}
	if cache.queryAskedSince("never-asked", passStart) || cache.detailAskedSince("never-asked", passStart) ||
		(*OSVCache)(nil).queryAskedSince("x", passStart) || (*OSVCache)(nil).detailAskedSince("x", passStart) {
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
