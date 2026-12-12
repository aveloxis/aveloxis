// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package linking

import (
	"context"
	"sort"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// 0.29.241 (summary/70, 5.4): OSV leaves a withdrawn advisory out of its
// answers, so "a complete answer omitted it" has two meanings. Before a
// finding closes on that omission, the scan's caller is asked about its
// advisory: a withdrawn one keeps its finding open (its class says
// withdrawn), one that could not be read is held for a cycle, and only the
// findings a complete answer for THEIR OWN purl omitted are asked about.
func TestOmittedAdvisoriesAreCheckedBeforeTheirFindingsClose(t *testing.T) {
	asked := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	store := &fakeStore{open: []model.OpenFinding{
		{VulnID: "ADV-FIXED", Purl: "pkg:npm/a@1.0.0", Kind: "direct"},
		{VulnID: "ADV-WITHDRAWN", Purl: "pkg:npm/a@1.0.0", Kind: "direct"},
		{VulnID: "ADV-UNREAD", Purl: "pkg:npm/a@1.0.0", Kind: "direct"},
		{VulnID: "ADV-GONE", Purl: "pkg:npm/removed@1.0.0", Kind: "direct"},
		{VulnID: "ADV-INCOMPLETE", Purl: "pkg:npm/b@1.0.0", Kind: "direct"},
		{VulnID: "ADV-REPORTED", Purl: "pkg:npm/a@1.0.0", Kind: "direct"},
	}}
	var askedAbout map[string]time.Time
	calls := 0
	u := Universe{Candidates: 2, Sendable: 2,
		Targets: []Target{
			{Purl: "pkg:npm/a@1.0.0", Kind: "direct", AskedAt: asked},
			{Purl: "pkg:npm/b@1.0.0", Kind: "direct", Incomplete: true, AskedAt: asked},
		},
		OmittedCheck: func(_ context.Context, ids map[string]time.Time) (withdrawn, unread map[string]bool) {
			calls++
			askedAbout = ids
			return map[string]bool{"ADV-WITHDRAWN": true}, map[string]bool{"ADV-UNREAD": true}
		}}
	out, err := WithAnswers(context.Background(), store, 1, u, []*model.VulnerabilityRow{
		{VulnID: "ADV-REPORTED", PackagePurl: "pkg:npm/a@1.0.0", DependencyKind: "direct"}})
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("the check ran %d times, want once per pass", calls)
	}
	var ids []string
	for id, at := range askedAbout {
		ids = append(ids, id)
		if !at.Equal(asked) {
			t.Errorf("%s: asked-at %v, want the answer's %v", id, at, asked)
		}
	}
	sort.Strings(ids)
	if want := []string{"ADV-FIXED", "ADV-UNREAD", "ADV-WITHDRAWN"}; !equalStrings(ids, want) {
		t.Errorf("asked about %v, want %v: only findings a complete answer for their own purl omitted", ids, want)
	}
	kept := map[string]bool{}
	for _, k := range store.seen {
		kept[k] = true
	}
	for _, k := range []string{"ADV-WITHDRAWN|pkg:npm/a@1.0.0", "ADV-UNREAD|pkg:npm/a@1.0.0",
		"ADV-INCOMPLETE|pkg:npm/b@1.0.0", "ADV-REPORTED|pkg:npm/a@1.0.0"} {
		if !kept[k] {
			t.Errorf("%s was offered for closing", k)
		}
	}
	for _, k := range []string{"ADV-FIXED|pkg:npm/a@1.0.0", "ADV-GONE|pkg:npm/removed@1.0.0"} {
		if kept[k] {
			t.Errorf("%s was kept open: nothing says its advisory is withdrawn", k)
		}
	}
	// Held: the unread advisory and the incomplete answer. A withdrawn
	// advisory is decided, not held, and does not make the scan partial.
	if out.Held != 2 {
		t.Errorf("Held = %d, want 2", out.Held)
	}
	if out.Withdrawn != 1 {
		t.Errorf("Withdrawn = %d, want 1", out.Withdrawn)
	}
}

// With no candidate there is nothing to ask, and a caller that gives no
// check keeps the rule as it was.
func TestOmittedCheckIsNotCalledWithNothingToAsk(t *testing.T) {
	store := &fakeStore{open: []model.OpenFinding{{VulnID: "ADV-GONE", Purl: "pkg:npm/removed@1.0.0", Kind: "direct"}}}
	u := Universe{Candidates: 1, Sendable: 1, Targets: []Target{{Purl: "pkg:npm/a@1.0.0", Kind: "direct"}},
		OmittedCheck: func(context.Context, map[string]time.Time) (map[string]bool, map[string]bool) {
			t.Error("the check was called although no finding was omitted by a complete answer for its purl")
			return nil, nil
		}}
	if _, err := WithAnswers(context.Background(), store, 1, u, nil); err != nil {
		t.Fatal(err)
	}
	store = &fakeStore{open: []model.OpenFinding{{VulnID: "ADV-FIXED", Purl: "pkg:npm/a@1.0.0", Kind: "direct"}}}
	u.OmittedCheck = nil
	out, err := WithAnswers(context.Background(), store, 1, u, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(store.seen) != 0 || out.Held != 0 {
		t.Errorf("without a check: kept %v, held %d; want the finding offered for closing", store.seen, out.Held)
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
