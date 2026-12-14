// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package linking

import (
	"context"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// 0.29.245 (summary/70, 5.5): a re-link is linking over the packages a
// changed advisory names, and nothing else of the repository. It closes
// only inside that scope, it never marks the repository scanned, and a
// finding it finds present and unchanged is confirmed, not written.
func TestReLinkActsOnlyInsideItsScope(t *testing.T) {
	asked := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	store := &fakeStore{open: []model.OpenFinding{
		// In scope, no longer reported: closes.
		{VulnID: "ADV-OLD", Purl: "pkg:npm/a@1.0.0", Kind: "direct"},
		// In scope, reported again, nothing about it changed: confirmed.
		{VulnID: "ADV-SAME", Purl: "pkg:npm/a@1.0.0", Kind: "direct", FixedVersion: "1.2.0", VersionResolution: "locked", DependencyScope: "runtime"},
		// In scope, reported again with another fixed version: written.
		{VulnID: "ADV-FIX", Purl: "pkg:npm/a@1.0.0", Kind: "direct", FixedVersion: "", VersionResolution: "locked", DependencyScope: "runtime"},
		// Another package of the repository: not this re-link's business.
		{VulnID: "ADV-ELSEWHERE", Purl: "pkg:npm/b@2.0.0", Kind: "direct"},
		// A finding with no purl: never touched by a re-link.
		{VulnID: "ADV-NOPURL", Purl: "", Kind: "direct"},
	}}
	u := Universe{Candidates: 1, Sendable: 1,
		Targets: []Target{{Purl: "pkg:npm/a@1.0.0", Kind: "direct", AskedAt: asked}},
		Scope:   map[string]bool{"npm|a": true}}
	row := func(id, fixed string) *model.VulnerabilityRow {
		return &model.VulnerabilityRow{VulnID: id, PackagePurl: "pkg:npm/a@1.0.0", DependencyKind: "direct",
			VersionResolution: "locked", FixedVersion: fixed}
	}
	out, err := WithAnswers(context.Background(), store, 1, u,
		[]*model.VulnerabilityRow{row("ADV-SAME", "1.2.0"), row("ADV-FIX", "1.3.0"), row("ADV-NEW", "")})
	if err != nil {
		t.Fatal(err)
	}
	var written []string
	for _, v := range store.inserted {
		written = append(written, v.VulnID)
	}
	sort.Strings(written)
	if want := []string{"ADV-FIX", "ADV-NEW"}; !reflect.DeepEqual(written, want) {
		t.Errorf("written %v, want %v: an unchanged finding is not written (it would move last_seen_at and stamp every holder on every pass)", written, want)
	}
	if want := []string{"ADV-SAME|pkg:npm/a@1.0.0"}; !reflect.DeepEqual(store.confirmed, want) {
		t.Errorf("confirmed %v, want %v", store.confirmed, want)
	}
	if out.Written != 2 || out.Confirmed != 1 {
		t.Errorf("outcome written %d confirmed %d, want 2 and 1", out.Written, out.Confirmed)
	}
	if !reflect.DeepEqual(store.guard.ScopeKeys, []string{"npm|a"}) {
		t.Errorf("the close was given scope %v, want the re-link's package", store.guard.ScopeKeys)
	}
	kept := map[string]bool{}
	for _, k := range store.seen {
		kept[k] = true
	}
	if kept["ADV-OLD|pkg:npm/a@1.0.0"] {
		t.Error("the in-scope finding the answer omits was kept open")
	}
	if out.Marked || store.did() != "insert,confirm,close" {
		t.Errorf("marked %v, store calls %q; a re-link is not a scan: it never marks, and it writes, confirms, then closes", out.Marked, store.did())
	}
	if out.Held != 0 {
		t.Errorf("Held = %d: findings outside the scope are not held, they are not looked at", out.Held)
	}
}

// A re-link whose every reported finding is unchanged writes nothing at
// all: no insert, so no stamp.
func TestReLinkOfUnchangedFindingsWritesNothing(t *testing.T) {
	asked := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	store := &fakeStore{open: []model.OpenFinding{
		{VulnID: "ADV-SAME", Purl: "pkg:npm/a@1.0.0", Kind: "direct", VersionResolution: "locked", DeclaredRequirement: "^1.0.0", DependencyScope: "runtime"}}}
	u := Universe{Candidates: 1, Sendable: 1, Targets: []Target{{Purl: "pkg:npm/a@1.0.0", Kind: "direct", AskedAt: asked}},
		Scope: map[string]bool{"npm|a": true}}
	base := model.VulnerabilityRow{VulnID: "ADV-SAME", PackagePurl: "pkg:npm/a@1.0.0", DependencyKind: "direct",
		VersionResolution: "locked", DeclaredRequirement: "^1.0.0", DependencyScope: "runtime"}
	same := base
	if _, err := WithAnswers(context.Background(), store, 1, u, []*model.VulnerabilityRow{&same}); err != nil {
		t.Fatal(err)
	}
	if store.did() != "confirm,close" {
		t.Errorf("store calls %q, want a confirmation and the scoped close only", store.did())
	}
	// Each field the row carries makes it changed.
	for name, mut := range map[string]func(*model.VulnerabilityRow){
		"fixed version":        func(v *model.VulnerabilityRow) { v.FixedVersion = "1.2.0" },
		"introduced version":   func(v *model.VulnerabilityRow) { v.IntroducedVersion = "0.5.0" },
		"declared requirement": func(v *model.VulnerabilityRow) { v.DeclaredRequirement = "^1.1.0" },
		"version resolution":   func(v *model.VulnerabilityRow) { v.VersionResolution = "range-floor" },
		"dependency kind":      func(v *model.VulnerabilityRow) { v.DependencyKind = "transitive" },
		"dependency scope":     func(v *model.VulnerabilityRow) { v.DependencyScope = "dev" },
	} {
		store.calls, store.inserted = nil, nil
		changed := base
		mut(&changed)
		if _, err := WithAnswers(context.Background(), store, 1, u, []*model.VulnerabilityRow{&changed}); err != nil {
			t.Fatal(err)
		}
		if len(store.inserted) != 1 {
			t.Errorf("a finding whose %s changed was not written (calls %q)", name, store.did())
		}
	}
	// Outside a re-link nothing is ever confirmed: a scan writes every
	// finding it reports, which is what moves last_seen_at.
	store.calls, store.inserted = nil, nil
	u.Scope = nil
	same = base
	if _, err := WithAnswers(context.Background(), store, 1, u, []*model.VulnerabilityRow{&same}); err != nil {
		t.Fatal(err)
	}
	if len(store.inserted) != 1 || store.did() != "insert,close,mark" {
		t.Errorf("a scan: calls %q, written %d; want the finding written and the repository marked", store.did(), len(store.inserted))
	}
}
