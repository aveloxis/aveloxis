// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"reflect"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
	"github.com/aveloxis/aveloxis/internal/scantarget"
)

// A re-link keeps the names of the dependencies that have no purl (review
// round 1, B1). The close reaches a finding by its stored package key, not
// by whether its dependency has a purl today, and the scan keeps a
// finding of such a name open ("we did not ask" is not "fixed", v0.28.8).
// A re-link that dropped the names closed a finding the scan keeps:
// `foo` declared as a git dependency (no purl), `foo@2.0` in a lockfile (a
// target), and an open finding at `foo@1.0` from when it was a registry
// dependency.
func TestRestrictToScopeKeepsThePurllessNames(t *testing.T) {
	in, out := "pkg:npm/foo@2.0.0", "pkg:npm/other@1.0.0"
	key, _, ok := pkgid.KeyOfPurl(in)
	if !ok {
		t.Fatal("premise: the purl has a key")
	}
	set := &scantarget.Set{
		Purls:   []string{in, out},
		Targets: map[string]model.VulnScanTarget{in: {}, out: {}},
		Dropped: []scantarget.Dropped{{Purl: out}, {Purl: in}},
		// foo has no purl in its manifest declaration; so has another
		// package the scope does not name. Both stay: preserving is the
		// safe direction, and the scoped close cannot reach the second.
		BlankPurlNames: []string{"foo", "unrelated"}, BlankPurlSkipped: 2,
	}
	restrictToScope(set, map[string]bool{key: true})
	if !reflect.DeepEqual(set.Purls, []string{in}) || len(set.Targets) != 1 || len(set.Dropped) != 1 || set.Dropped[0].Purl != in {
		t.Errorf("targets after the restriction: purls %v, %d targets, dropped %v; want the one in scope", set.Purls, len(set.Targets), set.Dropped)
	}
	if !reflect.DeepEqual(set.BlankPurlNames, []string{"foo", "unrelated"}) {
		t.Errorf("the purl-less names after the restriction: %v; want them kept, so that the re-link's close preserves their findings as the scan's does", set.BlankPurlNames)
	}
	if set.BlankPurlSkipped != 2 {
		t.Errorf("the purl-less count after the restriction: %d; want 2, kept with the names it counts", set.BlankPurlSkipped)
	}
}
