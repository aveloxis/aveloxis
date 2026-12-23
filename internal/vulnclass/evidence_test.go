// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package vulnclass

import (
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The evidence grade (summary/70, 8.2): how sure the version behind an
// exposure finding is. One rule, sent by the API, so no client works it out
// in its own words.
func TestEvidence(t *testing.T) {
	now := time.Now()
	row := func(resolution, ecosystem, kind string) *model.VulnerabilityRow {
		return &model.VulnerabilityRow{VersionResolution: resolution, Ecosystem: ecosystem, DependencyKind: kind}
	}
	for _, c := range []struct {
		what string
		v    *model.VulnerabilityRow
		want string
	}{
		{"a locked version", row("locked", "npm", "direct"), EvidenceInUse},
		{"an exact declaration", row("exact", "pypi", "direct"), EvidenceInUse},
		{"a managed version", row("managed", "maven", "direct"), EvidenceInUse},
		{"a range's floor", row("range-floor", "npm", "direct"), EvidenceLowestAllowed},
		{"a bounded range", row("bounded-range", "npm", "transitive"), EvidenceLowestAllowed},
		{"a floating Actions ref", row("unpinned", "githubactions", "direct"), EvidenceFloatingRef},
		{"a row from before the resolution was stored", row("", "npm", "direct"), EvidenceNotClassified},
		{"a value this release does not know", row("something-new", "npm", "direct"), EvidenceNotClassified},
		// Only an exposure finding has a grade.
		{"a version that is not determined", row("unpinned", "npm", "direct"), ""},
		{"the repository's own package", row("locked", "npm", "self"), ""},
		{"a closed finding", func() *model.VulnerabilityRow { v := row("locked", "npm", "direct"); v.ResolvedAt = &now; return v }(), ""},
	} {
		if got := Evidence(c.v); got != c.want {
			t.Errorf("%s: evidence %q, want %q", c.what, got, c.want)
		}
	}
}

// The reasons a finding closes that are not a fix, each with the count key
// the API sends it under and its one wording. Every reason the model
// defines is here: a reason added without a wording fails.
func TestClosedReasonsAreComplete(t *testing.T) {
	want := []string{model.ClosedSuperseded, model.ClosedVersionDetermined, model.ClosedVersionLost,
		model.ClosedVersionChanged, model.ClosedNeverApplied, model.ClosedUnsendable,
		model.ClosedExcludedAsOwn, model.ClosedNoLongerOwn}
	if len(ClosedReasons) != len(want) {
		t.Fatalf("ClosedReasons = %v; want the model's %d reasons", ClosedReasons, len(want))
	}
	seen := map[string]bool{}
	for i, r := range ClosedReasons {
		if r != want[i] {
			t.Errorf("ClosedReasons[%d] = %q, want %q", i, r, want[i])
		}
		w := ClosedReasonWording(r)
		if w == "" || seen[w] {
			t.Errorf("reason %q has no wording of its own (%q)", r, w)
		}
		seen[w] = true
		if ResolvedCountKey(r) != "resolved_"+r {
			t.Errorf("count key for %q = %q", r, ResolvedCountKey(r))
		}
	}
	// No reason is "resolved": none of these closures is a fix.
	for w := range seen {
		if w == "resolved" || w == "Resolved" || w == "fixed" {
			t.Errorf("a reasoned closure is worded %q", w)
		}
	}
	if ResolvedCountKey("") != ResolvedUnlabelledKey || ResolvedCountKey("a-reason-from-a-later-release") != ResolvedOtherReasonKey || ResolvedOtherReasonKey != "resolved_other_reason" {
		t.Errorf("keys: %q, %q", ResolvedCountKey(""), ResolvedCountKey("a-reason-from-a-later-release"))
	}
	if ClosedReasonWording("a-reason-from-a-later-release") == "" {
		t.Error("an unknown reason has no wording: it must never read as resolved")
	}
}

// The list above is written by hand. This one is read from the model's
// source: every Closed... constant the model defines is a reason, and a
// reason added there and not listed here would be stored by nothing (the
// store accepts the reasons of this list), counted under "other reason" and
// worded "closed for a reason this version does not name".
func TestEveryClosedReasonTheModelDefinesIsListed(t *testing.T) {
	defined := map[string]string{} // value -> constant
	for _, src := range srctest.PackageFiles(t, "internal/model", 5) {
		for name, value := range srctest.PackageValues(t, srctest.StripGoComments(src)) {
			if !strings.HasPrefix(name, "Closed") {
				continue
			}
			v, err := strconv.Unquote(value)
			if err != nil {
				t.Fatalf("model.%s = %s is not a string literal: this test reads the reasons as written", name, value)
			}
			defined[v] = name
		}
	}
	// The eight of 0.30.4; fewer means the constants were moved or renamed
	// and this test reads nothing.
	if len(defined) < 8 {
		t.Fatalf("read %d Closed... constants from internal/model (%v); want at least the 8 reasons", len(defined), defined)
	}
	listed := map[string]bool{}
	for _, r := range ClosedReasons {
		listed[r] = true
		if _, ok := defined[r]; !ok {
			t.Errorf("ClosedReasons lists %q, which is not a Closed... constant of the model", r)
		}
	}
	var missing []string
	for v, name := range defined {
		if !listed[v] {
			missing = append(missing, name+" ("+v+")")
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("the model defines reasons that ClosedReasons does not list: %v", missing)
	}
}

// The two own-package reasons, in the words every surface shows. Each says
// that the finding closed and why, and neither says that anything was
// fixed.
func TestTheOwnPackageReasonsAreWorded(t *testing.T) {
	for reason, want := range map[string]string{
		model.ClosedExcludedAsOwn: "closed: its package is one of the repository's own",
		model.ClosedNoLongerOwn:   "closed: its package is no longer one of the repository's own",
	} {
		if got := ClosedReasonWording(reason); got != want {
			t.Errorf("wording of %q = %q, want %q", reason, got, want)
		}
		if got, want := ResolvedCountKey(reason), "resolved_"+reason; got != want {
			t.Errorf("count key of %q = %q, want %q", reason, got, want)
		}
	}
	for _, r := range ClosedReasons {
		if w := strings.ToLower(ClosedReasonWording(r)); strings.Contains(w, "resolved") || strings.Contains(w, "fixed") {
			t.Errorf("the wording of %q, %q, reads as a fix", r, w)
		}
	}
}
