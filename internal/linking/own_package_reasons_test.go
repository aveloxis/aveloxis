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
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// Two closures that are not fixes, one for each direction a package can
// move between the repository's own packages and its dependencies:
//
//	excluded_as_own  a finding on a dependency closes because the scan now
//	                 leaves that dependency out as one of the repository's
//	                 own packages;
//	no_longer_own    a finding about one of the repository's own packages
//	                 closes because that package is no longer asked about
//	                 as the repository's own.
//
// Like every reason they label and decide nothing. These tests go through
// the linking as a scan does, with the targets the scan sent and the keys it
// left out, and read what the closing statement was handed.

// A scenario is one scan as the linking sees it: what is open, the notes,
// the scan's targets, and the findings its answers produced.
type scenario struct {
	name  string
	open  []model.OpenFinding
	notes []model.InventoryNote
	u     Universe
	rows  []reportedRow
}

// reportedRow is one finding the scan reports.
type reportedRow struct{ id, purl, kind string }

// linked is what one pass did, as the store saw it.
type linked struct {
	store *fakeStore
	out   Outcome
	err   error
}

// link runs a scenario the way the scan does: the exits that need no
// answers first, then the link with answers. ownKeys replaces the
// scenario's own-package keys, so that one scenario can be run with and
// without them.
func link(t *testing.T, sc scenario, ownKeys map[string]bool) linked {
	t.Helper()
	s := &fakeStore{open: append([]model.OpenFinding(nil), sc.open...), notes: sc.notes}
	u := sc.u
	u.OwnExcludedKeys = ownKeys
	out, asked := WithoutAnswers(context.Background(), s, 7, u)
	if !asked {
		return linked{store: s, out: out}
	}
	out, err := WithAnswers(context.Background(), s, 7, u, sc.reported())
	return linked{store: s, out: out, err: err}
}

// reported are the scenario's rows as the scan hands them to the linking,
// made anew for each pass (the linking writes dates onto them).
func (sc scenario) reported() []*model.VulnerabilityRow {
	rows := make([]*model.VulnerabilityRow, 0, len(sc.rows))
	for _, r := range sc.rows {
		rows = append(rows, &model.VulnerabilityRow{VulnID: r.id, PackagePurl: r.purl, DependencyKind: r.kind})
	}
	return rows
}

// offered are the open findings the close was not told to keep: the ones the
// closing statement may close. A finding outside a re-link's scope is not
// offered (the statement's own scope keeps it).
func (l linked) offered(sc scenario) []model.OpenFinding {
	keep := map[string]bool{}
	for _, k := range l.store.seen {
		keep[k] = true
	}
	var out []model.OpenFinding
	for _, f := range sc.open {
		if keep[f.VulnID+"|"+f.Purl] {
			continue
		}
		if sc.u.Scope != nil {
			if key, _, ok := pkgid.KeyOfPurl(f.Purl); !ok || !sc.u.Scope[key] {
				continue
			}
		}
		out = append(out, f)
	}
	return out
}

// own is the set of keys scantarget.Build gives for these (ecosystem, name)
// pairs: pkgid.Key of each.
func own(pairs ...[2]string) map[string]bool {
	out := map[string]bool{}
	for _, p := range pairs {
		out[pkgid.Key(p[0], p[1])] = true
	}
	return out
}

var longAgo = time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC)

// A build's module depended on its sibling, and the sibling had a finding at
// the build's version. The sibling now has its real name, so the scan leaves
// the dependency out. The finding closes, and it closes labelled: direct,
// transitive, and a row written before the kind was stored.
var becameOwn = scenario{
	name: "three dependencies become the repository's own packages",
	open: []model.OpenFinding{
		{VulnID: "GHSA-own", Purl: "pkg:maven/com.example/service@1.0", Kind: "direct", Ecosystem: "maven", FirstDetectedAt: longAgo},
		{VulnID: "GHSA-own-transitive", Purl: "pkg:npm/own-lib@1.0.0", Kind: "transitive", Ecosystem: "npm", FirstDetectedAt: longAgo},
		{VulnID: "GHSA-own-old-row", Purl: "pkg:pypi/my-pkg@3.0.0", Kind: "", Ecosystem: "PyPI", FirstDetectedAt: longAgo},
		{VulnID: "GHSA-gone", Purl: "pkg:npm/left-pad@1.0.0", Kind: "direct", Ecosystem: "npm", FirstDetectedAt: longAgo},
		{VulnID: "GHSA-kept", Purl: "pkg:npm/express@4.0.0", Kind: "direct", Ecosystem: "npm", FirstDetectedAt: longAgo},
	},
	u: Universe{Candidates: 2, Sendable: 2,
		Targets: []Target{
			{Purl: "pkg:npm/express@4.0.0", Kind: "direct"},
			// The module is asked about as the repository's own package.
			{Purl: "pkg:maven/com.example/service", Kind: "self"},
		},
		OwnExcludedKeys: own([2]string{"maven", "com.example:service"}, [2]string{"npm", "own-lib"}, [2]string{"pypi", "My_Pkg"}),
	},
	rows: []reportedRow{{"GHSA-kept", "pkg:npm/express@4.0.0", "direct"}},
}

func TestADependencyLeftOutAsOwnClosesLabelled(t *testing.T) {
	got := link(t, becameOwn, becameOwn.u.OwnExcludedKeys)
	if got.err != nil || got.out.Exit != Scanned || !got.out.Marked {
		t.Fatalf("outcome %+v err %v", got.out, got.err)
	}
	want := map[string]string{
		"GHSA-own|pkg:maven/com.example/service@1.0": model.ClosedExcludedAsOwn,
		"GHSA-own-transitive|pkg:npm/own-lib@1.0.0":  model.ClosedExcludedAsOwn,
		"GHSA-own-old-row|pkg:pypi/my-pkg@3.0.0":     model.ClosedExcludedAsOwn,
		// GHSA-gone: its dependency is simply no longer declared. No label.
	}
	if !reflect.DeepEqual(got.store.reasons, want) {
		t.Errorf("reasons = %v\n     want %v", got.store.reasons, want)
	}
	if !reflect.DeepEqual(got.store.seen, []string{"GHSA-kept|pkg:npm/express@4.0.0"}) {
		t.Errorf("kept open %v; want only the finding the scan reports", got.store.seen)
	}
}

// The same findings, with the packages NOT left out as own and simply no
// longer declared, close with no reason, as they always have: the reason is
// what the scan left out, never a guess from the finding.
func TestTheSameFindingsCloseUnlabelledWhenNothingWasLeftOutAsOwn(t *testing.T) {
	for name, keys := range map[string]map[string]bool{
		"no key":                       nil,
		"an empty set":                 {},
		"another package was left out": own([2]string{"maven", "com.example:other"}, [2]string{"npm", "own-lib2"}),
		// The same name in another ecosystem is another package.
		"the same name in another ecosystem": own([2]string{"npm", "com.example:service"}, [2]string{"pypi", "own-lib"}, [2]string{"npm", "my-pkg"}),
	} {
		got := link(t, becameOwn, keys)
		if got.err != nil {
			t.Fatal(got.err)
		}
		if len(got.store.reasons) != 0 {
			t.Errorf("%s: reasons = %v; want none", name, got.store.reasons)
		}
		if !reflect.DeepEqual(got.store.seen, []string{"GHSA-kept|pkg:npm/express@4.0.0"}) {
			t.Errorf("%s: kept open %v", name, got.store.seen)
		}
	}
}

// Nothing closes on an answer that is not complete, own package or not: the
// hold comes first, and a held finding takes no label.
func TestNothingClosesForAnOwnPackageReasonOnAnIncompleteAnswer(t *testing.T) {
	sc := scenario{
		open: []model.OpenFinding{
			// Left out under one spelling, while another spelling of the same
			// package is still a target, and its answer is not complete.
			{VulnID: "GHSA-other-spelling", Purl: "pkg:pypi/foo-bar@1.0", Kind: "direct", Ecosystem: "PyPI"},
			// At the very purl the own package is asked about, whose answer
			// is not complete.
			{VulnID: "GHSA-same-purl", Purl: "pkg:pypi/own", Kind: "direct", Ecosystem: "PyPI"},
			// About a package that is no longer the repository's own and is
			// now a dependency, whose answer is not complete.
			{VulnID: "GHSA-was-own", Purl: "pkg:maven/org.example/plugin", Kind: "self", Ecosystem: "maven"},
		},
		u: Universe{Candidates: 4, Sendable: 4, Targets: []Target{
			{Purl: "pkg:pypi/foo.bar@2.0", Kind: "direct", Incomplete: true},
			{Purl: "pkg:pypi/own", Kind: "self", Incomplete: true},
			{Purl: "pkg:maven/org.example/plugin@3.4.2", Kind: "direct", Incomplete: true},
			{Purl: "pkg:npm/express@4.0.0", Kind: "direct"},
		}},
	}
	got := link(t, sc, own([2]string{"pypi", "foo-bar"}, [2]string{"pypi", "own"}))
	if got.err != nil {
		t.Fatal(got.err)
	}
	seen := append([]string(nil), got.store.seen...)
	sort.Strings(seen)
	want := []string{"GHSA-other-spelling|pkg:pypi/foo-bar@1.0", "GHSA-same-purl|pkg:pypi/own", "GHSA-was-own|pkg:maven/org.example/plugin"}
	if !reflect.DeepEqual(seen, want) {
		t.Errorf("held %v, want %v", seen, want)
	}
	if len(got.store.reasons) != 0 || got.out.Held != 3 {
		t.Errorf("reasons %v, held %d; a held finding takes no label", got.store.reasons, got.out.Held)
	}
}

// A package can be left out under one spelling of its name and still be a
// target under another (the own-package list is matched by name; a PyPI
// name's "." is folded only in the key). While a dependency target of the
// finding's package remains, the package is still being checked, and the
// closure keeps the answer it has today: a version reason, or none.
func TestAPackageStillAskedAboutKeepsItsOrdinaryAnswer(t *testing.T) {
	const adv = "GHSA-1"
	keys := own([2]string{"pypi", "foo-bar"})
	for _, c := range []struct {
		name    string
		purl    string // the closing finding's
		targets []Target
		rows    []reportedRow
		want    string
	}{
		{"moved to a version the advisory does not affect: a fix, no label", "pkg:pypi/foo-bar@1.0",
			[]Target{target("pkg:pypi/foo.bar@2.0")}, nil, ""},
		{"moved to a version the advisory still affects", "pkg:pypi/foo-bar@1.0",
			[]Target{target("pkg:pypi/foo.bar@2.0")}, []reportedRow{{adv, "pkg:pypi/foo.bar@2.0", "direct"}}, model.ClosedVersionChanged},
		{"a version was worked out, and the advisory affects it", "pkg:pypi/foo-bar",
			[]Target{target("pkg:pypi/foo.bar@2.0")}, []reportedRow{{adv, "pkg:pypi/foo.bar@2.0", "direct"}}, model.ClosedSuperseded},
		{"a version was worked out, and the advisory does not affect it", "pkg:pypi/foo-bar",
			[]Target{target("pkg:pypi/foo.bar@2.0")}, nil, model.ClosedVersionDetermined},
		{"the version was lost", "pkg:pypi/foo-bar@1.0",
			[]Target{target("pkg:pypi/foo.bar")}, nil, model.ClosedVersionLost},
		{"no version before or after, another spelling: the answer omits the advisory", "pkg:pypi/foo-bar",
			[]Target{target("pkg:pypi/foo.bar")}, nil, ""},
		{"a transitive target of the package remains", "pkg:pypi/foo-bar@1.0",
			[]Target{{Purl: "pkg:pypi/foo.bar@2.0", Kind: "transitive"}}, nil, ""},
	} {
		sc := scenario{open: []model.OpenFinding{{VulnID: adv, Purl: c.purl, Kind: "direct", Ecosystem: "PyPI"}},
			u: Universe{Candidates: len(c.targets), Sendable: len(c.targets), Targets: c.targets}, rows: c.rows}
		got := link(t, sc, keys)
		if got.err != nil {
			t.Fatal(got.err)
		}
		if r := got.store.reasons[adv+"|"+c.purl]; r != c.want {
			t.Errorf("%s: reason %q, want %q", c.name, r, c.want)
		}
		// And with no dependency target of the package left, the same
		// finding is labelled: the remaining target is what decided.
		sc.u.Targets, sc.u.Candidates, sc.u.Sendable, sc.rows = []Target{target("pkg:npm/express@4.0.0")}, 1, 1, nil
		if r := link(t, sc, keys).store.reasons[adv+"|"+c.purl]; r != model.ClosedExcludedAsOwn {
			t.Errorf("%s, with no target of the package left: reason %q, want %q", c.name, r, model.ClosedExcludedAsOwn)
		}
	}
}

// A dependency declared with no version has the purl the own package is
// asked about. While that purl is a target, the finding was asked about: it
// stays open if the answer names its advisory, and if a complete answer
// omits it the finding closes on the answer, with no label. The reason is
// for a finding whose purl the scan no longer asks about.
func TestADependencyFindingWhosePurlIsStillAskedAboutIsNotLabelled(t *testing.T) {
	sc := scenario{
		open: []model.OpenFinding{
			{VulnID: "GHSA-still-named", Purl: "pkg:pypi/own", Kind: "direct", Ecosystem: "PyPI"},
			{VulnID: "GHSA-omitted", Purl: "pkg:pypi/own", Kind: "direct", Ecosystem: "PyPI"},
			// The same package at a version: that purl is asked about by
			// nothing now.
			{VulnID: "GHSA-omitted", Purl: "pkg:pypi/own@1.0", Kind: "direct", Ecosystem: "PyPI"},
		},
		u:    Universe{Candidates: 1, Sendable: 1, Targets: []Target{{Purl: "pkg:pypi/own", Kind: "self"}}},
		rows: []reportedRow{{"GHSA-still-named", "pkg:pypi/own", "self"}},
	}
	got := link(t, sc, own([2]string{"pypi", "own"}))
	if got.err != nil {
		t.Fatal(got.err)
	}
	if !reflect.DeepEqual(got.store.seen, []string{"GHSA-still-named|pkg:pypi/own"}) {
		t.Errorf("kept open %v; want the finding the answer still names", got.store.seen)
	}
	if want := map[string]string{"GHSA-omitted|pkg:pypi/own@1.0": model.ClosedExcludedAsOwn}; !reflect.DeepEqual(got.store.reasons, want) {
		t.Errorf("reasons = %v, want %v", got.store.reasons, want)
	}
}

// The other direction. A module's made-up name was the name of a real
// plugin, so the plugin's advisories were listed as the repository's own and
// the dependency on the plugin was left out. With the module's real name the
// plugin is a dependency again, the module is the repository's own, and a
// dependency on the module is left out. Nothing was fixed in either
// direction, and each closure says which it was.
var namesCorrected = scenario{
	name: "a module gets its real name: one package becomes the repository's own and another stops being it",
	open: []model.OpenFinding{
		{VulnID: "GHSA-own-module", Purl: "pkg:maven/org.keycloak/keycloak-common@26.0.0", Kind: "direct", Ecosystem: "maven",
			VersionResolution: "exact", FirstDetectedAt: longAgo, EnteredExposureAt: &longAgo},
		{VulnID: "GHSA-plugin-as-own", Purl: "pkg:maven/org.apache.maven.plugins/maven-jar-plugin", Kind: "self", Ecosystem: "maven",
			FirstDetectedAt: longAgo.Add(24 * time.Hour)},
		{VulnID: "GHSA-plugin-old-history", Purl: "pkg:maven/org.apache.maven.plugins/maven-jar-plugin", Kind: "self", Ecosystem: "maven",
			FirstDetectedAt: longAgo},
		{VulnID: "GHSA-third-party", Purl: "pkg:maven/org.jboss.logging/jboss-logging@3.5.0.Final", Kind: "direct", Ecosystem: "maven",
			FirstDetectedAt: longAgo},
	},
	u: Universe{Candidates: 4, Sendable: 4,
		Targets: []Target{
			{Purl: "pkg:maven/org.jboss.logging/jboss-logging@3.5.0.Final", Kind: "direct"},
			{Purl: "pkg:maven/org.apache.maven.plugins/maven-jar-plugin@3.4.2", Kind: "direct"},
			{Purl: "pkg:maven/org.keycloak/keycloak-common", Kind: "self"},
			{Purl: "pkg:maven/org.keycloak/keycloak-services", Kind: "self"},
		},
		OwnExcludedKeys: own([2]string{"maven", "org.keycloak:keycloak-common"}, [2]string{"maven", "org.keycloak:keycloak-services"}),
	},
	rows: []reportedRow{
		{"GHSA-third-party", "pkg:maven/org.jboss.logging/jboss-logging@3.5.0.Final", "direct"},
		// The module's advisory, now among the repository's own.
		{"GHSA-own-module", "pkg:maven/org.keycloak/keycloak-common", "self"},
		// The plugin's advisory that affects the version in use.
		{"GHSA-plugin-as-own", "pkg:maven/org.apache.maven.plugins/maven-jar-plugin@3.4.2", "direct"},
	},
}

func TestBothDirectionsCloseLabelledAndKeepTheirFirstDetection(t *testing.T) {
	s := &fakeStore{open: append([]model.OpenFinding(nil), namesCorrected.open...)}
	rows := namesCorrected.reported()
	out, err := WithAnswers(context.Background(), s, 7, namesCorrected.u, rows)
	if err != nil || out.Exit != Scanned {
		t.Fatalf("outcome %+v err %v", out, err)
	}
	want := map[string]string{
		"GHSA-own-module|pkg:maven/org.keycloak/keycloak-common@26.0.0":               model.ClosedExcludedAsOwn,
		"GHSA-plugin-as-own|pkg:maven/org.apache.maven.plugins/maven-jar-plugin":      model.ClosedNoLongerOwn,
		"GHSA-plugin-old-history|pkg:maven/org.apache.maven.plugins/maven-jar-plugin": model.ClosedNoLongerOwn,
	}
	if !reflect.DeepEqual(s.reasons, want) {
		t.Errorf("reasons = %v\n     want %v", s.reasons, want)
	}
	seen := append([]string(nil), s.seen...)
	sort.Strings(seen)
	if wantSeen := []string{
		"GHSA-own-module|pkg:maven/org.keycloak/keycloak-common",
		"GHSA-plugin-as-own|pkg:maven/org.apache.maven.plugins/maven-jar-plugin@3.4.2",
		"GHSA-third-party|pkg:maven/org.jboss.logging/jboss-logging@3.5.0.Final",
	}; !reflect.DeepEqual(seen, wantSeen) {
		t.Errorf("kept open %v\n     want %v", seen, wantSeen)
	}
	// The advisory was first seen for the package, in this repository, on
	// the earlier date: the finding that replaces a closing one keeps it,
	// across the two kinds as within one.
	byID := map[string]*model.VulnerabilityRow{}
	for _, r := range rows {
		byID[r.VulnID] = r
	}
	if own := byID["GHSA-own-module"]; !own.FirstDetectedAt.Equal(longAgo) {
		t.Errorf("the module's advisory, now the repository's own, was written with first detection %v; want the dependency finding's, %v", own.FirstDetectedAt, longAgo)
	}
	plugin := byID["GHSA-plugin-as-own"]
	if !plugin.FirstDetectedAt.Equal(longAgo.Add(24 * time.Hour)) {
		t.Errorf("the plugin's advisory, now a dependency's, was written with first detection %v; want the own-package finding's, %v", plugin.FirstDetectedAt, longAgo.Add(24*time.Hour))
	}
	// It ENTERS exposure now: an own-package finding lists what was reported
	// against the package, and was never exposure.
	if plugin.EnteredExposureCarried {
		t.Error("the plugin's finding was handed a time of entering exposure from a finding that was never exposure")
	}
	if third := byID["GHSA-third-party"]; !third.FirstDetectedAt.IsZero() {
		t.Errorf("a finding that did not move was handed a date: %v", third.FirstDetectedAt)
	}
}

// When no_longer_own applies, and when it does not: a finding about the
// repository's own package whose purl the scan no longer asks about, with no
// own-package target of the same package left.
func TestNoLongerOwn(t *testing.T) {
	const adv = "PYSEC-1"
	self := func(purl string) model.OpenFinding {
		return model.OpenFinding{VulnID: adv, Purl: purl, Kind: "self", Ecosystem: "PyPI"}
	}
	for _, c := range []struct {
		name    string
		finding model.OpenFinding
		u       Universe
		notes   []model.InventoryNote
		want    string
		closes  bool
	}{
		{"the package is no longer asked about at all", self("pkg:pypi/own"),
			Universe{Candidates: 1, Sendable: 1, Targets: []Target{target("pkg:npm/express@4.0.0")}}, nil,
			model.ClosedNoLongerOwn, true},
		{"the package is now a dependency at a version: not a version reason", self("pkg:pypi/own"),
			Universe{Candidates: 1, Sendable: 1, Targets: []Target{target("pkg:pypi/own@1.0.0")}}, nil,
			model.ClosedNoLongerOwn, true},
		{"no target at all, and the dependencies are known: nothing is the repository's own", self("pkg:pypi/own"),
			Universe{}, nil, model.ClosedNoLongerOwn, true},
		{"every target was dropped by the gate, and this package is not one of them", self("pkg:pypi/own"),
			Universe{Candidates: 1, Sendable: 0, DroppedPurls: []string{"pkg:npm//raw@1.0.0"}}, nil,
			model.ClosedNoLongerOwn, true},
		// Still the repository's own, and asked about: the answer decides.
		{"still asked about as the repository's own; the answer omits the advisory: no label", self("pkg:pypi/own"),
			Universe{Candidates: 1, Sendable: 1, Targets: []Target{{Purl: "pkg:pypi/own", Kind: "self"}}}, nil,
			"", true},
		// Its purl is asked about as a dependency with no version: asked
		// about all the same, and the answer decides.
		{"its purl is now a dependency's, with no version; the answer omits the advisory: no label", self("pkg:pypi/own"),
			Universe{Candidates: 1, Sendable: 1, Targets: []Target{target("pkg:pypi/own")}}, nil,
			"", true},
		// The same package under another spelling of its purl is still the
		// repository's own.
		{"still the repository's own under another spelling of the purl: no label", self("pkg:pypi/Own"),
			Universe{Candidates: 1, Sendable: 1, Targets: []Target{{Purl: "pkg:pypi/own", Kind: "self"}}}, nil,
			"", true},
		// The reasons that are there today keep what they label.
		{"the gate dropped its purl: unsendable", self("pkg:pypi/own"),
			Universe{Candidates: 2, Sendable: 1, Targets: []Target{target("pkg:npm/express@4.0.0")}, DroppedPurls: []string{"pkg:pypi/own"}}, nil,
			model.ClosedUnsendable, true},
		{"its name was rejected: unsendable", self("pkg:pypi/own"),
			Universe{Candidates: 1, Sendable: 1, Targets: []Target{target("pkg:npm/express@4.0.0")}},
			[]model.InventoryNote{{Kind: model.NoRowNameRejected, PackageKey: "pypi|own"}},
			model.ClosedUnsendable, true},
		{"an unused managed entry of exactly its purl: never_applied", self("pkg:pypi/own"),
			Universe{Candidates: 1, Sendable: 1, Targets: []Target{target("pkg:npm/express@4.0.0")}},
			[]model.InventoryNote{{Kind: model.NoRowManagedUnused, PackageKey: "pypi|own", Purl: "pkg:pypi/own"}},
			model.ClosedNeverApplied, true},
		{"a purl with no key is compared with nothing", model.OpenFinding{VulnID: adv, Purl: "not-a-purl", Kind: "self"},
			Universe{Candidates: 1, Sendable: 1, Targets: []Target{target("pkg:npm/express@4.0.0")}}, nil,
			"", true},
		// Nothing is known about the dependencies, and nothing is the
		// repository's own: nothing closes, so nothing is labelled.
		{"nothing known and no target: nothing closes", self("pkg:pypi/own"),
			Universe{DependenciesUnknown: true}, nil, "", false},
	} {
		// The keys left out as own are about dependencies, and change
		// nothing for an own-package finding: with and without its own.
		for _, keys := range []map[string]bool{nil, own([2]string{"pypi", "own"})} {
			got := link(t, scenario{open: []model.OpenFinding{c.finding}, notes: c.notes, u: c.u}, keys)
			if got.err != nil {
				t.Fatal(got.err)
			}
			k := c.finding.VulnID + "|" + c.finding.Purl
			if r := got.store.reasons[k]; r != c.want {
				t.Errorf("%s (keys %v): reason %q, want %q", c.name, keys, r, c.want)
			}
			if closes := contains(got.store.calls, "close") && !contains(got.store.seen, k); closes != c.closes {
				t.Errorf("%s: offered for closing = %v, want %v (calls %q, kept %v)", c.name, closes, c.closes, got.store.did(), got.store.seen)
			}
		}
	}
}

// no_longer_own is for an own-package finding alone. A dependency's finding
// whose dependency is simply gone closes with no label, whatever else the
// repository's own packages are.
func TestADependencyFindingIsNeverLabelledNoLongerOwn(t *testing.T) {
	for _, kind := range []string{"direct", "transitive", ""} {
		sc := scenario{open: []model.OpenFinding{{VulnID: "GHSA-1", Purl: "pkg:pypi/gone", Kind: kind, Ecosystem: "PyPI"}},
			u: Universe{Candidates: 1, Sendable: 1, Targets: []Target{{Purl: "pkg:pypi/own", Kind: "self"}}}}
		if got := link(t, sc, nil); len(got.store.reasons) != 0 {
			t.Errorf("kind %q: reasons = %v; want none", kind, got.store.reasons)
		}
	}
}

// Every reason keeps the findings it labels today, and excluded_as_own
// takes only what had none. Where two fit, the existing one applies: each
// has evidence of its own about the finding (a note or a dropped purl that
// names it), and none of them is a fix either.
func TestExcludedAsOwnComesAfterEveryOtherReason(t *testing.T) {
	const adv = "GHSA-1"
	unused := model.InventoryNote{Kind: model.NoRowManagedUnused, PackageManager: "maven", Name: "com.example:service",
		PackageKey: "maven|com.example:service", Purl: "pkg:maven/com.example/service@3.0"}
	for _, c := range []struct {
		name    string
		finding model.OpenFinding
		notes   []model.InventoryNote
		dropped []string
		want    string
	}{
		{"never_applied, by the note's own purl", open(adv, "pkg:maven/com.example/service@3.0", "direct", "maven"),
			[]model.InventoryNote{unused}, nil, model.ClosedNeverApplied},
		{"never_applied, by the note's key", open(adv, "pkg:maven/com.example/service", "direct", "maven"),
			[]model.InventoryNote{unused}, nil, model.ClosedNeverApplied},
		{"unsendable: the wire gate dropped the purl", open(adv, "pkg:npm/raw@1.0.0%", "direct", "npm"),
			nil, []string{"pkg:npm/raw@1.0.0%"}, model.ClosedUnsendable},
		{"unsendable: a rejected name carrying that purl", open(adv, "pkg:pypi/bad%20name@1.0", "direct", "PyPI"),
			[]model.InventoryNote{{Kind: model.NoRowNameRejected, PackageKey: "pypi|bad name", Purl: "pkg:pypi/bad%20name@1.0"}}, nil, model.ClosedUnsendable},
		{"unsendable: a rejected name of that key", open(adv, "pkg:pypi/badname@1.0", "direct", "PyPI"),
			[]model.InventoryNote{{Kind: model.NoRowNameRejected, PackageKey: "pypi|badname"}}, nil, model.ClosedUnsendable},
	} {
		// The finding's own package is among those left out, so both
		// reasons fit, and the case is about which one applies.
		key, _, ok := pkgid.KeyOfPurl(c.finding.Purl)
		if !ok {
			t.Fatalf("%s: the finding's purl has no key", c.name)
		}
		keys := map[string]bool{key: true}
		sc := scenario{open: []model.OpenFinding{c.finding}, notes: c.notes,
			u: Universe{Candidates: 1 + len(c.dropped), Sendable: 1, Targets: []Target{target("pkg:npm/express@4.0.0")}, DroppedPurls: c.dropped}}
		k := c.finding.VulnID + "|" + c.finding.Purl
		if r := link(t, sc, keys).store.reasons[k]; r != c.want {
			t.Errorf("%s: reason %q, want %q", c.name, r, c.want)
		}
		// Without the other reason's evidence the same finding is labelled
		// as left out: the case above is about the order, not the key.
		sc.notes, sc.u.DroppedPurls, sc.u.Candidates = nil, nil, 1
		if r := link(t, sc, keys).store.reasons[k]; r != model.ClosedExcludedAsOwn {
			t.Errorf("%s, without its evidence: reason %q, want %q", c.name, r, model.ClosedExcludedAsOwn)
		}
	}
}

// The exits that need no answers label too. A repository whose every
// dependency is its own package has no target; its findings close, labelled.
func TestTheExitsWithoutAnswersLabelWhatWasLeftOutAsOwn(t *testing.T) {
	keys := own([2]string{"maven", "com.example:service"})
	nothing := scenario{open: []model.OpenFinding{
		{VulnID: "GHSA-own", Purl: "pkg:maven/com.example/service@1.0", Kind: "direct", Ecosystem: "maven"},
		{VulnID: "GHSA-gone", Purl: "pkg:npm/left-pad@1.0.0", Kind: "direct", Ecosystem: "npm"},
	}}
	got := link(t, nothing, keys)
	if got.out.Exit != NothingToScan || !got.out.Marked || got.store.did() != "close,mark" {
		t.Fatalf("outcome %+v, calls %q", got.out, got.store.did())
	}
	if want := map[string]string{"GHSA-own|pkg:maven/com.example/service@1.0": model.ClosedExcludedAsOwn}; !reflect.DeepEqual(got.store.reasons, want) {
		t.Errorf("nothing to scan: reasons = %v, want %v", got.store.reasons, want)
	}

	malformed := nothing
	malformed.open = append(append([]model.OpenFinding(nil), nothing.open...),
		model.OpenFinding{VulnID: "GHSA-raw", Purl: "pkg:npm//raw@1.0.0", Kind: "direct", Ecosystem: "npm"})
	malformed.u = Universe{Candidates: 1, Sendable: 0, DroppedPurls: []string{"pkg:npm//raw@1.0.0"}}
	got = link(t, malformed, keys)
	want := map[string]string{
		"GHSA-own|pkg:maven/com.example/service@1.0": model.ClosedExcludedAsOwn,
		"GHSA-raw|pkg:npm//raw@1.0.0":                model.ClosedUnsendable,
	}
	if got.out.Exit != AllMalformed || !reflect.DeepEqual(got.store.reasons, want) {
		t.Errorf("all malformed: outcome %+v, reasons %v; want %v", got.out, got.store.reasons, want)
	}
}

// A re-link labels inside its scope, and does not look outside it.
func TestAReLinkLabelsInsideItsScope(t *testing.T) {
	sc := scenario{
		open: []model.OpenFinding{
			{VulnID: "GHSA-own", Purl: "pkg:maven/com.example/service@1.0", Kind: "direct", Ecosystem: "maven"},
			{VulnID: "GHSA-was-own", Purl: "pkg:maven/com.example/plugin", Kind: "self", Ecosystem: "maven"},
			{VulnID: "GHSA-own-elsewhere", Purl: "pkg:npm/own-lib@1.0.0", Kind: "direct", Ecosystem: "npm"},
			{VulnID: "GHSA-was-own-elsewhere", Purl: "pkg:npm/was-own", Kind: "self", Ecosystem: "npm"},
		},
		u: Universe{Candidates: 1, Sendable: 1, Targets: []Target{target("pkg:npm/a@1.0.0")},
			Scope: map[string]bool{"npm|a": true, "maven|com.example:service": true, "maven|com.example:plugin": true}},
	}
	got := link(t, sc, own([2]string{"maven", "com.example:service"}, [2]string{"npm", "own-lib"}))
	if got.err != nil {
		t.Fatal(got.err)
	}
	want := map[string]string{
		"GHSA-own|pkg:maven/com.example/service@1.0": model.ClosedExcludedAsOwn,
		"GHSA-was-own|pkg:maven/com.example/plugin":  model.ClosedNoLongerOwn,
	}
	if !reflect.DeepEqual(got.store.reasons, want) {
		t.Errorf("reasons = %v, want %v", got.store.reasons, want)
	}
	if got.out.Marked {
		t.Error("a re-link marked the repository scanned")
	}
}

// A purl that cannot be keyed is compared with nothing, and gets no label.
func TestAPurlWithNoKeyIsNotLabelledExcludedAsOwn(t *testing.T) {
	sc := scenario{open: []model.OpenFinding{{VulnID: "GHSA-1", Purl: "not-a-purl", Kind: "direct", Ecosystem: "npm"}}}
	if got := link(t, sc, map[string]bool{"": true, "not-a-purl": true, "npm|not-a-purl": true}); len(got.store.reasons) != 0 {
		t.Errorf("reasons = %v; want none", got.store.reasons)
	}
}

// First detection crosses the two kinds, as it crosses two versions: the
// same advisory, for the same package, in the same scan. The time of
// entering exposure is carried only from a finding that was exposure, which
// an own-package finding never is.
func TestFirstDetectionIsCarriedBetweenADependencyAndAnOwnPackageFinding(t *testing.T) {
	entered := longAgo.Add(time.Hour)
	closing := []model.OpenFinding{
		// A dependency's finding closes; the advisory is reported for the
		// package as the repository's own.
		{VulnID: "A", Purl: "pkg:maven/g/a@1.0", Kind: "direct", Ecosystem: "maven", VersionResolution: "exact", FirstDetectedAt: longAgo, EnteredExposureAt: &entered},
		// An own-package finding closes; the advisory is reported for the
		// package as a dependency.
		{VulnID: "B", Purl: "pkg:maven/g/b", Kind: "self", Ecosystem: "maven", FirstDetectedAt: longAgo},
		// An own-package finding closes at one spelling of its purl and is
		// reported at another.
		{VulnID: "C", Purl: "pkg:pypi/Own", Kind: "self", Ecosystem: "PyPI", FirstDetectedAt: longAgo},
		// Not carried: another advisory, another package.
		{VulnID: "D", Purl: "pkg:maven/g/d", Kind: "self", Ecosystem: "maven", FirstDetectedAt: longAgo},
	}
	nowOwn := &model.VulnerabilityRow{VulnID: "A", PackagePurl: "pkg:maven/g/a", DependencyKind: "self"}
	nowDependency := &model.VulnerabilityRow{VulnID: "B", PackagePurl: "pkg:maven/g/b@2.0", DependencyKind: "direct", VersionResolution: "exact"}
	respelled := &model.VulnerabilityRow{VulnID: "C", PackagePurl: "pkg:pypi/own", DependencyKind: "self"}
	otherAdvisory := &model.VulnerabilityRow{VulnID: "D2", PackagePurl: "pkg:maven/g/d@1.0", DependencyKind: "direct"}
	otherPackage := &model.VulnerabilityRow{VulnID: "D", PackagePurl: "pkg:maven/g/e@1.0", DependencyKind: "direct"}
	carryFirstDetection(closing, []*model.VulnerabilityRow{nowOwn, nowDependency, respelled, otherAdvisory, otherPackage})
	for name, r := range map[string]*model.VulnerabilityRow{"a dependency's finding to an own-package one": nowOwn,
		"an own-package finding to a dependency's": nowDependency, "an own-package finding to another spelling": respelled} {
		if !r.FirstDetectedAt.Equal(longAgo) {
			t.Errorf("%s: first detection %v, want the closing finding's %v", name, r.FirstDetectedAt, longAgo)
		}
	}
	if nowDependency.EnteredExposureCarried {
		t.Error("a dependency's finding took a time of entering exposure from an own-package finding, which was never exposure")
	}
	if !otherAdvisory.FirstDetectedAt.IsZero() || !otherPackage.FirstDetectedAt.IsZero() {
		t.Errorf("a date was carried to another advisory (%v) or another package (%v)", otherAdvisory.FirstDetectedAt, otherPackage.FirstDetectedAt)
	}
}
