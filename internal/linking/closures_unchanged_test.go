// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package linking

import (
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// A reason labels a closure and never decides one. So the two own-package
// reasons must change nothing the closing statement is handed except labels,
// and among the labels they may only fill one that was empty. These tests
// compare every scenario three ways: without the keys the scan left out as
// own against with them (everything the pass decided must be equal), and
// each label against the labelling rule as it stood before the two reasons.

// decided is everything a pass did that says which findings are written,
// kept, held and closed, and whether the repository is marked: all of it
// except the labels.
type decided struct {
	exit                                             Exit
	calls                                            string
	seen, preserve                                   []string
	selfOnly                                         bool
	guard                                            model.DecisionGuard
	written                                          []model.VulnerabilityRow
	confirmed                                        []string
	closed, held, withdrawn, incomplete, unevaluable int
	marked                                           bool
	reask                                            []string
	err, closeErr                                    string
}

func (l linked) decided() decided {
	sorted := func(in []string) []string {
		out := append([]string{}, in...)
		sort.Strings(out)
		return out
	}
	d := decided{exit: l.out.Exit, calls: l.store.did(), seen: sorted(l.store.seen), preserve: sorted(l.store.preserve),
		selfOnly: l.store.selfOnly, guard: l.store.guard, confirmed: sorted(l.store.confirmed),
		closed: l.out.Closed, held: l.out.Held, withdrawn: l.out.Withdrawn, incomplete: l.out.IncompleteTargets,
		unevaluable: l.out.NotEvaluable, marked: l.out.Marked, reask: sorted(l.out.Reask),
		err: fmt.Sprint(l.err), closeErr: fmt.Sprint(l.out.CloseErr)}
	for _, v := range l.store.inserted {
		d.written = append(d.written, *v)
	}
	sort.Slice(d.written, func(i, j int) bool { return SeenKey(&d.written[i]) < SeenKey(&d.written[j]) })
	return d
}

// reasonForBefore is the labelling rule as it stood before the two
// own-package reasons, kept word for word, to compare with: every reason
// must still label what it labelled then.
func reasonForBefore(idx *reasonIndex, f model.OpenFinding) string {
	if idx.unusedPurls[f.Purl] {
		return model.ClosedNeverApplied
	}
	key, version, ok := pkgid.KeyOfPurl(f.Purl)
	if ok && f.Kind != model.DependencyKindSelf {
		noVersion := version == "" && f.Ecosystem != githubActions
		reportedAt := idx.reported[key][f.VulnID]
		switch {
		case noVersion && reportedAtAVersion(reportedAt):
			return model.ClosedSuperseded
		case version != "" && reportedAtAnother(reportedAt, version):
			return model.ClosedVersionChanged
		case noVersion && len(idx.versioned[key]) > 0:
			return model.ClosedVersionDetermined
		case version != "" && idx.versionless[key]:
			return model.ClosedVersionLost
		}
	}
	if ok && version == "" && f.Kind != model.DependencyKindSelf && idx.unusedKeys[key] &&
		!idx.versionless[key] && len(idx.versioned[key]) == 0 {
		return model.ClosedNeverApplied
	}
	if idx.dropped[f.Purl] || idx.rejectedPurls[f.Purl] || (ok && idx.rejectedKeys[key]) {
		return model.ClosedUnsendable
	}
	return ""
}

// wantOwnPackageReason is the rule for the two new labels, written from the
// scan's targets themselves and not from the index. Both are for a finding
// whose purl is not asked about. A dependency's finding is excluded_as_own
// when its package is among those left out and no dependency target of the
// package remains; an own-package finding is no_longer_own when no
// own-package target of its package remains.
func wantOwnPackageReason(f model.OpenFinding, targets []Target, ownKeys map[string]bool) string {
	key, _, ok := pkgid.KeyOfPurl(f.Purl)
	if !ok {
		return ""
	}
	dependencyTarget, ownTarget := false, false
	for _, tg := range targets {
		if tg.Purl == f.Purl {
			return ""
		}
		if tk, _, tok := pkgid.KeyOfPurl(tg.Purl); tok && tk == key {
			if tg.Kind == model.DependencyKindSelf {
				ownTarget = true
			} else {
				dependencyTarget = true
			}
		}
	}
	switch {
	case f.Kind == model.DependencyKindSelf && !ownTarget:
		return model.ClosedNoLongerOwn
	case f.Kind != model.DependencyKindSelf && ownKeys[key] && !dependencyTarget:
		return model.ClosedExcludedAsOwn
	}
	return ""
}

// compare runs a scenario without the keys and with them, and fails on any
// difference but the labels the rule allows. It returns how many closures
// took each of the two labels.
func compare(t *testing.T, sc scenario, ownKeys map[string]bool) (excluded, noLonger int) {
	t.Helper()
	without, with := link(t, sc, nil), link(t, sc, ownKeys)
	if a, b := without.decided(), with.decided(); !reflect.DeepEqual(a, b) {
		t.Fatalf("%s: the keys left out as own changed what the pass decided\nwithout: %+v\n   with: %+v", sc.name, a, b)
	}
	idx := newReasonIndex(sc.u.Targets, sc.reported(), sc.notes, sc.u.DroppedPurls)
	offered := map[string]bool{}
	closes := contains(with.store.calls, "close")
	for _, f := range with.offered(sc) {
		k := f.VulnID + "|" + f.Purl
		offered[k] = true
		if !closes {
			continue
		}
		before := reasonForBefore(idx, f)
		for _, run := range []struct {
			l    linked
			keys map[string]bool
		}{{without, nil}, {with, ownKeys}} {
			want := before
			if before == "" {
				want = wantOwnPackageReason(f, sc.u.Targets, run.keys)
			}
			if got := run.l.store.reasons[k]; got != want {
				t.Fatalf("%s: %s (kind %q, keys %v): label %q, want %q (the rule as it stood gives %q)", sc.name, k, f.Kind, run.keys, got, want, before)
			}
		}
		switch with.store.reasons[k] {
		case model.ClosedExcludedAsOwn:
			excluded++
		case model.ClosedNoLongerOwn:
			noLonger++
		}
	}
	for _, l := range []linked{without, with} {
		for k := range l.store.reasons {
			if !offered[k] {
				t.Fatalf("%s: a label was offered for %s, which is not a finding the close may close", sc.name, k)
			}
		}
	}
	return excluded, noLonger
}

// everyKey is the key of every purl a scenario mentions: with all of them
// called own, every closure is a candidate for excluded_as_own.
func everyKey(sc scenario) map[string]bool {
	out := map[string]bool{}
	add := func(purl string) {
		if key, _, ok := pkgid.KeyOfPurl(purl); ok {
			out[key] = true
		}
	}
	for _, f := range sc.open {
		add(f.Purl)
	}
	for _, tg := range sc.u.Targets {
		add(tg.Purl)
	}
	for _, p := range sc.u.DroppedPurls {
		add(p)
	}
	return out
}

// The scenarios of this package's other tests that close findings, with
// their own inputs (each names its test), and the two above.
func closingScenarios() []scenario {
	read := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	stale, fresh, newer := read.Add(-20*time.Hour), read.Add(-time.Minute), read.Add(-time.Hour)
	asked := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	unused := model.InventoryNote{Kind: model.NoRowManagedUnused, PackageManager: "maven", Name: "com.acme:unused",
		PackageKey: "maven|com.acme:unused", Purl: "pkg:maven/com.acme/unused@3.0"}
	return []scenario{
		becameOwn,
		namesCorrected,
		{name: "a lockfile appears (TestWithAnswersLabelsClosuresAndCarriesTheDate)",
			open: []model.OpenFinding{
				{VulnID: "GHSA-still", Purl: "pkg:pypi/requests", Kind: "direct", Ecosystem: "PyPI", FirstDetectedAt: longAgo},
				{VulnID: "GHSA-old", Purl: "pkg:pypi/requests", Kind: "direct", Ecosystem: "PyPI", FirstDetectedAt: longAgo},
				{VulnID: "GHSA-gone", Purl: "pkg:npm/left-pad@1.0.0", Kind: "direct", Ecosystem: "npm", FirstDetectedAt: longAgo},
				{VulnID: "GHSA-kept", Purl: "pkg:npm/express@4.0.0", Kind: "direct", Ecosystem: "npm", FirstDetectedAt: longAgo},
			},
			u: Universe{Candidates: 2, Sendable: 2, Targets: []Target{
				{Purl: "pkg:pypi/requests@2.25.0", Kind: "direct"}, {Purl: "pkg:npm/express@4.0.0", Kind: "direct"}}},
			rows: []reportedRow{{"GHSA-still", "pkg:pypi/requests@2.25.0", ""}, {"GHSA-kept", "pkg:npm/express@4.0.0", ""}}},
		{name: "every target dropped by the gate (TestTheExitsWithoutAnswersLabelTheirClosures)",
			open: []model.OpenFinding{{VulnID: "GHSA-1", Purl: "pkg:npm//raw@1.0.0", Kind: "direct", Ecosystem: "npm"}},
			u:    Universe{Candidates: 1, Sendable: 0, DroppedPurls: []string{"pkg:npm//raw@1.0.0"}}},
		{name: "an incomplete answer (TestAnIncompleteAnswerHoldsClosures)",
			open: []model.OpenFinding{
				{VulnID: "GHSA-at-rejected", Purl: "pkg:pypi/requests@2.25.0", Kind: "direct", Ecosystem: "PyPI"},
				{VulnID: "GHSA-old-purl", Purl: "pkg:pypi/requests", Kind: "direct", Ecosystem: "PyPI"},
				{VulnID: "GHSA-other-package", Purl: "pkg:npm/left-pad@1.0.0", Kind: "direct", Ecosystem: "npm"},
				{VulnID: "GHSA-answered", Purl: "pkg:npm/express@4.0.0", Kind: "direct", Ecosystem: "npm"},
			},
			u: Universe{Candidates: 2, Sendable: 2, Targets: []Target{
				{Purl: "pkg:pypi/requests@2.25.0", Kind: "direct", Incomplete: true}, {Purl: "pkg:npm/express@4.0.0", Kind: "direct"}}}},
		{name: "a self target's incomplete answer (TestASelfTargetsIncompleteAnswerHoldsOnlyItsOwnFindings)",
			open: []model.OpenFinding{
				{VulnID: "GHSA-self", Purl: "pkg:pypi/own", Kind: "self", Ecosystem: "PyPI"},
				{VulnID: "GHSA-dep", Purl: "pkg:pypi/own@1.0", Kind: "direct", Ecosystem: "PyPI"},
			},
			u: Universe{Candidates: 2, Sendable: 2, Targets: []Target{
				{Purl: "pkg:pypi/own", Kind: "self", Incomplete: true}, {Purl: "pkg:npm/express@4.0.0", Kind: "direct"}}}},
		{name: "nothing answered (TestNothingAnsweredDoesNotMark)",
			open: []model.OpenFinding{
				{VulnID: "GHSA-1", Purl: "pkg:maven/g/a@1", Kind: "direct", Ecosystem: "maven"},
				{VulnID: "GHSA-gone", Purl: "pkg:npm/left-pad@1.0.0", Kind: "direct", Ecosystem: "npm"},
			},
			u: Universe{Candidates: 1, Sendable: 1, Targets: []Target{{Purl: "pkg:maven/g/a@1", Kind: "direct", Incomplete: true}}}},
		{name: "an advisory that could not be evaluated (TestANotEvaluableAdvisoryHoldsItsFinding)",
			open: []model.OpenFinding{
				{VulnID: "GHSA-x", Purl: "pkg:githubactions/o/a@v4", Kind: "direct", Ecosystem: "githubactions"},
				{VulnID: "GHSA-x", Purl: "pkg:githubactions/o/a@v3", Kind: "direct", Ecosystem: "githubactions"},
				{VulnID: "GHSA-other", Purl: "pkg:githubactions/o/a@v4", Kind: "direct", Ecosystem: "githubactions"},
				{VulnID: "GHSA-x", Purl: "pkg:githubactions/o/b@v1", Kind: "direct", Ecosystem: "githubactions"},
			},
			u: Universe{Candidates: 1, Sendable: 1,
				Targets:      []Target{{Purl: "pkg:githubactions/o/a@v4", Kind: "direct"}},
				NotEvaluable: []Pair{{VulnID: "GHSA-x", Purl: "pkg:githubactions/o/a@v4"}}}},
		{name: "the decision guards (TestDecisionGuardStampsRowsAndReportsTheReask)",
			open: []model.OpenFinding{
				{VulnID: "GHSA-silent", Purl: "pkg:pypi/requests@2.0", Kind: "direct", Ecosystem: "PyPI", DecidedAskedAt: &newer},
				{VulnID: "GHSA-fine", Purl: "pkg:npm/lodash@1.0.0", Kind: "direct", Ecosystem: "npm", DecidedAskedAt: &newer},
				{VulnID: "GHSA-held", Purl: "pkg:npm/cut@1.0.0", Kind: "direct", Ecosystem: "npm", DecidedAskedAt: &newer},
			},
			u: Universe{Candidates: 4, Sendable: 4, TargetsReadAt: read, Targets: []Target{
				{Purl: "pkg:npm/express@4.0.0", Kind: "direct", AskedAt: stale},
				{Purl: "pkg:pypi/requests@2.0", Kind: "direct", AskedAt: stale},
				{Purl: "pkg:npm/lodash@1.0.0", Kind: "direct", AskedAt: fresh},
				{Purl: "pkg:npm/cut@1.0.0", Kind: "direct", AskedAt: stale, Incomplete: true},
			}},
			rows: []reportedRow{{"GHSA-reported", "pkg:npm/express@4.0.0", ""}}},
		{name: "only rejected names (TestOnlyRejectedNamesIsNotScannedClean)",
			notes: []model.InventoryNote{{Kind: model.NoRowNameRejected, PackageManager: "pypi", Name: "bad name", PackageKey: "pypi|bad name"}},
			open:  []model.OpenFinding{{VulnID: "GHSA-1", Purl: "pkg:pypi/bad%20name", Kind: "direct", Ecosystem: "PyPI"}}},
		{name: "omitted advisories are checked (TestOmittedAdvisoriesAreCheckedBeforeTheirFindingsClose)",
			open: []model.OpenFinding{
				{VulnID: "ADV-FIXED", Purl: "pkg:npm/a@1.0.0", Kind: "direct"},
				{VulnID: "ADV-WITHDRAWN", Purl: "pkg:npm/a@1.0.0", Kind: "direct"},
				{VulnID: "ADV-UNREAD", Purl: "pkg:npm/a@1.0.0", Kind: "direct"},
				{VulnID: "ADV-GONE", Purl: "pkg:npm/removed@1.0.0", Kind: "direct"},
				{VulnID: "ADV-INCOMPLETE", Purl: "pkg:npm/b@1.0.0", Kind: "direct"},
				{VulnID: "ADV-REPORTED", Purl: "pkg:npm/a@1.0.0", Kind: "direct"},
			},
			u: Universe{Candidates: 2, Sendable: 2,
				Targets: []Target{
					{Purl: "pkg:npm/a@1.0.0", Kind: "direct", AskedAt: asked},
					{Purl: "pkg:npm/b@1.0.0", Kind: "direct", Incomplete: true, AskedAt: asked},
				},
				OmittedCheck: func(context.Context, map[string]time.Time) (withdrawn, unread map[string]bool) {
					return map[string]bool{"ADV-WITHDRAWN": true}, map[string]bool{"ADV-UNREAD": true}
				}},
			rows: []reportedRow{{"ADV-REPORTED", "pkg:npm/a@1.0.0", "direct"}}},
		{name: "a re-link (TestReLinkActsOnlyInsideItsScope)",
			open: []model.OpenFinding{
				{VulnID: "ADV-OLD", Purl: "pkg:npm/a@1.0.0", Kind: "direct"},
				{VulnID: "ADV-SAME", Purl: "pkg:npm/a@1.0.0", Kind: "direct"},
				{VulnID: "ADV-ELSEWHERE", Purl: "pkg:npm/b@2.0.0", Kind: "direct"},
				{VulnID: "ADV-NOPURL", Purl: "", Kind: "direct"},
			},
			u: Universe{Candidates: 1, Sendable: 1,
				Targets: []Target{{Purl: "pkg:npm/a@1.0.0", Kind: "direct", AskedAt: asked}},
				Scope:   map[string]bool{"npm|a": true}},
			rows: []reportedRow{{"ADV-SAME", "pkg:npm/a@1.0.0", "direct"}, {"ADV-NEW", "pkg:npm/a@1.0.0", "direct"}}},
		{name: "an unused managed entry, by its purl and by its key (TestReasonNeverApplied)",
			notes: []model.InventoryNote{unused},
			open: []model.OpenFinding{
				{VulnID: "GHSA-1", Purl: "pkg:maven/com.acme/unused@3.0", Kind: "direct", Ecosystem: "maven"},
				{VulnID: "GHSA-1", Purl: "pkg:maven/com.acme/unused", Kind: "direct", Ecosystem: "maven"},
				{VulnID: "GHSA-1", Purl: "pkg:maven/com.acme/unused@2.0", Kind: "direct", Ecosystem: "maven"},
				{VulnID: "GHSA-1", Purl: "pkg:maven/com.acme/other@3.0", Kind: "direct", Ecosystem: "maven"},
			},
			u: Universe{Candidates: 1, Sendable: 1, Targets: []Target{target("pkg:npm/express@4.0.0")}}},
		{name: "nothing known, an own package asked about (TestNothingKnownWithAnOwnPackageClosesOnlyOwnPackageFindings)",
			open: []model.OpenFinding{
				{VulnID: "PYSEC-0", Purl: "pkg:pypi/own", Kind: "self", Ecosystem: "PyPI"},
				{VulnID: "PYSEC-9", Purl: "pkg:pypi/was-own", Kind: "self", Ecosystem: "PyPI"},
				{VulnID: "GHSA-dep", Purl: "pkg:pypi/dep@1.0", Kind: "direct", Ecosystem: "PyPI"},
			},
			u:    Universe{Candidates: 1, Sendable: 1, DependenciesUnknown: true, Targets: []Target{{Purl: "pkg:pypi/own", Kind: "self"}}},
			rows: []reportedRow{{"PYSEC-1", "pkg:pypi/own", "self"}}},
		{name: "a dependency with no purl keeps its findings (TestScannedWritesThenClosesTheAbsentThenMarks)",
			open: []model.OpenFinding{{VulnID: "GHSA-0", Purl: "pkg:npm/gone@1", Kind: "direct", Ecosystem: "npm"}},
			u: Universe{Candidates: 2, Sendable: 2, UnsendableNames: []string{"mkl"},
				Targets: []Target{target("pkg:npm/a@1"), target("pkg:npm/b@2")}},
			rows: []reportedRow{{"GHSA-1", "pkg:npm/a@1", ""}, {"GHSA-2", "pkg:npm/a@1", ""}, {"GHSA-1", "pkg:npm/b@2", ""}}},
	}
}

func TestTheOwnPackageReasonsChangeNoClosure(t *testing.T) {
	excluded, noLonger := 0, 0
	for _, sc := range closingScenarios() {
		for _, keys := range []map[string]bool{sc.u.OwnExcludedKeys, everyKey(sc), {}} {
			e, n := compare(t, sc, keys)
			excluded, noLonger = excluded+e, noLonger+n
		}
	}
	// The comparison must have seen each label given, or it compared
	// nothing.
	if excluded < 10 || noLonger < 3 {
		t.Errorf("%d closures labelled excluded_as_own and %d no_longer_own over every scenario; the comparison is not exercising the rules", excluded, noLonger)
	}
}

// The same comparison over worlds made at random: a few packages, some at
// two spellings of one key, at no version and at two; targets of every kind,
// complete or not; findings of every kind, open and reported; notes, dropped
// purls, advisories that could not be evaluated, a withdrawn-advisory check,
// a re-link's scope, an unknown inventory, and any subset of the keys called
// own. The seed is fixed: a failure names its world.
func TestTheOwnPackageReasonsChangeNoClosureInRandomWorlds(t *testing.T) {
	r := rand.New(rand.NewSource(20261222))
	excluded, noLonger := 0, 0
	for i := 0; i < 6000; i++ {
		sc, keys := randomWorld(r, i)
		e, n := compare(t, sc, keys)
		excluded, noLonger = excluded+e, noLonger+n
	}
	if excluded < 300 || noLonger < 300 {
		t.Errorf("%d closures labelled excluded_as_own and %d no_longer_own in 6000 worlds; the worlds do not exercise the rules", excluded, noLonger)
	}
}

type worldPackage struct{ purlType, name, ecosystem string }

var (
	worldPackages = []worldPackage{
		{"npm", "a", "npm"}, {"npm", "b", "npm"}, {"pypi", "own", "PyPI"}, {"pypi", "Own", "PyPI"}, // one key, two spellings of the purl
		{"pypi", "foo-bar", "PyPI"}, {"pypi", "foo.bar", "PyPI"}, // and again
		{"maven", "com.example/service", "maven"}, {"githubactions", "o/act", "githubactions"},
	}
	worldVersions   = []string{"", "1.0", "2.0"}
	worldAdvisories = []string{"A1", "A2", "A3"}
)

func (p worldPackage) purl(version string) string {
	if version == "" {
		return "pkg:" + p.purlType + "/" + p.name
	}
	return "pkg:" + p.purlType + "/" + p.name + "@" + version
}

func randomWorld(r *rand.Rand, n int) (scenario, map[string]bool) {
	asked := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	sc := scenario{name: fmt.Sprintf("random world %d", n)}
	one := func(in int) bool { return r.Intn(in) == 0 }
	isTarget := map[string]bool{}
	for _, p := range worldPackages {
		for _, v := range worldVersions {
			if !one(4) {
				continue
			}
			kinds := []string{model.DependencyKindDirect, model.DependencyKindTransitive}
			if v == "" {
				kinds = append(kinds, model.DependencyKindSelf, model.DependencyKindSelf)
			}
			tg := Target{Purl: p.purl(v), Kind: kinds[r.Intn(len(kinds))], Incomplete: one(5), AskedAt: asked}
			sc.u.Targets = append(sc.u.Targets, tg)
			isTarget[tg.Purl] = true
			for _, adv := range worldAdvisories {
				if one(3) {
					sc.rows = append(sc.rows, reportedRow{adv, tg.Purl, tg.Kind})
				}
			}
		}
	}
	for _, adv := range worldAdvisories {
		for _, p := range worldPackages {
			for _, v := range worldVersions {
				if !one(5) {
					continue
				}
				kinds := []string{model.DependencyKindDirect, model.DependencyKindTransitive, ""}
				if v == "" {
					kinds = append(kinds, model.DependencyKindSelf, model.DependencyKindSelf, model.DependencyKindSelf)
				}
				sc.open = append(sc.open, model.OpenFinding{VulnID: adv, Purl: p.purl(v), Kind: kinds[r.Intn(len(kinds))],
					Ecosystem: p.ecosystem, FirstDetectedAt: longAgo})
			}
		}
	}
	if one(20) {
		sc.open = append(sc.open, model.OpenFinding{VulnID: "A1", Purl: "not-a-purl", Kind: model.DependencyKindDirect, Ecosystem: "npm"})
	}
	for i := r.Intn(3); i > 0 && one(2); i-- {
		p := worldPackages[r.Intn(len(worldPackages))]
		kinds := []string{model.NoRowManagedUnused, model.NoRowNameRejected, model.NoRowNonRegistry}
		note := model.InventoryNote{Kind: kinds[r.Intn(len(kinds))], PackageManager: p.purlType, Name: p.name}
		if one(2) {
			note.Purl = p.purl(worldVersions[r.Intn(len(worldVersions))])
		}
		if key, _, ok := pkgid.KeyOfPurl(p.purl("")); ok && one(2) {
			note.PackageKey = key
		}
		sc.notes = append(sc.notes, note)
	}
	if p := worldPackages[r.Intn(len(worldPackages))].purl(worldVersions[r.Intn(len(worldVersions))]); one(4) && !isTarget[p] {
		sc.u.DroppedPurls = append(sc.u.DroppedPurls, p)
	}
	if len(sc.u.Targets) > 0 && one(6) {
		sc.u.NotEvaluable = []Pair{{VulnID: worldAdvisories[r.Intn(len(worldAdvisories))], Purl: sc.u.Targets[r.Intn(len(sc.u.Targets))].Purl}}
	}
	if one(8) {
		sc.u.UnsendableNames = []string{"mkl"}
	}
	sc.u.DependenciesUnknown = one(10)
	sc.u.TargetsReadAt = asked
	keys, scope := map[string]bool{}, map[string]bool{}
	for _, p := range worldPackages {
		key, _, _ := pkgid.KeyOfPurl(p.purl(""))
		if one(2) {
			keys[key] = true
		}
		if one(2) {
			scope[key] = true
		}
	}
	// A re-link always has targets: the exits that need no answers are a
	// scan's.
	if len(sc.u.Targets) > 0 && one(5) {
		sc.u.Scope = scope
	}
	if one(4) {
		sc.u.OmittedCheck = func(context.Context, map[string]time.Time) (withdrawn, unread map[string]bool) {
			return map[string]bool{"A1": true}, map[string]bool{"A2": true}
		}
	}
	sc.u.Candidates, sc.u.Sendable = len(sc.u.Targets)+len(sc.u.DroppedPurls), len(sc.u.Targets)
	return sc, keys
}
