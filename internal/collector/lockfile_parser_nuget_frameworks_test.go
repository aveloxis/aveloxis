// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// A packages.lock.json lists what NuGet resolved once for each target
// framework of the project (and once more for each runtime of a framework):
//
//	"dependencies": {
//	  ".NETFramework,Version=v4.8": { "<package>": {"type": ..., "resolved": ..., "dependencies": {...}}, ... },
//	  "net8.0":                     { ... }
//	}
//
// The frameworks need not agree. A package declares its dependencies per
// framework, so one package at one version may ask for a dependency by one
// range under one framework and by another under the next. Two frameworks
// may resolve one package to two versions. And a package the project asks
// for itself under one framework ("Direct") may come in only through
// another package under the next ("Transitive").
//
// The reader folds the frameworks into one set of packages and one set of
// edges, and it read the frameworks out of a map: where two of them gave an
// edge two ranges, the range kept was that of whichever came first, another
// one from one reading of the same file to the next.
//
// dotnet was not run for these tests, and none of the lockfiles found for
// them has two target frameworks. The fixture
// nuget-frameworks-disagree.packages.lock.json is written by hand in the form
// NuGet writes; its packages are made up.

import (
	"fmt"
	"reflect"
	"testing"
)

const nugetDisagreeFixture = "nuget-frameworks-disagree.packages.lock.json"

// nugetTimes is how often a test reads one lockfile. A reader that follows
// the order of a map gives its other answer in a few readings of every
// fifty, so that two hundred readings do not miss it.
const nugetTimes = 200

// nugetReadings parses one text many times.
func nugetReadings(t *testing.T, data []byte, times int) []*LockfileResult {
	t.Helper()
	out := make([]*LockfileResult, 0, times)
	for i := 0; i < times; i++ {
		res, err := ParseLockfile("packages.lock.json", data)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, res)
	}
	return out
}

// The fixture's package Example.Logging 2.5.0 asks for Example.Collections by
// "4.0.11" under .NETFramework,Version=v4.8 and by "4.3.0" under net8.0. It
// is one edge, and the range it carries is the one that sorts first, on
// every reading.
func TestANuGetEdgeTwoFrameworksDeclareIsReadTheSameEveryTime(t *testing.T) {
	answers := map[string]int{}
	for _, res := range nugetReadings(t, readLockFixture(t, nugetDisagreeFixture), nugetTimes) {
		answers[fmt.Sprint(edgesOf(res, "Example.Logging@2.5.0"))]++
	}
	want := fmt.Sprint([]string{"Example.Collections (4.0.11)", "Example.Net48Only (1.0.0)"})
	if len(answers) != 1 || answers[want] != nugetTimes {
		t.Errorf("%d readings of one lockfile gave the dependencies of Example.Logging as %v\n want %s every time", nugetTimes, answers, want)
	}
}

// The range kept is the one that sorts first as text, which is the rule the
// snapshot's rows follow for an edge declared twice (rowsOfLockfile): the
// reader and the rows keep the same one. "10.0.0" sorts before "9.0.0".
func TestTheRangeKeptForANuGetEdgeIsTheOneTheRowsKeep(t *testing.T) {
	for _, ranges := range [][2]string{{"4.0.11", "4.3.0"}, {"9.0.0", "10.0.0"}, {"[1.0.0, 2.0.0)", "1.0.0"}, {"", "1.0.0"}} {
		for _, order := range [][2]string{{ranges[0], ranges[1]}, {ranges[1], ranges[0]}} {
			data := []byte(fmt.Sprintf(`{"version": 1, "dependencies": {
				"net6.0": {"P": {"type": "Direct", "resolved": "1.0.0", "dependencies": {"C": %q}}},
				"net8.0": {"P": {"type": "Direct", "resolved": "1.0.0", "dependencies": {"C": %q}}}}}`, order[0], order[1]))
			rows := rowsOfLockfile(parsedLockfile{Path: "packages.lock.json", Result: &LockfileResult{Kind: "packages.lock.json", Ecosystem: "nuget",
				Edges: []LockfileEdge{
					{ParentName: "P", ParentVersion: "1.0.0", ChildName: "C", Constraint: order[0]},
					{ParentName: "P", ParentVersion: "1.0.0", ChildName: "C", Constraint: order[1]},
				}}}, map[string]bool{}, true)
			if len(rows.Edges) != 1 {
				t.Fatalf("the rows of one edge declared twice: %d", len(rows.Edges))
			}
			want := "C (" + rows.Edges[0].ChildConstraint + ")"
			for _, res := range nugetReadings(t, data, nugetTimes) {
				if got := edgesOf(res, "P@1.0.0"); !reflect.DeepEqual(got, []string{want}) {
					t.Fatalf("ranges %q then %q: the reader keeps %v, the rows keep %s", order[0], order[1], got, want)
				}
			}
		}
	}
}

// Two frameworks that resolve one package to two versions installed two
// packages, and both are entries. In the fixture: Example.Collections at
// 4.0.11 and at 4.3.0, Example.Pinned at 1.0.0 and at 2.0.0. An edge only
// one framework declares (Example.Logging to Example.Net48Only) is an edge.
// An entry with no resolved version is a project of the repository
// ("type": "Project"): no entry, and no edges from it.
func TestTwoFrameworksResolvingTwoVersionsAreTwoEntries(t *testing.T) {
	res := parseFixture(t, "packages.lock.json", nugetDisagreeFixture)
	wantLockfile(t, res,
		[]string{"Example.Collections@4.0.11", "Example.Collections@4.3.0", "Example.Conditional@3.0.0", "Example.Host@8.0.0",
			"Example.Logging@2.5.0", "Example.Net48Only@1.0.0", "Example.Pinned@1.0.0", "Example.Pinned@2.0.0"},
		[]string{"Example.Host@8.0.0 > Example.Conditional", "Example.Host@8.0.0 > Example.Pinned",
			"Example.Logging@2.5.0 > Example.Collections", "Example.Logging@2.5.0 > Example.Net48Only"}, 0)
}

// "Direct" says the project itself asks for the package under that
// framework. A package at a version is flagged direct when any framework
// says so, whichever framework is read first. In the fixture:
//
//	Example.Conditional 3.0.0   Direct under .NETFramework,Version=v4.8, Transitive under net8.0: direct
//	Example.Pinned 1.0.0        Direct under .NETFramework,Version=v4.8: direct
//	Example.Pinned 2.0.0        Transitive under net8.0, another version of it: not direct
//
// The count of direct entries the inventory keeps follows: four.
func TestANuGetPackageAnyFrameworkAsksForIsDirect(t *testing.T) {
	want := []string{"Example.Conditional@3.0.0", "Example.Host@8.0.0", "Example.Logging@2.5.0", "Example.Pinned@1.0.0"}
	for i, res := range nugetReadings(t, readLockFixture(t, nugetDisagreeFixture), nugetTimes) {
		if !res.DirectKnown {
			t.Fatal("a packages.lock.json says which packages the project asks for")
		}
		if got := directNames(res); !reflect.DeepEqual(got, want) {
			t.Fatalf("reading %d: flagged direct %v\n want %v", i+1, got, want)
		}
		inv := rowsOfLockfile(parsedLockfile{Path: "packages.lock.json", Result: res}, map[string]bool{}, true).Inventory[0]
		if inv.EntryCount != 8 || inv.DirectCount != 4 {
			t.Fatalf("reading %d: the inventory counts %d entries, %d of them direct; want 8 and 4", i+1, inv.EntryCount, inv.DirectCount)
		}
	}
}

// Every reading of one lockfile gives the same entries and the same edges
// in the same order: entries by name and then version, edges by parent, its
// version and then child.
func TestANuGetLockfileIsReadInOneOrder(t *testing.T) {
	wantEntries := []string{"Example.Collections@4.0.11", "Example.Collections@4.3.0", "Example.Conditional@3.0.0", "Example.Host@8.0.0",
		"Example.Logging@2.5.0", "Example.Net48Only@1.0.0", "Example.Pinned@1.0.0", "Example.Pinned@2.0.0"}
	wantEdges := []string{"Example.Host@8.0.0 > Example.Conditional", "Example.Host@8.0.0 > Example.Pinned",
		"Example.Logging@2.5.0 > Example.Collections", "Example.Logging@2.5.0 > Example.Net48Only"}
	for i, res := range nugetReadings(t, readLockFixture(t, nugetDisagreeFixture), nugetTimes) {
		entries, edges := []string{}, []string{}
		for _, e := range res.Entries {
			entries = append(entries, e.Name+"@"+e.Version)
		}
		for _, e := range res.Edges {
			edges = append(edges, e.ParentName+"@"+e.ParentVersion+" > "+e.ChildName)
		}
		if !reflect.DeepEqual(entries, wantEntries) {
			t.Fatalf("reading %d: entries in the order %v\n want %v", i+1, entries, wantEntries)
		}
		if !reflect.DeepEqual(edges, wantEdges) {
			t.Fatalf("reading %d: edges in the order %v\n want %v", i+1, edges, wantEdges)
		}
	}
}

// One package at two versions, each with an edge to the same child: the
// edges are ordered by the parent's version too, and each keeps its own
// range.
func TestNuGetEdgesOfTwoVersionsOfOneParentStayApart(t *testing.T) {
	data := []byte(`{"version": 1, "dependencies": {
		"net6.0": {"P": {"type": "Direct", "resolved": "2.0.0", "dependencies": {"C": "2.2.0", "B": "1.0.0"}}},
		"net8.0": {"P": {"type": "Direct", "resolved": "1.0.0", "dependencies": {"C": "1.1.0"}}}}}`)
	want := []LockfileEdge{
		{ParentName: "P", ParentVersion: "1.0.0", ChildName: "C", Constraint: "1.1.0"},
		{ParentName: "P", ParentVersion: "2.0.0", ChildName: "B", Constraint: "1.0.0"},
		{ParentName: "P", ParentVersion: "2.0.0", ChildName: "C", Constraint: "2.2.0"},
	}
	for i, res := range nugetReadings(t, data, nugetTimes) {
		if !reflect.DeepEqual(res.Edges, want) {
			t.Fatalf("reading %d: edges %v\n want %v", i+1, res.Edges, want)
		}
	}
}
