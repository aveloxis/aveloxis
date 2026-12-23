// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// One package may be in a lockfile more than once at one version: npm
// installs it at two locations when two parts of the tree cannot share a
// copy. The snapshot stores a package once for each name and version
// (rowsOfLockfile), so the entries are merged into one row, and what the row
// says must not depend on which entry was read first: a package-lock.json is
// read out of a map, in another order every time.

import (
	"fmt"
	"reflect"
	"sort"
	"testing"
)

// rowLines are the rows of one parsed lockfile, as text, in order.
func rowLines(pl parsedLockfile) []string {
	rows := rowsOfLockfile(pl, map[string]bool{}, true)
	var out []string
	for _, p := range rows.Packages {
		out = append(out, fmt.Sprintf("package %s@%s scope=%q namespace=%q", p.PackageName, p.ResolvedVersion, p.Scope, p.Namespace))
	}
	for _, e := range rows.Edges {
		out = append(out, fmt.Sprintf("edge %s@%s > %s (%s)", e.ParentName, e.ParentVersion, e.ChildName, e.ChildConstraint))
	}
	sort.Strings(out)
	return out
}

// npm's documentation of the lockfile says of an entry's flags: "If the
// package is strictly part of the devDependencies tree, then dev will be
// true." A package installed once for a development dependency and once for
// a dependency the project ships is not strictly part of that tree: it is a
// runtime dependency, whichever location is read first.
//
// The lockfile is in the form npm writes (lockfile version 3); it is not
// npm's own output. npm nests a second copy of a version where another
// version holds the place above it:
//
//	shared 1.0.0    under ships (which the project ships) and under
//	                other-tool (flagged dev): a runtime dependency
//	shared 2.0.0    once, flagged dev
//	dev-only 2.0.0  under tool and under other-tool, both flagged dev
//	dev-only 3.0.0  once, for ships
func TestAPackageInstalledForDevelopmentAndForRuntimeIsARuntimeDependency(t *testing.T) {
	const lock = `{"name": "app", "lockfileVersion": 3, "packages": {
		"": {"name": "app", "dependencies": {"ships": "^1.0.0"}, "devDependencies": {"tool": "^1.0.0", "other-tool": "^1.0.0"}},
		"node_modules/dev-only": {"version": "3.0.0"},
		"node_modules/other-tool": {"version": "1.0.0", "dev": true, "dependencies": {"shared": "^1.0.0", "dev-only": "^2.0.0"}},
		"node_modules/other-tool/node_modules/dev-only": {"version": "2.0.0", "dev": true},
		"node_modules/other-tool/node_modules/shared": {"version": "1.0.0", "dev": true},
		"node_modules/shared": {"version": "2.0.0", "dev": true},
		"node_modules/ships": {"version": "1.0.0", "dependencies": {"shared": "^1.0.0", "dev-only": "^3.0.0"}},
		"node_modules/ships/node_modules/shared": {"version": "1.0.0"},
		"node_modules/tool": {"version": "1.0.0", "dev": true, "dependencies": {"shared": "^2.0.0", "dev-only": "^2.0.0"}},
		"node_modules/tool/node_modules/dev-only": {"version": "2.0.0", "dev": true}
	}}`
	want := []string{
		`edge other-tool@1.0.0 > dev-only (^2.0.0)`,
		`edge other-tool@1.0.0 > shared (^1.0.0)`,
		`edge ships@1.0.0 > dev-only (^3.0.0)`,
		`edge ships@1.0.0 > shared (^1.0.0)`,
		`edge tool@1.0.0 > dev-only (^2.0.0)`,
		`edge tool@1.0.0 > shared (^2.0.0)`,
		`package dev-only@2.0.0 scope="dev" namespace=""`,
		`package dev-only@3.0.0 scope="" namespace=""`,
		`package other-tool@1.0.0 scope="dev" namespace=""`,
		`package shared@1.0.0 scope="" namespace=""`,
		`package shared@2.0.0 scope="dev" namespace=""`,
		`package ships@1.0.0 scope="" namespace=""`,
		`package tool@1.0.0 scope="dev" namespace=""`,
	}
	// One lockfile, read fifty times: one set of rows.
	for run := range 50 {
		res, err := ParseLockfile("package-lock.json", []byte(lock))
		if err != nil {
			t.Fatal(err)
		}
		if got := rowLines(parsedLockfile{Path: "package-lock.json", Result: res}); !reflect.DeepEqual(got, want) {
			t.Fatalf("reading %d: rows %v\n                want %v", run+1, got, want)
		}
	}
}

// The same rule, on the entries themselves, in both orders, and for a
// poetry.lock, the other format that flags an entry as development-only
// (and that is read in the file's order).
func TestTheScopeOfAMergedRowDoesNotDependOnTheOrderOfItsEntries(t *testing.T) {
	runtime, dev := LockfileEntry{Name: "shared", Version: "1.0.0"}, LockfileEntry{Name: "shared", Version: "1.0.0", Scope: lockfileScopeDev}
	for name, c := range map[string]struct {
		entries []LockfileEntry
		scope   string
	}{
		"runtime first":          {[]LockfileEntry{runtime, dev}, ""},
		"development first":      {[]LockfileEntry{dev, runtime}, ""},
		"runtime in the middle":  {[]LockfileEntry{dev, dev, runtime, dev}, ""},
		"development every time": {[]LockfileEntry{dev, dev, dev}, lockfileScopeDev},
		"runtime every time":     {[]LockfileEntry{runtime, runtime}, ""},
	} {
		rows := rowsOfLockfile(parsedLockfile{Path: "package-lock.json", Result: &LockfileResult{Kind: "package-lock.json", Ecosystem: "npm", Entries: c.entries}}, map[string]bool{}, true)
		if len(rows.Packages) != 1 || rows.Packages[0].Scope != c.scope {
			t.Errorf("%s: %d rows, scope %q; want one row of scope %q", name, len(rows.Packages), rows.Packages[0].Scope, c.scope)
		}
	}
	res, err := ParseLockfile("poetry.lock", []byte("[[package]]\nname = \"shared\"\nversion = \"1.0.0\"\ncategory = \"dev\"\n\n[[package]]\nname = \"shared\"\nversion = \"1.0.0\"\ncategory = \"main\"\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := rowLines(parsedLockfile{Path: "poetry.lock", Result: res}), []string{`package shared@1.0.0 scope="" namespace=""`}; !reflect.DeepEqual(got, want) {
		t.Errorf("poetry.lock: rows %v, want %v", got, want)
	}
}

// An edge is stored once for a parent, its version and a child. Where the
// lockfile declares it more than once with different ranges, the row carries
// the range that sorts first, in whatever order the declarations were read.
func TestTheRangeOfAMergedEdgeDoesNotDependOnTheOrderOfItsDeclarations(t *testing.T) {
	edge := func(constraint string) LockfileEdge {
		return LockfileEdge{ParentName: "parent", ParentVersion: "1.0.0", ChildName: "child", Constraint: constraint}
	}
	other := LockfileEdge{ParentName: "parent", ParentVersion: "1.0.0", ChildName: "other", Constraint: "^9.0.0"}
	want := []string{"edge parent@1.0.0 > child (^1.0.0)", "edge parent@1.0.0 > other (^9.0.0)"}
	for name, edges := range map[string][]LockfileEdge{
		"the first range first":   {edge("^1.0.0"), other, edge("^2.0.0"), edge("~1.5.0")},
		"the first range last":    {edge("~1.5.0"), edge("^2.0.0"), other, edge("^1.0.0")},
		"the first range between": {edge("^2.0.0"), edge("^1.0.0"), edge("^1.0.0"), other, edge("~1.5.0")},
		"another edge before all": {other, edge("^2.0.0"), edge("^1.0.0")},
	} {
		got := rowLines(parsedLockfile{Path: "package-lock.json", Result: &LockfileResult{Kind: "package-lock.json", Ecosystem: "npm", Edges: edges}})
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: rows %v, want %v", name, got, want)
		}
	}
}
