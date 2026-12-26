// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// A package-lock.json of lockfile version 2 or 3 keys its "packages" by
// location. A package npm installed is at "node_modules/<name>", at any
// depth. A package of the repository itself (a workspace member, a directory
// installed by path) is at its directory, and npm writes a second entry
// under node_modules that is a link to it. The reader took everything after
// the last "node_modules/" for the name, and the whole key when there was
// none: a directory became a package named after its path ("packages/b"),
// and a directory whose name only ends in node_modules ("my_node_modules/x")
// became a package named after what follows it.
//
// The npm-*.package-lock.json fixtures are what npm 11.21.3 wrote, offline,
// for small projects made for these tests. Most of their packages come from
// local tarballs ("file:../tgz/dep-1.0.0.tgz"), which npm places in the tree
// as it places a registry package: under node_modules, by name. A package
// from a local tarball is not a registry package either, and is left out and
// counted by its "resolved" (lockfile_parser_npm_source_test.go); what these
// fixtures still hold as entries is a package carried inside another, and,
// in npm-member-shares-a-name, packages from a registry on the test machine.

import (
	"fmt"
	"reflect"
	"sort"
	"testing"

	"github.com/aveloxis/aveloxis/internal/pkgid"
)

func lockEntryList(res *LockfileResult) []string {
	out := []string{}
	for _, e := range res.Entries {
		out = append(out, e.Name+"@"+e.Version)
	}
	sort.Strings(out)
	return out
}

func lockEdgeList(res *LockfileResult) []string {
	out := []string{}
	for _, e := range res.Edges {
		out = append(out, e.ParentName+"@"+e.ParentVersion+" > "+e.ChildName)
	}
	sort.Strings(out)
	return out
}

// wantLockfile holds a parsed lockfile to exactly these entries and edges
// and this count of entries left out as not from a registry.
func wantLockfile(t *testing.T, res *LockfileResult, entries, edges []string, notRegistry int) {
	t.Helper()
	if got := lockEntryList(res); !reflect.DeepEqual(got, entries) {
		t.Errorf("entries %v\n      want %v", got, entries)
	}
	if got := lockEdgeList(res); !reflect.DeepEqual(got, edges) {
		t.Errorf("edges %v\n    want %v", got, edges)
	}
	if res.NotRegistry != notRegistry {
		t.Errorf("%d entries counted as not from a registry, want %d", res.NotRegistry, notRegistry)
	}
}

// Two workspace members, one depending on the other and on registry
// packages. The members and the links to them are written as npm 11.21.3
// writes them (the fixtures below hold its own output). The registry
// packages are in the shape npm gives a package fetched from the registry;
// npm was not run against the registry for this test.
func TestAWorkspaceMemberIsNotALockfileEntry(t *testing.T) {
	res, err := ParseLockfile("package-lock.json", []byte(`{
  "name": "acme", "version": "1.0.0", "lockfileVersion": 3, "requires": true,
  "packages": {
    "": {"name": "acme", "version": "1.0.0", "workspaces": ["packages/*"], "devDependencies": {"typescript": "^5.4.0"}},
    "node_modules/@acme/a": {"resolved": "packages/a", "link": true},
    "node_modules/@acme/b": {"resolved": "packages/b", "link": true},
    "node_modules/left-pad": {"version": "1.3.0", "resolved": "https://registry.npmjs.org/left-pad/-/left-pad-1.3.0.tgz", "integrity": "sha512-x", "dependencies": {"ms": "^2.1.0"}},
    "node_modules/ms": {"version": "2.1.3", "resolved": "https://registry.npmjs.org/ms/-/ms-2.1.3.tgz"},
    "node_modules/typescript": {"version": "5.4.5", "resolved": "https://registry.npmjs.org/typescript/-/typescript-5.4.5.tgz", "dev": true},
    "packages/a": {"name": "@acme/a", "version": "1.2.0", "dependencies": {"@acme/b": "^2.0.0", "left-pad": "^1.3.0", "ms": "2.0.0"}},
    "packages/a/node_modules/ms": {"version": "2.0.0", "resolved": "https://registry.npmjs.org/ms/-/ms-2.0.0.tgz"},
    "packages/b": {"name": "@acme/b", "version": "2.0.0", "dependencies": {"ms": "^2.1.0"}}
  }
}`))
	if err != nil {
		t.Fatal(err)
	}
	// Only what npm installed, under its name: the member's own
	// node_modules holds an installed package like any other.
	wantLockfile(t, res,
		[]string{"left-pad@1.3.0", "ms@2.0.0", "ms@2.1.3", "typescript@5.4.5"},
		[]string{"left-pad@1.3.0 > ms"},
		2)
	for _, e := range res.Entries {
		if e.Name == "typescript" && (!e.Direct || e.Scope != lockfileScopeDev) {
			t.Errorf("typescript: direct %v, scope %q; want the root's development dependency", e.Direct, e.Scope)
		}
		if e.Name != "typescript" && e.Direct {
			t.Errorf("%s is flagged as a dependency of the root, which declares only typescript", e.Name)
		}
	}
}

func parseNpmFixture(t *testing.T, fixture string) *LockfileResult {
	t.Helper()
	return parseFixture(t, "package-lock.json", fixture+".package-lock.json")
}

// npm's own lockfile for a project with two workspace globs and four kinds of
// local package:
//
//	package.json              workspaces packages/*, my_node_modules/*;
//	                          dependencies dep and bund (tarballs),
//	                          vendored (file:./vendor/lib),
//	                          outside-lib (file:../outside-lib), probe-b
//	packages/b                probe-b 2.0.0, depends on dep 2.0.0 (a tarball)
//	my_node_modules/x         x 9.9.9
//	vendor/lib                vendored 0.3.0
//	../outside-lib            outside-lib 0.4.0
//
// npm wrote the keys "packages/b", "my_node_modules/x", "vendor/lib" and
// "../outside-lib" for the four directories, "packages/b/node_modules/dep"
// for the member's own copy of dep, and "node_modules/bund/node_modules/inner"
// with "inBundle" for the package bund carries inside its tarball. The four
// directories were entries "packages/b@2.0.0", "vendor/lib@0.3.0",
// "../outside-lib@0.4.0" and "x@9.9.9": the last under the name of whatever
// registry package is called x, at the member's version.
//
// The three tarball packages (dep 1.0.0, the member's dep 2.0.0 and bund)
// have "resolved": "file:../tgz/...": left out and counted with the four
// directories. inner has no "resolved" (it came inside bund) and is the one
// entry; bund keeps its edge to it, under the source it came from.
func TestNpmsWorkspaceLockfileYieldsOnlyInstalledPackages(t *testing.T) {
	for _, fixture := range []string{"npm-workspace-v3", "npm-workspace-v2"} {
		t.Run(fixture, func(t *testing.T) {
			res := parseNpmFixture(t, fixture)
			wantLockfile(t, res,
				[]string{"inner@1.5.0"},
				[]string{"bund@file:../tgz/bund-3.0.0.tgz > inner"},
				7)
		})
	}
}

// What is stored for that lockfile, and what the scan and the SBOMs are
// built from: no package row and no edge row is named after a directory.
func TestNoStoredLockfileRowIsNamedAfterADirectory(t *testing.T) {
	res := parseNpmFixture(t, "npm-workspace-v3")
	declared := map[string]bool{pkgid.MatchKey("npm", "dep"): true, pkgid.MatchKey("npm", "bund"): true}
	rows := rowsOfLockfile(parsedLockfile{Path: "package-lock.json", Result: res}, declared, true)
	var packages, edges []string
	for _, p := range rows.Packages {
		packages = append(packages, fmt.Sprintf("%s@%s direct=%v", p.PackageName, p.ResolvedVersion, p.Direct))
	}
	for _, e := range rows.Edges {
		edges = append(edges, e.ParentName+"@"+e.ParentVersion+" > "+e.ChildName)
	}
	sort.Strings(packages)
	if want := []string{"inner@1.5.0 direct=false"}; !reflect.DeepEqual(packages, want) {
		t.Errorf("package rows %v\n          want %v", packages, want)
	}
	if want := []string{"bund@file:../tgz/bund-3.0.0.tgz > inner"}; !reflect.DeepEqual(edges, want) {
		t.Errorf("edge rows %v, want %v", edges, want)
	}
	if len(rows.Inventory) != 1 {
		t.Fatalf("%d inventory rows, want the one lockfile", len(rows.Inventory))
	}
	if n := rows.Inventory[0].EntryCount; n != 1 {
		t.Errorf("the lockfile's entry count is %d, want the 1 package that is neither a directory nor from a local tarball", n)
	}
}

// The same projects locked at lockfile version 1, where npm names a local
// package by its name with a "file:" version: it is left out and counted,
// and was before. Versions 2 and 3 count the same packages, one each: the
// directory, not the link to it, and a tarball by its "resolved".
//
// The members-only project has no installed package at all:
//
//	package.json              workspaces packages/a, packages/group/*,
//	                          my_node_modules_tools/*, apps/*
//	packages/a                @probe/a 1.2.3, depends on probe-b
//	packages/group/b          probe-b 2.0.0
//	my_node_modules_tools/x   probe-x 0.1.0
//	apps/web                  web, with no version
func TestALocalPackageIsCountedOnceInEveryLockfileVersion(t *testing.T) {
	wantLockfile(t, parseNpmFixture(t, "npm-members-only-v1"), []string{}, []string{}, 4)
	wantLockfile(t, parseNpmFixture(t, "npm-members-only-v3"), []string{}, []string{}, 4)
	// The workspace project: 4 directories and 3 tarball packages, in
	// every version (the test above has versions 2 and 3). Version 1 has an
	// edge from the member to its own dep, by nesting; in versions 2 and 3
	// a directory has no edges.
	wantLockfile(t, parseNpmFixture(t, "npm-workspace-v1"),
		[]string{"inner@1.5.0"},
		[]string{"bund@file:../tgz/bund-3.0.0.tgz > inner", "probe-b@file:packages/b > dep"},
		7)
}

// A package may depend on a directory inside itself ("sub": "file:./sub").
// npm 11.21.3 wrote, for the tarball package outer 4.0.0 that does so twice:
//
//	"node_modules/outer":             {"version": "4.0.0", ...}
//	"node_modules/outer/sub":         {"version": "0.0.7"}
//	"node_modules/outer/@sc/inner2":  {"version": "0.0.8"}
//	"node_modules/sub":               {"resolved": "node_modules/outer/sub", "link": true}
//
// What follows the last node_modules is a path into outer, not a name: two
// directories. outer itself is from a local tarball
// ("resolved": "file:../tgz/outer-4.0.0.tgz"): left out and counted too,
// with its edges under that source.
func TestADirectoryInsideAnInstalledPackageIsNotAnEntry(t *testing.T) {
	wantLockfile(t, parseNpmFixture(t, "npm-directory-in-a-package"),
		[]string{},
		[]string{"outer@file:../tgz/outer-4.0.0.tgz > @sc/inner2", "outer@file:../tgz/outer-4.0.0.tgz > sub"},
		3)
}

// A root that lists itself among its workspaces: npm wrote a link to ""
// ("node_modules/probe4": {"resolved": "", "link": true}) and the one member.
func TestARootThatIsItsOwnWorkspaceIsNotAnEntry(t *testing.T) {
	wantLockfile(t, parseNpmFixture(t, "npm-root-is-a-workspace"), []string{}, []string{}, 1)
}

// The root depends on its member "m" and on the registry package "dep"; the
// member probe-b depends on ANOTHER package named "m" (the registry's,
// 0.1.0), and there is a member in a directory named "dep" (@probe/dep). npm
// wrote:
//
//	"node_modules/m":             {"resolved": "packages/m", "link": true}
//	"packages/b/node_modules/m":  {"version": "0.1.0", "resolved": "http://127.0.0.1:4873/m/-/m-0.1.0.tgz", ...}
//	"node_modules/dep":           {"version": "1.0.0", "resolved": "http://127.0.0.1:4873/dep/-/dep-1.0.0.tgz", ...}
//	"packages/dep":               {"name": "@probe/dep", "version": "5.0.0"}
//
// The installed m is an entry at its own version, 0.1.0, and the member m
// (2.0.0) is none. The root's "dep" is the installed package, whatever a
// member's directory is called, and stays flagged as the root's dependency.
// (The flag goes by name here as in the yarn, pnpm and bun readers, so the
// installed m carries it too, as before.)
func TestAMemberAndAnInstalledPackageMayShareAName(t *testing.T) {
	res := parseNpmFixture(t, "npm-member-shares-a-name")
	wantLockfile(t, res, []string{"dep@1.0.0", "m@0.1.0"}, []string{}, 3)
	if !entryMap(res)["dep@1.0.0"] {
		t.Error("dep 1.0.0 is not flagged as the root's dependency")
	}
}

// The flags npm puts on an entry change nothing about where it is: a bundled
// package and an extraneous one under node_modules are installed packages,
// as before; an extraneous directory is a directory. An installed entry with
// no version yields nothing and is not counted, as before; a link is not
// counted either (its directory is), and is no entry whatever else it holds.
func TestEntryFlagsDoNotMakeADirectoryAPackage(t *testing.T) {
	res, err := ParseLockfile("package-lock.json", []byte(`{"lockfileVersion": 3, "packages": {
		"": {"name": "r", "dependencies": {"kept": "^1.0.0"}},
		"node_modules/kept": {"version": "1.0.0", "bundleDependencies": ["bundled"], "dependencies": {"bundled": "2.0.0"}},
		"node_modules/kept/node_modules/bundled": {"version": "2.0.0", "inBundle": true},
		"node_modules/stray": {"version": "3.0.0", "extraneous": true},
		"node_modules/no-version": {"resolved": "https://registry.npmjs.org/no-version/-/no-version-1.0.0.tgz"},
		"node_modules/linked": {"resolved": "packages/linked", "link": true},
		"node_modules/linked-with-a-version": {"version": "6.0.0", "resolved": "packages/linked", "link": true},
		"packages/linked": {"version": "4.0.0", "dependencies": {"kept": "*"}},
		"packages/old": {"name": "old", "version": "5.0.0", "extraneous": true},
		"apps/web": {"dependencies": {"kept": "*"}}
	}}`))
	if err != nil {
		t.Fatal(err)
	}
	wantLockfile(t, res,
		[]string{"bundled@2.0.0", "kept@1.0.0", "stray@3.0.0"},
		[]string{"kept@1.0.0 > bundled"},
		3)
}

// The directories join the one count of entries that are not from a
// registry: a git source is counted there by its version field.
func TestLocalDirectoriesJoinTheCountOfSourcesThatAreNotTheRegistry(t *testing.T) {
	res, err := ParseLockfile("package-lock.json", []byte(`{"lockfileVersion": 3, "packages": {
		"": {"name": "r"},
		"node_modules/from-git": {"version": "git+https://github.com/o/r.git#abc"},
		"node_modules/real": {"version": "1.0.0"},
		"packages/b": {"version": "2.0.0"}
	}}`))
	if err != nil {
		t.Fatal(err)
	}
	wantLockfile(t, res, []string{"real@1.0.0"}, []string{}, 2)
}

// npm tests a location with (^|/)node_modules/ and names an installed
// package by what follows the last such segment. The keys marked "npm" are
// ones npm 11.21.3 wrote in the fixtures above.
func TestNpmInstalledName(t *testing.T) {
	for location, want := range map[string]string{
		// Installed packages.
		"node_modules/react":                      "react",
		"node_modules/@scope/b":                   "@scope/b",
		"node_modules/a/node_modules/@scope/b":    "@scope/b",
		"node_modules/bund/node_modules/inner":    "inner", // npm
		"packages/b/node_modules/dep":             "dep",   // npm: a member's own copy
		".github/shared/node_modules/@types/node": "@types/node",
		// A real segment after a lookalike, and a lookalike after a real one.
		"my_node_modules/node_modules/x":             "x",
		"a/xnode_modules/b/node_modules/@s/c":        "@s/c",
		"node_modules/@xnode_modules/y":              "@xnode_modules/y", // a scope that ends in node_modules
		"node_modules/a/my_node_modules/x":           "",
		"node_modules/@s/a/xnode_modules/@s/c":       "",
		"xnode_modules/ynode_modules/node_moduleS/z": "",
		// Directories of the repository.
		"packages/b":              "", // npm
		"packages/group/b":        "", // npm
		"apps/web":                "", // npm
		"vendor/lib":              "", // npm
		"../outside-lib":          "", // npm
		"b":                       "",
		"my_node_modules/x":       "", // npm: node_modules ends another name
		"my_node_modules_tools/x": "", // npm
		"packages/node_modules":   "",
		// Directories inside an installed package.
		"node_modules/outer/sub":            "", // npm
		"node_modules/outer/@sc/inner2":     "", // npm
		"node_modules/@sc/outer/sub":        "",
		"node_modules/@sc/outer/@sc/inner2": "",
		"node_modules/a/node_modules/b/lib": "",
		// Not a name.
		"":                    "",
		"node_modules":        "",
		"node_modules/":       "",
		"node_modules/@sc":    "",
		"node_modules/@sc/":   "",
		"node_modules/@/x":    "",
		"node_modules/@a/@b":  "",
		"node_modules//x":     "",
		"node_modules/x/":     "",
		"node_modules/file:x": "",
		"/node_modules/":      "",
	} {
		name, installed := npmInstalledName(location)
		if name != want || installed != (want != "") {
			t.Errorf("npmInstalledName(%q) = %q, %v; want %q, %v", location, name, installed, want, want != "")
		}
	}
}
