// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// Where npm took a package from. Lockfile version 1 writes a source that is
// not a registry in the version field ("git+ssh://...#<commit>",
// "file:vendor/x-1.0.0.tgz"), and such an entry has been left out and
// counted since 0.29.175: it is not the registry package of its name, and
// its version says nothing certain about that package's advisories. Lockfile
// versions 2 and 3 write the package's own version, and the source in
// "resolved":
//
//	"node_modules/gitdep": {"version": "0.7.0", "resolved": "git+ssh://git@example.invalid/probe/gitdep#2313..."}
//
// The reader did not read "resolved", and the entry was gitdep at 0.7.0.
//
// "resolved" is also what a link holds: the directory it points at. That is
// how a directory of the repository is told from an installed package when
// its own path looks like one ("src/node_modules/mylib").
//
// The npm-sources-*, npm-links-* and npm-link-into-installed-* fixtures are
// what npm 11.21.3 wrote for small projects made for these tests. The git
// URLs are of a host that does not exist; git was given the repositories
// from the test machine's disk.

import (
	"encoding/json"
	"reflect"
	"testing"
)

// One project, locked at lockfile versions 1 and 3:
//
//	gitdep          git+ssh://git@example.invalid/probe/gitdep (0.7.0, depends on kid)
//	git-other-key   git+https://example.invalid/probe/othername (its own name: real-pkg 9.9.9)
//	git-no-version  git+ssh://git@example.invalid/probe/nover (a package.json with no version)
//	dep             file:../../tgz/dep-1.0.0.tgz
//	tar-other-key   file:../../tgz/real-pkg-2.0.0.tgz
//	bund            file:../../tgz/bund-3.0.0.tgz (it carries inner 1.5.0 inside it)
//	kid             ^2.0.0, from the registry
//	url-dep         http://127.0.0.1:4873/files/kid-1.0.0.tgz
//	url-other-key   http://127.0.0.1:4873/files/real-pkg-1.0.0.tgz
//
// What npm wrote for each, and what is read:
//
//	                version 1 "version"          versions 2 and 3
//	gitdep          git+ssh://...#2313...        "version": "0.7.0", "resolved": the same text
//	git-other-key   git+https://...#51f2...      "name": "real-pkg", "version": "9.9.9", "resolved": the same
//	git-no-version  git+ssh://...#8d9b...        "name": "nover", "resolved": the same, no version
//	dep             file:../../tgz/dep-1.0.0.tgz "version": "1.0.0", "resolved": the same
//	tar-other-key   file:../../tgz/real-...tgz   "name": "real-pkg", "version": "2.0.0", "resolved": the same
//	bund            file:../../tgz/bund-...tgz   "version": "3.0.0", "resolved": the same
//	  inner         1.5.0, "bundled"             "version": "1.5.0", "inBundle", no "resolved"
//	kid             2.1.0                        "version": "2.1.0", "resolved": the registry's tarball
//	url-dep         http://.../files/kid-1.0.0.tgz       "name": "kid", "version": "1.0.0", "resolved": the same
//	url-other-key   http://.../files/real-pkg-1.0.0.tgz  "name": "real-pkg", "version": "1.0.0", "resolved": the same
//
// The six git and "file:" sources are left out and counted in every
// version. A package carried inside another (inner) and a registry package
// are entries in every version.
//
// KNOWN DIFFERENCE: a tarball at a URL. Version 1 has the URL for a
// version, and leaves the entry out. Versions 2 and 3 have the URL in
// "resolved", where every registry package has a URL too, and a registry may
// be at any host and path: the text does not say which this is. The entry
// stays, under the name and version its own package.json gave.
func TestASourceThatIsNotARegistryIsLeftOutInEveryLockfileVersion(t *testing.T) {
	v1 := parseNpmFixture(t, "npm-sources-v1")
	wantLockfile(t, v1,
		[]string{"inner@1.5.0", "kid@2.1.0"},
		[]string{"bund@file:../../tgz/bund-3.0.0.tgz > inner"},
		8)
	wantAliased(t, v1, 0)
	v3 := parseNpmFixture(t, "npm-sources-v3")
	wantLockfile(t, v3,
		[]string{"inner@1.5.0", "kid@1.0.0", "kid@2.1.0", "real-pkg@1.0.0"},
		// An entry that is left out keeps its edges, under the source it
		// came from, as in version 1 (which has edges from nesting alone,
		// so not the one from gitdep to kid).
		[]string{"bund@file:../../tgz/bund-3.0.0.tgz > inner",
			"gitdep@git+ssh://git@example.invalid/probe/gitdep#23132aa338d1c30f5dadb2251c8f58248186f484 > kid"},
		6)
	// The two tarballs at a URL, each under its own name and not under the
	// key it was installed by.
	wantAliased(t, v3, 2)
}

// The spellings of a source, in "resolved". The first three are npm's own
// (the fixture above, and "@parcel/watcher" in a lockfile of the vscode
// repository); the others are spellings a version field may hold, and are
// decided by the same list.
func TestTheSourcesOfLockfileVersions2And3(t *testing.T) {
	for resolved, entry := range map[string]bool{
		"git+ssh://git@github.com/parcel-bundler/watcher.git#1ca032aa8339260a8a3bcf825c3a1a71e3e43542": false,
		"git+https://example.invalid/probe/othername#51f26e68b8087fdee48afda592cadc65c5d02c8c":         false,
		"file:../../tgz/dep-1.0.0.tgz": false,
		"git+file:///srv/git/x#abc":    false,
		"git://example.com/o/r.git#a":  false,
		"github:o/r#abc":               false,
		"ssh://git@example.com/o/r":    false,
		// A registry's tarball, at any host and path, and a tarball at any
		// other URL: an entry.
		"https://registry.npmjs.org/p/-/p-1.0.0.tgz":                      true,
		"http://127.0.0.1:4873/p/-/p-1.0.0.tgz":                           true,
		"https://npm.pkg.github.com/download/@o/p/1.0.0/0123456789abcdef": true,
		"https://cdn.sheetjs.com/xlsx-0.20.2/xlsx-0.20.2.tgz":             true,
		"HTTPS://REGISTRY.NPMJS.ORG/p/-/p-1.0.0.tgz":                      true,
		`https:\/\/registry.npmjs.org\/p\/-\/p-1.0.0.tgz`:                 true, // the same URL, as JSON may write it
		// Text that names no source: nothing is decided by it.
		"":           true,
		"packages/p": true,
		"1.0.0":      true,
	} {
		res, err := ParseLockfile("package-lock.json", []byte(`{"lockfileVersion": 3, "packages": {
			"node_modules/p": {"version": "1.0.0", "resolved": "`+resolved+`"}}}`))
		if err != nil {
			t.Fatalf("%s: %v", resolved, err)
		}
		want, notRegistry := []string{"p@1.0.0"}, 0
		if !entry {
			want, notRegistry = []string{}, 1
		}
		if got := lockEntryList(res); !reflect.DeepEqual(got, want) || res.NotRegistry != notRegistry {
			t.Errorf("resolved %q: entries %v, %d left out; want %v and %d", resolved, got, res.NotRegistry, want, notRegistry)
		}
	}
	// The last "resolved" of an entry that is a string is the one that
	// counts, as for any field JSON gives twice (a value that is no string
	// is read past); and a source decides before a name.
	res, err := ParseLockfile("package-lock.json", []byte(`{"lockfileVersion": 3, "packages": {
		"node_modules/twice": {"version": "1.0.0", "resolved": "git+ssh://git@example.com/o/r.git#a", "resolved": "https://registry.npmjs.org/twice/-/twice-1.0.0.tgz"},
		"node_modules/then-null": {"version": "1.1.0", "resolved": "git+ssh://git@example.com/o/r.git#a", "resolved": null},
		"node_modules/then-a-number": {"version": "1.2.0", "resolved": "git+ssh://git@example.com/o/r.git#a", "resolved": 7},
		"node_modules/other-key": {"name": "real-pkg", "version": "9.9.9", "resolved": "git+ssh://git@example.com/o/r.git#a"}
	}}`))
	if err != nil {
		t.Fatal(err)
	}
	wantLockfile(t, res, []string{"twice@1.0.0"}, []string{}, 3)
	wantAliased(t, res, 0)
	// A web address, as npm writes one, is told by its first bytes and
	// costs the reader nothing to pass over: a lockfile has one for nearly
	// every entry.
	web := []byte(`"https://registry.npmjs.org/@scope/name/-/name-1.0.0.tgz"`)
	if allocs := testing.AllocsPerRun(100, func() {
		var s npmLockSource
		if s.UnmarshalJSON(web) != nil || s.String() != "" {
			t.Error("a web address was kept")
		}
	}); allocs != 0 {
		t.Errorf("passing over a web address allocates %v times, want none", allocs)
	}
}

// Local directories, and the links to them. The project has a workspace
// (packages/*), with a member the root depends on (used) and one nothing
// depends on (unused), and four directories installed by path: vendor/lib,
// ../outside-lib, src/node_modules/mylib and tools/node_modules/@sc/deep.
// npm wrote a link for every one of the six:
//
//	"node_modules/@sc/deep":    {"resolved": "tools/node_modules/@sc/deep", "link": true}
//	"node_modules/mylib":       {"resolved": "src/node_modules/mylib", "link": true}
//	"node_modules/outside-lib": {"resolved": "../outside-lib", "link": true}
//	"node_modules/unused":      {"resolved": "packages/unused", "link": true}
//	"node_modules/used":        {"resolved": "packages/used", "link": true}
//	"node_modules/vendored":    {"resolved": "vendor/lib", "link": true}
//
// and the directories themselves, two of them under keys that look like an
// installed package's:
//
//	"src/node_modules/mylib":                       {"version": "0.9.0", "dependencies": {"real-pkg": "^2.0.0"}}
//	"src/node_modules/mylib/node_modules/real-pkg": {"version": "2.0.0", "resolved": ...}
//	"tools/node_modules/@sc/deep":                  {"version": "0.2.0"}
//
// mylib and @sc/deep were read as the registry packages of those names, at
// the directories' own versions. A link points at each, and neither is in the
// node_modules of the project or of a location the lockfile lists ("src" and
// "tools" are no keys): they are directories. What npm installed for mylib
// (real-pkg 2.0.0, in the node_modules of "src/node_modules/mylib", which is
// a key) is an entry like any other.
func TestADirectoryALinkPointsAtIsNotAnEntryWhateverItsPath(t *testing.T) {
	entries := []string{"kid@2.1.0", "real-pkg@1.0.0", "real-pkg@2.0.0"}
	wantLockfile(t, parseNpmFixture(t, "npm-links-v3"), entries, []string{}, 6)
	// Lockfile version 1 names the same six by name, with a "file:"
	// version: left out and counted, and one edge from nesting.
	wantLockfile(t, parseNpmFixture(t, "npm-links-v1"), entries, []string{"mylib@file:src/node_modules/mylib > real-pkg"}, 6)

	// The smallest lockfile of that shape, as npm 11.21.3 wrote it for the
	// one dependency "mylib": "file:src/node_modules/mylib".
	res, err := ParseLockfile("package-lock.json", []byte(`{
  "name": "probe6", "version": "1.0.0", "lockfileVersion": 3, "requires": true,
  "packages": {
    "": {"name": "probe6", "version": "1.0.0", "dependencies": {"mylib": "file:src/node_modules/mylib"}},
    "node_modules/mylib": {"resolved": "src/node_modules/mylib", "link": true},
    "src/node_modules/mylib": {"version": "0.9.0"}
  }
}`))
	if err != nil {
		t.Fatal(err)
	}
	wantLockfile(t, res, []string{}, []string{}, 1)
}

// A link may point at a package npm installed: with the dependencies
// "kid": "^2.0.0" and "into": "file:node_modules/kid", npm wrote
//
//	"node_modules/into": {"resolved": "node_modules/kid", "link": true}
//	"node_modules/kid":  {"version": "2.1.0", "resolved": "http://127.0.0.1:4873/kid/-/kid-2.1.0.tgz", ...}
//
// kid is in the project's own node_modules, where npm installs, and stays
// an entry: being pointed at by a link does not alone make a directory.
func TestALinkIntoNodeModulesPointsAtAnInstalledPackage(t *testing.T) {
	wantLockfile(t, parseNpmFixture(t, "npm-link-into-installed-v3"), []string{"kid@2.1.0"}, []string{}, 0)
}

// The two halves of the rule, on shapes npm does not write as they are.
func TestWhatMakesAnInstalledLookingKeyADirectory(t *testing.T) {
	res, err := ParseLockfile("package-lock.json", []byte(`{"lockfileVersion": 3, "packages": {
		"": {"name": "r"},
		"node_modules/l1": {"resolved": "lib/node_modules/linked", "link": true},
		"node_modules/l2": {"resolved": "lib/node_modules/linked", "link": true},
		"lib/node_modules/linked": {"version": "1.0.0", "dependencies": {"x": "*"}},
		"lib/node_modules/not-linked": {"version": "2.0.0"},
		"node_modules/l3": {"resolved": "packages/b/node_modules/in-a-member", "link": true},
		"packages/b": {"version": "3.0.0"},
		"packages/b/node_modules/in-a-member": {"version": "4.0.0"},
		"node_modules/l4": {"resolved": "node_modules/a/node_modules/in-a-package", "link": true},
		"node_modules/a": {"version": "5.0.0"},
		"node_modules/a/node_modules/in-a-package": {"version": "6.0.0"},
		"node_modules/l5": {"resolved": "nowhere/node_modules/missing", "link": true},
		"node_modules/l6": {"resolved": "", "link": true},
		"node_modules/l7": {"resolved": "https://example.com/x", "link": true},
		"node_modules/l8": {"link": true},
		"node_modules/not-a-link": {"version": "7.0.0", "resolved": "other/node_modules/pointed-at-by-no-link"},
		"other/node_modules/pointed-at-by-no-link": {"version": "8.0.0"}
	}}`))
	if err != nil {
		t.Fatal(err)
	}
	wantLockfile(t, res,
		[]string{
			"a@5.0.0",
			"in-a-member@4.0.0",           // a link points at it, and it is in the node_modules of a listed location
			"in-a-package@6.0.0",          // the same, in an installed package's
			"not-a-link@7.0.0",            // its "resolved" is a path and it is no link: nothing is decided by it
			"not-linked@2.0.0",            // no link points at it: read as before
			"pointed-at-by-no-link@8.0.0", // the entry that names it is no link
		},
		[]string{},
		2) // lib/node_modules/linked, once for its two links, and packages/b
}

// What is kept of an entry once the document is decoded. A lockfile of many
// short entries is, decoded, mostly its entries, and reading a lockfile is
// priced by the file's length (readCostMeasured, whose costliest shape is
// one package holding every dependency). Measured on a file of 8 MiB whose
// entries are nothing but directories with short names, with the heap
// collected when the last entry had been read: at five words an entry (before
// "name" and "resolved" were read) the reader held 9.63 times the file's
// length; at six, 10.63; at seven, 12.63; at nine (two plain strings), 14.63.
// The costliest shape held 11.66 in every case. Six words is the most that
// leaves it the costliest, so the price stands.
func TestADecodedEntryIsSixWordsAndKeepsNoWebAddress(t *testing.T) {
	if got, want := reflect.TypeOf(npmLockPackage{}).Size(), 6*reflect.TypeOf(uintptr(0)).Size(); got != want {
		t.Errorf("an entry of the decoded packages is %d bytes, want %d: measure what the reader holds before growing it", got, want)
	}
	var doc struct {
		Packages map[string]npmLockPackage `json:"packages"`
	}
	if err := json.Unmarshal([]byte(`{"packages": {
		"node_modules/registry": {"version": "1.0.0", "resolved": "https://registry.npmjs.org/registry/-/registry-1.0.0.tgz", "integrity": "sha512-x", "dev": true, "dependencies": {"a": "1"}},
		"node_modules/alias":    {"name": "real", "version": "1.0.0", "resolved": "https://registry.npmjs.org/real/-/real-1.0.0.tgz"},
		"node_modules/git":      {"version": "1.0.0", "resolved": "git+ssh://git@example.com/o/r.git#abc"},
		"node_modules/link":     {"resolved": "packages/b", "link": true},
		"packages/b":            {"name": "b", "version": "2.0.0", "devDependencies": {"a": "1"}}
	}}`), &doc); err != nil {
		t.Fatal(err)
	}
	// The entry of nearly every package of a lockfile: nothing beside the
	// struct, its version and its dependencies.
	if e := doc.Packages["node_modules/registry"]; e.NpmLockRare != nil || e.Resolved.text != nil || e.name() != "" || e.devDependencies() != nil {
		t.Errorf("a registry package's entry keeps %+v, resolved %q", e.NpmLockRare, e.Resolved)
	}
	if e := doc.Packages["node_modules/alias"]; e.name() != "real" || e.Resolved.String() != "" {
		t.Errorf("an alias: name %q, resolved %q; want its name and no web address", e.name(), e.Resolved)
	}
	if e := doc.Packages["node_modules/git"]; e.NpmLockRare != nil || e.Resolved.String() != "git+ssh://git@example.com/o/r.git#abc" {
		t.Errorf("a package from git: %+v, resolved %q", e.NpmLockRare, e.Resolved)
	}
	if e := doc.Packages["node_modules/link"]; !e.Link || e.Resolved.String() != "packages/b" {
		t.Errorf("a link: %v, resolved %q", e.Link, e.Resolved)
	}
	if e := doc.Packages["packages/b"]; e.name() != "b" || len(e.devDependencies()) != 1 {
		t.Errorf("a directory: name %q, devDependencies %v", e.name(), e.devDependencies())
	}
}
