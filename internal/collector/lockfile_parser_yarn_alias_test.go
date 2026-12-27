// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// An npm alias installs a package under another name: the dependency
// "string-width-cjs": "npm:string-width@^4.2.0" installs string-width where
// the code asks for string-width-cjs. A yarn.lock names a block by what was
// asked for, so an alias is in the block's header:
//
//	yarn 1:           "string-width-cjs@npm:string-width@^4.2.0", string-width@^4.2.3:
//	                    version "4.2.3"
//	                    resolved "https://registry.yarnpkg.com/string-width/-/string-width-4.2.3.tgz#..."
//	yarn 2 and later: "string-width-cjs@npm:string-width@^4.2.0, string-width@npm:^4.2.3":
//	                    version: 4.2.3
//	                    resolution: "string-width@npm:4.2.3"
//
// The readers took the name of the first selector: the block above was the
// package string-width-cjs at 4.2.3, which the repository does not depend on,
// and string-width was not recorded at 4.2.3 at all.
//
// The yarn-alias-*.yarn.lock fixtures hold blocks copied whole from lockfiles
// that yarn wrote for public projects, each fixture from one lockfile, under
// that file's own first lines:
//
//	yarn-alias-beside-plain-v1  microsoft/vscode 1.89.0, yarn.lock (yarn 1)
//	yarn-alias-alone-v1         microsoft/vscode 1.89.0, build/npm/gyp/yarn.lock (yarn 1)
//	yarn-alias-scoped-v1        microsoft/react-native-windows, yarn.lock (yarn 1.22.22)
//	yarn-alias-second-v1        apache/superset, docs/yarn.lock (yarn 1)
//	yarn-alias-berry-v8         jenkinsci/jenkins, yarn.lock (yarn 4.12.0)
//	yarn-alias-berry-v6         grafana/grafana 9.3.0-pre, yarn.lock (yarn 3.2.3)
//
// One block is not whole: the project's own block of the Grafana lockfile
// lists some three hundred dependencies and is cut to three.
//
// What each test expects is what the lockfile itself says was installed: the
// package in the "resolved" address of a yarn 1 block, and the "resolution"
// of a later one.
//
// The shapes those lockfiles do not hold were given to yarn itself: yarn
// 1.22.22, 3.2.3 and 4.12.0 wrote a lockfile for each, and those are read in
// lockfile_parser_yarn_runs_test.go. Where a test's text here is written by
// hand, its comment says so, and says why yarn does not write it: the reader
// must still be safe on a file yarn did not write.

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/pkgid"
)

func parseYarnFixture(t *testing.T, fixture string) *LockfileResult {
	t.Helper()
	return parseFixture(t, "yarn.lock", fixture+".yarn.lock")
}

func parseYarnText(t *testing.T, text string) *LockfileResult {
	t.Helper()
	res, err := ParseLockfile("yarn.lock", []byte(text))
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// edgesOf are the edges of one parent, each with the range it carries.
func edgesOf(res *LockfileResult, parent string) []string {
	out := []string{}
	for _, e := range res.Edges {
		if e.ParentName+"@"+e.ParentVersion == parent {
			out = append(out, e.ChildName+" ("+e.Constraint+")")
		}
	}
	sort.Strings(out)
	return out
}

// noNameOf fails when an entry or an edge carries one of these names.
func noNameOf(t *testing.T, res *LockfileResult, aliases ...string) {
	t.Helper()
	for _, alias := range aliases {
		for _, e := range res.Entries {
			if e.Name == alias {
				t.Errorf("an entry is named after the alias %s (%s@%s)", alias, e.Name, e.Version)
			}
		}
		for _, e := range res.Edges {
			if e.ParentName == alias || e.ChildName == alias {
				t.Errorf("an edge names the alias %s (%s@%s > %s)", alias, e.ParentName, e.ParentVersion, e.ChildName)
			}
		}
	}
}

// The block the header of this file quotes, from the lockfile of VS Code
// 1.89.0, beside the other blocks of the same three packages. Each alias
// shares its block with a plain selector, and the block's "resolved" address
// is the real package's tarball:
//
//	"string-width-cjs@npm:string-width@^4.2.0", string-width@^4.2.3:  string-width-4.2.3.tgz
//	string-width@^4.1.0, string-width@^4.2.0:                         string-width-4.2.0.tgz
//	"strip-ansi-cjs@npm:strip-ansi@^6.0.1", strip-ansi@^6.0.1:        strip-ansi-6.0.1.tgz
//	"wrap-ansi-cjs@npm:wrap-ansi@^7.0.0", wrap-ansi@^7.0.0:           wrap-ansi-7.0.0.tgz
//
// One block is one installed package: one entry, under the real name. The
// three packages that were recorded under an alias name are recorded at the
// version they have, and no entry is named after an alias.
func TestAYarnAliasIsRecordedUnderItsRealPackage(t *testing.T) {
	res := parseYarnFixture(t, "yarn-alias-beside-plain-v1")
	wantLockfile(t, res,
		[]string{"@isaacs/cliui@8.0.2",
			"string-width@4.2.0", "string-width@4.2.3", "string-width@5.1.2",
			"strip-ansi@6.0.0", "strip-ansi@6.0.1", "strip-ansi@7.1.0",
			"wrap-ansi@7.0.0", "wrap-ansi@8.1.0"},
		[]string{
			"@isaacs/cliui@8.0.2 > string-width", "@isaacs/cliui@8.0.2 > strip-ansi", "@isaacs/cliui@8.0.2 > wrap-ansi",
			"string-width@4.2.0 > emoji-regex", "string-width@4.2.0 > is-fullwidth-code-point", "string-width@4.2.0 > strip-ansi",
			"string-width@4.2.3 > emoji-regex", "string-width@4.2.3 > is-fullwidth-code-point", "string-width@4.2.3 > strip-ansi",
			"string-width@5.1.2 > eastasianwidth", "string-width@5.1.2 > emoji-regex", "string-width@5.1.2 > strip-ansi",
			"strip-ansi@6.0.0 > ansi-regex", "strip-ansi@6.0.1 > ansi-regex", "strip-ansi@7.1.0 > ansi-regex",
			"wrap-ansi@7.0.0 > ansi-styles", "wrap-ansi@7.0.0 > string-width", "wrap-ansi@7.0.0 > strip-ansi",
			"wrap-ansi@8.1.0 > ansi-styles", "wrap-ansi@8.1.0 > string-width", "wrap-ansi@8.1.0 > strip-ansi",
		}, 0)
	wantAliased(t, res, 3)
	noNameOf(t, res, "string-width-cjs", "strip-ansi-cjs", "wrap-ansi-cjs")
	if res.DirectKnown {
		t.Error("a yarn 1 lockfile does not say which packages the project asks for itself")
	}
}

// A block whose only selector is an alias, and an alias beside a selector
// that yarn wrote in quotes because its range has spaces, from the lockfile
// of VS Code's build/npm/gyp:
//
//	"wrap-ansi-cjs@npm:wrap-ansi@^7.0.0":                       wrap-ansi-7.0.0.tgz
//	"string-width-cjs@npm:string-width@^4.2.0", "string-width@^1.0.2 || 2 || 3 || 4", string-width@^4.1.0, string-width@^4.2.3:
func TestAYarnBlockWithOnlyAnAliasSelector(t *testing.T) {
	res := parseYarnFixture(t, "yarn-alias-alone-v1")
	if got, want := lockEntryList(res), []string{"@isaacs/cliui@8.0.2", "string-width@4.2.3", "string-width@5.1.2",
		"strip-ansi@6.0.1", "strip-ansi@7.1.0", "wrap-ansi@7.0.0", "wrap-ansi@8.1.0"}; !reflect.DeepEqual(got, want) {
		t.Errorf("entries %v\n      want %v", got, want)
	}
	wantAliased(t, res, 3)
	noNameOf(t, res, "string-width-cjs", "strip-ansi-cjs", "wrap-ansi-cjs")
	// The package the alias-only block is keeps its own dependencies.
	if got, want := edgesOf(res, "wrap-ansi@7.0.0"), []string{"ansi-styles (^4.0.0)", "string-width (^4.1.0)", "strip-ansi (^6.0.0)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("edges of wrap-ansi@7.0.0: %v\n                    want %v", got, want)
	}
}

// An alias with a scoped name, and aliases of scoped packages, from the
// lockfile of React Native for Windows:
//
//	"@babel/traverse--for-generate-function-map@npm:@babel/traverse@^7.25.3":  @babel/traverse/-/traverse-7.25.9.tgz
//	"rxjs@npm:@react-native-community/rxjs@6.5.4-custom":                      @react-native-community/rxjs/-/rxjs-6.5.4-custom.tgz
//
// The second was recorded as rxjs at 6.5.4-custom: a real package's name at a
// version that package never had. The lockfile also holds rxjs itself, at
// 6.6.7, and @babel/traverse under its own name, at 7.27.0.
func TestAScopedYarnAliasAndAnAliasOfAScopedPackage(t *testing.T) {
	res := parseYarnFixture(t, "yarn-alias-scoped-v1")
	if got, want := lockEntryList(res), []string{"@babel/traverse@7.25.9", "@babel/traverse@7.27.0",
		"@react-native-community/rxjs@6.5.4-custom", "metro-source-map@0.81.0", "rxjs@6.6.7"}; !reflect.DeepEqual(got, want) {
		t.Errorf("entries %v\n      want %v", got, want)
	}
	wantAliased(t, res, 2)
	noNameOf(t, res, "@babel/traverse--for-generate-function-map")
	// An aliased package keeps its dependencies, under its real name.
	if got, want := edgesOf(res, "@react-native-community/rxjs@6.5.4-custom"), []string{"tslib (^1.9.0)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("edges of the aliased rxjs: %v, want %v", got, want)
	}
	if got := edgesOf(res, "@babel/traverse@7.25.9"); len(got) != 7 {
		t.Errorf("edges of the aliased @babel/traverse: %v, want its seven dependencies", got)
	}
}

// An alias that is not the first selector of its block, from the lockfile of
// Apache Superset's docs:
//
//	"@docusaurus/react-loadable@5.5.2", "react-loadable@npm:@docusaurus/react-loadable@5.5.2":
//
// The first selector happens to be the real package, so the entry was right
// before. It is counted as recorded under its real package all the same: a
// selector asks for it by another name.
func TestAYarnAliasThatIsNotTheFirstSelector(t *testing.T) {
	res := parseYarnFixture(t, "yarn-alias-second-v1")
	if got, want := lockEntryList(res), []string{"@docusaurus/core@2.0.0-beta.17", "@docusaurus/react-loadable@5.5.2"}; !reflect.DeepEqual(got, want) {
		t.Errorf("entries %v\n      want %v", got, want)
	}
	wantAliased(t, res, 1)
	noNameOf(t, res, "react-loadable")
}

// A dependency declared as an alias is an edge to the package the alias
// names, which is the name that package's entry has. A package may ask for
// one package twice, under its own name and under an alias; an edge is a
// parent and the name of a child, so the two are one edge, and it carries
// the range declared under the package's own name. All three are in real
// lockfiles:
//
//	"@isaacs/cliui@^8.0.2":         string-width "^5.1.2"
//	                                string-width-cjs "npm:string-width@^4.2.0"
//	metro-source-map@0.81.0:        "@babel/traverse" "^7.25.3"
//	                                "@babel/traverse--for-generate-function-map" "npm:@babel/traverse@^7.25.3"
//	"@docusaurus/core@2.0.0-beta.17": "@docusaurus/react-loadable" "5.5.2"
//	                                react-loadable "npm:@docusaurus/react-loadable@5.5.2"
//
// The readers read a yarn.lock in the order of its lines: the same edges, in
// the same order, every time.
func TestAYarnEdgeToAnAliasEndsAtTheRealPackage(t *testing.T) {
	var first []LockfileEdge
	for run := range 20 {
		res := parseYarnFixture(t, "yarn-alias-beside-plain-v1")
		if got, want := edgesOf(res, "@isaacs/cliui@8.0.2"), []string{"string-width (^5.1.2)", "strip-ansi (^7.0.1)", "wrap-ansi (^8.1.0)"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("edges of @isaacs/cliui: %v\n                  want %v", got, want)
		}
		if run == 0 {
			first = res.Edges
		} else if !reflect.DeepEqual(res.Edges, first) {
			t.Fatalf("run %d read other edges, or in another order, than the first", run)
		}
	}
	res := parseYarnFixture(t, "yarn-alias-scoped-v1")
	if got, want := edgesOf(res, "metro-source-map@0.81.0"), []string{"@babel/traverse (^7.25.3)", "@babel/types (^7.25.2)",
		"flow-enums-runtime (^0.0.6)", "invariant (^2.2.4)", "metro-symbolicate (0.81.0)", "nullthrows (^1.1.1)", "ob1 (0.81.0)",
		"source-map (^0.5.6)", "vlq (^1.0.0)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("edges of metro-source-map: %v\n                   want %v", got, want)
	}
	res = parseYarnFixture(t, "yarn-alias-second-v1")
	var loadable []string
	for _, e := range edgesOf(res, "@docusaurus/core@2.0.0-beta.17") {
		if strings.Contains(e, "react-loadable") {
			loadable = append(loadable, e)
		}
	}
	if want := []string{"@docusaurus/react-loadable (5.5.2)", "react-loadable-ssr-addon-v5-slorber (^1.0.1)"}; !reflect.DeepEqual(loadable, want) {
		t.Errorf("edges of @docusaurus/core to react-loadable: %v\n                                       want %v", loadable, want)
	}
}

// A dependency declared as an alias of something that is no package name
// stays under its own name, as in a package-lock.json. NOT from a lockfile
// yarn wrote, and no yarn writes one: yarn 1.22.22 asks the registry for the
// package "a/b/c" and stops at its answer ("Not found"), and yarn 3.2.3 and
// 4.12.0 stop before that ("odd@npm:a/b/c@1.0.0 isn't supported by any
// available resolver"). The reader must not make a package of it all the
// same. A range is no package name either: for "real": "npm:^1.0.0" yarn
// 1.22.22 asks the registry for a package named "^1.0.0" and stops, and to
// yarn 3.2.3 and 4.12.0 it is a range of real.
func TestAYarnDependencyOnAnAliasOfNoPackageNameStaysUnderItsName(t *testing.T) {
	res := parseYarnText(t, `# yarn lockfile v1


parent@^1.0.0:
  version "1.0.0"
  dependencies:
    an-alias "npm:real@^1.0.0"
    m "npm:^1.0.0"
    odd "npm:a/b/c@1.0.0"
`)
	if got, want := lockEdgeConstraints(res), []string{
		"parent@1.0.0 > m (npm:^1.0.0)",
		"parent@1.0.0 > odd (npm:a/b/c@1.0.0)",
		"parent@1.0.0 > real (npm:real@^1.0.0)",
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("edges %v\n want %v", got, want)
	}
}

// A block is one installed package. Where its selectors ask for more than one
// (yarn 1 writes that for a "resolutions" entry: yarn1-resolutions-swap and
// the two beside it), the block's "resolved" address says which was
// installed. The blocks below are NOT yarn's, and have no address to say it:
// an alias beside a selector for another package, and two aliases of two
// packages. Two more hold an alias of something that is no package name,
// which every yarn refuses (the test above), and have no address either.
// Which package such a block is cannot be read. It is no entry, under any of
// its names, and has no edges; it is counted with the sources that are not
// the registry, as an alias of no package name is in a package-lock.json.
func TestAYarnAliasBlockThatNamesNoOnePackageIsLeftOutAndCounted(t *testing.T) {
	res := parseYarnText(t, `# yarn lockfile v1


"an-alias@npm:real@^1.0.0", other@^1.0.0:
  version "1.0.0"
  version "1.0.1"
  dependencies:
    kid "^1.0.0"

"a-one@npm:real@^2.0.0", "a-two@npm:another@^2.0.0":
  version "2.0.0"

"path-alias@npm:a/b/c@3.0.0":
  version "3.0.0"

"scope-alias@npm:@sc@3.1.0", scope-alias@^3.1.0:
  version "3.1.0"

kept@^4.0.0:
  version "4.0.0"
  dependencies:
    kid "^1.0.0"

"headers-only@npm:real@^5.0.0", other@^5.0.0:

last@^6.0.0:
  version "6.0.0"
`)
	// The block with no version line is no entry in any reading, and is not
	// counted as one left out; the block with two is counted once.
	wantLockfile(t, res, []string{"kept@4.0.0", "last@6.0.0"}, []string{"kept@4.0.0 > kid"}, 4)
	wantAliased(t, res, 0)
	// Such a block at the end of the file is counted where the file ends.
	res = parseYarnText(t, "# yarn lockfile v1\n\n\n\"an-alias@npm:real@^1.0.0\", other@^1.0.0:\n  version \"1.0.0\"\n")
	wantLockfile(t, res, []string{}, []string{}, 1)
}

// What the address of a block decides when the block's selectors do not
// settle on one package (they ask for two, or an alias among them names what
// is no package name), and what it does not. The first block is as yarn
// 1.22.22 wrote it (yarn1-resolutions-swap). The others are NOT yarn's: yarn
// writes a block's version before its address, an address once, and for a
// registry package the address of that package's own tarball; and yarn
// 1.22.22 refuses a project with an alias of no package name (for
// "real": "npm:^1.0.0" it asks the registry for a package named "^1.0.0").
// `"m@npm:^1.0.0"` is how yarn 2 and later write a plain selector of m.
func TestWhatTheAddressOfAYarn1BlockDecides(t *testing.T) {
	const sha = "#94d7f84322d0751207e15c46146f768c0e120d2d"
	for _, c := range []struct {
		name, block string
		entries     []string
		edges       []string
		leftOut     int
		aliased     int
	}{
		{"the package it names, when a selector asks for that package",
			`kid@^2.0.0, "kid@npm:real@1.0.0":
  version "1.0.0"
  resolved "http://127.0.0.1:4874/real/-/real-1.0.0.tgz` + sha + `"
  dependencies:
    plain "^3.0.0"
`, []string{"real@1.0.0"}, []string{"real@1.0.0 > plain"}, 0, 1},
		{"the package under its own name, when that is the one installed: no alias",
			`kid@2.1.0, "kid@npm:real@^1.0.0":
  version "2.1.0"
  resolved "http://127.0.0.1:4874/kid/-/kid-2.1.0.tgz` + sha + `"
`, []string{"kid@2.1.0"}, []string{}, 0, 0},
		{"written before the version, it decides all the same",
			`kid@^2.0.0, "kid@npm:real@1.0.0":
  resolved "http://127.0.0.1:4874/real/-/real-1.0.0.tgz` + sha + `"
  version "1.0.0"
`, []string{"real@1.0.0"}, []string{}, 0, 1},
		{"a scoped package, its slash written as %2f",
			`kid@^2.0.0, "kid@npm:@sc/real@1.1.0":
  version "1.1.0"
  resolved "http://127.0.0.1:4874/@sc%2freal/-/real-1.1.0.tgz` + sha + `"
`, []string{"@sc/real@1.1.0"}, []string{}, 0, 1},
		{"a package no selector asks for decides nothing",
			`kid@^2.0.0, "kid@npm:real@1.0.0":
  version "1.0.0"
  resolved "http://127.0.0.1:4874/other/-/other-1.0.0.tgz` + sha + `"
  dependencies:
    plain "^3.0.0"
`, []string{}, []string{}, 1, 0},
		{"an address that is not of the registry's layout decides nothing",
			`kid@^2.0.0, "kid@npm:real@1.0.0":
  version "1.0.0"
  resolved "https://npm.pkg.github.com/download/real/1.0.0/94d7f84322d0751207e15c46146f768c0e120d2d"
`, []string{}, []string{}, 1, 0},
		{"a tarball that is not the package's own decides nothing",
			`kid@^2.0.0, "kid@npm:real@1.0.0":
  version "1.0.0"
  resolved "http://127.0.0.1:4874/real/-/other-1.0.0.tgz` + sha + `"
`, []string{}, []string{}, 1, 0},
		{"the first address decides, and no later one",
			`kid@^2.0.0, "kid@npm:real@1.0.0":
  version "1.0.0"
  resolved "http://127.0.0.1:4874/other/-/other-1.0.0.tgz` + sha + `"
  resolved "http://127.0.0.1:4874/real/-/real-1.0.0.tgz` + sha + `"
`, []string{}, []string{}, 1, 0},
		{"an address that decides nothing, before the version: counted at the version",
			`kid@^2.0.0, "kid@npm:real@1.0.0":
  resolved "http://127.0.0.1:4874/other/-/other-1.0.0.tgz` + sha + `"
  version "1.0.0"
  version "1.0.1"
`, []string{}, []string{}, 1, 0},
		{"an alias of what is no package name, beside a plain selector: the package the address names",
			`"odd@npm:a/b/c@1.0.0", odd@^1.0.0:
  version "1.0.0"
  resolved "http://127.0.0.1:4874/odd/-/odd-1.0.0.tgz` + sha + `"
`, []string{"odd@1.0.0"}, []string{}, 0, 0},
		{"an alias of a range: the package the address names, which is the selector's own",
			`"m@npm:^1.0.0":
  version "1.0.5"
  resolved "https://registry.yarnpkg.com/m/-/m-1.0.5.tgz#cc"
  dependencies:
    plain "npm:^3.0.0"
`, []string{"m@1.0.5"}, []string{"m@1.0.5 > plain"}, 0, 0},
		{"an alias of a range, at the address of another package: no entry, and none named after the range",
			`"m@npm:^1.0.0":
  version "1.0.5"
  resolved "https://registry.yarnpkg.com/other/-/other-1.0.5.tgz#cc"
`, []string{}, []string{}, 1, 0},
		{"an alias of a range, with no address: no entry, and none named after the range",
			`"m@npm:^1.0.0":
  version "1.0.5"
`, []string{}, []string{}, 1, 0},
		{"an alias of a range beside an alias of a package, at that package's address: that package",
			`"m@npm:^1.0.0", "n@npm:real@^1.0.0":
  version "1.2.0"
  resolved "https://registry.yarnpkg.com/real/-/real-1.2.0.tgz#aa"
`, []string{"real@1.2.0"}, []string{}, 0, 1},
		{"no version: no entry was to be, and none is counted",
			`kid@^2.0.0, "kid@npm:real@1.0.0":
  resolved "http://127.0.0.1:4874/other/-/other-1.0.0.tgz` + sha + `"
`, []string{}, []string{}, 0, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			res := parseYarnText(t, "# yarn lockfile v1\n\n\n"+c.block+"\nlast@^6.0.0:\n  version \"6.0.0\"\n")
			entries := append([]string{"last@6.0.0"}, c.entries...)
			sort.Strings(entries)
			wantLockfile(t, res, entries, c.edges, c.leftOut)
			wantAliased(t, res, c.aliased)
		})
	}
}

// What the reading of aliases leaves as it was. NOT from a lockfile yarn
// wrote. yarn 1.22.22 gives two dependencies on one tarball at an address a
// block each (yarn1-two-urls-one-tarball). A yarn 1 lockfile may hold
// selectors of two names in one block all the same: the lockfile of VS Code
// has an alias and a plain selector in one (yarn-alias-beside-plain-v1), and
// how it came to be written so is not known. The first block below is that
// form for two addresses, which is no alias: it is named by its first
// selector. A header whose first selector has no name is no block, and
// nothing of it is counted.
func TestAYarnHeaderWithNoAliasIsReadAsItWas(t *testing.T) {
	res := parseYarnText(t, `# yarn lockfile v1


"bar@https://example.com/x-1.0.0.tgz", "foo@https://example.com/x-1.0.0.tgz":
  version "1.0.0"
  resolved "https://example.com/x-1.0.0.tgz#0000000000000000000000000000000000000001"

no-range, "an-alias@npm:real@^2.0.0":
  version "2.0.0"
  dependencies:
    kid "^1.0.0"
`)
	wantLockfile(t, res, []string{"bar@1.0.0"}, []string{}, 0)
	wantAliased(t, res, 0)
}

// A section of dependencies ends where it ended before an alias was read: at
// the next block, at the block's next field, and (yarn 1) at its version
// line. NOT from a lockfile yarn wrote, and no project makes yarn write one:
// yarn 1.22.22, 3.2.3 and 4.12.0 write a blank line between blocks, the
// version first, and nothing under a field that holds nothing. The lines four
// spaces in that follow the end of a section are no dependencies.
func TestAYarnSectionOfDependenciesEndsWhereItDid(t *testing.T) {
	res := parseYarnText(t, `# yarn lockfile v1


first@^1.0.0:
  version "1.0.0"
  dependencies:
    an-alias "npm:real@^1.0.0"
second@^2.0.0:
    not-a-dependency "^9.0.0"
  version "2.0.0"
  dependencies:
    kid "^1.0.0"
  somethingElse:
    not-a-dependency "^9.0.0"
third@^3.0.0:
  dependencies:
    b-alias "npm:real@^1.0.0"
  version "3.0.0"
    not-a-dependency "^9.0.0"
`)
	if got, want := lockEdgeConstraints(res), []string{
		"first@1.0.0 > real (npm:real@^1.0.0)",
		"second@2.0.0 > kid (^1.0.0)",
		"third@ > real (npm:real@^1.0.0)",
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("yarn 1: edges %v\n        want %v", got, want)
	}
	res = parseYarnText(t, `__metadata:
  version: 8

"first@npm:^1.0.0":
  version: 1.0.0
  resolution: "first@npm:1.0.0"
  dependencies:
    an-alias: "npm:real@^1.0.0"
"second@npm:^2.0.0":
    not-a-dependency: "npm:^9.0.0"
  version: 2.0.0
  resolution: "second@npm:2.0.0"
  dependencies:
    b-alias: "npm:real@^1.0.0"
  optionalDependencies:
    kid: "npm:^1.0.0"
  bin:
    not-a-dependency: bin/x
"third@npm:^3.0.0":
  version: 3.0.0
  dependencies:
    kid: "npm:^1.0.0"
  resolution: "third@npm:3.0.0"
    not-a-dependency: "npm:^9.0.0"
`)
	if got, want := lockEdgeConstraints(res), []string{
		"first@1.0.0 > real (npm:real@^1.0.0)",
		"second@2.0.0 > kid (npm:^1.0.0)",
		"second@2.0.0 > real (npm:real@^1.0.0)",
		"third@3.0.0 > kid (npm:^1.0.0)",
	}; !reflect.DeepEqual(got, want) {
		t.Errorf("yarn 4: edges %v\n        want %v", got, want)
	}
}

// The dependencies of a package are sorted only where one of them is an
// alias. Every other package's edges stay in the order of the file's lines,
// after a package with an alias too. NOT from a lockfile yarn wrote, and no
// project makes yarn write one: yarn writes a package's dependencies in the
// order of their names, those named as a field is first (the
// yarn-field-names fixtures).
func TestYarnEdgesOfAPackageWithNoAliasKeepTheOrderOfTheFile(t *testing.T) {
	order := func(res *LockfileResult, parent string) []string {
		var out []string
		for _, e := range res.Edges {
			if e.ParentName == parent {
				out = append(out, e.ChildName)
			}
		}
		return out
	}
	res := parseYarnText(t, `# yarn lockfile v1


with-alias@^1.0.0:
  version "1.0.0"
  dependencies:
    zz "^1.0.0"
    an-alias "npm:real@^1.0.0"
    aa "^1.0.0"

plain@^2.0.0:
  version "2.0.0"
  dependencies:
    zz "^1.0.0"
    mm "^1.0.0"
    aa "^1.0.0"
`)
	if got, want := order(res, "with-alias"), []string{"aa", "real", "zz"}; !reflect.DeepEqual(got, want) {
		t.Errorf("yarn 1, a package with an alias: %v, want %v", got, want)
	}
	if got, want := order(res, "plain"), []string{"zz", "mm", "aa"}; !reflect.DeepEqual(got, want) {
		t.Errorf("yarn 1, a package with none: %v, want the file's order %v", got, want)
	}
	res = parseYarnText(t, `__metadata:
  version: 8

"with-alias@npm:^1.0.0":
  version: 1.0.0
  resolution: "with-alias@npm:1.0.0"
  dependencies:
    zz: "npm:^1.0.0"
    an-alias: "npm:real@^1.0.0"
    aa: "npm:^1.0.0"

"plain@npm:^2.0.0":
  version: 2.0.0
  resolution: "plain@npm:2.0.0"
  dependencies:
    zz: "npm:^1.0.0"
    mm: "npm:^1.0.0"
    aa: "npm:^1.0.0"
`)
	if got, want := order(res, "with-alias"), []string{"aa", "real", "zz"}; !reflect.DeepEqual(got, want) {
		t.Errorf("yarn 4, a package with an alias: %v, want %v", got, want)
	}
	if got, want := order(res, "plain"), []string{"zz", "mm", "aa"}; !reflect.DeepEqual(got, want) {
		t.Errorf("yarn 4, a package with none: %v, want the file's order %v", got, want)
	}
}

// What is stored for a lockfile with aliases, and what the scan and the SBOMs
// are built from: no row is named after an alias, and the real package has a
// row at the version the alias block holds.
func TestNoStoredYarnRowIsNamedAfterAnAlias(t *testing.T) {
	for fixture, want := range map[string][]string{
		"yarn-alias-beside-plain-v1": {"@isaacs/cliui@8.0.2", "string-width@4.2.0", "string-width@4.2.3", "string-width@5.1.2",
			"strip-ansi@6.0.0", "strip-ansi@6.0.1", "strip-ansi@7.1.0", "wrap-ansi@7.0.0", "wrap-ansi@8.1.0"},
		"yarn-alias-berry-v8": {"@isaacs/cliui@8.0.2", "string-width@4.2.3", "string-width@5.1.2",
			"strip-ansi@6.0.1", "strip-ansi@7.1.2", "wrap-ansi@7.0.0", "wrap-ansi@8.1.0"},
	} {
		res := parseYarnFixture(t, fixture)
		rows := rowsOfLockfile(parsedLockfile{Path: "yarn.lock", Result: res}, map[string]bool{}, true)
		var packages []string
		for _, p := range rows.Packages {
			packages = append(packages, p.PackageName+"@"+p.ResolvedVersion)
		}
		sort.Strings(packages)
		if !reflect.DeepEqual(packages, want) {
			t.Errorf("%s: package rows %v\n want %v", fixture, packages, want)
		}
		for _, e := range rows.Edges {
			if strings.HasSuffix(e.ParentName, "-cjs") || strings.HasSuffix(e.ChildName, "-cjs") {
				t.Errorf("%s: an edge row names an alias: %s@%s > %s", fixture, e.ParentName, e.ParentVersion, e.ChildName)
			}
		}
		if inv := rows.Inventory[0]; inv.EntryCount != len(want) {
			t.Errorf("%s: the lockfile counts %d entries, want %d", fixture, inv.EntryCount, len(want))
		}
	}
	// A dependency the project declares as an alias is declared, to the
	// package.json reader too, under the package the alias names
	// ("@types/ol-ext": "npm:@siedlerchr/types-ol-ext@2.3.0" is the
	// dependency @siedlerchr/types-ol-ext). The lockfile's row for that
	// package is the dependency's locked version: a row of a declared
	// dependency, which is stored when only those are.
	res := parseYarnFixture(t, "yarn-alias-berry-v6")
	declared := map[string]bool{pkgid.MatchKey("npm", "@siedlerchr/types-ol-ext"): true, pkgid.MatchKey("npm", "ol-ext"): true}
	var direct []string
	for _, p := range rowsOfLockfile(parsedLockfile{Path: "yarn.lock", Result: res}, declared, false).Packages {
		direct = append(direct, fmt.Sprintf("%s@%s direct=%v", p.PackageName, p.ResolvedVersion, p.Direct))
	}
	sort.Strings(direct)
	if want := []string{"@siedlerchr/types-ol-ext@2.3.0 direct=true", "ol-ext@4.0.2 direct=true"}; !reflect.DeepEqual(direct, want) {
		t.Errorf("rows of the declared dependencies: %v\n                             want %v", direct, want)
	}
}

// A lockfile yarn 4.12.0 wrote (Jenkins). Every selector of a block is in one
// quoted header, and the block says what was installed in "resolution":
//
//	"string-width-cjs@npm:string-width@^4.2.0, string-width@npm:^4.1.0, string-width@npm:^4.2.3":
//	  resolution: "string-width@npm:4.2.3"
//	"wrap-ansi-cjs@npm:wrap-ansi@^7.0.0":
//	  resolution: "wrap-ansi@npm:7.0.0"
//
// The entry is the package the resolution names. In this format "npm:" also
// stands before every plain range ("emoji-regex: "npm:^8.0.0""), which is no
// alias: those edges are as they were.
func TestAYarnBerryAliasIsRecordedUnderItsResolution(t *testing.T) {
	res := parseYarnFixture(t, "yarn-alias-berry-v8")
	wantLockfile(t, res,
		[]string{"@isaacs/cliui@8.0.2", "string-width@4.2.3", "string-width@5.1.2", "strip-ansi@6.0.1", "strip-ansi@7.1.2", "wrap-ansi@7.0.0", "wrap-ansi@8.1.0"},
		[]string{
			"@isaacs/cliui@8.0.2 > string-width", "@isaacs/cliui@8.0.2 > strip-ansi", "@isaacs/cliui@8.0.2 > wrap-ansi",
			"string-width@4.2.3 > emoji-regex", "string-width@4.2.3 > is-fullwidth-code-point", "string-width@4.2.3 > strip-ansi",
			"string-width@5.1.2 > eastasianwidth", "string-width@5.1.2 > emoji-regex", "string-width@5.1.2 > strip-ansi",
			"strip-ansi@6.0.1 > ansi-regex", "strip-ansi@7.1.2 > ansi-regex",
			"wrap-ansi@7.0.0 > ansi-styles", "wrap-ansi@7.0.0 > string-width", "wrap-ansi@7.0.0 > strip-ansi",
			"wrap-ansi@8.1.0 > ansi-styles", "wrap-ansi@8.1.0 > string-width", "wrap-ansi@8.1.0 > strip-ansi",
		}, 0)
	wantAliased(t, res, 3)
	noNameOf(t, res, "string-width-cjs", "strip-ansi-cjs", "wrap-ansi-cjs")
	if got, want := edgesOf(res, "@isaacs/cliui@8.0.2"), []string{"string-width (npm:^5.1.2)", "strip-ansi (npm:^7.0.1)", "wrap-ansi (npm:^8.1.0)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("edges of @isaacs/cliui: %v\n                  want %v", got, want)
	}
	if got, want := edgesOf(res, "string-width@4.2.3"), []string{"emoji-regex (npm:^8.0.0)", "is-fullwidth-code-point (npm:^3.0.0)", "strip-ansi (npm:^6.0.1)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("edges of string-width@4.2.3: %v\n                       want %v", got, want)
	}
	// The project's own block lists what it asks for; none of it is in this
	// fixture's blocks.
	if !res.DirectKnown {
		t.Error("the project's own block was not read")
	}
	for _, e := range res.Entries {
		if e.Direct {
			t.Errorf("%s@%s is flagged as the project's own dependency", e.Name, e.Version)
		}
	}
}

// A lockfile yarn 3.2.3 wrote (Grafana), where the project itself declares
// the alias:
//
//	"grafana@workspace:.":
//	  dependencies:
//	    "@types/ol-ext": "npm:@siedlerchr/types-ol-ext@2.3.0"
//	"@types/ol-ext@npm:@siedlerchr/types-ol-ext@2.3.0":
//	  resolution: "@siedlerchr/types-ol-ext@npm:2.3.0"
//
// The entry is @siedlerchr/types-ol-ext, and it is flagged as the project's
// own dependency: the flag follows the declaration to the package it names.
//
// A block whose resolution is not from the registry (a patch, an address) is
// read as it was, by its selector: nothing about it is decided here.
func TestAYarnBerryAliasTheProjectDeclares(t *testing.T) {
	res := parseYarnFixture(t, "yarn-alias-berry-v6")
	wantLockfile(t, res,
		[]string{"@siedlerchr/types-ol-ext@2.3.0", "jspdf@2.5.1", "ol-ext@4.0.2", "resolve@1.22.0", "tether-drop@1.5.0"},
		[]string{
			"@siedlerchr/types-ol-ext@2.3.0 > jspdf",
			"jspdf@2.5.1 > @babel/runtime", "jspdf@2.5.1 > atob", "jspdf@2.5.1 > btoa", "jspdf@2.5.1 > canvg",
			"jspdf@2.5.1 > core-js", "jspdf@2.5.1 > dompurify", "jspdf@2.5.1 > fflate", "jspdf@2.5.1 > html2canvas",
			"resolve@1.22.0 > is-core-module", "resolve@1.22.0 > path-parse", "resolve@1.22.0 > supports-preserve-symlinks-flag",
			"tether-drop@1.5.0 > tether",
		}, 0)
	wantAliased(t, res, 1)
	noNameOf(t, res, "@types/ol-ext")
	var direct []string
	for _, e := range res.Entries {
		if e.Direct {
			direct = append(direct, e.Name+"@"+e.Version)
		}
	}
	sort.Strings(direct)
	if want := []string{"@siedlerchr/types-ol-ext@2.3.0", "ol-ext@4.0.2", "tether-drop@1.5.0"}; !reflect.DeepEqual(direct, want) {
		t.Errorf("flagged as the project's own dependencies: %v\n                                     want %v", direct, want)
	}
}

// What decides in a lockfile of yarn 2 or later, and what does not, on files
// yarn does not write. NOT from a lockfile yarn wrote: the text is in the
// form yarn 4 writes, and each case holds one thing yarn 3.2.3 and 4.12.0
// never did in the lockfiles they wrote for these tests. They write a block's
// fields in one order (version, resolution, dependencies), one resolution to
// a block, every selector with a name, and for a package from the registry a
// resolution of that package's own name; and they refuse a project whose
// alias names what is no package name. What they do write is read in
// lockfile_parser_yarn_runs_test.go.
func TestWhatNamesAYarnBerryBlock(t *testing.T) {
	const head = "__metadata:\n  version: 8\n  cacheKey: 10c0\n\n"
	for _, c := range []struct {
		name, text string
		entries    []string
		edges      []string
		notReg     int
		aliased    int
	}{
		{"the resolution, wherever in the block it is written",
			`"an-alias@npm:real@^1.0.0":
  dependencies:
    kid: "npm:^2.0.0"
  version: 1.0.0
  optionalDependencies:
    opt: "npm:^3.0.0"
  resolution: "real@npm:1.0.0"
`, []string{"real@1.0.0"}, []string{"real@ > kid", "real@1.0.0 > opt"}, 0, 1},
		{"the first resolution of a block, and no dependency named resolution",
			`"an-alias@npm:real@^1.0.0":
  version: 1.0.0
  resolution: "real@npm:1.0.0"
  resolution: "another@npm:1.0.0"
  dependencies:
    resolution: "npm:^2.0.0"
`, []string{"real@1.0.0"}, []string{"real@1.0.0 > resolution"}, 0, 1},
		{"a resolution that is not from the registry gives no name, whatever name it holds",
			`"from-git@https://github.com/o/r":
  version: 2.0.0
  resolution: "renamed@https://github.com/o/r.git#commit=0123456789abcdef0123456789abcdef01234567"
`, []string{"from-git@2.0.0"}, []string{}, 0, 0},
		{"a block with no resolution is read by its first selector, as it was",
			`"an-alias@npm:real@^1.0.0":
  version: 1.0.0
  dependencies:
    kid: "npm:^2.0.0"
`, []string{"an-alias@1.0.0"}, []string{"an-alias@1.0.0 > kid"}, 0, 0},
		{"the resolution, written before the version",
			`"an-alias@npm:real@^1.0.0":
  resolution: "real@npm:1.0.0"
  version: 1.0.0
`, []string{"real@1.0.0"}, []string{}, 0, 1},
		{"a dependency named resolution in a block that has no resolution",
			`"no-field@npm:^1.0.0":
  version: 1.0.0
  dependencies:
    resolution: "npm:^2.0.0"
    kid: "npm:^3.0.0"
`, []string{"no-field@1.0.0"}, []string{"no-field@1.0.0 > kid", "no-field@1.0.0 > resolution"}, 0, 0},
		{"a resolution that names no package is left out and counted",
			`"an-alias@npm:real@^1.0.0":
  version: 1.0.0
  dependencies:
    before: "npm:^2.0.0"
  resolution: "a/b/c@npm:1.0.0"
  version: 1.0.1
  optionalDependencies:
    after: "npm:^2.0.0"

"kept@npm:^4.0.0":
  version: 4.0.0
  resolution: "kept@npm:4.0.0"
`, []string{"kept@4.0.0"}, []string{}, 1, 0},
		{"a header whose first selector has no name is no block, as it was",
			`"no-range, an-alias@npm:real@^1.0.0":
  version: 1.0.0
  resolution: "real@npm:1.0.0"
  dependencies:
    kid: "npm:^2.0.0"
`, []string{}, []string{}, 0, 0},
		{"a piece of the header that is no selector asks for nothing",
			`"real@npm:>=1.0.0, <2.0.0":
  version: 1.5.0
  resolution: "real@npm:1.5.0"
`, []string{"real@1.5.0"}, []string{}, 0, 0},
		{"a plain range, a tag and an address are no aliases; an alias is",
			`"parent@npm:^1.0.0":
  version: 1.0.0
  resolution: "parent@npm:1.0.0"
  dependencies:
    plain: "npm:^2.0.0"
    tagged: "npm:next"
    typescript: "patch:typescript@npm%3A^5.0.0#optional!builtin<compat/typescript>"
    local: "workspace:^"
    an-alias: "npm:@sc/real@^3.0.0"
    real: "npm:^1.0.0"
    zz-alias: "npm:real@^1.0.0"
`, []string{"parent@1.0.0"}, []string{"parent@1.0.0 > @sc/real", "parent@1.0.0 > local", "parent@1.0.0 > plain",
				"parent@1.0.0 > real", "parent@1.0.0 > tagged", "parent@1.0.0 > typescript"}, 0, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			res := parseYarnText(t, head+c.text)
			wantLockfile(t, res, c.entries, c.edges, c.notReg)
			wantAliased(t, res, c.aliased)
		})
	}
}

// How a dependency is declared, as each tool reads it. npm and yarn 1 take
// "npm:<name>" with no range for an alias; yarn 2 and later take it for a tag
// or a range of the dependency's own package, and only "npm:<name>@<range>"
// for an alias. yarn itself was asked: yarn 1.22.22 installed real for
// "npm:real" and the package next for "npm:next"; yarn 3.2.3 and 4.12.0
// installed the tag next of the dependency's own package for "npm:next", and
// refuse "npm:@sc/real".
func TestHowADependencyIsDeclared(t *testing.T) {
	for _, c := range []struct {
		spec                 string
		name                 string
		alias, ranged        bool
		yarn1Name, yarn2Name string
	}{
		{"npm:string-width@^4.2.0", "string-width", true, true, "string-width", "string-width"},
		{"npm:@sc/real@^1.0.0", "@sc/real", true, true, "@sc/real", "@sc/real"},
		{"npm:ms", "ms", true, false, "ms", "key"},
		{"npm:@types/uuid", "@types/uuid", true, false, "@types/uuid", "key"},
		{"npm:next", "next", true, false, "next", "key"},
		{"npm:a/b/c@1.0.0", "", true, true, "key", "key"},
		{"npm:@sc@1.0.0", "", true, true, "key", "key"},
		{"npm:", "", true, false, "key", "key"},
		// What an alias names must be able to be a package's name: a range
		// and a text with a space are not, an old name in capitals is.
		{"npm:^1.0.0", "", true, false, "key", "key"},
		{"npm:>=1.0.0 <2", "", true, false, "key", "key"},
		{"npm:two words@^1.0.0", "", true, true, "key", "key"},
		{"npm:^1.0.0@^2.0.0", "", true, true, "key", "key"},
		{"npm:JSONStream@^1.3.5", "JSONStream", true, true, "JSONStream", "JSONStream"},
		{"^1.0.0", "", false, false, "key", "key"},
		{"", "", false, false, "key", "key"},
		{"workspace:^", "", false, false, "key", "key"},
		{"patch:typescript@npm%3A^5.0.0#optional!builtin<compat/typescript>", "", false, false, "key", "key"},
		{"https://github.com/o/r", "", false, false, "key", "key"},
	} {
		name, alias, ranged := npmAliasOf(c.spec)
		if name != c.name || alias != c.alias || ranged != c.ranged {
			t.Errorf("npmAliasOf(%q) = %q, alias %v, ranged %v; want %q, %v, %v", c.spec, name, alias, ranged, c.name, c.alias, c.ranged)
		}
		if got := npmDependencyName("key", c.spec); got != c.yarn1Name {
			t.Errorf("npmDependencyName(key, %q) = %q, want %q", c.spec, got, c.yarn1Name)
		}
		if got := yarnBerryDependencyName("key", c.spec); got != c.yarn2Name {
			t.Errorf("yarnBerryDependencyName(key, %q) = %q, want %q", c.spec, got, c.yarn2Name)
		}
	}
	// A plain range as yarn 4 writes every dependency: not an alias.
	if got := yarnBerryDependencyName("emoji-regex", "npm:^8.0.0"); got != "emoji-regex" {
		t.Errorf("yarnBerryDependencyName(emoji-regex, npm:^8.0.0) = %q, want emoji-regex", got)
	}
	// yarn 1 reads what npm reads, and takes the protocol "yarn:" for an alias
	// as well (yarn 1.22.22 installed real for "yarn:real@^1.0.0"). npm does
	// not know the protocol, and yarn 3.2.3 and 4.12.0 refuse it.
	for _, c := range []struct{ spec, yarn1 string }{
		{"yarn:real@^1.0.0", "real"}, {"yarn:@sc/real@^1.0.0", "@sc/real"}, {"yarn:real", "real"},
		{"yarn:a/b/c@1.0.0", "key"}, {"yarn:", "key"}, {"yarnish:real@1", "key"},
		{"yarn:^1.0.0", "key"}, {"npm:^1.0.0", "key"},
		{"npm:real@^1.0.0", "real"}, {"npm:real", "real"}, {"npm:a/b/c@1.0.0", "key"}, {"^1.0.0", "key"}, {"", "key"},
	} {
		if got := yarnV1DependencyName("key", c.spec); got != c.yarn1 {
			t.Errorf("yarnV1DependencyName(key, %q) = %q, want %q", c.spec, got, c.yarn1)
		}
		if !strings.HasPrefix(c.spec, "yarn") {
			continue
		}
		if npm, later := npmDependencyName("key", c.spec), yarnBerryDependencyName("key", c.spec); npm != "key" || later != "key" {
			t.Errorf("%q is read as an alias where it is none: npm %q, yarn 2 and later %q", c.spec, npm, later)
		}
	}
	// The protocol in another case. npm reads it in any case: npm 11.21.3
	// installed real for "up": "NPM:real@^1.0.0". yarn reads it in lower case
	// only: for that dependency, and for "up": "Yarn:real@^1.0.0", yarn
	// 1.22.22 asked the registry for the package up, and yarn 3.2.3 and
	// 4.12.0 refuse the first ("isn't supported by any available resolver").
	for _, c := range []struct{ spec, npm, yarn1, later string }{
		{"NPM:real@^1.0.0", "real", "key", "key"},
		{"Npm:real", "real", "key", "key"},
		{" NPM:@sc/real@^1 ", "@sc/real", "key", "key"},
		{"Yarn:real@^1.0.0", "key", "key", "key"},
		{"YARN:real", "key", "key", "key"},
		{" npm:real@^1.0.0 ", "real", "real", "real"},
	} {
		if got := npmDependencyName("key", c.spec); got != c.npm {
			t.Errorf("npmDependencyName(key, %q) = %q, want %q", c.spec, got, c.npm)
		}
		if got := yarnV1DependencyName("key", c.spec); got != c.yarn1 {
			t.Errorf("yarnV1DependencyName(key, %q) = %q, want %q", c.spec, got, c.yarn1)
		}
		if got := yarnBerryDependencyName("key", c.spec); got != c.later {
			t.Errorf("yarnBerryDependencyName(key, %q) = %q, want %q", c.spec, got, c.later)
		}
	}
}

// A yarn.lock whose protocol is in another case is NOT a lockfile yarn wrote
// (yarn 1.22.22, 3.2.3 and 4.12.0 each end without one for
// "up": "NPM:real@^1.0.0"). To yarn 1 the selector is a range of the package
// up, so the block is read as a block with no alias is, by its selector's
// name, and a dependency declared so is an edge to the name it is declared
// under.
func TestAYarnProtocolInAnotherCaseIsNoAlias(t *testing.T) {
	res := parseYarnText(t, `# yarn lockfile v1


"up@NPM:real@^1.0.0":
  version "1.2.0"
  resolved "https://registry.yarnpkg.com/real/-/real-1.2.0.tgz#aa"
  dependencies:
    kid "Yarn:real@^1.0.0"
    other "NPM:real@^1.0.0"

"shout@YARN:real@^1.0.0":
  version "1.0.0"
`)
	wantLockfile(t, res, []string{"shout@1.0.0", "up@1.2.0"}, []string{"up@1.2.0 > kid", "up@1.2.0 > other"}, 0)
	wantAliased(t, res, 0)
	res = parseYarnText(t, `__metadata:
  version: 8

"parent@npm:^1.0.0":
  version: 1.0.0
  resolution: "parent@npm:1.0.0"
  dependencies:
    up: "NPM:real@^1.0.0"
`)
	wantLockfile(t, res, []string{"parent@1.0.0"}, []string{"parent@1.0.0 > up"}, 0)
	wantAliased(t, res, 0)
}

// The edges of one package's dependencies, settled: every arrangement of the
// same declarations gives the same edges, in the same order.
func TestSettlingAliasEdgesDoesNotDependOnTheirOrder(t *testing.T) {
	decls := [][2]string{
		{"real", "^2.0.0"}, {"b-alias", "npm:real@^1.0.0"}, {"a-alias", "npm:real@^1.5.0"},
		{"only-b", "npm:other@^3.0.0"}, {"only-a", "npm:other@^3.1.0"},
		{"plain", "^4.0.0"}, {"plain", "^4.0.1"}, {"own", "npm:own@^5.0.0"}, {"odd", "npm:a/b/c@6"},
		{"chain", "npm:link@^7"}, {"link", "npm:end@^8"},
	}
	want := []string{
		"p@1 > end (npm:end@^8)", "p@1 > link (npm:link@^7)", "p@1 > odd (npm:a/b/c@6)", "p@1 > other (npm:other@^3.1.0)",
		"p@1 > own (npm:own@^5.0.0)", "p@1 > plain (^4.0.0)", "p@1 > plain (^4.0.1)", "p@1 > real (^2.0.0)",
	}
	for shift := range len(decls) {
		edges := []LockfileEdge{{ParentName: "before", ParentVersion: "0", ChildName: "kept", Constraint: "as it is"}}
		for i := range decls {
			d := decls[(i+shift)%len(decls)]
			edges = append(edges, LockfileEdge{ParentName: "p", ParentVersion: "1", ChildName: d[0], Constraint: d[1]})
		}
		edges = npmSettleAliasEdges(edges, 1, npmDependencyName)
		if edges[0] != (LockfileEdge{ParentName: "before", ParentVersion: "0", ChildName: "kept", Constraint: "as it is"}) {
			t.Fatalf("an edge before the package's own was changed: %+v", edges[0])
		}
		var got []string
		for _, e := range edges[1:] {
			got = append(got, fmt.Sprintf("%s@%s > %s (%s)", e.ParentName, e.ParentVersion, e.ChildName, e.Constraint))
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("declarations from the %dth on: %v\n want %v", shift, got, want)
		}
	}
	// Nothing to settle: no edges of the package's own.
	if got := npmSettleAliasEdges(nil, 0, npmDependencyName); len(got) != 0 {
		t.Errorf("no edges settled to %v", got)
	}
}
