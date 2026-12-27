// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// Lockfiles yarn itself wrote for these tests. The yarn1-*, yarn3-* and
// yarn4-* fixtures, and the three yarn-field-names-* fixtures, are what yarn
// 1.22.22, yarn 3.2.3 and yarn 4.12.0 wrote for small projects, one for each
// shape. Each yarn was run offline, with install scripts off, against a
// registry on the test machine that held only the tests' own packages (hence
// the addresses at 127.0.0.1:4874). A fixture is the whole lockfile of its
// project, as yarn left it.
//
// The packages are a package.json each:
//
//	real 1.0.0, 1.5.0, 2.0.0     @sc/real 1.1.0, 4.0.0     kid 1.0.0, 2.1.0     plain 3.0.0
//	dep 4.2.3 (kid ^1.0.0), dep 5.1.2 (kid ^2.0.0)
//	user-a 1.0.0         "dep-cjs": "npm:dep@^4.2.0"
//	user-b 1.0.0         "dep-cjs": "npm:dep@^5.0.0"
//	two-alias 1.0.0      "z-two": "npm:real@^2.0.0", "a-one": "npm:real@^1.0.0", plain ^3.0.0,
//	                     and, optional, "@my/alias": "npm:@sc/real@^4.0.0"
//	asks-a-tag 1.0.0     tagged "next", "t-alias": "npm:tagged@next", real ^1.0.0,
//	                     "zz-alias": "npm:real@^1.0.0", "an-alias": "npm:@sc/real@^4.0.0"
//	tagged 1.0.0, and 2.0.0-beta.1 under the tag next     next 15.0.0     brings-next 1.0.0 (next ^15.0.0)
//	uses-yarn-protocol 1.0.0   "y-alias": "yarn:real@^1.0.0", real ^2.0.0, "y-only": "yarn:@sc/real@^1.0.0"
//	parent-of-kid 1.0.0 (kid ^2.0.0)     parent-of-alias 1.0.0 ("kid": "npm:real@^1.0.0")
//
// What a test expects is what yarn installed, which every block says of
// itself: the package in a yarn 1 block's "resolved" address, the
// "resolution" of a later one.

import (
	"reflect"
	"testing"
)

// yarnRun is one lockfile yarn wrote: what its project asked for, and what
// the lockfile is to be read as.
type yarnRun struct {
	fixture, project string
	entries          []string
	edges            []string // each with the range it carries
	aliased          int
	direct           []string // nil for yarn 1, which does not write the project's own block
}

var yarnRuns = []yarnRun{
	// yarn 1.22.22. One alias name, "dep-cjs", declared by two packages with
	// two ranges, beside the package under its own name:
	//
	//	"dep-cjs@npm:dep@^4.2.0":   dep-4.2.3.tgz
	//	"dep-cjs@npm:dep@^5.0.0":   dep-5.1.2.tgz
	//	dep@^4.2.3:                 dep-4.2.3.tgz
	//
	// yarn 1.22.22 gives the alias a block of its own, where the lockfile of
	// VS Code (yarn-alias-beside-plain-v1) has an alias and the plain selector
	// in one block. Each alias block is the real package at its own version.
	{"yarn1-alias-two-versions", `"user-a": "^1.0.0", "user-b": "^1.0.0", "dep": "^4.2.3"`,
		[]string{"dep@4.2.3", "dep@4.2.3", "dep@5.1.2", "kid@1.0.0", "kid@2.1.0", "user-a@1.0.0", "user-b@1.0.0"},
		[]string{"dep@4.2.3 > kid (^1.0.0)", "dep@4.2.3 > kid (^1.0.0)", "dep@5.1.2 > kid (^2.0.0)",
			"user-a@1.0.0 > dep (npm:dep@^4.2.0)", "user-b@1.0.0 > dep (npm:dep@^5.0.0)"},
		2, nil},
	// An alias of the package's own name is no alias, and shares the block of
	// the plain selector: `kid@^2.0.0, "kid@npm:kid@^2.0.0":`.
	{"yarn1-alias-own-name", `"kid": "npm:kid@^2.0.0", "dep": "^5.0.0"`,
		[]string{"dep@5.1.2", "kid@2.1.0"}, []string{"dep@5.1.2 > kid (^2.0.0)"}, 0, nil},
	// Two aliases of one package in one parent, and none under the package's
	// own name: one edge, from the alias whose name sorts first.
	//
	//	two-alias@^1.0.0:
	//	  dependencies:
	//	    a-one "npm:real@^1.0.0"
	//	    plain "^3.0.0"
	//	    z-two "npm:real@^2.0.0"
	//	  optionalDependencies:
	//	    "@my/alias" "npm:@sc/real@^4.0.0"
	{"yarn1-two-aliases-one-parent", `"two-alias": "^1.0.0"`,
		[]string{"@sc/real@4.0.0", "plain@3.0.0", "real@1.5.0", "real@2.0.0", "two-alias@1.0.0"},
		[]string{"two-alias@1.0.0 > @sc/real (npm:@sc/real@^4.0.0)", "two-alias@1.0.0 > plain (^3.0.0)", "two-alias@1.0.0 > real (npm:real@^1.0.0)"},
		3, nil},
	// An alias with no range is an alias of any version to yarn 1:
	// `"foo-real@npm:real":` is real 2.0.0, `"foo-sc@npm:@sc/real":` is
	// @sc/real 4.0.0. (yarn 3.2.3 and 4.12.0 refuse the same project: to them
	// "npm:real" is the tag real of the package foo-real, which the registry
	// does not have, and "npm:@sc/real" "isn't supported by any available
	// resolver".)
	{"yarn1-alias-no-range", `"foo-real": "npm:real", "foo-sc": "npm:@sc/real", "real": "1.5.0"`,
		[]string{"@sc/real@4.0.0", "real@1.5.0", "real@2.0.0"}, []string{}, 2, nil},
	// An alias with a scoped name, and aliases of a scoped package.
	{"yarn1-alias-scoped", `"@my/alias": "npm:real@2.0.0", "sc-alias": "npm:@sc/real@^1.0.0", "@my/sc": "npm:@sc/real@^4.0.0"`,
		[]string{"@sc/real@1.1.0", "@sc/real@4.0.0", "real@2.0.0"}, []string{}, 3, nil},
	// A parent that asks for a package by its own name and by an alias, for a
	// tag, and for the tagged package through an alias. yarn 1 writes a tag
	// without quotes:
	//
	//	asks-a-tag@^1.0.0:
	//	  dependencies:
	//	    an-alias "npm:@sc/real@^4.0.0"
	//	    real "^1.0.0"
	//	    t-alias "npm:tagged@next"
	//	    tagged next
	//	    zz-alias "npm:real@^1.0.0"
	//
	// One edge to each package, with the range declared under the package's
	// own name.
	{"yarn1-parent-asks-a-tag", `"asks-a-tag": "^1.0.0"`,
		[]string{"@sc/real@4.0.0", "asks-a-tag@1.0.0", "real@1.5.0", "real@1.5.0", "tagged@2.0.0-beta.1", "tagged@2.0.0-beta.1"},
		[]string{"asks-a-tag@1.0.0 > @sc/real (npm:@sc/real@^4.0.0)", "asks-a-tag@1.0.0 > real (^1.0.0)", "asks-a-tag@1.0.0 > tagged (next)"},
		3, nil},
	// To yarn 1, "npm:" before one word is an alias of the package of that
	// name: `"tagged@npm:next":` is the package next, at 15.0.0. (To yarn 2
	// and later the same declaration is the tag next of the package tagged:
	// yarn4-tag-and-package-next.)
	{"yarn1-npm-word", `"tagged": "npm:next"`, []string{"next@15.0.0"}, []string{}, 1, nil},
	// yarn 1 takes the protocol "yarn:" for an alias, as it takes "npm:":
	//
	//	"y-alias@yarn:real@^1.0.0":       real-1.5.0.tgz
	//	"y-only@yarn:@sc/real@^1.0.0":    @sc/real/-/real-1.1.0.tgz
	//	"y-top@yarn:real@1.0.0":          real-1.0.0.tgz
	//	uses-yarn-protocol@^1.0.0:
	//	  dependencies:
	//	    real "^2.0.0"
	//	    y-alias "yarn:real@^1.0.0"
	//	    y-only "yarn:@sc/real@^1.0.0"
	//
	// (yarn 3.2.3 and 4.12.0 refuse such a dependency: it "isn't supported by
	// any available resolver".)
	{"yarn1-yarn-protocol", `"uses-yarn-protocol": "^1.0.0", "y-top": "yarn:real@1.0.0"`,
		[]string{"@sc/real@1.1.0", "real@1.0.0", "real@1.5.0", "real@2.0.0", "uses-yarn-protocol@1.0.0"},
		[]string{"uses-yarn-protocol@1.0.0 > @sc/real (yarn:@sc/real@^1.0.0)", "uses-yarn-protocol@1.0.0 > real (^2.0.0)"},
		3, nil},
	// A "resolutions" entry that puts another package in a dependency's
	// place. yarn 1 writes the selector that was asked for and the entry's own
	// in one block, so the selectors of a block may ask for two packages; the
	// block's address says which one was installed.
	//
	//	"resolutions": {"kid": "npm:real@1.0.0"}, for parent-of-kid's kid ^2.0.0:
	//	  kid@^2.0.0, "kid@npm:real@1.0.0":          real-1.0.0.tgz
	//	"resolutions": {"kid": "2.1.0"}, for parent-of-alias's "kid": "npm:real@^1.0.0":
	//	  kid@2.1.0, "kid@npm:real@^1.0.0":          kid-2.1.0.tgz
	//	"resolutions": {"kid": "npm:@sc/real@1.1.0"}, for the same:
	//	  "kid@npm:@sc/real@1.1.0", "kid@npm:real@^1.0.0":   @sc/real/-/real-1.1.0.tgz
	//
	// KNOWN DIFFERENCE: the edge from the package that asked is read from its
	// declaration, which yarn leaves as it was. It names the package that was
	// replaced, as it does where npm's "overrides" replace one.
	{"yarn1-resolutions-swap", `"parent-of-kid": "^1.0.0"; "resolutions": {"kid": "npm:real@1.0.0"}`,
		[]string{"parent-of-kid@1.0.0", "real@1.0.0"}, []string{"parent-of-kid@1.0.0 > kid (^2.0.0)"}, 1, nil},
	{"yarn1-resolutions-from-alias", `"parent-of-alias": "^1.0.0"; "resolutions": {"kid": "2.1.0"}`,
		[]string{"kid@2.1.0", "parent-of-alias@1.0.0"}, []string{"parent-of-alias@1.0.0 > real (npm:real@^1.0.0)"}, 0, nil},
	{"yarn1-resolutions-alias-to-alias", `"parent-of-alias": "^1.0.0"; "resolutions": {"kid": "npm:@sc/real@1.1.0"}`,
		[]string{"@sc/real@1.1.0", "parent-of-alias@1.0.0"}, []string{"parent-of-alias@1.0.0 > real (npm:real@^1.0.0)"}, 1, nil},
	// Two dependencies on one tarball by its address are a block each, and no
	// alias: each is read by its selector, as before an alias was read.
	{"yarn1-two-urls-one-tarball", `"bar": "http://127.0.0.1:4874/real/-/real-1.0.0.tgz", "foo": the same address`,
		[]string{"bar@1.0.0", "foo@1.0.0"}, []string{}, 0, nil},

	// yarn 4.12.0. The alias and the plain selector share a block, and the
	// block says what was installed:
	//
	//	"dep-cjs@npm:dep@^4.2.0, dep@npm:^4.2.3":    resolution: "dep@npm:4.2.3"
	//	"dep-cjs@npm:dep@^5.0.0":                    resolution: "dep@npm:5.1.2"
	{"yarn4-alias-two-versions", `"user-a": "^1.0.0", "user-b": "^1.0.0", "dep": "^4.2.3"`,
		[]string{"dep@4.2.3", "dep@5.1.2", "kid@1.0.0", "kid@2.1.0", "user-a@1.0.0", "user-b@1.0.0"},
		[]string{"dep@4.2.3 > kid (npm:^1.0.0)", "dep@5.1.2 > kid (npm:^2.0.0)", "user-a@1.0.0 > dep (npm:dep@^4.2.0)", "user-b@1.0.0 > dep (npm:dep@^5.0.0)"},
		2, []string{"dep@4.2.3", "dep@5.1.2", "user-a@1.0.0", "user-b@1.0.0"}},
	// `"kid@npm:^2.0.0, kid@npm:kid@^2.0.0":`, an alias of the package's own
	// name: no alias.
	{"yarn4-alias-own-name", `"kid": "npm:kid@^2.0.0", "dep": "^5.0.0"`,
		[]string{"dep@5.1.2", "kid@2.1.0"}, []string{"dep@5.1.2 > kid (npm:^2.0.0)"}, 0, []string{"dep@5.1.2", "kid@2.1.0"}},
	// The optional dependency is a dependency, with "optional: true" said of
	// it under dependenciesMeta.
	{"yarn4-two-aliases-one-parent", `"two-alias": "^1.0.0"`,
		[]string{"@sc/real@4.0.0", "plain@3.0.0", "real@1.5.0", "real@2.0.0", "two-alias@1.0.0"},
		[]string{"two-alias@1.0.0 > @sc/real (npm:@sc/real@^4.0.0)", "two-alias@1.0.0 > plain (npm:^3.0.0)", "two-alias@1.0.0 > real (npm:real@^1.0.0)"},
		3, []string{"two-alias@1.0.0"}},
	// Aliases the project itself declares: each real package is flagged as the
	// project's own dependency.
	{"yarn4-alias-scoped", `"@my/alias": "npm:real@2.0.0", "sc-alias": "npm:@sc/real@^1.0.0", "@my/sc": "npm:@sc/real@^4.0.0"`,
		[]string{"@sc/real@1.1.0", "@sc/real@4.0.0", "real@2.0.0"}, []string{}, 3,
		[]string{"@sc/real@1.1.0", "@sc/real@4.0.0", "real@2.0.0"}},
	// An alias that is not the first selector of its block:
	// `"real@npm:^1.0.0, zz-alias@npm:real@^1.0.0":`.
	{"yarn4-alias-second", `"real": "^1.0.0", "zz-alias": "npm:real@^1.0.0"`,
		[]string{"real@1.5.0"}, []string{}, 1, []string{"real@1.5.0"}},
	// A tag is written "npm:next" under the package's own name, and is no
	// alias; "npm:tagged@next" is one:
	//
	//	"asks-a-tag@npm:^1.0.0":
	//	  dependencies:
	//	    an-alias: "npm:@sc/real@^4.0.0"
	//	    real: "npm:^1.0.0"
	//	    t-alias: "npm:tagged@next"
	//	    tagged: "npm:next"
	//	    zz-alias: "npm:real@^1.0.0"
	{"yarn4-parent-asks-a-tag", `"asks-a-tag": "^1.0.0"`,
		[]string{"@sc/real@4.0.0", "asks-a-tag@1.0.0", "real@1.5.0", "tagged@2.0.0-beta.1"},
		[]string{"asks-a-tag@1.0.0 > @sc/real (npm:@sc/real@^4.0.0)", "asks-a-tag@1.0.0 > real (npm:^1.0.0)", "asks-a-tag@1.0.0 > tagged (npm:next)"},
		3, []string{"asks-a-tag@1.0.0"}},
	// To yarn 2 and later, "npm:" before one word is a tag of the dependency's
	// own package, never an alias: `"tagged@npm:next":` resolves to
	// "tagged@npm:2.0.0-beta.1", although the registry has a package named
	// next and the same lockfile holds it. The project's dependency on the tag
	// flags tagged, not next.
	{"yarn4-tag-and-package-next", `"tagged": "npm:next", "an-alias": "npm:real@^1.0.0", "brings-next": "^1.0.0"`,
		[]string{"brings-next@1.0.0", "next@15.0.0", "real@1.5.0", "tagged@2.0.0-beta.1"},
		[]string{"brings-next@1.0.0 > next (npm:^15.0.0)"}, 1,
		[]string{"brings-next@1.0.0", "real@1.5.0", "tagged@2.0.0-beta.1"}},
	// The same project by yarn 3.2.3, which writes a dependency's range
	// without "npm:".
	{"yarn3-tag-and-package-next", `"tagged": "npm:next", "an-alias": "npm:real@^1.0.0", "brings-next": "^1.0.0"`,
		[]string{"brings-next@1.0.0", "next@15.0.0", "real@1.5.0", "tagged@2.0.0-beta.1"},
		[]string{"brings-next@1.0.0 > next (^15.0.0)"}, 1,
		[]string{"brings-next@1.0.0", "real@1.5.0", "tagged@2.0.0-beta.1"}},
	// The "resolutions" entry of yarn1-resolutions-swap, by yarn 4.12.0, which
	// writes only the entry's own selector: `"kid@npm:real@1.0.0":` with
	// resolution: "real@npm:1.0.0". The edge from parent-of-kid still names
	// kid (the known difference above).
	{"yarn4-resolutions-swap", `"parent-of-kid": "^1.0.0"; "resolutions": {"kid": "npm:real@1.0.0"}`,
		[]string{"parent-of-kid@1.0.0", "real@1.0.0"}, []string{"parent-of-kid@1.0.0 > kid (npm:^2.0.0)"}, 1,
		[]string{"parent-of-kid@1.0.0"}},
}

func TestYarnsOwnLockfilesAreReadAsYarnInstalledThem(t *testing.T) {
	for _, run := range yarnRuns {
		t.Run(run.fixture, func(t *testing.T) {
			res := parseYarnFixture(t, run.fixture)
			if got := lockEntryList(res); !reflect.DeepEqual(got, run.entries) {
				t.Errorf("for %s\n entries %v\n    want %v", run.project, got, run.entries)
			}
			if got := lockEdgeConstraints(res); !reflect.DeepEqual(got, run.edges) {
				t.Errorf("for %s\n edges %v\n  want %v", run.project, got, run.edges)
			}
			wantAliased(t, res, run.aliased)
			if res.NotRegistry != 0 || res.NotAVersion != 0 {
				t.Errorf("%d left out as not from a registry, %d as no version; yarn installed every block of this lockfile from the registry",
					res.NotRegistry, res.NotAVersion)
			}
			if res.DirectKnown != (run.direct != nil) {
				t.Errorf("the lockfile says which packages the project asks for: %v, want %v", res.DirectKnown, run.direct != nil)
			}
			if got := directNames(res); run.direct != nil && !reflect.DeepEqual(got, run.direct) {
				t.Errorf("flagged as asked for by the project: %v\n want %v", got, run.direct)
			}
		})
	}
}

// What yarn 4.12.0 writes for a package that is not the registry's: a member
// of the project's workspaces, a link, a portal, a directory and a tarball by
// "file:", and a patch of a registry package. Each says so in its resolution:
//
//	"member@workspace:^, member@workspace:packages/member":
//	  resolution: "member@workspace:packages/member"
//	"linked@link:./lib::locator=app%40workspace%3A.":
//	  resolution: "linked@link:./lib::locator=app%40workspace%3A."
//	"portaled@portal:./portal::locator=app%40workspace%3A.":
//	  resolution: "portaled@portal:./portal::locator=app%40workspace%3A."
//	"filed@file:./filed::locator=app%40workspace%3A.":
//	  resolution: "filed@file:./filed#./filed::hash=50db3a&locator=app%40workspace%3A."
//	"kid-tar@file:./tgz/kid-1.0.0.tgz::locator=app%40workspace%3A.":
//	  resolution: "kid-tar@file:./tgz/kid-1.0.0.tgz#./tgz/kid-1.0.0.tgz::hash=a282e3&locator=app%40workspace%3A."
//	"real@patch:real@npm%3A1.0.0#./real.patch::locator=app%40workspace%3A.":
//	  resolution: "real@patch:real@npm%3A1.0.0#./real.patch::version=1.0.0&hash=be9d95&locator=app%40workspace%3A."
//
// A resolution that is not "npm:" names no registry package, and the reading
// of an alias takes nothing from it: such a block is read by its first
// selector, as it was before an alias was read, and none is counted as an
// alias. What these blocks should be recorded as is not decided here.
func TestAYarnBerryResolutionThatIsNotTheRegistrysDecidesNothing(t *testing.T) {
	res := parseYarnFixture(t, "yarn4-local")
	wantLockfile(t, res,
		[]string{"filed@1.0.0", "kid-tar@1.0.0", "kid@1.0.0", "kid@2.1.0", "linked@0.0.0-use.local", "portaled@0.0.0-use.local",
			"real@1.0.0", "real@1.0.0", "real@2.0.0"},
		[]string{"filed@1.0.0 > kid", "portaled@0.0.0-use.local > kid"}, 0)
	wantAliased(t, res, 0)
}
