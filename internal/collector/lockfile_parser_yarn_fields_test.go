// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// A block of a yarn.lock is written at three depths. Its header is not
// indented. Its fields are two spaces in. What a field holds is four spaces
// in, or deeper:
//
//	yarn 1:           parent@^1.0.0:
//	                    version "1.0.0"
//	                    resolved "https://registry.yarnpkg.com/parent/-/parent-1.0.0.tgz#..."
//	                    dependencies:
//	                      version "^0.1.0"
//	yarn 2 and later: "parent@npm:^1.0.0":
//	                    version: 1.0.0
//	                    resolution: "parent@npm:1.0.0"
//	                    dependencies:
//	                      version: "npm:^0.1.0"
//	                    bin:
//	                      version: bin/version.js
//
// The first word of a line does not say what the line is. "version" is a
// name a package can have, and so are "resolved", "integrity", "checksum",
// "dependencies" and "bin"; a command a package installs can have any name.
// The readers took every line that begins with "version" for the block's
// version, at any depth. The parent above was given the version "^0.1.0",
// "npm:^0.1.0" or "bin/version.js", and lost its edge to the package named
// version.
//
// No lockfile of a public project found for these tests holds such a
// dependency, so yarn itself was given one: the three yarn-field-names
// fixtures are the lockfiles yarn 1.22.22, 4.12.0 and 3.2.3 wrote for a
// project whose packages are named as fields are
// (lockfile_parser_yarn_runs_test.go says how they were run). yarn writes a
// dependency named as a field is before the package's other dependencies, in
// the order it writes the fields themselves: "version" comes first.

import (
	"reflect"
	"strings"
	"testing"
)

// directNames are the names of the entries flagged as asked for by the
// project itself.
func directNames(res *LockfileResult) []string {
	out := []string{}
	for _, e := range lockEntryList(res) {
		if entryMap(res)[e] {
			out = append(out, e)
		}
	}
	return out
}

func wantNothingLeftOut(t *testing.T, res *LockfileResult) {
	t.Helper()
	if res.NotAVersion != 0 || res.NotRegistry != 0 || res.Aliased != 0 {
		t.Errorf("left out as no version: %d, as not from a registry: %d, recorded under another name: %d; every block of this file is a registry package at a version",
			res.NotAVersion, res.NotRegistry, res.Aliased)
	}
}

// The lockfile yarn 1.22.22 wrote for a project that asks for asks-by-range,
// asks-for-one-version and asks-optionally: thirteen blocks. Three of them
// have dependencies that are named as a field is:
//
//	asks-by-range@^2.0.0:
//	  version "2.1.0"
//	  dependencies:
//	    version "^0.1.0"
//	    resolved "^0.1.0"
//	    integrity "^2.0.0"
//	    dependencies "^1.0.0"
//	    bin "^0.0.0"
//	    ... checksum, left-pad, optionalDependencies, resolution, wrappy
//	asks-for-one-version@^1.0.0:    version "0.1.2" first, then left-pad and wrappy
//	asks-optionally@^3.0.0:         version and wrappy, in optionalDependencies
//
// Each of the thirteen is one entry at the version its own "version" field
// gives, each dependency is an edge with its range, and the dependencies that
// come after "version" in a section are edges too.
func TestAYarn1DependencyNamedAsAFieldIsADependency(t *testing.T) {
	res := parseYarnFixture(t, "yarn-field-names-v1")
	wantLockfile(t, res,
		[]string{"asks-by-range@2.1.0", "asks-for-one-version@1.0.4", "asks-optionally@3.0.0", "bin@0.0.0", "checksum@0.1.1",
			"dependencies@1.0.1", "integrity@2.0.3", "left-pad@1.3.0", "optionalDependencies@1.1.0", "resolution@1.0.2",
			"resolved@0.1.5", "version@0.1.2", "wrappy@1.0.2"},
		[]string{
			"asks-by-range@2.1.0 > bin", "asks-by-range@2.1.0 > checksum", "asks-by-range@2.1.0 > dependencies",
			"asks-by-range@2.1.0 > integrity", "asks-by-range@2.1.0 > left-pad", "asks-by-range@2.1.0 > optionalDependencies",
			"asks-by-range@2.1.0 > resolution", "asks-by-range@2.1.0 > resolved", "asks-by-range@2.1.0 > version",
			"asks-by-range@2.1.0 > wrappy",
			"asks-for-one-version@1.0.4 > left-pad", "asks-for-one-version@1.0.4 > version", "asks-for-one-version@1.0.4 > wrappy",
			"asks-optionally@3.0.0 > left-pad", "asks-optionally@3.0.0 > version", "asks-optionally@3.0.0 > wrappy",
		}, 0)
	wantNothingLeftOut(t, res)
	if got, want := edgesOf(res, "asks-by-range@2.1.0"), []string{"bin (^0.0.0)", "checksum (^0.1.1)", "dependencies (^1.0.0)",
		"integrity (^2.0.0)", "left-pad (^1.3.0)", "optionalDependencies (^1.1.0)", "resolution (^1.0.0)", "resolved (^0.1.0)",
		"version (^0.1.0)", "wrappy (1)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("the dependencies of asks-by-range: %v\n want %v", got, want)
	}
	if got, want := edgesOf(res, "asks-for-one-version@1.0.4"), []string{"left-pad (^1.3.0)", "version (0.1.2)", "wrappy (1)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("the dependencies of asks-for-one-version: %v\n want %v", got, want)
	}
}

// The block of that lockfile that asks for one version of the package named
// version:
//
//	asks-for-one-version@^1.0.0:
//	  version "1.0.4"
//	  resolved "http://127.0.0.1:4874/asks-for-one-version/-/asks-for-one-version-1.0.4.tgz#f8f5b2aa23eac5672da8ce9e2404a8cbe7d63491"
//	  integrity sha512-...
//	  dependencies:
//	    version "0.1.2"
//	    left-pad "^1.3.0"
//	    wrappy "1"
//
// "0.1.2" is a version, so read as the block's own it is an entry that passes
// every later check: asks-for-one-version at 0.1.2, a version that package
// does not have here.
func TestAYarn1DependencyOnOneVersionDoesNotGiveItsParentThatVersion(t *testing.T) {
	res := parseYarnFixture(t, "yarn-field-names-v1")
	m := entryMap(res)
	if _, made := m["asks-for-one-version@0.1.2"]; made {
		t.Error("asks-for-one-version is recorded at 0.1.2, the version of its dependency named version")
	}
	if _, kept := m["asks-for-one-version@1.0.4"]; !kept {
		t.Errorf("asks-for-one-version is not recorded at its own version 1.0.4: %v", lockEntryList(res))
	}
}

// The lockfile yarn 4.12.0 wrote for the project field-names: eighteen blocks,
// the project's own among them. What stands four spaces in under each kind of
// field, as yarn wrote it:
//
//	dependencies           version, resolution, dependencies, bin, checksum, integrity, left-pad,
//	                       optionalDependencies, resolved, wrappy (asks-by-range)
//	dependenciesMeta       version (with "built: false" below it) and dependencies ("optional: true"),
//	                       of asks-by-range; dependencies and optionalDependencies, of asks-meta
//	peerDependencies       version, dependencies (asks-as-a-peer); dependencies, optionalDependencies
//	                       (asks-peer-meta)
//	peerDependenciesMeta   the same names, each with "optional: true" below it
//	bin                    version, dependencies: two commands (has-a-command-named-version)
//
// Every block the registry gave is one entry at its own version. Only the
// lines of a "dependencies:" section are edges: a peer, a command and what is
// said about a dependency are not. (yarn writes an optional dependency under
// "dependencies:", and says "optional: true" of it under "dependenciesMeta:".)
func TestAYarnBerryLineNamedAsAFieldIsNotAField(t *testing.T) {
	for fixture, npm := range map[string]string{"yarn-field-names-berry": "npm:", "yarn-field-names-berry-v6": ""} {
		res := parseYarnFixture(t, fixture)
		wantLockfile(t, res,
			[]string{"asks-as-a-peer@4.0.0", "asks-by-range@2.1.0", "asks-for-one-version@1.0.4", "asks-meta@6.0.0",
				"asks-optionally@3.0.0", "asks-peer-meta@7.0.0", "bin@0.0.0", "checksum@0.1.1", "dependencies@1.0.1",
				"has-a-command-named-version@5.0.0", "integrity@2.0.3", "left-pad@1.3.0", "optionalDependencies@1.1.0",
				"resolution@1.0.2", "resolved@0.1.5", "version@0.1.2", "wrappy@1.0.2"},
			[]string{
				"asks-as-a-peer@4.0.0 > left-pad",
				"asks-by-range@2.1.0 > bin", "asks-by-range@2.1.0 > checksum", "asks-by-range@2.1.0 > dependencies",
				"asks-by-range@2.1.0 > integrity", "asks-by-range@2.1.0 > left-pad", "asks-by-range@2.1.0 > optionalDependencies",
				"asks-by-range@2.1.0 > resolution", "asks-by-range@2.1.0 > resolved", "asks-by-range@2.1.0 > version",
				"asks-by-range@2.1.0 > wrappy",
				"asks-for-one-version@1.0.4 > left-pad", "asks-for-one-version@1.0.4 > version", "asks-for-one-version@1.0.4 > wrappy",
				"asks-meta@6.0.0 > dependencies", "asks-meta@6.0.0 > optionalDependencies",
				"asks-optionally@3.0.0 > left-pad", "asks-optionally@3.0.0 > version", "asks-optionally@3.0.0 > wrappy",
				"has-a-command-named-version@5.0.0 > left-pad",
			}, 0)
		wantNothingLeftOut(t, res)
		// yarn 4 writes "npm:" before a dependency's range, yarn 3 does not.
		if got, want := edgesOf(res, "asks-by-range@2.1.0"), []string{"bin (" + npm + "^0.0.0)", "checksum (" + npm + "^0.1.1)",
			"dependencies (" + npm + "^1.0.0)", "integrity (" + npm + "^2.0.0)", "left-pad (" + npm + "^1.3.0)",
			"optionalDependencies (" + npm + "^1.1.0)", "resolution (" + npm + "^1.0.0)", "resolved (" + npm + "^0.1.0)",
			"version (" + npm + "^0.1.0)", "wrappy (" + npm + "1)"}; !reflect.DeepEqual(got, want) {
			t.Errorf("%s: the dependencies of asks-by-range: %v\n want %v", fixture, got, want)
		}
	}
}

// The project's own block of that lockfile asks for eight packages, the one
// named version among them, and yarn writes that one first:
//
//	"field-names@workspace:.":
//	  dependencies:
//	    version: "npm:^0.1.0"
//	    asks-as-a-peer: "npm:^4.0.0"
//	    asks-by-range: "npm:^2.0.0"
//	    ...
func TestAYarnBerryProjectsDependencyNamedVersionIsFlaggedDirect(t *testing.T) {
	for _, fixture := range []string{"yarn-field-names-berry", "yarn-field-names-berry-v6"} {
		res := parseYarnFixture(t, fixture)
		if !res.DirectKnown {
			t.Fatalf("%s has the project's own block, and does not say which packages the project asks for", fixture)
		}
		if got, want := directNames(res), []string{"asks-as-a-peer@4.0.0", "asks-by-range@2.1.0", "asks-for-one-version@1.0.4",
			"asks-meta@6.0.0", "asks-optionally@3.0.0", "asks-peer-meta@7.0.0", "has-a-command-named-version@5.0.0",
			"version@0.1.2"}; !reflect.DeepEqual(got, want) {
			t.Errorf("%s: flagged as asked for by the project: %v\n want %v", fixture, got, want)
		}
	}
}

// The command, alone, as yarn 4.12.0 wrote the block. A package may install a
// command of any name:
//
//	"has-a-command-named-version@npm:^5.0.0":
//	  version: 5.0.0
//	  bin:
//	    version: bin/version.js
//	    dependencies: bin/dependencies.js
//
// "bin/version.js" has the form no check of a version refuses, so read as
// the block's version it was an entry: the package at "bin/version.js".
func TestAYarnBerryCommandNamedVersionIsNotTheBlocksVersion(t *testing.T) {
	res := parseYarnText(t, "__metadata:\n  version: 8\n  cacheKey: 10c0\n\n"+
		"\"has-a-command-named-version@npm:^5.0.0\":\n  version: 5.0.0\n  resolution: \"has-a-command-named-version@npm:5.0.0\"\n"+
		"  dependencies:\n    left-pad: \"npm:^1.3.0\"\n"+
		"  bin:\n    version: bin/version.js\n    dependencies: bin/dependencies.js\n"+
		"  checksum: 10c0/56bcebeb88a66e88e4cc1f6a09ee575db1a4bbf368c09ab917ee33208d3756b8130526d30ed7e4438d63144fa17079c1d9839337bbb6f8a263f48ec61b076b69\n"+
		"  languageName: node\n  linkType: hard\n")
	wantLockfile(t, res, []string{"has-a-command-named-version@5.0.0"}, []string{"has-a-command-named-version@5.0.0 > left-pad"}, 0)
	wantNothingLeftOut(t, res)
}

// yarn 3.2.3 writes a dependency's range without "npm:", so a dependency on
// one version of the package named version is the line "version: 0.1.2", the
// first of its section, and the dependencies after it belong to the parent at
// its own version. As yarn 3.2.3 wrote the block:
//
//	"asks-for-one-version@npm:^1.0.0":
//	  version: 1.0.4
//	  resolution: "asks-for-one-version@npm:1.0.4"
//	  dependencies:
//	    version: 0.1.2
//	    left-pad: ^1.3.0
//	    wrappy: 1
func TestAYarnBerryDependencyOnOneVersionDoesNotGiveItsParentThatVersion(t *testing.T) {
	res := parseYarnFixture(t, "yarn-field-names-berry-v6")
	m := entryMap(res)
	if _, made := m["asks-for-one-version@0.1.2"]; made {
		t.Error("asks-for-one-version is recorded at 0.1.2, the version of its dependency named version")
	}
	if _, kept := m["asks-for-one-version@1.0.4"]; !kept {
		t.Errorf("asks-for-one-version is not recorded at its own version 1.0.4: %v", lockEntryList(res))
	}
	if got, want := edgesOf(res, "asks-for-one-version@1.0.4"), []string{"left-pad (^1.3.0)", "version (0.1.2)", "wrappy (1)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("the dependencies of asks-for-one-version: %v\n want %v", got, want)
	}
}

// What is said about a dependency stands under the dependency's name, and
// the name may be "dependencies" or "optionalDependencies". As yarn 4.12.0
// wrote it, for a package whose optional dependencies have those names and
// for one whose optional peers have:
//
//	"asks-meta@npm:^6.0.0":
//	  dependencies:
//	    dependencies: "npm:^1.0.0"
//	    optionalDependencies: "npm:^1.1.0"
//	  dependenciesMeta:
//	    dependencies:
//	      optional: true
//	    optionalDependencies:
//	      optional: true
//	"asks-peer-meta@npm:^7.0.0":
//	  peerDependencies:
//	    dependencies: ^1.0.0
//	    optionalDependencies: ^1.1.0
//	  peerDependenciesMeta:
//	    dependencies:
//	      optional: true
//	    optionalDependencies:
//	      optional: true
//
// The line "dependencies:" four spaces in begins no section of dependencies:
// "optional" is not a package the parent asks for.
func TestAYarnBerryPackageNamedDependenciesBeginsNoSection(t *testing.T) {
	for fixture, npm := range map[string]string{"yarn-field-names-berry": "npm:", "yarn-field-names-berry-v6": ""} {
		res := parseYarnFixture(t, fixture)
		if got, want := edgesOf(res, "asks-meta@6.0.0"), []string{"dependencies (" + npm + "^1.0.0)", "optionalDependencies (" + npm + "^1.1.0)"}; !reflect.DeepEqual(got, want) {
			t.Errorf("%s: the dependencies of asks-meta are %v, want %v", fixture, got, want)
		}
		if got := edgesOf(res, "asks-peer-meta@7.0.0"); len(got) != 0 {
			t.Errorf("%s: asks-peer-meta has peers and no dependency; its edges are %v", fixture, got)
		}
		for _, e := range res.Edges {
			if e.ChildName == "optional" || e.ChildName == "built" {
				t.Errorf("%s: an edge to %q, a word said about a dependency: %s@%s", fixture, e.ChildName, e.ParentName, e.ParentVersion)
			}
		}
	}
}

// yarn writes lines that end in a line feed. A lockfile whose lines end in a
// carriage return and a line feed (a checkout that converts line ends) is
// read as the same lockfile.
func TestAYarnLockWithCarriageReturnsReadsAsWithout(t *testing.T) {
	for _, fixture := range []string{"yarn-field-names-v1", "yarn-field-names-berry", "yarn-field-names-berry-v6",
		"yarn-alias-beside-plain-v1", "yarn-alias-berry-v8", "yarn1-resolutions-swap", "yarn1-yarn-protocol"} {
		text := string(readLockFixture(t, fixture+".yarn.lock"))
		if strings.Contains(text, "\r") {
			t.Fatalf("%s already has carriage returns", fixture)
		}
		plain, converted := parseYarnText(t, text), parseYarnText(t, strings.ReplaceAll(text, "\n", "\r\n"))
		if len(plain.Entries) == 0 || len(plain.Edges) == 0 {
			t.Fatalf("%s: nothing read", fixture)
		}
		if !reflect.DeepEqual(plain, converted) {
			t.Errorf("%s reads otherwise with carriage returns:\n %v %v\n %v %v", fixture,
				lockEntryList(converted), lockEdgeList(converted), lockEntryList(plain), lockEdgeList(plain))
		}
	}
}

// The one rule is about depth. A line belongs to a section, and is never a
// field of the block, when it is four spaces in or more and deeper in than a
// line of its block before it. Every other line of a block is read as a
// field, as it always was. yarn writes a field two spaces in and a
// dependency four (yarn 1.22.22, 3.2.3 and 4.12.0 did in every lockfile they
// wrote for these tests); these files, which yarn does not write, hold the
// rule to its sides: a file indented otherwise is read as before, and a
// dependency named version is a dependency in it too.
func TestAYarnLineThatStandsUnderAnotherIsNoField(t *testing.T) {
	cases := []struct {
		name, text string
		entries    []string
		edges      []string
	}{
		{"yarn 1, fields one space in",
			"p@^1:\n version \"1.0.0\"\n dependencies:\n    c \"^2\"\n    version \"^3\"\n",
			[]string{"p@1.0.0"}, []string{"p@1.0.0 > c", "p@1.0.0 > version"}},
		{"yarn 1, fields one space in and a line three spaces in: not four, so a field as before",
			"p@^1:\n version \"1.0.0\"\n dependencies:\n   c \"^2\"\n",
			[]string{"p@1.0.0"}, []string{}},
		{"yarn 1, a deeper line first and then the fields two spaces in",
			"p@^1:\n    stray \"^9\"\n  version \"1.0.0\"\n  dependencies:\n    c \"^2\"\n    version \"^3\"\n",
			[]string{"p@1.0.0"}, []string{"p@1.0.0 > c", "p@1.0.0 > version"}},
		{"yarn 1, fields three spaces in",
			"p@^1:\n   version \"1.0.0\"\n   dependencies:\n    c \"^2\"\n",
			[]string{"p@1.0.0"}, []string{"p@1.0.0 > c"}},
		{"yarn 1, a field a tab in",
			"p@^1:\n\tversion \"1.0.0\"\n",
			[]string{"p@1.0.0"}, []string{}},
		{"yarn 1, a line four tabs in: a tab is no indent to the reader, so a field as before",
			"p@^1:\n  version \"1.0.0\"\n\t\t\t\tversion \"9.9.9\"\n",
			[]string{"p@1.0.0", "p@9.9.9"}, []string{}},
		{"yarn 1, fields four spaces in and dependencies eight",
			"p@^1:\n    version \"1.0.0\"\n    dependencies:\n        c \"^2\"\n        version \"^3\"\n",
			[]string{"p@1.0.0"}, []string{"p@1.0.0 > c", "p@1.0.0 > version"}},
		{"yarn 1, a block indented otherwise than the one before it",
			"p@^1:\n  version \"1.0.0\"\n  dependencies:\n    c \"^2\"\n\nq@^2:\n    version \"2.0.0\"\n    dependencies:\n        version \"^3\"\n",
			[]string{"p@1.0.0", "q@2.0.0"}, []string{"p@1.0.0 > c", "q@2.0.0 > version"}},
		{"yarn 1, a version line six spaces in",
			"p@^1:\n  version \"1.0.0\"\n  dependencies:\n    c \"^2\"\n      version \"9.9.9\"\n",
			[]string{"p@1.0.0"}, []string{"p@1.0.0 > c", "p@1.0.0 > version"}},
		{"yarn 1, the lines of a section that is not of dependencies",
			"p@^1:\n  version \"1.0.0\"\n  dependencies:\n    c \"^2\"\n  somethingElse:\n    version \"9.9.9\"\n    d \"^3\"\n",
			[]string{"p@1.0.0"}, []string{"p@1.0.0 > c"}},
		{"yarn 1, the line dependencies: four spaces in",
			"p@^1:\n  version \"1.0.0\"\n  somethingElse:\n    dependencies:\n    d \"^3\"\n",
			[]string{"p@1.0.0"}, []string{}},
		{"yarn 2 and later, fields one space in",
			"__metadata:\n version: 8\n\n\"p@npm:^1\":\n version: 1.0.0\n dependencies:\n    c: \"npm:^2\"\n    version: \"npm:^3\"\n",
			[]string{"p@1.0.0"}, []string{"p@1.0.0 > c", "p@1.0.0 > version"}},
		{"yarn 2 and later, a deeper line first and then the fields two spaces in",
			"__metadata:\n  version: 8\n\n\"p@npm:^1\":\n    stray: \"npm:^9\"\n  version: 1.0.0\n  dependencies:\n    c: \"npm:^2\"\n    version: \"npm:^3\"\n",
			[]string{"p@1.0.0"}, []string{"p@1.0.0 > c", "p@1.0.0 > version"}},
		{"yarn 2 and later, fields four spaces in and dependencies eight",
			"__metadata:\n    version: 8\n\n\"p@npm:^1\":\n    version: 1.0.0\n    dependencies:\n        c: \"npm:^2\"\n        version: \"npm:^3\"\n",
			[]string{"p@1.0.0"}, []string{"p@1.0.0 > c", "p@1.0.0 > version"}},
		{"yarn 2 and later, a block indented otherwise than the one before it",
			"__metadata:\n  version: 8\n\n\"p@npm:^1\":\n  version: 1.0.0\n\n\"q@npm:^2\":\n    version: 2.0.0\n    bin:\n        version: bin/version.js\n",
			[]string{"p@1.0.0", "q@2.0.0"}, []string{}},
		{"yarn 2 and later, a version line six spaces in",
			"__metadata:\n  version: 8\n\n\"p@npm:^1\":\n  version: 1.0.0\n  dependenciesMeta:\n    c:\n      version: 9.9.9\n",
			[]string{"p@1.0.0"}, []string{}},
		{"yarn 2 and later, the lines of a section that is not of dependencies",
			"__metadata:\n  version: 8\n\n\"p@npm:^1\":\n  version: 1.0.0\n  dependencies:\n    c: \"npm:^2\"\n  somethingElse:\n    version: 9.9.9\n    d: \"npm:^3\"\n",
			[]string{"p@1.0.0"}, []string{"p@1.0.0 > c"}},
	}
	for _, c := range cases {
		res := parseYarnText(t, c.text)
		if got := lockEntryList(res); !reflect.DeepEqual(got, c.entries) {
			t.Errorf("%s: entries %v, want %v", c.name, got, c.entries)
		}
		if got := lockEdgeList(res); !reflect.DeepEqual(got, c.edges) {
			t.Errorf("%s: edges %v, want %v", c.name, got, c.edges)
		}
		if res.NotAVersion != 0 || res.NotRegistry != 0 {
			t.Errorf("%s: %d left out as no version, %d as not from a registry; want none", c.name, res.NotAVersion, res.NotRegistry)
		}
	}
}
