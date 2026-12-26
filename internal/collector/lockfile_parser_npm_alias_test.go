// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// An npm alias installs a package under another name: the dependency
// "string-width-cjs": "npm:string-width@^4.2.0" puts the package string-width
// in node_modules/string-width-cjs. Lockfile version 1 writes the alias in the
// version field ("npm:string-width@4.2.3"), and that form has been recorded
// under the real package since 0.29.175. Lockfile versions 2 and 3 write the
// package's own name beside its version:
//
//	"node_modules/string-width-cjs": {"name": "string-width", "version": "4.2.3", ...}
//
// and the reader did not read "name": the entry was the package
// string-width-cjs at 4.2.3, which the repository does not depend on.
//
// The npm-alias-*.package-lock.json fixtures are what npm 11.21.3 wrote for
// small projects made for these tests, against a registry on the test
// machine that held only the tests' own packages (hence the "resolved" URLs
// at 127.0.0.1:4873):
//
//	real-pkg 1.0.0 and 2.0.0, @sc/real 1.1.0, kid 1.0.0 and 2.1.0
//	parent-real 1.0.0   depends on kid ^2.0.0
//	cliui-like 8.0.0    depends on real-pkg ^2.0.0, and on two aliases:
//	                    "real-pkg-cjs": "npm:real-pkg@^1.0.0",
//	                    "sc-alias": "npm:@sc/real@^1.0.0"
//	two-alias 1.0.0     depends on "a-one": "npm:real-pkg@1.0.0" and
//	                    "a-two": "npm:real-pkg@2.0.0"

import (
	"fmt"
	"reflect"
	"sort"
	"testing"

	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// wantAliased holds a parsed lockfile to a count of entries recorded under
// another name than the lockfile installs them under.
func wantAliased(t *testing.T, res *LockfileResult, aliased int) {
	t.Helper()
	if res.Aliased != aliased {
		t.Errorf("%d entries counted as recorded under their own name, want %d", res.Aliased, aliased)
	}
}

func lockEdgeConstraints(res *LockfileResult) []string {
	out := []string{}
	for _, e := range res.Edges {
		out = append(out, e.ParentName+"@"+e.ParentVersion+" > "+e.ChildName+" ("+e.Constraint+")")
	}
	sort.Strings(out)
	return out
}

// The root of the project depends on cliui-like, on kid, and on two aliases:
// "p-alias": "npm:parent-real@^1.0.0" and "@my/alias": "npm:real-pkg@2.0.0"
// (an alias with a scoped name). npm wrote, at lockfile version 3:
//
//	"node_modules/@my/alias":     {"name": "real-pkg", "version": "2.0.0", ...}
//	"node_modules/cliui-like":    {"version": "8.0.0", "dependencies": {"real-pkg": "^2.0.0",
//	                               "real-pkg-cjs": "npm:real-pkg@^1.0.0", "sc-alias": "npm:@sc/real@^1.0.0"}}
//	"node_modules/kid":           {"version": "2.1.0", ...}
//	"node_modules/p-alias":       {"name": "parent-real", "version": "1.0.0", "dependencies": {"kid": "^2.0.0"}}
//	"node_modules/real-pkg":      {"version": "2.0.0", ...}
//	"node_modules/real-pkg-cjs":  {"name": "real-pkg", "version": "1.0.0", ...}
//	"node_modules/sc-alias":      {"name": "@sc/real", "version": "1.1.0", ...}
//
// Every package is recorded under its own name. real-pkg 2.0.0 is installed
// twice, under its own name and under the alias @my/alias: two entries, as
// for any package installed at two locations. An aliased parent keeps its
// edges (parent-real to kid), and an edge to an aliased dependency ends at
// the package the alias names.
func TestAnNpmAliasInLockfileVersions2And3IsRecordedUnderItsRealPackage(t *testing.T) {
	for _, fixture := range []string{"npm-alias-v3", "npm-alias-v2"} {
		t.Run(fixture, func(t *testing.T) {
			res := parseNpmFixture(t, fixture)
			wantLockfile(t, res,
				[]string{"@sc/real@1.1.0", "cliui-like@8.0.0", "kid@2.1.0", "parent-real@1.0.0", "real-pkg@1.0.0", "real-pkg@2.0.0", "real-pkg@2.0.0"},
				[]string{"cliui-like@8.0.0 > @sc/real", "cliui-like@8.0.0 > real-pkg", "parent-real@1.0.0 > kid"},
				0)
			wantAliased(t, res, 4)
			// The flag "a dependency of the root" goes by the name an
			// entry is installed under, which is the name the root's
			// dependencies use: the four the root declares, and not the
			// real-pkg installed for cliui-like under its own name.
			var direct []string
			for _, e := range res.Entries {
				if e.Direct {
					direct = append(direct, e.Name+"@"+e.Version)
				}
			}
			sort.Strings(direct)
			if want := []string{"cliui-like@8.0.0", "kid@2.1.0", "parent-real@1.0.0", "real-pkg@2.0.0"}; !reflect.DeepEqual(direct, want) {
				t.Errorf("flagged as the root's dependencies: %v\n                             want %v", direct, want)
			}
		})
	}
}

// The same project at lockfile version 1, where npm wrote
// "@my/alias": {"version": "npm:real-pkg@2.0.0"} and so on: the three
// lockfile versions give the same packages and the same count of aliases.
// (Version 1 nests nothing here, and its edges come from nesting alone.)
func TestTheThreeLockfileVersionsRecordAnAliasAlike(t *testing.T) {
	v1 := parseNpmFixture(t, "npm-alias-v1")
	wantLockfile(t, v1,
		[]string{"@sc/real@1.1.0", "cliui-like@8.0.0", "kid@2.1.0", "parent-real@1.0.0", "real-pkg@1.0.0", "real-pkg@2.0.0", "real-pkg@2.0.0"},
		[]string{}, 0)
	wantAliased(t, v1, 4)
	for _, fixture := range []string{"npm-alias-v2", "npm-alias-v3", "npm-alias-nested-v3"} {
		v1 := v1
		if fixture == "npm-alias-nested-v3" {
			v1 = parseNpmFixture(t, "npm-alias-nested-v1")
		}
		res := parseNpmFixture(t, fixture)
		if got, want := lockEntryList(res), lockEntryList(v1); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: entries %v\n   lockfile version 1 %v", fixture, got, want)
		}
		if res.Aliased != v1.Aliased || res.NotRegistry != v1.NotRegistry {
			t.Errorf("%s: %d aliases and %d left out; lockfile version 1 has %d and %d", fixture, res.Aliased, res.NotRegistry, v1.Aliased, v1.NotRegistry)
		}
	}
}

// What is stored for that lockfile, and what the scan and the SBOMs are built
// from. No row is named after an alias; the package installed twice is one
// row; the lockfile's own counts are of its locations (7) and of the root's
// dependencies (4).
func TestNoStoredLockfileRowIsNamedAfterAnAlias(t *testing.T) {
	res := parseNpmFixture(t, "npm-alias-v3")
	// The package.json reader gives an aliased dependency by its real
	// name too (npmManifestDep), so these are the declared names.
	declared := map[string]bool{}
	for _, name := range []string{"cliui-like", "kid", "parent-real", "real-pkg"} {
		declared[pkgid.MatchKey("npm", name)] = true
	}
	rows := rowsOfLockfile(parsedLockfile{Path: "package-lock.json", Result: res}, declared, true)
	var packages, edges []string
	for _, p := range rows.Packages {
		packages = append(packages, fmt.Sprintf("%s@%s direct=%v", p.PackageName, p.ResolvedVersion, p.Direct))
	}
	for _, e := range rows.Edges {
		edges = append(edges, e.ParentName+"@"+e.ParentVersion+" > "+e.ChildName)
	}
	sort.Strings(packages)
	sort.Strings(edges)
	if want := []string{"@sc/real@1.1.0 direct=false", "cliui-like@8.0.0 direct=true", "kid@2.1.0 direct=true", "parent-real@1.0.0 direct=true",
		"real-pkg@1.0.0 direct=true", "real-pkg@2.0.0 direct=true"}; !reflect.DeepEqual(packages, want) {
		t.Errorf("package rows %v\n          want %v", packages, want)
	}
	if want := []string{"cliui-like@8.0.0 > @sc/real", "cliui-like@8.0.0 > real-pkg", "parent-real@1.0.0 > kid"}; !reflect.DeepEqual(edges, want) {
		t.Errorf("edge rows %v\n       want %v", edges, want)
	}
	if len(rows.Inventory) != 1 {
		t.Fatalf("%d inventory rows, want the one lockfile", len(rows.Inventory))
	}
	if inv := rows.Inventory[0]; inv.EntryCount != 7 || inv.DirectCount != 4 {
		t.Errorf("the lockfile counts %d entries and %d dependencies of the root, want 7 and 4", inv.EntryCount, inv.DirectCount)
	}
}

// An alias nested in the package that asks for it, and an aliased parent
// with a dependency nested in it. The root has its own "real-pkg-cjs"
// ("npm:kid@^2.0.0") and its own kid (1.0.0), so npm wrote:
//
//	"node_modules/cliui-like/node_modules/real-pkg-cjs": {"name": "real-pkg", "version": "1.0.0", ...}
//	"node_modules/p-alias":                  {"name": "parent-real", "version": "1.0.0", "dependencies": {"kid": "^2.0.0"}}
//	"node_modules/p-alias/node_modules/kid": {"version": "2.1.0", ...}
//	"node_modules/real-pkg-cjs":             {"name": "kid", "version": "2.1.0", ...}
//
// The one install name real-pkg-cjs is two packages here, each recorded as
// what it is. At lockfile version 1 the same two are nested objects:
//
//	"cliui-like": {..., "dependencies": {"real-pkg-cjs": {"version": "npm:real-pkg@1.0.0"}}}
//	"p-alias":    {"version": "npm:parent-real@1.0.0", "dependencies": {"kid": {"version": "2.1.0"}}}
//
// and the edge from cliui-like named the alias, which no entry is called.
func TestAnEdgeToAnAliasEndsAtTheRealPackage(t *testing.T) {
	entries := []string{"@sc/real@1.1.0", "cliui-like@8.0.0", "kid@1.0.0", "kid@2.1.0", "kid@2.1.0", "parent-real@1.0.0", "real-pkg@1.0.0", "real-pkg@2.0.0"}
	v3 := parseNpmFixture(t, "npm-alias-nested-v3")
	wantLockfile(t, v3, entries,
		[]string{"cliui-like@8.0.0 > @sc/real", "cliui-like@8.0.0 > real-pkg", "parent-real@1.0.0 > kid"}, 0)
	wantAliased(t, v3, 4)
	v1 := parseNpmFixture(t, "npm-alias-nested-v1")
	wantLockfile(t, v1, entries,
		[]string{"cliui-like@8.0.0 > real-pkg", "parent-real@1.0.0 > kid"}, 0)
	wantAliased(t, v1, 4)
}

// One package may ask for the same package twice. cliui-like asks for
// real-pkg under its own name (^2.0.0) and under an alias (^1.0.0), as
// @isaacs/cliui asks for string-width and string-width-cjs. An edge is a
// parent and the name of a child, so the two are one edge, and it is always
// the same one: the dependency declared under the package's own name.
// two-alias asks for real-pkg under two aliases and never by its own name:
// the alias whose key sorts first gives the edge.
func TestTwoDependenciesOnOnePackageAreOneEdgeAndAlwaysTheSame(t *testing.T) {
	for range 40 { // the reader walks Go maps: one run proves no order
		res := parseNpmFixture(t, "npm-alias-v3")
		if got, want := lockEdgeConstraints(res), []string{
			"cliui-like@8.0.0 > @sc/real (npm:@sc/real@^1.0.0)",
			"cliui-like@8.0.0 > real-pkg (^2.0.0)",
			"parent-real@1.0.0 > kid (^2.0.0)",
		}; !reflect.DeepEqual(got, want) {
			t.Fatalf("edges %v\n want %v", got, want)
		}
		res = parseNpmFixture(t, "npm-alias-twice-v3")
		wantLockfile(t, res, []string{"real-pkg@1.0.0", "real-pkg@2.0.0", "two-alias@1.0.0"}, []string{"two-alias@1.0.0 > real-pkg"}, 0)
		wantAliased(t, res, 2)
		if got, want := lockEdgeConstraints(res), []string{"two-alias@1.0.0 > real-pkg (npm:real-pkg@1.0.0)"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("edges %v\n want %v", got, want)
		}
	}
	// A dependency under a package's own name that is itself an alias of
	// another package is no declaration of that name: both edges stand.
	// An entry's devDependencies, which npm writes for no installed package,
	// are edges like its dependencies, as they were.
	res, err := ParseLockfile("package-lock.json", []byte(`{"lockfileVersion": 3, "packages": {
		"node_modules/p": {"version": "1.0.0", "dependencies": {"x": "npm:y@^1", "y": "npm:z@^2"}, "devDependencies": {"d": "npm:e@^3", "f": "^4"}}
	}}`))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := lockEdgeConstraints(res), []string{"p@1.0.0 > e (npm:e@^3)", "p@1.0.0 > f (^4)", "p@1.0.0 > y (npm:y@^1)", "p@1.0.0 > z (npm:z@^2)"}; !reflect.DeepEqual(got, want) {
		t.Errorf("edges %v\n want %v", got, want)
	}
}

// KNOWN DIFFERENCE. The root's "overrides" may replace a dependency with
// another package: {"kid": "npm:real-pkg@1.0.0"}. npm wrote the replacement
// under the replaced name, and left the declaration of the package that
// asked for it as it was:
//
//	"node_modules/kid":         {"name": "real-pkg", "version": "1.0.0", ...}
//	"node_modules/parent-real": {"version": "1.0.0", "dependencies": {"kid": "^2.0.0"}}
//
// The package is recorded as what it is, real-pkg 1.0.0. The edge is read
// from the declaration, which names kid: it ends at no entry here. Following
// it would take npm's own search of the node_modules directories, which the
// reader does not do.
func TestAPackageAnOverrideReplacesIsRecordedAsWhatItIs(t *testing.T) {
	res := parseNpmFixture(t, "npm-alias-override-v3")
	wantLockfile(t, res, []string{"parent-real@1.0.0", "real-pkg@1.0.0"}, []string{"parent-real@1.0.0 > kid"}, 0)
	wantAliased(t, res, 1)
}

// What a dependency asks for. npm takes "npm:" in any case as an alias and
// allows one with no range; both were checked with npm 11.21.3
// ("up": "NPM:real-pkg@1.0.0" was installed as real-pkg). An alias of the
// package's own name is no alias. An alias that names nothing usable leaves
// the dependency under its key.
func TestNpmDependencyName(t *testing.T) {
	for _, c := range []struct{ key, spec, want string }{
		{"string-width-cjs", "npm:string-width@^4.2.0", "string-width"},
		{"sc-alias", "npm:@sc/real@^1.0.0", "@sc/real"},
		{"@my/alias", "npm:real-pkg@2.0.0", "real-pkg"},
		{"any", "npm:real-pkg", "real-pkg"},
		{"any", "npm:@sc/real", "@sc/real"},
		{"up", "NPM:real-pkg@1.0.0", "real-pkg"},
		{"spaced", "  npm:real-pkg@1 ", "real-pkg"},
		{"ranged", "npm:real-pkg@>=1.0.0 <2.0.0 || ^3", "real-pkg"},
		{"kid", "npm:kid@^2.0.0", "kid"},
		// Not an alias.
		{"plain", "^1.0.0", "plain"},
		{"empty", "", "empty"},
		{"git", "github:o/r#abc", "git"},
		{"tarball", "https://example.com/npm:x@1.tgz", "tarball"},
		{"npm", "npm", "npm"},
		// An alias of nothing that is a package name.
		{"nothing", "npm:", "nothing"},
		{"at", "npm:@1.0.0", "at"},
		{"scope", "npm:@sc", "scope"},
		{"path", "npm:a/b/c@1.0.0", "path"},
		{"source", "npm:file:x@1", "source"},
		// A range and a text with a space are no package name (npm 11.21.3
		// refuses "real": "npm:^1.0.0": "aliases must have a name"); an old
		// name in capitals is one.
		{"range", "npm:^1.0.0", "range"},
		{"range-twice", "npm:^1.0.0@^2.0.0", "range-twice"},
		{"words", "npm:two words@1", "words"},
		{"caps", "npm:JSONStream@^1.3.5", "JSONStream"},
	} {
		if got := npmDependencyName(c.key, c.spec); got != c.want {
			t.Errorf("npmDependencyName(%q, %q) = %q, want %q", c.key, c.spec, got, c.want)
		}
	}
}

// What "name" may hold. npm writes it on an installed entry only when it is
// not the name the location gives; the shapes below are not npm's, and are
// read by the same rules.
func TestTheNameOfAnInstalledEntry(t *testing.T) {
	res, err := ParseLockfile("package-lock.json", []byte(`{"lockfileVersion": 3, "packages": {
		"": {"name": "root", "dependencies": {"same": "^1.0.0", "inner-alias": "npm:@sc/inner@^2"}},
		"node_modules/same":             {"name": "same", "version": "1.0.0"},
		"node_modules/@sc/same":         {"name": "@sc/same", "version": "1.1.0"},
		"node_modules/a/node_modules/inner-alias": {"name": "@sc/inner", "version": "2.0.0", "dev": true, "dependencies": {"same": "*"}},
		"node_modules/not-a-string":     {"name": 7, "version": "3.0.0", "resolved": {"no": "text"}},
		"node_modules/null-name":        {"name": null, "version": "3.1.0", "resolved": null},
		"node_modules/empty-name":       {"name": "", "version": "3.2.0"},
		"node_modules/name-then-null":   {"name": "kept", "name": null, "version": "3.3.0"},
		"node_modules/path-name":        {"name": "a/b/c", "version": "4.0.0", "dependencies": {"same": "*"}},
		"node_modules/scope-only":       {"name": "@sc", "version": "4.1.0"},
		"node_modules/source-name":      {"name": "file:x", "version": "4.2.0"},
		"node_modules/range-name":       {"name": "^1.0.0", "version": "4.3.0"},
		"node_modules/spaced-name":      {"name": " spaced-name ", "version": "4.4.0"},
		"node_modules/jsonstream":       {"name": "JSONStream", "version": "4.5.0"},
		"node_modules/legacy!name":      {"version": "5.1.0"},
		"node_modules/a":                {"version": "5.0.0"}
	}}`))
	if err != nil {
		t.Fatalf("a lockfile whose name or resolved is not a string was refused: %v", err)
	}
	// The five names that are no package name (a path, a scope alone, a
	// source, a range, a name between spaces) are left out and counted;
	// nothing is recorded under them or under the name of their location.
	// An old name in capitals is a package name. A value that is no string
	// is read past: the name given before it stands ("kept"). The name a
	// location ends in is read by the shape of the path, as it always was,
	// and not by the grammar ("legacy!name").
	wantLockfile(t, res,
		[]string{"@sc/inner@2.0.0", "@sc/same@1.1.0", "JSONStream@4.5.0", "a@5.0.0", "empty-name@3.2.0", "kept@3.3.0", "legacy!name@5.1.0", "not-a-string@3.0.0", "null-name@3.1.0", "same@1.0.0"},
		[]string{"@sc/inner@2.0.0 > same"},
		5)
	wantAliased(t, res, 3)
	for _, e := range res.Entries {
		switch e.Name {
		case "@sc/inner":
			if !e.Direct || e.Scope != lockfileScopeDev {
				t.Errorf("@sc/inner: direct %v, scope %q; want the flags of its entry, by the name it is installed under", e.Direct, e.Scope)
			}
		case "same":
			if !e.Direct {
				t.Error("same is not flagged as the root's dependency")
			}
		default:
			if e.Direct {
				t.Errorf("%s is flagged as the root's dependency", e.Name)
			}
		}
	}
}

// A version field that is itself an alias (the form of lockfile version 1)
// says what the entry is, as it did before "name" was read: one alias, once.
func TestAVersionFieldThatIsAnAliasDecidesBeforeTheName(t *testing.T) {
	res, err := ParseLockfile("package-lock.json", []byte(`{"lockfileVersion": 3, "packages": {
		"node_modules/alias": {"name": "by-name", "version": "npm:by-version@1.0.0", "dependencies": {"child": "^2.0.0"}}
	}}`))
	if err != nil {
		t.Fatal(err)
	}
	wantLockfile(t, res, []string{"by-version@1.0.0"}, []string{"by-version@1.0.0 > child"}, 0)
	wantAliased(t, res, 1)
}

// In lockfile version 1 an alias of something that is no package name is not
// an alias that can be read: no entry, counted with the entries that are not
// from a registry, as "npm:@1.0.0" always was.
func TestAnAliasOfNoPackageNameIsLeftOutInLockfileVersion1(t *testing.T) {
	res, err := ParseLockfile("package-lock.json", []byte(`{"lockfileVersion": 1, "dependencies": {
		"path-alias":   {"version": "npm:a/b/c@1.0.0"},
		"scope-alias":  {"version": "npm:@sc@1.0.0"},
		"no-name":      {"version": "npm:@1.0.0"},
		"range-alias":  {"version": "npm:^1.0.0@1.0.5"},
		"good":         {"version": "npm:@sc/real@1.1.0"}
	}}`))
	if err != nil {
		t.Fatal(err)
	}
	wantLockfile(t, res, []string{"@sc/real@1.1.0"}, []string{}, 4)
	wantAliased(t, res, 1)
}
