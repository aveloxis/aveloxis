// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scantarget

import (
	"reflect"
	"sort"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Build names the packages it left out as the repository's own, by package
// key, declared and transitive. A finding stores only its purl, so the key
// Build gives must be the key of the purl such a dependency's finding has.
func TestBuildNamesThePackagesItLeftOutAsOwn(t *testing.T) {
	s := &fakeStore{
		deps: []model.VulnScanDep{
			dep("pypi", "My_Pkg", "1.0", "==1.0", "runtime"),
			dep("pypi", "my-pkg", "2.0", "==2.0", "dev"), // the same package under another spelling, in a second manifest
			dep("maven", "com.example:service", "1.0", "1.0", "runtime"),
			dep("githubactions", "example/own-action", "v1", "v1", "runtime"),
			{Name: "Own_Conda", PackageManager: "conda"}, // no purl: left out as own all the same
			dep("npm", "express", "4.17.1", "4.17.1", "runtime"),
		},
		selfNames: map[string]bool{"my-pkg": true, "com.example:service": true, "example/own-action": true,
			"own-conda": true, "own-lib": true, "swift-own": true, "ownbioc": true},
		transitive: []model.RepoLockfilePackage{
			{Ecosystem: "npm", PackageName: "own-lib", ResolvedVersion: "1.0.0"},
			{Ecosystem: "swiftpm", Namespace: "github.com/example", PackageName: "swift-own", ResolvedVersion: "2.0.0"},
			{Ecosystem: "bioconductor", PackageName: "OwnBioc", ResolvedVersion: "3.18"},
			{Ecosystem: "npm", PackageName: "qs", ResolvedVersion: "6.7.0"},
		},
	}
	set := build(t, s, true)
	want := []string{"bioconductor|ownbioc", "conda|own_conda", "githubactions|example/own-action",
		"maven|com.example:service", "npm|own-lib", "pypi|my-pkg", "swift|swift-own"}
	if got := sortedKeys(set.SelfExcludedKeys); !reflect.DeepEqual(got, want) {
		t.Fatalf("keys left out as own = %v\n                    want %v", got, want)
	}
	// The counts are of rows, as before: a package declared twice is two
	// rows and one key.
	if set.SelfExcludedDirect != 5 || set.SelfExcluded != 8 {
		t.Errorf("left out: %d declared, %d in all; want 5 and 8", set.SelfExcludedDirect, set.SelfExcluded)
	}
	// A finding of each of them, at the purl the scan would have given it,
	// has one of those keys.
	for _, purl := range []string{
		s.deps[0].Purl, s.deps[1].Purl, s.deps[2].Purl, s.deps[3].Purl,
		pkgid.PurlForPackage("npm", "", "own-lib", "1.0.0"),
		pkgid.PurlForPackage("swiftpm", "github.com/example", "swift-own", "2.0.0"),
		pkgid.FindingPurlByName("bioconductor", "OwnBioc", "3.18"),
	} {
		key, _, ok := pkgid.KeyOfPurl(purl)
		if purl == "" || !ok || !set.SelfExcludedKeys[key] {
			t.Errorf("purl %q has key %q (ok %v), which is not among the keys left out %v", purl, key, ok, want)
		}
	}
	// What was not left out is not named, and is still a target.
	for _, key := range []string{"npm|express", "npm|qs"} {
		if set.SelfExcludedKeys[key] {
			t.Errorf("%s is named as left out, and it is a target", key)
		}
	}
	if !reflect.DeepEqual(set.Purls, []string{"pkg:npm/express@4.17.1", "pkg:npm/qs@6.7.0"}) {
		t.Errorf("purls = %v", set.Purls)
	}
}

// With the transitive packages not read, none of them is named.
func TestBuildNamesNoTransitivePackageItDidNotRead(t *testing.T) {
	s := &fakeStore{
		deps:       []model.VulnScanDep{dep("pypi", "own", "1.0", "==1.0", "runtime")},
		selfNames:  map[string]bool{"own": true, "own-lib": true},
		transitive: []model.RepoLockfilePackage{{Ecosystem: "npm", PackageName: "own-lib", ResolvedVersion: "1.0.0"}},
	}
	set := build(t, s, false)
	if got := sortedKeys(set.SelfExcludedKeys); !reflect.DeepEqual(got, []string{"pypi|own"}) || set.SelfExcluded != 1 {
		t.Errorf("keys %v, left out %d; want [pypi|own] and 1", got, set.SelfExcluded)
	}
}

// Nothing left out: nothing named.
func TestBuildNamesNothingWhenNothingIsLeftOut(t *testing.T) {
	s := &fakeStore{
		deps:      []model.VulnScanDep{dep("npm", "express", "4.17.1", "4.17.1", "runtime")},
		selfNames: map[string]bool{"somebody-else": true},
	}
	if set := build(t, s, true); len(set.SelfExcludedKeys) != 0 || set.SelfExcluded != 0 {
		t.Errorf("keys %v, left out %d; want none", sortedKeys(set.SelfExcludedKeys), set.SelfExcluded)
	}
}

// A package is left out under every spelling of its name, or under none: the
// own-package list is matched by package key, as a finding's purl is. A PyPI
// dependency written "foo.bar" is the repository's own "foo-bar", so both
// are left out, one key is named, and no target of that key remains for the
// linking to weigh against it.
func TestBuildLeavesOutEverySpellingOfAnOwnPackage(t *testing.T) {
	s := &fakeStore{
		deps: []model.VulnScanDep{
			dep("pypi", "foo-bar", "1.0", "==1.0", "runtime"),
			dep("pypi", "foo.bar", "2.0", "==2.0", "runtime"),
			dep("pypi", "Foo_Bar", "3.0", "==3.0", "dev"),
			dep("npm", "foo.bar", "4.0.0", "4.0.0", "runtime"), // another package: npm keeps the "."
		},
		selfNames: map[string]bool{"foo-bar": true},
		transitive: []model.RepoLockfilePackage{
			{Ecosystem: "pypi", PackageName: "FOO.BAR", ResolvedVersion: "2.1"},
			{Ecosystem: "npm", PackageName: "foo.bar", ResolvedVersion: "4.0.1"},
		},
	}
	set := build(t, s, true)
	if got := sortedKeys(set.SelfExcludedKeys); !reflect.DeepEqual(got, []string{"pypi|foo-bar"}) {
		t.Fatalf("keys left out as own = %v, want only pypi|foo-bar", got)
	}
	if set.SelfExcludedDirect != 3 || set.SelfExcluded != 4 {
		t.Errorf("left out: %d declared, %d in all; want 3 and 4 (every PyPI spelling, declared and locked)", set.SelfExcludedDirect, set.SelfExcluded)
	}
	if want := []string{"pkg:npm/foo.bar@4.0.0", "pkg:npm/foo.bar@4.0.1"}; !reflect.DeepEqual(set.Purls, want) {
		t.Errorf("targets = %v, want %v: the npm package of that spelling is somebody else's", set.Purls, want)
	}
	// The key that was left out is the key of the purl each spelling's
	// finding has, and of no target that is left.
	for _, d := range s.deps[:3] {
		if key, _, ok := pkgid.KeyOfPurl(d.Purl); !ok || !set.SelfExcludedKeys[key] {
			t.Errorf("a finding of %q has the purl %q and the key %q, which is not a key left out", d.Name, d.Purl, key)
		}
	}
	for _, p := range set.Purls {
		if key, _, _ := pkgid.KeyOfPurl(p); set.SelfExcludedKeys[key] {
			t.Errorf("target %q has the key %q, which was left out as the repository's own", p, key)
		}
	}
}
