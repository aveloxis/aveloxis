// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scantarget

import (
	"reflect"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// ownNameRows is what the own-package check answers, per ecosystem: one of
// the repository's own names (as the store gives it, in lower case), a
// dependency's name as a manifest or a lockfile writes it, whether the two
// are one package key (pkgid.Key, under the dependency's ecosystem), and
// whether the dependency is left out as the repository's own.
//
// The rule in each row is pkgid's: the name is trimmed and lower-cased in
// every ecosystem, and in PyPI each "_" and "." is read as "-". Nothing else
// is folded: a "." is part of an npm, Maven, NuGet or CRAN name. pkgid reads
// each separator on its own, so a PyPI name with two in a row ("foo--bar")
// is a different key from "foo-bar".
//
// byVariant marks the rows the key does not decide: a dependency whose name
// with "_" written as "-" is an own name is left out too, in every
// ecosystem, as it was before the check read the key. That is the own-name
// list's own variant (the store adds the same variant of the repository's
// name), not a rule of any ecosystem, and it reads one way only.
var ownNameRows = []struct {
	ecosystem string
	own       string
	dep       string
	sameKey   bool
	left      bool
	byVariant bool
}{
	// PyPI: case, "-", "_" and "." do not tell two names apart.
	{"pypi", "foo-bar", "foo-bar", true, true, false},
	{"pypi", "foo-bar", "Foo.Bar", true, true, false},
	{"pypi", "foo-bar", "foo_bar", true, true, false},
	{"pypi", "foo-bar", "FOO-BAR", true, true, false},
	{"pypi", "foo-bar", " foo.bar ", true, true, false},
	{"pypi", "zope.interface", "zope-interface", true, true, false},
	{"pypi", "zope.interface", "Zope_Interface", true, true, false},
	{"pypi", "flask_sqlalchemy", "flask-sqlalchemy", true, true, false},
	{"pypi", "flask_sqlalchemy", "Flask.SQLAlchemy", true, true, false},
	{"PyPI", "foo-bar", "foo.bar", true, true, false}, // the ecosystem's own spelling is folded too
	{"pypi", "foo-bar", "foo--bar", false, false, false},
	{"pypi", "foo-bar", "foo__bar", false, false, false},
	{"pypi", "foo-bar", "foobar", false, false, false},
	{"pypi", "foo-bar", "foo-bar-extra", false, false, false},

	// npm: case is folded; "." is part of the name.
	{"npm", "foo-bar", "foo-bar", true, true, false},
	{"npm", "foo-bar", "Foo-Bar", true, true, false},
	{"npm", "foo-bar", "foo.bar", false, false, false},
	{"npm", "foo.bar", "foo-bar", false, false, false},
	{"npm", "foo.bar", "foo_bar", false, false, false},
	{"npm", "lodash.merge", "Lodash.Merge", true, true, false},
	{"npm", "@scope/pkg", "@Scope/Pkg", true, true, false},
	{"npm", "@scope/pkg", "@scope/pkg.js", false, false, false},
	{"npm", "foo-bar", "foo_bar", false, true, true},
	{"npm", "foo_bar", "foo-bar", false, false, false}, // the variant reads one way only

	// Maven: group:artifact, case folded, "." and "-" kept apart.
	{"maven", "com.example:service", "com.example:service", true, true, false},
	{"maven", "com.example:service", "com.Example:Service", true, true, false},
	{"maven", "com.example:service", "com-example:service", false, false, false},
	{"maven", "com.example:service", "com.example:service-api", false, false, false},
	{"maven", "com.example:service", "service", false, false, false},

	// Go: the module path, case folded.
	{"go", "github.com/acme/tool", "github.com/Acme/Tool", true, true, false},
	{"go", "github.com/acme/tool", "github.com/acme/tool/v2", false, false, false},
	{"go", "github.com/acme/tool", "github-com/acme/tool", false, false, false},

	// Cargo.
	{"cargo", "serde-json", "Serde-Json", true, true, false},
	{"cargo", "serde-json", "serde_json", false, true, true},

	// RubyGems, under both of its spellings.
	{"rubygems", "foo-bar", "Foo-Bar", true, true, false},
	{"rubygems", "foo-bar", "foo.bar", false, false, false},
	{"gem", "foo-bar", "FOO-BAR", true, true, false},

	// Composer, under both of its spellings.
	{"packagist", "acme/tool", "Acme/Tool", true, true, false},
	{"packagist", "acme/tool", "acme/tool.x", false, false, false},
	{"composer", "acme/tool", "ACME/TOOL", true, true, false},

	// NuGet: a "." is part of nearly every name.
	{"nuget", "newtonsoft.json", "Newtonsoft.Json", true, true, false},
	{"nuget", "newtonsoft.json", "newtonsoft-json", false, false, false},

	// Hex and pub write "_" where a repository's name often has "-".
	{"hex", "phoenix_live_view", "Phoenix_Live_View", true, true, false},
	{"hex", "phoenix_live_view", "phoenix-live-view", false, false, false},
	{"hex", "phoenix-live-view", "phoenix_live_view", false, true, true},
	{"pub", "flutter-webrtc", "flutter_webrtc", false, true, true},
	{"pub", "http", "HTTP", true, true, false},

	// SwiftPM, Hackage.
	{"swiftpm", "swift-nio", "Swift-NIO", true, true, false},
	{"swiftpm", "swift-nio", "swift.nio", false, false, false},
	{"swift", "swift-nio", "swift-nio", true, true, false},
	{"hackage", "aeson", "Aeson", true, true, false},
	{"hackage", "aeson", "aeson-pretty", false, false, false},

	// CRAN: a "." is part of the name.
	{"cran", "data.table", "Data.Table", true, true, false},
	{"cran", "data.table", "data-table", false, false, false},
	{"cran", "data.table", "data_table", false, false, false},

	// GitHub Actions and Bioconductor.
	{"githubactions", "acme/build-action", "Acme/Build-Action", true, true, false},
	{"githubactions", "acme/build-action", "acme/build.action", false, false, false},
	{"bioconductor", "ownbioc", "OwnBioc", true, true, false},
	{"bioconductor", "ownbioc", "own.bioc", false, false, false},

	// An ecosystem pkgid has no table entry for is lower-cased and no more.
	{"conda", "own-conda", "Own-Conda", true, true, false},
	{"conda", "own-conda", "own.conda", false, false, false},
	{"conda", "own-conda", "Own_Conda", false, true, true},
}

// ownNameEcosystems are the ecosystems the table must cover: the fourteen
// package managers the inventory writes (pkgid has a name grammar for each),
// the second spellings a lockfile or the distribution evidence uses for
// four of them, the ecosystem asked by name, and one pkgid does not know.
var ownNameEcosystems = []string{
	"npm", "pypi", "go", "cargo", "rubygems", "maven", "packagist", "hex", "nuget", "pub", "hackage", "swiftpm", "githubactions", "cran",
	"gem", "composer", "swift", "bioconductor", "conda",
}

// The own-package check folds a name as the package key does, per ecosystem:
// a dependency whose key is the key of one of the repository's own names is
// left out, whatever its spelling.
func TestOwnPackageCheckFoldsANameAsThePackageKeyDoes(t *testing.T) {
	covered := map[string]int{}
	for _, r := range ownNameRows {
		covered[strings.ToLower(r.ecosystem)]++
		// The table says what the package key says, not what this test
		// would like it to say.
		if got := pkgid.Key(r.ecosystem, r.dep) == pkgid.Key(r.ecosystem, r.own); got != r.sameKey {
			t.Errorf("%s: %q and %q: the table says one key = %v; pkgid.Key gives %q and %q",
				r.ecosystem, r.own, r.dep, r.sameKey, pkgid.Key(r.ecosystem, r.own), pkgid.Key(r.ecosystem, r.dep))
			continue
		}
		if got := IsSelfDependency(r.ecosystem, r.dep, map[string]bool{r.own: true}); got != r.left {
			t.Errorf("%s: dependency %q, own name %q (one key: %v): left out = %v, want %v", r.ecosystem, r.dep, r.own, r.sameKey, got, r.left)
		}
		// The table's own shape: one key is always left out; a row that is
		// left out under another key is the "_" variant and says so.
		if r.sameKey && (!r.left || r.byVariant) {
			t.Errorf("%s: %q and %q are one key: the row must be left out, and not by the variant", r.ecosystem, r.own, r.dep)
		}
		if !r.sameKey && r.left != r.byVariant {
			t.Errorf("%s: %q and %q are two keys: left out (%v) only by the variant (%v)", r.ecosystem, r.own, r.dep, r.left, r.byVariant)
		}
		if r.byVariant && pkgid.Key(r.ecosystem, strings.ReplaceAll(r.dep, "_", "-")) != pkgid.Key(r.ecosystem, r.own) {
			t.Errorf("%s: %q is marked as the \"_\" variant of %q and is not", r.ecosystem, r.dep, r.own)
		}
	}
	for _, eco := range ownNameEcosystems {
		if covered[eco] == 0 {
			t.Errorf("the table has no row for %s", eco)
		}
		delete(covered, eco)
	}
	if len(covered) != 0 {
		t.Errorf("the table has rows for ecosystems the list does not name: %v", covered)
	}
}

// Two spellings of one package key are never told apart: both are left out
// or both are scanned, in every ecosystem and for every own-name list. Every
// name of up to four characters over a small alphabet is tried against a
// handful of own names.
func TestOwnPackageCheckAgreesForEverySpellingOfOneKey(t *testing.T) {
	alphabet := []string{"a", "B", "-", "_", ".", " "}
	names := []string{""}
	for range 4 {
		next := names
		for _, n := range names {
			for _, c := range alphabet {
				next = append(next, n+c)
			}
		}
		names = next
	}
	seen := map[string]bool{}
	var distinct []string
	for _, n := range names {
		if !seen[n] {
			seen[n] = true
			distinct = append(distinct, n)
		}
	}
	ownLists := []map[string]bool{
		{"a-b": true},
		{"a.b": true},
		{"a_b": true},
		{"ab": true, "a-b-a": true},
		{"a..b": true, "b-a": true},
		{" a-b": true}, // a stored name with a stray space
	}
	compared, leftOut := 0, 0
	for _, eco := range []string{"pypi", "npm", "maven", "cran", "rubygems", "conda"} {
		for _, own := range ownLists {
			decided := map[string]bool{}    // key -> left out
			spelling := map[string]string{} // key -> the spelling that decided it
			for _, n := range distinct {
				key := pkgid.Key(eco, n)
				got := IsSelfDependency(eco, n, own)
				if got {
					leftOut++
				}
				if first, ok := decided[key]; ok {
					compared++
					if first != got {
						t.Fatalf("%s, own names %v: %q is left out = %v and %q is left out = %v, and both have the key %q",
							eco, own, spelling[key], first, n, got, key)
					}
					continue
				}
				decided[key], spelling[key] = got, n
			}
		}
	}
	// The comparison ran, and over both answers.
	if compared < 10000 || leftOut == 0 {
		t.Fatalf("compared %d pairs of spellings and left out %d names: the test did not see what it is about", compared, leftOut)
	}
}

// A name that is blank once trimmed is nobody's: an own name of spaces does
// not make every unnamed dependency the repository's own.
func TestOwnPackageCheckNeverMatchesABlankName(t *testing.T) {
	own := map[string]bool{" ": true, "": true, "real": true}
	for _, eco := range []string{"pypi", "npm", "conda"} {
		for _, name := range []string{"", " ", "\t"} {
			if IsSelfDependency(eco, name, own) {
				t.Errorf("%s: a dependency named %q is left out as the repository's own", eco, name)
			}
		}
		if !IsSelfDependency(eco, "real", own) {
			t.Errorf("%s: the dependency \"real\" is not left out, and it is an own name", eco)
		}
	}
	if IsSelfDependency("pypi", "anything", nil) {
		t.Error("with no own names, a dependency is left out")
	}
}

// Build over the whole table: a dependency the check leaves out is no
// target, declared or resolved by a lockfile, and no target that remains
// has the key of a package that was left out. So a package is never both
// left out under one spelling and scanned under another.
func TestBuildNeverScansASpellingOfAPackageItLeftOut(t *testing.T) {
	typeOf := map[string]string{"npm": "npm", "pypi": "pypi", "go": "golang", "maven": "maven",
		"rubygems": "gem", "nuget": "nuget", "hackage": "hackage", "cran": "cran"}
	// The ecosystems whose rows leave some dependencies out and keep others.
	for _, eco := range []string{"pypi", "npm", "maven", "go", "rubygems", "nuget", "hackage", "cran"} {
		s := &fakeStore{selfNames: map[string]bool{}}
		wantLeft := map[string]bool{}
		rows := 0
		for _, r := range ownNameRows {
			if r.ecosystem != eco {
				continue
			}
			rows++
			s.selfNames[r.own] = true
			name := strings.TrimSpace(r.dep)
			d := model.VulnScanDep{Name: r.dep, CurrentVersion: "1.0", PackageManager: eco, Requirement: "1.0", Type: "runtime",
				Purl: pkgid.Purl(typeOf[eco], strings.Replace(name, ":", "/", 1), "1.0")}
			s.deps = append(s.deps, d)
			// The same package as a lockfile resolved it, at another version.
			s.transitive = append(s.transitive, model.RepoLockfilePackage{Ecosystem: eco, PackageName: r.dep, ResolvedVersion: "9.9"})
		}
		if rows == 0 {
			t.Fatalf("%s: the table has no rows", eco)
		}
		// Whether a row is left out is decided against ALL of the
		// ecosystem's own names here, not the row's one.
		for _, d := range s.deps {
			if IsSelfDependency(eco, d.Name, s.selfNames) {
				wantLeft[pkgid.Key(eco, d.Name)] = true
			}
		}
		set := build(t, s, true)
		if !reflect.DeepEqual(set.SelfExcludedKeys, wantLeft) && (len(set.SelfExcludedKeys) != 0 || len(wantLeft) != 0) {
			t.Errorf("%s: keys left out = %v, want %v", eco, sortedKeys(set.SelfExcludedKeys), sortedKeys(wantLeft))
		}
		if len(wantLeft) == 0 || len(set.Purls) == 0 {
			t.Errorf("%s: %d keys left out and %d targets: the table must give both", eco, len(wantLeft), len(set.Purls))
		}
		for _, p := range set.Purls {
			key, _, ok := pkgid.KeyOfPurl(p)
			if !ok {
				t.Errorf("%s: target %q has no package key", eco, p)
				continue
			}
			if set.SelfExcludedKeys[key] {
				t.Errorf("%s: %q is a target, and its package %q was left out as the repository's own", eco, p, key)
			}
		}
	}
}
