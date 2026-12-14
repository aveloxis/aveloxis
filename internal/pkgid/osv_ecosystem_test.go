// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package pkgid

import "testing"

// 0.29.237: an advisory's affected entry names its package in OSV's
// vocabulary. KeyOfOSVPackage gives the key the inventory, the lockfile
// rows and the findings carry for the same package, so that "which
// repositories hold a package this advisory names" is one indexed lookup.
func TestKeyOfOSVPackageIsTheKeyOfTheInventoryRow(t *testing.T) {
	cases := []struct {
		osvEco, osvName string
		manager, name   string // the inventory row for the same package
	}{
		{"npm", "@Angular/Core", "npm", "@angular/core"},
		{"PyPI", "Flask_SQLAlchemy", "pypi", "flask-sqlalchemy"},
		{"Go", "github.com/gin-gonic/gin", "go", "github.com/gin-gonic/gin"},
		{"crates.io", "tokio", "cargo", "tokio"},
		{"RubyGems", "rails", "rubygems", "rails"},
		{"RubyGems", "rails", "gem", "rails"},
		{"Maven", "org.apache.logging.log4j:log4j-core", "maven", "org.apache.logging.log4j:log4j-core"},
		{"Packagist", "symfony/http-kernel", "packagist", "symfony/http-kernel"},
		{"Packagist", "symfony/http-kernel", "composer", "symfony/http-kernel"},
		{"Hex", "phoenix", "hex", "phoenix"},
		{"NuGet", "Newtonsoft.Json", "nuget", "Newtonsoft.Json"},
		{"Pub", "http", "pub", "http"},
		{"Hackage", "aeson", "haskell", "aeson"},
		{"SwiftURL", "github.com/vapor/vapor", "swiftpm", "vapor"},
		{"SwiftURL", "https://github.com/vapor/vapor.git", "swift", "vapor"},
		{"CRAN", "commonmark", "cran", "commonmark"},
		{"Bioconductor", "limma", "bioconductor", "limma"},
		{"GitHub Actions", "actions/checkout", "githubactions", "actions/checkout"},
		// A release suffix is not part of the ecosystem's name.
		{"Maven:https://repo1.maven.org/maven2", "a:b", "maven", "a:b"},
	}
	for _, c := range cases {
		got, ok := KeyOfOSVPackage(c.osvEco, c.osvName)
		if !ok {
			t.Errorf("KeyOfOSVPackage(%q, %q): not mapped; the fleet holds packages of this ecosystem", c.osvEco, c.osvName)
			continue
		}
		if want := Key(c.manager, c.name); got != want {
			t.Errorf("KeyOfOSVPackage(%q, %q) = %q; the inventory row (%s, %s) has key %q", c.osvEco, c.osvName, got, c.manager, c.name, want)
		}
	}
}

// An ecosystem no parser of Aveloxis produces has no key: a distribution's
// packages, a git range, an empty name. The modified-list filter and the
// holder lookup both rest on "not mapped" meaning "no repository can hold
// it by key".
func TestKeyOfOSVPackageRefusesWhatTheFleetCannotHold(t *testing.T) {
	for _, c := range [][2]string{
		{"Debian:12", "openssl"}, {"Debian", "openssl"}, {"Alpine:v3.19", "busybox"}, {"Linux", "Kernel"},
		{"GIT", "github.com/torvalds/linux"}, {"", "x"}, {"npm", ""}, {"npm", "   "}, {"NPM", "x"}, {"pypi", "x"},
		{"SwiftURL", "/"},
	} {
		if key, ok := KeyOfOSVPackage(c[0], c[1]); ok {
			t.Errorf("KeyOfOSVPackage(%q, %q) = %q, mapped; want not mapped", c[0], c[1], key)
		}
	}
}

// OSVEcosystemMapped is the ecosystem half alone, for a filter that has
// no package name (the modified list's per-ecosystem files).
func TestOSVEcosystemsAreListedOnce(t *testing.T) {
	list := OSVEcosystems()
	if len(list) != len(osvEcosystemFolds) {
		t.Fatalf("OSVEcosystems lists %d of %d", len(list), len(osvEcosystemFolds))
	}
	for i, e := range list {
		if i > 0 && list[i-1] >= e {
			t.Fatalf("OSVEcosystems is not sorted and distinct at %q", e)
		}
		if _, ok := KeyOfOSVPackage(e, "x/y"); !ok {
			t.Errorf("listed ecosystem %q is not mapped by KeyOfOSVPackage", e)
		}
	}
}
