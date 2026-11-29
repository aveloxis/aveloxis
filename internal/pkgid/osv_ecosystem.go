// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package pkgid

import (
	"sort"
	"strings"
)

// osvEcosystemFolds maps OSV's ecosystem names, as an advisory's affected
// entry writes them, onto the folded ecosystem of Key. It is the fifth of
// the ecosystem vocabularies (the package managers', the lockfiles', the
// distribution subsystem's, the purl types' and OSV's). An ecosystem that
// is not here is one no parser of Aveloxis produces rows for (a Linux
// distribution, a git range, a container image): no repository can hold
// such a package by key.
//
// OSV's names are matched as written: its schema fixes their case
// ("PyPI", "crates.io"), and a lower-cased "pypi" is not one of them.
var osvEcosystemFolds = map[string]string{
	"npm":            "npm",
	"PyPI":           "pypi",
	"Go":             "go",
	"crates.io":      "cargo",
	"RubyGems":       "gem",
	"Maven":          "maven",
	"Packagist":      "composer",
	"Hex":            "hex",
	"NuGet":          "nuget",
	"Pub":            "pub",
	"Hackage":        "hackage",
	"SwiftURL":       "swift",
	"CRAN":           "cran",
	"Bioconductor":   "bioconductor",
	"GitHub Actions": "githubactions",
}

// OSVEcosystems lists OSV's names for the ecosystems KeyOfOSVPackage maps,
// sorted. It is what a reader of OSV's per-ecosystem files walks.
func OSVEcosystems() []string {
	out := make([]string, 0, len(osvEcosystemFolds))
	for e := range osvEcosystemFolds {
		out = append(out, e)
	}
	sort.Strings(out)
	return out
}

// KeyOfOSVPackage returns the package key (Key) of a package as an OSV
// affected entry names it, and whether there is one. The key equals the
// key of the inventory row, the lockfile row and the finding for the same
// package (TestKeyOfOSVPackageIsTheKeyOfTheInventoryRow).
//
// OSV may suffix an ecosystem with a release or a repository after a colon
// ("Debian:12", "Maven:https://repo1.maven.org/maven2"); the suffix is not
// part of the ecosystem's name. A SwiftURL package is named by its
// repository URL, and the key holds the package's own name (its last path
// segment), as the key of a SwiftPM row does: the owner is outside the key.
func KeyOfOSVPackage(ecosystem, name string) (string, bool) {
	if i := strings.IndexByte(ecosystem, ':'); i >= 0 {
		ecosystem = ecosystem[:i]
	}
	eco, ok := osvEcosystemFolds[ecosystem]
	name = strings.TrimSpace(name)
	if !ok || name == "" {
		return "", false
	}
	if eco == "swift" {
		name = strings.TrimSuffix(strings.TrimRight(name, "/"), ".git")
		if i := strings.LastIndexByte(name, '/'); i >= 0 {
			name = name[i+1:]
		}
		if name == "" {
			return "", false
		}
	}
	return Key(eco, name), true
}
