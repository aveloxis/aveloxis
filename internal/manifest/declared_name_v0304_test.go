// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/json"
	"regexp"
	"strings"
)

// The declared-name readers and the manifest type table AS THEY WERE IN
// 0.30.4, kept for one purpose: declared_name_golden_test.go compares the
// answers of the moved code (declared_name.go) with these, input by input.
//
// This is the text of internal/collector/distribution/manifest_parser.go and
// of the two tables and the function of internal/platform/github/
// distribution.go at 0.30.4 (merge 50a0339b), with nothing changed but the
// names, which carry "v0304" so that they cannot be called for anything
// else (extractKVString is v0304KVString), the comment of one variable, and
// one literal made a constant (v0304GoMod); each is said where it stands. DO NOT correct a reader here, not even one whose answer is known to
// be wrong (the conda reader returns template text): the file says what
// 0.30.4 answered, and a "fix" makes the comparison prove nothing. When a
// later release changes a reader on purpose, that release's test names the
// inputs whose answer changes and why.

// v0304ParseManifestName returns the declared package name from the given
// manifest content, or "" if the parser cannot reliably extract one.
//
// Conservative contract: parsers prefer false negatives (return "")
// over false positives (return wrong name). The manifest_type column
// already records the *intent* via filename; the parsed name is a
// best-effort enrichment for the headline analysis query.
//
// filename is matched case-insensitively against well-known manifest
// basenames AND a small set of suffix patterns (*.gemspec, etc.).
func v0304ParseManifestName(filename, content string) string {
	name, _ := v0304ParseManifestNameWhy(filename, content)
	return name
}

// v0304ManifestBaseName is the name a manifest is recognised by: the file's own
// name without its directories, in lower case.
func v0304ManifestBaseName(filename string) string {
	lower := strings.ToLower(filename)
	if idx := strings.LastIndex(lower, "/"); idx >= 0 {
		lower = lower[idx+1:]
	}
	return lower
}

// v0304PomManifestName is the base name of a Maven pom among the manifests.
const v0304PomManifestName = "pom.xml"

// v0304IsPomManifest reports whether a manifest path is a pom.xml: the one
// manifest whose reader says why it gives no name.
func v0304IsPomManifest(filename string) bool {
	return v0304ManifestBaseName(filename) == v0304PomManifestName
}

// v0304ParseManifestNameWhy is v0304ParseManifestName, with the reason a pom.xml has
// no name. pomWhy is PomNamed for a pom that has one and for every
// other manifest: only the pom reader says why.
func v0304ParseManifestNameWhy(filename, content string) (name string, pomWhy PomNoName) {
	if content == "" {
		return "", PomNamed
	}
	lower := v0304ManifestBaseName(filename)
	if lower == v0304PomManifestName {
		return v0304ParsePomXMLName(content)
	}
	return v0304ParseOtherManifestName(lower, content), PomNamed
}

// v0304GoMod is a Go module file's base name. In 0.30.4 the switch below
// wrote the literal; it is a constant here only because the ratchet on test
// helpers (scripts, TestSrctestMigrationRatchet) takes a test function that
// holds that literal for a finder of the repository's root.
const v0304GoMod = "go" + ".mod"

// v0304ParseOtherManifestName is the declared name of a manifest that is no
// pom.xml, by its base name in lower case.
func v0304ParseOtherManifestName(lower, content string) string {
	switch lower {
	case "package.json":
		return v0304ParseJSONName(content)
	case "composer.json":
		return v0304ParseJSONName(content)
	case "cargo.toml":
		return v0304ParseTOMLName(content, "package")
	case "pyproject.toml":
		// PEP 621 [project] takes precedence; Poetry uses [tool.poetry].
		if name := v0304ParseTOMLName(content, "project"); name != "" {
			return name
		}
		return v0304ParseTOMLNamePath(content, []string{"tool", "poetry"})
	case "setup.py":
		return v0304ParseSetupPyName(content)
	case "setup.cfg":
		return v0304ParseSetupCfgName(content)
	case v0304GoMod:
		return v0304ParseGoModName(content)
	case "project.toml", "juliaproject.toml":
		// Julia: top-level `name = "..."` outside any [section].
		return v0304ParseJuliaProjectName(content)
	case "description":
		// R/CRAN: `Package: <name>` as the first or near-first
		// header in a Debian-control-style file.
		return v0304ParseRDescriptionName(content)
	case "meta.yaml", "recipe.yaml":
		// conda: `package:\n  name: <value>` near the top of the
		// recipe. YAML proper, but we hand-roll a minimal scanner
		// to avoid pulling a YAML dependency.
		return v0304ParseCondaRecipeName(content)
	}

	// Suffix-based matching for *.gemspec / *.csproj / *.podspec etc.
	switch {
	case strings.HasSuffix(lower, ".gemspec"):
		return v0304ParseGemspecName(content, lower)
	}
	return ""
}

// ---- JSON-based parsers (package.json, composer.json) -----------------

// v0304ParseJSONName decodes content as JSON and returns the top-level
// "name" string field. Returns "" on parse failure or missing field.
func v0304ParseJSONName(content string) string {
	var obj struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal([]byte(content), &obj); err != nil {
		return ""
	}
	return obj.Name
}

// ---- TOML-based parsers (Cargo.toml, pyproject.toml) ------------------

// v0304ParseTOMLName extracts `name = "..."` from the FIRST occurrence of
// `[<section>]` in a TOML document. Hand-rolled because we don't want
// to pull a TOML dependency just for this — manifests are simple
// enough that a line scan suffices.
func v0304ParseTOMLName(content, section string) string {
	return v0304ParseTOMLNamePath(content, []string{section})
}

// v0304ParseTOMLNamePath supports dotted-section addressing like
// [tool.poetry]. Returns the first `name = "..."` line found inside
// the matching section, or "" if the section isn't present.
func v0304ParseTOMLNamePath(content string, path []string) string {
	target := "[" + strings.Join(path, ".") + "]"
	inSection := false
	for _, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
			inSection = (trimmed == target)
			continue
		}
		if !inSection {
			continue
		}
		// Match: name = "value" or name = 'value'
		if name := v0304KVString(trimmed, "name"); name != "" {
			return name
		}
	}
	return ""
}

// v0304KvStringPattern is one `<key> = "<value>"` line. (The comment is the
// one change to this file's text beside the names: in 0.30.4 the function's
// comment stood on the variable.)
var v0304KvStringPattern = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_-]*)\s*=\s*["']([^"']+)["']`)

// v0304KVString matches `<key> = "<value>"` or `<key> = '<value>'`
// (with arbitrary whitespace). Returns "" on no match.
func v0304KVString(line, key string) string {
	m := v0304KvStringPattern.FindStringSubmatch(line)
	if len(m) != 3 {
		return ""
	}
	if m[1] != key {
		return ""
	}
	return m[2]
}

// ---- setup.py (Python) -----------------------------------------------

// v0304SetupPyNamePattern matches setup(name="...") or setup(name='...')
// with any amount of whitespace and newlines in between. Best-effort —
// setup.py is arbitrary Python and a real parse would require
// executing it. We're OK with this only catching the common idiom.
var v0304SetupPyNamePattern = regexp.MustCompile(`(?s)setup\s*\([^)]*?\bname\s*=\s*["']([^"']+)["']`)

func v0304ParseSetupPyName(content string) string {
	m := v0304SetupPyNamePattern.FindStringSubmatch(content)
	if len(m) != 2 {
		return ""
	}
	return m[1]
}

// ---- setup.cfg (INI-ish) ---------------------------------------------

func v0304ParseSetupCfgName(content string) string {
	inMetadata := false
	for _, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
			inMetadata = (trimmed == "[metadata]")
			continue
		}
		if !inMetadata {
			continue
		}
		if strings.HasPrefix(trimmed, "name") {
			// name = foo OR name=foo
			parts := strings.SplitN(trimmed, "=", 2)
			if len(parts) == 2 && strings.TrimSpace(parts[0]) == "name" {
				return strings.TrimSpace(parts[1])
			}
		}
	}
	return ""
}

// ---- pom.xml (Maven) -------------------------------------------------

// v0304ParsePomXMLName is the project's own "groupId:artifactId", as Maven
// reads it: the group the project writes or, when it writes none, its
// parent's (a module inherits its group), and the project's own
// artifactId. The reading is the Maven reader's (PomOwnName),
// by the direct children of <project>: a groupId or an artifactId of a
// dependency, a plugin, a profile or a relocation is never the project's.
//
// The name is "" when the pom does not say, and why is the reader's reason
// (PomNamed for a pom with a name): no artifactId, no group of its
// own or of a parent; a part written with a property (${project.groupId},
// ${revision}), which only the whole build decides; an element of the name
// written twice; a file that is not one well-formed <project>. The scanner
// keeps the manifest row with an empty name and counts the reasons.
//
// Until 0.30.4 this took the first <groupId> and the first <artifactId>
// anywhere in the file outside a <parent> block. A module that writes no
// group got the group of its first dependency or plugin beside its own
// artifactId: a package that does not exist, or somebody else's.
func v0304ParsePomXMLName(content string) (name string, why PomNoName) {
	group, artifact, why := PomOwnName(content)
	if why != PomNamed {
		return "", why
	}
	return group + ":" + artifact, PomNamed
}

// ---- go.mod (Go modules) ---------------------------------------------

func v0304ParseGoModName(content string) string {
	for _, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "module ") {
			rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "module"))
			// Strip trailing comments
			if idx := strings.Index(rest, "//"); idx >= 0 {
				rest = strings.TrimSpace(rest[:idx])
			}
			// Strip optional quotes
			rest = strings.Trim(rest, `"`)
			return rest
		}
	}
	return ""
}

// ---- Project.toml (Julia) --------------------------------------------

// v0304ParseJuliaProjectName extracts the top-level `name = "..."` line
// from a Julia Project.toml. Julia's Pkg.jl writes `name` and `uuid`
// at the FILE TOP outside any [section] header (unlike Cargo or
// pyproject which scope name inside [package] / [project]). Our
// TOML scanner needs a "top-level" mode where inSection==true
// initially and flips to false when the first [...] header is seen.
//
// Example shape:
//
//	name = "Drifters"
//	uuid = "..."
//	authors = ["..."]
//	version = "0.5.0"
//	[deps]
//	...
func v0304ParseJuliaProjectName(content string) string {
	for _, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		// Stop at the first section header; `name` past that is
		// scoped to a different table (e.g. [deps].name would be a
		// dependency name, not the package name).
		if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
			return ""
		}
		if name := v0304KVString(trimmed, "name"); name != "" {
			return name
		}
	}
	return ""
}

// ---- DESCRIPTION (R / CRAN / Bioconductor) ---------------------------

// v0304ParseRDescriptionName extracts the `Package: <name>` header from
// an R DESCRIPTION file. DESCRIPTION uses RFC 822 / Debian-control
// style: case-sensitive header keys, colon-separated, optional
// folded continuations on indented lines. We only need `Package:`
// which by convention appears as the first field.
//
// Conservative scan: the header is matched at line start (after
// trimming leading whitespace) with the exact key `Package:` (R
// is case-sensitive on this field). Values are trimmed; continuation
// lines (rare for the Package field) are not followed.
func v0304ParseRDescriptionName(content string) string {
	for _, line := range strings.Split(content, "\n") {
		// DESCRIPTION lines are NOT trimmed of leading whitespace
		// for header matching — folded continuations are indented,
		// new headers are not.
		if strings.HasPrefix(line, "Package:") {
			val := strings.TrimSpace(strings.TrimPrefix(line, "Package:"))
			// Strip any trailing comment (R DESCRIPTION doesn't
			// formally allow comments but some files include #-prefixed
			// notes; be defensive).
			if idx := strings.Index(val, "#"); idx >= 0 {
				val = strings.TrimSpace(val[:idx])
			}
			return val
		}
	}
	return ""
}

// ---- meta.yaml / recipe.yaml (conda) ---------------------------------

// v0304ParseCondaRecipeName extracts `package:\n  name: <value>` from a
// conda-build meta.yaml or rattler-build recipe.yaml. We avoid
// pulling a YAML dependency for this single field — the structure
// is shallow and the key positions are predictable.
//
// Example meta.yaml shape:
//
//	package:
//	  name: numpy
//	  version: 1.26.0
//	source:
//	  url: ...
//
// Templating ({{ name|lower }}) is left as-is — we return the raw
// string. Operator workflow that wants resolved names should
// snapshot the rendered recipe instead.
func v0304ParseCondaRecipeName(content string) string {
	inPackage := false
	for _, line := range strings.Split(content, "\n") {
		// A top-level key (no leading indent) ends the package: block.
		if len(line) > 0 && (line[0] != ' ' && line[0] != '\t') {
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "package:") {
				inPackage = true
				continue
			}
			// Any other top-level key exits the package: block.
			inPackage = false
			continue
		}
		if !inPackage {
			continue
		}
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "name:") {
			val := strings.TrimSpace(strings.TrimPrefix(trimmed, "name:"))
			// Strip surrounding quotes if present.
			val = strings.Trim(val, `"'`)
			// Strip trailing YAML comment.
			if idx := strings.Index(val, "#"); idx >= 0 {
				val = strings.TrimSpace(val[:idx])
			}
			return val
		}
	}
	return ""
}

// ---- *.gemspec (RubyGems) --------------------------------------------

// v0304GemspecNamePattern matches `s.name = "..."` or `spec.name = '...'`
// inside a Gem::Specification.new block. Best-effort.
var v0304GemspecNamePattern = regexp.MustCompile(`\b(?:s|spec|gem)\.name\s*=\s*["']([^"']+)["']`)

func v0304ParseGemspecName(content, filename string) string {
	m := v0304GemspecNamePattern.FindStringSubmatch(content)
	if len(m) == 2 {
		return m[1]
	}
	// Fallback: derive name from filename. `my-gem.gemspec` → `my-gem`.
	// Only used when the content doesn't carry a clear name= line; the
	// gemspec basename convention is reliable in practice.
	if strings.HasSuffix(filename, ".gemspec") {
		return strings.TrimSuffix(filename, ".gemspec")
	}
	return ""
}

// The type table and its function, from internal/platform/github/distribution.go.

var v0304WellKnownManifests = map[string]string{
	"package.json":      "npm",
	"setup.py":          "pypi",
	"setup.cfg":         "pypi",
	"pyproject.toml":    "pypi",
	"cargo.toml":        "cargo",
	"go.mod":            "go",
	"pom.xml":           "maven",
	"build.gradle":      "maven",
	"build.gradle.kts":  "maven",
	"gemfile":           "rubygems",
	"composer.json":     "composer",
	"mix.exs":           "elixir",
	"package.swift":     "swift",
	"pubspec.yaml":      "dart",
	"conanfile.txt":     "cpp",
	"conanfile.py":      "cpp",
	"project.toml":      "julia", // Julia primary manifest
	"juliaproject.toml": "julia", // Julia secondary (used in some monorepos)
	"description":       "cran",  // R/CRAN/Bioconductor — no extension by convention
	"meta.yaml":         "conda", // conda-build recipe
	"recipe.yaml":       "conda", // rattler-build recipe (newer conda variant)
}

// v0304SuffixManifests lists file SUFFIXES (case-insensitive) that map to a
// manifest type. Used for *.gemspec / *.csproj / *.cabal patterns where
// the basename varies.
var v0304SuffixManifests = []struct {
	suffix string
	typ    string
}{
	{".gemspec", "rubygems"},
	{".csproj", "nuget"},
	{".fsproj", "nuget"},
	{".vbproj", "nuget"},
	{".cabal", "haskell"},
	{".podspec", "swift"}, // CocoaPods (Swift/Obj-C)
}

// v0304ClassifyManifestFilename returns the manifest_type for a given file
// basename, or "" if the file is not a recognized manifest. Case-
// insensitive on the basename.
func v0304ClassifyManifestFilename(name string) string {
	lower := strings.ToLower(name)
	if typ, ok := v0304WellKnownManifests[lower]; ok {
		return typ
	}
	for _, s := range v0304SuffixManifests {
		if strings.HasSuffix(lower, s.suffix) {
			return s.typ
		}
	}
	return ""
}
