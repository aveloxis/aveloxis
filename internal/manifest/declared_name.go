// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/json"
	"regexp"
	"sort"
	"strings"
)

// The name a manifest gives its OWN package (0.30.5): which files carry one,
// of which type, and the reader of each. One owner (SR-17) for the two parts
// of the program that ask:
//
//   - the distribution worker, which lists a repository's root and first
//     directories over the forge's API, and stores the type and the declared
//     name of each such file (repo_distribution_manifest);
//   - the analysis, which reads the clone, and with
//     collection.own_package_names_compare on compares the names it reads
//     with the ones the worker stored (internal/collector).
//
// The type table was in internal/platform/github (classifyManifestFilename)
// and the readers in internal/collector/distribution (manifest_parser.go)
// until 0.30.5. Both moved here with their answers unchanged:
// declared_name_v0304_test.go holds the readers as they were in 0.30.4, and
// declared_name_golden_test.go compares every answer with theirs over the
// fixture corpus.

// declaredNameManifests maps the base name of a manifest file, in lower
// case, to its manifest type (repo_distribution_manifest.manifest_type).
//
// v0.25.0 added Julia (Project.toml, JuliaProject.toml), R/CRAN
// (DESCRIPTION), and conda (meta.yaml) recognition after a
// 2026-05-23 production diagnostic showed every distribution-scan
// failure on one production fleet was a Julia or R repo —
// repos whose manifests existed in the GitHub Contents listing but
// were dropped on the floor because the type lookup returned "" for
// them. Pre-v0.25.0 these ecosystems had no working source whenever
// ecosyste.ms had an outage (deps.dev doesn't index Julia or
// CRAN/Bioconductor).
var declaredNameManifests = map[string]string{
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

// declaredNameSuffixes lists file SUFFIXES (case-insensitive) that map to a
// manifest type. Used for *.gemspec / *.csproj / *.cabal patterns where
// the basename varies.
var declaredNameSuffixes = []struct {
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

// DeclaredNameManifestType returns the manifest type for a given file
// basename, or "" if the file is not a recognized manifest. Case-
// insensitive on the basename.
func DeclaredNameManifestType(name string) string {
	lower := strings.ToLower(name)
	if typ, ok := declaredNameManifests[lower]; ok {
		return typ
	}
	for _, s := range declaredNameSuffixes {
		if strings.HasSuffix(lower, s.suffix) {
			return s.typ
		}
	}
	return ""
}

// DeclaredNameManifestTypes lists every manifest type the table gives, each
// once, in byte order: the fixed vocabulary of the type column, for a caller
// that holds a type it was sent to the ones this program has.
func DeclaredNameManifestTypes() []string {
	seen := map[string]bool{}
	var out []string
	add := func(typ string) {
		if !seen[typ] {
			seen[typ] = true
			out = append(out, typ)
		}
	}
	for _, typ := range declaredNameManifests {
		add(typ)
	}
	for _, s := range declaredNameSuffixes {
		add(s.typ)
	}
	sort.Strings(out)
	return out
}

// DeclaredName returns the declared package name from the given
// manifest content, or "" if the parser cannot reliably extract one.
//
// Conservative contract: parsers prefer false negatives (return "")
// over false positives (return wrong name). The manifest_type column
// already records the *intent* via filename; the parsed name is a
// best-effort enrichment for the headline analysis query.
//
// filename is matched case-insensitively against well-known manifest
// basenames AND a small set of suffix patterns (*.gemspec, etc.).
func DeclaredName(filename, content string) string {
	name, _ := DeclaredNameWhy(filename, content)
	return name
}

// manifestBaseName is the name a manifest is recognised by: the file's own
// name without its directories, in lower case.
func manifestBaseName(filename string) string {
	lower := strings.ToLower(filename)
	if idx := strings.LastIndex(lower, "/"); idx >= 0 {
		lower = lower[idx+1:]
	}
	return lower
}

// pomManifestName is the base name of a Maven pom among the manifests.
const pomManifestName = "pom.xml"

// PomKind is the roster's name of the kind that reads a Maven pom
// (Declarations.Kind, and DeclaredKind's answer, for a file the Maven reader
// reads): for a caller that reads only the poms of a clone through a walk.
// A test holds it to the roster.
const PomKind = pomManifestName

// IsPomManifest reports whether a manifest path is a pom.xml: the one
// manifest whose reader says why it gives no name.
func IsPomManifest(filename string) bool {
	return manifestBaseName(filename) == pomManifestName
}

// DeclaredNameWhy is DeclaredName, with the reason a pom.xml has
// no name. pomWhy is PomNamed for a pom that has one and for every
// other manifest: only the pom reader says why.
func DeclaredNameWhy(filename, content string) (name string, pomWhy PomNoName) {
	if content == "" {
		return "", PomNamed
	}
	lower := manifestBaseName(filename)
	if lower == pomManifestName {
		return parsePomXMLName(content)
	}
	return parseOtherManifestName(lower, content), PomNamed
}

// HasDeclaredNameReader reports whether a file of this name has a reader of
// its declared name at all. Several recognised types have none (Gradle,
// Gemfile, mix.exs, Package.swift, pubspec.yaml, conan, the .NET project
// files, cabal, podspec): such a file is listed with its type, and its
// declared name is empty whatever it holds. It is the readers' own dispatch
// that answers (otherNameReader), so a reader added for a type is seen here
// without a second list.
func HasDeclaredNameReader(filename string) bool {
	lower := manifestBaseName(filename)
	return lower == pomManifestName || otherNameReader(lower) != nil
}

// parseOtherManifestName is the declared name of a manifest that is no
// pom.xml, by its base name in lower case.
func parseOtherManifestName(lower, content string) string {
	if read := otherNameReader(lower); read != nil {
		return read(content)
	}
	return ""
}

// otherNameReader is the reader of the declared name of a manifest that is
// no pom.xml, by its base name in lower case; nil for a name no reader
// takes.
func otherNameReader(lower string) func(content string) string {
	switch lower {
	case "package.json":
		return parseJSONName
	case "composer.json":
		return parseJSONName
	case "cargo.toml":
		return func(content string) string { return parseTOMLName(content, "package") }
	case "pyproject.toml":
		return func(content string) string {
			// PEP 621 [project] takes precedence; Poetry uses [tool.poetry].
			if name := parseTOMLName(content, "project"); name != "" {
				return name
			}
			return parseTOMLNamePath(content, []string{"tool", "poetry"})
		}
	case "setup.py":
		return parseSetupPyName
	case "setup.cfg":
		return parseSetupCfgName
	case "go.mod":
		return parseGoModName
	case "project.toml", "juliaproject.toml":
		// Julia: top-level `name = "..."` outside any [section].
		return parseJuliaProjectName
	case "description":
		// R/CRAN: `Package: <name>` as the first or near-first
		// header in a Debian-control-style file.
		return parseRDescriptionName
	case "meta.yaml", "recipe.yaml":
		// conda: `package:\n  name: <value>` near the top of the
		// recipe. YAML proper, but we hand-roll a minimal scanner
		// to avoid pulling a YAML dependency.
		return parseCondaRecipeName
	}

	// Suffix-based matching for *.gemspec / *.csproj / *.podspec etc.
	switch {
	case strings.HasSuffix(lower, ".gemspec"):
		return func(content string) string { return parseGemspecName(content, lower) }
	}
	return nil
}

// ---- JSON-based parsers (package.json, composer.json) -----------------

// parseJSONName decodes content as JSON and returns the top-level
// "name" string field. Returns "" on parse failure or missing field.
func parseJSONName(content string) string {
	var obj struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal([]byte(content), &obj); err != nil {
		return ""
	}
	return obj.Name
}

// ---- TOML-based parsers (Cargo.toml, pyproject.toml) ------------------

// parseTOMLName extracts `name = "..."` from the FIRST occurrence of
// `[<section>]` in a TOML document. Hand-rolled because we don't want
// to pull a TOML dependency just for this — manifests are simple
// enough that a line scan suffices.
func parseTOMLName(content, section string) string {
	return parseTOMLNamePath(content, []string{section})
}

// parseTOMLNamePath supports dotted-section addressing like
// [tool.poetry]. Returns the first `name = "..."` line found inside
// the matching section, or "" if the section isn't present.
func parseTOMLNamePath(content string, path []string) string {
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
		if name := extractKVString(trimmed, "name"); name != "" {
			return name
		}
	}
	return ""
}

// kvStringPattern is one `<key> = "<value>"` line, the value in either kind
// of quote.
var kvStringPattern = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_-]*)\s*=\s*["']([^"']+)["']`)

// extractKVString matches `<key> = "<value>"` or `<key> = '<value>'`
// (with arbitrary whitespace). Returns "" on no match.
func extractKVString(line, key string) string {
	m := kvStringPattern.FindStringSubmatch(line)
	if len(m) != 3 {
		return ""
	}
	if m[1] != key {
		return ""
	}
	return m[2]
}

// ---- setup.py (Python) -----------------------------------------------

// setupPyNamePattern matches setup(name="...") or setup(name='...')
// with any amount of whitespace and newlines in between. Best-effort —
// setup.py is arbitrary Python and a real parse would require
// executing it. We're OK with this only catching the common idiom.
var setupPyNamePattern = regexp.MustCompile(`(?s)setup\s*\([^)]*?\bname\s*=\s*["']([^"']+)["']`)

func parseSetupPyName(content string) string {
	m := setupPyNamePattern.FindStringSubmatch(content)
	if len(m) != 2 {
		return ""
	}
	return m[1]
}

// ---- setup.cfg (INI-ish) ---------------------------------------------

func parseSetupCfgName(content string) string {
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

// parsePomXMLName is the project's own "groupId:artifactId", as Maven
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
// written twice; a file that is not one well-formed <project>. The
// distribution scanner keeps the manifest row with an empty name and counts
// the reasons.
//
// Until 0.30.4 this took the first <groupId> and the first <artifactId>
// anywhere in the file outside a <parent> block. A module that writes no
// group got the group of its first dependency or plugin beside its own
// artifactId: a package that does not exist, or somebody else's.
func parsePomXMLName(content string) (name string, why PomNoName) {
	group, artifact, why := PomOwnName(content)
	if why != PomNamed {
		return "", why
	}
	return group + ":" + artifact, PomNamed
}

// ---- go.mod (Go modules) ---------------------------------------------

func parseGoModName(content string) string {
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

// parseJuliaProjectName extracts the top-level `name = "..."` line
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
func parseJuliaProjectName(content string) string {
	for _, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		// Stop at the first section header; `name` past that is
		// scoped to a different table (e.g. [deps].name would be a
		// dependency name, not the package name).
		if strings.HasPrefix(trimmed, "[") && strings.HasSuffix(trimmed, "]") {
			return ""
		}
		if name := extractKVString(trimmed, "name"); name != "" {
			return name
		}
	}
	return ""
}

// ---- DESCRIPTION (R / CRAN / Bioconductor) ---------------------------

// parseRDescriptionName extracts the `Package: <name>` header from
// an R DESCRIPTION file. DESCRIPTION uses RFC 822 / Debian-control
// style: case-sensitive header keys, colon-separated, optional
// folded continuations on indented lines. We only need `Package:`
// which by convention appears as the first field.
//
// Conservative scan: the header is matched at line start (after
// trimming leading whitespace) with the exact key `Package:` (R
// is case-sensitive on this field). Values are trimmed; continuation
// lines (rare for the Package field) are not followed.
func parseRDescriptionName(content string) string {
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

// parseCondaRecipeName extracts `package:\n  name: <value>` from a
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
func parseCondaRecipeName(content string) string {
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

// gemspecNamePattern matches `s.name = "..."` or `spec.name = '...'`
// inside a Gem::Specification.new block. Best-effort.
var gemspecNamePattern = regexp.MustCompile(`\b(?:s|spec|gem)\.name\s*=\s*["']([^"']+)["']`)

func parseGemspecName(content, filename string) string {
	m := gemspecNamePattern.FindStringSubmatch(content)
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
