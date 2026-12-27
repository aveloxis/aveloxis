// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package collector — lockfile_parser_formats.go: the non-JavaScript
// lockfile parsers behind the v0.27.11 roster in lockfile_parser.go.
// All pure (bytes in, entries out), all best-effort.
package collector

import (
	"cmp"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"strings"

	"github.com/aveloxis/aveloxis/internal/manifest"
)

// ============================================================
// Python + Rust — [[package]] TOML blocks
// ============================================================

// parsePoetryStyleTOML handles the machine-generated TOML lockfiles
// that share the [[package]] block shape: poetry.lock, uv.lock,
// pdm.lock, and Cargo.lock. Only `name = "..."` and `version = "..."`
// keys at block top level matter; direct deps are not distinguished
// by any of these formats.
//
// A hand-rolled line scanner (house style — the manifest parsers in
// analysis.go do the same) is reliable here because lockfiles are
// machine-generated with completely regular layout.
func parsePoetryStyleTOML(data []byte) (parsedLockfileData, error) {
	var out parsedLockfileData
	inPackage := false
	inDepsTable := false // poetry: [package.dependencies] sub-table
	inDepsArray := false // Cargo: dependencies = [ "name", ... ]
	name, version, category := "", "", ""
	flush := func() {
		if name != "" && version != "" {
			scope := ""
			if category == "dev" {
				scope = lockfileScopeDev
			}
			out.Entries = append(out.Entries, LockfileEntry{Name: name, Version: version, Scope: scope})
		}
		name, version, category = "", "", ""
	}
	addEdge := func(child, constraint string) {
		if name != "" && child != "" {
			out.Edges = append(out.Edges, LockfileEdge{ParentName: name, ParentVersion: version, ChildName: child, Constraint: constraint})
		}
	}
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case trimmed == "[[package]]":
			flush()
			inPackage = true
			inDepsTable, inDepsArray = false, false
			continue
		case trimmed == "[package.dependencies]":
			// v0.27.133 C2: poetry's per-package dependency sub-table —
			// previously this branch fell into the generic "[" case,
			// terminating the block and discarding the edges. The parent
			// name/version are already parsed (they precede sub-tables
			// in poetry's output ordering).
			inDepsTable = true
			continue
		case strings.HasPrefix(trimmed, "["):
			// Any other section ([metadata], [package.metadata], …) ends
			// the scan for this package.
			flush()
			inPackage = false
			inDepsTable, inDepsArray = false, false
			continue
		}
		if !inPackage {
			continue
		}
		if inDepsTable {
			// `child = "constraint"` or `child = {version = "...", ...}`.
			if k, v, ok := strings.Cut(trimmed, "="); ok {
				child := strings.Trim(strings.TrimSpace(k), `"`)
				constraint := strings.Trim(strings.TrimSpace(v), `" `)
				if strings.HasPrefix(constraint, "{") {
					if inner, iok := tomlStringValue(strings.Trim(constraint, "{}"), "version"); iok {
						constraint = inner
					} else {
						constraint = ""
					}
				}
				addEdge(child, constraint)
			}
			continue
		}
		if inDepsArray {
			// Cargo: quoted array elements "name" or "name version".
			if trimmed == "]" {
				inDepsArray = false
				continue
			}
			el := strings.Trim(strings.TrimSuffix(trimmed, ","), `" `)
			if el != "" {
				child, constraint, _ := strings.Cut(el, " ")
				addEdge(child, constraint)
			}
			continue
		}
		if trimmed == "dependencies = [" {
			// v0.27.133 C2: Cargo.lock's per-package dependency array —
			// previously ignored (array elements fell through
			// tomlStringValue).
			inDepsArray = true
			continue
		}
		if v, ok := tomlStringValue(trimmed, "name"); ok {
			name = v
		}
		if v, ok := tomlStringValue(trimmed, "version"); ok {
			version = v
		}
		if v, ok := tomlStringValue(trimmed, "category"); ok {
			category = v
		}
	}
	flush()
	return out, nil
}

// tomlStringValue extracts `key = "value"` from a single TOML line.
func tomlStringValue(line, key string) (string, bool) {
	if !strings.HasPrefix(line, key) {
		return "", false
	}
	rest := strings.TrimSpace(strings.TrimPrefix(line, key))
	if !strings.HasPrefix(rest, "=") {
		return "", false
	}
	rest = strings.TrimSpace(strings.TrimPrefix(rest, "="))
	if len(rest) < 2 || rest[0] != '"' {
		return "", false
	}
	if end := strings.IndexByte(rest[1:], '"'); end >= 0 {
		return rest[1 : 1+end], true
	}
	return "", false
}

// parsePipfileLock handles Pipfile.lock: JSON with "default" and
// "develop" sections mapping package → {"version": "==1.2.3"}. The
// sections hold the FULL resolved closure, so direct deps are not
// distinguished.
func parsePipfileLock(data []byte) (parsedLockfileData, error) {
	var doc struct {
		Default map[string]struct {
			Version string `json:"version"`
		} `json:"default"`
		Develop map[string]struct {
			Version string `json:"version"`
		} `json:"develop"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return parsedLockfileData{}, err
	}
	var entries []LockfileEntry
	add := func(section map[string]struct {
		Version string `json:"version"`
	}) {
		for name, pkg := range section {
			version := strings.TrimPrefix(strings.TrimSpace(pkg.Version), "==")
			if version != "" {
				entries = append(entries, LockfileEntry{Name: name, Version: version})
			}
		}
	}
	add(doc.Default)
	add(doc.Develop)
	return parsedLockfileData{Entries: entries}, nil
}

// ============================================================
// Ruby
// ============================================================

// gemfileLockSpecRe matches a resolved gem line in the GEM/specs
// section: exactly 4-space indentation, "name (version)". 6-space
// lines are the gem's own constraint list, not resolutions.
var gemfileLockSpecRe = regexp.MustCompile(`^    ([A-Za-z0-9_.-]+) \(([^)]+)\)\s*$`)

// gemfileLockDepRe matches a DEPENDENCIES entry: 2-space indentation,
// name with optional "!" pin marker and optional constraint parens.
var gemfileLockDepRe = regexp.MustCompile(`^  ([A-Za-z0-9_.-]+)!?( \(.*\))?\s*$`)

// gemfileLockChildRe matches a gem's own constraint line under a spec:
// exactly 6-space indentation, "name (constraint)" or bare "name"
// (v0.27.133 C2 — these lines are the specs section's edges).
var gemfileLockChildRe = regexp.MustCompile(`^      ([A-Za-z0-9_.-]+)( \([^)]*\))?\s*$`)

// parseGemfileLock handles Bundler's Gemfile.lock. Resolved packages
// come from the GEM/specs section (4-space indent); the DEPENDENCIES
// section lists the direct gems, so direct IS distinguished.
func parseGemfileLock(data []byte) (parsedLockfileData, error) {
	var out parsedLockfileData
	direct := map[string]bool{}
	section := ""
	parentName, parentVersion := "", ""
	for _, raw := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(raw)
		if trimmed != "" && !strings.HasPrefix(raw, " ") {
			section = trimmed // GEM / GIT / PATH / PLATFORMS / DEPENDENCIES / BUNDLED WITH
			parentName, parentVersion = "", ""
			continue
		}
		switch section {
		case "GEM", "GIT", "PATH":
			if m := gemfileLockSpecRe.FindStringSubmatch(raw); m != nil {
				out.Entries = append(out.Entries, LockfileEntry{Name: m[1], Version: m[2]})
				parentName, parentVersion = m[1], m[2]
				continue
			}
			// v0.27.133 C2: 6-space lines under a 4-space spec are the
			// gem's OWN dependency constraints — edges, previously
			// deliberately unmatched.
			if parentName != "" {
				if m := gemfileLockChildRe.FindStringSubmatch(raw); m != nil {
					out.Edges = append(out.Edges, LockfileEdge{ParentName: parentName, ParentVersion: parentVersion, ChildName: m[1], Constraint: strings.Trim(m[2], "() ")})
				}
			}
		case "DEPENDENCIES":
			if m := gemfileLockDepRe.FindStringSubmatch(raw); m != nil {
				direct[m[1]] = true
			}
		}
	}
	for i := range out.Entries {
		out.Entries[i].Direct = direct[out.Entries[i].Name]
	}
	out.DirectKnown = true
	return out, nil
}

// ============================================================
// PHP
// ============================================================

// parseComposerLock handles composer.lock: JSON arrays "packages" and
// "packages-dev" of {name, version}. The arrays hold the full resolved
// closure — direct deps are not distinguished. Leading "v" on versions
// (v7.8.1) is stripped to match manifest/purl conventions.
func parseComposerLock(data []byte) (parsedLockfileData, error) {
	type composerPkg struct {
		Name       string            `json:"name"`
		Version    string            `json:"version"`
		Require    map[string]string `json:"require"`
		RequireDev map[string]string `json:"require-dev"`
	}
	var doc struct {
		Packages    []composerPkg `json:"packages"`
		PackagesDev []composerPkg `json:"packages-dev"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return parsedLockfileData{}, err
	}
	var out parsedLockfileData
	for _, list := range [][]composerPkg{doc.Packages, doc.PackagesDev} {
		for _, p := range list {
			version := p.Version
			if len(version) > 1 && version[0] == 'v' && version[1] >= '0' && version[1] <= '9' {
				version = version[1:]
			}
			if p.Name == "" || version == "" {
				continue
			}
			out.Entries = append(out.Entries, LockfileEntry{Name: p.Name, Version: version})
			// v0.27.133 C2: each package's require map — platform
			// pseudo-packages (php, ext-*, lib-*) carry no "/" and are
			// not composer packages; skip them.
			for _, req := range []map[string]string{p.Require, p.RequireDev} {
				for child, constraint := range req {
					if !strings.Contains(child, "/") {
						continue
					}
					out.Edges = append(out.Edges, LockfileEdge{ParentName: p.Name, ParentVersion: version, ChildName: child, Constraint: constraint})
				}
			}
		}
	}
	return out, nil
}

// ============================================================
// Elixir
// ============================================================

// mixLockHexRe matches a :hex entry:
//
//	"phoenix": {:hex, :phoenix, "1.7.10", ...
//
// :git and :path entries carry no registry version and are skipped.
var mixLockHexRe = regexp.MustCompile(`"([^"]+)":\s*\{:hex,\s*:[A-Za-z0-9_]+,\s*"([^"]+)"`)

// mixLockDepTupleRe matches a dependency tuple INSIDE an entry's deps
// list: `{:castore, "~> 1.0", [...]}`. The entry's own `{:hex, :name`
// head cannot match — after `{:hex,` comes an atom, not a quoted
// requirement (v0.27.133 C2).
var mixLockDepTupleRe = regexp.MustCompile(`\{:([a-z0-9_]+),\s*"([^"]*)"`)

func parseMixLock(data []byte) (parsedLockfileData, error) {
	var out parsedLockfileData
	for _, line := range strings.Split(string(data), "\n") {
		m := mixLockHexRe.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		out.Entries = append(out.Entries, LockfileEntry{Name: m[1], Version: m[2]})
		for _, dm := range mixLockDepTupleRe.FindAllStringSubmatch(line, -1) {
			out.Edges = append(out.Edges, LockfileEdge{ParentName: m[1], ParentVersion: m[2], ChildName: dm[1], Constraint: dm[2]})
		}
	}
	return out, nil
}

// ============================================================
// Dart
// ============================================================

// parsePubspecLock handles pubspec.lock: YAML "packages" map whose
// entries carry dependency: "direct main" / "direct dev" /
// "direct overridden" / "transitive" — direct IS distinguished.
func parsePubspecLock(data []byte) (parsedLockfileData, error) {
	// Through the node walk of lockfile_yaml.go: yaml.Unmarshal into a map
	// is quadratic in the packages.
	root, err := yamlLockRoot(data)
	if err != nil {
		return parsedLockfileData{}, err
	}
	packages, err := yamlPairs(yamlField(root, "packages"))
	if err != nil {
		return parsedLockfileData{}, err
	}
	var entries []LockfileEntry
	for _, pkg := range packages {
		fields, err := yamlPairs(pkg.val)
		if err != nil {
			return parsedLockfileData{}, err
		}
		version, verr := yamlString(yamlField(fields, "version"))
		dependency, derr := yamlString(yamlField(fields, "dependency"))
		if err := errors.Join(verr, derr); err != nil {
			return parsedLockfileData{}, err
		}
		if version == "" {
			continue
		}
		entries = append(entries, LockfileEntry{
			Name:    pkg.key,
			Version: version,
			Direct:  strings.HasPrefix(dependency, "direct"),
		})
	}
	return parsedLockfileData{Entries: entries, DirectKnown: true}, nil
}

// ============================================================
// Swift
// ============================================================

// parsePackageResolved handles SwiftPM's Package.resolved: v1 nests
// pins under "object" and names them "package" with a "repositoryURL";
// v2/v3 have top-level "pins" named by "identity" (the lowercased repo
// name) with a "location". Since v0.29.59 (worklist 46) an entry is
// named by the repository name as the URL spells it and carries the
// host/owner as its purl Namespace — OSV matches Swift purls
// case-sensitively, so the purl carries the manifest's spelling and a
// manifest that spells the URL non-canonically ("Apple/Swift-NIO", which
// GitHub serves) mints a purl OSV does not match — and the identity is
// the fallback for a pin with no host; the case-insensitive pkgid.MatchKey still matches the
// Package.swift manifest parser's repo-name extraction either way.
// Direct deps are not distinguished.
func parsePackageResolved(data []byte) (parsedLockfileData, error) {
	type pin struct {
		Identity      string `json:"identity"`      // v2/v3
		Package       string `json:"package"`       // v1
		Location      string `json:"location"`      // v2/v3: the package repository URL
		RepositoryURL string `json:"repositoryURL"` // v1
		State         struct {
			Version string `json:"version"`
		} `json:"state"`
	}
	var doc struct {
		Pins   []pin `json:"pins"` // v2/v3
		Object struct {
			Pins []pin `json:"pins"` // v1
		} `json:"object"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return parsedLockfileData{}, err
	}
	pins := doc.Pins
	if len(pins) == 0 {
		pins = doc.Object.Pins
	}
	var entries []LockfileEntry
	for _, p := range pins {
		name := p.Identity
		if name == "" {
			name = p.Package
		}
		// v0.29.59 (worklist 46): the pin's repository URL carries the purl
		// namespace (host/owner) and the case-preserved repository name —
		// the identity is that name lowercased, so the graph key
		// (pkgid.Key lowercases) still matches the Package.swift
		// direct dependency, and the purl now matches the direct writer's
		// pkg:swift/github.com/Owner/Repo shape. A pin with no host (a
		// local path) keeps its identity and stays namespace-less.
		namespace := ""
		loc := p.Location
		if loc == "" {
			loc = p.RepositoryURL // Package.resolved v1
		}
		if ns, repo := swiftRepoNamespace(loc); ns != "" {
			namespace, name = ns, repo
		}
		if name != "" && p.State.Version != "" {
			entries = append(entries, LockfileEntry{Name: name, Version: p.State.Version, Namespace: namespace})
		}
	}
	return parsedLockfileData{Entries: entries}, nil
}

// ============================================================
// .NET
// ============================================================

// parseDotnetPackagesLock handles NuGet's packages.lock.json:
// "dependencies" → target framework → package → {type, resolved,
// dependencies}. NuGet lists what it resolved once for each target framework
// of the project, and once more for each runtime of a framework
// ("net6.0/win-x64"). The lists are folded into one set of entries and one
// set of edges. The frameworks come out of a map, in another order on every
// reading, so each thing folded follows a rule that does not depend on which
// framework is read first:
//
//   - An entry is a package at a resolved version. Two frameworks that
//     resolve one package to two versions installed two packages, and both
//     are entries.
//   - type: "Direct" says the project itself asks for the package under that
//     framework. An entry is direct when any framework says so of that
//     version.
//   - An edge is a parent at its version and a child. A package declares its
//     dependencies per framework, so two frameworks may give one edge two
//     ranges; the edge is stored once, and the range kept is the one that
//     sorts first, which is the rule the snapshot's rows follow for an edge
//     declared twice (rowsOfLockfile). An edge only some frameworks declare
//     is an edge.
//   - A package with no resolved version is a project of the repository
//     ("type": "Project"): no entry, and no edges from it.
//
// Entries come out by name and then version, edges by parent, its version
// and then child: two readings of one lockfile are the same.
func parseDotnetPackagesLock(data []byte) (parsedLockfileData, error) {
	var doc struct {
		Dependencies map[string]map[string]struct {
			Type         string            `json:"type"`
			Resolved     string            `json:"resolved"`
			Dependencies map[string]string `json:"dependencies"`
		} `json:"dependencies"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return parsedLockfileData{}, err
	}
	type key struct{ name, version string }
	// What is kept of an installed package while the frameworks are read:
	// a number of its own, which stands for it in an edge's key, and
	// whether some framework asks for it itself. (The number is the count
	// of packages met before it. Four bytes hold it: the file is read whole
	// into memory, and a package takes more than one byte of it.)
	type seenPackage struct {
		id     int32
		direct bool
	}
	type edgeKey struct {
		parent int32 // the parent's seenPackage.id
		child  string
	}
	seen := map[key]seenPackage{}
	edgeAt := map[edgeKey]int{} // an edge -> where it is in out.Edges
	var out parsedLockfileData
	for _, framework := range doc.Dependencies {
		for name, pkg := range framework {
			if pkg.Resolved == "" {
				continue
			}
			k := key{name, pkg.Resolved}
			parent, again := seen[k]
			if !again {
				parent.id = int32(len(seen))
			}
			parent.direct = parent.direct || strings.EqualFold(pkg.Type, "Direct")
			seen[k] = parent
			// v0.27.133 C2: per-package dependency maps, one edge for the
			// frameworks that declare it.
			for child, constraint := range pkg.Dependencies {
				ek := edgeKey{parent.id, child}
				if at, again := edgeAt[ek]; again {
					// Declared again, by another framework: the range
					// that sorts first is kept, whichever was read first.
					out.Edges[at].Constraint = min(out.Edges[at].Constraint, constraint)
					continue
				}
				edgeAt[ek] = len(out.Edges)
				out.Edges = append(out.Edges, LockfileEdge{ParentName: name, ParentVersion: pkg.Resolved, ChildName: child, Constraint: constraint})
			}
		}
	}
	for k, pkg := range seen {
		out.Entries = append(out.Entries, LockfileEntry{Name: k.name, Version: k.version, Direct: pkg.direct})
	}
	slices.SortFunc(out.Entries, func(a, b LockfileEntry) int {
		return cmp.Or(strings.Compare(a.Name, b.Name), strings.Compare(a.Version, b.Version))
	})
	slices.SortFunc(out.Edges, func(a, b LockfileEdge) int {
		return cmp.Or(strings.Compare(a.ParentName, b.ParentName), strings.Compare(a.ParentVersion, b.ParentVersion), strings.Compare(a.ChildName, b.ChildName))
	})
	out.DirectKnown = true
	return out, nil
}

// ============================================================
// Gradle
// ============================================================

// parseGradleLockfile handles gradle.lockfile: one
// "group:artifact:version=configurations" line per resolved module, read by
// the ONE reading of the format, manifest.ParseGradleLockfile (Gradle's
// LockFileReaderWriter rules; the Gradle reader's lock stage uses it too,
// 0.29.294). Names are "group:artifact", the shape the pom.xml and
// build.gradle readers produce. The "empty=..." line and # comments are no
// packages; a line Gradle refuses is not an entry (the inventory keeps the
// lines Gradle reads). A module with an empty part names no package and is
// not an entry. Direct deps are not distinguished.
func parseGradleLockfile(data []byte) (parsedLockfileData, error) {
	var entries []LockfileEntry
	for _, e := range manifest.ParseGradleLockfile(data).Entries {
		if e.Group == "" || e.Name == "" || e.Version == "" {
			continue
		}
		entries = append(entries, LockfileEntry{Name: e.Group + ":" + e.Name, Version: e.Version})
	}
	return parsedLockfileData{Entries: entries}, nil
}

// ============================================================
// Haskell
// ============================================================

// stackHackageNameVersionRe splits "aeson-2.1.2.1" at the last dash
// before an all-numeric version tail.
var stackHackageNameVersionRe = regexp.MustCompile(`^(.+)-([0-9][0-9.]*)$`)

// parseStackYamlLock handles stack.yaml.lock: YAML "packages" list
// whose completed.hackage values are "name-version@sha256:...". Direct
// deps are not distinguished (the lock covers extra-deps, all of which
// are declared, but the snapshot resolution model doesn't map onto a
// direct/transitive split).
func parseStackYamlLock(data []byte) (parsedLockfileData, error) {
	// Through the node walk of lockfile_yaml.go: yaml.Unmarshal compares
	// every key of a mapping with every other, into a struct as into a map.
	root, err := yamlLockRoot(data)
	if err != nil {
		return parsedLockfileData{}, err
	}
	packages, err := yamlItems(yamlField(root, "packages"))
	if err != nil {
		return parsedLockfileData{}, err
	}
	var entries []LockfileEntry
	for _, p := range packages {
		item, err := yamlPairs(p)
		if err != nil {
			return parsedLockfileData{}, err
		}
		completed, err := yamlPairs(yamlField(item, "completed"))
		if err != nil {
			return parsedLockfileData{}, err
		}
		spec, err := yamlString(yamlField(completed, "hackage"))
		if err != nil {
			return parsedLockfileData{}, err
		}
		if at := strings.IndexByte(spec, '@'); at >= 0 {
			spec = spec[:at]
		}
		if m := stackHackageNameVersionRe.FindStringSubmatch(spec); m != nil {
			entries = append(entries, LockfileEntry{Name: m[1], Version: m[2]})
		}
	}
	return parsedLockfileData{Entries: entries}, nil
}

// swiftRepoNamespace is manifest.ParseSwiftPackageURL's (namespace, repo) view for
// the Package.resolved reader: "", "" for anything that is not a package
// repository URL, so the caller keeps the pin's identity with no namespace.
func swiftRepoNamespace(rawURL string) (namespace, repo string) {
	ref, ok := manifest.ParseSwiftPackageURL(rawURL)
	if !ok {
		return "", ""
	}
	return ref.Namespace, ref.Repo
}
