// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package collector — lockfile_parser.go: pure parsers for committed
// dependency lockfiles (v0.27.11). When a repo commits a lockfile, the
// resolved version of each direct dependency is KNOWN, so the
// vulnerability scan can use that version instead of the manifest
// range's floor.
//
// Every parser is best-effort: a malformed lockfile returns an error
// the analysis walk logs at WARN and skips — it never fails the
// analysis phase. Parsers are pure (bytes in, entries out) so each
// format is fixture-testable in isolation.
//
// Deliberately NOT in the roster:
//   - requirements.txt — NEVER a lockfile, even fully hash-pinned
//     (operator ruling 2026-07-15: "it usually includes all the same
//     ambiguities and is often their source"). Its == pins classify
//     'exact' per finding, but it never contributes lockfile
//     certainty. TestRequirementsTxtIsNeverALockfile pins this.
//   - go.sum / go.mod — Go needs no lockfile: go.mod versions are
//     exact under MVS, so Go deps classify 'locked' by construction.
package collector

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/aveloxis/aveloxis/internal/manifest"
	"github.com/aveloxis/aveloxis/internal/pkgid"
	"gopkg.in/yaml.v3"
)

// LockfileEntry is one resolved package from a lockfile. Direct is
// meaningful only when the owning LockfileResult has DirectKnown=true
// (not every format distinguishes direct from transitive).
type LockfileEntry struct {
	Name    string
	Version string
	Direct  bool
	// Namespace is the purl namespace the entry's ecosystem requires and
	// the lockfile can supply — for SwiftPM the package repository's host
	// and owner ("github.com/Alamofire"), read from the pin's location
	// (v0.29.59, worklist 46). Empty where the format has none; such an
	// entry of a namespace-required type never becomes a purl.
	Namespace string
	// Ecosystem (0.29.205) overrides the lockfile's ecosystem for this one
	// entry. Empty for every format but renv.lock, the one lockfile that
	// holds packages of two ecosystems: a Bioconductor package is recorded
	// as "bioconductor", never as the CRAN package of its name (SR-6).
	Ecosystem string
	// Scope (v0.27.21 C1) — 'dev' when the format flags the entry as
	// development-only (package-lock v2/3 `dev`, poetry `category`),
	// '' otherwise (unknown/runtime). Refined per-format extraction is
	// C2 scope (summary/13 R5).
	Scope string
}

// LockfileEdge is one parent→child dependency edge from a lockfile
// (v0.27.133 C2 — parent-chain attribution). ParentVersion may be ""
// for formats that key parents by name only; Constraint is the raw
// declared range (informational — child RESOLUTION is derived at read
// time by joining the package set, which keeps edge extraction
// format-uniform and honest).
type LockfileEdge struct {
	ParentName    string
	ParentVersion string
	ChildName     string
	Constraint    string
}

// LockfileResult is a parsed lockfile.
type LockfileResult struct {
	Kind        string // roster filename, e.g. "package-lock.json"
	Ecosystem   string // package-manager string matching repo_deps_libyear: npm/pypi/cargo/…
	Entries     []LockfileEntry
	Edges       []LockfileEdge // parent→child edges; empty for edge-less formats (documented per format)
	DirectKnown bool           // whether Direct flags are meaningful for this format
	// v0.29.175: entries whose "version" was not a version. Aliased were
	// recorded under their real package; NotRegistry (a git or URL source)
	// and NotAVersion (a requirement string) were left out. Aliased and
	// NotRegistry also count what a parser itself recorded under another
	// name, or left out as not from a registry (parsedLockfileData).
	Aliased     int
	NotRegistry int
	NotAVersion int
}

// parsedLockfileData is a parser's raw output before roster metadata is
// attached (v0.27.133 — the signature carries Edges now).
type parsedLockfileData struct {
	Entries     []LockfileEntry
	Edges       []LockfileEdge
	DirectKnown bool
	// NotRegistry counts the entries a parser left out because the file
	// itself says they are not from a registry (renv.lock's Source; a
	// package-lock.json's directories, npmInstalledName), or because an
	// alias in the file does not say which package they are (a block of a
	// yarn.lock: yarnV1BlockPackage, parseYarnBerry).
	NotRegistry int
	// Aliased counts the entries a parser recorded under the package's own
	// name where the file installs it under another (a package-lock.json's
	// "name", lockfile versions 2 and 3; a block of a yarn.lock that one of
	// its selectors asks for as an alias).
	Aliased int
}

type lockfileSpec struct {
	ecosystem string
	// binaryOnly formats (bun.lockb) are DETECTED for the inventory
	// (kind marker, zero entries) but never parsed.
	binaryOnly bool
	parse      func(data []byte) (parsedLockfileData, error)
}

// lockfileKinds is the roster: base filename → parser. The analysis
// walk consults it to decide what counts as a lockfile.
var lockfileKinds = map[string]lockfileSpec{
	// JavaScript / npm-registry ecosystems.
	"package-lock.json": {ecosystem: "npm", parse: parsePackageLockJSON},
	"yarn.lock":         {ecosystem: "npm", parse: parseYarnLock},
	"pnpm-lock.yaml":    {ecosystem: "npm", parse: parsePnpmLock},
	"bun.lock":          {ecosystem: "npm", parse: parseBunLock},
	"bun.lockb":         {ecosystem: "npm", binaryOnly: true},
	// Python.
	"poetry.lock":  {ecosystem: "pypi", parse: parsePoetryStyleTOML},
	"Pipfile.lock": {ecosystem: "pypi", parse: parsePipfileLock},
	"uv.lock":      {ecosystem: "pypi", parse: parsePoetryStyleTOML},
	"pdm.lock":     {ecosystem: "pypi", parse: parsePoetryStyleTOML},
	// Others.
	"Cargo.lock":         {ecosystem: "cargo", parse: parsePoetryStyleTOML},
	"Gemfile.lock":       {ecosystem: "rubygems", parse: parseGemfileLock},
	"composer.lock":      {ecosystem: "packagist", parse: parseComposerLock},
	"mix.lock":           {ecosystem: "hex", parse: parseMixLock},
	"pubspec.lock":       {ecosystem: "pub", parse: parsePubspecLock},
	"Package.resolved":   {ecosystem: "swiftpm", parse: parsePackageResolved},
	"packages.lock.json": {ecosystem: "nuget", parse: parseDotnetPackagesLock},
	"gradle.lockfile":    {ecosystem: "maven", parse: parseGradleLockfile},
	"stack.yaml.lock":    {ecosystem: "hackage", parse: parseStackYamlLock},
	renvLockKind:         {ecosystem: "cran", parse: parseRenvLock},
}

// renvLockKind is the one lockfile whose entries may be of another ecosystem
// than the lockfile's (LockfileEntry.Ecosystem). lockfileScopeDev is the one
// scope a parser gives an entry.
const (
	renvLockKind     = "renv.lock"
	lockfileScopeDev = "dev"
)

// ParseLockfile dispatches on the roster filename. Unknown kinds are
// an error (the walk should never call it with one — this is the
// backstop). Binary-only kinds return an inventory-marker result with
// zero entries.
func ParseLockfile(kind string, data []byte) (*LockfileResult, error) {
	spec, ok := lockfileKinds[kind]
	if !ok {
		return nil, fmt.Errorf("%q is not a recognized lockfile kind", kind)
	}
	res := &LockfileResult{Kind: kind, Ecosystem: spec.ecosystem}
	if spec.binaryOnly {
		return res, nil
	}
	parsed, err := spec.parse(data)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", kind, err)
	}
	res.Entries = parsed.Entries
	res.Edges = parsed.Edges
	res.DirectKnown = parsed.DirectKnown
	res.NotRegistry = parsed.NotRegistry
	res.Aliased = parsed.Aliased
	settleLockedVersions(res)
	return res, nil
}

// settleLockedVersions is the one pass, after every parser, over what a
// lockfile wrote in its version field when that is not a version (v0.29.175;
// summary/70, 4.3). The parsers store the field as written.
//
//   - An npm alias ("npm:strip-ansi@6.0.1" under the name "strip-ansi-cjs")
//     is recorded under the real name and version. The alias is a name the
//     lockfile invented; scanned under it, the real package was never
//     checked. Edges that name the alias as parent follow it. This is the
//     form of a package-lock.json of lockfile version 1; versions 2 and 3
//     write the real name in "name", and their reader records the entry
//     under it (parsePackageLockJSON). A yarn.lock writes an alias in a
//     block's selectors, and its readers record the block under the real
//     package (parseYarnLockV1, parseYarnBerry).
//   - A git or URL source ("github:owner/repo#commit", "git+https://...",
//     "file:", "link:", "workspace:") is not the registry package of that
//     name (SR-6): no entry, counted. A package-lock.json of lockfile
//     version 2 or 3 has such a source in "resolved", and its reader hands
//     the entry over with the source for its version, as version 1 writes
//     it.
//   - A requirement string (">= 2.3.0") is not a locked version: no entry,
//     counted.
func settleLockedVersions(res *LockfileResult) {
	type renamed struct{ name, version string }
	aliases := map[string]renamed{} // "alias\x00version as written" -> the real package
	kept := res.Entries[:0:0]
	for _, e := range res.Entries {
		if real, version, ok := npmAliasTarget(res.Ecosystem, e.Version); ok {
			aliases[e.Name+"\x00"+e.Version] = renamed{real, version}
			e.Name, e.Version = real, version
			res.Aliased++
		}
		switch {
		case isNonRegistrySource(e.Version):
			res.NotRegistry++
			continue
		case !isLockedVersion(e.Version):
			res.NotAVersion++
			continue
		}
		kept = append(kept, e)
	}
	res.Entries = kept
	for i, ed := range res.Edges {
		if r, ok := aliases[ed.ParentName+"\x00"+ed.ParentVersion]; ok {
			res.Edges[i].ParentName, res.Edges[i].ParentVersion = r.name, r.version
		}
	}
}

// npmAliasTarget reads "npm:<name>@<version>": the real package an npm alias
// stands for. The name may be scoped ("npm:@scope/name@1.0.0"), so the
// version starts at the LAST '@'. What stands for the name must be a package
// name (npmIsPackageName, the one test of a name, which a "name" field
// passes too): an alias of anything else cannot be read, and the entry is
// left out as a source that is not the registry.
func npmAliasTarget(ecosystem, v string) (name, version string, ok bool) {
	rest, isAlias := strings.CutPrefix(v, "npm:")
	if ecosystem != "npm" || !isAlias {
		return "", "", false
	}
	at := strings.LastIndexByte(rest, '@')
	if at <= 0 || at == len(rest)-1 || !npmIsPackageName(rest[:at]) {
		return "", "", false
	}
	return rest[:at], rest[at+1:], true
}

// nonRegistrySourcePrefixes are how a lockfile writes a dependency that does
// not come from its registry.
var nonRegistrySourcePrefixes = []string{
	"github:", "gitlab:", "bitbucket:", "gist:", "git+", "git:", "git@",
	"file:", "link:", "workspace:", "portal:", "patch:", "npm:",
}

// isNonRegistrySource reports whether a version field names a source, not a
// version: one of the prefixes above, or any URL. (A registry tarball URL of
// the package itself was already read as its version by npmLockVersion; a
// URL that reaches here is another package's tarball or another host's
// file. A leftover "npm:" is an alias that could not be read.)
//
// The same question is asked of the "resolved" of a package-lock.json entry
// of lockfile version 2 or 3, which holds what version 1 has in its version
// field for a package from git or from a local tarball. A web address never
// reaches here from there: it is not kept (npmLockSource).
func isNonRegistrySource(v string) bool {
	if strings.Contains(v, "://") {
		return true
	}
	for _, p := range nonRegistrySourcePrefixes {
		if strings.HasPrefix(v, p) {
			return true
		}
	}
	return false
}

// isLockedVersion reports whether a version field is one version, as a
// lockfile locks it, and not a requirement: it is not empty, does not start
// with a comparison or range operator or a bracket, and holds no space, no
// "||" and no wildcard on its own. It deliberately does not ask for digits:
// a Composer "dev-master" is what that lockfile locked.
func isLockedVersion(v string) bool {
	if v == "" || v == "*" || strings.ContainsAny(v, " \t") || strings.Contains(v, "||") {
		return false
	}
	switch v[0] {
	case '<', '>', '=', '~', '^', '[', '(', '*':
		return false
	}
	// "!=" is a requirement; "1!2.0" (a Python epoch) is a version.
	return !strings.HasPrefix(v, "!")
}

// ============================================================
// JavaScript
// ============================================================

// parsePackageLockJSON handles npm's package-lock.json: v1 (nested
// "dependencies" objects) and v2/v3 (flat "packages" map keyed by
// location: an installed package's node_modules path, or the directory of
// a package of the repository itself, which is no entry: npmInstalledName,
// npmHeldByALocation). v2/v3 distinguish direct deps via the root "" entry's
// dependencies/devDependencies; v1 does not.
//
// What a v2/v3 entry says of itself beside its version, and what is done
// with it (the same as for the form version 1 gives the same package, which
// settleLockedVersions reads):
//
//   - "name", when it is not the name the location gives: the package is
//     installed under another name, most often an alias
//     ("string-width-cjs": "npm:string-width@^4.2.0" is installed at
//     node_modules/string-width-cjs with "name": "string-width"). It is
//     recorded under its own name and counted in Aliased. A name that is no
//     package name is no entry, and is counted in NotRegistry.
//   - "resolved", when it is a source that is not a registry (git, a "file:"
//     tarball; npmLockSource): the entry is handed over with that source for
//     its version, which is what version 1 writes, and is left out and
//     counted in NotRegistry with it. Its edges stay, under that source.
func parsePackageLockJSON(data []byte) (parsedLockfileData, error) {
	var doc struct {
		LockfileVersion int                        `json:"lockfileVersion"`
		Packages        map[string]npmLockPackage  `json:"packages"`
		Dependencies    map[string]json.RawMessage `json:"dependencies"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return parsedLockfileData{}, err
	}

	if len(doc.Packages) > 0 {
		// v2/v3: root "" entry declares the direct deps.
		direct := map[string]bool{}
		if root, ok := doc.Packages[""]; ok {
			for name := range root.Dependencies {
				direct[name] = true
			}
			for name := range root.devDependencies() {
				direct[name] = true
			}
		}
		// The locations links point at, before any entry is read: one
		// lookup for each link (npmHeldByALocation says what it is for).
		for _, pkg := range doc.Packages {
			if !pkg.Link {
				continue
			}
			if target, listed := doc.Packages[pkg.Resolved.String()]; listed {
				target.linkTarget = true
				doc.Packages[pkg.Resolved.String()] = target
			}
		}
		var out parsedLockfileData
		for path, pkg := range doc.Packages {
			if path == "" || pkg.Link {
				continue
			}
			at, installed := npmInstalledName(path)
			if !installed || (pkg.linkTarget && !npmHeldByALocation(doc.Packages, path, at)) {
				// A directory, not a package npm installed: a workspace
				// member ("packages/b"), a package installed by path
				// ("../lib", "src/node_modules/lib"), a directory inside an
				// installed package. It is the repository's own code (or
				// that package's), and no registry package of any name
				// stands for it (SR-6): no entry and no edges of its own. It
				// is counted with the sources that are not the registry,
				// where version 1's "file:" version counts the same
				// directory. The link to it is not counted: one count for
				// one package.
				out.NotRegistry++
				continue
			}
			source := pkg.Resolved.String()
			notRegistry := isNonRegistrySource(source)
			if pkg.Version == "" && !notRegistry {
				continue
			}
			name, version := at, npmLockVersion(at, pkg.Version)
			if own := pkg.name(); notRegistry {
				// Taken from git or from a local tarball, whatever name
				// and version its package.json gave.
				version = source
			} else if _, _, written := npmAliasTarget("npm", version); own != "" && own != at && !written {
				// (A version field that is itself an alias, the form of
				// version 1, says what the entry is, as it did before
				// "name" was read.)
				if !npmIsPackageName(own) {
					out.NotRegistry++
					continue
				}
				name = own
				out.Aliased++
			}
			scope := ""
			if pkg.Dev {
				scope = lockfileScopeDev
			}
			// A dependency of the root by the name the entry is installed
			// under: that is the name the root's dependencies use, for an
			// alias too.
			out.Entries = append(out.Entries, LockfileEntry{Name: name, Version: version, Direct: direct[at], Scope: scope})
			// v0.27.133 C2: the per-entry dependency maps were decoded
			// and DISCARDED since v0.27.21 — keep them as edges.
			out.Edges = npmAppendEdges(out.Edges, name, version, pkg.Dependencies)
			out.Edges = npmAppendEdges(out.Edges, name, version, pkg.devDependencies())
		}
		out.DirectKnown = true
		return out, nil
	}

	// v1: walk the nested dependencies tree; direct not distinguished
	// (top-level entries are the HOISTED set, not the declared set).
	// C2: the parent is in scope at each recursion level — record the
	// edge (constraint unknown in the v1 nested shape; the child value
	// IS the resolution).
	//
	// 0.29.213: the tree is read once (npmV1Tree). It was decoded level by
	// level, each node's text again from the level above, which costs the
	// depth times the size: 190 KB of one nested chain took 1.5 seconds.
	seen := map[string]bool{}
	var out parsedLockfileData
	var walk func(parentName, parentVersion string, deps []npmV1Dep)
	walk = func(parentName, parentVersion string, deps []npmV1Dep) {
		for _, dep := range deps {
			name, node := dep.name, dep.node
			if node == nil {
				continue // not a dependency's object: left out, as it was
			}
			node.version = npmLockVersion(name, node.version)
			if node.version != "" && !seen[name+"@"+node.version] {
				seen[name+"@"+node.version] = true
				out.Entries = append(out.Entries, LockfileEntry{Name: name, Version: node.version})
			}
			if parentName != "" {
				// An edge names its child as the child's entry will be
				// named: an alias by the package it stands for.
				child := name
				if real, _, aliased := npmAliasTarget("npm", node.version); aliased {
					child = real
				}
				out.Edges = append(out.Edges, LockfileEdge{ParentName: parentName, ParentVersion: parentVersion, ChildName: child})
			}
			if len(node.dependencies) > 0 {
				walk(name, node.version, node.dependencies)
			}
		}
	}
	walk("", "", npmV1Tree(data))
	return out, nil
}

// npmModulesDir is the directory npm installs packages into, as one segment
// of a location in a package-lock.json.
const npmModulesDir = "node_modules/"

// npmInstalledName reads one key of a package-lock.json's "packages"
// (lockfile versions 2 and 3): a location, relative to the lockfile. npm
// installs a package at "<somewhere>/node_modules/<name>", so a key is an
// installed package's when what follows its last node_modules segment is a
// package name, the name it is installed under
// ("node_modules/a/node_modules/@s/b" is "@s/b"). Any other key is a
// directory: a workspace member or a package installed by path
// ("packages/b", "../lib"), or a directory inside an installed package
// ("node_modules/outer/sub").
//
// node_modules counts as a SEGMENT, which is npm's own test of a location,
// (^|/)node_modules/: in "my_node_modules/x" it is the end of another
// directory's name, and x is a directory.
//
// A directory of the repository that is itself under a node_modules
// directory ("src/node_modules/lib", installed by path) has the key of an
// installed package: npmHeldByALocation tells the two apart.
func npmInstalledName(location string) (name string, installed bool) {
	at := strings.LastIndex(location, npmModulesDir)
	for at > 0 && location[at-1] != '/' {
		at = strings.LastIndex(location[:at], npmModulesDir)
	}
	if at < 0 {
		return "", false
	}
	name = location[at+len(npmModulesDir):]
	// More than a name is a path into the package: a name is one segment,
	// or a scope and one segment (npmNameFromPathSegments, the one reading
	// of a name in a path). The test is of the path's shape, as it always
	// was for a location.
	scope, base, scoped := strings.Cut(name, "/")
	segs := []string{name}
	if scoped {
		segs = []string{scope, base}
	}
	if name == "" || strings.Contains(base, "/") || npmNameFromPathSegments(segs) != name {
		return "", false
	}
	return name, true
}

// npmIsPackageName reports whether name can be the name of a package: the
// one grammar of an npm name (pkgid.ValidName), which decides the same for a
// dependency a package.json declares. It is asked of what a lockfile says a
// package is other than by where it is installed: an entry's "name", what an
// alias names, and the "resolution" of a yarn.lock block. A range written
// with an operator, a path and a text with a space in it are no package
// name ("^1.0.0", "a/b/c", " name "): a row under one would be a package
// that does not exist. A text the grammar accepts IS taken as a name, also
// when it reads like a version or a tag ("1.0.5", "~1.0.0", "1.x",
// "latest"): yarn 1 reads "npm:<text>" as the package named <text> itself,
// and no yarn writes such a block for a package of another name.
func npmIsPackageName(name string) bool {
	return pkgid.ValidName("npm", name)
}

// npmHeldByALocation reports whether location, which ends in
// "node_modules/<name>", is in the node_modules of the project or of a
// location the lockfile lists: "node_modules/x", "node_modules/a/node_modules/x",
// "packages/b/node_modules/x" where "packages/b" is a key. Those are the
// node_modules npm installs into. npm itself takes a location for a package
// in node_modules only there, and for a directory on disk anywhere else
// (arborist's Node, where it finds a location's parent).
//
// It decides for a location a link points at. A link is how npm writes a
// local package ("node_modules/mylib": {"resolved": "src/node_modules/mylib",
// "link": true}, for a workspace member and for a "file:" directory alike),
// so a location that a link points at and that is held by no listed location
// is a directory of the repository, whatever its path looks like. Both
// halves are needed. A link may also point at a package npm installed
// ("into": "file:node_modules/kid" beside "kid": "^2.0.0" gives a link to
// "node_modules/kid", which is in the project's node_modules): that one stays
// an entry. And a location no link points at is read as before.
//
// KNOWN DIFFERENCE: a directory installed by path from inside the
// node_modules of the project or of a listed location
// ("packages/b/node_modules/local") passes this test, and is read as an
// installed package.
func npmHeldByALocation(packages map[string]npmLockPackage, location, name string) bool {
	holder := strings.TrimSuffix(location[:len(location)-len(npmModulesDir)-len(name)], "/")
	if holder == "" {
		return true
	}
	_, listed := packages[holder]
	return listed
}

// npmLockPackage is what is read of one value of a package-lock.json's
// "packages" (lockfile versions 2 and 3).
//
// Its size matters: a lockfile of many short entries is, once decoded, mostly
// these structs, and what reading a lockfile holds is priced by the file's
// length (readCostMeasured). Reading "name" and "resolved" adds one word to
// the five an entry had: "resolved" is held by reference (npmLockSource),
// and "name" shares a pointer with the other field that few entries have
// (NpmLockRare).
type npmLockPackage struct {
	Version      string            `json:"version"`
	Dependencies map[string]string `json:"dependencies"`
	// Resolved is the source npm took the package from when that is not a
	// web address; on a link, the location the link points at.
	Resolved npmLockSource `json:"resolved"`
	*NpmLockRare
	Link bool `json:"link"`
	Dev  bool `json:"dev"`
	// linkTarget is set, once the document is read, on a location that a
	// link points at.
	linkTarget bool
}

// NpmLockRare is the part of an entry that few entries have. encoding/json
// makes one when an entry has one of its fields, and only then; it does so
// only for an embedded type whose name is exported, which is the one reason
// this name is.
type NpmLockRare struct {
	// Name is the package's own name. npm writes it on an installed entry
	// only when it is not the name the location gives (and on the project
	// and its directories, which are no entries).
	Name npmLockText `json:"name"`
	// DevDependencies are written for the project and its directories.
	DevDependencies map[string]string `json:"devDependencies"`
}

// name is the entry's "name", empty when it has none.
func (p npmLockPackage) name() string {
	if p.NpmLockRare == nil {
		return ""
	}
	return string(p.Name)
}

// devDependencies are the entry's "devDependencies", nil when it has none.
func (p npmLockPackage) devDependencies() map[string]string {
	if p.NpmLockRare == nil {
		return nil
	}
	return p.DevDependencies
}

// npmLockText is a field of an entry that is read when it is a string, and
// read past when it is anything else: "name" and "resolved" were not read at
// all before 0.30.4, and a lockfile that holds a number or an object there
// is read as it was, where a string field would refuse the whole file.
type npmLockText string

// UnmarshalJSON keeps a JSON string and leaves the field as it is for any
// other value.
func (t *npmLockText) UnmarshalJSON(value []byte) error {
	var text string
	if len(value) > 0 && value[0] == '"' && json.Unmarshal(value, &text) == nil {
		*t = npmLockText(text)
	}
	return nil
}

// npmLockSource is an entry's "resolved", kept only when it is not a web
// address, and read past when it is no string (npmLockText). An "http://" or
// "https://" address is a registry's tarball or a tarball at some other URL,
// and the text does not say which: a registry may be at any host and path.
// It decides nothing, so it is not kept. What is kept is a git source
// ("git+ssh://...#<commit>"), a local tarball ("file:../x-1.0.0.tgz"), and
// a link's location ("packages/b"): few entries of a lockfile, so the text
// is held by reference, and an entry is one word larger for the field.
//
// KNOWN DIFFERENCE from lockfile version 1: a dependency on a tarball at a
// URL. Version 1 has that URL for its version, and the entry is left out
// (isNonRegistrySource). Here it stays an entry, under the name and version
// its own package.json gave.
type npmLockSource struct{ text *string }

// String is the text kept, empty when there is none.
func (s npmLockSource) String() string {
	if s.text == nil {
		return ""
	}
	return *s.text
}

// UnmarshalJSON keeps a JSON string that is not a web address. The address
// is looked for in the text as written first, which is how npm writes it and
// costs nothing, and then in what the text decodes to (JSON may write "/" as
// "\/").
func (s *npmLockSource) UnmarshalJSON(value []byte) error {
	if len(value) == 0 || value[0] != '"' {
		return nil
	}
	s.text = nil
	if hasWebScheme(value[1:]) {
		return nil
	}
	var text string
	if json.Unmarshal(value, &text) == nil && !hasWebScheme(text) {
		s.text = &text
	}
	return nil
}

// hasWebScheme reports whether text starts with "http://" or "https://", in
// any case.
func hasWebScheme[T ~string | ~[]byte](text T) bool {
	for _, scheme := range [...]string{"http://", "https://"} {
		if len(text) >= len(scheme) && strings.EqualFold(string(text[:len(scheme)]), scheme) {
			return true
		}
	}
	return false
}

// npmAliasOf reads how a dependency is declared to npm: whether it is
// declared as an alias, which is "npm:" before the package the alias names,
// and that package. An alias gives a name and a range ("npm:<name>@<range>":
// ranged), or a name alone, for any version ("npm:<name>"). name is empty
// when the declaration is no alias, and when what the alias names is no
// package name (npmIsPackageName).
//
// npm reads the protocol in any case: npm 11.21.3 installs real for
// "up": "NPM:real@^1.0.0" and writes its entry with "name": "real". So does
// this reading, of a dependency of a package-lock.json entry, and so does the
// package.json reader (manifest: npmManifestDep). yarn does not: a yarn.lock
// is read by npmAliasBy.
func npmAliasOf(spec string) (name string, alias, ranged bool) {
	const protocol = "npm:"
	spec = strings.TrimSpace(spec)
	if len(spec) >= len(protocol) && strings.EqualFold(spec[:len(protocol)], protocol) {
		spec = protocol + spec[len(protocol):]
	}
	return npmAliasBy(spec, protocol)
}

// npmAliasBy reads spec as an alias declared by one protocol, in the case it
// is given in: "npm:", or, in a lockfile of yarn 1, "yarn:" (yarnV1AliasOf).
// It is the one reading of an alias declaration, and how a yarn.lock is
// read: to yarn the protocol is in lower case only. yarn 1.22.22 asks the
// registry for the package up, and not for real, for "up": "NPM:real@^1.0.0"
// and for "up": "Yarn:real@^1.0.0"; yarn 3.2.3 and 4.12.0 refuse the first.
func npmAliasBy(spec, protocol string) (name string, alias, ranged bool) {
	rest, isAlias := strings.CutPrefix(strings.TrimSpace(spec), protocol)
	if !isAlias {
		return "", false, false
	}
	name, _, ranged = manifest.SplitNPMSpec(rest)
	if !ranged {
		name = rest
	}
	if !npmIsPackageName(name) {
		name = ""
	}
	return name, true, ranged
}

// npmDependencyName is the package a dependency asks for, to npm: its key,
// or, when it is declared as an alias (npmAliasOf), the package the alias
// names. An alias of what is no package name leaves the dependency under its
// key.
func npmDependencyName(key, spec string) string {
	if name, _, _ := npmAliasOf(spec); name != "" {
		return name
	}
	return key
}

// yarnV1AliasOf reads how a dependency is declared in a lockfile of yarn 1:
// by the protocol "npm:" ("npm:<name>" with no range is an alias to yarn 1,
// as it is to npm), or by the protocol "yarn:", which yarn 1 takes for an
// alias as well; each as it is written here, in lower case (npmAliasBy).
// yarn 1.22.22 installs real for "y-alias": "yarn:real@^1.0.0" and
// writes the block "y-alias@yarn:real@^1.0.0"; yarn 3.2.3 and 4.12.0 refuse
// such a dependency.
func yarnV1AliasOf(spec string) (name string, alias, ranged bool) {
	if name, alias, ranged = npmAliasBy(spec, "npm:"); alias {
		return name, alias, ranged
	}
	return npmAliasBy(spec, "yarn:")
}

// yarnV1DependencyName is the package a dependency asks for in a lockfile of
// yarn 1: its key, or the package an alias names (yarnV1AliasOf).
func yarnV1DependencyName(key, spec string) string {
	if name, _, _ := yarnV1AliasOf(spec); name != "" {
		return name
	}
	return key
}

// yarnBerryDependencyName is the package a dependency asks for in a yarn.lock
// that yarn 2 or later wrote. There "npm:" is the registry's own protocol: it
// stands before a plain range ("npm:^8.0.0", which is how yarn 4 writes
// every dependency) and before a tag ("npm:next"), and both ask for the
// package the dependency is declared under. Only "npm:<name>@<range>" is an
// alias: yarn offers a declaration to its alias resolver first, and that one
// takes a name and a range and nothing shorter. (yarn 3.2.3 and 4.12.0
// install the tag next of the package tagged for "tagged": "npm:next", where
// the registry has a package named next too, and refuse "npm:@sc/real".)
func yarnBerryDependencyName(key, spec string) string {
	if name, _, ranged := npmAliasBy(spec, "npm:"); ranged && name != "" {
		return name
	}
	return key
}

// npmAppendEdges adds a package's dependencies to edges. A dependency
// declared as an alias is an edge to the package the alias names
// (npmDependencyName), which is the name that package's entry has; a package
// that asks for one package twice gives one edge (npmSettleAliasEdges).
func npmAppendEdges(edges []LockfileEdge, parent, version string, deps map[string]string) []LockfileEdge {
	from, alias := len(edges), false
	for key, spec := range deps {
		edges = append(edges, LockfileEdge{ParentName: parent, ParentVersion: version, ChildName: key, Constraint: spec})
		alias = alias || npmDependencyName(key, spec) != key
	}
	if alias {
		edges = npmSettleAliasEdges(edges, from, npmDependencyName)
	}
	return edges
}

// npmSettleAliasEdges settles edges[from:], the dependencies of ONE package,
// which were added as they are declared: each with the dependency's key for
// its child and the declaration for its range. name says what package a
// declaration asks for (npmDependencyName; yarnV1DependencyName;
// yarnBerryDependencyName). It is
// for a package one of whose dependencies is an alias; the dependencies of
// any other package are edges as they are.
//
// A dependency declared as an alias becomes an edge to the package the alias
// names. A package may ask for one package twice: under its own name and
// under an alias (@isaacs/cliui asks for string-width, and for
// "string-width-cjs": "npm:string-width@^4.2.0"), or under two aliases. An
// edge is a parent and the name of a child, and is stored once, so the two
// are one edge, and always the same one in whatever order they were added:
// the dependency declared under the package's own name, or else the alias
// whose key sorts first. The edges come out in the order of their children.
//
// It works in place, with no memory of its own: one package may declare as
// many dependencies as its lockfile has lines. While the edges are sorted,
// an edge carries the package it asks for as its child and, where its parent
// is written (the same parent for every one of them, put back at the end),
// the key of an alias. A declaration under the package's own name carries no
// key there, and so sorts before the aliases of that package.
func npmSettleAliasEdges(edges []LockfileEdge, from int, name func(key, spec string) string) []LockfileEdge {
	own := edges[from:]
	if len(own) == 0 {
		return edges
	}
	parent := own[0].ParentName
	for i := range own {
		key := own[i].ChildName
		own[i].ChildName, own[i].ParentName = name(key, own[i].Constraint), ""
		if own[i].ChildName != key {
			own[i].ParentName = key
		}
	}
	slices.SortFunc(own, func(a, b LockfileEdge) int {
		if c := strings.Compare(a.ChildName, b.ChildName); c != 0 {
			return c
		}
		if c := strings.Compare(a.ParentName, b.ParentName); c != 0 {
			return c
		}
		return strings.Compare(a.Constraint, b.Constraint)
	})
	kept, child := own[:0], ""
	for _, e := range own {
		// After the first edge to a package, only a further declaration
		// under that package's own name stands (the same key written
		// twice, which a yarn.lock may hold): every alias of it has given
		// way, to the declaration under its own name or to the first alias.
		if e.ChildName == child && e.ParentName != "" {
			continue
		}
		child, e.ParentName = e.ChildName, parent
		kept = append(kept, e)
	}
	return edges[:from+len(kept)]
}

// npmV1Node is a dependency's object in a package-lock.json v1: its version
// and the dependencies nested in it.
type npmV1Node struct {
	version      string
	dependencies []npmV1Dep
}

// npmV1Dep is one name of a "dependencies" object. node is nil when its
// value is not a dependency's object (a string, a number, an object whose
// version is not a string or whose dependencies are not an object): such a
// name was always left out, with everything under it.
type npmV1Dep struct {
	name string
	node *npmV1Node
}

// npmV1Tree reads the top-level "dependencies" of a document that
// encoding/json has already accepted, in one pass over its tokens. It reads
// as encoding/json read the same text into structs: a field's name matches
// without regard to case, a name given twice in one object keeps its last
// value, a "dependencies" given twice adds to the first, and a
// "dependencies" that is null EMPTIES it (encoding/json sets a map to nil
// for a null; round 7: the null was read as leaving the first in place, and
// a node's nested dependencies written before a null gave edges
// encoding/json did not).
func npmV1Tree(data []byte) []npmV1Dep {
	dec := json.NewDecoder(bytes.NewReader(data))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil
	}
	var deps []npmV1Dep
	index := map[string]int{}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return deps
		}
		if name, _ := key.(string); strings.EqualFold(name, "dependencies") {
			var ok bool
			if deps, ok = npmV1Deps(dec, deps, index); !ok {
				return deps
			}
			continue
		}
		if !jsonSkipValue(dec) {
			return deps
		}
	}
	return deps
}

// npmV1Deps reads a "dependencies" value into deps: an object's names, each
// with its node; a null empties it. wellFormed is false when the value is
// anything else (it has been read past all the same), and when the text
// ended.
func npmV1Deps(dec *json.Decoder, deps []npmV1Dep, index map[string]int) (_ []npmV1Dep, wellFormed bool) {
	tok, err := dec.Token()
	if err != nil {
		return deps, false
	}
	if tok == nil {
		for name := range index {
			delete(index, name)
		}
		return deps[:0], true
	}
	if tok != json.Delim('{') {
		jsonSkipRest(dec, tok)
		return deps, false
	}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return deps, false
		}
		name, _ := key.(string)
		node, ok := npmV1NodeOf(dec)
		if !ok {
			return deps, false
		}
		if at, again := index[name]; again {
			deps[at].node = node
			continue
		}
		index[name] = len(deps)
		deps = append(deps, npmV1Dep{name, node})
	}
	_, err = dec.Token() // the closing brace
	return deps, err == nil
}

// npmV1NodeOf reads one dependency's value. The node is nil when the value
// is not a dependency's object; read is false only when the text ended.
func npmV1NodeOf(dec *json.Decoder) (node *npmV1Node, read bool) {
	tok, err := dec.Token()
	if err != nil {
		return nil, false
	}
	if tok == nil {
		return &npmV1Node{}, true // a null: an object with nothing in it
	}
	if tok != json.Delim('{') {
		return nil, jsonSkipRest(dec, tok)
	}
	node = &npmV1Node{}
	good := true
	index := map[string]int{}
	for dec.More() {
		key, err := dec.Token()
		if err != nil {
			return nil, false
		}
		switch name, _ := key.(string); {
		case strings.EqualFold(name, "version"):
			tok, err := dec.Token()
			if err != nil {
				return nil, false
			}
			switch v := tok.(type) {
			case string:
				node.version = v
			case nil:
			default:
				good = false
				if !jsonSkipRest(dec, tok) {
					return nil, false
				}
			}
		case strings.EqualFold(name, "dependencies"):
			deps, wellFormed := npmV1Deps(dec, node.dependencies, index)
			node.dependencies = deps
			if !wellFormed {
				good = false
			}
		default:
			if !jsonSkipValue(dec) {
				return nil, false
			}
		}
	}
	if _, err := dec.Token(); err != nil {
		return nil, false
	}
	if !good {
		return nil, true
	}
	return node, true
}

// jsonSkipValue reads past the next value; jsonSkipRest, past the rest of a
// value whose first token is tok. False: the text ended.
func jsonSkipValue(dec *json.Decoder) bool {
	tok, err := dec.Token()
	return err == nil && jsonSkipRest(dec, tok)
}

func jsonSkipRest(dec *json.Decoder, tok json.Token) bool {
	if d, ok := tok.(json.Delim); !ok || d == '}' || d == ']' {
		return true
	}
	for depth := 1; depth > 0; {
		tok, err := dec.Token()
		if err != nil {
			return false
		}
		switch tok {
		case json.Delim('{'), json.Delim('['):
			depth++
		case json.Delim('}'), json.Delim(']'):
			depth--
		}
	}
	return true
}

// parseYarnLock dispatches between yarn's classic v1 text format and
// the berry (v2+) YAML flavor — same filename, sniffed on the
// `__metadata:` header berry always writes. Pre-v0.27.133 the v1
// scanner silently yielded ZERO entries on berry files (berry writes
// `version: X`, the v1 scanner matched only `version "X"`), so berry
// repos got an inventory row with entry_count=0 and no packages.
func parseYarnLock(data []byte) (parsedLockfileData, error) {
	if strings.Contains(string(data), "__metadata:") {
		return parseYarnBerry(data)
	}
	return parseYarnLockV1(data)
}

// parseYarnLockV1 handles yarn's classic (v1) text format: blocks
// keyed by one or more "name@range" selectors, each with an indented
// `version "X"` line and an optional indented `dependencies:` block
// (v0.27.133 C2: those blocks — previously unreachable dead lines to
// the scanner — become edges). Direct deps are not distinguished.
//
// A block is one installed package, under the name its selectors ask for
// (yarnV1BlockPackage): the real package where a selector is an alias, and,
// where the selectors do not settle on one package, the one the block's
// "resolved" address names. A dependency declared as an alias is an edge to the package
// the alias names, as in a package-lock.json (npmSettleAliasEdges).
//
// A field of the block and a dependency are told apart by how far in the
// line is, never by its first word (yarnBlockDepth): a dependency may be
// named "version".
func parseYarnLockV1(data []byte) (parsedLockfileData, error) {
	var out parsedLockfileData
	currentName, currentVersion := "", ""
	// Of the block being read: whether a selector asks for its package
	// under another name; whether its selectors do not settle on one package
	// (apart), so that its entry waits, with its header and the version it
	// gave, for the block's address to say which package was installed; and
	// whether that address named none of them before the version was read,
	// so that the block is no entry (unnamed).
	aliased, unnamed, apart := false, false, false
	header, heldVersion := "", ""
	inDeps := false
	// Of the section of dependencies being read: where its edges begin, and
	// whether one of them is declared as an alias.
	depsFrom, depsAlias := 0, false
	endDeps := func() {
		if depsAlias {
			out.Edges = npmSettleAliasEdges(out.Edges, depsFrom, yarnV1DependencyName)
		}
		inDeps, depsAlias = false, false
	}
	// A block that ends with its selectors still apart had no address to
	// decide it: the entry it would have been is left out, and counted with
	// the sources that are not the registry.
	endBlock := func() {
		endDeps()
		if apart && heldVersion != "" {
			out.NotRegistry++
		}
	}
	var depth yarnBlockDepth
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "#") || strings.TrimSpace(line) == "" {
			continue
		}
		// Block header: non-indented, ends with ":".
		if !strings.HasPrefix(line, " ") && strings.HasSuffix(strings.TrimSpace(line), ":") {
			endBlock()
			header = strings.TrimSuffix(strings.TrimSpace(line), ":")
			currentName, aliased, apart = yarnV1BlockPackage(header)
			currentVersion, heldVersion, unnamed = "", "", false
			depth = yarnBlockDepth{}
			continue
		}
		trimmed := strings.TrimSpace(line)
		switch inASection := depth.inASection(line); {
		case inASection:
			// A line of a section, whatever its first word: a dependency
			// (`name "range"`, the name may be quoted) where the section is
			// of dependencies, and nothing read anywhere else.
			if !inDeps {
				break
			}
			if child, constraint, ok := yarnDepLine(trimmed, " "); ok {
				out.Edges = append(out.Edges, LockfileEdge{ParentName: currentName, ParentVersion: currentVersion, ChildName: child, Constraint: constraint})
				depsAlias = depsAlias || yarnV1DependencyName(child, constraint) != child
			}
		case apart && strings.HasPrefix(trimmed, "version "):
			heldVersion = strings.Trim(strings.TrimPrefix(trimmed, "version "), `" `)
		case apart && strings.HasPrefix(trimmed, "resolved "):
			// The block's first address decides, once.
			apart = false
			currentName = yarnV1ResolvedPackage(header, strings.Trim(strings.TrimPrefix(trimmed, "resolved "), `" `))
			if currentName == "" {
				// It names none of the packages asked for: no entry, counted
				// here if the version is known and at the version line if
				// not.
				if unnamed = heldVersion == ""; !unnamed {
					out.NotRegistry++
				}
				break
			}
			aliased = yarnAskedForUnderAnotherName(header, currentName)
			if currentVersion = npmLockVersion(currentName, heldVersion); currentVersion != "" {
				out.Entries = append(out.Entries, LockfileEntry{Name: currentName, Version: currentVersion})
				if aliased {
					out.Aliased++
				}
			}
		case unnamed && strings.HasPrefix(trimmed, "version "):
			// The entry this block would have been: left out, and counted
			// once, with the sources that are not the registry.
			out.NotRegistry++
			unnamed = false
		case currentName != "" && strings.HasPrefix(trimmed, "version "):
			endDeps()
			currentVersion = npmLockVersion(currentName, strings.Trim(strings.TrimPrefix(trimmed, "version "), `" `))
			if currentVersion != "" {
				out.Entries = append(out.Entries, LockfileEntry{Name: currentName, Version: currentVersion})
				if aliased {
					out.Aliased++
				}
			}
		case currentName != "" && (trimmed == "dependencies:" || trimmed == "optionalDependencies:"):
			endDeps()
			inDeps, depsFrom = true, len(out.Edges)
		default:
			endDeps()
		}
	}
	endBlock()
	return out, nil
}

// yarnSectionIndent is how far in a line of a section of a block is, at the
// least. yarn writes a block at three depths: its header with no indent, its
// fields two spaces in ("version", "resolved", "dependencies:"), and what a
// field holds four spaces in or deeper (a dependency under "dependencies:";
// in a lockfile of yarn 2 or later also a peer under "peerDependencies:", a
// command under "bin:", and the name of a dependency under
// "dependenciesMeta:" with what is said of it six spaces in).
const yarnSectionIndent = 4

// yarnBlockDepth tells a field of a block from a line of one of the block's
// sections, for the block being read. It is the ONE rule both readers of a
// yarn.lock tell the two apart by, and it is by depth, because the first
// word of a line does not say which it is: "version", "resolved",
// "integrity", "checksum", "dependencies" and "bin" are names a package can
// have, and a command can have any name. Read by its first word, the
// dependency `version "^1.2.3"` gave its parent the version "^1.2.3".
//
// A line belongs to a section when it is four spaces in or more and deeper
// in than a line of its block before it: it stands under something. Every
// other line of a block is read as a field, as it always was. For the lines
// yarn writes, the fields are the lines two spaces in and the lines of a
// section the deeper ones. A file indented otherwise is read as before, but
// for the lines that stand under another and were taken for a field by
// their first word.
type yarnBlockDepth struct {
	read       bool // a line of the block has been read
	shallowest int  // how far in the least indented of the lines read is
}

// inASection reports whether line, a line of the block, belongs to one of
// its sections. It is asked of every line of a block, in the file's order.
func (d *yarnBlockDepth) inASection(line string) bool {
	indent := len(line) - len(strings.TrimLeft(line, " "))
	if !d.read || indent < d.shallowest {
		d.read, d.shallowest = true, indent
	}
	return indent >= yarnSectionIndent && indent > d.shallowest
}

// yarnV1BlockPackage reads the header of a block of a yarn.lock that yarn 1
// wrote: its selectors, each "<name>@<range>", separated by commas. It gives
// the name the block's entry takes.
//
// A block is one installed package, and a selector says what somebody asked
// for: a package by its name, or, declared as an alias
// ("string-width-cjs@npm:string-width@^4.2.0"), by another name. What a
// selector asks for is read as a dependency's declaration is
// (yarnV1AliasOf).
//
//   - No selector is an alias: the name of the first selector, as before an
//     alias was read. No name there is no entry.
//   - Some selector is an alias, and every selector asks for one package:
//     that package. aliased says a selector asks for it under another name.
//   - Some selector is an alias, and the selectors do not settle on one
//     package (apart): they ask for more than one, or an alias among them
//     names what is no package name. yarn writes the first for a
//     "resolutions" entry that puts another package in a dependency's place:
//     the selector that was asked for and the entry's own share the block
//     (`kid@^2.0.0, "kid@npm:real@1.0.0"` is real; `kid@2.1.0,
//     "kid@npm:real@^1.0.0"` is kid). yarn 1 refuses a project with the
//     second (for "real": "npm:^1.0.0", yarn 1.22.22 asks the registry for a
//     package named "^1.0.0"), so a block with one is another tool's or
//     written by hand: `"m@npm:^1.0.0"` is how a later yarn writes a plain
//     selector of m. In both, the selectors do not say which package was
//     installed. The block's "resolved" address does
//     (yarnV1ResolvedPackage), and the entry waits for it. No package is
//     ever named after what an alias could not be read as (SR-6).
func yarnV1BlockPackage(header string) (name string, aliased, apart bool) {
	first, asked := "", ""
	alias := false
	for i, selector := range yarnSelectors(header) {
		own, spec, _ := manifest.SplitNPMSpec(selector)
		if own == "" {
			if i == 0 {
				return "", false, false
			}
			continue // not a selector: it asks for nothing
		}
		wants := own
		if real, isAlias, _ := yarnV1AliasOf(spec); isAlias {
			// An alias of what is no package name asks for nothing that
			// can be read (real is empty).
			alias, wants = true, real
		}
		if i == 0 {
			first, asked = own, wants
		}
		apart = apart || wants != asked || wants == ""
		aliased = aliased || wants != own
	}
	switch {
	case !alias:
		return first, false, false
	case apart:
		return "", false, true
	}
	return asked, aliased, false
}

// yarnV1ResolvedPackage decides a block of a yarn 1 lockfile whose selectors
// do not settle on one package: it is the package the block's "resolved"
// address names, when that is the address of a registry tarball of that
// package's own ("<registry>/<name>/-/<name>-<version>.tgz", with or without
// "#<hash>") and one of the block's selectors asks for that package. A
// selector whose alias names no package asks for the package of its own
// name, as its dependency does (yarnV1DependencyName). An address of any
// other form, or of a package no selector asks for, decides nothing (""): the
// block is then no entry.
func yarnV1ResolvedPackage(header, address string) string {
	address, _, _ = strings.Cut(address, "#")
	name, _, ok := npmTarballPackage(address)
	if !ok || npmLockVersion(name, address) == address {
		return ""
	}
	for _, selector := range yarnSelectors(header) {
		if own, spec, _ := manifest.SplitNPMSpec(selector); own != "" && yarnV1DependencyName(own, spec) == name {
			return name
		}
	}
	return ""
}

// yarnSelectors are the selectors of a block's header, without the quotes
// yarn writes around one that needs them (yarn 1) or around all of them
// (yarn 2 and later), in the header's order.
func yarnSelectors(header string) func(yield func(int, string) bool) {
	return func(yield func(int, string) bool) {
		i := 0
		for selector := range strings.SplitSeq(header, ",") {
			if !yield(i, strings.Trim(strings.TrimSpace(selector), `"`)) {
				return
			}
			i++
		}
	}
}

// parseYarnBerry handles yarn v2+ ("berry") lockfiles: YAML documents
// whose entries are keyed `"name@npm:range"[, ...]:` with `version:`
// and `dependencies:` fields. The workspace entry
// (`"proj@workspace:."`) carries the DIRECT dependency set and is not
// itself a package. v0.27.133 — the 36-file fleet cohort that
// previously parsed to zero entries.
//
// A block says what was installed in its "resolution"
// ("string-width@npm:4.2.3"), and a block the registry gave is recorded under
// the package named there, whatever its selectors call it: an alias
// ("string-width-cjs@npm:string-width@^4.2.0") is the real package. The
// resolution is yarn's own statement of the package, where a selector is
// what somebody asked for. Any other resolution (a workspace, a patch, a
// link, a file, an address) decides nothing here, and such a block is read
// by its first selector, as before. A dependency declared as an alias is an
// edge to the package the alias names (yarnBerryDependencyName), and the
// project's own dependency on an alias flags that package.
//
// A field of the block is told from a line of one of its sections by how
// far in the line is, never by its first word (yarnBlockDepth): a
// dependency, a peer or a command may be named "version", and a dependency
// that something is said about may be named "dependencies".
func parseYarnBerry(data []byte) (parsedLockfileData, error) {
	var out parsedLockfileData
	direct := map[string]bool{}
	currentName, currentVersion := "", ""
	isWorkspace := false
	inDeps := false
	flushable := false
	// Of the block being read: its header, where its entries and its edges
	// begin, whether its resolution has been read, and whether a selector
	// asks for its package under another name.
	header := ""
	entriesFrom, edgesFrom := 0, 0
	resolved, aliased := false, false
	// Of the section of dependencies being read: where its edges begin, and
	// whether one of them is declared as an alias.
	depsFrom, depsAlias := 0, false
	endDeps := func() {
		if depsAlias {
			out.Edges = npmSettleAliasEdges(out.Edges, depsFrom, yarnBerryDependencyName)
		}
		inDeps, depsAlias = false, false
	}
	var depth yarnBlockDepth
	for _, line := range strings.Split(string(data), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "#") || trimmed == "" {
			continue
		}
		if !strings.HasPrefix(line, " ") && strings.HasSuffix(trimmed, ":") {
			endDeps()
			header = strings.TrimSuffix(trimmed, ":")
			firstSelector, _, _ := strings.Cut(header, ",")
			firstKey := strings.Trim(strings.TrimSpace(firstSelector), `"`)
			isWorkspace = strings.Contains(firstKey, "@workspace:")
			currentName, currentVersion = "", ""
			entriesFrom, edgesFrom = len(out.Entries), len(out.Edges)
			resolved, aliased = false, false
			depth = yarnBlockDepth{}
			if firstKey == "__metadata" {
				flushable = false
				continue
			}
			currentName, _, _ = manifest.SplitNPMSpec(firstKey)
			flushable = currentName != "" && !isWorkspace
			continue
		}
		switch inASection := depth.inASection(line); {
		case inASection:
			// A line of a section, whatever its first word: a dependency
			// where the section is of dependencies, and nothing read
			// anywhere else (a peer, a command, what is said of a
			// dependency).
			if !inDeps {
				break
			}
			if child, constraint, ok := yarnDepLine(trimmed, ":"); ok {
				if isWorkspace {
					direct[yarnBerryDependencyName(child, constraint)] = true
				} else if currentName != "" {
					out.Edges = append(out.Edges, LockfileEdge{ParentName: currentName, ParentVersion: currentVersion, ChildName: child, Constraint: constraint})
					depsAlias = depsAlias || yarnBerryDependencyName(child, constraint) != child
				}
			}
		case strings.HasPrefix(trimmed, "version:"):
			currentVersion = npmLockVersion(currentName, strings.Trim(strings.TrimSpace(strings.TrimPrefix(trimmed, "version:")), `"`))
			if flushable && currentVersion != "" {
				out.Entries = append(out.Entries, LockfileEntry{Name: currentName, Version: currentVersion})
				if aliased {
					out.Aliased++
				}
			}
		case flushable && !resolved && strings.HasPrefix(line, "  resolution:"):
			// The block's own field, where yarn writes it: two spaces in.
			// (A dependency named "resolution" is four spaces in, a line of
			// a section.) The first one of a block is read.
			endDeps()
			resolved = true
			real, reference, _ := manifest.SplitNPMSpec(strings.Trim(strings.TrimSpace(strings.TrimPrefix(line, "  resolution:")), `"`))
			if !strings.HasPrefix(reference, "npm:") || !yarnAskedForUnderAnotherName(header, real) {
				break
			}
			if !npmIsPackageName(real) {
				// What was installed has no name a package can have: no
				// entry and no edges of its own, counted with the sources
				// that are not the registry.
				out.Entries, out.Edges = out.Entries[:entriesFrom], out.Edges[:edgesFrom]
				out.NotRegistry++
				currentName, flushable = "", false
				break
			}
			// What the block has given so far, and what it gives from
			// here on, is the real package's.
			aliased = true
			out.Aliased += len(out.Entries) - entriesFrom
			for i := entriesFrom; i < len(out.Entries); i++ {
				out.Entries[i].Name = real
			}
			for i := edgesFrom; i < len(out.Edges); i++ {
				out.Edges[i].ParentName = real
			}
			currentName = real
		case trimmed == "dependencies:" || trimmed == "optionalDependencies:":
			endDeps()
			inDeps, depsFrom = true, len(out.Edges)
		default:
			// Any other field of the block ends a section of dependencies.
			endDeps()
		}
	}
	endDeps()
	for i := range out.Entries {
		out.Entries[i].Direct = direct[out.Entries[i].Name]
	}
	out.DirectKnown = len(direct) > 0
	return out, nil
}

// yarnAskedForUnderAnotherName reports whether a selector of the header asks
// for the block's package, real, under another name: an alias.
func yarnAskedForUnderAnotherName(header, real string) bool {
	for _, selector := range yarnSelectors(header) {
		if name, _, ok := manifest.SplitNPMSpec(selector); ok && name != real {
			return true
		}
	}
	return false
}

// yarnDepLine splits one dependency child line. v1 uses `name "range"`
// (sep " "); berry uses `name: range` / `"@scope/name": range`
// (sep ":").
func yarnDepLine(trimmed, sep string) (name, constraint string, ok bool) {
	if trimmed == "" {
		return "", "", false
	}
	if strings.HasPrefix(trimmed, `"`) {
		// Quoted name: find the closing quote.
		if end := strings.Index(trimmed[1:], `"`); end >= 0 {
			name = trimmed[1 : 1+end]
			constraint = strings.TrimPrefix(strings.TrimSpace(trimmed[2+end:]), sep)
		}
	} else {
		i := strings.Index(trimmed, sep)
		if i <= 0 {
			return "", "", false
		}
		name = trimmed[:i]
		constraint = trimmed[i+len(sep):]
	}
	name = strings.TrimSuffix(strings.TrimSpace(name), ":")
	constraint = strings.Trim(strings.TrimSpace(constraint), `"`)
	if name == "" {
		return "", "", false
	}
	return name, constraint, true
}

// parsePnpmLock handles pnpm-lock.yaml (v5 through v9). Resolved
// packages come from the top-level "packages" map keys; direct deps
// from the "importers" section (or the legacy top-level
// dependencies/devDependencies on very old lockfiles).
func parsePnpmLock(data []byte) (parsedLockfileData, error) {
	// Read through the node walk of lockfile_yaml.go, not yaml.Unmarshal
	// into maps, which is quadratic in a mapping's keys.
	root, err := yamlLockRoot(data)
	if err != nil {
		return parsedLockfileData{}, err
	}
	directNames := map[string]bool{}
	// The names of a dependencies mapping; its values (a version, or a
	// specifier and a version) are not read.
	collectDirect := func(n *yaml.Node) error {
		deps, err := yamlPairs(n)
		for _, d := range deps {
			directNames[d.key] = true
		}
		return err
	}
	importers, err := yamlPairs(yamlField(root, "importers"))
	if err != nil {
		return parsedLockfileData{}, err
	}
	for _, imp := range importers {
		fields, err := yamlPairs(imp.val)
		if err != nil {
			return parsedLockfileData{}, err
		}
		if err := errors.Join(collectDirect(yamlField(fields, "dependencies")), collectDirect(yamlField(fields, "devDependencies"))); err != nil {
			return parsedLockfileData{}, err
		}
	}
	if err := errors.Join(collectDirect(yamlField(root, "dependencies")), collectDirect(yamlField(root, "devDependencies"))); err != nil {
		return parsedLockfileData{}, err
	}

	packages, err := yamlPairs(yamlField(root, "packages"))
	if err != nil {
		return parsedLockfileData{}, err
	}
	var out parsedLockfileData
	for _, pkg := range packages {
		name, version := splitPnpmPackageKey(pkg.key)
		if name == "" || version == "" {
			continue
		}
		out.Entries = append(out.Entries, LockfileEntry{Name: name, Version: version, Direct: directNames[name]})
	}
	// v0.27.133 C2: edges. v5/v6 carry per-package dependencies inside
	// `packages`; v9 moved them to the parallel `snapshots` section
	// (values there are RESOLVED versions).
	collectEdges := func(m []yamlPair) error {
		for _, pkg := range m {
			fields, err := yamlPairs(pkg.val)
			if err != nil {
				return err
			}
			pName, pVersion := splitPnpmPackageKey(pkg.key)
			for _, section := range []string{"dependencies", "optionalDependencies"} {
				children, constraints, err := yamlStringMap(yamlField(fields, section))
				if err != nil {
					return err
				}
				if pName == "" {
					continue // read, as it always was, and not a package's edges
				}
				for i, child := range children {
					out.Edges = append(out.Edges, LockfileEdge{ParentName: pName, ParentVersion: pVersion, ChildName: child.key, Constraint: constraints[i]})
				}
			}
		}
		return nil
	}
	snapshots, err := yamlPairs(yamlField(root, "snapshots"))
	if err != nil {
		return parsedLockfileData{}, err
	}
	if err := errors.Join(collectEdges(packages), collectEdges(snapshots)); err != nil {
		return parsedLockfileData{}, err
	}
	out.DirectKnown = true
	return out, nil
}

// splitPnpmPackageKey handles the historical pnpm key shapes: v9
// "name@1.2.3", v6 "/name@1.2.3(peer)", v5 "/name/1.2.3" with an optional
// "_peer@x" suffix, and v5 keys prefixed with the registry host
// ("registry.npmjs.org/@jest/transform/26.0.1"). A key whose version is
// not a registry version (git commit, tarball file, file:/link: path)
// returns ("", "") and is skipped.
//
// v0.29.56: the name was cut at the LAST '@', so a registry-host key
// became name "registry.npmjs.org/" with version "jest/transform/26.0.1"
// (361 production rows) and a v5 peer suffix left "react-dom/18.2.0_react"
// as the name. Such a row's purl has no name, and one of them fails the
// repository's whole OSV batch.
func splitPnpmPackageKey(key string) (name, version string) {
	if idx := strings.IndexByte(key, '('); idx >= 0 {
		key = key[:idx]
	}
	segs := strings.Split(strings.TrimPrefix(key, "/"), "/")
	last := segs[len(segs)-1]
	var nameSegs []string
	if at := strings.IndexByte(last, '@'); at > 0 && !pnpmV5PeerSuffixed(last) {
		// v6/v9: the last segment is "name@version".
		nameSegs = append(segs[:len(segs)-1:len(segs)-1], last[:at])
		version = last[at+1:]
	} else if len(segs) >= 2 {
		// v5: the last segment is the version, maybe "_peer" suffixed.
		nameSegs = segs[:len(segs)-1]
		version = last
		if u := strings.IndexByte(version, '_'); u > 0 {
			version = version[:u]
		}
	}
	name = npmNameFromPathSegments(nameSegs)
	if name == "" || !npmRegistryVersionRe.MatchString(version) {
		return "", ""
	}
	return name, version
}

// pnpmV5PeerSuffixed reports a v5 version segment with a peer suffix
// ("18.2.0_react@18.2.0"): a version, then '_' before any '@'.
func pnpmV5PeerSuffixed(seg string) bool {
	u := strings.IndexByte(seg, '_')
	at := strings.IndexByte(seg, '@')
	return u > 0 && at > u && npmRegistryVersionRe.MatchString(seg[:u])
}

// npmNameFromPathSegments takes the path segments that precede a version
// and returns the package name: "@scope/name" when the last two segments
// are a scope and a name, otherwise the last segment (an unscoped name
// never contains '/', so anything before it is a registry host). A
// segment with ':' is a reference (file:, link:), not a name.
func npmNameFromPathSegments(segs []string) string {
	n := len(segs)
	if n == 0 || segs[n-1] == "" || strings.HasPrefix(segs[n-1], "@") || strings.Contains(segs[n-1], ":") {
		return ""
	}
	if n >= 2 && len(segs[n-2]) > 1 && strings.HasPrefix(segs[n-2], "@") {
		return segs[n-2] + "/" + segs[n-1]
	}
	return segs[n-1]
}

// npmRegistryVersionRe matches the start of a registry version
// (major.minor…). Git commits, tarball file names and path references do
// not match.
var npmRegistryVersionRe = regexp.MustCompile(`^\d+\.\d+`)

// npmTarballRe reads a registry tarball URL's package path (the segments
// before "/-/", a scope's "/" possibly encoded as %2f) and its file-name
// stem (".../@s/utils/-/utils-2.4.2.tgz" → "@s/utils", "utils-2.4.2").
var npmTarballRe = regexp.MustCompile(`/((?:@[^/]+(?:/|%2[fF]))?[^/@]+)/-/([^/]+)\.tgz$`)

// npmSemverRe is a whole semver version (prerelease and build metadata
// allowed): what remains of a tarball stem after "<name>-".
var npmSemverRe = regexp.MustCompile(`^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$`)

// npmLockVersion is the ONE reading (SR-17) of an npm lockfile's version
// field: a dependency installed from a registry tarball URL is locked with
// the URL as its version (package-lock.json v1 and v3, yarn.lock v1 and
// berry, bun.lock), and its version is the tarball's file name
// (v0.29.71: the URL became the purl's version — the 2026-09-28 log's
// malformed npm purls). The tarball must be the package's own (whole-branch
// review C3, fix review V1): the package path in the URL equals name, and
// the file name is its unscoped name, "-", then a whole version — a package
// installed from another package's tarball (another scope's, or a name that
// merely shares the stem) is not that version of itself (SR-6). Any other
// value is returned unchanged, and the wire gate drops it.
func npmLockVersion(name, v string) string {
	pkg, file, ok := npmTarballPackage(v)
	if !ok || name == "" || pkg != name {
		return v
	}
	unscoped := name
	if i := strings.LastIndexByte(name, '/'); i >= 0 {
		unscoped = name[i+1:]
	}
	if rest, ok := strings.CutPrefix(file, unscoped+"-"); ok && npmSemverRe.MatchString(rest) {
		return rest
	}
	return v
}

// npmTarballPackage reads a registry tarball's address
// ("<registry>/<name>/-/<file>.tgz", npmTarballRe): the package in its path,
// with a scope's "/" decoded, and the file's name without ".tgz". ok is false
// for any other text.
func npmTarballPackage(address string) (name, file string, ok bool) {
	m := npmTarballRe.FindStringSubmatch(address)
	if m == nil {
		return "", "", false
	}
	return strings.NewReplacer("%2f", "/", "%2F", "/").Replace(m[1]), m[2], true
}

// parseBunLock handles Bun ≥1.2's TEXT lockfile (bun.lock) — JSONC:
// JSON with comments and trailing commas. The binary bun.lockb is
// detect-only (see the roster). Direct deps come from the root
// workspace's dependencies/devDependencies.
func parseBunLock(data []byte) (parsedLockfileData, error) {
	cleaned := stripJSONC(data)
	var doc struct {
		Workspaces map[string]struct {
			Dependencies    map[string]string `json:"dependencies"`
			DevDependencies map[string]string `json:"devDependencies"`
		} `json:"workspaces"`
		Packages map[string]json.RawMessage `json:"packages"`
	}
	if err := json.Unmarshal(cleaned, &doc); err != nil {
		return parsedLockfileData{}, err
	}

	directNames := map[string]bool{}
	for _, ws := range doc.Workspaces {
		for name := range ws.Dependencies {
			directNames[name] = true
		}
		for name := range ws.DevDependencies {
			directNames[name] = true
		}
	}

	var out parsedLockfileData
	for installName, raw := range doc.Packages {
		// Each value is a tuple array whose first element is
		// "name@version"; tuple[2] (when present) carries the entry's own
		// dependencies map (v0.27.133 C2 — previously decoded as
		// RawMessage and discarded).
		var tuple []json.RawMessage
		if err := json.Unmarshal(raw, &tuple); err != nil || len(tuple) == 0 {
			continue
		}
		var spec string
		if err := json.Unmarshal(tuple[0], &spec); err != nil {
			continue
		}
		name, version, ok := manifest.SplitNPMSpec(spec)
		if !ok {
			continue
		}
		// A package fetched by tarball URL carries its version in the file
		// name; any other non-registry reference (file:, link:, git) has no
		// registry version and is skipped.
		version = npmLockVersion(name, version)
		if !npmRegistryVersionRe.MatchString(version) {
			continue
		}
		out.Entries = append(out.Entries, LockfileEntry{
			Name:    name,
			Version: version,
			Direct:  directNames[installName],
		})
		if len(tuple) > 2 {
			var meta struct {
				Dependencies         map[string]string `json:"dependencies"`
				OptionalDependencies map[string]string `json:"optionalDependencies"`
			}
			if err := json.Unmarshal(tuple[2], &meta); err == nil {
				for child, constraint := range meta.Dependencies {
					out.Edges = append(out.Edges, LockfileEdge{ParentName: name, ParentVersion: version, ChildName: child, Constraint: constraint})
				}
				for child, constraint := range meta.OptionalDependencies {
					out.Edges = append(out.Edges, LockfileEdge{ParentName: name, ParentVersion: version, ChildName: child, Constraint: constraint})
				}
			}
		}
	}
	out.DirectKnown = true
	return out, nil
}

// stripJSONC removes // and /* */ comments plus trailing commas so
// bun.lock parses with encoding/json. String-aware: comment markers
// inside quoted strings are preserved.
func stripJSONC(data []byte) []byte {
	var out []byte
	inString := false
	escaped := false
	for i := 0; i < len(data); i++ {
		c := data[i]
		if inString {
			out = append(out, c)
			if escaped {
				escaped = false
			} else if c == '\\' {
				escaped = true
			} else if c == '"' {
				inString = false
			}
			continue
		}
		switch {
		case c == '"':
			inString = true
			out = append(out, c)
		case c == '/' && i+1 < len(data) && data[i+1] == '/':
			for i < len(data) && data[i] != '\n' {
				i++
			}
			if i < len(data) {
				out = append(out, '\n')
			}
		case c == '/' && i+1 < len(data) && data[i+1] == '*':
			i += 2
			for i+1 < len(data) && !(data[i] == '*' && data[i+1] == '/') {
				i++
			}
			i++ // skip the trailing '/'
		default:
			out = append(out, c)
		}
	}
	// Trailing commas: ",  }" / ",\n]" → "}" / "]".
	trailing := regexp.MustCompile(`,\s*([}\]])`)
	return trailing.ReplaceAll(out, []byte("$1"))
}
