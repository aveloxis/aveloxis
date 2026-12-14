// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// Version catalogues as Gradle 9.9.1 builds them
// (dependency-management org/gradle/api/internal/catalog/
// DefaultVersionCatalogBuilder.java): the aliases it accepts, and the
// catalogues a settings file writes with its DSL (version, library, bundle,
// from), read as the TOML file would be.

// gradleAliasPattern is DependenciesModelHelper.ALIAS_REGEX (core
// org/gradle/api/internal/catalog/parser/DependenciesModelHelper.java 21).
var gradleAliasPattern = regexp.MustCompile(`^[a-z]([a-zA-Z0-9_.\-])+$`)

// errGradleCatalogueRefused: a catalogue Gradle refuses (an alias it does
// not accept; a .toml file that declares a key or a table twice, which its
// TOML parser refuses: Gradle 9.9.1, "kx previously defined", "libraries
// previously defined", Q5 and Q17 of whole-chunk review round 6); the build
// does not run.
var errGradleCatalogueRefused = errors.New("a version catalogue has an alias Gradle refuses (DefaultVersionCatalogBuilder.validateAlias), or a key or a table its file declares twice: the build does not run, and nothing is taken from it")

// errGradleCatalogueUnread: the build file names a catalogue Gradle makes
// an extension of every project (one the settings create, or the default
// catalogue under the name the settings give it) that this reader did not
// read, and that nothing answers before (whole-chunk review round 3,
// G3-F5): what it names is not known, so nothing is taken from the file
// (SR-5), rather than an ancestor's property, or nothing, in its place.
// Each of the others below is one of it (errors.Is), said in its own words
// (whole-chunk review round 6, R6-D5: this one's reason was given for
// every case).
var errGradleCatalogueUnread = errors.New("the build file names a version catalogue the settings make that was not read (a form of its settings block this reader does not read); nothing was taken from the build file")

// gCatUnreadError is an errGradleCatalogueUnread with a reason of its own.
type gCatUnreadError struct{ msg string }

func (e *gCatUnreadError) Error() string        { return e.msg }
func (e *gCatUnreadError) Is(target error) bool { return target == errGradleCatalogueUnread }

// errGradleCatalogueNameUnknown: the settings give the default catalogue a
// name the reader cannot read (defaultUnknown), and the build file names a
// catalogue that may be it, or one whose reading depends on whether it is
// (applyDefaultName, addCreated, catalogueMaybe).
var errGradleCatalogueNameUnknown error = &gCatUnreadError{"the build file names a version catalogue that may be the default one, whose name the settings give in a form this reader does not read (defaultLibrariesExtensionName); what it names is not known, and nothing was taken from the build file"}

// errGradleCatalogueBlockRefused: the build file names a catalogue the
// settings make that Gradle refuses as it builds it (a bundle that names no
// library, a version reference to no version, an entry replaced before the
// version it refers to is declared, a name created twice).
var errGradleCatalogueBlockRefused error = &gCatUnreadError{"the build file names a version catalogue the settings make that Gradle refuses as it builds it (a reference to no entry, an entry replaced before the version it refers to is declared, a name created twice); nothing was taken from the build file"}

// errGradleCatalogueFormUnread: the build file names a catalogue whose
// TOML is in a form Gradle reads and this reader does not
// (gradleTOMLUnread: an escape, a multi-line string, a table under a
// section or a quoted one; whole-branch review of 0.29.315-0.29.321, round
// 3, M-3, M-5).
var errGradleCatalogueFormUnread error = &gCatUnreadError{"the build file names a version catalogue written in a TOML form this reader does not read (an escape or a multi-line string, a table under a section or a quoted one); nothing was taken from the build file"}

// errGradleCatalogueFileNotGradles: the build file names the default
// catalogue under the name the settings give it, beside a
// gradle/<name>.versions.toml the reader holds under that name, which is
// not the catalogue Gradle makes.
var errGradleCatalogueFileNotGradles error = &gCatUnreadError{"the build file names the default version catalogue under the name the settings give it, which a catalogue file of that name, not the one Gradle makes, also has here; nothing was taken from the build file"}

// errGradleCatalogueLate: the build file names an imported catalogue in a
// closure Gradle runs at a time the reader cannot place (plugins.withId and
// the like), where a property of the same name that an ancestor holds
// answers instead if the closure runs before the project is evaluated
// (whole-chunk review round 4, G4-1): which one names the dependency is not
// known, so nothing is taken from the file.
var errGradleCatalogueLate = errors.New("the build file names a version catalogue in a closure Gradle runs later, where a property of the same name that a parent project holds may answer instead; nothing was taken from the build file")

// errGradleCatalogueLateUnmodelled: as errGradleCatalogueLate, where what
// may answer instead is a property of the catalogue's name that a write
// the reader does not model may set on a parent project (gEval.suspect;
// whole-chunk review round 5, G5-2).
var errGradleCatalogueLateUnmodelled = errors.New("the build file names a version catalogue in a closure Gradle runs later, where a property of the same name that a parent project's script may set, by a write this reader does not read, may answer instead; nothing was taken from the build file")

// errGradleCatalogueUnresolved: the build file names, as a dependency, a
// name of a catalogue's form the reader cannot resolve: through a receiver
// it does not know (a closure's parameter inside a closure of another
// object: p.libs.x in p.afterEvaluate { }), held by a local or property
// whose value it does not read (a loop's element, a closure's parameter).
// What it names is not known (whole-chunk review round 4, G4-5, G4-6: no
// row, in silence), so nothing is taken from the file. An entry no
// catalogue has names nothing, and is no failure (Gradle fails on it;
// round 5, I9: this said otherwise).
var errGradleCatalogueUnresolved = errors.New("the build file names, as a dependency, a version catalogue's entry this reader cannot resolve (through an object it does not know, or held by a value it does not read); nothing was taken from the build file")

// errGradleDependencyUnread: the build file declares a dependency through
// a value this reader does not read (a local or an extra property whose
// value it does not know, a loop, a closure's parameter, an expression
// over a catalogue's entry, a string that interpolates one where its group
// or name stands, a closure's it where the closure names its parameter):
// what the dependency is is not known, so nothing is taken from the file
// (whole-chunk review round 5, G5-6, G5-7: no row, in silence). A value
// that can hold no external coordinate (the repository's own project or
// files) is none of these (round 6, G6-1).
var errGradleDependencyUnread = errors.New("the build file declares a dependency through a value this reader does not read (a variable, a loop's element, an expression, a closure's it); nothing was taken from the build file")

// gradleCatalogueName is the form of a catalogue's name
// (DefaultVersionCatalogBuilderContainer.VALID_EXTENSION_NAME, Gradle
// 9.9.1).
var gradleCatalogueName = regexp.MustCompile(`^[a-z][a-zA-Z0-9]+$`)

// gradleAliasAccepted is validateAlias, then for a library, bundle or plugin
// validateNormalizedAlias (DefaultVersionCatalogBuilder 331-334, 386-418,
// 465-470): the pattern; the alias normalized ([_.-] to '.', AliasNormalizer)
// is not "extensions" or "convention", has no part "class", and a library's
// does not start with bundles, versions or plugins.
func gradleAliasAccepted(kind, alias string) bool {
	if !gradleAliasPattern.MatchString(alias) {
		return false
	}
	if kind == "versions" {
		return true
	}
	n := gradleAccessor(alias)
	if n == "extensions" || n == "convention" {
		return false
	}
	for _, part := range strings.Split(n, ".") {
		if part == "class" {
			return false
		}
	}
	if kind == "libraries" {
		for _, p := range []string{"bundles", "versions", "plugins"} {
			if n == p || strings.HasPrefix(n, p+".") {
				return false
			}
		}
	}
	return true
}

// gradleCatalogueVerdict is gradleTOMLRead's verdict on a TOML catalogue,
// refused besides when Gradle refuses an alias (gradleAliasAccepted) or a
// value (gradleCatalogueValueAccepted). A form the reader does not read
// outranks a refusal of an alias or a value: an escaped key is not refused
// for its backslash (f08: Gradle reads "f\u006fo" as foo).
func gradleCatalogueVerdict(content string) gradleTOMLVerdict {
	sections, verdict := gradleTOMLRead(content)
	if verdict != gradleTOMLReadable {
		return verdict
	}
	for _, kind := range []string{"versions", "libraries", "bundles", "plugins"} {
		for alias, raw := range sections[kind] {
			// A dotted key (foo.module = ..) is a field of a table, not
			// the entry's value: its value is not checked as one (spock's
			// junit-jupiter.module = "g:a"; Gradle 9.9.3 reads the form,
			// WB/r3-M t05).
			if !gradleAliasAccepted(kind, alias) || !strings.Contains(alias, ".") && !gradleCatalogueValueAccepted(kind, raw) {
				return gradleTOMLRefused
			}
		}
	}
	return gradleTOMLReadable
}

// gradleCatalogueValueAccepted: Gradle 9.9.3 takes the raw value of an
// entry of the section kind (whole-branch review of 0.29.315-0.29.321,
// round 3, M-4; WB/r3-M t10b, t14, t26; WB/fix7/fx/oracle-f7.txt f01-f04,
// f12, f12b, f14, oracle-f7b.txt f30, oracle-f7c.txt f31-f33): a bundle is
// an array ("Unexpected type for bundle"); a version, a library or a
// plugin is a string or a table ("expected a version as a String or a
// table", "Alias definition ... is invalid"); a library's string is
// group:name:version, the version not empty ("not a valid dependency
// notation", "only supports 'group:artifact:version'", "Version for 'foo'
// must not be empty"; the settings' library(alias, "g:a") is refused alike,
// f31, f32), a plugin's id:version ("not a valid plugin notation": exactly
// one ':' and the version not empty: "Empty version for plugin alias", u49b;
// whole-branch review round 4, P-1). Before this, "id:1.0:extra"
// gave the plugin at 1.0:extra, and "g:a:1.0:x" the library at 1.0.
func gradleCatalogueValueAccepted(kind, raw string) bool {
	if raw == "" {
		return false
	}
	if kind == "bundles" {
		return raw[0] == '['
	}
	if raw[0] != '"' && raw[0] != '\'' && raw[0] != '{' {
		return false
	}
	s, plain := gradleTOMLString(raw)
	switch {
	case !plain:
	case kind == "libraries":
		return strings.Count(s, ":") == 2 && !strings.HasSuffix(s, ":")
	case kind == "plugins":
		return strings.Count(s, ":") == 1 && !strings.HasSuffix(s, ":")
	}
	return true
}

// addCatalogue adds one catalogue, named name, to the build's: its text
// content, from path (a file, or the settings file that writes it). One
// Gradle refuses breaks the build; one in a form the reader does not read
// is noted unread (a build file that names it is not read).
func (e *gEval) addCatalogue(name, content, path string) {
	switch gradleCatalogueVerdict(content) {
	case gradleTOMLRefused:
		e.broken = errGradleCatalogueRefused
		return
	case gradleTOMLUnread:
		e.noteCatalogueUnread(name, path, errGradleCatalogueFormUnread)
		return
	}
	vars, libs := readGradleCatalogue(name, content)
	if e.catalogues == nil {
		e.catalogues = map[string]bool{}
	}
	e.catalogues[name] = true
	for k, v := range vars {
		e.staticVars[k] = v
	}
	if len(libs) > 0 {
		e.libs = &gradleLibs{own: libs, parent: e.libs}
	}
}

// markImported notes that the catalogue name is one Gradle imports: an
// extension of every project (gEval.imported).
func (e *gEval) markImported(name string) {
	if e.imported == nil {
		e.imported = map[string]bool{}
	}
	e.imported[name] = true
}

// settingsCatalogues reads dependencyResolutionManagement { versionCatalogs
// { name { ... } } } (and create("name") { ... }, register too) of lo..hi of
// the settings file, and the dotted forms (versionCatalogs.create("name")
// { ... } in the block, dependencyResolutionManagement.versionCatalogs
// ... outside it; whole-chunk review round 3, G3-F5: they were not read,
// and an ancestor's property answered for the catalogue): version(alias,
// v), library(alias, group, name) with .version(v), .versionRef(ref) or
// .withoutVersion(), library(alias, "g:a:v"), bundle(alias, [aliases]),
// from(files("x.toml")), each with or without parentheses. Each catalogue
// is written out as the TOML file that says the same and read by
// readGradleCatalogue. A statement in a catalogue block that is not one of
// these leaves that catalogue unread: a build file that names it is not
// read (catUnread; SR-5). defaultLibrariesExtensionName is read too
// (applyDefaultName).
func (s *gSettingsEval) settingsCatalogues(lo, hi int, poison bool) {
	toks := s.x.toks
	for i := lo; i < hi; i++ {
		t := toks[i]
		if t.kind != 'i' {
			continue
		}
		h := strings.TrimPrefix(strings.TrimPrefix(t.text, "settings."), "dependencyResolutionManagement.")
		switch {
		case gradleDefaultNameWord(h):
			s.defaultLibrariesName(i, poison)
		case h == "versionCatalogs" && i+1 < hi && toks[i+1].text == "{":
			end := s.e.blockEnd(s.path, i+1)
			for j := i + 2; j < end-1; j++ {
				switch {
				case toks[j].kind == 'i' && gradleDefaultNameWord(toks[j].text):
					// Inside versionCatalogs { }, the name resolves to the
					// enclosing block's (Gradle 9.9.1: C11 of round 5).
					s.defaultLibrariesName(j, poison)
				case toks[j].kind == 'i' && j+1 < end && toks[j+1].text == "{":
					j = s.settingsCatalogue(toks[j].text, j+1, poison, false) - 1
				case toks[j].kind == 'i' && (toks[j].text == "create" || toks[j].text == "register") && j+4 < end && toks[j+1].text == "(" &&
					toks[j+2].kind == 's' && toks[j+3].text == ")" && toks[j+4].text == "{":
					j = s.settingsCatalogue(toks[j+2].text, j+4, poison, true) - 1
				case toks[j].kind == 'i' && gradleCatalogueMaker[toks[j].text] && j+2 < end && toks[j+1].text == "(" && toks[j+2].kind == 's':
					// A form of making one the reader does not read
					// (maybeCreate('t').library(..), create('t', { .. })):
					// a catalogue of that name, not read (G5-6: X3, X10).
					s.e.noteCatalogueUnread(toks[j+2].text, s.path, errGradleCatalogueUnread)
				}
			}
			i = end - 1
		case (h == "versionCatalogs.create" || h == "versionCatalogs.register") && i+4 < hi && toks[i+1].text == "(" &&
			toks[i+2].kind == 's' && toks[i+3].text == ")" && toks[i+4].text == "{":
			i = s.settingsCatalogue(toks[i+2].text, i+4, poison, true) - 1
		case strings.HasPrefix(h, "versionCatalogs.") && gradleCatalogueMaker[strings.TrimPrefix(h, "versionCatalogs.")] && i+2 < hi && toks[i+1].text == "(" && toks[i+2].kind == 's':
			s.e.noteCatalogueUnread(toks[i+2].text, s.path, errGradleCatalogueUnread)
		}
	}
}

// gradleCatalogueMaker are the container's methods that make a catalogue
// by name (create, register, maybeCreate).
var gradleCatalogueMaker = map[string]bool{"create": true, "register": true, "maybeCreate": true}

// gradleDefaultNameWord: the statement's word sets the default
// catalogue's name: defaultLibrariesExtensionName = .., or its Property's
// .set(..), .value(..) (set, and the property answered) or .convention(..)
// (the value when none is set; defaultLibrariesName).
func gradleDefaultNameWord(h string) bool {
	switch h {
	case "defaultLibrariesExtensionName", "defaultLibrariesExtensionName.set", "defaultLibrariesExtensionName.value", "defaultLibrariesExtensionName.convention":
		return true
	}
	return false
}

// settingsCatalogue reads the catalogue name whose block opens at open,
// and answers the index after the block. What it reads is kept, and added
// to the build's catalogues once the settings are read (applyDefaultName):
// whether it is the default catalogue, which the file is added to, is
// known only then.
//
// A name seen again (two blocks of one name, M15, M16; create('x') { }
// then x { }, M17) is the one catalogue Gradle builds from both, in the
// order they run (whole-chunk review round 6, G6-2: the second block
// replaced the first, and an entry only the first declared was lost):
// each block's statements are added to the name's (gCreatedCatalogue.
// entries), and finish builds them as Gradle does. creates: the block is
// create('x') or register('x'), which Gradle refuses for a name it holds
// already (Q10: "Cannot add a VersionCatalogBuilder with name 'x' ... that
// name already exists"); the catalogue is then not read. poison: the block
// is read under a condition the reader does not decide (finish: the
// catalogue is then not read, whatever the block declares).
func (s *gSettingsEval) settingsCatalogue(name string, open int, poison, creates bool) int {
	// The settings create it: an extension of every project, read or not
	// (gEval.imported).
	s.e.markImported(name)
	if s.created == nil {
		s.created = map[string]*gCreatedCatalogue{}
	}
	close := s.e.blockEnd(s.path, open)
	cat := s.created[name]
	if cat == nil {
		cat = &gCreatedCatalogue{}
		s.created[name] = cat
	} else if creates {
		cat.refused = true
	}
	entries, content, from, ok := s.catalogueBlock(open+1, close-1)
	switch {
	case !ok:
		cat.unread = true
	case from:
		cat.froms++
		cat.fromContent = content
	}
	if poison && (from || len(entries) > 0) {
		cat.poisoned = true
	}
	cat.entries = append(cat.entries, entries...)
	switch {
	case cat.refused:
		s.e.noteCatalogueUnread(name, s.path, errGradleCatalogueBlockRefused)
	case cat.unread:
		s.e.noteCatalogueUnread(name, s.path, errGradleCatalogueUnread)
	}
	return close
}

// gCreatedCatalogue is a catalogue the settings create: the statements of
// its blocks, in the order Gradle runs them (entries), and the file a
// from() names (fromContent; froms: how many from() calls). unread: a
// block in a form the reader does not read; refused: Gradle refuses it;
// poisoned: a block that declares something is read under a condition the
// reader does not decide.
// finish makes of them the TOML file that says the same (toml, read; from:
// the file a from() names alone), and what its bundles and plugins refer
// to (refs), which Gradle checks against the catalogue as built (with the
// default file when it is the default catalogue).
type gCreatedCatalogue struct {
	entries         []gCatEntry
	fromContent     string
	froms           int
	unread, refused bool
	poisoned        bool
	finished        bool
	toml            string
	read, from      bool
	refs            gCatalogueRefs
	// kept are the entries finish keeps, by kind and normalized alias;
	// versions the block's own versions (normalized).
	kept     map[string]map[string]gCatEntry
	versions map[string]bool
}

// gCatEntry is one statement of a catalogue's settings block: its section
// (versions, libraries, bundles, plugins), its alias as written, its value
// as the TOML file would write it, the version a library or a plugin
// refers to (ref), and a bundle's members.
type gCatEntry struct {
	kind, alias, value, ref string
	members                 []string
}

// finish builds the catalogue c's blocks as Gradle 9.9.1's
// DefaultVersionCatalogBuilder does, once, each entry charged to the work
// bound: a version declared twice (aliases normalized) keeps the first
// (Q9, Q27, Q28, Q29, Q30); a library, a bundle or a plugin declared twice
// keeps the last (Q1, Q2, Q13, Q25), and the one it replaces is resolved
// then: a version reference not declared by that time refuses the
// catalogue (Q19, Q20, Q26; Q18 builds). A from() with any other statement
// of the catalogue builds both (Q3, Q4, Q11), which the reader does not
// model, and two of them Gradle refuses: not read either way.
//
// A block read under a condition the reader does not decide (poisoned) may
// or may not run, and what the catalogue declares differs between the two
// wherever the block touches what stands without it: an entry of the same
// alias (whole-chunk review round 6), and, beside the default file, a
// version the block replaces (whole-branch review of 0.29.315-0.29.321,
// round 3, M-2: version('xv', '2.0') under if (System.getenv(..)) beside
// the file's xv = "1.0" gave 2.0 to the library and the plugin that refer
// to it; Gradle 9.9.3 declares 1.0, WB/r3-M/out-m6v w_ver_lib,
// w_ver_plugin, and 2.0 when the condition holds). The catalogue is not
// read, whatever the block declares: the simpler rule, which no real tree
// meets (WB/fix7, the 64-tree diff).
func (cat *gCreatedCatalogue) finish(e *gEval) {
	if cat.finished {
		return
	}
	cat.finished = true
	if cat.unread || cat.refused {
		return
	}
	if cat.poisoned {
		cat.unread = true
		return
	}
	if cat.froms > 0 {
		if cat.froms > 1 || len(cat.entries) > 0 {
			cat.unread = true
			return
		}
		cat.toml, cat.read, cat.from = cat.fromContent, true, true
		return
	}
	kinds := []string{"versions", "libraries", "bundles", "plugins"}
	cat.kept = map[string]map[string]gCatEntry{}
	for _, k := range kinds {
		cat.kept[k] = map[string]gCatEntry{}
	}
	cat.versions = map[string]bool{}
	for _, en := range cat.entries {
		e.charge(1 + len(en.alias) + len(en.members))
		key := gradleAccessor(en.alias)
		prev, seen := cat.kept[en.kind][key]
		if en.kind == "versions" {
			if !seen {
				cat.kept["versions"][key] = en
				cat.versions[key] = true
			}
			continue
		}
		if seen && prev.ref != "" && !cat.versions[gradleAccessor(prev.ref)] {
			cat.refused = true
			return
		}
		cat.kept[en.kind][key] = en
	}
	var out strings.Builder
	for _, k := range kinds {
		lines := make([]string, 0, len(cat.kept[k]))
		for _, en := range cat.kept[k] {
			lines = append(lines, strconv.Quote(en.alias)+" = "+en.value)
			switch {
			case k == "bundles":
				cat.refs.members = append(cat.refs.members, en.members...)
			case k == "plugins" && en.ref != "":
				cat.refs.versions = append(cat.refs.versions, en.ref)
			}
		}
		sort.Strings(lines)
		out.WriteString("[" + k + "]\n")
		for _, l := range lines {
			out.WriteString(l + "\n")
		}
	}
	cat.toml, cat.read = out.String(), true
}

// gCatalogueRefs are a settings block's references: its bundles' members
// (each a library's alias) and its plugins' version references.
type gCatalogueRefs struct {
	members, versions []string
}

// resolvedIn: every reference names an alias of toml (normalized,
// gradleAccessor): a library for a member, a version for a version
// reference. Gradle 9.9.1 refuses the catalogue otherwise ("declares a
// dependency on ... which doesn't exist", "version reference ... doesn't
// exist"). The catalogue's aliases are normalized once, each charged to
// the work bound, and each reference looked up (whole-chunk review round 6,
// G6-4: every alias was normalized again for each reference, uncharged:
// 20,000 libraries in 10 bundles took 22.5 s).
func (r gCatalogueRefs) resolvedIn(e *gEval, toml string) bool {
	if len(r.members) == 0 && len(r.versions) == 0 {
		return true
	}
	sections := gradleTOMLSections(toml)
	set := func(kind string) map[string]bool {
		out := make(map[string]bool, len(sections[kind]))
		for a := range sections[kind] {
			e.charge(1 + len(a))
			out[gradleAccessor(a)] = true
		}
		return out
	}
	libraries, versions := set("libraries"), set("versions")
	for _, m := range r.members {
		e.charge(1 + len(m))
		if !libraries[gradleAccessor(m)] {
			return false
		}
	}
	for _, v := range r.versions {
		e.charge(1 + len(v))
		if !versions[gradleAccessor(v)] {
			return false
		}
	}
	return true
}

// noteCatalogueUnread: the catalogue name is one Gradle has that the
// reader did not read (gEval.catUnread), for the reason why (one of
// errGradleCatalogueUnread's). A name noted again keeps its first reason
// (each is true of it).
func (e *gEval) noteCatalogueUnread(name, settings string, why error) {
	if e.catUnread == nil {
		e.catUnread, e.catWhy = map[string]string{}, map[string]error{}
	}
	if _, noted := e.catUnread[name]; !noted {
		e.catUnread[name], e.catWhy[name] = settings, why
	}
	e.markImported(name)
}

// defaultLibrariesName reads defaultLibrariesExtensionName = 'x' (or
// .set('x')) at toks[i]: the name Gradle gives the default catalogue. One
// the reader cannot read (not a literal, under a condition it does not
// decide) is not known ("").
func (s *gSettingsEval) defaultLibrariesName(i int, poison bool) {
	stmt, _ := s.stmt(i)
	name := ""
	var args []gradleTok
	switch {
	case len(stmt) >= 2 && stmt[1].kind == 'p' && stmt[1].text == "=":
		args = stmt[2:]
	case strings.HasSuffix(stmt[0].text, ".set") || strings.HasSuffix(stmt[0].text, ".value") || strings.HasSuffix(stmt[0].text, ".convention"):
		args = gradleUnparen(stmt[1:])
	}
	if !poison && len(args) == 1 && args[0].kind == 's' && !strings.Contains(args[0].text, "$") {
		name = args[0].text
	}
	if strings.HasSuffix(stmt[0].text, ".convention") {
		// The value when none is set, whatever the order (Gradle's
		// Property; X8 of round 5).
		s.conventionSet, s.conventionName = true, name
		return
	}
	s.defaultSet, s.defaultName = true, name
}

// applyDefaultName: Gradle makes its default catalogue
// (gradle/libs.versions.toml) under the name defaultLibrariesExtensionName
// gives (whole-chunk review round 3, G3-F2: libs was taken as imported
// whatever the name, and an ancestor's ext.libs, which answers in Gradle,
// did not). Then libs is no extension, unless the settings create a libs
// catalogue themselves, and the named one is the default catalogue, unless
// the settings create it. A gradle/<name>.versions.toml the reader holds
// under that name is not the one Gradle makes: a file that names it is
// not read (catUnread). The catalogues the settings create are added here
// (addCreated).
//
// A name the reader cannot read (not a literal, a provider, under a
// condition it does not decide) may be libs or any other (whole-chunk
// review round 4, G4-3: libs was taken as no extension then, and a root's
// ext.libs answered where Gradle gives the catalogue): libs stays an
// extension the reader did not read, so does every catalogue the reader
// holds from the gradle directory, and any name of a catalogue's form the
// default file has an entry for may be it (defaultUnknown,
// catalogueMaybe). A file that names one of them is not read. A catalogue
// the settings create may be the default one too: addCreated.
func (s *gSettingsEval) applyDefaultName() {
	e := s.e
	name, known := "libs", true
	switch {
	case s.defaultSet:
		name, known = s.defaultName, s.defaultName != ""
	case s.conventionSet:
		name, known = s.conventionName, s.conventionName != ""
	}
	if !e.defaultRead {
		// No gradle/libs.versions.toml: Gradle makes no default catalogue,
		// and libs was never imported (loadStatic) unless the settings
		// create it.
		name, known = "", true
	}
	if !known {
		e.defaultUnknown = s.path
		// libs (gradle/libs.versions.toml, read: defaultRead) among them.
		for c := range e.catalogues {
			e.noteCatalogueUnread(c, s.path, errGradleCatalogueNameUnknown)
		}
	}
	created := make([]string, 0, len(s.created))
	for c := range s.created {
		created = append(created, c)
	}
	sort.Strings(created)
	// The default file in a form the reader does not read (loadStatic
	// noted libs unread): a catalogue it is added to is not read either,
	// whatever survives of it in the merge (addCreated). Read once, charged.
	fileUnread := false
	if e.defaultRead && len(created) > 0 {
		e.charge(len(e.defaultCatalogue))
		_, v := gradleTOMLRead(e.defaultCatalogue)
		fileUnread = v != gradleTOMLReadable
	}
	for _, c := range created {
		s.created[c].finish(e)
		s.addCreated(c, name, known, fileUnread)
	}
	if !known || name == "" || name == "libs" {
		return
	}
	if s.created["libs"] == nil {
		delete(e.imported, "libs")
	}
	if s.created[name] != nil {
		return
	}
	if e.catalogues[name] {
		e.noteCatalogueUnread(name, s.path, errGradleCatalogueFileNotGradles)
		return
	}
	e.addCatalogue(name, e.defaultCatalogue, filepath.Join(e.root, "gradle", "libs.versions.toml"))
	e.markImported(name)
}

// addCreated adds the catalogue c the settings create, read (finish), to
// the build's, given the default catalogue's name (known: the reader read
// it; "" when there is no default catalogue).
//
// The default catalogue's name: Gradle adds gradle/libs.versions.toml to
// the catalogue the settings create under it (BuildTreePreparingProjects
// Preparer: findByName, then from), and a from() there is refused
// ("Multiple 'from' invocations"). Gradle 9.9.1 builds the two as one
// (gradleMergeDefault): an alias both declare is the block's for a
// version and the file's for a library or a bundle (C24, C2, C11c, C12,
// C13, D15, D15b; whole-chunk review round 5, G5-4: a block that shared
// any alias with the file was not read), and a bundle's members and a
// plugin's version reference are checked against the two together (C3,
// C3b, C4, CK10; G5-3: the block's alone were, and a catalogue Gradle
// builds was not read). The file's entry replaces the block's when the
// file is added, before the file's versions are: a library or a plugin of
// the block that the file replaces, with a version reference the block's
// own versions do not declare, refuses the catalogue, a reference only the
// file has among them ("version reference ... doesn't exist"; whole-chunk
// review round 6, G6-5: M2, N4, N5, N6 were read, where Gradle refuses
// them). A library the file does not replace finds the file's version
// (Q7).
//
// The name not known (defaultUnknown): c may be the default catalogue or
// not. What it declares is the same either way unless it shares a
// library's or a bundle's alias with the file (the file's then, or its
// own), a plugin the file replaces with a version reference its versions
// do not declare (refused then, G6-5), its bundles or plugins refer to an
// alias only the file has (built, or refused), or it is a from() (refused
// then): it is not read then (D2), and read otherwise (whole-chunk review
// round 5, D5-1, G5-5: every one was not read; D2b). A library's version
// reference to a version only the file has is the file's if c is the
// default catalogue, and Gradle refuses c otherwise: that library's row
// has no version, and says why (value_not_read; M19), the catalogue read.
// A name only the file has is c's if c is the default catalogue, and
// Gradle fails otherwise: a build file that names one is not read
// maybeDefault, maybeDefaultEntry).
//
// fileUnread: the default file is in a form the reader does not read
// (gradleTOMLUnread): a catalogue it is or may be added to is not read
// (whole-branch review of 0.29.315-0.29.321, round 3, M-3: the merge keeps
// only the file's four sections, and an escape in another one, or a
// section it does not read, would leave the merge read).
func (s *gSettingsEval) addCreated(c, name string, known, fileUnread bool) {
	e := s.e
	cat := s.created[c]
	switch {
	case cat.refused:
		e.noteCatalogueUnread(c, s.path, errGradleCatalogueBlockRefused)
		return
	case !cat.read:
		e.noteCatalogueUnread(c, s.path, errGradleCatalogueUnread)
		return
	}
	switch {
	case fileUnread && (!known || c == name):
		e.noteCatalogueUnread(c, s.path, errGradleCatalogueFormUnread)
	case known && c == name:
		if cat.from || cat.replacedUnresolved(e) {
			e.noteCatalogueUnread(c, s.path, errGradleCatalogueBlockRefused)
			return
		}
		merged := gradleMergeDefault(cat.toml, e.defaultCatalogue)
		if !cat.refs.resolvedIn(e, merged) {
			e.noteCatalogueUnread(c, s.path, errGradleCatalogueBlockRefused)
			return
		}
		e.dropCatalogue(c)
		e.addCatalogue(c, merged, s.path)
	case !known:
		if cat.from || cat.sharesDefault(e) || cat.replacedUnresolved(e) || !cat.refs.resolvedIn(e, cat.toml) {
			e.noteCatalogueUnread(c, s.path, errGradleCatalogueNameUnknown)
			return
		}
		e.replaceFileCatalogue(c)
		e.addCatalogue(c, cat.toml, s.path)
		if e.maybeDefault == nil {
			e.maybeDefault = map[string]bool{}
		}
		e.maybeDefault[c] = true
	default:
		if !cat.refs.resolvedIn(e, cat.toml) {
			e.noteCatalogueUnread(c, s.path, errGradleCatalogueBlockRefused)
			return
		}
		e.replaceFileCatalogue(c)
		e.addCatalogue(c, cat.toml, s.path)
	}
}

// replaceFileCatalogue: the settings create the catalogue c, and the reader
// holds a gradle/c.versions.toml under the same name (loadStatic), which
// Gradle does not import for it (the default file aside, only a from()
// names one): the file's versions and accessors are dropped before the
// block's are added (standing rule 2, whole-chunk review round 6, Q34: an
// entry only the file had answered for the block's catalogue, where Gradle
// fails "Could not get unknown property"). A file of that name the reader
// noted unread (gradleTOMLUnread) is no longer the catalogue's either: its
// mark goes (f10 of round 3's M-3: Gradle 9.9.3 declares the block's
// library, WB/fix7/fx/oracle-f7.txt).
func (e *gEval) replaceFileCatalogue(c string) {
	if e.catalogues[c] {
		e.dropCatalogue(c)
	}
	if e.catWhy[c] == errGradleCatalogueFormUnread && e.catUnread[c] == filepath.Join(e.root, "gradle", c+".versions.toml") {
		delete(e.catUnread, c)
		delete(e.catWhy, c)
	}
}

// sharesDefault: the block declares a library's or a bundle's alias the
// default file declares too (normalized): where the file is added to it,
// the entry is the file's (gradleMergeDefault). The file's aliases are
// normalized once for the build (defaultEntrySet), and each of the block's
// looked up, charged to the work bound (whole-chunk review round 6, G6-3:
// the file was read again for every catalogue the settings create,
// uncharged: 4,000 catalogues beside a file of 100,000 libraries took 74.8
// s). A version both declare is the block's either way, and a plugin is
// asked of replacedUnresolved.
func (cat *gCreatedCatalogue) sharesDefault(e *gEval) bool {
	set := e.defaultEntrySet()
	for key := range cat.kept["libraries"] {
		e.charge(1 + len(key))
		if set[key] {
			return true
		}
	}
	for key := range cat.kept["bundles"] {
		e.charge(1 + len(key))
		if set["bundles."+key] {
			return true
		}
	}
	return false
}

// replacedUnresolved: a library or a plugin of the block that the default
// file declares too (normalized), with a version reference the block's
// own versions do not declare: Gradle resolves it when the file's entry
// replaces it, before the file's versions are added, and refuses the
// catalogue (addCreated; G6-5).
func (cat *gCreatedCatalogue) replacedUnresolved(e *gEval) bool {
	set := e.defaultEntrySet()
	for _, kind := range []string{"libraries", "plugins"} {
		prefix := ""
		if kind == "plugins" {
			prefix = "plugins."
		}
		for key, en := range cat.kept[kind] {
			e.charge(1 + len(key))
			if en.ref != "" && set[prefix+key] && !cat.versions[gradleAccessor(en.ref)] {
				return true
			}
		}
	}
	return false
}

// dropCatalogue removes what the build holds for the catalogue name (its
// versions, its accessors), before the catalogue is added again as Gradle
// builds it: libs, read from the default file (loadStatic), is added again
// with the settings' block (addCreated). An entry the second reading
// leaves out (two aliases that normalize alike and disagree) must not be
// answered by the first.
func (e *gEval) dropCatalogue(name string) {
	prefix := name + "."
	for k := range e.staticVars {
		if strings.HasPrefix(k, prefix+"versions.") {
			delete(e.staticVars, k)
		}
	}
	for l := e.libs; l != nil; l = l.parent {
		for k := range l.own {
			if strings.HasPrefix(k, prefix) {
				delete(l.own, k)
			}
		}
	}
}

// gradleMergeDefault is the catalogue Gradle 9.9.1 builds from a settings
// block and the default file added to it, as one TOML file: the block's
// version where both declare an alias (normalized, gradleAccessor), the
// file's library, bundle or plugin where both declare one (oracle: C24,
// O1, O9, O11 for versions; C2, C12, O6, O7, O10, O15 for libraries; O2,
// O8 for bundles; O3 builds with both plugins). Within one of the two, two
// aliases that normalize alike are left to readGradleCatalogue, as they
// are for the file alone.
func gradleMergeDefault(block, file string) string {
	sb, sf := gradleTOMLSections(block), gradleTOMLSections(file)
	var out strings.Builder
	for _, kind := range []string{"versions", "libraries", "bundles", "plugins"} {
		// winner: the one whose alias stands; loser: its aliases that the
		// winner declares alike are left out.
		winner, loser := sf[kind], sb[kind]
		if kind == "versions" {
			winner, loser = sb[kind], sf[kind]
		}
		won := map[string]bool{}
		for a := range winner {
			won[gradleAccessor(a)] = true
		}
		var lines []string
		for a, v := range winner {
			lines = append(lines, strconv.Quote(a)+" = "+v)
		}
		for a, v := range loser {
			if !won[gradleAccessor(a)] {
				lines = append(lines, strconv.Quote(a)+" = "+v)
			}
		}
		sort.Strings(lines)
		out.WriteString("[" + kind + "]\n")
		for _, l := range lines {
			out.WriteString(l + "\n")
		}
	}
	return out.String()
}

// catalogueBlock reads the catalogue block lo..hi of the settings file, each
// statement as the TOML file that says the same would write it (entries,
// in order: finish builds them), or answers false when a statement is not
// one it reads (the catalogue is then not read: catUnread). A from() gives
// the file it names (content, from); whatever else the block holds is read
// too (finish: a from() beside another statement is not read; it was taken
// alone, and the rest of its block dropped, whole-chunk review round 6,
// Q4). A plugin (plugin(alias, id) with .version(v) or .versionRef(ref))
// is written to [plugins] for its alias to be checked as Gradle checks it;
// plugins are not dependencies (whole-chunk review round 4, G4-4: a
// catalogue that declared one was not read). A bundle's list is Groovy's
// [..] or Kotlin's listOf, mutableListOf or arrayListOf. What its bundles
// and plugins refer to is kept (a bundle's members, a plugin's ref):
// Gradle refuses a bundle member that is no library of the catalogue it
// builds, and a plugin's version reference to no version of it (Gradle
// 9.9.1, "declares a dependency on ... which doesn't exist", "version
// reference ... doesn't exist"), and that catalogue is the block with the
// default file for the default catalogue (addCreated).
func (s *gSettingsEval) catalogueBlock(lo, hi int) (entries []gCatEntry, content string, from, ok bool) {
	quote := func(v string) string { return strconv.Quote(v) }
	add := func(kind, alias, value, ref string, members []string) {
		entries = append(entries, gCatEntry{kind: kind, alias: alias, value: value, ref: ref, members: members})
	}
	for i := lo; i < hi; {
		if s.x.toks[i].kind == 'n' {
			i++
			continue
		}
		stmt, end := s.stmt(i)
		if end <= i {
			end = i + 1
		}
		i = end
		if len(stmt) < 2 || stmt[0].kind != 'i' {
			return nil, "", false, false
		}
		// name(args) .rest, or Groovy's call without parentheses: name args
		// (from files('x.toml'), version 'v', '1.0'; G3-F5).
		var argToks, rest []gradleTok
		if stmt[1].kind == 'p' && stmt[1].text == "(" {
			close := 1
			for depth := 0; close < len(stmt); close++ {
				if stmt[close].text == "(" {
					depth++
				} else if stmt[close].text == ")" {
					depth--
					if depth == 0 {
						break
					}
				}
			}
			if close >= len(stmt) {
				return nil, "", false, false
			}
			argToks, rest = stmt[2:close], stmt[close+1:]
		} else {
			argToks = stmt[1:]
		}
		var args, members []string
		for _, part := range gradleSplit(argToks) {
			if len(part) == 1 && part[0].kind == 's' && !strings.Contains(part[0].text, "$") {
				args = append(args, part[0].text)
				continue
			}
			if list, ok := gradleCatalogueList(part); ok && stmt[0].text == "bundle" {
				var names []string
				var elems [][]gradleTok
				if len(list) > 0 { // an empty list is read too (Gradle 9.9.1 reads it)
					elems = gradleSplit(list)
				}
				for _, el := range elems {
					if len(el) != 1 || el[0].kind != 's' {
						return nil, "", false, false
					}
					names = append(names, quote(el[0].text))
					members = append(members, el[0].text)
				}
				args = append(args, "["+strings.Join(names, ", ")+"]")
				continue
			}
			if stmt[0].text == "from" && len(part) == 4 && (part[0].text == "files" || part[0].text == "file") && part[2].kind == 's' {
				args = append(args, part[2].text)
				continue
			}
			return nil, "", false, false
		}
		switch {
		case stmt[0].text == "version" && len(args) == 2 && len(rest) == 0:
			add("versions", args[0], quote(args[1]), "", nil)
		case stmt[0].text == "library" && len(args) == 2 && len(rest) == 0:
			add("libraries", args[0], quote(args[1]), "", nil)
		case stmt[0].text == "plugin" && len(args) == 2 && len(rest) == 5 && rest[0].text == "." && rest[2].text == "(" && rest[3].kind == 's' && rest[4].text == ")" &&
			(rest[1].text == "version" || rest[1].text == "versionRef"):
			// plugin(alias, id).version(v) / .versionRef(ref). A plugin has
			// no withoutVersion (Gradle 9.9.1: "Could not find method
			// withoutVersion()"), and one left without either is not
			// finished: neither is read.
			entry, ref := "{ id = "+quote(args[1]), ""
			if rest[1].text == "versionRef" {
				entry += ", version.ref = " + quote(rest[3].text) + " }"
				ref = rest[3].text
			} else {
				entry += ", version = " + quote(rest[3].text) + " }"
			}
			add("plugins", args[0], entry, ref, nil)
		case stmt[0].text == "library" && len(args) == 3:
			entry, ref := "{ module = "+quote(args[1]+":"+args[2]), ""
			switch {
			case len(rest) == 5 && rest[0].text == "." && rest[1].text == "version" && rest[2].text == "(" && rest[3].kind == 's' && rest[4].text == ")":
				entry += ", version = " + quote(rest[3].text)
			case len(rest) == 5 && rest[0].text == "." && rest[1].text == "versionRef" && rest[2].text == "(" && rest[3].kind == 's' && rest[4].text == ")":
				entry += ", version.ref = " + quote(rest[3].text)
				ref = rest[3].text
			case len(rest) == 4 && rest[0].text == "." && rest[1].text == "withoutVersion":
			default:
				return nil, "", false, false
			}
			add("libraries", args[0], entry+" }", ref, nil)
		case stmt[0].text == "bundle" && len(args) == 2:
			add("bundles", args[0], args[1], "", members)
		case stmt[0].text == "from" && len(args) == 1:
			p := filepath.Join(s.e.root, filepath.FromSlash(args[0]))
			c, read := s.e.read(p)
			if !read {
				return nil, "", false, false
			}
			if from {
				// Two in one block: Gradle refuses them; not read either
				// way (finish).
				return nil, "", false, false
			}
			content, from = c, true
		default:
			return nil, "", false, false
		}
	}
	return entries, content, from, true
}

// gradleCatalogueList: part is a list of a bundle written as Groovy's
// [ .. ] or Kotlin's listOf( .. ), mutableListOf( .. ) or arrayListOf( .. )
// (Gradle 9.9.1 reads each): its elements' tokens.
func gradleCatalogueList(part []gradleTok) ([]gradleTok, bool) {
	n := len(part)
	switch {
	case n >= 2 && part[0].kind == 'p' && part[0].text == "[" && part[n-1].kind == 'p' && part[n-1].text == "]":
		return part[1 : n-1], true
	case n >= 3 && part[0].kind == 'i' && (part[0].text == "listOf" || part[0].text == "mutableListOf" || part[0].text == "arrayListOf") &&
		part[1].kind == 'p' && part[1].text == "(" && part[n-1].kind == 'p' && part[n-1].text == ")":
		return part[2 : n-1], true
	}
	return nil, false
}

// loadStatic reads what every project of the build can name besides its
// properties: the catalogues of the root's gradle directory (every
// *.versions.toml, under the name before the suffix: a known difference,
// Gradle imports libs.versions.toml alone unless the settings file names
// the others) and the constants of buildSrc's sources (object Versions {
// const val kotlin = "1.9" } is Versions.kotlin; read twice, so a constant
// built from one in a later file is settled).
func (e *gEval) loadStatic() {
	e.staticVars = map[string]string{}
	dir := filepath.Join(e.root, "gradle")
	if entries, _, ok := e.t.gradleList(dir); ok {
		for _, en := range entries {
			name, ok := strings.CutSuffix(en.Name(), ".versions.toml")
			if !ok || name == "" {
				continue
			}
			if content, ok := e.read(filepath.Join(dir, en.Name())); ok {
				e.addCatalogue(name, content, filepath.Join(dir, en.Name()))
				if name == "libs" {
					// Gradle imports libs.versions.toml by default, as libs
					// unless the settings name it otherwise
					// (applyDefaultName).
					e.markImported(name)
					e.defaultCatalogue, e.defaultRead = content, true
				}
			}
		}
	}
	src := filepath.Join(e.root, "buildSrc", "src")
	if !e.t.gradleDirInClone(filepath.Join(e.root, "buildSrc")) || !e.t.gradleDirInClone(src) {
		return
	}
	var files []string
	skipped := 0
	e.t.gradleWalk(src, func(p string, isDir bool, err error) error {
		if err != nil {
			// A directory of buildSrc that could not be listed: its
			// constants are not known, and neither is what names them
			// (whole-chunk review round 1, G-I6: it was skipped in
			// silence). The build is not read (run's mark).
			e.t.noteUnread(p, "could not be listed: "+err.Error())
			return nil
		}
		if isDir {
			return nil
		}
		switch filepath.Ext(p) {
		case ".kt", ".kts", ".groovy", ".java", ".gradle":
			if len(files) < gradleBuildSrcFiles {
				files = append(files, p)
			} else {
				skipped++
			}
		}
		return nil
	})
	if skipped > 0 && e.t.logger != nil {
		// The constants of the sources past the bound are not read: a
		// version written with one has none (value_not_read). Said, once
		// per build (G-I6).
		e.t.logger.Warn("a Gradle build's buildSrc has more sources than are read for its constants; the rest are not read",
			"dir", src, "read", gradleBuildSrcFiles, "not_read", skipped)
	}
	sort.Strings(files)
	for round := 0; round < 2; round++ {
		for _, p := range files {
			if content, ok := e.read(p); ok {
				for k, v := range gradleConstants(content, gradleLangOf(p), e.staticVars) {
					e.staticVars[k] = v
				}
			}
		}
	}
}

// gradleConstants are the names a source assigns once, read as syntax (the
// statement reader with no evaluation): a constant of an object is
// Object.name. known answers the names it reads; lang is the source's
// (gradleLangOf: a .kt source's comments nest).
func gradleConstants(content string, lang gradleLang, known map[string]string) map[string]string {
	toks := gradleTokens(content, lang)
	b := &gradleBuild{own: map[string]string{}, conflicted: map[string]bool{}, idx: newGradleIndex(toks), consts: known}
	b.walk(toks, false)
	out := make(map[string]string, len(b.own))
	for k, v := range b.own {
		if !b.conflicted[k] {
			out[k] = v
		}
	}
	return out
}
