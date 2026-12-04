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
// not accept); the build does not run.
var errGradleCatalogueRefused = errors.New("a version catalogue has an alias Gradle refuses (DefaultVersionCatalogBuilder.validateAlias): the build does not run, and nothing is taken from it")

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

// gradleCatalogueAccepted checks every alias of a TOML catalogue.
func gradleCatalogueAccepted(content string) bool {
	sections := gradleTOMLSections(content)
	for _, kind := range []string{"versions", "libraries", "bundles", "plugins"} {
		for alias := range sections[kind] {
			if !gradleAliasAccepted(kind, alias) {
				return false
			}
		}
	}
	return true
}

// addCatalogue adds one catalogue, named name, to the build's.
func (e *gEval) addCatalogue(name, content string) {
	if !gradleCatalogueAccepted(content) {
		e.broken = errGradleCatalogueRefused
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
// { name { ... } } } (and create("name") { ... }) of lo..hi of the settings
// file: version(alias, v), library(alias, group, name) with .version(v),
// .versionRef(ref) or .withoutVersion(), library(alias, "g:a:v"),
// bundle(alias, [aliases]), from(files("x.toml")). Each catalogue is written
// out as the TOML file that says the same and read by readGradleCatalogue.
// A statement in a catalogue block that is not one of these leaves that
// catalogue unread (its accessors name nothing).
func (s *gSettingsEval) settingsCatalogues(lo, hi int) {
	toks := s.x.toks
	for i := lo; i < hi; i++ {
		t := toks[i]
		if t.kind != 'i' || t.text != "versionCatalogs" || i+1 >= hi || toks[i+1].text != "{" {
			continue
		}
		end := s.e.blockEnd(s.path, i+1)
		for j := i + 2; j < end-1; j++ {
			name, open := "", -1
			switch {
			case toks[j].kind == 'i' && j+1 < end && toks[j+1].text == "{":
				name, open = toks[j].text, j+1
			case toks[j].kind == 'i' && (toks[j].text == "create" || toks[j].text == "register") && j+4 < end && toks[j+1].text == "(" &&
				toks[j+2].kind == 's' && toks[j+3].text == ")" && toks[j+4].text == "{":
				name, open = toks[j+2].text, j+4
			}
			if open < 0 {
				continue
			}
			// The settings create it: an extension of every project, read
			// or not (gEval.imported).
			s.e.markImported(name)
			close := s.e.blockEnd(s.path, open)
			if toml, ok := s.catalogueTOML(open+1, close-1); ok {
				s.e.addCatalogue(name, toml)
			}
			j = close - 1
		}
		i = end - 1
	}
}

func (s *gSettingsEval) catalogueTOML(lo, hi int) (string, bool) {
	var versions, libraries, bundles []string
	quote := func(v string) string { return strconv.Quote(v) }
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
		if len(stmt) < 3 || stmt[0].kind != 'i' || stmt[1].text != "(" {
			return "", false
		}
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
			return "", false
		}
		var args []string
		for _, part := range gradleSplit(stmt[2:close]) {
			if len(part) == 1 && part[0].kind == 's' && !strings.Contains(part[0].text, "$") {
				args = append(args, part[0].text)
				continue
			}
			if stmt[0].text == "bundle" && len(part) >= 2 && part[0].text == "[" {
				var names []string
				for _, el := range gradleSplit(part[1 : len(part)-1]) {
					if len(el) != 1 || el[0].kind != 's' {
						return "", false
					}
					names = append(names, quote(el[0].text))
				}
				args = append(args, "["+strings.Join(names, ", ")+"]")
				continue
			}
			if stmt[0].text == "from" && len(part) == 4 && (part[0].text == "files" || part[0].text == "file") && part[2].kind == 's' {
				args = append(args, part[2].text)
				continue
			}
			return "", false
		}
		rest := stmt[close+1:]
		switch {
		case stmt[0].text == "version" && len(args) == 2 && len(rest) == 0:
			versions = append(versions, quote(args[0])+" = "+quote(args[1]))
		case stmt[0].text == "library" && len(args) == 2 && len(rest) == 0:
			libraries = append(libraries, quote(args[0])+" = "+quote(args[1]))
		case stmt[0].text == "library" && len(args) == 3:
			entry := quote(args[0]) + " = { module = " + quote(args[1]+":"+args[2])
			switch {
			case len(rest) == 5 && rest[0].text == "." && rest[1].text == "version" && rest[2].text == "(" && rest[3].kind == 's' && rest[4].text == ")":
				entry += ", version = " + quote(rest[3].text)
			case len(rest) == 5 && rest[0].text == "." && rest[1].text == "versionRef" && rest[2].text == "(" && rest[3].kind == 's' && rest[4].text == ")":
				entry += ", version.ref = " + quote(rest[3].text)
			case len(rest) == 4 && rest[0].text == "." && rest[1].text == "withoutVersion":
			default:
				return "", false
			}
			libraries = append(libraries, entry+" }")
		case stmt[0].text == "bundle" && len(args) == 2:
			bundles = append(bundles, quote(args[0])+" = "+args[1])
		case stmt[0].text == "from" && len(args) == 1:
			p := filepath.Join(s.e.root, filepath.FromSlash(args[0]))
			content, ok := s.e.read(p)
			if !ok {
				return "", false
			}
			return content, true
		default:
			return "", false
		}
	}
	return "[versions]\n" + strings.Join(versions, "\n") + "\n[libraries]\n" + strings.Join(libraries, "\n") + "\n[bundles]\n" + strings.Join(bundles, "\n") + "\n", true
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
				e.addCatalogue(name, content)
				if name == "libs" {
					// Gradle imports libs.versions.toml by default.
					e.markImported(name)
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
				for k, v := range gradleConstants(content, e.staticVars) {
					e.staticVars[k] = v
				}
			}
		}
	}
}

// gradleConstants are the names a source assigns once, read as syntax (the
// statement reader with no evaluation): a constant of an object is
// Object.name. known answers the names it reads.
func gradleConstants(content string, known map[string]string) map[string]string {
	toks := gradleTokens(content)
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
