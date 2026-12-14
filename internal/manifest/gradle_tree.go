// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"log/slog"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The Gradle tree reader (v0.29.193; summary/70, 4.6). A build file's
// versions, and parts of its names, are often held elsewhere in the build:
// gradle.properties, settings.gradle, the build files above it, a file it
// applies, a version catalogue, constants in buildSrc. This reads those, in
// the clone only, and hands a build file's reader what they say. Nothing is
// run and nothing outside the clone is opened.

// Bounds on what one clone's tree may cost. A build has a handful of these
// files; a clone of fixtures can have thousands, and the reader is not owed
// to them.
const (
	// gradleApplyDepth bounds "apply from" inside an applied file.
	gradleApplyDepth = 8
	// gradleBuildSrcFiles bounds the source files read under one buildSrc.
	gradleBuildSrcFiles = 200
)

type gradleTree struct {
	// fs is the reader's way to the files of the clone (gradle_fs.go).
	fs     gFS
	root   string
	logger *slog.Logger
	// pom is the Maven tree of the same walk: a platform is a BOM, read and
	// obtained exactly as a pom's import is.
	pom *pomTree
	// repos are the repositories each Gradle file read declares, by its
	// path relative to the clone.
	repos map[string][]gradleRepo
	// unreadParts are the files that are larger than a build file is
	// (MaxBuildFileBytes), or could not be reached or read, and were not
	// read, in the order they were met
	// (noteUnread); unreadWarned the ones already said in the log.
	unreadParts  []string
	unreadWarned map[string]bool
	// opens counts the files opened, for tests: a count where a clock
	// cannot tell.
	opens int
	// evals are the builds the one-pass reader evaluated, by root
	// (gradle_eval.go).
	evals map[string]*gEval
	// isRoot keeps gradleIsBuildRoot's answer per directory.
	isRoot map[string]bool
}

// errGradleBuildPartUnread: a file the build file depends on is too large,
// or could not be reached or read (noteUnread says which, in the log).
var errGradleBuildPartUnread = errors.New("a file this build file depends on was not read (larger than a build file is, MaxBuildFileBytes, or it could not be reached or read); nothing was taken from the build file")

// noteUnread records that a file of the build was not read (too large, or
// it could not be reached or read), and says so in the log by name and
// why, once per file and walk.
func (t *gradleTree) noteUnread(path, why string) {
	t.unreadParts = append(t.unreadParts, path)
	if t.unreadWarned[path] {
		return
	}
	if t.unreadWarned == nil {
		t.unreadWarned = map[string]bool{}
	}
	t.unreadWarned[path] = true
	if t.logger != nil {
		t.logger.Warn("a file of the Gradle build was not read; the build files that depend on it are not read",
			"path", path, "why", why)
	}
}

func newGradleTree(root string, logger *slog.Logger) *gradleTree {
	return &gradleTree{root: filepath.Clean(root), logger: logger}
}

// gradleDeclared is the roster's reader for build.gradle and
// build.gradle.kts.
func gradleDeclared(w *Walk, path, _ string, _ Options) ([]model.LibyearDep, error) {
	return w.gradle.declared(path)
}

func (t *gradleTree) within(path string) bool {
	rel, err := filepath.Rel(t.root, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// declared reads the build file at path by Gradle's evaluation of its
// build (gradle_eval.go). An error: the file, or a file it depends on, could
// not be read, or the build asks more than one reading does.
func (t *gradleTree) declared(path string) ([]model.LibyearDep, error) {
	return t.gradleEvalDeclared(filepath.Clean(path))
}

// What the memo counts for the parts of a kept run that are not text: a
// link of the run (a gradleVars and its place), a reference to a script's
// path. And what each file read adds to the memo's allowance beyond its
// bytes: room for a link and a reference at every level of "apply from" a
// script can be nested at (it is part of its own run, of the run of the
// script that applies it, and so on up), so that a run of many small
// scripts, whose text is less than the links that stand for them, is kept.
// The memo is still bounded by what was read: by its bytes and the number
// of its files.
const ()

// gradleAccessor is the accessor of a catalogue alias: '-', '_' and '.'
// all separate its parts (androidx-core_ktx is androidx.core.ktx).
func gradleAccessor(alias string) string { return gradleAccessorDots.Replace(alias) }

var gradleAccessorDots = strings.NewReplacer("-", ".", "_", ".")

// readGradleCatalogue reads one version catalogue: its versions as
// variables named <name>.versions.<alias>, its libraries and bundles as
// accessors.
//
// Every alias is the alias as Gradle normalizes it (gradleAccessor,
// AliasNormalizer), and so is every reference to one: a version.ref and a
// bundle's members name the normalized alias (whole-chunk review round 1,
// G-F2: they were matched as written, and foo_ver did not find foo-ver).
// Two aliases of one section that normalize alike do not fail Gradle's
// build: it keeps one of the two, with a warning (DefaultVersionCatalogBuilder;
// whole-chunk review round 2, G2-4), by an order of its own and not the
// file's (round 3, G3-F1: Gradle 9.9.1 keeps foo-bar over foo_bar, and
// v-x over v_x, whichever comes first). Which one it kept is not this
// reader's to choose (G-F4: the map's order chose it): two versions that
// disagree are left out; two libraries of one coordinate keep their row
// with no version when they disagree, or when either has a version.ref:
// Gradle refuses that catalogue ("Undefined version reference") when the
// alias it drops has the ref, and builds it when the alias it keeps has it
// (V10, V10b, Y3, X2 build; X1, Y2 are refused). Declined (G3-F1): taking
// the ref's version, right when the kept alias has it, would be wrong
// where Gradle refuses, and which alias it drops is the order not
// modelled; the row stays without a version, and says why. Two libraries
// of different coordinates are left out, a bundle naming them not refused
// for it; two bundles keep their rows when they name the same libraries
// (in any order), and are left out otherwise. A reference to no
// version, and a bundle with a member that is no library, fail Gradle's
// build (InvalidUserDataException); what they declare has no version, and
// says why.
func readGradleCatalogue(name, content string) (vars map[string]string, libs map[string][]gradleDecl) {
	vars, libs = map[string]string{}, map[string][]gradleDecl{}
	sections := gradleTOMLSections(content)
	versions := map[string]string{} // by normalized alias
	clash := map[string]bool{}
	for alias, raw := range sections["versions"] {
		key := gradleAccessor(alias)
		v := gradleCatalogueVersion(gradleTOMLValue(raw, gradleCatalogueDepth))
		if prev, seen := versions[key]; seen && prev != v {
			clash[key] = true
		}
		versions[key] = v
	}
	for key := range clash {
		delete(versions, key)
	}
	for key, v := range versions {
		if v != "" {
			vars[name+".versions."+key] = v
		}
	}
	byAlias := map[string]gradleDecl{}
	from := map[string]string{} // the alias as written that byAlias keeps
	// clash: aliases that normalize alike and name two coordinates;
	// disagree: one coordinate with versions that differ; twice: any two
	// aliases that normalize alike; refd: an alias with a version.ref.
	clash = map[string]bool{}
	disagree, twice, refd := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for alias, raw := range sections["libraries"] {
		f := gradleTOMLValue(raw, gradleCatalogueDepth)
		var d gradleDecl
		if coord, plain := f[""]; plain { // alias = "g:a:v"
			parts := strings.Split(coord, ":")
			if len(parts) < 2 {
				continue
			}
			d.group, d.artifact = parts[0], parts[1]
			if len(parts) >= 3 {
				d.version = parts[2]
			}
			d.written = coord
		} else {
			d.group, d.artifact = f["group"], f["name"]
			if m := f["module"]; m != "" {
				d.group, d.artifact, _ = strings.Cut(m, ":")
			}
			d.written = d.group + ":" + d.artifact
			switch {
			case f["version.ref"] != "":
				v, ok := versions[gradleAccessor(f["version.ref"])]
				if d.version = v; !ok {
					d.reason = model.VersionReasonValueNotRead
				}
				d.written += ":${" + name + ".versions." + f["version.ref"] + "}"
			default:
				sub := map[string]string{}
				for key, v := range f {
					if key == "version" {
						sub[""] = v
					} else if rest, ok := strings.CutPrefix(key, "version."); ok {
						sub[rest] = v
					}
				}
				d.version = gradleCatalogueVersion(sub)
				if d.version != "" {
					d.written += ":" + d.version
				}
			}
		}
		if d.group == "" || d.artifact == "" {
			continue
		}
		if !gradleIsVersion(d.version) {
			d.version = ""
		}
		key := gradleAccessor(alias)
		refd[key] = refd[key] || f["version.ref"] != ""
		if prev, seen := byAlias[key]; seen {
			twice[key] = true
			switch {
			case prev.group != d.group || prev.artifact != d.artifact:
				clash[key] = true
			case gradleCatalogueSays(prev) != gradleCatalogueSays(d):
				disagree[key] = true
			}
			if from[key] < alias {
				continue // the first alias as written is kept, whatever the map's order
			}
		}
		byAlias[key], from[key] = d, alias
	}
	for key := range clash {
		delete(byAlias, key)
	}
	for key := range twice {
		if d, ok := byAlias[key]; ok && (disagree[key] || refd[key]) {
			// One coordinate, and which version Gradle kept is not known;
			// with a version.ref among them, whether Gradle builds the
			// catalogue at all is not known either (it refuses it when the
			// alias it drops has the ref, G3-F1). The row stands, with no
			// version, and no platform answers for it (versionWritten).
			d.version, d.reason, d.versionWritten = "", model.VersionReasonValueNotRead, true
			byAlias[key] = d
		}
	}
	for key, d := range byAlias {
		libs[name+"."+key] = []gradleDecl{d}
	}
	// [plugins] (0.29.317): alias(libs.plugins.x) in a plugins {} block is
	// the plugin's marker, id:id.gradle.plugin at the entry's version,
	// filed under name.plugins.<alias> for the accessor's own rules
	// (gradleBuild.pluginRow). A library alias never begins with
	// "plugins" (gradleAliasAccepted), so the two cannot meet. Two aliases
	// that normalize alike: two ids, none; one id, two versions, withheld.
	plugins := map[string]gradleDecl{}
	pluginClash, pluginDisagree := map[string]bool{}, map[string]bool{}
	// A plugin's version (review of 0.29.317, PL2, PL3): a prefer alone is
	// no version (Gradle refuses it, or takes pluginManagement's); one that
	// is not one version (1.+, a range) is the row, withheld, never "".
	pluginRaw := func(f map[string]string) string {
		for _, k := range []string{"", "strictly", "require"} {
			if f[k] != "" {
				return f[k]
			}
		}
		return ""
	}
	rawVersions := map[string]string{}
	for alias, raw := range sections["versions"] {
		key := gradleAccessor(alias)
		r := pluginRaw(gradleTOMLValue(raw, gradleCatalogueDepth))
		if prev, seen := rawVersions[key]; seen && prev != r {
			r = "\x00" // two values: not known
		}
		rawVersions[key] = r
	}
	for alias, raw := range sections["plugins"] {
		f := gradleTOMLValue(raw, gradleCatalogueDepth)
		var d gradleDecl
		written := ""
		if s, plain := f[""]; plain { // alias = "id:version"
			d.group, written, _ = strings.Cut(s, ":")
		} else {
			d.group = f["id"]
			if ref := f["version.ref"]; ref != "" {
				r, ok := rawVersions[gradleAccessor(ref)]
				written = r
				if !ok {
					written = "\x00"
				}
			} else {
				sub := map[string]string{}
				for key, v := range f {
					if key == "version" {
						sub[""] = v
					} else if rest, ok := strings.CutPrefix(key, "version."); ok {
						sub[rest] = v
					}
				}
				written = pluginRaw(sub)
			}
		}
		switch {
		case written == "":
		case gradleIsVersion(written):
			d.version = written
		default:
			d.reason = model.VersionReasonValueNotRead
		}
		if d.group == "" || strings.ContainsAny(d.group, ":$ ") {
			continue
		}
		d.artifact, d.versionWritten = d.group+".gradle.plugin", true
		d.written = d.group + ":" + d.artifact
		if d.version != "" {
			d.written += ":" + d.version
		}
		key := gradleAccessor(alias)
		if prev, seen := plugins[key]; seen {
			// Decided whatever the map's order: two ids, no entry; one id
			// and two versions, the version withheld.
			pluginClash[key] = pluginClash[key] || prev.group != d.group
			pluginDisagree[key] = pluginDisagree[key] || prev.version != d.version || prev.reason != d.reason
		}
		plugins[key] = d
	}
	for key, d := range plugins {
		if pluginClash[key] {
			continue
		}
		if pluginDisagree[key] {
			d.version, d.reason = "", model.VersionReasonValueNotRead
			d.written = d.group + ":" + d.artifact
		}
		libs[name+".plugins."+key] = []gradleDecl{d}
	}
	bundles := map[string][]gradleDecl{}
	members := map[string]string{}    // what each bundle names, as a set, to see two that normalize alike
	bundleFrom := map[string]string{} // the alias as written that bundles keeps
	libClash := clash
	clash = map[string]bool{}
	for alias, raw := range sections["bundles"] {
		var decls []gradleDecl
		var named []string
		missing := false
		for _, member := range gradleTOMLArray(raw) {
			m := gradleAccessor(member)
			named = append(named, m)
			switch d, ok := byAlias[m]; {
			case ok:
				decls = append(decls, d)
			case libClash[m]:
				// A library two aliases name with two coordinates: Gradle
				// has one of them, and the bundle is not refused; which
				// coordinate is not known, so it gives no row.
			default:
				missing = true
			}
		}
		if missing {
			// Gradle refuses the bundle (a member that is no library); what
			// it names has no version, and no platform answers for it
			// (versionWritten: a platform's version would stand beside the
			// reason).
			for i := range decls {
				decls[i].version, decls[i].reason, decls[i].versionWritten = "", model.VersionReasonValueNotRead, true
			}
		}
		sort.Strings(named)
		uniq := named[:0]
		for i, m := range named {
			if i == 0 || m != named[i-1] {
				uniq = append(uniq, m)
			}
		}
		set := strings.Join(uniq, "\x00")
		key := gradleAccessor(alias)
		if prev, seen := members[key]; seen {
			if prev != set {
				clash[key] = true
			}
			if bundleFrom[key] < alias {
				continue // the first alias as written is kept, whatever the map's order
			}
		}
		bundles[key], members[key], bundleFrom[key] = decls, set, alias
	}
	for key, decls := range bundles {
		if !clash[key] {
			libs[name+".bundles."+key] = decls
		}
	}
	return vars, libs
}

// gradleCatalogueSays is what a catalogue's library declares, for telling
// two aliases that normalize alike apart: its coordinate, its version or why
// it has none, and whether a version is written.
func gradleCatalogueSays(d gradleDecl) string {
	return d.group + ":" + d.artifact + ":" + d.version + ":" + d.reason + ":" + strconv.FormatBool(strings.Count(d.written, ":") >= 2)
}

// gradleCatalogueVersion is the one version a catalogue's version value
// stands for: the string; or of a rich version the strict or required one,
// or the preferred one when it is alone. A range is not one version.
func gradleCatalogueVersion(f map[string]string) string {
	v := f[""]
	switch {
	case v != "":
	case f["strictly"] != "":
		v = f["strictly"]
	case f["require"] != "":
		v = f["require"]
	default:
		v = f["prefer"]
	}
	if !gradleIsVersion(v) {
		return ""
	}
	return v
}

// gradleTOMLSections reads a catalogue's tables: section -> key -> the raw
// text of its value (a value that opens a table or an array runs to the
// line that closes it). It reads the catalogue's grammar, which is a small
// part of TOML: bare or quoted keys, strings, inline tables, arrays.
func gradleTOMLSections(content string) map[string]map[string]string {
	out, _ := gradleTOMLRead(content)
	return out
}

// gradleTOMLVerdict is what gradleTOMLRead says of a catalogue's text as a
// whole: read, refused by Gradle, or in a form Gradle reads and this reader
// does not.
type gradleTOMLVerdict int

const (
	gradleTOMLReadable gradleTOMLVerdict = iota
	// gradleTOMLRefused: Gradle 9.9.3 refuses the file, and the build does
	// not run: a table or a key declared twice (Q5, Q17 of whole-chunk
	// review round 6), an array of tables, a top-level table that is none
	// of the catalogue's (whole-branch review of 0.29.315-0.29.321, round 3,
	// M-4: WB/r3-M u43, u66). A byte-order mark Gradle refuses too (t01b,
	// t02, u59), which the reader never sees: the file's bytes are decoded
	// without it (decodeManifestBytes), a known difference.
	gradleTOMLRefused
	// gradleTOMLUnread: a form the reader does not read, which Gradle may
	// read (round 3, M-3 and M-5): a basic string with an escape (t12, t13,
	// t36, f08: Gradle decodes it), a multi-line string (u21, u21c), a
	// table under a section or a quoted one ([libraries.foo], ["plugins"]:
	// t04, t07, t30, f17). The reader neither decodes nor models them: the
	// catalogue is not read (an honest unknown; it was read as the escape's
	// text, or as declaring nothing). A dotted key in a section (foo.module
	// = ..: t05, t06, Gradle reads; t03, u41 it refuses) is still read as
	// the alias foo.module, as before: spock's catalogue writes four
	// (junit-jupiter.module = ..), and not reading it withheld its right
	// rows (fixer 7's 64-tree diff), a known difference. An inline table
	// over lines is still read: Gradle refuses one (t08, t09) unless the
	// newline is inside an array (f15), which this reader does not tell
	// apart, and reads it as written (a known difference).
	gradleTOMLUnread
)

// gradleTOMLSectionNames are the catalogue's top-level tables (Gradle 9.9.3
// refuses any other: "unknown top level elements", u66).
var gradleTOMLSectionNames = map[string]bool{"metadata": true, "versions": true, "libraries": true, "bundles": true, "plugins": true}

// gradleTOMLRead is gradleTOMLSections, and its verdict on the text
// (gradleTOMLVerdict). A table or a key declared twice, which TOML refuses
// (Gradle 9.9.1: "Version catalog TOML syntax error ... previously
// defined"; whole-chunk review round 6, Q5 and Q17: the second silently
// replaced the first), is refused; the value kept is then the last one. A
// refusal outranks a form not read. Each line is read once, the checks in
// the same pass (gradleTOMLLineUnread).
func gradleTOMLRead(content string) (map[string]map[string]string, gradleTOMLVerdict) {
	out := map[string]map[string]string{}
	var refused, unread bool
	verdict := func() gradleTOMLVerdict {
		switch {
		case refused:
			return gradleTOMLRefused
		case unread:
			return gradleTOMLUnread
		}
		return gradleTOMLReadable
	}
	tables := map[string]bool{}
	section := ""
	lines := strings.Split(content, "\n")
	for i := 0; i < len(lines); i++ {
		line := strings.TrimSpace(gradleTOMLStripComment(lines[i]))
		if line == "" {
			continue
		}
		unread = unread || gradleTOMLLineUnread(line)
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") && !strings.Contains(line, "=") {
			if strings.HasPrefix(line, "[[") {
				refused = true // an array of tables (u43)
			}
			section = strings.TrimSpace(strings.Trim(line, "[]"))
			switch {
			case gradleTOMLSectionNames[section]:
			case gradleAliasPattern.MatchString(section) && !strings.Contains(section, "."):
				refused = true // a top-level table of no catalogue's name (u66)
			default:
				unread = true // [libraries.foo], ["libraries"] (t04, t30)
			}
			refused = refused || tables[section]
			tables[section] = true
			continue
		}
		eq := strings.IndexByte(line, '=')
		if eq <= 0 {
			continue
		}
		key := strings.Trim(strings.TrimSpace(line[:eq]), `"'`)
		value := strings.TrimSpace(line[eq+1:])
		// A value that leaves a table or an array open runs on. Whether it
		// is still open is carried from line to line and each line is read
		// once (0.29.209): the whole value so far used to be scanned again,
		// and copied again, at every line, which for an array that never
		// closes is the square of the file.
		if depth, quote := gradleTOMLScan(value, 0, 0); depth > 0 {
			var sb strings.Builder
			sb.WriteString(value)
			for depth > 0 && i+1 < len(lines) {
				i++
				next := strings.TrimSpace(gradleTOMLStripComment(lines[i]))
				unread = unread || gradleTOMLLineUnread(next)
				sb.WriteByte(' ')
				sb.WriteString(next)
				depth, quote = gradleTOMLScan(" "+next, depth, quote)
			}
			value = sb.String()
		}
		if out[section] == nil {
			out[section] = map[string]string{}
		}
		if _, seen := out[section][key]; seen {
			refused = true
		}
		out[section][key] = value
	}
	return out, verdict()
}

// gradleTOMLLineUnread: the line (its comment removed) holds a multi-line
// string's quotes, or a backslash outside a literal string: a basic
// string's escape, which the reader does not decode, or no TOML at all
// (gradleTOMLUnread).
func gradleTOMLLineUnread(line string) bool {
	if strings.Contains(line, `"""`) || strings.Contains(line, "'''") {
		return true
	}
	var quote byte
	for i := 0; i < len(line); i++ {
		switch c := line[i]; {
		case quote == '\'':
			if c == '\'' {
				quote = 0
			}
		case c == '\\':
			return true // in a basic string, or in no string
		case quote == '"':
			if c == '"' {
				quote = 0
			}
		case c == '"' || c == '\'':
			quote = c
		}
	}
	return false
}

// gradleTOMLStripComment removes a # comment that is outside a string.
func gradleTOMLStripComment(line string) string {
	var quote byte
	for i := 0; i < len(line); i++ {
		c := line[i]
		switch {
		case quote != 0:
			if c == '\\' && quote == '"' {
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '"' || c == '\'':
			quote = c
		case c == '#':
			return line[:i]
		}
	}
	return line
}

// gradleTOMLScan reads more of a value: the depth of tables and arrays
// open after it and the quote it ends inside (0 for none), given the two
// before it.
func gradleTOMLScan(value string, depth int, quote byte) (int, byte) {
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch {
		case quote != 0:
			if c == '\\' && quote == '"' {
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '"' || c == '\'':
			quote = c
		case c == '{' || c == '[':
			depth++
		case c == '}' || c == ']':
			depth--
		}
	}
	return depth, quote
}

// gradleTOMLSplit splits s at each comma outside strings and brackets.
func gradleTOMLSplit(s string) []string {
	var out []string
	depth, from := 0, 0
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == '\\' && quote == '"' {
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '"' || c == '\'':
			quote = c
		case c == '{' || c == '[':
			depth++
		case c == '}' || c == ']':
			depth--
		case c == ',' && depth == 0:
			out = append(out, s[from:i])
			from = i + 1
		}
	}
	return append(out, s[from:])
}

func gradleTOMLString(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if len(s) >= 2 && (s[0] == '"' || s[0] == '\'') && s[len(s)-1] == s[0] {
		return s[1 : len(s)-1], true
	}
	return "", false
}

// gradleCatalogueDepth is how deep a catalogue's value is read: the deepest
// value the grammar has is a library whose version is a table of its own
// (lib = { module = "g:a", version = { strictly = "1" } }), two tables. A
// table inside those names no field this reader looks at, and is not read.
//
// It is also what makes the reading linear (review round 6): every level
// splits what it holds, so a value nested n deep was read n times over, 56
// seconds for 640 KB of braces.
const gradleCatalogueDepth = 2

// gradleTOMLValue reads a value into its fields: a string is the field "";
// an inline table's keys are fields, a nested table's keys joined with a
// dot (version = { ref = "x" } and version.ref = "x" are both
// "version.ref"). depth is how many levels of table may still be opened.
func gradleTOMLValue(raw string, depth int) map[string]string {
	out := map[string]string{}
	raw = strings.TrimSpace(raw)
	if s, ok := gradleTOMLString(raw); ok {
		out[""] = s
		return out
	}
	if depth <= 0 || len(raw) < 2 || raw[0] != '{' || raw[len(raw)-1] != '}' {
		return out
	}
	for _, field := range gradleTOMLSplit(raw[1 : len(raw)-1]) {
		eq := strings.IndexByte(field, '=')
		if eq <= 0 {
			continue
		}
		key := strings.Trim(strings.TrimSpace(field[:eq]), `"'`)
		for sub, v := range gradleTOMLValue(field[eq+1:], depth-1) {
			if sub == "" {
				out[key] = v
			} else {
				out[key+"."+sub] = v
			}
		}
	}
	return out
}

// gradleTOMLArray reads an array of strings.
func gradleTOMLArray(raw string) []string {
	raw = strings.TrimSpace(raw)
	if len(raw) < 2 || raw[0] != '[' || raw[len(raw)-1] != ']' {
		return nil
	}
	var out []string
	for _, item := range gradleTOMLSplit(raw[1 : len(raw)-1]) {
		if s, ok := gradleTOMLString(item); ok {
			out = append(out, s)
		}
	}
	return out
}

// applyPlatforms gives each dependency of b the version the BOMs of its
// build manage (summary/70, 4.6). A BOM is one of the clone's poms, or one
// obtained through the walk's PomSource, read in its own context as a pom's
// import is. A BOM that was obtained whole is marked a managed entry: its
// versions are applied, and it leaves the inventory with a note, as a pom's
// BOM import does. One that was not stays a row.
//
// TWO MECHANISMS manage versions in a Gradle build, and they do not follow
// the same rule (round 8: 0.29.214 put both under the first one's):
//
// (P) Gradle's own: platform(...) and enforcedPlatform(...). A platform's
// versions are recommendations (constraints), and Gradle settles all the
// versions asked of a module together: the highest wins, whatever order
// they are written in, and an enforcedPlatform's version overrides the
// others'. So, for a dependency written with no version:
//
//   - if an enforced platform's answer is not known, the version is not
//     determined; if enforced platforms give one version, that is it; if
//     they give more than one, it is not determined (platforms_disagree);
//   - otherwise, if ANY platform's answer is not known (it could not be
//     obtained, was not asked for, or holds a pom that could not be: the
//     reason is stored), or a platform manages the artifact at something
//     that is not one version (a range, a reference it cannot resolve), the
//     version is not determined: what is not known could be the highest;
//   - otherwise the one version given, or the highest of several in
//     Gradle's version ordering (gradleCompareVersions); two that are
//     different texts and equal in that ordering are not ordered
//     (platforms_disagree).
//
// A dependency the build wrote WITH a version states that version: it is
// what the build declares, as every declared version in the inventory is,
// and no platform changes it here. (Gradle raises it to a higher version a
// platform recommends and replaces it by an enforced platform's: a known
// difference, see the loop below.)
//
// (S) Spring's dependency-management plugin: dependencyManagement { imports
// { mavenBom ... } }, and spring-boot-dependencies when the Spring Boot
// plugin is applied beside it. The plugin applies its BOMs in order, a
// LATER one overriding an earlier one for the same artifact; Boot's is
// applied when the plugins are, before the build's own imports; and a
// version given outright (dependencies { dependency 'g:a:v' }) overrides
// every import. So the LAST BOM that manages the artifact answers, and what
// is not known matters only when it comes AFTER the answer: a later BOM that
// could not be obtained could override, an earlier one could not. The
// plugin leaves a version the build wrote alone.
//
// When both mechanisms manage a dependency that has no version: the same
// version from both is that version; different versions, or one that is not
// determined, leave it not determined (platforms_disagree, or the reason
// what is not known has).
//
// This is each tool's documented behaviour as this reader understands it.
// It has NOT been checked against a running Gradle, and a build that settles
// versions in its own resolutionStrategy is beyond it.
func (t *gradleTree) applyPlatforms(b *gradleBuild, own, inherited []gradleDecl, declared []string, unasked bool) {
	if t.pom == nil || len(own)+len(inherited) == 0 {
		return
	}
	// applied is one BOM: its effective model, or, for one whose content is
	// not known, why.
	type applied struct {
		ctx      *mvnEffective
		missing  string
		enforced bool
		decl     gradleDecl
		own      bool
		// gap is why this BOM, or a pom inside it, could not be obtained
		// ("" when it was read whole): the reason a dependency it reaches
		// has when nothing gives it a version.
		gap string
	}
	// reaches says whether what the file's build declares as p is for the
	// project the dependency d is a dependency of. What comes from a build
	// file above is for this project (it would not be here otherwise). Of
	// the file's own: what a subprojects block declares is not for the
	// file's own project, what is declared outside a shared block is not
	// for the projects below, and what Spring's plugin is given for one
	// configuration is for that one. (Round 9: a mavenBom inside
	// subprojects {} answered for the root project's dependencies, and a
	// version managed for testImplementation for an implementation one.)
	reaches := func(p gradleDecl, own bool, d *gradleDecl) bool {
		if p.forConfig != "" && p.forConfig != d.config {
			return false
		}
		return !own || (!p.subOnly || d.subOnly) && (!d.subOnly || p.forSubprojects)
	}
	spring := func(d gradleDecl) bool { return d.config == "mavenBom" || d.config == "plugin" }
	// The versions Spring's plugin is given outright, by artifact, in the
	// order given: those from above, then the file's own.
	type given struct {
		decl gradleDecl
		own  bool
	}
	managed := map[string][]given{}
	// (S) in the order the plugin applies them: what the build files above
	// give the project, then the Boot plugin's own, then the file's imports
	// as written. (P) in any order.
	var ordered []given
	for _, p := range inherited {
		switch {
		case p.config == "managed":
			managed[p.group+":"+p.artifact] = append(managed[p.group+":"+p.artifact], given{p, false})
		case spring(p):
			ordered = append(ordered, given{p, false})
		}
	}
	for _, p := range own {
		if p.config == "managed" {
			managed[p.group+":"+p.artifact] = append(managed[p.group+":"+p.artifact], given{p, true})
		}
	}
	for _, config := range []string{"plugin", "mavenBom"} {
		for _, p := range own {
			if p.config == config {
				ordered = append(ordered, given{p, true})
			}
		}
	}
	nSpring := len(ordered)
	for _, p := range own {
		if !spring(p) && p.config != "managed" {
			ordered = append(ordered, given{p, true})
		}
	}
	for _, p := range inherited {
		if !spring(p) && p.config != "managed" {
			ordered = append(ordered, given{p, false})
		}
	}
	var springBOMs, platforms []applied
	rd := &mvnReading{}
	whole := map[string]bool{} // "g:a:v" of each BOM obtained whole
	for i, g := range ordered {
		p := g.decl
		if p.version == "" {
			continue
		}
		into := &platforms
		if i < nSpring {
			into = &springBOMs
		}
		// The one pom of the clone with the coordinates, else a
		// repository's; two poms of the clone are neither chosen nor asked
		// for (pomTree.obtain).
		bom, reason, unknown := t.pom.obtain(p.group, p.artifact, p.version, pomAsker{declared: func() []string { return declared }, unasked: func() bool { return unasked }})
		if bom == nil {
			// One that is known to say nothing (unknown is "") stays in the
			// list for its reason alone.
			*into = append(*into, applied{missing: unknown, enforced: p.enforced, decl: p, own: g.own, gap: reason})
			continue
		}
		c := t.pom.effective(bom, mvnRoleGradle, nil)
		if i < nSpring {
			// Spring's plugin reads a BOM with the project's properties,
			// and the import's own bomProperty ones, over the BOM's
			// (round 9: ext['log4j2.version'] = '2.17.1', the way a Spring
			// Boot build changes a managed version, was not read, and the
			// BOM's 2.14.1 stored). A model of its own: the shared one is
			// the BOM as its own properties make it, which is what a
			// platform(...) of it is.
			c = t.pom.newEffective(bom, mvnRoleGradle, nil)
			props := p.bomProps
			c.over = func(name string) (string, bool) {
				if v, ok := props[name]; ok {
					return v, true
				}
				return b.projectProperty(name)
			}
		}
		// Walk the BOM's own imports now, so that whether it was read whole
		// is known before anything is decided from it (a lookup of a
		// coordinate nothing manages visits every import).
		_, _, _, _, bomGap, _ := c.managedVersion(rd, "\x00", "\x00", pomDepKind{})
		*into = append(*into, applied{ctx: c, enforced: p.enforced, decl: p, own: g.own, gap: bomGap})
		if bomGap == "" {
			whole[p.group+":"+p.artifact+":"+p.version] = true
		}
	}
	// answer is what one mechanism says of a dependency.
	const (
		saysNothing = iota
		saysVersion
		saysNotKnown // reason says why
		saysNoVersion
	)
	type answer struct {
		kind    int
		version string
		hosts   []string
		reason  string
	}
	for i := range b.decls {
		d := &b.decls[i]
		if d.platform {
			d.managed = whole[d.group+":"+d.artifact+":"+d.version]
			continue
		}
		if d.version != "" || d.versionWritten {
			// Written with a version (read or not): it stands, and no BOM
			// answers for it, as until 0.29.214. Gradle would raise it to a
			// higher version a platform of the same configuration
			// recommends, and replace it by an enforced platform's; which
			// platform reaches which configuration, and a strict ("1.0!!")
			// declaration, are not read, so neither is done (round 9:
			// 0.29.215 did both across configurations).
			continue
		}
		// What the platforms say of this dependency, the enforced ones
		// apart: the versions given (with the hosts each came through),
		// why an answer is not known, and whether one manages it at
		// something that is not a version.
		type said struct {
			versions []string
			hosts    map[string][]string
			unknown  string
			notOne   bool
		}
		var enforced, all said
		// gap: why a BOM that reaches this dependency, or a pom inside one,
		// could not be obtained (round 9: it was one reason for the whole
		// file, and a platform a subprojects block names for the projects
		// below gave its reason to the file's own dependencies).
		gap := ""
		for _, bom := range springBOMs {
			if reaches(bom.decl, bom.own, d) {
				gap = worseReason(gap, bom.gap)
			}
		}
		for _, bom := range platforms {
			record := func(s *said, v string, found, stop bool, via []string, passed string) {
				s.unknown = worseReason(s.unknown, passed)
				switch {
				case stop, found && !gradleIsVersion(v):
					s.notOne = true
				case found:
					if s.hosts == nil {
						s.hosts = map[string][]string{}
					}
					if _, seen := s.hosts[v]; !seen {
						s.versions = append(s.versions, v)
					}
					s.hosts[v] = mergeHosts(s.hosts[v], via)
				}
			}
			if !reaches(bom.decl, bom.own, d) {
				continue
			}
			gap = worseReason(gap, bom.gap)
			if bom.ctx == nil {
				if all.unknown = worseReason(all.unknown, bom.missing); bom.enforced {
					enforced.unknown = worseReason(enforced.unknown, bom.missing)
				}
				continue
			}
			v, found, stop, via, g, passed := bom.ctx.managedVersion(rd, d.group, d.artifact, pomDepKind{})
			gap = worseReason(gap, g)
			via = mergeHosts(chainHosts(bom.ctx.chain), via)
			record(&all, v, found, stop, via, passed)
			if bom.enforced {
				record(&enforced, v, found, stop, via, passed)
			}
		}
		decide := func(s said) answer {
			switch {
			case s.unknown != "" && (len(s.versions) > 0 || s.notOne):
				return answer{kind: saysNotKnown, reason: s.unknown}
			case s.notOne:
				return answer{kind: saysNoVersion}
			case len(s.versions) == 0:
				return answer{}
			}
			v, ok := gradleHighest(s.versions)
			if !ok {
				// Several, and no order among them that is known.
				return answer{kind: saysNotKnown, reason: model.VersionReasonPlatformsDisagree}
			}
			return answer{kind: saysVersion, version: v, hosts: s.hosts[v]}
		}
		// (P): the enforced platforms decide when they say anything, or when
		// what one of them says is not known.
		var byPlatforms answer
		switch {
		case enforced.unknown != "":
			byPlatforms = answer{kind: saysNotKnown, reason: enforced.unknown}
		case len(enforced.versions) > 0 || enforced.notOne:
			byPlatforms = decide(enforced)
		default:
			byPlatforms = decide(all)
		}
		// (S): a version given outright, else the last BOM that manages it;
		// what is given for the dependency's own configuration before what
		// is given for all of them.
		var byPlugin answer
		for _, forConfig := range []bool{true, false} {
			if byPlugin.kind != saysNothing {
				break
			}
			for _, g := range managed[d.group+":"+d.artifact] {
				// The plugin takes the last one given; so does this.
				if (g.decl.forConfig != "") == forConfig && reaches(g.decl, g.own, d) {
					byPlugin = answer{kind: saysVersion, version: g.decl.version}
					if g.decl.version == "" {
						byPlugin = answer{kind: saysNotKnown, reason: model.VersionReasonValueNotRead}
					}
				}
			}
			for k := len(springBOMs) - 1; k >= 0 && byPlugin.kind == saysNothing; k-- {
				bom := springBOMs[k]
				if (bom.decl.forConfig != "") != forConfig || !reaches(bom.decl, bom.own, d) || bom.ctx == nil && bom.missing == "" {
					continue
				}
				if bom.ctx == nil {
					// Not known, and after every BOM that could answer: it
					// could override them.
					byPlugin = answer{kind: saysNotKnown, reason: bom.missing}
					break
				}
				v, found, stop, via, g, passed := bom.ctx.managedVersion(rd, d.group, d.artifact, pomDepKind{})
				gap = worseReason(gap, g)
				switch {
				case passed != "":
					// Inside this BOM a pom consulted before its answer (or,
					// with no answer, any of its poms) is not known.
					byPlugin = answer{kind: saysNotKnown, reason: passed}
				case found && strings.Contains(v, gradleUnreadProperty):
					// Managed through a property the build sets in a way
					// that is not read (projectProperty): no version, and
					// why (0.29.217: the reason was empty).
					byPlugin = answer{kind: saysNotKnown, reason: model.VersionReasonValueNotRead}
				case stop, found && !gradleIsVersion(v):
					byPlugin = answer{kind: saysNoVersion}
				case found:
					byPlugin = answer{kind: saysVersion, version: v, hosts: mergeHosts(chainHosts(bom.ctx.chain), via)}
				}
			}
		}
		final := byPlatforms
		switch {
		case byPlatforms.kind == saysNothing:
			final = byPlugin
		case byPlugin.kind == saysNothing:
		case byPlatforms.kind == saysNotKnown:
		case byPlugin.kind == saysNotKnown:
			final = byPlugin
		case byPlatforms.kind == saysVersion && byPlugin.kind == saysVersion && byPlatforms.version == byPlugin.version:
			final.hosts = mergeHosts(byPlatforms.hosts, byPlugin.hosts)
		default:
			// Both manage it, and not at one version.
			final = answer{kind: saysNotKnown, reason: model.VersionReasonPlatformsDisagree}
		}
		switch final.kind {
		case saysVersion:
			d.version, d.source, d.hosts = final.version, SourceManaged, final.hosts
		case saysNotKnown:
			d.reason = final.reason
		default:
			d.reason = gap
		}
	}
}

// gradleHighest is the highest of the versions several platforms recommend,
// in Gradle's version ordering (gradleCompareVersions). ok is false when it
// cannot be said: two of them that are different texts stand equal highest.
func gradleHighest(versions []string) (string, bool) {
	best, tied := "", false
	for _, v := range versions {
		switch c := gradleCompareVersions(v, best); {
		case best == "" || c > 0:
			best, tied = v, false
		case c == 0 && v != best:
			tied = true
		}
	}
	if best == "" || tied {
		return "", false
	}
	return best, true
}

// gradleCompareVersions orders two versions as Gradle does when it settles
// the versions asked of one module (the user manual, "Declaring versions and
// ranges", version ordering), as this reader understands the rules:
//
//  1. A version is split into parts at '.', '-', '_' and '+', and where a
//     digit meets a letter ("1a1" is 1, a, 1). The separators themselves do
//     not count: 1.a.1, 1-a+1 and 1a1 are equal.
//  2. Parts are compared in turn. Two numbers compare as numbers (of any
//     length). A number is higher than a word. Two words compare by rule 3.
//  3. Some words have a place: "dev" is lower than every other word; "rc",
//     "snapshot", "final", "ga", "release" and "sp", in that rising order,
//     are higher than every other word. They are told apart from other
//     words without regard to case. Any other two words compare as text
//     (so capitals before small letters).
//  4. When one version has parts left over: a number makes it the higher
//     (1.1.0 is above 1.1), a word the lower (1.1-rc is below 1.1).
//
// Rules 1, 2 and 4 are stated as the manual states them. UNSURE: whether the
// placed words of rule 3 keep their place against each other in every Gradle
// release, and that the comparison of other words is case-sensitive. It
// returns 0 for two versions it cannot tell apart, which a caller must not
// read as "the same version" (gradleHighest).
func gradleCompareVersions(a, b string) int {
	pa, pb := gradleVersionParts(a), gradleVersionParts(b)
	for i := 0; i < len(pa) && i < len(pb); i++ {
		x, y := pa[i], pb[i]
		xn, yn := gradleIsNumber(x), gradleIsNumber(y)
		switch {
		case xn && yn:
			x, y = strings.TrimLeft(x, "0"), strings.TrimLeft(y, "0")
			if len(x) != len(y) {
				if len(x) < len(y) {
					return -1
				}
				return 1
			}
			if x != y {
				return strings.Compare(x, y)
			}
		case xn:
			return 1
		case yn:
			return -1
		default:
			if rx, ry := gradleWordRank(x), gradleWordRank(y); rx != ry {
				if rx < ry {
					return -1
				}
				return 1
			} else if rx == 0 && x != y {
				return strings.Compare(x, y)
			}
		}
	}
	switch {
	case len(pa) == len(pb):
		return 0
	case len(pa) > len(pb):
		if gradleIsNumber(pa[len(pb)]) {
			return 1
		}
		return -1
	}
	if gradleIsNumber(pb[len(pa)]) {
		return -1
	}
	return 1
}

func gradleVersionParts(v string) []string {
	var parts []string
	start := 0
	flush := func(end int) {
		if end > start {
			parts = append(parts, v[start:end])
		}
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		switch {
		case c == '.' || c == '-' || c == '_' || c == '+':
			flush(i)
			start = i + 1
		case i > start && (c >= '0' && c <= '9') != (v[i-1] >= '0' && v[i-1] <= '9'):
			flush(i)
			start = i
		}
	}
	flush(len(v))
	return parts
}

func gradleIsNumber(part string) bool {
	return part != "" && strings.Trim(part, "0123456789") == ""
}

// gradleWordRank places the words Gradle's ordering knows: below every other
// word (-1), among the others (0), or above them in a fixed order.
func gradleWordRank(word string) int {
	switch strings.ToLower(word) {
	case "dev":
		return -1
	case "rc":
		return 1
	case "snapshot":
		return 2
	case "final":
		return 3
	case "ga":
		return 4
	case "release":
		return 5
	case "sp":
		return 6
	}
	return 0
}

// fetchable is the entry's address when it serves dependencies and may be
// fetched from.
func (r gradleRepo) fetchable() []string {
	if r.NotFetched != "" || r.Kind != RepositoryForDependencies {
		return nil
	}
	return []string{r.URL}
}

func uniqueStrings(in []string) []string {
	seen := map[string]bool{}
	out := in[:0:0]
	for _, s := range in {
		if !seen[s] {
			seen[s] = true
			out = append(out, s)
		}
	}
	return out
}

// noteRepositories records what the Gradle file at path declares.
func (t *gradleTree) noteRepositories(path string, b *gradleBuild) {
	rel, err := filepath.Rel(t.root, path)
	if err != nil || len(b.repos) == 0 {
		return
	}
	if t.repos == nil {
		t.repos = map[string][]gradleRepo{}
	}
	t.repos[filepath.ToSlash(rel)] = b.repos
}

// declaredRepositories lists what every Gradle file read so far declares,
// once per file, use and address.
func (t *gradleTree) declaredRepositories() []DeclaredRepository {
	var out []DeclaredRepository
	for rel, repos := range t.repos {
		for _, r := range repos {
			d := r.DeclaredRepository
			d.ManifestPath = rel
			out = append(out, d)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if a.ManifestPath != b.ManifestPath {
			return a.ManifestPath < b.ManifestPath
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		return a.URL < b.URL
	})
	return out
}
