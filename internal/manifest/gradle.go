// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The Gradle build-file reader (v0.29.192; summary/70, 4.6). It replaces a
// line matcher that saw one notation ('group:artifact:version' in quotes) in
// seven configurations. A build file is a program, and this does not run it:
// it reads the file as tokens, finds the dependencies blocks, and reads each
// declaration in the notations Gradle documents (the string, the map,
// Kotlin's named arguments, platform(...)), in every configuration. A
// version written as a variable is looked up among the assignments it can
// see; one it cannot read leaves the version unknown and what was written
// kept. It never puts an expression where a version goes.

// gradleTok is one token: an identifier (dotted paths are one token), a
// string, a punctuation character, or the end of a statement.
type gradleTok struct {
	kind   byte // 'i' identifier, 's' string, 'p' punctuation, 'n' end of statement
	text   string
	interp bool // a double-quoted string: $name and ${expr} are interpolated
}

func gradleIdentStart(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

func gradleIdentPart(c byte) bool { return gradleIdentStart(c) || (c >= '0' && c <= '9') }

// gradleLang is the language a source is lexed in. The one difference the
// lexers here model is the block comment: Kotlin's nest, Groovy's and
// Java's do not (the whole-branch review of 0.29.315 to 0.29.328, round 10,
// u24; worklist W-4, B9-1, B10-2, B10-3).
type gradleLang uint8

const (
	// gradleGroovy: a .gradle script, a Groovy or Java source; a block
	// comment ends at its first */ (Gradle 9.9.3: "/* a /* b */ implementation
	// 'g:a:1.0'" declares g:a:1.0, WB/fix24/fx/oracle-k.txt k02, k11, k12).
	gradleGroovy gradleLang = iota
	// gradleKotlin: a .gradle.kts script or a .kt source; block comments
	// nest (Gradle 9.9.3 declares nothing written between "/* a /* b */"
	// and its second */, nor in a settings file: oracle-k.txt k01, k03 to
	// k10, k13).
	gradleKotlin
)

// gradleLangOf is the language Gradle compiles path in: Kotlin for a name
// ending .kts (Gradle's ScriptingLanguages: a script's language is its
// extension's) or .kt (a buildSrc source), else Groovy.
func gradleLangOf(path string) gradleLang {
	if strings.HasSuffix(path, ".kts") || strings.HasSuffix(path, ".kt") {
		return gradleKotlin
	}
	return gradleGroovy
}

// gradleCommentEnd is the index after the block comment that opens at
// src[i] ("/*"), or len(src) when it is not closed (the rest of the file is
// the comment, as it was before Kotlin's rule). In Kotlin a "/*" inside
// the comment opens a nested one and the comment ends at the "*/" that
// closes the first (Kotlin's lexer, Kotlin.flex: its BLOCK_COMMENT state
// counts "/*" and "*/" and reads nothing else, so a quote or a // inside
// changes nothing: oracle-k.txt k03, k04). One pass, a counter: linear.
func gradleCommentEnd(src string, i int, lang gradleLang) int {
	n := len(src)
	if lang != gradleKotlin {
		end := strings.Index(src[i+2:], "*/")
		if end < 0 {
			return n
		}
		return i + end + 4
	}
	depth := 1
	for j := i + 2; j+1 < n; {
		switch {
		case src[j] == '/' && src[j+1] == '*':
			depth++
			j += 2
		case src[j] == '*' && src[j+1] == '/':
			depth--
			j += 2
			if depth == 0 {
				return j
			}
		default:
			j++
		}
	}
	return n
}

// gradleTokens reads a build file's text, lexed in lang (gradleLangOf of
// the file it is from; an interpolation's text in its file's). It cannot
// fail: text that is cut off ends the token it is in.
func gradleTokens(src string, lang gradleLang) []gradleTok {
	var out []gradleTok
	n := len(src)
	for i := 0; i < n; {
		c := src[i]
		switch {
		case c == '\n' || c == ';':
			out = append(out, gradleTok{kind: 'n'})
			i++
		case c == ' ' || c == '\t' || c == '\r':
			i++
		case c == '/' && i+1 < n && src[i+1] == '/':
			for i < n && src[i] != '\n' {
				i++
			}
		case c == '/' && i+1 < n && src[i+1] == '*':
			i = gradleCommentEnd(src, i, lang)
		case c == '\'' || c == '"':
			text, next := gradleString(src, i)
			out = append(out, gradleTok{kind: 's', text: text, interp: c == '"'})
			i = next
		case gradleIdentStart(c):
			j := i + 1
			for j < n && (gradleIdentPart(src[j]) || (src[j] == '.' && j+1 < n && gradleIdentStart(src[j+1]))) {
				j++
			}
			out = append(out, gradleTok{kind: 'i', text: src[i:j]})
			i = j
		case c >= '0' && c <= '9':
			j := i + 1
			for j < n && (gradleIdentPart(src[j]) || src[j] == '.') {
				j++
			}
			out = append(out, gradleTok{kind: 'i', text: src[i:j]})
			i = j
		default:
			out = append(out, gradleTok{kind: 'p', text: src[i : i+1]})
			i++
		}
	}
	return out
}

// gradleString reads the string that opens at src[i] and returns its
// content and the index after it. Inside a double-quoted string a ${...}
// expression is read to its closing brace, so a quote inside it (as in
// ${extra["name"]}) does not end the string.
func gradleString(src string, i int) (string, int) {
	q := src[i]
	n := len(src)
	triple := i+2 < n && src[i+1] == q && src[i+2] == q
	start := i + 1
	if triple {
		start = i + 3
	}
	for j := start; j < n; j++ {
		switch {
		case src[j] == '\\':
			j++
		case q == '"' && src[j] == '$' && j+1 < n && src[j+1] == '{':
			depth := 0
			for ; j < n; j++ {
				if src[j] == '{' {
					depth++
				} else if src[j] == '}' {
					depth--
					if depth == 0 {
						break
					}
				}
			}
		case triple && src[j] == q && j+2 < n && src[j+1] == q && src[j+2] == q:
			return src[start:j], j + 3
		case !triple && src[j] == q:
			return src[start:j], j + 1
		case !triple && src[j] == '\n':
			return src[start:j], j // an unclosed string ends with its line
		}
	}
	if start > n {
		start = n
	}
	return src[start:], n
}

// gradleDecl is one declaration of a dependencies block.
type gradleDecl struct {
	config   string
	group    string
	artifact string
	version  string // "" when none is written or it could not be read
	written  string // the coordinate as written
	platform bool
	// enforced: the platform was written enforcedPlatform(...), whose
	// versions override every other (gradleTree.applyPlatforms).
	enforced bool
	// versionWritten: a version was written, read or not. A platform does
	// not answer for a dependency the build gave a version to.
	versionWritten bool
	// forSubprojects: declared in an allprojects or subprojects block, so
	// for the projects below this build file too. subOnly: in a subprojects
	// block and no allprojects one, so NOT for this file's own project.
	forSubprojects bool
	subOnly        bool
	// forConfig, of a BOM or a managed version of Spring's plugin: the
	// configuration whose block it is written in (dependencyManagement {
	// testImplementation { ... } }); "" when it is for all of them.
	forConfig string
	// bomProps, of a mavenBom: the properties its closure sets
	// (bomProperty, bomProperties).
	bomProps map[string]string
	// evSite: where the evaluator read the declaration (file, statement,
	// coordinate), so one declaration run on several projects is one row.
	evSite string
	// evTarget: the project the evaluator read it for (a root file's
	// subprojects { } block declares for each project below).
	evTarget string
	// evTargets: every project the declaration ran on (one row, several
	// projects: stage H answers on each), one bit per project in Gradle's
	// order (gProject.idx). A list of paths searched for each project was
	// the square of a subprojects block's projects, and a set of paths a
	// map entry per project and declaration (review 47, I1).
	evTargets []uint64
	// Set when a platform supplied the version (gradle_tree.go).
	source  string
	hosts   []string
	reason  string
	managed bool // a platform whose versions were applied: no longer a row
}

// gradleBuild is what one build file says.
type gradleBuild struct {
	// probing: a plugins {} alias is being resolved through the accessor
	// (pluginRow, 0.29.317): a hold the accessor would put on the whole
	// file (evHold, evCatalogueUnread) is instead this one alias's answer,
	// probeHeld, and costs the file nothing.
	probing, probeHeld bool
	// inPluginRow: pluginRow is adding a plugins {} entry's marker
	// (noteClasspath tells it from one written as a classpath coordinate).
	inPluginRow bool
	// pluginSpan: the tokens the last plugins {} entry pluginRow read
	// took, its statement and every line pluginContinued followed; a line
	// that begins inside it is part of that entry, never a statement or
	// an entry of its own (inPluginSpan: pluginOther, pluginRow).
	pluginSpan gradlePluginSpan
	decls      []gradleDecl
	// enforcing: the arguments being read are those of enforcedPlatform(...).
	enforcing bool
	// own are the names a file read as syntax (buildSrc constants)
	// assigns; conflicted the ones it gives two values, which are not
	// known. The evaluator keeps its values on the projects (gEval).
	own        map[string]string
	conflicted map[string]bool
	// applies are the files this one applies ("apply from: ..."), as
	// written.
	applies []string
	// libs are the version catalogues' library accessors
	// ("libs.androidx.core" -> what it stands for; a bundle stands for
	// several).
	libs *gradleLibs
	// boms are the BOMs the build names that are not declarations of a
	// dependencies block: Spring's dependencyManagement { imports {
	// mavenBom "g:a:v" } }, and the Spring Boot plugin's own.
	boms []gradleDecl
	// managed are the versions Spring's dependency-management plugin is
	// given outright: dependencyManagement { dependencies { dependency
	// 'g:a:v' } }, and dependencySet's entries, in the order written, each
	// a declaration of the configuration "managed" (its version "" when it
	// could not be read). They override every imported BOM
	// (gradleTree.applyPlatforms), and go to the projects below as a
	// platform does (platformDecls).
	managed []gradleDecl
	// set is the dependencySet whose entries are being read.
	setGroup, setVersion string
	// unread are the variables this file assigns a value too long to be
	// read (gradleValueTokens, gradleMapTokens): a version written with one
	// is not read, and says so (model.VersionReasonValueNotRead).
	unread map[string]bool
	// quoted is set while an assignment that NAMES its property by a quoted
	// key is read (ext['x.version'] = ..., set("x.version", ...),
	// extra["x.version"] = ...): the only forms direct counts. A dotted
	// write (ext.x.version = ...) names none: where x is a map it puts an
	// entry into the map (0.29.219, review round 12: 0.29.218 counted it,
	// and a map with a dotted write of its own entry was stored as an
	// override of a BOM's value).
	quoted bool
	// plugins are the plugins block's ids and versions ("" when none is
	// written).
	plugins map[string]string
	// inSubOnly: inside a subprojects block and no allprojects one.
	// forConfig: gradleLevel's, where the walk is.
	inSubOnly bool
	forConfig string
	// inShared is set while the walk is inside an allprojects or
	// subprojects block.
	inShared bool
	// lost is set by a lookup of a name that IS assigned and whose value is
	// not known: assigned twice with different values, in this file or in
	// one above (gradleVars.gone). The reader of a version clears it before
	// and asks after, to say why a version it could not read has none
	// (model.VersionReasonValueNotRead).
	lost bool
	// repos are the entries of the file's repositories blocks; repoSeen
	// the kind and address of each, so an entry is looked for in one step.
	repos    []gradleRepo
	repoSeen map[string]bool
	// idx is the index of the file's tokens (statement); fromsRead what
	// applyFrom has read through it (fromParts).
	idx       *gradleIndex
	fromsRead gradleFromsRead
	// ev: the file is read by the evaluator in Gradle's order
	// (gradle_eval.go); nil for the two-pass reader.
	ev *gEvalCtx
	// consts: outside the evaluator, the constants a name may be (buildSrc).
	consts map[string]string
	// evFinal: for the rows the evaluator gave, a project property as the
	// project's evaluation left it (what Spring's plugin reads when it
	// resolves): projectProperty.
	evFinal func(string) (gVal, bool)
}

// gradleIndex is what is worked out ONCE about a file's tokens so that
// finding a statement costs nothing that grows with the statement (review
// round 6). The reader restarts at every line and every brace, and a
// statement runs to its end however far that is: an unclosed call after
// every brace, or a comma at the end of every line, made every restart read
// to the end of the file and copy what it read, the square of the file (49
// KB took more than eight seconds). Until 0.29.212 a count of work ended
// such a file; there is none now, and the reading is linear instead:
//
//   - end[i] is where the statement that begins at toks[i] ends, for every
//     i, from one pass (newGradleIndex);
//   - flat is the tokens without their line ends, and pos[i] how many of
//     toks[:i] are in it: a statement's tokens, which are its span without
//     the line ends inside it, are flat[pos[i]:pos[end]], with no copy.
//
// gradleStatement is the same reading done the slow way, token by token. It
// is kept for a slice of tokens that is not a whole file (a repository's own
// block) and as what TestTheStatementIndexIsTheStatementReader compares the
// index with.
type gradleIndex struct {
	toks []gradleTok
	flat []gradleTok
	pos  []int32
	end  []int32
	// What the readers of a statement ask of its tokens, by their place in
	// flat, so that no reader goes through a statement to its end to learn
	// one thing about it (a statement can be most of the file, and begin
	// again at every brace inside it):
	//
	// partner[k] is the place of the parenthesis or square bracket that
	// closes the one at k (-1: none, or not an opening one): unparen, and
	// whether a value is one map (encloses).
	// depth[k] is the brackets open before flat[k], from the start of the
	// file; commas[d] are the places of the commas at depth d and froms[d]
	// those of them that the word `from` follows: a statement's parts are
	// cut at the commas at its own depth (parts, fromParts).
	// nextString[k] is the first string that is not empty at or after k, nextApply[k] the
	// first word `apply`, and lastVersion[k] the last string before k that
	// follows the word `version` (len(flat) and -1 for none): plugin.
	partner     []int32
	depth       []int32
	commas      map[int32][]int32
	froms       map[int32][]int32
	nextString  []int32
	nextApply   []int32
	lastVersion []int32
}

// place is where toks begins in flat, when toks is a part of it: a
// statement the index handed out, or a slice of one. (flat is handed out
// with its capacity, so a slice's capacity says where it begins.)
func (x *gradleIndex) place(toks []gradleTok) (int, bool) {
	if x == nil || len(toks) == 0 {
		return 0, false
	}
	at := cap(x.flat) - cap(toks)
	if at < 0 || at+len(toks) > len(x.flat) || &x.flat[at] != &toks[0] {
		return 0, false
	}
	return at, true
}

// finish fills what is asked of flat.
func (x *gradleIndex) finish() {
	m := len(x.flat)
	x.partner, x.depth = make([]int32, m), make([]int32, m+1)
	x.nextString, x.nextApply, x.lastVersion = make([]int32, m+1), make([]int32, m+1), make([]int32, m+1)
	x.commas, x.froms = map[int32][]int32{}, map[int32][]int32{}
	var open, openSquare []int32
	last := int32(-1)
	for k, t := range x.flat {
		x.partner[k] = -1
		x.depth[k+1] = x.depth[k]
		x.lastVersion[k] = last
		if t.kind == 's' && k > 0 && x.flat[k-1].kind == 'i' && x.flat[k-1].text == "version" {
			last = int32(k)
		}
		if t.kind != 'p' {
			continue
		}
		switch t.text {
		case "(":
			open = append(open, int32(k))
			x.depth[k+1]++
		case "[":
			openSquare = append(openSquare, int32(k))
			x.depth[k+1]++
		case ")":
			if len(open) > 0 {
				x.partner[open[len(open)-1]] = int32(k)
				open = open[:len(open)-1]
			}
			x.depth[k+1]--
		case "]":
			if len(openSquare) > 0 {
				x.partner[openSquare[len(openSquare)-1]] = int32(k)
				openSquare = openSquare[:len(openSquare)-1]
			}
			x.depth[k+1]--
		case ",":
			d := x.depth[k]
			x.commas[d] = append(x.commas[d], int32(k))
			if k+1 < m && x.flat[k+1].kind == 'i' && x.flat[k+1].text == "from" {
				x.froms[d] = append(x.froms[d], int32(k))
			}
		}
	}
	x.lastVersion[m] = last
	x.nextString[m], x.nextApply[m] = int32(m), int32(m)
	for k := m - 1; k >= 0; k-- {
		x.nextString[k], x.nextApply[k] = x.nextString[k+1], x.nextApply[k+1]
		switch t := x.flat[k]; {
		case t.kind == 's' && t.text != "":
			x.nextString[k] = int32(k)
		case t.kind == 'i' && t.text == "apply":
			x.nextApply[k] = int32(k)
		}
	}
}

// firstAtOrAfter is the first of list (ascending) that is at least at; its
// index in list.
func firstAtOrAfter(list []int32, at int) int {
	lo, hi := 0, len(list)
	for lo < hi {
		if mid := (lo + hi) / 2; int(list[mid]) < at {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

// unparen is gradleUnparen: for tokens of the file, from the index.
func (b *gradleBuild) unparen(toks []gradleTok) []gradleTok {
	at, ok := b.idx.place(toks)
	if !ok {
		return gradleUnparen(toks)
	}
	if len(toks) < 2 {
		return toks
	}
	strip := 0
	for strip < len(toks) && toks[strip].kind == 'p' && toks[strip].text == "(" && int(b.idx.partner[at+strip]) == at+len(toks)-1-strip {
		strip++
	}
	return toks[strip : len(toks)-strip]
}

// parts is gradleSplit, at most max parts of it (0: all): for tokens of the
// file, from the index. more: there are parts beyond the ones returned.
func (b *gradleBuild) parts(toks []gradleTok, max int) (out [][]gradleTok, more bool) {
	at, ok := b.idx.place(toks)
	if !ok {
		return gradleSplit(toks), false
	}
	commas := b.idx.commas[b.idx.depth[at]]
	from := at
	for k := firstAtOrAfter(commas, at); k < len(commas) && int(commas[k]) < at+len(toks); k++ {
		if max > 0 && len(out) == max {
			return out, true
		}
		c := int(commas[k])
		out = append(out, toks[from-at:c-at])
		from = c + 1
	}
	if max > 0 && len(out) == max {
		return out, true
	}
	return append(out, toks[from-at:]), false
}

// fromParts are the parts of toks (gradleSplit) that begin with the word
// `from`, in order: all that applyFrom reads.
//
// seen, when not nil, is what earlier statements of this reading have
// already had read: a statement that begins again inside an earlier one
// (the reader restarts at every line, and a line that ends in a comma
// continues) has that one's parts again, all but its own first. Read again
// they name the same files again, which applying skips; ten thousand such
// lines read each other's parts fifty million times (review round 6). The
// parts already read for a statement that ends where this one does are not
// read again.
func (b *gradleBuild) fromParts(toks []gradleTok, seen *gradleFromsRead) [][]gradleTok {
	at, ok := b.idx.place(toks)
	if !ok {
		var out [][]gradleTok
		for _, part := range gradleSplit(toks) {
			if len(part) > 0 && part[0].kind == 'i' && part[0].text == "from" {
				out = append(out, part)
			}
		}
		return out
	}
	d := b.idx.depth[at]
	commas, froms := b.idx.commas[d], b.idx.froms[d]
	end := at + len(toks)
	// partFrom is the part that begins at flat[p]: to the next comma at
	// this depth, or the end.
	partFrom := func(p int) []gradleTok {
		stop := end
		if k := firstAtOrAfter(commas, p); k < len(commas) && int(commas[k]) < end {
			stop = int(commas[k])
		}
		return toks[p-at : stop-at]
	}
	var out [][]gradleTok
	if toks[0].kind == 'i' && toks[0].text == "from" {
		out = append(out, partFrom(at))
	}
	// The commas of this depth in the statement that `from` follows: places
	// lo to hi of the list (a comma at end-1 has nothing after it here).
	lo, hi := firstAtOrAfter(froms, at), firstAtOrAfter(froms, end-1)
	if seen != nil {
		// r.end == end: the parts were read for a statement that ended
		// where this one does, so each part is the same tokens. Round 7's
		// review dropped the condition and no test failed, and no input was
		// found for which it decides: it is kept, because the only thing it
		// can do is make this skip LESS often (a part read again is applied
		// once: gradleTree.applied), and a part read for a statement with
		// another end may be cut somewhere else.
		if r, ok := seen.at[d]; ok && r.end == end && r.lo <= lo && hi <= r.hi {
			return out
		}
		if seen.at == nil {
			seen.at = map[int32]gradleFromRange{}
		}
		seen.at[d] = gradleFromRange{end: end, lo: lo, hi: hi}
	}
	for k := lo; k < hi; k++ {
		out = append(out, partFrom(int(froms[k])+1))
	}
	return out
}

// gradleFromsRead is, for each depth of brackets, the `from` parts last
// read: those between places lo and hi of the index's list for that depth,
// for a statement that ended at end.
type gradleFromsRead struct{ at map[int32]gradleFromRange }

type gradleFromRange struct{ end, lo, hi int }

func newGradleIndex(toks []gradleTok) *gradleIndex {
	n := len(toks)
	x := &gradleIndex{toks: toks, flat: make([]gradleTok, 0, n), pos: make([]int32, n+1), end: make([]int32, n)}
	// depth[j]: the brackets open before toks[j], counted from the start of
	// the file (it goes below zero where a bracket is closed that was not
	// opened). A statement that begins at i has depth[j]-depth[i] open at j.
	depth := make([]int32, n+1)
	for j, t := range toks {
		depth[j+1] = depth[j]
		x.pos[j+1] = x.pos[j]
		if t.kind == 'p' {
			switch t.text {
			case "(", "[":
				depth[j+1]++
			case ")", "]":
				depth[j+1]--
			}
		}
		if t.kind != 'n' {
			x.flat = append(x.flat, t)
			x.pos[j+1]++
		}
	}
	// A statement that begins at i ends at the first token j at or after i
	// that CAN end one (a brace; a line end that does not follow a comma, a
	// colon, an operator or an equals sign: gradleStatementSpan) with no
	// bracket of the statement's own open there: depth[j] <= depth[i].
	//
	// From the right, the tokens that can end a statement are kept on a
	// stack, without those that a nearer one hides (a nearer one with no
	// greater depth is met first by every statement that could end at the
	// farther): what is left has its depths in order, and the first with
	// depth at most depth[i] is found by halving.
	var stops []int32
	for i := n - 1; i >= 0; i-- {
		t := toks[i]
		canEnd := false
		switch {
		case t.kind == 'p' && (t.text == "{" || t.text == "}"):
			canEnd = true
		case t.kind == 'n':
			canEnd = !(i > 0 && toks[i-1].kind == 'p' && strings.Contains(",:+=", toks[i-1].text))
		}
		if canEnd {
			for len(stops) > 0 && depth[stops[len(stops)-1]] >= depth[i] {
				stops = stops[:len(stops)-1]
			}
			stops = append(stops, int32(i))
		}
		if t.kind == 'n' {
			x.end[i] = int32(i) // a line end is a statement of nothing, whatever precedes it
			continue
		}
		// stops nearer the top are nearer i and deeper: the nearest whose
		// depth is at most depth[i] is the greatest k with that depth.
		lo, hi := 0, len(stops)
		for lo < hi {
			mid := (lo + hi) / 2
			if depth[stops[mid]] <= depth[i] {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo == 0 {
			x.end[i] = int32(n)
		} else {
			x.end[i] = stops[lo-1]
		}
	}
	x.finish()
	return x
}

// statement is gradleStatement for the file's own tokens, from the index:
// the statement that begins at toks[i], without its line ends, and the
// index after it.
func (b *gradleBuild) statement(toks []gradleTok, i int) (stmt []gradleTok, next int) {
	x := b.idx
	if x == nil || i >= len(toks) || len(toks) != len(x.toks) || &toks[0] != &x.toks[0] {
		return gradleStatement(toks, i)
	}
	end := int(x.end[i])
	return x.flat[x.pos[i]:x.pos[end]], end
}

// gradleLevel is what the walk knows of one open block, worked out when the
// block is entered: whether statements in it are declarations of a
// dependencies block or entries of a repositories block (the innermost
// block that is not control flow decides), and what the blocks around it
// make of a repository declared there. It was asked of the whole stack at
// every statement, which for blocks nested n deep is n times n.
type gradleLevel struct {
	inDeps, inRepos        bool
	forPlugins, repoShared bool
	// inManagement: inside Spring's dependencyManagement { } block, where a
	// dependencies block holds managed versions and not dependencies.
	// isManagement: this IS that block. forConfig: the block directly inside
	// it that is neither dependencies nor imports, which names the one
	// configuration what is inside is for.
	inManagement, isManagement bool
	forConfig                  string
}

func (above gradleLevel) enter(name string) gradleLevel {
	lv := gradleLevel{forPlugins: above.forPlugins, repoShared: above.repoShared, inManagement: above.inManagement || name == "dependencyManagement",
		isManagement: name == "dependencyManagement", forConfig: above.forConfig}
	if above.isManagement && name != "dependencies" && name != "imports" {
		lv.forConfig = name
	}
	switch name {
	case "pluginManagement", "buildscript":
		lv.forPlugins = true
	case "allprojects", "subprojects", "dependencyResolutionManagement":
		lv.repoShared = true
	}
	if gradleControlFlow[name] {
		lv.inDeps, lv.inRepos = above.inDeps, above.inRepos
		return lv
	}
	lv.inRepos = name == "repositories" || name == "forRepository"
	if dot := strings.LastIndexByte(name, '.'); dot >= 0 {
		name = name[dot+1:]
	}
	lv.inDeps = name == "dependencies"
	return lv
}

// What bounds the reading of a Gradle build (0.29.213): see pom_tree.go.
// The reader is not a parser of the language: it restarts at every line and
// every brace, and text can be written that makes each restart read far.
// Each such shape found was made linear. For the ones not found there was a
// count of work in this file (gradleWorkFactor, since 0.29.195) and, later,
// one for the walk; both are gone. The bound on a walk's time is the limit
// on the CPU time of the process the collector reads manifests in.

// The scopes a name can be asked of a chain in, beside the plain one: the
// name is written behind the scope's mark. No variable's name holds a NUL.
const ()

// gradleLibs are the catalogues' library accessors known at a directory: a
// chain of layers, one per catalogue, as gradleVars is for variables.
type gradleLibs struct {
	own    map[string][]gradleDecl
	parent *gradleLibs
}

func (l *gradleLibs) get(name string) ([]gradleDecl, bool) {
	for ; l != nil; l = l.parent {
		if d, ok := l.own[name]; ok {
			return d, true
		}
	}
	return nil, false
}

// gradleInterpolatedLimit bounds a string that is interpolated and what the
// interpolation produces: pomInterpolatedLimit, for the same reason (a
// variable that is another one twice over doubles at every line).
const gradleInterpolatedLimit = pomInterpolatedLimit

// gradleValueTokens and gradleMapTokens bound how many tokens are read as
// ONE value (a string, or strings and variables joined by +), and as one
// map of values. A value of gradleInterpolatedLimit bytes has at most that
// many parts and as many + between them; a map of four thousand entries is
// larger than any a build declares its versions in. Longer is not read.
//
// Why a count and not only the bytes built (round 7): a statement that
// does not end (a line that ends in +, an unclosed bracket) is begun again
// at every line of it, each time to the end of the file. Reading each such
// statement whole took time in the square of the file's size (`val x by
// extra a +`, line after line: 573 KB in 269 s). With these bounds each is
// read in constant time once it is longer than a value can be.
//
// What each is for (round 8). gradleValueTokens is what ONE value can be,
// twice the bytes one may have; a variable given a longer one is not read,
// and a dependency whose version is written with it says so
// (model.VersionReasonValueNotRead; the log names the file). A MAP of
// values has no such bound when it is the file's own tokens: it is a map
// only when the bracket that opens it is closed by its last token
// (encloses), which the index answers in one step, so a map is read once,
// whatever its length, and a statement that merely begins like one and runs
// on to the end of the file is not read as one. Until 0.29.215 a map was
// bounded at 1<<14 tokens, and an honest ext map of 4,096 versions, which
// every earlier release read, was silently not read. gradleMapTokens is
// what is left of that bound: tokens that are not a file's (a slice read
// the slow way) are scanned for the closing bracket no further than it.
const (
	gradleValueTokens = 2 * gradleInterpolatedLimit
	gradleMapTokens   = 1 << 14
)

// gradleRepo is one entry of a repositories block. shared: it serves the
// projects below this file too (allprojects, subprojects, or a settings
// file's dependencyResolutionManagement).
type gradleRepo struct {
	DeclaredRepository
	shared bool
}

// gradleNotConfigurations are the words that open a statement in a
// dependencies block and are not configurations.
var gradleNotConfigurations = map[string]bool{
	"println": true, "print": true, "apply": true, "because": true, "exclude": true, "def": true, "val": true, "var": true,
	"return": true, "assert": true,
}

// readGradleBuild reads one Groovy build file on its own: a build of one
// project with nothing around it, evaluated as the stages evaluate a
// project (the file's own statements, in one pass). For the build-file
// names and for tests of the notations.
func readGradleBuild(content string) *gradleBuild {
	return readGradleBuildAs(content, false)
}

// readGradleBuildAs is readGradleBuild for a Groovy or a Kotlin file: a
// .kts file is read by Kotlin's rules (its positional dependency arguments,
// its lookups), where it was read as Groovy before 0.29.317 (review of
// 0.29.317, P1: the positional form was missing from the name inventory and
// from a file whose project is not known).
func readGradleBuildAs(content string, kotlin bool) *gradleBuild {
	b, _ := readGradleBuildAlone(content, kotlin)
	return b
}

// readGradleBuildAlone is readGradleBuildAs with the evaluation's verdict:
// err is why the file is not read, as gradleEvalDeclared answers for a file
// of a build (the work bound, a hold: a declaration the reader holds, such
// as a loop's or a value it does not read; a catalogue the file names that
// was not read). e.broken is checked as a build's verdict checks it, but
// nothing sets it here: a file read alone reads no settings, catalogue or
// gradle.properties, and no recover runs around this evaluation, so a
// reader defect is not turned into a verdict (the whole-branch review of
// 0.29.315 to 0.29.320, round 2, F-3; the recover is worklist). The
// whole-branch review of 0.29.315 to 0.29.319, round 1, A-1: the
// status-unknown branch copied the rows and never looked at the hold, so
// the rows outside a loop were stored and the loop's were dropped in
// silence. b is the rows read all the same (the name inventory takes them,
// as before).
func readGradleBuildAlone(content string, kotlin bool) (*gradleBuild, error) {
	e := newGEval(&gradleTree{root: string(filepath.Separator) + "\x00none"}, "")
	e.staticVars = map[string]string{}
	e.alone = true
	path := "\x00build.gradle"
	if kotlin {
		path = "\x00build.gradle.kts"
	}
	p := &gProject{path: ":", name: "project", bean: map[string]gVal{}, ext: map[string]gVal{}}
	e.projects[":"] = p
	e.order = []*gProject{p}
	e.runScript(path, content, p, path, nil, true)
	b := &gradleBuild{own: map[string]string{}, conflicted: map[string]bool{}}
	if m := e.manifests[path]; m != nil {
		b.decls, b.repos, b.boms, b.managed, b.plugins = m.decls, m.repos, m.boms, m.managed, m.plugins
	}
	switch {
	case e.over:
		return b, errGradleBuildTooCostly
	case e.broken != nil:
		return b, e.broken
	case e.held[path] != nil:
		return b, e.held[path]
	case e.catUnreadWhy[path] != nil:
		return b, e.catUnreadWhy[path]
	}
	return b, nil
}

// managedEntry reads one statement of a dependencyManagement block's
// dependencies: dependency 'g:a:v' (or its map form), dependencySet(group:
// 'g', version: 'v') or dependencySet('g:v'), and entry 'a' inside one.
func (b *gradleBuild) managedEntry(toks []gradleTok, i int, head, block string) {
	stmt, _ := b.statement(toks, i)
	if len(stmt) < 2 {
		return
	}
	args := b.unparen(stmt[1:])
	note := func(group, artifact, version string) {
		group, artifact = strings.TrimSpace(group), strings.TrimSpace(artifact)
		if group == "" || artifact == "" || strings.ContainsAny(group+artifact, "\x00${}()\"' \t") {
			return
		}
		if !gradleIsVersion(version) {
			version = ""
		}
		b.managed = append(b.managed, gradleDecl{config: "managed", group: group, artifact: artifact, version: version,
			forSubprojects: b.inShared, subOnly: b.inSubOnly, forConfig: b.forConfig})
	}
	switch {
	case head == "dependency" && block != "dependencySet":
		before := len(b.decls)
		b.arguments("dependency", args, false)
		for _, d := range b.decls[before:] {
			note(d.group, d.artifact, d.version)
		}
		b.decls = b.decls[:before]
	case head == "dependencySet":
		b.setGroup, b.setVersion = "", ""
		if len(args) > 0 && args[0].kind == 's' && len(args) == 1 {
			// 'group:version'
			text := args[0].text
			if args[0].interp {
				text, _ = b.interpolate(text)
			}
			b.setGroup, b.setVersion, _ = strings.Cut(text, ":")
			return
		}
		parts, _ := b.parts(args, 0)
		for _, part := range parts {
			if len(part) < 3 || part[0].kind != 'i' || part[1].kind != 'p' || (part[1].text != ":" && part[1].text != "=") {
				continue
			}
			v, _, ok := b.value(part[2:])
			if !ok {
				continue
			}
			switch part[0].text {
			case "group":
				b.setGroup = v
			case "version":
				b.setVersion = v
			}
		}
	case head == "entry" && block == "dependencySet":
		if args[0].kind == 's' && b.setGroup != "" {
			name := args[0].text
			if args[0].interp {
				name, _ = b.interpolate(name)
			}
			note(b.setGroup, name, b.setVersion)
		}
	}
}

// walk goes over the statements of the file, keeping the stack of named
// blocks it is inside. With decls false it collects assignments; with true,
// the declarations of each dependencies block.
func (b *gradleBuild) walk(toks []gradleTok, decls bool) {
	var stack []string
	// quals runs beside stack: the name of an object or class block
	// ("object Versions {"), "" for any other. A constant declared inside is
	// Versions.name.
	//
	// The qualifier of a statement is kept as it is built, one prefix per
	// level (0.29.209): it was joined again from every level at every
	// statement, the depth times the names' length each time.
	var quals []string
	// levels runs beside stack too (gradleLevel).
	var levels []gradleLevel
	level := func() gradleLevel {
		if len(levels) == 0 {
			return gradleLevel{}
		}
		return levels[len(levels)-1]
	}
	second := "" // the word after head
	head := ""   // the word that opened the current statement
	atStart := true
	top := func() string {
		if len(stack) == 0 {
			return ""
		}
		return stack[len(stack)-1]
	}
	parens := 0 // a line end inside parentheses does not end the statement
	// shared counts the allprojects and subprojects blocks on the stack,
	// forAll the allprojects ones.
	shared, forAll := 0, 0
	for i := 0; i < len(toks); i++ {
		t := toks[i]
		switch {
		case t.kind == 'p' && (t.text == "(" || t.text == "["):
			parens++
		case t.kind == 'p' && (t.text == ")" || t.text == "]"):
			if parens > 0 {
				parens--
			}
		case t.kind == 'n' && parens > 0:
			continue
		case t.kind == 'n':
			atStart, head = true, ""
			continue
		case t.kind == 'p' && t.text == "{":
			levels = append(levels, level().enter(head))
			stack = append(stack, head)
			if head == "allprojects" || head == "subprojects" {
				shared++
			}
			if head == "allprojects" {
				forAll++
			}
			outer := ""
			if len(quals) > 0 {
				outer = quals[len(quals)-1]
			}
			switch {
			case outer == gradleNoQualifier, gradleTypeWords[head] && len(outer)+len(second)+1 > gradleInterpolatedLimit:
				// A qualified name longer than a name can be names no
				// variable; neither does anything declared below it. (Kept
				// short: the prefix would otherwise be copied for every
				// statement inside, the depth times the names' length.)
				quals = append(quals, gradleNoQualifier)
			case gradleTypeWords[head] && second != "":
				quals = append(quals, outer+second+".")
			default:
				quals = append(quals, outer)
			}
			atStart, head = true, ""
			continue
		case t.kind == 'p' && t.text == "}":
			if len(stack) > 0 {
				if name := stack[len(stack)-1]; name == "allprojects" || name == "subprojects" {
					shared--
					if name == "allprojects" {
						forAll--
					}
				}
				stack, quals, levels = stack[:len(stack)-1], quals[:len(quals)-1], levels[:len(levels)-1]
			}
			atStart, head = true, ""
			continue
		}
		if !atStart {
			continue
		}
		atStart = false
		if t.kind == 'i' {
			head, second = t.text, ""
			// "object X", "class X", past any modifiers ("data class X",
			// "public final class X").
			for j := i; j < len(toks) && toks[j].kind == 'i'; j++ {
				if gradleTypeWords[toks[j].text] && j+1 < len(toks) && toks[j+1].kind == 'i' {
					head, second = toks[j].text, toks[j+1].text
					break
				}
			}
		}
		at := level()
		inDeps := at.inDeps
		b.inShared, b.inSubOnly, b.forConfig = shared > 0, shared > 0 && forAll == 0, at.forConfig
		switch {
		case decls && at.inManagement && (inDeps || top() == "dependencySet"):
			// dependencyManagement { dependencies { dependency 'g:a:v' } }: a
			// managed version, not a dependency (round 8: it was read as one,
			// a row for a package the build may not use at all).
			b.managedEntry(toks, i, head, top())
		case decls && inDeps:
			if next, ok := b.declaration(toks, i); ok {
				i = next - 1
				atStart, head = true, ""
			}
		case decls && at.inRepos:
			if next, ok := b.repository(toks, i, at); ok {
				i = next - 1
				atStart, head = true, ""
			}
		case decls && head == "mavenBom" && top() == "imports":
			b.mavenBom(toks, i)
		case decls && (head == "bomProperty" || head == "bomProperties") && top() == "mavenBom":
			b.bomProperty(toks, i)
		case decls && top() == "plugins" && gradlePluginEntryHead(head, t):
			b.pluginEntry(toks, i, head)
		case decls && top() == "plugins" && len(stack) == 1:
			// The script's own plugins {} only (round 6, W-2; evWalk).
			b.pluginOther(toks, i)
		case !decls && !inDeps && t.kind == 'i':
			qual := ""
			if len(quals) > 0 {
				qual = quals[len(quals)-1]
			}
			if qual != gradleNoQualifier {
				b.assignment(toks, i, top(), qual)
			}
		}
	}
}

// gradleNoQualifier stands for the qualifier of a block nested in types
// whose names together are longer than a name can be.
const gradleNoQualifier = "\x00"

// gradleControlFlow are the blocks that do not change what their statements
// are: a declaration under "if" in a dependencies block is a declaration.
var gradleControlFlow = map[string]bool{
	"if": true, "else": true, "for": true, "while": true, "do": true, "try": true, "catch": true, "finally": true, "when": true,
}

// gradleStatement returns the tokens of the statement that begins at
// toks[i], up to its end, and the index after it. A statement ends at an
// end-of-statement token outside brackets that does not follow a comma, a
// colon, an operator or an opening bracket; and before a closure's brace or
// the brace that closes the enclosing block.
func gradleStatement(toks []gradleTok, i int) (stmt []gradleTok, next int) {
	stmt, next = gradleStatementSpan(toks, i)
	// Line ends inside the statement (within brackets, after a comma) are
	// layout, not tokens of it.
	out := stmt[:0:0]
	for _, t := range stmt {
		if t.kind != 'n' {
			out = append(out, t)
		}
	}
	return out, next
}

func gradleStatementSpan(toks []gradleTok, i int) (stmt []gradleTok, next int) {
	depth := 0
	j := i
	for ; j < len(toks); j++ {
		t := toks[j]
		if t.kind == 'p' {
			switch t.text {
			case "(", "[":
				depth++
			case ")", "]":
				depth--
			case "{", "}":
				if depth <= 0 {
					return toks[i:j], j
				}
			}
			continue
		}
		if t.kind != 'n' {
			continue
		}
		if depth > 0 {
			continue
		}
		if j > i {
			if p := toks[j-1]; p.kind == 'p' && strings.Contains(",:+=", p.text) {
				continue
			}
		}
		return toks[i:j], j
	}
	return toks[i:j], j
}

// gradleSkipBlock returns the index after the block whose opening brace is
// toks[i].
func gradleSkipBlock(toks []gradleTok, i int) int {
	depth := 0
	for j := i; j < len(toks); j++ {
		if toks[j].kind != 'p' {
			continue
		}
		switch toks[j].text {
		case "{":
			depth++
		case "}":
			depth--
			if depth == 0 {
				return j + 1
			}
		}
	}
	return len(toks)
}

// gradleUnparen removes one pair of parentheses that encloses all of toks.
//
// One pass (0.29.209): the leading parentheses are removed for as long as
// each one's partner is the token that mirrors it at the end. It used to
// search for the partner again after every pair removed, which for a
// coordinate inside n pairs read the tokens n times.
func gradleUnparen(toks []gradleTok) []gradleTok {
	lead := 0
	for lead < len(toks) && toks[lead].kind == 'p' && toks[lead].text == "(" {
		lead++
	}
	if lead == 0 || len(toks) < 2 {
		return toks
	}
	// partner[k] is the index of the token that closes the k-th leading
	// parenthesis; found in one pass with a stack of the open ones.
	partner := make([]int, lead)
	for k := range partner {
		partner[k] = -1
	}
	var open []int // indexes of the "(" still open; -1 for one that is not a leading one
	for j, t := range toks {
		if t.kind != 'p' {
			continue
		}
		switch t.text {
		case "(":
			if j < lead {
				open = append(open, j)
			} else {
				open = append(open, -1)
			}
		case ")":
			if len(open) == 0 {
				continue
			}
			if k := open[len(open)-1]; k >= 0 {
				partner[k] = j
			}
			open = open[:len(open)-1]
		}
	}
	strip := 0
	for strip < lead && partner[strip] == len(toks)-1-strip {
		strip++
	}
	return toks[strip : len(toks)-strip]
}

// gradleSplit splits toks at each comma outside brackets.
func gradleSplit(toks []gradleTok) [][]gradleTok {
	var out [][]gradleTok
	depth, from := 0, 0
	for j, t := range toks {
		if t.kind != 'p' {
			continue
		}
		switch t.text {
		case "(", "[":
			depth++
		case ")", "]":
			depth--
		case ",":
			if depth == 0 {
				out = append(out, toks[from:j])
				from = j + 1
			}
		}
	}
	return append(out, toks[from:])
}

// declaration reads the statement at toks[i] of a dependencies block. ok is
// false when the statement opens a nested block (constraints, components),
// which the walk then enters by itself; otherwise next is the index after
// the statement and its closure.
func (b *gradleBuild) declaration(toks []gradleTok, i int) (next int, ok bool) {
	stmt, end := b.statement(toks, i)
	if len(stmt) == 0 {
		return i, false
	}
	if b.ev != nil && end < len(toks) && toks[end].kind == 'p' && toks[end].text == "{" && gradleLoopCall(stmt) {
		// [..].each { implementation it }, listOf(..).forEach { .. } in a
		// dependencies block: what the body declares, over values the
		// reader does not iterate, is not known (whole-chunk review round
		// 5, G5-7: no row, in silence), and the file is not read, unless
		// the body can declare no external dependency (evBodyMayDeclare;
		// round 6, G6-1: P1, P2, P3, P4, P5, P16, P24, X3 were not read).
		// Round 6 also read a loop over a list of plain strings once per
		// element; round 7 found wrong and dropped rows in that reading
		// (D7-1, D7-2, G7-3, G7-4) and an 8.2 GB build (G7-1), and 0.29.315
		// took it out: such a loop leaves the file unread, as in 0.29.313.
		// A for loop is entered by the walk, its variable not known
		// (evLoopVariable), and a declaration through it is held
		// (evInterpolatesUnread, evValueUnread).
		close := gradleSkipBlock(toks, end)
		if b.evBodyMayDeclare(toks, end+1, close-1) {
			b.evHold(errGradleDependencyUnread, stmt[len(stmt)-1].text)
		}
		return close, true
	}
	config, args := "", stmt[1:]
	switch head := stmt[0]; {
	case head.kind == 's': // Kotlin: "implementation"("g:a:v")
		config = head.text
	case head.kind == 'i' && gradleControlFlow[head.text]:
		return i, false // the walk enters the block
	case head.kind != 'i' || gradleNotConfigurations[head.text]:
		return gradleEndOf(toks, end), true
	case head.text == "add" || strings.HasSuffix(head.text, ".add"): // add("implementation", "g:a:v")
		parts := gradleSplit(gradleUnparen(args))
		if len(parts) < 2 || len(parts[0]) != 1 || parts[0][0].kind != 's' {
			return gradleEndOf(toks, end), true
		}
		config = parts[0][0].text
		args = nil
		for k, p := range parts[1:] {
			if k > 0 {
				args = append(args, gradleTok{kind: 'p', text: ","})
			}
			args = append(args, p...)
		}
	default:
		config = head.text
	}
	if len(args) == 0 {
		if end < len(toks) && toks[end].kind == 'p' && toks[end].text == "{" {
			return i, false // a nested block, not a declaration
		}
		return gradleEndOf(toks, end), true
	}
	b.arguments(config, args, false)
	return gradleEndOf(toks, end), true
}

// gradleLoopWords are the methods that run a closure once per element.
var gradleLoopWords = map[string]bool{"each": true, "forEach": true, "eachWithIndex": true, "forEachIndexed": true, "times": true}

// gradleLoopCall: the statement ends in a call of one of them (x.each,
// [..].each, listOf(..).forEach, 3.times), the closure following it.
func gradleLoopCall(stmt []gradleTok) bool {
	if len(stmt) == 0 {
		return false
	}
	last := stmt[len(stmt)-1]
	if last.kind != 'i' {
		return false
	}
	word := last.text
	if i := strings.LastIndexByte(word, '.'); i >= 0 {
		word = word[i+1:]
	} else if len(stmt) < 2 || stmt[len(stmt)-2].kind != 'p' || stmt[len(stmt)-2].text != "." {
		return false
	}
	return gradleLoopWords[word]
}

// gradleBodyParam reads a closure body's parameter list from lo: the
// tokens before its arrow (x ->, a, b ->, String x ->, Kotlin's (k, v) ->),
// on the body's first line and made only of names, commas, colons,
// parentheses and type brackets. single: it is one plain name (name), or
// there is none (it). start is where the statements begin: after the
// arrow, or lo. An arrow after anything else (a call's string, a nested
// closure's brace) is no parameter list of this body.
func gradleBodyParam(toks []gradleTok, lo, hi int) (name string, start int, single bool) {
	k := lo
	for k < hi && toks[k].kind == 'n' {
		k++
	}
	for j := k; j+1 < hi && j-k < gradleParamTokens; j++ {
		t := toks[j]
		if t.kind == 'p' && t.text == "-" && toks[j+1].kind == 'p' && toks[j+1].text == ">" {
			if j == k+1 && toks[k].kind == 'i' && !strings.Contains(toks[k].text, ".") {
				return toks[k].text, j + 2, true
			}
			return "", j + 2, false
		}
		if t.kind == 'i' || (t.kind == 'p' && (t.text == "," || t.text == ":" || t.text == "(" || t.text == ")" || t.text == "<" || t.text == ">" || t.text == "?")) {
			continue
		}
		break
	}
	return "it", lo, true
}

// evBodyMayDeclare: the body lo..hi of a loop the reader does not run can
// declare an external dependency: it holds a statement that is not a
// configuration given only the repository's own project or files
// (project(..), files(..), fileTree(..)) (whole-chunk review round 6,
// G6-1). KNOWN GAP (round 6 of the review of 0.29.315, R13-1, left for the
// operator's decision with the G0 census): such a statement can still
// declare through a configuring closure after the call, a function or
// closure of the build named like the configuration, project or files, or
// a call inside its arguments, and those rows are then missing. An empty body declares nothing. Any
// other statement may declare, and the file is not read: apply (the script
// can declare anything; round 7, G7-3), a statement led by def, val, var,
// return or assert (def d = implementation "g:..": the review of 0.29.315,
// F2, R9-3), and since round 5 of that review any println or print. Each of
// rounds 2 to 5 found a println that declares (a template, a command
// expression in parentheses, a getter, a by lazy, a local closure named
// println), so the exception for "plain" printing was taken out (the
// operator's simpler, safer rule). Each token is charged to the work bound.
func (b *gradleBuild) evBodyMayDeclare(toks []gradleTok, lo, hi int) bool {
	b.ev.e.charge(1 + hi - lo)
	_, start, _ := gradleBodyParam(toks, lo, hi)
	for i := start; i < hi; {
		if toks[i].kind == 'n' || (toks[i].kind == 'p' && toks[i].text == ";") {
			i++
			continue
		}
		stmt, end := b.statement(toks, i)
		if end <= i || len(stmt) == 0 {
			return true
		}
		next := gradleEndOf(toks, end)
		if next > hi {
			return true
		}
		head := stmt[0]
		switch {
		case (head.kind == 's' || (head.kind == 'i' && !gradleNotConfigurations[head.text] && !gradleControlFlow[head.text] &&
			head.text != "switch" && head.text != "synchronized")) && len(stmt) > 1 && gradleNoCoordinateCall(gradleUnparen(stmt[1:])):
			// A configuration given the repository's own project or files.
			// A word that names no configuration is not one: println, print,
			// def, return and the others of gradleNotConfigurations (round 6
			// of the review of 0.29.315, R13-3: println files('a.jar') was
			// read as declaring nothing), and the control-flow words the walk
			// itself knows (gradleControlFlow), with switch and synchronized
			// (round 7, R14-1: if (project(..)) { implementation .. } skipped
			// its block in silence). switch and synchronized are written here,
			// not added to gradleControlFlow: the walk does not enter their
			// blocks either (a known gap, analysis.md), and the set has other
			// users whose change needs its own check.
		default:
			return true
		}
		i = next
	}
	return false
}

// gradleNoCoordinateCall: toks are one call, whole, of project(..),
// files(..) or fileTree(..) (on the project, or the root project): the
// repository's own project or files, never an external coordinate,
// whatever its arguments.
func gradleNoCoordinateCall(toks []gradleTok) bool {
	if len(toks) < 3 || toks[0].kind != 'i' || toks[1].kind != 'p' || toks[1].text != "(" {
		return false
	}
	switch strings.TrimPrefix(strings.TrimPrefix(toks[0].text, "project."), "rootProject.") {
	case "project", "files", "fileTree":
	default:
		return false
	}
	depth := 0
	for j := 1; j < len(toks); j++ {
		if toks[j].kind != 'p' {
			continue
		}
		switch toks[j].text {
		case "(":
			depth++
		case ")":
			if depth--; depth == 0 {
				return j == len(toks)-1
			}
		}
	}
	return false
}

// gradleEndOf skips the closure that follows a statement, if one does.
func gradleEndOf(toks []gradleTok, end int) int {
	if end < len(toks) && toks[end].kind == 'p' && toks[end].text == "{" {
		return gradleSkipBlock(toks, end)
	}
	return end
}

// arguments reads what a configuration is given.
func (b *gradleBuild) arguments(config string, args []gradleTok, platform bool) {
	args = b.unparen(args)
	if len(args) == 0 {
		return
	}
	// platform(...), enforcedPlatform(...), testFixtures(...): what is inside.
	if args[0].kind == 'i' && len(args) >= 3 && args[1].kind == 'p' && args[1].text == "(" {
		fn := args[0].text
		if i := strings.LastIndexByte(fn, '.'); i >= 0 {
			fn = fn[i+1:]
		}
		switch {
		case fn == "platform" || fn == "enforcedPlatform":
			was := b.enforcing
			b.enforcing = was || fn == "enforcedPlatform"
			b.arguments(config, args[1:], true)
			b.enforcing = was
			return
		case fn == "testFixtures":
			b.arguments(config, args[1:], platform)
			return
		default:
			// project(...), files(...), fileTree(...), gradleApi(), any
			// other call: the repository's own projects, files on disk,
			// Gradle's own API. No coordinate. Not so kotlin("x") (the
			// whole-branch review of 0.29.315 to 0.29.319, round 1, B-2):
			// Gradle declares org.jetbrains.kotlin:kotlin-x for it
			// (kotlin("stdlib", "1.9.0") is kotlin-stdlib 1.9.0), which this
			// reader does not read; a known gap (summary/43). A call over a catalogue's
			// entry (variantOf(libs.kx), libs.kx.get().toString()) is a
			// dependency the reader does not evaluate (G5-7).
			if b.ev != nil && b.evNamesCatalogue(args) {
				b.evHold(errGradleDependencyUnread, fn)
			}
			return
		}
	}
	// The map: group: 'g', name: 'a', version: 'v' (Kotlin: group = "g", ...).
	if args[0].kind == 'i' && len(args) >= 2 && args[1].kind == 'p' && (args[1].text == ":" || args[1].text == "=") {
		// In Kotlin a named argument in its own position may come before
		// positional ones (group = "g", "n", "1.0"; review of 0.29.317, P2).
		b.fields(config, gradleSplit(args), b.ev != nil && strings.HasSuffix(b.ev.file, ".kts"), platform)
		return
	}
	// Kotlin's positional arguments (0.29.317): implementation("g", "n",
	// "v"), the DependencyHandler extension's (group, name, version,
	// configuration, classifier, ext, and a configuring lambda), named ones
	// after or among them. Gradle 9.9.3 declares g:n:v for it
	// (summary/_g0lab/oracle-fixtures/0317-plugins-positional-custom.json);
	// the G0 lab's fourth run found 72 rows of opensearch-java in this form
	// never read. The Kotlin DSL has no vararg overload, so ANY call of 2 to 7
	// arguments is this one (review of 0.29.317, P2: a variable or a
	// concatenated group, a named name, a lambda as the 7th were dropped in
	// silence); each value is read or withheld by fields, as the named
	// form's. A first argument that is one written string holding ':' is a
	// coordinate notation, read as before. In a Groovy file the same text is
	// several notations, which Gradle refuses: only a .kts file reads it so.
	//
	// Round 2 of the review (R2-P1, R2-P2): only a configuration's own name
	// calls that overload (a helper the build defines, a logger, an extra
	// property do not: gradleKotlinConfigurationName), and a second
	// argument that is a lambda, or a trailing comma, makes it one notation
	// and its configuring lambda (the (notation, Action) overload), read
	// below as before.
	if parts := gradleSplit(args); b.ev != nil && strings.HasSuffix(b.ev.file, ".kts") && gradleKotlinConfigurationName(config) {
		if n := len(parts); n > 0 && len(parts[n-1]) == 0 {
			parts = parts[:n-1] // a trailing comma
		}
		// Round 8 (R8-1): two parts are (group, name) only when the second
		// is a written string; a variable or a call there is the configuring
		// action of the (notation, action) overload (implementation(libs.foo,
		// noTransitive()), implementation(coord, cfg)), read below.
		if len(parts) >= 2 && len(parts) <= gradleKotlinPositionalArgs+1 && !gradleLambdaArgument(parts[1]) &&
			(len(parts) >= 3 || (len(parts[1]) == 1 && parts[1][0].kind == 's') || gradlePositionalPair(parts)) &&
			!(len(parts[0]) == 1 && parts[0][0].kind == 's' && strings.Contains(parts[0][0].text, ":")) {
			b.fields(config, parts, true, platform)
			return
		}
		args = gradleJoinParts(parts)
	}
	// Coordinates, one or several.
	for _, part := range gradleSplit(args) {
		switch {
		case len(part) == 0:
		case part[0].kind == 's':
			b.coordinate(config, part, platform)
		case part[0].kind == 'i' && len(part) == 1:
			b.accessor(config, part[0].text, platform)
		case b.ev != nil:
			b.evExpressionArgument(config, part, platform)
		}
	}
}

// gradleCoordinateText is a coordinate, or one part of it, as the string
// form reads it: a string as written (a single-quoted $ a literal), a name
// as ${name}, + joining them. ok is false for any other token (a call, an
// operator). The one builder of the text the hold rules read
// (evInterpolatesCatalogue, evInterpolatesUnread), for the string form and
// the named and positional forms alike (SR-17; review of 0.29.317, round
// 4, R4-P1: the named form gave them $n + 'Core' as "$nCore", and a loop's
// variable was not seen).
func gradleCoordinateText(toks []gradleTok) (string, bool) {
	var wb strings.Builder
	for _, t := range toks {
		switch {
		case t.kind == 's' && t.interp:
			wb.WriteString(t.text)
		case t.kind == 's':
			wb.WriteString(strings.ReplaceAll(t.text, "$", "\x00")) // a single-quoted $ is a literal
		case t.kind == 'i':
			wb.WriteString("${" + t.text + "}")
		case t.kind == 'p' && t.text == "+":
		default:
			return "", false
		}
	}
	return wb.String(), true
}

// gradleKotlinConfigurationName: a name the Kotlin DSL's positional
// dependency overload is called by: a configuration's accessor
// (implementation, testImplementation, kapt, a source set's
// <set>Implementation) or the string-invoked "implementation"(..). A helper
// the build defines, a logger, an extra property, a dotted call: not
// (review of 0.29.317, round 2, R2-P2: they gave wrong rows). A custom
// configuration's accessor (jooqRuntime) is not recognised: its positional
// form gives no row, as before 0.29.317 (a known difference).
func gradleKotlinConfigurationName(c string) bool {
	if c == "" || strings.ContainsAny(c, ".()") {
		return false
	}
	switch c {
	case "api", "implementation", "compileOnly", "compileOnlyApi", "runtimeOnly", "annotationProcessor", "classpath", "developmentOnly":
		return true
	}
	for _, suffix := range []string{"Implementation", "Api", "CompileOnly", "CompileOnlyApi", "RuntimeOnly", "AnnotationProcessor"} {
		if len(c) > len(suffix) && strings.HasSuffix(c, suffix) {
			return true
		}
	}
	return strings.HasPrefix(c, "kapt") || strings.HasPrefix(c, "ksp")
}

// gradleLambdaArgument: an argument that is a lambda ({ .. }, Action<T> { ..
// }, closureOf<T> { .. }) or empty.
func gradleLambdaArgument(part []gradleTok) bool {
	if len(part) == 0 {
		return true
	}
	for _, t := range part {
		if t.kind == 'p' && t.text == "{" {
			return true
		}
	}
	return false
}

// gradleJoinParts puts parts back together with commas (a trailing comma
// dropped).
func gradleJoinParts(parts [][]gradleTok) []gradleTok {
	var out []gradleTok
	for k, p := range parts {
		if k > 0 {
			out = append(out, gradleTok{kind: 'p', text: ","})
		}
		out = append(out, p...)
	}
	return out
}

// gradleKotlinPositionalArgs is how many positional dependency arguments
// the Kotlin DSL's DependencyHandler.<configuration>(group, name, version,
// configuration, classifier, ext) takes (fields names them).
const gradleKotlinPositionalArgs = 6

// fields reads one dependency given by its fields: named (group: 'g', name:
// 'a', version: 'v'; Kotlin's group = "g") or, when positional, by position
// first (Kotlin's ("g", "a", "v")), named ones after. The one reader of
// both forms, so a positional argument is read exactly as the same named
// one (TestKotlinPositionalReadsAsTheNamedForm).
func (b *gradleBuild) fields(config string, parts [][]gradleTok, positional bool, platform bool) {
	names := [gradleKotlinPositionalArgs]string{"group", "name", "version", "configuration", "classifier", "ext"}
	fields := map[string]string{}
	written := map[string]string{}
	versionLost, idUnread, idCatalogue := false, false, false
	idText := map[string]string{} // group and name as the string form reads them
	for i, part := range parts {
		field, value := "", part
		if n := len(part); n > 0 && part[n-1].kind == 'i' && part[n-1].text == "null" &&
			(n == 1 || n == 3 && part[1].kind == 'p' && (part[1].text == ":" || part[1].text == "=")) {
			// A literal null: the argument is not given, in every form
			// (review of 0.29.317, round 5, R5-3: group: null gave no row).
			// Kotlin refuses a null group or name (Gradle 9.9.3: "Parameter
			// specified as non-null is null"): no row (round 6, R6-1).
			nf := ""
			if n == 3 {
				nf = part[0].text
			} else if positional && i < len(names) {
				nf = names[i]
			}
			if (nf == "group" || nf == "name") && b.ev != nil && strings.HasSuffix(b.ev.file, ".kts") {
				return
			}
			continue
		}
		switch {
		case len(part) >= 3 && part[0].kind == 'i' && part[1].kind == 'p' && (part[1].text == ":" || part[1].text == "="):
			field, value = part[0].text, part[2:]
		case positional && i < len(names):
			field = names[i]
			if len(part) == 1 && part[0].kind == 'i' && part[0].text == "null" {
				continue // Kotlin's null: the argument is not given
			}
			if len(part) > 0 && part[0].kind == 'p' && part[0].text == "{" {
				continue // the configuring lambda: no field
			}
		default:
			continue
		}
		b.lost = false
		v, w, known := b.value(value)
		fields[field], written[field] = v, w
		if field == "version" {
			versionLost = !known && (b.lost || b.ev != nil)
		}
		if (field == "group" || field == "name") && b.ev != nil {
			idUnread = idUnread || !known
			// A catalogue's name in a value the reader READ is a local that
			// shadows it (def libs = [..]): no hold (R4-P2).
			idCatalogue = idCatalogue || !known && b.evNamesCatalogue(value)
			if text, ok := gradleCoordinateText(value); ok {
				idText[field] = text
			}
		}
	}
	if idUnread || idCatalogue {
		// A group or name the reader does not read: the string form's one
		// rule (coordinate; SR-17, review of 0.29.317, rounds 2 and 3:
		// R2-P3, R3-P1). A catalogue's entry, or a name of no value known (a
		// loop's variable, a closure's parameter), holds the file; any other
		// (a value given two values, an expression: grp as String) names
		// nothing, and the file's other rows stand. Never a row with no
		// group.
		if w := idText["group"] + ":" + idText["name"]; idCatalogue || b.evInterpolatesCatalogue(w) || b.evInterpolatesUnread(w) {
			b.evHold(errGradleDependencyUnread, written["name"])
		}
		return
	}
	if written["name"] == "" {
		return
	}
	w := written["group"] + ":" + written["name"]
	if written["version"] != "" {
		w += ":" + written["version"]
	}
	before := len(b.decls)
	b.add(config, fields["group"], fields["name"], fields["version"], w, platform)
	if versionLost && len(b.decls) > before {
		// The version is a variable the build assigns twice with
		// different values: it has none, and that is said.
		b.decls[len(b.decls)-1].reason = model.VersionReasonValueNotRead
	}
}

// evExpressionArgument reads a configuration's argument that is neither a
// string nor a name: an entry of a map (coords['w'], Kotlin's
// coords["w"]!!) is read as coords.w; an expression over a catalogue's
// entry (libs.kx.get().toString()) is a dependency the reader does not
// evaluate, and the file is not read (whole-chunk review round 5, G5-7:
// U13, W15; no row, in silence); anything else (a call, a slashy string,
// a condition) declares nothing here, as before.
func (b *gradleBuild) evExpressionArgument(config string, part []gradleTok, platform bool) {
	if n := len(part); n >= 3 && part[n-1].kind == 'p' && part[n-1].text == "!" && part[n-2].kind == 'p' && part[n-2].text == "!" {
		part = part[:n-2] // Kotlin's non-null assertion
	}
	switch {
	case len(part) == 4 && part[0].kind == 'i' && part[1].kind == 'p' && part[1].text == "[" && part[2].kind == 's' &&
		part[3].kind == 'p' && part[3].text == "]" && gradleEntryWord.MatchString(part[2].text):
		b.accessor(config, part[0].text+"."+part[2].text, platform)
	case b.evNamesCatalogue(part):
		b.evHold(errGradleDependencyUnread, part[0].text)
	}
}

// gradleEntryWord is a map's key read as a name's next part (coords['w']
// is coords.w): a plain word.
var gradleEntryWord = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// evNamesCatalogue: one of toks is a name whose head word is a
// catalogue's (catalogueHead).
func (b *gradleBuild) evNamesCatalogue(toks []gradleTok) bool {
	for _, t := range toks {
		if t.kind == 'i' && b.ev.e.catalogueHead(t.text) {
			return true
		}
	}
	return false
}

// evValueUnread: name, standing where a coordinate would, is a plain
// name held by something whose value the reader does not read: a local (a
// loop's variable, a closure's parameter, a local of a closure Gradle runs
// later), or an extra property of the project or an ancestor the reader
// read a write of (ext.lib = libs.kx), with no value known; or a closure's
// own it inside another object's closure; or a name that holds a Groovy
// list (gVal.isList: Gradle declares each element, which the reader does
// not read; 0.29.315, after round 7's G7-1 and G7-5 in 0.29.314's element
// reading). A name that holds a map, the project or its extra properties
// is not; nor is one only a write the
// reader does not model may hold (a project any of whose names may be
// set, a suspect name), nor one nothing holds (projects.core, a plugin's
// extension): those give no row, as before.
func (b *gradleBuild) evValueUnread(name string) bool {
	ev := b.ev
	unknown := func(v gVal) bool { return v.isList || (!v.known && !v.isMap && v.alias == "" && !v.noCoord) }
	if name == "it" {
		// A local named it first (a Kotlin loop's variable, a val): it
		// answers as a local of any other name does (the whole-branch
		// review of 0.29.315 to 0.29.319, round 1, A-2: for (it in ..)
		// declared nothing and held nothing, in silence). Otherwise a
		// closure's own it, held inside another object's closure.
		if v, ok, _ := ev.findLocal(name); ok {
			return unknown(v)
		}
		return ev.object > 0 || ev.task > 0
	}
	if dot := strings.IndexByte(name, '.'); dot > 0 && !strings.ContainsAny(name, "[") {
		// An entry of a visible local map that the lookup cannot answer
		// (a key the reader does not evaluate, a shadowing map: round 3 of
		// the review of 0.29.315, G10-1, G10-2): never the project's, so
		// not known, and held rather than dropped.
		if hv, ok, _ := ev.findLocal(name[:dot]); ok && hv.isMap {
			v, found := b.evName(name)
			return found && !v.known && !v.isMap
		}
		return false
	}
	if strings.ContainsAny(name, "[") {
		return false
	}
	if v, ok, _ := ev.findLocal(name); ok {
		return unknown(v)
	}
	for q := ev.target; q != nil; q = q.parent {
		ev.e.charge(1)
		if v, ok := q.ext[name]; ok {
			return unknown(v)
		}
		if q.wild {
			return false
		}
		if _, ok := q.props[name]; ok {
			return false
		}
	}
	return false
}

// gradleIsList: inner, the tokens inside a Groovy [..], is a list: empty,
// or no element is key: value ([:] is the empty map).
func gradleIsList(inner []gradleTok) bool {
	if len(inner) == 0 {
		return true
	}
	for _, part := range gradleSplit(inner) {
		if (len(part) >= 1 && part[0].kind == 'p' && part[0].text == ":") || (len(part) >= 2 && part[1].kind == 'p' && part[1].text == ":") {
			return false
		}
	}
	return true
}

// gradleInterpolation finds what a string interpolates: ${expr} and
// $name.
var gradleInterpolation = regexp.MustCompile(`\$\{([^}]*)\}|\$([A-Za-z_][A-Za-z0-9_.]*)`)

// evInterpolatesCatalogue: written (a coordinate as written) interpolates
// a name whose head word is a catalogue's.
func (b *gradleBuild) evInterpolatesCatalogue(written string) bool {
	for _, m := range gradleInterpolation.FindAllStringSubmatch(written, -1) {
		expr := m[1] + m[2]
		b.ev.e.charge(1 + len(expr))
		if b.evNamesCatalogue(gradleTokens(expr, gradleLangOf(b.ev.file))) {
			return true
		}
	}
	return false
}

// evInterpolatesUnread: written (a coordinate's group and name as written)
// interpolates a plain name whose value the reader does not read
// (evValueUnread). Each name is charged to the work bound.
func (b *gradleBuild) evInterpolatesUnread(written string) bool {
	for _, m := range gradleInterpolation.FindAllStringSubmatch(written, -1) {
		expr := strings.TrimSpace(m[1] + m[2])
		b.ev.e.charge(1 + len(expr))
		if gradlePlainName(expr) && b.evValueUnread(expr) {
			return true
		}
	}
	return false
}

// accessor reads a name that stands where a coordinate would: a version
// catalogue's accessor (libs.guava, libs.bundles.testing) or a constant that
// holds a coordinate (Deps.guava). One that is neither declares nothing. A
// local or a project property named as the catalogue answers first, as in
// Gradle (evHeadHeld; whole-chunk review round 1, G-F1): which properties
// do is catalogueScope's (round 2, G2-1, G2-2). The accessor read through
// the project (project.libs.x, it., a block's parameter, rootProject.) is
// the catalogue's too, looked up on that project (round 3, G3-F3); a
// catalogue Gradle has and the reader did not read answers nothing here
// (evName says the file is not read).
func (b *gradleBuild) accessor(config, name string, platform bool) {
	key := strings.TrimSuffix(name, ".get")
	var on *gProject
	plain, catalogue := true, true
	if b.ev != nil {
		// The receiver taken off (evResolve). A name evResolve leaves
		// unknown is still looked up here: x.y inside a closure of another
		// object is unknown to evName, and a catalogue's accessor there is
		// the catalogue's, as before; a local of the head word (a loop's
		// element) hides it (evHeadHeld).
		r := b.evResolve(key)
		key, on = r.name, r.owner
		plain = on == b.ev.target && !r.explicitProject
		catalogue = !r.gradle && !r.ext && on != nil
		if _, rest, ok := strings.Cut(key, "."); ok && r.unknown && !b.ev.e.catalogueHead(key) && b.ev.e.catalogueHead(rest) {
			// p.libs.x where the reader does not know what p is (a
			// closure's parameter inside a closure of another object,
			// p.afterEvaluate { }, p.plugins.withId { },
			// gradle.afterProject { p -> }): it may be a project, whose
			// catalogue or property answers, or another object. The file
			// is not read (whole-chunk review round 4, G4-5: no row, in
			// silence). A name whose own head is a catalogue's
			// (libs.kotlin.x beside a kotlin catalogue) is that catalogue's
			// entry, read below.
			head, _, _ := strings.Cut(rest, ".")
			b.evHold(errGradleCatalogueUnresolved, head)
			return
		}
	}
	head, _, dotted := strings.Cut(key, ".")
	if b.ev != nil && b.ev.e.catUnread[head] != "" {
		catalogue = false
	}
	if b.ev != nil && catalogue && dotted && b.ev.e.catalogueMaybe(key) && !b.evHeadHeld(head, on, plain) {
		// The default catalogue's name is not known, and this may be it
		// (catalogueMaybe; whole-chunk review round 4, G4-8): what it names
		// is not known, and the file is not read, never a silent drop or
		// an ancestor's property in its place.
		b.evCatalogueUnread(head, b.ev.e.defaultUnknown, errGradleCatalogueNameUnknown)
		return
	}
	if decls, ok := b.libs.get(key); ok && catalogue && !b.evHeadHeld(head, on, plain) {
		if b.ev != nil {
			if clash := b.catalogueScope(head, on).clash; clash != nil {
				// In a closure Gradle runs at a time the reader cannot
				// place, an ancestor's property of the name may answer
				// instead (catalogueScope; G4-1): clash says which kind.
				b.evHold(clash, head)
				return
			}
		}
		if _, rest, _ := strings.Cut(key, "."); !b.probing && strings.HasPrefix(rest, "plugins.") {
			// A catalogue's plugin given to a configuration: Gradle refuses
			// the build (review of 0.29.317, PL9). Only a plugins {} alias
			// reads it (pluginRow).
			return
		}
		for _, d := range decls {
			// Each library is charged the bytes its row is built from (the
			// site evSiteOf formats: the file, the configuration and the
			// coordinate), so that a bundle given many times is stopped by
			// the work bound (the whole-branch review of 0.29.315 to
			// 0.29.319, round 1, E-1: 20,000 plugins aliases of a
			// 2,000-library bundle ran the loop 40 million times, uncharged;
			// a bundle given to a configuration again and again is the same
			// loop, its rows kept).
			if b.ev != nil && !b.ev.e.charge(1+len(b.ev.file)+len(config)+len(d.group)+len(d.artifact)) {
				return
			}
			b.noteClasspath(config, d.artifact)
			d.config, d.platform, d.forSubprojects, d.subOnly = config, platform, b.inShared, b.inSubOnly
			d.evSite = b.evSiteOf(d.group, d.artifact, config, platform)
			if b.ev != nil && b.ev.deferred > 0 {
				d.version, d.reason = "", model.VersionReasonValueNotRead
			}
			d.versionWritten = d.versionWritten || strings.Count(d.written, ":") >= 2
			b.decls = append(b.decls, d)
		}
		return
	}
	if b.ev != nil && catalogue && b.ev.e.maybeDefaultEntry(key) && !b.evHeadHeld(head, on, plain) {
		// An entry only the default file has, of a catalogue the settings
		// create that may be the default one (addCreated; whole-chunk
		// review round 5, G5-5): its if so, and Gradle fails otherwise.
		b.evCatalogueUnread(head, b.ev.e.defaultUnknown, errGradleCatalogueNameUnknown)
		return
	}
	if v, ok := b.lookup(name); ok && strings.Count(v, ":") >= 1 {
		b.coordinate(config, []gradleTok{{kind: 's', text: v}}, platform)
		return
	}
	if b.ev != nil && catalogue && b.ev.e.catalogueHead(key) && b.evHeadHeld(head, on, plain) {
		// A catalogue's name that something else holds (a local, a loop's
		// element, a closure's parameter, a property) whose value the
		// reader does not read as a coordinate: what it names is not
		// known, and the file is not read (whole-chunk review round 4,
		// G4-5, G4-6: no row, in silence). An entry no catalogue has, and
		// one Gradle keeps by an order of its own, name nothing here, as
		// before (Gradle fails on the first; the second is a known
		// difference).
		b.evHold(errGradleCatalogueUnresolved, head)
		return
	}
	if b.ev != nil && b.evValueUnread(name) {
		// A name whose value the reader does not read (def lib =
		// libs.kx, ext.lib = .., a loop's element, a closure's parameter,
		// a local of a closure Gradle runs later): the dependency it holds
		// is not known (whole-chunk review round 5, G5-6, G5-7: no row, in
		// silence).
		b.evHold(errGradleDependencyUnread, name)
	}
}

// value reads an expression that stands for one string: a string, a
// variable, or strings and variables joined by +. known is false when a
// part could not be read; written is the expression as it was written.
//
// A value is a version, a coordinate or an address: one longer than
// gradleInterpolatedLimit is none of them and is not known (0.29.209). The
// bound is on what is BUILT, piece by piece: `def x1 = x0 + x0`, line
// after line, doubles a value at every line, and a concatenation of n
// strings built with += copies what it has n times.
func (b *gradleBuild) value(toks []gradleTok) (v, written string, known bool) {
	if len(toks) > gradleValueTokens {
		return "", "", false
	}
	known = true
	var vb, wb strings.Builder
	add := func(sb *strings.Builder, s string) {
		if sb.Len()+len(s) > gradleInterpolatedLimit {
			known = false
			return
		}
		sb.WriteString(s)
	}
	for _, t := range toks {
		switch t.kind {
		case 's':
			s, ok := t.text, true
			if t.interp {
				s, ok = b.interpolate(t.text)
			}
			add(&vb, s)
			add(&wb, t.text)
			known = known && ok
		case 'i':
			s, ok := b.lookup(t.text)
			add(&vb, s)
			add(&wb, "$"+t.text)
			known = known && ok
		case 'p':
			if t.text != "+" {
				if b.ev != nil {
					// An expression the one-pass reader evaluates
					// (evExpr: ?:, a ? b : c, ==, findProperty...).
					ev := b.evExpr(toks)
					return ev.s, gradleWritten(toks), ev.known
				}
				return "", wb.String(), false
			}
		}
	}
	if !known {
		return "", wb.String(), false
	}
	return vb.String(), wb.String(), true
}

// coordinate reads group:artifact[:version[:classifier]][@extension], given
// as a string or as strings and variables joined by +.
func (b *gradleBuild) coordinate(config string, toks []gradleTok, platform bool) {
	// Each part of the written coordinate is interpolated on its own, so an
	// unread version does not cost the name.
	// Built in one buffer (a string added to at every token copied what
	// was built so far each time).
	if len(toks) > gradleValueTokens {
		return // longer than a coordinate can be (gradleValueTokens)
	}
	written, ok := gradleCoordinateText(toks)
	if !ok {
		return
	}
	parts := strings.Split(written, ":")
	if len(parts) < 2 {
		if b.ev != nil && b.evInterpolatesCatalogue(written) {
			// "${libs.kx.get()}": the whole coordinate is a catalogue's
			// entry turned into text, which the reader does not read
			// (G5-7: no row, in silence).
			b.evHold(errGradleDependencyUnread, written)
		}
		return
	}
	group, okG := b.interpolate(parts[0])
	artifact, okA := b.interpolate(parts[1])
	if !okG || !okA {
		if b.ev != nil && (b.evInterpolatesCatalogue(parts[0]+":"+parts[1]) || b.evInterpolatesUnread(parts[0]+":"+parts[1])) {
			// A group or a name written with a catalogue's entry (G5-7), or
			// with a name whose value the reader does not read (a loop's
			// variable, a closure's parameter, a local or a property of no
			// value known: whole-chunk review round 6, F9: for (d in [..])
			// { implementation "g:$d:1.0" } gave no row, in silence).
			b.evHold(errGradleDependencyUnread, written)
		}
		// Any other name that cannot be read names nothing, as before (a
		// group a plugin may set, a value given two values: a known
		// difference, the conflict rule of gradle_tree_test).
		return
	}
	version := ""
	if len(parts) >= 3 {
		raw := parts[2]
		if at := strings.LastIndexByte(parts[len(parts)-1], '@'); at >= 0 && len(parts) == 3 {
			raw = raw[:strings.LastIndexByte(raw, '@')]
		}
		b.lost = false
		if v, ok := b.interpolate(raw); ok {
			version = v
		} else if b.writtenWithUnread(raw) || b.lost || b.ev != nil {
			// (The evaluator: a version written with a name that has no
			// value here, read or not, has no version and says so: review
			// 46, L1.)
			// Written with a variable whose value was not read, or that the
			// build assigns twice with different values (0.29.277: the
			// second had no reason).
			before := len(b.decls)
			b.add(config, group, artifact, "", strings.ReplaceAll(written, "\x00", "$"), platform)
			if len(b.decls) > before {
				b.decls[len(b.decls)-1].reason = model.VersionReasonValueNotRead
			}
			return
		}
	} else if at := strings.IndexByte(artifact, '@'); at >= 0 {
		artifact = artifact[:at]
	}
	b.add(config, group, artifact, version, strings.ReplaceAll(written, "\x00", "$"), platform)
}

// add records a declaration, if it names a package.
func (b *gradleBuild) add(config, group, artifact, version, written string, platform bool) {
	group, artifact = strings.TrimSpace(group), strings.TrimSpace(artifact)
	if b.ev == nil {
		version = strings.TrimSpace(version)
	}
	// A coordinate with no group (':tests:1.0', or name: 'tests') is a
	// declaration: a file from a flatDir, which no registry holds. It is
	// kept under the name ":tests", and the inventory records why it has no
	// row (no_namespace). project(':core') is a call and never reaches here.
	if artifact == "" || strings.ContainsAny(group+artifact, "\x00${}()\"' \t") {
		return
	}
	versionWritten := strings.Count(written, ":") >= 2
	if b.ev != nil {
		// Gradle keeps what the string holds: trailing blanks from a
		// gradle.properties value stay part of the version (plan D9).
		if !gradleIsVersion(strings.TrimRight(version, " \t\f")) {
			version = ""
		}
	} else if !gradleIsVersion(version) {
		version = ""
	}
	d := gradleDecl{config: config, group: group, artifact: artifact, version: version, written: written,
		platform: platform, enforced: platform && b.enforcing, versionWritten: versionWritten, forSubprojects: b.inShared, subOnly: b.inSubOnly,
		evSite: b.evSiteOf(group, artifact, config, platform)}
	if b.ev != nil && b.ev.deferred > 0 {
		// Declared in a closure that runs later or never: its values are
		// not the ones at this point (review 46).
		d.version, d.reason = "", model.VersionReasonValueNotRead
	}
	b.noteClasspath(config, artifact)
	b.decls = append(b.decls, d)
}

// noteClasspath is the one place a dependency of the project's buildscript
// classpath is noted: a jar there may be a plugin, which a descendant's
// versionless plugins {} entry may then be (pluginSettingsVersion). Called
// by every writer of a row (add, and the catalogue accessor's: review of
// 0.29.317, PL4, the accessor's path did not note it).
func (b *gradleBuild) noteClasspath(config, artifact string) {
	ev := b.ev
	if config != "classpath" || ev == nil || ev.target == nil || ev.manifest != ev.target.buildFile {
		return
	}
	if id, marker := strings.CutSuffix(artifact, ".gradle.plugin"); marker {
		if !b.inPluginRow && !b.probing {
			// (pluginRow's own: its alias probe, its add, are not this.)
			// A plugin's marker written as a classpath coordinate: the
			// plugin is on this classpath, as a plugins {} entry puts it
			// (round 5, R5-4).
			if ev.target.pluginIDs == nil {
				ev.target.pluginIDs = map[string]bool{}
			}
			ev.target.pluginIDs[id] = true
		}
		return
	}
	ev.target.hasClasspath = true
}

// gradleIsVersion reports whether s is one version: not empty, and not a
// range, a dynamic version ("1.+", "latest.release") or an expression.
func gradleIsVersion(s string) bool {
	if s == "" || strings.HasPrefix(s, "latest.") {
		return false
	}
	return !strings.ContainsAny(s, "\x00$+[](){},\"' \t")
}

// interpolate replaces $name, $dotted.name and ${expression} in s. ok is
// false when one of them could not be read.
func (b *gradleBuild) interpolate(s string) (out string, ok bool) {
	if len(s) > gradleInterpolatedLimit {
		return s, false // not a coordinate or a version, whatever it holds
	}
	ok = true
	kotlin := b.ev != nil && strings.HasSuffix(b.ev.file, ".kts")
	var sb strings.Builder
	for i := 0; i < len(s); i++ {
		if sb.Len() > gradleInterpolatedLimit {
			return s, false
		}
		if s[i] == '\\' && i+1 < len(s) {
			// An escape: \$ is a dollar, not a template (Groovy and Kotlin;
			// review 47, O3); \\, \" and \' their character.
			switch c := s[i+1]; c {
			case '$', '\\', '"', '\'':
				sb.WriteByte(c)
				i++
				continue
			}
			sb.WriteByte(s[i])
			continue
		}
		if s[i] != '$' || i+1 >= len(s) {
			sb.WriteByte(s[i])
			continue
		}
		if s[i+1] == '{' {
			end := strings.IndexByte(s[i:], '}')
			if end < 0 {
				return s, false
			}
			v, found := b.lookup(s[i+2 : i+end])
			ok = ok && found
			sb.WriteString(v)
			i += end
			continue
		}
		if !gradleIdentStart(s[i+1]) {
			sb.WriteByte(s[i])
			continue
		}
		j := i + 1
		for j < len(s) && (gradleIdentPart(s[j]) || (!kotlin && s[j] == '.' && j+1 < len(s) && gradleIdentStart(s[j+1]))) {
			j++
		}
		path := s[i+1 : j]
		found := false
		if b.ev != nil {
			// Groovy: "$a.b.c" is the property path a.b.c, whole (a part
			// that is not there fails the build: "$v.Final" of a string);
			// Kotlin: "$a.b" is a, then the text ".b" (review 47, O4).
			if v, has := b.lookup(path); has {
				sb.WriteString(v)
				found = true
			}
		} else {
			// Read as syntax (buildSrc constants): the longest dotted path
			// that names a variable; what follows it is text.
			for {
				if v, has := b.lookup(path); has {
					sb.WriteString(v)
					sb.WriteString(s[i+1+len(path) : j])
					found = true
					break
				}
				cut := strings.LastIndexByte(path, '.')
				if cut < 0 {
					break
				}
				path = path[:cut]
			}
		}
		ok = ok && found
		i = j - 1
	}
	if sb.Len() > gradleInterpolatedLimit {
		return s, false
	}
	return sb.String(), ok
}

// gradleWritesCopy: a written name that goes through the properties map
// of a project or of its extra properties (properties.v, ext.properties,
// project.getProperties().v): the map is a copy.
func gradleWritesCopy(name string) bool {
	parts := strings.Split(name, ".")
	for k, part := range parts {
		if part == "properties" || part == "getProperties" {
			return k < len(parts)-1 || k > 0 // properties.x, ext.properties[..]; not a name "properties" alone
		}
		if part != "project" && part != "rootProject" && part != "ext" && part != "extra" && part != "this" {
			return false
		}
	}
	return false
}

// gradleVarNameBrackets rewrites the bracket and call forms of a variable's
// name to the dotted one. Built once: it was built at every call.
var gradleVarNameBrackets = strings.NewReplacer(`["`, ".", `"]`, "", `['`, ".", `']`, "", `("`, ".", `")`, "", `('`, ".", `')`, "")

// gradleVarName reduces the ways a build file names a variable to one:
// rootProject.ext.x, project.x, ext.x, extra["x"], property("x"),
// versions["x"] are x, x, x, x, x and versions.x.
func gradleVarName(expr string) string {
	e := strings.TrimSpace(expr)
	for _, suffix := range []string{".toString()", ".get()", " as String"} {
		e = strings.TrimSuffix(e, suffix)
	}
	e = gradleVarNameBrackets.Replace(e)
	for changed := true; changed; {
		changed = false
		for _, prefix := range []string{"rootProject.", "project.", "gradle.", "ext.", "extra.", "property.", "findProperty.", "properties."} {
			if strings.HasPrefix(e, prefix) {
				e, changed = e[len(prefix):], true
			}
		}
	}
	return e
}

// lookup is the value of the variable an expression names. Read by the
// evaluator (evLookup) in Gradle's order; outside it (the constants of
// buildSrc, read as syntax) a name is the file's own assignment, else one of
// the constants known.
func (b *gradleBuild) lookup(expr string) (string, bool) {
	if b.ev != nil {
		return b.evLookup(expr)
	}
	name := gradleVarName(expr)
	if b.conflicted[name] {
		b.lost = true
		return "", false
	}
	if v, ok := b.own[name]; ok {
		return v, true
	}
	v, ok := b.consts[name]
	return v, ok
}

// set gives a variable its value: on the project the evaluator reads for
// (evSet); outside it (constants read as syntax) in the file's own
// assignments, where a second, different value makes the name unknown.
func (b *gradleBuild) set(name, value string) {
	if b.ev != nil {
		b.evSet(name, gVal{s: value, known: true})
		return
	}
	if b.conflicted[name] {
		return
	}
	if earlier, assigned := b.own[name]; assigned && earlier != value {
		b.conflicted[name] = true
		return
	}
	b.own[name] = value
}

// gradleTypeWords open a block that names a type.
var gradleTypeWords = map[string]bool{"object": true, "class": true, "interface": true, "enum": true}

// gradlePropertyBlocks are the blocks (and "", the top of the file) in which
// a plain assignment sets a property that a version expression can name.
var gradlePropertyBlocks = map[string]bool{"": true, "ext": true, "extra": true, "allprojects": true, "subprojects": true}

// gradleTypedName reads a Groovy typed declaration at stmt[j:]: a type (a
// word whose last part begins with a capital letter, or a primitive; type
// arguments <..> and array brackets after it), a plain name, then = (not
// ==). It answers the name's index, or -1. String, a modifier
// (gradleModifiers), is read before j: its brackets are read here.
func gradleTypedName(stmt []gradleTok, j int) int {
	if j >= len(stmt) {
		return -1
	}
	k := j
	switch t := stmt[j]; {
	case t.kind == 'i' && gradleTypeWord(t.text):
		k++
	case t.kind == 'p' && t.text == "[" && j > 0 && stmt[j-1].text == "String":
	default:
		return -1
	}
	for depth := 0; k < len(stmt) && k-j <= gradleParamTokens; {
		t := stmt[k]
		switch {
		case t.kind == 'p' && t.text == "<":
			depth++
		case t.kind == 'p' && t.text == ">" && depth > 0:
			depth--
		case depth > 0 && (t.kind == 'i' || (t.kind == 'p' && (t.text == "," || t.text == "?" || t.text == "[" || t.text == "]"))):
		case depth == 0 && t.kind == 'p' && t.text == "[" && k+1 < len(stmt) && stmt[k+1].kind == 'p' && stmt[k+1].text == "]":
			k++
		case depth == 0 && t.kind == 'i' && !strings.Contains(t.text, ".") && k+1 < len(stmt) && stmt[k+1].kind == 'p' && stmt[k+1].text == "=" &&
			!(k+2 < len(stmt) && stmt[k+2].kind == 'p' && stmt[k+2].text == "="):
			return k
		default:
			return -1
		}
		k++
	}
	return -1
}

// gradleTypeWord: a word that names a type (gradleTypedName).
func gradleTypeWord(w string) bool {
	switch w {
	case "int", "long", "short", "byte", "char", "boolean", "float", "double":
		return true
	}
	last := w[strings.LastIndexByte(w, '.')+1:]
	return last != "" && last[0] >= 'A' && last[0] <= 'Z'
}

// gradleModifiers are the words that may come before a variable's name.
var gradleModifiers = map[string]bool{
	"def": true, "val": true, "var": true, "const": true, "final": true, "private": true, "public": true, "internal": true,
	"static": true, "String": true, "lateinit": true,
}

// assignment reads the statement at toks[i] when it gives a variable a
// string, or a map of strings. block is the named block it is in.
func (b *gradleBuild) assignment(toks []gradleTok, i int, block, qual string) {
	stmt, _ := b.statement(toks, i)
	if len(stmt) < 3 {
		return
	}
	head := stmt[0].text
	if head == "apply" {
		b.applyFrom(b.unparen(stmt[1:]))
		return
	}
	// set("name", "value") on ext or extra, or inside their block.
	if b.ev != nil && (head == "setProperty" || strings.HasSuffix(head, ".setProperty")) {
		// Project.setProperty / ext.setProperty(name, value): the named
		// property is set (review 46).
		head = strings.TrimSuffix(head, "Property")
	}
	if base, isSet := strings.CutSuffix(head, ".set"); head == "set" || isSet {
		if head == "set" || gradleVarName(base+".") == "" {
			// Two parts and no more: a third is looked for, and no further.
			parts, more := b.parts(b.unparen(stmt[1:]), 2)
			if !more && len(parts) == 2 && len(parts[0]) == 1 && parts[0][0].kind == 's' {
				b.evBegin(head, false)
				b.quoted = true
				b.assign(parts[0][0].text, parts[1])
				b.quoted = false
				b.evEnd()
			} else if b.ev != nil && len(parts) >= 1 {
				// A name worked out by code: any name (plan section 2).
				b.evWild(head)
			}
		}
		return
	}
	// ext.properties.v = .., project.properties['v'] = ..: a write into the
	// map properties returns, which is a copy (DefaultExtraPropertiesExtension
	// .getProperties, DefaultProject.getProperties): nothing is set (review
	// 47, I3). The name a READ resolves through properties is the property
	// (gradleVarName); a write's is not.
	if gradleWritesCopy(head) && len(stmt) >= 2 && (stmt[1].text == "=" || stmt[1].text == "[" || stmt[1].text == ".") {
		if b.ev != nil {
			b.ev.sets++
		}
		return
	}
	// ext["name"] = "value"; extra["name"] = "value".
	if len(stmt) >= 6 && stmt[1].kind == 'p' && stmt[1].text == "[" && stmt[2].kind == 's' && stmt[3].text == "]" && stmt[4].text == "=" && gradleVarName(head+".") == "" {
		b.evBegin(head, false)
		b.quoted = true
		b.assign(stmt[2].text, stmt[5:])
		b.quoted = false
		b.evEnd()
		return
	}
	// [modifiers] name [: Type] = value   |   val name by extra("value")
	j := 0
	declared := false
	for j < len(stmt) && stmt[j].kind == 'i' && gradleModifiers[stmt[j].text] {
		j++
		declared = true
	}
	if b.ev != nil {
		// Groovy's typed declaration (Map libs = .., List<String> v = ..):
		// a local, as def's is (whole-chunk review round 4, G4-6: it was
		// no declaration, and the catalogue answered for its name).
		if k := gradleTypedName(stmt, j); k >= 0 {
			j, declared = k, true
		}
	}
	if j >= len(stmt) || stmt[j].kind != 'i' {
		return
	}
	name := stmt[j].text
	if b.ev != nil {
		// it.ext.x, p.ext.x inside a block run on a project: the target's.
		if r, onTarget := b.evReceiver(name); onTarget {
			name = r
		}
	}
	j++
	if j+1 < len(stmt) && stmt[j].kind == 'p' && stmt[j].text == ":" && stmt[j+1].kind == 'i' {
		j += 2 // a Kotlin type
	}
	if j >= len(stmt) {
		return
	}
	switch {
	case stmt[j].kind == 'i' && stmt[j].text == "by" && declared:
		rest := stmt[j+1:]
		if len(rest) >= 2 && rest[0].kind == 'i' && (rest[0].text == "extra" || strings.HasSuffix(rest[0].text, ".extra")) {
			b.evBegin("extra", false)
			b.assign(name, b.unparen(rest[1:]))
			b.evEnd()
		} else if b.ev != nil && len(rest) >= 1 && rest[0].kind == 'i' && (rest[0].text == "project" || rest[0].text == "rootProject") {
			// val x: String by project: the project property x, read here.
			b.evByProject(name, rest[0].text)
		} else if b.ev != nil && len(rest) == 1 && rest[0].kind == 'i' && (rest[0].text == "extra" || rest[0].text == "project.extra" || rest[0].text == "rootProject.extra") {
			// val x: String by rootProject.extra: the extra property x of
			// that project, read here (Kotlin's delegate reads it).
			v, ok := b.evName(strings.TrimSuffix(rest[0].text, "extra") + "ext." + name)
			if !ok {
				v = gVal{}
			}
			b.ev.declare(name, v)
			b.ev.sets++
		}
	case stmt[j].kind == 'p' && stmt[j].text == "=":
		// A plain "name = value" sets a property of the project where it is
		// written at the top of the file or for all projects ("version =
		// '1.0'", read back as ${project.version}), and a variable inside an
		// ext block. Inside any other block it configures that block
		// (android { ndkVersion = "25" }) and is no variable.
		normal := gradleVarName(name)
		other := !declared && normal == name && !gradlePropertyBlocks[block] && !gradleControlFlow[block]
		if other && b.ev == nil {
			return
		}
		if declared {
			normal = qual + normal // a constant of an object: Versions.kotlin
		}
		b.evBegin(name, declared)
		if b.ev != nil {
			// A plain assignment in a closure of another object (java { },
			// dependencies { }, configurations { }): the evaluator decides
			// whose name it is (evSet).
			b.ev.objBlock = other && !b.ev.local && b.ev.inExt == 0 && b.ev.rootExt == 0
			if b.ev.aliasName != "" {
				normal = b.ev.aliasName
			}
		}
		b.assign(normal, stmt[j+1:])
		b.evEnd()
	}
}

// applyFrom records the file an "apply from: ..." statement names: a
// string, or file('x') / rootProject.file('x'). The path is kept as written;
// the tree reader resolves it.
func (b *gradleBuild) applyFrom(args []gradleTok) {
	for _, part := range b.fromParts(args, &b.fromsRead) {
		if len(part) < 3 {
			continue
		}
		v := part[2:]
		switch {
		case v[0].kind == 's':
			b.applies = append(b.applies, v[0].text)
		case v[0].kind == 'i' && strings.HasSuffix(v[0].text, "file") && len(v) >= 4 && v[2].kind == 's':
			path := v[2].text
			if strings.HasPrefix(v[0].text, "rootProject.") {
				path = "$rootDir/" + path
			}
			b.applies = append(b.applies, path)
		}
	}
}

// assign gives name the value toks stand for: a string, or a map of strings
// ([a: '1', b: '2'] or mapOf("a" to "1")), whose entries become name.a.
func (b *gradleBuild) assign(name string, toks []gradleTok) {
	name = gradleVarName(name)
	if name == "" || len(toks) == 0 {
		return
	}
	inner := toks
	isMap := false
	switch {
	case toks[0].kind == 'p' && toks[0].text == "[":
		if b.encloses(toks, 0) {
			inner, isMap = toks[1:len(toks)-1], true
		}
	case toks[0].kind == 'i' && (toks[0].text == "mapOf" || toks[0].text == "mutableMapOf") && len(toks) >= 3:
		if toks[1].kind == 'p' && toks[1].text == "(" && b.encloses(toks, 1) {
			inner, isMap = toks[2:len(toks)-1], true
		}
	}
	if isMap && b.ev != nil && toks[0].text == "[" && gradleIsList(inner) {
		// A Groovy list ([..] whose elements are no key: value). Its
		// length is kept (a condition on it: gTruth); its elements are
		// not read, and a configuration given the name leaves the file
		// unread (evValueUnread; round 6, G6-6: def deps = ['g:q:2.0'];
		// implementation deps gave no row, in silence, in 0.29.313; the
		// element reading of 0.29.314 was taken out in 0.29.315).
		n := 0
		if len(inner) > 0 {
			n = len(gradleSplit(inner))
		}
		b.ev.e.charge(1 + len(inner))
		b.evSet(name, gVal{s: strconv.Itoa(n), known: true, isMap: true, isList: true})
		return
	}
	if isMap && b.ev != nil {
		b.evSet(name, gVal{known: true, isMap: true})
	}
	if b.ev != nil && !isMap && gradleNoCoordinateCall(toks) {
		// def p = project(':core'), ext.jars = files('a.jar'): the
		// repository's own project or files, no external coordinate
		// (whole-chunk review round 6, G6-1: a configuration given the name
		// left the file unread; P6, P7, P8, P9).
		b.evSet(name, gVal{noCoord: true})
		return
	}
	if b.ev != nil && !isMap && len(toks) == 1 && toks[0].kind == 'i' {
		// def p = project, def e = ext: an alias (evResolve follows it).
		alias := map[string]string{"project": "project", "rootProject": "root", "project.rootProject": "root", "gradle.rootProject": "root",
			"ext": "ext", "project.ext": "ext", "extensions.extraProperties": "ext", "project.extensions.extraProperties": "ext",
			"rootProject.ext": "rootext"}[toks[0].text]
		if alias != "" {
			b.evSet(name, gVal{alias: alias})
			return
		}
	}
	if !isMap {
		v, _, ok := b.value(toks)
		if ok {
			b.set(name, v)
		} else if b.ev != nil {
			// Set to what the reader cannot work out: unknown from here.
			b.evSet(name, gVal{})
		} else if len(toks) > gradleValueTokens || strings.ContainsAny(name, ".-") {
			// Too long to be read; or a name only a property of the project
			// can have (projectProperty), given something that is not a
			// value read here (a call, a condition): the build sets it, and
			// to what is not known (0.29.217, review round 10: nothing was
			// noted, and a BOM's own value was stored as if the build set
			// none).
			b.notRead(name)
		}
		return
	}
	for _, entry := range gradleSplit(inner) {
		if len(entry) < 3 || (entry[0].kind != 'i' && entry[0].kind != 's') {
			continue
		}
		sep := entry[1]
		if !(sep.kind == 'p' && sep.text == ":") && !(sep.kind == 'i' && sep.text == "to") {
			continue
		}
		if v, _, ok := b.value(entry[2:]); b.ev != nil {
			b.evSet(gEntryKey(name, entry[0].text), gVal{s: v, known: ok, entry: true})
		} else if ok {
			b.set(name+"."+entry[0].text, v)
		}
	}
}

// encloses reports whether the bracket at toks[open] is closed by the last
// token of toks: what follows it is one bracketed list, and nothing after.
func (b *gradleBuild) encloses(toks []gradleTok, open int) bool {
	if at, ok := b.idx.place(toks); ok {
		return int(b.idx.partner[at+open]) == at+len(toks)-1
	}
	if len(toks) > gradleMapTokens {
		return false
	}
	// As the index pairs them (gradleIndex.finish): a parenthesis with the
	// last one left open, a square bracket likewise, each kind on its own.
	var round, square []int
	for j := open; j < len(toks); j++ {
		if toks[j].kind != 'p' {
			continue
		}
		switch toks[j].text {
		case "(":
			round = append(round, j)
		case "[":
			square = append(square, j)
		case ")":
			if len(round) > 0 {
				if round[len(round)-1] == open {
					return j == len(toks)-1
				}
				round = round[:len(round)-1]
			}
		case "]":
			if len(square) > 0 {
				if square[len(square)-1] == open {
					return j == len(toks)-1
				}
				square = square[:len(square)-1]
			}
		}
	}
	return false
}

// notRead records a variable whose value is longer than is read.
func (b *gradleBuild) notRead(name string) {
	if b.ev != nil {
		b.evSet(name, gVal{})
	}
	if b.unread == nil {
		b.unread = map[string]bool{}
	}
	b.unread[name] = true
}

// writtenWithUnread reports a version written with a variable whose value
// was not read (notRead): the variable itself, or an entry of it when it is
// a map.
func (b *gradleBuild) writtenWithUnread(raw string) bool {
	for name := range b.unread {
		for _, lead := range []string{"$" + name, "${" + name} {
			for at := strings.Index(raw, lead); at >= 0; {
				rest := raw[at+len(lead):]
				// The name whole: not the start of a longer one.
				if rest == "" || !(rest[0] == '_' || rest[0] >= '0' && rest[0] <= '9' || rest[0] >= 'a' && rest[0] <= 'z' || rest[0] >= 'A' && rest[0] <= 'Z') {
					return true
				}
				next := strings.Index(rest, lead)
				if next < 0 {
					break
				}
				at += len(lead) + next
			}
		}
	}
	return false
}

// gradleScope is the scope a configuration's dependencies have, from its
// name: a test configuration's are development dependencies (as before this
// reader), an annotation processor's or the build script's own are build
// dependencies, and every other configuration's are runtime.
func gradleScope(config string) string {
	c := strings.ToLower(config)
	switch {
	case strings.Contains(c, "test"):
		return model.ScopeDev
	case c == "classpath" || strings.HasSuffix(c, "annotationprocessor") || strings.HasPrefix(c, "kapt") || strings.HasPrefix(c, "ksp"):
		return model.ScopeBuild
	}
	return model.ScopeRuntime
}

func (b *gradleBuild) libyearDeps() []model.LibyearDep {
	var deps []model.LibyearDep
	for _, d := range b.decls {
		deps = append(deps, model.LibyearDep{
			Name: d.group + ":" + d.artifact, Version: d.version, Requirement: d.written,
			Type: gradleScope(d.config), Manager: "maven", BOMImport: d.platform,
			ManagedEntry: d.managed, VersionSource: d.source, VersionHosts: d.hosts, VersionReason: d.reason,
		})
	}
	return deps
}

// mavenBom reads "mavenBom 'g:a:v'" of Spring's dependency-management
// plugin: a BOM applied to the project, with no row of its own.
func (b *gradleBuild) mavenBom(toks []gradleTok, i int) {
	stmt, _ := b.statement(toks, i)
	args := b.unparen(stmt[1:])
	if len(args) == 0 || args[0].kind != 's' {
		return
	}
	before := len(b.decls)
	b.coordinate("mavenBom", args, true)
	if len(b.decls) > before {
		for _, d := range b.decls[before:] {
			d.forConfig = b.forConfig
			b.boms = append(b.boms, d)
		}
		b.decls = b.decls[:before]
	}
}

// bomProperty reads a statement of a mavenBom's closure: bomProperty 'name',
// 'value', or bomProperties([name: 'value', ...]). They are properties of
// the BOM for this import (the last mavenBom read), over the BOM's own.
func (b *gradleBuild) bomProperty(toks []gradleTok, i int) {
	stmt, _ := b.statement(toks, i)
	if len(stmt) < 2 || len(b.boms) == 0 {
		return
	}
	bom := &b.boms[len(b.boms)-1]
	set := func(name string, value []gradleTok) {
		if v, _, ok := b.value(value); ok && name != "" {
			if bom.bomProps == nil {
				bom.bomProps = map[string]string{}
			}
			bom.bomProps[name] = v
		}
	}
	args := b.unparen(stmt[1:])
	if stmt[0].text == "bomProperty" {
		if parts, more := b.parts(args, 2); !more && len(parts) == 2 && len(parts[0]) == 1 && parts[0][0].kind == 's' {
			set(parts[0][0].text, parts[1])
		}
		return
	}
	if len(args) >= 2 && args[0].kind == 'p' && args[0].text == "[" && b.encloses(args, 0) {
		args = args[1 : len(args)-1]
	}
	for _, entry := range gradleSplit(args) {
		if len(entry) >= 3 && entry[0].kind == 's' && entry[1].kind == 'p' && entry[1].text == ":" {
			set(entry[0].text, entry[2:])
		}
	}
}

// gradleUnreadProperty stands for the value of a project property the build
// assigns in a way that is not read (projectProperty). No coordinate has a
// NUL in it, so one made with it is never asked of a repository
// (remotePom); what a BOM manages through it has no version, and the reason
// says so (model.VersionReasonValueNotRead: gradle_tree.go).
const gradleUnreadProperty = "\x00value-not-read"

// projectProperty is the value the build gives a property that a BOM of
// Spring's dependency-management plugin sets: the plugin reads a BOM with
// the project's properties over the BOM's own (ext['slf4j.version'] =
// '1.7.20' is how a Spring Boot build changes a managed version).
//
// Only for a name that no local variable can have (it holds a "." or a
// "-"): a "def" or "val" of the file is not a property of the project, and
// is not told apart from one here. And, in the file itself, only from the
// assignments that are SURE to be a property of this project with a value
// that is read (sure, the set the apply-order rule uses: a property
// assigned at the top of the file, once, to a literal). Narrowed in
// 0.29.217 (review round 10): any variable of the file with a dotted name
// was taken, so one assigned inside subprojects { } changed the root
// project's own versions, one assigned under a condition was taken as
// unconditional, and the entry of a map (ext.slf4j = [version: '1']) was
// read as the property slf4j.version.
//
//   - assigned surely: its value;
//   - an entry of a map, and assigned in no other way: no property, the
//     BOM's own value stands (as until 0.29.215). A name that is a map's
//     entry and is assigned directly too is judged by its direct
//     assignments alone (0.29.218, review round 11: the map was asked
//     first, and hid a property the file surely sets). "Directly" is by a
//     quoted key (gradleBuild.quoted); a dotted write of the entry
//     (ext.x.version = ...) is a write into the map and counts for
//     nothing here (0.29.219). Such a name is not looked for in the files
//     above or in gradle.properties: a known difference;
//   - assigned in any other way (in a block, under a condition, twice with
//     different values, to something that is not a literal): the build
//     sets it and to what is not known: gradleUnreadProperty;
//   - not assigned by the file: what the files above it, the scripts they
//     apply and gradle.properties give it.
func (b *gradleBuild) projectProperty(name string) (value string, known bool) {
	if !strings.ContainsAny(name, ".-") || b.evFinal == nil {
		return "", false
	}
	v, found := b.evFinal(name)
	switch {
	case !found:
		return "", false
	case !v.known:
		return gradleUnreadProperty, true
	}
	return v.s, true
}

// plugin reads one line of a plugins block: id 'x' [version 'y'].
func (b *gradleBuild) plugin(toks []gradleTok, i int) {
	stmt, _ := b.statement(toks, i)
	id, version := "", ""
	if at, ok := b.idx.place(stmt); ok {
		// From the index: the first string that is not empty is the id; the
		// LAST string after it that follows the word `version` is the
		// version; the word
		// `apply` anywhere says the plugin is not applied here.
		x, end := b.idx, at+len(stmt)
		if int(x.nextApply[at]) < end {
			return // "apply false": declared for others, not applied here
		}
		first := int(x.nextString[at])
		if first >= end {
			return
		}
		id = x.flat[first].text
		if v := int(x.lastVersion[end]); v > first {
			t := x.flat[v]
			version = t.text
			if t.interp {
				version, _ = b.interpolate(t.text)
			}
		}
	} else {
		for j, t := range stmt {
			if t.kind != 's' {
				continue
			}
			if id == "" {
				id = t.text
			} else if j > 0 && stmt[j-1].kind == 'i' && stmt[j-1].text == "version" {
				version = t.text
				if t.interp {
					version, _ = b.interpolate(t.text)
				}
			}
		}
		for _, t := range stmt {
			if t.kind == 'i' && t.text == "apply" {
				return // "apply false": declared for others, not applied here
			}
		}
	}
	if id != "" {
		if b.plugins == nil {
			b.plugins = map[string]string{}
		}
		b.plugins[id] = version
	}
}

// pluginRow is one statement of a project's own plugins {} block as the
// row of its build script's dependency Gradle declares for it, the plugin's
// marker <id>:<id>.gradle.plugin (0.29.317; operator: plugins {} entries
// are rows, as buildscript { classpath } ones are). Gradle 9.9.3's answers
// (summary/_g0lab/oracle-fixtures/0317-*.json, TestPluginsBlock*):
//   - a version written, apply false or not: a row of that version (one the
//     reader cannot read: the row, withheld); an entry continued on the
//     next line (pluginContinued) is read with its continuation, and one
//     continued in a way the reader does not read is withheld;
//   - a core plugin (java, org.gradle.*): no row;
//   - no version: pluginGivesRow and pluginSettingsVersion;
//   - alias(libs.plugins.x): the catalogue's entry, through the accessor's
//     own rules; `kotlin-dsl` and `embedded-kotlin`: the Kotlin DSL's
//     plugins at the running Gradle's version, which is not read (withheld).
//
// Only the project's own build file: a precompiled script plugin's or an
// applied script's plugins are not the project's rows.
//
// Read on its own (readGradleBuild, gEval.alone: a file whose project is
// not known, gradleEvalDeclared, whose rows are all withheld; the name
// inventory), only an entry whose version is written, or a Kotlin DSL
// accessor, gives a row: whether a versionless one is an ancestor's plugin
// is not known, and no catalogue is read for alias(..).
func (b *gradleBuild) pluginRow(toks []gradleTok, i int) {
	if !b.pluginOwn() {
		return
	}
	if b.inPluginSpan(toks, i) {
		// A line that begins inside the brackets of the statement before
		// it (a "{}" inside them begins the line again): part of that
		// statement, which was read (or marked the project) as a whole,
		// never an entry of its own (the whole-branch review of 0.29.315
		// to 0.29.328, round 10, C10-1). Read as an entry, each such line
		// ran to its far partner: plugins { id( then n lines of {} id( was
		// n squared work, and from 80 KB the build was refused, every row
		// lost, where 0.29.316 read 8 MiB (TestGradleHostileFamilies-
		// ScaleLinearly r10-farhead, r10-farclosed, r10-faralias,
		// r10-farmixed). O(1). The first such line read as an entry
		// (inside an unclosed entry or a statement that is no entry) is
		// read once, to its far partner, and its span covers the rest.
		return
	}
	ev := b.ev
	alone := ev.e.alone
	stmt, next := b.statement(toks, i)
	var req gradlePluginReq
	full := stmt
	contUnread := false
	if b.unclosed(stmt) {
		// A bracket of the entry is never closed as the reader reads it:
		// its statement runs to the end of the file. Either Gradle refuses
		// the script, or the tokenizer misread a comment or a string
		// (Kotlin's nested /* a /* b */ ( */, a '{' in a ${..} template),
		// and Gradle reads the entry. Its head (id(..), kotlin(..),
		// alias(..), id 'x', `name`) read from the index, the entry is read
		// as an entry continued in a way the reader does not read
		// (contUnread: its row withheld) and the project is not marked; an
		// entry whose head is not read either is marked, as below (the
		// whole-branch review of 0.29.315 to 0.29.327, round 9, B9-1: the
		// root's row was dropped and the project marked, where Gradle 9.9.3
		// declares the root's y 1.0 and the child's x 2.0 and 0.29.326
		// withheld y and kept 2.0, WB/r9-B/out/oracle-q1.txt u01, u10, u16).
		// O(1) for each such entry (unclosedHead): every entry after it
		// begins again inside it, and reading each to the end
		// (pluginSafeCalls, pluginContinued, pluginLambdaAsks) was N
		// squared work, charged (the scaling guard,
		// TestGradleHostileFamiliesScaleLinearly r5-b_head_unclosed: x13.9
		// for four times the input, where 0.29.316 was linear).
		//
		// The project is marked whether the head reads or not (round 10,
		// B10-2): the rest of the statement, which the reader does not
		// delimit, may hold a lambda that asks for a plugin
		// (pluginLambdaAsks, which an unclosed entry does not run: .also {
		// id("x") } after a misread comment, apply (id("x") != null)), and
		// unmarked the child stored pluginManagement's 2.0 where Gradle
		// 9.9.3 declares nothing in the child (WB/r10-B/out/oracle-b10.txt
		// u20, u21, u23). The head's row is kept, withheld (B9-1).
		if !alone {
			ev.target.markLogicPlugin()
		}
		if req = b.unclosedHead(stmt); !req.ok {
			return
		}
		contUnread = true
	} else {
		var end int
		full, _, end = b.pluginContinued(toks, b.pluginSafeCalls(stmt), next)
		b.pluginSpan = gradlePluginSpan{toks: &toks[0], lo: i, hi: end}
		if !alone && !ev.target.logicPlugin() && b.pluginLambdaAsks(toks, full, end) {
			// A lambda of the entry asks for a plugin (round 6, W-3): marked,
			// as a statement that is no entry is (pluginOther).
			ev.target.markLogicPlugin()
		}
	}
	// contUnread: the entry goes on, on its line or past it
	// (pluginContinued), in a way the reader does not read; its version is
	// written and not read. The entry is then read as its head alone, the
	// id(..), kotlin(..), alias(..) or `accessor` it starts with
	// (pluginHead), so the plugin is on the project's classpath as Gradle
	// puts it there (the whole-branch review of 0.29.315 to 0.29.322, round
	// 4, O-3(a): id("x").version("1.0").also { } gave no row and left the
	// child's versionless x at pluginManagement's 2.0, where Gradle 9.9.3
	// declares the root's x and nothing in the child). An entry whose head
	// is not read either (id("com.example." + "x")) may be any plugin: the
	// project is marked, as for a plugin of the build's own logic, so a
	// child's versionless entry is withheld.
	if !contUnread {
		req = gradlePluginRequest(full)
	}
	if !req.ok {
		if req = b.pluginHead(full); !req.ok {
			if !alone {
				ev.target.markLogicPlugin()
			}
			return
		}
		contUnread = true
	}
	id, version, reason := req.id, "", ""
	written := req.version != nil
	switch {
	case req.alias != "" && alone:
		return
	case req.alias != "":
		before := len(b.decls)
		b.probing, b.probeHeld = true, false
		b.accessor("classpath", req.alias, false)
		b.probing = false
		if b.probeHeld || len(b.decls) != before+1 {
			// No entry, or one the reader does not know (a catalogue it did
			// not read: vscode-gradle's): its name is not known, so it has
			// no row, and the file's other rows stand (a known difference).
			// It may be any plugin, one on whose classpath a child's plugin
			// is or an included build's: the project is marked, so a
			// child's versionless entry is withheld (round 4, O-2: the
			// child took pluginManagement's version where Gradle 9.9.3
			// declares none).
			b.decls = b.decls[:before]
			ev.target.markLogicPlugin()
			return
		}
		d := b.decls[before]
		b.decls = b.decls[:before]
		if !strings.HasSuffix(d.artifact, ".gradle.plugin") {
			return // a library's accessor: no plugin (Gradle refuses it)
		}
		id, version, reason = d.group, d.version, d.reason
		written = version != "" || reason != ""
		if req.version != nil && reason == "" {
			// alias(..) version "2.0" (or .version("2.0")): the id is the
			// catalogue's, the version the one written, read as any written
			// version is (Gradle 9.9.3; the whole-branch review of 0.29.315 to
			// 0.29.319, round 1, C-1: the catalogue's 1.0 was stored where
			// Gradle declares 2.0). Not over an entry the reader withholds
			// (reason set): it may be one Gradle refuses, a version.ref to
			// no version (round 2, G-5: 2.0 stored where Gradle refuses the
			// catalogue); a ref to a range is withheld too, as 0.29.319
			// withheld it, where Gradle takes the written version.
			version, reason, written = b.pluginWrittenVersion(req.version), "", true
			if version == "" {
				reason = model.VersionReasonValueNotRead
			}
		}
	case req.embedded:
		// embeddedKotlin("x"): org.jetbrains.kotlin.x at the Kotlin the
		// running Gradle embeds, which is not read (PL8).
		reason, written = model.VersionReasonValueNotRead, true
	case gradleKotlinDslAccessors[req.accessor] != "":
		id, reason, written = gradleKotlinDslAccessors[req.accessor], model.VersionReasonValueNotRead, true
	case req.accessor != "":
		return // Gradle's own plugin, or a precompiled script plugin
	case req.version != nil:
		if version = b.pluginWrittenVersion(req.version); version == "" {
			reason = model.VersionReasonValueNotRead
		}
	}
	if contUnread {
		// Continued by what the reader does not read: a version may be
		// written there, so the entry is not versionless, and its version
		// is never the one on its first line, pluginManagement's or the
		// catalogue's (K-3, f08: .also { } after .version("1.0")). A reason
		// already given stands.
		written = true
		if reason == "" {
			version, reason = "", model.VersionReasonValueNotRead
		}
	}
	if id == "" || gradleCorePlugin(id) || (alone && !written) {
		return
	}
	if !alone {
		if !b.pluginGivesRow(id, written) {
			return
		}
		if !written {
			version, reason = b.pluginSettingsVersion(id)
		} else if b.ev.e.pmOverrides && reason == "" {
			// The settings may override a version written here (a
			// resolutionStrategy's useVersion or useModule): withheld
			// (review of 0.29.317, round 7, R7-1: 1.0 stored where Gradle
			// declares 1.1; round 8: only that, not every unread
			// pluginManagement statement, gradleSettingsOverridePlugins).
			version, reason = "", model.VersionReasonValueNotRead
		}
		// A Kotlin DSL accessor (`kotlin-dsl`, embeddedKotlin(..),
		// kotlin(..)) names a plugin of the Gradle distribution or the
		// Kotlin project, never an included build's: no mark (round 4,
		// O-1: `kotlin-dsl` under an unread include withheld a child's
		// pluginManagement version). Its version is withheld all the same.
		dslAccessor := req.embedded || req.accessor != "" || (full[0].kind == 'i' && full[0].text == "kotlin")
		if written && b.ev.e.includeUnread {
			// A version written, where the settings include a build the
			// reader could not read: that build may define the plugin
			// (Gradle then declares no marker), and once the project asks
			// for one of its plugins, its runtime classpath is on the
			// project's classloader, where a child's plugin may be. The
			// version is withheld and the project marked, as for a plugin
			// of the build's own logic (the whole-branch review of 0.29.315
			// to 0.29.321, round 3, K-4: a phantom my-conv:1.0 at the root
			// and the child's com.example.x at 1.0, where Gradle 9.9.3
			// declares neither). The cost, a known difference: a published
			// plugin's written version there is withheld where Gradle
			// declares it, and so is a kotlin(..) entry's (the Kotlin DSL's
			// own accessors' and embeddedKotlin's are withheld anyway).
			if !dslAccessor {
				b.ev.target.markLogicPlugin()
			}
			if reason == "" {
				version, reason = "", model.VersionReasonValueNotRead
			}
		}
	}
	if version == "_" {
		// refreshVersions' placeholder: the version comes from its settings
		// plugin. Withheld whatever gave it (the build file, a catalogue
		// entry, pluginManagement; review of 0.29.317, rounds 9 and 10).
		version, reason = "", model.VersionReasonValueNotRead
	}
	if !written && version == "" && b.ev.e.includeUnread {
		// An entry with no version whose version is not known either, where
		// the settings include a build the reader could not read: that build
		// may define the plugin, and Gradle declares no marker for a plugin
		// an included build defines. No row, as 0.29.316 gave none (0.29.318,
		// worklist summary/43 section 8.6: Flutter 3.16's template lists
		// dev.flutter.flutter-gradle-plugin, its version withheld, and
		// supplies it from the SDK's flutter_tools/gradle, which no clone
		// holds). A version pluginManagement gives is kept, as 0.29.317 kept
		// it (review of 0.29.318, round 1, R1-1: includeBuild(file('x')) and
		// "$rootDir/x" spell builds Gradle always includes). A version
		// withheld for any reason (pluginSettingsVersion: an unread block, a
		// classpath above, a buildSrc that may hold the plugin, a
		// resolutionStrategy, refreshVersions' "_") gives no row here, as
		// 0.29.316 gave none (round 2, R2-1, accepted: no version is lost).
		return
	}
	coord := id + ":" + id + ".gradle.plugin"
	before := len(b.decls)
	b.inPluginRow = true
	b.add("classpath", id, id+".gradle.plugin", version, coord+":"+version, false)
	b.inPluginRow = false
	if len(b.decls) > before {
		d := &b.decls[len(b.decls)-1]
		d.versionWritten = true // no platform answers for a plugin's marker
		if reason != "" {
			d.version, d.reason = "", reason
		}
	}
}

// pluginLambdaAsks says whether the plugins {} entry that pluginRow read
// asks for another plugin past its head (the whole-branch review of
// 0.29.315 to 0.29.324, round 6, W-3; round 7, Z-2): a word of the
// receiver's functions anywhere in its statement and continuations (full)
// past its head (pluginHead's id(..), kotlin(..), alias(..), id 'x' or
// `name`), at any depth, in a lambda (.also { id("x") }, version run { }),
// in parentheses (version (if (id("x")..) ..), .version(id("x")..),
// apply (id("x")..)) or in a template's ${..} ("${id("x")..}"); and in the
// lambda its last line ends in (at toks[end], past line ends: .also { },
// version run { }). Kotlin runs it then, with the plugins {} block's
// receiver in reach: id("y") version "1.0".also { id("x") version "1.0" }
// puts x on the project's classpath as well, and so may a child's plugin
// be (Gradle 9.9.3 declares the root's x and y and nothing in the child,
// WB/r6-W/out/oracle-w.txt k01-k06; WB/r7-Z/out/oracle-z.txt l01-l05).
// The entry itself reads as before (its head, pluginHead, its version
// unread); the project is marked, as for a statement that is no entry
// (pluginOther), so a child's versionless entry is withheld, never
// pluginManagement's version. It asks only through the receiver's
// functions, so a word named id, alias, kotlin or embeddedKotlin (this.id:
// its last part) is the sign, outside a lambda only when it is called
// (round 8, B8-2); a word that only looks like one (a local named id in a
// lambda, oracle-z.txt l06) withholds as well, an accepted cost (Z-7).
// An entry with none asks for nothing: .also { }, .also { println(it) },
// version run { "1.0" }, "${"1.0"}" and wire's "${properties["v"]}" leave
// the child's 2.0 as Gradle declares it (WB/fix14/fx/oracle-n.txt n01,
// n02, n04-n06, n09; oracle-n2.txt n16, kotlin.io.println;
// WB/fix16/fx/oracle-f16.txt l11); an accessor in it (`java-library`) is
// one that never marks (pluginOther). Charged by the tokens it looks at
// and the bytes of each template it reads, the lambda's once: the entries
// inside it are no entries of the block (their block is the lambda), so
// no token is looked at by two entries.
func (b *gradleBuild) pluginLambdaAsks(toks, full []gradleTok, end int) bool {
	e := b.ev.e
	e.charge(len(full))
	// Outside a lambda (no brace of the entry's own open) a word asks only
	// when it is called (gradleRequestCalled): a property whose last part
	// is a request word (libs.versions.kotlin, Versions.kotlin) is a value
	// (round 8, B8-2: Gradle 9.9.3 declares the child's 2.0,
	// WB/r8-B/out/oracle-bb.txt b01, b02, b05-b07). In a lambda, and in a
	// template, any request word asks, as before (Z-2, Z-7).
	rest := full[gradlePluginHeadEnd(full):]
	lambdas := 0
	for k, t := range rest {
		switch {
		case t.kind == 'p' && t.text == "{":
			lambdas++
		case t.kind == 'p' && t.text == "}":
			lambdas--
		case gradleTemplateAsks(e, t):
			return true
		case gradlePluginRequestWord(t) && (lambdas > 0 || gradleRequestCalled(rest, k)), gradleRequestRef(rest, k):
			return true
		}
	}
	k := end
	for k < len(toks) && toks[k].kind == 'n' {
		k++
	}
	defer func() { e.charge(1 + k - end) }()
	if k >= len(toks) || toks[k].kind != 'p' || toks[k].text != "{" {
		return false
	}
	depth := 0
	for ; k < len(toks); k++ {
		t := toks[k]
		switch {
		case t.kind == 'p' && t.text == "{":
			depth++
		case t.kind == 'p' && t.text == "}":
			if depth--; depth == 0 {
				return false
			}
		case gradlePluginRequestWord(t) || gradleRequestRef(toks, k) || gradleTemplateAsks(e, t):
			return true
		}
	}
	return false
}

// gradleRequestCalled says whether the request word at toks[k] is called:
// the next token that is no line end is a parenthesis (id(, this.id(,
// kotlin(, alias(, embeddedKotlin(; a line end between is taken for a call,
// an honest hold), or the word is id and a string follows (Groovy's
// id 'x'). Each line end is passed by the one word before it: linear in
// toks, under pluginLambdaAsks's charge.
func gradleRequestCalled(toks []gradleTok, k int) bool {
	j := k + 1
	for j < len(toks) && toks[j].kind == 'n' {
		j++
	}
	if j >= len(toks) {
		return false
	}
	return (toks[j].kind == 'p' && toks[j].text == "(") || (toks[k].text == "id" && toks[j].kind == 's')
}

// gradleRequestRef says whether the word at toks[k] is a reference to a
// function of the plugins {} block's receiver: it follows "::" (this::id,
// ::id) and its first part is a request word (id, alias, kotlin,
// embeddedKotlin: this::id.invoke("x") is the word id.invoke). Called
// through the reference, by map(this::id), let(this::id), (this::id)("x")
// or invoke, it asks for a plugin as a call does, and a reference that is
// not called withholds as well, an honest hold (the whole-branch review of
// 0.29.315 to 0.29.327, round 9, B9-2 and B9-4: Gradle 9.9.3 declares the
// root's x and nothing in the child, where the child stored
// pluginManagement's 2.0, WB/r9-B/out/oracle-q1.txt r01-r03, r06). O(1).
func gradleRequestRef(toks []gradleTok, k int) bool {
	if k < 2 || toks[k].kind != 'i' || !gradleIsColon(toks[k-1]) || !gradleIsColon(toks[k-2]) {
		return false
	}
	w := toks[k].text
	if j := strings.IndexByte(w, '.'); j >= 0 {
		w = w[:j]
	}
	return gradlePluginEntryWords[w]
}

// gradleIsColon says whether t is the punctuation ":".
func gradleIsColon(t gradleTok) bool { return t.kind == 'p' && t.text == ":" }

// gradleTemplateAsks says whether t, a double-quoted string, holds a
// ${..} whose code has a word of a plugins {} block's receiver
// (gradlePluginRequestWord), in a template of a string inside it too
// (round 7, Z-2: version "${id("x").version("1.0").let { "1.0" }}"). A
// template with none (wire's "${properties["wireVersion"]}") asks for
// nothing, and a single-quoted string or one with no "${" has no code.
// One pass over the text with a stack of what each level is (a string's
// text, or a template's code with its open braces), so nested templates
// cost their length once (a re-scan per level was the depth times the
// length: 100 entries of 2,000 nested templates went past the work
// bound, WB/fix16/hostile/h1_nested_tmpl); charged by the bytes.
func gradleTemplateAsks(e *gEval, t gradleTok) bool {
	if t.kind != 's' || !t.interp || !strings.Contains(t.text, "${") {
		return false
	}
	if !e.charge(len(t.text)) {
		return false // past the work bound (e.over): the evaluation ends
	}
	src := t.text
	// levels: -1 a string's text; n >= 0 a template's code with n braces
	// open inside it. The token's own text is a string's.
	levels := []int{-1}
	for i := 0; i < len(src); i++ {
		c := src[i]
		top := len(levels) - 1
		if levels[top] < 0 {
			switch {
			case c == '\\':
				i++
			case c == '$' && i+1 < len(src) && src[i+1] == '{':
				levels = append(levels, 0)
				i++
			case c == '"' && top > 0:
				levels = levels[:top] // the string inside a template ends
			}
			continue
		}
		switch {
		case c == '"':
			levels = append(levels, -1)
		case c == '\'':
			// A character or a single-quoted string: no template in it.
			for i++; i < len(src) && src[i] != '\''; i++ {
				if src[i] == '\\' {
					i++
				}
			}
		case c == '{':
			levels[top]++
		case c == '}' && levels[top] == 0:
			levels = levels[:top]
		case c == '}':
			levels[top]--
		case gradleIdentStart(c):
			j := i + 1
			for j < len(src) && (gradleIdentPart(src[j]) || (src[j] == '.' && j+1 < len(src) && gradleIdentStart(src[j+1]))) {
				j++
			}
			if gradlePluginRequestWord(gradleTok{kind: 'i', text: src[i:j]}) || gradleTemplateRef(src, i, j) {
				return true
			}
			i = j - 1
		case c >= '0' && c <= '9':
			// A number, as gradleTokens reads one (1id is no word id).
			for i+1 < len(src) && (gradleIdentPart(src[i+1]) || src[i+1] == '.') {
				i++
			}
		}
	}
	return false
}

// gradlePluginHeadEnd is how many tokens of the plugins {} entry stmt its
// head takes: `name`, id(..), kotlin(..), embeddedKotlin(..), alias(..)
// (a word and its parenthesised argument) or id 'x'; 0 when stmt starts
// with none of these. The one reader of the head's extent, for pluginHead
// and pluginLambdaAsks.
func gradlePluginHeadEnd(stmt []gradleTok) int {
	end := 0
	switch {
	case len(stmt) >= 2 && stmt[0].kind == 'p' && stmt[0].text == "`":
		for end = 1; end < len(stmt) && !(stmt[end].kind == 'p' && stmt[end].text == "`"); end++ {
		}
		end++
	case len(stmt) >= 2 && stmt[0].kind == 'i' && stmt[1].kind == 'p' && stmt[1].text == "(":
		depth := 0
		for end = 1; end < len(stmt); end++ {
			if stmt[end].kind == 'p' && stmt[end].text == "(" {
				depth++
			} else if stmt[end].kind == 'p' && stmt[end].text == ")" {
				if depth--; depth == 0 {
					break
				}
			}
		}
		end++
	case len(stmt) >= 2 && stmt[0].kind == 'i' && stmt[1].kind == 's':
		end = 2
	}
	return min(end, len(stmt))
}

// gradleAnnotationEnd is the index after the annotation that starts at
// toks[i] (@name, @name(..), @target:name(..); a dotted name is one
// token), or i when there is none there or it is cut off before hi
// (round 7, Z-1: @Suppress("DSL_SCOPE_VIOLATION") plugins { on one line
// hid the block from the first phase, whose statement head was the "@").
// The first phase looks past it to find the script's buildscript {} and
// plugins {} blocks. The second walk does not: there the annotated block
// is walked as a block of no name, which reads nothing of it (a mutant
// that looked past it there changed no row, WB/fix16/mutants.txt M2), and
// an annotated local stays unread (Groovy's @Field makes a script field
// Gradle 9.9.3 fails to read, WB/fix16/fx/oracle-f16e.txt g17).
//
// The scan of the parentheses is charged up to hi BEFORE it runs, so hi is
// the caller's bound on it: the first phase hands the place after the
// parenthesis's partner, or after the parenthesis itself when nothing
// closes it (gradleIndex.annotationEnd), and the charge is then the tokens
// the walk passes. Past the work bound: none (i), and the walk ends
// (e.over).
func gradleAnnotationEnd(e *gEval, toks []gradleTok, i, hi int) int {
	if i >= hi || toks[i].kind != 'p' || toks[i].text != "@" {
		return i
	}
	j := i + 1
	if j < hi && toks[j].kind == 'i' && j+2 < hi && toks[j+1].kind == 'p' && toks[j+1].text == ":" && toks[j+2].kind == 'i' {
		j += 2 // @file:Suppress, @get:JvmName: the use-site target
	}
	if j >= hi || toks[j].kind != 'i' {
		e.charge(1 + j - i)
		return i
	}
	j++
	if j < hi && toks[j].kind == 'p' && toks[j].text == "(" {
		if !e.charge(1 + hi - i) {
			return i // past the work bound (e.over): the walk ends
		}
		depth := 0
		k := j
		for ; k < hi; k++ {
			if toks[k].kind == 'p' && toks[k].text == "(" {
				depth++
			} else if toks[k].kind == 'p' && toks[k].text == ")" {
				if depth--; depth == 0 {
					break
				}
			}
		}
		if k >= hi {
			return i // cut off: no annotation the walks can pass
		}
		return k + 1
	}
	e.charge(j - i)
	return j
}

// annotationEnd is gradleAnnotationEnd for the annotation at toks[i] of
// the file x indexes, up to the file's end. The annotation's parenthesis
// is the first within the four tokens of its head past the "@" (name, or
// target : name); its partner comes from the index (partner, by its place
// in flat), so the scan is handed the place after the partner, or after
// the parenthesis alone when nothing closes it: a cut-off annotation costs
// its head, not the rest of the file (the whole-branch review of 0.29.315
// to 0.29.326, round 8, C8-1: N lines of @a( scanned to the end from each
// line, N squared, and from 20,000 lines the file was refused at the work
// bound where head325 read it). A parenthesis past the annotation's head
// (@a b(, @a NEWLINE () is handed as a bound past the annotation's end,
// which the scan never reaches. The partner's place in toks is found by
// halving pos (log of the file, under the head's charge).
func (x *gradleIndex) annotationEnd(e *gEval, i int) int {
	toks := x.toks
	hi := len(toks)
	for k := i + 1; k < hi && k <= i+4; k++ {
		if toks[k].kind != 'p' || toks[k].text != "(" {
			continue
		}
		hi = k + 1
		if p := int(x.partner[x.pos[k]]); p >= 0 {
			hi = sort.Search(len(toks), func(t int) bool { return int(x.pos[t+1]) > p }) + 1
		}
		break
	}
	return gradleAnnotationEnd(e, toks, i, hi)
}

// gradleSettingsMoveProjects says whether an included build's settings
// (content) may put a project outside the build's own directory, where
// the walk for nested script plugins does not look (includedSettingsNested;
// the whole-branch review of 0.29.315 to 0.29.326, round 8, B8-3): a
// project directory set (projectDir) or a build it includes itself
// (includeBuild). Every other project of the build lies under its
// directory at the path its include names, however the include is
// written (a loop, an applied script: B8-4), and the walk finds its
// scripts. Any mention counts (a comment, a read: an honest hold). One
// charged pass over the bytes, no tokens (C8-2: the settings were
// tokenized again and charged twice).
func gradleSettingsMoveProjects(e *gEval, content string) bool {
	if !e.charge(len(content)) {
		return true
	}
	return strings.Contains(content, "projectDir") || strings.Contains(content, "includeBuild")
}

// includedNestedScript walks the included build at dir (gradleWalkListed:
// its own budget, never the evaluation's work bound) for a script plugin
// whose project directory, the path before its src/main/groovy or
// src/main/kotlin, is two or more levels below dir. A hidden directory or
// link is passed over (.git, .gradle: no project's). A link is followed,
// as findScriptPlugins's listings and Gradle follow it (round 9, B9-3: a
// project directory reached through one, plugins -> ../shared/plugins,
// let the child's pluginManagement 2.0 through where Gradle 9.9.3
// declares none and 0.29.326 withheld it, WB/r9-B/bin/mkn.sh n01, n03),
// and a file link is judged by its own path: a script plugin by its path
// or not one (round 10, B10-1: taking every link to hold one withheld
// every versionless entry of a build whose included build links a
// gradle.properties, where Gradle 9.9.3 declares pluginManagement's 2.0,
// WB/r10-B/out/oracle-b10.txt l02). Taken to hold one, an honest hold
// (SR-5): a directory that cannot be listed; a link to a directory
// (gradleWalkListed does not list below one: round 11, B11-1, every open
// below it resolved the link's target again, unpriced; so a build whose
// included build links its wrapper directory, gradle -> ../gradle, has
// its versionless entries withheld again, as 0.29.328 withheld them,
// WB/r10-B l03, l04, square_invert's examples); a link that cannot be
// followed (outside the clone, dangling, a loop); and a tree larger than
// the reading's walk budget (C9-1: past the evaluation's bound the walk
// refused the whole build). It stops at the first. One answer per
// directory in a reading (fs.nested): every build
// that includes the directory (examples that each includeBuild('..'))
// asks the same walk.
func (e *gEval) includedNestedScript(dir string) bool {
	key := filepath.Clean(dir)
	if found, ok := e.t.fs.nested[key]; ok {
		return found
	}
	var parts []string
	done := e.t.gradleWalkListed(dir, func(names []string, name string, kind gradleEntryKind, linked bool) (enter, stop bool) {
		switch kind {
		case gradleEntryLink, gradleEntryDir:
			return !strings.HasPrefix(name, "."), false
		case gradleEntryFile:
			parts = append(append(parts[:0], names...), name)
			k, script := gradleScriptPathAt(parts)
			return false, script && (k >= 2 || linked)
		}
		return false, false
	})
	if e.t.fs.nested == nil {
		e.t.fs.nested = map[string]bool{}
	}
	e.t.fs.nested[key] = !done
	return !done
}

// gradleScriptPathAt says whether parts, a file's path below an included
// build's directory, is a precompiled script plugin's: the first
// src/main/groovy (a *.gradle below it) or src/main/kotlin (a *.gradle.kts)
// of the path; k is the number of names before it, the project's depth.
// One of a project two or more levels down (k >= 2) is nested
// (includedNestedScript); a file link at any depth is taken to be too:
// includedBuildLogic's one-level search and findScriptPlugins do not
// follow a link they list (round 9, B9-3; round 10, B10-1).
func gradleScriptPathAt(parts []string) (k int, ok bool) {
	name := parts[len(parts)-1]
	for k := 0; k+3 < len(parts); k++ {
		if parts[k] != "src" || parts[k+1] != "main" {
			continue
		}
		switch parts[k+2] {
		case "groovy":
			return k, strings.HasSuffix(name, ".gradle")
		case "kotlin":
			return k, strings.HasSuffix(name, ".gradle.kts")
		}
	}
	return 0, false
}

// gradlePluginRequestWord says whether t is a word that names a function
// of a plugins {} block's receiver (gradlePluginEntryWords), alone or as
// the last part of a dotted word (this.id).
func gradlePluginRequestWord(t gradleTok) bool {
	if t.kind != 'i' {
		return false
	}
	w := t.text
	if k := strings.LastIndexByte(w, '.'); k >= 0 {
		w = w[k+1:]
	}
	return gradlePluginEntryWords[w]
}

// gradlePluginEntryWords are the heads of the plugins {} entries the reader
// parses (gradlePluginRequest), besides a backtick accessor.
var gradlePluginEntryWords = map[string]bool{"id": true, "alias": true, "kotlin": true, "embeddedKotlin": true}

// gradlePluginEntryHead says whether the plugins {} statement that begins
// with t, head its word ("" when t is no word), is an entry the reader
// parses: id, alias, kotlin, embeddedKotlin, or a backtick accessor. The one
// test, for both walks and for where pluginContinued stops.
func gradlePluginEntryHead(head string, t gradleTok) bool {
	return gradlePluginEntryWords[head] || (head == "" && t.kind == 'p' && t.text == "`")
}

// gradlePluginEntryTok is gradlePluginEntryHead for a line's first token.
func gradlePluginEntryTok(t gradleTok) bool {
	if t.kind == 'i' {
		return gradlePluginEntryWords[t.text]
	}
	return gradlePluginEntryHead("", t)
}

// gradlePluginSpan is the tokens of toks (by its first token's address)
// from lo to hi that one plugins {} entry took (pluginRow).
type gradlePluginSpan struct {
	toks   *gradleTok
	lo, hi int
}

// pluginEntry is one entry of a plugins {} block that the walk found at a
// line head (gradlePluginEntryHead): the build's plugin list, then its row.
func (b *gradleBuild) pluginEntry(toks []gradleTok, i int, head string) {
	if head == "id" {
		b.plugin(toks, i)
	}
	b.pluginRow(toks, i)
}

// inPluginSpan says whether the plugins {} line that begins at toks[i]
// begins inside the statement before it (pluginSpan). O(1).
func (b *gradleBuild) inPluginSpan(toks []gradleTok, i int) bool {
	sp := b.pluginSpan
	return len(toks) > 0 && sp.toks == &toks[0] && sp.lo < i && i < sp.hi
}

// unclosed says whether stmt, a statement the index handed out, leaves a
// bracket open at its end (the index's depth after it is greater than
// before it): it ran to the end of the file. O(1); false for a statement
// not of the index.
func (b *gradleBuild) unclosed(stmt []gradleTok) bool {
	at, ok := b.idx.place(stmt)
	return ok && b.idx.depth[at+len(stmt)] > b.idx.depth[at]
}

// pluginOwn says whether a statement of the plugins {} block being walked
// is one of the target project's own build file (or of a file read alone):
// pluginRow and pluginOther read nothing else.
func (b *gradleBuild) pluginOwn() bool {
	ev := b.ev
	if ev == nil || ev.target == nil || ev.deferred > 0 {
		return false
	}
	return ev.e.alone || ev.manifest == ev.target.buildFile
}

// pluginOther is a statement at a line head of a project's plugins {}
// block that is no entry the reader parses (the whole-branch review of
// 0.29.315 to 0.29.323, round 5, S-2): a condition (if (c) id("x") version
// "1.0", braced or not), a call with a lambda (run { id(..) },
// listOf(..).forEach { id(it) }, "x".also { id(it) }), a local. It may ask
// for any plugin, which then is on the project's classpath, and so may a
// child's plugin be: the project is marked, as for a plugin of the build's
// own logic (markLogicPlugin), so a child's versionless entry is withheld,
// the answer an entry whose id is not read gives (O-3). It gave no row and
// no mark, and the child stored pluginManagement's 2.0 where Gradle 9.9.3
// declares the root's x and nothing in the child (WB/r5-S/out/oracle-s2.txt
// c05, oracle-s3.txt d03-d06; WB/fix11/fx/oracle-f1.txt k05). Under a false
// condition Gradle declares the child's 2.0 (d01, d02): undecided, withheld.
// Groovy refuses every such statement ("only id(String), alias(Provider),
// or alias(ProviderConvertible) method calls allowed in plugins {} script
// block", oracle-f1.txt g01-g03), so the mark there costs nothing Gradle
// declares.
//
// Not marked:
//   - a line inside the span of the entry before it (pluginSpan): its
//     continuation (.version(..), "1.0" after an infix version, "0" after
//     "1." +), or a line begun again inside its brackets by a "{}"
//     (C10-1), part of that entry;
//   - an accessor written alone, a path of words and backtick names
//     (java, application, idea, calcite.fmpp, calcite.`my-conv`) with no
//     lambda after it: Kotlin has one for a core plugin and for a
//     precompiled script plugin of buildSrc, and neither adds anything a
//     child resolves (Gradle 9.9.3, oracle-f1.txt k01-k03, k07, k08;
//     oracle-f2.txt v03: the child's pluginManagement 2.0 stands). One for
//     a plugin of an ancestor's classpath does not exist (k04: "Unresolved
//     reference"), nor one for an included build's script (K-6).
//
// Read alone (readGradleBuildAlone: its own one-project evaluation), the
// mark reaches no child. Once the project is marked, there is nothing more
// to find. Charged by the tokens it looks at.
func (b *gradleBuild) pluginOther(toks []gradleTok, i int) {
	if !b.pluginOwn() {
		return
	}
	b.ev.e.charge(1)
	if b.inPluginSpan(toks, i) || b.ev.target.logicPlugin() {
		return
	}
	stmt, next := b.statement(toks, i)
	k := next
	for k < len(toks) && toks[k].kind == 'n' {
		k++
	}
	walked, path := gradleAccessorPath(stmt)
	b.ev.e.charge(walked + k - next)
	lambda := k < len(toks) && toks[k].kind == 'p' && toks[k].text == "{"
	if path && !lambda {
		return
	}
	b.ev.target.markLogicPlugin()
}

// gradleWalkAtTop says whether a walk of toks from lo starts at the
// script's top level: at its start, or at a statement of it (runFile's
// first phase starts at its buildscript {} or plugins {} block, after a
// line end or a "}"). A walk of a block's body (evRunBody, runRange)
// starts after its "{", or after a closure parameter's "->": a plugins {}
// block there is in another block, never the script's own (round 6, W-2:
// configure<GradlePluginDevelopmentExtension> { plugins { create("p") } }
// is run on the project as a body, and marked it where Gradle 9.9.3
// declares the child's pluginManagement 2.0, WB/fix14/fx/oracle-n.txt n07).
func gradleWalkAtTop(toks []gradleTok, lo int) bool {
	if lo <= 0 || lo > len(toks) {
		return lo == 0
	}
	t := toks[lo-1]
	return !(t.kind == 'p' && (t.text == "{" || t.text == ">"))
}

// gradleAccessorPath says whether stmt is a Kotlin accessor written alone:
// words (a dotted word is one token) and backtick names joined by ".".
// walked is the tokens it looked at (it stops at the first that is not).
func gradleAccessorPath(stmt []gradleTok) (walked int, path bool) {
	part := true // a word or a backtick name is expected next
	for k := 0; k < len(stmt); k++ {
		t := stmt[k]
		switch {
		case part && t.kind == 'i':
			part = false
		case part && t.kind == 'p' && t.text == "`":
			for k++; k < len(stmt) && !(stmt[k].kind == 'p' && stmt[k].text == "`"); k++ {
			}
			if k >= len(stmt) {
				return k, false
			}
			part = false
		case !part && t.kind == 'p' && t.text == ".":
			part = true
		default:
			return k + 1, false
		}
	}
	return len(stmt), len(stmt) > 0 && !part
}

// pluginWrittenVersion is the version written in a plugins {} entry
// (version <expr>, .version(<expr>)): "" when the reader cannot read it as
// one version. The one reader of it, for an id and for an alias.
func (b *gradleBuild) pluginWrittenVersion(expr []gradleTok) string {
	b.lost = false
	v, _, known := b.value(expr)
	if known && gradleIsVersion(v) {
		return v
	}
	return ""
}

// pluginContinued says whether the plugins {} entry stmt, whose statement
// ends before toks[next], goes on past its line: Kotlin and Groovy continue
// an expression over line ends before a member access, so
// id("x") NEWLINE .version("1.0") is one entry, and Gradle 9.9.3 declares
// the version on the continued line (the whole-branch review of 0.29.315
// to 0.29.321, round 3, K-3: the statement ended at the newline and the
// entry took pluginManagement's version). Also followed (round 4, O-3(b);
// Gradle 9.9.3, WB/r4-O/out/oracle-o1.txt, oracle-o4.txt): a safe call on
// the next line (NEWLINE ?.version("1.0"), read as "."; pluginSafeCalls),
// a line that ends in "." (id("x"). NEWLINE version("1.0")), and in Kotlin
// a line that ends in the infix word version (id("x") version NEWLINE
// "1.0"; Groovy ends the statement there and Gradle refuses the script,
// so a Groovy entry so split is read as its head, withheld). full is the
// entry with every continuation, its line ends removed, for
// gradlePluginRequest; stmt itself when it is not continued, else a fresh
// slice, never the index's. Each token skipped or copied is charged. A
// ";" is a line end to the tokenizer, so id("x"); NEWLINE .version("1.0")
// is read as continued too, where Gradle refuses the script (a known
// difference). The guard on after is against a statement that does not
// advance, which gradleStatementSpan never returns. end is the index after
// the last statement taken.
//
// A line that begins an entry of its own (gradlePluginEntryTok: id, alias,
// kotlin, embeddedKotlin, a backtick) ends the chain, after a trailing "."
// or an infix version too (round 5, U-1): the walk reads it, as its own
// entry (its version unread, as an entry that ends in "." or version is).
// Followed, plugins { then n lines of id("pN"). was the chain from every
// line, the square of the block (10,000 lines refused as too costly after
// about 4 s; 0.29.322 read them in 40 ms). Gradle 9.9.3 refuses each such
// chain (WB/r5-U/oq/out q1-q3: "Unresolved reference 'id' on receiver of
// type 'PluginDependencySpec'", "Argument type mismatch", "only id(String)
// ... allowed"); no entry Gradle reads goes on with one.
func (b *gradleBuild) pluginContinued(toks, stmt []gradleTok, next int) (full []gradleTok, continued bool, end int) {
	full, last := stmt, stmt
	kotlin := strings.HasSuffix(b.ev.file, ".kts")
	for {
		k := next
		for k < len(toks) && toks[k].kind == 'n' {
			k++
		}
		b.ev.e.charge(1 + k - next)
		if k >= len(toks) || gradlePluginEntryTok(toks[k]) {
			return full, continued, next
		}
		lead := toks[k].kind == 'p' && (toks[k].text == "." ||
			toks[k].text == "?" && k+1 < len(toks) && toks[k+1].kind == 'p' && toks[k+1].text == ".")
		n := len(last)
		trail := n > 0 && last[n-1].kind == 'p' && last[n-1].text == "."
		infix := kotlin && n > 1 && last[n-1].kind == 'i' && last[n-1].text == "version"
		if !lead && !trail && !infix {
			return full, continued, next
		}
		if !continued {
			full, continued = append([]gradleTok(nil), stmt...), true
		}
		more, after := b.statement(toks, k)
		more = b.pluginSafeCalls(more)
		full = append(full, more...)
		last = more
		if after <= k {
			return full, continued, next
		}
		next = after
	}
}

// pluginSafeCalls is stmt with each safe call "?." read as ".": Gradle
// 9.9.3 declares id("x")?.version("1.0") as id("x").version("1.0"), in
// Kotlin and in Groovy, on the entry's line or the next (round 4, O-3(b):
// WB/r4-O/out/oracle-o1.txt o11, o11g; oracle-o4.txt r3, r4). stmt itself
// when it holds none, else a fresh slice, never the index's. Charged by
// its length (it walks every token).
func (b *gradleBuild) pluginSafeCalls(stmt []gradleTok) []gradleTok {
	b.ev.e.charge(1 + len(stmt))
	var out []gradleTok
	for k, t := range stmt {
		safe := t.kind == 'p' && t.text == "?" && k+1 < len(stmt) && stmt[k+1].kind == 'p' && stmt[k+1].text == "."
		switch {
		case safe && out == nil:
			out = append(make([]gradleTok, 0, len(stmt)-1), stmt[:k]...)
		case safe:
		case out != nil:
			out = append(out, t)
		}
	}
	if out == nil {
		return stmt
	}
	return out
}

// pluginHead is the request of the plugins {} entry stmt's head alone:
// id 'x', id(..), kotlin(..), embeddedKotlin(..), alias(..) or `name`,
// without what follows it (round 4, O-3(a)). Not ok when stmt starts with
// none of these or its head is not read; gradlePluginRequest, the one
// reader of the form, reads it. Charged by the head's length.
func (b *gradleBuild) pluginHead(stmt []gradleTok) gradlePluginReq {
	end := gradlePluginHeadEnd(stmt)
	b.ev.e.charge(1 + end)
	if end == 0 {
		return gradlePluginReq{}
	}
	return gradlePluginRequest(stmt[:end])
}

// unclosedHead is pluginHead for an entry whose statement leaves a bracket
// open (unclosed), its head read from the index so that it costs O(1)
// however far the statement runs (round 9, B9-1): a parenthesised head
// (id(..), kotlin(..), alias(..)) ends at its parenthesis's partner, and
// with none inside the statement the head is not read; id 'x' is its two
// tokens; a backtick accessor ends at its closing backtick, and each such
// scan ends at the next backtick, so the scans of every entry together
// pass each token once.
func (b *gradleBuild) unclosedHead(stmt []gradleTok) gradlePluginReq {
	at, ok := b.idx.place(stmt)
	if !ok || len(stmt) < 2 {
		return gradlePluginReq{}
	}
	end := 0
	switch {
	case stmt[0].kind == 'i' && stmt[1].kind == 'p' && stmt[1].text == "(":
		p := int(b.idx.partner[at+1])
		if p < 0 || p >= at+len(stmt) {
			b.ev.e.charge(1)
			return gradlePluginReq{}
		}
		end = p - at + 1
	case stmt[0].kind == 'i' && stmt[1].kind == 's':
		end = 2
	case stmt[0].kind == 'p' && stmt[0].text == "`":
		end = gradlePluginHeadEnd(stmt)
	}
	b.ev.e.charge(1 + end)
	if end == 0 {
		return gradlePluginReq{}
	}
	return gradlePluginRequest(stmt[:end])
}

// gradleTemplateRef is gradleRequestRef inside a template's code: the
// word src[i:j] follows "::" (spaces between passed) and its first part is
// a request word ("${this::id.invoke("x")}"). The spaces it passes back are
// the ones between the word and the token before it: each is passed by the
// one word after it, linear in src, under gradleTemplateAsks's charge.
func gradleTemplateRef(src string, i, j int) bool {
	k := i
	for k > 0 && (src[k-1] == ' ' || src[k-1] == '\t') {
		k--
	}
	if k < 2 || src[k-2:k] != "::" {
		return false
	}
	w := src[i:j]
	if d := strings.IndexByte(w, '.'); d >= 0 {
		w = w[:d]
	}
	return gradlePluginEntryWords[w]
}

// gradleKotlinDslAccessors are the Kotlin DSL's own plugin accessors and
// their ids (Gradle 9.9.3's KotlinDependencyExtensionsKt): each brings the
// Kotlin DSL plugins at the running Gradle's version, which is not read.
var gradleKotlinDslAccessors = map[string]string{
	"kotlin-dsl": "org.gradle.kotlin.kotlin-dsl", "embedded-kotlin": "org.gradle.kotlin.embedded-kotlin",
	"kotlin-dsl-base": "org.gradle.kotlin.kotlin-dsl.base", "kotlin-dsl-precompiled-script-plugins": "org.gradle.kotlin.kotlin-dsl.precompiled-script-plugins",
}

// pluginGivesRow records that the target project asks for the plugin id,
// and says whether its entry gives a row. Gradle 9.9.3 declares no
// marker when the plugin is already on the project's or an ancestor's
// classpath, a version written or not; (a plugins {} block there asked for it, applied
// or not), nor for a precompiled script plugin of buildSrc, nor when
// nothing gives a version (an included build's plugin); it does when the
// settings' pluginManagement gives one (0317-plugin-inheritance.json).
func (b *gradleBuild) pluginGivesRow(id string, written bool) bool {
	e, target := b.ev.e, b.ev.target
	onClasspath := false
	for p := target; p != nil; p = p.parent {
		// Every ancestor is evaluated before the project, as Gradle
		// configures it (gEval.evaluate; round 2, R2-1).
		onClasspath = onClasspath || p.pluginIDs[id]
	}
	// The settings' own plugins are on every project's classpath (round 5,
	// R5-3).
	onClasspath = onClasspath || e.settingsPluginIDs[id]
	if target.pluginIDs == nil {
		target.pluginIDs = map[string]bool{}
	}
	target.pluginIDs[id] = true
	if onClasspath {
		// Already on the classpath of the project or an ancestor: no marker,
		// a version written or not (Gradle 9.9.3; review of 0.29.317, PL1:
		// the catalogue's alias in the root and again in a child).
		return false
	}
	if _, script := e.scripts[id]; script {
		// A precompiled script plugin the reader knows: no marker, a version
		// written or not (Gradle 9.9.3; the whole-branch review of 0.29.315
		// to 0.29.320, round 2, G-1: id 'my-conv' version '1.0' stored a
		// phantom my-conv marker and left the project unmarked). An included
		// build's puts that build's runtime classpath on this project's
		// classloader (markLogicPlugin). buildSrc's is on every project's
		// whether its script is applied or not, and buildLogicClasspath
		// decides whether it adds a runtime classpath: no mark (round 2,
		// G-3: a child's version was withheld where Gradle declares it).
		if !e.scriptFromBuildSrc(id) {
			target.markLogicPlugin()
		}
		return false
	}
	if written {
		return true
	}
	// Only an entry the settings' pluginManagement plugins block lists
	// gives a versionless row. Where pluginManagement holds what the reader
	// does not read, an unlisted entry gives none, as 0.29.316
	// gave none (operator, 2026-12-11, review of 0.29.317 round 29, R29-2:
	// a withheld row there named the build's own buildSrc and included-build
	// plugins, which Gradle never declares: spring-boot +795 rows).
	_, given := e.pmPlugins[id]
	if !given {
		// No version written, none the settings give, not on a classpath
		// above: a plugin of the build's own logic (an included build's or
		// buildSrc's). Its build's runtime classpath is now on this
		// project's classloader (markLogicPlugin).
		target.markLogicPlugin()
	}
	return given
}

// markLogicPlugin records that p's plugins {} block asked for a plugin of
// the build's own logic: one with no version written, none the settings'
// pluginManagement gives, and not on a classpath above (pluginGivesRow);
// logicPlugin answers it. A field, not a key in pluginIDs: state is never
// carried as a sentinel value (whole-branch review, round 1, C-2).
func (p *gProject) markLogicPlugin() { p.logicPluginAsked = true }

func (p *gProject) logicPlugin() bool { return p.logicPluginAsked }

// pluginSettingsVersion is a versionless entry's version: the settings'
// pluginManagement one; withheld when that was not read, or when a jar on a
// buildscript classpath of the project or above may be the plugin (then
// Gradle declares no marker, or one of the settings' version: which, is not
// read).
func (b *gradleBuild) pluginSettingsVersion(id string) (version, reason string) {
	e, target := b.ev.e, b.ev.target
	classpathAbove := false
	for p := target; p != nil; p = p.parent {
		classpathAbove = classpathAbove || p.hasClasspath
	}
	// An ancestor that asked for a plugin of the build's own logic (an
	// included build's or buildSrc's: markLogicPlugin) has that build's
	// runtime classpath on its classloader, and this plugin may be on it:
	// then Gradle 9.9.3 declares no marker (the whole-branch review of
	// 0.29.315 to 0.29.319, round 1, C-2: com.example.x at 1.0 stored under
	// a root that applied an included build's plugin whose build depends on
	// it). Which ids that classpath carries is not modelled: the version is
	// withheld, as for a classpath above. Only an ancestor: the project's
	// own block asks for all its plugins at once, and Gradle declares the
	// marker there (h05). Not any other plugin above (C-3, declined): a
	// published plugin asked for above withholds this one only when its jar
	// holds this id, which is not read, and Gradle declares the marker in
	// the common case (TestPluginsBlockEntriesAreRowsAsGradleDeclaresThem,
	// beta under alpha).
	for p := target.parent; p != nil; p = p.parent {
		classpathAbove = classpathAbove || p.logicPlugin()
	}
	// e.pmOverrides: a resolution strategy anywhere in the settings (an
	// applied script, a dotted statement, a hook) overrides this version
	// as it does a written one (review of 0.29.317, round 11, R11-1).
	// e.includeNested: an included build may hold a script plugin of this
	// id deeper than the reader looks (gradleIncludesNested; round 7, Z-4):
	// then Gradle declares no marker. Withheld.
	if pv, given := e.pmPlugins[id]; given && pv.known && !e.pmOverrides && !classpathAbove && !e.settingsClasspath && !e.includeNested && !e.buildLogicClasspath() {
		return pv.v, ""
	}
	return "", model.VersionReasonValueNotRead
}

// springBootBOM adds the BOM the Spring Boot plugin brings: when the
// dependency-management plugin is applied beside it, the build's
// dependencies are managed by spring-boot-dependencies at the plugin's own
// version (Spring Boot's Gradle plugin reference, "Managing dependencies").
// The Boot plugin alone manages nothing.
func (b *gradleBuild) springBootBOM() {
	version := b.plugins["org.springframework.boot"]
	if _, managed := b.plugins["io.spring.dependency-management"]; !managed || !gradleIsVersion(version) {
		return
	}
	b.boms = append(b.boms, gradleDecl{config: "plugin", group: "org.springframework.boot", artifact: "spring-boot-dependencies",
		version: version, written: "org.springframework.boot:spring-boot-dependencies:" + version, platform: true, versionWritten: true})
}

// platformDecls are the BOMs that answer for this file's version-less
// dependencies, in order: the platforms it declares, then the BOMs it names
// otherwise.
func (b *gradleBuild) platformDecls() []gradleDecl {
	var out []gradleDecl
	for _, d := range b.decls {
		if d.platform {
			out = append(out, d)
		}
	}
	return append(append(out, b.boms...), b.managed...)
}

// parseBuildGradle extracts dependency names from build.gradle.
func parseBuildGradle(content string) []string {
	return gradleNames(readGradleBuild(content))
}

// parseBuildGradleKts extracts dependency names from build.gradle.kts, read
// as Kotlin (0.29.317).
func parseBuildGradleKts(content string) []string {
	return gradleNames(readGradleBuildAs(content, true))
}

func gradleNames(b *gradleBuild) []string {
	var names []string
	for _, d := range b.decls {
		names = append(names, d.group+":"+d.artifact)
	}
	return names
}

// The addresses Gradle's repository shorthands stand for. mavenCentral() is
// given as the address Aveloxis's own default configuration uses for Maven
// Central, so the shorthand and the configured repository are one host.
const (
	gradleMavenCentralURL = "https://repo1.maven.org/maven2"
	gradleGoogleURL       = "https://dl.google.com/dl/android/maven2"
	gradlePluginPortalURL = "https://plugins.gradle.org/m2"
	gradleJCenterURL      = "https://jcenter.bintray.com"
)

// repository reads the entry at toks[i] of a repositories block. ok is
// false for a statement that opens a block the walk should enter
// (exclusiveContent, a condition).
func (b *gradleBuild) repository(toks []gradleTok, i int, at gradleLevel) (next int, ok bool) {
	stmt, end := b.statement(toks, i)
	if len(stmt) == 0 || stmt[0].kind != 'i' {
		return gradleEndOf(toks, end), true
	}
	head := stmt[0].text
	if gradleControlFlow[head] || head == "exclusiveContent" || head == "forRepository" {
		return i, false
	}
	kind, shared := RepositoryForDependencies, at.repoShared
	if at.forPlugins {
		kind = RepositoryForPlugins
	}
	// The entry's own block, when it has one: maven { url ... }.
	var body []gradleTok
	after := end
	if end < len(toks) && toks[end].kind == 'p' && toks[end].text == "{" {
		after = gradleSkipBlock(toks, end)
		body = toks[end+1 : after]
	}
	add := func(d DeclaredRepository) {
		key := d.Kind + "\x00" + d.URL
		if b.repoSeen[key] {
			return
		}
		if b.repoSeen == nil {
			b.repoSeen = map[string]bool{}
		}
		b.repoSeen[key] = true
		b.repos = append(b.repos, gradleRepo{DeclaredRepository: d, shared: shared})
	}
	known := func(address string) {
		if d, ok := classifyDeclaredRepository(address, kind); ok {
			add(d)
		}
	}
	never := func(what, reason string) { add(DeclaredRepository{URL: what, Kind: kind, NotFetched: reason}) }
	switch head {
	case "mavenCentral":
		known(gradleMavenCentralURL)
	case "google":
		known(gradleGoogleURL)
	case "gradlePluginPortal":
		known(gradlePluginPortalURL)
	case "jcenter":
		never(gradleJCenterURL, NotFetchedShutDown)
	case "mavenLocal":
		never("mavenLocal", NotFetchedLocal)
	case "flatDir":
		never("flatDir", NotFetchedFlatDir)
	case "maven", "ivy":
		address, read := b.repositoryURL(gradleUnparen(stmt[1:]), body)
		switch {
		case head == "ivy":
			if !read || address == "" {
				address = "ivy"
			} else if d, ok := classifyDeclaredRepository(address, kind); ok {
				address = d.URL // no credentials are kept
			}
			never(address, NotFetchedIvy)
		case address == "" || (!read && !strings.Contains(address, "://")):
			// No address, or one that is a call or a bare variable: there
			// is nothing of it worth showing.
			never("maven", NotFetchedUnreadable)
		case !read:
			never(address, NotFetchedUnreadable)
		default:
			known(address)
		}
	default:
		// Not a kind this reader knows: recorded, and never fetched.
		never(head, NotFetchedUnreadable)
	}
	return after, true
}

// repositoryURL finds the address of a maven or ivy entry: maven("x"),
// maven(url = "x"), or in its block url "x" / url = uri("x") / setUrl("x").
// read is false when the address is written and cannot be read (a variable
// that is not known, a call); address is then what was written.
func (b *gradleBuild) repositoryURL(args, body []gradleTok) (address string, read bool) {
	expr := func(toks []gradleTok) (string, bool) {
		for len(toks) > 0 && toks[0].kind == 'p' && (toks[0].text == "=" || toks[0].text == ":") {
			toks = toks[1:]
		}
		toks = gradleUnparen(toks)
		// uri("x"), URI.create("x"): what is inside.
		if len(toks) >= 3 && toks[0].kind == 'i' && toks[1].kind == 'p' && toks[1].text == "(" {
			if name := toks[0].text; name == "uri" || strings.HasSuffix(name, ".uri") || strings.HasSuffix(name, "URI.create") || name == "URI" {
				toks = gradleUnparen(toks[1:])
			}
		}
		if len(toks) == 0 {
			return "", false
		}
		v, written, known := b.value(toks)
		if !known {
			return written, false
		}
		return v, true
	}
	if len(args) > 0 {
		if args[0].kind == 'i' && args[0].text == "url" {
			return expr(args[1:])
		}
		return expr(args)
	}
	// The block's url statement, at the block's own level.
	depth, start := 0, true
	for j := 0; j < len(body); j++ {
		t := body[j]
		switch {
		case t.kind == 'n':
			start = true
			continue
		case t.kind == 'p' && t.text == "{":
			depth++
		case t.kind == 'p' && t.text == "}":
			depth--
			start = true
			continue
		case start && depth == 0 && t.kind == 'i' && (t.text == "url" || t.text == "setUrl"):
			stmt, _ := gradleStatement(body, j)
			return expr(stmt[1:])
		}
		start = false
	}
	return "", false
}

// gradlePositionalPair: two parts that are (group, name), not a notation and
// its configuring action (review of 0.29.317, round 9, R9-1): the first is
// one written string with no ':' (Gradle refuses it as a notation, so it
// can only be a group), or the second is a name = argument (the action's
// parameter is dependencyConfiguration).
func gradlePositionalPair(parts [][]gradleTok) bool {
	if len(parts) != 2 {
		return false
	}
	if p := parts[0]; len(p) == 1 && p[0].kind == 's' && !strings.Contains(p[0].text, ":") {
		return true
	}
	p := parts[1]
	return len(p) >= 2 && p[0].kind == 'i' && p[0].text == "name" && p[1].kind == 'p' && p[1].text == "="
}
