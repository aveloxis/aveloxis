// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"regexp"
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

// gradleTokens reads a build file's text. It cannot fail: text that is cut
// off ends the token it is in.
func gradleTokens(src string) []gradleTok {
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
			end := strings.Index(src[i+2:], "*/")
			if end < 0 {
				i = n
			} else {
				i += end + 4
			}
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
	decls []gradleDecl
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

// readGradleBuild reads one build file on its own: a build of one project
// with nothing around it, evaluated as the stages evaluate a project (the
// file's own statements, in one pass). For the build-file names and for
// tests of the notations.
func readGradleBuild(content string) *gradleBuild {
	e := newGEval(&gradleTree{root: string(filepath.Separator) + "\x00none"}, "")
	e.staticVars = map[string]string{}
	const path = "\x00build.gradle"
	p := &gProject{path: ":", name: "project", bean: map[string]gVal{}, ext: map[string]gVal{}}
	e.projects[":"] = p
	e.order = []*gProject{p}
	e.runScript(path, content, p, path, nil, true)
	b := &gradleBuild{own: map[string]string{}, conflicted: map[string]bool{}}
	if m := e.manifests[path]; m != nil {
		b.decls, b.repos, b.boms, b.managed, b.plugins = m.decls, m.repos, m.boms, m.managed, m.plugins
	}
	return b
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
		case decls && head == "id" && top() == "plugins":
			b.plugin(toks, i)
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
	if b.ev != nil {
		b.ev.e.noteListTouched(stmt)
	}
	if b.ev != nil && end < len(toks) && toks[end].kind == 'p' && toks[end].text == "{" && gradleLoopCall(stmt) {
		// [..].each { implementation it }, listOf(..).forEach { .. } in a
		// dependencies block. Over a list of plain strings, with a body of
		// plain declarations, the body is read once per element (evUnroll;
		// whole-chunk review round 6, G6-1: D6x, F1-F5). Otherwise what the
		// body declares, over values the reader does not iterate, is not
		// known (whole-chunk review round 5, G5-7: no row, in silence): the
		// file is not read, unless the body can declare no external
		// dependency (evBodyMayDeclare; G6-1: P1, P2, P3, P4, P5, P16, P24,
		// X3 were not read).
		close := gradleSkipBlock(toks, end)
		word := stmt[len(stmt)-1].text
		recv := stmt[:len(stmt)-1]
		if dot := strings.LastIndexByte(word, '.'); dot >= 0 {
			// deps.each: the receiver is the name before the method.
			recv = []gradleTok{{kind: 'i', text: word[:dot]}}
			word = word[dot+1:]
		}
		elems, listed := gradleLiteralList(recv)
		if !listed && len(recv) == 1 && recv[0].kind == 'i' {
			// A name that holds a Groovy list whose elements are known
			// (evListElements; L10).
			elems, listed = b.evListElements(recv[0].text)
		}
		switch {
		case listed && (word == "each" || word == "forEach") && b.evUnroll(toks, elems, end+1, close-1, ""):
		case b.evBodyMayDeclare(toks, end+1, close-1):
			b.evHold(errGradleDependencyUnread, stmt[len(stmt)-1].text)
		}
		return close, true
	}
	if b.ev != nil && stmt[0].kind == 'i' && stmt[0].text == "for" && end < len(toks) && toks[end].kind == 'p' && toks[end].text == "{" {
		// for (x in [..]) { .. } over a list of plain strings, its body
		// plain declarations: read once per element (G6-1: F9). Otherwise
		// the walk enters the block, its variable not known (evLoopVariable).
		if name, elems, ok := gradleForList(stmt[1:]); ok {
			close := gradleSkipBlock(toks, end)
			if b.evUnroll(toks, elems, end+1, close-1, name) {
				return close, true
			}
		}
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

// gradleLiteralList reads a loop's receiver (a trailing "." left on) as a
// list of plain strings: Groovy's ['a', 'b'] or Kotlin's listOf("a", "b")
// (arrayOf, mutableListOf, arrayListOf), each element one string with no
// template. Anything else (a name, a range, a string with a $) is not one.
func gradleLiteralList(recv []gradleTok) ([]gVal, bool) {
	if n := len(recv); n > 0 && recv[n-1].kind == 'p' && recv[n-1].text == "." {
		recv = recv[:n-1]
	}
	inner, ok := gradleCatalogueList(recv)
	if !ok {
		if n := len(recv); n >= 3 && recv[0].kind == 'i' && recv[0].text == "arrayOf" && recv[1].text == "(" && recv[n-1].text == ")" {
			inner, ok = recv[2:n-1], true
		}
	}
	if !ok {
		return nil, false
	}
	var out []gVal
	if len(inner) == 0 {
		return out, true
	}
	for _, el := range gradleSplit(inner) {
		if len(el) != 1 || el[0].kind != 's' || strings.Contains(el[0].text, "$") {
			return nil, false
		}
		out = append(out, gVal{s: el[0].text, known: true})
	}
	return out, true
}

// gradleForList reads a for loop's head (the tokens after for) over a list
// of plain strings: (x in [..]), (def x in [..]), (String x : [..]),
// Kotlin's (x in listOf(..)): the variable and the elements.
func gradleForList(head []gradleTok) (string, []gVal, bool) {
	n := len(head)
	if n < 4 || head[0].kind != 'p' || head[0].text != "(" || head[n-1].kind != 'p' || head[n-1].text != ")" {
		return "", nil, false
	}
	in := 1
	for in < n-1 && !(head[in].kind == 'i' && head[in].text == "in") && !(head[in].kind == 'p' && head[in].text == ":") {
		in++
	}
	if in >= n-1 || in < 2 || head[in-1].kind != 'i' || strings.Contains(head[in-1].text, ".") {
		return "", nil, false
	}
	for _, t := range head[1 : in-1] {
		if t.kind != 'i' || !(gradleModifiers[t.text] || gradleTypeWord(t.text)) {
			return "", nil, false
		}
	}
	elems, ok := gradleLiteralList(head[in+1 : n-1])
	return head[in-1].text, elems, ok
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

// evUnroll reads the body lo..hi of a loop over a list of plain strings
// (elems) once per element, its variable (param; "" for a closure's own,
// it or a named parameter) holding the element, as Gradle runs it
// (Groovy's each, Kotlin's forEach, a for loop; whole-chunk review round
// 6, G6-1: D6x, F1-F5, F9 were not read, or in a for loop dropped in
// silence). Only a body of plain declarations is read so (no block, no
// condition, no assignment): false otherwise, and nothing was read. The
// body's tokens are charged to the work bound for each element.
func (b *gradleBuild) evUnroll(toks []gradleTok, elems []gVal, lo, hi int, param string) bool {
	ev := b.ev
	start := lo
	if param == "" {
		var single bool
		if param, start, single = gradleBodyParam(toks, lo, hi); !single {
			return false
		}
	}
	// The statements, checked before any is read.
	var at []int
	for i := start; i < hi; {
		if toks[i].kind == 'n' || (toks[i].kind == 'p' && toks[i].text == ";") {
			i++
			continue
		}
		stmt, end := b.statement(toks, i)
		if end <= i || len(stmt) == 0 || end > hi {
			return false
		}
		head := stmt[0]
		if (end < hi && toks[end].kind == 'p' && toks[end].text == "{") || (head.kind != 'i' && head.kind != 's') ||
			(head.kind == 'i' && (gradleControlFlow[head.text] || gradleModifiers[head.text] || gradleLoopCall(stmt))) || b.evIsAssignment(toks, i) {
			return false
		}
		at = append(at, i)
		i = end
	}
	rows := len(elems) * len(at)
	if ev.e.unrolled+rows > gradleUnrolledRowsMax {
		return false // more rows than the bound: not read (the caller holds)
	}
	ev.e.unrolled += rows
	if !ev.e.charge(1 + len(elems)*(1+hi-lo)) {
		return true // past the bound: the build is not read
	}
	saved, site := ev.locals, ev.site
	defer func() { ev.locals, ev.site = saved, site }()
	for _, el := range elems {
		ev.locals = &gLocals{m: map[string]gVal{param: el}, parent: saved, level: ev.level}
		for _, i := range at {
			ev.site = i
			b.declaration(toks, i)
		}
	}
	return true
}

// evBodyMayDeclare: the body lo..hi of a loop the reader does not run can
// declare an external dependency: it holds a statement that is not one of
// these (whole-chunk review round 6, G6-1): a configuration given only the
// repository's own project or files (project(..), files(..),
// fileTree(..)), its configuring closure after it; a statement that names
// no configuration (println, exclude: gradleNotConfigurations). An empty
// body declares nothing. Each token is charged to the work bound.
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
		case head.kind == 'i' && gradleNotConfigurations[head.text] && !(end < hi && toks[end].kind == 'p' && toks[end].text == "{"):
		case (head.kind == 'i' || head.kind == 's') && len(stmt) > 1 && gradleNoCoordinateCall(gradleUnparen(stmt[1:])):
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
			// project(...), files(...), fileTree(...), gradleApi(), kotlin("x"),
			// any other call: the repository's own projects, files on disk,
			// Gradle's own API. No coordinate. A call over a catalogue's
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
		fields := map[string]string{}
		written := map[string]string{}
		versionLost := false
		for _, part := range gradleSplit(args) {
			if len(part) < 3 || part[0].kind != 'i' {
				continue
			}
			b.lost = false
			v, w, known := b.value(part[2:])
			fields[part[0].text], written[part[0].text] = v, w
			if part[0].text == "version" {
				versionLost = !known && (b.lost || b.ev != nil)
			}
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
		return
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
// own it inside another object's closure. A name that holds a map, the
// project or its extra properties is not; nor is one only a write the
// reader does not model may hold (a project any of whose names may be
// set, a suspect name), nor one nothing holds (projects.core, a plugin's
// extension): those give no row, as before.
func (b *gradleBuild) evValueUnread(name string) bool {
	ev := b.ev
	if name == "it" {
		return ev.object > 0 || ev.task > 0
	}
	if strings.ContainsAny(name, ".[") {
		return false
	}
	unknown := func(v gVal) bool { return !v.known && !v.isMap && v.alias == "" && !v.noCoord }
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

// evListArgument: name, given to the configuration config, is a plain
// name that holds a Groovy list (a local, or an extra property of the
// project or an ancestor; gVal.isList): Gradle declares each element
// (whole-chunk review round 6, G6-6: L1, L2, L5, L7, L11, L12; Kotlin's
// list is refused, L6, and held as before). An element that is a known
// string is read as a coordinate; one of the repository's own project or
// files declares no external one; any other (a value not read, a map), or
// a list a statement of the build may have changed (gEval.listTouched:
// deps << .., deps += .., deps.add(..); L3, L4, L9), leaves the file
// unread. Each element is charged to the work bound.
func (b *gradleBuild) evListArgument(config, name string, platform bool) bool {
	elems, isList := b.evListElements(name)
	if !isList {
		return false
	}
	if elems == nil {
		return true // held (evListElements)
	}
	for _, el := range elems {
		if !el.noCoord {
			b.coordinate(config, []gradleTok{{kind: 's', text: el.s}}, platform)
		}
	}
	return true
}

// evListElements: name is a plain name that holds a Groovy list (a local,
// or an extra property of the project or an ancestor; gVal.isList), and
// its elements, each a known string or one of the repository's own project
// or files (noCoord). One of another kind (a value not read, a map), or a
// list a statement of the build may have changed (gEval.listTouched, or a
// write the reader does not model: suspect), leaves the file unread: the
// elements are nil then, and isList true. Each element is charged to the
// work bound.
func (b *gradleBuild) evListElements(name string) (elems []gVal, isList bool) {
	ev := b.ev
	if strings.ContainsAny(name, ".[") {
		return nil, false
	}
	var get func(k string) (gVal, bool)
	var list gVal
	if v, ok, l := ev.findLocal(name); ok {
		list, get = v, func(k string) (gVal, bool) { x, ok := l.m[k]; return x, ok }
	} else {
		for q := ev.target; q != nil && get == nil; q = q.parent {
			ev.e.charge(1)
			if v, ok := q.ext[name]; ok {
				list, get = v, func(k string) (gVal, bool) { x, ok := q.ext[k]; return x, ok }
				break
			}
			if q.wild {
				return nil, false
			}
			if _, ok := q.props[name]; ok {
				return nil, false
			}
		}
	}
	if get == nil || !list.isList {
		return nil, false
	}
	n, err := strconv.Atoi(list.s)
	if err != nil || ev.e.listTouched[name] || ev.e.suspectName(name) || ev.e.unrolled+n > gradleUnrolledRowsMax {
		b.evHold(errGradleDependencyUnread, name)
		return nil, true
	}
	elems = make([]gVal, 0, n)
	for k := 0; k < n; k++ {
		ev.e.charge(1)
		el, ok := get(gEntryKey(name, "#"+strconv.Itoa(k)))
		if !ok || !(el.noCoord || el.known) {
			b.evHold(errGradleDependencyUnread, name)
			return nil, true
		}
		elems = append(elems, gVal{s: el.s, known: el.known, noCoord: el.noCoord})
	}
	ev.e.unrolled += n
	return elems, true
}

// gradleUnrolledRowsMax bounds the rows a build's loops read once per
// element (evUnroll) and its lists given to a configuration
// (evListElements) may give in all, beyond what its files declare written
// out: a quarter of the child's 2048 MiB, half of it left to the rows the
// files write out, at 2,048 bytes a row (measured: 1,950 bytes a row of
// heap at 400,000 rows, the unroll probe of
// TestTheGradleEvaluatorStaysInsideTheChildsLimits; whole-chunk review
// round 6, standing rule 1: 4,000,000 rows took 8,157 MiB uncapped). Past
// it nothing more is read so; the file is held instead.
const gradleUnrolledRowsMax = (2048 << 20) / 4 / 2 / 2048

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

// gradleListMutator: a statement that changes the list its head names
// (x << .., x += .., x -= .., x[i] = .., x.add(..) and the like): the
// name, or "".
func gradleListMutator(stmt []gradleTok) string {
	if len(stmt) < 2 || stmt[0].kind != 'i' {
		return ""
	}
	head := stmt[0].text
	if dot := strings.LastIndexByte(head, '.'); dot > 0 {
		switch head[dot+1:] {
		case "add", "addAll", "push", "leftShift", "remove", "removeAll", "removeAt", "removeIf", "retainAll", "clear", "set", "putAt",
			"addFirst", "addLast", "removeFirst", "removeLast", "sort", "reverse", "unique", "shuffle", "replaceAll", "pop", "removeElement":
			head = head[:dot]
		default:
			return ""
		}
	} else {
		a, c := stmt[1], ""
		if len(stmt) > 2 {
			c = stmt[2].text
		}
		switch {
		case a.kind == 'p' && a.text == "<" && c == "<":
		case a.kind == 'p' && (a.text == "+" || a.text == "-") && c == "=":
		case a.kind == 'p' && a.text == "[":
		default:
			return ""
		}
	}
	return head[strings.LastIndexByte(head, '.')+1:]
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
		if b.evNamesCatalogue(gradleTokens(expr)) {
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
		for _, d := range decls {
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
	if b.ev != nil && b.evListArgument(config, name, platform) {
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
			return
		}
	}
	written := wb.String()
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
	b.decls = append(b.decls, d)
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
		// A Groovy list ([..] whose elements are no key: value): each
		// element is the entry #i, read as a value is (a call of
		// project(..), files(..) or fileTree(..) is none of the build's
		// coordinates), and a configuration given the name is given each
		// (evListArgument; whole-chunk review round 6, G6-6: def deps =
		// ['g:q:2.0']; implementation deps gave no row, in silence).
		var parts [][]gradleTok
		if len(inner) > 0 {
			parts = gradleSplit(inner)
		}
		b.ev.e.charge(1 + len(inner))
		b.evSet(name, gVal{s: strconv.Itoa(len(parts)), known: true, isMap: true, isList: true})
		for k, part := range parts {
			el := gVal{noCoord: true}
			if !gradleNoCoordinateCall(part) {
				v, _, ok := b.value(part)
				el = gVal{s: v, known: ok}
			}
			el.entry = true
			b.evSet(gEntryKey(name, "#"+strconv.Itoa(k)), el)
		}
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

// parseBuildGradle extracts dependency names from build.gradle /
// build.gradle.kts.
func parseBuildGradle(content string) []string {
	var names []string
	for _, d := range readGradleBuild(content).decls {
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
