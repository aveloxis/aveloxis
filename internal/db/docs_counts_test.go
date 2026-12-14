// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// v0.25.35 tripwire: the 2026-07-08 audit found the materialized-view
// count stated FOUR different wrong ways across the docs (22 / 19 / 18
// vs actual 20) and table counts frozen at "108 across two schemas"
// (actual: 129 across three — aveloxis_scan was missing everywhere).
// These tests compute the real counts from schema.sql / matviews.sql
// and pin every "<N> materialized views" / "<N> tables" phrase in the
// operator-facing docs to them, so adding a table or view forces the
// same-commit doc update (the v0.20.12 philosophy, extended to values).

package db

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"unicode"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// allDocsMarkdown returns every .md file under docs/ (excluding build
// artifacts) plus the top-level operator surfaces. v0.28.12: the
// 2026-08-23 docs audit found that every count a tripwire guarded was
// correct and every count in an UNGUARDED file was stale (overview.md
// said 84/24/19, quickstart said 108/19/two-schemas, ...) — so the
// guard now covers the whole published docs tree, not a hand list.
func allDocsMarkdown(t *testing.T) []string {
	t.Helper()
	paths := []string{"../../README.md", "../../docs/guide/commands.md"}
	err := filepath.WalkDir("../../docs", func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "_build" || d.Name() == "__pycache__" || d.Name() == "logos" {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(path, ".md") {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) < 30 {
		t.Fatalf("docs walk found only %d files — the corpus scan broke", len(paths))
	}
	return paths
}

func schemaCounts(t *testing.T) (data, ops, scan, matviews int) {
	t.Helper()
	schema, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	data = strings.Count(string(schema), "CREATE TABLE IF NOT EXISTS aveloxis_data.")
	ops = strings.Count(string(schema), "CREATE TABLE IF NOT EXISTS aveloxis_ops.")
	scan = strings.Count(string(schema), "CREATE TABLE IF NOT EXISTS aveloxis_scan.")
	mv, err := os.ReadFile("matviews.sql")
	if err != nil {
		t.Fatal(err)
	}
	matviews = strings.Count(string(mv), "CREATE MATERIALIZED VIEW")
	if data == 0 || ops == 0 || scan == 0 || matviews == 0 {
		t.Fatalf("count scan broke: data=%d ops=%d scan=%d matviews=%d", data, ops, scan, matviews)
	}
	return data, ops, scan, matviews
}

// proseCountRe is a count as the docs write one: digits, or a number
// word up to twenty-nine ("three supply-chain views", "twenty-three
// materialized views", "twenty two").
const proseCountRe = `(?:\d+|twenty(?:[-\s\x{00A0}](?:one|two|three|four|five|six|seven|eight|nine)\b)?|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen)`

var proseCountWords = map[string]int{
	"one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7, "eight": 8, "nine": 9,
	"ten": 10, "eleven": 11, "twelve": 12, "thirteen": 13, "fourteen": 14, "fifteen": 15, "sixteen": 16,
	"seventeen": 17, "eighteen": 18, "nineteen": 19, "twenty": 20,
}

// proseCount reads a count proseCountRe matched ("both" is two).
func proseCount(s string) int {
	s = strings.ToLower(s)
	if n, err := strconv.Atoi(s); err == nil {
		return n
	}
	if s == "both" {
		return 2
	}
	n := 0
	for _, w := range strings.FieldsFunc(s, func(r rune) bool { return r == '-' || unicode.IsSpace(r) }) {
		n += proseCountWords[w]
	}
	return n
}

// The count tripwires read every count of views the docs write (round 3 of
// the chunk-2 review, D3-1: the earlier patterns knew only "<count>
// materialized views" and "<count> supply-chain views", and missed "the
// two views", "two Aveloxis-owned supply-chain package views", "22
// 8Knot-compatible analytics views", "22 real materialized views", a count
// in a table cell, a bold or backticked count, a no-break space and
// "supply chain" without its hyphen).
//
// viewCountRe is a count, up to four words, and the noun: "views",
// "matviews" or "mat views". The leading group is the byte BEFORE the
// count, captured rather than looked behind (RE2 has no lookbehind), so a
// version fragment cannot pass for a count ("v0.29.20 materialized
// views"); the count may be bold, italic or code ("**23**", "`23`"). The
// words are taken lazily, so the noun is the first after the count.
const (
	viewSpace = `[\s\x{00A0}]+`
	viewWord  = `[\pL\pN][\pL\pN'\x{2019}_\x{2010}\x{2011}\x{2013}-]*`
	viewMark  = "[*_`]{0,2}"
)

var (
	viewCountRe = regexp.MustCompile(`(?i)(^|[^\pL\pN.\-])` + viewMark + `(` + proseCountRe + `|both)` + viewMark +
		`((?:` + viewSpace + viewWord + `){0,4}?)` + viewSpace + `(?:views|matviews|mat` + viewSpace + `views)\b`)
	viewWordRe      = regexp.MustCompile(viewWord)
	viewCountOnlyRe = regexp.MustCompile(`(?i)^(?:` + proseCountRe + `|both)$`)
	// viewClassRe names a set of views: the supply-chain set (with or
	// without the hyphen, any hyphen), the 8Knot set, or materialized views.
	viewClassRe = regexp.MustCompile(`(?i)\bsupply[-\s\x{00A0}\x{2010}\x{2011}\x{2013}]+chain\b|\b8knot|\bmateriali[sz]ed\b|\bmatviews?\b|\bmat[\s\x{00A0}]+views\b`)
	// viewLabelCellRe is a table cell that is only the name of a set of
	// views ("Materialized views", "Supply-chain views"), whose row's
	// count cell is that set's count.
	viewLabelCellRe = regexp.MustCompile(`(?i)^(?:the\s+)?(?:(?:aveloxis-owned|8knot\S*|supply[-\s\x{00A0}\x{2010}\x{2011}\x{2013}]+chain|materiali[sz]ed)[\s\x{00A0}]+)*(?:views|matviews|mat[\s\x{00A0}]+views)$`)
)

// viewClass is the set a count of views is about. The order is the
// precedence among the names a phrase carries itself: "three Aveloxis-owned
// supply-chain materialized views" counts the supply-chain set, "20 8Knot
// materialized views" the 8Knot set.
type viewClass int

const (
	viewClassNone viewClass = iota
	viewClassMaterialized
	viewClass8Knot
	viewClassSupplyChain
	// viewClassAlias is the 8Knot set's plain views ("2 alias views"),
	// named only in the phrase itself.
	viewClassAlias
)

// viewAliasRe is the word that makes a phrase's count the alias views'.
var viewAliasRe = regexp.MustCompile(`(?i)^alias$`)

func viewClassOf(name string) viewClass {
	switch name = strings.ToLower(name); {
	case strings.HasPrefix(name, "supply"):
		return viewClassSupplyChain
	case strings.HasPrefix(name, "8knot"):
		return viewClass8Knot
	default:
		return viewClassMaterialized
	}
}

// maxViewModifiers is how many words that name no set may stand between a
// count and "views" for the count to be judged.
const maxViewModifiers = 2

// viewCount is one count of views in a text.
type viewCount struct {
	start, end int // the phrase, from the count to the noun
	n          int
	class      viewClass
	free       int    // the phrase's words that name no set
	phrase     string // the phrase, white space folded
	allowed    int    // the index of the viewCountAllowed entry that lists it, or -1
}

// judged says whether a pin judges the count: it names its set, in the
// phrase or in its sentence, with at most maxViewModifiers other words.
func (c viewCount) judged() bool { return c.class != viewClassNone && c.free <= maxViewModifiers }

// spaceRunRe folds the white space around a match before its context is
// compared, so a hard wrap reads as one space.
var spaceRunRe = regexp.MustCompile(`[\s\x{00A0}]+`)

// viewCounts finds every count of views in text: the phrases viewCountRe
// reads, each given the set it names itself or, failing that, the set its
// sentence names nearest to it; and the count cells of a table row whose
// label cell names a set. A phrase whose words hold another count is read
// again from that count ("two of the three supply-chain views" counts
// three supply-chain views).
func viewCounts(path, text string) []viewCount {
	goSource := strings.HasSuffix(path, ".go")
	bounds := sentenceBounds(text, goSource)
	var out []viewCount
	for pos := 0; pos < len(text); {
		loc := viewCountRe.FindStringSubmatchIndex(text[pos:])
		if loc == nil {
			break
		}
		for i := range loc {
			if loc[i] >= 0 {
				loc[i] += pos
			}
		}
		start, end := loc[3], loc[1] // from any bold or code mark before the count
		mods := text[loc[6]:loc[7]]
		var words [][]int
		for _, w := range viewWordRe.FindAllStringIndex(mods, -1) {
			words = append(words, []int{w[0] + loc[6], w[1] + loc[6]})
		}
		if inner := innerCount(text, words); inner >= 0 {
			pos = inner
			continue
		}
		pos = end
		c := viewCount{start: start, end: end, n: proseCount(text[loc[4]:loc[5]]), allowed: -1,
			phrase: spaceRunRe.ReplaceAllString(text[start:end], " ")}
		names := viewClassRe.FindAllStringIndex(text[start:end], -1)
		for _, m := range names {
			c.class = max(c.class, viewClassOf(text[start+m[0]:start+m[1]]))
		}
		for _, w := range words {
			named := false
			for _, m := range names {
				if w[0] < start+m[1] && start+m[0] < w[1] {
					named = true
				}
			}
			if viewAliasRe.MatchString(text[w[0]:w[1]]) {
				named, c.class = true, viewClassAlias
			}
			if !named {
				c.free++
			}
		}
		if c.class == viewClassNone {
			c.class = nearestViewClass(text, bounds, start, end)
		}
		out = append(out, c)
	}
	out = append(out, tableViewCounts(text)...)
	sort.Slice(out, func(i, j int) bool { return out[i].start < out[j].start })
	for i := range out {
		out[i].allowed = viewCountAllowedAt(path, text, out[i].start, out[i].end)
	}
	return out
}

// innerCount is the offset of the first of words that is itself a count
// (the leading byte before it, for viewCountRe's leading group), or -1.
func innerCount(text string, words [][]int) int {
	for _, w := range words {
		if viewCountOnlyRe.MatchString(strings.Trim(text[w[0]:w[1]], "*_`")) {
			return w[0] - 1
		}
	}
	return -1
}

// nearestViewClass is the set named nearest to [start, end) in its
// sentence, or none.
func nearestViewClass(text string, bounds []int, start, end int) viewClass {
	s, e := sentenceAt(bounds, len(text), start)
	best, class := -1, viewClassNone
	for _, m := range viewClassRe.FindAllStringIndex(text[s:e], -1) {
		ms, me := s+m[0], s+m[1]
		d := ms - end
		if me <= start {
			d = start - me
		}
		if best < 0 || d < best {
			best, class = d, viewClassOf(text[ms:me])
		}
	}
	return class
}

// sentenceBounds is where each sentence of text starts, in order: after a
// full stop, a question or exclamation mark followed by white space; at a
// blank line; at a line that opens a Markdown block (a list item, a
// heading, a quote, a table row) or a YAML key; after a table row or a
// heading; and, in Go source, at each string delimiter.
func sentenceBounds(text string, goSource bool) []int {
	bounds := []int{0}
	for i := 0; i < len(text); i++ {
		switch c := text[i]; {
		case c == '.' || c == '!' || c == '?':
			if i+1 < len(text) && (text[i+1] == ' ' || text[i+1] == '\n' || text[i+1] == '\t') {
				bounds = append(bounds, i+1)
			}
		case c == '\n':
			line := text[lineStart(text, i):i]
			next := text[i+1:]
			if nl := strings.IndexByte(next, '\n'); nl >= 0 {
				next = next[:nl]
			}
			if strings.TrimSpace(next) == "" || blockLineRe.MatchString(next) || tableOrHeadingRe.MatchString(line) {
				bounds = append(bounds, i+1)
			}
		case goSource && (c == '"' || c == '`'):
			bounds = append(bounds, i, i+1)
		}
	}
	return bounds
}

var (
	blockLineRe      = regexp.MustCompile(`^\s*(?:[-*+>|#]|\d+\.\s|[\w.-]+:\s)`)
	tableOrHeadingRe = regexp.MustCompile(`^\s*[|#]`)
)

func lineStart(text string, i int) int { return strings.LastIndexByte(text[:i], '\n') + 1 }

// sentenceAt is the sentence of bounds that holds offset i.
func sentenceAt(bounds []int, n, i int) (start, end int) {
	k := sort.SearchInts(bounds, i+1) - 1
	start, end = bounds[k], n
	if k+1 < len(bounds) {
		end = bounds[k+1]
	}
	return start, end
}

// tableViewCounts reads the count cells of each table row that has a
// cell naming a set of views and nothing else ("| Materialized views | 23
// |", "| 3 | supply-chain views |"); a cell of "Views" alone names no set.
func tableViewCounts(text string) []viewCount {
	var out []viewCount
	for at := 0; at < len(text); {
		end := strings.IndexByte(text[at:], '\n')
		if end < 0 {
			end = len(text)
		} else {
			end += at
		}
		line := text[at:end]
		if strings.HasPrefix(strings.TrimSpace(line), "|") {
			type cell struct {
				s, e int
				text string
			}
			var cells []cell
			for s, i := 0, 0; i <= len(line); i++ {
				if i == len(line) || (line[i] == '|' && (i == 0 || line[i-1] != '\\')) {
					raw := line[s:i]
					trimmed := strings.TrimSpace(strings.Trim(strings.TrimSpace(raw), "*_`"))
					off := s + strings.Index(raw, trimmed)
					cells = append(cells, cell{at + off, at + off + len(trimmed), trimmed})
					s = i + 1
				}
			}
			class := viewClassNone
			for _, c := range cells {
				if viewLabelCellRe.MatchString(c.text) {
					for _, m := range viewClassRe.FindAllString(c.text, -1) {
						class = max(class, viewClassOf(m))
					}
				}
			}
			if class != viewClassNone {
				for _, c := range cells {
					if viewCountOnlyRe.MatchString(c.text) {
						out = append(out, viewCount{start: c.s, end: c.e, n: proseCount(c.text), class: class,
							phrase: spaceRunRe.ReplaceAllString(line, " "), allowed: -1})
					}
				}
			}
		}
		at = end + 1
	}
	return out
}

// supplyChainLeadWindow is how far before a count the words "supply-chain"
// make it the supply-chain set's count: "The supply-chain set — three
// materialized views" (the name, a dash and its spaces).
const supplyChainLeadWindow = len("supply-chain set — ")

func TestDocsMatviewCountsMatchSchema(t *testing.T) {
	_, _, _, matviews := schemaCounts(t)
	aliases := matviewAliasCount(t)
	read := 0
	defer func() {
		if read < minCountPhrasesRead {
			t.Errorf("only %d materialized-view counts read — the pin is not reading the docs", read)
		}
	}()
	for _, path := range viewCountCorpus(t) {
		src, err := viewCountSource(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		for _, c := range viewCounts(path, src) {
			if c.judged() && c.allowed < 0 && c.class != viewClassSupplyChain {
				read++
			}
		}
		for _, f := range matviewCountFindings(path, src, matviews, aliases, len(supplyChainViewNames)) {
			t.Error(f)
		}
	}
}

// matviewAliasCount is the number of plain views matviews.sql defines
// beside its materialized views (the 8Knot set's alias views).
func matviewAliasCount(t *testing.T) int {
	t.Helper()
	mv, err := os.ReadFile("matviews.sql")
	if err != nil {
		t.Fatal(err)
	}
	n := strings.Count(string(mv), "CREATE OR REPLACE VIEW")
	if n == 0 {
		t.Fatal("alias view count scan broke: matviews.sql defines no CREATE OR REPLACE VIEW")
	}
	return n
}

// viewCountCorpus is what the materialized-view pin and the census read:
// the docs, the published API reference and the help texts of main.go.
func viewCountCorpus(t *testing.T) []string {
	return append(allDocsMarkdown(t),
		"../../cmd/aveloxis/main.go",  // refresh-views / migrate help text
		"../../docs/api/openapi.yaml", // the published API reference
	)
}

// viewCountSource is the text of a file of viewCountCorpus as the pins and
// the census read it: a Go source without its comments, as the supply-chain
// pin reads the Go packages (round 4 of the chunk-2 review, DOC4-I1: the
// census and the materialized-view pin read main.go's comments, the
// supply-chain pin did not, so a supply-chain count in a comment passed the
// census as judged while no pin read it). Comments are no one's answer.
func viewCountSource(path string) (string, error) {
	src, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	if strings.HasSuffix(path, ".go") {
		return srctest.StripGoComments(string(src)), nil
	}
	return string(src), nil
}

// matviewCountFindings reports each stale count of materialized views in
// text, and of the 8Knot set's alias views. Two sets since v0.29.61: the
// 8Knot batch in matviews.sql and the Aveloxis-owned supply-chain views
// built from Go. A doc may state either
// the 8Knot count or the total; anything else is stale. A phrase that
// attributes the count to 8Knot ("… for 8Knot", "… used by 8Knot", "…
// compatible with 8Knot", "8Knot materialized views") must state the 8Knot
// count, not the total (review round 1 on v0.29.61: widening the pin let
// "22 … for 8Knot compatibility" through).
func matviewCountFindings(path, text string, matviews, aliases, supplyChain int) []string {
	var out []string
	total := matviews + supplyChain
	for _, c := range viewCounts(path, text) {
		if !c.judged() || c.allowed >= 0 {
			continue
		}
		switch c.class {
		case viewClassAlias:
			if c.n != aliases {
				out = append(out, fmt.Sprintf("%s says %q, but matviews.sql defines %d plain (alias) views", path, c.phrase, aliases))
			}
		case viewClass8Knot:
			if c.n != matviews {
				out = append(out, fmt.Sprintf("%s says %q of 8Knot, but matviews.sql defines %d — the supply-chain views are not 8Knot's", path, c.phrase, matviews))
			}
		case viewClassMaterialized:
			after := strings.ToLower(spaceRunRe.ReplaceAllString(text[c.end:min(len(text), c.end+40)], " "))
			before := strings.ToLower(text[max(0, c.start-8):c.start])
			for8Knot := strings.Contains(before, "8knot") ||
				strings.HasPrefix(after, " for 8knot") || strings.HasPrefix(after, " used by 8knot") ||
				strings.HasPrefix(after, " compatible with 8knot")
			switch {
			case for8Knot:
				if c.n != matviews {
					out = append(out, fmt.Sprintf("%s says %q of 8Knot, but matviews.sql defines %d — the supply-chain views are not 8Knot's", path, c.phrase, matviews))
				}
			case namesSupplyChain(text[max(0, c.start-supplyChainLeadWindow):c.start]):
				// "The supply-chain set — three materialized views": a count
				// the phrase gives to the supply-chain set is that set's.
				if c.n != supplyChain {
					out = append(out, fmt.Sprintf("%s says %q of the supply-chain set, but supplyChainViewNames lists %d", path, c.phrase, supplyChain))
				}
			case c.n != matviews && c.n != total:
				out = append(out, fmt.Sprintf("%s says %q but matviews.sql defines %d 8Knot materialized views and the two sets make %d — "+
					"update the doc in the same commit as the view change.", path, c.phrase, matviews, total))
			}
		}
	}
	return out
}

// namesSupplyChain says whether s names the supply-chain set.
func namesSupplyChain(s string) bool {
	for _, m := range viewClassRe.FindAllString(s, -1) {
		if viewClassOf(m) == viewClassSupplyChain {
			return true
		}
	}
	return false
}

// supplyChainPairRe reads the word that says two ("the supply-chain pair",
// "the supply chain view pair", "the pair of supply-chain views");
// supplyChainBarePairRe is a "pair" whose sentence names the supply-chain
// set nearest to it.
var (
	supplyChainPairRe     = regexp.MustCompile(`(?i)\bsupply[-\s\x{00A0}\x{2010}\x{2011}\x{2013}]+chain[\s\x{00A0}]+(?:views?[\s\x{00A0}]+)?pair\b|\bpair[\s\x{00A0}]+of[\s\x{00A0}]+(?:(?:the|aveloxis-owned|aveloxis)[\s\x{00A0}]+)*supply[-\s\x{00A0}\x{2010}\x{2011}\x{2013}]+chain\b`)
	supplyChainBarePairRe = regexp.MustCompile(`(?i)\bpair\b`)
)

// supplyChainViewHistory is how many supply-chain views each release had,
// from the release that changed the number. A release entry of the
// upgrading guide, and a note of the deploy ladder, describes its own
// release, so it is judged against the count of that release: 0.29.167's
// and 0.29.249's "the two supply-chain views" were true then. The last row
// must be today's count, so a view added without a row here fails
// TestSupplyChainViewHistoryEndsAtToday.
var supplyChainViewHistory = []struct {
	since string
	views int
}{
	{"0.29.60", 2},  // explorer_package_exposure, explorer_package_advisory
	{"0.29.253", 3}, // explorer_package_usage
}

// supplyChainViewsAt is the number of supply-chain views release v had
// (0 before the first).
func supplyChainViewsAt(v string) int {
	n := 0
	for _, h := range supplyChainViewHistory {
		if compareReleaseVersions(v, h.since) >= 0 {
			n = h.views
		}
	}
	return n
}

// compareReleaseVersions orders two dotted release numbers numerically.
func compareReleaseVersions(a, b string) int {
	as, bs := strings.Split(strings.TrimPrefix(a, "v"), "."), strings.Split(strings.TrimPrefix(b, "v"), ".")
	for i := 0; i < max(len(as), len(bs)); i++ {
		var x, y int
		if i < len(as) {
			x, _ = strconv.Atoi(as[i])
		}
		if i < len(bs) {
			y, _ = strconv.Atoi(bs[i])
		}
		if x != y {
			if x < y {
				return -1
			}
			return 1
		}
	}
	return 0
}

// releaseEntryRe is the first line of a release entry of the upgrading
// guide ("**0.29.249: the package list …**"); sectionHeadingRe ends one.
var (
	releaseEntryRe   = regexp.MustCompile(`(?m)^\*\*v?(\d+\.\d+\.\d+)\b`)
	sectionHeadingRe = regexp.MustCompile(`(?m)^#{1,6} `)
)

// releaseEntryAt is the version of the upgrading-guide release entry that
// holds offset i of text, or "" when i is in no entry.
func releaseEntryAt(text string, i int) string {
	version, at := "", -1
	for _, m := range releaseEntryRe.FindAllStringSubmatchIndex(text[:i], -1) {
		version, at = text[m[2]:m[3]], m[0]
	}
	if at < 0 {
		return ""
	}
	if sectionHeadingRe.MatchString(text[at:i]) {
		return ""
	}
	return version
}

// upgradingGuide is the one doc whose release entries are judged by their
// own release.
const upgradingGuide = "../../docs/getting-started/upgrading.md"

func TestDocsSupplyChainViewCountsMatch(t *testing.T) {
	sources := map[string]string{}
	for _, path := range append(allDocsMarkdown(t), "../../docs/api/openapi.yaml") {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		sources[path] = string(src)
	}
	// The Go packages that print the set's name (the help texts, the
	// migrate's and the refresh's log lines), with comments stripped:
	// comments are no one's answer. Each note of the deploy ladder is
	// judged by its own release, as the upgrading guide's entries are
	// (round 3 of the chunk-2 review, D3-2: the ladder's file was exempt
	// whole, so a note of today saying "the supply-chain pair" passed); the
	// rest of the sources by today's count.
	goPackages := map[string]int{"cmd/aveloxis": 40, "internal/db": 120, "internal/scheduler": 20}
	ladderRead, notesFound := 0, 0
	for dir, minFiles := range goPackages {
		// comments-kept: parsed with go/parser; ladderNotes strips the comments of the text it returns.
		files := srctest.PackageFiles(t, dir, minFiles)
		versionOf, err := ladderVersions(files)
		if err != nil {
			t.Fatal(err)
		}
		for path, src := range files {
			notes, rest, err := ladderNotes(path, src, versionOf)
			if err != nil {
				t.Fatalf("%s: %v", path, err)
			}
			sources[path] = rest
			notesFound += len(notes)
			for _, note := range notes {
				ladderRead += len(supplyChainCounts(path, note.text))
				for _, f := range supplyChainFindingsBy(path, note.text, func(int) (int, string) {
					return supplyChainViewsAt(note.version), "release " + note.version + " had"
				}) {
					t.Error(f)
				}
			}
		}
	}
	if notesFound < minLadderNotes {
		t.Fatalf("only %d release notes of the deploy ladder found — its version map is not being read", notesFound)
	}
	read, readInGo := 0, 0
	for path, text := range sources {
		n := len(supplyChainCounts(path, text))
		read += n
		if strings.HasSuffix(path, ".go") {
			readInGo += n
		}
		for _, f := range supplyChainCountFindings(path, text, len(supplyChainViewNames)) {
			t.Error(f)
		}
	}
	// The docs state the count about thirty times; far fewer means the
	// pattern or the corpus scan broke, not that the docs stopped saying it.
	if read < minCountPhrasesRead {
		t.Errorf("only %d supply-chain counts read — the pin is not reading the docs", read)
	}
	// The migrate and refresh-views help texts state the count, and the
	// ladder's notes of 0.29.60 onward do.
	if readInGo == 0 {
		t.Errorf("no supply-chain count read in the Go sources of %v — the help text says it", goPackages)
	}
	if ladderRead < minCountPhrasesRead {
		t.Errorf("only %d supply-chain counts read in the ladder's notes — the notes are not being judged", ladderRead)
	}
}

// minCountPhrasesRead is the floor under which a count pin's corpus scan is
// taken as broken (each pin reads several times this many today).
const minCountPhrasesRead = 10

// minLadderNotes is the floor of release notes ladderNotes must find (the
// ladder has over two hundred).
const minLadderNotes = 100

// ladderNote is one release's declaration in the deploy ladder's source,
// comments stripped.
type ladderNote struct {
	version, text string
}

// ladderVersions reads the deploy ladder's version map ("0.29.310":
// v029310DeployChecklist) from the files of a package, wherever it is
// declared: the name of each release's declaration, and its release.
func ladderVersions(files map[string]string) (map[string]string, error) {
	versionOf := map[string]string{}
	for path, src := range files {
		file, err := parser.ParseFile(token.NewFileSet(), path, src, 0)
		if err != nil {
			return nil, err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			kv, ok := n.(*ast.KeyValueExpr)
			if !ok {
				return true
			}
			key, kok := kv.Key.(*ast.BasicLit)
			val, vok := kv.Value.(*ast.Ident)
			if kok && vok && key.Kind == token.STRING {
				if v, uerr := strconv.Unquote(key.Value); uerr == nil && releaseVersionRe.MatchString(v) {
					versionOf[val.Name] = v
				}
			}
			return true
		})
	}
	return versionOf, nil
}

// ladderNotes splits a source file into the package-level declarations
// versionOf names, each with its release, and the rest of the file with
// those declarations blanked; both with comments stripped.
func ladderNotes(path, src string, versionOf map[string]string) (notes []ladderNote, rest string, err error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, src, 0)
	if err != nil {
		return nil, "", err
	}
	blanked := []byte(src)
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			vs := spec.(*ast.ValueSpec)
			if len(vs.Names) != 1 || versionOf[vs.Names[0].Name] == "" {
				continue
			}
			s, e := fset.Position(vs.Pos()).Offset, fset.Position(vs.End()).Offset
			notes = append(notes, ladderNote{versionOf[vs.Names[0].Name], srctest.StripGoComments(src[s:e])})
			for i := s; i < e; i++ {
				if blanked[i] != '\n' {
					blanked[i] = ' '
				}
			}
		}
	}
	return notes, srctest.StripGoComments(string(blanked)), nil
}

var releaseVersionRe = regexp.MustCompile(`^\d+\.\d+\.\d+$`)

// supplyChainCounts is the judged counts of the supply-chain set in text.
func supplyChainCounts(path, text string) []viewCount {
	var out []viewCount
	for _, c := range viewCounts(path, text) {
		if c.judged() && c.allowed < 0 && c.class == viewClassSupplyChain {
			out = append(out, c)
		}
	}
	return out
}

// supplyChainCountFindings reports each count of the supply-chain views in
// text that is not the number its context had: today's, or, inside a
// release entry of the upgrading guide, that release's.
func supplyChainCountFindings(path, text string, current int) []string {
	return supplyChainFindingsBy(path, text, func(i int) (int, string) {
		if path == upgradingGuide {
			if v := releaseEntryAt(text, i); v != "" {
				return supplyChainViewsAt(v), "release " + v + " had"
			}
		}
		return current, "there are"
	})
}

// supplyChainFindingsBy reports each count of the supply-chain views in
// text that is not want's number at its offset.
func supplyChainFindingsBy(path, text string, want func(i int) (int, string)) []string {
	var out []string
	for _, c := range supplyChainCounts(path, text) {
		if w, had := want(c.start); c.n != w {
			out = append(out, fmt.Sprintf("%s says %q, but %s %d supply-chain views (supplyChainViewNames)", path, c.phrase, had, w))
		}
	}
	for _, loc := range supplyChainPairs(path, text) {
		if viewCountAllowedAt(path, text, loc[0], loc[1]) >= 0 {
			continue
		}
		if w, had := want(loc[0]); w != 2 {
			out = append(out, fmt.Sprintf("%s says %q, but %s %d supply-chain views (supplyChainViewNames)",
				path, spaceRunRe.ReplaceAllString(text[loc[0]:loc[1]], " "), had, w))
		}
	}
	return out
}

// supplyChainPairs is where text calls the supply-chain set a pair: the
// phrases of supplyChainPairRe, and a bare "pair" whose sentence names the
// supply-chain set nearest to it.
func supplyChainPairs(path, text string) [][]int {
	pairs := supplyChainPairRe.FindAllStringIndex(text, -1)
	bounds := sentenceBounds(text, strings.HasSuffix(path, ".go"))
	for _, loc := range supplyChainBarePairRe.FindAllStringIndex(text, -1) {
		inPhrase := false
		for _, p := range pairs {
			inPhrase = inPhrase || (p[0] <= loc[0] && loc[1] <= p[1])
		}
		if !inPhrase && nearestViewClass(text, bounds, loc[0], loc[1]) == viewClassSupplyChain {
			pairs = append(pairs, loc)
		}
	}
	return pairs
}

// viewCountAllowed lists the counts of views in the corpus that no pin
// judges, each with the reason (the census, TestDocsViewCountCensus):
// the phrase must sit inside context, verbatim, in the file named. An
// entry that lists no count fails the census, so the list only shrinks
// with the docs.
var viewCountAllowed = []struct {
	path, context, reason string
}{
	{"README.md", "**`aveloxis_augur_data`** (6 views)", augurDataViewsReason},
	{"README.md", "one carrying the Augur-compatibility views",
		"counts a schema, not views"},
	{"README.md", "| 18 views, manual refresh or Celery task |",
		"Augur's own count, in the column of the comparison table that describes Augur"},
	{"docs/architecture/overview.md", "### `aveloxis_augur_data` (6 views)", augurDataViewsReason},
	{"docs/getting-started/augur-migration.md", "just 6 views over `aveloxis_data`", augurDataViewsReason},
	{"docs/architecture/materialized-views.md", "keeps two sets of materialized views",
		"counts the two sets, not their views"},
	{"docs/architecture/materialized-views.md", "These three views answer",
		"the bulk counters' own three views, named in the table above the section"},
	{"docs/architecture/materialized-views.md", "These three views aggregate the `repo_deps_libyear` table",
		"the Dependencies section's own three views, named in its table"},
	{"docs/architecture/materialized-views.md", "all three views previously used comma-join syntax",
		"the Dependencies section's own three views, named in its table"},
	{"docs/getting-started/upgrading.md", "nothing fails and the three views keep the old definition",
		"0.29.291's entry (frozen): the three 8Knot views that release changed"},
	{"docs/getting-started/upgrading.md", "two of the views the `login` is the commenter's",
		"0.29.291's entry (frozen): two of the three views that release changed"},
	{"docs/getting-started/upgrading.md", "are no longer called \"two\" or \"the pair\"",
		"0.29.310's documentation bullet quotes the wording it retired"},
}

// augurDataViewsReason is the reason of the entries that count the views of
// the aveloxis_augur_data schema. They are not materialized views and no
// set of viewClass names them, but TestDocsAugurDataViewCountsMatchSchema
// judges each such entry's count against schema.sql (round 4 of the chunk-2
// review, DOC4-I5).
const augurDataViewsReason = "the views of the aveloxis_augur_data schema, which are not materialized views; TestDocsAugurDataViewCountsMatchSchema judges the count against schema.sql"

// viewCountUnreadEntry is a count of views in the corpus that the census
// does not read, with the reason: the context it sits in, verbatim, in the
// file named.
type viewCountUnreadEntry struct {
	path, context, reason string
}

// viewCountUnread lists the counts of views in the corpus that the census
// does not read at all (a form TestDocsViewCountCensus names as not
// covered) and that cannot be worded into a form a pin judges, each with
// the reason. The census fails on an entry whose context is no longer in
// the file named, verbatim, and on one whose context holds a count the
// census reads (viewCountUnreadFindings), so the list only shrinks with the
// docs. Empty since round 5 of the chunk-2 review (D5-6): its one entry,
// the upgrading guide's "supply-chain views (three since 0.29.253)", was
// live prose, not frozen, and now reads "the three supply-chain views
// (since 0.29.253)", a count the supply-chain pin judges.
var viewCountUnread = []viewCountUnreadEntry{}

// viewCountUnreadFindings reports each entry of unread whose context is no
// longer in its file, and each whose context holds a count the census reads
// (a phrase of viewCounts or a pair of supplyChainPairs overlapping it):
// that count is judged by a pin or listed in viewCountAllowed like any
// other, and the entry excuses nothing (round 5 of the chunk-2 review,
// D5-I11). source reads a corpus path, "../../" and the entry's path.
func viewCountUnreadFindings(unread []viewCountUnreadEntry, source func(path string) (string, error)) ([]string, error) {
	var out []string
	for _, u := range unread {
		path := "../../" + u.path
		src, err := source(path)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", u.path, err)
		}
		if !strings.Contains(src, u.context) {
			out = append(out, fmt.Sprintf("viewCountUnread lists %q in %s, which is not there any more: remove the entry", u.context, u.path))
			continue
		}
		var read [][]int
		for _, c := range viewCounts(path, src) {
			read = append(read, []int{c.start, c.end})
		}
		read = append(read, supplyChainPairs(path, src)...)
		for from := 0; ; {
			k := strings.Index(src[from:], u.context)
			if k < 0 {
				break
			}
			k += from
			for _, r := range read {
				if r[0] < k+len(u.context) && k < r[1] {
					out = append(out, fmt.Sprintf("viewCountUnread lists %q in %s, but the census reads %q in it: remove the entry (a pin judges the count, or viewCountAllowed lists it)",
						u.context, u.path, spaceRunRe.ReplaceAllString(src[r[0]:r[1]], " ")))
				}
			}
			from = k + 1
		}
	}
	return out, nil
}

// viewCountAllowedAt is the index of the viewCountAllowed entry whose
// context, in path, holds [start, end) of text, or -1.
func viewCountAllowedAt(path, text string, start, end int) int {
	rel := strings.TrimPrefix(path, "../../")
	for i, a := range viewCountAllowed {
		if a.path != rel {
			continue
		}
		for from := 0; ; {
			k := strings.Index(text[from:], a.context)
			if k < 0 {
				break
			}
			k += from
			if k <= start && end <= k+len(a.context) {
				return i
			}
			from = k + 1
		}
	}
	return -1
}

// TestDocsViewCountCensus: every count of views in the corpus is judged by
// a pin (it names its set, in the phrase or in its sentence, with at most
// maxViewModifiers other words) or listed in viewCountAllowed with its
// reason; and every entry of the list still lists a count (round 3 of the
// chunk-2 review, D3-1).
//
// The census reads only the counts viewCountRe and tableViewCounts find,
// and the forms below are not among them (round 4 of the chunk-2 review,
// DOC4-2; the operator's direction is to keep the scanner as it is and to
// word the docs so a pin judges each count): a count after its noun ("the
// supply-chain views (three since 0.29.253)", "materialized views: 20 for
// 8Knot"); emphasis inside the modifiers ("the two *supply-chain* views",
// "the two **Aveloxis-owned** supply-chain views") or on the noun ("three
// supply-chain *views*"); punctuation between the count and the noun
// ("three (supply-chain) views", "three supply-chain, Aveloxis-owned
// views"); "MVs" for "views"; a count joined to its noun ("the 22-view
// 8Knot set"); a count named by a collective noun ("a trio of supply-chain
// views"); and more than four words between the count and "views" (round 5
// of the chunk-2 review, D5-I10, added the noun's emphasis, the
// punctuation and the collective noun; TestViewCountCensusUncoveredForms
// holds each example unread, so this list stays true). Write a count
// before its noun, with its set named and at most maxViewModifiers other
// words; a frozen site in one of these forms is listed in viewCountUnread
// with its reason.
func TestDocsViewCountCensus(t *testing.T) {
	used := make([]int, len(viewCountAllowed))
	seen := 0
	for _, path := range viewCountCorpus(t) {
		src, err := viewCountSource(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		for _, f := range viewCountCensus(path, src, used) {
			t.Error(f)
		}
		seen += len(viewCounts(path, src))
	}
	if seen < minCountPhrasesRead {
		t.Errorf("only %d counts of views seen — the census is not reading the docs", seen)
	}
	for i, n := range used {
		if n == 0 {
			a := viewCountAllowed[i]
			t.Errorf("viewCountAllowed lists %q in %s, which holds no count of views there any more: remove the entry", a.context, a.path)
		}
	}
	unread, err := viewCountUnreadFindings(viewCountUnread, viewCountSource)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range unread {
		t.Error(f)
	}
}

// TestViewCountCensusUncoveredForms: each example of a form
// TestDocsViewCountCensus's comment names as not covered is read as no
// count of views, and the control, the same count before its noun, is
// read. A scanner that comes to read one of them fails here: take the form
// out of the comment and the list.
func TestViewCountCensusUncoveredForms(t *testing.T) {
	for _, form := range []string{
		"the supply-chain views (three since 0.29.253)",
		"materialized views: 20 for 8Knot",
		"the two *supply-chain* views",
		"the two **Aveloxis-owned** supply-chain views",
		"three supply-chain *views*",
		"three (supply-chain) views",
		"three supply-chain, Aveloxis-owned views",
		"the 20 MVs",
		"the 22-view 8Knot set",
		"a trio of supply-chain views",
		"the three big new shiny Aveloxis-owned supply-chain views",
	} {
		if got := viewCounts("x.md", form); len(got) != 0 {
			t.Errorf("%q is read as %q: the census covers the form now, so take it out of TestDocsViewCountCensus's list of forms it does not read, and out of this test", form, got[0].phrase)
		}
	}
	if got := viewCounts("x.md", "the three supply-chain views (since 0.29.253)"); len(got) != 1 || !got[0].judged() || got[0].n != 3 {
		t.Errorf("the control, a count before its noun with its set named, must be read and judged as 3: got %+v", got)
	}
}

// TestViewCountUnreadFindings: an entry of viewCountUnread fails when its
// context is gone from its file and when its context holds a count the
// census reads, and passes while the census reads no count in it (round 5
// of the chunk-2 review, D5-I11: nothing checked that a listed phrase
// stayed unread, so a reworded or newly read count could keep an entry
// that excused nothing).
func TestViewCountUnreadFindings(t *testing.T) {
	docs := map[string]string{
		"../../x.md": "Everything else — the supply-chain views (three since 0.29.253) — runs either way.\n\n" +
			"Everything else — the three supply-chain views (since 0.29.253) — runs either way.\n\n" +
			"Before 0.29.253 the migrate built the supply-chain pair (exposure, advisory) either way.\n\n" +
			"A version fragment is no count: v0.29.3 supply-chain views; but the second is: 3 supply-chain views.\n",
	}
	source := func(path string) (string, error) {
		if s, ok := docs[path]; ok {
			return s, nil
		}
		return "", os.ErrNotExist
	}
	unread := []viewCountUnreadEntry{
		{"x.md", "the supply-chain views (three since 0.29.253)", "a count after its noun: not read"},
		{"x.md", "the three supply-chain views (since 0.29.253)", "a count the supply-chain pin reads"},
		{"x.md", "a trio of supply-chain views", "not in the file"},
		{"x.md", "built the supply-chain pair (exposure", "a pair supplyChainPairs reads"},
		{"x.md", "3 supply-chain views", "unread at its first place, read at its second"},
	}
	got, err := viewCountUnreadFindings(unread, source)
	if err != nil {
		t.Fatal(err)
	}
	var read, pair, second, gone int
	for _, f := range got {
		switch {
		case strings.Contains(f, unread[0].context):
			t.Errorf("an entry the census does not read was reported: %s", f)
		case strings.Contains(f, unread[1].context) && strings.Contains(f, "the census reads"):
			read++
		case strings.Contains(f, unread[2].context) && strings.Contains(f, "not there any more"):
			gone++
		case strings.Contains(f, unread[3].context) && strings.Contains(f, "the census reads"):
			pair++
		case strings.Contains(f, unread[4].context) && strings.Contains(f, "the census reads"):
			second++
		default:
			t.Errorf("unexpected finding: %s", f)
		}
	}
	if read != 1 || pair != 1 || second != 1 || gone != 1 {
		t.Errorf("want one finding each for the read entry, the pair, the entry read at its second place and the gone entry, got %d, %d, %d and %d: %q", read, pair, second, gone, got)
	}
	if _, err := viewCountUnreadFindings([]viewCountUnreadEntry{{"y.md", "x", "a file that cannot be read"}}, source); err == nil {
		t.Error("an unreadable file must be an error, not a pass")
	}
}

// viewCountCensus reports each count of views in text that no pin judges
// and no entry lists, and counts the entries' uses into used.
func viewCountCensus(path, text string, used []int) []string {
	var out []string
	for _, loc := range supplyChainPairs(path, text) {
		if i := viewCountAllowedAt(path, text, loc[0], loc[1]); i >= 0 {
			used[i]++
		}
	}
	for _, c := range viewCounts(path, text) {
		switch {
		case c.allowed >= 0:
			used[c.allowed]++
		case !c.judged():
			out = append(out, fmt.Sprintf("%s says %q, a count of views no pin judges: name its set (the 8Knot set, the supply-chain set, materialized views) in its sentence with at most %d other words before \"views\", or list it in viewCountAllowed with the reason",
				path, c.phrase, maxViewModifiers))
		}
	}
	return out
}

func TestSupplyChainViewHistoryEndsAtToday(t *testing.T) {
	last := supplyChainViewHistory[len(supplyChainViewHistory)-1]
	if last.views != len(supplyChainViewNames) {
		t.Fatalf("supplyChainViewHistory ends at %d views (since %s) but supplyChainViewNames lists %d: add a row for the release that changed the number",
			last.views, last.since, len(supplyChainViewNames))
	}
	for i := 1; i < len(supplyChainViewHistory); i++ {
		if compareReleaseVersions(supplyChainViewHistory[i-1].since, supplyChainViewHistory[i].since) >= 0 {
			t.Fatalf("supplyChainViewHistory is not in release order at %s", supplyChainViewHistory[i].since)
		}
	}
}

var tablePhraseRe = regexp.MustCompile(`(\d+) tables`)

var schemaBreakdownRe = regexp.MustCompile("(\\d+) in `(aveloxis_data|aveloxis_ops|aveloxis_scan)`")

// schemaHeadingRe matches the per-schema headings ("`aveloxis_ops` (42
// tables"). They were checked only against the SET of counts, so swapping
// two schemas' numbers passed (v0.29.62 review round 2, #13).
var schemaHeadingRe = regexp.MustCompile("`(aveloxis_data|aveloxis_ops|aveloxis_scan)` \\((\\d+) tables")

func TestDocsTableCountsMatchSchema(t *testing.T) {
	data, ops, scan, _ := schemaCounts(t)
	total := data + ops + scan
	valid := map[int]bool{data: true, ops: true, scan: true, total: true}
	headingsSeen := map[string]bool{}
	defer func() {
		for _, schema := range []string{"aveloxis_data", "aveloxis_ops", "aveloxis_scan"} {
			if !headingsSeen[schema] {
				t.Errorf("no per-schema heading for %s was checked (docs/architecture/overview.md has one per schema) — schemaHeadingRe is not reading it", schema)
			}
		}
	}()

	for _, path := range allDocsMarkdown(t) {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		// The per-schema breakdown ("102 in `aveloxis_data`") must match
		// its OWN schema (v0.29.62 review: "101 in" survived a total that
		// the pin above did check).
		for _, m := range schemaBreakdownRe.FindAllStringSubmatch(string(src), -1) {
			n, _ := strconv.Atoi(m[1])
			want := map[string]int{"aveloxis_data": data, "aveloxis_ops": ops, "aveloxis_scan": scan}[m[2]]
			if n != want {
				t.Errorf("%s says %q but schema.sql defines %d tables in %s", path, m[0], want, m[2])
			}
		}
		for _, m := range schemaHeadingRe.FindAllStringSubmatch(string(src), -1) {
			n, _ := strconv.Atoi(m[2])
			want := map[string]int{"aveloxis_data": data, "aveloxis_ops": ops, "aveloxis_scan": scan}[m[1]]
			if n != want {
				t.Errorf("%s says %q but schema.sql defines %d tables in %s", path, m[0], want, m[1])
			}
			headingsSeen[m[1]] = true
		}
		for _, m := range tablePhraseRe.FindAllStringSubmatch(string(src), -1) {
			n, _ := strconv.Atoi(m[1])
			if !valid[n] {
				t.Errorf("%s says %q but no schema matches that count (data=%d ops=%d "+
					"scan=%d total=%d) — stale table count.", path, m[0], data, ops, scan, total)
			}
		}
		// The primary operator surfaces must also acknowledge the
		// aveloxis_scan schema (not required of every docs page).
		if path == "../../README.md" || path == "../../docs/guide/commands.md" {
			if !strings.Contains(string(src), "aveloxis_scan") {
				t.Errorf("%s never mentions the aveloxis_scan schema — table counts that "+
					"omit it undercount by %d.", path, scan)
			}
		}
	}

	// CLAUDE.md's headline claim gets a coarse pin: it must not
	// understate the fleet ("108+ tables across two schemas" was stale).
	// CLAUDE.md is an internal dev doc that public release builds
	// deliberately exclude — its absence means "not a dev checkout",
	// not a failure. Any other read error still fails loudly.
	claude, err := os.ReadFile("../../CLAUDE.md")
	if os.IsNotExist(err) {
		t.Log("CLAUDE.md not present (release build) — skipping the dev-tree-only pin")
		return
	}
	if err != nil {
		t.Fatalf("read CLAUDE.md: %v", err)
	}
	if strings.Contains(string(claude), "across two schemas") {
		t.Error("CLAUDE.md still says \"across two schemas\" — there are three " +
			"(aveloxis_data, aveloxis_ops, aveloxis_scan).")
	}
	_ = fmt.Sprintf // keep fmt imported for future use in failure messages
}

// schemaCountFromDDL counts the schemas schema.sql actually creates.
// Deliberately independent of schemaCounts's table tallies: a schema
// can exist with zero base tables (aveloxis_augur_data holds only the
// Augur-compatibility views), which is exactly the schema the prose
// kept forgetting.
func schemaCountFromDDL(t *testing.T) int {
	t.Helper()
	src, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	n := distinctSchemasInDDL(string(src))
	if n < 3 {
		t.Fatalf("schema scan broke: found %d distinct CREATE SCHEMA names", n)
	}
	return n
}

// createSchemaRe captures the schema NAME of each CREATE SCHEMA
// statement so the count is over distinct schemas, not statements.
var createSchemaRe = regexp.MustCompile(`CREATE SCHEMA IF NOT EXISTS (aveloxis_\w+)`)

// distinctSchemasInDDL counts the distinct schema names schema.sql
// creates. Round 15 (Copilot round 5 on PR #197): the first draft
// counted STATEMENTS with strings.Count, so a duplicated CREATE SCHEMA
// line (a harmless idempotent repeat — the file already carries one
// schema's statement far from the other three) would have raised the
// "true" count and made every correct prose site read as stale. The
// sibling tableBearingSchemaCount already dedups by name; this is the
// same shape.
func distinctSchemasInDDL(src string) int {
	seen := map[string]bool{}
	for _, m := range createSchemaRe.FindAllStringSubmatch(src, -1) {
		seen[m[1]] = true
	}
	return len(seen)
}

// TestSchemaCountFromDDLCountsDistinctNames pins the dedup: the same
// four schemas declared five times must still count as four. Under
// the statement-counting draft this fixture reads 5.
func TestSchemaCountFromDDLCountsDistinctNames(t *testing.T) {
	fixture := `CREATE SCHEMA IF NOT EXISTS aveloxis_data;
CREATE SCHEMA IF NOT EXISTS aveloxis_ops;
CREATE SCHEMA IF NOT EXISTS aveloxis_scan;
-- ... 3,000 lines later, the views-only schema plus an idempotent repeat:
CREATE SCHEMA IF NOT EXISTS aveloxis_augur_data;
CREATE SCHEMA IF NOT EXISTS aveloxis_data;
`
	if got := distinctSchemasInDDL(fixture); got != 4 {
		t.Fatalf("distinctSchemasInDDL counted %d, want 4 — a repeated CREATE SCHEMA statement must not count twice", got)
	}
	if got := distinctSchemasInDDL(""); got != 0 {
		t.Fatalf("empty DDL counted %d schemas, want 0", got)
	}
}

var schemaWordCount = map[string]int{
	"two": 2, "three": 3, "four": 4, "five": 5, "six": 6,
}

// The leading group is the byte BEFORE the count, captured rather than
// looked behind (RE2 has no lookbehind) so a version fragment cannot
// masquerade as a count: "the v0.22.6 / v0.22.7 schemas" offered a
// bare "7" to the first draft of this pin, which duly reported it.
//
// v0.29.4 round 14 widened it by one optional qualifier word. The
// round-13 form required the count to sit IMMEDIATELY before
// "schemas", so "two PostgreSQL schemas" — which is how
// docs/schema.md's overview had read ever since the aveloxis_scan and
// aveloxis_augur_data schemas arrived — was invisible to the pin that
// exists to catch exactly that. The qualifier list is CLOSED on
// purpose: an arbitrary `\w+` between the two would start matching
// prose like "four other schemas", where the count is not a claim
// about the DDL.
//
// The separators stay LITERAL SPACES rather than `\s+`, which is the
// round-13 behaviour and is load-bearing for two reasons. A count and
// the word "schemas" split across a hard wrap is almost always a
// CHANGELOG QUOTATION of an old wording — the round-13 entry says so
// explicitly, having tripped this pin on its own citation — and
// splitting the quote across lines is the escape hatch that entry
// chose over teaching the pin an exemption a future stale count could
// hide behind. Widening to `\s+` silently revoked it and flagged four
// such citations.
var schemaPhraseRe = regexp.MustCompile(`(?i)(^|[^.\w-])(two|three|four|five|six|\d+) (?:postgres |postgresql )?schemas\b`)

// v0.29.4 round 13, Copilot round 3 finding 2. docs/architecture/
// overview.md carried the heading "## Three schemas" directly above a
// line reading "Aveloxis uses four PostgreSQL schemas" — and the class
// sweep found the same stale count in four more places, including a
// README section that said "Three schemas ... plus a dedicated schema"
// and then listed three, omitting aveloxis_augur_data entirely.
//
// The table- and matview-count tripwires above have kept those numbers
// honest for releases; the schema count had no pin at all, which is
// why it was the one that drifted. This closes the class the same way:
// any prose count of schemas must match the DDL.
//
// Scoped to the count PHRASE on purpose. Prose that names a subset
// explicitly ("across aveloxis_data, aveloxis_ops and aveloxis_scan" —
// the data-test column-fill diff really does enumerate three of the
// four) is unambiguous and stays legal; a bare "all three schemas" is
// what reads as a typo once the database has four, so that is what is
// banned.
func TestDocsSchemaCountsMatchDDL(t *testing.T) {
	want := schemaCountFromDDL(t)

	// A phrase the COMPOUND pin governs is not also judged here. The
	// two pins make different claims about the same sentence: "147
	// tables across three schemas" is right about the table-bearing
	// count (3) and would read as wrong about the DDL count (4). The
	// compound claim is the more specific one, so it wins its own span
	// and TestDocsDoNotAttributeTablesToNonTableSchemas checks it.
	check := func(path string, src []byte) {
		text := string(src)
		governed := tableBearingSchemaPhraseRe.FindAllStringIndex(text, -1)
		inCompound := func(i int) bool {
			for _, loc := range governed {
				if i >= loc[0] && i < loc[1] {
					return true
				}
			}
			return false
		}
		for _, m := range schemaPhraseRe.FindAllStringSubmatchIndex(text, -1) {
			if inCompound(m[0]) {
				continue
			}
			word := strings.ToLower(text[m[4]:m[5]])
			got, ok := schemaWordCount[word]
			if !ok {
				got, _ = strconv.Atoi(word)
			}
			if got != want {
				t.Errorf("%s says %q but schema.sql creates %d schemas — stale schema count. "+
					"Name the subset explicitly if a passage really means fewer.", path, word+" schemas", want)
			}
		}
	}

	for _, path := range allDocsMarkdown(t) {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		check(path, src)
	}

	// CLAUDE.md is an internal dev doc that release builds exclude —
	// its absence means "not a dev checkout", not a failure (same
	// contract as TestDocsTableCountsMatchSchema).
	claude, err := os.ReadFile("../../CLAUDE.md")
	if os.IsNotExist(err) {
		t.Log("CLAUDE.md not present (release build) — skipping the dev-tree-only pin")
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	check("CLAUDE.md", claude)
}

// tableBearingSchemaPhraseRe matches the COMPOUND claim — a count of
// tables attributed to a count of schemas — which is a different
// statement from either count alone and was true of neither.
// The interposition is bounded and may not cross a sentence or a line:
// "147 tables and 20 materialized views across three PostgreSQL
// schemas" is one claim, and both halves of it have to be reachable
// from the same match.
var tableBearingSchemaPhraseRe = regexp.MustCompile(`(?i)\btables\b[^.\n]{0,80}?\b(?:across|in|spread over|spanning) (two|three|four|five|six|\d+) (?:postgres |postgresql )?schemas\b`)

// tableBearingSchemaCount is how many schemas schema.sql actually puts
// base tables in. Deliberately derived from the CREATE TABLE
// statements rather than from schemaCountFromDDL: the whole point is
// that the two numbers DIFFER, because aveloxis_augur_data exists with
// zero base tables.
func tableBearingSchemaCount(t *testing.T) int {
	t.Helper()
	src, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`CREATE TABLE IF NOT EXISTS (aveloxis_\w+)\.`)
	seen := map[string]bool{}
	for _, m := range re.FindAllStringSubmatch(string(src), -1) {
		seen[m[1]] = true
	}
	if len(seen) < 2 {
		t.Fatalf("table-bearing schema scan broke: found %d schemas with base tables", len(seen))
	}
	return len(seen)
}

// v0.29.4 round 14, Copilot round 4 finding 5. "147 tables across four
// schemas" led the contributor handbook and CLAUDE.md, and the
// round-13 schema-count pin could not see it: the phrase says "four",
// schema.sql creates four schemas, so it matched and passed. The
// defect is the CONFLATION — four schemas exist, but the 147 tables
// live in three of them (aveloxis_data 101 + aveloxis_ops 42 +
// aveloxis_scan 4); aveloxis_augur_data holds only the six
// Augur-compatibility views. A reader taking the sentence at face
// value goes looking for a fourth table-bearing schema that does not
// exist, which is exactly the confusion the schema-count pin exists to
// prevent one level up.
//
// Two pins now cover the pair, and after this round's fix both pass
// only when the prose NAMES the schemas rather than counting them:
// schemaPhraseRe keeps "N schemas" honest against the DDL, and this
// one bans attributing a table count to a schema count that is not the
// table-bearing one.
func TestDocsDoNotAttributeTablesToNonTableSchemas(t *testing.T) {
	want := tableBearingSchemaCount(t)

	check := func(path string, src []byte) {
		for _, m := range tableBearingSchemaPhraseRe.FindAllStringSubmatch(string(src), -1) {
			word := strings.ToLower(m[1])
			got, ok := schemaWordCount[word]
			if !ok {
				got, _ = strconv.Atoi(word)
			}
			if got != want {
				t.Errorf("%s says %q, but base tables live in only %d schemas (aveloxis_augur_data holds "+
					"the Augur-compatibility views and no tables of its own). Name the table-bearing schemas "+
					"explicitly rather than counting them — a count here reads as a promise that a fourth "+
					"table-bearing schema exists.", path, m[0], want)
			}
		}
	}

	for _, path := range allDocsMarkdown(t) {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		check(path, src)
	}

	claude, err := os.ReadFile("../../CLAUDE.md")
	if os.IsNotExist(err) {
		t.Log("CLAUDE.md not present (release build) — skipping the dev-tree-only pin")
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	check("CLAUDE.md", claude)
}

// TestCountTripwiresCatchThePlantedPhrases: rounds 2 and 3 of the chunk-2
// review planted stale counts the pins did not see (round 2: a capital, a
// hard wrap, two spaces, "materialised", "mat views", a supply-chain count,
// "the pair"; round 3, D3-1: a count with modifier words before "views", a
// bare "views" whose sentence names the set, a table cell, a bold or
// backticked count, a no-break space, "supply chain" without its hyphen);
// each must be reported, and the controls must not be.
func TestCountTripwiresCatchThePlantedPhrases(t *testing.T) {
	const eightKnot, aliases, supplyChain = 20, 2, 3
	for _, c := range []struct {
		text  string
		stale bool
	}{
		{"Aveloxis keeps 22 Materialized Views.", true},
		{"Aveloxis keeps 22\nmaterialized views.", true},
		{"Aveloxis keeps 22  materialized   views.", true},
		{"Aveloxis keeps 22 materialised views.", true},
		{"Aveloxis keeps 22 mat views.", true},
		{"Aveloxis keeps 22\nmat views.", true},
		{"Aveloxis keeps 22 MatViews.", true},
		{"Aveloxis keeps twenty-two materialized views.", true},
		{"Aveloxis keeps twenty two materialized views.", true},
		{"the 22 8knot materialized views", true},
		{"the 23 8Knot materialized views", true},
		{"23 materialized views\nfor 8Knot", true},
		{"The supply-chain set — two materialized views", true},
		// Round 3: modifier words, the set named in the sentence.
		{"Aveloxis keeps 22 8Knot-compatible analytics views.", true},
		{"The 22 real materialized views are declared in matviews.sql.", true},
		{"Rebuilds 22 Aveloxis materialized views.", true},
		{"Rebuilds all 22 of the materialized views.", true},
		{"Aveloxis keeps 22 views for 8Knot.", true},
		{"the 22 views of 8Knot", true},
		{"`--set 8knot` (the 22 views used by 8Knot)", true},
		{"Aveloxis keeps 22 views; all of them are materialized.", true},
		// A bold, italic or code count; a no-break space.
		{"**22** materialized views", true},
		{"`22` materialized views", true},
		{"_22_ materialized views", true},
		{"**22 materialized views**", true},
		{"22 materialized views", true},
		{"22 materialized views", true},
		// A table cell.
		{"| Materialized views | 22 |", true},
		{"| 22 | materialized views |", true},
		{"| materialized views | twenty-two |", true},
		{"| 8Knot materialized views | **23** |", true},
		// The alias views.
		{"20 8Knot materialized views + 3 alias views", true},
		// Controls.
		{"Aveloxis keeps 20 materialized views.", false},
		{"Aveloxis keeps 23 Materialized\nViews.", false},
		{"Aveloxis keeps twenty-three materialised views.", false},
		{"the 20 8Knot materialized views", false},
		{"since v0.29.22 materialized views are rebuilt", false},
		{"The supply-chain set — three materialized views", false},
		{"Aveloxis keeps 20 8Knot-compatible analytics views.", false},
		{"`--set 8knot` (the 20 views used by 8Knot)", false},
		{"| Materialized views | 23 |", false},
		{"| 9 | `aveloxis refresh-views` | the materialized views over the healed data |", false},
		{"20 8Knot materialized views + 2 alias views", false},
		{"Aveloxis keeps 22 views.", false}, // no set named: the census's, not this pin's
	} {
		if got := matviewCountFindings("planted.md", c.text, eightKnot, aliases, supplyChain); (len(got) > 0) != c.stale {
			t.Errorf("matview pin on %q: findings %q, want stale=%v", c.text, got, c.stale)
		}
	}

	const guide = upgradingGuide
	for _, c := range []struct {
		path, text string
		stale      bool
	}{
		{"planted.md", "the two supply-chain views", true},
		{"planted.md", "the 2 supply-chain views", true},
		{"planted.md", "Both Supply-Chain\nviews are rebuilt", true},
		{"planted.md", "two Aveloxis-owned supply-chain materialised views", true},
		{"planted.md", "four supply-chain views", true},
		{"planted.md", "the supply-chain pair", true},
		{"planted.md", "the Supply-chain\npair", true},
		{"planted.md", "a pair of supply-chain views", true},
		// Round 3: modifier words, the set named in the sentence, "supply
		// chain" without its hyphen or with another one, a table cell.
		{"planted.md", "two Aveloxis-owned supply-chain package views", true},
		{"planted.md", "two Aveloxis supply-chain views", true},
		{"planted.md", "both of the supply-chain views", true},
		{"planted.md", "the two supply-chain matviews", true},
		{"planted.md", "the 2 supply-chain mat views", true},
		{"planted.md", "two supply chain views", true},
		{"planted.md", "two supply‑chain views", true},
		{"planted.md", "two supply chain views", true},
		{"planted.md", "**two** supply-chain views", true},
		{"planted.md", "`--set supply-chain` (the two views the GUI's dependencies page reads; seconds)", true},
		{"planted.md", "| Supply-chain views | 2 |", true},
		{"planted.md", "| supply-chain | 2 views |", true},
		{"planted.md", "the supply-chain view pair", true},
		{"planted.md", "the supply chain pair", true},
		{"planted.md", "The supply-chain views are rebuilt. A pair of keys is rotated.", false},
		{"planted.md", "The supply-chain views are rebuilt; the pair is refreshed together", true},
		{"planted.md", "two of the three supply-chain views", false},
		{"planted.md", "two of the four supply-chain views", true},
		// A release entry outside the upgrading guide is judged by today.
		{"planted.md", "**0.29.249: The two supply-chain views are rebuilt.**", true},
		// Inside the guide, each entry by its own release.
		{guide, "## Watch\n\n**0.29.249: The two supply-chain views are rebuilt.**\n", false},
		{guide, "## Watch\n\n**0.29.167 changes the package figures; the migrate rebuilds the supply-chain pair.**\n", false},
		{guide, "## Watch\n\n**0.29.253: The three supply-chain views.**\n", false},
		{guide, "## Watch\n\n**0.29.253: The two supply-chain views.**\n", true},
		{guide, "## Watch\n\n**0.29.309: the supply-chain pair.**\n", true},
		{guide, "## Watch\n\n**0.29.249: The three supply-chain views.**\n", true},
		// A section heading ends the entry above it.
		{guide, "**0.29.249: an entry.**\n\n## Configuration\n\nthe two supply-chain views\n", true},
		// Controls.
		{"planted.md", "the three supply-chain views", false},
		{"planted.md", "One new supply-chain view; the migrate builds it.", false},
		{"planted.md", "the supply-chain views refresh on their own", false},
		{"planted.md", "`--set supply-chain` (the three views the GUI's dependencies page reads; seconds)", false},
		{"planted.md", "| Supply-chain views | 3 |", false},
		{"planted.md", "Soft-merges the rename-collision pairs of the supply-chain views", false},
	} {
		if got := supplyChainCountFindings(c.path, c.text, supplyChain); (len(got) > 0) != c.stale {
			t.Errorf("supply-chain pin on %q in %s: findings %q, want stale=%v", c.text, c.path, got, c.stale)
		}
	}
}

// TestViewCountCensusReportsWhatNoPinJudges: a count of views that names
// no set, in the phrase or its sentence, or carries more than two other
// words, is reported; a count a pin judges is not (round 3 of the chunk-2
// review, D3-1).
func TestViewCountCensusReportsWhatNoPinJudges(t *testing.T) {
	for _, c := range []struct {
		text     string
		reported bool
	}{
		{"Aveloxis keeps 22 views.", true},
		{"These three views answer how big a repository is.", true},
		{"Two of the Aveloxis-owned supply-chain views are rebuilt.", true},
		{"twenty-two of the eight views", true},
		// Judged.
		{"Aveloxis keeps 22 views for 8Knot.", false},
		{"three Aveloxis-owned supply-chain views", false},
		{"the 20 views in matviews.sql", false},
		{"| Supply-chain views | 2 |", false},
		{"one view", false}, // not a count of views
	} {
		got := viewCountCensus("planted.md", c.text, make([]int, len(viewCountAllowed)))
		if (len(got) > 0) != c.reported {
			t.Errorf("census on %q: %q, want reported=%v", c.text, got, c.reported)
		}
	}
}

// TestLadderNotesAreJudgedByTheirRelease: each note of the deploy ladder is
// judged by its own release (round 3 of the chunk-2 review, D3-2: the
// whole file was exempt, and a note of 0.29.310 saying "the supply-chain
// pair" passed). The code outside the notes is judged by today's count.
func TestLadderNotesAreJudgedByTheirRelease(t *testing.T) {
	const src = `package main

var deployChecklists = map[string][]deployStep{
	"0.29.249": v029249DeployChecklist,
	"0.29.310": v029310DeployChecklist,
}

// The note of 0.29.249 rightly says two.
var v029249DeployChecklist = withStartNote(v029248DeployChecklist, "0.29.249: the two supply-chain views change definition.")

var v029310DeployChecklist = withStartNote(v029309DeployChecklist, "0.29.310: the supply-chain pair is refreshed.")

const help = "refreshes the two supply-chain views"
`
	const path = "planted.go"
	versionOf, err := ladderVersions(map[string]string{path: src})
	if err != nil {
		t.Fatal(err)
	}
	notes, rest, err := ladderNotes(path, src, versionOf)
	if err != nil {
		t.Fatal(err)
	}
	var findings []string
	for _, note := range notes {
		findings = append(findings, supplyChainFindingsBy(path, note.text, func(int) (int, string) {
			return supplyChainViewsAt(note.version), "release " + note.version + " had"
		})...)
	}
	findings = append(findings, supplyChainCountFindings(path, rest, 3)...)
	if len(notes) != 2 || len(findings) != 2 ||
		!strings.Contains(findings[0]+findings[1], "release 0.29.310 had 3") ||
		!strings.Contains(findings[0]+findings[1], "\"two supply-chain views\", but there are 3") {
		t.Errorf("want the 0.29.310 note's pair and the help text's two reported, the 0.29.249 note's two not; notes %d, findings %q", len(notes), findings)
	}
}

func TestSupplyChainViewsAtReadsReleasesAsNumbers(t *testing.T) {
	for v, want := range map[string]int{
		"0.29.59": 0, "0.29.60": 2, "0.29.167": 2, "0.29.252": 2, "0.29.253": 3, "0.29.310": 3, "v0.30.0": 3,
	} {
		if got := supplyChainViewsAt(v); got != want {
			t.Errorf("supplyChainViewsAt(%s) = %d, want %d", v, got, want)
		}
	}
	// As text "0.29.60" sorts after "0.29.253".
	if compareReleaseVersions("0.29.60", "0.29.253") >= 0 {
		t.Error("0.29.60 must order before 0.29.253")
	}
}

// TestViewCountSourceReadsGoAsTheSupplyChainPinDoes: the census and the
// materialized-view pin read a Go file of the corpus without its comments,
// as the supply-chain pin reads the Go packages (round 4 of the chunk-2
// review, DOC4-I1), and keep its strings, which are what the help texts
// print.
func TestViewCountSourceReadsGoAsTheSupplyChainPinDoes(t *testing.T) {
	dir := t.TempDir()
	goPath := filepath.Join(dir, "planted.go")
	src := "package main\n\n// Refreshes the two supply-chain views.\nconst help = \"refreshes the three supply-chain views\"\n"
	if err := os.WriteFile(goPath, []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	text, err := viewCountSource(goPath)
	if err != nil {
		t.Fatal(err)
	}
	var phrases []string
	for _, c := range viewCounts(goPath, text) {
		phrases = append(phrases, c.phrase)
	}
	if len(phrases) != 1 || phrases[0] != "three supply-chain views" {
		t.Errorf("the corpus read of a Go file found %q; want only the string's \"three supply-chain views\", not the comment's count", phrases)
	}
	// A document of the corpus is read whole.
	mdPath := filepath.Join(dir, "planted.md")
	if err := os.WriteFile(mdPath, []byte("// the two supply-chain views\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if text, err := viewCountSource(mdPath); err != nil || len(viewCounts(mdPath, text)) != 1 {
		t.Errorf("a Markdown file of the corpus must be read whole: %q, %v", text, err)
	}
}

// augurDataViewCount is the number of views schema.sql defines in the
// aveloxis_augur_data schema.
func augurDataViewCount(t *testing.T) int {
	t.Helper()
	src, err := os.ReadFile("schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	n := strings.Count(string(src), "CREATE OR REPLACE VIEW aveloxis_augur_data.")
	if n == 0 {
		t.Fatal("augur view count scan broke: schema.sql defines no aveloxis_augur_data view")
	}
	return n
}

// augurDataViewCountFindings reports each count of views in text that an
// entry of viewCountAllowed lists as the aveloxis_augur_data schema's
// (augurDataViewsReason) and that is not views, and returns how many such
// counts it read.
func augurDataViewCountFindings(path, text string, views int) (findings []string, read int) {
	for _, c := range viewCounts(path, text) {
		if c.allowed < 0 || viewCountAllowed[c.allowed].reason != augurDataViewsReason {
			continue
		}
		read++
		if c.n != views {
			findings = append(findings, fmt.Sprintf("%s says %q of aveloxis_augur_data, but schema.sql defines %d views there", path, c.phrase, views))
		}
	}
	return findings, read
}

// TestDocsAugurDataViewCountsMatchSchema: the docs' counts of the
// aveloxis_augur_data schema's views are the number schema.sql defines
// (round 4 of the chunk-2 review, DOC4-I5: they were allow-listed with no
// pin, so a seventh view left every "6 views" standing).
func TestDocsAugurDataViewCountsMatchSchema(t *testing.T) {
	views := augurDataViewCount(t)
	want := 0
	for _, a := range viewCountAllowed {
		if a.reason == augurDataViewsReason {
			want++
		}
	}
	read := 0
	for _, path := range viewCountCorpus(t) {
		src, err := viewCountSource(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		findings, n := augurDataViewCountFindings(path, src, views)
		read += n
		for _, f := range findings {
			t.Error(f)
		}
	}
	if read < want {
		t.Errorf("read %d counts of the aveloxis_augur_data views, want at least the %d entries that list one", read, want)
	}
	// A planted count: the README's entry, against one view more and the
	// right number.
	const planted = "- **`aveloxis_augur_data`** (6 views) — Augur compatibility layer for 8Knot."
	if f, n := augurDataViewCountFindings("../../README.md", planted, 7); n != 1 || len(f) != 1 {
		t.Errorf("a stale planted count: read %d, findings %q; want one of each", n, f)
	}
	if f, n := augurDataViewCountFindings("../../README.md", planted, 6); n != 1 || len(f) != 0 {
		t.Errorf("a right planted count: read %d, findings %q; want one read and none", n, f)
	}
}
