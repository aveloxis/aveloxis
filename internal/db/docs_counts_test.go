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
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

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
// materialized views"). The leading group is the byte BEFORE the count,
// captured rather than looked behind (RE2 has no lookbehind), so a version
// fragment cannot pass for a count ("v0.29.20 materialized views").
const proseCountRe = `(?:\d+|twenty(?:-(?:one|two|three|four|five|six|seven|eight|nine))?|one|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve|thirteen|fourteen|fifteen|sixteen|seventeen|eighteen|nineteen)`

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
	if tens, unit, ok := strings.Cut(s, "-"); ok {
		return proseCountWords[tens] + proseCountWords[unit]
	}
	return proseCountWords[s]
}

// matviewPhraseRe reads a count of materialized views however the docs
// spell it (round 2 of the chunk-2 review planted each spelling the first
// form missed): any case, any run of white space between the words (a
// hard wrap included), "materialized" or "materialised", and the short
// "mat views" / "matviews" ("22 matviews" in the overview diagram outlived
// the third supply-chain view, 0.29.253, while only the long spelling was
// read). The optional word between the count and the noun is the
// attribution the docs use ("20 8Knot materialized views",
// "8Knot-compatible"); a match carrying it must state the 8Knot count.
var matviewPhraseRe = regexp.MustCompile(`(?i)(^|[^\w.-])(` + proseCountRe + `)\s+(8knot(?:-\w+)?\s+)?(?:materiali[sz]ed\s+views|mat\s*views)\b`)

// supplyChainLeadWindow is how far before a count the words "supply-chain"
// make it the supply-chain set's count: "The supply-chain set — three
// materialized views" (the name, a dash and its spaces).
const supplyChainLeadWindow = len("supply-chain set — ")

// spaceRunRe folds the white space around a match before its context is
// compared, so a hard wrap reads as one space.
var spaceRunRe = regexp.MustCompile(`\s+`)

func TestDocsMatviewCountsMatchSchema(t *testing.T) {
	_, _, _, matviews := schemaCounts(t)
	read := 0
	defer func() {
		if read < minCountPhrasesRead {
			t.Errorf("only %d materialized-view counts read — the pin is not reading the docs", read)
		}
	}()
	for _, path := range append(allDocsMarkdown(t),
		"../../cmd/aveloxis/main.go",  // refresh-views / migrate help text
		"../../docs/api/openapi.yaml", // the published API reference
	) {
		src, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		read += len(matviewPhraseRe.FindAllStringIndex(string(src), -1))
		for _, f := range matviewCountFindings(path, string(src), matviews, len(supplyChainViewNames)) {
			t.Error(f)
		}
	}
}

// matviewCountFindings reports each stale count of materialized views in
// text. Two sets since v0.29.61: the 8Knot batch in matviews.sql and the
// Aveloxis-owned supply-chain views built from Go. A doc may state either
// the 8Knot count or the total; anything else is stale. A phrase that
// attributes the count to 8Knot ("… for 8Knot", "… used by 8Knot", "…
// compatible with 8Knot", "8Knot materialized views") must state the 8Knot
// count, not the total (review round 1 on v0.29.61: widening the pin let
// "22 … for 8Knot compatibility" through).
func matviewCountFindings(path, text string, matviews, supplyChain int) []string {
	var out []string
	total := matviews + supplyChain
	for _, loc := range matviewPhraseRe.FindAllStringSubmatchIndex(text, -1) {
		phrase := spaceRunRe.ReplaceAllString(text[loc[4]:loc[1]], " ")
		n := proseCount(text[loc[4]:loc[5]])
		attributed := loc[6] >= 0
		after := strings.ToLower(spaceRunRe.ReplaceAllString(text[loc[1]:min(len(text), loc[1]+40)], " "))
		before := strings.ToLower(text[max(0, loc[4]-8):loc[4]])
		for8Knot := attributed || strings.Contains(before, "8knot") ||
			strings.HasPrefix(after, " for 8knot") || strings.HasPrefix(after, " used by 8knot") ||
			strings.HasPrefix(after, " compatible with 8knot")
		if for8Knot && n != matviews {
			out = append(out, fmt.Sprintf("%s says %q of 8Knot, but matviews.sql defines %d — the supply-chain views are not 8Knot's", path, phrase, matviews))
			continue
		}
		// "The supply-chain set — three materialized views": a count the
		// phrase gives to the supply-chain set is that set's.
		if strings.Contains(strings.ToLower(text[max(0, loc[4]-supplyChainLeadWindow):loc[4]]), "supply-chain") {
			if n != supplyChain {
				out = append(out, fmt.Sprintf("%s says %q of the supply-chain set, but supplyChainViewNames lists %d", path, phrase, supplyChain))
			}
			continue
		}
		if n != matviews && n != total {
			out = append(out, fmt.Sprintf("%s says %q but matviews.sql defines %d 8Knot materialized views and the two sets make %d — "+
				"update the doc in the same commit as the view change.", path, phrase, matviews, total))
		}
	}
	return out
}

// supplyChainCountRe reads a count of the supply-chain views ("three
// supply-chain views", "both Aveloxis-owned supply-chain materialized
// views"); supplyChainPairRe reads the word that says two ("the
// supply-chain pair", "the pair of supply-chain views"). Neither had a pin
// until round 2 of the chunk-2 review: "two views" and "the pair"
// outlived the third view (0.29.253) in the README, a guide page and two
// log lines.
var (
	supplyChainCountRe = regexp.MustCompile(`(?i)(^|[^\w.-])(` + proseCountRe + `|both)\s+(?:aveloxis-owned\s+)?supply-chain\s+(?:materiali[sz]ed\s+)?views\b`)
	supplyChainPairRe  = regexp.MustCompile(`(?i)\bsupply-chain\s+pair\b|\bpair\s+of\s+(?:aveloxis-owned\s+)?supply-chain\b`)
)

// supplyChainViewHistory is how many supply-chain views each release had,
// from the release that changed the number. A release entry of the
// upgrading guide describes its own release, so it is judged against the
// count of that release: 0.29.167's and 0.29.249's "the two supply-chain
// views" were true then. The last row must be today's count, so a view
// added without a row here fails TestSupplyChainViewHistoryEndsAtToday.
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

// upgradingGuide is the one file whose release entries are judged by
// their own release.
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
	// several comments still call the views a pair and are no one's
	// answer. The deploy ladder's notes are frozen per release, and those
	// of 0.29.60–0.29.252 rightly say two.
	goPackages := map[string]int{"cmd/aveloxis": 40, "internal/db": 120, "internal/scheduler": 20}
	for dir, minFiles := range goPackages {
		for path, src := range srctest.PackageFiles(t, dir, minFiles) {
			if strings.HasPrefix(path, frozenLadderNotes) {
				continue
			}
			sources[path] = srctest.StripGoComments(src)
		}
	}
	read, readInGo := 0, 0
	for path, text := range sources {
		n := len(supplyChainCountRe.FindAllStringIndex(text, -1))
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
	// The migrate and refresh-views help texts state the count.
	if readInGo == 0 {
		t.Errorf("no supply-chain count read in the Go sources of %v — the help text says it", goPackages)
	}
}

// frozenLadderNotes is the deploy ladder's file prefix: its per-release
// notes are frozen (cmd/aveloxis/testdata/deploy_ladder_digests.txt).
const frozenLadderNotes = "cmd/aveloxis/deploy_checklist"

// minCountPhrasesRead is the floor under which a count pin's corpus scan is
// taken as broken (each pin reads several times this many today).
const minCountPhrasesRead = 10

// supplyChainCountFindings reports each count of the supply-chain views in
// text that is not the number its context had: today's, or, inside a
// release entry of the upgrading guide, that release's.
func supplyChainCountFindings(path, text string, current int) []string {
	var out []string
	want := func(i int) (int, string) {
		if path == upgradingGuide {
			if v := releaseEntryAt(text, i); v != "" {
				return supplyChainViewsAt(v), "release " + v + " had"
			}
		}
		return current, "there are"
	}
	for _, loc := range supplyChainCountRe.FindAllStringSubmatchIndex(text, -1) {
		n := proseCount(text[loc[4]:loc[5]])
		if w, had := want(loc[4]); n != w {
			out = append(out, fmt.Sprintf("%s says %q, but %s %d supply-chain views (supplyChainViewNames)",
				path, spaceRunRe.ReplaceAllString(text[loc[4]:loc[1]], " "), had, w))
		}
	}
	for _, loc := range supplyChainPairRe.FindAllStringIndex(text, -1) {
		if w, had := want(loc[0]); w != 2 {
			out = append(out, fmt.Sprintf("%s says %q, but %s %d supply-chain views (supplyChainViewNames)",
				path, spaceRunRe.ReplaceAllString(text[loc[0]:loc[1]], " "), had, w))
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

// TestCountTripwiresCatchThePlantedPhrases: round 2 of the chunk-2 review
// planted stale counts the pins above did not see (a capital, a hard wrap,
// two spaces, "materialised", "mat views", a supply-chain count, "the
// pair"); each must be reported, and the controls must not be.
func TestCountTripwiresCatchThePlantedPhrases(t *testing.T) {
	const eightKnot, supplyChain = 20, 3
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
		{"the 22 8knot materialized views", true},
		{"the 23 8Knot materialized views", true},
		{"23 materialized views\nfor 8Knot", true},
		{"The supply-chain set — two materialized views", true},
		// Controls.
		{"Aveloxis keeps 20 materialized views.", false},
		{"Aveloxis keeps 23 Materialized\nViews.", false},
		{"Aveloxis keeps twenty-three materialised views.", false},
		{"the 20 8Knot materialized views", false},
		{"since v0.29.22 materialized views are rebuilt", false},
		{"The supply-chain set — three materialized views", false},
	} {
		if got := matviewCountFindings("planted.md", c.text, eightKnot, supplyChain); (len(got) > 0) != c.stale {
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
	} {
		if got := supplyChainCountFindings(c.path, c.text, supplyChain); (len(got) > 0) != c.stale {
			t.Errorf("supply-chain pin on %q in %s: findings %q, want stale=%v", c.text, c.path, got, c.stale)
		}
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
