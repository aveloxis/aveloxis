// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// advisoryWriterFuncs are the functions of this package whose statements
// name an advisory column (as a.<column>, over the advisories table) and
// that are NOT readers of what a page shows: the store's own writers and
// the migrate. Every other function whose statements read the advisories
// table is taken for a reader. Each entry must still exist and still name
// an advisory column, or it is stale.
var advisoryWriterFuncs = map[string]string{
	"upsertOneAdvisory":          "the writer: its read of the row it replaces, and the owed stamp's comparison",
	"UpdateCVSSScoreForVector":   "the rescore: its selection of the advisories to change",
	"seedAdvisoriesFromFindings": "the migrate's seed",
	"seedOrphanAdvisories":       "the migrate's orphan pass",
	// Not writers: readers behind routes that are NOT cached (0.29.247), so
	// what they name need not owe a stamp.
	"GetAdvisoryText":      "the uncached per-advisory full-text route",
	"GetRepoExploitScores": "the uncached per-repository scores route",
}

// TestEveryAdvisoryColumnACachedReaderNamesIsDisplayed derives the set of
// advisory columns the readers name from the readers' own statements and
// requires each to be part of advisoryDisplayedSQL, the value whose change
// owes a stamp (summary/70, 5.3: the set is derived, not kept as a list).
// A reader that starts to show another advisory column fails here until a
// change to that column owes a stamp; otherwise its cached pages would
// never follow the column.
func TestEveryAdvisoryColumnACachedReaderNamesIsDisplayed(t *testing.T) {
	schema := srctest.Read(t, "internal/db/schema.sql")
	start := strings.Index(schema, "CREATE TABLE IF NOT EXISTS aveloxis_data.advisories (")
	if start < 0 {
		t.Fatal("the advisories table is not in schema.sql")
	}
	body := schema[start:]
	body = body[:strings.Index(body, "\n);")]
	columns := map[string]bool{}
	for _, m := range regexp.MustCompile(`(?m)^\s{4}([a-z_]+)\s+[A-Z]`).FindAllStringSubmatch(body, -1) {
		columns[m[1]] = true
	}
	srctest.MinCount(t, "columns of the advisories table", len(columns), 15)

	aCol := regexp.MustCompile(`\ba\.([a-z_]+)\b`)
	named := func(text string) map[string]bool {
		out := map[string]bool{}
		for _, m := range aCol.FindAllStringSubmatch(text, -1) {
			if columns[m[1]] {
				out[m[1]] = true
			}
		}
		return out
	}

	values, funcs := map[string]string{}, map[string]string{}
	for _, src := range srctest.PackageFiles(t, "internal/db", 20) {
		stripped := srctest.StripGoComments(src)
		for name, value := range srctest.PackageValues(t, stripped) {
			values[name] = value
		}
		for name, part := range srctest.FuncParts(t, stripped) {
			if name != srctest.PackageLevel {
				funcs[name] += part
			}
		}
	}
	displayed := named(values["advisoryVariantSQL"] + values["advisoryDisplayedSQL"])
	srctest.MinCount(t, "advisory columns in the displayed value", len(displayed), 8)

	// A function's statements, followed through the constants it names
	// (as the writer registry reads them), count when they read the
	// advisories table; a.<column> elsewhere is another table's alias.
	statements := func(fn string) string {
		sql := sqlOf(funcs[fn], values)
		if !strings.Contains(sql, "aveloxis_data.advisories") {
			return ""
		}
		return sql
	}
	for name, why := range advisoryWriterFuncs {
		if len(named(statements(name))) == 0 {
			t.Errorf("advisoryWriterFuncs lists %s (%s), which no longer exists or names no advisory column: remove it", name, why)
		}
	}
	read := map[string][]string{}
	readers := 0
	for name := range funcs {
		if _, writer := advisoryWriterFuncs[name]; writer {
			continue
		}
		cols := named(statements(name))
		if len(cols) > 0 {
			readers++
		}
		for col := range cols {
			read[col] = append(read[col], name)
		}
	}
	srctest.MinCount(t, "functions whose statements read advisory columns", readers, 5)
	// Guard the denominator: the readers name at least the severity, the
	// score, the vector, the summary, the details, the CVE, the source and
	// the references.
	srctest.MinCount(t, "advisory columns the readers name", len(read), 8)
	for col, by := range read {
		if col == "vuln_id" {
			continue // the join key: an advisory's identifier does not change
		}
		if !displayed[col] {
			sort.Strings(by)
			t.Errorf("advisories.%s is named by %v and is not part of advisoryDisplayedSQL: a change to it would owe no stamp, and cached pages would never follow it. Add it there (or, if %s is a writer and not a reader, to advisoryWriterFuncs with the reason)",
				col, by, by[0])
		}
	}
}

// decidedAskedAtFuncs are the functions whose statements name
// repo_deps_vulnerabilities.decided_asked_at: the finding writers, the
// close, and the two reads linking decides with. None is a cached reader.
var decidedAskedAtFuncs = map[string]string{
	"InsertVulnerabilityBatch":         "the finding writer: sets it, and refuses an older answer by it",
	"MarkStaleVulnerabilitiesResolved": "the close: sets it, and refuses an older answer by it",
	"ConfirmFindings":                  "the re-link's confirmation: moves it and nothing else",
	"GetOpenVulnerabilityFindings":     "linking's read of the open findings, before it writes",
	"GetFindingsDecidedAfter":          "linking's read of which answers a newer one overtook",
	"migrateStage10RecentReleases":     "the migrate step that adds the column",
	"packageCloseRowsStatement":        "the package profile's time to close (0.29.254): the same expression as the cached list's, on closed rows only; the profile is behind the 60-second response cache alone",
	"GetRepoVulnerabilities":           "the cached list: only whether it is EMPTY, and only on a closed row (closed before reasons were recorded); checked below",
}

// TestDecidedAskedAtIsInNoCachedAnswer: a re-link's confirmation moves
// decided_asked_at and stamps no cache state (ConfirmFindings is classified
// "unread" in the writer registry). That is right only while no reader
// that feeds a cached answer names the column. Every function whose
// statements name it is listed above with what it is; a new one fails here
// until it is reviewed, and a reader of a cached answer may never join the
// list without ConfirmFindings stamping.
func TestDecidedAskedAtIsInNoCachedAnswer(t *testing.T) {
	values, funcs := map[string]string{}, map[string]string{}
	for _, src := range srctest.PackageFiles(t, "internal/db", 20) {
		stripped := srctest.StripGoComments(src)
		for name, value := range srctest.PackageValues(t, stripped) {
			values[name] = value
		}
		for name, part := range srctest.FuncParts(t, stripped) {
			if name != srctest.PackageLevel {
				funcs[name] += part
			}
		}
	}
	srctest.MinCount(t, "functions of internal/db", len(funcs), 500)
	found := map[string]bool{}
	for name := range funcs {
		if strings.Contains(sqlOf(funcs[name], values), "decided_asked_at") {
			found[name] = true
			if _, ok := decidedAskedAtFuncs[name]; !ok {
				t.Errorf("%s names decided_asked_at and is not in decidedAskedAtFuncs: if it feeds a cached answer, ConfirmFindings must stamp the repository; otherwise list it with what it is", name)
			}
		}
	}
	for name, why := range decidedAskedAtFuncs {
		if !found[name] {
			t.Errorf("decidedAskedAtFuncs lists %s (%s), which no longer names the column: remove it", name, why)
		}
	}
	// The list reader behind the cached vulnerability answer names it in
	// one expression only: its emptiness on a CLOSED row. ConfirmFindings
	// moves the column on open rows alone (it filters resolved_at IS
	// NULL), so that expression cannot change under a confirmation.
	list := sqlOf(funcs["GetRepoVulnerabilities"], values)
	const onlyUse = "v.resolved_at IS NOT NULL AND v.decided_asked_at IS NULL"
	if n := strings.Count(list, "decided_asked_at"); n != 1 || !strings.Contains(list, onlyUse) {
		t.Errorf("GetRepoVulnerabilities names decided_asked_at %d time(s); the one use allowed is %q: any other would show a value a confirmation moves without a stamp", n, onlyUse)
	}
	if !strings.Contains(sqlOf(funcs["ConfirmFindings"], values), "v.resolved_at IS NULL") {
		t.Error("ConfirmFindings no longer limits itself to open findings: the cached list's use of decided_asked_at on closed rows would then need a stamp")
	}
}
