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
