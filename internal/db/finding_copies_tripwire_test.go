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

// findingCopyFuncs are the only functions of this package whose statements
// may name a finding's copy of an advisory column (summary/70, 5.9). The
// copies are dropped by a later release; a reader added before then would
// read a value the store has moved past, and would break at the drop.
var findingCopyFuncs = map[string]string{
	"InsertVulnerabilityBatch":   "the finding writer: still writes the copies, by its prefer-nonempty upsert",
	"seedAdvisoriesFromFindings": "the migrate's seed: builds the store from the copies",
	"seedOrphanAdvisories":       "the orphan pass: the same, for findings the seed's windows did not cover",
	"verifyFindingCopies":        "the proof for the drop: compares each copy with the store",
}

// findingCopyRE matches a copied column qualified by the findings row: the
// package's alias for it (v, as findingsWithAdvisorySQL has it; w in the
// seed's window source) or the table's own name, as an upsert's SET has it.
var findingCopyRE = regexp.MustCompile(`\b(?:v|w|repo_deps_vulnerabilities)\.(` + strings.Join(FindingCopyColumns, "|") + `)\b`)

// TestFindingCopiesAreReadOnlyByTheNamedFunctions. What it does not see: a
// copied column named with no qualifier, or through another alias. The
// first probe of this rule tried the unqualified form and matched output
// names in nine functions that read no copy ("AS severity", a CTE's
// column), so that form is not the predicate. Every statement of this
// package is reached by a database-tier test (skip-census counts the
// sites), so a statement that reads a copy by any spelling fails in the
// release that drops the columns, before it ships.
func TestFindingCopiesAreReadOnlyByTheNamedFunctions(t *testing.T) {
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
	examined, found := 0, map[string]bool{}
	for name, part := range funcs {
		sql := sqlOf(part, values)
		if !strings.Contains(sql, "repo_deps_vulnerabilities") {
			continue
		}
		examined++
		cols := map[string]bool{}
		for _, m := range findingCopyRE.FindAllStringSubmatch(sql, -1) {
			cols[m[1]] = true
		}
		if len(cols) == 0 {
			continue
		}
		found[name] = true
		if _, ok := findingCopyFuncs[name]; !ok {
			list := make([]string, 0, len(cols))
			for c := range cols {
				list = append(list, c)
			}
			sort.Strings(list)
			t.Errorf("%s names a finding's copy of %v: read it from the advisory (findingsWithAdvisorySQL, alias a). The copies are dropped by a later release", name, list)
		}
	}
	// Guard the denominator: the functions whose statements name the
	// findings table at all.
	srctest.MinCount(t, "functions whose statements name repo_deps_vulnerabilities", examined, 30)
	for name := range findingCopyFuncs {
		if !found[name] {
			t.Errorf("%s is listed and no longer names a copy: remove it from findingCopyFuncs", name)
		}
	}
	// The predicate sees each spelling, and not the advisory's own columns.
	for _, s := range []string{"SELECT v.summary FROM", "SET cve_id = COALESCE(repo_deps_vulnerabilities.cve_id, '')", "w.vuln_references"} {
		if !findingCopyRE.MatchString(s) {
			t.Errorf("the predicate does not see %q", s)
		}
	}
	for _, s := range []string{"a.summary", "EXCLUDED.severity", "v.fixed_version", "v.source_marks", "lv.summary"} {
		if findingCopyRE.MatchString(s) {
			t.Errorf("the predicate matches %q, which is not a finding's copy", s)
		}
	}
}
