// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The check against stored rows: one finding per outcome, read back
// through the real statement, the history included.
func TestVerifyFindingCopies(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	repoID := seedFixture(t, store, "AVF-")
	row := func(id string) *model.VulnerabilityRow {
		return &model.VulnerabilityRow{VulnID: id, PackageName: "p", PackagePurl: "pkg:npm/" + strings.ToLower(id) + "@1.0.0", Ecosystem: "npm"}
	}
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{
		row("AVF-EQUAL"), row("AVF-EMPTY"), row("AVF-EXPLAINED"), row("AVF-FAIL")}); err != nil {
		t.Fatal(err)
	}
	// The store says one thing about all four.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET summary = 'now', severity = 'HIGH', cvss_score = 7.5,
		cvss_vector = 'V', cve_id = 'CVE-2098-0001', source = 'osv.dev', details = 'd',
		vuln_references = '[{"url":"https://x"}]'::jsonb WHERE vuln_id LIKE 'AVF-%'`)
	copyOf := func(id, summary, severity string) {
		t.Helper()
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET summary = $2, severity = $3,
			cvss_score = CASE WHEN $2 = '' THEN 0 ELSE 7.5 END, cvss_vector = CASE WHEN $2 = '' THEN '' ELSE 'V' END,
			cve_id = CASE WHEN $2 = '' THEN '' ELSE 'CVE-2098-0001' END, source = CASE WHEN $2 = '' THEN '' ELSE 'osv.dev' END,
			details = CASE WHEN $2 = '' THEN '' ELSE 'd' END, aliases = '{}',
			vuln_references = CASE WHEN $2 = '' THEN '[]'::jsonb ELSE '[{"url":"https://x"}]'::jsonb END
			WHERE repo_id = $4 AND vuln_id = $1`, id, summary, severity, repoID)
	}
	copyOf("AVF-EQUAL", "now", "HIGH")
	copyOf("AVF-EMPTY", "", "UNKNOWN")
	copyOf("AVF-EXPLAINED", "before", "HIGH")
	copyOf("AVF-FAIL", "from nowhere", "HIGH")
	// An earlier form of two advisories said "before"; only one of them is
	// the advisory of the finding that says so.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisory_history (vuln_id, variant, variant_digest)
		SELECT x, v, md5(v::text) FROM (VALUES ('AVF-EXPLAINED'), ('AVF-EQUAL')) AS ids(x),
		     (SELECT jsonb_build_object('summary', 'before', 'severity', 'HIGH') AS v) AS f
		ON CONFLICT (vuln_id, variant_digest) DO NOTHING`)

	rep, err := store.verifyFindingCopies(ctx, []int64{repoID})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Findings != 4 || rep.NoAdvisory != 0 {
		t.Fatalf("%d findings, %d without an advisory; want 4 and 0", rep.Findings, rep.NoAdvisory)
	}
	s := rep.Outcomes["summary"]
	if s[CopyEqual] != 1 || s[CopyEmpty] != 1 || s[CopyExplained] != 1 || s[CopyFail] != 1 {
		t.Errorf("summary outcomes %v; want one of each", s)
	}
	// Every other column: the empty copy is empty, the other three equal.
	for _, col := range FindingCopyColumns {
		if col == "summary" {
			continue
		}
		o := rep.Outcomes[col]
		wantEmpty := int64(1)
		if col == "aliases" {
			wantEmpty = 4 // no copy carries any
		}
		if o[CopyEmpty] != wantEmpty || o[CopyEqual] != 4-wantEmpty || o[CopyFail] != 0 || o[CopyExplained] != 0 {
			t.Errorf("%s outcomes %v; want %d empty and the rest equal", col, o, wantEmpty)
		}
	}
	if rep.Fails() != 1 || len(rep.FailSamples) != 1 || !strings.HasSuffix(rep.FailSamples[0], "/AVF-FAIL summary") {
		t.Errorf("fails %d, named %v; want the one finding and column", rep.Fails(), rep.FailSamples)
	}
	// As the battery reports it.
	res := findingCopiesResult(rep)
	if res.Severity != "WARN" || !strings.Contains(res.Detail, "AVF-FAIL summary") || !strings.Contains(res.Detail, "summary: 1 empty, 1 equal, 1 explained, 1 fail") {
		t.Errorf("battery result: %+v", res)
	}
	// With the stray value gone the proof holds.
	copyOf("AVF-FAIL", "now", "HIGH")
	rep, err = store.verifyFindingCopies(ctx, []int64{repoID})
	if err != nil {
		t.Fatal(err)
	}
	if res := findingCopiesResult(rep); res.Severity != "OK" || rep.Fails() != 0 {
		t.Errorf("after the repair: %+v", res)
	}
	// The whole-table form runs (other tests' findings are in it, so only
	// that it reads and counts at least these).
	if all, err := store.VerifyFindingCopies(ctx); err != nil || all.Findings < 4 {
		t.Errorf("whole-table run: %d findings, %v", all.Findings, err)
	}
}
