// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// 0.29.239 (summary/70, 5.2): every reader takes an advisory's displayed
// values from the advisory store, through the finding's reference, and no
// longer from the copy on the finding. The fixtures here make the two
// DISAGREE, which a migrated database's rows do whenever a copy is a stub
// (its detail fetch failed) or is older than the stored record.

import (
	"context"
	"strings"
	"testing"
	"time"
)

// readerFixture: one repository with two findings whose copies say LOW and
// nothing, for advisories the store holds as CRITICAL with full text.
func readerFixture(t *testing.T, store *PostgresStore, prefix string) int64 {
	t.Helper()
	ctx := context.Background()
	repoID := seedFixture(t, store, prefix)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.collection_queue (repo_id, status, priority, due_at)
		VALUES ($1, 'queued', 0, NOW()) ON CONFLICT (repo_id) DO NOTHING`, repoID)
	long := strings.Repeat("x", 2500)
	a := advFull(prefix+"A", "store summary A", "2026-01-01T00:00:00Z")
	a.Severity, a.CVSSScore, a.CVSSVector, a.Details = "CRITICAL", 9.8, "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H", long
	a.Aliases, a.CVEID = []string{"PYSEC-" + prefix + "A", "CVE-2099-0001"}, "CVE-2099-0001"
	b := advFull(prefix+"B", "store summary B", "2026-01-01T00:00:00Z")
	b.Severity, b.CVSSScore, b.CVSSVector = "LOW", 9.1, "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:N"
	advUpsert(t, store, nil, a, b)
	// The copies: A's says LOW with another summary; B's is a stub copy.
	mustExecRetry(ctx, t, store, `
		INSERT INTO aveloxis_data.repo_deps_vulnerabilities
			(repo_id, vuln_id, package_name, package_purl, ecosystem, severity, cvss_score, cvss_vector, summary, details, cve_id,
			 source, aliases, dependency_kind, version_resolution, first_detected_at, last_seen_at)
		VALUES ($1, $2, 'pkga', 'pkg:npm/pkga@1.0.0', 'npm', 'LOW', 1.0, 'CVSS:3.1/copy', 'copy summary A', 'copy details', 'CVE-COPY',
		        'copy-source', '{CVE-COPY}', 'direct', 'exact', NOW(), NOW()),
		       ($1, $3, 'pkgb', 'pkg:npm/pkgb@1.0.0', 'npm', 'UNKNOWN', 0, '', '', '', '',
		        '', '{}', 'direct', 'exact', NOW(), NOW())`, repoID, prefix+"A", prefix+"B")
	return repoID
}

func TestTheFindingListReadsTheAdvisoryStore(t *testing.T) {
	store := openTestStore(t)
	repoID := readerFixture(t, store, "RDL-")
	rows, err := store.GetRepoVulnerabilities(context.Background(), repoID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("%d rows; want 2", len(rows))
	}
	// The order is by the ADVISORY's severity and score: A (CRITICAL)
	// first, though its copy says LOW.
	a, b := rows[0], rows[1]
	if a.VulnID != "RDL-A" {
		t.Fatalf("first row is %s; the list sorts by the advisory's severity, and A is CRITICAL in the store", a.VulnID)
	}
	if a.Severity != "CRITICAL" || a.CVSSScore != 9.8 || a.Summary != "store summary A" || a.CVEID != "CVE-2099-0001" ||
		a.Source != "osv.dev" || !strings.HasPrefix(a.CVSSVector, "CVSS:3.1/AV:N") {
		t.Errorf("A = %+v; want the advisory's values, not the copy's", *a)
	}
	if strings.Join(a.Aliases, ",") != "PYSEC-RDL-A,CVE-2099-0001" {
		t.Errorf("A's aliases = %v; want the advisory's, in the record's order", a.Aliases)
	}
	if want := strings.Repeat("x", 2000) + "..."; a.Details != want {
		t.Errorf("A's details are %d bytes ending %q; want the excerpt, cut at 2,000 bytes with its suffix", len(a.Details), a.Details[max(0, len(a.Details)-5):])
	}
	if !strings.Contains(string(a.ReferencesJSON), "example.invalid/RDL-A") {
		t.Errorf("A's references = %s; want the advisory's", a.ReferencesJSON)
	}
	if b.Severity != "LOW" || b.Summary != "store summary B" || len(b.Aliases) != 2 || b.Details != "details of store summary B" {
		t.Errorf("B = %+v; its copy is a stub, and the advisory's values are shown", *b)
	}
	// The finding's own columns are the finding's.
	if a.PackagePurl != "pkg:npm/pkga@1.0.0" || a.DependencyKind != "direct" || a.VersionResolution != "exact" || a.FirstDetectedAt.IsZero() {
		t.Errorf("A's finding columns: %+v", *a)
	}
}

// The counts' "critical" reads the advisory: A is CRITICAL by label, B by
// score (9.1 with the label LOW); both copies say otherwise.
func TestTheCountsReadTheAdvisoryStore(t *testing.T) {
	store := openTestStore(t)
	repoID := readerFixture(t, store, "RDC-")
	ctx := context.Background()
	c, err := store.CountRepoVulnerabilityClasses(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	if c.Exposure != 2 || c.Critical != 2 {
		t.Errorf("classes = %+v; want 2 exposure, 2 critical (by the advisory's label and score)", c)
	}
	batch, err := store.GetRepoStatsBatch(ctx, []int64{repoID})
	if err != nil {
		t.Fatal(err)
	}
	if st := batch[repoID]; st == nil || st.Vulnerabilities != 2 || st.CriticalVulns != 2 {
		t.Errorf("batch statistics = %+v; want 2 and 2, as the single count", st)
	}
}

func TestTheDigestReadsTheAdvisoryStore(t *testing.T) {
	store := openTestStore(t)
	repoID := readerFixture(t, store, "RDD-")
	items, err := store.GetNewVulnerabilityFindings(context.Background(), time.Now().Add(-time.Hour), time.Now().Add(time.Hour), "CRITICAL", true, true)
	if err != nil {
		t.Fatal(err)
	}
	var mine []VulnDigestItem
	for _, it := range items {
		if it.RepoID == repoID {
			mine = append(mine, it)
		}
	}
	if len(mine) != 1 || mine[0].VulnID != "RDD-A" || mine[0].Severity != "CRITICAL" || mine[0].Summary != "store summary A" {
		t.Errorf("digest items at the CRITICAL floor = %+v; want A alone, with the advisory's severity and summary (its copy says LOW)", mine)
	}
}

func TestThePackageViewsReadTheAdvisoryStore(t *testing.T) {
	store := openTestStore(t)
	repoID := readerFixture(t, store, "RDP-")
	ctx := context.Background()
	advs, err := store.GetPackageAdvisories(ctx, "npm", "pkga", []int64{repoID})
	if err != nil {
		t.Fatal(err)
	}
	if len(advs) != 1 || advs[0].Severity != "CRITICAL" || advs[0].CVEID != "CVE-2099-0001" || advs[0].MaxCVSS != 9.8 {
		t.Errorf("package advisories of pkga = %+v; want the advisory's severity, CVE and score", advs)
	}
}

// The rescore is one pass over the advisory store: a score that no longer
// matches its vector is recomputed there, the form it replaces is kept,
// and a stamp is owed for the holders' cached pages.
func TestTheRescoreWritesTheAdvisoryStore(t *testing.T) {
	store := openTestStore(t)
	readerFixture(t, store, "RDR-")
	owedCleanup(t, store, "RDR-")
	ctx := context.Background()
	const vector = "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:N"
	vectors, err := store.ListDistinctVulnVectors(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found, copyVector := false, false
	for _, v := range vectors {
		found = found || v == vector
		copyVector = copyVector || v == "CVSS:3.1/copy"
	}
	if !found || copyVector {
		t.Fatalf("distinct vectors: has the advisory's %v, has the copy's %v; want the advisory store's vectors only", found, copyVector)
	}
	n, err := store.UpdateCVSSScoreForVector(ctx, vector, 5.5)
	if err != nil || n != 1 {
		t.Fatalf("rescoring B's vector: %d rows, %v; want 1 advisory", n, err)
	}
	var score float64
	var owed int
	if err := store.pool.QueryRow(ctx, `SELECT a.cvss_score,
		(SELECT count(*) FROM aveloxis_ops.advisory_owed o WHERE o.vuln_id = a.vuln_id AND o.kind = 'stamp')
		FROM aveloxis_data.advisories a WHERE a.vuln_id = 'RDR-B'`).Scan(&score, &owed); err != nil {
		t.Fatal(err)
	}
	if score != 5.5 {
		t.Errorf("the advisory's score is %v; want 5.5", score)
	}
	// The holders' pages are replaced by the settler, from an owed row.
	if owed != 1 {
		t.Errorf("the rescore owes %d stamps for the advisory; want 1", owed)
	}
	var oldScore float64
	if err := store.pool.QueryRow(ctx, `SELECT (variant->>'cvss_score')::float8 FROM aveloxis_data.advisory_history
		WHERE vuln_id = 'RDR-B'`).Scan(&oldScore); err != nil || oldScore != 9.1 {
		t.Errorf("the replaced form in the history: score %v, %v; want 9.1", oldScore, err)
	}
	// Idempotent: the same score again writes nothing.
	if n, err := store.UpdateCVSSScoreForVector(ctx, vector, 5.5); err != nil || n != 0 {
		t.Errorf("the same rescore again: %d rows, %v; want 0", n, err)
	}
}
