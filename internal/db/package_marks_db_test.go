// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// 0.29.249 (summary/70, 8.5): the two marks on a package ("malicious
// present", "advisories exploited"), the highest exploit probability, and
// the two sort keys that use them. The marks are the only figures that
// look at findings on dependencies with no declared version; every other
// figure of the row stays on findings at a known version, and must not
// move when versionless findings of the package exist.

import (
	"context"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

func TestPackageMarksAndProbability(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	clean := func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'PMK-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'PMK-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisory_scores WHERE source_id LIKE 'CVE-2096-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE 'PMK-%'`)
	}
	clean()
	t.Cleanup(clean)
	r1 := relinkRepo(t, store, "pmk-one", true)
	r2 := relinkRepo(t, store, "pmk-two", true)
	r3 := relinkRepo(t, store, "pmk-three", true)
	known := func(id, pkg string) *model.VulnerabilityRow {
		return &model.VulnerabilityRow{VulnID: id, PackageName: pkg, PackagePurl: "pkg:npm/" + pkg + "@1.0.0", Ecosystem: "npm",
			Severity: "HIGH", Summary: "s", DependencyKind: "direct", VersionResolution: "locked"}
	}
	loose := func(id, pkg string) *model.VulnerabilityRow {
		return &model.VulnerabilityRow{VulnID: id, PackageName: pkg, PackagePurl: "pkg:npm/" + pkg, Ecosystem: "npm",
			Severity: "HIGH", Summary: "s", DependencyKind: "direct", VersionResolution: "unpinned"}
	}
	insert := func(repoID int64, rows ...*model.VulnerabilityRow) {
		t.Helper()
		if err := store.InsertVulnerabilityBatch(ctx, repoID, rows); err != nil {
			t.Fatal(err)
		}
	}
	// pmk-mal: malicious at a known version in r1; in r2 both at a known
	// version and versionless (counted at a known version only); in r3
	// versionless only.
	insert(r1, known("PMK-MAL", "pmk-mal"), known("PMK-PLAIN", "pmk-mal"))
	insert(r2, known("PMK-MAL", "pmk-mal"), loose("PMK-MAL", "pmk-mal"))
	insert(r3, loose("PMK-MAL", "pmk-mal"), known("PMK-PLAIN", "pmk-mal"))
	// pmk-ex: exploited at a known version in r1, and declared loosely in
	// r2 with the exploited advisory.
	insert(r1, known("PMK-EX", "pmk-ex"))
	insert(r2, loose("PMK-EX", "pmk-ex"), known("PMK-PLAIN2", "pmk-ex"))
	// pmk-plain: nothing flagged; its only high probability is on a
	// versionless finding, which gives it no probability.
	insert(r1, known("PMK-PLAIN3", "pmk-plain"), loose("PMK-SCORED-LOOSE", "pmk-plain"))
	// pmk-scored: a probability at a known version.
	insert(r1, known("PMK-SCORED", "pmk-scored"))
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET malicious = TRUE WHERE vuln_id = 'PMK-MAL'`)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET exploited = TRUE, exploited_sources = '{kev}' WHERE vuln_id = 'PMK-EX'`)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisory_aliases (vuln_id, alias, ordinal) VALUES
		('PMK-SCORED', 'CVE-2096-0001', 0), ('PMK-SCORED', 'CVE-2096-0002', 1), ('PMK-SCORED-LOOSE', 'CVE-2096-0003', 0)
		ON CONFLICT (vuln_id, alias) DO NOTHING`)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisory_scores (source_id, score, percentile, score_date) VALUES
		('CVE-2096-0001', 0.153, 0.92, '2026-11-28'), ('CVE-2096-0002', 0.4, 0.97, '2026-11-28'), ('CVE-2096-0003', 0.99, 0.999, '2026-11-28')
		ON CONFLICT (source_id) DO NOTHING`)

	cohort := []int64{r1, r2, r3}
	get := func(name string) *PackageExposure {
		t.Helper()
		e, ok, err := store.GetPackageExposure(ctx, "npm", name, cohort)
		if err != nil || !ok {
			t.Fatalf("package %s: found %v, err %v", name, ok, err)
		}
		return e
	}
	mal := get("pmk-mal")
	if mal.MaliciousRepos != 2 || mal.MaliciousReposUndetermined != 1 || mal.ExploitedRepos != 0 || mal.ExploitedReposUndetermined != 0 {
		t.Errorf("pmk-mal marks: %d known, %d undetermined malicious; %d, %d exploited; want 2, 1, 0, 0 (a repository flagged both ways counts at a known version only)",
			mal.MaliciousRepos, mal.MaliciousReposUndetermined, mal.ExploitedRepos, mal.ExploitedReposUndetermined)
	}
	// No existing figure moves for the versionless findings: three
	// repositories, four findings at a known version, two advisories.
	if mal.CohortRepos != 3 || mal.Findings != 4 || mal.FindingsUnresolved != 4 || mal.Advisories != 2 {
		t.Errorf("pmk-mal existing figures: repos %d, findings %d, unresolved %d, advisories %d; want 3, 4, 4, 2 (versionless findings are in the marks alone)",
			mal.CohortRepos, mal.Findings, mal.FindingsUnresolved, mal.Advisories)
	}
	ex := get("pmk-ex")
	if ex.ExploitedRepos != 1 || ex.ExploitedReposUndetermined != 1 || ex.MaliciousRepos != 0 {
		t.Errorf("pmk-ex marks: exploited %d known, %d undetermined; want 1 and 1", ex.ExploitedRepos, ex.ExploitedReposUndetermined)
	}
	plain := get("pmk-plain")
	if plain.TopProbability != nil {
		t.Errorf("pmk-plain has probability %v: its only score is on a versionless finding", *plain.TopProbability)
	}
	scored := get("pmk-scored")
	if scored.TopProbability == nil || *scored.TopProbability != 0.4 || scored.TopProbabilityCVE != "CVE-2096-0002" ||
		scored.TopProbabilityPercentile == nil || *scored.TopProbabilityPercentile != 0.97 ||
		scored.TopProbabilityDate == nil || !scored.TopProbabilityDate.Equal(time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("pmk-scored probability: %+v; want the highest of its advisory's CVEs (0.4, CVE-2096-0002), its percentile and the score's date", scored)
	}

	order := func(sort string) []string {
		t.Helper()
		page, err := store.ListPackageExposure(ctx, PackageExposureQuery{RepoIDs: cohort, Sort: sort, Search: "pmk-", Limit: 50})
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, r := range page.Rows {
			names = append(names, r.PackageName)
		}
		return names
	}
	// exploited: malicious at a known version first, then exploited at a
	// known version, then the rest in the default order.
	if got := order("exploited"); len(got) != 4 || got[0] != "pmk-mal" || got[1] != "pmk-ex" {
		t.Errorf("sort=exploited: %v, want pmk-mal, pmk-ex, then the unflagged ones", got)
	}
	// probability: the scored package first; a package with no score last.
	if got := order("probability"); len(got) != 4 || got[0] != "pmk-scored" {
		t.Errorf("sort=probability: %v, want pmk-scored first: a score on a versionless finding does not outrank it", got)
	}
}
