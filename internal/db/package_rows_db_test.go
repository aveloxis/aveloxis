// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// 0.29.252 (summary/70, 8.5): a package flagged only on dependencies with
// no determined version is listed, with nothing where it has no figure;
// repositories exposed now by evidence grade; the second lead, the most
// urgent current advisory by tier; and each lead's publication date and
// earliest detection.

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

func TestPackageRowsGradesAndSecondLead(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	clean := func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'PRW-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'PRW-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE 'PRW-%'`)
	}
	clean()
	t.Cleanup(clean)
	r1 := relinkRepo(t, store, "prw-one", true)
	r2 := relinkRepo(t, store, "prw-two", true)
	r3 := relinkRepo(t, store, "prw-three", true)
	row := func(id, pkg, resolution, fixed string) *model.VulnerabilityRow {
		purl := "pkg:npm/" + pkg + "@1.0.0"
		if resolution == "unpinned" {
			purl = "pkg:npm/" + pkg
		}
		return &model.VulnerabilityRow{VulnID: id, PackageName: pkg, PackagePurl: purl, Ecosystem: "npm", Severity: "HIGH",
			Summary: "s", DependencyKind: "direct", VersionResolution: resolution, FixedVersion: fixed}
	}
	insert := func(repoID int64, rows ...*model.VulnerabilityRow) {
		t.Helper()
		if err := store.InsertVulnerabilityBatch(ctx, repoID, rows); err != nil {
			t.Fatal(err)
		}
	}
	// prw-loose: its only findings are versionless and malicious.
	insert(r1, row("PRW-MAL", "prw-loose", "unpinned", ""))
	insert(r2, row("PRW-MAL", "prw-loose", "unpinned", ""))
	// prw-wide: WIDE is held by three repositories and has no fix; URGENT
	// by one and is exploited. r1 holds it locked and at a range floor;
	// r2 at a range floor; r3 on a row written before the resolution was
	// stored.
	insert(r1, row("PRW-WIDE", "prw-wide", "locked", ""), row("PRW-URGENT", "prw-wide", "range-floor", "2.0.0"))
	insert(r2, row("PRW-WIDE", "prw-wide", "bounded-range", ""))
	insert(r3, row("PRW-WIDE", "prw-wide", "", ""))
	// A versionless finding of prw-wide: in no grade and no lead.
	insert(r3, row("PRW-LOOSE-EX", "prw-wide", "unpinned", ""))
	published := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET malicious = TRUE WHERE vuln_id = 'PRW-MAL'`)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET exploited = TRUE, exploited_sources = '{kev}', published_at = $1
		WHERE vuln_id IN ('PRW-URGENT', 'PRW-LOOSE-EX')`, published)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET published_at = $1 WHERE vuln_id = 'PRW-WIDE'`, published.AddDate(0, 1, 0))
	detected := time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET first_detected_at = $1
		WHERE vuln_id = 'PRW-WIDE' AND repo_id = $2`, detected, r2)

	cohort := []int64{r1, r2, r3}
	check := func(label string, loose, wide *PackageExposure) {
		t.Helper()
		// The versionless-only package: listed, marked, and nothing where
		// it has no figure.
		if loose.MaliciousReposUndetermined != 2 || loose.MaliciousRepos != 0 {
			t.Errorf("%s: prw-loose marks %d known, %d undetermined; want 0 and 2", label, loose.MaliciousRepos, loose.MaliciousReposUndetermined)
		}
		if loose.CohortRepos != 0 || loose.Findings != 0 || loose.FindingsUnresolved != 0 || loose.Advisories != 0 || loose.ReposUnresolved != 0 {
			t.Errorf("%s: prw-loose counts %+v; want every count of the population at 0", label, loose)
		}
		if loose.PctUnresolved != nil || loose.PctTransitive != nil || loose.MedianDaysOpen != nil || loose.WorstSeverity != nil ||
			loose.MaxCVSS != nil || loose.ModalVersionSharePct != nil {
			t.Errorf("%s: prw-loose shares, median, severity, score: %v %v %v %v %v %v; want all nil (not applicable, never 0 or UNKNOWN)", label,
				loose.PctUnresolved, loose.PctTransitive, loose.MedianDaysOpen, loose.WorstSeverity, loose.MaxCVSS, loose.ModalVersionSharePct)
		}
		if loose.UrgentAdvisory != "" || loose.LeadAdvisory != "" {
			t.Errorf("%s: prw-loose has a lead (%q, %q): leads are over findings at a known version", label, loose.LeadAdvisory, loose.UrgentAdvisory)
		}
		// A package with findings keeps its figures as values.
		if wide.PctUnresolved == nil || *wide.PctUnresolved != 100 || wide.WorstSeverity == nil || *wide.WorstSeverity != "HIGH" || wide.MaxCVSS == nil {
			t.Errorf("%s: prw-wide shares and severity: %v %v %v", label, wide.PctUnresolved, wide.WorstSeverity, wide.MaxCVSS)
		}
		// Grades: a repository is counted under each grade it has a
		// current finding at (r1 under two), so they do not sum to the 3
		// repositories.
		if wide.ExposedInUse != 1 || wide.ExposedLowestAllowed != 2 || wide.ExposedFloatingRef != 0 || wide.ExposedNotClassified != 1 || wide.ReposUnresolved != 3 {
			t.Errorf("%s: prw-wide grades in_use %d, lowest_allowed %d, floating_ref %d, not_classified %d over %d repositories; want 1, 2, 0, 1 over 3",
				label, wide.ExposedInUse, wide.ExposedLowestAllowed, wide.ExposedFloatingRef, wide.ExposedNotClassified, wide.ReposUnresolved)
		}
		// The existing lead is the widest; the second lead the most
		// urgent by tier. The versionless exploited finding is neither.
		if wide.LeadAdvisory != "PRW-WIDE" || wide.LeadAdvisoryRepos != 3 {
			t.Errorf("%s: lead %q over %d", label, wide.LeadAdvisory, wide.LeadAdvisoryRepos)
		}
		if wide.UrgentAdvisory != "PRW-URGENT" || wide.UrgentTier != string(vulnclass.TierExploited) || wide.UrgentAdvisoryRepos != 1 || wide.UrgentFixedVersion != "2.0.0" || wide.UrgentSeverity != "HIGH" {
			t.Errorf("%s: second lead %q tier %q repos %d fix %q severity %q; want PRW-URGENT, exploited, 1, 2.0.0, HIGH", label,
				wide.UrgentAdvisory, wide.UrgentTier, wide.UrgentAdvisoryRepos, wide.UrgentFixedVersion, wide.UrgentSeverity)
		}
		if wide.UrgentPublishedAt == nil || !wide.UrgentPublishedAt.Equal(published) || wide.LeadPublishedAt == nil || !wide.LeadPublishedAt.Equal(published.AddDate(0, 1, 0)) {
			t.Errorf("%s: publication dates lead %v, second %v", label, wide.LeadPublishedAt, wide.UrgentPublishedAt)
		}
		if wide.LeadFirstDetected == nil || !wide.LeadFirstDetected.Equal(detected) || wide.UrgentFirstDetected == nil {
			t.Errorf("%s: earliest detection lead %v (want %v), second %v", label, wide.LeadFirstDetected, detected, wide.UrgentFirstDetected)
		}
	}
	get := func(name string, repoIDs []int64) *PackageExposure {
		t.Helper()
		// The second value says whether the answer was computed live: a
		// cohort's is, the fleet's is read from the view.
		e, live, err := store.GetPackageExposure(ctx, "npm", name, repoIDs)
		if err != nil || live != (repoIDs != nil) {
			t.Fatalf("package %s: live %v, err %v", name, live, err)
		}
		return e
	}
	check("cohort", get("prw-loose", cohort), get("prw-wide", cohort))

	// In the list: the versionless-only package is a row, in the second
	// group of the exploited sort (malicious with no determined version),
	// and last under a measured key.
	page, err := store.ListPackageExposure(ctx, PackageExposureQuery{RepoIDs: cohort, Sort: "exploited"})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Rows) != 2 || page.Total != 2 || page.Rows[0].PackageName != "prw-loose" {
		t.Fatalf("exploited sort: %d rows, total %d, first %v; want both packages, prw-loose first", len(page.Rows), page.Total, page.Rows)
	}
	for _, key := range []string{"repos", "unresolved", "cvss", "transitive", "versions", "days"} {
		page, err := store.ListPackageExposure(ctx, PackageExposureQuery{RepoIDs: cohort, Sort: key})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Rows) != 2 || page.Rows[1].PackageName != "prw-loose" {
			t.Errorf("sort %s: prw-loose is not last: %v, %v", key, page.Rows[0].PackageName, page.Rows[len(page.Rows)-1].PackageName)
		}
	}

	// The view answers the same.
	dropSupplyChainViewsAtEnd(t, store)
	if err := CreateSupplyChainViews(ctx, store, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	check("view", get("prw-loose", nil), get("prw-wide", nil))
}

// The grade's SQL form against vulnclass.Evidence, over every resolution
// the scan writes and one it does not, both ecosystems of the Actions
// exception, own-package and closed rows.
func TestEvidenceGradeAgreesWithItsSQL(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	clean := func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'PEV-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'PEV-%'`)
	}
	clean()
	t.Cleanup(clean)
	repoID := relinkRepo(t, store, "pev-one", true)
	n := 0
	for _, res := range []string{"locked", "exact", "managed", "range-floor", "bounded-range", "unpinned", "", "something-new"} {
		for _, eco := range []string{"npm", "githubactions"} {
			for _, kind := range []string{"direct", "self"} {
				for _, closed := range []bool{false, true} {
					n++
					id := "PEV-" + string(rune('a'+n/26)) + string(rune('a'+n%26))
					mustExecRetry(ctx, t, store, testdbSeedAdvisory, id)
					var resolved any
					if closed {
						resolved = time.Now()
					}
					mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_deps_vulnerabilities
						(repo_id, vuln_id, package_name, package_purl, ecosystem, dependency_kind, version_resolution, resolved_at)
						VALUES ($1, $2, 'p', $3, $4, $5, $6, $7)`, repoID, id, "pkg:generic/"+id, eco, kind, res, resolved)
				}
			}
		}
	}
	rows, err := store.GetRepoVulnerabilities(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != n || n != 64 {
		t.Fatalf("%d rows read of %d written; want 64", len(rows), n)
	}
	want := map[string]string{}
	seen := map[string]bool{}
	for _, v := range rows {
		want[v.VulnID] = vulnclass.Evidence(v)
		seen[want[v.VulnID]] = true
	}
	for _, g := range []string{"", vulnclass.EvidenceInUse, vulnclass.EvidenceLowestAllowed, vulnclass.EvidenceFloatingRef, vulnclass.EvidenceNotClassified} {
		if !seen[g] {
			t.Errorf("the fixture has no row of grade %q", g)
		}
	}
	got, err := store.pool.Query(ctx, `SELECT v.vuln_id, `+vulnEvidenceSQL+` FROM `+findingsWithAdvisorySQL+` WHERE v.repo_id = $1`, repoID)
	if err != nil {
		t.Fatal(err)
	}
	defer got.Close()
	checked := 0
	for got.Next() {
		var id, grade string
		if err := got.Scan(&id, &grade); err != nil {
			t.Fatal(err)
		}
		checked++
		if grade != want[id] {
			t.Errorf("%s: SQL says %q, vulnclass.Evidence says %q", id, grade, want[id])
		}
	}
	if err := got.Err(); err != nil || checked != n {
		t.Fatalf("%d rows compared of %d: %v", checked, n, err)
	}
}

// testdbSeedAdvisory inserts a bare advisory for a raw finding insert.
const testdbSeedAdvisory = `INSERT INTO aveloxis_data.advisories (vuln_id, fill_state) VALUES ($1, 'full') ON CONFLICT (vuln_id) DO NOTHING`

// The rank the second lead orders tiers by is the order of vulnclass.Tiers,
// and a tier this statement does not know ranks 0, which no finding of the
// second lead's population has.
func TestTierRankFollowsTheTierList(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for i, tier := range vulnclass.Tiers {
		var rank int
		if err := store.pool.QueryRow(ctx, `SELECT `+fmt.Sprintf(vulnTierRankSQL, "$1::text"), string(tier)).Scan(&rank); err != nil {
			t.Fatal(err)
		}
		if rank != i+1 {
			t.Errorf("tier %s ranks %d in SQL and is number %d of vulnclass.Tiers", tier, rank, i+1)
		}
	}
	var rank int
	if err := store.pool.QueryRow(ctx, `SELECT `+fmt.Sprintf(vulnTierRankSQL, "$1::text"), "a-new-tier").Scan(&rank); err != nil || rank != 0 {
		t.Errorf("an unknown tier ranks %d (%v), want 0", rank, err)
	}
	if len(vulnclass.Tiers) != 5 {
		t.Errorf("vulnclass.Tiers has %d tiers; vulnTierRankSQL and the urgent_tier CASE of packageExposureSQL name five", len(vulnclass.Tiers))
	}
}

// Every order of the package list is total (0.29.258): two ecosystems can
// hold a package of one name, and with every other key equal the
// ecosystem decides. The two packages here tie on every measured key, and
// the one inserted LAST sorts first, so an order that stopped at the name
// and happened to return rows in insertion order fails.
func TestPackageOrdersEndOnTheEcosystem(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	clean := func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'PTO-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'PTO-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE 'PTO-%'`)
	}
	clean()
	t.Cleanup(clean)
	repoID := relinkRepo(t, store, "pto-one", true)
	for _, eco := range []string{"pypi", "npm"} { // npm last
		if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{{VulnID: "PTO-" + eco, PackageName: "pto-same",
			PackagePurl: "pkg:" + eco + "/pto-same@1.0.0", Ecosystem: eco, Severity: "HIGH", DependencyKind: "direct", VersionResolution: "locked"}}); err != nil {
			t.Fatal(err)
		}
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET first_detected_at = '2026-01-01' WHERE vuln_id LIKE 'PTO-%'`)
	examined := 0
	for key, order := range PackageExposureSorts {
		if !strings.HasSuffix(order, "package_name, ecosystem") {
			t.Errorf("sort %s is %q: every order ends on the name and then the ecosystem", key, order)
		}
		page, err := store.ListPackageExposure(ctx, PackageExposureQuery{RepoIDs: []int64{repoID}, Sort: key})
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Rows) != 2 || page.Rows[0].Ecosystem != "npm" || page.Rows[1].Ecosystem != "pypi" {
			t.Errorf("sort %s: %v then %v; want npm then pypi", key, page.Rows[0].Ecosystem, page.Rows[len(page.Rows)-1].Ecosystem)
		}
		examined++
	}
	if examined != len(PackageExposureSorts) || examined < 10 {
		t.Errorf("%d sort keys examined", examined)
	}
}
