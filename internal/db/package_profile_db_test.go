// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// 0.29.254 (summary/70, 8.5): the package profile. Its advisory rows carry
// the marks and where the advisory is held, and include a flagged advisory
// held only on undetermined versions; its repository list leads with
// repositories flagged at a known version; a second list names the
// repositories behind each mark's undetermined count; and it carries the
// time to close over the package's findings in scope.

import (
	"context"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

func TestPackageProfile(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	clean := func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'PPF-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'PPF-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE 'PPF-%'`)
	}
	clean()
	t.Cleanup(clean)
	r1 := relinkRepo(t, store, "ppf-one", true)
	r2 := relinkRepo(t, store, "ppf-two", true)
	r3 := relinkRepo(t, store, "ppf-three", true)
	r4 := relinkRepo(t, store, "ppf-four", true)
	row := func(id, resolution string) *model.VulnerabilityRow {
		purl := "pkg:npm/ppf@1.0.0"
		if resolution == "unpinned" {
			purl = "pkg:npm/ppf"
		}
		return &model.VulnerabilityRow{VulnID: id, PackageName: "ppf", PackagePurl: purl, Ecosystem: "npm", Severity: "HIGH",
			DependencyKind: "direct", VersionResolution: resolution}
	}
	insert := func(repoID int64, rows ...*model.VulnerabilityRow) {
		t.Helper()
		if err := store.InsertVulnerabilityBatch(ctx, repoID, rows); err != nil {
			t.Fatal(err)
		}
	}
	// r1: exploited at a known version, and plain.
	insert(r1, row("PPF-EX", "locked"), row("PPF-PLAIN", "locked"), row("PPF-PLAIN", "locked"))
	// r2: plain at a known version, exploited on a versionless finding:
	// in both repository lists, and in the exploited mark's undetermined
	// count.
	insert(r2, row("PPF-PLAIN", "locked"), row("PPF-EX", "unpinned"))
	// r3: malicious on a versionless finding and exploited at a known
	// version: in the versionless list for its malicious mark.
	insert(r3, row("PPF-MAL", "unpinned"), row("PPF-EX", "locked"))
	// r4: exploited both ways: at a known version only, so not in the
	// versionless list.
	insert(r4, row("PPF-EX", "locked"), row("PPF-EX", "unpinned"))
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET malicious = TRUE WHERE vuln_id = 'PPF-MAL'`)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET exploited = TRUE, exploited_sources = '{kev}' WHERE vuln_id = 'PPF-EX'`)
	// A closure with no reason, 4 days after detection, decided under the
	// rules that record reasons; and one closed before they did.
	t0 := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	insert(r1, row("PPF-CLOSED", "locked"), row("PPF-OLD", "locked"))
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET first_detected_at = $1, resolved_at = $2,
		decided_asked_at = $2, decided_targets_at = $2 WHERE vuln_id = 'PPF-CLOSED'`, t0, t0.AddDate(0, 0, 4))
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET first_detected_at = $1, resolved_at = $2,
		decided_asked_at = NULL, decided_targets_at = NULL WHERE vuln_id = 'PPF-OLD'`, t0, t0.AddDate(0, 0, 9))

	cohort := []int64{r1, r2, r3, r4}
	for _, scope := range []struct {
		label string
		ids   []int64
	}{{"cohort", cohort}, {"fleet, live or view", nil}} {
		advs, err := store.GetPackageAdvisories(ctx, "npm", "ppf", scope.ids)
		if err != nil {
			t.Fatal(err)
		}
		by := map[string]PackageAdvisory{}
		for _, a := range advs {
			by[a.VulnID] = a
		}
		// The exploited advisory: three repositories at a known version,
		// and one whose only finding of it is versionless (r2; r4 holds it
		// at a known version too).
		if ex := by["PPF-EX"]; !ex.Exploited || ex.Malicious || ex.Repos != 3 || ex.ReposUndetermined != 1 || ex.WithdrawnAt != nil {
			t.Errorf("%s: PPF-EX %+v; want exploited, 3 repositories at a known version, 1 undetermined", scope.label, ex)
		}
		// The malicious advisory is held only on an undetermined version:
		// it is a row, with its existing counts at 0 and its own beside.
		mal, listed := by["PPF-MAL"]
		if !listed || !mal.Malicious || mal.Repos != 0 || mal.ReposUnresolved != 0 || mal.ReposUndetermined != 1 {
			t.Errorf("%s: PPF-MAL listed %v: %+v; want a row with 0 repositories at a known version and 1 undetermined", scope.label, listed, mal)
		}
		if plain := by["PPF-PLAIN"]; plain.Malicious || plain.Exploited || plain.ReposUndetermined != 0 || plain.Repos != 2 {
			t.Errorf("%s: PPF-PLAIN %+v", scope.label, plain)
		}
		// Rows of the population first, in their order; the versionless
		// ones after.
		if last := advs[len(advs)-1]; last.VulnID != "PPF-MAL" {
			t.Errorf("%s: the last advisory row is %s, want the one held only on undetermined versions", scope.label, last.VulnID)
		}

		repos, err := store.GetPackageExposedRepos(ctx, "npm", "ppf", scope.ids, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(repos) != 4 {
			t.Fatalf("%s: %d repositories at a known version, want 4", scope.label, len(repos))
		}
		// Flagged at a known version first (r1, r3, r4), then r2.
		flagged := map[int64]bool{}
		for i, r := range repos {
			flagged[r.RepoID] = r.Flagged
			if i == 3 && r.RepoID != r2 {
				t.Errorf("%s: the last repository is %d, want the one with no flagged finding at a known version", scope.label, r.RepoID)
			}
		}
		if !flagged[r1] || flagged[r2] || !flagged[r3] || !flagged[r4] {
			t.Errorf("%s: flagged %v; want every repository but r2", scope.label, flagged)
		}

		und, total, err := store.GetPackageUndeterminedRepos(ctx, "npm", "ppf", scope.ids, 1)
		if err != nil {
			t.Fatal(err)
		}
		// M is the union of the two marks' undetermined repositories: r2
		// (exploited) and r3 (malicious). The limit of 1 shows the
		// malicious one first.
		if total != 2 || len(und) != 1 || und[0].RepoID != r3 || !und[0].Malicious || und[0].Exploited {
			t.Errorf("%s: versionless list %+v of %d; want r3 (malicious) first of 2", scope.label, und, total)
		}
		und, total, err = store.GetPackageUndeterminedRepos(ctx, "npm", "ppf", scope.ids, 0)
		if err != nil || total != 2 || len(und) != 2 || und[1].RepoID != r2 || !und[1].Exploited {
			t.Errorf("%s: the whole versionless list %+v of %d (%v)", scope.label, und, total, err)
		}
		// The list's M equals the marks' undetermined counts' union.
		e, _, err := store.GetPackageExposure(ctx, "npm", "ppf", scope.ids)
		if err != nil {
			t.Fatal(err)
		}
		if scope.ids != nil && (e.MaliciousReposUndetermined != 1 || e.ExploitedReposUndetermined != 1 || e.ExploitedRepos != 3) {
			t.Errorf("%s: marks %+v", scope.label, e)
		}

		rows, atFirst, proxy, err := store.GetPackageCloseRows(ctx, "npm", "ppf", scope.ids)
		if err != nil {
			t.Fatal(err)
		}
		// Only the package's history is read (review round 1, C2): the two
		// closed findings. Its seven open findings are in no count of the
		// object, and reading them made the read as large as the package's
		// whole present.
		if len(rows) != 2 || len(atFirst) != 2 {
			t.Errorf("%s: %d rows read for time to close, want the 2 closed findings and none of the open ones", scope.label, len(rows))
		}
		for _, v := range rows {
			if v.ResolvedAt == nil && v.WithdrawnAt == nil {
				t.Errorf("%s: an open finding was read for time to close", scope.label)
			}
		}
		ttc := vulnclass.TimeToCloseAcross(rows, atFirst, proxy)
		high := ttc.BySeverity["high"]
		if high.Closures != 1 || high.MedianDays == nil || *high.MedianDays != 4 || ttc.ClosedBeforeReasons != 1 {
			t.Errorf("%s: time to close %+v, closed before reasons %d; want one closure of 4 days and one closed before reasons", scope.label, high, ttc.ClosedBeforeReasons)
		}
		// r1 has no stored first-scan time: its earliest detection stands
		// in, the closure was detected then, and the answer says so.
		if high.DetectedAtFirstScan != 1 || !ttc.FirstScanIsProxy {
			t.Errorf("%s: detected at first scan %d, proxy %v; want 1 and true", scope.label, high.DetectedAtFirstScan, ttc.FirstScanIsProxy)
		}
	}
	// A package with no row in scope: no advisory rows, no lists.
	if und, total, err := store.GetPackageUndeterminedRepos(ctx, "npm", "ppf-absent", cohort, 0); err != nil || total != 0 || len(und) != 0 {
		t.Errorf("an absent package: %v of %d (%v)", und, total, err)
	}
}

// The inventory's lookup status per package key: the status every
// declaration of the key carries. A key they disagree on is left out, and so
// is a key with a row that has no status: what that declaration's lookup
// found is not known, so the rows are not known to agree (the rows of a
// manifest that cannot be read are carried as they were stored, and one
// stored before statuses were recorded has none). Rows with no key are not
// counted.
func TestRepoLibyearStatuses(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := relinkRepo(t, store, "pls-one", true)
	other := relinkRepo(t, store, "pls-two", true)
	add := func(repo int64, key, status any) {
		t.Helper()
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_deps_libyear (repo_id, name, package_manager, package_key, libyear_status, manifest_path)
			VALUES ($1, 'n', 'pypi', $2, $3, 'requirements.txt')`, repo, key, status)
	}
	add(repoID, "pypi|agreed", "not_on_registry")
	add(repoID, "pypi|agreed", "not_on_registry")
	add(repoID, "pypi|split", "resolved")
	add(repoID, "pypi|split", "no_version")
	add(repoID, "pypi|unrecorded", nil)
	add(repoID, "pypi|partly", nil)
	add(repoID, "pypi|partly", "resolved")
	add(repoID, "maven|partly-own", "built_in_repository")
	add(repoID, "maven|partly-own", "built_in_repository")
	add(repoID, "maven|partly-own", nil)
	add(repoID, nil, "resolved")
	add(repoID, "", "resolved")
	add(other, "pypi|elsewhere", "resolved")
	got, err := store.GetRepoLibyearStatuses(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got["pypi|agreed"] != "not_on_registry" {
		t.Errorf("statuses %v; want the agreed key only, and nothing for the split key, the unrecorded one, an empty key or another repository", got)
	}
	for _, key := range []string{"pypi|partly", "maven|partly-own"} {
		if status, ok := got[key]; ok {
			t.Errorf("key %s has a row with no status and was given %q; want it left out: its declarations are not known to agree", key, status)
		}
	}
}
