// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// 0.29.253 (summary/70, 8.5): repositories declaring a package, from the
// inventory; packages that are only declared are listed; the `declaring`
// sort; and the window before the package keys are filled, in which the
// count is "not known" and no row comes from the inventory.

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

func TestPackagesDeclaring(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	clean := func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'PDC-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'PDC-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE 'PDC-%'`)
	}
	clean()
	t.Cleanup(clean)
	r1 := relinkRepo(t, store, "pdc-one", true)
	r2 := relinkRepo(t, store, "pdc-two", true)
	r3 := relinkRepo(t, store, "pdc-three", true)
	declare := func(repoID int64, manager, name string) {
		t.Helper()
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_deps_libyear (repo_id, name, package_manager, package_key, manifest_path)
			VALUES ($1, $2, $3, $4, 'requirements.txt')`, repoID, name, manager, pkgid.Key(manager, name))
	}
	finding := func(repoID int64, id, manager, name string) {
		t.Helper()
		if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{{VulnID: id, PackageName: name,
			PackagePurl: "pkg:" + manager + "/" + name + "@1.0.0", Ecosystem: manager, Severity: "HIGH", DependencyKind: "direct", VersionResolution: "locked"}}); err != nil {
			t.Fatal(err)
		}
	}
	// pdc-both: a finding in r1; declared in r1, r2 and r3 (in r3 under
	// another spelling of the same PyPI name, and twice in r2: one
	// repository is counted once).
	finding(r1, "PDC-1", "pypi", "pdc-both")
	declare(r1, "pypi", "pdc-both")
	declare(r2, "pypi", "pdc-both")
	declare(r2, "pypi", "pdc-both")
	declare(r3, "pypi", "PDC_Both")
	// pdc-locked: a finding and no declaration (reached through a
	// lockfile): 0 declaring, which is a known 0.
	finding(r1, "PDC-2", "pypi", "pdc-locked")
	// pdc-only: declared in two repositories, no finding.
	declare(r1, "pypi", "Pdc.Only")
	declare(r2, "pypi", "pdc-only")
	// A declaration that could not be keyed is in no count.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_deps_libyear (repo_id, name, package_manager, manifest_path)
		VALUES ($1, 'pdc-unkeyed', 'pypi', 'requirements.txt')`, r1)

	cohort := []int64{r1, r2, r3}
	setFills := holdUsageFills(t, store)
	list := func(repoIDs []int64, sort string) map[string]*PackageExposure {
		t.Helper()
		page, err := store.ListPackageExposure(ctx, PackageExposureQuery{RepoIDs: repoIDs, Sort: sort, Search: "pdc", Limit: 50})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]*PackageExposure{}
		for _, r := range page.Rows {
			out[r.PackageName] = r
		}
		if page.Total != len(page.Rows) {
			t.Errorf("total %d for %d rows", page.Total, len(page.Rows))
		}
		return out
	}
	order := func(repoIDs []int64, sort string) []string {
		t.Helper()
		page, err := store.ListPackageExposure(ctx, PackageExposureQuery{RepoIDs: repoIDs, Sort: sort, Search: "pdc", Limit: 50})
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, r := range page.Rows {
			names = append(names, r.PackageName)
		}
		return names
	}
	declaring := func(e *PackageExposure) any {
		if e == nil {
			return "no row"
		}
		if e.Declaring == nil {
			return nil
		}
		return *e.Declaring
	}

	// The window: the keys are not all filled. Every row comes from the
	// findings, "declaring" is not known (never 0), nothing is listed from
	// the inventory, and the declaring sort is the default order.
	setFills(false)
	rows := list(cohort, "repos")
	if len(rows) != 2 || declaring(rows["pdc-both"]) != nil || declaring(rows["pdc-locked"]) != nil {
		t.Errorf("in the window: %d rows, declaring %v and %v; want the two packages with findings and nil for both", len(rows), declaring(rows["pdc-both"]), declaring(rows["pdc-locked"]))
	}
	if got, def := order(cohort, "declaring"), order(cohort, "repos"); len(got) != 2 || got[0] != def[0] || got[1] != def[1] {
		t.Errorf("in the window, sort=declaring is %v and the default order is %v", got, def)
	}

	// With the keys filled.
	setFills(true)
	check := func(label string, repoIDs []int64) {
		t.Helper()
		rows := list(repoIDs, "repos")
		if len(rows) != 3 {
			t.Fatalf("%s: %d rows (%v), want the two packages with findings and the declared-only one", label, len(rows), rows)
		}
		if declaring(rows["pdc-both"]) != 3 || declaring(rows["pdc-locked"]) != 0 || declaring(rows["pdc-only"]) != 2 {
			t.Errorf("%s: declaring both %v, locked %v, only %v; want 3, 0 and 2", label, declaring(rows["pdc-both"]), declaring(rows["pdc-locked"]), declaring(rows["pdc-only"]))
		}
		// The declared-only row: the findings' ecosystem spelling, the
		// key's folded name, every count 0 and nothing where it has no
		// figure.
		only := rows["pdc-only"]
		if only.Ecosystem != "pypi" || only.CohortRepos != 0 || only.Findings != 0 || only.Advisories != 0 || only.MaliciousRepos != 0 ||
			only.PctUnresolved != nil || only.WorstSeverity != nil || only.MaxCVSS != nil || only.MedianDaysOpen != nil || only.LeadAdvisory != "" {
			t.Errorf("%s: the declared-only row: %+v", label, only)
		}
		// A package with findings keeps its figures.
		if both := rows["pdc-both"]; both.CohortRepos != 1 || both.Findings != 1 || both.PctUnresolved == nil {
			t.Errorf("%s: pdc-both: %+v", label, both)
		}
		if got := order(repoIDs, "declaring"); len(got) != 3 || got[0] != "pdc-both" || got[1] != "pdc-only" || got[2] != "pdc-locked" {
			t.Errorf("%s: sort=declaring: %v, want pdc-both (3), pdc-only (2), pdc-locked (0)", label, got)
		}
		// Last under a measured key; by its name under name.
		if got := order(repoIDs, "repos"); got[2] != "pdc-only" {
			t.Errorf("%s: sort=repos: %v, want the declared-only package last", label, got)
		}
		if got := order(repoIDs, "name"); got[0] != "pdc-both" || got[1] != "pdc-locked" || got[2] != "pdc-only" {
			t.Errorf("%s: sort=name: %v", label, got)
		}
		// The profile's row answers for the declared-only package by its
		// key's name, and for no other spelling.
		e, _, err := store.GetPackageExposure(ctx, "pypi", "pdc-only", repoIDs)
		if err != nil || declaring(e) != 2 {
			t.Errorf("%s: the declared-only package's own row: %v, %v", label, declaring(e), err)
		}
		if _, _, err := store.GetPackageExposure(ctx, "pypi", "Pdc.Only", repoIDs); err != ErrPackageNotFound {
			t.Errorf("%s: another spelling of a declared-only package: %v, want not found", label, err)
		}
		if e, _, err := store.GetPackageExposure(ctx, "pypi", "pdc-both", repoIDs); err != nil || declaring(e) != 3 || e.Findings != 1 {
			t.Errorf("%s: pdc-both's own row: %v, %v", label, declaring(e), err)
		}
	}
	check("cohort", cohort)

	// The fleet view. Built while the keys were filled, so it is keyed.
	dropSupplyChainViewsAtEnd(t, store)
	if err := CreateSupplyChainViews(ctx, store, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	check("view", nil)

	// A view built while the keys were NOT filled is in the window, and
	// stays there after the fills complete until it is refreshed.
	setFills(false)
	if err := CreateSupplyChainViews(ctx, store, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	setFills(true)
	if rows := list(nil, "repos"); len(rows) != 2 || declaring(rows["pdc-both"]) != nil {
		t.Errorf("a view built before the keys were filled: %d rows, declaring %v; want the window's answer until the next refresh", len(rows), declaring(rows["pdc-both"]))
	}
	if err := RefreshSupplyChainViews(ctx, store, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	check("view after a refresh", nil)
}

// holdUsageFills returns a function that sets the two key-fill markers the
// declaring count goes by, complete or not, and puts them and the views'
// mark back as they were found when the test ends: they are the
// database's own, shared with every other test of the package.
func holdUsageFills(t *testing.T, store *PostgresStore) func(complete bool) {
	t.Helper()
	ctx := context.Background()
	type markerState struct {
		marker    string
		existed   bool
		completed *time.Time
	}
	var before []markerState
	for _, m := range []string{packageKeyFillMarker(PackageKeyFillInventory), packageKeyFillMarker(PackageKeyFillFindings), supplyChainUsageKeyedMarker} {
		st := markerState{marker: m, existed: true}
		err := store.pool.QueryRow(ctx, `SELECT completed_at FROM aveloxis_ops.program_markers WHERE marker = $1`, m).Scan(&st.completed)
		if errors.Is(err, pgx.ErrNoRows) {
			st.existed = false
		} else if err != nil {
			t.Fatal(err)
		}
		before = append(before, st)
	}
	t.Cleanup(func() {
		c := context.Background()
		for _, st := range before {
			if !st.existed {
				cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.program_markers WHERE marker = $1`, st.marker)
				continue
			}
			cleanupExecRetry(c, store, `UPDATE aveloxis_ops.program_markers SET completed_at = $2 WHERE marker = $1`, st.marker, st.completed)
		}
	})
	return func(complete bool) {
		t.Helper()
		for _, table := range []PackageKeyFillTable{PackageKeyFillInventory, PackageKeyFillFindings} {
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.program_markers (marker, completed_at) VALUES ($1, CASE WHEN $2 THEN NOW() END)
				ON CONFLICT (marker) DO UPDATE SET completed_at = EXCLUDED.completed_at`, packageKeyFillMarker(table), complete)
		}
	}
}

// The mark that says the fleet's package views are keyed is written only
// when its state changes: setting the same state again leaves the row as
// it was, time included (the snapshot data test of 0.29.273: every migrate
// moved its updated_at, so a second migrate was not a no-op).
func TestTheUsageKeyedMarkIsWrittenOnlyWhenItChanges(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	del := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_ops.program_markers WHERE marker = $1`, supplyChainUsageKeyedMarker)
	}
	del()
	t.Cleanup(del)
	row := func() (completed bool, updated time.Time) {
		t.Helper()
		if err := store.pool.QueryRow(ctx, `SELECT completed_at IS NOT NULL, updated_at FROM aveloxis_ops.program_markers WHERE marker = $1`,
			supplyChainUsageKeyedMarker).Scan(&completed, &updated); err != nil {
			t.Fatal(err)
		}
		return completed, updated
	}
	for _, keyed := range []bool{false, true, false} {
		if err := store.setFleetUsageKeyed(ctx, keyed); err != nil {
			t.Fatal(err)
		}
		completed, first := row()
		if completed != keyed {
			t.Fatalf("after setting keyed=%v the mark reads %v", keyed, completed)
		}
		time.Sleep(5 * time.Millisecond)
		if err := store.setFleetUsageKeyed(ctx, keyed); err != nil {
			t.Fatal(err)
		}
		if completed, again := row(); completed != keyed || !again.Equal(first) {
			t.Errorf("setting keyed=%v a second time: state %v, row time moved from %v to %v; want the row untouched", keyed, completed, first, again)
		}
	}
}

// A finding that could not be keyed (package_key NULL, or the empty string) beside a
// declaration of the same package that is keyed is ONE row, not two
// (review round 1, C5): the exposure row names the package, so the
// declaration is not listed again as declared-only. Its declaring count is
// not known (the finding has no key to join by). Held for a cohort, the
// fleet's views, and the profile's one-row read.
func TestAnUnkeyedFindingBesideAKeyedDeclarationIsOneRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	clean := func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'PDC5-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'PDC5-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE 'PDC5-%'`)
	}
	clean()
	t.Cleanup(clean)
	r1 := relinkRepo(t, store, "pdc5-one", true)
	r2 := relinkRepo(t, store, "pdc5-two", true)
	// Two packages, one per unkeyed form; each has a finding in r1 and a
	// keyed declaration in r2.
	unkeyed := map[string]any{"pdc5-null": nil, "pdc5-empty": ""}
	for name, key := range unkeyed {
		if err := store.InsertVulnerabilityBatch(ctx, r1, []*model.VulnerabilityRow{{VulnID: "PDC5-" + name, PackageName: name,
			PackagePurl: "pkg:pypi/" + name + "@1.0.0", Ecosystem: "pypi", Severity: "HIGH", DependencyKind: "direct", VersionResolution: "locked"}}); err != nil {
			t.Fatal(err)
		}
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET package_key = $2 WHERE repo_id = $1 AND vuln_id = $3`,
			r1, key, "PDC5-"+name)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_deps_libyear (repo_id, name, package_manager, package_key, manifest_path)
			VALUES ($1, $2, 'pypi', $3, 'requirements.txt')`, r2, name, pkgid.Key("pypi", name))
	}
	// Premise: the stored keys are the two unkeyed forms.
	var nulls, empties int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE package_key IS NULL), count(*) FILTER (WHERE package_key = '')
		FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'PDC5-%'`).Scan(&nulls, &empties); err != nil {
		t.Fatal(err)
	}
	if nulls != 1 || empties != 1 {
		t.Fatalf("premise: %d findings with no key and %d with an empty one, want one of each", nulls, empties)
	}

	setFills := holdUsageFills(t, store)
	setFills(true)
	check := func(label string, repoIDs []int64) {
		t.Helper()
		page, err := store.ListPackageExposure(ctx, PackageExposureQuery{RepoIDs: repoIDs, Sort: "repos", Search: "pdc5", Limit: 50})
		if err != nil {
			t.Fatal(err)
		}
		seen := map[string]int{}
		for _, r := range page.Rows {
			seen[r.PackageName]++
			if r.Declaring != nil {
				t.Errorf("%s: %s's declaring count is %d; a finding with no key cannot be joined to its declarations: not known", label, r.PackageName, *r.Declaring)
			}
			if r.Findings != 1 {
				t.Errorf("%s: %s is listed with %d findings; want its exposure row (1)", label, r.PackageName, r.Findings)
			}
		}
		for name := range unkeyed {
			if seen[name] != 1 {
				t.Errorf("%s: %s is listed %d times, want once: a keyed declaration beside an unkeyed finding is not a second row (%d rows in all)", label, name, seen[name], len(page.Rows))
			}
		}
		if page.Total != 2 {
			t.Errorf("%s: total %d, want 2", label, page.Total)
		}
		for name := range unkeyed {
			e, _, err := store.GetPackageExposure(ctx, "pypi", name, repoIDs)
			if err != nil || e == nil || e.Findings != 1 || e.Declaring != nil {
				t.Errorf("%s: %s's own row: %+v, %v; want the exposure row, declaring not known", label, name, e, err)
			}
			// The profile reads its first row, which hides a second one:
			// the statement itself is counted.
			source, args := exposureFromView, []any{"pypi", name, pkgid.Key("pypi", name)}
			if repoIDs != nil {
				source, args = exposureFromCohort, []any{repoIDs, "pypi", name, pkgid.Key("pypi", name)}
			}
			oneSQL, err := packageExposureOneSQL(source, true)
			if err != nil {
				t.Fatal(err)
			}
			var n int
			if err := store.pool.QueryRow(ctx, "SELECT count(*) FROM ("+oneSQL+") q", args...).Scan(&n); err != nil {
				t.Fatal(err)
			}
			if n != 1 {
				t.Errorf("%s: the profile's statement returns %d rows for %s, want 1", label, n, name)
			}
		}
	}
	check("cohort", []int64{r1, r2})
	dropSupplyChainViewsAtEnd(t, store)
	if err := CreateSupplyChainViews(ctx, store, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	check("view", nil)
}
