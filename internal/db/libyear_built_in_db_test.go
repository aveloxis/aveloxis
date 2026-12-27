// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// 0.30.4: a module of the repository's own Maven build (libyear_status
// built_in_repository) holds only what the manifest declares, like a row the
// registry did not answer for: its data source is the manifest, it is left
// out of the licences table (nothing was asked about its licence) and
// counted in left_out, and it is not an unknown libyear (nothing upstream to
// measure; the Go twin is model.LibyearIsUnknown).
func TestLibyearDataSourceOfABuiltInModule(t *testing.T) {
	if got := libyearDataSource(model.LibyearBuiltInRepository); got != "manifest" {
		t.Errorf("data_source = %q, want manifest: no registry answered for it", got)
	}
}

func TestBuiltInModuleRowsInTheLicencesAndTheSnapshot(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	repoID := seedRepoForDeps(t, store, ctx, "_avdepbuiltin", "fixture")
	seed := func(name string, libyear any, status, license string) {
		t.Helper()
		if _, err := store.pool.Exec(ctx, `
			INSERT INTO aveloxis_data.repo_deps_libyear
				(repo_id, name, requirement, type, package_manager, current_version, latest_version, libyear, license, libyear_status)
			VALUES ($1, $2, '*', 'runtime', 'maven', '1.0.0', '', $3, $4, NULLIF($5, ''))`,
			repoID, name, libyear, license, status); err != nil {
			t.Fatal(err)
		}
	}
	seed("org.ext:resolved", 1.5, model.LibyearResolved, "Apache-2.0")
	seed("org.ext:missing", nil, model.LibyearNotOnRegistry, "")
	seed("org.self:module", nil, model.LibyearBuiltInRepository, "")

	left, err := store.CountRepoLicenseRowsLeftOut(ctx, repoID, false)
	if err != nil {
		t.Fatal(err)
	}
	if left != 2 {
		t.Errorf("left out of the licences table: %d, want 2 (the missing artifact and the module)", left)
	}
	lics, err := store.GetRepoLicensesScoped(ctx, repoID, false)
	if err != nil {
		t.Fatal(err)
	}
	inTable := 0
	for _, l := range lics {
		inTable += l.Count
	}
	if inTable+left != 3 || inTable != 1 {
		t.Errorf("the table holds %d (%v) and %d are left out; want 1 and 2, adding up to the 3 rows", inTable, lics, left)
	}
	snap, err := store.UpstreamDependenciesSnapshot(ctx, []int64{repoID})
	if err != nil {
		t.Fatal(err)
	}
	if snap.Value != 1 || snap.Detail["libyear_unknown"] != 1 {
		t.Errorf("snapshot: value %v, detail %v; want 1 row with a libyear and 1 unknown (the missing artifact, not the module)", snap.Value, snap.Detail)
	}
}
