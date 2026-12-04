// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The inventory's package key is read by a cached answer: the
// vulnerabilities route serves each direct finding's libyear_status by it
// (GetRepoLibyearStatuses, 0.29.255). The fill gives keys to rows of
// repositories that are not analysed again, so no collection job would ever
// move their cached answers: the fill stamps the repositories whose
// inventory rows it keyed, in the step's transaction (VS-2, round 1 of the
// chunk-2 review: it was classified as writing nothing a cached answer
// reads). A repository whose rows it only visited is not stamped, and the
// lockfile and finding fills stamp nothing: no repository-page answer reads
// what they write.
func TestThePackageKeyFillStampsTheRepositoriesWhoseInventoryItKeyed(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	keyed := fillFixture(t, store, ctx) // keyless inventory, lockfile and finding rows

	visited := seedLibyearRotationRepo(t, store, ctx, "key-fill-visited")
	other := seedLibyearRotationRepo(t, store, ctx, "key-fill-other")
	t.Cleanup(func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = ANY($1)`, []int64{visited, other})
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_lockfile_packages WHERE repo_id = ANY($1)`, []int64{visited, other})
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_deps_libyear WHERE repo_id = ANY($1)`, []int64{visited, other})
	})
	// visited: an inventory row that already has its key.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_deps_libyear (repo_id, name, package_manager, current_version, package_key)
		VALUES ($1, 'already-keyed', 'npm', '1.0', 'npm|already-keyed')`, visited)
	// other: keyless rows in the two tables no repository-page answer reads
	// the key of, and none in the inventory.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_lockfile_packages (repo_id, ecosystem, package_name, resolved_version, lockfile_path)
		VALUES ($1, 'npm', 'other-lock', '1.0', 'lock')`, other)
	if err := store.InsertVulnerabilityBatch(ctx, other, []*model.VulnerabilityRow{
		{VulnID: "KFILL-OTHER-1", PackageName: "other-finding", PackagePurl: "pkg:npm/other-finding@1.0.0", Ecosystem: "npm", Summary: "s"},
	}); err != nil {
		t.Fatal(err)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET package_key = NULL, scanned_version = NULL WHERE repo_id = $1`, other)

	repos := []int64{keyed, visited, other}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET data_changed_at = NULL WHERE repo_id = ANY($1)`, repos)
	stamped := func() map[int64]bool {
		t.Helper()
		out := map[int64]bool{}
		for _, id := range repos {
			var at *time.Time
			if err := store.pool.QueryRow(ctx, `SELECT data_changed_at FROM aveloxis_data.repos WHERE repo_id = $1`, id).Scan(&at); err != nil {
				t.Fatal(err)
			}
			out[id] = at != nil
		}
		return out
	}
	fill := func(table PackageKeyFillTable) {
		t.Helper()
		for done, steps := false, 0; !done; steps++ {
			if steps > 10_000 {
				t.Fatalf("%s: the fill did not reach done in 10,000 steps", table)
			}
			var err error
			if done, err = store.FillPackageKeysStep(ctx, table, 2); err != nil {
				t.Fatal(err)
			}
		}
	}

	fill(PackageKeyFillInventory)
	if got := stamped(); !got[keyed] || got[visited] || got[other] {
		t.Errorf("after the inventory fill: stamped keyed %v, visited %v, other %v; want only the repository whose rows it keyed",
			got[keyed], got[visited], got[other])
	}
	if inv := keysOf(t, store, ctx, "repo_deps_libyear", "name", keyed); inv["Rails"] != "gem|rails" {
		t.Fatalf("the fill did not key the fixture's inventory: %v", inv)
	}

	fill(PackageKeyFillLockfile)
	fill(PackageKeyFillFindings)
	if got := stamped(); got[other] || got[visited] {
		t.Errorf("after the lockfile and finding fills: stamped visited %v, other %v; want neither (no repository-page answer reads what they write)",
			got[visited], got[other])
	}
	if lock := keysOf(t, store, ctx, "repo_lockfile_packages", "package_name", other); lock["other-lock"] != "npm|other-lock" {
		t.Fatalf("the lockfile fill did not key the other repository's row: %v", lock)
	}
}
