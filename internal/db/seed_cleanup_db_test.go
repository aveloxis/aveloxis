// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"testing"
	"time"
)

// TestContributorSeedHelpersRemoveTheirRows (AVELOXIS_TEST_DB): a helper that
// seeds a contributor for a test removes the row when that test ends.
//
// Two of them did not. Their cleanup ran its DELETE on the test's own context
// (t.Context()), which is cancelled just before the cleanups of a test run,
// so the statement did nothing and the row stayed for every later test of
// the package to claim. A cleanup takes a context of its own.
//
// Each helper runs in a subtest; when the subtest has returned, its cleanups
// have run and the row must be gone.
func TestContributorSeedHelpersRemoveTheirRows(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	for _, tc := range []struct {
		name string
		seed func(t *testing.T) string
	}{
		{"seedJitterContributor", func(t *testing.T) string {
			return seedJitterContributor(t, store, "_avseedclean_jitter", 48*time.Hour)
		}},
		{"seedActivityContributor", func(t *testing.T) string {
			return seedActivityContributor(t, store, "_avseedclean_activity", "")
		}},
		{"seedHistoryContributor", func(t *testing.T) string {
			return seedHistoryContributor(t, store, "_avseedclean_history", "", "")
		}},
	} {
		count := func(id string) (n int) {
			t.Helper()
			if err := store.pool.QueryRow(ctx, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		}
		var id string
		t.Run(tc.name, func(t *testing.T) {
			id = tc.seed(t)
			if count(id) != 1 {
				t.Fatalf("%s did not seed its contributor", tc.name)
			}
		})
		if id == "" {
			continue // the subtest failed before it had a row
		}
		if n := count(id); n != 0 {
			t.Errorf("%s left its contributor behind when its test ended (%d row)", tc.name, n)
			// Remove it here, so that the failure does not leave the row to
			// the rest of the package.
			cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
		}
	}
}
