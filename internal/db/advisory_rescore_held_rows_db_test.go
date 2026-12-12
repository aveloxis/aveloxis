// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"testing"
)

// The rescore's statement changes only the advisories its transaction
// locked first ($3), even when another row carries the vector by the time
// the statement runs (V2-1, round 2 of the chunk-2 review). Such a row was
// not locked, so a writer could lock and replace it between the statement's
// snapshot and its UPDATE, and the history would then record a form the
// rescore did not replace. It is left to the next rescore.
func TestTheRescoreStatementChangesOnlyTheRowsItHolds(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	const held, other = "RESCORE-HELD-1", "RESCORE-HELD-2"
	const v1 = "CVSS:3.1/RESCORE-HELD-V1"
	clean := func() {
		c := context.Background()
		for _, id := range []string{held, other} {
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id = $1`, id)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisory_history WHERE vuln_id = $1`, id)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id = $1`, id)
		}
	}
	clean()
	t.Cleanup(clean)
	for _, id := range []string{held, other} {
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, cvss_vector, cvss_score)
			VALUES ($1, 'full', $2, 1.0)`, id, v1)
	}

	var n int64
	if err := store.pool.QueryRow(ctx, rescoreAdvisoriesSQL, v1, 5.0, []string{held}).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("the statement reports %d advisories changed; want 1, the one it was handed", n)
	}
	for _, tc := range []struct {
		id         string
		score      float64
		owed, hist int
	}{
		{held, 5.0, 1, 1},
		{other, 1.0, 0, 0},
	} {
		var score float64
		var owed, hist int
		if err := store.pool.QueryRow(ctx, `SELECT a.cvss_score,
			(SELECT count(*) FROM aveloxis_ops.advisory_owed o WHERE o.vuln_id = a.vuln_id),
			(SELECT count(*) FROM aveloxis_data.advisory_history h WHERE h.vuln_id = a.vuln_id)
			FROM aveloxis_data.advisories a WHERE a.vuln_id = $1`, tc.id).Scan(&score, &owed, &hist); err != nil {
			t.Fatal(err)
		}
		if score != tc.score || owed != tc.owed || hist != tc.hist {
			t.Errorf("%s: score %v, %d owed, %d history rows; want %v, %d, %d", tc.id, score, owed, hist, tc.score, tc.owed, tc.hist)
		}
	}
}
