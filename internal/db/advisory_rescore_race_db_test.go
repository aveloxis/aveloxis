// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"sort"
	"testing"
	"time"
)

// A rescore of vector V1 that waits on the row lock of a writer changing the
// advisory must judge the row as that writer left it, and record the form it
// replaced as that writer left it too.
//
// VA-1 (round 1 of the chunk-2 review): the UPDATE's WHERE had lost
// "cvss_vector = $1", so after the wait PostgreSQL re-checked only the
// identifier and wrote the stale score. Two writers: one replaces the record
// with vector V2 (the rescore must not write V1's score over it), one leaves
// V1 at the rescore's own score (there is then nothing to change). Either
// way the rescore changed nothing: it reports none, owes no stamp and
// records no history.
//
// V2-1 (round 2): a writer that keeps V1 and changes the score and the text
// leaves the rescore something to change, and the form it replaces is the
// WRITER's. The statement's snapshot was taken before the wait, so the
// history recorded the form the writer had replaced, not the writer's;
// the rescore now locks its rows first and reads them in a statement of its
// own after the lock.
func TestARescoreDoesNotScoreAVectorTheRowNoLongerHas(t *testing.T) {
	store := openTestStore(t)
	const id = "RESCORE-RACE-1"
	const v1, v2 = "CVSS:3.1/RESCORE-RACE-V1", "CVSS:3.1/RESCORE-RACE-V2"
	for _, tc := range []struct {
		name     string
		vector   string
		score    float64
		summary  string
		want     float64 // the score the row ends with
		rescored int64
	}{
		{"the record now carries another vector", v2, 9.8, "F0", 9.8, 0},
		{"the record is already at the rescore's score", v1, 5.0, "F0", 5.0, 0},
		{"the record keeps the vector at another score", v1, 3.0, "F1", 5.0, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			clean := func() {
				c := context.Background()
				cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id = $1`, id)
				cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisory_history WHERE vuln_id = $1`, id)
				cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id = $1`, id)
			}
			clean()
			t.Cleanup(clean)
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, cvss_vector, cvss_score, summary)
				VALUES ($1, 'full', $2, 1.0, 'F0')`, id, v1)

			// The writer: it locks the row as every advisory writer does
			// and changes it, uncommitted. The digest of the form it leaves
			// is read inside its transaction.
			tx, err := store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err := tx.Exec(ctx, readAdvisoryForWriteSQL, id); err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, `UPDATE aveloxis_data.advisories SET cvss_vector = $2, cvss_score = $3, summary = $4 WHERE vuln_id = $1`,
				id, tc.vector, tc.score, tc.summary); err != nil {
				t.Fatal(err)
			}
			var writerPID int
			var writersForm string
			if err := tx.QueryRow(ctx, `SELECT pg_backend_pid(), md5((`+advisoryVariantSQL+`)::text)
				FROM aveloxis_data.advisories a WHERE a.vuln_id = $1`, id).Scan(&writerPID, &writersForm); err != nil {
				t.Fatal(err)
			}

			// The rescore of V1 to 5.0 reads the row as V1 at 1.0 (the
			// writer has not committed) and waits on its lock. The wait is
			// found by the writer's process id, not by the statement's
			// text, which the fix changed.
			done := make(chan error, 1)
			var rescored int64
			go func() {
				n, err := store.UpdateCVSSScoreForVector(context.Background(), v1, 5.0)
				rescored = n
				done <- err
			}()
			waitUntilBlockedBy(ctx, t, store, writerPID)
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}

			var vec string
			var score float64
			if err := store.pool.QueryRow(ctx, `SELECT cvss_vector, cvss_score FROM aveloxis_data.advisories WHERE vuln_id = $1`, id).Scan(&vec, &score); err != nil {
				t.Fatal(err)
			}
			if vec != tc.vector || score != tc.want {
				t.Fatalf("the advisory carries %s with score %v; want %s with %v (the writer left %s with %v, the rescore of %s is to 5.0)",
					vec, score, tc.vector, tc.want, tc.vector, tc.score, v1)
			}
			if rescored != tc.rescored {
				t.Errorf("the rescore reports %d advisories changed; want %d", rescored, tc.rescored)
			}
			var owed int64
			if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_ops.advisory_owed WHERE vuln_id = $1`, id).Scan(&owed); err != nil {
				t.Fatal(err)
			}
			if owed != tc.rescored {
				t.Errorf("the rescore owes %d stamps; want %d", owed, tc.rescored)
			}
			// The history holds exactly the form the rescore replaced: the
			// writer's, when it replaced one. (The writer here is a bare
			// UPDATE, which records nothing; a real writer records the form
			// it replaced itself, under its lock.)
			hist, err := store.queryStrings(ctx, `SELECT variant_digest FROM aveloxis_data.advisory_history WHERE vuln_id = $1`, id)
			if err != nil {
				t.Fatal(err)
			}
			sort.Strings(hist)
			var want []string
			if tc.rescored > 0 {
				want = []string{writersForm}
			}
			if len(hist) != len(want) || (len(want) == 1 && hist[0] != want[0]) {
				t.Errorf("the history holds %v; want %v (the writer's form, which the rescore replaced, is %s)", hist, want, writersForm)
			}
		})
	}
}

// waitUntilBlockedBy returns once another backend waits on a lock the
// process pid holds, and fails the test if none does within five seconds.
func waitUntilBlockedBy(ctx context.Context, t *testing.T, store *PostgresStore, pid int) {
	t.Helper()
	for i := 0; i < 500; i++ {
		var waiting bool
		if err := store.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND $1::int = ANY(pg_blocking_pids(pid)))`, pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the rescore never waited on the writer's row lock: the race was not set up")
}
