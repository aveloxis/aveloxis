// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The writers that change several advisories in one statement take the
// rows in the lockers' order too (V4-F1, round 4 of the chunk-2 review).
// An UPDATE ... WHERE vuln_id = ANY($1) locks its rows in the plan's order,
// which is the database's collation (the key's index), not the bytes'. A
// clear that waited on openSUSE-* while a byte-order locker held OSV-* and
// waited on openSUSE-* deadlocked as soon as the holder of openSUSE-*
// committed: the clear took openSUSE-* and asked for OSV-*.
//
// Each case: a third transaction holds openSUSE-*; the writer starts and
// waits on it; the locker (lockAdvisoriesOfIDsSQL, raw: a deadlock comes
// back as its error) starts; both wait; the holder commits. Locked in byte
// order, the writer holds OSV-* while it waits, the locker waits on OSV-*
// holding nothing, and nothing deadlocks.
//
// Under a byte-order collation ("C", "C.UTF-8") the two orders agree and
// the run shows no deadlock either way; the source census
// (TestEveryAdvisoryLockStatementLocksInByteOrder) holds the writers to
// the lock in every environment.
func TestAdvisoryMultiRowWritersLockInTheWritersOrder(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	ids := []string{"OSV-2099-RV4WRITERS", "openSUSE-SU-2099:RV4WRITERS"}
	sort.Strings(ids) // the lockers' order
	pg, err := store.queryStrings(ctx, `SELECT x FROM unnest($1::text[]) x ORDER BY x`, ids)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("the database orders the pair %v; the lockers order it %v", pg, ids)
	held := "openSUSE-SU-2099:RV4WRITERS"
	repoID := seedFixture(t, store, "RV4W-")

	clean := func() {
		c := context.Background()
		for _, id := range ids {
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id = $1`, id)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id = $1`, id)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisory_history WHERE vuln_id = $1`, id)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisory_aliases WHERE vuln_id = $1`, id)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id = $1`, id)
		}
	}
	clean()
	t.Cleanup(clean)
	logs := &syncBuffer{}
	prev := store.logger
	store.logger = slog.New(slog.NewTextHandler(logs, nil))
	t.Cleanup(func() { store.logger = prev })

	// insertBoth inserts the pair in the database's order, so that a
	// sequential scan (the plan on a small table) meets the rows in the
	// same order as the key's index.
	insertBoth := func(t *testing.T) {
		for _, id := range pg {
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, not_found_at, fetch_failures)
				VALUES ($1, 'full', NOW(), 1)`, id)
		}
	}
	// begin opens a transaction and returns it with its backend's pid.
	begin := func(t *testing.T) (pgx.Tx, int) {
		tx, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
		var pid int
		if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
			t.Fatal(err)
		}
		return tx, pid
	}
	// holdRow locks the row FOR NO KEY UPDATE without writing a new
	// version of it: an INSERT ... ON CONFLICT DO NOTHING does not wait on
	// a lock alone.
	holdRow := func(t *testing.T, tx pgx.Tx, id string) {
		if _, err := tx.Exec(ctx, `SELECT 1 FROM aveloxis_data.advisories WHERE vuln_id = $1 FOR NO KEY UPDATE`, id); err != nil {
			t.Fatal(err)
		}
	}

	for _, tc := range []struct {
		name string
		// gated: the writer first reads which rows it creates, so the rows
		// are created after it starts. A gate transaction holds the
		// writer's identifier locks until they are, and openSUSE-* is
		// held; the gate then lets the writer on to the holder.
		gated  bool
		writer func(ctx context.Context) error
	}{
		{"clearAdvisoryNotFound", false,
			func(ctx context.Context) error { return store.clearAdvisoryNotFound(ctx, []string{ids[1], ids[0]}) }},
		{"ClearAdvisoryFetchFailures", false,
			func(ctx context.Context) error {
				return store.ClearAdvisoryFetchFailures(ctx, []string{ids[1], ids[0]})
			}},
		// InsertVulnerabilityBatch derives the facts of the advisories it
		// read as absent; a row another writer created after that read is
		// an existing row its derivation locks.
		{"InsertVulnerabilityBatch's derivation over the advisories it creates", true, func(ctx context.Context) error {
			var rows []*model.VulnerabilityRow
			for _, id := range []string{ids[1], ids[0]} {
				rows = append(rows, &model.VulnerabilityRow{VulnID: id, PackageName: "rv4w", PackagePurl: "pkg:npm/rv4w@1.0.0",
					Ecosystem: "npm", Severity: "HIGH", Summary: "s"})
			}
			return store.InsertVulnerabilityBatch(ctx, repoID, rows)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clean()
			holder, hpid := begin(t)
			before := strings.Count(logs.String(), "deadlock or serialization failure")
			wdone := make(chan error, 1)
			if tc.gated {
				gate, gpid := begin(t)
				if _, err := gate.Exec(ctx, advisorySourceIDLockSQL, ids); err != nil {
					t.Fatal(err)
				}
				go func() { wdone <- tc.writer(ctx) }()
				waitUntilBlockedBy(ctx, t, store, gpid)
				insertBoth(t)
				holdRow(t, holder, held)
				if err := gate.Commit(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				insertBoth(t)
				holdRow(t, holder, held)
				go func() { wdone <- tc.writer(ctx) }()
			}
			waitUntilBlockedBy(ctx, t, store, hpid)
			ldone := make(chan error, 1)
			go func() {
				tx, err := store.pool.Begin(ctx)
				if err != nil {
					ldone <- err
					return
				}
				defer func() { _ = tx.Rollback(ctx) }()
				rows, err := tx.Query(ctx, lockAdvisoriesOfIDsSQL, ids)
				if err == nil {
					_, err = pgx.CollectRows(rows, pgx.RowTo[string])
				}
				if err == nil {
					err = tx.Commit(ctx)
				}
				ldone <- err
			}()
			// Both wait: the writer on the holder (or, locked in byte
			// order, the locker on the writer) and the locker.
			waiting := 0
			for i := 0; i < 500 && waiting < 2; i++ {
				if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
					WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting); err != nil {
					t.Fatal(err)
				}
				if waiting < 2 {
					time.Sleep(10 * time.Millisecond)
				}
			}
			if waiting < 2 {
				t.Fatalf("the writer and the locker never both waited (%d waiting): the race was not set up", waiting)
			}
			if err := holder.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			werr, lerr := <-wdone, <-ldone
			var pgErr *pgconn.PgError
			for who, err := range map[string]error{"the writer": werr, "the locker": lerr} {
				if errors.As(err, &pgErr) && pgErr.Code == "40P01" {
					t.Errorf("%s was a deadlock's victim: the writer took the rows in another order than the locker's", who)
				} else if err != nil {
					t.Errorf("%s: %v", who, err)
				}
			}
			if n := strings.Count(logs.String(), "deadlock or serialization failure") - before; n != 0 {
				t.Errorf("the store retried %d deadlocked transaction(s): the writer took the rows in another order than the locker's", n)
			}
		})
	}
}
