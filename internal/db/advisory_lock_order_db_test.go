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

// Every statement that locks several advisories locks them in the order
// UpsertAdvisories writes them: Go's byte order, which is the "C"
// collation's (V3-1, round 3 of the chunk-2 review). A plain ORDER BY
// vuln_id sorts by the database's collation; under en_US an openSUSE-*
// identifier sorts before an OSV-* one, and in bytes after it, so a writer
// holding OSV-* and asking for openSUSE-* met a locker holding openSUSE-*
// and asking for OSV-*: a deadlock, one side stalled for deadlock_timeout
// and then retried.
//
// The writer here is the real one (upsertOneAdvisory, in byte order, the
// first identifier held). Each locker starts while the writer holds that
// first row; the writer then asks for the second. Locked in byte order, the
// locker waits on the first row holding nothing, and the writer goes on.
//
// The pair sorts differently under en_US (the postgres:16 image's default
// and the local test database's); under a byte-order collation ("C",
// "C.UTF-8") the two orders agree and the run shows no deadlock either
// way. The source pin (TestEveryAdvisoryLockStatementLocksInByteOrder)
// holds the order in every environment.
func TestAdvisoryLockersLockInTheWritersOrder(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	ids := []string{"OSV-2099-LOCKORDER", "openSUSE-SU-2099:LOCKORDER"}
	sort.Strings(ids) // UpsertAdvisories' order
	if ids[0] != "OSV-2099-LOCKORDER" {
		t.Fatalf("premise: Go's byte order puts %q first", ids[0])
	}
	var coll string
	if err := store.pool.QueryRow(ctx, `SELECT datcollate FROM pg_database WHERE datname = current_database()`).Scan(&coll); err != nil {
		t.Fatal(err)
	}
	pg, err := store.queryStrings(ctx, `SELECT x FROM unnest($1::text[]) x ORDER BY x`, ids)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("database collation %s orders the pair %v; Go orders it %v", coll, pg, ids)

	const v = "CVSS:3.1/LOCKORDER"
	clean := func() {
		c := context.Background()
		for _, id := range ids {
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

	// lockIn runs one lock statement in a transaction of its own and
	// commits; a deadlock comes back as its error (no retry here).
	lockIn := func(sql string, args ...any) func(context.Context) error {
		return func(ctx context.Context) error {
			tx, err := store.pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()
			rows, err := tx.Query(ctx, sql, args...)
			if err != nil {
				return err
			}
			if _, err := pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
				return err
			}
			return tx.Commit(ctx)
		}
	}
	score := 1.0
	for _, tc := range []struct {
		name   string
		locker func(context.Context) error
	}{
		{"the rescore (lockRescoreTargetsSQL)", func(ctx context.Context) error {
			score++ // a score the rows do not carry yet: the rescore has rows to lock
			_, err := store.UpdateCVSSScoreForVector(ctx, v, score)
			return err
		}},
		{"a load's derivation (lockAdvisoriesOfSourceIDsSQL)", lockIn(lockAdvisoriesOfSourceIDsSQL, ids)},
		{"the digest fill and the likely reset (lockAdvisoriesOfIDsSQL)", lockIn(lockAdvisoriesOfIDsSQL, ids)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clean()
			old := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
			for _, id := range ids {
				mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, decoder_format, cvss_vector, cvss_score, summary, modified_at)
					VALUES ($1, 'full', 1, $2, 1.0, 'F0', $3)`, id, v, old)
			}
			before := strings.Count(logs.String(), "deadlock or serialization failure")
			tx, err := store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			var pid int
			if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
				t.Fatal(err)
			}
			newer := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
			rec := func(id string) *model.AdvisoryRecord {
				return &model.AdvisoryRecord{VulnID: id, Full: true, Source: "osv.dev", Severity: "HIGH", CVSSScore: 7.0, CVSSVector: v,
					Summary: "F1", DecoderFormat: 1, ModifiedAt: &newer, Aliases: []string{}}
			}
			var counts AdvisoryWriteCounts
			if err := upsertOneAdvisory(ctx, tx, rec(ids[0]), &counts); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- tc.locker(ctx) }()
			waitUntilBlockedBy(ctx, t, store, pid)
			werr := upsertOneAdvisory(ctx, tx, rec(ids[1]), &counts)
			if werr == nil {
				werr = tx.Commit(ctx)
			}
			lerr := <-done
			var pgErr *pgconn.PgError
			for who, err := range map[string]error{"the writer": werr, "the locker": lerr} {
				if errors.As(err, &pgErr) && pgErr.Code == "40P01" {
					t.Errorf("%s was a deadlock's victim: the locker took the rows in another order than the writer's", who)
				} else if err != nil {
					t.Errorf("%s: %v", who, err)
				}
			}
			if n := strings.Count(logs.String(), "deadlock or serialization failure") - before; n != 0 {
				t.Errorf("the store retried %d deadlocked transaction(s): the locker took the rows in another order than the writer's", n)
			}
		})
	}
}
