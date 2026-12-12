// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"
)

// The migrate builds idx_rgls_group_email over a list table that carries
// duplicate (group, list) rows (summary/70 5.11 group C; SR-1, dedup before
// unique): the full migration is run, as a fleet runs it, over a database
// whose index is gone and whose table holds the same list three times. The
// duplicates are consolidated to the lowest rgls_id and the UNIQUE index is
// built, valid.
func TestTheMigrateDeduplicatesListRowsBeforeTheirUniqueIndex(t *testing.T) {
	if os.Getenv("AVELOXIS_TEST_DB") == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	store := openTestStore(t)
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	group, err := store.EnsureDefaultRepoGroup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	email := fmt.Sprintf("dup-list-%d@example.org", time.Now().UnixNano())
	other := "other-" + email
	t.Cleanup(func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_groups_list_serve WHERE rgls_email IN ($1, $2)`, email, other)
		// Whatever happened above, the package's database keeps its index
		// (a failed CONCURRENTLY build leaves an INVALID one of the name).
		cleanupExecRetry(c, store, `DO $$ BEGIN
			IF EXISTS (SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_namespace n ON n.oid = c.relnamespace
			           WHERE n.nspname = 'aveloxis_data' AND c.relname = 'idx_rgls_group_email' AND NOT i.indisvalid) THEN
				DROP INDEX aveloxis_data.idx_rgls_group_email;
			END IF;
		END $$`)
		cleanupExecRetry(c, store, `CREATE UNIQUE INDEX IF NOT EXISTS idx_rgls_group_email
			ON aveloxis_data.repo_groups_list_serve (repo_group_id, rgls_email)`)
	})
	mustExecRetry(ctx, t, store, `DROP INDEX IF EXISTS aveloxis_data.idx_rgls_group_email`)
	var ids []int64
	for i := range 3 {
		var id int64
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repo_groups_list_serve (repo_group_id, rgls_email, rgls_name)
			VALUES ($1, $2, $3) RETURNING rgls_id`, group, email, fmt.Sprintf("dup %d", i)).Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	// A list of its own in the same group is not a duplicate.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_groups_list_serve (repo_group_id, rgls_email, rgls_name) VALUES ($1, $2, 'other')`, group, other)

	if err := RunMigrations(ctx, store, logger); err != nil {
		t.Fatalf("the migrate over duplicate list rows: %v", err)
	}

	var left []int64
	rows, err := store.pool.Query(ctx, `SELECT rgls_id FROM aveloxis_data.repo_groups_list_serve WHERE rgls_email = $1 ORDER BY rgls_id`, email)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		left = append(left, id)
	}
	rows.Close()
	if len(left) != 1 || left[0] != ids[0] {
		t.Errorf("after the migrate the list's rows are %v; want the lowest, %d, alone", left, ids[0])
	}
	var others int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.repo_groups_list_serve WHERE rgls_email = $1`, other).Scan(&others); err != nil || others != 1 {
		t.Errorf("the other list has %d rows (%v), want its one", others, err)
	}
	var unique, valid bool
	if err := store.pool.QueryRow(ctx, `SELECT i.indisunique, i.indisvalid FROM pg_index i
		JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'aveloxis_data' AND c.relname = 'idx_rgls_group_email'`).Scan(&unique, &valid); err != nil {
		t.Fatalf("idx_rgls_group_email after the migrate: %v", err)
	}
	if !unique || !valid {
		t.Errorf("idx_rgls_group_email after the migrate: unique %v, valid %v; want a valid UNIQUE index", unique, valid)
	}
}
