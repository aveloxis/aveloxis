// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"io"
	"log/slog"
	"testing"
)

// advisory_settings' band became nullable at 0.29.244 (a row can exist for
// the re-link switch before any band is stored). A database created by
// 0.29.240 to 0.29.243 has the table with both band columns NOT NULL, and
// CREATE TABLE IF NOT EXISTS leaves it so: SetAdvisoryRelink's insert of a
// row with no band then failed on every serve start (C-F1, round 1 of the
// chunk-2 review; SR-8's sibling of the relink_on guard). The migrate's
// advisory steps make the two columns nullable, and doing so again changes
// nothing.
func TestTheMigrateMakesTheAdvisoryBandNullableOnAnOlderTable(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Keep the settings row as it is, and put it and the shape back at the end.
	var saved []any
	rows, err := store.pool.Query(ctx, `SELECT likely_upper, likely_lower, relink_on FROM aveloxis_ops.advisory_settings WHERE singleton`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var upper, lower *float64
		var relink bool
		if err := rows.Scan(&upper, &lower, &relink); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		saved = []any{upper, lower, relink}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		cleanupExecRetry(c, store, `ALTER TABLE aveloxis_ops.advisory_settings ALTER COLUMN likely_upper DROP NOT NULL, ALTER COLUMN likely_lower DROP NOT NULL`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.advisory_settings`)
		if saved != nil {
			cleanupExecRetry(c, store, `INSERT INTO aveloxis_ops.advisory_settings (singleton, likely_upper, likely_lower, relink_on) VALUES (TRUE, $1, $2, $3)`, saved...)
		}
	})

	// The table as 0.29.240 to 0.29.243 created it: no row yet, both band
	// columns NOT NULL.
	mustExecRetry(ctx, t, store, `DELETE FROM aveloxis_ops.advisory_settings`)
	mustExecRetry(ctx, t, store, `ALTER TABLE aveloxis_ops.advisory_settings ALTER COLUMN likely_upper SET NOT NULL, ALTER COLUMN likely_lower SET NOT NULL`)
	if err := store.SetAdvisoryRelink(ctx, true); err == nil {
		t.Fatal("the re-link switch was stored on the older shape: the fixture does not reproduce it")
	}

	for run := 1; run <= 2; run++ {
		var errs []error
		migrateAdvisoryStore(ctx, store, logger, &errs)
		if len(errs) > 0 {
			t.Fatalf("migrate run %d: %v", run, errs)
		}
	}
	var upperNullable, lowerNullable string
	if err := store.pool.QueryRow(ctx, `SELECT
		(SELECT is_nullable FROM information_schema.columns WHERE table_schema = 'aveloxis_ops' AND table_name = 'advisory_settings' AND column_name = 'likely_upper'),
		(SELECT is_nullable FROM information_schema.columns WHERE table_schema = 'aveloxis_ops' AND table_name = 'advisory_settings' AND column_name = 'likely_lower')`).
		Scan(&upperNullable, &lowerNullable); err != nil {
		t.Fatal(err)
	}
	if upperNullable != "YES" || lowerNullable != "YES" {
		t.Errorf("after the migrate: likely_upper nullable %s, likely_lower nullable %s; want both YES", upperNullable, lowerNullable)
	}
	if err := store.SetAdvisoryRelink(ctx, true); err != nil {
		t.Fatalf("the re-link switch after the migrate: %v", err)
	}
	var upper, lower *float64
	var relink bool
	if err := store.pool.QueryRow(ctx, `SELECT likely_upper, likely_lower, relink_on FROM aveloxis_ops.advisory_settings WHERE singleton`).
		Scan(&upper, &lower, &relink); err != nil {
		t.Fatal(err)
	}
	if upper != nil || lower != nil || !relink {
		t.Errorf("the settings row: band %v / %v, relink %v; want no band and the switch on", upper, lower, relink)
	}
}
