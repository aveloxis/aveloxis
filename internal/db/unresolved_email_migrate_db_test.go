// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/srctest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The 0.30.5 migrate step of the unresolved-address record
// (migrateUnresolvedEmailRecord): the stamp column, the dedup by folded
// address, and the unique index on lower(email) that is built only after
// the dedup (SR-1), CONCURRENTLY (SR-2). Every test here leaves the
// package's database with a valid index and none of its own rows.

// ueMarker ends every address these tests store.
const ueMarker = "@ue-migrate.invalid"

// ueIndex is what the catalog holds of the unique index.
type ueIndex struct {
	oid           uint32
	valid, unique bool
	// ready: new rows are entered in it (and, for a unique index, refused
	// when they are duplicates) even while it is not valid.
	ready bool
	def   string
}

// readUEIndex reads the index, ok false when there is none.
func readUEIndex(ctx context.Context, t *testing.T, store *PostgresStore) (ueIndex, bool) {
	t.Helper()
	var ix ueIndex
	err := store.pool.QueryRow(ctx, `
		SELECT c.oid, i.indisvalid, i.indisunique, i.indisready, pg_get_indexdef(c.oid)
		FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'aveloxis_data' AND c.relname = $1`, unresolvedEmailFoldedUniqueIndex).Scan(&ix.oid, &ix.valid, &ix.unique, &ix.ready, &ix.def)
	if errors.Is(err, pgx.ErrNoRows) {
		return ueIndex{}, false
	}
	if err != nil {
		t.Fatalf("reading %s: %v", unresolvedEmailFoldedUniqueIndex, err)
	}
	return ix, true
}

// ueLog is the records one run of the step logged.
type ueLog struct{ records []map[string]any }

// with returns the records of a level whose message holds the text.
func (l ueLog) with(level, text string) []map[string]any {
	var out []map[string]any
	for _, r := range l.records {
		msg, _ := r["msg"].(string)
		if r["level"] == level && strings.Contains(msg, text) {
			out = append(out, r)
		}
	}
	return out
}

// runUEStep runs the migrate step with a capturing logger and returns what
// it logged and the step errors it collected.
func runUEStep(ctx context.Context, t *testing.T, store *PostgresStore) (ueLog, []error) {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var errs []error
	migrateUnresolvedEmailRecord(ctx, store, logger, &errs)
	var l ueLog
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var m map[string]any
		if line != "" && json.Unmarshal([]byte(line), &m) == nil {
			l.records = append(l.records, m)
		}
	}
	return l, errs
}

// ueFixture connects, removes this file's rows and, when the test ends,
// removes them again and runs the step so that the package's other tests
// find the index valid.
func ueFixture(t *testing.T) (*PostgresStore, context.Context) {
	t.Helper()
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	clean := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.unresolved_commit_emails WHERE lower(email) LIKE '%' || $1`, ueMarker)
	}
	clean()
	t.Cleanup(func() {
		unresolvedEmailMigrateHook = nil
		clean()
		if _, errs := runUEStep(context.Background(), t, store); len(errs) > 0 {
			t.Errorf("restoring the unresolved-address index for the package's other tests: %v", errs)
		}
		if ix, ok := readUEIndex(context.Background(), t, store); !ok || !ix.valid {
			t.Errorf("the package's database is left without a valid %s (present %v, %+v)", unresolvedEmailFoldedUniqueIndex, ok, ix)
		}
	})
	return store, ctx
}

// dropUEIndex removes the index, as on a database that has never run the
// step (or whose operator dropped it).
func dropUEIndex(ctx context.Context, t *testing.T, store *PostgresStore) {
	t.Helper()
	mustExecRetry(ctx, t, store, `DROP INDEX IF EXISTS aveloxis_data.`+unresolvedEmailFoldedUniqueIndex)
}

// ueRow is one stored row of these tests.
type ueRow struct {
	id    int64
	email string
	stamp *time.Time
}

// ueRows reads this file's rows in id order.
func ueRows(ctx context.Context, t *testing.T, store *PostgresStore) []ueRow {
	t.Helper()
	rows, err := store.pool.Query(ctx, `
		SELECT email_unresolved_id, email, last_tried_at FROM aveloxis_data.unresolved_commit_emails
		WHERE lower(email) LIKE '%' || $1 ORDER BY email_unresolved_id`, ueMarker)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []ueRow
	for rows.Next() {
		var r ueRow
		if err := rows.Scan(&r.id, &r.email, &r.stamp); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// seedUE inserts one row and returns its id. stamp nil stores NULL.
func seedUE(ctx context.Context, t *testing.T, store *PostgresStore, email string, stamp *time.Time) int64 {
	t.Helper()
	var id int64
	mustQueryRowRetry(ctx, t, store, `
		INSERT INTO aveloxis_data.unresolved_commit_emails (email, last_tried_at, tool_source, data_source)
		VALUES ($1, $2, 'aveloxis-commit-resolver', 'git') RETURNING email_unresolved_id`, &id, email, stamp)
	return id
}

// TestUnresolvedEmailDedupKeepsTheLowestIDAndTheNewestStamp: on a database
// whose record holds exact duplicates and case variants (production held
// both: the old writer raced, and compared exactly), the step keeps the
// first sighting of each address (the lowest id), carries the group's
// newest stamp onto it, removes the rest, and builds the unique index on
// lower(email): valid, unique, and it says how many rows it removed.
func TestUnresolvedEmailDedupKeepsTheLowestIDAndTheNewestStamp(t *testing.T) {
	store, ctx := ueFixture(t)
	dropUEIndex(ctx, t, store)

	at := func(daysAgo int) *time.Time {
		v := time.Now().UTC().Add(-time.Duration(daysAgo) * 24 * time.Hour).Truncate(time.Microsecond)
		return &v
	}
	// Group a: exact duplicates; the later row holds the only stamp.
	aKeep := seedUE(ctx, t, store, "a"+ueMarker, nil)
	seedUE(ctx, t, store, "a"+ueMarker, at(3))
	// Group b: three spellings; the kept row holds the OLDEST stamp and a
	// later row the newest.
	bKeep := seedUE(ctx, t, store, "B"+ueMarker, at(40))
	seedUE(ctx, t, store, "b"+ueMarker, at(2))
	seedUE(ctx, t, store, "b"+strings.ToUpper(ueMarker), nil)
	// Group c: one row, stamped: untouched.
	cKeep := seedUE(ctx, t, store, "c"+ueMarker, at(5))
	// Group d: duplicates, none stamped: the kept row stays unstamped.
	dKeep := seedUE(ctx, t, store, "D"+ueMarker, nil)
	seedUE(ctx, t, store, "d"+ueMarker, nil)
	// Group e: the kept row already holds the newest stamp.
	eKeep := seedUE(ctx, t, store, "e"+ueMarker, at(1))
	seedUE(ctx, t, store, "E"+ueMarker, at(9))
	// Group f: an address with outer space is another address to the
	// database (the fold is lower(email) and nothing else): both stay.
	fKeep := seedUE(ctx, t, store, "f"+ueMarker, nil)
	fSpace := seedUE(ctx, t, store, " f"+ueMarker, nil)
	// What the database itself calls one address, before the step.
	var groups, total int
	if err := store.pool.QueryRow(ctx, `SELECT count(DISTINCT lower(email)), count(*) FROM aveloxis_data.unresolved_commit_emails
		WHERE lower(email) LIKE '%' || $1`, ueMarker).Scan(&groups, &total); err != nil {
		t.Fatal(err)
	}
	if groups != 7 || total != 12 {
		t.Fatalf("seeded %d rows in %d folded groups, want 12 in 7", total, groups)
	}

	l, errs := runUEStep(ctx, t, store)
	if len(errs) > 0 {
		t.Fatalf("the step: %v", errs)
	}

	want := map[int64]*time.Time{aKeep: at(3), bKeep: at(2), cKeep: at(5), dKeep: nil, eKeep: at(1), fKeep: nil, fSpace: nil}
	got := ueRows(ctx, t, store)
	if len(got) != len(want) {
		t.Fatalf("%d rows left, want %d (one per folded address): %+v", len(got), len(want), got)
	}
	for _, r := range got {
		w, kept := want[r.id]
		if !kept {
			t.Errorf("row %d (%q) was kept; the lowest id of its group must be the one kept", r.id, r.email)
			continue
		}
		switch {
		case w == nil && r.stamp != nil:
			t.Errorf("row %d (%q): stamp %v, want none", r.id, r.email, r.stamp)
		case w != nil && (r.stamp == nil || r.stamp.Sub(*w).Abs() > time.Second):
			t.Errorf("row %d (%q): stamp %v, want the group's newest (about %v)", r.id, r.email, r.stamp, w)
		}
	}

	ix, ok := readUEIndex(ctx, t, store)
	if !ok || !ix.valid || !ix.unique {
		t.Fatalf("the index after the step: present %v, %+v; want valid and unique", ok, ix)
	}
	if !strings.Contains(ix.def, "lower(email)") || strings.Contains(ix.def, "WHERE") {
		t.Errorf("the index is not a plain index on lower(email): %s", ix.def)
	}
	// It says what it removed: the operator compares the number with the
	// count taken before the deploy.
	removed := l.with("INFO", "removed duplicate rows of unresolved_commit_emails")
	if len(removed) != 1 {
		t.Fatalf("want one INFO line with the removed rows, got %d in %+v", len(removed), l.records)
	}
	if n, _ := removed[0]["rows_deleted"].(float64); n < 5 {
		t.Errorf("rows_deleted = %v, want at least the 5 rows of this test", removed[0]["rows_deleted"])
	}
	// The index refuses a second spelling of a stored address from now on.
	_, err := store.pool.Exec(ctx, `INSERT INTO aveloxis_data.unresolved_commit_emails (email) VALUES ($1)`, "A"+ueMarker)
	if err == nil {
		t.Fatal("a case variant of a stored address was inserted over the unique index")
	}
}

// TestUnresolvedEmailMigrateIsANoOpOnceTheIndexIsValid: a later migrate
// finds the valid index and does nothing: no dedup pass, no rebuild (the
// index is the same object), no line about removed rows.
func TestUnresolvedEmailMigrateIsANoOpOnceTheIndexIsValid(t *testing.T) {
	store, ctx := ueFixture(t)
	if _, errs := runUEStep(ctx, t, store); len(errs) > 0 {
		t.Fatalf("the first run: %v", errs)
	}
	before, ok := readUEIndex(ctx, t, store)
	if !ok || !before.valid {
		t.Fatalf("no valid index after the first run: %v %+v", ok, before)
	}
	kept := seedUE(ctx, t, store, "noop"+ueMarker, nil)

	dedupRan := 0
	unresolvedEmailMigrateHook = func(at string) {
		if at == ueAfterDedup {
			dedupRan++
		}
	}
	l, errs := runUEStep(ctx, t, store)
	unresolvedEmailMigrateHook = nil
	if len(errs) > 0 {
		t.Fatalf("the second run: %v", errs)
	}
	if dedupRan != 0 {
		t.Errorf("the dedup ran %d time(s) on a database whose index is valid", dedupRan)
	}
	after, ok := readUEIndex(ctx, t, store)
	if !ok || !after.valid || after.oid != before.oid {
		t.Errorf("the index was rebuilt or lost: before %+v, after %+v (present %v)", before, after, ok)
	}
	if n := len(l.with("INFO", "removed duplicate rows")) + len(l.with("WARN", "")) + len(l.with("ERROR", "")); n != 0 {
		t.Errorf("a no-op run logged %d line(s) about its work: %+v", n, l.records)
	}
	if rows := ueRows(ctx, t, store); len(rows) != 1 || rows[0].id != kept {
		t.Errorf("rows after the no-op run: %+v, want the one seeded row", rows)
	}
}

// TestUnresolvedEmailIndexIsSkippedWhileDuplicatesRemain: rows that are
// duplicates when the step counts them (inserted between its dedup and its
// count, here by the seam; a serve left running beside the migrate would be
// the real cause) make it WARN with the count and what to run, and skip
// the index: the migrate does not fail for it (SR-1), no INVALID index is
// left, and the next migrate removes them and builds it.
func TestUnresolvedEmailIndexIsSkippedWhileDuplicatesRemain(t *testing.T) {
	store, ctx := ueFixture(t)
	dropUEIndex(ctx, t, store)
	first := seedUE(ctx, t, store, "late"+ueMarker, nil)

	unresolvedEmailMigrateHook = func(at string) {
		if at == ueAfterDedup {
			seedUE(ctx, t, store, "LATE"+ueMarker, nil)
		}
	}
	l, errs := runUEStep(ctx, t, store)
	unresolvedEmailMigrateHook = nil
	if len(errs) > 0 {
		t.Fatalf("duplicates that remain must not fail the migrate: %v", errs)
	}
	if _, ok := readUEIndex(ctx, t, store); ok {
		t.Fatal("an index exists although duplicates remained when the step counted them")
	}
	warns := l.with("WARN", "duplicate addresses remain in unresolved_commit_emails")
	if len(warns) != 1 {
		t.Fatalf("want one WARN about the remaining duplicates, got %+v", l.records)
	}
	if n, _ := warns[0]["duplicate_groups"].(float64); n < 1 {
		t.Errorf("duplicate_groups = %v, want at least 1", warns[0]["duplicate_groups"])
	}
	if hint, _ := warns[0]["hint"].(string); !strings.Contains(hint, "aveloxis migrate") {
		t.Errorf("the WARN does not say what to run: %v", warns[0])
	}

	// The next migrate: the duplicates go, the index is built.
	if _, errs := runUEStep(ctx, t, store); len(errs) > 0 {
		t.Fatalf("the next run: %v", errs)
	}
	if ix, ok := readUEIndex(ctx, t, store); !ok || !ix.valid || !ix.unique {
		t.Fatalf("the next migrate did not build the index: present %v, %+v", ok, ix)
	}
	if rows := ueRows(ctx, t, store); len(rows) != 1 || rows[0].id != first {
		t.Errorf("rows after the next migrate: %+v, want only the first sighting (id %d)", rows, first)
	}
}

// TestUnresolvedEmailInvalidLeftoverIndexIsRebuilt: a build that failed or
// was stopped (here one run by hand over duplicates) leaves an INVALID
// index of the name. The step does not take it for the index: it drops the
// leftover first, then dedups, and builds a valid one.
func TestUnresolvedEmailInvalidLeftoverIndexIsRebuilt(t *testing.T) {
	store, ctx := ueFixture(t)
	dropUEIndex(ctx, t, store)
	first := seedUE(ctx, t, store, "left"+ueMarker, nil)
	stamp := time.Now().UTC().Add(-48 * time.Hour).Truncate(time.Microsecond)
	seedUE(ctx, t, store, "LEFT"+ueMarker, &stamp)
	// A concurrent unique build over duplicates fails and leaves the index
	// INVALID.
	if _, err := store.pool.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY `+unresolvedEmailFoldedUniqueIndex+
		` ON aveloxis_data.unresolved_commit_emails (lower(email))`); err == nil {
		t.Fatal("the fixture's build over duplicates must fail")
	}
	leftover, ok := readUEIndex(ctx, t, store)
	if !ok || leftover.valid {
		t.Fatalf("the fixture did not leave an INVALID index: present %v, %+v", ok, leftover)
	}

	l, errs := runUEStep(ctx, t, store)
	if len(errs) > 0 {
		t.Fatalf("the step over an INVALID leftover: %v", errs)
	}
	ix, ok := readUEIndex(ctx, t, store)
	if !ok || !ix.valid || !ix.unique {
		t.Fatalf("the index after the step: present %v, %+v; want valid and unique", ok, ix)
	}
	if ix.oid == leftover.oid {
		t.Error("the INVALID leftover was kept as the index")
	}
	if len(l.with("WARN", "dropping invalid index")) != 1 {
		t.Errorf("the drop of the leftover was not logged: %+v", l.records)
	}
	rows := ueRows(ctx, t, store)
	if len(rows) != 1 || rows[0].id != first {
		t.Fatalf("rows after the step: %+v, want only the first sighting (id %d)", rows, first)
	}
	if rows[0].stamp == nil || !rows[0].stamp.Equal(stamp) {
		t.Errorf("the kept row's stamp is %v, want its duplicate's (%v)", rows[0].stamp, stamp)
	}
	// The leftover is dropped BEFORE the dedup: the first thing the step
	// says is the drop, and the removal of the duplicate comes after it.
	var order []string
	for _, r := range l.records {
		msg, _ := r["msg"].(string)
		switch {
		case strings.Contains(msg, "dropping invalid index"):
			order = append(order, "drop")
		case strings.Contains(msg, "removed duplicate rows"):
			order = append(order, "dedup")
		}
	}
	if strings.Join(order, ",") != "drop,dedup" {
		t.Errorf("the step's order was %v, want the drop of the leftover and then the dedup", order)
	}
}

// TestUnresolvedEmailMigrateAddsTheColumnBeforeItsDedup: a database that
// ran 0.30.4 has the table without last_tried_at. The step adds the column
// first (SR-8) and its dedup, which reads the column, runs after: one
// migrate, no error, nothing left for a second.
func TestUnresolvedEmailMigrateAddsTheColumnBeforeItsDedup(t *testing.T) {
	store, ctx := ueFixture(t)
	dropUEIndex(ctx, t, store)
	mustExecRetry(ctx, t, store, `ALTER TABLE aveloxis_data.unresolved_commit_emails DROP COLUMN IF EXISTS last_tried_at`)
	// The 0.30.4 shape of the rows: no stamp column at all.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.unresolved_commit_emails (email) VALUES ($1), ($2)`, "old"+ueMarker, "OLD"+ueMarker)

	if _, errs := runUEStep(ctx, t, store); len(errs) > 0 {
		t.Fatalf("the first migrate of a 0.30.4 database must pass (a failure that passes on retry is a defect): %v", errs)
	}
	rows := ueRows(ctx, t, store)
	if len(rows) != 1 || rows[0].email != "old"+ueMarker || rows[0].stamp != nil {
		t.Errorf("rows after the step: %+v, want the first sighting, unstamped (no backfill of stamps)", rows)
	}
	if ix, ok := readUEIndex(ctx, t, store); !ok || !ix.valid || !ix.unique {
		t.Errorf("the index after the step: present %v, %+v", ok, ix)
	}
	var nullable string
	if err := store.pool.QueryRow(ctx, `SELECT is_nullable FROM information_schema.columns
		WHERE table_schema = 'aveloxis_data' AND table_name = 'unresolved_commit_emails' AND column_name = 'last_tried_at'`).Scan(&nullable); err != nil || nullable != "YES" {
		t.Errorf("last_tried_at: is_nullable %q, err %v; want a nullable column", nullable, err)
	}
}

// TestUnresolvedEmailMigrateDoesNotReadAFailedProbeAsNoIndex: the probe of
// the index failing is the step's error (SR-5), and nothing is deleted on
// the strength of it.
func TestUnresolvedEmailMigrateDoesNotReadAFailedProbeAsNoIndex(t *testing.T) {
	store, ctx := ueFixture(t)
	dropUEIndex(ctx, t, store)
	seedUE(ctx, t, store, "probe"+ueMarker, nil)
	seedUE(ctx, t, store, "PROBE"+ueMarker, nil)

	stopped, cancel := context.WithCancel(ctx)
	cancel()
	dedupRan := 0
	unresolvedEmailMigrateHook = func(at string) {
		if at == ueAfterDedup {
			dedupRan++
		}
	}
	var errs []error
	ensureUnresolvedEmailFoldedUnique(stopped, store, slog.New(slog.NewTextHandler(io.Discard, nil)), &errs)
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "probe "+unresolvedEmailFoldedUniqueIndex) {
		t.Fatalf("a probe that cannot run must be the step's one error, got %v", errs)
	}
	// And the whole step, whose first statement (the column) fails the same
	// way, tries nothing after it.
	if _, errs := runUEStep(stopped, t, store); len(errs) != 1 {
		t.Errorf("the step over a stopped context: %d errors (%v), want the column's alone", len(errs), errs)
	}
	unresolvedEmailMigrateHook = nil
	if dedupRan != 0 {
		t.Error("the dedup went on after a failed probe")
	}
	if rows := ueRows(ctx, t, store); len(rows) != 2 {
		t.Errorf("rows after the failed step: %+v, want both left", rows)
	}
}

// TestDataVerifyReportsTheUnresolvedEmailIndex: data-verify says whether
// the unique index is there. The migrate only warns, and goes on, when
// duplicates or an address too long to index keep it from building it, so
// without this check nothing would notice a database left without it.
// Missing or INVALID is a WARN that says what to run, each for its own
// causes (the
// resolver works without the index, more slowly and without the guarantee
// of one row per address); a lookup that fails is a failed probe.
func TestDataVerifyReportsTheUnresolvedEmailIndex(t *testing.T) {
	store, ctx := ueFixture(t)
	if _, errs := runUEStep(ctx, t, store); len(errs) > 0 {
		t.Fatalf("the step: %v", errs)
	}
	if r := verifyFinding(ctx, t, store, unresolvedEmailIndexCheck); r.Severity != "OK" || !strings.Contains(r.Detail, unresolvedEmailFoldedUniqueIndex) {
		t.Fatalf("a migrated database has the index: %+v", r)
	}

	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if r := verifyFinding(stopped, t, store, unresolvedEmailIndexCheck); r.Severity != "FAIL" || !strings.Contains(r.Detail, "probe failed") ||
		strings.Contains(r.Detail, "missing") {
		t.Errorf("a failed lookup must be a failed probe, never a missing index: %+v", r)
	}

	dropUEIndex(ctx, t, store)
	r := verifyFinding(ctx, t, store, unresolvedEmailIndexCheck)
	for _, want := range []string{"Rows that are duplicates", "Stop every aveloxis process", "too long to be an index entry", "The migrate's own warning says which"} {
		if !strings.Contains(r.Detail, want) {
			t.Errorf("data-verify's warning does not name both causes of a missing index (%q): %s", want, r.Detail)
		}
	}
	if r.Severity != "WARN" || !strings.Contains(r.Detail, unresolvedEmailFoldedUniqueIndex+" is missing") || !strings.Contains(r.Detail, DeployStepsAdvice) {
		t.Errorf("a database without the index: %+v; want a WARN that says it is missing and what to run", r)
	}

	seedUE(ctx, t, store, "dv"+ueMarker, nil)
	seedUE(ctx, t, store, "DV"+ueMarker, nil)
	if _, err := store.pool.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY `+unresolvedEmailFoldedUniqueIndex+
		` ON aveloxis_data.unresolved_commit_emails (lower(email))`); err == nil {
		t.Fatal("the fixture's build over duplicates must fail")
	}
	r = verifyFinding(ctx, t, store, unresolvedEmailIndexCheck)
	if r.Severity != "WARN" || !strings.Contains(r.Detail, unresolvedEmailFoldedUniqueIndex+" is INVALID") {
		t.Errorf("a database with an INVALID index: %+v; want a WARN that says so", r)
	}
	// An INVALID index is not one of the migrate's two warning cases (each
	// of those drops what its build left): the text names its own causes
	// and what the next migrate does, and does not send the reader to a
	// warning the migrate never gave.
	for _, want := range []string{"failed or was stopped", "drops the INVALID index and builds it again", DeployStepsAdvice} {
		if !strings.Contains(r.Detail, want) {
			t.Errorf("the INVALID warning does not say %q: %s", want, r.Detail)
		}
	}
	for _, not := range []string{"in two cases", "too long to be an index entry", "met a duplicate"} {
		if strings.Contains(r.Detail, not) {
			t.Errorf("the INVALID warning says %q, which is a cause of a MISSING index: %s", not, r.Detail)
		}
	}
}

// TestUnresolvedEmailIndexFindingNeverReadsAnUnknownStateAsGood: any state
// but 'valid' is a WARN.
func TestUnresolvedEmailIndexFindingNeverReadsAnUnknownStateAsGood(t *testing.T) {
	for _, tc := range []struct{ state, severity string }{
		{"valid", "OK"}, {"missing", "WARN"}, {"invalid", "WARN"}, {"", "WARN"}, {"something else", "WARN"},
	} {
		r := unresolvedEmailIndexFinding(tc.state)
		if r.Check != unresolvedEmailIndexCheck || r.Severity != tc.severity {
			t.Errorf("state %q: %s %q; want %s %q", tc.state, r.Severity, r.Check, tc.severity, unresolvedEmailIndexCheck)
		}
		if tc.severity == "WARN" && !strings.Contains(r.Detail, DeployStepsAdvice) {
			t.Errorf("state %q: the warning does not say what to run: %s", tc.state, r.Detail)
		}
	}
}

// TestUnresolvedEmailMigrateAnalyzesAValidIndexWithoutStatistics: PostgreSQL
// gathers an expression's statistics when the table is analyzed, never when
// the index is built, and the migrate analyzes for every expression index
// it builds (execCreateIndexConcurrently). That ANALYZE can fail after the
// build succeeded. The next migrate finds the index valid: it must not run
// the dedup again, and it must still reach the step that analyzes, or the
// index would stay without statistics until something else analyzed the
// table.
func TestUnresolvedEmailMigrateAnalyzesAValidIndexWithoutStatistics(t *testing.T) {
	store, ctx := ueFixture(t)
	dropUEIndex(ctx, t, store)
	// An empty table is never given statistics: the index needs rows.
	for i := range 20 {
		seedUE(ctx, t, store, fmt.Sprintf("stats%02d%s", i, ueMarker), nil)
	}
	// A valid index nobody has analyzed for: built by hand, as a migrate
	// whose ANALYZE failed leaves it.
	mustExecRetry(ctx, t, store, `CREATE UNIQUE INDEX `+unresolvedEmailFoldedUniqueIndex+` ON aveloxis_data.unresolved_commit_emails (lower(email))`)
	hasStatistics := func() bool {
		t.Helper()
		var ok bool
		if err := store.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stats WHERE schemaname = 'aveloxis_data' AND tablename = $1)`,
			unresolvedEmailFoldedUniqueIndex).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if hasStatistics() {
		t.Fatal("the fixture's new index already has statistics")
	}
	before, _ := readUEIndex(ctx, t, store)

	dedupRan := 0
	unresolvedEmailMigrateHook = func(at string) {
		if at == ueAfterDedup {
			dedupRan++
		}
	}
	l, errs := runUEStep(ctx, t, store)
	unresolvedEmailMigrateHook = nil
	if len(errs) > 0 {
		t.Fatalf("the step: %v", errs)
	}
	if dedupRan != 0 {
		t.Error("the dedup ran although the index is valid")
	}
	if !hasStatistics() {
		t.Errorf("the valid index still has no statistics after the migrate: %+v", l.records)
	}
	if after, ok := readUEIndex(ctx, t, store); !ok || !after.valid || after.oid != before.oid {
		t.Errorf("the index was rebuilt or lost: before %+v, after %+v", before, after)
	}
}

// ueTooLong is an address PostgreSQL cannot index: a btree entry holds at
// most about a third of a page (2,704 bytes on the usual 8 kB page), and
// this is 4,000 characters of text that does not compress.
func ueTooLong(t *testing.T) string {
	t.Helper()
	b := make([]byte, 2000)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(b) + ueMarker
}

// tooLongWarns returns the step's warnings about an address too long to
// index.
func (l ueLog) tooLongWarns() []map[string]any {
	return l.with("WARN", "too long to index")
}

// TestUnresolvedEmailMigrateSkipsTheIndexOverAnAddressTooLongToIndex: a
// database can hold an address whose lower(email) is too long for a btree
// entry (nothing bounded it before there was an index). PostgreSQL refuses
// the unique build over it (SQLSTATE 54000). That is the data's state, not
// a failed migration: the step warns, once, with what the operator can do,
// leaves NO index behind (an INVALID one would make data-verify fail), and
// the migrate goes on and stamps. Every later migrate does the same until
// the row is removed by hand; the next one then builds the index. The row
// is never deleted here and no length is compared anywhere.
func TestUnresolvedEmailMigrateSkipsTheIndexOverAnAddressTooLongToIndex(t *testing.T) {
	store, ctx := ueFixture(t)
	dropUEIndex(ctx, t, store)
	long := ueTooLong(t)
	longID := seedUE(ctx, t, store, long, nil)

	// Measured, not assumed: what PostgreSQL itself does with a concurrent
	// unique build over such a row, and what it leaves: the build is refused
	// with SQLSTATE 54000, and an index of the name stays behind that is
	// neither valid nor ready (it was refused while it was first being
	// built, before PostgreSQL enters new rows in it).
	_, err := store.pool.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY `+unresolvedEmailFoldedUniqueIndex+
		` ON aveloxis_data.unresolved_commit_emails (lower(email))`)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "54000" {
		t.Fatalf("a build over an address too long to index: %v; want SQLSTATE 54000 (program_limit_exceeded)", err)
	}
	leftover, ok := readUEIndex(ctx, t, store)
	if !ok || leftover.valid || leftover.ready {
		t.Fatalf("the refused build leaves: present %v, %+v; this test was written for an index of the name left behind, not valid and not ready", ok, leftover)
	}
	// A duplicate pair beside it: the dedup still has its work to do.
	first := seedUE(ctx, t, store, "short"+ueMarker, nil)
	seedUE(ctx, t, store, "SHORT"+ueMarker, nil)

	check := func(run string, l ueLog, errs []error) {
		t.Helper()
		if len(errs) > 0 {
			t.Fatalf("%s: an address too long to index failed the migrate: %v", run, errs)
		}
		warns := l.tooLongWarns()
		if len(warns) != 1 {
			t.Fatalf("%s: want one WARN about the address too long to index, got %d in %+v", run, len(warns), l.records)
		}
		w := warns[0]
		if step, _ := w["step"].(string); step != "create index "+unresolvedEmailFoldedUniqueIndex {
			t.Errorf("%s: the WARN names the step %q", run, w["step"])
		}
		if e, _ := w["error"].(string); !strings.Contains(e, "54000") {
			t.Errorf("%s: the WARN does not carry PostgreSQL's refusal: %q", run, w["error"])
		}
		hint, _ := w["hint"].(string)
		for _, want := range []string{"among the longest", "not always the longest", "there can be several", "remove", "by hand", "no unique index", "works without it", DeployStepsAdvice} {
			if !strings.Contains(hint, want) {
				t.Errorf("%s: the hint does not say %q: %s", run, want, hint)
			}
		}
		if n := len(l.with("ERROR", "")); n != 0 {
			t.Errorf("%s: %d ERROR line(s) for a step that only warns: %+v", run, n, l.records)
		}
		// No index of the name is left, valid or not: the table simply has
		// no unique index, which data-verify reports as a WARN.
		if ix, ok := readUEIndex(ctx, t, store); ok {
			t.Errorf("%s: an index is left behind: %+v", run, ix)
		}
		r := verifyFinding(ctx, t, store, unresolvedEmailIndexCheck)
		if r.Severity != "WARN" || !strings.Contains(r.Detail, "is missing") {
			t.Errorf("%s: data-verify says %+v; want a WARN that the index is missing", run, r)
		}
		// It names THIS cause too, and does not promise that migrating again
		// builds the index over it.
		for _, want := range []string{"too long to be an index entry", "migrating again does not build it", "removed by hand"} {
			if !strings.Contains(r.Detail, want) {
				t.Errorf("%s: data-verify's warning does not say %q: %s", run, want, r.Detail)
			}
		}
		// Nothing was deleted for it, and the dedup still ran.
		rows := ueRows(ctx, t, store)
		if len(rows) != 2 || rows[0].id != longID || rows[0].email != long || rows[1].id != first {
			t.Errorf("%s: rows %d; want the long address kept as it is and the duplicate pair reduced to its first sighting", run, len(rows))
		}
	}

	// The first migrate meets the INVALID leftover of the refused build
	// above, and handles it as it handles any INVALID leftover.
	l, errs := runUEStep(ctx, t, store)
	check("the first migrate", l, errs)
	if len(l.with("WARN", "dropping invalid index")) != 1 {
		t.Errorf("the first migrate did not drop the INVALID leftover it found as it drops any: %+v", l.records)
	}
	// A second migrate over the same row: the same.
	l, errs = runUEStep(ctx, t, store)
	check("the second migrate", l, errs)
	if len(l.with("WARN", "dropping invalid index")) != 0 {
		t.Errorf("the second migrate found a leftover to drop: the first one left an index behind: %+v", l.records)
	}

	// The operator removes the row; the next migrate builds the index.
	mustExecRetry(ctx, t, store, `DELETE FROM aveloxis_data.unresolved_commit_emails WHERE email_unresolved_id = $1`, longID)
	l, errs = runUEStep(ctx, t, store)
	if len(errs) > 0 || len(l.tooLongWarns()) != 0 {
		t.Fatalf("the migrate after the row was removed: errs %v, warnings %+v", errs, l.tooLongWarns())
	}
	if ix, ok := readUEIndex(ctx, t, store); !ok || !ix.valid || !ix.unique {
		t.Fatalf("the index after the row was removed: present %v, %+v; want valid and unique", ok, ix)
	}
}

// buildDuplicateWarns returns the step's warnings about a duplicate the
// build met.
func (l ueLog) buildDuplicateWarns() []map[string]any {
	return l.with("WARN", "a duplicate address appeared")
}

// TestUnresolvedEmailIndexIsSkippedWhenTheBuildMeetsADuplicate: the count
// that gates the build is a check, and the build acts after it. A duplicate
// committed in between (a serve left running beside the migrate) is found
// by the build itself: PostgreSQL refuses the unique build (SQLSTATE
// 23505). That is "duplicates remain", found a moment later, and it gets
// the same treatment: a WARN that says what to do, no index left behind
// (valid or not), the migrate succeeds, and the next migrate removes the
// duplicate and builds the index. Its warning is not the count's and not
// the too-long one's: the log says which of the three happened.
func TestUnresolvedEmailIndexIsSkippedWhenTheBuildMeetsADuplicate(t *testing.T) {
	store, ctx := ueFixture(t)
	dropUEIndex(ctx, t, store)
	first := seedUE(ctx, t, store, "raced"+ueMarker, nil)
	unresolvedEmailMigrateHook = func(at string) {
		if at == ueBeforeBuild {
			seedUE(ctx, t, store, "RACED"+ueMarker, nil)
		}
	}
	l, errs := runUEStep(ctx, t, store)
	unresolvedEmailMigrateHook = nil
	if len(errs) != 0 {
		t.Fatalf("a build that met a duplicate failed the migrate: %v", errs)
	}
	warns := l.buildDuplicateWarns()
	if len(warns) != 1 {
		t.Fatalf("want one WARN about the duplicate the build met, got %d in %+v", len(warns), l.records)
	}
	w := warns[0]
	if step, _ := w["step"].(string); step != "create index "+unresolvedEmailFoldedUniqueIndex {
		t.Errorf("the WARN names the step %q", w["step"])
	}
	if e, _ := w["error"].(string); !strings.Contains(e, "23505") {
		t.Errorf("the WARN does not carry PostgreSQL's refusal: %q", w["error"])
	}
	if hint, _ := w["hint"].(string); !strings.Contains(hint, "stop every aveloxis process") || !strings.Contains(hint, DeployStepsAdvice) {
		t.Errorf("the WARN does not say what to do: %q", w["hint"])
	}
	if n := len(l.with("ERROR", "")) + len(l.tooLongWarns()) + len(l.with("WARN", "duplicate addresses remain")); n != 0 {
		t.Errorf("%d line(s) of another kind (an ERROR, the too-long warning, the count's warning): %+v", n, l.records)
	}
	if ix, ok := readUEIndex(ctx, t, store); ok {
		t.Errorf("an index is left behind: %+v", ix)
	}
	if r := verifyFinding(ctx, t, store, unresolvedEmailIndexCheck); r.Severity != "WARN" || !strings.Contains(r.Detail, "is missing") {
		t.Errorf("data-verify says %+v; want a WARN that the index is missing", r)
	}
	// The next migrate: the duplicate goes, the index is built.
	if _, errs := runUEStep(ctx, t, store); len(errs) > 0 {
		t.Fatalf("the next migrate: %v", errs)
	}
	if ix, ok := readUEIndex(ctx, t, store); !ok || !ix.valid || !ix.unique {
		t.Fatalf("the next migrate did not build the index: present %v, %+v", ok, ix)
	}
	if rows := ueRows(ctx, t, store); len(rows) != 1 || rows[0].id != first {
		t.Errorf("rows after the next migrate: %+v, want the first sighting alone", rows)
	}
}

// TestUnresolvedEmailMigrateFailsOnAnyOtherBuildError: the build's two
// refusals that are the data's state (an entry too large, a duplicate) are
// warnings. A build that fails for any other reason (here its statements
// cannot run: the context ends between the count and the build) is the
// step's error: an ERROR line that names the step, the migrate fails and
// leaves no stamp, and no warning dresses it as a skip. The next migrate
// builds the index.
func TestUnresolvedEmailMigrateFailsOnAnyOtherBuildError(t *testing.T) {
	store, ctx := ueFixture(t)
	dropUEIndex(ctx, t, store)
	seedUE(ctx, t, store, "other"+ueMarker, nil)
	stopped, cancel := context.WithCancel(ctx)
	defer cancel()
	unresolvedEmailMigrateHook = func(at string) {
		if at == ueBeforeBuild {
			cancel()
		}
	}
	l, errs := runUEStep(stopped, t, store)
	unresolvedEmailMigrateHook = nil
	if len(errs) != 1 || !strings.Contains(errs[0].Error(), "create index "+unresolvedEmailFoldedUniqueIndex) || !errors.Is(errs[0], context.Canceled) {
		t.Fatalf("a build that could not run: step errors %v; want the one error of the build, named by its step", errs)
	}
	if len(l.tooLongWarns())+len(l.buildDuplicateWarns()) != 0 {
		t.Errorf("a failed build was logged as a skip: %+v", l.records)
	}
	errorLines := l.with("ERROR", "schema migration error")
	if len(errorLines) != 1 || errorLines[0]["step"] != "create index "+unresolvedEmailFoldedUniqueIndex {
		t.Errorf("want one ERROR line for the build's step, got %+v", errorLines)
	}
	if ix, ok := readUEIndex(ctx, t, store); ok && ix.valid {
		t.Fatalf("a valid index after a failed build: %+v", ix)
	}
	if _, errs := runUEStep(ctx, t, store); len(errs) > 0 {
		t.Fatalf("the next migrate: %v", errs)
	}
	if ix, ok := readUEIndex(ctx, t, store); !ok || !ix.valid || !ix.unique {
		t.Fatalf("the next migrate did not build the index: present %v, %+v", ok, ix)
	}
}

// TestUnresolvedEmailMigrateFailsClosedOnEachOfItsParts (SR-5): a part of
// the step that fails is the step's error, by name, and nothing after it
// runs on the strength of an answer it did not get. A dedup that failed is
// not "duplicates remain" (that warning would name the wrong cause and the
// migrate would stamp); a count that failed is not "no duplicates"; a drop
// of the INVALID leftover that failed is not "dropped".
func TestUnresolvedEmailMigrateFailsClosedOnEachOfItsParts(t *testing.T) {
	t.Run("the dedup", func(t *testing.T) {
		store, ctx := ueFixture(t)
		dropUEIndex(ctx, t, store)
		seedUE(ctx, t, store, "part"+ueMarker, nil)
		seedUE(ctx, t, store, "PART"+ueMarker, nil)
		// A trigger refuses the delete of this test's rows: the dedup
		// statement fails for a reason of its own.
		mustExecRetry(ctx, t, store, `CREATE OR REPLACE FUNCTION aveloxis_data.ue_test_refuse_delete() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'the test refuses this delete'; END $$`)
		t.Cleanup(func() {
			cleanupExecRetry(context.Background(), store, `DROP TRIGGER IF EXISTS ue_test_refuse_delete ON aveloxis_data.unresolved_commit_emails`)
			cleanupExecRetry(context.Background(), store, `DROP FUNCTION IF EXISTS aveloxis_data.ue_test_refuse_delete()`)
		})
		mustExecRetry(ctx, t, store, `CREATE TRIGGER ue_test_refuse_delete BEFORE DELETE ON aveloxis_data.unresolved_commit_emails
			FOR EACH ROW WHEN (lower(OLD.email) = 'part`+ueMarker+`') EXECUTE FUNCTION aveloxis_data.ue_test_refuse_delete()`)
		reached := map[string]bool{}
		unresolvedEmailMigrateHook = func(at string) { reached[at] = true }
		l, errs := runUEStep(ctx, t, store)
		unresolvedEmailMigrateHook = nil
		if len(errs) != 1 || !strings.Contains(errs[0].Error(), ": dedup: ") || !strings.Contains(errs[0].Error(), "the test refuses this delete") {
			t.Fatalf("a dedup that failed: step errors %v; want the dedup's one error", errs)
		}
		if len(reached) != 0 {
			t.Errorf("the step went on after its dedup failed: reached %v", reached)
		}
		if n := len(l.with("WARN", "")); n != 0 {
			t.Errorf("a failed dedup was logged as a warning (%d): %+v", n, l.records)
		}
		if lines := l.with("ERROR", "schema migration error"); len(lines) != 1 || !strings.HasSuffix(lines[0]["step"].(string), ": dedup") {
			t.Errorf("the ERROR line does not say which part failed: %+v", lines)
		}
		if _, ok := readUEIndex(ctx, t, store); ok {
			t.Error("an index was built after a failed dedup")
		}
		if rows := ueRows(ctx, t, store); len(rows) != 2 {
			t.Errorf("rows after the failed dedup: %+v, want both", rows)
		}
		cleanupExecRetry(ctx, store, `DROP TRIGGER IF EXISTS ue_test_refuse_delete ON aveloxis_data.unresolved_commit_emails`)
	})
	t.Run("the count", func(t *testing.T) {
		store, ctx := ueFixture(t)
		dropUEIndex(ctx, t, store)
		seedUE(ctx, t, store, "part"+ueMarker, nil)
		stopped, cancel := context.WithCancel(ctx)
		defer cancel()
		reached := map[string]bool{}
		unresolvedEmailMigrateHook = func(at string) {
			reached[at] = true
			if at == ueAfterDedup {
				cancel()
			}
		}
		l, errs := runUEStep(stopped, t, store)
		unresolvedEmailMigrateHook = nil
		if len(errs) != 1 || !strings.Contains(errs[0].Error(), ": count the duplicates that remain: ") {
			t.Fatalf("a count that failed: step errors %v; want the count's one error", errs)
		}
		if reached[ueBeforeBuild] {
			t.Error("the step went on to the build after its count failed")
		}
		if lines := l.with("ERROR", "schema migration error"); len(lines) != 1 || !strings.HasSuffix(lines[0]["step"].(string), ": count the duplicates that remain") {
			t.Errorf("the ERROR line does not say which part failed: %+v", lines)
		}
		if _, ok := readUEIndex(ctx, t, store); ok {
			t.Error("an index was built after a failed count")
		}
	})
	t.Run("the drop of the INVALID leftover", func(t *testing.T) {
		store, ctx := ueFixture(t)
		dropUEIndex(ctx, t, store)
		seedUE(ctx, t, store, "part"+ueMarker, nil)
		seedUE(ctx, t, store, "PART"+ueMarker, nil)
		if _, err := store.pool.Exec(ctx, `CREATE UNIQUE INDEX CONCURRENTLY `+unresolvedEmailFoldedUniqueIndex+
			` ON aveloxis_data.unresolved_commit_emails (lower(email))`); err == nil {
			t.Fatal("the fixture's build over duplicates must fail")
		}
		leftover, ok := readUEIndex(ctx, t, store)
		if !ok || leftover.valid {
			t.Fatalf("the fixture did not leave an INVALID index: present %v, %+v", ok, leftover)
		}
		stopped, cancel := context.WithCancel(ctx)
		defer cancel()
		reached := map[string]bool{}
		unresolvedEmailMigrateHook = func(at string) {
			reached[at] = true
			if at == ueBeforeLeftoverDrop {
				cancel()
			}
		}
		l, errs := runUEStep(stopped, t, store)
		unresolvedEmailMigrateHook = nil
		if len(errs) != 1 || !strings.Contains(errs[0].Error(), ": drop the invalid "+unresolvedEmailFoldedUniqueIndex+": ") {
			t.Fatalf("a drop that failed: step errors %v; want the drop's one error", errs)
		}
		if !reached[ueBeforeLeftoverDrop] || reached[ueAfterDedup] || reached[ueBeforeBuild] {
			t.Errorf("the step went on after its drop failed: reached %v", reached)
		}
		if lines := l.with("ERROR", "schema migration error"); len(lines) != 1 || !strings.HasSuffix(lines[0]["step"].(string), ": drop the invalid "+unresolvedEmailFoldedUniqueIndex) {
			t.Errorf("the ERROR line does not say which part failed: %+v", lines)
		}
		if rows := ueRows(ctx, t, store); len(rows) != 2 {
			t.Errorf("the dedup ran although the leftover could not be dropped: rows %+v", rows)
		}
		if ix, ok := readUEIndex(ctx, t, store); !ok || ix.oid != leftover.oid {
			t.Errorf("the leftover after the failed drop: present %v, %+v", ok, ix)
		}
	})
}

// TestUnresolvedEmailDedupNeverMovesAStampBack: the dedup gives the kept
// row the newest stamp it read among the group. A writer that stamps the
// address while the dedup waits for its rows must win: the kept row then
// holds a NEWER stamp than the one the dedup read, and the carry must
// leave it (its guard is in the UPDATE's own WHERE, which PostgreSQL checks
// again against the row as it is after the wait). The stamp only moves
// forward, here too.
func TestUnresolvedEmailDedupNeverMovesAStampBack(t *testing.T) {
	store, ctx := ueFixture(t)
	dropUEIndex(ctx, t, store)
	old := time.Now().UTC().Add(-10 * 24 * time.Hour).Truncate(time.Microsecond)
	keep := seedUE(ctx, t, store, "epq"+ueMarker, nil)
	seedUE(ctx, t, store, "EPQ"+ueMarker, &old)

	// The writer stamps both rows of the address and does not commit yet.
	writer, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Rollback(context.Background()) }()
	if tag, err := writer.Exec(ctx, stampUnresolvedEmailSQL, "epq"+ueMarker); err != nil || tag.RowsAffected() != 2 {
		t.Fatalf("the writer's stamp: %d rows, %v", tag.RowsAffected(), err)
	}
	// The dedup reads the group (newest = 10 days ago) and waits on the
	// writer's row locks.
	done := make(chan error, 1)
	go func() {
		_, err := store.pool.Exec(ctx, dedupUnresolvedEmailsSQL)
		done <- err
	}()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var waiting int
		if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock' AND state = 'active'
			  AND query LIKE '%WITH grp AS%' AND pid <> pg_backend_pid()`).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("the dedup returned (%v) before the writer committed: it did not wait on the writer's rows", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the dedup never waited on the writer")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("the dedup: %v", err)
	}
	rows := ueRows(ctx, t, store)
	if len(rows) != 1 || rows[0].id != keep {
		t.Fatalf("rows after the dedup: %+v, want the kept row alone", rows)
	}
	if rows[0].stamp == nil || time.Since(*rows[0].stamp) > time.Hour {
		t.Errorf("the kept row's stamp is %v: the dedup put back the 10-day-old stamp it had read over the one the writer stored meanwhile", rows[0].stamp)
	}
}

// TestIndexBuildIsRetriedOnADeadlock: a CONCURRENTLY build can be chosen as
// the victim of a deadlock with ordinary statements, and the migrate tries
// it again. Shown with a statement that fails with the deadlock's SQLSTATE
// (40P01) the first time it runs and succeeds the second: through the
// shared helper every index goes through, and through its build half, which
// the unresolved-address step calls itself. Without the retry around the
// build, the first failure is the step's error.
func TestIndexBuildIsRetriedOnADeadlock(t *testing.T) {
	store, ctx := ueFixture(t)
	const seq = "aveloxis_data.ue_test_deadlock_once"
	t.Cleanup(func() { cleanupExecRetry(context.Background(), store, `DROP SEQUENCE IF EXISTS `+seq) })
	failsOnce := `DO $$ BEGIN IF nextval('` + seq + `') = 1 THEN RAISE EXCEPTION 'the test stands in for a deadlock' USING ERRCODE = '40P01'; END IF; END $$`
	for name, build := range map[string]func(logger *slog.Logger) error{
		"execCreateIndexConcurrently": func(logger *slog.Logger) error {
			var errs []error
			execCreateIndexConcurrently(ctx, store, logger, &errs, "aveloxis_data", "ue_test_no_such_index", failsOnce)
			return errors.Join(errs...)
		},
		"buildIndexConcurrently": func(logger *slog.Logger) error {
			return buildIndexConcurrently(ctx, store, logger, "create index ue_test_no_such_index", "aveloxis_data", "ue_test_no_such_index", failsOnce)
		},
	} {
		mustExecRetry(ctx, t, store, `DROP SEQUENCE IF EXISTS `+seq)
		mustExecRetry(ctx, t, store, `CREATE SEQUENCE `+seq)
		var buf bytes.Buffer
		if err := build(slog.New(slog.NewJSONHandler(&buf, nil))); err != nil {
			t.Errorf("%s: a build that deadlocked once failed the step: %v", name, err)
		}
		var runs int64
		if err := store.pool.QueryRow(ctx, `SELECT last_value FROM `+seq).Scan(&runs); err != nil || runs != 2 {
			t.Errorf("%s: the build statement ran %d time(s) (err %v), want 2: once as the deadlock's victim, once again", name, runs, err)
		}
		if !strings.Contains(buf.String(), "deadlocked") {
			t.Errorf("%s: the retry was not logged: %s", name, buf.String())
		}
	}
}

// TestStepOrderReaderSeesAStatementPassedAsAConstant: the reader of the
// migrate's steps (the step-order golden, and the check that no step names
// a column before it is added) reads a CONCURRENTLY build whose statement
// is a named constant, with the constant's own text, as it reads one whose
// statement is a literal at the call. Before, such a call matched nothing
// and the step dropped out of both without a word. A name that no file
// declares as a constant is an error, never a silent skip.
func TestStepOrderReaderSeesAStatementPassedAsAConstant(t *testing.T) {
	const head = `package db
func RunMigrations(ctx context.Context, pg *PostgresStore, logger *slog.Logger) error {
	var errs []error
	migrateStage1(ctx, pg, logger, &errs)
	return nil
}
`
	indexFirst := "func migrateStage1(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {\n" +
		"\texecCreateIndexConcurrently(ctx, pg, logger, errs, \"aveloxis_data\", \"idx_widgets_color\", widgetsColorIndexSQL)\n" +
		"\taddColumnIfMissing(ctx, pg, logger, errs, \"aveloxis_data.widgets\", \"color\", \"TEXT\")\n}\n"
	columnFirst := "func migrateStage1(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {\n" +
		"\taddColumnIfMissing(ctx, pg, logger, errs, \"aveloxis_data.widgets\", \"color\", \"TEXT\")\n" +
		"\texecCreateIndexConcurrently(ctx, pg, logger, errs, \"aveloxis_data\", \"idx_widgets_color\", widgetsColorIndexSQL)\n}\n"
	constant := "const widgetsColorIndexSQL = `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_widgets_color ON aveloxis_data.widgets (color)`\n"

	// The index is built before its column exists: flagged, by its name.
	res := migrationColumnOrderViolations(map[string]string{"planted.go": head + indexFirst, "planted_const.go": "package db\n" + constant})
	if res.err != nil {
		t.Fatal(res.err)
	}
	if len(res.violations) != 1 || !strings.Contains(res.violations[0], `"idx_widgets_color"`) || !strings.Contains(res.violations[0], "widgets.color") {
		t.Errorf("an index built by a constant statement before its column is added: violations %v, want the one", res.violations)
	}
	// In order: no violation, and the step is in the execution order.
	res = migrationColumnOrderViolations(map[string]string{"planted.go": head + columnFirst + constant})
	if res.err != nil || len(res.violations) != 0 {
		t.Fatalf("in order: err %v, violations %v", res.err, res.violations)
	}
	if got := strings.Join(res.order, "\n"); got != "add widgets.color (planted.go)\nstep idx_widgets_color (planted.go)" {
		t.Errorf("the execution order is:\n%s", got)
	}
	// A statement name the reader cannot read whole is an error that names
	// it, with the index built BEFORE its column in every case: a silent
	// skip would hide exactly that.
	for name, decl := range map[string]string{
		"declared nowhere":       "",
		"built from pieces":      "const widgetsColorIndexSQL = `CREATE INDEX CONCURRENTLY idx_widgets_color ON aveloxis_data.widgets (` + widgetsColorExpr + `)`\nconst widgetsColorExpr = `color`\n",
		"its first piece a name": "const widgetsColorIndexSQL = widgetsPrefix + `(color)`\nconst widgetsPrefix = `CREATE INDEX CONCURRENTLY idx_widgets_color ON aveloxis_data.widgets `\n",
		"in a const block":       "const (\n\twidgetsColorIndexSQL = `CREATE INDEX CONCURRENTLY idx_widgets_color ON aveloxis_data.widgets (color)`\n)\n",
		"a typed constant":       "const widgetsColorIndexSQL string = `CREATE INDEX CONCURRENTLY idx_widgets_color ON aveloxis_data.widgets (color)`\n",
		"double-quoted":          "const widgetsColorIndexSQL = \"CREATE INDEX CONCURRENTLY idx_widgets_color ON aveloxis_data.widgets (color)\"\n",
		"a variable":             "var widgetsColorIndexSQL = `CREATE INDEX CONCURRENTLY idx_widgets_color ON aveloxis_data.widgets (color)`\n",
	} {
		res = migrationColumnOrderViolations(map[string]string{"planted.go": head + indexFirst + decl})
		if res.err == nil || !strings.Contains(res.err.Error(), "widgetsColorIndexSQL") || !strings.Contains(res.err.Error(), "idx_widgets_color") {
			t.Errorf("a statement constant %s: err %v, violations %v; want an error that names the index and the constant", name, res.err, res.violations)
		}
	}
	// A name followed by a comma and a line break (a layout gofmt accepts)
	// is the same call and is read.
	trailingComma := strings.Replace(indexFirst, "widgetsColorIndexSQL)", "widgetsColorIndexSQL,\n\t)", 1)
	res = migrationColumnOrderViolations(map[string]string{"planted.go": head + trailingComma + constant})
	if res.err != nil || len(res.violations) != 1 {
		t.Errorf("the statement name followed by a comma and a line break: err %v, violations %v; want it read and flagged", res.err, res.violations)
	}
	// The reader's KNOWN LIMITS (stated at its pattern): a statement
	// argument of another shape is not read and not reported, as before
	// the constant alternative existed. Planted so that the limit is a
	// recorded fact: each of these builds its index before the column and
	// is NOT flagged.
	for name, arg := range map[string]string{
		"a function call":                     "widgetsColorIndex(schema)",
		"a concatenation that starts by name": "widgetsColorIndexSQL+` WHERE color <> ''`",
		"a selector":                          "idx.sql",
		"a parenthesised name":                "(widgetsColorIndexSQL)",
	} {
		call := strings.Replace(indexFirst, "widgetsColorIndexSQL)", arg+")", 1)
		res = migrationColumnOrderViolations(map[string]string{"planted.go": head + call + constant})
		if res.err != nil || len(res.violations) != 0 || strings.Contains(strings.Join(res.order, "\n"), "idx_widgets_color") {
			t.Errorf("known limit %q: err %v, violations %v, order %v; the reader's comment says such a call is not read (if it now is, move it out of the limits)", name, res.err, res.violations, res.order)
		}
	}
	// The real step is read: its line is in the order the golden holds.
	files := map[string]string{}
	for name, src := range srctest.PackageFiles(t, "internal/db", 30) {
		files[name[strings.LastIndex(name, "/")+1:]] = srctest.StripGoComments(src)
	}
	res = migrationColumnOrderViolations(files)
	if res.err != nil {
		t.Fatal(res.err)
	}
	found := false
	for _, line := range res.order {
		found = found || line == "step "+unresolvedEmailFoldedUniqueIndex+" (migrate.go)"
	}
	if !found {
		t.Errorf("the reader does not see the unresolved-address index step")
	}
}

// allPoolConnsReadOnly makes every idle connection of the store's pool
// start its transactions read-only (or puts that back). PostgreSQL then
// refuses a statement that writes, DDL included, with SQLSTATE 25006: a
// real refusal by the server that is neither a duplicate nor an entry too
// large. Called between two statements of a step, when every connection is
// idle; a connection the pool opens later starts with the default.
func allPoolConnsReadOnly(ctx context.Context, t *testing.T, store *PostgresStore, on bool) {
	t.Helper()
	value := "off"
	if on {
		value = "on"
	}
	conns := store.pool.AcquireAllIdle(ctx)
	if len(conns) == 0 {
		t.Fatal("the pool has no idle connection to set")
	}
	for _, c := range conns {
		if _, err := c.Exec(ctx, `SET default_transaction_read_only = `+value); err != nil {
			t.Errorf("setting default_transaction_read_only = %s: %v", value, err)
		}
		c.Release()
	}
}

// TestUnresolvedEmailMigrateFailsWhenPostgreSQLRefusesTheBuildForAnotherReason:
// the two refusals that are warnings are exactly SQLSTATE 23505 and 54000.
// Any other refusal of the CREATE by PostgreSQL is the step's error: here
// the server refuses the statement outright (25006, a read-only
// transaction), as it would for a missing permission, a lock or statement
// timeout or a full disk. The migrate fails with that error, named by its
// step; it is not logged as a duplicate or as an address too long, nothing
// is dropped on the strength of it, and the next migrate builds the index.
func TestUnresolvedEmailMigrateFailsWhenPostgreSQLRefusesTheBuildForAnotherReason(t *testing.T) {
	store, ctx := ueFixture(t)
	dropUEIndex(ctx, t, store)
	seedUE(ctx, t, store, "refused"+ueMarker, nil)
	t.Cleanup(func() { allPoolConnsReadOnly(context.Background(), t, store, false) })
	reached := map[string]bool{}
	unresolvedEmailMigrateHook = func(at string) {
		reached[at] = true
		if at == ueBeforeBuild {
			allPoolConnsReadOnly(ctx, t, store, true)
		}
	}
	l, errs := runUEStep(ctx, t, store)
	unresolvedEmailMigrateHook = nil
	allPoolConnsReadOnly(ctx, t, store, false)

	var pgErr *pgconn.PgError
	if len(errs) != 1 || !errors.As(errs[0], &pgErr) || pgErr.Code != "25006" {
		t.Fatalf("a build PostgreSQL refused for another reason: step errors %v; want its one error, SQLSTATE 25006", errs)
	}
	if !strings.HasPrefix(errs[0].Error(), "create index "+unresolvedEmailFoldedUniqueIndex+": ") {
		t.Errorf("the step error is not the build's: %v", errs[0])
	}
	if reached[ueBeforeRefusedBuildDrop] {
		t.Error("the step went on to drop a leftover, as it does for a refusal that is a warning")
	}
	if n := len(l.tooLongWarns()) + len(l.buildDuplicateWarns()) + len(l.with("WARN", "")); n != 0 {
		t.Errorf("a failed build was logged as a warning: %+v", l.records)
	}
	if lines := l.with("ERROR", "schema migration error"); len(lines) != 1 || lines[0]["step"] != "create index "+unresolvedEmailFoldedUniqueIndex {
		t.Errorf("want one ERROR line for the build's step, got %+v", lines)
	}
	if ix, ok := readUEIndex(ctx, t, store); ok && ix.valid {
		t.Fatalf("a valid index after a refused build: %+v", ix)
	}
	if _, errs := runUEStep(ctx, t, store); len(errs) > 0 {
		t.Fatalf("the next migrate: %v", errs)
	}
	if ix, ok := readUEIndex(ctx, t, store); !ok || !ix.valid || !ix.unique {
		t.Fatalf("the next migrate did not build the index: present %v, %+v", ok, ix)
	}
}

// TestUnresolvedEmailMigrateFailsWhenItCannotDropWhatARefusedBuildLeft: the
// two warnings promise that no index is left behind. When the drop of what
// the refused build left fails, the step does not warn and go on: it fails,
// by name, and leaves the stamp unwritten. Otherwise a migrate that "only
// warned" would leave an INVALID index, which data-verify reports as a
// failure, and after some refusals one that still refuses duplicate rows.
func TestUnresolvedEmailMigrateFailsWhenItCannotDropWhatARefusedBuildLeft(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(ctx context.Context, t *testing.T, store *PostgresStore) (atBuild func())
	}{
		{"after an address too long to index (54000)", func(ctx context.Context, t *testing.T, store *PostgresStore) func() {
			seedUE(ctx, t, store, ueTooLong(t), nil)
			return func() {}
		}},
		{"after a duplicate the build met (23505)", func(ctx context.Context, t *testing.T, store *PostgresStore) func() {
			seedUE(ctx, t, store, "dropfail"+ueMarker, nil)
			return func() { seedUE(ctx, t, store, "DROPFAIL"+ueMarker, nil) }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, ctx := ueFixture(t)
			dropUEIndex(ctx, t, store)
			atBuild := tc.prepare(ctx, t, store)
			t.Cleanup(func() { allPoolConnsReadOnly(context.Background(), t, store, false) })
			unresolvedEmailMigrateHook = func(at string) {
				switch at {
				case ueBeforeBuild:
					atBuild()
				case ueBeforeRefusedBuildDrop:
					allPoolConnsReadOnly(ctx, t, store, true)
				}
			}
			l, errs := runUEStep(ctx, t, store)
			unresolvedEmailMigrateHook = nil
			allPoolConnsReadOnly(ctx, t, store, false)

			if len(errs) != 1 || !strings.Contains(errs[0].Error(), ": drop what the refused build of "+unresolvedEmailFoldedUniqueIndex+" left: ") {
				t.Fatalf("a drop that failed after a refused build: step errors %v; want the drop's one error", errs)
			}
			if n := len(l.tooLongWarns()) + len(l.buildDuplicateWarns()); n != 0 {
				t.Errorf("the step warned of a skip although it could not leave the database without the index: %+v", l.records)
			}
			if lines := l.with("ERROR", "schema migration error"); len(lines) != 1 || !strings.Contains(lines[0]["step"].(string), ": drop what the refused build of") {
				t.Errorf("the ERROR line does not say which part failed: %+v", lines)
			}
			if ix, ok := readUEIndex(ctx, t, store); !ok || ix.valid {
				t.Errorf("after the failed drop: present %v, %+v; want what the refused build left, still there and not valid", ok, ix)
			}
		})
	}
}

// TestUnresolvedEmailIndexStatementSpellsTheSharedNameAndFold: the index
// statement is one literal (the step-order reader reads it whole), so the
// index's name and its expression are written out in it. They are the two
// constants everything else uses: the name the store's unique-violation
// arm and data-verify look for, and the fold every comparison with a stored
// row is made with.
func TestUnresolvedEmailIndexStatementSpellsTheSharedNameAndFold(t *testing.T) {
	stmt := strings.Join(strings.Fields(unresolvedEmailUniqueIndexSQL), " ")
	want := "CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS " + unresolvedEmailFoldedUniqueIndex +
		" ON aveloxis_data.unresolved_commit_emails (" + unresolvedEmailFoldedSQL + ")"
	if stmt != want {
		t.Errorf("the index statement is\n  %s\nwant\n  %s", stmt, want)
	}
}
