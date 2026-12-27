// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/srctest"
	"github.com/jackc/pgx/v5"
)

// scorecardFailureColumns reads the two columns as stored, with the row's
// xmin: a statement that rewrites the row moves it.
func scorecardFailureColumns(t *testing.T, store *PostgresStore, ctx context.Context, repoID int64) (attempts *int, failedAt *time.Time, xmin string) {
	t.Helper()
	if err := store.pool.QueryRow(ctx, `
		SELECT scorecard_failed_attempts, scorecard_last_failed_at, xmin::text
		FROM aveloxis_data.repos WHERE repo_id = $1`, repoID).Scan(&attempts, &failedAt, &xmin); err != nil {
		t.Fatal(err)
	}
	return attempts, failedAt, xmin
}

// A repository starts with no failed attempts; each recorded failure adds
// one and stamps the database's clock; the state read back is what the
// write returned; a clear puts the count back to none.
func TestScorecardFailuresAreCountedStampedAndCleared(t *testing.T) {
	store, ctx := scorecardModeConnect(t)
	t.Cleanup(store.pool.Close)
	repoID := seedScorecardRepo(t, store, ctx, "_avscbackoff")

	state, err := store.ScorecardFailureState(ctx, repoID)
	if err != nil {
		t.Fatalf("ScorecardFailureState on a new repository: %v", err)
	}
	if state.Failures != 0 || !state.LastFailedAt.IsZero() || state.Now.IsZero() {
		t.Fatalf("a new repository: %+v; want no failures, no failure time, and the database's clock", state)
	}

	var prev ScorecardFailureState
	for want := 1; want <= 3; want++ {
		got, err := store.RecordScorecardFailure(ctx, repoID)
		if err != nil {
			t.Fatalf("RecordScorecardFailure %d: %v", want, err)
		}
		if got.Failures != want {
			t.Fatalf("failure %d recorded as %d", want, got.Failures)
		}
		if got.LastFailedAt.IsZero() || got.LastFailedAt.Before(prev.LastFailedAt) || !got.LastFailedAt.Equal(got.Now) {
			t.Fatalf("failure %d: stamped %v at clock %v (the one before: %v); want the stamp to be the database's clock at the write", want, got.LastFailedAt, got.Now, prev.LastFailedAt)
		}
		read, err := store.ScorecardFailureState(ctx, repoID)
		if err != nil {
			t.Fatal(err)
		}
		if read.Failures != got.Failures || !read.LastFailedAt.Equal(got.LastFailedAt) || read.Now.Before(got.Now) {
			t.Fatalf("read back %+v after writing %+v", read, got)
		}
		prev = got
	}

	if err := store.ClearScorecardFailures(ctx, repoID); err != nil {
		t.Fatalf("ClearScorecardFailures: %v", err)
	}
	attempts, failedAt, _ := scorecardFailureColumns(t, store, ctx, repoID)
	if attempts == nil || *attempts != 0 || failedAt != nil {
		t.Fatalf("after the clear: attempts %v, failed at %v; want 0 and NULL", attempts, failedAt)
	}
	if state, err = store.ScorecardFailureState(ctx, repoID); err != nil || state.Failures != 0 || !state.LastFailedAt.IsZero() {
		t.Fatalf("state after the clear: %+v, %v", state, err)
	}
}

// A clear of a repository with nothing counted writes nothing: every
// successful scorecard run calls it, and almost none has a count to clear.
func TestClearScorecardFailuresWritesNothingWhenNothingIsCounted(t *testing.T) {
	store, ctx := scorecardModeConnect(t)
	t.Cleanup(store.pool.Close)
	repoID := seedScorecardRepo(t, store, ctx, "_avscbackoffnoop")

	_, _, before := scorecardFailureColumns(t, store, ctx, repoID)
	if err := store.ClearScorecardFailures(ctx, repoID); err != nil {
		t.Fatal(err)
	}
	if _, _, after := scorecardFailureColumns(t, store, ctx, repoID); after != before {
		t.Errorf("a clear with nothing counted rewrote the row (xmin %s, was %s)", after, before)
	}
	// A count that is NULL with no time (a hand edit) is nothing counted
	// too: it reads as none and is left as it is.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET scorecard_failed_attempts = NULL, scorecard_last_failed_at = NULL WHERE repo_id = $1`, repoID)
	_, _, before = scorecardFailureColumns(t, store, ctx, repoID)
	if err := store.ClearScorecardFailures(ctx, repoID); err != nil {
		t.Fatal(err)
	}
	if attempts, _, after := scorecardFailureColumns(t, store, ctx, repoID); after != before || attempts != nil {
		t.Errorf("a clear of a NULL count with no time rewrote the row (xmin %s, was %s; count %v)", after, before, attempts)
	}
	if state, err := store.ScorecardFailureState(ctx, repoID); err != nil || state.Failures != 0 {
		t.Errorf("a NULL count with no time reads as %+v, %v; want none", state, err)
	}

	// A count left without its time, or a time without its count (a hand
	// edit), is still cleared.
	for _, seed := range []string{
		`UPDATE aveloxis_data.repos SET scorecard_failed_attempts = 2, scorecard_last_failed_at = NULL WHERE repo_id = $1`,
		`UPDATE aveloxis_data.repos SET scorecard_failed_attempts = 0, scorecard_last_failed_at = NOW() WHERE repo_id = $1`,
		`UPDATE aveloxis_data.repos SET scorecard_failed_attempts = NULL, scorecard_last_failed_at = NOW() WHERE repo_id = $1`,
	} {
		mustExecRetry(ctx, t, store, seed, repoID)
		if err := store.ClearScorecardFailures(ctx, repoID); err != nil {
			t.Fatal(err)
		}
		attempts, failedAt, _ := scorecardFailureColumns(t, store, ctx, repoID)
		if attempts == nil || *attempts != 0 || failedAt != nil {
			t.Errorf("after %q and a clear: attempts %v, failed at %v; want 0 and NULL", seed, attempts, failedAt)
		}
	}
}

// Each function names one repository: its neighbour's count is neither
// written nor read.
func TestScorecardFailureFunctionsTouchOnlyTheirOwnRepository(t *testing.T) {
	store, ctx := scorecardModeConnect(t)
	t.Cleanup(store.pool.Close)
	own := seedScorecardRepo(t, store, ctx, "_avscbackoffown")
	neighbour := seedScorecardRepo(t, store, ctx, "_avscbackoffnb")

	if _, err := store.RecordScorecardFailure(ctx, own); err != nil {
		t.Fatal(err)
	}
	if state, err := store.ScorecardFailureState(ctx, neighbour); err != nil || state.Failures != 0 || !state.LastFailedAt.IsZero() {
		t.Fatalf("the neighbour after its neighbour's failure: %+v, %v", state, err)
	}
	if _, err := store.RecordScorecardFailure(ctx, neighbour); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RecordScorecardFailure(ctx, neighbour); err != nil {
		t.Fatal(err)
	}
	if err := store.ClearScorecardFailures(ctx, own); err != nil {
		t.Fatal(err)
	}
	if state, err := store.ScorecardFailureState(ctx, neighbour); err != nil || state.Failures != 2 || state.LastFailedAt.IsZero() {
		t.Fatalf("the neighbour after its neighbour's clear: %+v, %v; want its own 2 failures", state, err)
	}
	if state, err := store.ScorecardFailureState(ctx, own); err != nil || state.Failures != 0 {
		t.Fatalf("the cleared repository: %+v, %v", state, err)
	}
}

// A count stored as NULL (a row written before the column had its default
// applied, or a hand edit) reads as none and counts up from one.
func TestScorecardFailureCountReadsNullAsNone(t *testing.T) {
	store, ctx := scorecardModeConnect(t)
	t.Cleanup(store.pool.Close)
	repoID := seedScorecardRepo(t, store, ctx, "_avscbackoffnull")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET scorecard_failed_attempts = NULL WHERE repo_id = $1`, repoID)

	if state, err := store.ScorecardFailureState(ctx, repoID); err != nil || state.Failures != 0 {
		t.Fatalf("a NULL count: %+v, %v; want 0", state, err)
	}
	if state, err := store.RecordScorecardFailure(ctx, repoID); err != nil || state.Failures != 1 {
		t.Fatalf("the first failure over a NULL count: %+v, %v; want 1", state, err)
	}
}

// A repository with no row has no failures (a definite answer); a failure
// for it cannot be recorded, and says so; a failed read is an error and
// never "no failures".
func TestScorecardFailureStateOfAMissingRepositoryAndOfAFailedRead(t *testing.T) {
	store, ctx := scorecardModeConnect(t)
	t.Cleanup(store.pool.Close)
	const missing = int64(-424242)

	if state, err := store.ScorecardFailureState(ctx, missing); err != nil || state.Failures != 0 || !state.LastFailedAt.IsZero() {
		t.Fatalf("a repository with no row: %+v, %v; want no failures and no error", state, err)
	}
	if _, err := store.RecordScorecardFailure(ctx, missing); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("recording a failure for a repository with no row: %v; want an error wrapping pgx.ErrNoRows", err)
	}
	if err := store.ClearScorecardFailures(ctx, missing); err != nil {
		t.Fatalf("clearing a repository with no row: %v; want nothing to do", err)
	}

	dead, cancel := context.WithCancel(ctx)
	cancel()
	if state, err := store.ScorecardFailureState(dead, 1); err == nil || state.Failures != 0 {
		t.Fatalf("a read on a dead context: %+v, %v; want an error", state, err)
	}
	if _, err := store.RecordScorecardFailure(dead, 1); err == nil {
		t.Fatal("a write on a dead context returned no error")
	}
	if err := store.ClearScorecardFailures(dead, 1); err == nil {
		t.Fatal("a clear on a dead context returned no error")
	}
}

// The two statements the collection pipeline guide gives an operator (list
// the counted repositories; clear one repository's count) run against the
// migrated schema and do what the page says. They are taken from the page,
// so a column renamed here turns the documentation's example red.
func TestScorecardFailureStatementsOfTheGuideRun(t *testing.T) {
	store, ctx := scorecardModeConnect(t)
	t.Cleanup(store.pool.Close)
	page := srctest.Read(t, "docs/guide/collection-pipeline.md")
	var list, clear string
	for _, fence := range strings.Split(page, "```sql\n")[1:] {
		stmt, _, closed := strings.Cut(fence, "```")
		if !closed || !strings.Contains(stmt, "scorecard_failed_attempts") {
			continue
		}
		switch {
		case strings.HasPrefix(stmt, "SELECT "):
			list = stmt
		case strings.HasPrefix(stmt, "UPDATE "):
			clear = stmt
		}
	}
	if list == "" || clear == "" || !strings.Contains(clear, "WHERE repo_id = 12345;") {
		t.Fatalf("the guide no longer holds the two statements in the form this test reads (list %q, clear %q)", list, clear)
	}

	counted := seedScorecardRepo(t, store, ctx, "_avscdocs")
	clean := seedScorecardRepo(t, store, ctx, "_avscdocsclean")
	for range 2 {
		if _, err := store.RecordScorecardFailure(ctx, counted); err != nil {
			t.Fatal(err)
		}
	}

	rows, err := store.pool.Query(ctx, list)
	if err != nil {
		t.Fatalf("the guide's SELECT: %v", err)
	}
	listed := map[int64]int{}
	for rows.Next() {
		var (
			id       int64
			git      string
			attempts int
			failedAt *time.Time
		)
		if err := rows.Scan(&id, &git, &attempts, &failedAt); err != nil {
			t.Fatalf("the guide's SELECT returns other columns than the page names: %v", err)
		}
		listed[id] = attempts
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if listed[counted] != 2 {
		t.Errorf("the guide's SELECT lists the counted repository with %d attempts, want 2", listed[counted])
	}
	if _, ok := listed[clean]; ok {
		t.Error("the guide's SELECT lists a repository with nothing counted")
	}

	if _, err := store.pool.Exec(ctx, strings.Replace(clear, "12345", fmt.Sprint(counted), 1)); err != nil {
		t.Fatalf("the guide's UPDATE: %v", err)
	}
	if state, err := store.ScorecardFailureState(ctx, counted); err != nil || state.Failures != 0 || !state.LastFailedAt.IsZero() {
		t.Errorf("after the guide's UPDATE: %+v, %v; want nothing counted", state, err)
	}
}

// `aveloxis run-scorecard` reaches the count's two writers without
// migrating. On a schema behind the binary they refuse with
// ErrSchemaNotMigrated, which says to migrate, and write nothing; the read
// is not gated.
func TestScorecardFailureWritersRefuseAnUnmigratedSchema(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	var original string
	if err := store.pool.QueryRow(ctx, `SELECT schema_version FROM aveloxis_ops.schema_meta WHERE id = TRUE`).Scan(&original); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `UPDATE aveloxis_ops.schema_meta SET schema_version = $1 WHERE id = TRUE`, original)
	})
	repoID := seedScorecardRepo(t, store, ctx, "_avscunmigrated")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET scorecard_failed_attempts = 2, scorecard_last_failed_at = NOW() WHERE repo_id = $1`, repoID)

	mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.schema_meta SET schema_version = '0.29.0' WHERE id = TRUE`)
	if _, err := store.RecordScorecardFailure(ctx, repoID); !errors.Is(err, ErrSchemaNotMigrated) || !strings.Contains(err.Error(), DeployStepsAdvice) {
		t.Fatalf("recording on a schema behind the binary: %v; want ErrSchemaNotMigrated with the deploy advice", err)
	}
	if err := store.ClearScorecardFailures(ctx, repoID); !errors.Is(err, ErrSchemaNotMigrated) {
		t.Fatalf("clearing on a schema behind the binary: %v; want ErrSchemaNotMigrated", err)
	}
	state, err := store.ScorecardFailureState(ctx, repoID)
	if err != nil || state.Failures != 2 || state.LastFailedAt.IsZero() {
		t.Fatalf("the count after the two refusals: %+v, %v; want the 2 that were stored, unwritten", state, err)
	}
}
