// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// GetRepoDistributionManifests (0.30.5): the distribution worker's manifest
// rows of ONE repository, read for the analysis's comparison of declared
// package names, with the two columns of the repository's row that the
// worker writes as it scans, handed out as they are stored. It reads, in one
// statement; a failure is an error, never "no rows".

func TestTheStoredNameOfADeclaredName(t *testing.T) {
	for _, c := range []struct {
		in, want    string
		notStorable bool
	}{
		{"", "", false},
		{"widget", "widget", false},
		{"@scope/widget", "@scope/widget", false},
		{"org.example:widget", "org.example:widget", false},
		{"  spaced  ", "  spaced  ", false}, // never trimmed: the name as read
		{"{{ name|lower }}", "{{ name|lower }}", false},
		{"na\u00efve-\u65e5\u672c", "na\u00efve-\u65e5\u672c", false}, // text that is not ASCII is stored as it is
		{"a\x00b", "", true},
		{"a\x07b", "", true},
		{"a\xffb", "", true},
		{"\x1b[31m", "", true},
	} {
		got, notStorable := StoredDeclaredName(c.in)
		if got != c.want || notStorable != c.notStorable {
			t.Errorf("StoredDeclaredName(%q) = %q, %v; want %q, %v", c.in, got, notStorable, c.want, c.notStorable)
		}
		// The rule is "stored as it is, or as no name": never a third text.
		if got != c.in && got != "" {
			t.Errorf("StoredDeclaredName(%q) made the name %q: a name is never repaired", c.in, got)
		}
	}
}

func TestTheWorkersManifestRowsOfOneRepository(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	repoID, owner, name := pathsRepo(t, store, "dist-reader", "aveloxis_data.repo_distribution_manifest")
	otherID, _, _ := pathsRepo(t, store, "dist-reader-other", "aveloxis_data.repo_distribution_manifest")

	// factsOf are the two columns as the database holds them, read with no
	// function under test.
	factsOf := func(id int64) (lastRun bool, failed *int) {
		t.Helper()
		if err := store.pool.QueryRow(ctx, `SELECT distribution_last_run IS NOT NULL, distribution_failed_attempts FROM aveloxis_data.repos WHERE repo_id = $1`, id).Scan(&lastRun, &failed); err != nil {
			t.Fatal(err)
		}
		return lastRun, failed
	}
	// sameAsStored holds what the reader hands out to the two columns.
	sameAsStored := func(what string, id int64, got *RepoDistributionManifests, wantLastRun bool, wantFailed int) {
		t.Helper()
		lastRun, failed := factsOf(id)
		stored := 0
		if failed != nil {
			stored = *failed
		}
		if lastRun != wantLastRun || stored != wantFailed {
			t.Errorf("%s: the database holds a last-run time %v and %d failed attempts; this test expected %v and %d", what, lastRun, stored, wantLastRun, wantFailed)
		}
		if got.LastRunRecorded != lastRun || got.FailedAttempts != stored {
			t.Errorf("%s: the reader says a last-run time is recorded %v, %d failed attempts; stored are %v and %d", what, got.LastRunRecorded, got.FailedAttempts, lastRun, stored)
		}
	}

	// A repository the worker has written nothing of: no rows.
	got, err := store.GetRepoDistributionManifests(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	if got.PlatformID != 1 || len(got.Rows) != 0 {
		t.Errorf("a repository the worker has written nothing of: %+v; want platform 1, no rows", got)
	}
	sameAsStored("a repository the worker has written nothing of", repoID, got, false, 0)

	// Scans that only ever FAIL, through the worker's own writer: the count
	// rises by one each time, and no last-run time is recorded until the
	// failure that sidelines the repository records one.
	failedID, _, _ := pathsRepo(t, store, "dist-reader-failed", "aveloxis_data.repo_distribution_manifest")
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.collection_queue (repo_id, status, due_at, last_collected)
		VALUES ($1, 'queued', NOW() + interval '7 days', NOW() - interval '1 day')`, failedID)
	for attempt := 1; attempt <= DistributionMaxFailures; attempt++ {
		// The backoff after a failure holds the repository back: lift it,
		// so the next claim is this repository's.
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET distribution_last_failed_at = NULL WHERE repo_id = $1`, failedID)
		job := claimMine(t, store, ctx, failedID)
		if job == nil {
			t.Fatalf("failure %d: the repository was not claimed", attempt)
		}
		if err := store.RecordDistributionFailure(ctx, job); err != nil {
			t.Fatal(err)
		}
		got, err := store.GetRepoDistributionManifests(ctx, failedID)
		if err != nil {
			t.Fatal(err)
		}
		sameAsStored(fmt.Sprintf("after %d failed scans and none completed", attempt), failedID, got, attempt >= DistributionMaxFailures, attempt)
		if len(got.Rows) != 0 {
			t.Errorf("after %d failed scans and none completed: %+v; want no rows", attempt, got)
		}
	}
	// A count that is NULL (the column takes one; the worker's claim and its
	// failure record read it as 0) is handed out as 0.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET distribution_failed_attempts = NULL WHERE repo_id = $1`, failedID)
	if _, failed := factsOf(failedID); failed != nil {
		t.Fatalf("premise: the failure count was set to NULL, and reads %d", *failed)
	}
	if got, err := store.GetRepoDistributionManifests(ctx, failedID); err != nil || got.FailedAttempts != 0 || !got.LastRunRecorded {
		t.Errorf("a NULL failure count: %+v, %v; want 0 failed attempts, and the last-run time as it is stored", got, err)
	}

	// With rows: its own, a NULL name as no name, and no other
	// repository's; a last-run time and three failed attempts, as stored.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET distribution_last_run = NOW(), platform_id = 2, distribution_failed_attempts = 3 WHERE repo_id = $1`, repoID)
	for _, row := range [][]any{
		{repoID, "web/package.json", "npm", "web"},
		{repoID, "package.json", "npm", "@scope/root"},
		{repoID, "meta.yaml", "conda", "{{ name|lower }}"},
		{repoID, "build.gradle", "maven", ""},
		{otherID, "package.json", "npm", "another-repository"},
	} {
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_distribution_manifest (repo_id, manifest_path, manifest_type, package_name_declared) VALUES ($1, $2, $3, $4)`, row...)
	}
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_distribution_manifest (repo_id, manifest_path, manifest_type, package_name_declared) VALUES ($1, 'Cargo.toml', 'cargo', NULL)`, repoID)
	got, err = store.GetRepoDistributionManifests(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	want := []ManifestRow{
		{"Cargo.toml", "cargo", ""},
		{"build.gradle", "maven", ""},
		{"meta.yaml", "conda", "{{ name|lower }}"},
		{"package.json", "npm", "@scope/root"},
		{"web/package.json", "npm", "web"},
	}
	// The order is the database's order of the paths (its collation's, which
	// need not be byte order): the rows are compared as a set.
	byPath := func(rows []ManifestRow) []ManifestRow {
		out := append([]ManifestRow(nil), rows...)
		sort.Slice(out, func(i, j int) bool { return out[i].ManifestPath < out[j].ManifestPath })
		return out
	}
	if got.PlatformID != 2 || !reflect.DeepEqual(byPath(got.Rows), want) {
		t.Errorf("the rows read: platform %d, %+v\nwant platform 2, %+v", got.PlatformID, got.Rows, want)
	}
	sameAsStored("rows, a last-run time and three failed attempts", repoID, got, true, 3)
	// The count at and past the worker's limit, with the rows still there.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET distribution_failed_attempts = $2 WHERE repo_id = $1`, repoID, DistributionMaxFailures+1)
	if later, err := store.GetRepoDistributionManifests(ctx, repoID); err != nil || len(later.Rows) != 5 {
		t.Errorf("past the failure limit: %+v, %v; want its five rows", later, err)
	} else {
		sameAsStored("past the failure limit", repoID, later, true, DistributionMaxFailures+1)
	}
	// The operator's statement that clears both columns for a new scan
	// leaves the rows of the earlier one.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET distribution_failed_attempts = 0, distribution_last_failed_at = NULL, distribution_last_run = NULL WHERE repo_id = $1`, repoID)
	if cleared, err := store.GetRepoDistributionManifests(ctx, repoID); err != nil || len(cleared.Rows) != 5 {
		t.Errorf("both columns cleared for a new scan: %+v, %v; want its five rows", cleared, err)
	} else {
		sameAsStored("both columns cleared for a new scan", repoID, cleared, false, 0)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET distribution_last_run = NOW() WHERE repo_id = $1`, repoID)
	// The operator's command, which is unchanged, reads the same rows in
	// the same order.
	detail, err := store.GetRepoDistribution(ctx, owner+"/"+name)
	if err != nil || !reflect.DeepEqual(detail.Manifests, got.Rows) {
		t.Errorf("GetRepoDistribution's manifests: %+v (%v); want the same rows in the same order", detail, err)
	}
	// Reading wrote nothing.
	if n := pathsText(t, store, `SELECT count(*)::text FROM aveloxis_data.repo_distribution_manifest WHERE repo_id IN ($1, $2, $3)`, repoID, otherID, failedID); n != "6" {
		t.Errorf("%s manifest rows after the reads, want the 6 seeded", n)
	}

	// A repository that is not there is an error, not "no rows".
	if got, err := store.GetRepoDistributionManifests(ctx, -42); err == nil || got != nil || !errors.Is(err, pgx.ErrNoRows) {
		t.Errorf("a repository that is not there: %+v, %v; want an error that says no such row", got, err)
	}
	// And so is a read that could not be made: a context that is over, and
	// a pool that is closed.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if got, err := store.GetRepoDistributionManifests(cancelled, repoID); err == nil || got != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("a read under a context that is over: %+v, %v; want the context's error", got, err)
	}
	// The manifest rows could not be read: an error, never the repository
	// with no rows. Another session holds the manifest table (and only it)
	// for the length of the read, which is given a third of a second.
	// Twice, for the two places the failure can come from. First the read's
	// connection is whichever the pool hands out. Then the locking session
	// is taken out of the pool BEFORE a read that prepares the statement on
	// the connection the pool hands out next, so that the read under the
	// lock has nothing to prepare and fails while its rows are awaited.
	for _, prepared := range []bool{false, true} {
		locker, err := store.pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if prepared {
			if _, err := store.GetRepoDistributionManifests(ctx, repoID); err != nil {
				locker.Release()
				t.Fatal(err)
			}
		}
		tx, err := locker.Begin(ctx)
		if err != nil {
			locker.Release()
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `LOCK TABLE aveloxis_data.repo_distribution_manifest IN ACCESS EXCLUSIVE MODE`); err != nil {
			_ = tx.Rollback(ctx)
			locker.Release()
			t.Fatal(err)
		}
		short, stop := context.WithTimeout(ctx, 300*time.Millisecond)
		got, err = store.GetRepoDistributionManifests(short, repoID)
		stop()
		rbErr := tx.Rollback(ctx)
		locker.Release()
		if rbErr != nil {
			t.Fatal(rbErr)
		}
		if err == nil || got != nil || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "distribution manifests") {
			t.Errorf("the manifest rows could not be read in time (statement prepared before: %v): %+v, %v; want an error of the manifests' read, and no answer", prepared, got, err)
		}
	}
	// With the table free again the same read answers.
	if got, err := store.GetRepoDistributionManifests(ctx, repoID); err != nil || len(got.Rows) != 5 {
		t.Errorf("after the other session let go: %+v, %v", got, err)
	}

	closed, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	closed.Close()
	if got, err := closed.GetRepoDistributionManifests(ctx, repoID); err == nil || got != nil || !strings.Contains(err.Error(), "distribution manifests") {
		t.Errorf("a read on a closed pool: %+v, %v; want an error", got, err)
	}
}
