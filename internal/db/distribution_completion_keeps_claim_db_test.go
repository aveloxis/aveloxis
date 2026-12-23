// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A distribution completion whose writes the database refuses keeps its
// claim: what it had begun to write is undone, the row stays locked, and
// the failure is recorded on the same claim. A completion that rolled the
// claim back left nothing to record a failure on, and the repository
// stayed first in the claim order.

// refusedDistribution is a registry row PostgreSQL refuses: a publication
// date past the last one a timestamp can hold (the year 294276). The store
// passes a date through as it is given, so the refusal is the database's
// own, and it needs nothing changed in the database.
var refusedDistribution = []model.PackageDistribution{{Ecosystem: "npm", PackageName: "zz-refused-date", Source: "deps.dev",
	FirstPublishedAt: time.Date(300000, time.January, 1, 0, 0, 0, 0, time.UTC)}}

// distributionRowOf is the repository's distribution state and what is
// stored for it.
func distributionRowOf(t *testing.T, store *PostgresStore, repoID int64) string {
	t.Helper()
	return pathsText(t, store, `
		SELECT 'failed ' || COALESCE(distribution_failed_attempts, 0) || ', failure stamp ' || (distribution_last_failed_at IS NOT NULL) ||
		       ', run ' || (distribution_last_run IS NOT NULL) ||
		       ', manifests ' || COALESCE((SELECT string_agg(package_name_declared, ',' ORDER BY manifest_path) FROM aveloxis_data.repo_distribution_manifest m WHERE m.repo_id = r.repo_id), '') ||
		       ', in history ' || (SELECT COUNT(*) FROM aveloxis_data.repo_distribution_manifest_history h WHERE h.repo_id = r.repo_id)
		FROM aveloxis_data.repos r WHERE repo_id = $1`, repoID)
}

// rowLockedByAnother reports whether another connection is refused the
// row's lock.
func rowLockedByAnother(t *testing.T, store *PostgresStore, repoID int64) bool {
	t.Helper()
	ctx := context.Background()
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var one int
	err = tx.QueryRow(ctx, `SELECT 1 FROM aveloxis_data.repos WHERE repo_id = $1 FOR UPDATE NOWAIT`, repoID).Scan(&one)
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "55P03" { // lock_not_available
		return true
	}
	if err != nil {
		t.Fatal(err)
	}
	return false
}

func TestADistributionCompletionThatFailsKeepsItsClaim(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID, _, _ := pathsRepo(t, store, "dist-keep",
		"aveloxis_data.repo_distribution_history", "aveloxis_data.repo_distribution_manifest_history",
		"aveloxis_data.repo_distribution", "aveloxis_data.repo_distribution_manifest")
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.collection_queue (repo_id, status, due_at, last_collected)
		VALUES ($1, 'queued', NOW() + interval '7 days', NOW() - interval '1 day')`, repoID)
	// A manifest stored by an earlier scan.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_distribution_manifest (repo_id, manifest_path, manifest_type, package_name_declared)
		VALUES ($1, 'setup.py', 'pypi', 'zz-stored-earlier')`, repoID)
	const untouched = "failed 0, failure stamp false, run false, manifests zz-stored-earlier, in history 0"

	// The failure is recorded on the claim the completion kept.
	job := claimMine(t, store, ctx, repoID)
	if job == nil {
		t.Fatal("the seeded repository was not claimed")
	}
	err := store.MarkDistributionComplete(ctx, job, refusedDistribution, nil, true)
	// PostgreSQL's words for it: ERROR: timestamp out of range (SQLSTATE
	// 22008).
	if err == nil || !strings.Contains(err.Error(), "insert repo_distribution:") || !strings.Contains(err.Error(), "22008") {
		t.Fatalf("the completion with a date PostgreSQL cannot hold returned %v, want the distribution insert refused with SQLSTATE 22008", err)
	}
	if !rowLockedByAnother(t, store, repoID) {
		t.Fatalf("after a completion that failed the row is not locked: the claim was rolled back, and nothing can be recorded on it")
	}
	if err := store.RecordDistributionFailure(ctx, job); err != nil {
		t.Fatalf("the failure of a completion that failed could not be recorded on its claim: %v", err)
	}
	// One strike, and what the completion had begun is undone: the earlier
	// manifest is still the current one and nothing went to history.
	if got, want := distributionRowOf(t, store, repoID), "failed 1, failure stamp true, run false, manifests zz-stored-earlier, in history 0"; got != want {
		t.Errorf("after the failure record the repository is %q, want %q", got, want)
	}
	if rowLockedByAnother(t, store, repoID) {
		t.Errorf("the row is still locked after the failure record: the claim was not closed")
	}

	// Or the claim is released, with nothing recorded. A release of a
	// claim that is already closed is not an error.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET distribution_failed_attempts = 0, distribution_last_failed_at = NULL WHERE repo_id = $1`, repoID)
	job = claimMine(t, store, ctx, repoID)
	if job == nil {
		t.Fatal("the repository was not claimed a second time")
	}
	if err := store.MarkDistributionComplete(ctx, job, refusedDistribution, nil, true); err == nil {
		t.Fatal("the second completion with a date PostgreSQL cannot hold was accepted")
	}
	if err := store.ReleaseDistributionClaim(ctx, job); err != nil {
		t.Fatalf("the claim of a completion that failed could not be released: %v", err)
	}
	if got := distributionRowOf(t, store, repoID); got != untouched {
		t.Errorf("after the release the repository is %q, want %q", got, untouched)
	}
	if rowLockedByAnother(t, store, repoID) {
		t.Errorf("the row is still locked after the release")
	}
	if err := store.ReleaseDistributionClaim(ctx, job); err != nil {
		t.Errorf("releasing a claim that is already closed returned %v, want nil", err)
	}

	// The claim a failed completion kept is a working one: the same job
	// completes with data the database takes.
	job = claimMine(t, store, ctx, repoID)
	if job == nil {
		t.Fatal("the repository was not claimed a third time")
	}
	if err := store.MarkDistributionComplete(ctx, job, refusedDistribution, nil, true); err == nil {
		t.Fatal("the third completion with a date PostgreSQL cannot hold was accepted")
	}
	if err := store.MarkDistributionComplete(ctx, job, nil, []model.DistributionManifest{{ManifestPath: "package.json", ManifestType: "npm", PackageNameDeclared: "zz-accepted"}}, true); err != nil {
		t.Fatalf("a completion on the claim a failed one kept returned %v", err)
	}
	if got, want := distributionRowOf(t, store, repoID), "failed 0, failure stamp false, run true, manifests zz-accepted, in history 1"; got != want {
		t.Errorf("after the completion that worked the repository is %q, want %q", got, want)
	}
}

// When the writes of a completion cannot be undone, the claim goes with
// them and nothing is recorded: here the completion's context has ended, as
// it has when the bound on the completion write runs out.
func TestADistributionCompletionThatCannotBeUndoneLosesItsClaim(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID, _, _ := pathsRepo(t, store, "dist-lost",
		"aveloxis_data.repo_distribution_history", "aveloxis_data.repo_distribution_manifest_history",
		"aveloxis_data.repo_distribution", "aveloxis_data.repo_distribution_manifest")
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.collection_queue (repo_id, status, due_at, last_collected)
		VALUES ($1, 'queued', NOW() + interval '7 days', NOW() - interval '1 day')`, repoID)
	job := claimMine(t, store, ctx, repoID)
	if job == nil {
		t.Fatal("the seeded repository was not claimed")
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.MarkDistributionComplete(ended, job, nil, nil, true); !errors.Is(err, context.Canceled) {
		t.Fatalf("a completion on an ended context returned %v, want the context's error", err)
	}
	if err := store.RecordDistributionFailure(ctx, job); !errors.Is(err, pgx.ErrTxClosed) {
		t.Errorf("a failure record on a claim that was lost returned %v, want the closed transaction's error", err)
	}
	if got, want := distributionRowOf(t, store, repoID), "failed 0, failure stamp false, run false, manifests , in history 0"; got != want {
		t.Errorf("after a completion that lost its claim the repository is %q, want %q", got, want)
	}
	if rowLockedByAnother(t, store, repoID) {
		t.Errorf("the row is still locked after its claim was lost")
	}
}
