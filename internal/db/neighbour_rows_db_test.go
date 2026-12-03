// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The neighbour-row rule (summary/70 5.11, review round 10's sweep): each
// store function here is driven against its own row with a NEIGHBOUR row
// beside it that differs only in the key the function's WHERE names, and
// the neighbour must come through untouched (or, for a read, unread). Each
// of these survived a widened predicate in the whole internal/db suite
// before (scratchpad r10/judge/probes/nb.jsonl).

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// neighbourRepos is two tracked repositories, the function's own and its
// neighbour, removed at the end with whatever the tests wrote for them.
func neighbourRepos(t *testing.T, store *PostgresStore, prefix string) (own, neighbour int64) {
	t.Helper()
	ctx := context.Background()
	stamp := time.Now().UnixNano()
	var ids []int64
	for _, side := range []string{"own", "neighbour"} {
		name := fmt.Sprintf("%s-%s-%d", prefix, side, stamp)
		id, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitHub,
			GitURL: "https://github.com/_avneighbour/" + name, Owner: "_avneighbour", Name: name})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
		t.Cleanup(func() {
			c := context.Background()
			for _, stmt := range []string{
				`DELETE FROM aveloxis_scan.scancode_file_results WHERE repo_id = $1`,
				`DELETE FROM aveloxis_scan.scancode_file_results_history WHERE repo_id = $1`,
				`DELETE FROM aveloxis_scan.scancode_scans WHERE repo_id = $1`,
				`DELETE FROM aveloxis_scan.scancode_scans_history WHERE repo_id = $1`,
				`DELETE FROM aveloxis_data.repo_deps_libyear WHERE repo_id = $1`,
				`DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1`,
				`DELETE FROM aveloxis_data.repos WHERE repo_id = $1`,
			} {
				cleanupExecRetry(c, store, stmt, id)
			}
		})
	}
	return ids[0], ids[1]
}

func TestHeartbeatJobTouchesOnlyItsOwnQueueRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	own, neighbour := neighbourRepos(t, store, "heartbeat")
	// Both collecting under the SAME worker, an hour ago: only the repo id
	// tells them apart.
	for _, id := range []int64{own, neighbour} {
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.collection_queue (repo_id, status, locked_by, locked_at, due_at)
			VALUES ($1, 'collecting', 'w-neighbour', NOW() - interval '1 hour', NOW())
			ON CONFLICT (repo_id) DO UPDATE SET status = 'collecting', locked_by = 'w-neighbour', locked_at = NOW() - interval '1 hour'`, id)
	}
	if err := store.HeartbeatJob(ctx, own, "w-neighbour"); err != nil {
		t.Fatal(err)
	}
	fresh := func(id int64) bool {
		t.Helper()
		var f bool
		if err := store.pool.QueryRow(ctx, `SELECT locked_at > NOW() - interval '1 minute' FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, id).Scan(&f); err != nil {
			t.Fatal(err)
		}
		return f
	}
	if !fresh(own) {
		t.Error("the heartbeat did not move its own lock")
	}
	if fresh(neighbour) {
		t.Error("the heartbeat moved another repository's lock held by the same worker")
	}
}

func TestDeleteWebSessionDeletesOnlyItsOwnSession(t *testing.T) {
	store, uid := webSessionFixture(t)
	ctx := context.Background()
	own, err := store.CreateWebSession(ctx, uid)
	if err != nil {
		t.Fatal(err)
	}
	neighbour, err := store.CreateWebSession(ctx, uid)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteWebSession(ctx, own); err != nil {
		t.Fatal(err)
	}
	var left int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_ops.user_session_tokens WHERE token = $1`, hashToken(own)).Scan(&left); err != nil || left != 0 {
		t.Errorf("the signed-out session has %d rows (%v), want 0", left, err)
	}
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_ops.user_session_tokens WHERE token = $1`, hashToken(neighbour)).Scan(&left); err != nil || left != 1 {
		t.Errorf("the same account's other session has %d rows (%v) after one sign-out, want 1", left, err)
	}
}

func TestDeleteUserSessionsDeletesOnlyItsOwnAccounts(t *testing.T) {
	store, ctx := tokenTestStore(t)
	stamp := time.Now().UnixNano()
	own := tokenTestUser(t, store, ctx, fmt.Sprintf("_avneighbour_own_%d", stamp))
	neighbour := tokenTestUser(t, store, ctx, fmt.Sprintf("_avneighbour_other_%d", stamp))
	for _, uid := range []int{own, neighbour} {
		if _, err := store.CreateWebSession(ctx, uid); err != nil {
			t.Fatal(err)
		}
	}
	n, err := store.DeleteUserSessions(ctx, own)
	if err != nil || n != 1 {
		t.Errorf("DeleteUserSessions: %d rows, %v; want its account's one", n, err)
	}
	var left int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_ops.user_session_tokens WHERE user_id = $1`, neighbour).Scan(&left); err != nil || left != 1 {
		t.Errorf("another account has %d sessions (%v) after the first account's were ended, want 1", left, err)
	}
}

func TestAPITokenActiveAnswersForItsOwnToken(t *testing.T) {
	store, ctx := tokenTestStore(t)
	owner := tokenTestUser(t, store, ctx, fmt.Sprintf("_avneighbour_tok_%d", time.Now().UnixNano()))
	own, ownTok, err := store.CreateAPIToken(ctx, APITokenGrant{UserID: owner, Label: "own", Lifetime: 24 * time.Hour, RateLimitPerHour: 1, RateLimitPerDay: 1})
	if err != nil {
		t.Fatal(err)
	}
	neighbour, _, err := store.CreateAPIToken(ctx, APITokenGrant{UserID: owner, Label: "neighbour", Lifetime: 24 * time.Hour, RateLimitPerHour: 1, RateLimitPerDay: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RevokeAPIToken(ctx, ownTok.TokenID, 0); err != nil {
		t.Fatal(err)
	}
	if active, err := store.APITokenActive(ctx, own); err != nil || active {
		t.Errorf("a revoked token reads active = %v (%v) while another token of the account is live; want false", active, err)
	}
	if active, err := store.APITokenActive(ctx, neighbour); err != nil || !active {
		t.Errorf("the live token reads active = %v (%v), want true", active, err)
	}
}

func TestSetRepoUnavailableTouchesOnlyItsOwnRepository(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	own, neighbour := neighbourRepos(t, store, "unavailable")
	if err := store.SetRepoUnavailable(ctx, own, "Repository access blocked", "https://github.com/notice"); err != nil {
		t.Fatal(err)
	}
	var reason, link *string
	if err := store.pool.QueryRow(ctx, `SELECT repo_unavailable_reason, repo_unavailable_url FROM aveloxis_data.repos WHERE repo_id = $1`, own).Scan(&reason, &link); err != nil || reason == nil {
		t.Fatalf("its own repository's notice: %v, %v", reason, err)
	}
	if err := store.pool.QueryRow(ctx, `SELECT repo_unavailable_reason, repo_unavailable_url FROM aveloxis_data.repos WHERE repo_id = $1`, neighbour).Scan(&reason, &link); err != nil || reason != nil || link != nil {
		t.Errorf("another repository carries the notice: %v, %v (%v)", reason, link, err)
	}
}

func TestRecordDistributionFailureTouchesOnlyItsOwnRepository(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	own, neighbour := neighbourRepos(t, store, "distribution")
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RecordDistributionFailure(ctx, &DistributionJob{RepoID: own, tx: tx}); err != nil {
		t.Fatal(err)
	}
	attempts := func(id int64) (n int, stamped bool) {
		t.Helper()
		if err := store.pool.QueryRow(ctx, `SELECT COALESCE(distribution_failed_attempts, 0), distribution_last_failed_at IS NOT NULL
			FROM aveloxis_data.repos WHERE repo_id = $1`, id).Scan(&n, &stamped); err != nil {
			t.Fatal(err)
		}
		return n, stamped
	}
	if n, stamped := attempts(own); n != 1 || !stamped {
		t.Errorf("its own failure: %d attempts, stamped %v; want 1 and stamped", n, stamped)
	}
	if n, stamped := attempts(neighbour); n != 0 || stamped {
		t.Errorf("another repository took the failure: %d attempts, stamped %v", n, stamped)
	}
}

func TestReplaceScancodeSnapshotRotatesOnlyItsOwnRows(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	own, neighbour := neighbourRepos(t, store, "scancode")
	for _, id := range []int64{own, neighbour} {
		if _, err := store.ReplaceScancodeSnapshot(ctx, id, ScancodeScanMeta{Version: "32.0.0", FilesScanned: 1},
			[]*ScancodeFileRow{{Path: "LICENSE", DetectedLicenseExpressionSPDX: "MIT"}}); err != nil {
			t.Fatal(err)
		}
	}
	// The own repository's second snapshot rotates its first to history.
	if _, err := store.ReplaceScancodeSnapshot(ctx, own, ScancodeScanMeta{Version: "32.0.1", FilesScanned: 1},
		[]*ScancodeFileRow{{Path: "COPYING", DetectedLicenseExpressionSPDX: "Apache-2.0"}}); err != nil {
		t.Fatal(err)
	}
	counts := func(id int64) (scans, files, scansHist, filesHist int) {
		t.Helper()
		if err := store.pool.QueryRow(ctx, `SELECT
			(SELECT count(*) FROM aveloxis_scan.scancode_scans WHERE repo_id = $1),
			(SELECT count(*) FROM aveloxis_scan.scancode_file_results WHERE repo_id = $1),
			(SELECT count(*) FROM aveloxis_scan.scancode_scans_history WHERE repo_id = $1),
			(SELECT count(*) FROM aveloxis_scan.scancode_file_results_history WHERE repo_id = $1)`, id).Scan(&scans, &files, &scansHist, &filesHist); err != nil {
			t.Fatal(err)
		}
		return
	}
	if s, f, sh, fh := counts(own); s != 1 || f != 1 || sh != 1 || fh != 1 {
		t.Errorf("its own repository: %d scans, %d files, %d and %d in history; want 1, 1, 1, 1", s, f, sh, fh)
	}
	if s, f, sh, fh := counts(neighbour); s != 1 || f != 1 || sh != 0 || fh != 0 {
		t.Errorf("another repository's snapshot after the first's was replaced: %d scans, %d files, %d and %d in history; want 1, 1, 0, 0", s, f, sh, fh)
	}
}

func TestGetRepoLicensesScopedReadsOnlyItsOwnRepository(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	own, neighbour := neighbourRepos(t, store, "licenses")
	for _, r := range []struct {
		repo    int64
		name    string
		license string
	}{{own, "left-pad", "MIT"}, {neighbour, "right-pad", "GPL-3.0-only"}} {
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_deps_libyear (repo_id, name, package_manager, license, type, manifest_path)
			VALUES ($1, $2, 'npm', $3, 'runtime', 'package.json')`, r.repo, r.name, r.license)
	}
	got, err := store.GetRepoLicensesScoped(ctx, own, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].License != "MIT" || got[0].Count != 1 {
		t.Errorf("its own repository's licences: %+v; want MIT once, and nothing of another repository's", got)
	}
}
