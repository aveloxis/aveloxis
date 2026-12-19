// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// approvalsFixture is one GitLab repository with one merge request, owned
// by the test that made it (its name is in the git URL), and removed after.
type approvalsFixture struct {
	store  *PostgresStore
	ctx    context.Context
	repoID int64
	prID   int64
}

func newApprovalsFixture(t *testing.T, name string, prSrcID int64) approvalsFixture {
	t.Helper()
	const owner = "avx-approvals-incomplete"
	git := "https://gitlab.com/" + owner + "/" + name
	store, ctx := openSR5Store(t)
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		mine := `(SELECT repo_id FROM aveloxis_data.repos WHERE repo_git = '` + git + `')`
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.pull_request_approvals WHERE repo_id IN `+mine)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.pull_requests WHERE repo_id IN `+mine)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repos WHERE repo_git = '`+git+`'`)
	})
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitLab, GitURL: git, Owner: owner, Name: name})
	if err != nil {
		t.Fatal(err)
	}
	prID, err := store.UpsertPullRequest(ctx, &model.PullRequest{RepoID: repoID, PlatformSrcID: prSrcID, Number: 7, Title: "t", State: "merged"})
	if err != nil {
		t.Fatal(err)
	}
	return approvalsFixture{store: store, ctx: ctx, repoID: repoID, prID: prID}
}

func testApproval(user int64, at *time.Time) model.PullRequestApproval {
	return model.PullRequestApproval{PlatformID: model.PlatformGitLab, ApproverPlatformUserID: user, ApprovedAt: at,
		Origin: model.DataOrigin{DataSource: "test"}}
}

// current returns the merge request's current approvers and how many rows
// they take (more rows than approvers means one is stored twice).
func (f approvalsFixture) current(t *testing.T) (map[int64]bool, int) {
	t.Helper()
	rows, err := f.store.pool.Query(f.ctx, `SELECT approver_platform_user_id FROM aveloxis_data.pull_request_approvals
		WHERE pull_request_id = $1 AND revoked_at IS NULL`, f.prID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[int64]bool{}
	n := 0
	for rows.Next() {
		var u int64
		if err := rows.Scan(&u); err != nil {
			t.Fatal(err)
		}
		got[u] = true
		n++
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return got, n
}

// The store enforces "a set with an unidentified approver is not the set"
// itself (SR-18), whatever the caller: an envelope staged by an older
// release can still carry an id-0 approver marked read. It deletes nothing
// and returns ErrIncompleteChildSet, which the processor counts as a failed
// child write. Before 0.30.3 the store deleted the stored set and skipped
// the id-0 entry, so one unreadable approver erased the others.
func TestReplacePRApprovalsRefusesASetWithAnUnidentifiedApprover(t *testing.T) {
	f := newApprovalsFixture(t, "refuse", 990301)
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC)
	if err := f.store.ReplacePRApprovals(f.ctx, f.prID, f.repoID, []model.PullRequestApproval{testApproval(11, &t1), testApproval(22, &t2)}); err != nil {
		t.Fatal(err)
	}
	for name, set := range map[string][]model.PullRequestApproval{
		"a known approver and id 0":     {testApproval(11, &t1), testApproval(0, nil)},
		"id 0 alone":                    {testApproval(0, &t1)},
		"a negative id":                 {testApproval(-3, &t1), testApproval(22, &t2)},
		"the unidentified one is first": {testApproval(0, nil), testApproval(11, &t1)},
	} {
		err := f.store.ReplacePRApprovals(f.ctx, f.prID, f.repoID, set)
		if !errors.Is(err, platform.ErrIncompleteChildSet) {
			t.Errorf("%s: error %v; want ErrIncompleteChildSet", name, err)
		}
		if got, n := f.current(t); n != 2 || !got[11] || !got[22] {
			t.Errorf("%s: current approvers %v (%d rows); want 11 and 22 kept", name, got, n)
		}
	}
	// The same approver twice in one answer is one approval.
	if err := f.store.ReplacePRApprovals(f.ctx, f.prID, f.repoID, []model.PullRequestApproval{testApproval(11, nil), testApproval(11, nil)}); err != nil {
		t.Fatal(err)
	}
	if got, n := f.current(t); n != 1 || !got[11] {
		t.Errorf("11 named twice: current approvers %v (%d rows); want 11 once", got, n)
	}
	// The empty answer is the set: every approval withdrawn.
	if err := f.store.ReplacePRApprovals(f.ctx, f.prID, f.repoID, []model.PullRequestApproval{}); err != nil {
		t.Fatal(err)
	}
	if got, n := f.current(t); n != 0 {
		t.Errorf("after the empty answer: %v; want none", got)
	}
}

// A merge request row that does not exist keeps the behaviour it had before
// the parent lock (0.30.3): the lock finds no row and the replace goes on as
// before. An empty set writes nothing and succeeds; a set with an approver
// fails at commit on the deferred foreign key, writing nothing.
func TestReplacePRApprovalsOnAMissingMergeRequestIsUnchanged(t *testing.T) {
	f := newApprovalsFixture(t, "missing", 990302)
	var missing int64
	if err := f.store.pool.QueryRow(f.ctx, `SELECT COALESCE(max(pull_request_id), 0) + 1000000 FROM aveloxis_data.pull_requests`).Scan(&missing); err != nil {
		t.Fatal(err)
	}
	if err := f.store.ReplacePRApprovals(f.ctx, missing, f.repoID, nil); err != nil {
		t.Errorf("an empty set for a missing merge request: %v; want no error, as before", err)
	}
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if err := f.store.ReplacePRApprovals(f.ctx, missing, f.repoID, []model.PullRequestApproval{testApproval(11, &at)}); err == nil {
		t.Error("an approval for a missing merge request was written; want the foreign key's refusal, as before")
	}
	var n int
	if err := f.store.pool.QueryRow(f.ctx, `SELECT count(*) FROM aveloxis_data.pull_request_approvals WHERE pull_request_id = $1`, missing).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Errorf("%d approvals stored for a missing merge request", n)
	}
}
