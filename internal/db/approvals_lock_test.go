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

	"github.com/aveloxis/aveloxis/internal/model"
)

// Two replaces of one merge request's approvals at once (a one-shot
// `aveloxis collect` beside `serve`) must leave one of the two answers, the
// later one, and never a mix (0.30.3). Before, the two transactions locked
// nothing they shared: the second's DELETE waited on the rows the first
// deleted, skipped them once the first committed, never saw the row the
// first inserted, and committed its own beside it. ReplacePRApprovals now
// locks the merge request's row first, so the second waits there and its
// DELETE starts after the first committed.
//
// The interleaving is driven through the public function for BOTH writers.
// A third connection holds the repository's row FOR UPDATE: the first
// writer's deferred foreign-key check at COMMIT takes FOR KEY SHARE on it,
// so the first writer stops at its COMMIT with its DELETE and INSERT done
// and every lock it took still held. The second writer is started then and
// must wait for the first; the holder lets go; both finish.
func TestConcurrentApprovalReplacesLeaveTheLaterSet(t *testing.T) {
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		repo   string
		prSrc  int64
		first  []model.PullRequestApproval
		second []model.PullRequestApproval
		want   map[int64]int // approver -> current rows
	}{
		"two different sets":          {"lock-sets", 990401, []model.PullRequestApproval{testApproval(33, &t1)}, []model.PullRequestApproval{testApproval(44, &t2)}, map[int64]int{44: 1}},
		"one approver with no time":   {"lock-twice", 990402, []model.PullRequestApproval{testApproval(11, nil)}, []model.PullRequestApproval{testApproval(11, nil)}, map[int64]int{11: 1}},
		"the later answer is nothing": {"lock-empty", 990403, []model.PullRequestApproval{testApproval(33, &t1)}, []model.PullRequestApproval{}, map[int64]int{}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newApprovalsFixture(t, tc.repo, tc.prSrc)
			ctx := f.ctx
			if err := f.store.ReplacePRApprovals(ctx, f.prID, f.repoID, []model.PullRequestApproval{testApproval(11, &t1), testApproval(22, &t2)}); err != nil {
				t.Fatal(err)
			}

			holder, err := f.store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			released := false
			release := func() {
				if !released {
					released = true
					_ = holder.Rollback(context.Background())
				}
			}
			t.Cleanup(release)
			var holderPID uint32
			if err := holder.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&holderPID); err != nil {
				t.Fatal(err)
			}
			if _, err := holder.Exec(ctx, `SELECT 1 FROM aveloxis_data.repos WHERE repo_id = $1 FOR UPDATE`, f.repoID); err != nil {
				t.Fatal(err)
			}

			// A regression that deadlocks must fail the test, not hang it.
			bounded, cancel := context.WithTimeout(ctx, 60*time.Second)
			t.Cleanup(cancel)
			firstDone := make(chan error, 1)
			go func() { firstDone <- f.store.ReplacePRApprovals(bounded, f.prID, f.repoID, tc.first) }()
			firstPID, _ := waitForBackendBlockedBy(t, f, holderPID)

			secondDone := make(chan error, 1)
			go func() { secondDone <- f.store.ReplacePRApprovals(bounded, f.prID, f.repoID, tc.second) }()
			_, waiting := waitForBackendBlockedBy(t, f, firstPID)
			// The second waits at the merge request's lock, before its
			// DELETE has read anything: that is what makes it see the
			// first's rows once it goes on.
			if !strings.Contains(waiting, "FOR NO KEY UPDATE") || !strings.Contains(waiting, "pull_requests") {
				t.Errorf("the second writer waits on %q; want the merge request's row lock", waiting)
			}

			release()
			for which, done := range map[string]chan error{"first": firstDone, "second": secondDone} {
				select {
				case err := <-done:
					if err != nil {
						t.Errorf("the %s writer: %v", which, err)
					}
				case <-time.After(60 * time.Second):
					t.Fatalf("the %s writer did not finish after the holder let go", which)
				}
			}

			rows, err := f.store.pool.Query(ctx, `SELECT approver_platform_user_id, count(*) FROM aveloxis_data.pull_request_approvals
				WHERE pull_request_id = $1 AND revoked_at IS NULL GROUP BY 1`, f.prID)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			got := map[int64]int{}
			for rows.Next() {
				var user int64
				var n int
				if err := rows.Scan(&user, &n); err != nil {
					t.Fatal(err)
				}
				got[user] = n
			}
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("current approvers %v; want the second answer alone, %v", got, tc.want)
			}
			for user, n := range tc.want {
				if got[user] != n {
					t.Errorf("current approvers %v; want the second answer alone, %v", got, tc.want)
				}
			}
		})
	}
}

// waitForBackendBlockedBy returns the backend of this database that pid
// blocks, with the statement it waits in, polling until one appears.
func waitForBackendBlockedBy(t *testing.T, f approvalsFixture, pid uint32) (uint32, string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for {
		var blocked uint32
		var query string
		err := f.store.pool.QueryRow(f.ctx, `SELECT pid, query FROM pg_stat_activity
			WHERE datname = current_database() AND $1 = ANY(pg_blocking_pids(pid)) ORDER BY pid LIMIT 1`, int32(pid)).Scan(&blocked, &query)
		if err == nil {
			return blocked, query
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("looking for the backend %d blocks: %v", pid, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("no backend waited on backend %d", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
