// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/platform/gitlab"
)

// The REST child path, through the real GitLab client: an approvals answer
// that names an approver with no user id is not the set (0.30.3). The
// envelope is not marked read, so the stored approvals stay, and it is not
// counted with the incomplete listings: the client already warned once
// with the project and the merge request, and a count here would report a
// failure that the next cycle repeats for as long as GitLab answers so.
func TestReadPRApprovalsLeavesTheSetUnreadWhenAnApproverCannotBeIdentified(t *testing.T) {
	for name, body := range map[string]string{
		"a null user beside a known one": `{"approved_by":[{"user":{"id":11}},{"user":null}]}`,
		"a null entry":                   `{"approved_by":[null]}`,
		"a user of id 0":                 `{"approved_by":[{"user":{"id":0}}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(body))
			}))
			t.Cleanup(server.Close)
			var logged bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelInfo}))
			client := gitlab.New(server.URL, platform.NewKeyPool([]string{"test-token"}, logger), logger)

			var fails childListingFailures
			var env stagedPR
			readPRApprovals(context.Background(), client, &fails, "grp", "proj", 7, &env)
			if env.ApprovalsRead || len(env.Approvals) != 0 {
				t.Errorf("approvals read = %v with %d; want not read and none (the stored set stays)", env.ApprovalsRead, len(env.Approvals))
			}
			if fails.count != 0 || len(fails.kinds) != 0 {
				t.Errorf("recorded %d incomplete listings (%v); want none: the client warned already", fails.count, fails.kinds)
			}
			if n := strings.Count(logged.String(), "level=WARN"); n != 1 {
				t.Errorf("%d WARN lines; want the client's one:\n%s", n, logged.String())
			}
		})
	}

	// The fake client's spelling of the same answer (any client that wraps
	// the sentinel), and the empty set, which is still the set.
	var fails childListingFailures
	var env stagedPR
	readPRApprovals(context.Background(), &approvalsClient{err: platform.ErrIncompleteChildSet}, &fails, "g", "p", 7, &env)
	if env.ApprovalsRead || fails.count != 0 {
		t.Errorf("a bare ErrIncompleteChildSet: read %v, %d failures; want not read, none", env.ApprovalsRead, fails.count)
	}
	var emptyFails childListingFailures
	env = stagedPR{}
	readPRApprovals(context.Background(), &approvalsClient{approvals: []model.PullRequestApproval{}}, &emptyFails, "g", "p", 7, &env)
	if !env.ApprovalsRead || emptyFails.count != 0 {
		t.Errorf("an empty set: read %v, %d failures; want read, none", env.ApprovalsRead, emptyFails.count)
	}
}

// An envelope staged by an older binary can carry an approver with no user
// id and be marked read. The store refuses that set (SR-18: the owning
// layer enforces it), so the processor counts one failed child write and
// the stored approvals stay as they were.
func TestProcessorKeepsTheStoredApprovalsWhenAStagedSetNamesAnUnidentifiedApprover(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const git = "https://gitlab.com/avx-proc-approvals-incomplete/p"
	pool := store.Pool()
	t.Cleanup(func() {
		c := context.Background()
		const mine = `(SELECT repo_id FROM aveloxis_data.repos WHERE repo_git = '` + git + `')`
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.pull_request_approvals WHERE repo_id IN `+mine)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.pull_requests WHERE repo_id IN `+mine)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_git = '`+git+`'`)
	})
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitLab, GitURL: git, Owner: "avx-proc-approvals-incomplete", Name: "p"})
	if err != nil {
		t.Fatal(err)
	}
	stored := func() map[int64]bool {
		t.Helper()
		rows, err := pool.Query(ctx, `SELECT approver_platform_user_id FROM aveloxis_data.pull_request_approvals WHERE repo_id = $1 AND revoked_at IS NULL`, repoID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		got := map[int64]bool{}
		for rows.Next() {
			var u int64
			if err := rows.Scan(&u); err != nil {
				t.Fatal(err)
			}
			got[u] = true
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return got
	}
	p := NewProcessor(store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	pr := `"pr":{"Number":7,"PlatformSrcID":990177,"Title":"t","State":"merged"}`
	run := func(rest string) {
		t.Helper()
		if err := p.processOne(ctx, repoID, int16(model.PlatformGitLab), EntityPullRequest, []byte(`{`+pr+rest+`}`)); err != nil {
			t.Fatal(err)
		}
	}
	run(`,"approvals_read":true,"approvals":[{"ApproverPlatformUserID":11,"PlatformID":2},{"ApproverPlatformUserID":22,"PlatformID":2}]`)
	if got := stored(); len(got) != 2 || !got[11] || !got[22] {
		t.Fatalf("seeded approvers %v; want 11 and 22", got)
	}
	run(`,"approvals_read":true,"approvals":[{"ApproverPlatformUserID":11,"PlatformID":2},{"ApproverPlatformUserID":0,"PlatformID":2}]`)
	if got := stored(); len(got) != 2 || !got[11] || !got[22] {
		t.Errorf("after a staged set with an unidentified approver: %v; want 11 and 22 kept", got)
	}
	if n := p.FailedChildWrites(); n != 1 {
		t.Errorf("%d failed child writes; want 1: the refused replace is counted", n)
	}
}
