// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A merge request's approvals are their own rows (0.29.337). GitLab's
// approvals were stored as reviews with platform id 0, and the reviews
// table's unique key on that id kept ONE per merge request: every approver
// but the last collected was overwritten. ReplacePRApprovals writes the
// forge's whole current set in one transaction.
func TestReplacePRApprovalsKeepsEveryApproverAndFollowsTheForge(t *testing.T) {
	store, ctx := openSR5Store(t)
	// Registered before the rows exist, by the names this test alone uses.
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		const mine = `(SELECT repo_id FROM aveloxis_data.repos WHERE repo_git = 'https://gitlab.com/avx-approvals/p')`
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.pull_request_approvals WHERE repo_id IN `+mine)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.pull_requests WHERE repo_id IN `+mine)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repos WHERE repo_git = 'https://gitlab.com/avx-approvals/p'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_login LIKE '\_avx\_approver\_%'`)
	})
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitLab, GitURL: "https://gitlab.com/avx-approvals/p", Owner: "avx-approvals", Name: "p"})
	if err != nil {
		t.Fatal(err)
	}
	prID, err := store.UpsertPullRequest(ctx, &model.PullRequest{RepoID: repoID, PlatformSrcID: 990001, Number: 7, Title: "t", State: "open"})
	if err != nil {
		t.Fatal(err)
	}
	t1 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC)
	approval := func(user int64, at *time.Time) model.PullRequestApproval {
		return model.PullRequestApproval{PlatformID: model.PlatformGitLab, ApproverPlatformUserID: user, ApprovedAt: at,
			Origin: model.DataOrigin{DataSource: "test"}}
	}
	current := func() map[int64]bool {
		t.Helper()
		rows, err := store.pool.Query(ctx, `SELECT approver_platform_user_id FROM aveloxis_data.pull_request_approvals
			WHERE pull_request_id = $1 AND revoked_at IS NULL`, prID)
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
		if n != len(got) {
			t.Errorf("%d current rows for %d approvers: an approver is stored twice", n, len(got))
		}
		return got
	}

	// Two approvers: both are kept (the defect kept one).
	if err := store.ReplacePRApprovals(ctx, prID, repoID, []model.PullRequestApproval{approval(11, &t1), approval(22, &t2)}); err != nil {
		t.Fatal(err)
	}
	if got := current(); len(got) != 2 || !got[11] || !got[22] {
		t.Fatalf("after two approvals: %v; want approvers 11 and 22", got)
	}
	// Collected again unchanged: still two rows, not four.
	if err := store.ReplacePRApprovals(ctx, prID, repoID, []model.PullRequestApproval{approval(11, &t1), approval(22, &t2)}); err != nil {
		t.Fatal(err)
	}
	if got := current(); len(got) != 2 {
		t.Fatalf("after a second identical collection: %v; want the same two", got)
	}
	// One approval withdrawn on the forge: it is no longer current.
	if err := store.ReplacePRApprovals(ctx, prID, repoID, []model.PullRequestApproval{approval(11, &t1)}); err != nil {
		t.Fatal(err)
	}
	if got := current(); len(got) != 1 || !got[11] {
		t.Fatalf("after 22 withdrew: %v; want 11 alone", got)
	}
	// An approval with no time, collected twice, and the same approver
	// listed twice in one answer: one row each time.
	if err := store.ReplacePRApprovals(ctx, prID, repoID, []model.PullRequestApproval{approval(33, nil), approval(33, nil)}); err != nil {
		t.Fatal(err)
	}
	if got := current(); len(got) != 1 || !got[33] {
		t.Fatalf("one approver named twice in one answer, with no time: %v; want 33 once", got)
	}
	if err := store.ReplacePRApprovals(ctx, prID, repoID, []model.PullRequestApproval{approval(33, nil)}); err != nil {
		t.Fatal(err)
	}
	if got := current(); len(got) != 1 || !got[33] {
		t.Fatalf("an approval with no time: %v; want 33 once", got)
	}
	// The approver's contributor is resolved by the collector before the
	// write, and a resolve that fails for a passing reason hands over none.
	// The replace must not forget a contributor it already knew for the
	// same approver. (A set naming an approver with no user id is refused
	// whole since 0.30.3: TestReplacePRApprovalsRefusesASetWithAnUnidentifiedApprover.)
	var known string
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.contributors (cntrb_login, gl_username)
		VALUES ($1, $1) RETURNING cntrb_id::text`, fmt.Sprintf("_avx_approver_%d", time.Now().UnixNano())).Scan(&known); err != nil {
		t.Fatal(err)
	}
	resolved := approval(55, &t1)
	resolved.ContributorID = &known
	if err := store.ReplacePRApprovals(ctx, prID, repoID, []model.PullRequestApproval{resolved}); err != nil {
		t.Fatal(err)
	}
	// 0.30.3: a set naming an approver with no user id is refused whole
	// (TestReplacePRApprovalsRefusesASetWithAnUnidentifiedApprover); this
	// case is about the contributor kept across a read that resolved nobody.
	if err := store.ReplacePRApprovals(ctx, prID, repoID, []model.PullRequestApproval{approval(55, &t1)}); err != nil {
		t.Fatal(err)
	}
	var kept *string
	if err := store.pool.QueryRow(ctx, `SELECT cntrb_id::text FROM aveloxis_data.pull_request_approvals
		WHERE pull_request_id = $1 AND approver_platform_user_id = 55 AND revoked_at IS NULL`, prID).Scan(&kept); err != nil {
		t.Fatal(err)
	}
	if kept == nil || *kept != known {
		t.Errorf("the approver's contributor after a read that resolved nobody = %v, want %s kept", kept, known)
	}
	if got := current(); len(got) != 1 || !got[55] {
		t.Errorf("current approvers %v; want 55 alone", got)
	}
	// A contributor the caller gives replaces the one stored: the stored
	// one only fills a gap.
	var other string
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.contributors (cntrb_login, gl_username)
		VALUES ($1, $1) RETURNING cntrb_id::text`, fmt.Sprintf("_avx_approver_b_%d", time.Now().UnixNano())).Scan(&other); err != nil {
		t.Fatal(err)
	}
	given := approval(55, &t1)
	given.ContributorID = &other
	if err := store.ReplacePRApprovals(ctx, prID, repoID, []model.PullRequestApproval{given}); err != nil {
		t.Fatal(err)
	}
	if err := store.pool.QueryRow(ctx, `SELECT cntrb_id::text FROM aveloxis_data.pull_request_approvals
		WHERE pull_request_id = $1 AND approver_platform_user_id = 55 AND revoked_at IS NULL`, prID).Scan(&kept); err != nil {
		t.Fatal(err)
	}
	if kept == nil || *kept != other {
		t.Errorf("the approver's contributor = %v, want %s: the one the caller gave", kept, other)
	}

	// A row kept as history (revoked_at set; nothing writes one yet) is not
	// a current approval: a replace leaves it where it is.
	if _, err := store.pool.Exec(ctx, `INSERT INTO aveloxis_data.pull_request_approvals
		(pull_request_id, repo_id, platform_id, approver_platform_user_id, approved_at, revoked_at)
		VALUES ($1, $2, 2, 44, $3, $4)`, prID, repoID, t1, t2); err != nil {
		t.Fatal(err)
	}
	// Every approval withdrawn: the complete empty answer clears them.
	if err := store.ReplacePRApprovals(ctx, prID, repoID, nil); err != nil {
		t.Fatal(err)
	}
	if got := current(); len(got) != 0 {
		t.Fatalf("after every approval was withdrawn: %v; want none", got)
	}
	var history int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.pull_request_approvals
		WHERE pull_request_id = $1 AND revoked_at IS NOT NULL`, prID).Scan(&history); err != nil {
		t.Fatal(err)
	}
	if history != 1 {
		t.Errorf("%d history rows after a replace; want the 1 that was there (a replace removes current rows only)", history)
	}
}

// An approval is attributed as it is written. When the collector hands over
// no contributor (its resolve failed for a passing reason), the writer takes
// the one the forge identity names: contributor_identities, keyed on the
// repository's platform and the approver's numeric user id, the same rule
// backfill-identities applies to assignees and reviewers. A number on
// another forge is another person, and a number no identity carries stays
// unattributed until one does; backfill-identities then fills it.
func TestApprovalsTakeTheirContributorFromTheForgeIdentity(t *testing.T) {
	store, ctx := openSR5Store(t)
	const git = "https://gitlab.com/avx-approval-identity/p"
	tag := time.Now().UnixNano()
	base := tag % 1000000000000
	known, elsewhere, late := base+1, base+2, base+3
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		const mine = `(SELECT repo_id FROM aveloxis_data.repos WHERE repo_git = '` + git + `')`
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.pull_request_approvals WHERE repo_id IN `+mine)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.pull_requests WHERE repo_id IN `+mine)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repos WHERE repo_git = '`+git+`'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributor_identities WHERE login LIKE '\_avx\_apid\_%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_login LIKE '\_avx\_apid\_%'`)
	})
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitLab, GitURL: git, Owner: "avx-approval-identity", Name: "p"})
	if err != nil {
		t.Fatal(err)
	}
	prID, err := store.UpsertPullRequest(ctx, &model.PullRequest{RepoID: repoID, PlatformSrcID: 990002, Number: 8, Title: "t", State: "merged"})
	if err != nil {
		t.Fatal(err)
	}
	person := func(name string, platform int, user int64) string {
		t.Helper()
		login := fmt.Sprintf("_avx_apid_%s_%d", name, tag)
		var id string
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.contributors (cntrb_login, gl_username) VALUES ($1, $1) RETURNING cntrb_id::text`, login).Scan(&id); err != nil {
			t.Fatal(err)
		}
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, $2, $3, $4)`, id, platform, user, login)
		return id
	}
	ada := person("ada", 2, known) // this forge's identity of the first approver
	person("other", 1, elsewhere)  // the second approver's NUMBER, on another forge
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	set := func() []model.PullRequestApproval {
		var out []model.PullRequestApproval
		for _, u := range []int64{known, elsewhere, late} {
			out = append(out, model.PullRequestApproval{PlatformID: model.PlatformGitLab, ApproverPlatformUserID: u, ApprovedAt: &at, Origin: model.DataOrigin{DataSource: "test"}})
		}
		return out
	}
	if err := store.ReplacePRApprovals(ctx, prID, repoID, set()); err != nil {
		t.Fatal(err)
	}
	who := func(user int64) *string {
		t.Helper()
		var id *string
		if err := store.pool.QueryRow(ctx, `SELECT cntrb_id::text FROM aveloxis_data.pull_request_approvals WHERE pull_request_id = $1 AND approver_platform_user_id = $2`, prID, user).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	if got := who(known); got == nil || *got != ada {
		t.Errorf("the approver this forge's identity names is attributed to %v, want %s: attribution is done as the row is written", got, ada)
	}
	if got := who(elsewhere); got != nil {
		t.Errorf("an approver whose number only ANOTHER forge's identity carries was attributed to %s", *got)
	}
	if got := who(late); got != nil {
		t.Errorf("an approver no identity carries was attributed to %s", *got)
	}

	// When the sources disagree, the order is: the contributor the caller
	// resolved, then the forge identity, then the one this table held. The
	// table's own earlier value is the stalest of the three (a merge of two
	// contributor rows moves the identity to the winner and leaves the
	// approval on the loser), so it only fills a gap the others leave.
	stale := person("stale", 1, base+9) // any contributor that is not ada; its identity is on another forge
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.pull_request_approvals SET cntrb_id = $3::uuid WHERE pull_request_id = $1 AND approver_platform_user_id = ANY($2)`,
		prID, []int64{known, late}, stale)
	if err := store.ReplacePRApprovals(ctx, prID, repoID, set()); err != nil {
		t.Fatal(err)
	}
	if got := who(known); got == nil || *got != ada {
		t.Errorf("held %s, identity names %s, caller gave none: attributed to %v; want the identity's", stale, ada, got)
	}
	if got := who(late); got == nil || *got != stale {
		t.Errorf("held %s, no identity, caller gave none: attributed to %v; want the held one kept", stale, got)
	}
	given := set()
	given[0].ContributorID = &stale
	if err := store.ReplacePRApprovals(ctx, prID, repoID, given); err != nil {
		t.Fatal(err)
	}
	if got := who(known); got == nil || *got != stale {
		t.Errorf("caller gave %s, identity names %s: attributed to %v; want the caller's", stale, ada, got)
	}
	// Back to unattributed for the third approver, as a first read leaves it.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.pull_request_approvals SET cntrb_id = NULL WHERE pull_request_id = $1 AND approver_platform_user_id = $2`, prID, late)

	// The identity of the third approver arrives later (the contributor was
	// collected afterwards). backfill-identities fills the stored row: its
	// dry run counts one more, and the run writes it.
	before, err := store.BackfillAssignmentIdentities(ctx, 1000000, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	lea := person("lea", 2, late)
	after, err := store.BackfillAssignmentIdentities(ctx, 1000000, 0, true)
	if err != nil || after != before+1 {
		t.Errorf("the dry run counts %d -> %d (%v); want one more: the approval the new identity names", before, after, err)
	}
	if _, err := store.BackfillAssignmentIdentities(ctx, 1000000, 0, false); err != nil {
		t.Fatal(err)
	}
	if got := who(late); got == nil || *got != lea {
		t.Errorf("after backfill-identities the approver is attributed to %v, want %s", got, lea)
	}
	if got := who(elsewhere); got != nil {
		t.Errorf("backfill-identities attributed an approver by another forge's identity: %s", *got)
	}
}
