// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

func (s *retentionSeed) approval(cntrb string, prID int64, when time.Time, revoked bool) {
	s.t.Helper()
	var revokedAt *time.Time
	if revoked {
		t := when.Add(time.Hour)
		revokedAt = &t
	}
	_, err := s.store.pool.Exec(s.ctx, `
		INSERT INTO aveloxis_data.pull_request_approvals
			(pull_request_id, repo_id, cntrb_id, platform_id, approver_platform_user_id, approved_at, revoked_at)
		VALUES ($1, $2, $3::uuid, 2, $4, $5, $6)`, prID, s.repoID, cntrb, s.next(), when, revokedAt)
	if err != nil {
		s.t.Fatalf("seed approval: %v", err)
	}
}

// A GitLab approval is an action of the approver, as a review is of its
// author (0.29.337): GitLab has no review object, so without this a GitLab
// project's reviewers did nothing in the retention series. A withdrawn
// approval is not counted.
func TestRetentionCountsAnApprovalAsAnAction(t *testing.T) {
	store, ctx := retentionConnect(t)
	t.Cleanup(store.Close)
	seed := newRetentionSeed(ctx, t, store)
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.pull_request_approvals WHERE repo_id = $1`, seed.repoID)
	})
	uniq := time.Now().UnixNano()
	m1 := time.Date(2025, 2, 10, 12, 0, 0, 0, time.UTC)

	author := seed.contributor(fmt.Sprintf("_avret_mrauthor_%d", uniq), "User", 0)
	// ada approves four merge requests: four actions, a repeat contributor
	// at threshold 4, by approvals alone.
	ada := seed.contributor(fmt.Sprintf("_avret_ada_%d", uniq), "User", 0)
	// bo has four approvals too, one of them withdrawn: three count.
	bo := seed.contributor(fmt.Sprintf("_avret_bo_%d", uniq), "User", 0)
	for i := 0; i < 4; i++ {
		pr := seed.pr(author, m1.Add(time.Duration(i)*time.Hour))
		seed.approval(ada, pr, m1.Add(time.Duration(i)*time.Hour), false)
		seed.approval(bo, pr, m1.Add(time.Duration(i)*time.Hour), i == 0)
	}

	since := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	until := time.Date(2025, 8, 1, 0, 0, 0, 0, time.UTC)
	driveBy, repeat, err := store.ContributorRetentionSeries(ctx, []int64{seed.repoID}, "month", since, until, 4)
	if err != nil {
		t.Fatalf("ContributorRetentionSeries: %v", err)
	}
	// repeat: the author (4 merge requests) and ada (4 approvals).
	if got := monthValue(repeat, 2025, time.February); got != 2 {
		t.Errorf("2025-02 repeat = %v, want 2 (the author, and ada by her four approvals)", got)
	}
	// drive-by: bo, with three approvals that stand.
	if got := monthValue(driveBy, 2025, time.February); got != 1 {
		t.Errorf("2025-02 drive_by = %v, want 1 (bo: a withdrawn approval is not an action)", got)
	}
}

// The contribution queries count a GitLab approval as a review: the approver
// is a contributor of the window, and the approval is in their review count.
// A withdrawn approval and one outside the window are not.
func TestContributionQueriesCountAnApprovalAsAReview(t *testing.T) {
	store, ctx := retentionConnect(t)
	t.Cleanup(store.Close)
	seed := newRetentionSeed(ctx, t, store)
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.pull_request_approvals WHERE repo_id = $1`, seed.repoID)
	})
	uniq := time.Now().UnixNano()
	in := time.Date(2025, 2, 10, 12, 0, 0, 0, time.UTC)
	before := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	since := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	until := time.Date(2025, 8, 1, 0, 0, 0, 0, time.UTC)

	author := seed.contributor(fmt.Sprintf("_avret_cq_author_%d", uniq), "User", 0)
	ada := seed.contributor(fmt.Sprintf("_avret_cq_ada_%d", uniq), "User", 0) // two approvals in the window, nothing else
	wim := seed.contributor(fmt.Sprintf("_avret_cq_wim_%d", uniq), "User", 0) // one approval, withdrawn
	old := seed.contributor(fmt.Sprintf("_avret_cq_old_%d", uniq), "User", 0) // one approval, before the window
	pr1, pr2 := seed.pr(author, in), seed.pr(author, in.Add(time.Hour))
	seed.approval(ada, pr1, in, false)
	seed.approval(ada, pr2, in.Add(time.Hour), false)
	seed.approval(wim, pr1, in, true)
	seed.approval(old, pr1, before, false)

	people, err := store.GetRepoContributors(ctx, seed.repoID, since, until)
	if err != nil {
		t.Fatalf("GetRepoContributors: %v", err)
	}
	inWindow := map[string]bool{}
	for _, p := range people {
		inWindow[p.CntrbID] = true
	}
	if !inWindow[ada] {
		t.Error("an approver is not a contributor of the window: approvals are not counted")
	}
	if inWindow[wim] || inWindow[old] {
		t.Errorf("counted as a contributor of the window: withdrawn approval = %v, approval before the window = %v; want neither", inWindow[wim], inWindow[old])
	}

	top, err := store.TopContributors(ctx, seed.repoID, since, until, 100, false)
	if err != nil {
		t.Fatalf("TopContributors: %v", err)
	}
	reviews := map[string]int{}
	listed := map[string]bool{}
	for _, c := range top {
		reviews[c.CntrbID] = c.Reviews
		listed[c.CntrbID] = true
	}
	if reviews[ada] != 2 {
		t.Errorf("the approver's review count = %d, want 2 (her two approvals)", reviews[ada])
	}
	if listed[wim] || listed[old] {
		t.Errorf("listed with activity: withdrawn approval = %v, approval before the window = %v; want neither", listed[wim], listed[old])
	}
}

// 0.29.337's one-off step removes exactly the reviews that were never
// reviews, and frees what pointed at them.
func TestTheStepRemovesOnlyReviewsThatWereNotReviews(t *testing.T) {
	store, ctx := retentionConnect(t)
	t.Cleanup(store.Close)
	uniq := time.Now().UnixNano()
	repo := func(platform int, name string) int64 {
		t.Helper()
		var id int64
		url := fmt.Sprintf("https://avx-notreviews.example/%s-%d", name, uniq)
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_group_id, repo_git, repo_name, repo_owner, platform_id)
			VALUES (1, $1, $2, 'avx-notreviews', $3) RETURNING repo_id`, url, name, platform).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	// Registered before the rows exist, by the owner this test alone uses.
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		const mine = ` IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = 'avx-notreviews')`
		for _, table := range []string{"review_comments", "messages", "pull_request_reviews", "pull_requests", "repos"} {
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.`+table+` WHERE repo_id`+mine)
		}
	})
	gitlab, github := repo(2, "gl"), repo(1, "gh")
	pr := func(repoID int64, n int) int64 {
		t.Helper()
		var id int64
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.pull_requests (repo_id, platform_pr_id, pr_number) VALUES ($1, $2, $3) RETURNING pull_request_id`,
			repoID, uniq%1000000000+int64(n), n).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	review := func(repoID, prID int64, platform int, platformReviewID int64, state string) int64 {
		t.Helper()
		var id int64
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.pull_request_reviews (pull_request_id, repo_id, platform_id, platform_review_id, review_state)
			VALUES ($1, $2, $3, $4, $5) RETURNING pr_review_id`, prID, repoID, platform, platformReviewID, state).Scan(&id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	glApproval := review(gitlab, pr(gitlab, 1), 2, 0, "APPROVED")  // a GitLab approval stored as a review
	ghEmpty := review(github, pr(github, 1), 1, 0, "")             // a null node decoded as zeros
	ghKeptZero := review(github, pr(github, 2), 1, 0, "COMMENTED") // id 0 but a real state: not that shape, kept
	ghReal := review(github, pr(github, 3), 1, 4242, "APPROVED")   // an ordinary review
	glRealID := review(gitlab, pr(gitlab, 2), 2, 5151, "APPROVED") // a GitLab row with a real id: not that shape, kept

	// A review comment linked to the doomed GitLab row keeps its text and
	// loses the link.
	var msgID, commentID int64
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.messages (repo_id, platform_msg_id, platform_id, msg_text) VALUES ($1, $2, 2, 'kept') RETURNING msg_id`,
		gitlab, uniq%1000000000).Scan(&msgID); err != nil {
		t.Fatal(err)
	}
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.review_comments (pr_review_id, repo_id, msg_id, platform_src_id) VALUES ($1, $2, $3, $4) RETURNING review_comment_id`,
		glApproval, gitlab, msgID, uniq%1000000000).Scan(&commentID); err != nil {
		t.Fatal(err)
	}

	// A review-body ref and a mailing-list message linked to the doomed
	// row: the ref goes with its review, the message loses the link. Both
	// foreign keys would refuse the delete otherwise.
	var refID, mailID, untouched int64
	// Registered before the rows exist, by repository and not by row id: a
	// failure part-way must not leave rows that block the deletes above.
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.email_message WHERE repo_id = ANY($1)`, []int64{gitlab, github})
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.pull_request_review_message_ref WHERE repo_id = ANY($1)`, []int64{gitlab, github})
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repos WHERE repo_owner = 'avx-notreviews' AND repo_name = 'untouched' AND repo_git = $1`, fmt.Sprintf("https://avx-notreviews.example/untouched-%d", uniq))
	})
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.pull_request_review_message_ref (pr_review_id, repo_id, msg_id, pr_review_msg_src_id)
		VALUES ($1, $2, $3, $4) RETURNING pr_review_msg_ref_id`, glApproval, gitlab, msgID, uniq%1000000000).Scan(&refID); err != nil {
		t.Fatal(err)
	}
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.email_message
		(repo_id, platform_id, message_id_header, sender_email, subject, sent_at, msg_class, linked_pr_review_id)
		VALUES ($1, 2, $2, 'a@example.org', 's', NOW(), 'mailing_list_only', $3) RETURNING email_message_id`,
		gitlab, fmt.Sprintf("<avx-notreviews-%d@x>", uniq), glApproval).Scan(&mailID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.pool.Exec(ctx, `UPDATE aveloxis_data.repos SET data_changed_at = NULL WHERE repo_id = ANY($1)`, []int64{gitlab, github}); err != nil {
		t.Fatal(err)
	}
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_group_id, repo_git, repo_name, repo_owner, platform_id)
		VALUES (1, $1, 'untouched', 'avx-notreviews', 1) RETURNING repo_id`, fmt.Sprintf("https://avx-notreviews.example/untouched-%d", uniq)).Scan(&untouched); err != nil {
		t.Fatal(err)
	}

	// The step's own statement, read from the migrate (it is a literal
	// there for the step-order analyzer; a copy here could drift from it).
	stage := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func migrateStage10RecentReleases("))
	label := `"v0.29.337 remove the reviews stored with platform id 0 that were approvals or empty nodes",`
	at := strings.Index(stage, label)
	if at < 0 {
		t.Fatal("the 0.29.337 step is not in migrateStage10RecentReleases")
	}
	literals := srctest.BacktickLiterals(stage[at:])
	if len(literals) == 0 || !strings.Contains(literals[0], "WITH doomed AS") {
		t.Fatal("the 0.29.337 step's statement was not found after its label")
	}
	stepSQL := strings.Trim(literals[0], "`")
	if _, err := store.pool.Exec(ctx, stepSQL); err != nil {
		t.Fatalf("the step: %v", err)
	}
	exists := func(id int64) bool {
		t.Helper()
		var ok bool
		if err := store.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM aveloxis_data.pull_request_reviews WHERE pr_review_id = $1)`, id).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if exists(glApproval) || exists(ghEmpty) {
		t.Errorf("not removed: the GitLab id-0 row still there = %v, the all-empty GitHub row = %v", exists(glApproval), exists(ghEmpty))
	}
	if !exists(ghKeptZero) || !exists(ghReal) || !exists(glRealID) {
		t.Errorf("a row outside the two shapes was removed: the GitHub id-0 row with a state = %v, the ordinary GitHub review = %v, the GitLab row with a real id = %v",
			exists(ghKeptZero), exists(ghReal), exists(glRealID))
	}
	var link *int64
	if err := store.pool.QueryRow(ctx, `SELECT pr_review_id FROM aveloxis_data.review_comments WHERE review_comment_id = $1`, commentID).Scan(&link); err != nil {
		t.Fatalf("the review comment was removed with its review: %v", err)
	}
	if link != nil {
		t.Errorf("the review comment still links review %d", *link)
	}
	var refs int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.pull_request_review_message_ref WHERE pr_review_msg_ref_id = $1`, refID).Scan(&refs); err != nil {
		t.Fatal(err)
	}
	if refs != 0 {
		t.Error("the review-body ref of a removed review is still there")
	}
	var mailLink *int64
	if err := store.pool.QueryRow(ctx, `SELECT linked_pr_review_id FROM aveloxis_data.email_message WHERE email_message_id = $1`, mailID).Scan(&mailLink); err != nil {
		t.Fatalf("the mailing-list message was removed with its review: %v", err)
	}
	if mailLink != nil {
		t.Errorf("the mailing-list message still links review %d", *mailLink)
	}
	// The repositories a row was removed from are stamped, so cached API
	// answers follow; one that lost nothing is not.
	stamped := func(id int64) bool {
		t.Helper()
		var ok bool
		if err := store.pool.QueryRow(ctx, `SELECT data_changed_at IS NOT NULL FROM aveloxis_data.repos WHERE repo_id = $1`, id).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	if !stamped(gitlab) || !stamped(github) {
		t.Errorf("stamped: the GitLab repository = %v, the GitHub one = %v; want both (each lost a row)", stamped(gitlab), stamped(github))
	}
	if stamped(untouched) {
		t.Error("a repository that lost no row was stamped")
	}
	// Run again: nothing left to do, and no error.
	if _, err := store.pool.Exec(ctx, stepSQL); err != nil {
		t.Errorf("a second run: %v", err)
	}
}

// The three 8Knot views that changed, built from matviews.sql over an
// approval: it is an approving review of its approver, a withdrawn one is
// not, the recent view keeps its 13 months, and the per-file view lists the
// approver among the file's reviewers once.
func TestViewsCountAnApprovalAsAnApprovingReview(t *testing.T) {
	base := os.Getenv("AVELOXIS_TEST_DB")
	if base == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := NewPostgresStore(ctx, emptyTestDatabase(t, ctx, base), logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := RunMigrations(ctx, store, logger); err != nil {
		t.Fatal(err)
	}
	var repoID, prID int64
	scan := func(dst any, q string, args ...any) {
		t.Helper()
		if err := store.pool.QueryRow(ctx, q, args...).Scan(dst); err != nil {
			t.Fatal(err)
		}
	}
	repoID, err = store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitLab, GitURL: "https://gitlab.com/avx-views/p", Owner: "avx-views", Name: "p"})
	if err != nil {
		t.Fatal(err)
	}
	person := func(login string) string {
		t.Helper()
		var id string
		scan(&id, `INSERT INTO aveloxis_data.contributors (cntrb_login, gl_username) VALUES ($1, $1) RETURNING cntrb_id::text`, login)
		return id
	}
	author, ada, wim, old := person("avx-author"), person("avx-ada"), person("avx-wim"), person("avx-old")
	scan(&prID, `INSERT INTO aveloxis_data.pull_requests (repo_id, platform_pr_id, pr_number, author_id, created_at)
		VALUES ($1, 1, 1, $2::uuid, NOW() - interval '2 days') RETURNING pull_request_id`, repoID, author)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.pull_request_files (pull_request_id, repo_id, pr_file_path) VALUES ($1, $2, 'a.go')`, prID, repoID)
	approve := func(cntrb string, user int, at, revoked string) {
		t.Helper()
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.pull_request_approvals
			(pull_request_id, repo_id, cntrb_id, platform_id, approver_platform_user_id, approved_at, revoked_at)
			VALUES ($1, $2, $3::uuid, 2, $4, NOW() - $5::interval, CASE WHEN $6 = '' THEN NULL ELSE NOW() - $6::interval END)`,
			prID, repoID, cntrb, user, at, revoked)
	}
	approve(ada, 11, "1 day", "")
	approve(wim, 22, "1 day", "1 hour") // withdrawn
	approve(old, 33, "20 months", "")   // older than the recent view's 13 months
	// ada also reviewed, as a forge with both would have it: one reviewer.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.pull_request_reviews
		(pull_request_id, repo_id, cntrb_id, platform_id, platform_review_id, review_state, submitted_at)
		VALUES ($1, $2, $3::uuid, 2, 77, 'COMMENTED', NOW() - interval '1 day')`, prID, repoID, ada)
	if err := CreateMaterializedViews(ctx, store, logger); err != nil {
		t.Fatalf("building the views from matviews.sql: %v", err)
	}

	approvals := func(view, cntrb string) int {
		t.Helper()
		var n int
		scan(&n, `SELECT count(*) FROM aveloxis_data.`+view+` WHERE cntrb_id = $1::uuid AND repo_id = $2 AND action = 'pull_request_review_APPROVED'`, cntrb, repoID)
		return n
	}
	for _, c := range []struct {
		view, who, cntrb string
		want             int
	}{
		{"explorer_contributor_actions", "the approver", ada, 1},
		{"explorer_contributor_actions", "a withdrawn approval's approver", wim, 0},
		{"explorer_contributor_actions", "an approver of 20 months ago", old, 1},
		{"explorer_contributor_recent_actions", "the approver", ada, 1},
		{"explorer_contributor_recent_actions", "a withdrawn approval's approver", wim, 0},
		{"explorer_contributor_recent_actions", "an approver of 20 months ago", old, 0},
	} {
		if got := approvals(c.view, c.cntrb); got != c.want {
			t.Errorf("%s: %d approving-review row(s) for %s, want %d", c.view, got, c.who, c.want)
		}
	}
	var login string
	scan(&login, `SELECT login FROM aveloxis_data.explorer_contributor_actions WHERE cntrb_id = $1::uuid AND action = 'pull_request_review_APPROVED'`, ada)
	if login != "avx-ada" {
		t.Errorf("the approval is labelled %q, want avx-ada", login)
	}

	var reviewers string
	scan(&reviewers, `SELECT reviewer_ids FROM aveloxis_data.explorer_cntrb_per_file WHERE repo_id = $1 AND file_path = 'a.go'`, repoID)
	got := strings.Split(reviewers, ",")
	sort.Strings(got)
	want := []string{ada, old}
	sort.Strings(want)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("the file's reviewers = %v; want %v: the approvers whose approval stands, each once, and not the withdrawn one", got, want)
	}
}

// stepStatement is a recorded step's own SQL, read from the migrate (it is
// a literal there for the step-order analyzer; a copy here could drift).
func stepStatement(t *testing.T, label string) string {
	t.Helper()
	stage := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func migrateStage10RecentReleases("))
	at := strings.Index(stage, `"`+label+`",`)
	if at < 0 {
		t.Fatalf("the step %q is not in migrateStage10RecentReleases", label)
	}
	literals := srctest.BacktickLiterals(stage[at:])
	if len(literals) == 0 {
		t.Fatalf("no statement after the step %q", label)
	}
	return strings.Trim(literals[0], "`")
}

// 0.29.337 removes the GitLab reviews that were approvals, and only a full
// collection reads the approvals in their place. The migrate flags every
// collected GitLab repository for one itself: a flag set by hand on a
// repository that is being collected is cleared when that collection
// completes (the job reads the flag when it claims the repository), and
// the migrate runs with collection stopped.
func TestTheMigrateFlagsCollectedGitLabRepositoriesForAFullCollection(t *testing.T) {
	store, ctx := retentionConnect(t)
	t.Cleanup(store.Close)
	uniq := time.Now().UnixNano()
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		const mine = ` IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = 'avx-flagfull')`
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id`+mine)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repos WHERE repo_id`+mine)
	})
	queued := func(platform int, name string, collected bool) int64 {
		t.Helper()
		var id int64
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_group_id, repo_git, repo_name, repo_owner, platform_id)
			VALUES (1, $1, $2, 'avx-flagfull', $3) RETURNING repo_id`,
			fmt.Sprintf("https://avx-flagfull.example/%s-%d", name, uniq), name, platform).Scan(&id); err != nil {
			t.Fatal(err)
		}
		if err := store.EnqueueRepo(ctx, id, 100); err != nil {
			t.Fatal(err)
		}
		if collected {
			mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.collection_queue SET last_collected = NOW() - interval '1 day', force_full_collect = FALSE WHERE repo_id = $1`, id)
		}
		return id
	}
	gitlabCollected := queued(2, "gl-collected", true)
	gitlabNew := queued(2, "gl-new", false)
	githubCollected := queued(1, "gh-collected", true)
	// A row left 'collecting' by a stop or a crash is requeued at start
	// with whatever flag it has: it is flagged like the others.
	gitlabInFlight := queued(2, "gl-in-flight", true)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.collection_queue SET status = 'collecting' WHERE repo_id = $1`, gitlabInFlight)

	sql := stepStatement(t, "v0.29.337 flag every collected GitLab repository for one full collection")
	if _, err := store.pool.Exec(ctx, sql); err != nil {
		t.Fatalf("the step: %v", err)
	}
	flagged := func(id int64) bool {
		t.Helper()
		var f bool
		if err := store.pool.QueryRow(ctx, `SELECT force_full_collect FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, id).Scan(&f); err != nil {
			t.Fatal(err)
		}
		return f
	}
	if !flagged(gitlabCollected) {
		t.Error("a collected GitLab repository was not flagged: its approvals and events are never read")
	}
	if !flagged(gitlabInFlight) {
		t.Error("a collected GitLab repository whose row is 'collecting' was not flagged")
	}
	if flagged(githubCollected) {
		t.Error("a GitHub repository was flagged: this release changes nothing it collected")
	}
	if flagged(gitlabNew) {
		t.Error("a GitLab repository never collected was flagged: its first collection is a full one already")
	}
}
