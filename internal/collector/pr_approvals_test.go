// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// approvalsClient is a forge client that lists approvals (GitLab's shape).
type approvalsClient struct {
	platform.Client
	approvals []model.PullRequestApproval
	err       error
}

func (c *approvalsClient) ListPRApprovals(context.Context, string, string, int) ([]model.PullRequestApproval, error) {
	return c.approvals, c.err
}

// noApprovalsClient is a forge client with no approvals to list (GitHub).
type noApprovalsClient struct{ platform.Client }

// The store REPLACES a merge request's approvals from the staged set, so
// the envelope says whether the set was read: read (empty included), a
// failure (counted, nothing replaced), the forge's 404 (not counted,
// nothing replaced), a shutdown, and a forge with no approvals at all.
func TestReadPRApprovalsMarksTheSetOnlyWhenItWasRead(t *testing.T) {
	two := []model.PullRequestApproval{{ApproverPlatformUserID: 11}, {ApproverPlatformUserID: 22}}
	stopped, stop := context.WithCancel(context.Background())
	stop()
	for name, tc := range map[string]struct {
		ctx      context.Context
		client   platform.Client
		wantRead bool
		wantN    int
		wantFail int
	}{
		"read":                      {context.Background(), &approvalsClient{approvals: two}, true, 2, 0},
		"read and empty":            {context.Background(), &approvalsClient{}, true, 0, 0},
		"failed":                    {context.Background(), &approvalsClient{err: fmt.Errorf("approvals: %w", platform.ErrTransient)}, false, 0, 1},
		"the forge says not found":  {context.Background(), &approvalsClient{err: fmt.Errorf("approvals: %w", platform.ErrNotFound)}, false, 0, 0},
		"shutdown":                  {stopped, &approvalsClient{err: context.Canceled}, false, 0, 0},
		"a forge with no approvals": {context.Background(), &noApprovalsClient{}, false, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			var fails childListingFailures
			var env stagedPR
			readPRApprovals(tc.ctx, tc.client, &fails, "g", "p", 7, &env)
			if env.ApprovalsRead != tc.wantRead || len(env.Approvals) != tc.wantN || fails.count != tc.wantFail {
				t.Errorf("read %v with %d approvals, %d failures; want %v, %d, %d", env.ApprovalsRead, len(env.Approvals), fails.count, tc.wantRead, tc.wantN, tc.wantFail)
			}
		})
	}
}

// The batch's envelope keeps the pair, and the staged JSON carries it: a
// set that was read and is EMPTY must survive the round trip as "read", or
// the processor would never clear withdrawn approvals.
func TestStagedPRCarriesApprovalsAndWhetherTheyWereRead(t *testing.T) {
	env := stagedPRFromBatch(platform.StagedPR{PR: model.PullRequest{Number: 7}, ApprovalsRead: true})
	raw, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	var back stagedPR
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if !back.ApprovalsRead || len(back.Approvals) != 0 {
		t.Errorf("a read, empty set came back as read=%v with %d approvals", back.ApprovalsRead, len(back.Approvals))
	}
	with := stagedPRFromBatch(platform.StagedPR{Approvals: []model.PullRequestApproval{{ApproverPlatformUserID: 11}}, ApprovalsRead: true})
	if len(with.Approvals) != 1 || !with.ApprovalsRead {
		t.Errorf("the batch's approvals were not carried: %+v", with)
	}
	if not := stagedPRFromBatch(platform.StagedPR{}); not.ApprovalsRead {
		t.Error("a batch with no approvals read is marked read")
	}
	// The approval's time survives staging with its instant, and no time
	// stays no time (the store keeps NULL for it).
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.FixedZone("", 2*3600))
	timed := stagedPRFromBatch(platform.StagedPR{ApprovalsRead: true, Approvals: []model.PullRequestApproval{
		{ApproverPlatformUserID: 11, ApprovedAt: &at}, {ApproverPlatformUserID: 22}}})
	if raw, err = json.Marshal(timed); err != nil {
		t.Fatal(err)
	}
	back = stagedPR{}
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if len(back.Approvals) != 2 || back.Approvals[0].ApprovedAt == nil || !back.Approvals[0].ApprovedAt.Equal(at) || back.Approvals[1].ApprovedAt != nil {
		t.Errorf("approval times after staging: %+v; want %v and none", back.Approvals, at)
	}
}

// Through the processor, on a real database: a staged merge request's
// approvals are written, every approver of them; a later envelope whose set
// was read and is empty clears them; one whose set was NOT read leaves them.
func TestProcessorReplacesApprovalsOnlyFromASetThatWasRead(t *testing.T) {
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
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitLab, GitURL: "https://gitlab.com/avx-proc-approvals/p", Owner: "avx-proc-approvals", Name: "p"})
	if err != nil {
		t.Fatal(err)
	}
	pool := store.Pool()
	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.pull_request_approvals WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.pull_requests WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
	})
	count := func() int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.pull_request_approvals WHERE repo_id = $1 AND revoked_at IS NULL`, repoID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	p := NewProcessor(store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	pr := `"pr":{"Number":7,"PlatformSrcID":990077,"Title":"t","State":"open"}`
	run := func(rest string) {
		t.Helper()
		if err := p.processOne(ctx, repoID, int16(model.PlatformGitLab), EntityPullRequest, []byte(`{`+pr+rest+`}`)); err != nil {
			t.Fatal(err)
		}
	}

	run(`,"approvals_read":true,"approvals":[{"ApproverPlatformUserID":11,"PlatformID":2},{"ApproverPlatformUserID":22,"PlatformID":2}]`)
	if got := count(); got != 2 {
		t.Fatalf("%d approvals stored, want both approvers", got)
	}
	run(``) // the set was not read: the stored approvals stand
	if got := count(); got != 2 {
		t.Fatalf("an envelope whose approvals were not read changed them: %d stored", got)
	}
	run(`,"approvals_read":true`) // read, and empty: every approval withdrawn
	if got := count(); got != 0 {
		t.Fatalf("a read, empty set left %d approvals", got)
	}
	if p.FailedChildWrites() != 0 {
		t.Errorf("%d child writes failed", p.FailedChildWrites())
	}
}

// A review with no platform id has no identity: the reviews table's key is
// (pull request, platform review id), so every such row of a pull request
// lands on one. GitLab's approvals were staged that way until 0.29.337, and
// an envelope staged by the older binary can still be waiting when the new
// one starts: the processor must not put the row back after the migrate
// removed it. An event that names no parent is counted with the absent
// parents, not dropped without a trace.
func TestProcessorStoresNoReviewWithoutAnIDAndCountsAnEventWithoutAParent(t *testing.T) {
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
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitLab, GitURL: "https://gitlab.com/avx-proc-noid/p", Owner: "avx-proc-noid", Name: "p"})
	if err != nil {
		t.Fatal(err)
	}
	pool := store.Pool()
	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.pull_request_reviews WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.pull_requests WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
	})
	p := NewProcessor(store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	envelope := `{"pr":{"Number":9,"PlatformSrcID":990099,"Title":"t","State":"open"},"reviews":[` +
		`{"PlatformID":2,"PlatformReviewID":0,"State":"APPROVED"},` +
		`{"PlatformID":2,"PlatformReviewID":0,"State":"APPROVED"},` +
		`{"PlatformID":2,"PlatformReviewID":4242,"State":"APPROVED"}]}`
	if err := p.processOne(ctx, repoID, int16(model.PlatformGitLab), EntityPullRequest, []byte(envelope)); err != nil {
		t.Fatal(err)
	}
	var withoutID, withID int
	if err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE platform_review_id = 0), count(*) FILTER (WHERE platform_review_id = 4242)
		FROM aveloxis_data.pull_request_reviews WHERE repo_id = $1`, repoID).Scan(&withoutID, &withID); err != nil {
		t.Fatal(err)
	}
	if withoutID != 0 || withID != 1 {
		t.Errorf("stored %d reviews with id 0 and %d with id 4242; want 0 and 1", withoutID, withID)
	}
	if p.reviewsWithoutID != 2 {
		t.Errorf("reviewsWithoutID = %d, want 2: what is not stored is counted", p.reviewsWithoutID)
	}

	before := p.absentParents
	if err := p.processOne(ctx, repoID, int16(model.PlatformGitLab), EntityIssueEvent, []byte(`{"PlatformEventID":1,"PlatformIssueID":0,"Action":"closed"}`)); err != nil {
		t.Fatal(err)
	}
	if err := p.processOne(ctx, repoID, int16(model.PlatformGitLab), EntityPREvent, []byte(`{"PlatformEventID":2,"PlatformPRID":0,"Action":"closed"}`)); err != nil {
		t.Fatal(err)
	}
	if got := p.absentParents - before; got != 2 {
		t.Errorf("%d of 2 events without a parent number were counted as absent parents", got)
	}
}

// Every path that stages a pull request reads its approvals and builds the
// envelope through the one function: the REST loops of the collection, the
// open-item refresh and the gap fill, and the three batch paths. A path
// that loses its call stores no approvals and nothing else fails. (A count
// over the package, comments removed: the helper's own behaviour is
// TestReadPRApprovalsMarksTheSetOnlyWhenItWasRead's.)
func TestEveryPullRequestPathReadsApprovals(t *testing.T) {
	// The count across the package: three REST reads and the definition,
	// three batch uses and the definition.
	all := srctest.StripGoComments(srctest.PackageSource(t, "internal/collector", 20))
	if n := strings.Count(all, "readPRApprovals("); n != 4 {
		t.Errorf("readPRApprovals appears %d times, the reviewed count is 4 (its definition and three REST loops)", n)
	}
	if n := strings.Count(all, "stagedPRFromBatch("); n != 4 {
		t.Errorf("stagedPRFromBatch appears %d times, the reviewed count is 4 (its definition and three batch paths)", n)
	}
}

// The failure count has one owner: it counts each failure, by kind, and
// keeps the FIRST error as the example the warning shows.
func TestChildListingFailuresKeepTheFirstError(t *testing.T) {
	var f childListingFailures
	first, second := fmt.Errorf("first: %w", platform.ErrTransient), fmt.Errorf("second: %w", platform.ErrTransient)
	f.add("pr labels", first)
	f.add("pr approvals", second)
	f.add("pr approvals", second)
	if f.count != 3 || f.kinds["pr labels"] != 1 || f.kinds["pr approvals"] != 2 {
		t.Errorf("count %d, kinds %v; want 3, one label and two approval failures", f.count, f.kinds)
	}
	if f.first != first {
		t.Errorf("the example error is %v, want the first one", f.first)
	}
}
