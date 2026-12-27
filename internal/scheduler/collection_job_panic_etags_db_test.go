// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// A collection job that panics forgets its repository's listing ETags, as a
// job that fails does.
//
// An incremental job lists what changed since last_collected and stages it.
// A job that panics after that has stored none of it, and last_collected
// has not moved, so the next run lists the same window. The forge client
// kept the ETag of that listing: the same process sent it back, the forge
// answered 304, the run saw nothing new and succeeded, and last_collected
// moved past rows that were never stored.
//
// Gated on AVELOXIS_TEST_DB (scratch DB only).

package scheduler

import (
	"context"
	"fmt"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/platform/github"
)

// restIssueForge is a GitHub client whose issue listing is the real
// client's REST listing, with its ETag cache, read from a test server. Its
// event listing, which a job reads after the issues are staged, panics the
// first time. Every other listing is empty.
type restIssueForge struct {
	platform.Client
	real *github.Client

	eventListings atomic.Int32
	forgets       atomic.Int32
}

const eventListingPanic = "the event listing panicked"

func (*restIssueForge) Platform() model.Platform                  { return model.PlatformGitHub }
func (*restIssueForge) OnPermanentRedirect(func(from, to string)) {}

func (f *restIssueForge) ListIssues(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[model.Issue, error] {
	return f.real.ListIssues(ctx, owner, repo, since)
}

// ForgetRepoETags is the hook a failed job calls, on the real client.
func (f *restIssueForge) ForgetRepoETags(owner, repo string) int {
	f.forgets.Add(1)
	return f.real.ForgetRepoETags(owner, repo)
}

func (f *restIssueForge) ListRepoEvents(context.Context, string, string, time.Time) iter.Seq2[platform.RepoEvent, error] {
	if f.eventListings.Add(1) == 1 {
		panic(eventListingPanic)
	}
	return none[platform.RepoEvent]()
}

func (*restIssueForge) FetchRepoInfo(context.Context, string, string) (*model.RepoInfo, error) {
	return &model.RepoInfo{}, nil
}
func (*restIssueForge) ListIssueLabels(context.Context, string, string, int) iter.Seq2[model.IssueLabel, error] {
	return none[model.IssueLabel]()
}
func (*restIssueForge) ListIssueAssignees(context.Context, string, string, int) iter.Seq2[model.IssueAssignee, error] {
	return none[model.IssueAssignee]()
}
func (*restIssueForge) ListPullRequests(context.Context, string, string, time.Time) iter.Seq2[model.PullRequest, error] {
	return none[model.PullRequest]()
}
func (*restIssueForge) ListIssueComments(context.Context, string, string, time.Time) iter.Seq2[platform.MessageWithRef, error] {
	return none[platform.MessageWithRef]()
}
func (*restIssueForge) ListPRComments(context.Context, string, string, time.Time) iter.Seq2[platform.MessageWithRef, error] {
	return none[platform.MessageWithRef]()
}
func (*restIssueForge) ListReviewComments(context.Context, string, string, time.Time) iter.Seq2[platform.ReviewCommentWithRef, error] {
	return none[platform.ReviewCommentWithRef]()
}
func (*restIssueForge) ListReleases(context.Context, string, string) iter.Seq2[model.Release, error] {
	return none[model.Release]()
}
func (*restIssueForge) ListContributors(context.Context, string, string) iter.Seq2[model.Contributor, error] {
	return none[model.Contributor]()
}
func (*restIssueForge) FetchCloneStats(context.Context, string, string) ([]model.RepoClone, int, error) {
	return nil, 0, nil
}
func (*restIssueForge) FetchTraffic(context.Context, string, string) (*model.RepoTraffic, error) {
	return nil, nil
}

func TestACollectionJobThatPanicsForgetsItsListingETags(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logs := &historyLog{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	raw, err := db.OpenPool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)

	const slug = "_avjobpanicetag"
	// The repository was collected before: its window starts a day ago,
	// and one issue changed inside it.
	held := time.Now().Add(-24 * time.Hour).UTC().Truncate(time.Second)
	changed := held.Add(time.Hour)
	issue := fmt.Sprintf(`[{"id": 880001, "number": 41, "node_id": "I_41", "title": "changed inside the window", "body": "", "state": "closed",
		"url": "", "html_url": "", "created_at": %q, "updated_at": %q, "closed_at": %q, "comments": 0}]`,
		changed.Format(time.RFC3339), changed.Format(time.RFC3339), changed.Format(time.RFC3339))

	// The forge: prelim's probe answers 200; the issue listing answers
	// with an ETag, and 304 to a request that sends it back.
	var mu sync.Mutex
	var listings, conditional int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.URL.Path != "/repos/"+slug+"/Repo/issues" {
			http.NotFound(w, r)
			return
		}
		mu.Lock()
		listings++
		sent := r.Header.Get("If-None-Match") != ""
		if sent {
			conditional++
		}
		mu.Unlock()
		if sent {
			w.WriteHeader(http.StatusNotModified)
			return
		}
		w.Header().Set("ETag", `"window-v1"`)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(issue))
	}))
	defer server.Close()
	requests := func() (all, withETag int) {
		mu.Lock()
		defer mu.Unlock()
		return listings, conditional
	}

	deleteTestRepos(t, raw, slug)
	t.Cleanup(func() { deleteTestRepos(t, raw, slug) })
	var repoID int64
	if err := raw.QueryRow(ctx, `
		INSERT INTO aveloxis_data.repos (repo_group_id, platform_id, repo_git, repo_name, repo_owner)
		VALUES ((SELECT repo_group_id FROM aveloxis_data.repo_groups ORDER BY repo_group_id LIMIT 1), 1, $1, 'Repo', $2)
		RETURNING repo_id`, server.URL+"/"+slug+"/Repo", slug).Scan(&repoID); err != nil {
		t.Fatal(err)
	}
	if err := store.EnqueueRepo(ctx, repoID, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(ctx, `UPDATE aveloxis_ops.collection_queue SET last_collected = $2 WHERE repo_id = $1`, repoID, held); err != nil {
		t.Fatal(err)
	}

	forge := &restIssueForge{real: github.New(server.URL, platform.NewKeyPool([]string{"t"}, logger), logger)}
	s := New(store, forge, nil, logger, Config{
		Workers: 1,
		Collection: &config.CollectionConfig{
			DaysUntilRecollect: 1,
			RepoCloneDir:       t.TempDir(),
			PRChildMode:        "rest",
			ListingMode:        "rest",
			IssueChildMode:     "rest",
		},
	})
	s.dbHealthy.Store(true) // as Run does before its first claim

	// run makes the seeded repository the one due row, lets the scheduler
	// claim and launch it, and waits for the job's slot.
	sem := make(chan struct{}, s.cfg.Workers)
	run := func() {
		t.Helper()
		if _, err := raw.Exec(ctx, `UPDATE aveloxis_ops.collection_queue SET due_at = NOW() - INTERVAL '1 hour', priority = 0 WHERE repo_id = $1`, repoID); err != nil {
			t.Fatal(err)
		}
		for {
			other, err := store.DequeueNext(ctx, s.workerID, []int64{repoID})
			if err != nil {
				t.Fatalf("DequeueNext: %v", err)
			}
			if other == nil {
				break
			}
			if err := store.CompleteJob(ctx, other.RepoID, false, time.Time{}, time.Hour, 0, 0, 0, 0, 0, 0, 0, 0, "put off by the job panic test", 1); err != nil {
				t.Fatalf("putting off repository %d: %v", other.RepoID, err)
			}
		}
		s.fillWorkerSlots(ctx, sem)
		select {
		case sem <- struct{}{}: // the job's slot: free when the job has ended
			<-sem
		case <-time.After(2 * time.Minute):
			t.Fatal("the job did not free its slot in two minutes")
		}
	}
	queueRow := func() (status string, lastCollected *time.Time) {
		t.Helper()
		if err := raw.QueryRow(ctx, `SELECT status, last_collected FROM aveloxis_ops.collection_queue WHERE repo_id = $1`,
			repoID).Scan(&status, &lastCollected); err != nil {
			t.Fatal(err)
		}
		return status, lastCollected
	}
	issuesStored := func() (n int) {
		t.Helper()
		if err := raw.QueryRow(ctx, `SELECT COUNT(*) FROM aveloxis_data.issues WHERE repo_id = $1`, repoID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	// Run 1: the issue is listed and staged, then the job panics.
	run()
	recs := logs.records(t)
	panics := recoverLines(recs)
	if len(panics) != 1 {
		t.Fatalf("%d recover lines after the first run, want the one of the job that panicked: %v", len(panics), panics)
	}
	if p, _ := panics[0]["panic"].(string); panics[0]["name"] != "collection-job" || !strings.Contains(p, eventListingPanic) {
		t.Fatalf("the recover line is not the job's, or lost the panic value: %v", panics[0])
	}
	if all, withETag := requests(); all != 1 || withETag != 0 {
		t.Fatalf("the first run asked for the issue listing %d times, %d with an ETag; want once, without", all, withETag)
	}
	status, lastCollected := queueRow()
	if lastCollected == nil || !lastCollected.Equal(held) {
		t.Fatalf("last_collected is %v after the job panicked, want it held at %v", lastCollected, held)
	}
	if n := issuesStored(); n != 0 {
		t.Fatalf("%d issues stored by a job that panicked before it processed its staging; the premise of this test is gone", n)
	}
	// The recover line names the job's repository.
	if panics[0]["repo_id"] != float64(repoID) {
		t.Errorf("the recover line does not carry the job's repository %d: %v", repoID, panics[0])
	}
	// The panic forgot the repository's ETags through the hook a failed
	// job uses, and that hook's own line says how many.
	if n := forge.forgets.Load(); n != 1 {
		t.Errorf("the job that panicked asked the forge client to forget the repository's ETags %d times, want once", n)
	}
	var forgot []map[string]any
	for _, r := range recs {
		if msg, _ := r["msg"].(string); strings.HasPrefix(msg, "failed job — forgot the repo's cached listing ETags") {
			forgot = append(forgot, r)
		}
	}
	if len(forgot) != 1 || forgot[0]["repo_id"] != float64(repoID) || forgot[0]["etags"] != float64(1) {
		t.Errorf("the lines of the forgotten ETags are %v, want one for repository %d with the one ETag of its issue listing", forgot, repoID)
	}

	// The row is still claimed, as after any panic: the stale-lock recovery
	// gives it back, and it is due at once.
	if status != "collecting" {
		t.Fatalf("the queue row is %q after the job panicked, want it still claimed", status)
	}
	if _, err := raw.Exec(ctx, `UPDATE aveloxis_ops.collection_queue SET locked_at = NOW() - INTERVAL '2 hours' WHERE repo_id = $1`, repoID); err != nil {
		t.Fatal(err)
	}
	s.recoverStale(ctx)
	if status, _ := queueRow(); status != "queued" {
		t.Fatalf("the queue row is %q after the stale-lock recovery, want queued", status)
	}

	// Run 2: the same process, the same window. It must read the listing
	// again in full, and store the issue.
	run()
	all, withETag := requests()
	status, lastCollected = queueRow()
	stored := issuesStored()
	if withETag != 0 || stored != 1 {
		t.Errorf("the run after the panic: %d of %d listing requests sent the ETag of the run that panicked, and %d issues are stored (queue row %q, last_collected %v, held window %v); want no conditional request and the one issue of the window stored",
			withETag, all, stored, status, lastCollected, held)
	}
	if all != 2 {
		t.Errorf("the issue listing was asked for %d times over the two runs, want twice", all)
	}
	if status != "queued" || lastCollected == nil || !lastCollected.After(held) {
		t.Errorf("after the second run the queue row is %q with last_collected %v, want a completed job that moved it past %v", status, lastCollected, held)
	}
	// A job that completes forgets nothing: the forge client was asked
	// once, by the job that panicked.
	if n := forge.forgets.Load(); n != 1 {
		t.Errorf("the forge client was asked to forget the repository's ETags %d times over the two runs, want once: a job that completes keeps them", n)
	}
	if more := recoverLines(logs.records(t)); len(more) != 0 {
		t.Errorf("the second run logged recover lines: %v", more)
	}
}
