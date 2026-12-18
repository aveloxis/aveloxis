// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// A pull request batch error in an INCREMENTAL job (0.29.339). The job
// fails, so last_collected holds, and the next cycle lists the same window
// and fetches the same pull requests with their children again. Walking
// the whole history instead (force_full_collect, armed for this since
// v0.18.24) fetched nothing the held window does not, at the cost of every
// issue and pull request the repository ever had.
//
// Gated on AVELOXIS_TEST_DB (scratch DB only).

package scheduler

import (
	"bytes"
	"context"
	"fmt"
	"iter"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// batchFailingGitHub lists pull requests by the since it is handed, as the
// forge does (updated at or after it), and fails every child batch.
type batchFailingGitHub struct {
	platform.Client
	prs []model.PullRequest

	mu      sync.Mutex
	sinces  []time.Time
	batches [][]int
}

func (*batchFailingGitHub) Platform() model.Platform                  { return model.PlatformGitHub }
func (*batchFailingGitHub) OnPermanentRedirect(func(from, to string)) {}

func (f *batchFailingGitHub) ListIssuesAndPRs(_ context.Context, _, _ string, since time.Time) (*platform.IssueAndPRBatch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sinces = append(f.sinces, since)
	out := &platform.IssueAndPRBatch{Issues: []model.Issue{}, PullRequests: []model.PullRequest{}}
	for _, pr := range f.prs {
		if !pr.UpdatedAt.Before(since) {
			out.PullRequests = append(out.PullRequests, pr)
		}
	}
	return out, nil
}

func (f *batchFailingGitHub) FetchPRBatch(_ context.Context, _, _ string, numbers []int) ([]platform.StagedPR, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches = append(f.batches, slices.Clone(numbers))
	return nil, fmt.Errorf("%w: %w", platform.ErrPRBatch, platform.ErrTransient)
}

func (*batchFailingGitHub) FetchRepoInfo(context.Context, string, string) (*model.RepoInfo, error) {
	return &model.RepoInfo{}, nil
}

func (*batchFailingGitHub) ListRepoEvents(context.Context, string, string, time.Time) iter.Seq2[platform.RepoEvent, error] {
	return none[platform.RepoEvent]()
}
func (*batchFailingGitHub) ListIssueComments(context.Context, string, string, time.Time) iter.Seq2[platform.MessageWithRef, error] {
	return none[platform.MessageWithRef]()
}
func (*batchFailingGitHub) ListPRComments(context.Context, string, string, time.Time) iter.Seq2[platform.MessageWithRef, error] {
	return none[platform.MessageWithRef]()
}
func (*batchFailingGitHub) ListReviewComments(context.Context, string, string, time.Time) iter.Seq2[platform.ReviewCommentWithRef, error] {
	return none[platform.ReviewCommentWithRef]()
}
func (*batchFailingGitHub) ListReleases(context.Context, string, string) iter.Seq2[model.Release, error] {
	return none[model.Release]()
}
func (*batchFailingGitHub) ListContributors(context.Context, string, string) iter.Seq2[model.Contributor, error] {
	return none[model.Contributor]()
}
func (*batchFailingGitHub) FetchCloneStats(context.Context, string, string) ([]model.RepoClone, int, error) {
	return nil, 0, nil
}
func (*batchFailingGitHub) FetchTraffic(context.Context, string, string) (*model.RepoTraffic, error) {
	return nil, nil
}

func none[T any]() iter.Seq2[T, error] { return func(func(T, error) bool) {} }

func TestAPRBatchErrorInAnIncrementalJobListsTheSameWindowAgain(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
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

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	const slug = "_avbatchwindow"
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
	// The repository was collected before: its window starts a day ago.
	held := time.Now().Add(-24 * time.Hour).UTC().Truncate(time.Second)
	if _, err := raw.Exec(ctx, `UPDATE aveloxis_ops.collection_queue SET last_collected = $2 WHERE repo_id = $1`, repoID, held); err != nil {
		t.Fatal(err)
	}

	gh := &batchFailingGitHub{prs: []model.PullRequest{
		{Number: 3, UpdatedAt: held.Add(-48 * time.Hour)}, // before the window
		{Number: 5, UpdatedAt: held},                      // exactly at the boundary: listed
		{Number: 7, UpdatedAt: held.Add(time.Hour)},
		{Number: 9, UpdatedAt: held.Add(2 * time.Hour)},
	}}
	s := New(store, gh, nil, logger, Config{
		Workers: 1,
		Collection: &config.CollectionConfig{
			DaysUntilRecollect: 1,
			RepoCloneDir:       t.TempDir(),
			PRChildMode:        "graphql",
			ListingMode:        "graphql",
			IssueChildMode:     "graphql",
		},
	})

	claim := func() *db.QueueJob {
		t.Helper()
		if _, err := raw.Exec(ctx, `UPDATE aveloxis_ops.collection_queue SET due_at = NOW() - INTERVAL '1 hour', priority = 0 WHERE repo_id = $1`, repoID); err != nil {
			t.Fatal(err)
		}
		job, err := store.DequeueNext(ctx, s.workerID, nil)
		if err != nil {
			t.Fatalf("DequeueNext: %v", err)
		}
		for job != nil && job.RepoID != repoID {
			store.CompleteJob(ctx, job.RepoID, false, time.Time{}, time.Hour, 0, 0, 0, 0, 0, 0, 0, 0, "released by the batch window test", 1)
			if job, err = store.DequeueNext(ctx, s.workerID, nil); err != nil {
				t.Fatalf("DequeueNext: %v", err)
			}
		}
		if job == nil {
			t.Fatal("could not claim the seeded repo")
		}
		return job
	}

	// Cycle 1: incremental, and the child batch fails.
	s.runJob(ctx, claim())

	var lastCollected *time.Time
	var lastError *string
	var forceFull bool
	if err := raw.QueryRow(ctx, `SELECT last_collected, last_error, force_full_collect FROM aveloxis_ops.collection_queue WHERE repo_id = $1`,
		repoID).Scan(&lastCollected, &lastError, &forceFull); err != nil {
		t.Fatal(err)
	}
	if lastError == nil {
		t.Fatalf("the failed batch left no last_error; the job did not fail\n%s", logs.String())
	}
	if lastCollected == nil || !lastCollected.Equal(held) {
		t.Fatalf("last_collected = %v after a failed job, want it held at %v", lastCollected, held)
	}
	if forceFull {
		t.Errorf("force_full_collect is set after a batch error in an incremental job; the held window already covers the failed pull requests")
	}

	// Cycle 2: the same window, the same pull requests, their children asked for again.
	s.runJob(ctx, claim())

	gh.mu.Lock()
	defer gh.mu.Unlock()
	if len(gh.sinces) != 2 {
		t.Fatalf("the listing ran %d times, want 2\n%s", len(gh.sinces), logs.String())
	}
	if !gh.sinces[0].Equal(held) || !gh.sinces[1].Equal(held) {
		t.Errorf("the two cycles listed since %v and %v; want both at the held last_collected %v", gh.sinces[0], gh.sinces[1], held)
	}
	if len(gh.batches) != 2 {
		t.Fatalf("the child batch ran %d times, want 2: %v", len(gh.batches), gh.batches)
	}
	for i, got := range gh.batches {
		slices.Sort(got)
		if !slices.Equal(got, []int{5, 7, 9}) {
			t.Errorf("cycle %d fetched children for %v; want the window's pull requests [5 7 9]", i+1, got)
		}
	}
}
