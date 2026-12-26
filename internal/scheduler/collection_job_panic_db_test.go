// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// A collection job that panics gives its worker slot back after its line
// is written. The shutdown arm waits for the slots and then releases the
// locks, closes the pool and returns; a slot freed before the line was
// written let the process exit without it.
//
// Gated on AVELOXIS_TEST_DB (scratch DB only).

package scheduler

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// panickingForge is a GitHub client that panics when the collection asks
// it which platform it is, the first thing the API phase does.
type panickingForge struct{ platform.Client }

func (panickingForge) OnPermanentRedirect(func(from, to string)) {}

func (panickingForge) Platform() model.Platform { panic("the forge client panicked") }

func TestACollectionJobFreesItsSlotAfterItsPanicIsLogged(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := db.NewPostgresStore(ctx, dsn, quiet)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := db.RunMigrations(ctx, store, quiet); err != nil {
		t.Fatalf("RunMigrations: %v", err)
	}
	raw, err := db.OpenPool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)

	// Prelim's probe of the repository answers 200, so the job goes on to
	// the API phase.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	const slug = "_avjobpanic"
	deleteTestRepos(t, raw, slug)
	// The panic leaves the row claimed: it is removed with its repository
	// however the test ends.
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

	logs := &historyLog{}
	drained := make(chan struct{})
	held := holdPanicLine(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}), drained)
	s := New(store, panickingForge{}, nil, slog.New(held), Config{
		Workers: 1,
		Collection: &config.CollectionConfig{
			DaysUntilRecollect: 1,
			RepoCloneDir:       t.TempDir(),
		},
	})
	s.dbHealthy.Store(true) // as Run does before its first claim

	// Any other row that is due in this package's queue is put off, as the
	// other job tests do, so the one claim below is the seeded repository.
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

	// The claim and the launch are the scheduler's own; the job panics in
	// its API phase.
	sem := make(chan struct{}, s.cfg.Workers)
	s.fillWorkerSlots(ctx, sem)
	queueRow := func() (status, lockedBy string, lastCollected *time.Time) {
		t.Helper()
		if err := raw.QueryRow(ctx, `SELECT status, COALESCE(locked_by, ''), last_collected FROM aveloxis_ops.collection_queue WHERE repo_id = $1`,
			repoID).Scan(&status, &lockedBy, &lastCollected); err != nil {
			t.Fatal(err)
		}
		return status, lockedBy, lastCollected
	}
	if status, lockedBy, _ := queueRow(); status != "collecting" || lockedBy != s.workerID {
		t.Fatalf("after the fill the queue row is status=%q locked_by=%q: the seeded repository was not claimed by %q", status, lockedBy, s.workerID)
	}
	// The shutdown arm's drain: it takes every slot, which a running job
	// holds until it ends.
	select {
	case sem <- struct{}{}:
	case <-time.After(30 * time.Second):
		t.Fatal("the job did not free its slot in 30s")
	}
	close(drained)

	if held.wentOnFirst.Load() {
		t.Errorf("the drain took the job's slot while the recover line of the job was still being written: the slot was freed before the panic was logged")
	}
	if n := held.seen.Load(); n != 1 {
		t.Errorf("%d recover lines had reached the log when the slot was free, want the one of the job that panicked", n)
	}
	recs := logs.records(t)
	panics := recoverLines(recs)
	if len(panics) != 1 {
		t.Fatalf("%d recover lines in the log when the slot was free, want one: %v", len(panics), recs)
	}
	if p, _ := panics[0]["panic"].(string); panics[0]["name"] != "collection-job" || !strings.Contains(p, "the forge client panicked") {
		t.Errorf("the recover line is not the job's, or lost the panic value: %v", panics[0])
	}

	// What a panic does otherwise is as before: nothing is completed. The
	// row stays claimed by this worker until its lock is released at
	// shutdown or recovered as stale, and last_collected does not move.
	if status, lockedBy, lastCollected := queueRow(); status != "collecting" || lockedBy != s.workerID || lastCollected != nil {
		t.Errorf("after the panic the queue row is status=%q locked_by=%q last_collected=%v, want it still claimed by %q and never collected", status, lockedBy, lastCollected, s.workerID)
	}
}
