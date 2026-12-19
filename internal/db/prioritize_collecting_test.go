// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// PrioritizeRepo on a repository whose row a worker holds (status
// 'collecting') set the row back to 'queued' and cleared its lock, so the
// next claim handed the same repository to a second worker while the first
// still wrote (0.29.335). Such a row is left EXACTLY as it is, priority
// included: CompleteJob sets the priority and the due time when that job
// ends, so a raise would be erased. The caller is told (ErrRepoCollecting).
func TestPrioritizeLeavesACollectingRowToItsWorker(t *testing.T) {
	store, ctx := openSR5Store(t)
	newRepo := func(name string) int64 {
		t.Helper()
		id, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitHub, GitURL: "https://github.com/avx-prioritize/" + name, Owner: "avx-prioritize", Name: name})
		if err != nil {
			t.Fatal(err)
		}
		if err := store.EnqueueRepo(ctx, id, 100); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			c := context.Background()
			_, _ = store.pool.Exec(c, `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, id)
			_, _ = store.pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, id)
		})
		return id
	}
	row := func(id int64) (status string, lockedBy *string, priority int, dueNow bool) {
		t.Helper()
		if err := store.pool.QueryRow(ctx, `SELECT status, locked_by, priority, due_at <= NOW() FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, id).
			Scan(&status, &lockedBy, &priority, &dueNow); err != nil {
			t.Fatal(err)
		}
		return
	}

	collecting := newRepo("collecting")
	if _, err := store.pool.Exec(ctx, `UPDATE aveloxis_ops.collection_queue
		SET status = 'collecting', locked_by = 'worker-1', locked_at = NOW(), due_at = NOW() + INTERVAL '3 days' WHERE repo_id = $1`, collecting); err != nil {
		t.Fatal(err)
	}
	var lockedAtBefore, updatedAtBefore time.Time
	if err := store.pool.QueryRow(ctx, `SELECT locked_at, updated_at FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, collecting).Scan(&lockedAtBefore, &updatedAtBefore); err != nil {
		t.Fatal(err)
	}
	if err := store.PrioritizeRepo(ctx, collecting); !errors.Is(err, ErrRepoCollecting) {
		t.Errorf("PrioritizeRepo on a collecting row = %v; want ErrRepoCollecting", err)
	}
	status, lockedBy, priority, dueNow := row(collecting)
	if status != "collecting" || lockedBy == nil || *lockedBy != "worker-1" {
		t.Errorf("the collecting row was taken from its worker: status %q, locked_by %v", status, lockedBy)
	}
	// The lock's time and the row's stamp too: RecoverStaleLocks reads
	// locked_at, so clearing it would leave a dead worker's row held for
	// good (review round 2).
	var lockedAtKept, stampKept bool
	if err := store.pool.QueryRow(ctx, `SELECT locked_at IS NOT DISTINCT FROM $2, updated_at IS NOT DISTINCT FROM $3
		FROM aveloxis_ops.collection_queue WHERE repo_id = $1`, collecting, lockedAtBefore, updatedAtBefore).Scan(&lockedAtKept, &stampKept); err != nil {
		t.Fatal(err)
	}
	if !lockedAtKept || !stampKept {
		t.Errorf("the held row's locked_at kept = %v, updated_at kept = %v; want both as they were", lockedAtKept, stampKept)
	}
	if dueNow || priority != 100 {
		t.Errorf("the held row was changed: due now %v, priority %d; want its due time and its priority (100) as they were", dueNow, priority)
	}

	queued := newRepo("queued")
	if _, err := store.pool.Exec(ctx, `UPDATE aveloxis_ops.collection_queue SET due_at = NOW() + INTERVAL '3 days' WHERE repo_id = $1`, queued); err != nil {
		t.Fatal(err)
	}
	if err := store.PrioritizeRepo(ctx, queued); err != nil {
		t.Fatalf("PrioritizeRepo on a queued row = %v", err)
	}
	if status, _, priority, dueNow := row(queued); status != "queued" || priority != 0 || !dueNow {
		t.Errorf("a queued row after prioritize: status %q, priority %d, due now %v; want queued, 0, true", status, priority, dueNow)
	}
}
