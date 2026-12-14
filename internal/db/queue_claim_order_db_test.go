// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"testing"
)

// The queue's claim order (0.29.262; summary/70, 5.11, review round 12:
// "the queue's default order (priority over due_at) is unpinned"): the
// lowest priority number first, whatever its due time; among equals the
// one due longest; a job not yet due is never claimed, whatever its
// priority.
func TestDequeueNextClaimsByPriorityThenDueTime(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repo := func(name string, priority int, due string) int64 {
		t.Helper()
		id := relinkRepo(t, store, "qco-"+name, true)
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.collection_queue
			SET status = 'queued', priority = $2, due_at = NOW() + $3::interval, locked_by = NULL, locked_at = NULL WHERE repo_id = $1`, id, priority, due)
		return id
	}
	// Written in an order that is none of the orders below.
	lowPriorityLongDue := repo("low-long", 100, "-3 hours")
	highPriorityJustDue := repo("high-just", 50, "-1 minute")
	notYetDue := repo("future", 1, "1 hour")
	highPriorityLongDue := repo("high-long", 50, "-2 hours")
	mine := []int64{lowPriorityLongDue, highPriorityJustDue, notYetDue, highPriorityLongDue}

	// Everything else the shared test database has queued is kept out of
	// the claim, so the order asserted is the order of these four.
	var others []int64
	rows, err := store.pool.Query(ctx, `SELECT repo_id FROM aveloxis_ops.collection_queue WHERE NOT (repo_id = ANY($1))`, mine)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		others = append(others, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	want := []struct {
		id  int64
		why string
	}{
		{highPriorityLongDue, "priority 50 beats priority 100, though the 100 has been due longer; of the two 50s, the one due longest"},
		{highPriorityJustDue, "the other priority 50, due a minute ago, still before the priority 100 due three hours ago"},
		{lowPriorityLongDue, "the priority 100"},
	}
	for i, w := range want {
		job, err := store.DequeueNext(ctx, "qco-test", others)
		if err != nil {
			t.Fatal(err)
		}
		if job == nil || job.RepoID != w.id {
			t.Fatalf("claim %d: got %+v, want repository %d (%s)", i+1, job, w.id, w.why)
		}
	}
	// Priority 1 and not yet due: nothing is left to claim.
	if job, err := store.DequeueNext(ctx, "qco-test", others); err != nil || job != nil {
		t.Errorf("a job not yet due was claimed: %+v (%v)", job, err)
	}
}
