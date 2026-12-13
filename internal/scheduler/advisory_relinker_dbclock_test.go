// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/db"
)

// The pass's start is the DATABASE's clock, read once, after the take
// (Copilot's review of PR #264). A cached OSV answer counts for the pass by
// its asked time, which a scan reads from the database; a start from this
// process's clock compared two clocks.
func TestTheRelinkPassStartIsTheDatabaseClockReadAfterTheTake(t *testing.T) {
	dbClock := time.Date(2001, 2, 3, 4, 5, 6, 0, time.UTC) // far from this process's clock
	store := &fakeRelinkStore{fillsComplete: true,
		owed:    []db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "GHSA-a"}},
		holders: map[string][]db.RelinkHolder{"GHSA-a": {{RepoID: 10, Keys: []string{"npm|a"}}, {RepoID: 11, Keys: []string{"npm|a"}}}},
		pending: map[int64][]string{7: {"npm|old"}},
		dbNow:   func() time.Time { return dbClock }}
	starts := map[int64]time.Time{}
	relink := func(ctx context.Context, repoID int64, _ map[string]bool) (bool, error) {
		starts[repoID] = collector.RelinkPassStart(ctx)
		return true, nil
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if _, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 100, 10); err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{10, 11} {
		if !starts[id].Equal(dbClock) {
			t.Errorf("repository %d was re-linked under a pass begun at %v, want the database's clock %v", id, starts[id], dbClock)
		}
	}
	if !starts[7].IsZero() {
		t.Errorf("the due retry ran under a pass begun at %v; want none", starts[7])
	}
	if len(store.nowCalls) != 1 || store.nowCalls[0] != 1 {
		t.Errorf("the database clock was read with %v takes before each read; want one read, after the take", store.nowCalls)
	}
}

// A failed clock read fails the pass before any batch repository is
// re-linked, and the owed rows stay: the next pass takes them again.
func TestAFailedDatabaseClockReadFailsTheRelinkPass(t *testing.T) {
	store := &fakeRelinkStore{fillsComplete: true,
		owed:     []db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "GHSA-a"}},
		holders:  map[string][]db.RelinkHolder{"GHSA-a": {{RepoID: 10, Keys: []string{"npm|a"}}}},
		dbNowErr: errors.New("connection reset")}
	relink := func(context.Context, int64, map[string]bool) (bool, error) {
		t.Error("a batch repository was re-linked with no pass start")
		return false, nil
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	_, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 100, 10)
	if err == nil || !errors.Is(err, store.dbNowErr) {
		t.Errorf("the pass returned %v; want the clock's error", err)
	}
	if len(store.deleted) != 0 {
		t.Errorf("owed rows %v were deleted by a pass that re-linked nothing", store.deleted)
	}
}
