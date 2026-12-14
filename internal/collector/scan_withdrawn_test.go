// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

type fakeOmittedStore struct {
	mu        sync.Mutex
	states    map[string]model.AdvisoryState
	readErr   error
	writeErr  error
	upserted  []string
	notFound  []string
	notFndErr error
}

func (f *fakeOmittedStore) GetAdvisoryStates(context.Context, []string) (map[string]model.AdvisoryState, error) {
	return f.states, f.readErr
}

func (f *fakeOmittedStore) UpsertAdvisories(_ context.Context, recs []model.AdvisoryRecord, _ []string) (db.AdvisoryWriteCounts, error) {
	if f.writeErr != nil {
		return db.AdvisoryWriteCounts{}, f.writeErr
	}
	for _, r := range recs {
		f.upserted = append(f.upserted, r.VulnID)
	}
	return db.AdvisoryWriteCounts{Filled: len(recs)}, nil
}

func (f *fakeOmittedStore) RecordAdvisoryNotFound(_ context.Context, id string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.notFound = append(f.notFound, id)
	return false, f.notFndErr
}

func keysOf(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// The check an omission passes before it closes a finding (summary/70,
// 5.4): the store settles it when it already says withdrawn, or holds a
// record fetched at or after the answer was asked; otherwise the record is
// read. A read that fails holds the finding (SR-5); a not-found lets it
// close and is remembered.
func TestOmittedAdvisoryCheck(t *testing.T) {
	asked := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	before, after := asked.Add(-time.Hour), asked.Add(time.Hour)
	withdrawnAt := asked.Add(-24 * time.Hour)
	store := &fakeOmittedStore{states: map[string]model.AdvisoryState{
		"STORED-WITHDRAWN":   {FillState: "full", WithdrawnAt: &withdrawnAt, FetchedAt: &before},
		"FETCHED-AFTER":      {FillState: "full", FetchedAt: &after},
		"FETCHED-AT":         {FillState: "full", FetchedAt: &asked},
		"FETCHED-BEFORE":     {FillState: "full", FetchedAt: &before},
		"NOW-WITHDRAWN":      {FillState: "full", FetchedAt: &before},
		"SEEDED-NEVER-READ":  {FillState: "seeded"},
		"READ-FAILS":         {FillState: "full", FetchedAt: &before},
		"NOT-FOUND-UPSTREAM": {FillState: "full", FetchedAt: &before},
	}}
	var mu sync.Mutex
	var fetched []string
	fetch := func(_ context.Context, id string) (model.AdvisoryRecord, error) {
		mu.Lock()
		fetched = append(fetched, id)
		mu.Unlock()
		switch id {
		case "NOW-WITHDRAWN":
			return model.AdvisoryRecord{VulnID: id, Full: true, WithdrawnAt: &withdrawnAt}, nil
		case "READ-FAILS":
			return model.AdvisoryRecord{}, &net.OpError{Op: "dial", Err: errors.New("refused")}
		case "NOT-FOUND-UPSTREAM":
			return model.AdvisoryRecord{}, ErrAdvisoryNotFound
		}
		return model.AdvisoryRecord{VulnID: id, Full: true}, nil
	}
	askedAt := map[string]time.Time{}
	for id := range store.states {
		askedAt[id] = asked
	}
	askedAt["NOT-HELD"] = asked // the store has no row: read like any other
	check := omittedAdvisoryCheck(store, slog.New(slog.NewTextHandler(io.Discard, nil)), 7, fetch)
	withdrawn, unread := check(context.Background(), askedAt)

	if got, want := keysOf(withdrawn), []string{"NOW-WITHDRAWN", "STORED-WITHDRAWN"}; !reflect.DeepEqual(got, want) {
		t.Errorf("withdrawn = %v, want %v", got, want)
	}
	if got, want := keysOf(unread), []string{"READ-FAILS"}; !reflect.DeepEqual(got, want) {
		t.Errorf("unread = %v, want %v", got, want)
	}
	sort.Strings(fetched)
	if want := []string{"FETCHED-BEFORE", "NOT-FOUND-UPSTREAM", "NOT-HELD", "NOW-WITHDRAWN", "READ-FAILS", "SEEDED-NEVER-READ"}; !reflect.DeepEqual(fetched, want) {
		t.Errorf("fetched %v, want %v: a stored withdrawal and a record fetched at or after the answer need no request", fetched, want)
	}
	sort.Strings(store.upserted)
	if want := []string{"FETCHED-BEFORE", "NOT-HELD", "NOW-WITHDRAWN", "SEEDED-NEVER-READ"}; !reflect.DeepEqual(store.upserted, want) {
		t.Errorf("stored %v, want %v", store.upserted, want)
	}
	if want := []string{"NOT-FOUND-UPSTREAM"}; !reflect.DeepEqual(store.notFound, want) {
		t.Errorf("not-found recorded for %v, want %v", store.notFound, want)
	}
}

// When the store cannot be read, or the records read cannot be stored,
// nothing is known: every advisory asked about is unread, so nothing closes
// on an omission this cycle.
func TestOmittedAdvisoryCheckHoldsEverythingWhenTheStoreFails(t *testing.T) {
	asked := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	fetch := func(_ context.Context, id string) (model.AdvisoryRecord, error) {
		return model.AdvisoryRecord{VulnID: id, Full: true}, nil
	}
	boom := &net.OpError{Op: "read", Err: errors.New("reset")}
	for name, store := range map[string]*fakeOmittedStore{
		"the state read fails": {readErr: boom},
		"the write fails":      {states: map[string]model.AdvisoryState{}, writeErr: boom},
	} {
		withdrawn, unread := omittedAdvisoryCheck(store, logger, 7, fetch)(context.Background(),
			map[string]time.Time{"A": asked, "B": asked})
		if len(withdrawn) != 0 || !reflect.DeepEqual(keysOf(unread), []string{"A", "B"}) {
			t.Errorf("%s: withdrawn %v, unread %v; want both advisories unread", name, keysOf(withdrawn), keysOf(unread))
		}
	}
	// A shutdown mid-check: whatever was not read is unread.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	store := &fakeOmittedStore{states: map[string]model.AdvisoryState{}}
	_, unread := omittedAdvisoryCheck(store, logger, 7, func(ctx context.Context, id string) (model.AdvisoryRecord, error) {
		return model.AdvisoryRecord{}, ctx.Err()
	})(ctx, map[string]time.Time{"A": asked})
	if !unread["A"] {
		t.Error("an advisory whose read was cancelled is not unread")
	}
}

// An advisory an answer of the scan named is not withdrawn and is never
// asked about; with nothing left to ask the check is not run at all.
func TestNamedAdvisoriesAreNotAskedAbout(t *testing.T) {
	asked := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	var got map[string]time.Time
	calls := 0
	inner := func(_ context.Context, askedAt map[string]time.Time) (map[string]bool, map[string]bool) {
		calls++
		got = askedAt
		return map[string]bool{"OMITTED": true}, map[string]bool{}
	}
	purlIDs := map[string][]string{"pkg:githubactions/o/pinned@abc": {"NAMED"}}
	withdrawn, unread := exceptNamed(purlIDs, inner)(context.Background(), map[string]time.Time{"NAMED": asked, "OMITTED": asked})
	if calls != 1 || len(got) != 1 || got["OMITTED"].IsZero() {
		t.Errorf("asked about %v in %d calls, want OMITTED alone, once", got, calls)
	}
	if !withdrawn["OMITTED"] || withdrawn["NAMED"] || unread["NAMED"] {
		t.Errorf("withdrawn %v unread %v", withdrawn, unread)
	}
	calls = 0
	exceptNamed(purlIDs, inner)(context.Background(), map[string]time.Time{"NAMED": asked})
	if calls != 0 {
		t.Error("the check ran with nothing to ask")
	}
}

// A fetch that PANICS for one advisory leaves it unread, so linking holds
// its finding, and the other advisories are still read (review round 1,
// A6): the panic was recovered at the worker, the identifier was in
// neither result, and its finding closed with no answer behind it (SR-5).
// A panic also ended its worker; with as many panics as workers, the
// identifiers still to hand out had nobody to take them.
func TestOmittedAdvisoryCheckHoldsAnAdvisoryWhoseReadPanics(t *testing.T) {
	asked := time.Date(2026, 11, 28, 10, 0, 0, 0, time.UTC)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	askedAt := map[string]time.Time{}
	var want []string
	// More panics than workers, and more identifiers after them.
	for i := 0; i < 2*osvDetailWorkers; i++ {
		id := fmt.Sprintf("BAD-%02d", i)
		askedAt[id] = asked
		want = append(want, id)
	}
	for i := 0; i < 2*osvDetailWorkers; i++ {
		askedAt[fmt.Sprintf("OK-%02d", i)] = asked
	}
	store := &fakeOmittedStore{states: map[string]model.AdvisoryState{}}
	done := make(chan struct{})
	var withdrawn, unread map[string]bool
	go func() {
		defer close(done)
		withdrawn, unread = omittedAdvisoryCheck(store, logger, 7, func(_ context.Context, id string) (model.AdvisoryRecord, error) {
			if strings.HasPrefix(id, "BAD-") {
				panic("a record this build cannot decode: " + id)
			}
			return model.AdvisoryRecord{VulnID: id, Full: true}, nil
		})(context.Background(), askedAt)
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("the check did not return: every worker ended on a panic and the rest of the identifiers were never taken")
	}
	sort.Strings(want)
	if got := keysOf(unread); !reflect.DeepEqual(got, want) {
		t.Errorf("unread %v, want every advisory whose read panicked %v: a finding must not close on no answer", got, want)
	}
	if len(withdrawn) != 0 {
		t.Errorf("withdrawn %v, want none", keysOf(withdrawn))
	}
	if len(store.upserted) != 2*osvDetailWorkers {
		t.Errorf("%d of the %d readable advisories were stored", len(store.upserted), 2*osvDetailWorkers)
	}
}

// concurrentNotFoundStore counts how many RecordAdvisoryNotFound calls are
// in flight at once, and the most it saw. It does not serialise them
// itself: each call holds the store for a moment, so calls that overlap are
// seen to.
type concurrentNotFoundStore struct {
	fakeOmittedStore
	inFlight, most atomic.Int32
}

func (f *concurrentNotFoundStore) RecordAdvisoryNotFound(_ context.Context, _ string) (bool, error) {
	n := f.inFlight.Add(1)
	defer f.inFlight.Add(-1)
	for {
		m := f.most.Load()
		if n <= m || f.most.CompareAndSwap(m, n) {
			break
		}
	}
	time.Sleep(2 * time.Millisecond)
	return false, nil
}

// B5R-4 (carried from review round 1 of 0.29.301): the withdrawal check runs
// under a repository's link lock, and the count of connections a link holds
// (db.HoldRepositoryLinkLock: the lock's session and one more) relies on the
// check's store writes running one at a time. Its reads run on
// osvDetailWorkers workers; its not-found records are written under the
// check's mutex, so never two at once.
func TestTheWithdrawalChecksNotFoundRecordsRunOneAtATime(t *testing.T) {
	store := &concurrentNotFoundStore{fakeOmittedStore: fakeOmittedStore{states: map[string]model.AdvisoryState{}}}
	asked := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	askedAt := map[string]time.Time{}
	for i := 0; i < 8*osvDetailWorkers; i++ {
		askedAt[fmt.Sprintf("GONE-%02d", i)] = asked
	}
	fetch := func(context.Context, string) (model.AdvisoryRecord, error) {
		return model.AdvisoryRecord{}, ErrAdvisoryNotFound
	}
	check := omittedAdvisoryCheck(store, slog.New(slog.NewTextHandler(io.Discard, nil)), 7, fetch)
	if _, unread := check(context.Background(), askedAt); len(unread) != 0 {
		t.Fatalf("unread %v: every advisory was answered not-found", keysOf(unread))
	}
	if osvDetailWorkers < 2 {
		t.Fatalf("osvDetailWorkers is %d: this test needs reads that can overlap", osvDetailWorkers)
	}
	if most := store.most.Load(); most != 1 {
		t.Errorf("%d not-found records were written at once; want one at a time (the link holds one connection for its statements)", most)
	}
}
