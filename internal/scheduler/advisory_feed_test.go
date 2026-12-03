// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"reflect"
	"sort"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/advisory"
	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

type fakeFeedStore struct {
	marker    map[string]time.Time
	states    map[string]model.AdvisoryState
	stored    []string
	stubs     []string
	named     []string
	failures  []string
	notFound  []string
	cleared   []string
	due       []string
	upsertErr error
	events    []string
}

func (f *fakeFeedStore) GetAdvisoryFeedMarker(_ context.Context, eco string) (time.Time, bool, error) {
	at, ok := f.marker[eco]
	return at, ok, nil
}

func (f *fakeFeedStore) SetAdvisoryFeedMarker(_ context.Context, eco string, at time.Time) error {
	if f.marker == nil {
		f.marker = map[string]time.Time{}
	}
	f.marker[eco] = at
	f.events = append(f.events, "marker")
	return nil
}

func (f *fakeFeedStore) GetAdvisoryStates(_ context.Context, ids []string) (map[string]model.AdvisoryState, error) {
	out := map[string]model.AdvisoryState{}
	for _, id := range ids {
		if st, ok := f.states[id]; ok {
			out[id] = st
		}
	}
	return out, nil
}

func (f *fakeFeedStore) UpsertAdvisories(_ context.Context, recs []model.AdvisoryRecord, named []string) (db.AdvisoryWriteCounts, error) {
	if f.upsertErr != nil {
		return db.AdvisoryWriteCounts{}, f.upsertErr
	}
	for _, r := range recs {
		if r.Full {
			f.stored = append(f.stored, r.VulnID)
		} else {
			f.stubs = append(f.stubs, r.VulnID)
		}
	}
	f.named = append(f.named, named...)
	f.events = append(f.events, "store")
	return db.AdvisoryWriteCounts{}, nil
}

func (f *fakeFeedStore) RecordAdvisoryFetchFailure(_ context.Context, id string) error {
	f.failures = append(f.failures, id)
	return nil
}

func (f *fakeFeedStore) RecordAdvisoryNotFound(_ context.Context, id string) (bool, error) {
	f.notFound = append(f.notFound, id)
	return false, nil
}

func (f *fakeFeedStore) ClearAdvisoryFetchFailures(_ context.Context, ids []string) error {
	f.cleared = append(f.cleared, ids...)
	return nil
}

func (f *fakeFeedStore) AdvisoriesDueForRefetch(_ context.Context, limit int) ([]string, error) {
	out := append([]string{}, f.due...)
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// One read of one ecosystem's list (summary/70, 5.5).
func TestAdvisoryFeedPass(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	top := time.Date(2026, 11, 28, 21, 30, 4, 0, time.UTC)
	at := func(minutesAgo int) time.Time { return top.Add(-time.Duration(minutesAgo) * time.Minute) }
	list := []collector.ModifiedEntry{
		{Time: at(0), ID: "ADV-NEWEST"}, {Time: at(1), ID: "ADV-HELD-CURRENT"}, {Time: at(2), ID: "ADV-HELD-OLDER"},
		{Time: at(3), ID: "ADV-FAILS"}, {Time: at(4), ID: "ADV-RESTING"}, {Time: at(5), ID: "ADV-GONE"},
		{Time: at(6), ID: "ADV-FETCHED-SINCE"}, {Time: at(7), ID: "ADV-OLD-DECODER"}, {Time: at(8), ID: "ADV-OLDEST"},
		{Time: at(600), ID: "ADV-BELOW-THE-CUTOFF"},
	}
	var cutoffs []time.Time
	read := func(_ context.Context, eco string, cutoff time.Time) ([]collector.ModifiedEntry, time.Time, bool, error) {
		if eco == "Bioconductor" {
			return nil, time.Time{}, false, nil
		}
		cutoffs = append(cutoffs, cutoff)
		var out []collector.ModifiedEntry
		for _, e := range list { // the reader's boundary: nothing before the cutoff
			if !e.Time.Before(cutoff) {
				out = append(out, e)
			}
		}
		return out, list[0].Time, true, nil
	}
	var asked []string
	fetch := func(_ context.Context, id string) (model.AdvisoryRecord, error) {
		asked = append(asked, id)
		switch id {
		case "ADV-FAILS":
			return model.AdvisoryRecord{}, &net.OpError{Op: "dial", Err: errors.New("refused")}
		case "ADV-GONE":
			return model.AdvisoryRecord{}, collector.ErrAdvisoryNotFound
		}
		return model.AdvisoryRecord{VulnID: id, Full: true}, nil
	}

	// The first read sets the marker to the top of the list and fetches
	// nothing: the drain covers what already exists.
	store := &fakeFeedStore{}
	if n, _, err := advisoryFeedPass(context.Background(), store, read, fetch, logger, "npm", time.Hour); err != nil || n != 0 {
		t.Fatalf("the first read: fetched %d, err %v", n, err)
	}
	if len(asked) != 0 || !store.marker["npm"].Equal(top) {
		t.Fatalf("the first read asked for %v and set the marker to %v; want nothing asked and the list's newest time", asked, store.marker["npm"])
	}

	// A later read, with the marker half an hour back and an hour of
	// overlap.
	cur, older, since := at(1), at(30), at(5)
	store = &fakeFeedStore{marker: map[string]time.Time{"npm": at(30)}, states: map[string]model.AdvisoryState{
		"ADV-HELD-CURRENT":  {FillState: "full", DecoderFormat: advisory.DecoderFormat, ModifiedAt: &cur},
		"ADV-HELD-OLDER":    {FillState: "full", DecoderFormat: advisory.DecoderFormat, ModifiedAt: &older},
		"ADV-RESTING":       {FillState: "stub", InBackoff: true},
		"ADV-GONE":          {FillState: "full", DecoderFormat: advisory.DecoderFormat, ModifiedAt: &older},
		"ADV-FETCHED-SINCE": {FillState: "full", DecoderFormat: advisory.DecoderFormat, ModifiedAt: &older, FetchedAt: &since},
		"ADV-OLD-DECODER":   {FillState: "full", DecoderFormat: advisory.DecoderFormat - 1, ModifiedAt: &cur},
	}}
	asked, cutoffs = nil, nil
	n, failed, err := advisoryFeedPass(context.Background(), store, read, fetch, logger, "npm", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(cutoffs) != 1 || !cutoffs[0].Equal(at(30).Add(-time.Hour)) {
		t.Errorf("the list was read down to %v, want the marker less the overlap", cutoffs)
	}
	// Oldest first; the current one, the one read since it was listed and
	// the resting one are not asked for.
	if want := []string{"ADV-OLDEST", "ADV-OLD-DECODER", "ADV-GONE", "ADV-FAILS", "ADV-HELD-OLDER", "ADV-NEWEST"}; !reflect.DeepEqual(asked, want) {
		t.Errorf("asked for %v, want %v", asked, want)
	}
	sort.Strings(store.stored)
	if want := []string{"ADV-HELD-OLDER", "ADV-NEWEST", "ADV-OLD-DECODER", "ADV-OLDEST"}; !reflect.DeepEqual(store.stored, want) {
		t.Errorf("stored %v, want %v", store.stored, want)
	}
	if n != 4 || failed != 1 {
		t.Errorf("fetched %d, failed %d; want 4 and 1", n, failed)
	}
	// The store is told which records were READ (review round 7, R7-11:
	// recorded and never asserted): the four fetched, not the stub made for
	// the failure, which names nothing.
	sort.Strings(store.named)
	if want := []string{"ADV-HELD-OLDER", "ADV-NEWEST", "ADV-OLD-DECODER", "ADV-OLDEST"}; !reflect.DeepEqual(store.named, want) {
		t.Errorf("named %v to the store, want the records read, %v", store.named, want)
	}
	// The failure has a row to be counted on, and is counted; the
	// not-found is recorded for the row the store holds.
	if !reflect.DeepEqual(store.stubs, []string{"ADV-FAILS"}) || !reflect.DeepEqual(store.failures, []string{"ADV-FAILS"}) {
		t.Errorf("stubs %v, failures %v; want ADV-FAILS in both", store.stubs, store.failures)
	}
	if !reflect.DeepEqual(store.notFound, []string{"ADV-GONE"}) {
		t.Errorf("not-found recorded for %v", store.notFound)
	}
	// The marker moves after the store, and one failure does not hold it.
	if !store.marker["npm"].Equal(top) || !reflect.DeepEqual(store.events, []string{"store", "marker"}) {
		t.Errorf("marker %v, events %v; want the marker at the top, moved after the records were stored", store.marker["npm"], store.events)
	}

	// A store that cannot write: the marker stays (SR-3).
	store = &fakeFeedStore{marker: map[string]time.Time{"npm": at(30)}, upsertErr: &net.OpError{Op: "write", Err: errors.New("reset")}}
	if _, _, err := advisoryFeedPass(context.Background(), store, read, fetch, logger, "npm", time.Hour); err == nil {
		t.Error("a failed store write was not reported")
	}
	if !store.marker["npm"].Equal(at(30)) {
		t.Error("the marker moved past records that were not stored")
	}
	// An ecosystem with no list: nothing happens, and no marker is made.
	store = &fakeFeedStore{}
	if _, _, err := advisoryFeedPass(context.Background(), store, read, fetch, logger, "Bioconductor", time.Hour); err != nil || len(store.marker) != 0 {
		t.Errorf("an ecosystem with no list: err %v, markers %v", err, store.marker)
	}
}

// A fetched advisory whose refresh failed is asked for again when its
// retry time has come, whatever the lists show by then; a success clears
// the count even when the store already held that version.
func TestAdvisoryRefetchPass(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := &fakeFeedStore{due: []string{"ADV-A", "ADV-B"}}
	n, failed, err := advisoryRefetchPass(context.Background(), store, func(_ context.Context, id string) (model.AdvisoryRecord, error) {
		if id == "ADV-B" {
			return model.AdvisoryRecord{}, &net.OpError{Op: "dial", Err: errors.New("refused")}
		}
		return model.AdvisoryRecord{VulnID: id, Full: true}, nil
	}, logger)
	if err != nil || n != 1 || failed != 1 {
		t.Fatalf("fetched %d, failed %d, err %v", n, failed, err)
	}
	if !reflect.DeepEqual(store.cleared, []string{"ADV-A"}) || !reflect.DeepEqual(store.failures, []string{"ADV-B"}) || len(store.stubs) != 0 {
		t.Errorf("cleared %v, counted again %v, stubs %v; want A cleared, B counted, and no stub for a row the store holds", store.cleared, store.failures, store.stubs)
	}
}

// A refresh of the supply-chain views asked for outside the schedule: any
// number of requests are one refresh; a request made while a refresh runs
// is kept for a later look and never dropped.
func TestRequestedRefreshIsNeverDropped(t *testing.T) {
	var requested, running atomic.Bool
	if takeRefreshRequest(&requested, &running) {
		t.Fatal("a refresh started with none requested")
	}
	requested.Store(true)
	requested.Store(true)
	if !takeRefreshRequest(&requested, &running) || !running.Load() || requested.Load() {
		t.Fatalf("two requests: started %v, request left %v; want one refresh started and the request cleared", running.Load(), requested.Load())
	}
	// Requested again while it runs: not started now, and still wanted.
	requested.Store(true)
	if takeRefreshRequest(&requested, &running) {
		t.Fatal("a second refresh started while one was running")
	}
	if !requested.Load() {
		t.Fatal("a request made during a refresh was dropped")
	}
	running.Store(false) // the refresh ends
	if !takeRefreshRequest(&requested, &running) {
		t.Fatal("the kept request did not start a refresh at the next look")
	}
}

// A line dated in the future does not move the marker past now (review
// round 1, B7). The marker only moves forward, so a future time in it put
// the cutoff beyond every real line for good.
func TestAdvisoryFeedTakesAFutureLineAsNow(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	future := time.Now().Add(1000 * 24 * time.Hour)
	recent := time.Now().Add(-time.Minute)
	list := []collector.ModifiedEntry{{Time: future, ID: "ADV-FUTURE"}, {Time: recent, ID: "ADV-RECENT"}}
	read := func(_ context.Context, _ string, cutoff time.Time) ([]collector.ModifiedEntry, time.Time, bool, error) {
		var out []collector.ModifiedEntry
		for _, e := range list {
			if !e.Time.Before(cutoff) {
				out = append(out, e)
			}
		}
		return out, future, true, nil
	}
	store := &fakeFeedStore{states: map[string]model.AdvisoryState{}}
	var fetched []string
	fetch := func(_ context.Context, id string) (model.AdvisoryRecord, error) {
		fetched = append(fetched, id)
		// What the store holds after this fetch: read now, and carrying
		// the record's own modified time, which is the list's.
		now := time.Now()
		modified := map[string]time.Time{"ADV-FUTURE": future, "ADV-RECENT": recent}[id]
		store.states[id] = model.AdvisoryState{FillState: model.AdvisoryFull, DecoderFormat: advisory.DecoderFormat, FetchedAt: &now, ModifiedAt: &modified}
		return model.AdvisoryRecord{VulnID: id, Full: true}, nil
	}
	ctx := context.Background()
	// The first read sets the marker: not in the future.
	if _, _, err := advisoryFeedPass(ctx, store, read, fetch, logger, "npm", 24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if m := store.marker["npm"]; m.After(time.Now()) {
		t.Fatalf("the first read set the marker to %v, in the future: every later read would look for lines newer than it and find none", m)
	}
	// The next read fetches both, and moves the marker no further than now.
	if _, _, err := advisoryFeedPass(ctx, store, read, fetch, logger, "npm", 24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if len(fetched) != 2 {
		t.Fatalf("fetched %v, want both advisories", fetched)
	}
	if m := store.marker["npm"]; m.After(time.Now()) {
		t.Errorf("the marker moved to %v, in the future", m)
	}
	// A third read: the store holds the version the list names, future
	// time and all, and it is not asked for again.
	fetched = nil
	if _, _, err := advisoryFeedPass(ctx, store, read, fetch, logger, "npm", 24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if len(fetched) != 0 {
		t.Errorf("a third read fetched %v again: an advisory listed in the future would be fetched at every pass until its time came", fetched)
	}
}

// A failed requested refresh rests 1, 4, 9 hours, and never longer than
// the scheduled refresh's interval, by which time that refresh has come
// round anyway (review round 2: it was taken up again every five minutes).
func TestAFailedRequestedRefreshRestsLonger(t *testing.T) {
	day := 24 * time.Hour
	for _, c := range []struct {
		failures  int
		scheduled time.Duration
		want      time.Duration
	}{
		{1, day, time.Hour}, {2, day, 4 * time.Hour}, {3, day, 9 * time.Hour},
		{5, day, day},                        // 25 hours, capped at the schedule
		{2, 2 * time.Hour, 2 * time.Hour},    // a short schedule caps sooner
		{3, 0, 9 * time.Hour},                // no schedule: the drain's cap
		{100, 0, db.AdvisoryFetchBackoffCap}, //
		{0, day, time.Hour},                  // never zero: a rest is always taken
	} {
		if got := refreshRetryRest(c.failures, c.scheduled); got != c.want {
			t.Errorf("after %d failures with a schedule of %v: rest %v, want %v", c.failures, c.scheduled, got, c.want)
		}
	}
}
