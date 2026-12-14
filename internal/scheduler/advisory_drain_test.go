// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/advisory"
	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// drainFake is the drain's store, in memory. It honours what the real one
// does: identifier order after a cursor, the limit, the backoff's clock,
// the day between two not-founds, and a cursor that moves only when told.
type drainFake struct {
	mu        sync.Mutex
	now       time.Time
	rows      map[string]*drainFakeRow
	cursor    string
	passOpen  bool
	passes    int
	initial   bool
	advances  []string
	upsertErr error
}

type drainFakeRow struct {
	state      string
	format     int
	failures   int
	retryAt    time.Time
	notFoundAt time.Time
}

func newDrainFake() *drainFake {
	return &drainFake{now: time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC), rows: map[string]*drainFakeRow{}}
}

func (f *drainFake) BeginOrResumeAdvisoryDrainPass(context.Context) (db.AdvisoryDrainProgress, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.passOpen {
		f.passOpen, f.cursor = true, ""
	}
	return db.AdvisoryDrainProgress{Cursor: f.cursor, InitialPassComplete: f.initial}, nil
}

func (f *drainFake) NextAdvisoriesToFill(_ context.Context, after string, format, limit int) ([]db.AdvisoryToFill, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var ids []string
	for id, r := range f.rows {
		if id > after && (r.state == "seeded" || r.state == "stub" || (r.state == "full" && r.format < format)) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	if len(ids) > limit {
		ids = ids[:limit]
	}
	out := make([]db.AdvisoryToFill, len(ids))
	for i, id := range ids {
		out[i] = db.AdvisoryToFill{VulnID: id, InBackoff: f.rows[id].retryAt.After(f.now)}
	}
	return out, nil
}

func (f *drainFake) AdvanceAdvisoryDrainPass(ctx context.Context, cursor string, _, _ int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if cursor <= f.cursor {
		return fmt.Errorf("the cursor moved backwards or stood still: %q after %q", cursor, f.cursor)
	}
	f.cursor = cursor
	f.advances = append(f.advances, cursor)
	return nil
}

func (f *drainFake) CompleteAdvisoryDrainPass(context.Context) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.passOpen = false
	f.passes++
	first := !f.initial
	f.initial = true
	return first, nil
}

func (f *drainFake) RecordAdvisoryFetchFailure(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	r := f.rows[id]
	r.failures++
	wait := time.Duration(r.failures*r.failures) * db.AdvisoryFetchBackoffUnit
	if wait > db.AdvisoryFetchBackoffCap {
		wait = db.AdvisoryFetchBackoffCap
	}
	r.retryAt = f.now.Add(wait)
	return nil
}

func (f *drainFake) RecordAdvisoryNotFound(_ context.Context, id string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r := f.rows[id]
	r.retryAt = f.now.Add(db.AdvisoryNotFoundConfirmAfter)
	if r.notFoundAt.IsZero() {
		r.notFoundAt = f.now
		return false, nil
	}
	if !f.now.Before(r.notFoundAt.Add(db.AdvisoryNotFoundConfirmAfter)) {
		r.state = "upstream_gone"
		return true, nil
	}
	return false, nil
}

func (f *drainFake) UpsertAdvisories(ctx context.Context, recs []model.AdvisoryRecord, _ []string) (db.AdvisoryWriteCounts, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	// As the real store: nothing is written on a cancelled context.
	if err := ctx.Err(); err != nil {
		return db.AdvisoryWriteCounts{}, err
	}
	if f.upsertErr != nil {
		return db.AdvisoryWriteCounts{}, f.upsertErr
	}
	for _, r := range recs {
		row := f.rows[r.VulnID]
		row.state, row.format, row.failures, row.retryAt = "full", r.DecoderFormat, 0, time.Time{}
	}
	return db.AdvisoryWriteCounts{Filled: len(recs)}, nil
}

func (f *drainFake) needing() int {
	n := 0
	for _, r := range f.rows {
		if r.state == "seeded" || r.state == "stub" || (r.state == "full" && r.format < advisory.DecoderFormat) {
			n++
		}
	}
	return n
}

// drainSource answers a fetch: not-found for "NF-" identifiers, a typed
// network error for "ERR-" ones, a record for the rest. It counts requests.
type drainSource struct {
	mu    sync.Mutex
	asked map[string]int
}

func (s *drainSource) fetch(_ context.Context, id string) (model.AdvisoryRecord, error) {
	s.mu.Lock()
	s.asked[id]++
	s.mu.Unlock()
	switch {
	case len(id) > 3 && id[:3] == "NF-":
		return model.AdvisoryRecord{}, fmt.Errorf("asking: %w", collector.ErrAdvisoryNotFound)
	case len(id) > 4 && id[:4] == "ERR-":
		return model.AdvisoryRecord{}, &net.OpError{Op: "read", Err: errors.New("connection reset")}
	}
	return model.AdvisoryRecord{VulnID: id, Full: true, DecoderFormat: advisory.DecoderFormat}, nil
}

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// TestAdvisoryDrainPassConverges drives the drain's passes to done
// (SR-19), with an identifier the source answers not-found for and one
// whose fetch always fails: neither holds a pass open, the not-found one
// stops being asked for after a second answer a day later, and everything
// else is filled by one request each.
func TestAdvisoryDrainPassConverges(t *testing.T) {
	ctx := context.Background()
	store, source := newDrainFake(), &drainSource{asked: map[string]int{}}
	for i := 0; i < 2*advisoryDrainBatch+37; i++ {
		state := "seeded"
		if i%3 == 0 {
			state = "stub"
		}
		store.rows[fmt.Sprintf("GHSA-%04d", i)] = &drainFakeRow{state: state}
	}
	store.rows["NF-1"] = &drainFakeRow{state: "seeded"}
	store.rows["ERR-1"] = &drainFakeRow{state: "stub"}
	store.rows["OLD-1"] = &drainFakeRow{state: "full", format: advisory.DecoderFormat - 1}
	store.rows["CUR-1"] = &drainFakeRow{state: "full", format: advisory.DecoderFormat}
	store.rows["GONE-1"] = &drainFakeRow{state: "upstream_gone"}

	// Pass 1: everything that can be filled is.
	worked, err := advisoryDrainPass(ctx, store, source.fetch, discardLogger())
	if err != nil || !worked {
		t.Fatalf("pass 1: worked %v err %v", worked, err)
	}
	if store.passes != 1 || !store.initial {
		t.Fatalf("pass 1 did not end (passes %d, initial %v): an identifier that cannot be filled held it open", store.passes, store.initial)
	}
	if got := store.needing(); got != 2 {
		t.Fatalf("%d advisories still need a record after pass 1; want the not-found one and the failing one", got)
	}
	for id, n := range source.asked {
		if n != 1 {
			t.Errorf("%s was asked for %d times in pass 1; want once", id, n)
		}
	}
	if source.asked["CUR-1"] != 0 || source.asked["GONE-1"] != 0 {
		t.Error("a current fetched record or an upstream-gone advisory was asked for")
	}
	if source.asked["OLD-1"] != 1 || store.rows["OLD-1"].format != advisory.DecoderFormat {
		t.Error("a record read by an older decoder was not fetched again")
	}
	if len(store.advances) != 3 {
		t.Errorf("the cursor moved %d times for %d advisories; want once per batch of %d", len(store.advances), len(store.rows)-2, advisoryDrainBatch)
	}

	// Pass 2, at once: both are resting, so nothing is asked and the pass
	// still ends (resting counts as attempted).
	before := len(source.asked) + source.asked["NF-1"] + source.asked["ERR-1"]
	worked, err = advisoryDrainPass(ctx, store, source.fetch, discardLogger())
	if err != nil || worked || store.passes != 2 {
		t.Fatalf("pass 2: worked %v err %v passes %d; want an ended pass that asked for nothing", worked, err, store.passes)
	}
	if after := len(source.asked) + source.asked["NF-1"] + source.asked["ERR-1"]; after != before {
		t.Error("a resting identifier was asked for before its retry time")
	}

	// Exactly at the retry time the failing one is asked again (the
	// boundary: retry_at > now rests, retry_at = now does not).
	store.now = store.now.Add(db.AdvisoryFetchBackoffUnit)
	if _, err := advisoryDrainPass(ctx, store, source.fetch, discardLogger()); err != nil {
		t.Fatal(err)
	}
	if source.asked["ERR-1"] != 2 || source.asked["NF-1"] != 1 {
		t.Fatalf("at the first retry time: ERR-1 asked %d times, NF-1 %d; want 2 and 1", source.asked["ERR-1"], source.asked["NF-1"])
	}
	if got := store.rows["ERR-1"].retryAt.Sub(store.now); got != 4*db.AdvisoryFetchBackoffUnit {
		t.Errorf("after a second failure the rest is %v; want four units (quadratic)", got)
	}

	// A day after the first not-found, the second one makes it gone, and
	// it is never asked for again.
	store.now = store.rows["NF-1"].notFoundAt.Add(db.AdvisoryNotFoundConfirmAfter)
	if _, err := advisoryDrainPass(ctx, store, source.fetch, discardLogger()); err != nil {
		t.Fatal(err)
	}
	if store.rows["NF-1"].state != "upstream_gone" || source.asked["NF-1"] != 2 {
		t.Fatalf("NF-1 after its second not-found: state %q, asked %d times", store.rows["NF-1"].state, source.asked["NF-1"])
	}
	store.now = store.now.Add(30 * 24 * time.Hour)
	for range 3 {
		if _, err := advisoryDrainPass(ctx, store, source.fetch, discardLogger()); err != nil {
			t.Fatal(err)
		}
	}
	if source.asked["NF-1"] != 2 {
		t.Errorf("an upstream-gone advisory was asked for again (%d requests)", source.asked["NF-1"])
	}
	// The failing one never stops a pass and its rest is capped.
	for range 40 {
		store.now = store.now.Add(db.AdvisoryFetchBackoffCap)
		if _, err := advisoryDrainPass(ctx, store, source.fetch, discardLogger()); err != nil {
			t.Fatal(err)
		}
	}
	if got := store.rows["ERR-1"].retryAt.Sub(store.now); got != db.AdvisoryFetchBackoffCap {
		t.Errorf("the rest after many failures is %v; want the cap %v", got, db.AdvisoryFetchBackoffCap)
	}
}

// A failed store write stops the pass with the cursor where it was: the
// records are not counted as stored (SR-3), and the next pass asks again.
func TestAdvisoryDrainDoesNotMoveItsCursorOverUnstoredRecords(t *testing.T) {
	store, source := newDrainFake(), &drainSource{asked: map[string]int{}}
	store.rows["GHSA-1"], store.rows["GHSA-2"] = &drainFakeRow{state: "seeded"}, &drainFakeRow{state: "seeded"}
	boom := &net.OpError{Op: "write", Err: errors.New("broken pipe")}
	store.upsertErr = boom
	if _, err := advisoryDrainPass(context.Background(), store, source.fetch, discardLogger()); !errors.Is(err, boom) {
		t.Fatalf("err = %v; want the store's error", err)
	}
	if len(store.advances) != 0 || store.passes != 0 {
		t.Fatalf("the cursor moved (%v) or the pass ended (%d) over records that were not stored", store.advances, store.passes)
	}
	store.upsertErr = nil
	if _, err := advisoryDrainPass(context.Background(), store, source.fetch, discardLogger()); err != nil || store.needing() != 0 {
		t.Fatalf("the resumed pass: err %v, %d still needing", err, store.needing())
	}
}

// A shutdown in the middle of a batch is not a failure, and the cursor
// does not move over records that could not be stored (nothing is written
// on a cancelled context): the next start asks for that batch again.
func TestAdvisoryDrainStopsQuietlyOnShutdown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	store := newDrainFake()
	for i := 0; i < 10; i++ {
		store.rows[fmt.Sprintf("GHSA-%02d", i)] = &drainFakeRow{state: "stub"}
	}
	asked := 0
	fetch := func(c context.Context, id string) (model.AdvisoryRecord, error) {
		asked++
		if asked == 4 {
			cancel()
			return model.AdvisoryRecord{}, c.Err()
		}
		return model.AdvisoryRecord{VulnID: id, Full: true, DecoderFormat: advisory.DecoderFormat}, nil
	}
	done := make(chan struct{})
	go func() {
		runAdvisoryDrain(ctx, store, fetch, discardLogger(), true, time.Hour)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the drain did not return after the shutdown")
	}
	if store.cursor != "" || store.needing() != 10 || len(store.advances) != 0 {
		t.Errorf("after a shutdown during the fourth request: cursor %q, %d still needing, advances %v; want the cursor where it was (the three fetched records could not be stored)", store.cursor, store.needing(), store.advances)
	}
	if asked != 4 {
		t.Errorf("%d requests after the shutdown; want none beyond the fourth", asked)
	}
	if store.passes != 0 {
		t.Error("a pass cut by the shutdown was recorded as complete")
	}
}

// collection.advisory_drain end to end (SR-10): the JSON value to whether
// the source is asked at all. Unset is on.
func TestAdvisoryDrainKnobEndToEnd(t *testing.T) {
	for _, tc := range []struct {
		name, collection string
		wantAsked        bool
	}{
		{"unset", `{}`, true},
		{"true", `{"advisory_drain": true}`, true},
		{"false", `{"advisory_drain": false}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "aveloxis.json")
			if err := os.WriteFile(path, []byte(`{"collection": `+tc.collection+`}`), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			store, source := newDrainFake(), &drainSource{asked: map[string]int{}}
			store.rows["GHSA-1"] = &drainFakeRow{state: "seeded"}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				runAdvisoryDrain(ctx, store, source.fetch, discardLogger(), cfg.Collection.AdvisoryDrainValue(), 10*time.Millisecond)
				close(done)
			}()
			deadline := time.After(10 * time.Second)
			for {
				store.mu.Lock()
				passes := store.passes
				store.mu.Unlock()
				if passes >= 2 || !tc.wantAsked {
					break
				}
				select {
				case <-deadline:
					t.Fatal("the drain, switched on, completed no pass")
				case <-time.After(time.Millisecond):
				}
			}
			if !tc.wantAsked {
				select {
				case <-done: // off: the loop returns at once
				case <-time.After(10 * time.Second):
					t.Fatal("the drain, switched off, kept running")
				}
			}
			cancel()
			<-done
			source.mu.Lock()
			asked := source.asked["GHSA-1"]
			source.mu.Unlock()
			if (asked > 0) != tc.wantAsked {
				t.Errorf("the source was asked %d times; want asked = %v", asked, tc.wantAsked)
			}
			if tc.wantAsked && asked != 1 {
				t.Errorf("a filled advisory was asked for %d times over several passes; want once", asked)
			}
		})
	}
}
