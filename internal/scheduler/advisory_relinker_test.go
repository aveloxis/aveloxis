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
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// fakeRelinkStore honours the boundaries of the store it stands in for: the
// take's limit, the holders' order, cursor and limit, and that a deleted
// row is gone.
type fakeRelinkStore struct {
	fillsComplete bool
	relinkOn      []bool
	owed          []db.OwedAdvisoryStamp
	holders       map[string][]db.RelinkHolder // by advisory
	holdersErr    error
	pending       map[int64][]string
	failed        map[int64][]string
	cleared       map[int64][]string
	deleted       []int64
	events        []string
	// The pass's resume point (review round 1, B2).
	cursorSet                bool
	cursorBound, cursorAfter int64
	cursorRows               int
	// onTake runs inside the take; fromNew records what each noted
	// failure was said to come from (review round 2).
	onTake  func()
	fromNew map[int64]bool
	// changedCalls counts the loop's "findings changed" callback, which
	// in serve asks for the package views to be refreshed.
	changedCalls int
	// onDelete runs when the owed rows of a finished pass are deleted.
	onDelete func()
	// dbNow is the database's clock (nil: this process's); dbNowErr fails
	// it; nowCalls records, for each read, how many takes came before it
	// (Copilot's review of PR #264).
	dbNow    func() time.Time
	dbNowErr error
	takes    int
	nowCalls []int
}

func (f *fakeRelinkStore) DatabaseNow(context.Context) (time.Time, error) {
	f.nowCalls = append(f.nowCalls, f.takes)
	if f.dbNowErr != nil {
		return time.Time{}, f.dbNowErr
	}
	if f.dbNow != nil {
		return f.dbNow(), nil
	}
	return time.Now(), nil
}

func (f *fakeRelinkStore) GetRelinkCursor(context.Context) (bound, after int64, rows int, ok bool, err error) {
	return f.cursorBound, f.cursorAfter, f.cursorRows, f.cursorSet, nil
}

func (f *fakeRelinkStore) SetRelinkCursor(_ context.Context, bound, after int64, rows int) error {
	f.cursorSet, f.cursorBound, f.cursorAfter, f.cursorRows = true, bound, after, rows
	return nil
}

func (f *fakeRelinkStore) ClearRelinkCursor(context.Context) error {
	f.cursorSet, f.cursorBound, f.cursorAfter, f.cursorRows = false, 0, 0, 0
	return nil
}

func (f *fakeRelinkStore) PackageKeyFillsComplete(context.Context) (bool, error) {
	return f.fillsComplete, nil
}

func (f *fakeRelinkStore) SetAdvisoryRelink(_ context.Context, on bool) error {
	f.relinkOn = append(f.relinkOn, on)
	return nil
}

func (f *fakeRelinkStore) TakeOwedAdvisoryRelinks(_ context.Context, limit int, through int64) ([]db.OwedAdvisoryStamp, error) {
	f.takes++
	if f.onTake != nil {
		f.onTake()
	}
	var out []db.OwedAdvisoryStamp
	for _, o := range f.owed {
		if through == 0 || o.OwedID <= through {
			out = append(out, o)
		}
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (f *fakeRelinkStore) RelinkHolders(_ context.Context, ids []string, after int64, limit int) ([]db.RelinkHolder, error) {
	if f.holdersErr != nil {
		return nil, f.holdersErr
	}
	keys := map[int64]map[string]bool{}
	for _, id := range ids {
		for _, h := range f.holders[id] {
			if h.RepoID <= after {
				continue
			}
			if keys[h.RepoID] == nil {
				keys[h.RepoID] = map[string]bool{}
			}
			for _, k := range h.Keys {
				keys[h.RepoID][k] = true
			}
		}
	}
	var out []db.RelinkHolder
	for id, ks := range keys {
		h := db.RelinkHolder{RepoID: id}
		for k := range ks {
			h.Keys = append(h.Keys, k)
		}
		sort.Strings(h.Keys)
		out = append(out, h)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RepoID < out[j].RepoID })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (f *fakeRelinkStore) DueRelinkPending(_ context.Context, limit int) ([]db.RelinkHolder, error) {
	var out []db.RelinkHolder
	for id, keys := range f.pending {
		out = append(out, db.RelinkHolder{RepoID: id, Keys: keys})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RepoID < out[j].RepoID })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (f *fakeRelinkStore) NoteRelinkFailure(_ context.Context, repoID int64, keys []string, fromNewChange bool) error {
	if f.failed == nil {
		f.failed = map[int64][]string{}
	}
	if f.fromNew == nil {
		f.fromNew = map[int64]bool{}
	}
	f.fromNew[repoID] = fromNewChange
	f.failed[repoID] = keys
	f.events = append(f.events, fmt.Sprintf("pending:%d", repoID))
	return nil
}

func (f *fakeRelinkStore) ClearRelinkPending(_ context.Context, repoID int64, keys []string) error {
	if f.cleared == nil {
		f.cleared = map[int64][]string{}
	}
	f.cleared[repoID] = keys
	delete(f.pending, repoID)
	return nil
}

func (f *fakeRelinkStore) DeleteOwedAdvisoryRows(_ context.Context, ids []int64) error {
	f.deleted = append(f.deleted, ids...)
	gone := map[int64]bool{}
	for _, id := range ids {
		gone[id] = true
	}
	kept := f.owed[:0]
	for _, o := range f.owed {
		if !gone[o.OwedID] {
			kept = append(kept, o)
		}
	}
	f.owed = kept
	f.events = append(f.events, "delete")
	if f.onDelete != nil {
		f.onDelete()
	}
	return nil
}

// TestAdvisoryRelinkerConverges drives the consumer's passes to an empty
// table (SR-19): every holder of every owed advisory is re-linked once per
// pass, in repository order and in pages; a repository that always fails
// is handed to the pending table and does not stop the others or keep the
// rows; the rows a pass took are deleted only after its last holder; and
// the loop ends with nothing owed.
func TestAdvisoryRelinkerConverges(t *testing.T) {
	store := &fakeRelinkStore{fillsComplete: true,
		owed: []db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "ADV-A"}, {OwedID: 2, VulnID: "ADV-B"}, {OwedID: 3, VulnID: "ADV-A"}, {OwedID: 4, VulnID: "ADV-C"}},
		holders: map[string][]db.RelinkHolder{
			"ADV-A": {{RepoID: 10, Keys: []string{"npm|a"}}, {RepoID: 20, Keys: []string{"npm|a"}}, {RepoID: 30, Keys: []string{"npm|a"}}},
			"ADV-B": {{RepoID: 20, Keys: []string{"npm|b"}}},
			"ADV-C": {{RepoID: 40, Keys: []string{"npm|c"}}},
		}}
	var relinked []string
	relink := func(_ context.Context, repoID int64, scope map[string]bool) (bool, error) {
		var keys []string
		for k := range scope {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		relinked = append(relinked, fmt.Sprintf("%d:%s", repoID, strings.Join(keys, "+")))
		store.events = append(store.events, fmt.Sprintf("relink:%d", repoID))
		if repoID == 30 {
			return false, &net.OpError{Op: "dial", Err: errors.New("refused")}
		}
		return repoID == 10, nil
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	passes, changed := 0, 0
	for {
		more, n, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 3, 2)
		if err != nil {
			t.Fatal(err)
		}
		passes++
		changed += n
		if !more {
			break
		}
		if passes > 20 {
			t.Fatal("the consumer never reported that nothing more is owed")
		}
	}
	if len(store.owed) != 0 {
		t.Errorf("rows left owed: %+v", store.owed)
	}
	// Pass one takes rows 1 to 3 (A, B, A): repositories 10, 20 (both of
	// its packages in one re-link) and 30. Pass two takes row 4.
	want := []string{"10:npm|a", "20:npm|a+npm|b", "30:npm|a", "40:npm|c"}
	if !reflect.DeepEqual(relinked, want) {
		t.Errorf("re-linked %v, want %v", relinked, want)
	}
	if !reflect.DeepEqual(store.failed, map[int64][]string{30: {"npm|a"}}) {
		t.Errorf("handed to the pending table: %v, want repository 30's package", store.failed)
	}
	// A pass deletes only after its last holder was applied or handed on.
	first := strings.Join(store.events, ",")
	if !strings.HasPrefix(first, "relink:10,relink:20,relink:30,pending:30,delete,") {
		t.Errorf("order of the first pass: %s", first)
	}
	if !reflect.DeepEqual(store.deleted, []int64{1, 2, 3, 4}) {
		t.Errorf("deleted %v, want exactly the rows taken", store.deleted)
	}
	if changed != 1 {
		t.Errorf("repositories whose findings changed: %d, want 1", changed)
	}
}

// When the holders cannot be read the pass stops and deletes nothing: what
// it took is taken again. A pending re-link that is due is retried and, on
// success, cleared.
func TestAdvisoryRelinkPassKeepsWhatItCouldNotFinish(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	boom := &net.OpError{Op: "read", Err: errors.New("reset")}
	store := &fakeRelinkStore{fillsComplete: true, owed: []db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "ADV-A"}}, holdersErr: boom}
	if _, _, err := advisoryRelinkPass(context.Background(), store, func(context.Context, int64, map[string]bool) (bool, error) {
		t.Error("a repository was re-linked although the holders could not be read")
		return false, nil
	}, logger, nil, 10, 10); err == nil {
		t.Error("a failed holder read was not reported")
	}
	if len(store.deleted) != 0 {
		t.Errorf("rows deleted after a failed holder read: %v", store.deleted)
	}

	store = &fakeRelinkStore{fillsComplete: true, pending: map[int64][]string{7: {"npm|a"}, 8: {"npm|b"}}}
	if _, _, err := advisoryRelinkPass(context.Background(), store, func(_ context.Context, repoID int64, _ map[string]bool) (bool, error) {
		if repoID == 8 {
			return false, boom
		}
		return true, nil
	}, logger, nil, 10, 10); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(store.cleared, map[int64][]string{7: {"npm|a"}}) || !reflect.DeepEqual(store.failed, map[int64][]string{8: {"npm|b"}}) {
		t.Errorf("pending: cleared %v, failed again %v; want 7 cleared and 8 counted again", store.cleared, store.failed)
	}
}

// The fan-out looks repositories up by the package key and has no other
// lookup, so while a key fill is not complete nothing is taken and the
// recording of re-links is off; when the fills are complete it is on.
func TestAdvisoryRelinkerWaitsForTheKeyFills(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := &fakeRelinkStore{owed: []db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "ADV-A"}},
		holders: map[string][]db.RelinkHolder{"ADV-A": {{RepoID: 10, Keys: []string{"npm|a"}}}}}
	calls := 0
	relink := func(context.Context, int64, map[string]bool) (bool, error) { calls++; return false, nil }
	if more, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 10, 10); err != nil || more {
		t.Fatalf("with the fills incomplete: more %v, err %v", more, err)
	}
	if calls != 0 || len(store.deleted) != 0 || !reflect.DeepEqual(store.relinkOn, []bool{false}) {
		t.Errorf("with the fills incomplete: %d re-links, deleted %v, recording set to %v; want nothing done and recording off", calls, store.deleted, store.relinkOn)
	}
	store.fillsComplete = true
	if _, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 10, 10); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || !reflect.DeepEqual(store.relinkOn, []bool{false, true}) {
		t.Errorf("with the fills complete: %d re-links, recording %v", calls, store.relinkOn)
	}
	// A shutdown mid-pass: the rows stay.
	ctx, cancel := context.WithCancel(context.Background())
	store = &fakeRelinkStore{fillsComplete: true, owed: []db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "ADV-A"}},
		holders: map[string][]db.RelinkHolder{"ADV-A": {{RepoID: 10, Keys: []string{"npm|a"}}, {RepoID: 11, Keys: []string{"npm|a"}}}}}
	_, _, _ = advisoryRelinkPass(ctx, store, func(context.Context, int64, map[string]bool) (bool, error) {
		cancel()
		return false, context.Canceled
	}, logger, nil, 10, 10)
	if len(store.deleted) != 0 || len(store.failed) != 0 {
		t.Errorf("after a shutdown: deleted %v, pending %v; want the rows left as they were", store.deleted, store.failed)
	}
}

// collection.advisory_ticker end to end (SR-10): the value in aveloxis.json
// decides whether the loop takes anything at all, and switches the
// recording of re-links off when it is false. The age past which
// unconsumed work is deleted follows the recollection settings.
func TestAdvisoryTickerKnob(t *testing.T) {
	run := func(collection string) (*fakeRelinkStore, int) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "aveloxis.json")
		if err := os.WriteFile(path, []byte(`{"collection": `+collection+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := config.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		store := &fakeRelinkStore{fillsComplete: true, owed: []db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "ADV-A"}},
			holders: map[string][]db.RelinkHolder{"ADV-A": {{RepoID: 10, Keys: []string{"npm|a"}}}}}
		calls := 0
		store.changedCalls = 0
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			runAdvisoryRelinker(ctx, store, func(context.Context, int64, map[string]bool) (bool, error) {
				calls++
				cancel() // one re-link is enough; the loop then ends as on a shutdown
				return true, nil
			}, slog.New(slog.NewTextHandler(io.Discard, nil)), cfg.Collection.AdvisoryTickerValue(), false, time.Hour, func() { store.changedCalls++ })
		}()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			cancel()
			t.Fatal("the loop did not end")
		}
		cancel()
		return store, calls
	}
	if store, calls := run(`{"advisory_ticker": false}`); calls != 0 || !reflect.DeepEqual(store.relinkOn, []bool{false}) {
		t.Errorf("with the ticker off: %d re-links, recording set to %v; want none and off", calls, store.relinkOn)
	}
	if store, calls := run(`{}`); calls != 1 || len(store.relinkOn) == 0 || !store.relinkOn[0] {
		t.Errorf("with the ticker unset: %d re-links, recording %v; want it on", calls, store.relinkOn)
	}
	age := func(collection string) time.Duration {
		path := filepath.Join(t.TempDir(), "aveloxis.json")
		if err := os.WriteFile(path, []byte(`{"collection": `+collection+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := config.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		return cfg.Collection.RelinkAgeOut()
	}
	if got := age(`{"days_until_recollect": 3, "archived_recollect_multiplier": 4}`); got != 2*4*3*24*time.Hour {
		t.Errorf("age-out with a 3-day interval stretched 4 times for archived repositories: %v, want two such cycles (24 days)", got)
	}
}

// A pass that is interrupted resumes where it stopped, over the SAME owed
// rows (review round 1, B2). Before, an interrupted pass deleted nothing
// and the next began again at the first repository; with a pass longer
// than the time between restarts it never finished, and its rows aged out.
// The batch is fixed by its highest owed row, so owed rows that arrive in
// between do not move the resume point.
func TestAdvisoryRelinkPassResumesWhereItStopped(t *testing.T) {
	store := &fakeRelinkStore{fillsComplete: true,
		owed: []db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "GHSA-a"}, {OwedID: 2, VulnID: "GHSA-a"}},
		holders: map[string][]db.RelinkHolder{
			"GHSA-a": {{RepoID: 10, Keys: []string{"npm|a"}}, {RepoID: 20, Keys: []string{"npm|a"}}, {RepoID: 30, Keys: []string{"npm|a"}}},
			"GHSA-b": {{RepoID: 5, Keys: []string{"npm|b"}}},
		}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var calls []int64
	stopAt := int64(20)
	relink := func(_ context.Context, repoID int64, _ map[string]bool) (bool, error) {
		if repoID == stopAt {
			return false, context.Canceled // the shutdown lands here
		}
		calls = append(calls, repoID)
		return true, nil
	}
	if _, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 100, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("the interrupted pass: %v, want the shutdown", err)
	}
	if len(store.deleted) != 0 {
		t.Fatalf("an interrupted pass deleted owed rows %v", store.deleted)
	}
	if !store.cursorSet || store.cursorBound != 2 || store.cursorAfter != 10 {
		t.Fatalf("the resume point after the interruption: set %v, batch through owed row %d, after repository %d; want through 2, after 10", store.cursorSet, store.cursorBound, store.cursorAfter)
	}
	// A new advisory is owed before the next pass. It is not part of the
	// batch in progress, and its holder (repository 5, before the resume
	// point) must not be skipped: it is the NEXT batch's.
	store.owed = append(store.owed, db.OwedAdvisoryStamp{OwedID: 3, VulnID: "GHSA-b"})
	stopAt, calls = 0, nil
	more, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 100, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(calls) != 2 || calls[0] != 20 || calls[1] != 30 {
		t.Errorf("the resumed pass re-linked %v, want repositories 20 and 30 (10 was done before the interruption)", calls)
	}
	if len(store.deleted) != 2 || store.cursorSet {
		t.Errorf("after the resumed pass: deleted %v, resume point still set %v; want the batch's two rows deleted and the point cleared", store.deleted, store.cursorSet)
	}
	if !more {
		t.Error("an owed row arrived during the batch and the pass reports nothing more to do")
	}
	calls = nil
	if _, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 100, 1); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 1 || calls[0] != 5 {
		t.Errorf("the next batch re-linked %v, want repository 5 for the advisory that arrived", calls)
	}
}

// The pass's clock is read after its batch is taken, and a due retry is
// under no pass (review round 2). With the clock read first, an OSV answer
// stored during the retries counted as fresh for an advisory change that
// the take then picked up.
func TestTheRelinkPassClockStartsAfterItsBatchIsTaken(t *testing.T) {
	var takenAt time.Time
	store := &fakeRelinkStore{fillsComplete: true,
		owed:    []db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "GHSA-a"}},
		holders: map[string][]db.RelinkHolder{"GHSA-a": {{RepoID: 10, Keys: []string{"npm|a"}}, {RepoID: 11, Keys: []string{"npm|a"}}}},
		pending: map[int64][]string{7: {"npm|old"}}}
	store.onTake = func() {
		time.Sleep(2 * time.Millisecond)
		takenAt = time.Now()
		time.Sleep(2 * time.Millisecond)
	}
	starts := map[int64]time.Time{}
	relink := func(ctx context.Context, repoID int64, _ map[string]bool) (bool, error) {
		starts[repoID] = collector.RelinkPassStart(ctx)
		if repoID == 11 {
			return false, errors.New("OSV did not answer")
		}
		return true, nil
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	if _, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 100, 10); err != nil {
		t.Fatal(err)
	}
	if at, ran := starts[7]; !ran || !at.IsZero() {
		t.Errorf("the due retry ran %v under a pass begun at %v; want it run, under no pass (every question asked again)", ran, at)
	}
	for _, id := range []int64{10, 11} {
		if at := starts[id]; at.Before(takenAt) {
			t.Errorf("repository %d was re-linked under a pass begun at %v, before its batch was taken at %v", id, at, takenAt)
		}
	}
	if !starts[10].Equal(starts[11]) {
		t.Error("two repositories of one batch were under different pass starts: the second asks the first's questions again")
	}
	// The failure of a batch repository is a NEW change's; a failed retry is not.
	if got, noted := store.fromNew[11]; !noted || !got {
		t.Errorf("the batch repository's failure was noted as from a new change: %v (noted %v), want true", got, noted)
	}
	store.pending = map[int64][]string{11: {"npm|a"}}
	store.fromNew = nil
	if _, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 100, 10); err != nil {
		t.Fatal(err)
	}
	if got, noted := store.fromNew[11]; !noted || got {
		t.Errorf("the failed retry was noted as from a new change: %v (noted %v), want false", got, noted)
	}
}

// A resume point whose batch is gone is cleared, once; the pass after it
// has nothing to do (review round 2: without the clear the loop span).
func TestARelinkResumePointWithNoBatchIsCleared(t *testing.T) {
	store := &fakeRelinkStore{fillsComplete: true, cursorSet: true, cursorBound: 40, cursorAfter: 9, cursorRows: 2}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	relink := func(context.Context, int64, map[string]bool) (bool, error) {
		t.Fatal("a repository was re-linked with nothing owed")
		return false, nil
	}
	more, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 100, 10)
	if err != nil || !more {
		t.Fatalf("the pass over a gone batch: more %v, err %v; want one more pass asked for", more, err)
	}
	if store.cursorSet {
		t.Fatal("the resume point of a gone batch is still set: every pass would ask for another")
	}
	if more, _, err = advisoryRelinkPass(context.Background(), store, relink, logger, nil, 100, 10); err != nil || more {
		t.Errorf("the pass after the clear: more %v, err %v; want nothing more", more, err)
	}
}

// A pass that wrote or closed a finding tells its caller, once (review
// round 6: nothing held the call; in serve it is what asks for the package
// views to be refreshed, and without it they keep the picture from before
// the re-link until their next scheduled refresh). A pass that changed
// nothing does not.
func TestTheRelinkLoopReportsChangedFindings(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, c := range []struct {
		name    string
		did     bool
		wantOne bool
	}{{"a finding changed", true, true}, {"nothing changed", false, false}} {
		store := &fakeRelinkStore{fillsComplete: true, owed: []db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "ADV-A"}},
			holders: map[string][]db.RelinkHolder{"ADV-A": {{RepoID: 10, Keys: []string{"npm|a"}}}}}
		ctx, cancel := context.WithCancel(context.Background())
		reported := 0
		// The pass has ended when its owed row is deleted; the loop then
		// reports (or does not) and rests. The test waits on those two
		// events, not on a sleep (review round 7: a sleep of 150 ms could
		// fail falsely on a slow runner).
		deleted, reportedCh := make(chan struct{}), make(chan struct{}, 8)
		store.onDelete = func() { close(deleted) } // one batch: deleted once
		done := make(chan struct{})
		go func() {
			defer close(done)
			runAdvisoryRelinker(ctx, store, func(context.Context, int64, map[string]bool) (bool, error) { return c.did, nil },
				logger, true, false, 10*time.Millisecond, func() { reported++; reportedCh <- struct{}{} })
		}()
		wait := func(ch <-chan struct{}, what string) {
			t.Helper()
			select {
			case <-ch:
			case <-time.After(30 * time.Second):
				cancel()
				t.Fatalf("%s: %s", c.name, what)
			}
		}
		wait(deleted, "the pass did not finish")
		if c.wantOne {
			wait(reportedCh, "the loop did not report the changed finding")
		}
		// A few rests with nothing owed: a second report, or a report of
		// a pass that changed nothing, would come at the first of them.
		time.Sleep(100 * time.Millisecond)
		cancel()
		<-done
		if want := map[bool]int{true: 1, false: 0}[c.wantOne]; reported != want {
			t.Errorf("%s: the loop reported changed findings %d time(s), want %d", c.name, reported, want)
		}
	}
}

// A row that joins a batch after it was first taken makes the resumed pass
// walk the batch again from its first holder (review round 2). Owed
// identifiers are handed out before commit, so a row under the batch's
// bound can commit late; its advisory's holders before the resume point
// had never been looked at for it, and the row was deleted with the batch.
func TestARelinkBatchThatGrewIsWalkedAgain(t *testing.T) {
	store := &fakeRelinkStore{fillsComplete: true,
		owed: []db.OwedAdvisoryStamp{{OwedID: 2, VulnID: "GHSA-a"}},
		holders: map[string][]db.RelinkHolder{
			"GHSA-a":    {{RepoID: 10, Keys: []string{"npm|a"}}, {RepoID: 20, Keys: []string{"npm|a"}}},
			"GHSA-late": {{RepoID: 5, Keys: []string{"npm|l"}}, {RepoID: 30, Keys: []string{"npm|l"}}},
		}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var calls []int64
	stopAt := int64(20)
	relink := func(_ context.Context, repoID int64, _ map[string]bool) (bool, error) {
		if repoID == stopAt {
			return false, context.Canceled
		}
		calls = append(calls, repoID)
		return true, nil
	}
	if _, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 100, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("the interrupted pass: %v", err)
	}
	if store.cursorAfter != 10 || store.cursorRows != 1 {
		t.Fatalf("after the interruption: after repository %d with %d row(s) in the batch; want 10 and 1", store.cursorAfter, store.cursorRows)
	}
	// The late row: an identifier UNDER the batch's bound of 2.
	store.owed = append([]db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "GHSA-late"}}, store.owed...)
	stopAt, calls = 0, nil
	if _, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, 100, 1); err != nil {
		t.Fatal(err)
	}
	if want := []int64{5, 10, 20, 30}; !reflect.DeepEqual(calls, want) {
		t.Errorf("the resumed pass re-linked %v, want %v: repository 5 holds only the late advisory and lies before the resume point", calls, want)
	}
	if len(store.deleted) != 2 || store.cursorSet {
		t.Errorf("after the pass: deleted %v, resume point set %v; want both rows deleted and the point cleared", store.deleted, store.cursorSet)
	}
}

// A batch first taken FULL still shows a row that joined it (review round
// 8): the resumed take asks for one row more than the batch held. With the
// same limit as before it came back full again, the count was unchanged,
// and the late row's earlier holders were skipped as before the fix.
func TestAFullRelinkBatchThatGrewIsWalkedAgain(t *testing.T) {
	const take = 2
	store := &fakeRelinkStore{fillsComplete: true,
		owed: []db.OwedAdvisoryStamp{{OwedID: 2, VulnID: "GHSA-a"}, {OwedID: 3, VulnID: "GHSA-a"}},
		holders: map[string][]db.RelinkHolder{
			"GHSA-a":    {{RepoID: 10, Keys: []string{"npm|a"}}, {RepoID: 20, Keys: []string{"npm|a"}}},
			"GHSA-late": {{RepoID: 5, Keys: []string{"npm|l"}}},
		}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var calls []int64
	stopAt := int64(20)
	relink := func(_ context.Context, repoID int64, _ map[string]bool) (bool, error) {
		if repoID == stopAt {
			return false, context.Canceled
		}
		calls = append(calls, repoID)
		return true, nil
	}
	if _, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, take, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("the interrupted pass: %v", err)
	}
	if store.cursorBound != 3 || store.cursorRows != take {
		t.Fatalf("after the interruption: bound %d with %d rows; want 3 and a full batch of %d", store.cursorBound, store.cursorRows, take)
	}
	// The late row, under the bound: the batch now holds three rows, one
	// more than the limit it was first taken with.
	store.owed = append([]db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "GHSA-late"}}, store.owed...)
	stopAt, calls = 0, nil
	if _, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, nil, take, 1); err != nil {
		t.Fatal(err)
	}
	if want := []int64{5, 10, 20}; !reflect.DeepEqual(calls, want) {
		t.Errorf("the resumed pass re-linked %v, want %v: repository 5 holds only the late advisory and lies before the resume point", calls, want)
	}
	if len(store.deleted) != 3 || store.cursorSet {
		t.Errorf("after the pass: deleted %v, resume point set %v; want the three rows deleted and the point cleared", store.deleted, store.cursorSet)
	}
}

// The wait for the package-key fills is logged once per change of state,
// not on every pass (review round 1, B11); with the fill switched off
// (collection.package_key_fill_rows = 0) it is a WARN that names the
// setting, since the wait then never ends by itself.
func TestTheFillWaitIsLoggedOncePerChangeOfState(t *testing.T) {
	const line = "waiting for the package-key fills"
	count := func(logs string, level string) (n int) {
		for _, l := range strings.Split(logs, "\n") {
			if strings.Contains(l, line) {
				if !strings.Contains(l, "level="+level) {
					t.Errorf("the wait was logged at the wrong level, want %s: %s", level, l)
				}
				n++
			}
		}
		return n
	}
	relink := func(context.Context, int64, map[string]bool) (bool, error) { return false, nil }
	for _, c := range []struct {
		name    string
		fillOff bool
		level   string
	}{{"fill on", false, "INFO"}, {"fill off", true, "WARN"}} {
		t.Run(c.name, func(t *testing.T) {
			var buf strings.Builder
			logger := slog.New(slog.NewTextHandler(&buf, nil))
			store := &fakeRelinkStore{}
			wait := &fillWaitNote{fillOff: c.fillOff}
			pass := func() {
				t.Helper()
				if _, _, err := advisoryRelinkPass(context.Background(), store, relink, logger, wait, 10, 10); err != nil {
					t.Fatal(err)
				}
			}
			for range 3 {
				pass()
			}
			if n := count(buf.String(), c.level); n != 1 {
				t.Fatalf("three passes waiting logged the wait %d times, want once:\n%s", n, buf.String())
			}
			if c.fillOff && !strings.Contains(buf.String(), "collection.package_key_fill_rows is 0") {
				t.Errorf("with the fill off the wait does not name the setting:\n%s", buf.String())
			}
			// Complete: no wait line. Waiting again is a change of state:
			// one line more, and only one for two more passes.
			store.fillsComplete = true
			pass()
			if n := count(buf.String(), c.level); n != 1 {
				t.Fatalf("a complete pass logged the wait (%d lines)", n)
			}
			store.fillsComplete = false
			pass()
			pass()
			if n := count(buf.String(), c.level); n != 2 {
				t.Fatalf("waiting again after a complete pass: %d lines, want 2:\n%s", n, buf.String())
			}
		})
	}
}

// The loop owns ONE note for its life, and serve's fill setting reaches it:
// several passes of runAdvisoryRelinker with the fill off log one WARN.
func TestTheRelinkLoopLogsTheFillWaitOnce(t *testing.T) {
	var buf lockedBuffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	store := &countingFillStore{fakeRelinkStore: &fakeRelinkStore{}, passes: make(chan struct{}, 64)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runAdvisoryRelinker(ctx, store, func(context.Context, int64, map[string]bool) (bool, error) { return false, nil },
			logger, true, true, time.Millisecond, nil)
	}()
	for range 4 {
		select {
		case <-store.passes:
		case <-time.After(10 * time.Second):
			cancel()
			t.Fatal("the loop did not make four passes")
		}
	}
	cancel()
	<-done
	if n := strings.Count(buf.String(), "waiting for the package-key fills"); n != 1 {
		t.Fatalf("four passes with the fill off logged the wait %d times, want once:\n%s", n, buf.String())
	}
	if !strings.Contains(buf.String(), "level=WARN") {
		t.Errorf("with the fill off the wait is not a WARN:\n%s", buf.String())
	}
}

// countingFillStore signals each pass's read of the fills.
type countingFillStore struct {
	*fakeRelinkStore
	passes chan struct{}
}

func (c *countingFillStore) PackageKeyFillsComplete(ctx context.Context) (bool, error) {
	select {
	case c.passes <- struct{}{}:
	default: // the test has read its four; the loop runs on until cancelled
	}
	return c.fakeRelinkStore.PackageKeyFillsComplete(ctx)
}

// The wiring: serve hands the loop "the fill is off" from the SAME effective
// step it gives the fill (keyFillRows, PackageKeyFillRowsOrDefault), so the
// WARN fires exactly when the fill does not run.
func TestServePassesTheFillSettingToTheRelinker(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/scheduler", "func (s *Scheduler) Run("))
	call := strings.Index(body, "runAdvisoryRelinker(ctx, s.store,")
	if call < 0 {
		t.Fatal("Run no longer starts runAdvisoryRelinker: re-point this pin")
	}
	if !strings.Contains(body[call:], "}, s.logger, tickerOn, keyFillRows == 0, settleEvery,") {
		t.Errorf("Run's runAdvisoryRelinker call does not pass keyFillRows == 0 as the fill-off flag:\n%s", body[call:min(len(body), call+1200)])
	}
	if !strings.Contains(body[:call], "keyFillRows := s.cfg.Collection.PackageKeyFillRowsOrDefault()") {
		t.Error("keyFillRows is no longer the effective step read before the re-linker starts")
	}
}

// B5R-5 (review round 1 of 0.29.301): a repository whose link lock another
// link holds for longer than a link takes is skipped for this pass, said at
// WARN, and handed to the pending table, and the pass goes on to the next
// repository: one stuck holder does not stop the re-linker.
func TestARelinkPassSkipsARepositoryWhoseLockIsHeld(t *testing.T) {
	logs := &lockedBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	store := &fakeRelinkStore{fillsComplete: true, owed: []db.OwedAdvisoryStamp{{OwedID: 1, VulnID: "ADV-A"}},
		holders: map[string][]db.RelinkHolder{"ADV-A": {{RepoID: 10, Keys: []string{"npm|a"}}, {RepoID: 11, Keys: []string{"npm|a"}}}}}
	var relinked []int64
	if _, _, err := advisoryRelinkPass(context.Background(), store, func(_ context.Context, repoID int64, _ map[string]bool) (bool, error) {
		relinked = append(relinked, repoID)
		if repoID == 10 {
			return false, fmt.Errorf("re-linking: taking the repository's link lock: repository 10, after 1m0s: %w", db.ErrLinkLockBusy)
		}
		return true, nil
	}, logger, nil, 10, 10); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(relinked, []int64{10, 11}) {
		t.Errorf("re-linked %v, want 10 then 11: a held lock must not stop the pass", relinked)
	}
	if !reflect.DeepEqual(store.failed, map[int64][]string{10: {"npm|a"}}) {
		t.Errorf("pending after the pass: %v, want repository 10 handed to the retry table", store.failed)
	}
	if len(store.deleted) != 1 {
		t.Errorf("owed rows deleted: %v, want the pass's one (the skipped repository is the pending table's now)", store.deleted)
	}
	out := logs.String()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "skipped for this pass") || !strings.Contains(out, "repo_id=10") {
		t.Errorf("the skip was not said at WARN naming repository 10:\n%s", out)
	}
}
