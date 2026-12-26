// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"log/slog"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A worker of the history sweep that panics is recovered, stamped as a
// failed fetch and counted. These tests read the line the recover writes:
// it must say whose history the worker was processing, and it must be
// written before the tick ends.

const historyPanicRecovered = "goroutine panic recovered (safego)"

// recoverLines returns the recover lines among the records of a tick.
func recoverLines(recs []map[string]any) (panics []map[string]any) {
	for _, r := range recs {
		if r["msg"] == historyPanicRecovered {
			panics = append(panics, r)
		}
	}
	return panics
}

// The recover line of a worker that panicked carries the login and the id
// of the contributor it was processing. The panic is stamped once, and the
// tick stores the history of every other contributor it claimed. The line is
// there when the tick returns: the records are read once, with no wait.
func TestAHistoryWorkerPanicNamesItsContributor(t *testing.T) {
	s, log := historySweep()
	store := &fakeHistoryStore{claim: contributors("before", "panics", "after")}
	fetcher := &fakeHistoryFetcher{panics: map[string]bool{"panics": true}}
	s.activityHistoryTick(context.Background(), store, fetcher)
	recs := log.records(t)
	panics := recoverLines(recs)

	if len(panics) != 1 {
		t.Fatalf("%d recover lines when the tick returned, want one: %v", len(panics), recs)
	}
	line := panics[0]
	if line["level"] != "ERROR" || line["name"] != "activity-history-worker" {
		t.Errorf("the recover line is not the worker's ERROR: %v", line)
	}
	if line["login"] != "panics" || line["cntrb_id"] != "id-panics" {
		t.Errorf("the recover line has login=%v cntrb_id=%v, want the contributor the worker was processing (panics, id-panics)", line["login"], line["cntrb_id"])
	}
	if p, _ := line["panic"].(string); !strings.Contains(p, "the fetcher panicked for panics") {
		t.Errorf("the recover line lost the panic value: %v", line)
	}
	if stack, _ := line["stack"].(string); stack == "" {
		t.Errorf("the recover line lost its stack: %v", line)
	}

	// What a panic does otherwise is as before: one failure stamp for the
	// contributor, the others fetched and stored, and the summary counts it.
	if !reflect.DeepEqual(store.failed, []string{"id-panics"}) {
		t.Errorf("failure stamps %v, want exactly one, for the contributor whose worker panicked", store.failed)
	}
	sort.Strings(store.kept)
	if !reflect.DeepEqual(store.kept, []string{"id-after", "id-before"}) || len(store.marked) != 0 {
		t.Errorf("histories stored %v, done marks %v; want the two other contributors stored and no mark", store.kept, store.marked)
	}
	sort.Strings(fetcher.asked)
	if !reflect.DeepEqual(fetcher.asked, []string{"after", "before", "panics"}) {
		t.Errorf("fetched %v, want every claimed contributor once", fetcher.asked)
	}
	summary := summaryOf(t, recs, historyCycleComplete)
	wantNumbers(t, "the summary", summary, map[string]float64{
		"claimed": 3, "stored": 2, "marked_no_data": 0, "failed": 1, "failed_repeat": 0, "max_consecutive_failures": 1,
	})

	// The contributor is on the recover line only: the tick's own lines
	// are about the whole tick.
	for _, r := range recs {
		if r["msg"] == historyPanicRecovered {
			continue
		}
		if _, has := r["login"]; has {
			t.Errorf("a line of the tick names a contributor it is not about: %v", r)
		}
		if _, has := r["cntrb_id"]; has {
			t.Errorf("a line of the tick names a contributor it is not about: %v", r)
		}
	}
}

// Each worker's recover line names its own contributor: two workers that
// panic in one tick write two lines, one for each, and each is stamped once.
// Both lines are there when the tick returns.
func TestEachHistoryWorkerPanicNamesItsOwnContributor(t *testing.T) {
	s, log := historySweep()
	store := &fakeHistoryStore{claim: contributors("first-panics", "fetches", "second-panics")}
	fetcher := &fakeHistoryFetcher{panics: map[string]bool{"first-panics": true, "second-panics": true}}
	s.activityHistoryTick(context.Background(), store, fetcher)
	recs := log.records(t)
	panics := recoverLines(recs)

	if len(panics) != 2 {
		t.Fatalf("%d recover lines when the tick returned, want two: %v", len(panics), recs)
	}
	named := map[string]string{} // login -> cntrb_id, as the lines say
	for _, line := range panics {
		login, _ := line["login"].(string)
		id, _ := line["cntrb_id"].(string)
		named[login] = id
		if p, _ := line["panic"].(string); !strings.Contains(p, "the fetcher panicked for "+login) {
			t.Errorf("a recover line names %q and carries another worker's panic: %v", login, line)
		}
	}
	if want := map[string]string{"first-panics": "id-first-panics", "second-panics": "id-second-panics"}; !reflect.DeepEqual(named, want) {
		t.Errorf("the recover lines name %v, want %v", named, want)
	}
	sort.Strings(store.failed)
	if !reflect.DeepEqual(store.failed, []string{"id-first-panics", "id-second-panics"}) || !reflect.DeepEqual(store.kept, []string{"id-fetches"}) {
		t.Errorf("failure stamps %v, histories stored %v; want one stamp for each worker that panicked and the one history", store.failed, store.kept)
	}
	wantNumbers(t, "the summary", summaryOf(t, recs, historyCycleComplete), map[string]float64{
		"claimed": 3, "stored": 1, "failed": 2,
	})
}

// recoverLineHeld is how long heldRecoverLine keeps a recover line back. A
// tick that is free to end writes its summary in well under a millisecond;
// a tick that waits for the worker never writes it in that time, so the test
// below waits this long once.
const recoverLineHeld = 100 * time.Millisecond

// heldRecoverLine is a log handler that keeps the recover line of a worker
// back until the tick's summary line arrives or recoverLineHeld has passed,
// and records which. Only a tick that does not wait for the line to be
// written can get its summary in first.
type heldRecoverLine struct {
	slog.Handler
	summary    chan struct{} // closed when the summary line arrives
	closeOnce  *sync.Once
	summaryWon *atomic.Bool  // the summary arrived while a recover line was held
	seen       *atomic.Int64 // recover lines that arrived
}

func (h heldRecoverLine) Handle(ctx context.Context, r slog.Record) error {
	switch r.Message {
	case historyPanicRecovered:
		h.seen.Add(1)
		select {
		case <-h.summary:
			h.summaryWon.Store(true)
		case <-time.After(recoverLineHeld):
		}
	case historyCycleComplete:
		h.closeOnce.Do(func() { close(h.summary) })
	}
	return h.Handler.Handle(ctx, r)
}

func (h heldRecoverLine) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.Handler = h.Handler.WithAttrs(attrs)
	return h
}

func (h heldRecoverLine) WithGroup(name string) slog.Handler {
	h.Handler = h.Handler.WithGroup(name)
	return h
}

// The tick does not end while the line of a worker that panicked is still
// being written: the worker leaves the pool after its recover has logged. A
// process that exits when the tick returns has the line, and the tick's
// summary comes after it.
func TestAHistoryTickEndsAfterItsWorkerPanicIsLogged(t *testing.T) {
	s, log := historySweep()
	held := heldRecoverLine{
		Handler: s.logger.Handler(), summary: make(chan struct{}), closeOnce: &sync.Once{},
		summaryWon: &atomic.Bool{}, seen: &atomic.Int64{},
	}
	s.logger = slog.New(held)
	store := &fakeHistoryStore{claim: contributors("panics")}
	fetcher := &fakeHistoryFetcher{panics: map[string]bool{"panics": true}}
	s.activityHistoryTick(context.Background(), store, fetcher)
	recs := log.records(t)

	if held.summaryWon.Load() {
		t.Errorf("the tick wrote its summary while the recover line of its worker was still being written: the worker left the pool before its panic was logged")
	}
	if n := held.seen.Load(); n != 1 {
		t.Errorf("%d recover lines had reached the log when the tick returned, want the one of the worker that panicked", n)
	}
	var order []string
	for _, r := range recs {
		if msg, _ := r["msg"].(string); msg == historyPanicRecovered || msg == historyCycleComplete {
			order = append(order, msg)
		}
	}
	if want := []string{historyPanicRecovered, historyCycleComplete}; !reflect.DeepEqual(order, want) {
		t.Errorf("when the tick returned its log held %q, want the recover line and then the summary %q", order, want)
	}
	if !reflect.DeepEqual(store.failed, []string{"id-panics"}) {
		t.Errorf("failure stamps %v, want exactly one, for the contributor whose worker panicked", store.failed)
	}
}

// stampPanics is a history store whose failure stamp panics.
type stampPanics struct{ *fakeHistoryStore }

func (stampPanics) MarkHistoryFetchFailed(context.Context, string) (int, error) {
	panic("the failure stamp panicked")
}

// A panic in the failure stamp of a worker that panicked is recovered too:
// the recover is deferred ahead of everything the worker does but leaving
// the pool. The tick ends, the line names the contributor and is there when
// the tick returns, and the worker is counted as failed.
func TestAHistoryWorkerPanicInItsFailureStampIsRecovered(t *testing.T) {
	s, log := historySweep()
	store := stampPanics{&fakeHistoryStore{claim: contributors("panics", "fetches")}}
	fetcher := &fakeHistoryFetcher{panics: map[string]bool{"panics": true}}
	s.activityHistoryTick(context.Background(), store, fetcher)
	recs := log.records(t)
	panics := recoverLines(recs)

	if len(panics) != 1 {
		t.Fatalf("%d recover lines when the tick returned, want one: %v", len(panics), recs)
	}
	line := panics[0]
	if line["name"] != "activity-history-worker" || line["login"] != "panics" || line["cntrb_id"] != "id-panics" {
		t.Errorf("the recover line is not the worker's, or does not name its contributor: %v", line)
	}
	if p, _ := line["panic"].(string); !strings.Contains(p, "the failure stamp panicked") {
		t.Errorf("the recover line does not carry the panic of the failure stamp: %v", line)
	}
	if !reflect.DeepEqual(store.kept, []string{"id-fetches"}) {
		t.Errorf("histories stored %v, want the other contributor's", store.kept)
	}
	wantNumbers(t, "the summary", summaryOf(t, recs, historyCycleComplete), map[string]float64{
		"claimed": 2, "stored": 1, "failed": 1,
	})
}
