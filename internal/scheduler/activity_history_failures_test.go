// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/platform/github"
)

// The history sweep counts, per contributor, the fetches that failed in a
// row, and shows the count in its log. These tests drive one tick with a
// fake store and a fake fetcher and read the log records the tick wrote.
// The count is shown and never acted on: the tick claims, fetches and stamps
// exactly as it did before the count.

// fakeHistoryStore stands in for the store's history methods. It keeps a
// failure count per contributor the way the column does: a failure stamp
// adds one and answers the new count, a done stamp sets it to 0, and a
// failure stamp for an id no row has answers 0.
type fakeHistoryStore struct {
	mu       sync.Mutex
	claim    []db.ActivityCheckContributor
	failures map[string]int   // the stored count, per contributor id
	gone     map[string]bool  // ids no row has
	stampErr map[string]error // MarkHistoryFetchFailed's error, per id
	markErr  map[string]error // MarkHistoryBackfilled's error, per id
	storeErr map[string]error // StoreContributorActivityHistory's error, per id

	claims               []string // "limit cooldown" of each claim
	failed, marked, kept []string // ids, in the order the stamps arrived
}

func (f *fakeHistoryStore) GetContributorsForHistoryBackfill(_ context.Context, limit int, cooldown time.Duration) ([]db.ActivityCheckContributor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claims = append(f.claims, fmt.Sprintf("%d %s", limit, cooldown))
	if len(f.claim) > limit {
		return f.claim[:limit], nil
	}
	return f.claim, nil
}

func (f *fakeHistoryStore) StoreContributorActivityHistory(_ context.Context, id string, _ []model.ContributorDayActivity, _ []model.ContributorDayTotal) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.storeErr[id]; err != nil {
		return err
	}
	f.kept = append(f.kept, id)
	delete(f.failures, id)
	return nil
}

func (f *fakeHistoryStore) MarkHistoryBackfilled(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.markErr[id]; err != nil {
		return err
	}
	f.marked = append(f.marked, id)
	delete(f.failures, id)
	return nil
}

func (f *fakeHistoryStore) MarkHistoryFetchFailed(_ context.Context, id string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.stampErr[id]; err != nil {
		return 0, err
	}
	f.failed = append(f.failed, id)
	if f.gone[id] {
		return 0, nil
	}
	if f.failures == nil {
		f.failures = map[string]int{}
	}
	f.failures[id]++
	return f.failures[id], nil
}

// fakeHistoryFetcher answers per login. A login with no entry has one
// contribution year and a history that fetches.
type fakeHistoryFetcher struct {
	mu      sync.Mutex
	metaErr map[string]error
	dayErr  map[string]error
	noYears map[string]bool // the account has no contribution years
	panics  map[string]bool // the meta fetch panics
	asked   []string        // logins, in the order the meta fetch was asked
}

func (f *fakeHistoryFetcher) FetchContributorHistoryMeta(_ context.Context, login string) (time.Time, []int, error) {
	f.mu.Lock()
	f.asked = append(f.asked, login)
	f.mu.Unlock()
	if f.panics[login] {
		panic("the fetcher panicked for " + login)
	}
	if err := f.metaErr[login]; err != nil {
		return time.Time{}, nil, err
	}
	now := time.Now().UTC()
	if f.noYears[login] {
		return now.AddDate(-1, 0, 0), nil, nil
	}
	return now.AddDate(-1, 0, 0), []int{now.Year()}, nil
}

func (f *fakeHistoryFetcher) FetchContributorDailyHistory(_ context.Context, login string, _ []github.HistoryWindow) ([]model.ContributorDayActivity, []model.ContributorDayTotal, error) {
	if err := f.dayErr[login]; err != nil {
		return nil, nil, err
	}
	return []model.ContributorDayActivity{{Day: "2026-03-05", RepoFullName: "aveloxis/aveloxis", Commits: 1}}, nil, nil
}

// historyLog collects what a tick logs, one JSON record a line.
type historyLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *historyLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// records returns the records logged since the last call.
func (l *historyLog) records(t *testing.T) []map[string]any {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(l.buf.String()), "\n") {
		if line == "" {
			continue
		}
		rec := map[string]any{}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		out = append(out, rec)
	}
	l.buf.Reset()
	return out
}

// historySweep is a Scheduler that can run a history tick, and its log.
func historySweep() (*Scheduler, *historyLog) {
	log := &historyLog{}
	return &Scheduler{
		logger: slog.New(slog.NewJSONHandler(log, &slog.HandlerOptions{Level: slog.LevelInfo})),
		cfg:    Config{Collection: &config.CollectionConfig{}},
	}, log
}

func contributors(logins ...string) []db.ActivityCheckContributor {
	var out []db.ActivityCheckContributor
	for _, l := range logins {
		out = append(out, db.ActivityCheckContributor{ID: "id-" + l, Login: l})
	}
	return out
}

// warnsFor returns the WARN records that name login.
func warnsFor(recs []map[string]any, login string) []map[string]any {
	var out []map[string]any
	for _, r := range recs {
		if r["level"] == "WARN" && r["login"] == login {
			out = append(out, r)
		}
	}
	return out
}

// summaryOf returns the tick's one summary record.
func summaryOf(t *testing.T, recs []map[string]any, msg string) map[string]any {
	t.Helper()
	var out []map[string]any
	for _, r := range recs {
		if r["msg"] == msg {
			out = append(out, r)
		}
	}
	if len(out) != 1 {
		t.Fatalf("%d records %q, want 1 in %v", len(out), msg, recs)
	}
	return out[0]
}

// wantNumbers fails unless rec carries each key with its number.
func wantNumbers(t *testing.T, what string, rec map[string]any, want map[string]float64) {
	t.Helper()
	for key, n := range want {
		if got, ok := rec[key].(float64); !ok || got != n {
			t.Errorf("%s: %s=%v, want %v (record %v)", what, key, rec[key], n, rec)
		}
	}
}

const historyCycleComplete = "activity history cycle complete"

var errHistoryTransient = fmt.Errorf("contributor history: %w", platform.ErrTransient)

// The WARN of a failed contributor carries how many fetches in a row have
// now failed for it, as the store answered after counting this one, and the
// tick's summary says how many of its failures were repeats and the highest
// count it saw.
func TestAFailedHistoryFetchLogsItsConsecutiveCount(t *testing.T) {
	s, log := historySweep()
	store := &fakeHistoryStore{
		claim:    contributors("fails-again", "fails-first", "fetches"),
		failures: map[string]int{"id-fails-again": 4},
	}
	fetcher := &fakeHistoryFetcher{
		metaErr: map[string]error{"fails-again": errHistoryTransient},
		dayErr:  map[string]error{"fails-first": errHistoryTransient},
	}
	s.activityHistoryTick(context.Background(), store, fetcher)
	recs := log.records(t)

	again := warnsFor(recs, "fails-again")
	if len(again) != 1 || again[0]["msg"] != "activity history: meta fetch failed — will retry on next claim" {
		t.Fatalf("the contributor that failed again has WARNs %v, want the one meta-fetch line", again)
	}
	wantNumbers(t, "a fifth failure in a row", again[0], map[string]float64{"consecutive_failures": 5})
	if again[0]["error"] == nil {
		t.Errorf("the line lost its error: %v", again[0])
	}

	first := warnsFor(recs, "fails-first")
	if len(first) != 1 || first[0]["msg"] != "activity history: fetch failed — will retry on next claim" {
		t.Fatalf("the contributor that failed for the first time has WARNs %v, want the one fetch line", first)
	}
	wantNumbers(t, "a first failure", first[0], map[string]float64{"consecutive_failures": 1})
	if n, ok := first[0]["windows"].(float64); !ok || n < 1 {
		t.Errorf("the fetch line lost its window count: %v", first[0])
	}

	if w := warnsFor(recs, "fetches"); len(w) != 0 {
		t.Errorf("a contributor whose history was stored has WARNs: %v", w)
	}
	wantNumbers(t, "the summary", summaryOf(t, recs, historyCycleComplete), map[string]float64{
		"claimed": 3, "stored": 1, "marked_no_data": 0, "failed": 2, "failed_repeat": 1, "max_consecutive_failures": 5,
	})

	// The tick wrote what it wrote before the count: one failure stamp for
	// each failed contributor, the history of the one that fetched, and no
	// done stamp for a contributor that failed.
	sort.Strings(store.failed)
	if !reflect.DeepEqual(store.failed, []string{"id-fails-again", "id-fails-first"}) || !reflect.DeepEqual(store.kept, []string{"id-fetches"}) || len(store.marked) != 0 {
		t.Errorf("failure stamps %v, histories stored %v, done marks %v; want one failure stamp for each failed contributor, the one history, no mark", store.failed, store.kept, store.marked)
	}
}

// The count runs across ticks and ends at a stored history or at an answer
// that marks the contributor done.
func TestTheHistoryFailureCountRunsAcrossTicks(t *testing.T) {
	s, log := historySweep()
	store := &fakeHistoryStore{claim: contributors("someone")}
	fetcher := &fakeHistoryFetcher{}
	for i, step := range []struct {
		name            string
		metaErr         error
		wantCount       float64 // on the contributor's WARN; 0: no WARN
		wantFailed      float64
		wantRepeat      float64
		wantHighest     float64
		wantMarkedTotal int
	}{
		{"a first failure", errHistoryTransient, 1, 1, 0, 1, 0},
		{"a second in a row", errHistoryTransient, 2, 1, 1, 2, 0},
		{"a third in a row", errHistoryTransient, 3, 1, 1, 3, 0},
		{"a stored history", nil, 0, 0, 0, 0, 0},
		{"the first failure after it", errHistoryTransient, 1, 1, 0, 1, 0},
		{"a second", errHistoryTransient, 2, 1, 1, 2, 0},
		{"the account is gone: marked done, not a failure", fmt.Errorf("user: %w", platform.ErrNotFound), 0, 0, 0, 0, 1},
		{"the first failure after the mark", errHistoryTransient, 1, 1, 0, 1, 1},
	} {
		fetcher.metaErr = map[string]error{"someone": step.metaErr}
		s.activityHistoryTick(context.Background(), store, fetcher)
		recs := log.records(t)
		warns := warnsFor(recs, "someone")
		switch {
		case step.wantCount == 0 && len(warns) != 0:
			t.Errorf("tick %d (%s): WARNs %v, want none", i+1, step.name, warns)
		case step.wantCount > 0 && len(warns) != 1:
			t.Fatalf("tick %d (%s): %d WARNs, want 1: %v", i+1, step.name, len(warns), warns)
		case step.wantCount > 0:
			wantNumbers(t, fmt.Sprintf("tick %d (%s)", i+1, step.name), warns[0], map[string]float64{"consecutive_failures": step.wantCount})
		}
		wantNumbers(t, fmt.Sprintf("tick %d (%s), the summary", i+1, step.name), summaryOf(t, recs, historyCycleComplete), map[string]float64{
			"failed": step.wantFailed, "failed_repeat": step.wantRepeat, "max_consecutive_failures": step.wantHighest,
		})
		if len(store.marked) != step.wantMarkedTotal {
			t.Errorf("tick %d (%s): %d done marks so far, want %d", i+1, step.name, len(store.marked), step.wantMarkedTotal)
		}
	}
}

// Every way a contributor fails is stamped once, counted once and logged on
// one line that carries the count. A panic has no line of its own (the
// recover reports it), and is stamped and counted all the same.
func TestEveryHistoryFailureIsStampedCountedAndLoggedOnce(t *testing.T) {
	storeDown := fmt.Errorf("history stamp: %w", io.ErrUnexpectedEOF)
	for _, tc := range []struct {
		name    string
		fetcher *fakeHistoryFetcher
		store   *fakeHistoryStore
		wantMsg string // "": no WARN names the contributor
	}{
		{name: "the meta fetch fails",
			fetcher: &fakeHistoryFetcher{metaErr: map[string]error{"someone": errHistoryTransient}},
			wantMsg: "activity history: meta fetch failed — will retry on next claim"},
		{name: "the account is gone and the done mark fails",
			fetcher: &fakeHistoryFetcher{metaErr: map[string]error{"someone": fmt.Errorf("user: %w", platform.ErrNotFound)}},
			store:   &fakeHistoryStore{markErr: map[string]error{"id-someone": storeDown}},
			wantMsg: "activity history: mark-only stamp failed — contributor will be re-claimed"},
		{name: "no contribution years and the done mark fails",
			fetcher: &fakeHistoryFetcher{noYears: map[string]bool{"someone": true}},
			store:   &fakeHistoryStore{markErr: map[string]error{"id-someone": storeDown}},
			wantMsg: "activity history: zero-years stamp failed — contributor will be re-claimed"},
		{name: "the history fetch fails",
			fetcher: &fakeHistoryFetcher{dayErr: map[string]error{"someone": errHistoryTransient}},
			wantMsg: "activity history: fetch failed — will retry on next claim"},
		{name: "the history cannot be stored",
			store:   &fakeHistoryStore{storeErr: map[string]error{"id-someone": storeDown}},
			wantMsg: "activity history: store failed — will retry on next claim"},
		{name: "the worker panics",
			fetcher: &fakeHistoryFetcher{panics: map[string]bool{"someone": true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, log := historySweep()
			store, fetcher := tc.store, tc.fetcher
			if store == nil {
				store = &fakeHistoryStore{}
			}
			if fetcher == nil {
				fetcher = &fakeHistoryFetcher{}
			}
			store.claim = contributors("someone")
			store.failures = map[string]int{"id-someone": 6}
			s.activityHistoryTick(context.Background(), store, fetcher)
			recs := log.records(t)

			if !reflect.DeepEqual(store.failed, []string{"id-someone"}) {
				t.Errorf("failure stamps %v, want exactly one for the contributor", store.failed)
			}
			if len(store.kept) != 0 || len(store.marked) != 0 {
				t.Errorf("a failed contributor was stamped done: histories %v, marks %v", store.kept, store.marked)
			}
			warns := warnsFor(recs, "someone")
			if tc.wantMsg == "" {
				if len(warns) != 0 {
					t.Errorf("WARNs %v, want none of the sweep's own for a panic", warns)
				}
			} else if len(warns) != 1 || warns[0]["msg"] != tc.wantMsg {
				t.Fatalf("WARNs %v, want the one line %q", warns, tc.wantMsg)
			} else {
				wantNumbers(t, "the contributor's line", warns[0], map[string]float64{"consecutive_failures": 7})
				if warns[0]["error"] == nil {
					t.Errorf("the line lost its error: %v", warns[0])
				}
			}
			wantNumbers(t, "the summary", summaryOf(t, recs, historyCycleComplete), map[string]float64{
				"claimed": 1, "stored": 0, "marked_no_data": 0, "failed": 1, "failed_repeat": 1, "max_consecutive_failures": 7,
			})
		})
	}
}

// A shutdown is not a failure, wherever it is seen: nothing is stamped,
// nothing is counted and no WARN is written.
func TestAShutdownIsNotAHistoryFailure(t *testing.T) {
	stopped := fmt.Errorf("history: %w", context.Canceled)
	for _, tc := range []struct {
		name    string
		fetcher *fakeHistoryFetcher
		store   *fakeHistoryStore
	}{
		{name: "in the meta fetch", fetcher: &fakeHistoryFetcher{metaErr: map[string]error{"someone": stopped}}},
		{name: "in the done mark of a gone account",
			fetcher: &fakeHistoryFetcher{metaErr: map[string]error{"someone": fmt.Errorf("user: %w", platform.ErrNotFound)}},
			store:   &fakeHistoryStore{markErr: map[string]error{"id-someone": stopped}}},
		{name: "in the done mark of an account with no years",
			fetcher: &fakeHistoryFetcher{noYears: map[string]bool{"someone": true}},
			store:   &fakeHistoryStore{markErr: map[string]error{"id-someone": stopped}}},
		{name: "in the history fetch", fetcher: &fakeHistoryFetcher{dayErr: map[string]error{"someone": stopped}}},
		{name: "in the store", store: &fakeHistoryStore{storeErr: map[string]error{"id-someone": stopped}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, log := historySweep()
			store, fetcher := tc.store, tc.fetcher
			if store == nil {
				store = &fakeHistoryStore{}
			}
			if fetcher == nil {
				fetcher = &fakeHistoryFetcher{}
			}
			store.claim = contributors("someone")
			store.failures = map[string]int{"id-someone": 6}
			s.activityHistoryTick(context.Background(), store, fetcher)
			recs := log.records(t)
			if len(store.failed) != 0 || store.failures["id-someone"] != 6 {
				t.Errorf("a shutdown was stamped as a failure: stamps %v, count %d (was 6)", store.failed, store.failures["id-someone"])
			}
			for _, r := range recs {
				if r["level"] != "INFO" {
					t.Errorf("a shutdown logged above INFO: %v", r)
				}
			}
			wantNumbers(t, "the summary", summaryOf(t, recs, historyCycleComplete), map[string]float64{
				"failed": 0, "failed_repeat": 0, "max_consecutive_failures": 0,
			})
		})
	}

	// A real failure whose failure stamp meets the shutdown: the failure is
	// logged as before, without a count (none was written), and the stamp's
	// cancellation is not reported as an error.
	t.Run("in the failure stamp", func(t *testing.T) {
		s, log := historySweep()
		store := &fakeHistoryStore{claim: contributors("someone"), stampErr: map[string]error{"id-someone": stopped}}
		fetcher := &fakeHistoryFetcher{dayErr: map[string]error{"someone": errHistoryTransient}}
		s.activityHistoryTick(context.Background(), store, fetcher)
		recs := log.records(t)
		warns := warnsFor(recs, "someone")
		if len(warns) != 1 || warns[0]["msg"] != "activity history: fetch failed — will retry on next claim" {
			t.Fatalf("WARNs %v, want only the fetch failure", warns)
		}
		if _, has := warns[0]["consecutive_failures"]; has {
			t.Errorf("the line carries a count no statement wrote: %v", warns[0])
		}
		wantNumbers(t, "the summary", summaryOf(t, recs, historyCycleComplete), map[string]float64{
			"failed": 1, "failed_repeat": 0, "max_consecutive_failures": 0,
		})
	})

	// The tick itself stopped: its summary says so, with the same counters.
	t.Run("the tick is cancelled", func(t *testing.T) {
		s, log := historySweep()
		ctx, cancel := context.WithCancel(context.Background())
		store := &fakeHistoryStore{claim: contributors("someone", "another")}
		fetcher := &cancellingFetcher{cancel: cancel}
		s.activityHistoryTick(ctx, store, fetcher)
		recs := log.records(t)
		if len(store.failed) != 0 {
			t.Errorf("a cancelled tick stamped failures: %v", store.failed)
		}
		wantNumbers(t, "the shutdown summary", summaryOf(t, recs, "activity history cycle stopped by shutdown"), map[string]float64{
			"failed": 0, "failed_repeat": 0, "max_consecutive_failures": 0,
		})
		for _, r := range recs {
			if r["msg"] == historyCycleComplete {
				t.Errorf("a cancelled tick logged a complete cycle: %v", r)
			}
		}
	})
}

// cancellingFetcher cancels the tick's context from the first meta fetch and
// answers with the cancellation.
type cancellingFetcher struct{ cancel context.CancelFunc }

func (f *cancellingFetcher) FetchContributorHistoryMeta(ctx context.Context, _ string) (time.Time, []int, error) {
	f.cancel()
	return time.Time{}, nil, ctx.Err()
}

func (f *cancellingFetcher) FetchContributorDailyHistory(ctx context.Context, _ string, _ []github.HistoryWindow) ([]model.ContributorDayActivity, []model.ContributorDayTotal, error) {
	return nil, nil, ctx.Err()
}

// When the failure stamp itself fails, no count was written: the
// contributor's line carries none, the stamp's failure has its own WARN as
// before, and the summary counts the failure without a repeat.
func TestAFailedFailureStampLeavesTheCountOut(t *testing.T) {
	s, log := historySweep()
	storeDown := fmt.Errorf("history stamp: %w", io.ErrUnexpectedEOF)
	store := &fakeHistoryStore{
		claim:    contributors("someone"),
		failures: map[string]int{"id-someone": 6},
		stampErr: map[string]error{"id-someone": storeDown},
	}
	fetcher := &fakeHistoryFetcher{dayErr: map[string]error{"someone": errHistoryTransient}}
	s.activityHistoryTick(context.Background(), store, fetcher)
	recs := log.records(t)
	warns := warnsFor(recs, "someone")
	if len(warns) != 2 {
		t.Fatalf("%d WARNs, want the fetch failure and the stamp failure: %v", len(warns), warns)
	}
	byMsg := map[string]map[string]any{}
	for _, w := range warns {
		byMsg[w["msg"].(string)] = w
	}
	fetch, ok := byMsg["activity history: fetch failed — will retry on next claim"]
	if !ok {
		t.Fatalf("the fetch failure is not logged: %v", warns)
	}
	if _, has := fetch["consecutive_failures"]; has {
		t.Errorf("the line carries a count no statement wrote: %v", fetch)
	}
	stamp, ok := byMsg["activity history: failure stamp failed — contributor stays at the claim head"]
	if !ok || stamp["error"] == nil {
		t.Errorf("the stamp's failure is not logged with its error: %v", warns)
	}
	wantNumbers(t, "the summary", summaryOf(t, recs, historyCycleComplete), map[string]float64{
		"failed": 1, "failed_repeat": 0, "max_consecutive_failures": 0,
	})
}

// A failure stamp that found no row (the store answers 0) wrote no count:
// the line carries none and the summary counts no repeat.
func TestAHistoryFailureWithNoRowCarriesNoCount(t *testing.T) {
	s, log := historySweep()
	store := &fakeHistoryStore{claim: contributors("someone"), gone: map[string]bool{"id-someone": true}}
	fetcher := &fakeHistoryFetcher{dayErr: map[string]error{"someone": errHistoryTransient}}
	s.activityHistoryTick(context.Background(), store, fetcher)
	recs := log.records(t)
	warns := warnsFor(recs, "someone")
	if len(warns) != 1 {
		t.Fatalf("%d WARNs, want the fetch failure alone: %v", len(warns), warns)
	}
	if _, has := warns[0]["consecutive_failures"]; has {
		t.Errorf("the line carries a count for a row that does not exist: %v", warns[0])
	}
	wantNumbers(t, "the summary", summaryOf(t, recs, historyCycleComplete), map[string]float64{
		"failed": 1, "failed_repeat": 0, "max_consecutive_failures": 0,
	})
}

// The count changes nothing the tick does. It asks the store for one claim
// of the configured size and cooldown, fetches every contributor the claim
// returned once, however often each has failed, and a contributor that
// fails again is stamped failed again and never stamped done.
func TestTheHistoryTickActsTheSameWhateverTheCounts(t *testing.T) {
	s, log := historySweep()
	store := &fakeHistoryStore{
		claim:    contributors("never-failed", "failed-500", "failed-100000", "fails-again"),
		failures: map[string]int{"id-failed-500": 500, "id-failed-100000": 100000, "id-fails-again": 100000},
	}
	fetcher := &fakeHistoryFetcher{dayErr: map[string]error{"fails-again": errHistoryTransient}}
	s.activityHistoryTick(context.Background(), store, fetcher)
	recs := log.records(t)

	c := s.cfg.Collection
	if want := []string{fmt.Sprintf("%d %s", c.ActivityHistoryBatchValue(), c.ActivityHistoryCooldownValue())}; !reflect.DeepEqual(store.claims, want) {
		t.Errorf("claims asked %v, want the one claim of the configured batch and cooldown %v", store.claims, want)
	}
	sort.Strings(fetcher.asked)
	if want := []string{"failed-100000", "failed-500", "fails-again", "never-failed"}; !reflect.DeepEqual(fetcher.asked, want) {
		t.Errorf("fetched %v, want every claimed contributor once: %v", fetcher.asked, want)
	}
	sort.Strings(store.kept)
	if want := []string{"id-failed-100000", "id-failed-500", "id-never-failed"}; !reflect.DeepEqual(store.kept, want) {
		t.Errorf("histories stored for %v, want %v", store.kept, want)
	}
	if !reflect.DeepEqual(store.failed, []string{"id-fails-again"}) || len(store.marked) != 0 {
		t.Errorf("failure stamps %v and done marks %v, want one failure stamp for the contributor that failed and no mark", store.failed, store.marked)
	}
	wantNumbers(t, "the line of the contributor that fails again", warnsFor(recs, "fails-again")[0], map[string]float64{"consecutive_failures": 100001})
	wantNumbers(t, "the summary", summaryOf(t, recs, historyCycleComplete), map[string]float64{
		"claimed": 4, "stored": 3, "failed": 1, "failed_repeat": 1, "max_consecutive_failures": 100001,
	})
}
