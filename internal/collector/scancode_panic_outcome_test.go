// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// What a panic leaves behind in the scancode worker.
//
// A panic in one scan costs that scan a recorded failure and nothing else:
// the failure is written as for any scan that fails, which also clears the
// row's lock, and the runner takes its next job. A panic in one pass of the
// dispatcher costs that pass: the dispatcher rests as after a claim that
// failed and goes on.

// scancodeJSONLog collects log records, one JSON object a line.
type scancodeJSONLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *scancodeJSONLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *scancodeJSONLog) logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// records returns every record logged so far.
func (l *scancodeJSONLog) records(t *testing.T) []map[string]any {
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
	return out
}

// logRecordsWith returns the records whose message starts with prefix.
func logRecordsWith(recs []map[string]any, prefix string) (out []map[string]any) {
	for _, r := range recs {
		if msg, _ := r["msg"].(string); strings.HasPrefix(msg, prefix) {
			out = append(out, r)
		}
	}
	return out
}

// The lines a scancode worker ends with.
const (
	scancodeStoppedCleanlyLine = "scancode worker stopped cleanly"
	scancodeEndedByPanicLine   = "scancode worker ended: its dispatcher panicked outside a pass and cannot go on"
)

// generatedContent is a language breakdown the worker skips without a
// clone: the skip stamp is the one store write of such a job.
func generatedContent() map[string]int64 { return map[string]int64{"HTML": 6 << 30} }

// skipPanics is a scancode store whose skip stamp panics for one
// repository.
type skipPanics struct {
	*fakeScancodeStore
	repoID int64
}

const skipStampPanic = "the skip stamp panicked"

func (s skipPanics) MarkScancodeSkipped(ctx context.Context, repoID int64, reason string) error {
	if repoID == s.repoID {
		panic(skipStampPanic)
	}
	return s.fakeScancodeStore.MarkScancodeSkipped(ctx, repoID, reason)
}

// scancodeWrites is what a worker asked its store to write, in a form two
// runs can be compared by.
type scancodeWrites struct {
	Failed, Cleared, Completed, Skipped, TimedOut []int64
}

func writesOf(f *fakeScancodeStore) scancodeWrites {
	got := f.snapshot()
	return scancodeWrites{Failed: got.failures, Cleared: got.cleared, Completed: got.completed, Skipped: got.skipped, TimedOut: got.timeouts}
}

// runOneContained runs one scan as a runner does and reports a panic that
// came out of it.
func runOneContained(w *ScancodeWorker, ctx context.Context, job db.ScancodeJob) (escaped any) {
	defer func() { escaped = recover() }()
	w.bookkeeping.Add(1) // the dispatcher's count, which runOne gives back
	w.runOne(ctx, job)
	return nil
}

// A scan that panics is recorded as a failed scan and the one runner of the
// pool goes on: the repository claimed after it is handled as before. The
// worker then stops cleanly.
func TestAScancodeScanThatPanicsIsAFailedScanAndItsRunnerGoesOn(t *testing.T) {
	scancodeToolStubs(t)
	log := &scancodeJSONLog{}
	store := &fakeScancodeStore{claimJobs: []*db.ScancodeJob{
		{RepoID: 7, RepoOwner: "o", RepoName: "panics", RepoGit: "https://example.org/o/panics", Languages: generatedContent()},
		{RepoID: 8, RepoOwner: "o", RepoName: "skipped", RepoGit: "https://example.org/o/skipped", Languages: generatedContent()},
	}}
	w := NewScancodeWorker(skipPanics{store, 7}, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir(), Workers: 1, StartInterval: 2 * time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		w.Run(ctx)
	}()
	deadline := time.Now().Add(20 * time.Second)
	for len(writesOf(store).Skipped) == 0 {
		if time.Now().After(deadline) {
			cancel()
			<-returned
			t.Fatalf("the repository after the scan that panicked was not handled in 20s: the store was asked %+v", writesOf(store))
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-returned:
	case <-time.After(60 * time.Second):
		t.Fatal("Run did not return 60s after the stop")
	}

	if got, want := writesOf(store), (scancodeWrites{Failed: []int64{7}, Skipped: []int64{8}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes after one scan panicked and the next was handled: %+v, want %+v", got, want)
	}
	recs := log.records(t)
	panics := logRecordsWith(recs, panicRecoveredLine)
	if len(panics) != 1 {
		t.Fatalf("%d recover lines, want the one of the scan that panicked: %v", len(panics), panics)
	}
	p := panics[0]
	if p["level"] != "ERROR" || p["name"] != "scancode-runner" || p["unit"] != "scan" || p["repo_id"] != float64(7) || p["owner"] != "o" || p["repo"] != "panics" {
		t.Errorf("the recover line is not the runner's ERROR for one scan, with its repository: %v", p)
	}
	if text, _ := p["panic"].(string); !strings.Contains(text, skipStampPanic) {
		t.Errorf("the recover line lost the panic value: %v", p)
	}
	if stack, _ := p["stack"].(string); stack == "" {
		t.Errorf("the recover line lost its stack: %v", p)
	}
	if n := len(logRecordsWith(recs, scancodeStoppedCleanlyLine)); n != 1 {
		t.Errorf("%d clean-stop lines after an ordinary stop, want one", n)
	}
	if n := len(logRecordsWith(recs, scancodeEndedByPanicLine)); n != 0 {
		t.Errorf("the worker said a panic ended its dispatcher, and it had not")
	}
}

// A scan that panics asks of the store what a scan that fails asks: one
// failure recorded for the repository, which is the write that also clears
// its lock, and nothing else.
func TestAScancodeScanPanicAsksOfTheStoreWhatAFailedScanAsks(t *testing.T) {
	// A scan that fails: the clone refuses a URL that is not a remote.
	failed := &fakeScancodeStore{}
	w := storeTestWorker(t, failed)
	if escaped := runOneContained(w, context.Background(), db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r", RepoGit: "file:///nowhere"}); escaped != nil {
		t.Fatalf("a scan that fails panicked: %v", escaped)
	}
	byFailure := writesOf(failed)
	if want := (scancodeWrites{Failed: []int64{7}}); !reflect.DeepEqual(byFailure, want) {
		t.Fatalf("a scan that fails asked %+v of the store, want %+v: the ordinary failure path moved", byFailure, want)
	}

	panicked := &fakeScancodeStore{}
	w = storeTestWorker(t, skipPanics{panicked, 7})
	if escaped := runOneContained(w, context.Background(), db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r", RepoGit: "https://example.org/o/r", Languages: generatedContent()}); escaped != nil {
		t.Fatalf("the panic of a scan came out of runOne: %v", escaped)
	}
	if byPanic := writesOf(panicked); !reflect.DeepEqual(byPanic, byFailure) {
		t.Errorf("a scan that panicked asked %+v of the store and a scan that failed %+v, want the same", byPanic, byFailure)
	}
}

// A scan that panics while the worker is stopping is released as a scan the
// stop cut short is: its lock is cleared and no failure is recorded.
func TestAScancodeScanThatPanicsDuringAStopIsReleasedWithoutAStrike(t *testing.T) {
	// The first thing a scan does on a stop is to clear its lock, so the
	// panic is placed there: a store whose lock clear panics once.
	store := &fakeScancodeStore{}
	w := storeTestWorker(t, &clearPanicsOnce{fakeScancodeStore: store})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if escaped := runOneContained(w, ctx, db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r", RepoGit: "https://user:secret@example.org/o/r"}); escaped != nil {
		t.Fatalf("the panic of a scan came out of runOne: %v", escaped)
	}
	if got, want := writesOf(store), (scancodeWrites{Cleared: []int64{7}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes after a scan panicked during a stop: %+v, want %+v", got, want)
	}
}

// clearPanicsOnce is a scancode store whose lock clear panics the first
// time.
type clearPanicsOnce struct {
	*fakeScancodeStore
	asked atomic.Int32
}

func (s *clearPanicsOnce) ClearScancodeLock(ctx context.Context, repoID int64) error {
	if s.asked.Add(1) == 1 {
		panic("the lock clear panicked")
	}
	return s.fakeScancodeStore.ClearScancodeLock(ctx, repoID)
}

// failureWriteHeld is a scancode store whose failure write panics the
// first time. The second time it waits a moment before it writes, and
// notes whether the worker's count of unfinished bookkeeping was given
// back while it waited.
type failureWriteHeld struct {
	*fakeScancodeStore
	asked         atomic.Int32
	countedDone   <-chan struct{}
	doneWhileHeld atomic.Bool
}

func (s *failureWriteHeld) RecordScancodeFailure(ctx context.Context, repoID int64) error {
	if s.asked.Add(1) == 1 {
		panic("the failure write panicked")
	}
	select {
	case <-s.countedDone:
		s.doneWhileHeld.Store(true)
	case <-time.After(panicLineHeld):
	}
	return s.fakeScancodeStore.RecordScancodeFailure(ctx, repoID)
}

// The failure of a scan that panicked is written before the scan's
// bookkeeping is reported as over. A stop waits for that report and then
// closes the database pool, so a write after it could land on a closed
// pool. The panic here comes after the scan's clone directory exists: the
// removal of that directory reports the bookkeeping as over first.
func TestAScancodeScanPanicIsRecordedBeforeItsBookkeepingIsOver(t *testing.T) {
	inner := &fakeScancodeStore{}
	countedDone := make(chan struct{})
	store := &failureWriteHeld{fakeScancodeStore: inner, countedDone: countedDone}
	dir := t.TempDir()
	w := NewScancodeWorker(store, gateTestLogger(), ScancodeWorkerOptions{CloneDir: dir})

	w.bookkeeping.Add(1) // the dispatcher's count
	go func() {
		w.bookkeeping.Wait()
		close(countedDone)
	}()
	var escaped any
	func() {
		defer func() { escaped = recover() }()
		// The clone refuses this URL, and the failure write that follows
		// panics.
		w.runOne(context.Background(), db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r", RepoGit: "file:///nowhere"})
	}()
	if escaped != nil {
		t.Fatalf("the panic of a scan came out of runOne: %v", escaped)
	}

	if store.doneWhileHeld.Load() {
		t.Errorf("the scan's bookkeeping was reported as over while the failure of its panic was still being written")
	}
	if got, want := writesOf(inner), (scancodeWrites{Failed: []int64{7}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes: %+v, want %+v", got, want)
	}
	select {
	case <-countedDone:
	case <-time.After(10 * time.Second):
		t.Errorf("the scan's bookkeeping was never reported as over")
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Errorf("the scan's clone directory was left behind: %d entries", len(entries))
	}
}

// claimFailsOnce is a scancode store that notes when each claim was asked,
// and whose first claim fails: by a panic, or by an error.
type claimFailsOnce struct {
	*fakeScancodeStore
	panics bool

	mu    sync.Mutex
	asked []time.Time
}

func (s *claimFailsOnce) ClaimNextScancodeRepo(ctx context.Context, cadence, stale time.Duration) (*db.ScancodeJob, error) {
	s.mu.Lock()
	s.asked = append(s.asked, time.Now())
	first := len(s.asked) == 1
	s.mu.Unlock()
	if first {
		if s.panics {
			panic("the claim panicked")
		}
		return nil, errors.New("the claim failed")
	}
	return s.fakeScancodeStore.ClaimNextScancodeRepo(ctx, cadence, stale)
}

func (s *claimFailsOnce) gap() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.asked) < 2 {
		return -1
	}
	return s.asked[1].Sub(s.asked[0])
}

// dispatchUntilHandedOver runs the dispatcher until it hands a job over,
// then stops it. It returns the job and a panic that came out of the
// dispatcher.
func dispatchUntilHandedOver(t *testing.T, w *ScancodeWorker) (handed db.ScancodeJob, escaped any) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	jobs := make(chan db.ScancodeJob)
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		defer func() { escaped = recover() }()
		w.dispatcher(ctx, jobs)
	}()
	select {
	case handed = <-jobs:
		w.bookkeeping.Done() // the count a runner would give back
	case <-returned:
		return handed, escaped
	case <-time.After(20 * time.Second):
		t.Error("the dispatcher handed no job over in 20s")
	}
	cancel()
	select {
	case <-returned:
	case <-time.After(20 * time.Second):
		t.Fatal("the dispatcher did not return 20s after the stop")
	}
	return handed, escaped
}

// A pass of the dispatcher that panics does not end it. The dispatcher
// rests as it rests after a claim that failed, claims again, and hands the
// repository that was waiting to a runner.
func TestTheScancodeDispatcherGoesOnAfterAPassThatPanics(t *testing.T) {
	// The rest in production is the five seconds a failed claim has always
	// had; the test shortens it.
	if got := NewScancodeWorker(&fakeScancodeStore{}, gateTestLogger(), ScancodeWorkerOptions{}).claimRetryRest; got != 5*time.Second {
		t.Errorf("a new worker rests %v after a claim that failed, want 5s", got)
	}
	const rest = 60 * time.Millisecond
	run := func(panics bool) (*claimFailsOnce, *scancodeJSONLog, db.ScancodeJob) {
		log := &scancodeJSONLog{}
		store := &claimFailsOnce{panics: panics, fakeScancodeStore: &fakeScancodeStore{claimJobs: []*db.ScancodeJob{{RepoID: 8, RepoOwner: "o", RepoName: "r"}}}}
		w := NewScancodeWorker(store, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})
		w.claimRetryRest = rest
		handed, escaped := dispatchUntilHandedOver(t, w)
		if escaped != nil {
			t.Fatalf("a panic came out of the dispatcher: %v", escaped)
		}
		return store, log, handed
	}

	byError, _, afterError := run(false)
	byPanic, log, afterPanic := run(true)

	if afterError.RepoID != 8 || afterPanic.RepoID != 8 {
		t.Errorf("the job handed over after a claim that failed is %d and after a claim that panicked %d, want repository 8 both times", afterError.RepoID, afterPanic.RepoID)
	}
	for name, s := range map[string]*claimFailsOnce{"a claim that failed": byError, "a claim that panicked": byPanic} {
		if gap := s.gap(); gap < rest {
			t.Errorf("after %s the next claim came %v later, want the rest of %v first", name, gap, rest)
		}
	}
	panics := logRecordsWith(log.records(t), panicRecoveredLine)
	if len(panics) != 1 {
		t.Fatalf("%d recover lines, want the one of the pass that panicked: %v", len(panics), panics)
	}
	if text, _ := panics[0]["panic"].(string); panics[0]["level"] != "ERROR" || panics[0]["name"] != "scancode-dispatcher" || panics[0]["unit"] != "dispatch pass" || !strings.Contains(text, "the claim panicked") {
		t.Errorf("the recover line is not the dispatcher's ERROR for one pass, with its panic: %v", panics[0])
	}
}

// plantedClone makes a clone directory of a scan in the worker's clone
// directory, as a scan in flight has one.
func plantedClone(t *testing.T, cloneDir string, repoID int64) string {
	t.Helper()
	dir := filepath.Join(cloneDir, fmt.Sprintf("repo_%d_1", repoID))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "results.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// lockedRows is a scancode store that lists one repository as locked by a
// scan of this host, so that the sweep at start keeps its clone directory.
type lockedRows struct {
	ScancodeStore
	repoID int64
}

func (s lockedRows) ListLockedScancodeRows(context.Context) ([]db.ScancodeLockedRow, error) {
	return []db.ScancodeLockedRow{{RepoID: s.repoID, RepoOwner: "o", RepoName: "in-flight"}}, nil
}

// An ordinary stop still ends as before: the worker reports a clean stop
// and removes the clone directory of every scan it started or whose lock
// its start cleared, the ones of scans it killed included. (It leaves the
// directory of a scan it did not start and whose lock it left in place.)
func TestTheScancodeWorkerStopsCleanlyAndSweepsItsClones(t *testing.T) {
	scancodeToolStubs(t)
	log := &scancodeJSONLog{}
	cloneDir := t.TempDir()
	clone := plantedClone(t, cloneDir, 123)
	store := &fakeScancodeStore{}
	w := NewScancodeWorker(lockedRows{store, 123}, log.logger(), ScancodeWorkerOptions{CloneDir: cloneDir, StartInterval: 2 * time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		w.Run(ctx)
	}()
	deadline := time.Now().Add(20 * time.Second)
	for store.snapshot().claims == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the worker's dispatcher did not claim in 20s")
		}
		time.Sleep(time.Millisecond)
	}
	if _, err := os.Stat(clone); err != nil {
		t.Fatalf("the clone directory of the scan in flight is gone while the worker runs: %v", err)
	}
	cancel()
	select {
	case <-returned:
	case <-time.After(60 * time.Second):
		t.Fatal("Run did not return 60s after the stop")
	}

	recs := log.records(t)
	if n := len(logRecordsWith(recs, scancodeStoppedCleanlyLine)); n != 1 {
		t.Errorf("%d clean-stop lines after an ordinary stop, want one", n)
	}
	if _, err := os.Stat(clone); !os.IsNotExist(err) {
		t.Errorf("the clone directory is still there after an ordinary stop (%v): the stop's sweep did not run", err)
	}
}

// After the wait for the runners, the worker says what is true. A stop
// that every runner finished is a clean stop, and a stop whose wait ran out
// names the grace that expired. After a panic ended the dispatcher neither
// line is written: the worker did not stop cleanly, and a scan that is
// still running was not cut short by any grace.
func TestWhatTheScancodeWorkerSaysAfterItsBookkeepingWait(t *testing.T) {
	const (
		graceExpired    = "scancode worker shutdown grace expired"
		nothingInFlight = "scancode worker: no scan is in flight after its dispatcher"
		stillInFlight   = "scancode worker: scans are still in flight after its dispatcher"
	)
	for name, tc := range map[string]struct {
		panicked, inFlight bool
		want               string
		level              string
	}{
		"a stop, every runner done":                 {false, false, scancodeStoppedCleanlyLine, "INFO"},
		"a stop, a runner still in its bookkeeping": {false, true, graceExpired, "WARN"},
		"a dispatcher panic, no scan in flight":     {true, false, nothingInFlight, "INFO"},
		"a dispatcher panic, a scan in flight":      {true, true, stillInFlight, "WARN"},
	} {
		t.Run(name, func(t *testing.T) {
			log := &scancodeJSONLog{}
			w := shutdownTestWorker(0, 30*time.Millisecond)
			w.logger = log.logger()
			w.dispatcherPanicked = tc.panicked
			if tc.inFlight {
				w.bookkeeping.Add(1)
				t.Cleanup(w.bookkeeping.Done)
			}
			awaitWithin(t, w, 10*time.Second)

			recs := log.records(t)
			if len(recs) != 1 {
				t.Fatalf("%d lines after the wait, want one: %v", len(recs), recs)
			}
			if msg, _ := recs[0]["msg"].(string); !strings.HasPrefix(msg, tc.want) || recs[0]["level"] != tc.level {
				t.Errorf("the line after the wait is %v, want %s %q", recs[0], tc.level, tc.want)
			}
		})
	}
}
