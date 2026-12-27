// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package distribution

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// What a panic leaves behind in the distribution worker.
//
// A panic in one scan costs that scan a recorded failure and nothing else:
// the scan is recorded as any failed scan is, its claim is closed, and the
// runner takes its next job. A panic in one pass of the dispatcher costs
// that pass: the dispatcher rests as after a claim that failed and goes on.

// jsonLog collects log records, one JSON object a line.
type jsonLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *jsonLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *jsonLog) logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(l, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

// records returns every record logged so far.
func (l *jsonLog) records(t *testing.T) []map[string]any {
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

// withMsg returns the records whose message is msg.
func withMsg(recs []map[string]any, msg string) (out []map[string]any) {
	for _, r := range recs {
		if r["msg"] == msg {
			out = append(out, r)
		}
	}
	return out
}

// scanFails is a scanner that fails the scan of one repository, by a panic
// or by an error, and scans every other repository as fakeScanner does.
type scanFails struct {
	*fakeScanner
	repoID int64
	panics bool
}

const scanFailure = "the scanner met data it cannot read"

func (s scanFails) Scan(ctx context.Context, repoID int64, owner, repo, repoGit string) ([]model.PackageDistribution, []model.DistributionManifest, bool, error) {
	if repoID != s.repoID {
		return s.fakeScanner.Scan(ctx, repoID, owner, repo, repoGit)
	}
	atomic.AddInt32(&s.calls, 1)
	if s.panics {
		panic(scanFailure)
	}
	return nil, nil, false, errors.New(scanFailure)
}

// storeCalls is what a worker asked of its store, in a form two runs can
// be compared by.
type storeCalls struct {
	Completed []int64
	Failed    []int64
	Released  []int64
}

func callsOf(f *fakeStore) storeCalls {
	f.mu.Lock()
	defer f.mu.Unlock()
	var c storeCalls
	for _, m := range f.marks {
		c.Completed = append(c.Completed, m.repoID)
	}
	c.Failed = append(c.Failed, f.failures...)
	c.Released = append(c.Released, f.released...)
	return c
}

// runUntil runs the worker until done reports true, then stops it and
// waits for Run to return. It fails the test when done is not true in ten
// seconds, or Run has not returned five seconds after the stop.
func runUntil(t *testing.T, w *Worker, done func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		w.Run(ctx)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for !done() {
		select {
		case <-returned:
			t.Fatal("the worker's Run returned on a live context before the work was done")
		default:
		}
		if time.Now().After(deadline) {
			cancel()
			<-returned
			t.Fatal("the work was not done in 10s")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker's Run did not return 5s after the stop")
	}
}

func twoJobs() []*db.DistributionJob {
	return []*db.DistributionJob{
		{RepoID: 7, RepoOwner: "o", RepoName: "panics", RepoGit: "https://example.org/o/panics"},
		{RepoID: 8, RepoOwner: "o", RepoName: "scans", RepoGit: "https://example.org/o/scans"},
	}
}

// A scan that panics is recorded as a failed scan, through the store call
// a scan error goes through, and the one runner of the pool goes on to the
// next repository, which is scanned and completed as before.
func TestAScanThatPanicsIsAFailedScanAndItsRunnerGoesOn(t *testing.T) {
	log := &jsonLog{}
	store := &fakeStore{queue: twoJobs()}
	scanner := scanFails{fakeScanner: &fakeScanner{}, repoID: 7, panics: true}
	w := NewWorker(WorkerOptions{Store: store, Scanner: scanner, Workers: 1, Logger: log.logger()})

	runUntil(t, w, func() bool { c := callsOf(store); return len(c.Completed)+len(c.Failed)+len(c.Released) >= 2 })

	want := storeCalls{Completed: []int64{8}, Failed: []int64{7}}
	if got := callsOf(store); !reflect.DeepEqual(got, want) {
		t.Errorf("store calls after one scan panicked and the next was read: %+v, want %+v", got, want)
	}
	recs := log.records(t)
	panics := withMsg(recs, panicRecoveredLine)
	if len(panics) != 1 {
		t.Fatalf("%d recover lines, want the one of the scan that panicked: %v", len(panics), recs)
	}
	p := panics[0]
	if p["level"] != "ERROR" || p["name"] != "distribution-runner" || p["unit"] != "scan" || p["repo_id"] != float64(7) || p["owner"] != "o" || p["repo"] != "panics" {
		t.Errorf("the recover line is not the runner's ERROR for one scan, with its repository: %v", p)
	}
	if text, _ := p["panic"].(string); !strings.Contains(text, scanFailure) {
		t.Errorf("the recover line lost the panic value: %v", p)
	}
	if stack, _ := p["stack"].(string); stack == "" {
		t.Errorf("the recover line lost its stack: %v", p)
	}
	// The failed scan's own line, as for any scan that fails, with the
	// panic as its error.
	failed := withMsg(recs, "distribution scan failed")
	if len(failed) != 1 || failed[0]["repo_id"] != float64(7) {
		t.Fatalf("the failed-scan lines are %v, want one for repository 7", failed)
	}
	if text, _ := failed[0]["error"].(string); !strings.Contains(text, "panicked") || !strings.Contains(text, scanFailure) {
		t.Errorf("the failed-scan line does not carry the panic as its error: %v", failed[0])
	}
}

// A scan that panics and a scan that returns an error ask the same of the
// store: one failure recorded for that repository, nothing completed and
// nothing released, and the next repository completed.
func TestAScanPanicAsksOfTheStoreWhatAScanErrorAsks(t *testing.T) {
	outcome := func(panics bool) storeCalls {
		store := &fakeStore{queue: twoJobs()}
		scanner := scanFails{fakeScanner: &fakeScanner{}, repoID: 7, panics: panics}
		w := NewWorker(WorkerOptions{Store: store, Scanner: scanner, Workers: 1, Logger: (&jsonLog{}).logger()})
		runUntil(t, w, func() bool { c := callsOf(store); return len(c.Completed)+len(c.Failed)+len(c.Released) >= 2 })
		return callsOf(store)
	}
	byError, byPanic := outcome(false), outcome(true)
	if want := (storeCalls{Completed: []int64{8}, Failed: []int64{7}}); !reflect.DeepEqual(byError, want) {
		t.Fatalf("a scan error asked %+v of the store, want %+v: the ordinary failure path moved", byError, want)
	}
	if !reflect.DeepEqual(byPanic, byError) {
		t.Errorf("a scan panic asked %+v of the store and a scan error %+v, want the same", byPanic, byError)
	}
}

// A scan that panics while the worker is stopping is released, as a scan
// that a stop cut short is: no failure is recorded against the repository.
func TestAScanThatPanicsDuringAStopIsReleasedWithoutAStrike(t *testing.T) {
	store := &fakeStore{}
	scanner := scanFails{fakeScanner: &fakeScanner{}, repoID: 42, panics: true}
	w := NewWorker(WorkerOptions{Store: store, Scanner: scanner, Workers: 1, Logger: (&jsonLog{}).logger()})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	w.processJob(ctx, &db.DistributionJob{RepoID: 42, RepoOwner: "o", RepoName: "r"})

	if got, want := callsOf(store), (storeCalls{Released: []int64{42}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store calls after a scan panicked during a stop: %+v, want %+v", got, want)
	}
}

// writePanics is a store whose completion write, or failure write, panics
// for one repository.
type writePanics struct {
	*fakeStore
	repoID        int64
	inCompletion  bool
	inFailure     bool
	releaseErr    error
	releaseCalled atomic.Int32
}

func (s *writePanics) MarkDistributionComplete(ctx context.Context, job *db.DistributionJob,
	d []model.PackageDistribution, m []model.DistributionManifest, complete bool) error {
	if s.inCompletion && job.RepoID == s.repoID {
		panic("the completion write panicked")
	}
	return s.fakeStore.MarkDistributionComplete(ctx, job, d, m, complete)
}

func (s *writePanics) RecordDistributionFailure(ctx context.Context, job *db.DistributionJob) error {
	if s.inFailure && job.RepoID == s.repoID {
		panic("the failure write panicked")
	}
	return s.fakeStore.RecordDistributionFailure(ctx, job)
}

func (s *writePanics) ReleaseDistributionClaim(ctx context.Context, job *db.DistributionJob) error {
	s.releaseCalled.Add(1)
	if err := ctx.Err(); err != nil {
		return err // a release on a context that has ended cannot roll back
	}
	if s.releaseErr != nil {
		return s.releaseErr
	}
	return s.fakeStore.ReleaseDistributionClaim(ctx, job)
}

// A panic in the write that records a scan leaves the claim's transaction
// open, with what the write had begun still in it. It is rolled back with
// nothing recorded, and the runner goes on to the next repository. (A
// completion write that returns an error is recorded as a failed scan: the
// store has undone its writes and kept the claim. After a panic nothing has
// undone them, so the claim cannot be committed.)
func TestAPanicInAScansBookkeepingReleasesItsClaim(t *testing.T) {
	for name, tc := range map[string]struct {
		inCompletion, inFailure bool
		scanErr                 bool
		panicText               string
	}{
		"the completion write panics": {inCompletion: true, panicText: "the completion write panicked"},
		"the failure write panics":    {inFailure: true, scanErr: true, panicText: "the failure write panicked"},
	} {
		t.Run(name, func(t *testing.T) {
			log := &jsonLog{}
			store := &writePanics{fakeStore: &fakeStore{queue: twoJobs()}, repoID: 7, inCompletion: tc.inCompletion, inFailure: tc.inFailure}
			var scanner Scanner = &fakeScanner{}
			if tc.scanErr {
				scanner = scanFails{fakeScanner: &fakeScanner{}, repoID: 7}
			}
			w := NewWorker(WorkerOptions{Store: store, Scanner: scanner, Workers: 1, Logger: log.logger()})

			runUntil(t, w, func() bool { c := callsOf(store.fakeStore); return len(c.Completed)+len(c.Failed)+len(c.Released) >= 2 })

			want := storeCalls{Completed: []int64{8}, Released: []int64{7}}
			if got := callsOf(store.fakeStore); !reflect.DeepEqual(got, want) {
				t.Errorf("store calls: %+v, want %+v", got, want)
			}
			panics := withMsg(log.records(t), panicRecoveredLine)
			if len(panics) != 1 {
				t.Fatalf("%d recover lines, want one: %v", len(panics), panics)
			}
			p := panics[0]
			if text, _ := p["panic"].(string); p["level"] != "ERROR" || p["name"] != "distribution-runner" || p["unit"] != "scan bookkeeping" || p["repo_id"] != float64(7) || !strings.Contains(text, tc.panicText) {
				t.Errorf("the recover line is not the runner's ERROR for a scan's bookkeeping, with its repository and panic: %v", p)
			}
		})
	}
}

// A release that fails after a panic is said, with the repository.
func TestAReleaseThatFailsAfterABookkeepingPanicIsLogged(t *testing.T) {
	log := &jsonLog{}
	store := &writePanics{fakeStore: &fakeStore{}, repoID: 7, inCompletion: true, releaseErr: errors.New("the connection is gone")}
	w := NewWorker(WorkerOptions{Store: store, Scanner: &fakeScanner{}, Workers: 1, Logger: log.logger()})

	w.processJob(context.Background(), &db.DistributionJob{RepoID: 7, RepoOwner: "o", RepoName: "r"})

	if n := store.releaseCalled.Load(); n != 1 {
		t.Fatalf("%d releases asked after the completion write panicked, want one", n)
	}
	var warned []map[string]any
	for _, r := range log.records(t) {
		if r["level"] == "WARN" && r["repo_id"] == float64(7) {
			if text, _ := r["error"].(string); strings.Contains(text, "the connection is gone") {
				warned = append(warned, r)
			}
		}
	}
	if len(warned) != 1 {
		t.Errorf("the release that failed was logged %d times, want one WARN with the repository and the error", len(warned))
	}
}

// claimTimes is a store that notes when each claim was asked, and whose
// claim fails the first time: by a panic, or by an error.
type claimTimes struct {
	*fakeStore
	panics bool

	mu    sync.Mutex
	asked []time.Time
}

func (s *claimTimes) ClaimNextDistributionRepo(ctx context.Context, cadence time.Duration, partial bool) (*db.DistributionJob, error) {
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
	return s.fakeStore.ClaimNextDistributionRepo(ctx, cadence, partial)
}

func (s *claimTimes) gap() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.asked) < 2 {
		return -1
	}
	return s.asked[1].Sub(s.asked[0])
}

// A pass of the dispatcher that panics does not end the worker. The
// dispatcher rests as it rests after a claim that failed, claims again,
// and the repository that was waiting is scanned.
func TestTheDispatcherGoesOnAfterAPassThatPanics(t *testing.T) {
	// The rest in production is the five seconds a failed claim has always
	// had; the test shortens it.
	if got := NewWorker(WorkerOptions{Store: &fakeStore{}, Scanner: &fakeScanner{}}).claimRetryRest; got != 5*time.Second {
		t.Errorf("a new worker rests %v after a claim that failed, want 5s", got)
	}
	const rest = 60 * time.Millisecond
	run := func(panics bool) (*claimTimes, *jsonLog) {
		log := &jsonLog{}
		store := &claimTimes{fakeStore: &fakeStore{queue: twoJobs()[1:]}, panics: panics}
		w := NewWorker(WorkerOptions{Store: store, Scanner: &fakeScanner{}, Workers: 1, Logger: log.logger()})
		w.claimRetryRest = rest
		runUntil(t, w, func() bool { return len(callsOf(store.fakeStore).Completed) == 1 })
		return store, log
	}

	byError, _ := run(false)
	byPanic, log := run(true)

	if got, want := callsOf(byPanic.fakeStore), (storeCalls{Completed: []int64{8}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store calls after the first claim panicked: %+v, want %+v", got, want)
	}
	for name, s := range map[string]*claimTimes{"a claim that failed": byError, "a claim that panicked": byPanic} {
		if gap := s.gap(); gap < rest {
			t.Errorf("after %s the next claim came %v later, want the rest of %v first", name, gap, rest)
		}
	}
	recs := log.records(t)
	panics := withMsg(recs, panicRecoveredLine)
	if len(panics) != 1 {
		t.Fatalf("%d recover lines, want the one of the pass that panicked: %v", len(panics), recs)
	}
	if text, _ := panics[0]["panic"].(string); panics[0]["level"] != "ERROR" || panics[0]["name"] != "distribution-dispatcher" || panics[0]["unit"] != "dispatch pass" || !strings.Contains(text, "the claim panicked") {
		t.Errorf("the recover line is not the dispatcher's ERROR for one pass, with its panic: %v", panics[0])
	}
	if ended := withMsg(recs, workerEndedByPanicLine); len(ended) != 0 {
		t.Errorf("the worker said its dispatcher ended by a panic, and it went on: %v", ended)
	}
	if stopped := withMsg(recs, workerStoppedLine); len(stopped) != 1 {
		t.Errorf("%d stop lines after an ordinary stop, want one", len(stopped))
	}
}

// healthPanicsOnce is a scanner whose health check panics the first time
// it is asked.
type healthPanicsOnce struct {
	*fakeScanner
	asked atomic.Int32
}

func (s *healthPanicsOnce) Healthy() bool {
	if s.asked.Add(1) == 1 {
		panic("the health check panicked")
	}
	return true
}

// The same when the panic is in the first thing a pass asks, the scanner's
// health.
func TestTheDispatcherGoesOnAfterItsHealthCheckPanics(t *testing.T) {
	store := &fakeStore{queue: twoJobs()[1:]}
	scanner := &healthPanicsOnce{fakeScanner: &fakeScanner{}}
	w := NewWorker(WorkerOptions{Store: store, Scanner: scanner, Workers: 1, Logger: (&jsonLog{}).logger()})
	w.claimRetryRest = time.Millisecond

	runUntil(t, w, func() bool { return len(callsOf(store).Completed) == 1 })

	if got, want := callsOf(store), (storeCalls{Completed: []int64{8}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store calls after the first health check panicked: %+v, want %+v", got, want)
	}
}

// panicsOnFirstRecoverLine is a log handler that panics when the first
// line of a recovered panic is written, and writes every other line.
type panicsOnFirstRecoverLine struct {
	slog.Handler
	seen *atomic.Int32
}

func (h panicsOnFirstRecoverLine) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == panicRecoveredLine && h.seen.Add(1) == 1 {
		panic("the log handler panicked")
	}
	return h.Handler.Handle(ctx, r)
}

func (h panicsOnFirstRecoverLine) WithAttrs(a []slog.Attr) slog.Handler {
	h.Handler = h.Handler.WithAttrs(a)
	return h
}

func (h panicsOnFirstRecoverLine) WithGroup(n string) slog.Handler {
	h.Handler = h.Handler.WithGroup(n)
	return h
}

// A panic the dispatcher cannot recover in its pass ends the dispatcher,
// and with it the worker. The worker says so at ERROR, with the panic, and
// does not report an ordinary stop.
func TestTheWorkerSaysItsDispatcherWasEndedByAPanic(t *testing.T) {
	log := &jsonLog{}
	handler := panicsOnFirstRecoverLine{Handler: log.logger().Handler(), seen: &atomic.Int32{}}
	store := &claimTimes{fakeStore: &fakeStore{}, panics: true}
	w := NewWorker(WorkerOptions{Store: store, Scanner: &fakeScanner{}, Workers: 2, Logger: slog.New(handler)})
	w.claimRetryRest = time.Millisecond

	// The context stays live: the dispatcher ends by its panic.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runUntilStopped(t, w, ctx)

	recs := log.records(t)
	ended := withMsg(recs, workerEndedByPanicLine)
	if len(ended) != 1 || ended[0]["level"] != "ERROR" {
		t.Fatalf("the worker's ERROR that its dispatcher ended by a panic: %v, want one; log: %v", ended, recs)
	}
	if text, _ := ended[0]["panic"].(string); !strings.Contains(text, "the log handler panicked") {
		t.Errorf("the ERROR does not carry the panic that ended the dispatcher: %v", ended[0])
	}
	if stopped := withMsg(recs, workerStoppedLine); len(stopped) != 0 {
		t.Errorf("the worker also reported an ordinary stop: %v", stopped)
	}
}

// workerEndedByPanicLine is the worker's last line when a panic ended its
// dispatcher for good.
const workerEndedByPanicLine = "distribution worker ended: its dispatcher panicked outside a pass and cannot go on — no repository is scanned for distribution until the process restarts"
