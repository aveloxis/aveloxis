// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package distribution

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// The distribution worker's dispatcher and its runners are recovered when
// they panic, and the worker stops only after the panic's line is written.
// Go runs deferred calls last-in first-out: with the recover deferred
// first, the channels the worker waits on were closed, or the runner's
// answer sent, before the line was written, and the worker logged its stop
// and returned ahead of it.
//
// A panic in one pass of the dispatcher, and a panic in one scan, are
// recovered where they happen and end nothing (worker_panic_outcome_test.go).
// The order is tested here on what is left: a dispatcher ended by a panic
// its pass could not recover, and a scan that panics while the worker stops.

const (
	panicRecoveredLine = "goroutine panic recovered (safego)"
	workerStoppedLine  = "distribution worker stopped"
)

// panicLineHeld is how long heldPanicLog keeps a recover line back. A
// worker that is free to stop logs its stop in well under a millisecond;
// one that waits for the goroutine that panicked never logs it in that
// time, so a test waits this long once.
const panicLineHeld = 100 * time.Millisecond

// heldPanicLog is a log handler that records every line in the order it is
// written. It keeps the line of a recovered panic back until the worker's
// last line arrives or panicLineHeld has passed, and records which. Only a
// goroutine that released the worker before its panic was logged can have
// that line arrive while its own is held. The worker's last line is its
// stop, or the ERROR that a panic ended its dispatcher.
type heldPanicLog struct {
	stopped     chan struct{} // closed when the worker's stop line arrives
	once        sync.Once
	stoppedHeld atomic.Bool // it arrived while a recover line was held

	mu     sync.Mutex
	lines  []string            // every message, in the order written
	panics []map[string]string // the name and panic of each recover line
}

func newHeldPanicLog() *heldPanicLog { return &heldPanicLog{stopped: make(chan struct{})} }

func (h *heldPanicLog) Enabled(context.Context, slog.Level) bool { return true }

func (h *heldPanicLog) Handle(_ context.Context, r slog.Record) error {
	switch r.Message {
	case panicRecoveredLine:
		select {
		case <-h.stopped:
			h.stoppedHeld.Store(true)
		case <-time.After(panicLineHeld):
		}
	case workerStoppedLine, workerEndedByPanicLine:
		h.once.Do(func() { close(h.stopped) })
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lines = append(h.lines, r.Message)
	if r.Message == panicRecoveredLine {
		line := map[string]string{"level": r.Level.String()}
		r.Attrs(func(a slog.Attr) bool {
			line[a.Key] = a.Value.String()
			return true
		})
		h.panics = append(h.panics, line)
	}
	return nil
}

func (h *heldPanicLog) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *heldPanicLog) WithGroup(string) slog.Handler { return h }

// written returns the messages written so far and the recover lines.
func (h *heldPanicLog) written() (lines []string, panics []map[string]string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.lines...), append([]map[string]string(nil), h.panics...)
}

// runUntilStopped runs the worker and fails the test when it has not
// returned in a minute.
func runUntilStopped(t *testing.T, w *Worker, ctx context.Context) {
	t.Helper()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		w.Run(ctx)
	}()
	select {
	case <-returned:
	case <-time.After(time.Minute):
		t.Fatal("the worker's Run did not return in a minute")
	}
}

// wantPanicLineBeforeTheStop checks what the log held when Run returned:
// one recover line, under the goroutine's name and with its panic, ahead of
// the worker's last line.
func wantPanicLineBeforeTheStop(t *testing.T, log *heldPanicLog, name, panicText, lastLine string) {
	t.Helper()
	if log.stoppedHeld.Load() {
		t.Errorf("the worker logged its stop while the recover line of %s was still being written: the goroutine released the worker before its panic was logged", name)
	}
	lines, panics := log.written()
	if len(panics) != 1 {
		t.Fatalf("%d recover lines when Run returned, want one: %q", len(panics), lines)
	}
	if p := panics[0]; p["level"] != "ERROR" || p["name"] != name || !strings.Contains(p["panic"], panicText) || p["stack"] == "" {
		t.Errorf("the recover line is not the ERROR of %s with its panic and stack: %v", name, p)
	}
	at, stop := -1, -1
	for i, l := range lines {
		switch {
		case l == panicRecoveredLine && at < 0:
			at = i
		case l == lastLine && stop < 0:
			stop = i
		}
	}
	if stop < 0 {
		t.Fatalf("the worker did not log %q: %q", lastLine, lines)
	}
	if at > stop {
		t.Errorf("the recover line is line %d and the worker's stop is line %d, want the recover line first: %q", at, stop, lines)
	}
}

// healthPanics is a scanner whose health check panics: the first thing the
// dispatcher asks.
type healthPanics struct{ *fakeScanner }

func (healthPanics) Healthy() bool { panic("the health check panicked") }

// A dispatcher that a panic ends takes the worker with it: its runners end
// and Run returns. The panic's line is written before the worker's last
// line. The dispatcher recovers a panic of its pass, so the panic that
// ends it here is one in that recover: the log handler panics on the line
// of the pass.
func TestTheDistributionWorkerStopsAfterItsDispatcherPanicIsLogged(t *testing.T) {
	log := newHeldPanicLog()
	store := &fakeStore{queue: []*db.DistributionJob{{RepoID: 7, RepoOwner: "o", RepoName: "r"}}}
	scanner := &fakeScanner{}
	handler := panicsOnFirstRecoverLine{Handler: log, seen: &atomic.Int32{}}
	w := NewWorker(WorkerOptions{Store: store, Scanner: healthPanics{scanner}, Workers: 2, Logger: slog.New(handler)})

	// The context stays live: the dispatcher ends by its panic, not by a stop.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runUntilStopped(t, w, ctx)

	wantPanicLineBeforeTheStop(t, log, "distribution-dispatcher", "the log handler panicked", workerEndedByPanicLine)
	// Nothing was claimed or scanned, and nothing was written for the
	// queued repository.
	marks, failures := store.snapshot()
	if n := atomic.LoadInt32(&scanner.calls); n != 0 || len(marks) != 0 || len(failures) != 0 || len(store.queue) != 1 {
		t.Errorf("after the dispatcher panicked before its first claim: %d scans, %d completions, %d failures, %d still queued; want 0, 0, 0 and 1", n, len(marks), len(failures), len(store.queue))
	}
}

// scanPanics is a scanner whose scan stops the worker and then panics, so
// the runner's panic arrives while the worker is shutting down: the case in
// which a line written late is lost with the process.
type scanPanics struct {
	*fakeScanner
	stop context.CancelFunc
}

func (s scanPanics) Scan(context.Context, int64, string, string, string) ([]model.PackageDistribution, []model.DistributionManifest, bool, error) {
	atomic.AddInt32(&s.calls, 1)
	s.stop()
	panic("the scan panicked")
}

// A runner whose scan panics during a stop is counted as ended by the
// worker only after the panic's line is written.
func TestTheDistributionWorkerStopsAfterItsRunnerPanicIsLogged(t *testing.T) {
	log := newHeldPanicLog()
	store := &fakeStore{queue: []*db.DistributionJob{{RepoID: 7, RepoOwner: "o", RepoName: "r"}}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	scanner := scanPanics{fakeScanner: &fakeScanner{}, stop: cancel}
	w := NewWorker(WorkerOptions{Store: store, Scanner: scanner, Workers: 1, Logger: slog.New(log)})

	runUntilStopped(t, w, ctx)

	wantPanicLineBeforeTheStop(t, log, "distribution-runner", "the scan panicked", workerStoppedLine)
	// The scan panicked during a stop, so its claim is released as that of
	// any scan a stop cut short: neither a completion nor a failure is
	// recorded for its repository.
	marks, failures := store.snapshot()
	if n := atomic.LoadInt32(&scanner.calls); n != 1 || len(marks) != 0 || len(failures) != 0 {
		t.Errorf("after the runner's scan panicked: %d scans, %d completions, %d failures; want 1, 0 and 0", n, len(marks), len(failures))
	}
	if got := callsOf(store).Released; len(got) != 1 || got[0] != 7 {
		t.Errorf("claims released after the scan panicked during a stop: %v, want the one of repository 7", got)
	}
}
