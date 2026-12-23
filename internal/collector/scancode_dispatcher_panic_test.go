// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// The scancode worker's dispatcher is recovered when it panics, and the
// worker goes on to its last steps only after the panic's line is written.
// Go runs deferred calls last-in first-out: with the recover deferred
// first, the channel the worker waits on was closed before the line was
// written, and the worker reported its end ahead of it.
//
// A panic in one pass of the dispatcher is recovered in the pass and ends
// nothing (scancode_panic_outcome_test.go). The order is tested here on
// what is left: a dispatcher ended by a panic its pass could not recover.

const panicRecoveredLine = "goroutine panic recovered (safego)"

// panicLineHeld is how long heldPanicLog keeps a recover line back. A
// worker that is free to go on logs its next line in well under a
// millisecond; one that waits for the dispatcher never logs it in that
// time, so a test waits this long once.
const panicLineHeld = 100 * time.Millisecond

// heldPanicLog is a log handler that records every line in the order it is
// written. It keeps the line of a recovered panic back until a line that
// starts with wentOn arrives or panicLineHeld has passed, and records
// which. Only a goroutine that released its caller before its panic was
// logged can have the caller's line arrive while its own is held.
type heldPanicLog struct {
	wentOn      string        // the first words of the caller's next line
	arrived     chan struct{} // closed when that line arrives
	once        sync.Once
	wentOnFirst atomic.Bool // it arrived while a recover line was held

	mu     sync.Mutex
	lines  []string            // every message, in the order written
	panics []map[string]string // the name and panic of each recover line
}

func newHeldPanicLog(wentOn string) *heldPanicLog {
	return &heldPanicLog{wentOn: wentOn, arrived: make(chan struct{})}
}

func (h *heldPanicLog) Enabled(context.Context, slog.Level) bool { return true }

func (h *heldPanicLog) Handle(_ context.Context, r slog.Record) error {
	switch {
	case r.Message == panicRecoveredLine:
		select {
		case <-h.arrived:
			h.wentOnFirst.Store(true)
		case <-time.After(panicLineHeld):
		}
	case strings.HasPrefix(r.Message, h.wentOn):
		h.once.Do(func() { close(h.arrived) })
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

// indexOfLine is the position of the first message that starts with
// prefix, or -1.
func indexOfLine(lines []string, prefix string) int {
	for i, l := range lines {
		if strings.HasPrefix(l, prefix) {
			return i
		}
	}
	return -1
}

// claimPanics is a scancode store whose claim panics.
type claimPanics struct{ *fakeScancodeStore }

func (claimPanics) ClaimNextScancodeRepo(context.Context, time.Duration, time.Duration) (*db.ScancodeJob, error) {
	panic("the claim panicked")
}

// scancodeToolStubs puts a healthy scancode and a pipx that refuses on a
// private PATH, under a HOME with no scancode install, so a worker's Run
// finds a toolchain and touches nothing of the machine's own.
func scancodeToolStubs(t *testing.T) {
	t.Helper()
	healthyScancodeStub(t, filepath.Join(t.TempDir(), "env.txt"))
	binDir, _, _ := strings.Cut(os.Getenv("PATH"), ":")
	if _, err := os.Stat(filepath.Join(binDir, "scancode")); err != nil {
		t.Fatalf("the scancode stub is not in the first PATH directory %q: %v", binDir, err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "pipx"), []byte("#!/bin/sh\nexit 1\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", t.TempDir())
}

// panicsOnThePassLine is a log handler that panics when the line of a
// panic recovered in a pass of the dispatcher is written, and writes every
// other line. The pass's own recover cannot recover that panic. The
// dispatcher logs a pass's panic through a logger that carries the unit
// "dispatch pass".
type panicsOnThePassLine struct {
	slog.Handler
	ofPass bool // this handler is the one of the pass's logger
}

const logHandlerPanic = "the log handler panicked"

func (h panicsOnThePassLine) Handle(ctx context.Context, r slog.Record) error {
	if h.ofPass && r.Message == panicRecoveredLine {
		panic(logHandlerPanic)
	}
	return h.Handler.Handle(ctx, r)
}

func (h panicsOnThePassLine) WithAttrs(attrs []slog.Attr) slog.Handler {
	for _, a := range attrs {
		if a.Key == "unit" && a.Value.String() == "dispatch pass" {
			h.ofPass = true
		}
	}
	h.Handler = h.Handler.WithAttrs(attrs)
	return h
}

func (h panicsOnThePassLine) WithGroup(n string) slog.Handler {
	h.Handler = h.Handler.WithGroup(n)
	return h
}

// scancodeRunnersWaiting is how many scancode runner goroutines this
// process has, read from a dump of its goroutines.
func scancodeRunnersWaiting() int {
	buf := make([]byte, 8<<20)
	return strings.Count(string(buf[:runtime.Stack(buf, true)]), "(*ScancodeWorker).runner(")
}

// A dispatcher that a panic ends takes the worker's claims with it. The
// worker says so at ERROR after the panic's line, and does not report a
// clean stop. Its context is live, so no scan was killed: the clone
// directory of a scan in flight is left alone. Its runners end with it:
// they wait on a channel that only the dispatcher closes.
func TestTheScancodeWorkerGoesOnAfterItsDispatcherPanicIsLogged(t *testing.T) {
	scancodeToolStubs(t)
	runnersBefore := scancodeRunnersWaiting()
	log := newHeldPanicLog(scancodeEndedByPanicLine)
	store := &fakeScancodeStore{}
	cloneDir := t.TempDir()
	clone := plantedClone(t, cloneDir, 123)
	// The claim panics in every pass. The first pass recovers it, and the
	// handler panics on that pass's line: the panic that ends the
	// dispatcher.
	w := NewScancodeWorker(lockedRows{claimPanics{store}, 123}, slog.New(panicsOnThePassLine{Handler: log}), ScancodeWorkerOptions{CloneDir: cloneDir})

	// The context stays live: the dispatcher ends by its panic, not by a
	// stop. It is cancelled at the end for the worker's background loops.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		w.Run(ctx)
	}()
	select {
	case <-returned:
	case <-time.After(60 * time.Second):
		t.Fatal("Run did not return in 60s after a panic ended its dispatcher")
	}

	if log.wentOnFirst.Load() {
		t.Errorf("the worker reported its end while the recover line of its dispatcher was still being written: the dispatcher released the worker before its panic was logged")
	}
	lines, panics := log.written()
	if len(panics) != 1 {
		t.Fatalf("%d recover lines when Run returned, want one: %q", len(panics), lines)
	}
	if p := panics[0]; p["level"] != "ERROR" || p["name"] != "scancode-dispatcher" || !strings.Contains(p["panic"], logHandlerPanic) || p["stack"] == "" {
		t.Errorf("the recover line is not the dispatcher's ERROR with the panic that ended it and its stack: %v", p)
	}
	at, after := indexOfLine(lines, panicRecoveredLine), indexOfLine(lines, scancodeEndedByPanicLine)
	if after < 0 {
		t.Fatalf("the worker did not log %q after a panic ended its dispatcher: %q", scancodeEndedByPanicLine, lines)
	}
	if at > after {
		t.Errorf("the recover line is line %d and the worker's own line is line %d, want the recover line first: %q", at, after, lines)
	}
	if i := indexOfLine(lines, scancodeStoppedCleanlyLine); i >= 0 {
		t.Errorf("the worker reported a clean stop (line %d) after a panic ended its dispatcher: %q", i, lines)
	}

	// The worker's Run has ended and the scheduler's wait on its
	// bookkeeping is released. Nothing was claimed, so the only write is
	// the start's recovery of the lock the store listed.
	select {
	case <-w.BookkeepingDone():
	default:
		t.Errorf("BookkeepingDone is still open after Run returned")
	}
	if got, want := writesOf(store), (scancodeWrites{Cleared: []int64{123}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes after a panic ended the dispatcher on its first claim: %+v, want %+v", got, want)
	}
	// The stop's sweep removes every clone directory, the ones in use
	// included. On a live context it must not run.
	if _, err := os.Stat(clone); err != nil {
		t.Errorf("the clone directory of a scan in flight was removed while the worker's context was live: %v", err)
	}
	// The runners have ended: the channel they wait on was closed although
	// the dispatcher ended by a panic.
	deadline := time.Now().Add(10 * time.Second)
	for scancodeRunnersWaiting() > runnersBefore {
		if time.Now().After(deadline) {
			t.Fatalf("%d runners of the worker are still waiting for jobs 10s after a panic ended its dispatcher (%d runner goroutines before the test): the jobs channel was not closed", scancodeRunnersWaiting()-runnersBefore, runnersBefore)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
