// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A goroutine of the scheduler that panics writes its line before it lets
// go of what its caller waits on. Go runs deferred calls last-in first-out,
// so the release is deferred first and the recover after it. With the two
// the other way round the caller goes on while the line is still being
// written, and a process that exits then loses it.

// heldPanicLine is a log handler that keeps the line of a recovered panic
// back until wentOn is closed or recoverLineHeld has passed, and records
// which. Only a goroutine that released its caller before its panic was
// logged can have wentOn closed while its line is held.
type heldPanicLine struct {
	slog.Handler
	wentOn      <-chan struct{} // closed by the test when the caller has gone on
	wentOnFirst *atomic.Bool    // the caller went on while a recover line was held
	seen        *atomic.Int64   // recover lines that arrived
}

func holdPanicLine(inner slog.Handler, wentOn <-chan struct{}) heldPanicLine {
	return heldPanicLine{Handler: inner, wentOn: wentOn, wentOnFirst: &atomic.Bool{}, seen: &atomic.Int64{}}
}

func (h heldPanicLine) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == historyPanicRecovered {
		h.seen.Add(1)
		select {
		case <-h.wentOn:
			h.wentOnFirst.Store(true)
		case <-time.After(recoverLineHeld):
		}
	}
	return h.Handler.Handle(ctx, r)
}

func (h heldPanicLine) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.Handler = h.Handler.WithAttrs(attrs)
	return h
}

func (h heldPanicLine) WithGroup(name string) slog.Handler {
	h.Handler = h.Handler.WithGroup(name)
	return h
}

// A tracked background goroutine that panics leaves s.background after its
// line is written: the shutdown arm's wait on the background pools cannot
// end, and the process cannot exit, ahead of the line.
func TestATrackedGoroutineLeavesTheBackgroundSetAfterItsPanicIsLogged(t *testing.T) {
	s, log := historySweep()
	waited := make(chan struct{})
	held := holdPanicLine(s.logger.Handler(), waited)
	s.logger = slog.New(held)

	s.goTracked("tracked-pool", func() { panic("the tracked pool panicked") })
	s.background.Wait() // what the shutdown arm does before it closes the pool
	close(waited)
	recs := log.records(t)

	if held.wentOnFirst.Load() {
		t.Errorf("the wait on the background pools returned while the recover line of a tracked goroutine was still being written: it left s.background before its panic was logged")
	}
	if n := held.seen.Load(); n != 1 {
		t.Errorf("%d recover lines had reached the log when the wait returned, want the one of the goroutine that panicked", n)
	}
	panics := recoverLines(recs)
	if len(panics) != 1 {
		t.Fatalf("%d recover lines in the log when the wait returned, want one: %v", len(panics), recs)
	}
	line := panics[0]
	if line["level"] != "ERROR" || line["name"] != "tracked-pool" {
		t.Errorf("the recover line is not the tracked goroutine's ERROR under its own name: %v", line)
	}
	if p, _ := line["panic"].(string); !strings.Contains(p, "the tracked pool panicked") {
		t.Errorf("the recover line lost the panic value: %v", line)
	}
	if stack, _ := line["stack"].(string); stack == "" {
		t.Errorf("the recover line lost its stack: %v", line)
	}
}

// A tracked goroutine that does not panic logs nothing and still leaves
// s.background. Two that panic are each logged under their own name, and
// both lines are there when the wait returns.
func TestTrackedGoroutinesThatPanicAreEachLoggedBeforeTheWaitReturns(t *testing.T) {
	s, log := historySweep()
	ran := make(chan struct{})
	s.goTracked("quiet-pool", func() { close(ran) })
	s.background.Wait()
	<-ran
	if recs := log.records(t); len(recs) != 0 {
		t.Errorf("a tracked goroutine that returned logged %v, want nothing", recs)
	}

	s.goTracked("first-pool", func() { panic("first") })
	s.goTracked("second-pool", func() { panic("second") })
	s.background.Wait()
	panics := recoverLines(log.records(t))
	names := map[any]int{}
	for _, p := range panics {
		names[p["name"]]++
	}
	if len(panics) != 2 || names["first-pool"] != 1 || names["second-pool"] != 1 {
		t.Errorf("recover lines by name %v, want one for each of the two goroutines that panicked", names)
	}
}

// lineObserver runs at when the line of a recovered panic arrives, before
// the line is written.
type lineObserver struct {
	slog.Handler
	at func()
}

func (h lineObserver) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == historyPanicRecovered {
		h.at()
	}
	return h.Handler.Handle(ctx, r)
}

func (h lineObserver) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.Handler = h.Handler.WithAttrs(attrs)
	return h
}

func (h lineObserver) WithGroup(name string) slog.Handler {
	h.Handler = h.Handler.WithGroup(name)
	return h
}

// The weekly rebuild's two flags are still set while the line of a rebuild
// that panicked is written, and both are cleared after it: collection
// claims resume, and a later rebuild can be queued. The attempt's time is
// recorded, as that of a rebuild that failed is, so the hourly check does
// not queue it again the same day (matview_rebuild_panic_test.go). The
// scheduler has no store here, so the rebuild panics at its first read of
// the database.
func TestTheMatviewRebuildFlagsClearAfterItsPanicIsLogged(t *testing.T) {
	if MatviewRebuildActive.Load() {
		t.Fatal("MatviewRebuildActive is set before the test: another test left it")
	}
	t.Cleanup(func() { MatviewRebuildActive.Store(false) })
	s, log := historySweep()
	s.cfg.Workers = 3
	var lines atomic.Int64
	var activeAtLine, pendingAtLine atomic.Bool
	s.logger = slog.New(lineObserver{Handler: s.logger.Handler(), at: func() {
		lines.Add(1)
		activeAtLine.Store(MatviewRebuildActive.Load())
		pendingAtLine.Store(s.matviewPending.Load())
	}})
	s.matviewPending.Store(true)

	s.maybeStartMatviewRebuild(context.Background(), make(chan struct{}, 3))

	deadline := time.Now().Add(10 * time.Second)
	for lines.Load() == 0 || MatviewRebuildActive.Load() {
		if time.Now().After(deadline) {
			t.Fatalf("the rebuild did not panic and clear its flag in 10s (recover lines %d, MatviewRebuildActive %v): the rebuild no longer panics without a store, or it was never started", lines.Load(), MatviewRebuildActive.Load())
		}
		time.Sleep(time.Millisecond)
	}
	if n := lines.Load(); n != 1 {
		t.Fatalf("%d recover lines, want the one of the rebuild that panicked", n)
	}
	if !activeAtLine.Load() || !pendingAtLine.Load() {
		t.Errorf("when the rebuild's panic was logged MatviewRebuildActive was %v and matviewPending %v, want both still set: the flags were cleared before the line was written", activeAtLine.Load(), pendingAtLine.Load())
	}
	if s.matviewPending.Load() {
		t.Errorf("matviewPending is still set after the rebuild panicked: no later rebuild could be queued")
	}
	if s.lastMatviewRebuild().IsZero() {
		t.Errorf("a rebuild that panicked recorded no time for its attempt: the hourly check would queue it again within the hour")
	}
	panics := recoverLines(log.records(t))
	if len(panics) != 1 || panics[0]["name"] != "matview-rebuild" {
		t.Errorf("the recover line is not the rebuild's: %v", panics)
	}
}
