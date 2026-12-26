// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// lockedBuffer is a bytes.Buffer two goroutines may use: the migration's
// stop line is written from the goroutine that saw the signal.
type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// fakeMigrateSignals puts a context the test cancels in place of migrate's
// signal context: deliver stands for the first Ctrl-C, and released counts
// how often the signal handler was released. No signal is sent to the test
// process.
func fakeMigrateSignals(t *testing.T) (deliver func(), released *atomic.Int32) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	released = new(atomic.Int32)
	old := migrateSignalContext
	migrateSignalContext = func() (context.Context, context.CancelFunc) {
		return ctx, func() {
			released.Add(1)
			cancel()
		}
	}
	t.Cleanup(func() {
		migrateSignalContext = old
		cancel()
	})
	return cancel, released
}

// waitFor polls until ok, for at most five seconds.
func waitFor(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// The first signal cancels the migration's context, releases the signal
// handler at once (so a second signal has its default action and ends the
// process) and prints one line. A migration that ends without a signal
// prints nothing.
func TestStopOnFirstSignalReleasesTheHandlerAndSaysSoOnce(t *testing.T) {
	deliver, released := fakeMigrateSignals(t)
	var terminal lockedBuffer
	ctx, done := stopOnFirstSignal(&terminal)
	if ctx.Err() != nil || released.Load() != 0 || terminal.String() != "" {
		t.Fatalf("before any signal: context error %v, handler released %d times, printed %q; want a live context and nothing else",
			ctx.Err(), released.Load(), terminal.String())
	}

	deliver()
	waitFor(t, "the stop line", func() bool { return terminal.String() != "" })
	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Errorf("after the first signal the context's error is %v; want context.Canceled", ctx.Err())
	}
	// Released while the migration is still unwinding, not when it has
	// ended: done has not been called yet.
	if got := released.Load(); got != 1 {
		t.Errorf("after the first signal the handler was released %d times; want once, at the signal, so a second signal ends the process", got)
	}
	if got, want := terminal.String(), migrateStopNotice+"\n"; got != want {
		t.Errorf("the first signal printed\n%q\nwant\n%q", got, want)
	}

	// done returns only when the watcher has: nothing writes after it.
	done()
	if got, want := terminal.String(), migrateStopNotice+"\n"; got != want {
		t.Errorf("after the migration ended the terminal holds\n%q\nwant the one line only", got)
	}
}

// The handler is released BEFORE the stop line is written, not after. A
// terminal write can block (a pipe nobody reads, a terminal paused with
// Ctrl-S); were the line written first, the handler would still be held
// while it blocks, and a second Ctrl-C could not end the process.
func TestTheHandlerIsReleasedBeforeTheStopLineIsWritten(t *testing.T) {
	deliver, released := fakeMigrateSignals(t)
	terminal := &releasedWhenWritten{released: func() int64 { return int64(released.Load()) }}
	_, done := stopOnFirstSignal(terminal)
	defer done()

	deliver()
	waitFor(t, "the stop line", func() bool { return terminal.wrote.Load() })
	if got := terminal.at.Load(); got != 1 {
		t.Errorf("when the stop line was written the handler had been released %d times; want once, before the write", got)
	}
}

// releasedWhenWritten is a terminal that notes, at its first write, how many
// times the signal handler had been released by then.
type releasedWhenWritten struct {
	released func() int64
	at       atomic.Int64
	wrote    atomic.Bool
}

func (w *releasedWhenWritten) Write(p []byte) (int, error) {
	if !w.wrote.Load() {
		w.at.Store(w.released())
		w.wrote.Store(true)
	}
	return len(p), nil
}

func TestAMigrationThatWasNotStoppedPrintsNoStopLine(t *testing.T) {
	_, released := fakeMigrateSignals(t)
	var terminal lockedBuffer
	ctx, done := stopOnFirstSignal(&terminal)
	// done returns only when the watcher has: nothing writes after it.
	done()
	if got := terminal.String(); got != "" {
		t.Errorf("a migration that ended by itself printed %q; the stop line is for a signal only", got)
	}
	if released.Load() != 1 {
		t.Errorf("the handler was released %d times when the migration ended; want once", released.Load())
	}
	if ctx.Err() == nil {
		t.Error("done must release the context")
	}
}

// A stop that comes just before the migration ends still prints its line,
// once, and the line is on the terminal when done returns. The command exits
// right after done: a line that another goroutine had yet to write then was
// lost, and one whose writing done had just called off would have been (a
// review of PR #273, 2026-12-26). done may be called again.
func TestAStopJustBeforeTheEndIsOnTheTerminalWhenDoneReturns(t *testing.T) {
	check := func(run int, when string, terminal *lockedBuffer, ctx context.Context, done func()) {
		t.Helper()
		// No wait here: what done left on the terminal is what the
		// operator gets.
		if got, want := terminal.String(), migrateStopNotice+"\n"; got != want {
			t.Fatalf("run %d, a stop %s: when done returned the terminal held\n%q\nwant the one stop line\n%q", run, when, got, want)
		}
		done()
		if got, want := terminal.String(), migrateStopNotice+"\n"; got != want {
			t.Fatalf("run %d, a stop %s: a second done left the terminal with\n%q\nwant the one stop line only", run, when, got)
		}
		if ctx.Err() == nil {
			t.Fatalf("run %d, a stop %s: the context is live after the stop", run, when)
		}
	}
	for run := range 300 {
		deliver, _ := fakeMigrateSignals(t)
		var terminal lockedBuffer
		ctx, done := stopOnFirstSignal(&terminal)
		deliver()
		done()
		check(run, "just before the end", &terminal, ctx, done)
	}
	// The signal is already there when the migration starts, and the
	// migration ends at once: the stop and the end are both waiting when
	// they are first looked at, in either order.
	for run := range 300 {
		deliver, _ := fakeMigrateSignals(t)
		var terminal lockedBuffer
		deliver()
		ctx, done := stopOnFirstSignal(&terminal)
		done()
		check(run, "before the start", &terminal, ctx, done)
	}
}

// done waits for a terminal that is slow to take the line, for as long as it
// takes, and the handler is released before the write begins: while the line
// waits (a pipe nobody reads, a terminal paused with Ctrl-S) a second signal
// can still end the process.
func TestDoneWaitsForATerminalThatIsSlowToTakeTheLine(t *testing.T) {
	deliver, released := fakeMigrateSignals(t)
	terminal := &gatedTerminal{
		released: func() int64 { return int64(released.Load()) },
		entered:  make(chan struct{}),
		gate:     make(chan struct{}),
	}
	t.Cleanup(terminal.open) // a failed test leaves no goroutine in the write
	_, done := stopOnFirstSignal(terminal)

	deliver()
	select {
	case <-terminal.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the stop line was not written within 5s of the signal")
	}
	if got := terminal.at.Load(); got != 1 {
		t.Errorf("when the write of the stop line began the handler had been released %d times; want once, before the write", got)
	}

	returned := make(chan struct{})
	go func() {
		done()
		close(returned)
	}()
	select {
	case <-returned:
		t.Fatal("done returned while the stop line was still being written")
	case <-time.After(300 * time.Millisecond):
	}
	terminal.open()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("done did not return within 5s of the terminal taking the line")
	}
	if got, want := terminal.String(), migrateStopNotice+"\n"; got != want {
		t.Errorf("the terminal took\n%q\nwant the one stop line\n%q", got, want)
	}
}

// gatedTerminal is a terminal whose first write waits until open is called.
// It notes how many times the signal handler had been released when that
// write began.
type gatedTerminal struct {
	lockedBuffer
	released func() int64
	at       atomic.Int64
	entered  chan struct{}
	gate     chan struct{}
	enter    sync.Once
	opened   sync.Once
}

func (w *gatedTerminal) Write(p []byte) (int, error) {
	w.enter.Do(func() {
		w.at.Store(w.released())
		close(w.entered)
	})
	<-w.gate
	return w.lockedBuffer.Write(p)
}

// open lets the waiting write, and every later one, through.
func (w *gatedTerminal) open() { w.opened.Do(func() { close(w.gate) }) }

// The line says what is happening, what to run next and what a second
// Ctrl-C does, on one line. It promises an unstamped schema for every case
// but a migration that had already finished, and tells the two apart by the
// exit status: a signal can arrive after the schema is stamped, and a stop
// in the wait for another migration ends in that wait's own error, not in
// the "stopped" line.
func TestMigrateStopNoticeSaysWhatASecondCtrlCDoes(t *testing.T) {
	for _, want := range []string{"aveloxis migrate: stopping", "cancelled on the database server",
		"Unless the migration had already finished (exit status 0)", "without stamping the schema",
		"run it again", "A second Ctrl-C ends this process at once", "can leave that statement running on the server"} {
		if !strings.Contains(migrateStopNotice, want) {
			t.Errorf("the stop line does not say %q:\n%s", want, migrateStopNotice)
		}
	}
	if strings.Contains(migrateStopNotice, "\n") {
		t.Error("the stop line is one line")
	}
}

// The seam's production default is the real thing, and `aveloxis migrate`
// runs under it: source pins, then real signals sent to a child process
// this test starts.
func TestMigrateSignalContextProductionDefault(t *testing.T) {
	files := srctest.PackageFiles(t, "cmd/aveloxis", 20)
	assignments, seam := 0, ""
	for _, src := range files {
		code := srctest.StripGoComments(src)
		assignments += strings.Count(code, "migrateSignalContext = ")
		if v, ok := srctest.PackageValues(t, code)["migrateSignalContext"]; ok {
			seam = srctest.NormalizeWS(v)
		}
	}
	if assignments != 1 {
		t.Fatalf("migrateSignalContext is assigned %d times in production; want once, its declaration: a second assignment ships the seam at a test value", assignments)
	}
	if !strings.Contains(seam, "return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)") {
		t.Errorf("the seam's default must be signal.NotifyContext over SIGINT and SIGTERM; it is:\n%s", seam)
	}
	helper := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func stopOnFirstSignal("))
	if !strings.Contains(helper, "migrateSignalContext()") {
		t.Error("stopOnFirstSignal must take its context from the migrateSignalContext seam")
	}
	cmd := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func migrateCmd("))
	if !strings.Contains(cmd, "ctx, done := stopOnFirstSignal(cmd.ErrOrStderr())") || !strings.Contains(cmd, "defer done()") {
		t.Error("migrateCmd must run under stopOnFirstSignal(cmd.ErrOrStderr()) and release it when it ends")
	}
	if strings.Contains(cmd, "context.Background()") {
		t.Error("migrateCmd must not run anything on context.Background(): a signal could not stop it")
	}

	// Real signals, to a child: the first cancels the context and prints
	// the line; the second ends the process by the signal itself. The
	// second is SIGTERM in both arms: a test run from a shell without job
	// control starts its children with SIGINT ignored, and a released
	// handler gives a signal back the action the process started with.
	for _, first := range []syscall.Signal{syscall.SIGINT, syscall.SIGTERM} {
		t.Run(first.String(), func(t *testing.T) {
			child := exec.Command(os.Args[0], "-test.run=^TestMigrateStopHelperProcess$")
			child.Env = append(os.Environ(), migrateStopHelperEnv+"=1")
			stdout, err := child.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := child.Start(); err != nil {
				t.Fatal(err)
			}
			waited := false
			t.Cleanup(func() {
				if !waited {
					_ = child.Process.Kill()
					_ = child.Wait()
				}
			})
			lines := make(chan string, 16)
			go func() {
				sc := bufio.NewScanner(stdout)
				for sc.Scan() {
					lines <- sc.Text()
				}
				close(lines)
			}()
			expect := func(want ...string) {
				t.Helper()
				left := map[string]bool{}
				for _, w := range want {
					left[w] = true
				}
				timeout := time.After(20 * time.Second)
				for len(left) > 0 {
					select {
					case l, ok := <-lines:
						if !ok {
							t.Fatalf("the child ended before printing %v", left)
						}
						delete(left, l)
					case <-timeout:
						t.Fatalf("the child did not print %v within 20s", left)
					}
				}
			}
			expect("ready")
			if err := sendSignal(child.Process.Pid, first); err != nil {
				t.Fatal(err)
			}
			// Both lines: the stop line is printed after the handler is
			// released, so the second signal is not sent before that.
			expect(migrateStopNotice, "cancelled")
			if err := sendSignal(child.Process.Pid, syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			err = child.Wait()
			waited = true
			var exit *exec.ExitError
			if !errors.As(err, &exit) {
				t.Fatalf("the child ended with %v; want it ended by the second signal", err)
			}
			if ws, ok := exit.Sys().(syscall.WaitStatus); !ok || !ws.Signaled() || ws.Signal() != syscall.SIGTERM {
				t.Errorf("the child ended with %v; want it killed by the second signal (SIGTERM): after the first, the handler is released", err)
			}
		})
	}
}

const migrateStopHelperEnv = "AVELOXIS_MIGRATE_STOP_HELPER"

// TestMigrateStopHelperProcess is the child of
// TestMigrateSignalContextProductionDefault: it waits under migrate's real
// signal context, as a migration waits in a statement, and never ends by
// itself.
func TestMigrateStopHelperProcess(t *testing.T) {
	if os.Getenv(migrateStopHelperEnv) == "" {
		return
	}
	ctx, done := stopOnFirstSignal(os.Stdout)
	defer done()
	fmt.Println("ready")
	<-ctx.Done()
	fmt.Println("cancelled")
	time.Sleep(15 * time.Second)
	os.Exit(7) // not reached when the second signal ends the process
}
