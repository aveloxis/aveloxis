// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package safego

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// The order of a recover and a release, as the package's documentation
// states it. Go runs deferred calls last-in first-out: a release deferred
// before the recover runs after it, so the panic's line is written while
// the caller still waits; a release deferred after the recover runs before
// it, so the caller is free while the line is still unwritten.

const recoveredLine = "goroutine panic recovered (safego)"

// atRecoverLine is a log handler that runs at when the line of a recovered
// panic arrives, before the line is written.
type atRecoverLine struct {
	slog.Handler
	at func()
}

func (h atRecoverLine) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == recoveredLine {
		h.at()
	}
	return h.Handler.Handle(ctx, r)
}

func (h atRecoverLine) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.Handler = h.Handler.WithAttrs(attrs)
	return h
}

func (h atRecoverLine) WithGroup(name string) slog.Handler {
	h.Handler = h.Handler.WithGroup(name)
	return h
}

// releaseWatch is a logger, its output, and whether released was already
// closed each time a recover line arrived.
type releaseWatch struct {
	logger *slog.Logger
	out    *lockedWriter

	mu           sync.Mutex
	releasedSeen []bool
}

func watchRelease(released <-chan struct{}) *releaseWatch {
	w := &releaseWatch{out: &lockedWriter{w: &bytes.Buffer{}, mu: &sync.Mutex{}}}
	w.logger = slog.New(atRecoverLine{Handler: slog.NewTextHandler(w.out, nil), at: func() {
		seen := false
		select {
		case <-released:
			seen = true
		default:
		}
		w.mu.Lock()
		defer w.mu.Unlock()
		w.releasedSeen = append(w.releasedSeen, seen)
	}})
	return w
}

// atLines is whether the release had run when each recover line arrived.
func (w *releaseWatch) atLines() []bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]bool(nil), w.releasedSeen...)
}

func (w *releaseWatch) text() string {
	w.out.mu.Lock()
	defer w.out.mu.Unlock()
	return w.out.w.String()
}

// waitForLines waits until n recover lines have been written.
func (w *releaseWatch) waitForLines(t *testing.T, n int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for strings.Count(w.text(), recoveredLine) < n {
		if time.Now().After(deadline) {
			t.Fatalf("%d recover lines were written in 10s, want %d:\n%s", strings.Count(w.text(), recoveredLine), n, w.text())
		}
		time.Sleep(time.Millisecond)
	}
}

// A release deferred BEFORE the recover runs after it: the line is written
// while the caller still waits, and it is there when the caller goes on.
func TestRecoverDeferredAfterAReleaseLogsBeforeIt(t *testing.T) {
	released := make(chan struct{})
	w := watchRelease(released)
	go func() {
		defer close(released)
		defer Recover(w.logger, "release-first")
		panic("the work panicked")
	}()
	<-released
	out := w.text() // read once, with no wait: the caller has just gone on

	if got := w.atLines(); len(got) != 1 || got[0] {
		t.Errorf("recover lines and whether the release had run at each: %v, want one line, written before the release", got)
	}
	for _, needle := range []string{recoveredLine, "name=release-first", "the work panicked", "stack="} {
		if !strings.Contains(out, needle) {
			t.Errorf("when the caller went on the log did not hold %q:\n%s", needle, out)
		}
	}
}

// A release deferred AFTER the recover runs before it: the caller is free
// to go on while the panic's line is still unwritten.
func TestRecoverDeferredBeforeAReleaseLogsAfterIt(t *testing.T) {
	released := make(chan struct{})
	w := watchRelease(released)
	go func() {
		defer Recover(w.logger, "recover-first")
		defer close(released)
		panic("the work panicked")
	}()
	<-released
	w.waitForLines(t, 1)

	if got := w.atLines(); len(got) != 1 || !got[0] {
		t.Errorf("recover lines and whether the release had run at each: %v, want one line, written after the release", got)
	}
}

// A release that the function handed to Go defers runs before Go's own
// recover logs.
func TestGoLogsAfterTheReleasesItsFunctionDefers(t *testing.T) {
	released := make(chan struct{})
	w := watchRelease(released)
	Go(w.logger, "go-only", func() {
		defer close(released)
		panic("the work panicked")
	})
	<-released
	w.waitForLines(t, 1)

	if got := w.atLines(); len(got) != 1 || !got[0] {
		t.Errorf("recover lines and whether the release had run at each: %v, want one line, written after the release", got)
	}
}

// With Recover deferred inside the function, after the release, the line is
// written before the release, and once: Go's own recover finds no panic.
func TestRecoverInsideGoLogsBeforeTheReleaseAndOnce(t *testing.T) {
	released := make(chan struct{})
	w := watchRelease(released)
	Go(w.logger, "outer", func() {
		defer close(released)
		defer Recover(w.logger, "inner")
		panic("the work panicked")
	})
	<-released
	out := w.text() // read once, with no wait

	if got := w.atLines(); len(got) != 1 || got[0] {
		t.Errorf("recover lines and whether the release had run at each: %v, want one line, written before the release", got)
	}
	if !strings.Contains(out, "name=inner") || !strings.Contains(out, "the work panicked") {
		t.Errorf("when the caller went on the log did not hold the inner recover's line:\n%s", out)
	}
	// Go's own recover runs as soon as the function has returned: give it
	// the time to log, were it to.
	time.Sleep(20 * time.Millisecond)
	if n := strings.Count(w.text(), recoveredLine); n != 1 {
		t.Errorf("%d recover lines after the function returned, want 1: Go's own recover must not log a panic Recover already took:\n%s", n, w.text())
	}
}

// The same shape as a call site writes it: the release and the recover are
// both deferred by the function handed to Go. A panic in the work is
// logged before the release; a panic in the release itself is logged by
// Go's own recover.
func TestGoStillRecoversAPanicInTheRelease(t *testing.T) {
	released := make(chan struct{})
	w := watchRelease(released)
	Go(w.logger, "outer", func() {
		defer func() {
			close(released)
			panic("the release panicked")
		}()
		defer Recover(w.logger, "inner")
		panic("the work panicked")
	})
	<-released
	w.waitForLines(t, 2)

	out := w.text()
	work, release := strings.Index(out, "the work panicked"), strings.Index(out, "the release panicked")
	if work < 0 || release < 0 || work > release {
		t.Errorf("want the work's panic logged first and the release's after it:\n%s", out)
	}
	if got := w.atLines(); len(got) != 2 || got[0] || !got[1] {
		t.Errorf("recover lines and whether the release had run at each: %v, want two lines: the work's before the release, the release's own after it", got)
	}
	if !strings.Contains(out, "name=inner") || !strings.Contains(out, "name=outer") {
		t.Errorf("want one line under each name, the work's under inner and the release's under outer:\n%s", out)
	}
}

// RecoverWith deferred after a release has logged and run onPanic before
// the release: a caller that waits on the release reads what onPanic
// recorded.
func TestRecoverWithDeferredAfterAReleaseRecordsBeforeIt(t *testing.T) {
	released := make(chan struct{})
	w := watchRelease(released)
	var recorded any
	go func() {
		defer close(released)
		defer RecoverWith(w.logger, "with", func(r any) { recorded = r })
		panic("the work panicked")
	}()
	<-released

	if recorded != "the work panicked" {
		t.Errorf("when the caller went on onPanic had recorded %v, want the panic value", recorded)
	}
	if got := w.atLines(); len(got) != 1 || got[0] {
		t.Errorf("recover lines and whether the release had run at each: %v, want one line, written before the release", got)
	}
}
