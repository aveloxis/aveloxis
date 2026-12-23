// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// A panic in the long-jobs watchdog and the job that started it.
//
// The job waits for the watchdog when it ends: its stop function returns
// once the watchdog has closed its done channel. A panic in the watchdog
// closed that channel before the panic's line was written, so the job, and
// a process ending with it, could go on with the line unwritten.

const safegoPanicLine = "goroutine panic recovered (safego)"

// heldPanicLog is a log handler that holds the writing of a recovered
// panic's line until the test lets it go, and keeps every record it wrote.
type heldPanicLog struct {
	mu      sync.Mutex
	records []slog.Record
	once    sync.Once
	entered chan struct{} // closed when a panic's line starts being written
	release chan struct{} // closed by the test to let it be written
}

func newHeldPanicLog() *heldPanicLog {
	return &heldPanicLog{entered: make(chan struct{}), release: make(chan struct{})}
}

func (h *heldPanicLog) Enabled(context.Context, slog.Level) bool { return true }

func (h *heldPanicLog) Handle(_ context.Context, r slog.Record) error {
	if r.Message == safegoPanicLine {
		h.once.Do(func() { close(h.entered) })
		<-h.release
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r)
	return nil
}

func (h *heldPanicLog) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *heldPanicLog) WithGroup(string) slog.Handler      { return h }

// panics returns the name attribute of every recovered-panic line written.
func (h *heldPanicLog) panics() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var names []string
	for _, r := range h.records {
		if r.Message != safegoPanicLine {
			continue
		}
		name := ""
		r.Attrs(func(a slog.Attr) bool {
			if a.Key == "name" {
				name = a.Value.String()
			}
			return true
		})
		names = append(names, name)
	}
	return names
}

func TestLongJobsWatchdogLogsItsPanicBeforeTheJobGoesOn(t *testing.T) {
	log := newHeldPanicLog()
	dir := t.TempDir()
	w := &LongJobsWatchdog{
		Logger:    slog.New(log),
		LogPath:   filepath.Join(dir, "aveloxis-long-jobs.log"),
		DumpDir:   filepath.Join(dir, "long-jobs"),
		Threshold: time.Hour,
		PollEvery: 5 * time.Millisecond,
		Owner:     "o", Repo: "r", RepoID: 7, WorkerID: "test-worker",
		CountFn: func(context.Context, int64) (int64, error) { panic("the count broke") },
	}
	job, endJob := context.WithCancel(context.Background())
	defer endJob()
	stop := w.Start(job)

	select {
	case <-log.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the watchdog's panic was never logged")
	}
	// The panic's line is being written and is not written yet. The job's
	// stop must wait for it.
	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		close(log.release)
		t.Fatal("the job's stop returned while the watchdog's panic line was still being written: the watchdog closed its done channel before it logged the panic")
	case <-time.After(300 * time.Millisecond):
	}
	close(log.release)
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the job's stop never returned after the panic was logged")
	}

	if names := log.panics(); len(names) != 1 || names[0] != "long-jobs-watchdog" {
		t.Errorf("recovered-panic lines carry the names %q; want the one line, named long-jobs-watchdog", names)
	}
	// The watchdog observes: its panic ends the watchdog and nothing else.
	if err := job.Err(); err != nil {
		t.Errorf("the watchdog's panic ended the job's context (%v); the watchdog never stops a job", err)
	}
}

// A watchdog that does not panic stops as it did, and logs no panic.
func TestLongJobsWatchdogStopsWithoutAPanicLine(t *testing.T) {
	log := newHeldPanicLog()
	close(log.release)
	dir := t.TempDir()
	polled := make(chan struct{}, 1)
	w := &LongJobsWatchdog{
		Logger:    slog.New(log),
		LogPath:   filepath.Join(dir, "aveloxis-long-jobs.log"),
		DumpDir:   filepath.Join(dir, "long-jobs"),
		Threshold: time.Hour,
		PollEvery: 5 * time.Millisecond,
		Owner:     "o", Repo: "r", RepoID: 7, WorkerID: "test-worker",
		CountFn: func(context.Context, int64) (int64, error) {
			select {
			case polled <- struct{}{}:
			default:
			}
			return 1, nil
		},
	}
	stop := w.Start(context.Background())
	select {
	case <-polled:
	case <-time.After(10 * time.Second):
		t.Fatal("the watchdog never polled")
	}
	stopped := make(chan struct{})
	go func() {
		stop()
		stop() // a second stop returns at once
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("the watchdog's stop never returned")
	}
	if names := log.panics(); len(names) != 0 {
		t.Errorf("a watchdog that did not panic logged recovered panics: %q", names)
	}
}
