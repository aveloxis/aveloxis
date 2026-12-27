// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package api

import (
	"context"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// panicLineObserver runs at when the line of a recovered panic arrives,
// before the line is written.
type panicLineObserver struct {
	slog.Handler
	at func()
}

func (h panicLineObserver) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "goroutine panic recovered (safego)" {
		h.at()
	}
	return h.Handler.Handle(ctx, r)
}

func (h panicLineObserver) WithAttrs(attrs []slog.Attr) slog.Handler {
	h.Handler = h.Handler.WithAttrs(attrs)
	return h
}

func (h panicLineObserver) WithGroup(name string) slog.Handler {
	h.Handler = h.Handler.WithGroup(name)
	return h
}

// A background refresh of the home list whose loader panics is still marked
// as running while its panic's line is written, and the mark is removed
// after it: the recover is deferred after the mark's removal, so it runs
// first. The next stale request can then start a refresh again.
func TestAHomeRefreshKeepsItsMarkUntilItsPanicIsLogged(t *testing.T) {
	s := swrTestServer(t, func(context.Context, int, int) ([]db.HomeRepo, error) {
		panic("the home loader panicked")
	})
	key := homeCacheKey{7, 50}
	running := func() bool {
		s.homeCache.mu.Lock()
		defer s.homeCache.mu.Unlock()
		return s.homeCache.refreshing[key]
	}
	logs := &lockedBuffer{}
	var lines atomic.Int64
	var runningAtLine atomic.Bool
	s.logger = slog.New(panicLineObserver{Handler: slog.NewTextHandler(logs, nil), at: func() {
		lines.Add(1)
		runningAtLine.Store(running())
	}})

	s.refreshHomeRepos(key.user, key.limit)

	deadline := time.Now().Add(10 * time.Second)
	for lines.Load() == 0 || running() {
		if time.Now().After(deadline) {
			t.Fatalf("the refresh did not panic and remove its mark in 10s (recover lines %d, still marked %v)", lines.Load(), running())
		}
		time.Sleep(time.Millisecond)
	}
	if n := lines.Load(); n != 1 {
		t.Fatalf("%d recover lines, want the one of the refresh that panicked", n)
	}
	if !runningAtLine.Load() {
		t.Errorf("the refresh's mark was already removed when its panic was logged: the mark was removed before the line was written")
	}
	if got := logs.String(); !strings.Contains(got, "level=ERROR") || !strings.Contains(got, "name=home-repos-refresh") || !strings.Contains(got, "the home loader panicked") {
		t.Errorf("the recover line is not the refresh's ERROR with its panic: %s", got)
	}
	// What a panic does otherwise is as before: nothing is cached, and the
	// next stale request may start a refresh.
	if _, state := s.homeCache.get(key.user, key.limit); state != homeCacheMiss {
		t.Errorf("a refresh that panicked left a cache entry (state %v), want none", state)
	}
	if _, ok := s.homeCache.tryBeginRefresh(key.user, key.limit); !ok {
		t.Errorf("no refresh can start after one panicked: its mark was not removed")
	}
}
