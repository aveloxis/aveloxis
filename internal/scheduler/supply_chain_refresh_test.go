// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The JSON value → the tick (SR-10, end to end through the one accessor):
// absent ticks daily, 0 never ticks (a nil channel), n ticks every n hours.
func TestSupplyChainRefreshTickerFollowsTheConfig(t *testing.T) {
	var cc config.CollectionConfig
	c, stop := supplyChainRefreshTicker(&cc)
	stop()
	if c == nil {
		t.Error("absent: the refresh must be scheduled (daily default)")
	}
	zero := 0
	cc.SupplyChainRefreshHours = &zero
	c, stop = supplyChainRefreshTicker(&cc)
	stop()
	if c != nil {
		t.Error("0: the refresh must not be scheduled — a nil channel never fires")
	}
	if got := supplyChainConfiguredHours(&cc); got != 0 {
		t.Errorf("configured hours rendered %v, want 0", got)
	}
	cc.SupplyChainRefreshHours = nil
	if got := supplyChainConfiguredHours(&cc); got != "default" {
		t.Errorf("configured hours rendered %v, want default", got)
	}
	if d, on := cc.SupplyChainRefreshInterval(); !on || d != 24*time.Hour {
		t.Errorf("the ticker's source accessor: %v/%v", d, on)
	}
}

// The startup decision at runtime (round 2 finding 4): off → never; the
// whole supply-chain set built this start → skip; otherwise refresh.
func TestSupplyChainStartupRefreshDecision(t *testing.T) {
	for _, tc := range []struct{ scheduled, built, want bool }{
		{false, false, false}, {false, true, false}, {true, true, false}, {true, false, true},
	} {
		if got := supplyChainStartupRefresh(tc.scheduled, tc.built); got != tc.want {
			t.Errorf("scheduled=%v built=%v: got %v want %v", tc.scheduled, tc.built, got, tc.want)
		}
	}
}

// Wiring pin: the run loop has an arm for the ticker and it goes through
// singleFlight under the name the pool-demand registry carries; the 8Knot
// gate (MatviewRebuildActive) is never touched by the refresh.
func TestSupplyChainRefreshIsWiredIntoTheRunLoop(t *testing.T) {
	src, err := os.ReadFile("scheduler.go")
	if err != nil {
		t.Fatal(err)
	}
	body := srctest.StripGoComments(srctest.FuncBody(t, string(src), "func (s *Scheduler) Run("))
	if !strings.Contains(body, "case <-supplyChainC:") {
		t.Error("Run has no select arm for the supply-chain refresh ticker")
	}
	const call = `s.singleFlight(&s.supplyChainRefreshActive, "supply-chain-refresh", func() { s.runSupplyChainRefresh(ctx) })`
	if strings.Count(body, call) != 2 {
		t.Error("the refresh must run under singleFlight at startup and on every tick, both under the registered name")
	}
	if !strings.Contains(body, "if supplyChainStartupRefresh(supplyChainC != nil, s.store.SupplyChainViewsBuiltThisRun()) {") {
		t.Error("the startup refresh must be gated by supplyChainStartupRefresh on the cadence and the built-this-run flag")
	}
	refresh, err := os.ReadFile("supply_chain_refresh.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(srctest.StripGoComments(string(refresh)), "MatviewRebuildActive") {
		t.Error("the supply-chain refresh must not pause collection — that gate belongs to the hours-long 8Knot rebuild")
	}
	demand, err := os.ReadFile("pool_demand.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(demand), `"supply-chain-refresh"`) {
		t.Error("pool_demand.go does not list the refresh — the pool budget would be one connection short")
	}
}

// The seam's production default is the real refresh: a Scheduler that sets
// none (every one serve builds) runs db.RefreshSupplyChainViews, and no
// production code sets one.
func TestTheSupplyChainRefreshSeamDefaultsToTheRealRefresh(t *testing.T) {
	got := reflect.ValueOf((&Scheduler{}).supplyChainRefresher()).Pointer()
	if want := reflect.ValueOf(db.RefreshSupplyChainViews).Pointer(); got != want {
		t.Error("a Scheduler with no seam set does not run db.RefreshSupplyChainViews")
	}
	for name, src := range srctest.PackageFiles(t, "internal/scheduler", 10) {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		if strings.Contains(srctest.StripGoComments(src), "refreshSupplyChain:") || strings.Contains(srctest.StripGoComments(src), "refreshSupplyChain =") {
			t.Errorf("%s sets the refresh seam: only tests may", name)
		}
	}
}

// refreshSeamScheduler is a Scheduler whose refresh is fn, counted.
func refreshSeamScheduler(t *testing.T, hours int, fn func(context.Context) error) (*Scheduler, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	cc := &config.CollectionConfig{SupplyChainRefreshHours: &hours}
	s := &Scheduler{cfg: Config{Collection: cc}, logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		refreshSupplyChain: func(ctx context.Context, _ *db.PostgresStore, _ *slog.Logger) error {
			calls.Add(1)
			return fn(ctx)
		}}
	return s, &calls
}

// waitRefreshIdle waits for the requested refresh's goroutine to end.
func waitRefreshIdle(t *testing.T, s *Scheduler) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for s.supplyChainRefreshActive.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the requested refresh did not end")
		}
		time.Sleep(time.Millisecond)
	}
}

// A requested refresh that fails is owed again (review round 1, B9): the
// request is set again and rests for refreshRetryRest; a look during the
// rest runs nothing. A shutdown is not a failure and owes nothing. A
// refresh that then succeeds, scheduled or requested, ends the rest and
// the count (review round 8, R8-2).
func TestAFailedRequestedRefreshIsOwedAgainAfterItsRest(t *testing.T) {
	ctx := context.Background()
	fail := errors.New("refresh failed")
	var result atomic.Value
	result.Store(fail)
	s, calls := refreshSeamScheduler(t, 2, func(context.Context) error {
		if err, _ := result.Load().(error); err != fail {
			return nil
		}
		return fail
	})

	s.requestSupplyChainRefresh()
	before := time.Now()
	s.runRequestedSupplyChainRefresh(ctx)
	waitRefreshIdle(t, s)
	after := time.Now()
	if calls.Load() != 1 {
		t.Fatalf("the look ran %d refreshes, want 1", calls.Load())
	}
	if !s.supplyChainRequested.Load() {
		t.Error("a failed requested refresh was dropped: the request is not set again")
	}
	if got := s.supplyChainRefreshFailures.Load(); got != 1 {
		t.Errorf("failures in a row %d, want 1", got)
	}
	rest := refreshRetryRest(1, 2*time.Hour)
	at := time.Unix(0, s.supplyChainRetryAt.Load())
	if at.Before(before.Add(rest)) || at.After(after.Add(rest)) {
		t.Errorf("the request rests until %v, want %v after the failure (between %v and %v)", at, rest, before.Add(rest), after.Add(rest))
	}
	// A look during the rest takes nothing.
	s.runRequestedSupplyChainRefresh(ctx)
	waitRefreshIdle(t, s)
	if calls.Load() != 1 || !s.supplyChainRequested.Load() {
		t.Errorf("a look during the rest: %d refreshes in all, request set %v; want 1 and still set", calls.Load(), s.supplyChainRequested.Load())
	}
	// A second failure after the rest: two in a row, the longer rest
	// (capped by the 2-hour schedule).
	s.supplyChainRetryAt.Store(0)
	s.runRequestedSupplyChainRefresh(ctx)
	waitRefreshIdle(t, s)
	if got := s.supplyChainRefreshFailures.Load(); got != 2 || calls.Load() != 2 {
		t.Errorf("after a second failure: %d in a row, %d refreshes; want 2 and 2", got, calls.Load())
	}
	if at := time.Unix(0, s.supplyChainRetryAt.Load()); at.Before(time.Now().Add(refreshRetryRest(2, 2*time.Hour) - time.Minute)) {
		t.Errorf("the second rest ends at %v, want about %v from now", at, refreshRetryRest(2, 2*time.Hour))
	}

	// R8-2: a SCHEDULED refresh that succeeds ends the rest and the count,
	// so the owed request runs at the next look.
	result.Store(errors.New("not the failure"))
	s.runSupplyChainRefresh(ctx)
	if s.supplyChainRefreshFailures.Load() != 0 || s.supplyChainRetryAt.Load() != 0 {
		t.Errorf("after a scheduled success: %d failures, rest until %d; want both reset", s.supplyChainRefreshFailures.Load(), s.supplyChainRetryAt.Load())
	}
	s.runRequestedSupplyChainRefresh(ctx)
	waitRefreshIdle(t, s)
	if calls.Load() != 4 || s.supplyChainRequested.Load() {
		t.Errorf("the owed request after the reset: %d refreshes in all, request still set %v; want 4 and taken", calls.Load(), s.supplyChainRequested.Load())
	}

	// A shutdown during a requested refresh owes nothing.
	sctx, cancel := context.WithCancel(ctx)
	s2, _ := refreshSeamScheduler(t, 2, func(ctx context.Context) error { cancel(); return ctx.Err() })
	s2.requestSupplyChainRefresh()
	s2.runRequestedSupplyChainRefresh(sctx)
	waitRefreshIdle(t, s2)
	if s2.supplyChainRequested.Load() || s2.supplyChainRefreshFailures.Load() != 0 || s2.supplyChainRetryAt.Load() != 0 {
		t.Errorf("after a shutdown: request %v, %d failures, rest %d; want nothing owed", s2.supplyChainRequested.Load(), s2.supplyChainRefreshFailures.Load(), s2.supplyChainRetryAt.Load())
	}
	// A requested success also resets (the path both share).
	s3, _ := refreshSeamScheduler(t, 2, func(context.Context) error { return nil })
	s3.supplyChainRefreshFailures.Store(3)
	s3.requestSupplyChainRefresh()
	s3.runRequestedSupplyChainRefresh(ctx)
	waitRefreshIdle(t, s3)
	if s3.supplyChainRefreshFailures.Load() != 0 || s3.supplyChainRequested.Load() {
		t.Errorf("after a requested success: %d failures, request %v; want 0 and taken", s3.supplyChainRefreshFailures.Load(), s3.supplyChainRequested.Load())
	}
}
