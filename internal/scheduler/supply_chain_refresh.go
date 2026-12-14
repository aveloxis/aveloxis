// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/safego"
)

// supplyChainRefreshTicker is the run loop's clock for the supply-chain
// view refresh: the configured cadence, or a nil channel (never fires)
// when collection.supply_chain_refresh_hours is 0. The one accessor
// (SupplyChainRefreshInterval) decides both, so the JSON value reaches the
// tick unchanged (SR-10).
func supplyChainRefreshTicker(cc *config.CollectionConfig) (<-chan time.Time, func()) {
	interval, on := cc.SupplyChainRefreshInterval()
	if !on {
		return nil, func() {}
	}
	ticker := time.NewTicker(interval)
	return ticker.C, ticker.Stop
}

// supplyChainConfiguredHours renders the raw JSON value for the schedule
// log line beside the effective interval: "default" when absent.
func supplyChainConfiguredHours(cc *config.CollectionConfig) any {
	if cc.SupplyChainRefreshHours == nil {
		return "default"
	}
	return *cc.SupplyChainRefreshHours
}

// supplyChainStartupRefresh decides serve's ONE refresh at startup, which
// covers the age a restart's downtime added to the views: wanted when the
// cadence is on and this start did not just build the whole supply-chain
// set WITH DATA (round 1 finding 4; a partial set's pre-existing member still
// needs it, round 2 finding 3).
func supplyChainStartupRefresh(scheduled, builtWholePairThisRun bool) bool {
	return scheduled && !builtWholePairThisRun
}

// runSupplyChainRefresh refreshes the Aveloxis-owned supply-chain views (a few
// seconds at fleet scale; CONCURRENTLY, so the API keeps reading). It runs
// off the run loop under singleFlight and never pauses collection — the
// MatviewRebuildActive gate is the 8Knot rebuild's, whose cost this does
// not share. A shutdown mid-refresh is logged at INFO by the store; any
// other failure is an ERROR here and the next tick retries.
func (s *Scheduler) runSupplyChainRefresh(ctx context.Context) {
	_ = s.refreshSupplyChainViews(ctx)
}

// refreshSupplyChainViews is runSupplyChainRefresh, reporting whether the
// views were refreshed.
func (s *Scheduler) refreshSupplyChainViews(ctx context.Context) bool {
	start := time.Now()
	err := s.supplyChainRefresher()(ctx, s.store, s.logger)
	if errors.Is(err, context.Canceled) {
		s.logger.Info("supply-chain view refresh interrupted by shutdown")
		return false
	}
	if err != nil {
		s.logger.Error("supply-chain view refresh FAILED — the dependencies page reads the previous data until the next tick succeeds",
			"error", err, "duration", time.Since(start).Truncate(time.Millisecond))
		return false
	}
	s.logger.Info("supply-chain view refresh done", "duration", time.Since(start).Truncate(time.Millisecond))
	// A refresh that succeeded, scheduled or requested, ends the rest a
	// failed requested one was taking: the fault is over (review round 8:
	// only a REQUESTED success reset it, so a request made after a
	// scheduled success still waited out the rest).
	s.supplyChainRefreshFailures.Store(0)
	s.supplyChainRetryAt.Store(0)
	return true
}

// supplyChainRefresher is the refresh the two paths run: the seam when a
// test set one, db.RefreshSupplyChainViews otherwise.
func (s *Scheduler) supplyChainRefresher() func(ctx context.Context, pg *db.PostgresStore, logger *slog.Logger) error {
	if s.refreshSupplyChain != nil {
		return s.refreshSupplyChain
	}
	return db.RefreshSupplyChainViews
}

// requestSupplyChainRefresh asks for a refresh of the supply-chain views
// outside their schedule (0.29.246; summary/70, 5.5): the settler calls it
// after a pass that replaced pages, and the re-linker after a pass that
// changed findings, since the views join both. The request is a flag: any
// number of requests before the next look are one refresh.
func (s *Scheduler) requestSupplyChainRefresh() { s.supplyChainRequested.Store(true) }

// takeRefreshRequest decides, at a look, whether a requested refresh
// starts now. It starts when one was requested and none is running, and
// then the request is cleared and the refresh marked running. A request
// that arrives while a refresh runs stays set and starts at a later look,
// so it is never dropped (a tick that finds the refresh running is
// skipped).
func takeRefreshRequest(requested, running *atomic.Bool) bool {
	if !requested.Load() || !running.CompareAndSwap(false, true) {
		return false
	}
	requested.Store(false)
	return true
}

// runRequestedSupplyChainRefresh is one look.
func (s *Scheduler) runRequestedSupplyChainRefresh(ctx context.Context) {
	// A request made while an earlier one's failure is resting waits.
	if time.Now().UnixNano() < s.supplyChainRetryAt.Load() {
		return
	}
	if !takeRefreshRequest(&s.supplyChainRequested, &s.supplyChainRefreshActive) {
		return
	}
	safego.Go(s.logger, "supply-chain-refresh", func() {
		defer s.supplyChainRefreshActive.Store(false)
		// A requested refresh that fails is still owed (review round 1,
		// B9: the request was cleared when it was taken, so a failure
		// dropped it and the views waited for the next scheduled tick).
		// Not after a shutdown: nothing will take it.
		if s.refreshSupplyChainViews(ctx) {
			return
		}
		if ctx.Err() != nil {
			return
		}
		failures := int(s.supplyChainRefreshFailures.Add(1))
		every, scheduled := s.cfg.Collection.SupplyChainRefreshInterval()
		if !scheduled {
			every = 0
		}
		rest := refreshRetryRest(failures, every)
		s.supplyChainRetryAt.Store(time.Now().Add(rest).UnixNano())
		s.logger.Warn("a requested refresh of the supply-chain views failed and is asked for again after a rest; package views keep their earlier picture until one succeeds",
			"failures_in_a_row", failures, "rest", rest)
		s.requestSupplyChainRefresh()
	})
}

// refreshRetryRest is how long a failed requested refresh rests before it
// is taken up again: the program's backoff (the drain's unit times the
// square of the failures in a row: 1, 4, 9 hours), and never longer than
// the scheduled refresh's own interval when there is one, since that
// refresh comes round by then in any case. With no schedule the drain's
// cap bounds it.
func refreshRetryRest(failures int, scheduledEvery time.Duration) time.Duration {
	if failures < 1 {
		failures = 1
	}
	rest := time.Duration(failures*failures) * db.AdvisoryFetchBackoffUnit
	limit := db.AdvisoryFetchBackoffCap
	if scheduledEvery > 0 && scheduledEvery < limit {
		limit = scheduledEvery
	}
	if rest > limit {
		rest = limit
	}
	return rest
}
