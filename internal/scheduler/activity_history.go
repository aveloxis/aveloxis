// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/platform/github"
	"github.com/aveloxis/aveloxis/internal/safego"
)

// activity_history.go — the v0.27.58 daily contributor-history sweep.
// For each claimed contributor: fetch account meta (createdAt +
// contributionYears), tile the account's active span into
// operator-configured windows (activity_history_window_days, default
// 180), fetch each window's per-(day, repo) public activity + daily
// calendar totals (the fetcher subdivides on cap hits and logs them at
// INFO), and store everything with the gh_history_backfilled_at stamp
// in one transaction. The claim's NULL-first ordering makes newly
// discovered contributors self-staging, and its 90-day cooldown IS the
// quarterly re-audit (operator decision 2026-07-30).
//
// GITHUB-ONLY via the narrow capability interface below (GitLab has no
// contributionsCollection equivalent; platform.Client is not widened).

// contributorHistoryFetcher is the capability the sweep needs from the
// GitHub client.
type contributorHistoryFetcher interface {
	FetchContributorHistoryMeta(ctx context.Context, login string) (time.Time, []int, error)
	FetchContributorDailyHistory(ctx context.Context, login string, windows []github.HistoryWindow) ([]model.ContributorDayActivity, []model.ContributorDayTotal, error)
}

// Cadence is configurable since v0.28.3 (collection.activity_history_*
// — accessors are the single default layer, SR-10). The original
// hardcoded serial design assumed a cycle finished inside its 1-minute
// tick; measured reality was ~30-minute cycles (each contributor is
// ~21 sequential GraphQL round-trips) under singleFlight → ~1,170
// contributors/day against a 2.4M pool ≈ 5.6 years. Rate limit was
// never the constraint (each window query costs 1 point,
// live-verified 2026-07-30) — RTT serialization was. The pooled
// defaults land at ~13-18% of a 54-key pool's GraphQL point budget.

// activityHistoryStore is what one tick of the history sweep needs of the
// store.
type activityHistoryStore interface {
	GetContributorsForHistoryBackfill(ctx context.Context, limit int, cooldown time.Duration) ([]db.ActivityCheckContributor, error)
	StoreContributorActivityHistory(ctx context.Context, cntrbID string, days []model.ContributorDayActivity, totals []model.ContributorDayTotal) error
	MarkHistoryBackfilled(ctx context.Context, cntrbID string) error
	MarkHistoryFetchFailed(ctx context.Context, cntrbID string) (int, error)
}

// historyFailure is the WARN of one contributor whose history could not be
// fetched or stored: the message and its attributes. The line is written
// after the failure is stamped (stampHistoryFailure), so that it carries the
// count the stamp returned. The zero value is a failure with no line of its
// own: a worker that panicked, which the recover reports with the
// contributor's login and id (historyWorkerAttrs).
type historyFailure struct {
	msg   string
	attrs []any
}

// failedHistory is processHistoryContributor's answer for a contributor that
// failed, with the WARN to write for it.
func failedHistory(msg string, attrs ...any) (activityHistoryOutcome, historyFailure) {
	return historyFailed, historyFailure{msg: msg, attrs: attrs}
}

// historyFailureTally is what one tick's failure stamps answered: how many
// contributors had failed the time before too, and the longest run of
// failures seen.
type historyFailureTally struct {
	mu      sync.Mutex
	repeats int // stamps that answered a count above 1
	highest int // the highest count a stamp answered
}

// add records the count one failure stamp answered (0: none was written).
func (t *historyFailureTally) add(failures int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if failures > 1 {
		t.repeats++
	}
	if failures > t.highest {
		t.highest = failures
	}
}

// read returns the repeats and the highest count so far.
func (t *historyFailureTally) read() (repeats, highest int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.repeats, t.highest
}

// activityHistoryOutcome is one contributor's sweep result.
type activityHistoryOutcome int

const (
	historyStored activityHistoryOutcome = iota
	historyMarked
	historyFailed
	// historyCanceled: the worker observed ctx cancellation mid-flight.
	// Counted nowhere — shutdown is not a failure (pass 34); the
	// contributor stays unstamped and re-claims next tick.
	historyCanceled
)

// runActivityHistory performs one sweep tick: claim a batch, fetch
// each contributor's history through a bounded worker pool (v0.28.3 —
// the BreadthWorker pattern), store per contributor. Per contributor: a
// missing account (meta 404 → ErrNotFound class) is mark-only stamped as
// done; any other failure but a shutdown is stamped as failed, never as
// done, so the contributor is claimed again once HistoryFailureCooldown
// has passed. A shutdown stamps nothing.
func (s *Scheduler) runActivityHistory(ctx context.Context) {
	if !s.githubKeysAvailable() {
		return // GitLab-only keys: nothing to ask GitHub with
	}
	fetcher, ok := s.ghClient.(contributorHistoryFetcher)
	if !ok {
		return // no GitHub GraphQL client (GitLab-only deployment or test fake)
	}
	// v0.28.3: window-level parallelism lives in the CLIENT (the
	// windows of one contributor fetch concurrently); wire the
	// configured value each tick — cheap, idempotent, and keeps the
	// platform package config-free.
	if wc, ok := s.ghClient.(interface{ SetHistoryWindowConcurrency(int) }); ok {
		wc.SetHistoryWindowConcurrency(s.cfg.Collection.ActivityHistoryWindowConcurrencyValue())
	}
	s.activityHistoryTick(ctx, s.store, fetcher)
}

// activityHistoryTick is one sweep tick behind runActivityHistory's guards:
// the claim, the worker pool and the tick's summary line. The summary says
// how many of the tick's failures were repeats (failed_repeat: the
// contributor had failed the time before too) and the longest run of
// failures seen (max_consecutive_failures), so one line a tick shows whether
// the same contributors keep failing.
func (s *Scheduler) activityHistoryTick(ctx context.Context, store activityHistoryStore, fetcher contributorHistoryFetcher) {
	claimed, err := store.GetContributorsForHistoryBackfill(ctx,
		s.cfg.Collection.ActivityHistoryBatchValue(),
		s.cfg.Collection.ActivityHistoryCooldownValue())
	if errors.Is(err, context.Canceled) {
		return // shutdown, not a failure
	}
	if err != nil {
		s.logger.Warn("activity history: claim failed", "error", err)
		return
	}
	if len(claimed) == 0 {
		return
	}
	windowDays := s.cfg.Collection.ActivityHistoryWindowDaysOrDefault()
	concurrency := s.cfg.Collection.ActivityHistoryConcurrencyValue()
	start := time.Now()
	var stored, marked, failed atomic.Int64
	var tally historyFailureTally
	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup
	for _, c := range claimed {
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(c db.ActivityCheckContributor) {
			// Deferred first, so it runs last: the tick waits on it, and by
			// then a worker that panicked has written its line. The tick's
			// summary never comes ahead of that line, and a process that
			// exits when the tick returns has it.
			defer wg.Done()
			// The recover's line carries this worker's contributor: a panic
			// has no line of the sweep's own to say whose history it was.
			defer safego.Recover(s.logger.With(historyWorkerAttrs(c)...), "activity-history-worker")
			defer func() { <-sem }()
			// v0.28.10 (Copilot round 7): commit the outcome in a
			// DEFER so a panicking worker still counts — the recover
			// bypassed the switch, letting the cycle log report fewer
			// outcomes than claimed and zero failures for a panic.
			// The default is failed; only a completed call overwrites
			// it. A panic is counted and stamped like any other failure;
			// it has no WARN of the sweep's own (the zero historyFailure).
			outcome := historyFailed
			var failure historyFailure
			defer func() {
				switch outcome {
				case historyStored:
					stored.Add(1)
				case historyMarked:
					marked.Add(1)
				case historyCanceled:
				default:
					failed.Add(1)
					tally.add(s.stampHistoryFailure(ctx, store, c, failure))
				}
			}()
			outcome, failure = s.processHistoryContributor(ctx, store, fetcher, c, windowDays)
		}(c)
	}
	wg.Wait()
	repeats, highest := tally.read()
	if ctx.Err() != nil {
		// A canceled cycle never logs "complete" (L14): the counters
		// describe a cut-short sweep, and every unfinished contributor
		// re-claims next tick.
		s.logger.Info("activity history cycle stopped by shutdown",
			"claimed", len(claimed), "stored", stored.Load(), "marked_no_data", marked.Load(), "failed", failed.Load(),
			"failed_repeat", repeats, "max_consecutive_failures", highest)
		return
	}
	// Log the EFFECTIVE knob values with the throughput so operators
	// can measure config changes directly.
	s.logger.Info("activity history cycle complete",
		"claimed", len(claimed), "stored", stored.Load(), "marked_no_data", marked.Load(), "failed", failed.Load(),
		"failed_repeat", repeats, "max_consecutive_failures", highest,
		"window_days", windowDays, "concurrency", concurrency,
		"window_concurrency", s.cfg.Collection.ActivityHistoryWindowConcurrencyValue(),
		"duration", time.Since(start).Truncate(time.Millisecond))
}

// historyWorkerAttrs are the attributes the recover line of one worker
// carries: the login and the id of the contributor it is processing.
func historyWorkerAttrs(c db.ActivityCheckContributor) []any {
	return []any{"login", c.Login, "cntrb_id", c.ID}
}

// stampHistoryFailure stamps one contributor's failed history fetch and
// writes the contributor's WARN.
//
// The stamp is what HistoryFailureCooldown reads: the contributor leaves the
// claim for that long instead of failing again on the next tick, each time
// at the cost of a whole chain of halved windows. The stamp's statement also
// counts the failure, and the WARN is written after it so that the line
// carries the count the statement answered: how many fetches in a row have
// now failed for this contributor. The count is shown and never acted on.
// Nothing here reads it to decide anything, and no claim reads it.
//
// It returns that count, or 0 when none was written: the stamp failed, the
// process is shutting down, or the contributor's row is gone. The stamp is
// best-effort: a lost one is one extra retry.
func (s *Scheduler) stampHistoryFailure(ctx context.Context, store activityHistoryStore, c db.ActivityCheckContributor, failure historyFailure) int {
	failures, merr := store.MarkHistoryFetchFailed(ctx, c.ID)
	if failure.msg != "" {
		attrs := failure.attrs
		if failures > 0 { // 0: no count was written (the store answers 0 with an error)
			attrs = append(attrs, "consecutive_failures", failures)
		}
		s.logger.Warn(failure.msg, attrs...)
	}
	if errors.Is(merr, context.Canceled) {
		return 0 // shutdown, not a failure — re-claims next tick
	}
	if merr != nil {
		s.logger.Warn("activity history: failure stamp failed — contributor stays at the claim head", "login", c.Login, "error", merr)
		return 0
	}
	return failures
}

// processHistoryContributor handles ONE contributor's meta fetch →
// window fetch → store sequence (the pre-v0.28.3 loop body, verbatim
// semantics — the pool changed WHO runs it, not what it does). For a
// contributor that failed it returns the WARN to write, and writes none
// itself: the caller stamps the failure first (stampHistoryFailure). A
// shutdown is classified here, before a failure is made of it.
func (s *Scheduler) processHistoryContributor(ctx context.Context, store activityHistoryStore, fetcher contributorHistoryFetcher,
	c db.ActivityCheckContributor, windowDays int) (activityHistoryOutcome, historyFailure) {
	created, years, err := fetcher.FetchContributorHistoryMeta(ctx, c.Login)
	if errors.Is(err, context.Canceled) {
		return historyCanceled, historyFailure{} // shutdown, not a failure
	}
	if err != nil {
		// Only the forge's own answer about the account (deleted, renamed,
		// a rejected query) is "done"; ClassSkip alone also covered our own
		// off-host refusal (platform.ErrOffHostRefused), which says nothing
		// about the contributor (worklist item 26; PR #209's rule,
		// platform.IsDefinitiveAnswer, keeps ErrNotFound and excludes it).
		if platform.IsDefinitiveAnswer(err) {
			// Deleted/renamed account: stamp so the claim head drains.
			// A failed stamp leaves the contributor at the claim head
			// for a pointless re-fetch every tick — log it and count
			// it as a failure so the operator sees the churn (Copilot
			// review, PR #171).
			merr := store.MarkHistoryBackfilled(ctx, c.ID)
			if errors.Is(merr, context.Canceled) {
				return historyCanceled, historyFailure{}
			}
			if merr != nil {
				return failedHistory("activity history: mark-only stamp failed — contributor will be re-claimed", "login", c.Login, "error", merr)
			}
			return historyMarked, historyFailure{}
		}
		return failedHistory("activity history: meta fetch failed — will retry on next claim", "login", c.Login, "error", err)
	}
	windows := github.HistoryWindows(created, years, time.Now().UTC(), windowDays)
	if len(windows) == 0 {
		// Account exists but has zero contribution years: nothing to
		// fetch, ever — stamp it. Same failure treatment as above.
		merr := store.MarkHistoryBackfilled(ctx, c.ID)
		if errors.Is(merr, context.Canceled) {
			return historyCanceled, historyFailure{}
		}
		if merr != nil {
			return failedHistory("activity history: zero-years stamp failed — contributor will be re-claimed", "login", c.Login, "error", merr)
		}
		return historyMarked, historyFailure{}
	}
	days, totals, err := fetcher.FetchContributorDailyHistory(ctx, c.Login, windows)
	if errors.Is(err, context.Canceled) {
		return historyCanceled, historyFailure{}
	}
	if err != nil {
		return failedHistory("activity history: fetch failed — will retry on next claim", "login", c.Login, "windows", len(windows), "error", err)
	}
	err = store.StoreContributorActivityHistory(ctx, c.ID, days, totals)
	if errors.Is(err, context.Canceled) {
		return historyCanceled, historyFailure{}
	}
	if err != nil {
		return failedHistory("activity history: store failed — will retry on next claim", "login", c.Login, "error", err)
	}
	return historyStored, historyFailure{}
}
