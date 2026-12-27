// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package distribution

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/safego"
)

// v0.24.0 — DistributionWorker pool.
//
// Mirrors the v0.21.0/v0.21.3 ScancodeWorker design with these
// differences:
//
//   - No subprocesses → no (pid, boot_id) lock state, no orphan
//     recovery. The claim transaction held open from
//     ClaimNextDistributionRepo through Mark/Record is the
//     atomic recovery primitive.
//   - HTTP-only work → much shorter per-job duration (seconds
//     instead of minutes-to-hours), so the default cadence is 6
//     months instead of subprocess-tuned numbers.
//   - Dispatcher uses v0.21.3 minimum-gap pacing: a deadline
//     stamped after each successful start, so every two starts
//     are at least StartInterval apart (the ticker it replaced:
//     summary/changelog/v0.21.md, the v0.21.3 entry).

// Store is the slice of PostgresStore the worker depends on.
// Interface (not a *db.PostgresStore directly) so tests can
// substitute a fake without standing up postgres.
type Store interface {
	// v0.25.3: immediatePartialReclaim flag controls whether
	// distribution_scan_complete = FALSE rows bypass the cadence
	// gate. Plumbed through from
	// CollectionConfig.DistributionTrackingImmediatePartialReclaim
	// (default true preserves v0.25.0 behavior).
	ClaimNextDistributionRepo(ctx context.Context, cadence time.Duration, immediatePartialReclaim bool) (*db.DistributionJob, error)
	MarkDistributionComplete(ctx context.Context, job *db.DistributionJob,
		distributions []model.PackageDistribution, manifests []model.DistributionManifest, scanComplete bool) error
	RecordDistributionFailure(ctx context.Context, job *db.DistributionJob) error
	ReleaseDistributionClaim(ctx context.Context, job *db.DistributionJob) error
}

// Scanner produces the distribution evidence for one claimed repo.
// In production this is a composition of depsdev.Client +
// ecosystems.Client + the three github.Client distribution methods
// + the manifest content fetch + Phase D parser. Tests substitute
// a fake.
//
// Conservative contract: a successful Scan returns whatever
// evidence was found (which may be empty). An error means the
// scan as a whole failed and the row should record a failure;
// individual fetcher failures inside the scan are aggregated
// best-effort by the implementation, not bubbled here. The worker
// does not interpret the error beyond "success vs. failure".
//
// v0.25.0: the third return value `complete bool` indicates
// whether all enabled external sources were consulted successfully.
// FALSE means at least one external source had a transient error
// (or was skipped due to an open circuit breaker) so the scan
// data is partial — the store records this in
// distribution_scan_complete so the claim query treats the row as
// immediately re-eligible (bypassing the cadence gate).
//
// v0.25.0: Healthy() returns false when a critical external source
// is unavailable (currently: ecosyste.ms circuit breaker is open).
// The Worker dispatcher checks this before each claim and pauses
// when unhealthy, so we don't dispatch new repos into a known-bad
// upstream and end up stamping their cadence with partial scans.
type Scanner interface {
	Scan(ctx context.Context, repoID int64, owner, repo, repoGit string) (distributions []model.PackageDistribution, manifests []model.DistributionManifest, complete bool, err error)
	Healthy() bool
}

// WorkerOptions configures NewWorker.
type WorkerOptions struct {
	Store         Store
	Scanner       Scanner
	Workers       int           // number of runner goroutines (default 1)
	StartInterval time.Duration // minimum gap between successful starts (default 0 in tests)
	Cadence       time.Duration // per-repo cooldown (default 180 days)
	Logger        *slog.Logger
	// ImmediatePartialReclaim, when true (the default), preserves
	// the v0.25.0 behavior: partial-scan repos (distribution_scan_complete
	// = FALSE) bypass the cadence gate and re-collect on the next
	// dispatcher tick. When false, partial scans wait for normal
	// cadence — operator-level escape hatch for post-transition
	// fleets where the immediate-reclaim becomes operational churn.
	// Threaded through to ClaimNextDistributionRepo's WHERE-clause
	// branching. v0.25.3.
	ImmediatePartialReclaim bool
}

// Worker is a goroutine-based DistributionWorker pool.
type Worker struct {
	store                   Store
	scanner                 Scanner
	workers                 int
	startInterval           time.Duration
	cadence                 time.Duration
	logger                  *slog.Logger
	immediatePartialReclaim bool // v0.25.3
	// claimRetryRest is defaultClaimRetryRest, held as a field so that a
	// test can shorten it.
	claimRetryRest time.Duration
}

// defaultClaimRetryRest is how long the dispatcher rests after a claim
// that failed, and after a pass that panicked, before it claims again, so
// that a database that is down is not asked in a tight loop.
const defaultClaimRetryRest = 5 * time.Second

// NewWorker constructs a Worker. Workers <= 0 falls back to 1.
func NewWorker(opts WorkerOptions) *Worker {
	w := &Worker{
		store:                   opts.Store,
		scanner:                 opts.Scanner,
		workers:                 opts.Workers,
		startInterval:           opts.StartInterval,
		cadence:                 opts.Cadence,
		logger:                  opts.Logger,
		immediatePartialReclaim: opts.ImmediatePartialReclaim,
		claimRetryRest:          defaultClaimRetryRest,
	}
	if w.workers <= 0 {
		w.workers = 1
	}
	if w.cadence <= 0 {
		w.cadence = 180 * 24 * time.Hour
	}
	if w.logger == nil {
		w.logger = slog.Default()
	}
	return w
}

// Run starts the dispatcher + N runner goroutines and blocks until
// ctx is canceled. Safe to call exactly once per Worker instance.
func (w *Worker) Run(ctx context.Context) {
	// Unbuffered channel: dispatcher's `jobs <- job` blocks until a
	// runner reads. This is how we naturally throttle to N concurrent
	// scans without an explicit semaphore — runners do the gating by
	// not consuming.
	jobs := make(chan *db.DistributionJob)
	done := make(chan struct{})

	// Spawn N runners.
	runnersDone := make(chan struct{}, w.workers)
	for i := 0; i < w.workers; i++ {
		safego.Go(w.logger, "distribution-runner", func() { w.runner(ctx, jobs, runnersDone) })
	}

	// Dispatcher: claim loop with minimum-gap pacing (v0.21.3).
	//
	// endedByPanic is the panic that ended the dispatcher, when one did.
	// The dispatcher recovers a panic in each of its passes and goes on, so
	// this is a panic it could not recover there. It is written before done
	// is closed and read after.
	var endedByPanic any
	go func() {
		// The two closes are deferred first, so they run last: Run waits
		// on done, the runners end on jobs, and Run then logs its stop
		// and returns. A dispatcher that panicked has written its line
		// by then.
		defer close(jobs)
		defer close(done)
		defer safego.RecoverWith(w.logger, "distribution-dispatcher", func(r any) { endedByPanic = r })
		w.dispatcher(ctx, jobs)
	}()

	// Wait for dispatcher to exit (jobs closed), then drain runners.
	<-done
	for i := 0; i < w.workers; i++ {
		<-runnersDone
	}
	if endedByPanic != nil {
		// Not a stop: nothing claims any more, and only a restart brings
		// the worker back.
		w.logger.Error("distribution worker ended: its dispatcher panicked outside a pass and cannot go on — no repository is scanned for distribution until the process restarts",
			"panic", endedByPanic)
		return
	}
	w.logger.Info("distribution worker stopped")
}

// healthCheckInterval is the dispatcher's sleep between unhealthy
// re-checks. 60 seconds is small enough to resume promptly when the
// breaker (1-hour pause) closes, large enough to avoid spinning the
// CPU. v0.25.0.
const healthCheckInterval = 60 * time.Second

// dispatcher polls the store for new claims and forwards them to
// the runners via the jobs channel. Minimum-gap pacing means
// nextStartAllowed is stamped AFTER each successful start (an empty
// poll or a claim error consumes no gap — the v0.21.3 change from the
// ticker, whose tick they did consume). With scans of seconds and a due
// queue the gate fires between EVERY two starts, so it is the binding
// start-rate cap (120/hour at the 30 s default); the unbuffered send on
// jobs is the back-pressure when every runner is busy. Workers set
// concurrency, not the rate (review round 11 of the v0.29.68 batch).
//
// v0.25.0: also checks scanner.Healthy() before each claim and
// pauses entirely when the scanner reports unhealthy (currently:
// ecosyste.ms circuit breaker open). This prevents dispatching new
// repos into a known-bad upstream — without this, every repo
// dispatched during the breaker's 1-hour pause would get a
// "complete" scan stamped with no ecosyste.ms data, losing
// ecosyste.ms coverage for 180 days.
//
// Three exit conditions:
//   - ctx canceled (graceful shutdown)
//   - empty queue (sleeps briefly and re-polls)
//   - store error (logs and continues; transient DB issues shouldn't
//     stop the worker)
//
// A panic in one pass of the loop does not end the dispatcher: the pass
// recovers it, and the dispatcher rests and goes on (see pass below).
func (w *Worker) dispatcher(ctx context.Context, jobs chan<- *db.DistributionJob) {
	// nextStartAllowed gates the minimum gap between successful
	// starts. Initialized to time.Now() so the first claim fires
	// immediately.
	nextStartAllowed := time.Now()
	// unhealthyLogged ensures we emit the "scanner unhealthy" WARN
	// once per outage rather than once per check (1-hour outage at
	// 60s checks would otherwise produce 60 identical log lines).
	unhealthyLogged := false

	// passLog writes the line of a panic recovered in one pass. The line
	// carries the dispatcher's own label, as the line of a panic that ends
	// the dispatcher does, and says in "unit" that it was one pass.
	passLog := w.logger.With("unit", "dispatch pass")

	// pass is one turn of the loop: the gates, one claim and its handoff
	// to a runner. It reports whether the dispatcher must end, which only
	// a stop asks for.
	//
	// A pass that panics is treated as a claim that failed: the panic is
	// logged at ERROR, the dispatcher rests claimRetryRest and the next
	// pass starts. A pass holds a claim only while it hands it to a runner,
	// and nothing there can panic but the release of the stop arm itself.
	pass := func() (stop bool) {
		defer safego.RecoverWith(passLog, "distribution-dispatcher", func(any) {
			stop = !w.restAfterFailedClaim(ctx)
		})

		select {
		case <-ctx.Done():
			return true
		default:
		}

		// v0.25.0 health gate. Re-checked on every loop iteration so
		// recovery is observed within healthCheckInterval of the
		// breaker reopening.
		if !w.scanner.Healthy() {
			if !unhealthyLogged {
				w.logger.Warn("distribution dispatcher: scanner unhealthy — pausing dispatch until source recovers",
					"check_interval", healthCheckInterval)
				unhealthyLogged = true
			}
			select {
			case <-ctx.Done():
				return true
			case <-time.After(healthCheckInterval):
			}
			return false
		}
		if unhealthyLogged {
			w.logger.Info("distribution dispatcher: scanner healthy again — resuming dispatch")
			unhealthyLogged = false
		}

		// Wait until we're past nextStartAllowed.
		now := time.Now()
		if now.Before(nextStartAllowed) {
			wait := nextStartAllowed.Sub(now)
			select {
			case <-ctx.Done():
				return true
			case <-time.After(wait):
			}
		}

		job, err := w.store.ClaimNextDistributionRepo(ctx, w.cadence, w.immediatePartialReclaim)
		if err != nil {
			// Round-8 burn-down: a cancelled context is a `stop serve`, not a
			// defect. Only the log is suppressed — surrounding behaviour is
			// unchanged and the work is retried on the next cycle.
			if !errors.Is(err, context.Canceled) {
				w.logger.Warn("distribution dispatcher: claim failed", "error", err)
			}
			// Back off briefly to avoid spinning on a broken DB.
			return !w.restAfterFailedClaim(ctx)
		}
		if job == nil {
			// Queue empty: sleep before next poll. Conservative 30s
			// keeps the polling rate gentle on the DB when no work
			// is available.
			select {
			case <-ctx.Done():
				return true
			case <-time.After(30 * time.Second):
			}
			return false
		}

		// Hand the job to a runner.
		select {
		case <-ctx.Done():
			// ctx canceled while waiting for a runner: release the
			// claim so the row becomes immediately re-claimable.
			// The release has a bounded context of its own, which no stop
			// ends, so a release that fails is a failure. Its cancel is
			// deferred: the pass returns right after.
			relCtx, relCancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer relCancel()
			if err := w.store.ReleaseDistributionClaim(relCtx, job); err != nil { // a release, not a strike (pass 39)
				// Best-effort on stop; said, not silent (old problem O2).
				w.logger.Warn("distribution: releasing an unstarted claim on stop failed — its row lock is released when the connection closes",
					"repo_id", job.RepoID, "error", err)
			}
			return true
		case jobs <- job:
			// Stamp the next-start deadline AFTER the handoff so
			// the gate enforces minimum gap between successful
			// starts, not between poll attempts.
			if w.startInterval > 0 {
				nextStartAllowed = time.Now().Add(w.startInterval)
			}
		}
		return false
	}
	for !pass() {
	}
}

// restAfterFailedClaim waits claimRetryRest, the dispatcher's rest after a
// claim that failed and after a pass that panicked. It reports false when
// the worker is stopping.
func (w *Worker) restAfterFailedClaim(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(w.claimRetryRest):
		return true
	}
}

// releaseClaimAfterPanic rolls a claim back with nothing recorded, after a
// panic left its transaction open. It runs on a bounded context of its
// own: the caller's may have ended, and a rollback must not wait for good.
func (w *Worker) releaseClaimAfterPanic(job *db.DistributionJob) {
	relCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := w.store.ReleaseDistributionClaim(relCtx, job); err != nil {
		w.logger.Warn("distribution: releasing a claim after a panic failed — its row lock is released when the connection closes",
			"repo_id", job.RepoID, "error", err)
	}
}

// releaseClaim rolls a claim back with nothing recorded, on a bounded
// context of its own: the caller's may be used up or ended, and a rollback
// must not wait for good.
func (w *Worker) releaseClaim(job *db.DistributionJob, when string) {
	relCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := w.store.ReleaseDistributionClaim(relCtx, job); err != nil {
		w.logger.Warn("distribution: releasing a claim failed — its row lock is released when the connection closes",
			"repo_id", job.RepoID, "when", when, "error", err)
	}
}

// recordCompletionFailure records a scan whose completion write failed as
// a failed scan, through the write a scan error takes: a strike, the
// failure stamp the backoff counts from and, at the strike limit, the
// sideline. The store kept the claim when the write failed, so the record
// is made on the same claim, with the row still locked.
//
// Without it the claim was rolled back with nothing recorded and the
// repository stayed first in the claim order: it was scanned again at
// every start, for as long as its completion kept failing, and held every
// start while scans were shorter than the gap between starts.
//
// The record has a bounded context of its own, because the completion
// write may have used its window up. When the database cannot be reached
// the record fails too: that is logged, nothing is recorded and the claim
// is rolled back, as before. The dispatcher's pacing is untouched, so the
// next claim comes no sooner than the gap between starts.
func (w *Worker) recordCompletionFailure(job *db.DistributionJob) {
	failCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := w.store.RecordDistributionFailure(failCtx, job); err != nil {
		w.logger.Error("distribution: record failure also failed",
			"repo_id", job.RepoID, "error", err)
		// The failure record rolls the claim back when it fails; this
		// release is for a store that did not.
		w.releaseClaim(job, "after a failure record that failed")
	}
}

// jobLogger is the worker's logger for the recover line of one job: it adds
// the unit of work the panic was in and the claimed repository. The line
// carries the runner's own label.
func (w *Worker) jobLogger(job *db.DistributionJob, unit string) *slog.Logger {
	return w.logger.With("unit", unit, "repo_id", job.RepoID, "owner", job.RepoOwner, "repo", job.RepoName)
}

// runner reads jobs from the channel, runs the scanner, and routes
// the result to MarkComplete or RecordFailure. Loops until the
// jobs channel closes.
func (w *Worker) runner(ctx context.Context, jobs <-chan *db.DistributionJob, done chan<- struct{}) {
	// The answer to Run is deferred first, so it is sent last: Run counts
	// the runners that have ended, then logs its stop and returns. A runner
	// that panicked has written its line by then. The recover of safego.Go,
	// which launches this function, runs after every defer here, the send
	// included; it is left with a panic in the send itself.
	//
	// A panic in one scan does not reach this recover: processJob recovers
	// it and the loop takes the next job.
	defer func() { done <- struct{}{} }()
	defer safego.Recover(w.logger, "distribution-runner")

	for job := range jobs {
		w.processJob(ctx, job)
	}
}

// scan runs the scanner for one claimed repository. A scanner that panics
// is a scan that failed: the panic is logged at ERROR with the repository,
// and it comes back as the scan's error. processJob then treats it as it
// treats any scan error: a recorded failure (a strike, the backoff, the
// sideline at the strike limit), or a release when the worker is stopping.
// A repository whose data panics the scanner every time is therefore
// sidelined like any failing one and does not hold the head of the claim.
func (w *Worker) scan(ctx context.Context, job *db.DistributionJob) (distributions []model.PackageDistribution, manifests []model.DistributionManifest, complete bool, err error) {
	scanLog := w.jobLogger(job, "scan")
	defer safego.RecoverWith(scanLog, "distribution-runner", func(r any) {
		err = fmt.Errorf("the scan panicked: %v", r)
	})
	return w.scanner.Scan(ctx, job.RepoID, job.RepoOwner, job.RepoName, job.RepoGit)
}

// processJob runs the scanner against one claimed job and routes the
// outcome to the store. A shutdown during the scan RELEASES the claim
// — never a strike, never a partial snapshot stamped as this cycle's
// (pass 39); the bounded background window exists for the release and
// for a completion/failure write the parent ctx dies under mid-way.
//
// A completion write that returns an error is a failed scan too (see
// recordCompletionFailure), whether or not the worker is stopping: the
// write runs on a context a stop does not end, so a stop is never what
// failed it.
//
// A panic costs this job and nothing else. In the scan it is a failed scan
// (see scan). In the writes below it leaves the claim's transaction open,
// so the claim is rolled back with nothing recorded; a write that was
// part-way is undone with it. Either way the runner goes on to its next
// job.
func (w *Worker) processJob(ctx context.Context, job *db.DistributionJob) {
	bookkeepingLog := w.jobLogger(job, "scan bookkeeping")
	defer safego.RecoverWith(bookkeepingLog, "distribution-runner", func(any) {
		w.releaseClaimAfterPanic(job)
	})
	distributions, manifests, scanComplete, scanErr := w.scan(ctx, job)

	// completionCtx: a bounded background window for the bookkeeping
	// writes when the parent ctx dies AFTER the shutdown guard below —
	// the release itself, or a completion/failure write cut off
	// mid-statement. A shutdown DURING the scan releases by design
	// (pass 39): a partial snapshot must never rotate good current rows
	// to history.
	completionCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if ctx.Err() != nil {
		// Shutdown cut the scan short: neither a failure (a strike toward
		// the 10-strike sideline) nor a completion (a partial snapshot
		// stamped as this cycle's) — release the claim, the repo
		// re-claims next dispatch (pass 39).
		w.logger.Info("distribution scan interrupted by shutdown — claim released, no strike recorded",
			"repo_id", job.RepoID, "owner", job.RepoOwner, "repo", job.RepoName)
		if err := w.store.ReleaseDistributionClaim(completionCtx, job); err != nil {
			w.logger.Warn("distribution: claim release on shutdown failed — the row re-claims once its transaction is gone",
				"repo_id", job.RepoID, "error", err)
		}
		return
	}

	if scanErr != nil {
		w.logger.Warn("distribution scan failed",
			"repo_id", job.RepoID, "owner", job.RepoOwner, "repo", job.RepoName,
			"error", scanErr)
		if err := w.store.RecordDistributionFailure(completionCtx, job); err != nil {
			w.logger.Error("distribution: record failure also failed",
				"repo_id", job.RepoID, "error", err)
		}
		return
	}

	// v0.25.0: scanComplete is stamped into distribution_scan_complete
	// so the claim query can treat partial scans as immediately
	// re-eligible. Partial-scan rows still rotate to history on the
	// next full re-scan via the snapshot-replace path.
	if !scanComplete {
		w.logger.Info("distribution scan partial — will be re-collected once source recovers",
			"repo_id", job.RepoID, "owner", job.RepoOwner, "repo", job.RepoName,
			"distributions", len(distributions), "manifests", len(manifests))
	}

	if err := w.store.MarkDistributionComplete(completionCtx, job, distributions, manifests, scanComplete); err != nil {
		// The write runs on completionCtx, which a stop does not end, so a
		// stop that arrives during it is not what failed it: the failure is
		// the database's whether or not the worker is stopping, and it is
		// said at ERROR and takes its strike either way.
		w.logger.Error("distribution: mark complete failed — recorded as a failed scan",
			"repo_id", job.RepoID, "owner", job.RepoOwner, "repo", job.RepoName, "error", err)
		w.recordCompletionFailure(job)
		return
	}
	w.logger.Info("distribution scan complete",
		"repo_id", job.RepoID, "owner", job.RepoOwner, "repo", job.RepoName,
		"distributions", len(distributions), "manifests", len(manifests))
}
