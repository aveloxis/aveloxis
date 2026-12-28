// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package scheduler runs continuous collection backed by a Postgres priority queue.
//
// Design goals (contrast with Augur's Celery-based scheduler):
//   - Deterministic ordering: repos are collected in strict priority order.
//   - Priority boost: any repo can be pushed to the top via API or CLI at any time.
//   - Transparent: queue state lives in Postgres, queryable with plain SQL.
//   - Durable: survives restarts. No Celery, no RabbitMQ, no Redis.
//   - Scalable: multiple Aveloxis instances can share the same queue via SKIP LOCKED.
//   - Stale lock recovery: crashed workers' jobs are automatically re-queued.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pidfile"
	"github.com/aveloxis/aveloxis/internal/pkgid"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/platform/github"
	"github.com/aveloxis/aveloxis/internal/platform/gitlab"
	"github.com/aveloxis/aveloxis/internal/safego"
)

// Config configures the scheduler.
type Config struct {
	// Workers is the FLAG-RESOLVED concurrent collection goroutine
	// count: serve's --workers overrides collection.workers in main.go.
	// The one deliberate exception to the no-mirror rule (see below).
	Workers int

	// Scheduler-internal cadences with no aveloxis.json knob.
	PollInterval       time.Duration // how often to check for due jobs (default 10s)
	StaleLockTimeout   time.Duration // how long before reclaiming a locked job (default 1h)
	OrgRefreshInterval time.Duration // how often to re-scan orgs for new/renamed repos (default 4h)

	// Collection is the operator's aveloxis.json `collection` block —
	// THE single source for every runtime knob (v0.25.37, tech-debt
	// Action 1). The scheduler reads values through the CollectionConfig
	// accessors at the point of use so each default/clamp exists in
	// exactly one place. The pre-v0.25.37 45-field mirror struct was a
	// proven incident generator: mailing_list_backfill_months was
	// silently defeated for weeks by a duplicate clamp, and the
	// v0.23.7 scancode immediate-kill default was still being re-clamped
	// 0→30m here when the mirror was removed. Do NOT add per-knob
	// fields to this struct — the mirror-detector tripwire
	// (config_collapse_test.go) fails the build if you do.
	Collection *config.CollectionConfig

	// Mail is the operator's aveloxis.json `mail` block (same
	// single-source pattern as Collection — read through its
	// accessors at the point of use, never mirrored per-knob).
	// Drives the v0.27.12 operator vulnerability digest; nil or an
	// empty OperatorEmail disables it.
	Mail *config.MailConfig

	// GitLab is the operator's aveloxis.json `gitlab` block (same
	// single-source pattern). Its base_url names the ONE GitLab instance
	// the GitLab API keys belong to; the legacy GitLab group refresh only
	// sends those keys to that instance's host (v0.29.11).
	GitLab *config.PlatformConfig

	// GitHub is the operator's aveloxis.json `github` block — the same
	// rule as GitLab, for the same reason (v0.29.57). Its base_url names
	// the host the GitHub keys belong to, which for a self-hosted
	// deployment is GitHub Enterprise. Before this field, clients were
	// hardcoded to api.github.com, so an Enterprise deployment sent its
	// token to public GitHub. Empty or nil keeps the public default.
	//
	// SCOPE, because a partial fix that reads as complete is worse than an
	// open one: this covers the clients the SCHEDULER builds — both org
	// scans and the analysis client — and, since v0.29.57, the two it hands
	// its keys to (the breadth worker and the commit resolver, whose
	// constructors now take the host) plus the scorecard API-spend probe.
	// TestSchedulerGitHubKeysNeverTravelWithoutTheHost enforces that.
	//
	// Every client built from this deployment's GitHub keys now takes the
	// configured host: the scheduler's own, the breadth worker, the commit
	// resolver, the scorecard API-spend probe, the CLI collect and org-add
	// paths, and the web server's org scan. What remains of worklist item
	// 34 is the scorecard SUBPROCESS, which resolves its own host from the
	// repo URL and its environment — it is not routed, so remote mode is
	// REFUSED when the configured host is not public GitHub and the token
	// is not lent at all (collector.remoteScorecardSupported).
	GitHub *config.PlatformConfig
}

// DigestMailer is the narrow mailer surface the digest ticker needs
// (v0.25.38 role-interface pattern). *mailer.Mailer satisfies it via
// the SendVulnerabilityDigest adapter in cmd/aveloxis/main.go. Exported so
// that wiring can be tested there (TestProcessMailWiring).
type DigestMailer interface {
	SendVulnerabilityDigest(to string, since time.Time, top, items []db.VulnDigestItem, topWaiting int) error
	// ItemLimit is how many findings one digest names (0: no limit). The
	// top section is planned to it (planTopSection).
	ItemLimit() int
	// Deliverable reports whether a digest to `to` could reach SMTP at all
	// (mailer.Mailer.Deliverable), checked once before the ticker starts.
	Deliverable(to string) error
}

// Scheduler polls the Postgres-backed queue and dispatches collection workers.
type Scheduler struct {
	// background tracks the long-lived pools Run spawns (scancode worker,
	// mailing-list loops) so the shutdown arm can wait for their
	// post-cancel bookkeeping — lock releases on Background contexts —
	// before it closes the pgx pool (pass 38: the releases raced the
	// close and lost, turning every "lock cleared" into a WARN + a
	// stale-gate wait).
	background sync.WaitGroup

	store    *db.PostgresStore
	ghClient platform.Client
	glClient platform.Client
	ghKeys   *platform.KeyPool
	glKeys   *platform.KeyPool // the legacy GitLab group refresh and the GitLab org pass (v0.29.11)
	// ghOrgClient is the hookless client the org passes list through
	// (githubOrgClient), built once.
	ghOrgClient     *github.Client
	ghOrgClientOnce sync.Once
	logger          *slog.Logger
	cfg             Config
	workerID        string

	// scorecardSem bounds concurrent scorecard SUBPROCESSES across the
	// worker pool (collection.scorecard_max_concurrent, 2026-09-12). A
	// subprocess cannot hold a KeyPool lease, so the pool's in-flight
	// ceilings cannot see it; this is its ceiling. Sized once in
	// NewWithKeys from the effective config value.
	scorecardSem chan struct{}

	// analysisGitHubAPI (v0.29.56) is the one key-pooled GitHub REST client
	// every analysis shares for the libyear lookups GitHub hosts (Go module
	// licenses, SwiftPM releases). Built once: a client per repo would open
	// a transport per job. nil without GitHub keys.
	analysisGitHubAPI *platform.HTTPClient

	// matviewPending is set by the weekly matview ticker and cleared by the
	// rebuild goroutine. The poll loop starts the rebuild once active worker
	// count drops below the ShouldStartMatviewRebuild threshold — see
	// matview_gate.go for the design rationale.
	matviewPending atomic.Bool
	// matviewLastRebuild is when this process last ended a rebuild attempt,
	// in Unix nanoseconds; zero when it has ended none. The rebuild
	// goroutine writes it and the run loop reads it at its hourly check, so
	// it is atomic. An attempt that failed or panicked counts as one: see
	// matviewRebuildOwed.
	matviewLastRebuild atomic.Int64

	// dbHealthy gates new collection on database availability. The
	// runDBHealthMonitor goroutine probes the DB and flips this; fillWorkerSlots
	// refuses to claim new work while it's false. This turns a Postgres restart
	// (the nightly unattended-upgrades/needrestart event) from a 500K-line
	// connection-error storm + reconnect deadlock pile-up into a clean
	// pause/resume. Starts true (the DB was reachable at startup).
	dbHealthy atomic.Bool

	// apiClaimsPaused tracks the v0.27.34 API-outage claim pause for
	// transition-only logging (the pool logs trip/recovery; this logs
	// the scheduler-side effect exactly once per state change).
	apiClaimsPaused atomic.Bool

	// v0.27.40 single-flight guards for the ticker-fired background
	// tasks (see singleFlight).
	enrichmentActive atomic.Bool
	// gitLabEnrichmentRefused: the WARN that the GitLab half is off (the
	// configured instance is not the recorded one) has been written. Once
	// per process: the tick comes round every half hour.
	gitLabEnrichmentRefused atomic.Bool
	// gitLabEnrichRests: the GitLab lookups that got no answer, each
	// resting before it is asked again. Touched only by the enrichment
	// tick, which is single-flight.
	gitLabEnrichRests   *collector.LookupRests
	activityClassActive atomic.Bool
	activityHistActive  atomic.Bool
	searchActive        atomic.Bool
	goneRecheckActive   atomic.Bool
	affiliationsActive  atomic.Bool
	// v0.29.58 review round 5: the three ticker arms that spawned bare
	// (and could stack a second run over a long first one — a second
	// pooled connection each) join the single-flight set.
	orgRefreshActive      atomic.Bool
	stagingCleanupActive  atomic.Bool
	xidStatusActive       atomic.Bool // worklist item 78
	addRequestRetryActive atomic.Bool // O17
	vulnDigestActive      atomic.Bool
	breadthActive         atomic.Bool
	// v0.29.61: the supply-chain view refresh (its own cadence, apart from
	// the weekly 8Knot rebuild).
	supplyChainRefreshActive atomic.Bool
	// supplyChainRequested: a refresh was asked for outside the schedule
	// (requestSupplyChainRefresh).
	supplyChainRequested atomic.Bool
	// A REQUESTED refresh that failed is asked for again, after a rest
	// that grows with the failures in a row (review round 2: it was taken
	// up again at every settle interval, five minutes, for as long as the
	// fault lasted). supplyChainRetryAt is the Unix nanosecond before
	// which a request is left waiting.
	supplyChainRefreshFailures atomic.Int32
	supplyChainRetryAt         atomic.Int64
	// refreshSupplyChain is the refresh itself; nil is
	// db.RefreshSupplyChainViews, which is what serve runs (a test seam:
	// review round 1, B9, the failure path of a requested refresh). Read
	// through supplyChainRefresher.
	refreshSupplyChain func(ctx context.Context, pg *db.PostgresStore, logger *slog.Logger) error
	// v0.27.52: guards the orgRefreshTicker's unscoped full pass.
	// v0.27.83: the poll-tick demand scan (maybeScanNewOrgs) runs
	// under its OWN flag below — sharing this one meant an org
	// registered mid-pass waited for the ENTIRE fleet pass before its
	// ~10s pickup. Overlap between the two passes is safe: every
	// write in the scan path is idempotent (ON CONFLICT), and the
	// demand pass is scoped to never-scanned rows.
	userOrgScanActive   atomic.Bool
	userOrgDemandActive atomic.Bool

	// ghAPIBase is the GitHub REST base URL the org scan enumerates
	// against — "https://api.github.com" in production, an httptest
	// server in the v0.27.83 dedup behavioral suite.
	ghAPIBase string

	// v0.27.35 large-repo skip (collection.skip_largest_percent): the
	// cached top-N% repo_id set excluded from claims, refreshed lazily
	// on a 6-hour horizon (fleet composition changes on collection
	// cadence — days — so anything fresher buys nothing). Guarded by
	// largeSkipMu; empty slice = disabled or nothing qualifies.
	largeSkipMu        sync.Mutex
	largeSkipIDs       []int64
	largeSkipRefreshed time.Time

	// digestMailer + digestStampPath drive the v0.27.12 operator
	// vulnerability digest. mailer is injected via SetDigestMailer
	// from runServe; stampPath defaults to ~/.aveloxis/vuln-digest-last
	// and is overridable in tests.
	digestMailer    DigestMailer
	digestStampPath string

	// breadthWorker is constructed ONCE and reused across ticks
	// (v0.27.18). The pre-v0.27.18 runBreadth built a NEW
	// BreadthWorker every tick, so the v0.22.12 circuit-breaker
	// pause (circuitOpenUntil on the worker struct) never persisted
	// across ticks — a GitHub-side 5xx storm re-tripped from scratch
	// every 15 minutes instead of pausing for its full hour.
	breadthWorker *collector.BreadthWorker

	// osvCache (v0.27.21 C0) is the process-wide OSV answer cache
	// shared by every vulnerability scan — the politeness layer the
	// Phase C plan requires before any transitive rollout, and an
	// immediate ~5×/~94× traffic cut on the direct workload.
	osvCache *collector.OSVCache
	// slots is each running job's start and phase (worklist item 77).
	slots jobSlots
}

// SetDigestMailer injects the operator-notification mailer (v0.27.12).
// runServe always injects one (wireDigestMailer); whether the digest
// ticker runs is decided once, at Run, by vulnDigestReady.
func (s *Scheduler) SetDigestMailer(m DigestMailer) {
	s.digestMailer = m
}

// New creates a scheduler.
func New(store *db.PostgresStore, ghClient, glClient platform.Client, logger *slog.Logger, cfg Config) *Scheduler {
	return NewWithKeys(store, ghClient, glClient, nil, nil, logger, cfg)
}

// githubAPIBase is the REST host the scheduler's own GitHub clients target:
// the operator's github.base_url when set, else public GitHub. One helper so
// the org scan and the analysis client cannot diverge (v0.29.57 — they were
// both hardcoded, which sent Enterprise tokens to api.github.com).
func githubAPIBase(cfg Config) string {
	return cfg.GitHub.GitHubAPIBase()
}

// NewWithKeys creates a scheduler with the GitHub key pool (commit
// resolution, org scans, breadth, scorecard loans) and the GitLab key pool
// (the legacy GitLab group refresh — v0.29.11: it used the GitHub pool).
func NewWithKeys(store *db.PostgresStore, ghClient, glClient platform.Client, ghKeys, glKeys *platform.KeyPool, logger *slog.Logger, cfg Config) *Scheduler {
	if cfg.Workers < 1 {
		cfg.Workers = 1
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 10 * time.Second
	}
	if cfg.StaleLockTimeout == 0 {
		cfg.StaleLockTimeout = 1 * time.Hour
	}
	if cfg.OrgRefreshInterval == 0 {
		cfg.OrgRefreshInterval = 4 * time.Hour
	}
	// Collection knobs are NOT defaulted here — their defaults live in
	// exactly one place, the CollectionConfig accessors (v0.25.37).
	// Re-clamping here is how the v0.23.7 scancode immediate-kill
	// default got silently defeated (0 → 30m) for two months.
	if cfg.Collection == nil {
		defaults := config.DefaultConfig().Collection
		cfg.Collection = &defaults
	}

	// Phase 0: the key-pool summary drains the GitHub pool's reset-agreement
	// counts, so that pool — and only it — records them (review round 1 F2).
	if ghKeys != nil {
		ghKeys.RecordResetAgreement()
	}

	hostname, hostErr := os.Hostname()
	if hostErr != nil {
		// 0.29.335: said, not dropped. The worker id is then "-HHMMSS".
		logger.Warn("the host name could not be read — this scheduler's worker id carries none", "error", hostErr)
	}
	workerID := hostname + "-" + time.Now().Format("150405")

	s := &Scheduler{
		store:    store,
		ghClient: ghClient,
		glClient: glClient,
		ghKeys:   ghKeys,
		glKeys:   glKeys,
		logger:   logger,
		cfg:      cfg,
		workerID: workerID,
		// Overridable in tests so the org scan can run against an
		// httptest GitHub (v0.27.83 dedup behavioral suite).
		ghAPIBase:    githubAPIBase(cfg),
		scorecardSem: make(chan struct{}, cfg.Collection.ScorecardMaxConcurrentValue()),
	}

	if ghKeys != nil {
		s.analysisGitHubAPI = platform.NewHTTPClient(s.ghAPIBase, ghKeys, logger, platform.AuthGitHub)
	}

	// Install a permanent-redirect hook on both platform clients so that a
	// 301/308 observed mid-collection surfaces as a WARN log. We do NOT
	// auto-update repos.repo_git here — prelim.RunPrelim already owns
	// repo-rename detection at job start, and mutating repo identity
	// mid-job risks splitting collected rows between old and new names.
	// The log gives operators a signal; automated action is deferred.
	// Both values are host-checked by the client before any request (a
	// Location carrying userinfo is refused), so the redaction is the
	// identity here — named and wrapped so the URL-log pin sees the site
	// (round 3 on the 5268977585 fixes).
	renameHook := func(fromURL, toURL string) {
		s.logger.Warn("permanent redirect observed during collection — possible repo rename",
			"from", platform.RedactURLUserinfo(fromURL), "to", platform.RedactURLUserinfo(toURL),
			"note", "prelim handles repo renames at job start; this may indicate a rename that occurred mid-collection")
	}
	if ghClient != nil {
		ghClient.OnPermanentRedirect(renameHook)
	}
	if glClient != nil {
		glClient.OnPermanentRedirect(renameHook)
	}

	return s
}

// Run starts the scheduler loop. Blocks until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context) {
	s.logger.Info("scheduler started",
		"workers", s.cfg.Workers,
		"poll_interval", s.cfg.PollInterval,
		"recollect_after", s.cfg.Collection.RecollectAfterDuration(),
		"worker_id", s.workerID,
		"force_full_collection", s.cfg.Collection.ForceFullCollection,
	)
	if s.cfg.Collection.ForceFullCollection {
		s.logger.Warn("FORCE FULL COLLECTION enabled — all repos will be fully re-collected. Set collection.force_full to false in aveloxis.json after this pass completes.")
	}

	// v0.27.96 (log-the-effective-value): state the matview schedule the
	// scheduler will ACTUALLY follow. Found live 2026-08-18: the operator
	// set matview_rebuild_day to "disable" (unrecognized pre-v0.27.96),
	// the accessor silently fell back to Saturday, and the 11-hour weekly
	// rebuild kept firing with no runtime signal that the disable hadn't
	// taken effect. This line — and the WARN below — is that signal.
	effectiveDay := s.cfg.Collection.MatviewRebuildWeekday()
	dayName := "DISABLED"
	if effectiveDay >= 0 {
		dayName = time.Weekday(effectiveDay).String()
	}
	s.logger.Info("matview rebuild schedule",
		"configured_value", s.cfg.Collection.MatviewRebuildDay,
		"effective_day", dayName,
		"skip_dm_aggregates", s.cfg.Collection.MatviewRebuildSkipDMAggregates)
	if !s.cfg.Collection.MatviewRebuildDayRecognized() {
		s.logger.Warn("matview_rebuild_day value not recognized — falling back to Saturday; use a weekday name or disabled/disable/none/off",
			"configured_value", s.cfg.Collection.MatviewRebuildDay)
	}
	// The supply-chain views' cadence is logged as the EFFECTIVE value
	// (SR-10), beside the 8Knot schedule it is independent of.
	if interval, on := s.cfg.Collection.SupplyChainRefreshInterval(); on {
		s.logger.Info("supply-chain view refresh schedule", "effective_interval", interval, "configured_hours", supplyChainConfiguredHours(s.cfg.Collection))
	} else {
		s.logger.Info("supply-chain view refresh DISABLED by collection.supply_chain_refresh_hours = 0 — `aveloxis refresh-views --set supply-chain` refreshes them by hand")
	}

	// On startup: release any stale locks BEFORE processing leftover
	// staging (the monthly tool-update check follows them). Lock recovery
	// is a single UPDATE that takes milliseconds; leftover staging
	// can block for many minutes on a realistic backlog. Running
	// lock recovery first gets the queue into a correct state
	// immediately — monitor shows accurate "collecting" counts,
	// orphaned jobs from a crashed prior process stop appearing as
	// in-flight, and the next fillWorkerSlots tick sees reality.

	// Immediately reclaim the locks held by other worker IDs — a fresh
	// process has no legitimate in-flight work of its own, so a previous
	// serve's locks are stale without waiting for the 1-hour timeout. This
	// fixes repos stuck in 'collecting' after a restart. The one exception
	// is a live heal-collection-gaps run's parked rows (HealWorkerIDPrefix
	// owner with a heartbeat inside StaleLockTimeout), left to it (item 54).
	recovered, err := s.store.RecoverOtherWorkerLocks(ctx, s.workerID, s.cfg.StaleLockTimeout)
	if errors.Is(err, context.Canceled) {
		return // shutdown during startup
	}
	if err != nil {
		s.logger.Error("failed to recover other workers' locks", "error", err)
	} else if recovered > 0 {
		s.logger.Warn("recovered stale locks from previous process on startup",
			"count", recovered, "current_worker", s.workerID)
	}

	s.recoverStale(ctx)
	s.releaseOurLocks(ctx)

	// The monthly tool-update check runs AFTER the queue is corrected (batch
	// 4a review round 12: it ran first, unbounded and ctx-less, so a
	// module-proxy or PyPI stall held lock recovery and a `stop serve`
	// orphaned the subprocess); every leg is bounded and cancels with ctx.
	collector.CheckAndUpdateTools(ctx, s.logger)

	// Recompute due_at = last_collected + recollectAfter for already-queued
	// rows so a changed days_until_recollect takes effect immediately. Without
	// this, due_at is baked in by CompleteJob under the old setting and stays
	// that way until each repo's next completion — which defeats the point of
	// changing the cooldown in the config.
	//
	// Runs BEFORE processLeftoverStaging (v0.18.26). Previously this was
	// called after the drain, which meant a restart with a non-empty staging
	// backlog silently delayed the realignment by however long ProcessRepo
	// took across every repo with unprocessed rows — minutes to hours on a
	// large fleet. During that window the monitor's Due column showed stale
	// due_at values, and operators reasonably concluded "config change
	// didn't take effect." Realignment is a single UPDATE; it has no data
	// dependency on staging being drained, so it goes first and is visible
	// within seconds of restart. The drain set is lock-parked before the
	// background drain launches (below), so fillWorkerSlots never claims a
	// repository mid-drain; everything else is claimable at once.
	realigned, err := s.store.RealignDueDates(ctx, s.cfg.Collection.RecollectAfterDuration(),
		s.cfg.Collection.ArchivedRecollectMultiplierValue())
	if errors.Is(err, context.Canceled) {
		return // shutdown during startup
	}
	if err != nil {
		s.logger.Error("failed to realign queue due_at from config", "error", err)
	} else if realigned > 0 {
		// v0.28.1 (A7): log the EFFECTIVE multiplier alongside — the
		// stretch is applied inside the store's due_at writers.
		s.logger.Info("realigned queue due_at from current days_until_recollect",
			"rows_updated", realigned, "recollect_after", s.cfg.Collection.RecollectAfterDuration(),
			"archived_recollect_multiplier", s.cfg.Collection.ArchivedRecollectMultiplierValue())
	}

	// v0.27.39 (summary/18 Phase 2): stranded-repo gauge. Non-archived
	// repos with no queue row are invisible to the scheduler forever
	// (rename-duplicate leftovers from prelim's skip+dequeue, plus
	// lost enqueues). Observation only — consolidating a data-bearing
	// duplicate is a deliberate operator action (reconcile-repos), and
	// auto-enqueueing a rename duplicate would re-collect a duplicate.
	stranded, serr := s.store.CountStrandedRepos(ctx)
	if errors.Is(serr, context.Canceled) {
		return // shutdown during startup
	}
	if serr != nil {
		s.logger.Warn("stranded-repo gauge failed", "error", serr)
	} else if stranded > 0 {
		s.logger.Warn("non-archived repos with no collection_queue row — invisible to the scheduler",
			"count", stranded, "action", "aveloxis reconcile-repos --dry-run")
	}

	// Identify the leftover-staging drain set and lock-park those repos
	// as status='collecting', locked_by='<workerID>:drain' BEFORE
	// launching the background drain. The lock keeps fillWorkerSlots
	// (which only claims status='queued') from racing the goroutine
	// and triggering CollectRepo.PurgeStagedForRepo, which would wipe
	// the in-flight staging rows. As each repo finishes draining, the
	// goroutine releases its lock so it rejoins the queue mid-drain.
	//
	// v0.18.29 change from v0.18.28: the drain used to run synchronously
	// here, blocking fillWorkerSlots for hours on a backlogged fleet
	// (production observed 33+ hours per repo, ~3 days total). Moving
	// it to a goroutine unblocks worker scheduling immediately while
	// keeping data-integrity intact via the lock-park.
	drainSet, lockErr := s.identifyLeftoverDrainSet(ctx)
	if errors.Is(lockErr, context.Canceled) {
		return // shutdown during startup
	}
	if lockErr != nil {
		s.logger.Warn("failed to identify leftover drain set; skipping drain this cycle", "error", lockErr)
	} else if len(drainSet) > 0 {
		locked, lockErr := s.store.LockReposForDrain(ctx, drainSet, s.workerID)
		if errors.Is(lockErr, context.Canceled) {
			return // shutdown during startup
		}
		if lockErr != nil {
			s.logger.Error("failed to lock-park leftover drain set; falling back to synchronous drain to preserve data integrity", "error", lockErr)
			s.processLeftoverStaging(ctx)
		} else if len(locked) > 0 {
			s.logger.Info("launching background leftover-staging drain", "repos", len(locked))
			// Tracked (v0.29.64): shutdown waits for the drain to leave its
			// current repo (up to the bounded shutdown wait) before
			// releasing the parked set.
			s.goTracked("leftover-staging-drain", func() { s.processLeftoverStagingBackground(ctx, locked) })
		}
	}

	sem := make(chan struct{}, s.cfg.Workers)

	pollTicker := time.NewTicker(s.cfg.PollInterval)
	defer pollTicker.Stop()

	recoveryTicker := time.NewTicker(5 * time.Minute)
	defer recoveryTicker.Stop()

	orgRefreshTicker := time.NewTicker(s.cfg.OrgRefreshInterval)
	defer orgRefreshTicker.Stop()
	// Run org refresh once on startup too.
	s.singleFlight(&s.orgRefreshActive, "org-refresh", func() { s.refreshOrgs(ctx) })

	// Contributor breadth: discovers cross-repo activity for
	// every contributor with a gh_login. v0.20.17: cadence and
	// batch size are now config-driven (default 15min / 2000
	// per tick / 7-day cooldown). The pre-fix hardcoded
	// 6h/100/no-cooldown capped throughput to 400 contribs/day
	// and left zero-event contributors stuck at the queue head
	// forever.
	breadthTicker := time.NewTicker(s.cfg.Collection.BreadthIntervalDuration())
	// v0.27.57: contribution-activity classification sweep (GraphQL
	// contributionsCollection). Cadence constants derived in
	// activity_classification.go.
	activityTicker := time.NewTicker(activityCheckInterval)
	defer activityTicker.Stop()
	// v0.27.58: daily contributor-history sweep (bootstrap + quarterly
	// re-audit in one claim mechanism; constants derived in
	// activity_history.go).
	historyTicker := time.NewTicker(s.cfg.Collection.ActivityHistoryIntervalValue())
	defer historyTicker.Stop()
	defer breadthTicker.Stop()
	// 2026-09-12: per-key pool summary. The observability the production
	// analysis lacked — an aggregate "270,000 remaining, 54 alive" reads
	// the same whether load is even or 96% on one key.
	keyPoolTicker := time.NewTicker(keyPoolSummaryInterval)
	defer keyPoolTicker.Stop()
	s.logIdleGitHubTasks() // once, before the tickers (items 40/21)
	// v0.27.18: construct the breadth worker ONCE, here (not lazily in
	// runBreadth, which runs in a per-tick goroutine — lazy init would
	// race). The circuit-breaker pause lives on this struct and now
	// survives across ticks.
	if s.osvCache == nil {
		s.osvCache = collector.NewOSVCache()
	}
	if s.ghKeys != nil && s.breadthWorker == nil {
		s.breadthWorker = collector.NewBreadthWorker(s.store, s.ghKeys, s.ghAPIBase, s.logger).
			WithFetchConcurrency(s.cfg.Collection.BreadthFetchConcurrencyOrDefault())
	}

	// v0.21.0 — ScancodeWorker goroutine. Runs its own pool of N
	// scancode runners (default 2, configurable via
	// collection.scancode_workers) with a 6-month default cadence
	// and 90-second start-pacing. Decoupled from the main worker
	// pool so a slow scancode run on one repo can't stall main
	// collection across the fleet. See docs/architecture/scancode.md.
	//
	// v0.27.6: options built via the shared ScancodeOptionsFromConfig
	// mapping so this spawn site and the dedicated
	// `aveloxis scancode-worker` command can never drift.
	//
	// scancode_workers: 0 (EXPLICIT in aveloxis.json — an absent key
	// keeps the DefaultConfig value of 2) disables the pool on this
	// process. That's the dedicated-scancode-host recipe: the primary
	// server sets 0 and the adjacent machine runs
	// `aveloxis scancode-worker` against the shared DB. See
	// docs/guide/dedicated-scancode-host.md. Pre-v0.27.6 an explicit
	// 0 was silently clamped to 2 by the accessor — surprise workers
	// on a host the operator tried to opt out.
	if s.cfg.Collection.ScancodeWorkers == 0 {
		s.logger.Info("scancode worker disabled on this process (scancode_workers: 0) — run `aveloxis scancode-worker` on a dedicated host instead")
	} else {
		scancodeWorker := collector.NewScancodeWorker(
			s.store, s.logger,
			collector.ScancodeOptionsFromConfig(s.cfg.Collection),
		)
		safego.Go(s.logger, "scancode-worker", func() { scancodeWorker.Run(ctx) })
		// Track the worker's DB bookkeeping, not its return: Run also
		// removes clone dirs (minutes on a spinning disk) which need no
		// pool (pass 39).
		s.goTracked("scancode-bookkeeping-wait", func() { <-scancodeWorker.BookkeepingDone() })
	}

	// v0.24.0 — DistributionWorker goroutine. Off by default; only
	// spawned when collection.distribution_tracking_enabled = true.
	// Records evidence of where each repo is published via package
	// managers (deps.dev, ecosyste.ms, GitHub Packages, release
	// assets) plus in-repo manifest evidence. Independent of every
	// other collection workload; failures here cannot affect main
	// collection.
	if s.cfg.Collection.DistributionTrackingEnabled {
		s.spawnDistributionWorker(ctx)
	}

	// v0.25.7 MailingListWorker: ingests mailing-list archives (Apache
	// Pony Mail) into email_message + messages. Off by default; depends on
	// a populated per-PMC repo_group (load-foundation-orgs). Independent
	// of the per-repo collection pipeline.
	if s.cfg.Collection.MailingListEnabled {
		s.spawnMailingListWorker(ctx)
	}
	if s.cfg.Collection.JiraEnabled {
		s.spawnJiraWorkers(ctx)
	}

	// Materialized view rebuild: check hourly, run on Saturdays.
	// Collection is suspended during the rebuild.
	matviewCheckTicker := time.NewTicker(1 * time.Hour)
	defer matviewCheckTicker.Stop()

	// Staging table cleanup: delete processed rows older than 7 days
	// so the table doesn't accumulate bloat indefinitely. v0.18.15
	// observed a 21.5M-row table on a long-running deployment
	// (PurgeStagedProcessed was defined but wired to nothing),
	// enough to visibly slow every staging INSERT and DELETE.
	// Hourly keeps the bloat bounded with negligible overhead.
	stagingCleanupTicker := time.NewTicker(hourlyMaintenanceInterval)
	defer stagingCleanupTicker.Stop()

	// Thin contributor enrichment: runs on a single goroutine at a
	// scheduled cadence (default 30 min). v0.18.29 moved this off the
	// per-job hot path — running it inside runJob meant 120 workers
	// each fired EnrichThinContributors(14000) after their tiny repo
	// finished, attempting ~1.68M REST calls in parallel and
	// exhausting all GitHub keys in ~11 minutes (production verified).
	enrichTicker := time.NewTicker(s.cfg.Collection.EnrichIntervalDuration())
	defer enrichTicker.Stop()

	// v0.27.12: operator vulnerability digest. The ticker fires
	// hourly as a CHECK cadence; runVulnDigest itself enforces the
	// configured interval (default 24h) via the stamp file, sends
	// only when new findings exist, and advances the window
	// monotonically. Disabled entirely (channel stays nil) unless
	// vulnDigestReady says a digest could be delivered.
	vulnDigestC, stopVulnDigest := s.startVulnDigest()
	defer stopVulnDigest()

	// v0.29.61: the supply-chain views refresh on their own cadence
	// (collection.supply_chain_refresh_hours), never inside the weekly
	// 8Knot rebuild. One refresh at startup covers the downtime a restart
	// adds to the views' age (a nil channel when the cadence is off).
	supplyChainC, stopSupplyChain := supplyChainRefreshTicker(s.cfg.Collection)
	defer stopSupplyChain()
	if supplyChainStartupRefresh(supplyChainC != nil, s.store.SupplyChainViewsBuiltThisRun()) {
		s.singleFlight(&s.supplyChainRefreshActive, "supply-chain-refresh", func() { s.runSupplyChainRefresh(ctx) })
	} else if supplyChainC != nil {
		s.logger.Info("every supply-chain view was built by this start (with data) — startup refresh skipped; the next one is on the cadence")
	}

	// 0.29.246: refreshes asked for by the settler and the re-linker are
	// looked at no more often than the settler's interval, and not at all
	// when the scheduled refresh is off (collection.supply_chain_refresh_hours
	// = 0 turns both off: repository pages and package views then disagree
	// until a manual refresh).
	var supplyChainRequestC <-chan time.Time
	if supplyChainC != nil {
		requestTicker := time.NewTicker(s.cfg.Collection.AdvisorySettleInterval())
		defer requestTicker.Stop()
		supplyChainRequestC = requestTicker.C
	}

	// v0.19.2: search-resolve background task. Takes contributors
	// with email but no gh_user_id, calls /search/users?q=email at
	// controlled rate (search API is 30/min/token — separate from
	// the core 5000/hour budget), and backfills gh_user_id on
	// successful matches WITHOUT changing cntrb_id or cntrb_login
	// (those would orphan FK refs / trip the partial unique index).
	searchResolveTicker := time.NewTicker(s.cfg.Collection.SearchResolveIntervalDuration())
	defer searchResolveTicker.Stop()
	// 0.30.5: the commit resolver's hold on an author address GitHub
	// answered "no account" for. The effective value (it has no
	// configuration key), logged at start as the other cadences are.
	collector.LogUnresolvedAddressHold(s.logger)

	// v0.19.7: contributor_affiliations population. Was per-job
	// (Phase 5b in runJob), where every of N workers fired
	// PopulateAffiliations after every repo completed. The function
	// scans the global contributors table and INSERTs (ca_domain,
	// company) pairs racing on UNIQUE (ca_domain), producing the
	// ShareLock contention the operator's pg_locks watch caught on
	// 2026-05-08. As a periodic singleton, one writer at a time
	// touches the table — contention disappears. The map only changes
	// when contributor enrichment data changes (bounded by the 30-day
	// cntrb_last_enriched_at cooldown), so hourly cadence is plenty
	// fresh.
	affiliationsTicker := time.NewTicker(s.cfg.Collection.AffiliationIntervalDuration())
	defer affiliationsTicker.Stop()

	// v0.29.7: gone-repo recheck. A 404/410/451 dequeues a repo, so this
	// ticker is the only automatic path by which a re-publicized
	// repository returns to collection (cadence + batch derived in
	// gone_recheck.go). Disabled → nil channel, never selected.
	var goneRecheckC <-chan time.Time
	if s.cfg.Collection.GoneRepoRecheckEnabled() {
		goneRecheckTicker := time.NewTicker(goneRecheckTick)
		defer goneRecheckTicker.Stop()
		goneRecheckC = goneRecheckTicker.C
	}
	s.logger.Info("gone-repo recheck",
		"enabled", s.cfg.Collection.GoneRepoRecheckEnabled(),
		"recheck_every", s.cfg.Collection.GoneRepoRecheckInterval(),
		"tick", goneRecheckTick, "batch_per_tick", goneRecheckBatch)

	// v0.23.0: kick off the repo-metadata backfill in the background.
	// Per operator direction "for those repos already collected, we
	// need to go get that information on the next restart" — this
	// runs once at startup and exits when all repos with empty
	// description+primary_language have been processed. Heavily
	// rate-limited (one FetchRepoInfo per second) so it does not
	// compete with main collection traffic for API budget.
	// Idempotent: each restart re-targets only repos still missing
	// the data, so a partial run from a prior restart picks up
	// where it left off.
	safego.Go(s.logger, "repo-metadata-backfill", func() { s.runRepoMetadataBackfill(ctx) })

	// v0.29.173: the package-key fill (summary/70, 4.2). One-shot: it
	// walks the inventory and the lockfile packages once, to give a key to
	// rows written before 0.29.172, and exits; a start that finds it
	// complete does nothing. It claims no collection job. The effective
	// step is logged here, where it is used.
	keyFillRows := s.cfg.Collection.PackageKeyFillRowsOrDefault()
	s.logger.Info("package-key fill", "rows_per_step", keyFillRows, "pause", packageKeyFillPause)
	safego.Go(s.logger, "package-key-fill", func() {
		runPackageKeyFill(ctx, s.store, s.logger, keyFillRows, packageKeyFillPause, func() {
			// 0.29.253: the fleet's package views can be matched to the
			// declarations only when they were built or refreshed after
			// the fills completed. If they were not, ask for a refresh
			// (with the scheduled refresh off, the next manual one does it).
			keyed, err := s.store.SupplyChainViewsKeyed(ctx)
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return
			}
			if err != nil {
				s.logger.Warn("package-key fill: whether the supply-chain views are keyed could not be read; a refresh is requested", "error", err)
			}
			if err != nil || !keyed {
				s.requestSupplyChainRefresh()
			}
		})
	})

	// 0.29.238: the advisory drain (summary/70, 5.1). It fetches a record
	// for every stored advisory that has none, one request at a time, in
	// passes, and rests between them. It claims no collection job. The
	// effective values are logged here, where they are used.
	drainOn := s.cfg.Collection.AdvisoryDrainValue()
	s.logger.Info("advisory drain", "on", drainOn, "advisories_per_batch", advisoryDrainBatch, "rest_between_passes", advisoryDrainIdle)
	safego.Go(s.logger, "advisory-drain", func() {
		runAdvisoryDrain(ctx, s.store, collector.FetchAdvisoryForStore, s.logger, drainOn, advisoryDrainIdle)
	})

	// 0.29.239: the advisory settler (summary/70, 5.3). It replaces the
	// cached pages of the repositories holding an advisory whose displayed
	// values changed. Always on: a cached page has no time limit. The
	// effective values are logged here, where they are used.
	settleEvery, holdBound := s.cfg.Collection.AdvisorySettleInterval(), s.cfg.Collection.AdvisoryFirstFillHold()
	s.logger.Info("advisory settler", "every", settleEvery, "first_fill_hold_bound", holdBound,
		"owed_rows_per_pass", advisorySettleTake, "repositories_per_transaction", advisorySettleRepoBatch)
	relinkAge := s.cfg.Collection.RelinkAgeOut()
	safego.Go(s.logger, "advisory-settler", func() {
		runAdvisorySettler(ctx, s.store, s.logger, settleEvery, holdBound, relinkAge, s.requestSupplyChainRefresh)
	})

	// 0.29.245: the re-link consumer (summary/70, 5.5). It carries a new
	// or changed advisory to the repositories that hold its package. It
	// claims no collection job and asks OSV one repository at a time. The
	// effective values are logged here, where they are used.
	tickerOn, relinkTransitive := s.cfg.Collection.AdvisoryTickerValue(), s.cfg.Collection.VulnScanTransitiveValue()
	s.logger.Info("advisory re-linker", "on", tickerOn, "every", settleEvery, "unconsumed_work_deleted_after", relinkAge,
		"transitive", relinkTransitive, "repositories_per_page", advisorySettleRepoBatch)
	safego.Go(s.logger, "advisory-relinker", func() {
		runAdvisoryRelinker(ctx, s.store, func(ctx context.Context, repoID int64, scope map[string]bool) (bool, error) {
			res, err := collector.RelinkRepository(ctx, s.store, repoID, s.logger, s.osvCache, relinkTransitive, scope)
			if err != nil {
				return false, err
			}
			// A re-link whose answers OSV refused or cut short is NOT
			// handed to the retry table (review round 1, B6, declined):
			// a refused query is refused for that purl every time, and a
			// truncated answer's findings are written and nothing closes
			// on it, exactly as in a scan. A retry would ask the same
			// and get the same; the scan's own WARN lines name both.
			return res.VulnsWritten > 0 || res.VulnsResolved > 0, nil
		}, s.logger, tickerOn, keyFillRows == 0, settleEvery, s.requestSupplyChainRefresh)
	})

	// 0.29.246: the ticker's feed. It reads OSV's modified lists and
	// fetches what is new or changed, one request at a time. It shares the
	// re-linker's knob: with the ticker off nothing is read.
	feedEcosystems := pkgid.OSVEcosystems()
	s.logger.Info("advisory feed", "on", tickerOn, "every", advisoryFeedEvery, "overlap", advisoryFeedOverlap, "ecosystems", len(feedEcosystems))
	safego.Go(s.logger, "advisory-feed", func() {
		runAdvisoryFeed(ctx, s.store, collector.ReadModifiedSince, collector.FetchAdvisoryForStore, s.logger, tickerOn, feedEcosystems, advisoryFeedEvery)
	})

	// 0.29.248: the digest's state lives in the database; seeded here once.
	s.seedDigestState(ctx)

	// 0.29.242: the enrichment sources (summary/70, 5.6). The band of the
	// likely fact is stored first: a start that finds other values in the
	// configuration resets every fact from the upper value (and owes the
	// stamps), before any score is loaded under it. The effective values
	// are logged here, where they are used.
	likelyUpper, likelyLower := s.cfg.Collection.LikelyBand()
	s.storeLikelyBand(ctx, likelyUpper, likelyLower)
	// Each process keeps its bulk downloads in a directory of its own: two
	// serve processes can share a host.
	sourceWorkDir := filepath.Join(os.TempDir(), fmt.Sprintf("%s%d", enrichmentWorkDirPrefix, os.Getpid()))
	// A serve that was killed (or a host that went down) during a bulk
	// download left its directory: it is removed on a graceful stop, when
	// the load ends within the stop's bound.
	// Removed when no process has the id in its name (0.29.277; the
	// operator's decision of 2026-11-29, which lifts SR-7 for this one
	// removal: until then they were reported and left, up to about 1.5 GB
	// each). One whose id a process has is kept: it may be another running
	// serve's.
	removed, kept, failed := removeDeadEnrichmentWorkDirs(os.TempDir(), sourceWorkDir, workDirOwnerAlive)
	if len(removed) > 0 {
		s.logger.Info("enrichment work directories of serve processes that no longer run were removed", "directories", removed)
	}
	if len(failed) > 0 {
		s.logger.Warn("enrichment work directories of serve processes that no longer run could not be removed; each can hold up to about 1.5 GB and can be deleted by hand", "failures", failed)
	}
	if len(kept) > 0 {
		s.logger.Info("enrichment work directories of other processes were left: a process has the id in each one's name (another serve on this host, or an unrelated process that was given a dead serve's id), or the name carries no process id",
			"directories", kept)
	}
	sourceWorkDir = freshEnrichmentWorkDir(sourceWorkDir, s.logger)
	sourcePlans, sourceOpts := advisorySourcePlans(s.cfg.Collection, s.store, s.logger, sourceWorkDir)
	sourceNames := make([]string, 0, len(sourcePlans))
	for _, p := range sourcePlans {
		sourceNames = append(sourceNames, p.source+" every "+p.every.String())
	}
	s.logger.Info("enrichment sources", "sources", sourceNames, "likely_upper", likelyUpper, "likely_lower", likelyLower,
		"clear_guard_share", sourceOpts.Guard.Share, "clear_guard_min", sourceOpts.Guard.Min,
		"first_load_hold_bound", holdBound, "work_dir", sourceWorkDir)
	// Tracked: a stop waits (within the background bound) for a load to
	// end and for the removal below. Every load is bound to ctx, the CVE
	// archive's read included since 0.29.270 (review round 6: untracked,
	// a graceful stop during that read exited before the removal ran).
	s.goTracked("advisory-sources", func() {
		runAdvisorySources(ctx, s.store, s.logger, sourcePlans, holdBound, s.requestSupplyChainRefresh)
		if sourceWorkDir != "" {
			if err := os.RemoveAll(sourceWorkDir); err != nil {
				s.logger.Warn("the enrichment sources' work directory could not be removed at shutdown; what is in it can be deleted by hand", "path", sourceWorkDir, "error", err)
			}
		}
	})

	// v0.29.189: the repository host check (summary/70, 4.5, D14). It looks
	// at each package repository host once an interval and records what it
	// sees for the administrator's page. Observation only (SR-7). The
	// effective values are logged here, where they are used.
	hostCheck := newRepositoryHostCheck(s.store, collector.RepositoryHostProbe, s.logger, collector.RepositoryHostRegistration, collector.RepositoryHostThreatList, s.cfg.Collection)
	s.logger.Info("repository host check", "on", hostCheck.on, "every", hostCheck.every,
		"configured_hosts", hostCheck.configured, "declared_hosts_contacted", hostCheck.declared,
		"registration_dates_checked", hostCheck.registration != nil, "threat_list", s.cfg.Collection.RepositoryHostThreatListURLValue())
	safego.Go(s.logger, "repository-host-check", func() { hostCheck.run(ctx) })

	// 0.30.5: the effective value of collection.own_package_names_compare
	// (measure only), said once where the analyses that use it are started.
	collector.LogOwnPackageNamesCompare(s.logger, s.cfg.Collection)

	// DB-health monitor: probes the database and pauses collection while it's
	// unavailable (the nightly unattended-upgrades Postgres restart). The DB
	// was reachable at startup (migrate succeeded), so start healthy.
	s.dbHealthy.Store(true)
	safego.Go(s.logger, "db-health-monitor", func() { s.runDBHealthMonitor(ctx) })

	// Stall detector (v0.29.56): a heartbeat that reports how late it was
	// woken, so a process-wide stall is distinguishable from workers
	// waiting on the database. Observation only.
	safego.Go(s.logger, "stall-detector", func() { s.runStallDetector(ctx) })

	// Immediately fill worker slots on startup instead of waiting for the
	// first poll tick (default 10s). With 30 workers and 78 queued repos,
	// this avoids a visible delay before collection begins.
	s.fillWorkerSlots(ctx, sem)

	for {
		select {
		case <-ctx.Done():
			s.logger.Info("scheduler stopping, waiting for workers to finish",
				"shutdown_grace", s.cfg.Collection.ShutdownGraceDuration())
			// Drain semaphore to wait for active workers, bounded by
			// ShutdownGrace. Pre-v0.20.0 this loop was unbounded — a
			// single 26-minute commits UPDATE blocked shutdown for the
			// full duration, and any backend that didn't finish in
			// time became an orphan once the parent process exited.
			drained := 0
			deadline := time.After(s.cfg.Collection.ShutdownGraceDuration())
		drain:
			for drained < s.cfg.Workers {
				select {
				case sem <- struct{}{}:
					drained++
				case <-deadline:
					s.logger.Warn("shutdown grace expired, proceeding with pool close",
						"workers_drained", drained, "workers_total", s.cfg.Workers)
					break drain
				}
			}
			// Wait for the tracked background pools' shutdown bookkeeping
			// (bounded by the operator's scancode grace + the bookkeeping
			// allowance, the longest of them) BEFORE the pool closes under
			// their lock releases (passes 38/39).
			bgDone := make(chan struct{})
			go func() {
				defer safego.Recover(s.logger, "background-pools-wait")
				s.background.Wait()
				close(bgDone)
			}()
			bgBound := collector.ScancodeShutdownBound(s.cfg.Collection.ScancodeShutdownGrace())
			select {
			case <-bgDone:
			case <-time.After(bgBound):
				s.logger.Warn("background pools did not finish their shutdown bookkeeping in time — any locks they still hold are reclaimed by their own stale-lock recovery; queue and drain-parked locks are released below",
					"bound", bgBound.String())
			}
			// Release queue locks so repos return to 'queued' immediately
			// instead of waiting for stale-lock timeout.
			s.releaseOurLocks(context.Background())
			// And the drain-parked set (v0.29.64): owned by
			// '<workerID>:drain', which releaseOurLocks does not match, so
			// it stayed "collecting" while serve was down (107 rows on
			// 2026-09-23). The next start re-parks whatever still has
			// staging, before any worker claims.
			s.releaseOurDrainLocks(context.Background())
			// Explicitly close the pgx pool so backends disconnect
			// cleanly. Without this, FIN-to-postgres only fires when
			// runServe's defer chain runs — which can miss SIGKILL
			// paths AND leaves connections held by mid-statement worker
			// goroutines grinding for the full TCP-keepalive window.
			// The 2026-05-08 26-minute orphan was the canonical case.
			s.store.Close()
			s.logger.Info("scheduler stopped, locks released, pgx pool closed")
			return

		case <-recoveryTicker.C:
			s.recoverStale(ctx)

		case <-orgRefreshTicker.C:
			s.singleFlight(&s.orgRefreshActive, "org-refresh", func() { s.refreshOrgs(ctx) })
			// Full pass (all orgs) — this is what discovers new repos in
			// long-tracked orgs. Guarded by its own flag so full passes
			// never overlap EACH OTHER; the poll-tick demand scan runs
			// under a separate flag since v0.27.83 (see maybeScanNewOrgs).
			s.singleFlight(&s.userOrgScanActive, "user-org-refresh", func() { s.refreshUserOrgs(ctx, false) })

		case <-breadthTicker.C:
			s.singleFlight(&s.breadthActive, "contributor-breadth", func() { s.runBreadth(ctx) })

		case <-activityTicker.C:
			s.singleFlight(&s.activityClassActive, "activity-classification", func() { s.runActivityClassification(ctx) })

		case <-historyTicker.C:
			s.singleFlight(&s.activityHistActive, "activity-history", func() { s.runActivityHistory(ctx) })

		case <-keyPoolTicker.C:
			s.logKeyPoolSummary()
			s.slots.log(s.logger) // worklist item 77: the slot ages, the facade's heartbeat

		case <-matviewCheckTicker.C:
			// Mark the rebuild as owed; the poll loop starts it once the
			// worker pool has naturally drained below the threshold. This
			// replaces the previous inline call that drained the semaphore
			// and blocked the main goroutine until every in-flight job
			// finished (see matview_gate.go for the incident history).
			if s.matviewRebuildOwed(time.Now()) {
				if s.matviewPending.CompareAndSwap(false, true) {
					s.logger.Info("matview rebuild queued — will start once active workers drop below threshold",
						"threshold_active_workers", s.cfg.Workers/3, "total_workers", s.cfg.Workers)
				}
			}

		case <-stagingCleanupTicker.C:
			s.singleFlight(&s.stagingCleanupActive, "staging-cleanup", func() { s.runStagingCleanup(ctx) })
			s.singleFlight(&s.xidStatusActive, "xid-status", func() { s.logXIDStatus(ctx) })
			s.singleFlight(&s.addRequestRetryActive, "add-request-retry", func() { s.retryApprovedAddRequests(ctx) })

		case <-enrichTicker.C:
			s.singleFlight(&s.enrichmentActive, "contributor-enrichment", func() { s.runEnrichment(ctx) })

		case <-vulnDigestC:
			s.singleFlight(&s.vulnDigestActive, "vuln-digest", func() { s.runVulnDigest(ctx) })

		case <-supplyChainC:
			s.singleFlight(&s.supplyChainRefreshActive, "supply-chain-refresh", func() { s.runSupplyChainRefresh(ctx) })

		case <-supplyChainRequestC:
			s.runRequestedSupplyChainRefresh(ctx)

		case <-searchResolveTicker.C:
			s.singleFlight(&s.searchActive, "search-resolve", func() { s.runSearchResolve(ctx) })

		case <-goneRecheckC:
			s.singleFlight(&s.goneRecheckActive, "gone-recheck", func() { s.runGoneRecheck(ctx) })

		case <-affiliationsTicker.C:
			s.singleFlight(&s.affiliationsActive, "affiliations-population", func() { s.runAffiliationsPopulation(ctx) })

		case <-pollTicker.C:
			s.fillWorkerSlots(ctx, sem)
			s.maybeStartMatviewRebuild(ctx, sem)
			s.maybeScanNewOrgs(ctx)
		}
	}
}

// runStagingCleanup deletes processed staging rows older than 7 days.
// The DELETE is run in a background goroutine so an unusually slow
// cleanup pass (e.g. just after a first enablement against a table
// with millions of stale rows) does not block the scheduler's main
// poll loop. PurgeStagedProcessed itself is serializable — concurrent
// fires are rare (ticker is hourly, cleanup typically finishes in
// seconds) and at worst race on the same DELETE WHERE, which is
// safe because the predicate is monotonic.
func (s *Scheduler) runStagingCleanup(ctx context.Context) {
	deleted, err := s.store.PurgeStagedProcessed(ctx, s.cfg.Collection.StagingRetentionDuration())
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure (the v0.27.28 ClassCanceled rule)
		}
		s.logger.Warn("staging cleanup failed", "error", err)
		return
	}
	if deleted > 0 {
		s.logger.Info("staging cleanup complete", "rows_deleted", deleted)
	}

	// Mailing-list staging (summary/12 §11) shares the same retention. The
	// predicate is processed-gated, so undrained no-repo rows are never
	// touched — they persist until the list's repo_group gains a repo and the
	// MailingListProcessor drains them. Always-on (harmless DELETE on an empty
	// table) so leftover processed rows from a prior enablement don't bloat.
	mlDeleted, err := s.store.PurgeMailingListStagingProcessed(ctx, s.cfg.Collection.StagingRetentionDuration().Seconds())
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure (the v0.27.28 ClassCanceled rule)
		}
		s.logger.Warn("mailing-list staging cleanup failed", "error", err)
		return
	}
	if mlDeleted > 0 {
		s.logger.Info("mailing-list staging cleanup complete", "rows_deleted", mlDeleted)
	}

	// v0.29.0: the Jira staging table rides the same retention knob.
	jiraDeleted, err := s.store.PurgeJiraStagingProcessed(ctx, s.cfg.Collection.StagingRetentionDuration())
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		s.logger.Warn("jira staging cleanup failed", "error", err)
		return
	}
	if jiraDeleted > 0 {
		s.logger.Info("jira staging cleanup complete", "rows_deleted", jiraDeleted)
	}
}

// singleFlight launches task under safego unless a prior run of the
// SAME task is still in flight (v0.27.40, summary/18 Phase 3). The
// scheduler's ticker arms previously spawned a fresh goroutine every
// tick regardless — a slow pass overlapped its successor, double-
// spending API budget (enrichment: up to 14K REST calls/pass) and
// quietly breaking the v0.19.7 "periodic SINGLETON writer" property
// on affiliations. The guard is per-task CAS; a skipped tick logs at
// Debug and the work happens on the next free tick.
func (s *Scheduler) singleFlight(active *atomic.Bool, name string, task func()) {
	if !active.CompareAndSwap(false, true) {
		s.logger.Debug("background task still running — skipping this tick", "task", name)
		return
	}
	safego.Go(s.logger, name, func() {
		defer active.Store(false)
		task()
	})
}

// githubKeysAvailable reports whether a GitHub API call can be made at all:
// a key pool with at least one non-invalidated key. loadKeys builds a
// non-nil, EMPTY GitHub pool when only GitLab keys are configured, so a nil
// check is not this question (worklist items 40 and 21: breadth stamped
// whole batches on the empty pool's error, three tickers logged an
// unanswered WARN each tick, the distribution worker struck GitHub repos).
// Every GitHub-only entry point gates on this
// (TestGitHubOnlyTasksGateOnUsableKeys).
func (s *Scheduler) githubKeysAvailable() bool {
	return s.ghKeys.HasUsableKey() // nil-safe
}

// gitlabKeysAvailable is githubKeysAvailable's GitLab twin (PR #218 review
// E15): the GitLab pool has at least one non-invalidated key. loadKeys
// builds an EMPTY pool when no GitLab key is configured; a nil pool reads
// as unavailable too, as refreshGitLabGroup's own gate treats it.
func (s *Scheduler) gitlabKeysAvailable() bool {
	return s.glKeys.HasUsableKey() // nil-safe
}

// runSearchResolve runs the v0.19.2 search-resolve background task.
// Takes a batch of contributors with email but no gh_user_id and
// calls /search/users?q=email for each — on hit, backfills the
// platform identity onto the existing row WITHOUT changing
// cntrb_id or cntrb_login. A search that answers (a hit or a
// definitive no-hit) stamps cntrb_last_search_attempted_at so the
// row exits the candidate pool until the cooldown elapses; one that
// failed without an answer is left unstamped and retried (v0.29.55).
//
// Batch size is bounded by SearchResolveBatchSize so a single tick
// can't burn through more than a fraction of the search-API quota.
// At default 100 candidates per hour, the task uses ~1.7 search
// requests per minute — comfortable headroom against the 30/min
// per-token budget.
func (s *Scheduler) runSearchResolve(ctx context.Context) {
	if !s.githubKeysAvailable() {
		return // GitLab-only keys, or every key invalidated
	}
	candidates, err := s.store.GetContributorsNeedingSearch(ctx, SearchResolveBatchSize)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure (the v0.27.28 ClassCanceled rule)
		}
		s.logger.Warn("search resolve: failed to get candidates", "error", err)
		return
	}
	if len(candidates) == 0 {
		return
	}
	s.logger.Info("search resolve cycle starting", "candidates", len(candidates))

	resolved := 0
	// Searches that failed without an answer: not stamped, retried next
	// cycle; one WARN after the loop.
	unanswered := 0
	var firstUnanswered error
	var stamps stampFailures // old problem O2: attempt stamps were discarded
	// Links the store refused because the row belongs to another numbered
	// GitHub account than the one the search returned for its address
	// (db.ErrContributorIsAnotherAccount). The store wrote nothing of the
	// account and stamped the attempt; counted here, one line after the loop.
	anotherAccount := 0
	var firstAnotherAccount string
	// Links the store answered with nothing written for two more reasons
	// (review 22): the row was soft-deleted by an earlier link of this
	// batch (db.ErrContributorRowIsDeleted), or the account's identity row
	// is on a live row the link may not take
	// (db.ErrAccountIsOnARowTheLinkCannotTake). Stamped by the store,
	// counted here, one line each after the loop.
	rowDeleted, ownerElsewhere := 0, 0
	var firstRowDeleted, firstOwnerElsewhere string
	for _, c := range candidates {
		if ctx.Err() != nil {
			return
		}
		login, ghUserID, err := s.ghClient.SearchUserByEmail(ctx, c.Email)
		if err != nil {
			if !platform.IsDefinitiveAnswer(err) {
				// Rate limit, transient or auth failure, shutdown, an
				// empty pool: nothing was learned about this email, so
				// stamping the cooldown would hide it (SR-5; review round 1
				// on v0.29.55).
				unanswered++
				if firstUnanswered == nil {
					firstUnanswered = err
				}
				s.logger.Debug("search resolve: search failed without an answer — not stamped, retried next cycle", "email", c.Email, "error", err)
				continue
			}
			// The forge rejected the query for this email: stamp it so the
			// same query is not re-sent before the cooldown.
			stamps.record(s.store.MarkContributorSearchAttempted(ctx, c.CntrbID))
			s.logger.Debug("search resolve: search rejected", "email", c.Email, "error", err)
			continue
		}
		if login == "" || ghUserID == 0 {
			// No hit — stamp so we don't re-search the same email
			// every cycle until the cooldown.
			stamps.record(s.store.MarkContributorSearchAttempted(ctx, c.CntrbID))
			continue
		}
		err = s.store.LinkContributorToGitHubUser(ctx, c.CntrbID, login, ghUserID)
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure
		}
		if errors.Is(err, db.ErrContributorIsAnotherAccount) {
			anotherAccount++
			if firstAnotherAccount == "" {
				firstAnotherAccount = c.CntrbID
			}
			continue
		}
		if errors.Is(err, db.ErrContributorRowIsDeleted) {
			rowDeleted++
			if firstRowDeleted == "" {
				firstRowDeleted = c.CntrbID
			}
			continue
		}
		if errors.Is(err, db.ErrAccountIsOnARowTheLinkCannotTake) {
			ownerElsewhere++
			if firstOwnerElsewhere == "" {
				firstOwnerElsewhere = c.CntrbID
			}
			continue
		}
		if err != nil {
			s.logger.Warn("search resolve: failed to link contributor",
				"cntrb_id", c.CntrbID, "login", login, "error", err)
			continue
		}
		resolved++
	}

	if unanswered > 0 && ctx.Err() == nil {
		s.logger.Warn("search resolve: searches failed without an answer — not stamped, retried next cycle",
			"failed", unanswered, "of", len(candidates), "first_error", firstUnanswered)
	}
	if ctx.Err() == nil {
		stamps.warn(s.logger, "search resolve: contributor", len(candidates))
	}
	if anotherAccount > 0 {
		s.logger.Info("search resolve: the search returned an account for a row that belongs to another numbered GitHub account; nothing was linked and the attempts are stamped",
			"refused", anotherAccount, "of", len(candidates), "first_cntrb_id", firstAnotherAccount)
	}
	if rowDeleted > 0 {
		s.logger.Info("search resolve: rows merged away earlier in this cycle were not linked; nothing written, the attempts are stamped",
			"refused", rowDeleted, "of", len(candidates), "first_cntrb_id", firstRowDeleted)
	}
	if ownerElsewhere > 0 {
		s.logger.Info("search resolve: the account the search returned is on a row that carries another account; nothing was linked and the attempts are stamped",
			"refused", ownerElsewhere, "of", len(candidates), "first_cntrb_id", firstOwnerElsewhere)
	}
	if resolved > 0 {
		s.logger.Info("search resolve cycle complete",
			"resolved", resolved, "of", len(candidates))
	}
}

// SearchResolveBatchSize bounds how many candidates per
// runSearchResolve tick get a search-API call. With a default
// SearchResolveInterval of 1 hour, 100 candidates/hour = ~1.7
// requests/minute — well under the 30/min/token search limit.
const SearchResolveBatchSize = 100

// runEnrichment runs thin-contributor enrichment as a single periodic
// task. Replaces the v0.18.28 per-job EnrichThinContributors call that
// fired from every worker after every repo collection — that pattern
// fanned out to ~120 concurrent EnrichThinContributors(14000) calls and
// burned the GitHub key pool in ~11 minutes.
//
// Two halves, each with its own forge's client and its own contributors
// (0.29.283): the GitHub half looks up logins that have GitHub evidence
// (below); the GitLab half looks up GitLab members by their numeric id
// (runGitLabEnrichment). Neither falls through to the other's client.
func (s *Scheduler) runEnrichment(ctx context.Context) {
	// The GitHub half: GetThinContributorLogins offers only logins with
	// GitHub evidence (0.29.283), so a GitLab client here would look GitHub
	// logins up on GitLab and, on a same-named GitLab user, merge that
	// person's profile onto the GitHub contributor (SR-6; review round 1
	// of items 40/21 — the fall-through was dead before and is not taken).
	// GitLab members have their own half, by numeric id
	// (runGitLabEnrichment). It runs AFTER this one: the two share the
	// tick's single flight, and a GitLab instance that does not answer
	// must not hold the GitHub half back (review round 10).
	if s.githubKeysAvailable() {
		client := s.ghClient
		resolver := db.NewContributorResolver(s.store)
		collector.EnrichThinContributors(ctx, s.store, resolver, client, s.logger)
	}
	s.runGitLabEnrichment(ctx)
}

// gitLabProfileClient is the GitLab client's profile lookup by numeric
// user id (gitlab.Client.UserProfileByID).
type gitLabProfileClient interface {
	UserProfileByID(ctx context.Context, id int64) (*model.Contributor, error)
}

// runGitLabEnrichment is the GitLab half of the enrichment tick (0.29.283;
// worklist item 62): thin contributors with a GitLab user id are looked up
// on the configured GitLab instance by that id. It runs only with a usable
// GitLab key and a GitLab client that has the lookup; with neither it does
// nothing and says nothing (a deployment with no GitLab key is ordinary).
func (s *Scheduler) runGitLabEnrichment(ctx context.Context) {
	if !s.gitlabKeysAvailable() {
		return
	}
	profiles, ok := s.glClient.(gitLabProfileClient)
	if !ok || s.store == nil {
		return
	}
	s.gitLabEnrichmentTick(ctx, s.store, profiles, gitLabInstanceKey(s.gitlabWebBase()))
}

// gitLabEnrichmentTickStore is what one tick of the GitLab half needs of
// the store: the instance claim, and what the collector's pass reads and
// writes.
type gitLabEnrichmentTickStore interface {
	ClaimGitLabEnrichmentInstance(ctx context.Context, instance string) (string, error)
	GetThinGitLabContributors(ctx context.Context, limit int) ([]db.ThinGitLabContributor, error)
	RecordGitLabProfile(ctx context.Context, cntrbID string, gitLabID int64, company, location string) (int64, error)
}

// gitLabEnrichmentTick is one tick of the GitLab half behind its guard. A
// gl_id is a number of one GitLab instance, so the half asks only the
// instance it first asked (db.ClaimGitLabEnrichmentInstance): after
// gitlab.base_url is pointed elsewhere the stored ids are other people
// there, and nothing in an answer can show it. With no instance configured
// nothing is claimed and nothing is asked (review round 11: a blank key was
// recorded at the first tick, and the lookup was then refused for good).
func (s *Scheduler) gitLabEnrichmentTick(ctx context.Context, store gitLabEnrichmentTickStore, profiles gitLabProfileClient, configured string) {
	if configured == "" {
		return
	}
	recorded, err := store.ClaimGitLabEnrichmentInstance(ctx, configured)
	if errors.Is(err, context.Canceled) {
		return // shutdown, not a failure
	}
	if err != nil {
		s.logger.Warn("GitLab contributor enrichment not run this tick: the instance it asks could not be read or recorded", "error", err)
		return
	}
	if !gitLabEnrichmentMayAsk(recorded, configured) {
		if !s.gitLabEnrichmentRefused.Swap(true) {
			s.logger.Warn("GitLab contributor enrichment is off: gitlab.base_url is not the GitLab instance this database's contributors were first looked up on, and a GitLab user id is another person on another instance. Nothing is asked of the configured instance. Collection is not affected. If the instance only changed its address, docs/architecture/contributor-resolution.md (GitLab parity gaps) has the one statement that records the new one",
				"configured", configured, "recorded", recorded)
		}
		return
	}
	if s.gitLabEnrichRests == nil {
		s.gitLabEnrichRests = collector.NewLookupRests(nil)
	}
	collector.EnrichThinGitLabContributors(ctx, store, profiles, s.gitLabEnrichRests, s.logger)
}

// gitLabInstanceKey is a GitLab instance as it is recorded and compared:
// its web base without the scheme (model.SchemelessWebBase, the one
// identity under which http:// and https:// of a host are one instance),
// lower case, no trailing slash. "" when there is none.
func gitLabInstanceKey(webBase string) string {
	return strings.ToLower(strings.TrimRight(model.SchemelessWebBase(strings.TrimSpace(webBase)), "/"))
}

// The GitLab client has the lookup the GitLab half asserts for; without
// it the half would do nothing and say nothing.
var _ gitLabProfileClient = (*gitlab.Client)(nil)

// gitLabEnrichmentMayAsk says whether the GitLab half may ask the
// configured instance: only when it is the recorded one, and neither is
// blank.
func gitLabEnrichmentMayAsk(recorded, configured string) bool {
	return configured != "" && recorded == configured
}

// runAffiliationsPopulation runs PopulateAffiliations as a periodic
// singleton task. v0.19.7 replaced the per-job invocation in runJob
// (Phase 5b) with this ticker after the operator's 2026-05-08
// pg_locks watch caught ShareLock contention on the
// `INSERT INTO contributor_affiliations` statement: with 120 workers
// firing the same global table scan + ON CONFLICT race after every
// completed repo, the contention pile-up was visible as
// elevated CPU and intermittent deadlocks. As a singleton, one
// writer at a time touches contributor_affiliations — the contention
// pattern that drove the hotfix disappears. The map only changes
// when contributor enrichment data changes (bounded by the
// 30-day cntrb_last_enriched_at cooldown), so hourly cadence is
// plenty fresh.
func (s *Scheduler) runAffiliationsPopulation(ctx context.Context) {
	count, err := s.store.PopulateAffiliations(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure (the v0.27.28 ClassCanceled rule)
		}
		s.logger.Warn("affiliations population failed", "error", err)
		return
	}
	if count > 0 {
		s.logger.Info("affiliations population complete", "rows", count)
	}
}

// fillWorkerSlots fills all available semaphore slots with jobs from the queue.
// Called on startup (immediate) and on every poll tick. Keeps claiming jobs
// until the queue is empty or all worker slots are busy.
//
// Returns immediately without claiming when MatviewRebuildActive is set —
// the weekly refresh wants a quiet window, so no new jobs start while it
// runs. Existing in-flight jobs finish normally; this only gates claims.
// largeRepoExclusions returns the cached "skip the largest repos"
// id set (v0.27.35). Zero-cost when the knob is off. The 6-hour
// refresh horizon is derived, not magic: membership in the top 0.5%
// only changes as repos are re-measured on their multi-day collection
// cadence. Errors keep the previous set (fail-open to stale rather
// than un-skipping the monsters mid-storm).
func (s *Scheduler) largeRepoExclusions(ctx context.Context) []int64 {
	fraction := s.cfg.Collection.SkipLargestFraction()
	if fraction == 0 {
		return nil
	}
	s.largeSkipMu.Lock()
	defer s.largeSkipMu.Unlock()
	if time.Since(s.largeSkipRefreshed) < 6*time.Hour && s.largeSkipIDs != nil {
		return s.largeSkipIDs
	}
	ids, commitTh, prTh, err := s.store.LargestRepoIDs(ctx, fraction)
	if errors.Is(err, context.Canceled) {
		return s.largeSkipIDs // shutdown, not a failure: keep the previous set
	}
	if err != nil {
		s.logger.Warn("large-repo skip: refresh failed — keeping previous set",
			"error", err, "previous_count", len(s.largeSkipIDs))
		return s.largeSkipIDs
	}
	if ids == nil {
		ids = []int64{}
	}
	s.largeSkipIDs = ids
	s.largeSkipRefreshed = time.Now()
	// Effective-value log: the thresholds actually in force, not the
	// configured percent.
	s.logger.Info("large-repo skip ACTIVE — excluding largest repos from collection claims",
		"skip_largest_percent", s.cfg.Collection.SkipLargestPercent,
		"repos_excluded", len(ids),
		"commit_count_threshold", int64(commitTh),
		"pr_count_threshold", int64(prTh))
	return ids
}

func (s *Scheduler) fillWorkerSlots(ctx context.Context, sem chan struct{}) {
	if MatviewRebuildActive.Load() {
		return
	}
	// Pause claiming new work while the database is unavailable (e.g. the
	// nightly Postgres restart). The DB-health monitor resumes us when the
	// server returns. Without this, every poll tick would dequeue → fail →
	// log, and the reconnect would trigger a contributor-deadlock storm.
	if !s.dbHealthy.Load() {
		return
	}
	// v0.27.34 GitHub-outage circuit breaker: during a hard API outage
	// (fleet-wide consecutive 5xx, no successes — see
	// platform.APIOutageThreshold) stop CLAIMING new work instead of
	// letting every worker burn a ~5-minute retry budget against a dead
	// gateway (the 2026-07-21 incident: 160 exhausted requests over a
	// 2-hour 502 storm). In-flight jobs keep their own retry/backoff —
	// their first success reopens the breaker instantly. Deliberate
	// simplification: the queue claim isn't platform-filtered, so a
	// GitHub outage also pauses the (tiny) GitLab share of the fleet;
	// splitting claims by platform isn't worth the complexity.
	if !s.ghKeys.APIHealthy() {
		if s.apiClaimsPaused.CompareAndSwap(false, true) {
			s.logger.Warn("pausing new collection claims — GitHub API-outage circuit breaker is open")
		}
		return
	}
	if s.apiClaimsPaused.CompareAndSwap(true, false) {
		s.logger.Info("resuming collection claims — GitHub API-outage circuit breaker closed")
	}
	// v0.27.35: compute once per fill cycle (cached 6h internally).
	excludeLargest := s.largeRepoExclusions(ctx)
	claimed := 0
	for {
		// Check if extra parallelSlots from large-repo collection have pushed
		// us over the configured worker limit. If so, don't start new jobs
		// until the parallel goroutines finish and release their slots.
		extraSlots := int(collector.ParallelSlots.Load())
		if extraSlots > 0 && len(sem)+extraSlots >= s.cfg.Workers {
			if claimed > 0 {
				s.logger.Info("fill cycle complete (parallel slots active)", "claimed", claimed, "active", len(sem), "parallelSlots", extraSlots)
			}
			return
		}
		select {
		case sem <- struct{}{}:
			// Got a worker slot — try to claim a job.
			job, err := s.store.DequeueNext(ctx, s.workerID, excludeLargest)
			if errors.Is(err, context.Canceled) {
				<-sem
				return // shutdown, not a failure
			}
			if err != nil {
				s.logger.Error("failed to dequeue", "error", err)
				<-sem
				if claimed > 0 {
					s.logger.Info("fill cycle complete (dequeue error)", "claimed", claimed, "active", len(sem))
				}
				return
			}
			if job == nil {
				<-sem // no more work available
				if claimed > 0 {
					s.logger.Info("fill cycle complete (queue empty)", "claimed", claimed, "active", len(sem))
				}
				return
			}
			claimed++
			go func() {
				// The slot is deferred first, so it is freed last: the
				// shutdown arm waits for the slots, then releases the
				// locks, closes the pool and returns. A job that panicked
				// has written its line by the time its slot is free, so a
				// process that exits after the drain has the line.
				defer func() { <-sem }()
				// A job that panics ran none of its failure path. What
				// that path does for the next run is done here, before
				// the slot is free: see jobPanicCleanup.
				inHand := &jobPanicCleanup{}
				jobLog := s.logger.With("repo_id", job.RepoID)
				defer safego.RecoverWith(jobLog, "collection-job", func(any) { inHand.run() })
				s.runJob(withJobPanicCleanup(ctx, inHand), job)
			}()
		default:
			// All worker slots busy.
			if claimed > 0 {
				s.logger.Info("fill cycle complete (all slots busy)", "claimed", claimed, "active", len(sem))
			}
			return
		}
	}
}

// jobPanicCleanup is what a collection job has in hand that its panic must
// not leave behind. runJob fills it in as the job goes. The goroutine that
// runs the job uses it only when the job panicked, before it frees the
// job's slot.
//
// A job that fails forgets its repository's cached listing ETags before it
// is completed, so that the retry reads the listing pages again (runJob). A
// job that panics has stored nothing of what it staged and has not moved
// last_collected, so its retry lists the same window. With the ETags kept,
// the same process is answered 304 for that listing: the retry sees nothing
// new, succeeds, and moves last_collected past rows that were never
// stored. So a panic forgets them too, through the hook the failed job
// uses.
//
// Nothing else of the failure path runs after a panic. The job is not
// completed: its queue row stays claimed until the stale-lock recovery
// returns it to the queue, and last_collected does not move.
type jobPanicCleanup struct {
	forgetETags func() // nil until the job has its forge client
}

// run does what the job's panic left undone.
func (c *jobPanicCleanup) run() {
	if c.forgetETags != nil {
		c.forgetETags()
	}
}

type jobPanicCleanupKey struct{}

// withJobPanicCleanup hands runJob the record to fill in.
func withJobPanicCleanup(ctx context.Context, c *jobPanicCleanup) context.Context {
	return context.WithValue(ctx, jobPanicCleanupKey{}, c)
}

// noteETagsToForget records the job's ETag hook for the case that the job
// panics. A job that was handed no record (a test that calls runJob
// itself) notes nothing.
func noteETagsToForget(ctx context.Context, forget func()) {
	if c, ok := ctx.Value(jobPanicCleanupKey{}).(*jobPanicCleanup); ok {
		c.forgetETags = forget
	}
}

// jobOutcome accumulates results from all collection phases for a single repo.
// It is used internally by runJob to track counts across phases and determine
// the final success/failure status for CompleteJob.
type jobOutcome struct {
	issues       int
	prs          int
	messages     int
	events       int
	releases     int
	contributors int
	commits      int
	success      bool
	errMsg       string
	// forceFull: the next cycle must walk from since=zero. Armed by a pull
	// request batch error in a FULL collection or in gap fill, and by the
	// host guard's refusal; not by a batch error in an incremental job,
	// whose held window covers it (prBatchErrorNeedsFullWalk).
	forceFull bool
	// gapFillArmed: it was the gap-fill error that armed forceFull.
	gapFillArmed bool
	// forceFullCause is the error that armed forceFull, recorded where it
	// armed (0.30.3). errMsg is the FIRST error, which can be one that armed
	// nothing (a listing error ahead of a batch error, or the main error
	// beside a gap-fill one), and the flag's log line must name the error
	// that set it.
	forceFullCause string
}

func (s *Scheduler) runJob(ctx context.Context, job *db.QueueJob) {
	start := time.Now()
	s.slots.beginAt(job.RepoID, start) // worklist item 77
	defer s.slots.end(job.RepoID)

	// Start a heartbeat goroutine that keeps locked_at fresh every 30 seconds.
	// Without this, RecoverStaleLocks (1-hour timeout) steals active jobs from
	// workers collecting large repos (e.g., kubernetes/kubernetes takes 10+ hours).
	// The heartbeat proves the worker is alive — RecoverStaleLocks only reclaims
	// locks where locked_at is older than the timeout.
	heartbeatCtx, cancelHeartbeat := context.WithCancel(ctx)
	defer cancelHeartbeat()
	go func() {
		defer safego.Recover(s.logger, "job-heartbeat")
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				err := s.store.HeartbeatJob(heartbeatCtx, job.RepoID, s.workerID)
				if errors.Is(err, context.Canceled) {
					return // the job ended (or shutdown) while a beat was in flight
				}
				if err != nil {
					s.logger.Warn("heartbeat failed", "repo_id", job.RepoID, "error", err)
				}
			}
		}
	}()

	// Look up the repo to get URL, owner, name, platform.
	repo, err := s.store.GetRepoByID(ctx, job.RepoID)
	if errors.Is(err, context.Canceled) {
		return // shutdown before the job started: nothing recorded, the row re-queues via the shutdown lock release
	}
	if err != nil {
		s.logger.Error("failed to look up repo", "repo_id", job.RepoID, "error", err)
		s.failJob(ctx, job.RepoID, err.Error())
		return
	}

	// v0.22.4 item 7 — observation-only long-jobs watchdog. Polls
	// staging row count for this repo every 30s; if no growth for
	// PhaseWatchdog (default 75m), appends one event to
	// ~/.aveloxis/aveloxis-long-jobs.log + a goroutine dump to
	// ~/.aveloxis/long-jobs/. NEVER cancels this job; the watchdog
	// is purely observational. The defer stop() runs at function
	// return so it survives every job-exit path (success, failure,
	// skip, panic).
	watchdog := &LongJobsWatchdog{
		Logger:    s.logger,
		LogPath:   longJobsLogPath(),
		DumpDir:   longJobsDumpDir(),
		Threshold: s.cfg.Collection.PhaseWatchdogDuration(),
		PollEvery: 30 * time.Second,
		Owner:     repo.Owner,
		Repo:      repo.Name,
		RepoID:    job.RepoID,
		WorkerID:  s.workerID,
		CountFn:   s.store.StagingRowCount,
	}
	stopWatchdog := watchdog.Start(ctx)
	defer stopWatchdog()

	// A stored URL carrying credentials is refused HERE, where the row is
	// loaded, before prelim's HEAD request would send them as basic auth
	// and before any phase logs the URL (v0.29.57 fix-review round 2: the
	// facade and scorecard arms sat downstream of seven log sites and one
	// request that saw the credential first). A failure stamp, nothing
	// collected, no URL changed (SR-7); the ERROR names the row to correct.
	if uerr := platform.RefuseURLUserinfo(repo.GitURL); uerr != nil {
		s.logger.Error("job not run: repo URL carries credentials — correct repo_git",
			"repo_id", job.RepoID, "url", platform.RedactURLUserinfo(repo.GitURL), "error", uerr)
		s.failJob(ctx, job.RepoID, uerr.Error())
		return
	}

	// The host guard (summary/77 §1 item 1; the forge-instances release's decision of
	// 2026-09-14): a GitLab repository whose host is not the configured
	// GitLab instance is another server's, and its users' numbers must not
	// be read as the configured server's (SR-6). Its git-only phases run;
	// prelim (whose 404 marks a repository gone) and the API phases do
	// not, so it never reaches the GitLab API client. The job is recorded
	// not successful with the refusal as last_error, and force_full_collect
	// is set (buildOutcome), so the API history is collected in full once
	// the server is configured. The stored row is not rewritten (SR-7).
	hostErr := s.gitLabHostCheck(repo)
	if hostErr != nil {
		s.logger.Error("GitLab repository is not on the configured GitLab instance — prelim and the API phases are skipped, the git-only phases run, and the job is recorded not successful with force_full_collect set",
			"repo_id", job.RepoID, "repo_git", platform.RedactURLUserinfo(repo.GitURL), "platform_id", repo.Platform, "error", hostErr)
		hostErr = jobHostRefusal(hostErr, "prelim and the API phases were skipped")
	}

	// Prelim phase: check for redirects and duplicates.
	var prelim *collector.PrelimResult
	if hostErr == nil {
		prelim, err = collector.RunPrelim(ctx, s.store, repo, s.logger)
	}
	if errors.Is(err, context.Canceled) {
		return // shutdown, not a failure
	}
	if err != nil {
		s.logger.Error("prelim failed", "repo_id", job.RepoID, "error", err)
	}
	if prelim != nil && prelim.Skip {
		s.logger.Warn("skipping repo", "repo_id", job.RepoID, "reason", prelim.SkipReason)
		// Item 82: the HEAD probe carries no body, so a legal block's
		// notice is fetched with one REST request (GitHub only).
		if prelim.Status == http.StatusUnavailableForLegalReasons && repo.Platform == model.PlatformGitHub {
			if f, ok := s.ghClient.(repoNoticeFetcher); ok {
				s.captureBlockNotice(ctx, repo, f)
			}
		}
		s.skipJob(ctx, job.RepoID, prelim.SkipReason)
		return
	}

	// A redirect in this same job (review round 1 of 0.29.296, B1): prelim
	// follows a rename and rewrites repo_git and this job's repo with the
	// platform kept, so a redirect to another host would hand the
	// configured server's client another server's owner and name. The guard
	// is asked again of the URL prelim left (a pure check; nil when nothing
	// moved), and its refusal is the one above: no API phase, the git-only
	// phases, not successful, force_full_collect, never gone (prelim has
	// run; a 404 would have skipped the job before here). The forge-instances release chooses its
	// client after prelim (clientForRepo) for the same reason.
	if hostErr == nil {
		if hostErr = s.gitLabHostCheck(repo); hostErr != nil {
			s.logger.Error("GitLab repository is not on the configured GitLab instance after prelim followed a redirect — the API phases are skipped, the git-only phases run, and the job is recorded not successful with force_full_collect set",
				"repo_id", job.RepoID, "repo_git", platform.RedactURLUserinfo(repo.GitURL), "platform_id", repo.Platform, "error", hostErr)
			hostErr = jobHostRefusal(hostErr, "prelim followed a redirect to that host, and the API phases were skipped")
		}
	}

	// Generic git repos skip API collection — they only get facade, analysis,
	// scorecard, and SBOM. Their commit authors are not resolved to a
	// forge account: runCommitResolution runs for GitHub repositories only.
	var result *collector.CollectResult
	// gapFillErr is hoisted to runJob scope (v0.20.5) so the value
	// produced inside the `if err == nil` gap-fill block survives long
	// enough to be passed into buildOutcome below. Pre-v0.20.5 this was
	// a block-local `gfErr` that got dropped immediately after the WARN
	// log line, leaving last_error NULL and force_full_collect FALSE
	// for every gap-fill failure — exactly the silent-loop class that
	// the v0.18.24 force_full_collect mechanism exists to prevent.
	var gapFillErr error
	// Pass 30 (v0.28.18): a job that fetched listing pages and then FAILED
	// leaves their ETags cached — the retry in this process would be
	// answered 304 on those pages (zero items) while the facade's commits
	// keep the outcome green and last_collected advances past a window
	// that was never stored. On failure, forget this repo's cached ETags.
	var forgetRepoETags func()
	// incremental: the API phase ran with a non-zero since. buildOutcome's
	// zero-data gate stands down for a facade error only then (PR #226
	// Copilot review 5458877691; L10 round 1 on 0.29.80).
	incremental := false
	if hostErr != nil {
		err = hostErr
	} else if !repo.Platform.IsGitOnly() {
		client, clientErr := s.selectClient(repo.Platform)
		if clientErr != nil {
			s.logger.Error("unknown platform", "repo_id", job.RepoID, "platform", repo.Platform)
			s.failJob(ctx, job.RepoID, clientErr.Error())
			return
		}
		if f, ok := client.(interface{ ForgetRepoETags(owner, repo string) int }); ok {
			forgetRepoETags = func() {
				if n := f.ForgetRepoETags(repo.Owner, repo.Name); n > 0 {
					s.logger.Info("failed job — forgot the repo's cached listing ETags so the retry re-reads its pages",
						"repo_id", job.RepoID, "owner", repo.Owner, "repo", repo.Name, "etags", n)
				}
			}
			// A job that panics from here on forgets them as well.
			noteETagsToForget(ctx, forgetRepoETags)
		}
		s.slots.setPhase(job.RepoID, "api collection")
		since := s.determineSince(job)
		incremental = !since.IsZero()
		if since.IsZero() {
			s.logger.Info("full collection (since=zero)", "repo_id", job.RepoID,
				"last_collected", job.LastCollected)
		} else {
			s.logger.Info("incremental collection", "repo_id", job.RepoID,
				"since", since.Format(time.RFC3339), "last_collected", job.LastCollected)
		}
		result, err = s.collectAndProcess(ctx, job.RepoID, repo, client, since)
		// Item 82: a REST answer carrying the forge's block object — on
		// the phase's error or on a per-endpoint one it collected.
		s.recordForgeNotice(ctx, repo, firstNoticeErr(err, result))

		// Refresh open items: re-fetch all open issues and PRs to capture
		// status changes (closed, merged), new labels, assignees, reviews, etc.
		// Runs after normal collection so we don't duplicate work for items
		// already updated via the since-based incremental fetch.
		if err == nil {
			refresher := collector.NewOpenItemRefresherWithMode(s.store, client, s.logger, s.cfg.Collection.PRChildMode)
			refresher.RefreshOpenItems(ctx, job.RepoID, repo.Owner, repo.Name)
		}

		// Gap fill: after collectAndProcess, repo_info has fresh metadata counts.
		// Compare gathered vs metadata — if gap >5%, fetch the specific missing
		// items rather than waiting for the next full collection pass.
		if err == nil {
			metaIssues, metaPRs, metaErr := s.store.GetRepoMetaCounts(ctx, job.RepoID)
			if metaErr == nil && (metaIssues > 0 || metaPRs > 0) {
				gf := collector.NewGapFillerWithMode(s.store, client, s.logger, s.cfg.Collection.PRChildMode)
				filled, gfErr := gf.AssessAndFillGaps(ctx, job.RepoID, repo.Owner, repo.Name, metaIssues, metaPRs)
				if errors.Is(gfErr, context.Canceled) {
					s.jobInterrupted(job.RepoID, "gap fill")
					return
				}
				if gfErr != nil {
					s.logger.Warn("gap fill error", "repo_id", job.RepoID, "error", gfErr)
					// v0.20.5: hoist into runJob scope so buildOutcome
					// records it as outcome.errMsg → last_error in the
					// queue + force_full is armed (errors.Is(err, platform.ErrPRBatch)).
					gapFillErr = gfErr
				} else if filled > 0 {
					s.logger.Info("gap fill completed", "repo_id", job.RepoID, "filled", filled)
				}
			}
		}
		// v0.18.29: thin-contributor enrichment moved out of runJob into
		// a periodic scheduler-level ticker (see Run's enrichTicker and
		// runEnrichment). With 120 workers each enriching 14000 logins
		// after finishing their tiny repo, the fleet attempted ~1.68M
		// REST calls in parallel windows and exhausted all 73 GitHub
		// keys in ~11 minutes. The periodic-task model runs the
		// enrichment once per cycle, single goroutine, well under the
		// rate-limit budget.
	} else {
		s.logger.Info("git-only repo, skipping API collection", "repo_id", job.RepoID)
	}
	// Shutdown is not a failure (pass 34): a job cut short records
	// NOTHING — no failed outcome, no last_error, no force-full flag —
	// and its row re-queues when the scheduler's shutdown arm releases its
	// locks. Every phase below classifies its own cancellation; these
	// guards end the job between phases.
	if ctx.Err() != nil {
		s.jobInterrupted(job.RepoID, "api collection")
		return
	}

	// Phase 3+4: facade then analysis (sequential — analysis needs bare clone).
	s.slots.setPhase(job.RepoID, "facade/analysis")
	facadeResult, analysisResult, facadeErr := s.runFacadeAndAnalysis(ctx, job.RepoID, repo)
	if ctx.Err() != nil {
		s.jobInterrupted(job.RepoID, "facade/analysis")
		return
	}

	// Phase 5: commit resolution.
	// GitHub repositories only: runCommitResolution returns for any other
	// platform, so GitLab and git-only commits keep their git name and email.
	s.slots.setPhase(job.RepoID, "commit resolution")
	s.runCommitResolution(ctx, job.RepoID, repo)
	if ctx.Err() != nil {
		s.jobInterrupted(job.RepoID, "commit resolution")
		return
	}

	// v0.19.7: PopulateAffiliations moved out of runJob into a
	// periodic singleton ticker (Run's affiliationsTicker →
	// runAffiliationsPopulation). The per-job invocation produced
	// fan-out contention on UNIQUE (ca_domain) — see the v0.19.7
	// changelog for the production diagnostic that drove the move.

	// Phase 6: SBOM generation.
	s.slots.setPhase(job.RepoID, "sbom")
	s.generateSBOMs(ctx, job.RepoID)
	if ctx.Err() != nil {
		s.jobInterrupted(job.RepoID, "sbom")
		return
	}

	// Phase 7: Vulnerability scanning via OSV.dev.
	// Uses purls from libyear data to query for known CVEs.
	s.slots.setPhase(job.RepoID, "vulnerability scan")
	vulnResult, vulnErr := s.analysisPhases().Scan(ctx, job.RepoID)
	if errors.Is(vulnErr, context.Canceled) {
		s.jobInterrupted(job.RepoID, "vulnerability scan")
		return
	}
	if vulnErr != nil {
		s.logger.Warn("vulnerability scan failed", "repo_id", job.RepoID, "error", vulnErr)
	} else if vulnResult != nil && vulnResult.VulnsFound > 0 {
		s.logger.Info("vulnerabilities found",
			"repo_id", job.RepoID,
			"deps_scanned", vulnResult.TotalDepsScanned,
			"vulns_found", vulnResult.VulnsFound)
	}

	// Determine outcome and complete the job.
	outcome := s.buildOutcome(incremental, result, facadeResult, analysisResult, err, gapFillErr, facadeErr)
	duration := time.Since(start)
	// The phase times end where duration ends (review round 1, A2): the
	// completion stamp below is not part of the last phase.
	phases := s.slots.phaseTimes(job.RepoID)

	// v0.27.139: last_collected anchors at THIS job's start on success
	// (zero on failure — never advanced past data we didn't collect).
	startAnchor := start
	if !outcome.success {
		startAnchor = time.Time{}
	}
	// Pass 31: forget BEFORE CompleteJob — the row flips back to 'queued'
	// there, and a Boost claim in the window would walk the cached pages.
	if !outcome.success && forgetRepoETags != nil {
		forgetRepoETags()
	}
	err = s.completeJobWithShutdownRetry(ctx, job.RepoID, outcome.success, startAnchor,
		outcome.issues, outcome.prs, outcome.messages, outcome.events,
		outcome.releases, outcome.contributors, outcome.commits,
		duration.Milliseconds(), outcome.errMsg)
	if errors.Is(err, context.Canceled) {
		// Shutdown cut down BOTH the write and its bounded background
		// retry (the wrapper folds the retry's own failure into a
		// Canceled-classified wrap). The work is stored (idempotent
		// upserts); only the completion stamp is lost — the row
		// re-queues via the shutdown lock release and the next cycle
		// re-walks its since window. "cause" carries the retry's own
		// failure detail; deliberately not the "error" key — this is
		// the classified-shutdown arm, not a failure log.
		s.logger.Info("job interrupted by shutdown and the stamp retry also failed — the row re-queues via the shutdown lock release",
			"repo_id", job.RepoID, "elapsed", s.slots.elapsed(job.RepoID).Round(time.Second), "cause", err)
		return
	}
	if err != nil {
		s.logger.Warn("failed to complete job", "repo_id", job.RepoID, "error", err)
	}

	// Auto-flag repos whose failure class indicates incomplete PR child
	// data. Set AFTER CompleteJob so the flag isn't cleared by the
	// success branch of CompleteJob (which only fires on outcome.success,
	// but keep ordering explicit). The flag is picked up on the repo's
	// next DequeueNext and causes determineSince to return zero for a
	// full re-collection. See v0.18.24 troubleshooting docs.
	if !outcome.success && outcome.forceFull {
		err = s.store.SetForceFullCollect(ctx, job.RepoID, true)
		if errors.Is(err, context.Canceled) {
			return // shutdown: armed again by the next job that fails with the same class (errors.Is on that error)
		}
		// The class that armed it, said as it is (L9): a GraphQL PR batch
		// error, or the host guard's refusal (summary/77).
		why, cause := forceFullReason(outcome, hostErr != nil)
		if err != nil {
			s.logger.Warn("failed to set force_full_collect flag", "repo_id", job.RepoID, "reason", why, "error", err)
		} else {
			s.logger.Warn("force_full_recollect set — "+why+", next API collection will re-collect from since=zero",
				"repo_id", job.RepoID,
				"owner", repo.Owner, "repo", repo.Name,
				"error", cause)
		}
	}

	// A failed job says why (worklist 66: `success=false` carried no error —
	// six giant repositories failed 6–21 h attempts with the reason only in
	// collection_queue.last_error).
	s.logger.Info("job complete", jobCompleteAttrs(job.RepoID, repo, outcome, duration, phases)...)
}

// jobCompleteAttrs is the job-complete line. It carries the outcome's
// message whenever there is one (worklist 66: a failed job's reason; item
// 83: a recorded facade failure on a SUCCESSFUL job), so `error=` on the
// line means "something to look at", not "the job failed" — `success=`
// says that.
//
// 0.30.4: phases (jobSlots.phaseTimes) adds each phase's time under a
// "phase" group, keys with spaces and slashes turned into underscores
// (phase.prelim, phase.api_collection, phase.facade_analysis). Observation
// only.
func jobCompleteAttrs(repoID int64, repo *model.Repo, outcome jobOutcome, duration time.Duration, phases []phaseTime) []any {
	attrs := []any{
		"repo_id", repoID,
		"owner", repo.Owner, "repo", repo.Name,
		"success", outcome.success,
		"duration", duration.Truncate(time.Second),
		"issues", outcome.issues, "prs", outcome.prs,
	}
	if outcome.errMsg != "" {
		attrs = append(attrs, "error", outcome.errMsg)
	}
	if len(phases) > 0 {
		group := make([]any, 0, len(phases))
		for _, p := range phases {
			group = append(group, slog.Duration(phaseKeyReplacer.Replace(p.phase), p.d.Round(time.Millisecond)))
		}
		attrs = append(attrs, slog.Group("phase", group...))
	}
	return attrs
}

// phaseKeyReplacer turns a slot phase name into a log key a reader can
// select without quoting ("facade/analysis" → "facade_analysis").
var phaseKeyReplacer = strings.NewReplacer(" ", "_", "/", "_")

// completeJobStampRetryTimeout is the CEILING on the background-context
// retry of a completion stamp whose first write was cut down by
// shutdown. The effective per-job bound is
// min(this, ShutdownGraceDuration()/2) — computed at the wrap site
// (Copilot round 13 on PR #193): shutdown_grace_seconds accepts any
// positive value, so a valid 1–4s configuration used to let Run finish
// its semaphore drain and close the pgx pool while this 5s retry still
// owned a worker slot — recreating the lost-stamp case the helper
// exists to prevent. Half the grace leaves the other half for the
// drain itself and the pool close; at the 10s default the effective
// bound is the full 5s, unchanged. A var only as a test seam (the
// retry-failure path needs a born-expired retry context to be
// reachable deterministically);
// TestCompleteJobStampRetryTimeoutProductionValue pins the production
// value so a shrunken seam can never ship (the pass-50 1ms-allowance
// lesson).
var completeJobStampRetryTimeout = 5 * time.Second

// stampRetryBound derives the effective retry budget from the
// operator's shutdown grace: min(ceiling, grace/2), so the retry can
// never outlive the drain that waits for it (round 13). Half the
// grace leaves the other half for the drain itself and the pool
// close; at the 10s default grace the bound is the full 5s ceiling.
func stampRetryBound(grace time.Duration) time.Duration {
	b := completeJobStampRetryTimeout
	if g := grace / 2; g < b {
		b = g
	}
	return b
}

// completeJobWithShutdownRetry writes a job's completion stamp, retrying
// ONCE on a bounded background context when the job ctx was canceled —
// the scancode completion-stamp pattern (pass 38). Production loss this
// prevents (2026-08-22, found in the pytorch RCA): a 66h collection
// FINISHED during a serve restart, the CompleteJob write raced the
// shutdown, and the run went unrecorded — last_collected stayed at
// June 6, and re-earning the stamp costs a multi-day re-run. The row
// data (counts, last_error, the last_collected anchor) is exactly the
// bookkeeping the whole run was for; the retry is cheap and covered by
// the shutdown drain.
func (s *Scheduler) completeJobWithShutdownRetry(ctx context.Context, repoID int64, success bool, startAnchor time.Time,
	issues, prs, messages, events, releases, contributors, commits int, durationMS int64, errMsg string) error {
	write := func(ctx context.Context) error {
		return s.store.CompleteJob(ctx, repoID, success, startAnchor, s.cfg.Collection.RecollectAfterDuration(),
			issues, prs, messages, events, releases, contributors, commits,
			durationMS, errMsg,
			s.cfg.Collection.ArchivedRecollectMultiplierValue())
	}
	err := write(ctx)
	if err == nil || !errors.Is(err, context.Canceled) {
		return err
	}
	rctx, cancel := context.WithTimeout(context.Background(),
		stampRetryBound(s.cfg.Collection.ShutdownGraceDuration()))
	defer cancel()
	if rerr := write(rctx); rerr != nil {
		// Preserve the SHUTDOWN classification (L10 review, F3): the
		// retry's own failure is DeadlineExceeded / pool-closed — never
		// context.Canceled — so wrapping rerr alone left every call
		// site's errors.Is(err, context.Canceled) arm dead. The cause
		// of the whole path IS the shutdown, so the wrap carries
		// context.Canceled as the sentinel and rerr's detail as text.
		return fmt.Errorf("completion stamp lost to shutdown (bounded retry also failed: %v): %w", rerr, context.Canceled)
	}
	s.logger.Info("completion stamp saved on shutdown retry",
		"repo_id", repoID, "success", success)
	return nil
}

// failJob marks a job as failed with zero counts. Used for early exits
// (repo lookup failure, unknown platform, etc.).
func (s *Scheduler) failJob(ctx context.Context, repoID int64, errMsg string) {
	// v0.27.139: zero startedAt — a failed pass never advances
	// last_collected (due_at still advances for retry pacing).
	err := s.completeJobWithShutdownRetry(ctx, repoID, false, time.Time{},
		0, 0, 0, 0, 0, 0, 0, 0, errMsg)
	if errors.Is(err, context.Canceled) {
		// Shutdown beat the bounded retry too (the wrapper's wrap keeps
		// the Canceled classification). Loss is cheap here: a failure
		// stamp carries zero counts and the re-queued row's next cycle
		// re-fails and stamps then.
		return
	}
	if err != nil {
		s.logger.Warn("failed to record job failure", "repo_id", repoID, "error", err)
	}
}

// goTracked runs fn like safego.Go and registers it on s.background so
// the shutdown arm can wait for it (pass 38).
//
// A panic in fn is logged before the goroutine leaves s.background: the
// shutdown arm's wait cannot end, and the process cannot exit, ahead of the
// line. safego.Go's own recover runs after every defer of the function it
// is handed, Done included, so fn's panic is recovered here by a recover
// deferred after Done, which runs before it. Go's recover is left with a
// panic in Done itself.
func (s *Scheduler) goTracked(name string, fn func()) {
	s.background.Add(1)
	safego.Go(s.logger, name, func() {
		defer s.background.Done()
		defer safego.Recover(s.logger, name)
		fn()
	})
}

// jobInterrupted is the ONE scheduler-side line a job cut short by
// shutdown emits (pass 34): INFO, never a failure, naming the phase it
// stopped in. The phases classify their own cancellation (the
// exec-backed ones through collector.execErr, pass 35) — the collector
// delegates were swept by hand (passes 35–36) but carry no analyzer, so
// "only line" is the scheduler's promise, not a proof.
func (s *Scheduler) jobInterrupted(repoID int64, phase string) {
	s.logger.Info("job interrupted by shutdown — nothing recorded; the row re-queues via the shutdown lock release",
		"repo_id", repoID, "phase", phase, "elapsed", s.slots.elapsed(repoID).Round(time.Second)) // elapsed: worklist item 77
}

// skipJob marks a job as successfully completed with zero counts and a reason.
// Used when prelim determines the repo should be skipped (e.g., deleted, duplicate).
func (s *Scheduler) skipJob(ctx context.Context, repoID int64, reason string) {
	// v0.27.139: zero startedAt — a skip collects nothing, so it must
	// not stamp "successfully collected at T" (the cohort-A class:
	// stamped-but-empty passes convert the next round to incremental
	// over history that was never gathered).
	err := s.completeJobWithShutdownRetry(ctx, repoID, true, time.Time{},
		0, 0, 0, 0, 0, 0, 0, 0, reason)
	if errors.Is(err, context.Canceled) {
		// Shutdown beat the bounded retry too (Canceled classification
		// preserved by the wrapper's wrap). A skip stamp is cheap to
		// lose: the re-queued row's next prelim re-derives the skip.
		return
	}
	if err != nil {
		s.logger.Warn("failed to record job skip", "repo_id", repoID, "error", err)
	}
}

// gitLabHostCheck is the host guard for a stored repository: nil, or the
// refusal (platform.ErrGitLabHostNotConfigured, with its host and the fix)
// for a GitLab repository whose host is not this deployment's GitLab
// instance (gitlabAPIBase, the scheduler's one reading of gitlab.base_url),
// compared by the one rule (platform.RepoPlatformOnDeployment).
func (s *Scheduler) gitLabHostCheck(repo *model.Repo) error {
	return platform.GitLabRepoHostCheck(repo.Platform, repo.GitURL, platform.GitLabHints(s.gitlabAPIBase()))
}

// jobHostRefusal is the host guard's refusal as a job records it in
// last_error: the shared text (its host, the configured instance, the fix),
// which begins with the sentinel's text the docs quote, and then what THIS
// job did (review round 1 of 0.29.296, B5: the shared text said what a job
// does, which was wrong where the collect command or a backfill returns it).
// errors.Is still finds platform.ErrGitLabHostNotConfigured, which arms
// force_full_collect (buildOutcome).
func jobHostRefusal(refusal error, what string) error {
	return fmt.Errorf("%w. This collection: %s; the git-only phases ran; the job is recorded not successful and force_full_collect is set", refusal, what)
}

// selectClient returns the platform client for the given platform, or an error
// if the platform is unknown.
func (s *Scheduler) selectClient(p model.Platform) (platform.Client, error) {
	switch p {
	case model.PlatformGitHub:
		return s.ghClient, nil
	case model.PlatformGitLab:
		return s.glClient, nil
	default:
		return nil, fmt.Errorf("unknown platform: %d", p)
	}
}

// determineSince returns the starting point for incremental collection.
// For repos that have never been collected, it returns zero time (full collection).
// For repos previously collected, it returns the stored last_collected —
// which CompleteJob (v0.27.139) anchors at the PREVIOUS ROUND'S START, so
// consecutive rounds tile the timeline with overlap and never a hole.
//
// v0.27.139 (the podman-desktop blind-window incident): the pre-fix
// expression was `time.Now() − recollect_window`, which never read
// last_collected at all. Round N covers up to its own start; round N+1
// began its window at now−D — everything whose FINAL update fell in
// (roundN_start, now−D) was never listed by any round. The blind window
// equals the previous round's duration PLUS however far past due_at the
// fleet backlog delayed the dequeue, and it reopened every cycle
// (verified to the minute on production: missing-item boundaries at
// exactly roundTime−D for two independent rounds). last_collected is the
// only correct lower bound; overlap re-collection is idempotent upserts.
//
// Full-recollect overrides (both return zero time, regardless of LastCollected):
//   - cfg.ForceFullCollection: fleet-wide toggle in aveloxis.json. Used
//     after a systemic bug fix that invalidates collected data.
//   - job.ForceFullCollect: per-repo flag on the queue row. Set
//     automatically by the scheduler when a full collection or gap fill
//     ended with a GraphQL-batch error class that leaves PR child data
//     incomplete (v0.18.24; prBatchErrorNeedsFullWalk), or manually via
//     `aveloxis recollect <url>`.
func (s *Scheduler) determineSince(job *db.QueueJob) time.Time {
	if s.cfg.Collection.ForceFullCollection {
		return time.Time{} // force full re-collection (fleet-wide)
	}
	if job.ForceFullCollect {
		return time.Time{} // force full re-collection (this repo only)
	}
	if job.LastCollected != nil {
		return *job.LastCollected
	}
	return time.Time{} // zero = full collection
}

// collectAndProcess runs the two-phase staged pipeline: stage raw JSON from
// the API, then process staged data into relational tables with bulk
// contributor resolution.
func (s *Scheduler) collectAndProcess(ctx context.Context, repoID int64, repo *model.Repo, client platform.Client, since time.Time) (*collector.CollectResult, error) {
	sc := collector.NewStagedCollectorWithAllModes(client, s.store, s.logger, s.cfg.Collection.PRChildMode, s.cfg.Collection.ListingMode, s.cfg.Collection.ThreadingMode, s.cfg.Collection.ShardSize).
		WithWorkers(s.cfg.Workers).
		WithIssueChildMode(s.cfg.Collection.IssueChildMode)
	result, err := sc.CollectRepo(ctx, repoID, repo.Owner, repo.Name, since)

	if err == nil {
		proc := collector.NewProcessor(s.store, s.logger)
		if procErr := proc.ProcessRepo(ctx, repoID, int16(repo.Platform)); procErr != nil {
			err = procErr
		}
		if result != nil {
			result.FailedRows += proc.FailedRows()
			result.FailedChildWrites += proc.FailedChildWrites()
		}
	}
	return result, err
}

// runFacadeAndAnalysis runs facade (git clone + log) then analysis (deps, libyear,
// scc) sequentially. Analysis depends on the bare clone that facade creates, so
// they cannot run in parallel on the first collection pass for a repo.
//
// facadeErr is the facade's own error (item 83), assigned ONCE right after
// CollectRepo and carried by every return — the results are named and the
// returns bare so that no later path can drop it (review round 2: the
// clone-present, git-log-failed path returns last, after analysis and
// scorecard). The one explicit return is the shutdown arm, which ends the
// job unrecorded.
func (s *Scheduler) runFacadeAndAnalysis(ctx context.Context, repoID int64, repo *model.Repo) (facadeResult *collector.FacadeResult, analysisResult *collector.AnalysisResult, facadeErr error) {
	// Phase 3: Facade — creates/updates bare clone and parses git log.
	fc := collector.NewFacadeCollector(s.store, s.logger, s.cfg.Collection.RepoCloneDir)
	// Clone from the repo's OWN stored URL (v0.25.38). The pre-v0.25.38
	// reconstruction via the platform host table produced
	// https://unknown/owner/name.git for every GENERIC-GIT repo —
	// breaking facade for the exact platform whose only collection IS
	// facade — and forced github.com/gitlab.com hosts onto
	// enterprise/self-hosted repos. Surfaced by the v0.25.38 runJob
	// lifecycle test on its first execution.
	gitURL := repo.GitURL
	if gitURL == "" {
		gitURL = fmt.Sprintf("https://%s/%s/%s.git",
			collector.PlatformHost(repo.Platform), repo.Owner, repo.Name)
	}
	result, err := fc.CollectRepo(ctx, repoID, gitURL)
	if errors.Is(err, context.Canceled) {
		return nil, nil, nil // shutdown mid-facade: runJob's guard ends the job unrecorded
	}
	s.noteCloneOutcome(ctx, repo, result != nil && result.CloneOK, err) // item 82: record a refusal's notice, clear it once the clone succeeds
	// The facade's error reaches buildOutcome as a value (item 83): recorded
	// in last_error on an API repository (the job still completes), the
	// job's failure on a git-only one; a refusal carrying the forge's notice
	// records nothing.
	facadeErr = err
	if err != nil {
		s.logger.Warn("facade collection failed", "repo_id", repoID, "error", err)
		// CollectRepo returns a non-nil empty result alongside its error,
		// so normalize here.
		result = nil
	} else if result != nil {
		s.logger.Info("facade complete",
			"repo_id", repoID,
			"commits", result.Commits,
			"commit_messages", result.CommitMessages)
	}
	facadeResult = result

	// A repository with no clone at all (DMCA takedown, disabled by
	// GitHub, deleted) cannot be analysed or scored: analysis fails on the
	// missing clone and scorecard spends a remote run to be told the same
	// (v0.29.56). The facade WARN above already says why.
	if err != nil && !collector.HasBareClone(s.cfg.Collection.RepoCloneDir, repoID) {
		s.logger.Info("skipping analysis and scorecard — the repository has no clone",
			"repo_id", repoID)
		// The analysis is not entered, so it cannot say that it did not
		// refresh the dependency inventory; its attempt writer is called
		// here. Not a failure of its own: the facade WARN already says why.
		// Guarded like analysisGitHubAPI below: a nil *PostgresStore in the
		// interface parameter would read as a store and panic on its first
		// use (a scheduler built without one exists only in unit tests).
		if s.store != nil {
			collector.RecordAnalysisSkippedForNoClone(ctx, s.store, s.logger, repoID)
		}
		return
	}

	// GitLab commit_count backfill: GitLab's API commonly reports 0 commits
	// (nil statistics object when the token lacks Reporter+ access, or stale
	// stats cache for freshly-mirrored projects). Now that facade has
	// populated aveloxis_data.commits with the real count, patch the latest
	// repo_info row so the monitor/web "metadata commits" column reflects
	// reality instead of the API-reported zero. GitHub path is unaffected.
	if err == nil && repo.Platform == model.PlatformGitLab {
		updated, bfErr := s.store.BackfillGitLabCommitCount(ctx, repoID)
		if errors.Is(bfErr, context.Canceled) {
			return
		}
		if bfErr != nil {
			s.logger.Warn("gitlab commit_count backfill failed",
				"repo_id", repoID, "error", bfErr)
		} else if updated {
			s.logger.Info("gitlab commit_count backfilled from facade",
				"repo_id", repoID)
		}
	}

	// Phase 4: Analysis — needs the bare clone from facade. Its settings
	// (the lockfile closure, the dev/build and Actions inventories, the
	// keyed GitHub client, the retained clone) are the analysis phases'
	// (s.analysisPhases): the one owner `collect --analysis` shares.
	aResult, aErr := s.analysisPhases().Analyze(ctx, repoID)
	if errors.Is(aErr, context.Canceled) {
		return
	}
	if aErr != nil {
		s.logger.Warn("analysis failed", "repo_id", repoID, "error", aErr)
	} else if aResult != nil {
		s.logger.Info("analysis complete",
			"repo_id", repoID,
			"dependencies", aResult.Dependencies,
			"libyear_deps", aResult.LibyearDeps,
			"labor_files", aResult.LaborFiles)
	}
	analysisResult = aResult

	// Phase 4b: OpenSSF Scorecard. Extracted to runScorecardPhase
	// (v0.27.5) — remote-primary for GitHub with a local backstop
	// against the retained temp clone; local-only for GitLab/generic.
	// Determine the local clone path from analysis result.
	localPath := ""
	if analysisResult != nil && analysisResult.ClonePath != "" {
		localPath = analysisResult.ClonePath
	}
	s.runScorecardPhase(ctx, repoID, repo, localPath)

	return
}

// analysisPhases is the job's analysis-side phases (dependency analysis,
// SBOMs, vulnerability scan), built by the constructor `aveloxis collect
// --analysis` uses, so the two cannot configure a phase differently. Built at
// each use: the config is read at the point of use (the v0.25.37 rule) and
// the OSV cache is the one Run installed.
//
// RetainClone is the job's own need: its scorecard phase runs against the
// analysis's temporary full clone and removes it (runScorecardPhase).
func (s *Scheduler) analysisPhases() *collector.AnalysisPhases {
	phases := collector.NewAnalysisPhases(s.store, s.logger, s.cfg.Collection, s.analysisGitHubAPI, s.osvCache)
	phases.RetainClone = true
	return phases
}

// scorecardSkipReason names a scorecard outcome that is a deliberate skip
// rather than a failure, for the phase line's skip_reason: "" when the phase
// ran (or failed). v0.29.10: collector.ErrScorecardNoToken — no usable GitHub
// token and no clone — is "no_usable_token". 0.30.4:
// collector.ErrScorecardRemoteSetKept — a local run was due and was not made
// over a stored remote set, on whichever arm turned to local mode (after a
// failed remote attempt, with no token lent, on a base URL that is not public
// GitHub, on a local-only platform) — is "remote_set_kept".
// collector.ErrScorecardBackoff — the repository's last scorecard runs ended
// at the time limit and its wait has not passed, so the phase started
// nothing this cycle — is "backoff"; the phase line then also carries
// failed_attempts and next_attempt_at.
func scorecardSkipReason(err error) string {
	switch {
	case errors.Is(err, collector.ErrScorecardNoToken):
		return "no_usable_token"
	case errors.Is(err, collector.ErrScorecardRemoteSetKept):
		return "remote_set_kept"
	case errors.Is(err, collector.ErrScorecardBackoff):
		return "backoff"
	}
	return ""
}

// runScorecardPhase is Phase 4b of the per-repo pipeline (v0.27.5 —
// extracted from runFacadeAndAnalysis).
//
// Mode order: GitHub repos run REMOTE-primary (--repo, full ~18-check
// set, ~40 API calls measured) with the retained analysis clone as the
// LOCAL backstop on error/timeout (--local, ~11 checks, 0 GitHub API calls —
// 11 checks beat none). With no usable GitHub token lent, remote is never
// attempted (v0.29.10): local at once, or ErrScorecardNoToken without a
// clone, recorded as skip_reason=no_usable_token. GitLab and generic-git
// repos run local only (scorecard's GitLab remote support is immature).
//
// Tokens: scorecard receives a comma-separated GITHUB_TOKEN BORROWED
// from the pool (collection.scorecard_token_count; 0 = all usable tokens)
// and round-robins it per request. No in-flight lease is held — the
// pre-v0.27.5 GetKey + MarkDepleted pattern is gone: checking one key
// out starved it against 40 collection workers and was the measured
// cause of the multi-DAY remote hangs (scorecard sleeps through the
// single token's rate-limit reset). Since 2026-09-12 the loan is
// ACCOUNTED (KeyPool.LendTokens) and the subprocess count is bounded
// by scorecardSem — the two things a subprocess cannot do for itself.
//
// The wait after timed-out runs: before anything else the phase asks
// collector.CheckScorecardBackoff whether the repository's last scorecard
// runs ended at the time limit and its wait has not passed. If so the phase
// starts nothing this cycle: no slot, no loan, no subprocess, and one INFO
// phase line with skip_reason=backoff (no WARN: a waiting repository is the
// steady state; the WARN was logged when the run was counted). This is the
// scheduler's only path to collector.RunScorecard, so no collection cycle
// runs scorecard around the wait. The wait's unit is the collection cycle
// (collection.days_until_recollect), on every platform alike. RunScorecard
// itself keeps the count.
//
// The retained temp clone is cleaned up after scorecard finishes,
// regardless of outcome.
func (s *Scheduler) runScorecardPhase(ctx context.Context, repoID int64, repo *model.Repo, analysisClonePath string) {
	repoURL := scorecardRepoURL(repo)

	// Clean up the retained temp clone once scorecard is done — on
	// every exit, the shutdown one included.
	defer func() {
		if analysisClonePath == "" {
			return
		}
		if err := os.RemoveAll(analysisClonePath); err != nil {
			s.logger.Warn("failed to remove retained analysis clone", "path", analysisClonePath, "error", err)
		} else {
			s.logger.Info("removed retained analysis clone after scorecard", "path", analysisClonePath)
		}
	}()

	phaseStart := time.Now()

	// phaseLine is the one "scorecard phase complete" line, for a phase
	// that ran and for one that was skipped inside its wait.
	//
	// PHASE cost, as opposed to the per-attempt cost the collector
	// logs. This is the number that answers "how long did scorecard
	// hold this collection worker's slot" — remote attempt plus local
	// fallback plus persistence — and it is what makes the cost
	// checkable per repo instead of by inference.
	phaseLine := func(scResult *collector.ScorecardResult, scErr error, slotWait time.Duration) {
		mode, apiCalls, written := "none", int64(0), false
		if scResult != nil {
			mode, apiCalls, written = scResult.Mode, scResult.APICalls, !scResult.Discarded
		}
		attrs := []any{
			"repo_id", repoID,
			"ok", scErr == nil,
			"mode", mode,
			"written", written,
			"skip_reason", scorecardSkipReason(scErr),
			"api_calls_used", apiCalls,
			"api_calls_basis", collector.ScorecardAPICallsBasis,
			"phase_duration", time.Since(phaseStart), // includes slot_wait
			"slot_wait", slotWait,
		}
		var backoff *collector.ScorecardBackoffError
		if errors.As(scErr, &backoff) {
			attrs = append(attrs, "failed_attempts", backoff.FailedAttempts, "next_attempt_at", backoff.NextAttemptAt.UTC())
		}
		s.logger.Info("scorecard phase complete", attrs...)
	}

	// The wait after timed-out runs, asked before the slot and the loan: a
	// repository inside it must not queue for a subprocess slot (a phase
	// has waited minutes for one) or hold tokens. A count that cannot be
	// read is logged by the check, and the phase runs.
	cycle := s.cfg.Collection.RecollectAfterDuration()
	if waitErr := collector.CheckScorecardBackoff(ctx, s.store, repoID, cycle, s.logger); waitErr != nil {
		if !errors.Is(waitErr, collector.ErrScorecardBackoff) {
			return // the job is stopping: nothing started, nothing to report
		}
		phaseLine(nil, waitErr, 0)
		return
	}

	// Subprocess ceiling (2026-09-12): wait for a slot BEFORE borrowing
	// tokens, so tokens are never held by a phase that is only queued.
	// The wait is inline in the job by design — a finished cycle is
	// fully finished — and is INCLUDED in phase_duration (the
	// phase holds the worker while queued) and reported
	// on its own as slot_wait.
	semWait := time.Now()
	select {
	case s.scorecardSem <- struct{}{}:
	case <-ctx.Done():
		return // shutdown while queued for a slot: nothing started
	}
	defer func() { <-s.scorecardSem }()
	slotWait := time.Since(semWait)
	if slotWait > time.Second {
		s.logger.Info("scorecard waited for a subprocess slot",
			"repo_id", repoID, "waited", slotWait, "max_concurrent", cap(s.scorecardSem))
	}

	token, instrumentToken, releaseTokens := collector.ScorecardTokens(
		s.ghKeys, s.cfg.Collection.ScorecardTokenCountOrDefault())
	defer releaseTokens()

	// The v0.29.5 token-contention probe, kept: token_count and the
	// pool's state at attempt start, correlated against the "scorecard
	// attempt" outcomes, is what showed scorecard was a SYMPTOM of the
	// pool's concentration (the 2026-09-12 analysis) rather than a
	// cause. Now also carries the pool-wide in-flight count.
	tokenCount := 0
	if token != "" {
		tokenCount = strings.Count(token, ",") + 1
	}
	poolRemaining, poolAlive, poolInflight := -1, -1, -1
	if s.ghKeys != nil {
		poolRemaining, poolAlive = s.ghKeys.TotalRemaining(), s.ghKeys.AliveCount()
		_, poolInflight = s.ghKeys.Snapshot()
	}
	s.logger.Info("scorecard tokens",
		"repo_id", repoID,
		"token_count", tokenCount,
		"pool_alive_keys", poolAlive,
		"pool_remaining", poolRemaining,
		"pool_inflight", poolInflight)

	scResult, scErr := collector.RunScorecard(ctx, s.store, repoID, collector.ScorecardOptions{
		RepoURL:         repoURL,
		LocalPath:       analysisClonePath,
		RemotePrimary:   repo.Platform == model.PlatformGitHub,
		Timeout:         s.cfg.Collection.ScorecardTimeout(),
		GithubToken:     token,
		InstrumentToken: instrumentToken,
		APIBaseURL:      s.ghAPIBase,
		CollectionCycle: cycle,
	}, s.logger)
	if errors.Is(scErr, context.Canceled) {
		return // shutdown, not a failure
	}

	phaseLine(scResult, scErr, slotWait)

	switch {
	case errors.Is(scErr, collector.ErrScorecardNoToken):
		// RunScorecard already logged the WARN naming the cause; the
		// repository is retried on its next cycle.
	case errors.Is(scErr, collector.ErrScorecardRemoteSetKept):
		// Likewise (0.30.4): what led to local mode and the kept set are
		// in RunScorecard's WARN.
	case scErr != nil:
		s.logger.Warn("scorecard failed", "repo_id", repoID, "error", scErr)
	}
}

// runCommitResolution resolves git commit emails to GitHub users.
// Only runs for GitHub repos when API keys are available.
func (s *Scheduler) runCommitResolution(ctx context.Context, repoID int64, repo *model.Repo) {
	if repo.Platform != model.PlatformGitHub || s.ghKeys == nil {
		return
	}

	resolver := collector.NewCommitResolver(s.store, s.ghKeys, s.ghAPIBase, s.logger).
		WithBareClone(collector.BareClonePath(s.cfg.Collection.RepoCloneDir, repoID))
	resolveResult, resolveErr := resolver.ResolveCommits(ctx, repoID, repo.Owner, repo.Name)
	if errors.Is(resolveErr, context.Canceled) {
		return // shutdown, not a failure
	}
	if resolveErr != nil {
		s.logger.Warn("commit resolution failed", "repo_id", repoID, "error", resolveErr)
	} else if resolveResult != nil {
		s.logger.Info("commit resolution complete",
			"repo_id", repoID,
			"resolved_api", resolveResult.ResolvedAPI,
			"resolved_noreply", resolveResult.ResolvedNoreply,
			"unresolved", resolveResult.Unresolved,
			"unresolved_cached", resolveResult.UnresolvedCached)
	}
	// v0.19.7: ResolveEmailsToCanonical removed from the per-job hot
	// path. It selected up to 500 contributors fleet-wide and called
	// GET /users/{login} per row with a 100ms sleep — duplicate work
	// because EnrichContributor (called by the v0.18.29 runEnrichment
	// ticker) populates Canonical from the same endpoint. Keeping it
	// here meant 120 workers each running the same global pass after
	// every job, racing on cntrb_last_enriched_at UPDATEs and burning
	// REST tokens. The function definition stays — operators may call
	// it manually — but the hot-path call site is gone.
}

// prBatchErrorNeedsFullWalk says whether a pull request batch error in the
// main collection arms force_full_collect (v0.18.24).
//
// In an INCREMENTAL job it does not (0.29.339). The job fails, so
// last_collected holds and the listing ETags are forgotten: the next cycle
// lists the same window, which still contains every pull request of the
// failed batch (a forge's updated_at only moves forward), and fetches each
// one with its children. A walk from since=zero fetched nothing more, at
// the cost of the repository's whole history
// (TestAPRBatchErrorInAnIncrementalJobListsTheSameWindowAgain).
//
// A FULL collection still arms. Its window is held only while what made it
// full stays true: a walk under the fleet-wide collection.force_full that
// the operator then turns off would fall back to the stored last_collected
// and never return to the failed batch.
//
// Gap fill is not decided here and still arms, whatever the main collection
// recorded (buildOutcome): it fetches pull requests by number from OUTSIDE
// the window, and after a partial fill the count gap can be under the
// threshold that starts the next one.
func prBatchErrorNeedsFullWalk(incremental bool, err error) bool {
	return !incremental && errors.Is(err, platform.ErrPRBatch)
}

// forceFullReason is what the force_full log line says armed the flag, and
// the error that did. The job's recorded error (errMsg) can be the main
// collection's while the gap-fill error armed it (0.29.339), so the line
// names the gap-fill error then, not an error that armed nothing.
func forceFullReason(outcome jobOutcome, hostGuard bool) (why, cause string) {
	// Every site that arms forceFull records its cause (buildOutcome is the
	// only one), so there is no fallback to the first error to drift into.
	cause = outcome.forceFullCause
	switch {
	case hostGuard:
		return "the repository is on a GitLab host that is not the configured instance", cause
	case outcome.gapFillArmed:
		return "gap fill ended with a GraphQL PR batch error", cause
	default:
		return "GraphQL PR batch error class", cause
	}
}

// buildOutcome evaluates the collection and facade results to determine
// success/failure and extract counts for the job completion record.
//
// gapFillErr (v0.20.5) is folded into the outcome separately from the
// main-collection error so a gap-fill failure produces:
//   - success=false, and forceFull from errors.Is(gapFillErr,
//     platform.ErrPRBatch) — the error itself, not errMsg
//   - errMsg populated with the gap-fill error text → last_error in
//     aveloxis_ops.collection_queue is non-NULL so operators can
//     SQL-query for the affected repos
//
// Before v0.20.5, the gap-fill error was only WARN-logged in runJob
// and dropped before reaching buildOutcome. The result was a silent
// loop: each incremental cycle re-detected the same gap, gap fill
// failed the same way, last_error stayed NULL, force_full_collect
// stayed FALSE.
func (s *Scheduler) buildOutcome(incremental bool, result *collector.CollectResult, facadeResult *collector.FacadeResult, analysisResult *collector.AnalysisResult, collectionErr error, gapFillErr error, facadeErr error) jobOutcome {
	out := jobOutcome{success: true}

	if collectionErr != nil {
		out.success = false
		out.errMsg = collectionErr.Error()
		// The host guard's refusal (summary/77) arms it too: the git-only
		// cycles advance nothing (the job is not successful), and the first
		// API collection once the server is configured must walk its whole
		// history.
		out.forceFull = prBatchErrorNeedsFullWalk(incremental, collectionErr) || errors.Is(collectionErr, platform.ErrGitLabHostNotConfigured)
		if out.forceFull {
			out.forceFullCause = out.errMsg
		}
	} else if result != nil && len(result.Errors) > 0 {
		out.success = false
		out.errMsg = result.Errors[0].Error()
		// ANY collected error, not the first alone (0.29.335): a batch
		// error behind a listing error armed nothing.
		if i := slices.IndexFunc(result.Errors, func(e error) bool { return prBatchErrorNeedsFullWalk(incremental, e) }); i >= 0 {
			out.forceFull = true
			out.forceFullCause = result.Errors[i].Error()
		}
	}

	// A gap-fill error is RECORDED only when the main collection left no
	// message (the main error is the more informative one). Whether it ARMS
	// force_full does not depend on that (0.29.339): gap fill runs whenever
	// the collection returned no error, so it can fail beside an error the
	// collection only collected, and the pull requests it could not fetch
	// are outside the window whatever else went wrong. Tying the arming to
	// the message let a main batch error in an incremental job hide a
	// gap-fill batch error.
	if gapFillErr != nil {
		if out.errMsg == "" {
			out.success = false
			out.errMsg = gapFillErr.Error()
		}
		if errors.Is(gapFillErr, platform.ErrPRBatch) {
			out.forceFull = true
			out.gapFillArmed = true
			out.forceFullCause = gapFillErr.Error()
		}
	}

	// Item 83 (2026-10-06): the facade's own error is RECORDED. A clone or
	// git log that errored leaves everything downstream of the clone empty
	// (commits, contributor resolution, dependencies, libyear, licenses,
	// SCC, scorecard, SBOM, vulnerabilities), and the WARN alone left a
	// GitHub/GitLab repository's job with no last_error and nothing on the
	// monitor — the example config's /data/aveloxis-repos did this on every
	// fresh host. On an API repository the message goes into last_error
	// and the job-complete line while success stays TRUE: success is what
	// anchors last_collected, keeps the listing ETags and clears
	// force_full_collect (runJob, CompleteJob), and the API phase DID
	// complete — failing the outcome would re-walk the whole API history
	// every cycle for as long as the clone keeps failing (review of this
	// change, HIGH). A failed row is not retried any sooner either way
	// (CompleteJob's due_at is the same on success and failure), so the
	// operator fixes the cause and `prioritize`s. Two guards: a refusal
	// that carries the forge's own notice (blocked, disabled, taken down;
	// item 82) on an API repository is the forge's word, which
	// noteCloneOutcome stores (or warns), not an error to record; a
	// git-only repository (result == nil) has no other collection, so its
	// facade error still FAILS the job (v0.25.38). A default branch the
	// facade PROVED empty is no error at all (v0.29.56) and never reaches
	// here.
	if facadeErr != nil && out.errMsg == "" {
		_, forgeRefusal := platform.NoticeOf(facadeErr)
		switch {
		case result == nil:
			out.success = false
			out.errMsg = "facade collection failed: " + facadeErr.Error()
		case !forgeRefusal:
			out.errMsg = "facade collection failed: " + facadeErr.Error()
		}
	}

	if result != nil {
		out.issues = result.Issues
		out.prs = result.PullRequests
		out.messages = result.Messages
		out.events = result.Events
		out.releases = result.Releases
		out.contributors = result.Contributors
	}

	if facadeResult != nil {
		out.commits = facadeResult.Commits
	}

	// A repo with zero data across all entity types AND zero
	// facade commits likely had an auth failure or is truly empty —
	// mark as failure so it gets retried. v0.20.7 widened the gate
	// to include facade commits: a repo with real git history
	// (out.commits > 0) is provably not empty and provably not
	// auth-failed (facade clones over HTTPS but doesn't go through
	// the API token), so it should NOT be flagged as failure even
	// when API entity counts are all zero. Pre-v0.20.7 this gate
	// wrongly flagged ~100 small-but-real repos like
	// biocorecrg/ggplot2_functions (9 commits, 0 API data) as
	// failures every cycle.
	// v0.29.62: a repository the facade PROVED empty (the default branch
	// resolves to no commit — FacadeResult.EmptyDefaultBranch, v0.29.58)
	// is explained, not suspicious: 668 of 677 failed jobs on a production fleet were
	// these (2026-09-23 log review; worklist 33).
	provenEmpty := facadeResult != nil && facadeResult.EmptyDefaultBranch
	// PR #226 Copilot review 5458877691: the gate reasons from the facade's
	// commit count, and a facade that ERRORED produced none — zero there is
	// unknown, not empty. A quiet INCREMENTAL cycle (nothing new from the
	// API, common) would otherwise fail the job and re-walk the API history
	// every cycle while the clone stays broken, which item 83 above exists
	// to prevent; the facade's error is already the recorded explanation. A
	// FULL collection is still judged (L10 round 1 on 0.29.80): zero API
	// data there — every listing skipped as 403/404, say — is what the gate
	// is for, and a success would clear force_full_collect and leave the API
	// history unwalked for good.
	facadeUnknown := facadeErr != nil && incremental
	if result != nil && !provenEmpty && !facadeUnknown && out.issues == 0 && out.prs == 0 && out.releases == 0 && out.contributors == 0 && out.commits == 0 {
		out.success = false
		if out.errMsg == "" {
			out.errMsg = "no data collected (possible API auth failure or empty repo)"
		}
	}

	// 0.29.335: what was collected and could not be WRITTEN is recorded.
	// The processor counted failed rows and logged them, the facade counted
	// commit rows it could not persist, and neither reached the job's row:
	// success, no last_error. They are recorded and do NOT fail the job
	// (operator, 2026-12-16): a row that fails every time would fail its
	// repository every cycle, with a growing window, and whether such rows
	// exist is not known. One cycle of these counts decides. The commit
	// walk covers the whole branch on every run, so its rows are written
	// again next cycle either way. Only on a job that is otherwise clean:
	// an error already recorded is the more useful line.
	if out.success && out.errMsg == "" {
		out.errMsg = recordedWriteFailures(result, facadeResult)
	}

	// v0.25.38's git-only rule (a failed facade on a generic-git repository
	// reported SUCCESS with no last_error, every cycle) is the result == nil
	// arm of the facade branch above: the facade's error is handed over as
	// a value now, so the nil-facadeResult shape no longer carries it.

	return out
}

// recordedWriteFailures is the last_error line of a job that collected and
// could not write everything, or "" when everything was written.
func recordedWriteFailures(result *collector.CollectResult, facadeResult *collector.FacadeResult) string {
	var parts []string
	plural := func(n int, one, many string) string {
		if n == 1 {
			return fmt.Sprintf("1 %s", one)
		}
		return fmt.Sprintf("%d %s", n, many)
	}
	if result != nil && result.FailedRows > 0 {
		parts = append(parts, plural(result.FailedRows, "staged row", "staged rows"))
	}
	if result != nil && result.FailedChildWrites > 0 {
		parts = append(parts, plural(result.FailedChildWrites, "child write", "child writes"))
	}
	if facadeResult != nil && facadeResult.CommitWriteFailures > 0 {
		parts = append(parts, plural(facadeResult.CommitWriteFailures, "commit row", "commit rows"))
	}
	if len(parts) == 0 {
		return ""
	}
	return "collected but not written (the job is recorded as successful; the log names each): " + strings.Join(parts, ", ")
}

// scorecardRepoURL is the URL the scorecard phase hands the subprocess: the
// row's OWN repo_git, as the facade phase has cloned from since v0.25.38 and
// `aveloxis run-scorecard` passes since v0.29.57 — on a deployment whose
// GitHub is not github.com, a URL synthesised from the platform id names the
// wrong repository, and in local mode rewrites the retained clone's origin
// to the wrong host (Copilot review 5261384568). The synthesis remains ONLY
// for a row that has no URL, as in runFacadeAndAnalysis.
func scorecardRepoURL(repo *model.Repo) string {
	return collector.ScorecardRepoURL(repo.GitURL, repo.Platform, repo.Owner, repo.Name)
}

// generateSBOMs produces CycloneDX and SPDX SBOMs after collection completes.
// Non-fatal — if SBOM generation fails, collection still succeeds.
func (s *Scheduler) generateSBOMs(ctx context.Context, repoID int64) {
	s.analysisPhases().SBOMs(ctx, repoID)
}

// identifyLeftoverDrainSet returns the set of repo_ids with unprocessed
// staging rows from a previous interrupted run. Used by Run() to feed
// LockReposForDrain before launching the background drain.
func (s *Scheduler) identifyLeftoverDrainSet(ctx context.Context) ([]int64, error) {
	rows, err := s.store.Pool().Query(ctx, `
		SELECT DISTINCT repo_id FROM aveloxis_ops.staging WHERE NOT processed`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var repoIDs []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			// 0.29.335: a row that could not be read was left out of
			// the set without a word, so its repository was not drained.
			return nil, fmt.Errorf("leftover staging repositories: %w", err)
		}
		repoIDs = append(repoIDs, id)
	}
	return repoIDs, rows.Err()
}

// processLeftoverStaging drains any unprocessed staging rows from a previous
// interrupted run, synchronously. Kept as a fallback path for when the
// drain-park lock fails (so we never lose data — better to block startup
// than to risk PurgeStagedForRepo wiping in-flight rows). The normal path
// is processLeftoverStagingBackground, called as a goroutine from Run().
func (s *Scheduler) processLeftoverStaging(ctx context.Context) {
	repoIDs, err := s.identifyLeftoverDrainSet(ctx)
	if errors.Is(err, context.Canceled) {
		return // shutdown, not a failure
	}
	if err != nil {
		s.logger.Warn("failed to check for leftover staging rows", "error", err)
		return
	}
	if len(repoIDs) == 0 {
		return
	}

	s.logger.Info("processing leftover staging data from previous run (synchronous fallback)", "repos", len(repoIDs))
	for _, repoID := range repoIDs {
		s.drainOneRepo(ctx, repoID)
	}
}

// processLeftoverStagingBackground is the goroutine entry point for the
// non-blocking drain path. The caller must have already lock-parked
// drainSet via store.LockReposForDrain — those repos are status='collecting'
// with locked_by='<workerID>:drain', invisible to fillWorkerSlots. As each
// repo finishes draining, ReleaseDrainLock returns it to 'queued' so it
// can be picked up for a fresh re-collection without waiting for the
// rest of the drain set to complete.
//
// On context cancel (process shutting down), the loop exits cleanly and
// the shutdown arm releases every repo still parked (releaseOurDrainLocks,
// v0.29.64); the next start re-identifies and re-parks what still has
// staging. A process that dies without shutting down leaves them to the
// next start's RecoverOtherWorkerLocks.
func (s *Scheduler) processLeftoverStagingBackground(ctx context.Context, drainSet []int64) {
	// v0.27.147 (round 26)/v0.27.150 (round 29): heartbeat the WHOLE
	// parked set for the drain's lifetime — the set is lock-parked up
	// front and drained sequentially, so a per-repo beat left the
	// waiting tail's locked_at frozen: one long drain (production has
	// seen ~33h per repo on backlogged staging) let the same process's
	// periodic RecoverStaleLocks (1-hour default) reclaim the tail,
	// which was then drained without a valid lock while routine
	// collection could purge its staging. stop() joins after the loop.
	stopHB := s.store.StartDrainHeartbeat(ctx, s.logger, s.workerID)
	defer stopHB()
	for i, repoID := range drainSet {
		if ctx.Err() != nil {
			s.logger.Info("background drain interrupted by ctx cancel; remaining repos will be re-parked on next startup",
				"remaining", len(drainSet)-i)
			return
		}
		s.drainOneRepo(ctx, repoID)
		err := s.store.ReleaseDrainLock(ctx, repoID, s.workerID, db.DrainReleaseDueNow)
		if errors.Is(err, context.Canceled) {
			return // shutdown: the shutdown arm releases the parked set (releaseOurDrainLocks)
		}
		if err != nil {
			s.logger.Warn("failed to release drain lock; the stop releases it, or stale-lock recovery reclaims it once the drain ends", "repo_id", repoID, "error", err)
		}
	}
	s.logger.Info("background leftover-staging drain complete", "repos", len(drainSet))
}

// drainOneRepo processes one repo's leftover staging rows. Shared by the
// synchronous fallback (processLeftoverStaging) and the background path
// (processLeftoverStagingBackground).
func (s *Scheduler) drainOneRepo(ctx context.Context, repoID int64) {
	repo, err := s.store.GetRepoByID(ctx, repoID)
	if errors.Is(err, context.Canceled) {
		return // shutdown, not a failure
	}
	if err != nil {
		s.logger.Warn("failed to look up repo for leftover processing", "repo_id", repoID, "error", err)
		return
	}
	proc := collector.NewProcessor(s.store, s.logger)
	err = proc.ProcessRepo(ctx, repoID, int16(repo.Platform))
	// Outside any job, and the synchronous fallback neither parks nor
	// releases the queue row: stamp the repository whatever the outcome (a
	// canceled or failed drain may have written part of its rows; the store's
	// stamp outlasts the cancel), so the API's cached answers follow (D7,
	// summary/63).
	detached := context.WithoutCancel(ctx) // a cancellation cannot end the stamp: not classified
	if serr := s.store.StampReposChangedOutsideJob(detached, []int64{repoID}); serr != nil {
		s.logger.Warn("leftover staging: cache-state stamp failed — the repository's cached API answers stay until its next collection",
			"repo_id", repoID, "error", serr)
	}
	if errors.Is(err, context.Canceled) {
		return // shutdown mid-drain: the staging rows stay unprocessed and drain on the next start
	}
	if err != nil {
		s.logger.Warn("failed to process leftover staging", "repo_id", repoID, "error", err)
		return
	}
	s.logger.Info("processed leftover staging data", "repo_id", repoID)
}

// releaseOurLocks releases all queue locks held by this worker instance,
// returning repos to 'queued' status so they can be picked up immediately
// on restart instead of waiting for stale lock timeout. It stamps
// updated_at like every other re-queue: the API's collection generation
// digests it, and a stopped job wrote rows after its claim (v0.29.71
// review round 2).
func (s *Scheduler) releaseOurLocks(ctx context.Context) {
	tag, err := s.store.Pool().Exec(ctx, `
		UPDATE aveloxis_ops.collection_queue
		SET status = 'queued', locked_by = NULL, locked_at = NULL, due_at = NOW(), updated_at = NOW()
		WHERE locked_by = $1 AND status = 'collecting'`, s.workerID)
	if errors.Is(err, context.Canceled) {
		return // the startup call under a ctx canceled before it ran; the shutdown call uses Background
	}
	if err != nil {
		s.logger.Warn("failed to release locks on shutdown", "error", err)
		return
	}
	if tag.RowsAffected() > 0 {
		s.logger.Info("released queue locks", "count", tag.RowsAffected(), "worker_id", s.workerID)
	}
}

// releaseOurDrainLocks returns this process's drain-parked rows to
// 'queued' at shutdown (v0.29.64). A failure is logged; the next start's
// RecoverOtherWorkerLocks still reclaims them.
func (s *Scheduler) releaseOurDrainLocks(ctx context.Context) {
	n, err := s.store.ReleaseDrainLocks(ctx, s.workerID, db.DrainReleaseDueNow)
	if err != nil {
		s.logger.Warn("failed to release drain-parked locks on shutdown — the next start reclaims them", "error", err)
		return
	}
	if n > 0 {
		s.logger.Info("released drain-parked queue locks", "count", n, "worker_id", s.workerID)
	}
}

// refreshOrgs re-scans all org/group-type repo groups for new repos and
// checks existing repos for renames. Runs periodically (default every 4h).
func (s *Scheduler) refreshOrgs(ctx context.Context) {
	groups, err := s.store.GetOrgRepoGroups(ctx)
	if errors.Is(err, context.Canceled) {
		return // shutdown, not a failure
	}
	if err != nil {
		s.logger.Warn("failed to load org repo groups", "error", err)
		return
	}
	if len(groups) == 0 {
		return
	}

	s.logger.Info("refreshing org/group repo lists", "groups", len(groups))

	for _, g := range groups {
		if ctx.Err() != nil {
			return
		}

		var newRepos int
		switch g.Type {
		case "github_org":
			newRepos = s.refreshGitHubOrg(ctx, g)
		case "gitlab_group":
			newRepos = s.refreshGitLabGroup(ctx, g)
		}
		if newRepos > 0 {
			s.logger.Info("new repos discovered in org", "org", g.Name, "new", newRepos)
		}
	}
	// The rename sweep that ran here (prelim over 50 stale repositories) is
	// gone (stage 1 of summary/59, N3): Phase 0's prelim already detects a
	// rename per collection, and this pass only ran while legacy org groups
	// existed.
}

// refreshGitHubOrg lists a legacy GitHub org group through the one lister
// and records what it lists through the one ingest (stage 1 of summary/59).
// Returns the repositories recorded this pass. No personal-account
// fallback: a legacy row is org-typed (N16).
func (s *Scheduler) refreshGitHubOrg(ctx context.Context, g db.OrgGroup) int {
	if !s.githubKeysAvailable() {
		return 0
	}
	// Host gate — see refreshUserOrgs: the group's website names the org,
	// and a github.com org on an Enterprise deployment (or the reverse) is
	// not the same-named org on the configured host.
	if !platform.OrgOnGitHubHost(g.Website, s.ghAPIBase) {
		s.logger.Warn("org refresh skipped — the repo group's website is not on this deployment's GitHub host (the org name would be enumerated on the wrong host), or carries credentials; not enumerated",
			"org", g.Name, "website", platform.RedactURLUserinfo(g.Website), "github_host", platform.GitHubWebHost(s.ghAPIBase))
		return 0
	}
	client := s.githubOrgClient()
	if client == nil {
		return 0
	}
	// Bridge from legacy aveloxis_data.repo_groups to modern
	// aveloxis_ops.user_groups: any user_group whose user_org_requests
	// row points at this org's URL gets every discovered repo linked
	// into aveloxis_ops.user_repos. Looked up once per scan.
	userGroupIDs, ugErr := s.store.GetUserGroupIDsForOrgURL(ctx, g.Website)
	if errors.Is(ugErr, context.Canceled) {
		return 0 // shutdown, not a failure
	}
	if ugErr != nil {
		s.logger.Warn("failed to look up user_groups for org", "org_url", platform.RedactURLUserinfo(g.Website), "error", ugErr)
	}
	targets := ingestTargets{legacyGroupID: g.ID, userGroupIDs: userGroupIDs}
	newCount := 0
	for item, err := range client.ListOwnerRepos(ctx, g.Name, false) {
		if errors.Is(err, context.Canceled) {
			return newCount // shutdown mid-listing, not a failure
		}
		if err != nil {
			// The listing ended early: what was listed is recorded; the next
			// pass retries.
			s.logger.Warn("org refresh: listing failed — recorded what was listed; the next pass retries", "org", g.Name, "error", err)
			break
		}
		out, ierr := s.ingestDiscovered(ctx, item, model.PlatformGitHub, targets)
		if errors.Is(ierr, context.Canceled) {
			return newCount
		}
		if out.created {
			newCount++
		}
	}
	return newCount
}

// refreshGitLabGroup lists a legacy GitLab group through the instance's
// client (gitlabClientForWebURL: the three guards — no GitLab keys, no
// usable host, not the configured instance — run before anything touches
// the network or the store; v0.29.11: through v0.29.10 this sent GitHub
// tokens to the group's host) and records what it lists through the one
// ingest. Returns the repositories recorded this pass.
func (s *Scheduler) refreshGitLabGroup(ctx context.Context, g db.OrgGroup) int {
	client, ok, why := s.gitlabClientForWebURL(g.Website)
	if !ok {
		s.logger.Warn("GitLab group refresh skipped — "+why,
			"group", g.Name, "org_url", platform.RedactURLUserinfo(g.Website))
		return 0
	}
	// Same legacy → user_groups bridge as the GitHub path.
	userGroupIDs, ugErr := s.store.GetUserGroupIDsForOrgURL(ctx, g.Website)
	if errors.Is(ugErr, context.Canceled) {
		return 0 // shutdown, not a failure
	}
	if ugErr != nil {
		s.logger.Warn("failed to look up user_groups for group", "org_url", platform.RedactURLUserinfo(g.Website), "error", ugErr)
	}
	targets := ingestTargets{legacyGroupID: g.ID, userGroupIDs: userGroupIDs}
	newCount := 0
	for item, err := range client.ListGroupProjects(ctx, g.Name) {
		if errors.Is(err, context.Canceled) {
			return newCount // shutdown mid-listing, not a failure
		}
		if err != nil {
			s.logger.Warn("group refresh: listing failed — recorded what was listed; the next pass retries", "group", g.Name, "error", err)
			break
		}
		out, ierr := s.ingestDiscovered(ctx, item.OwnerRepo(), model.PlatformGitLab, targets)
		if errors.Is(ierr, context.Canceled) {
			return newCount
		}
		if out.created {
			newCount++
		}
	}
	return newCount
}

// maybeStartMatviewRebuild starts the weekly rebuild in a goroutine when one
// is owed (matviewPending) and the worker pool has naturally drained below
// the ShouldStartMatviewRebuild threshold. The rebuild itself runs
// concurrently with any remaining in-flight collections — REFRESH
// MATERIALIZED VIEW CONCURRENTLY doesn't block reads, and
// MatviewRebuildActive prevents fillWorkerSlots from claiming new jobs.
//
// Every attempt records when it ended (matviewLastRebuild), whether it
// completed, failed or panicked, so that the hourly check does not queue
// another on the same rebuild day.
func (s *Scheduler) maybeStartMatviewRebuild(ctx context.Context, sem chan struct{}) {
	if !s.matviewPending.Load() {
		return
	}
	// Already running — another poll tick fired while the rebuild goroutine
	// is still in flight. The goroutine will clear both flags on completion.
	if MatviewRebuildActive.Load() {
		return
	}
	if !ShouldStartMatviewRebuild(len(sem), s.cfg.Workers) {
		return
	}
	// Claim the rebuild. CAS guarantees only one goroutine wins.
	if !MatviewRebuildActive.CompareAndSwap(false, true) {
		return
	}
	go func() {
		// The two flags are deferred first, so they clear last: a rebuild
		// that panicked has written its line before collection claims
		// resume and before another rebuild can be queued.
		defer MatviewRebuildActive.Store(false)
		defer s.matviewPending.Store(false)
		defer safego.RecoverWith(s.logger, "matview-rebuild", func(any) {
			// A rebuild that panicked is this rebuild day's attempt, as
			// one that failed is: rebuildMatviews logs a failure and
			// returns, and its time is recorded below. Left unrecorded,
			// the panic cleared the pending flag and the hourly check
			// queued the rebuild again, every hour of the rebuild day.
			ended := time.Now()
			s.matviewLastRebuild.Store(ended.UnixNano())
			// The first moment the hourly check owes a rebuild again, asked
			// of the rule the check uses (matviewNotOwedBefore), so the line
			// cannot say another thing than the check does.
			retry := "never: rebuilds are disabled"
			if notBefore, ok := s.matviewNotOwedBefore(ended); ok {
				retry = notBefore.Format(time.RFC3339)
			}
			s.logger.Error("weekly matview rebuild panicked — recorded as the attempt of the day it ended on, as a rebuild that fails is; the hourly check queues the next one at its first check from retry_not_before on",
				"retry_not_before", retry)
		})
		s.rebuildMatviews(ctx)
		s.matviewLastRebuild.Store(time.Now().UnixNano())
	}()
}

// matviewRebuildSpacing is how long after the end of a rebuild attempt the
// hourly check leaves the next one unqueued, whatever day the attempt ended
// on. It is a floor, not the whole rule: matviewRebuildOwed also allows a
// rebuild day one attempt only.
const matviewRebuildSpacing = 20 * time.Hour

// lastMatviewRebuild is when this process last ended a rebuild attempt; the
// zero time when it has ended none.
func (s *Scheduler) lastMatviewRebuild() time.Time {
	ns := s.matviewLastRebuild.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

// matviewRebuildOwed is the run loop's hourly check. The setting
// collection.matview_rebuild_day names one day of the week, and means one
// rebuild a week, on that day. A rebuild is owed at now when all three hold:
//
//   - now falls on the configured rebuild day. A deployment with rebuilds
//     disabled has no rebuild day (the setting reads as -1, which is no
//     day of the week) and owes none.
//   - No attempt has ended on the calendar day of now. An attempt belongs
//     to the day it ended on, whatever hour it ended and whenever it
//     started, so a rebuild day gets at most one. The spacing below did
//     not say that by itself: an attempt that ended before 04:00 was
//     followed by a second one late the same day.
//   - The last attempt ended more than matviewRebuildSpacing ago. This is
//     what keeps an attempt that ended late on the day before the rebuild
//     day from being followed within hours.
//
// An attempt is a rebuild that completed, failed or panicked. The day is
// read in the location of now, as its weekday is: the run loop asks with
// time.Now(), so both are the process's local time, not UTC.
func (s *Scheduler) matviewRebuildOwed(now time.Time) bool {
	return s.matviewOwedAt(s.lastMatviewRebuild(), now)
}

// matviewOwedAt is the rule of matviewRebuildOwed, with the end of the last
// attempt given (the zero time when there was none): whether a rebuild is
// owed at now.
func (s *Scheduler) matviewOwedAt(last, now time.Time) bool {
	if int(now.Weekday()) != s.cfg.Collection.MatviewRebuildWeekday() {
		return false
	}
	last = last.In(now.Location())
	lastYear, lastMonth, lastDay := last.Date()
	year, month, day := now.Date()
	endedToday := lastYear == year && lastMonth == month && lastDay == day
	return !endedToday && now.Sub(last) > matviewRebuildSpacing
}

// matviewNotOwedBefore returns the first moment at which the hourly check
// owes a rebuild after an attempt that ended at ended, in the location of
// ended. It reports false when rebuilds are disabled: none is ever owed.
//
// It asks the rule (matviewOwedAt) and holds none of its own. After a given
// attempt the rule turns from "not owed" to "owed" at two kinds of moment
// only: the end of the spacing, and the start of a day. The spacing is under
// a day, so the answer is the end of the spacing when that falls on a
// rebuild day other than the attempt's own day, and otherwise the start of
// the first rebuild day after the attempt's own day, which is at most seven
// days later. Those eight moments are asked. At most one of them is owed,
// and it is the answer. (A spacing of a day or more would need more day
// starts; the test that walks the check minute by minute would fail.)
func (s *Scheduler) matviewNotOwedBefore(ended time.Time) (time.Time, bool) {
	moments := []time.Time{ended.Add(matviewRebuildSpacing + time.Nanosecond)}
	for day, i := ended, 0; i < 7; i++ { // the day starts of a week
		day = startOfNextDay(day)
		moments = append(moments, day)
	}
	for _, at := range moments {
		if s.matviewOwedAt(ended, at) {
			return at, true
		}
	}
	return time.Time{}, false
}

// startOfNextDay is the first moment of the calendar day after the day of
// t, in the location of t.
func startOfNextDay(t time.Time) time.Time {
	year, month, day := t.Date()
	next := time.Date(year, month, day+1, 0, 0, 0, 0, t.Location())
	// Where the clocks skip midnight on that day there is no 00:00, and
	// time.Date may answer with a moment of the day before. The day then
	// starts at the first minute that is on it.
	for range 24 * 60 {
		if y, m, d := next.Date(); y != year || m != month || d != day {
			break
		}
		next = next.Add(time.Minute)
	}
	return next
}

// rebuildMatviews refreshes the materialized views and the dm_ aggregate
// tables. Callers must set MatviewRebuildActive before invoking so that
// fillWorkerSlots gates new job claims for the duration; rebuildMatviews
// itself does not touch the worker semaphore.
//
// Replaces the pre-v0.17.1 implementation that drained every worker slot via
// `for range s.cfg.Workers { sem <- struct{}{} }`. That pattern blocked the
// scheduler's main goroutine for the duration of the longest in-flight
// collection — a single 10+ hour parallel-mode job (meshery, 11K+ PRs)
// froze claims for 9 hours on 2026-04-18.
func (s *Scheduler) rebuildMatviews(ctx context.Context) {
	s.logger.Info("weekly matview rebuild: starting (MatviewRebuildActive=true, new claims paused)",
		"active_workers_at_start", "see monitor banner")

	start := time.Now()
	// A `stop serve` inside the multi-hour (views) or multi-day (dm_)
	// pass is the common shape — shutdown is not a failure (the v0.27.28
	// ClassCanceled rule); the rebuild is owed again on the next
	// rebuild day.
	if err := db.RefreshMaterializedViews(ctx, s.store, s.logger); errors.Is(err, context.Canceled) {
		s.logger.Info("weekly matview rebuild canceled by shutdown — owed again on the next rebuild day", "elapsed", time.Since(start).Truncate(time.Second))
		return
	} else if err != nil {
		s.logger.Error("weekly matview rebuild failed", "error", err)
	} else {
		s.logger.Info("weekly matview rebuild complete", "duration", time.Since(start).Truncate(time.Second))
	}

	// Refresh dm_ aggregate tables (dm_repo_annual/monthly/weekly and
	// dm_repo_group variants). These aggregate commit data by email,
	// affiliation, and time period. v0.27.56: skippable by config —
	// the per-repo loop ran 3+ days on the production fleet
	// (2026-07-27→30) while MatviewRebuildActive held all collection
	// claims paused; operators can now keep the weekly matview step
	// and refresh dm_ tables only via `aveloxis refresh-views --aggregates`.
	if s.cfg.Collection.MatviewRebuildSkipDMAggregates {
		s.logger.Info("dm_ aggregate refresh skipped by config (matview_rebuild_skip_dm_aggregates=true) — dm_ tables update only via `aveloxis refresh-views --aggregates`")
	} else {
		aggStart := time.Now()
		if err := s.store.RefreshAllRepoAggregates(ctx, s.logger); errors.Is(err, db.ErrAggregateRebuildRunning) {
			// An operator `refresh-views --aggregates` overlapping the
			// weekly tick is expected, not a failure; the next tick retries.
			s.logger.Warn("dm_ aggregate refresh skipped — another pass holds the aggregate lock; the next weekly tick retries", "error", err)
		} else if errors.Is(err, context.Canceled) {
			s.logger.Info("dm_ aggregate refresh canceled by shutdown — owed again on the next rebuild day", "elapsed", time.Since(aggStart).Truncate(time.Second))
			return
		} else if err != nil {
			s.logger.Error("dm_ aggregate refresh failed", "error", err)
		} else {
			s.logger.Info("dm_ aggregate refresh complete", "duration", time.Since(aggStart).Truncate(time.Second))
		}
	}

	s.logger.Info("weekly matview rebuild: collection will resume on next poll tick")
}

// maybeScanNewOrgs runs on every poll tick (default 10s). A
// user_org_requests row with last_scanned IS NULL is the
// cross-process signal that an org was just registered — an admin
// added it directly, a non-admin's add of an org already registered in a
// group that is not rejected auto-approved (both through AddOrgToGroup:
// portal API, web GUI or the CLI org loaders), or an admin approved a
// pending org request (DecideAddRequest inserts the registration).
// Instead of waiting up to 4 hours for orgRefreshTicker, launch an
// immediate scan scoped to the never-scanned orgs so already-tracked
// repos (e.g. a fully-collected org added to a second group) link
// into the new group within seconds of the add/approval (v0.27.52).
//
// A non-admin's add of a NEW org never fires this: it pends in
// collection_add_requests, and no user_org_requests row exists until an
// admin approves (v0.27.20). A non-admin's auto-approved add (v0.27.84) and
// an admin's add fire it only when registerApprovedOrg inserts a row:
// re-adding the same org_url to a group that registers it inserts nothing.
// Since v0.29.68 a re-add that differs only in letter case inserts nothing
// either (a URL pasted since then is stored in CanonicalOrgURL's form, and
// registerApprovedOrg asks the group case-insensitively before its INSERT —
// which also covers a request pended earlier in another case), so it does
// not fire this; an approval that inserts nothing fires nothing either.
// Rejected-group orgs are excluded by
// the probe itself — the scan's rejected gate deliberately never
// stamps them, so counting them would re-fire the probe every tick.
// A failed enumeration is also safe: MarkOrgRequestScanned stamps
// unconditionally per attempt, so retries fall to the 4h cadence
// instead of looping here.
func (s *Scheduler) maybeScanNewOrgs(ctx context.Context) {
	// Same gate as fillWorkerSlots: while the database is unavailable
	// (nightly Postgres restart), skip silently instead of producing a
	// probe-failed WARN on every 10s poll tick.
	if !s.dbHealthy.Load() {
		return
	}
	// A row counts only while its forge has a usable key: the pass leaves
	// it unstamped otherwise, and counting it would announce a scan every
	// tick that the pass then skips (0.29.106 whole-branch review P2: the
	// GitHub arm's only gate was the pool check in the pass, three INFO
	// lines per 10 s poll forever). GitLab's "no key" word is the empty
	// base; GitHub's is platform.NoGitHubHost, since "" is public GitHub.
	ghBase := platform.NoGitHubHost
	if s.githubKeysAvailable() {
		ghBase = s.ghAPIBase
	}
	glBase := ""
	if s.gitlabKeysAvailable() {
		glBase = s.gitlabWebBase()
	}
	pending, err := s.store.HasNeverScannedOrgs(ctx, ghBase, glBase)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure (the v0.27.28 ClassCanceled rule)
		}
		s.logger.Warn("never-scanned-orgs probe failed", "error", err)
		return
	}
	if !pending {
		return
	}
	// v0.27.83: the demand scan runs under its OWN single-flight flag.
	// Sharing userOrgScanActive with the 4h full pass meant a new
	// registration made mid-pass waited for the entire fleet pass
	// before its quick pickup — a first-experience regression that
	// grows with fleet size. Overlapping the full pass is safe: every
	// write in the scan path is idempotent, and this pass is scoped to
	// never-scanned rows so duplicate enumeration is bounded to orgs
	// registered while a full pass happens to be running.
	s.singleFlight(&s.userOrgDemandActive, "user-org-demand-scan", func() {
		s.logger.Info("new org registrations detected — scanning now instead of waiting for the org refresh ticker")
		s.refreshUserOrgs(ctx, true)
	})
}

// refreshUserOrgs scans user_org_requests for new repos in tracked orgs
// and adds them to the user's group + collection queue. With
// onlyNeverScanned set (the poll-tick demand path) the pass is scoped
// to orgs that have never been enumerated; the 4h ticker pass runs
// unscoped to keep discovering new repos in long-tracked orgs.
func (s *Scheduler) refreshUserOrgs(ctx context.Context, onlyNeverScanned bool) {
	orgs, err := s.store.GetOrgRequests(ctx)
	if errors.Is(err, context.Canceled) {
		return // shutdown, not a failure
	}
	if err != nil {
		// Logged (batch-2 review round 3: this was the one silent arm left
		// in the function); the pass runs again next tick.
		s.logger.Error("org refresh skipped — listing the org registrations failed", "error", err)
		return
	}
	if len(orgs) == 0 {
		return
	}
	if onlyNeverScanned {
		scoped := orgs[:0]
		for _, o := range orgs {
			if o.LastScanned == nil {
				scoped = append(scoped, o)
			}
		}
		orgs = scoped
		if len(orgs) == 0 {
			return
		}
	}

	// v0.27.83 dedup: user_org_requests is unique per (group_id,
	// org_url), so an org tracked by N groups is N rows — and the
	// pre-v0.27.83 loop enumerated the SAME org N times per pass (API
	// pages × N plus per-repo DB round trips × N; the multiplier grows
	// with users × popular orgs). Rows are now resolved and
	// rejected-gated PER ROW first (exact v0.27.20 semantics: a
	// rejected group's row is never linked and never stamped), then
	// grouped by (platform, lowercased org name) — GitHub org names
	// are case-insensitive — so each distinct org is enumerated ONCE,
	// its repos linked into ALL registered groups, and ALL its rows
	// stamped.
	type orgEntry struct {
		requestID int64
		groupID   int64
	}
	type orgScan struct {
		name     string // first-seen casing — used in the API path; a GitLab group's FULL path (N14)
		url      string // the first-seen registration URL — names the GitLab instance
		platform string
		entries  []orgEntry
	}
	var order []string // claim order (most-stale org first)
	grouped := map[string]*orgScan{}
	for _, org := range orgs {
		groupID, err := s.store.GetGroupIDForOrgRequest(ctx, org.OrgRequestID)
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure
		}
		if err != nil {
			// Logged, and the org waits for the next tick (batch-2 review
			// round 2: this was a silent continue beside the fixed gate).
			s.logger.Error("org scan skipped — group lookup failed",
				"org_request_id", org.OrgRequestID, "org", org.OrgName, "error", err)
			continue
		}

		// v0.27.20 gate: a 'rejected' group's orgs never scan.
		// Registration is approval-gated in AddOrgToGroup (presence in
		// user_org_requests = approved), so this is the belt for the
		// group-level abuse lever — RejectGroup must stop org-driven
		// enqueue too, not just direct adds.
		status, serr := s.store.GetGroupStatus(ctx, groupID)
		if errors.Is(serr, context.Canceled) {
			return // shutdown, not a failure
		}
		if serr != nil {
			// A lookup error is not "not rejected" (SR-5; worklist follow-up
			// 2): the org waits for the next tick.
			s.logger.Error("org scan skipped — group status lookup failed",
				"group_id", groupID, "org", org.OrgName, "error", serr)
			continue
		}
		if status == "rejected" {
			s.logger.Warn("org scan skipped — owning group is rejected",
				"group_id", groupID, "org", org.OrgName)
			continue
		}

		// Host gate (v0.29.57, rounds 1–2 on the 5260961848 fixes; the
		// GitLab arm since stage 1e of summary/59): the registered URL
		// names the org; the NAME alone does not. An org registered on a
		// host other than the deployment's GitHub host, or a group on a
		// GitLab instance other than the configured one, is never
		// enumerated here — the same name on the deployment's host is a
		// different org, and GitLab keys go to one host. The store refuses
		// such a GitHub registration in every writer (db.ErrOrgOffGitHubHost);
		// this is the belt for rows that predate it, and the one gate for
		// GitLab. The row stays unstamped (SR-3), so this log repeats each
		// 4-hour pass until the operator removes the row — and the
		// never-scanned probe does not count it (the same predicate,
		// db.OrgScanEligible), so it does not re-fire the demand scan.
		if !db.OrgScanEligible(org.Platform, org.OrgURL, s.ghAPIBase, s.gitlabWebBase()) {
			s.logger.Warn("org scan skipped — the registered URL is not on this deployment's forge host (GitHub: github.base_url; GitLab: gitlab.base_url), or carries credentials; not enumerated",
				"group_id", groupID, "org", org.OrgName, "platform", org.Platform, "org_url", platform.RedactURLUserinfo(org.OrgURL),
				"github_host", platform.GitHubWebHost(s.ghAPIBase), "gitlab_base", s.gitlabWebBase())
			continue
		}

		// The name the forge is asked for: GitHub's account; a GitLab
		// group's FULL path, re-derived from the registered URL at scan
		// time (N14) — rows written before stage 1e stored the first
		// segment, which would enumerate the whole parent group.
		name := org.OrgName
		if org.Platform == "gitlab" {
			ref, perr := platform.ParseOrgRef(org.OrgURL, platform.GitLabHints(s.gitlabAPIBase()))
			if perr != nil {
				// Unreachable past the gate above (it parsed the same URL);
				// logged rather than trusted (SR-5).
				s.logger.Warn("org scan skipped — the registered GitLab URL does not name a group", "group_id", groupID, "org_url", platform.RedactURLUserinfo(org.OrgURL), "error", perr)
				continue
			}
			name = ref.Path
		}

		key := org.Platform + "\x00" + strings.ToLower(name)
		g, ok := grouped[key]
		if !ok {
			g = &orgScan{name: name, url: org.OrgURL, platform: org.Platform}
			grouped[key] = g
			order = append(order, key)
		}
		g.entries = append(g.entries, orgEntry{requestID: org.OrgRequestID, groupID: groupID})
	}

	s.logger.Info("scanning user org requests",
		"count", len(orgs), "distinct_orgs", len(order), "only_never_scanned", onlyNeverScanned)
	noKeysSkipped, noGitLabKeysSkipped := 0, 0
	defer func() {
		if noKeysSkipped > 0 {
			s.logger.Info("user org scan skipped GitHub orgs — no API keys; registrations stay unstamped until keys exist",
				"orgs", noKeysSkipped)
		}
		if noGitLabKeysSkipped > 0 {
			s.logger.Info("user org scan skipped GitLab groups — no API keys; registrations stay unstamped until keys exist",
				"groups", noGitLabKeysSkipped)
		}
	}()
	for _, key := range order {
		if ctx.Err() != nil {
			return // shutdown between orgs
		}
		g := grouped[key]

		// Distinct target groups (case-variant registrations of the same
		// org within one group collapse here).
		var groupIDs []int64
		seenGroup := map[int64]bool{}
		for _, e := range g.entries {
			if !seenGroup[e.groupID] {
				seenGroup[e.groupID] = true
				groupIDs = append(groupIDs, e.groupID)
			}
		}
		targets := ingestTargets{userGroupIDs: groupIDs}

		// The listing and the ingest run together: what the forge lists is
		// recorded as it arrives (the one lister per forge, the one ingest —
		// stage 1 of summary/59). The error contract is the forge-instances release's: a
		// cancellation stamps nothing; a pool emptied mid-listing
		// (ErrNoKeys) leaves the rows unstamped so they retry when keys exist
		// (N8; the demand probe skips while the pool is empty, so this cannot
		// loop); any other listing failure is logged, what was listed stays
		// linked, and the rows are stamped — retries fall to the 4h cadence
		// (the deliberate rule: a failed enumeration must not re-fire the
		// 10s demand probe).
		var listErr error
		listed := 0
		newCounts := map[int64]int{}
		switch g.platform {
		case "github":
			if !s.githubKeysAvailable() {
				noKeysSkipped++
				continue // rows stay unstamped — retried when keys exist
			}
			client := s.githubOrgClient()
			if client == nil {
				noKeysSkipped++
				continue
			}
			// /orgs/ first; a personal account (a definitive 404 on the
			// first page, N16) is listed through /users/.
			for item, err := range client.ListOwnerRepos(ctx, g.name, true) {
				if err != nil {
					listErr = err
					break
				}
				listed++
				out, ierr := s.ingestDiscovered(ctx, item, model.PlatformGitHub, targets)
				if errors.Is(ierr, context.Canceled) {
					return // shutdown between repos: stamp nothing, the next pass re-enumerates
				}
				for gid := range out.linked {
					newCounts[gid]++
				}
			}
		case "gitlab":
			// C4 (stage 1e of summary/59): the group's projects, subgroups
			// included, through the one lister; the client is the configured
			// instance's (the gate above admitted the URL's host).
			if !s.gitlabKeysAvailable() {
				noGitLabKeysSkipped++
				continue // rows stay unstamped — retried when keys exist
			}
			// The stored spelling with the scheme the gate supplied before
			// judging it (ParseOrgRef's WithDefaultScheme): the store has
			// written https:// since v0.27.94, but a pending org request from
			// before then, approved later, is registered as it was pasted —
			// schemeless — and the builder's parse guard read that as a URL
			// with no host: admitted by the gate, refused here, looped
			// unstamped (round-7 review).
			client, ok, why := s.gitlabClientForWebURL(platform.WithDefaultScheme(g.url))
			if !ok {
				s.logger.Warn("user org scan skipped a GitLab group — "+why, "group", g.name, "org_url", platform.RedactURLUserinfo(g.url))
				continue // unstamped (SR-3): the gate and this disagree only on a configuration change mid-pass
			}
			for item, err := range client.ListGroupProjects(ctx, g.name) {
				if err != nil {
					listErr = err
					break
				}
				listed++
				out, ierr := s.ingestDiscovered(ctx, item.OwnerRepo(), model.PlatformGitLab, targets)
				if errors.Is(ierr, context.Canceled) {
					return // shutdown between repos: stamp nothing, the next pass re-enumerates
				}
				for gid := range out.linked {
					newCounts[gid]++
				}
			}
		default:
			continue // no lister for this forge; the row stays unstamped (SR-3)
		}
		if errors.Is(listErr, context.Canceled) {
			return // shutdown mid-listing: stamp nothing
		}
		if errors.Is(listErr, platform.ErrNoKeys) {
			if g.platform == "gitlab" {
				noGitLabKeysSkipped++
			} else {
				noKeysSkipped++
			}
			continue
		}
		if listErr != nil {
			s.logger.Warn("org listing failed — linking what was listed; the next full pass retries",
				"org", g.name, "repos_listed", listed, "error", listErr)
		}

		// Stamp EVERY registration row for this org — they all shared
		// the one enumeration.
		for _, e := range g.entries {
			err := s.store.MarkOrgRequestScanned(ctx, e.requestID)
			if errors.Is(err, context.Canceled) {
				return // shutdown, not a failure
			}
			if err != nil {
				s.logger.Warn("failed to mark org request scanned", "org_request_id", e.requestID, "error", err)
			}
		}
		for _, gid := range groupIDs {
			if newCounts[gid] > 0 {
				s.logger.Info("user org scan found new repos",
					"org", g.name, "group_id", gid, "new_repos", newCounts[gid])
			}
		}
	}

	// v0.27.93 self-heal: enumeration above links only what the forge
	// listing returns. Tracked repos that entered the catalog through
	// other paths (mailing-list loaders, foundation importers, renames,
	// GitLab groups on another instance, which this scan never enumerates)
	// stay unlinked forever (the 2026-08-18 production drift: 9 live
	// repos stranded, incl. gitlab.com/petsc/petsc). One set-based pass
	// per FULL cycle; the 10s demand probe (onlyNeverScanned) stays
	// cheap and skips it.
	if !onlyNeverScanned {
		if linked, err := s.store.ReconcileOrgRepoLinks(ctx); errors.Is(err, context.Canceled) {
			return // shutdown, not a failure
		} else if err != nil {
			s.logger.Warn("org link reconciliation failed", "error", err)
		} else if linked > 0 {
			s.logger.Info("org link reconciliation linked stranded tracked repos",
				"links_inserted", linked)
		}
	}
}

// runBreadth discovers cross-repo activity for contributors via the GitHub Events API.
func (s *Scheduler) runBreadth(ctx context.Context) {
	if !s.githubKeysAvailable() {
		// Item 40: an empty pool's "no API keys" error is a per-contributor
		// fetch error to the coordinator, which stamps it; never run on one.
		return
	}
	if s.breadthWorker == nil {
		// Run() constructs the worker at startup; nil here means the
		// scheduler was built without keys or outside Run (tests).
		return
	}
	result, err := s.breadthWorker.Run(ctx, s.cfg.Collection.BreadthBatchSizeOrDefault(), s.cfg.Collection.BreadthCooldownDuration())
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure (the v0.27.28 ClassCanceled rule)
		}
		s.logger.Warn("breadth worker failed", "error", err)
		return
	}
	if result.ContributorsProcessed > 0 {
		s.logger.Info("breadth worker complete",
			"contributors", result.ContributorsProcessed,
			"events_inserted", result.EventsInserted)
	}
}

func (s *Scheduler) recoverStale(ctx context.Context) {
	recovered, err := s.store.RecoverStaleLocks(ctx, s.cfg.StaleLockTimeout)
	if errors.Is(err, context.Canceled) {
		return // shutdown, not a failure
	}
	if err != nil {
		s.logger.Error("failed to recover stale locks", "error", err)
		return
	}
	if recovered > 0 {
		s.logger.Warn("recovered stale locks", "count", recovered)
	}
}

// storeLikelyBand stores the band of the likely fact at start. A failure
// leaves the band stored before in force and is tried again at the next
// start; the loaders run under whichever band the store holds.
func (s *Scheduler) storeLikelyBand(ctx context.Context, upper, lower float64) {
	changed, err := s.store.SetLikelyBand(ctx, upper, lower)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure
		}
		// The error says which step. When it is the reset walk, the new
		// band is stored and part of the facts are set from it; the walk
		// is recorded and the next start finishes it.
		s.logger.Error("the band of the likely fact could not be stored, or the facts could not all be set again from it; the next start of serve tries again from where this stopped",
			"upper", upper, "lower", lower, "error", err)
		return
	}
	if changed {
		s.logger.Info("the facts of the likely band were set again from the upper value (the band changed, or a reset an earlier start had begun was finished)", "upper", upper, "lower", lower)
	}
}

// enrichmentWorkDirPrefix is the name of a serve's enrichment work
// directory up to its process id.
const enrichmentWorkDirPrefix = "aveloxis-enrich-"

// workDirOwnerAlive says whether a process has this id: the pid file's
// rule (a process this user may not signal counts as running).
func workDirOwnerAlive(pid int) bool { return pidfile.IsRunning(pid) }

// removeDeadEnrichmentWorkDirs removes the enrichment work directories
// under dir, other than own, whose name carries a process id no process
// has. It returns what it removed, what it left (a live id, or a name with
// no process id in it) and what it could not remove, each sorted.
//
// What it cannot see: a serve in another process-id namespace that shares
// this temporary directory (two containers on one mounted /tmp) reads as
// dead here. Its directory is removed and its running load fails and is
// tried again at its next interval; give each container its own TMPDIR.
func removeDeadEnrichmentWorkDirs(dir, own string, alive func(pid int) bool) (removed, kept, failed []string) {
	for _, p := range otherEnrichmentWorkDirs(dir, own) {
		suffix := strings.TrimPrefix(filepath.Base(p), enrichmentWorkDirPrefix)
		pid, err := strconv.Atoi(suffix)
		// Digits only: Atoi also reads a sign, and a negative number names
		// a process GROUP to kill(2).
		if err != nil || pid <= 0 || strings.Trim(suffix, "0123456789") != "" || alive(pid) {
			kept = append(kept, p)
			continue
		}
		if err := os.RemoveAll(p); err != nil {
			failed = append(failed, err.Error())
			continue
		}
		removed = append(removed, p)
	}
	return removed, kept, failed
}

// freshEnrichmentWorkDir makes this process's work directory anew and
// returns its path, or "" when it could not: the loads then use the
// system's temporary files, whose names cannot be predicted.
//
// A directory of this name may exist: a dead serve had this process id, or
// (on a temporary directory other users share) someone made it first. It
// is removed and then made with Mkdir, which fails on anything that is
// there, so the directory used is one THIS process created with mode 0700.
// Until 0.29.283 a removal that failed was only logged and MkdirAll then
// accepted whatever was there, another user's directory or a link to one,
// and the downloads went into it (review of 0.29.277).
func freshEnrichmentWorkDir(dir string, logger *slog.Logger) string {
	if err := os.RemoveAll(dir); err != nil {
		logger.Warn("an enrichment work directory of this process's name exists and could not be removed; the system's temporary files are used for the downloads", "dir", dir, "error", err)
		return ""
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		logger.Warn("could not create the enrichment sources' working directory; the system's temporary files are used for the downloads", "dir", dir, "error", err)
		return ""
	}
	return dir
}

// otherEnrichmentWorkDirs lists the enrichment work directories under dir
// other than own, sorted.
func otherEnrichmentWorkDirs(dir, own string) []string {
	found, err := filepath.Glob(filepath.Join(dir, enrichmentWorkDirPrefix+"*"))
	if err != nil {
		return nil // the pattern is fixed; Glob fails only on a bad pattern
	}
	var out []string
	for _, p := range found {
		// Directories only: a download made with no work directory is a
		// FILE of the same prefix, and it is another process's while it
		// runs. Lstat, so that a link of this name is not followed: it is
		// not a serve's directory, and it is neither listed nor removed.
		if info, err := os.Lstat(p); p != own && err == nil && info.IsDir() {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}
