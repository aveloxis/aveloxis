// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Aveloxis is a data collection tool for open source software community health metrics.
// It collects data from GitHub and GitLab with equal completeness, storing results
// in a shared schema for cross-platform analysis.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aveloxis/aveloxis/internal/api"
	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/httpserver"
	"github.com/aveloxis/aveloxis/internal/mailer"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/monitor"
	"github.com/aveloxis/aveloxis/internal/pidfile"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/platform/github"
	"github.com/aveloxis/aveloxis/internal/platform/gitlab"
	"github.com/aveloxis/aveloxis/internal/safego"
	"github.com/aveloxis/aveloxis/internal/scheduler"
	"github.com/aveloxis/aveloxis/internal/web"
	"github.com/spf13/cobra"
)

// Version is the current Aveloxis version. Single source of truth is db.ToolVersion.
var Version = db.ToolVersion

func main() {
	if err := newRootCmd().Execute(); err != nil {
		os.Exit(exitCodeFor(err))
	}
}

// collectFailedExitCode is `aveloxis collect`'s exit status when it ran and
// one or more of its repositories failed (errCollectFailed). Every other
// failure of every command exits 1, as before: a caller can tell "collect
// ran, and a repository failed" from "collect could not run" (no API keys,
// an unreachable database, a schema behind the binary, a bad config), which
// the data test needs: the first is recorded and its diff still written,
// the second stops it.
const collectFailedExitCode = 3

// exitCodeFor is the process's exit status for a command's error.
func exitCodeFor(err error) int {
	if errors.Is(err, errCollectFailed) {
		return collectFailedExitCode
	}
	return 1
}

// newRootCmd builds the whole command tree. It is separate from main so tests
// can inspect the tree exactly as `--help` renders it
// (TestBoolFlagUsageRendersNoValueName).
func newRootCmd() *cobra.Command {
	root := &cobra.Command{
		Use:   "aveloxis",
		Short: "Open source community health data collection",
	}

	var cfgPath string
	root.PersistentFlags().StringVarP(&cfgPath, "config", "c", "aveloxis.json", "path to config file")

	root.AddCommand(
		collectCmd(&cfgPath),
		signupEscrowCmd(&cfgPath),
		serveCmd(&cfgPath),
		apiCmd(&cfgPath),
		scancodeWorkerCmd(&cfgPath),
		webCmd(&cfgPath),
		startCmd(&cfgPath),
		stopCmd(&cfgPath),
		addRepoCmd(&cfgPath),
		loadFoundationCoreReposCmd(&cfgPath),
		loadFoundationOrgsCmd(&cfgPath),
		loadApacheListsCmd(&cfgPath),
		backfillExternalKeysCmd(&cfgPath),
		backfillMailingListProjectionCmd(&cfgPath),
		resolveEmailIdentitiesCmd(&cfgPath),
		stripQuotedHistoryCmd(&cfgPath),
		registerJiraProjectsCmd(&cfgPath),
		backfillJiraIdentitiesCmd(&cfgPath),
		deployChecklistCmd(&cfgPath),
		ackDeployCmd(&cfgPath),
		mailingListStatsCmd(&cfgPath),
		verifyMailingListCmd(&cfgPath),
		registerMailingListCmd(&cfgPath),
		loadNumfocusProjectsCmd(&cfgPath),
		loadNumfocusOrgsCmd(&cfgPath),
		addKeyCmd(&cfgPath),
		prioritizeCmd(&cfgPath),
		recollectCmd(&cfgPath),
		migrateCmd(&cfgPath),
		migrateCntrbIDsCmd(&cfgPath),
		mergeCntrbCollisionsCmd(&cfgPath),
		dedupReposCmd(&cfgPath),
		backfillIdentitiesCmd(&cfgPath),
		refreshViewsCmd(&cfgPath),
		installToolsCmd(),
		upgradeToolsCmd(),
		sbomCmd(&cfgPath),
		shadowDiffCmd(),
		dataTestCmd(&cfgPath),
		testMailCmd(&cfgPath),
		stagingStatsCmd(&cfgPath),
		healVulnerabilitiesCmd(&cfgPath),
		advisorySourcesCmd(&cfgPath),
		healLibyearCmd(&cfgPath),
		healCommitDailyCmd(&cfgPath),
		healCollectionGapsCmd(&cfgPath),
		markGoneReposCmd(&cfgPath),
		runScorecardCmd(&cfgPath),
		distributionStatsCmd(&cfgPath),
		versionCmd(),
		manifestReadCmd(),
		healMessagesCmd(&cfgPath),
		reconcileReposCmd(&cfgPath),
		dataVerifyCmd(&cfgPath),
		generateShowcaseCmd(&cfgPath),
		backfillRepoMetadataCmd(&cfgPath),
		adoptForgeIDCmd(&cfgPath),
		rewalkWhitespaceCmd(&cfgPath),
	)
	return root
}

// --- serve: long-running scheduler + monitor ---

func serveCmd(cfgPath *string) *cobra.Command {
	var (
		monitorAddr      string
		workers          int
		useAugurKeys     bool
		allowSecondServe bool
	)

	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the collection scheduler and monitoring dashboard",
		Long: `Starts the scheduler, which continuously collects data for all repos
in the queue. Also starts the web monitor (like Flower for Celery).

The queue is stored in Postgres. Multiple aveloxis instances can share
the same queue — each claims jobs via SELECT ... FOR UPDATE SKIP LOCKED.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			// If --workers wasn't explicitly set on the CLI, use the config
			// file value. This lets users set workers in aveloxis.json without
			// needing to pass it on the command line every time.
			if !cmd.Flags().Changed("workers") {
				cfg := loadConfig(*cfgPath, slog.New(slog.NewTextHandler(os.Stderr, nil)))
				if cfg.Collection.Workers > 0 {
					workers = cfg.Collection.Workers
				}
			}
			return runServe(*cfgPath, monitorAddr, workers, useAugurKeys, allowSecondServe)
		},
	}

	cmd.Flags().StringVar(&monitorAddr, "monitor", "127.0.0.1:5555", "address for the monitoring dashboard")
	cmd.Flags().IntVar(&workers, "workers", 1, "number of concurrent collection workers")
	cmd.Flags().BoolVar(&useAugurKeys, "augur-keys", false, "load API keys from Augur's augur_operations.worker_oauth table")
	// 2026-09-11 (F3). Serve REFUSES to start when another
	// aveloxis-serve is already connected to the same database; this is
	// the deliberate override. A CLI flag rather than a config key on
	// purpose: a config key persists silently and would make the second
	// serve invisible again, which is the failure this refusal exists to
	// prevent. `aveloxis start serve` does not forward it — a deliberate
	// second serve is the foreground/systemd shape (see
	// docs/guide/dedicated-scancode-host.md).
	cmd.Flags().BoolVar(&allowSecondServe, "allow-second-serve", false,
		"start even though another aveloxis-serve is connected to this database (competes for the same queue and API keys)")

	return cmd
}

func runServe(cfgPath, monitorAddr string, workers int, useAugurKeys, allowSecondServe bool) error {
	bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := loadConfig(cfgPath, bootLog)
	logger := newLogger(cfg)

	// Write PID file so 'aveloxis stop serve' can find us.
	pidPath := pidfile.Path("serve")
	if err := pidfile.Write(pidPath, os.Getpid()); err != nil {
		logger.Warn("failed to write PID file — 'aveloxis stop' will fall back to pgrep", "path", pidPath, "error", err)
	}
	defer pidfile.RemoveIfOwn(pidPath, os.Getpid()) // never another serve's file (round 5)

	// v0.22.4 item 8 — register SIGUSR1 handler so operators can
	// snapshot the goroutine state of a running serve without killing
	// it. Operator workflow:
	//   kill -USR1 $(cat ~/.aveloxis/aveloxis-serve.pid)
	//   ls -lh ~/.aveloxis/serve-goroutines-*.txt
	uninstallDump := installGoroutineDumpHandler(logger, defaultGoroutineDumpDir())
	defer uninstallDump()

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	manifestReaderSelfTest(ctx, logger) // 0.29.215: one line says whether manifests can be read here

	// v0.29.58: the pool is sized from the scheduler's connection DEMAND
	// (every goroutine class, scheduler.PoolDemand) capped by the server's
	// budget, or by database.pool_max_conns; the decision is logged with
	// its derivation. The old workers+15 literal ignored the distribution
	// and mailing-list workers and every background loop, and the health
	// probe reported the saturated pool as a database outage.
	poolSize := decideServePool(ctx, cfg, workers, logger).Size
	// application_name = "aveloxis-serve" so post-stop verification
	// (and operators reading pg_stat_activity) can filter per-process.
	store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionStringWithAppName(db.AppNameForHost(db.ServeApplicationName)), logger, poolSize)
	if err != nil {
		return fmt.Errorf("connecting to database: %w", err)
	}
	defer store.Close()
	store.SetGitLabBaseURL(cfg.GitLab.BaseURL) // the host guard (summary/77): GitLab is the configured instance only

	// F13 (v0.27.131): serve startup trusts a current schema stamp and
	// skips the migration re-walk (observed 1h42m of backfill-window
	// re-walking on a production fleet with zero collection). `aveloxis migrate`
	// remains the full-run self-heal path and never fast-paths.
	store.SetMigrateFastPath(true)
	store.SetAllowSecondServe(allowSecondServe)
	// serve builds the views when none exist, leaves a complete set alone,
	// and reports a partial set at ERROR without rebuilding it
	// (MatviewsIfMissing); a changed definition, or a view added to an
	// existing set, is a plain `aveloxis migrate`'s job. A deployment with
	// materialized_views off gets none (v0.29.57).
	if cfg.Collection.MaterializedViewsValue() {
		store.SetMatviewMode(db.MatviewsIfMissing)
	}
	// The Aveloxis-owned supply-chain set is built when missing on EVERY
	// serve start, whatever materialized_views says (v0.29.61): the GUI's
	// dependencies page reads it, and it costs seconds.
	store.SetSupplyChainViewMode(db.MatviewsIfMissing)
	if err := store.Migrate(ctx); err != nil {
		return fmt.Errorf("migrating database: %w", err)
	}
	seedCapacityContact(ctx, store, cfg, logger)
	store.LogCapacityInForce(ctx, "serve")

	ghKeys, glKeys, err := loadKeys(ctx, cfg, store, useAugurKeys, logger)
	if err != nil {
		return fmt.Errorf("loading API keys: %w", err)
	}
	ghClient := github.New(cfg.GitHub.GitHubAPIBase(), ghKeys, logger)
	glClient := gitlab.New(cfg.GitLab.BaseURL, glKeys, logger)

	// Start scheduler.
	sched := scheduler.NewWithKeys(store, ghClient, glClient, ghKeys, glKeys, logger, scheduler.Config{
		Workers: workers,
		// The whole aveloxis.json collection block, consumed directly —
		// the scheduler reads knobs through the CollectionConfig
		// accessors, so a new knob needs NO wiring here (v0.25.37).
		Collection: &cfg.Collection,
		// The mail block rides the same single-source pattern
		// (v0.27.12 operator vulnerability digest).
		Mail: &cfg.Mail,
		// The gitlab block: its base_url names the one instance the
		// GitLab keys (glKeys, above) may be sent to (v0.29.11) and, since
		// 0.29.100, the instance whose URLs classify as GitLab (the web
		// base is the classifiers' hint).
		GitLab: &cfg.GitLab,
		// The github block, for the same reason (v0.29.57): its base_url
		// names the host ghKeys may be sent to. Without it the scheduler's
		// own clients were hardcoded to api.github.com, so an Enterprise
		// deployment shipped its token to public GitHub.
		GitHub: &cfg.GitHub,
	})
	// v0.27.12: operator vulnerability digest. Must be injected
	// BEFORE Run starts (the ticker gate is evaluated at startup).
	wireDigestMailer(sched, cfg, logger)
	// v0.27.36 (summary/18 Part 3b): the scheduler goroutine is
	// JOINED on shutdown. Pre-fix, runServe returned as soon as
	// ctx cancelled and the deferred store.Close() raced the
	// scheduler's own drain → releaseOurLocks → Close sequence —
	// silently undoing the v0.20.0/v0.27.25 graceful-shutdown work
	// (the residual "stuck in 'collecting' after stop" source).
	// Past every startup gate (keys loaded, migration done): tell
	// `aveloxis start` so (worklist item 49, review round 2). serve's
	// pidfile is written before its migration on purpose — it is the
	// double-start guard for the whole startup — so it cannot be the
	// readiness signal.
	signalReady(logger)
	schedDone := make(chan struct{})
	go func() {
		defer close(schedDone)
		sched.Run(ctx)
	}()

	// Start monitor.
	// v0.23.0: refresh cadence is operator-configurable via
	// monitor.refresh_seconds in aveloxis.json. Falls back to the
	// package default (60s) when unset / out of bounds.
	mon := monitor.NewWithOptions(store, logger, monitor.Options{
		RefreshSeconds: cfg.Monitor.MonitorRefreshSecondsOrDefault(),
	})
	// The monitor binds INSIDE its goroutine and a failed bind is logged
	// and survived, unlike web and api (serveUntilDone): serve must not
	// refuse to collect because :5555 is taken, and the monitor is
	// auxiliary — so its bind is not part of serve's readiness signal
	// above. Recorded exemption (review round 3 of items 2/37/49).
	srv := newMonitorServer(cfg, monitorAddr, mon.Handler(), logger)
	go func() {
		logger.Info("monitor listening", "addr", monitorAddr)
		if err := srv.ListenAndServe(); err != http.ErrServerClosed {
			logger.Error("monitor server error — serve runs on without the monitor", "addr", monitorAddr, "error", err)
		}
	}()

	<-ctx.Done()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelShutdown()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("monitor server shutdown", "error", err)
	}
	// Wait for the scheduler's graceful shutdown (worker drain, lock
	// release, its own pool close) before the deferred store.Close()
	// runs. Bounded: the scheduler's drain is capped by
	// shutdown_grace_seconds and its wait for the background pools'
	// bookkeeping by the scancode grace + allowance (shutdownBudget);
	// the margin here is a backstop against a wedged DB call in the
	// drain path itself. Expiring here skips releaseOurLocks (the next
	// start's RecoverOtherWorkerLocks covers) and closes the pool under
	// any bookkeeping still in flight — so this bound must exceed the
	// scheduler's (pass 39).
	select {
	case <-schedDone:
	case <-time.After(shutdownBudget(cfg) + 30*time.Second):
		logger.Warn("scheduler did not finish shutdown within the shutdown budget + margin — exiting anyway")
	}
	return nil
}

// shutdownBudget is the longest a graceful serve shutdown takes before
// its pool close: the collection drain grace, plus the operator's
// scancode grace and the runners' bookkeeping allowance the scheduler
// waits for. Every outer bound (the runServe join, `aveloxis stop`'s
// backend poll, the documented systemd TimeoutStopSec) derives from it
// (pass 39).
func shutdownBudget(cfg *config.Config) time.Duration {
	return cfg.Collection.ShutdownGraceDuration() + collector.ScancodeShutdownBound(cfg.Collection.ScancodeShutdownGrace())
}

// --- api: REST API server ---

func apiCmd(cfgPath *string) *cobra.Command {
	var addr string
	cmd := &cobra.Command{
		Use:   "api",
		Short: "Start the Aveloxis REST API server",
		Long: `Starts a REST API server for data access. Used by the monitoring
dashboard and web GUI to fetch repo statistics and SBOMs.

Run alongside 'aveloxis serve' and 'aveloxis web'.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runAPI(*cfgPath, addr)
		},
	}
	cmd.Flags().StringVar(&addr, "addr", "", "listen address for the API server (overrides api.addr in aveloxis.json; default 127.0.0.1:8383)")
	return cmd
}

// warnAPIPortMismatch surfaces the one mistake api.addr makes easy:
// move the API to another port and the web GUI keeps proxying /api/*
// to the old one, so every chart silently 502s while both processes
// look healthy.
//
// Deliberately narrow. api_internal_url pointing at a DIFFERENT HOST
// is a legitimate split deployment (or an nginx hop) and says nothing
// about this machine's api.addr, so only a LOOPBACK target with a
// mismatched port is reported — that combination cannot be right.
// A warning, not an error: the operator may be mid-migration, and web
// serves the GUI fine without the proxy.
func warnAPIPortMismatch(cfg *config.Config, logger *slog.Logger) {
	target, err := url.Parse(strings.TrimSpace(cfg.Web.APIInternalURL))
	if err != nil || target.Host == "" {
		return // web.New already warns about an unparseable value
	}
	host, port, err := net.SplitHostPort(target.Host)
	if err != nil {
		return // no explicit port; nothing to compare
	}
	// "localhost" is loopback but not an IP literal — and it is the
	// spelling docs/guide/api.md teaches, so keying on ParseIP alone
	// made the warning silent for the project's own documented value.
	isLoopback := strings.EqualFold(host, "localhost")
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		isLoopback = true
	}
	if !isLoopback {
		return
	}
	_, apiPort, err := net.SplitHostPort(cfg.API.AddrOrDefault())
	if err != nil || apiPort == port {
		return
	}
	logger.Warn("web.api_internal_url points at a loopback port the API is not listening on — /api/* will 502 and every chart in the GUI will be empty",
		"api_internal_url", platform.RedactURLUserinfo(cfg.Web.APIInternalURL),
		"api_addr", cfg.API.AddrOrDefault(),
		"fix", "set web.api_internal_url to http://127.0.0.1:"+apiPort)
}

func runAPI(cfgPath, addr string) error {
	bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := loadConfig(cfgPath, bootLog)
	logger := newLogger(cfg)

	// The pidfile is written after the schema gate and the bind below
	// (worklist item 49); `aveloxis start` reads readiness from
	// signalReady, not from the pidfile.
	pidPath := pidfile.Path("api")

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	// Flag beats config beats default. `aveloxis start api` passes only
	// --config, so the config value is the one that governs a
	// backgrounded API process (v0.28.19).
	if addr == "" {
		addr = cfg.API.AddrOrDefault()
	}

	store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionStringWithAppName(componentAppName("api")), logger)
	if err != nil {
		return fmt.Errorf("connecting to database: %w", err)
	}
	defer store.Close()
	store.SetGitLabBaseURL(cfg.GitLab.BaseURL) // the host guard (summary/77): GitLab is the configured instance only

	// api does not run migrations — check if schema is current, and refuse
	// a schema behind this binary (worklist item 49: it served queries
	// against columns the schema lacked for the ~80 minutes a migrate ran).
	store.CheckSchemaVersion(ctx, logger)
	if err := store.RequireSchemaCurrent(ctx); err != nil {
		if ctx.Err() != nil {
			return nil // a stop during startup, not a refusal
		}
		return fmt.Errorf("refusing to start api: %w", err)
	}

	store.LogCapacityInForce(ctx, "api")
	store.SetSessionIdle(cfg.Web.SessionIdle()) // the inactivity bound (0.29.113), the one accessor
	apiServer, err := api.NewWithOptions(store, logger, apiOptions(cfg, logger))
	if err != nil {
		return fmt.Errorf("api middleware config: %w", err)
	}
	// Bind before the pidfile and the readiness signal: a port in use is
	// a startup refusal, not a running api (review round 2).
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		logger.Error("API server cannot listen", "addr", addr, "error", err)
		return fmt.Errorf("api: listen on %s: %w", addr, err)
	}
	if err := pidfile.Write(pidPath, os.Getpid()); err != nil {
		logger.Warn("failed to write PID file — 'aveloxis stop' will fall back to pgrep", "path", pidPath, "error", err)
	}
	defer pidfile.RemoveIfOwn(pidPath, os.Getpid())
	signalReady(logger)

	// v0.29.73: recompute cached repository pages after their collections.
	// The re-warm saves the replay list when it stops and then releases the
	// list's lock (whole-branch review of 0.29.119–0.29.123, A7), so it runs
	// on its own cancel — a server that stopped on an error stops it too —
	// and the shutdown below waits for it before the deferred store.Close.
	rewarmCtx, cancelRewarm := context.WithCancel(ctx)
	defer cancelRewarm()
	// A page-cache leader computes on after its caller leaves (0.29.137),
	// but never past the process's stop: rewarmCtx ends on the stop signal
	// AND right after serveUntilDone returns on a server failure (ctx alone
	// stays open on that path — review round 2 F3), so <-rewarmDone below
	// never waits on a computation nobody will read.
	apiServer.BindLifetime(rewarmCtx)
	rewarmDone := make(chan struct{})
	safego.Go(logger, "repository page cache re-warm", func() {
		// The close is deferred first, so it runs last: runAPI waits on it
		// below and then returns, and the process exits. safego.Go's own
		// recover runs after every defer of this function, the close
		// included, so a panic in the re-warm is recovered by the recover
		// deferred here, after the close: its line is written before
		// runAPI goes on.
		defer close(rewarmDone)
		defer safego.Recover(logger, "repository page cache re-warm")
		apiServer.RunRewarm(rewarmCtx)
	})

	// v0.29.89: share the daily request counts with the other api
	// processes, and save what is left once the server has stopped (the
	// same bound serveUntilDone gives in-flight requests).
	safego.Go(logger, "capacity counts", func() { apiServer.RunCapacity(ctx) })

	srv := newAPIServer(cfg, addr, apiServer.Handler(), logger)
	err = serveUntilDone(ctx, srv, ln, logger, "API server")
	cancelRewarm()
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), serverShutdownTimeout)
	defer cancelFlush()
	apiServer.FlushCapacity(flushCtx)
	// The re-warm's last save is bounded by StopTimeout (the same
	// serverShutdownTimeout); waiting here is what the deferred store.Close
	// would do anyway — pgx's pool Close blocks until the list's connection
	// is returned (L10 round F2: a select with its own bound only claimed one).
	<-rewarmDone
	return err
}

// --- collect: one-shot collection ---

// collectAnalysisFlag is the name of collect's --analysis flag: the one
// spelling the command defines it under and data-test asks a binary's
// `collect --help` for (collectSupportsAnalysis).
const collectAnalysisFlag = "analysis"

func collectCmd(cfgPath *string) *cobra.Command {
	var (
		full         bool
		useAugurKeys bool
		analysis     bool
	)

	cmd := &cobra.Command{
		Use:   "collect [repo-urls...]",
		Short: "One-shot collection for specific repos (does not use the queue)",
		Long: `One-shot collection for specific repos, outside the queue: the API
collection, the facade (git log) and commit resolution.

With --analysis, each repository collected also gets the analysis-side
phases the scheduler runs for every job, in its order:
dependency analysis (dependencies, libyear, lockfiles, scc), SBOM generation
and the vulnerability scan, with the same collection settings serve uses.
Those phases contact the package registries and OSV.dev from the host collect
runs on. OpenSSF Scorecard is NOT run by collect: it is a remote run with its
own concurrency limits, which only serve applies.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runCollect(*cfgPath, args, full, useAugurKeys, analysis)
		},
	}

	cmd.Flags().BoolVar(&full, "full", false, "full historical collection")
	cmd.Flags().BoolVar(&useAugurKeys, "augur-keys", false, "load API keys from Augur's worker_oauth table")
	cmd.Flags().BoolVar(&analysis, collectAnalysisFlag, false, "after each repository's collection also run dependency analysis, SBOMs and the vulnerability scan, as the scheduler does (contacts the package registries and OSV.dev from this host; OpenSSF Scorecard is not run)")

	return cmd
}

// logCollectAnalysis logs what the phases of `collect --analysis` returned
// for one repository. A failure is in the scheduler's words for it; a scan
// that completed is always said here, where the job says it only when it
// found something. A phase a stop ended is not a failure and is not logged
// as one.
func logCollectAnalysis(logger *slog.Logger, repoURL string, out collector.AnalysisPhasesResult) {
	// What the phases returned is logged first, also when a stop cut the
	// run short: a phase that had already FAILED was otherwise logged
	// nowhere (review of 0.29.281). A phase the stop itself ended returns
	// the context's error, which the arms below pass over.
	defer func() {
		if out.Interrupted {
			logger.Info("analysis phases interrupted before all of them ran — rerun collect --analysis to finish them", "url", platform.RedactURLUserinfo(repoURL))
		}
	}()
	// stopped: the phase ended because the RUN was stopped. A phase that
	// returns a cancellation while the run is alive was cancelled by
	// something of its own, which is a failure and is logged as one (review
	// round 11: it was logged nowhere).
	stopped := func(err error) bool { return out.Interrupted && errors.Is(err, context.Canceled) }
	switch {
	case out.SkippedNoClone:
		// The scheduler's job says this at INFO because its facade WARN has
		// already said why; a one-shot run's facade error is only counted in
		// the "done" line, so here it is a WARN, whether or not a stop
		// followed. That the SBOMs and the scan ran is said only when the
		// scan returned (review rounds 10 and 11).
		msg := "skipping analysis — the repository has no clone (the facade did not produce one)"
		if out.Scan != nil || (out.ScanErr != nil && !stopped(out.ScanErr)) {
			msg += "; SBOMs and the vulnerability scan ran on the stored dependencies"
		}
		logger.Warn(msg, "url", platform.RedactURLUserinfo(repoURL))
	case stopped(out.AnalysisErr):
	case out.AnalysisErr != nil:
		logger.Warn("analysis failed", "url", platform.RedactURLUserinfo(repoURL), "error", out.AnalysisErr)
	case out.Analysis != nil:
		logger.Info("analysis complete", "url", platform.RedactURLUserinfo(repoURL),
			"dependencies", out.Analysis.Dependencies,
			"libyear_deps", out.Analysis.LibyearDeps,
			"labor_files", out.Analysis.LaborFiles)
	}
	switch {
	case stopped(out.ScanErr):
	case out.ScanErr != nil:
		logger.Warn("vulnerability scan failed", "url", platform.RedactURLUserinfo(repoURL), "error", out.ScanErr)
	case out.Scan != nil:
		logger.Info("vulnerability scan complete", "url", platform.RedactURLUserinfo(repoURL),
			"deps_scanned", out.Scan.TotalDepsScanned,
			"vulns_found", out.Scan.VulnsFound)
	}
}

func runCollect(cfgPath string, repoURLs []string, full, useAugurKeys, analysis bool) error {
	bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := loadConfig(cfgPath, bootLog)
	logger := newLogger(cfg)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionString(), logger)
	if err != nil {
		return fmt.Errorf("connecting to database: %w", err)
	}
	defer store.Close()
	store.SetGitLabBaseURL(cfg.GitLab.BaseURL) // the host guard (summary/77): GitLab is the configured instance only

	// v0.21.5: store.Migrate(ctx) intentionally NOT called here.
	// Schema migrations only run from `aveloxis serve` startup and
	// the dedicated `aveloxis migrate` subcommand. Operators run
	// migrate explicitly before kicking off one-off collections — and a
	// collection on a database behind this binary refuses before loading
	// keys (Copilot PR #252, fifteenth review: its metadata write reaches a
	// 0.29.140 column).
	if err := store.RequireMigrated(ctx); err != nil {
		return err
	}

	ghKeys, glKeys, err := loadKeys(ctx, cfg, store, useAugurKeys, logger)
	if err != nil {
		return fmt.Errorf("loading API keys: %w", err)
	}
	ghClient := github.New(cfg.GitHub.GitHubAPIBase(), ghKeys, logger)
	glClient := gitlab.New(cfg.GitLab.BaseURL, glKeys, logger)

	// --analysis: the analysis-side phases the scheduler's job runs
	// (dependency analysis, SBOMs, vulnerability scan), built by the
	// scheduler's own constructor so the two cannot configure a phase
	// differently. nil without the flag: nothing below runs then.
	var phases *collector.AnalysisPhases
	if analysis {
		var analysisGitHubAPI *platform.HTTPClient
		if ghKeys != nil {
			analysisGitHubAPI = platform.NewHTTPClient(cfg.GitHub.GitHubAPIBase(), ghKeys, logger, platform.AuthGitHub)
		}
		phases = collector.NewAnalysisPhases(store, logger, &cfg.Collection, analysisGitHubAPI, collector.NewOSVCache())
		// The EFFECTIVE settings, where they are used. The clone is not
		// retained: scorecard, its one reader, is not run here.
		logger.Info("collect --analysis: dependency analysis, SBOMs and the vulnerability scan follow each repository's collection (package registries and OSV.dev are contacted from this host; scorecard is not run)",
			phases.SettingsAttrs()...)
	}

	var failed collectFailures
	for _, repoURL := range repoURLs {
		client, owner, repo, err := collector.ClientForRepo(repoURL, platform.GitLabHints(cfg.GitLab.BaseURL), ghClient, glClient)
		if err != nil {
			// What this command does, said here (review round 1 of
			// 0.29.296, B5): the host guard's refusal names the host and the
			// fix only, and collect stores and collects nothing for it.
			logger.Error("skipping repo: not stored, nothing collected", "url", platform.RedactURLUserinfo(repoURL), "error", err)
			failed.add(repoURL, "not stored, nothing collected: "+err.Error())
			continue
		}

		repoID, err := store.UpsertRepo(ctx, &model.Repo{
			Platform: client.Platform(),
			GitURL:   repoURL,
			Name:     repo,
			Owner:    owner,
		})
		if err != nil {
			// An interrupt is not a failed write: the target is counted
			// below and named in the command's error, and nothing is logged
			// as a failure. Every target after it ends here the same way.
			if ctx.Err() == nil {
				logger.Error("failed to upsert repo", "url", platform.RedactURLUserinfo(repoURL), "error", err)
			}
			failed.add(repoURL, "not stored: "+err.Error())
			continue
		}

		// v0.27.139: the incremental lower bound is the queue row's
		// last_collected (start-anchored by CompleteJob), NEVER
		// now−days_until_recollect — the old expression skipped
		// everything last-updated between the previous run and now−D
		// (the podman-desktop blind-window class, CLI edition). A
		// never-collected or untracked repo — and any lookup ERROR
		// (SR-5: an error is not "never collected"; full is the safe
		// direction) — collects from zero.
		var since time.Time
		if !full {
			if lc, lcErr := store.GetRepoLastCollected(ctx, repoID); lcErr != nil {
				// An interrupt: nothing is collected in full, the collection
				// below ends at once on the same context.
				if ctx.Err() == nil {
					logger.Warn("last_collected lookup failed — collecting FULL", "url", platform.RedactURLUserinfo(repoURL), "error", lcErr)
				}
			} else if lc != nil {
				since = *lc
			}
		}

		// The same host the client above was built from: commit resolution
		// builds its own clients from these keys (v0.29.57).
		coll := collector.NewWithOptions(client, store, logger, ghKeys, cfg.GitHub.GitHubAPIBase(), cfg.Collection.RepoCloneDir).
			WithCollectionModes(cfg.Collection.PRChildMode, cfg.Collection.ListingMode,
				cfg.Collection.ThreadingMode, cfg.Collection.ShardSize, cfg.Collection.IssueChildMode)
		result, err := coll.CollectRepo(ctx, repoID, owner, repo, since)
		// --analysis, after the collection and BEFORE the stamp below: these
		// phases write too (dependencies, SBOMs, findings). After EVERY
		// collection, as the scheduler's job does: CollectRepo counts its
		// phases' failures in result.Errors and returns no error, so there
		// is no "succeeded" to wait for (0.29.281's words and its
		// `err == nil` said there was; review of 0.29.281). A repository
		// whose clone could not be made is not analysed (RunAll).
		if phases != nil {
			logCollectAnalysis(logger, repoURL, phases.RunAll(ctx, repoID))
		}
		// Outside the queue no CompleteJob marks the end of this run: stamp
		// the repository so the API replaces its cached answers (v0.29.73).
		// Also after a failure — the run may have written part of its data;
		// the store stamps on a context the interrupt cannot cancel, bounded.
		if stampErr := store.StampReposChangedOutsideJob(ctx, []int64{repoID}); stampErr != nil {
			logger.Warn("could not stamp the repository's cache state — its cached API answers may stay until its next collection",
				"url", platform.RedactURLUserinfo(repoURL), "error", stampErr)
		}
		if reason, bad := collectTargetFailure(err, result); bad {
			failed.add(repoURL, reason)
		}
		if err != nil {
			// An interrupt is counted just above and named in the command's
			// error; it is not logged as a failed collection.
			if ctx.Err() == nil {
				logger.Error("collection failed", "url", platform.RedactURLUserinfo(repoURL), "error", err)
			}
			continue
		}

		logger.Info("done", "url", platform.RedactURLUserinfo(repoURL),
			"issues", result.Issues, "prs", result.PullRequests,
			"messages", result.Messages, "events", result.Events,
			"releases", result.Releases, "contributors", result.Contributors,
			"errors", len(result.Errors))
	}
	return failed.err(len(repoURLs))
}

// collectTargetFailure decides whether one collected target failed, and
// says why. The collection's own error is a failure; so is any error it
// recorded, with the phases' lines in the log above. That is stricter than
// a scheduler job in one case: the one-shot collection records a failed
// clone or commit resolution among its errors, so collect exits 3 for it,
// where the scheduler records a clone failure on an API repository and
// leaves the job successful (so that last_collected advances). Here there
// is no queue row to protect, and a caller reading the exit code should
// learn of it. Rows collected and not written (result.FailedRows) are
// recorded, not a failure, there and here.
func collectTargetFailure(err error, result *collector.CollectResult) (reason string, failed bool) {
	if err != nil {
		return "collection failed: " + err.Error(), true
	}
	if result != nil && len(result.Errors) > 0 {
		return fmt.Sprintf("%d errors recorded, the first: %v", len(result.Errors), result.Errors[0]), true
	}
	return "", false
}

// errCollectFailed is `aveloxis collect`'s error when a target failed.
var errCollectFailed = errors.New("collect: one or more repositories failed")

// collectFailures are the targets of one `aveloxis collect` that failed,
// each with its reason. The command works through every target and then
// exits non-zero if any failed (0.29.336): it returned nil whatever
// happened, so a script reading the exit code saw every run as good.
type collectFailures struct{ lines []string }

// add records one failed target with its reason; the URL's credentials, if
// any, are not kept.
func (f *collectFailures) add(repoURL, reason string) {
	f.lines = append(f.lines, platform.RedactURLUserinfo(repoURL)+": "+reason)
}

// err is the command's error: nil when nothing failed, else every failed
// target with its reason. Every one is named, not the first few: the
// targets are the URLs typed on the command line, so the list is as long
// as the operator made it, and each line is what they need to act on.
func (f *collectFailures) err(targets int) error {
	if len(f.lines) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %d of %d: %s", errCollectFailed, len(f.lines), targets, strings.Join(f.lines, "; "))
}

// --- add-repo: add repos to the collection queue ---

func addRepoCmd(cfgPath *string) *cobra.Command {
	var (
		priority  int
		fromAugur bool
	)

	cmd := &cobra.Command{
		Use:   "add-repo [repo-urls...]",
		Short: "Add repos to the collection queue",
		Long: `Registers repos in the database and adds them to the scheduler queue.
The scheduler (aveloxis serve) will pick them up automatically.

Use --from-augur to import repos from an existing Augur installation's
augur_data.repo table. Each URL is verified against the forge (HTTP HEAD)
and only repos that still exist are imported.`,
		Args: func(cmd *cobra.Command, args []string) error {
			fromAugur, _ := cmd.Flags().GetBool("from-augur")
			if !fromAugur && len(args) == 0 {
				return fmt.Errorf("requires at least 1 repo URL (or --from-augur)")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			if fromAugur {
				return runImportFromAugur(*cfgPath, priority)
			}
			return runAddRepo(*cfgPath, args, priority)
		},
	}

	cmd.Flags().IntVar(&priority, "priority", 100, "queue priority (lower = collected sooner, 0 = immediate)")
	cmd.Flags().BoolVar(&fromAugur, "from-augur", false, "import repos from augur_data.repo (verifies each URL exists)")

	return cmd
}

// isOrgURL checks if a URL points to a GitHub org or GitLab group (not a specific repo).
// Returns (isOrg, host, orgName, platform). ghAPIBase is the deployment's
// GitHub API base (github.base_url): an org is a GitHub org only when it lives
// on that base's web host (platform.IsGitHubHost), because those are the only
// orgs the deployment's keys can enumerate (v0.29.57, Copilot review
// 5260961848 named the web scan's literal "github.com"; this is its CLI
// sibling).
func isOrgURL(rawURL, ghAPIBase string) (bool, string, string, model.Platform) {
	rawURL = strings.TrimSpace(rawURL)
	rawURL = strings.TrimSuffix(rawURL, "/")
	u, err := url.Parse(rawURL)
	if err != nil {
		return false, "", "", 0
	}
	host := strings.ToLower(u.Host)
	path := strings.Trim(u.Path, "/")
	parts := strings.Split(path, "/")

	// GitHub org: https://github.com/chaoss (exactly 1 path segment) on the
	// deployment's GitHub host.
	if platform.IsGitHubHost(host, ghAPIBase) && len(parts) == 1 && parts[0] != "" {
		return true, host, parts[0], model.PlatformGitHub
	}
	// GitLab group: could be 1+ segments, but we only treat it as a group
	// if ParseRepoURL fails (meaning it can't find a project at the end).
	// For now, we try ParseRepoURL first and fall through to org expansion.
	return false, "", "", 0
}

func runAddRepo(cfgPath string, repoURLs []string, priority int) error {
	bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := loadConfig(cfgPath, bootLog)
	logger := newLogger(cfg)

	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionString(), logger)
	if err != nil {
		return fmt.Errorf("connecting to database: %w", err)
	}
	defer store.Close()
	store.SetGitLabBaseURL(cfg.GitLab.BaseURL) // the host guard (summary/77): GitLab is the configured instance only

	// v0.21.5: store.Migrate(ctx) intentionally NOT called here.
	// add-repo trusts that the operator has already run
	// `aveloxis migrate` once for this database.

	refusedURLs := 0
	for _, repoURL := range repoURLs {
		// Check if this is an org/group URL instead of a repo URL.
		if isOrg, _, orgName, plat := isOrgURL(repoURL, cfg.GitHub.GitHubAPIBase()); isOrg {
			logger.Info("expanding organization", "org", orgName, "platform", plat)

			// Create a repo_group for this org so the refresh job can re-scan it later.
			rgType := "github_org"
			if plat == model.PlatformGitLab {
				rgType = "gitlab_group"
			}
			// Stored as typed: rg_website is matched to user-group
			// registrations through db.GetUserGroupIDsForOrgURL, which
			// canonicalizes its argument (db.CanonicalOrgURL — trailing "/",
			// case, scheme), so a second inline spelling of that normalizer
			// here is not needed (PR #218 review D9, SR-17; the trailing-"/"
			// lookup is pinned by TestLegacyMixedCaseOrgRowIsNotDuplicated).
			groupID, err := store.UpsertRepoGroup(ctx, orgName, rgType, repoURL)
			if errors.Is(err, platform.ErrURLUserinfo) {
				// The store refuses a URL carrying credentials (round 6);
				// nothing of this org is expanded, and the run exits nonzero.
				logger.Error("organization not added: its URL carries credentials — remove them and rerun",
					"org", orgName, "url", platform.RedactURLUserinfo(repoURL), "error", err)
				refusedURLs++
				continue
			}
			if err != nil {
				logger.Error("organization not registered", "org", orgName, "error", err)
				continue
			}
			// Registered only (stage 1 of summary/59, N13: the CLI lists
			// nothing itself; serve's org refresh enumerates every registered
			// organization through the one lister on its interval, exactly
			// as the foundation loaders are picked up). Its repositories
			// reach the queue then, at the default priority.
			logger.Info("organization registered — serve lists its repositories on its next org refresh", "org", orgName, "platform", plat, "repo_group_id", groupID)
			continue
		}

		// Regular repo URL — under the configured GitLab instance's web URL
		// it is a GitLab repository whatever its host name says (the
		// classifier's hint; round-3 review of 0.29.100).
		parsed, err := platform.ParseRepoURLWithHints(repoURL, platform.GitLabHints(cfg.GitLab.BaseURL))
		if errors.Is(err, platform.ErrURLUserinfo) {
			// Same refusal as the organisation arm above, same exit (round 7:
			// a refused repo URL exited 0 while a refused org URL did not).
			logger.Error("repository not added: its URL carries credentials — remove them and rerun",
				"url", platform.RedactURLUserinfo(repoURL), "error", err)
			refusedURLs++
			continue
		}
		if err != nil {
			logger.Error("invalid URL", "url", platform.RedactURLUserinfo(repoURL), "error", err)
			continue
		}
		addOneRepo(ctx, store, logger, repoURL, parsed.Owner, parsed.Repo, parsed.Platform, priority)
	}
	if refusedURLs > 0 {
		return fmt.Errorf("%d URL(s) carry credentials and were not added — remove them and rerun", refusedURLs)
	}
	return nil
}

func addOneRepo(ctx context.Context, store *db.PostgresStore, logger *slog.Logger, repoURL, owner, name string, plat model.Platform, priority int) {
	repoID, err := store.UpsertRepo(ctx, &model.Repo{
		Platform: plat,
		GitURL:   repoURL,
		Name:     name,
		Owner:    owner,
	})
	if err != nil {
		logger.Error("failed to register repo", "url", platform.RedactURLUserinfo(repoURL), "error", err)
		return
	}
	if err := store.EnqueueRepo(ctx, repoID, priority); err != nil {
		logger.Error("failed to enqueue repo", "url", platform.RedactURLUserinfo(repoURL), "error", err)
		return
	}
	logger.Info("repo added to queue", "url", platform.RedactURLUserinfo(repoURL), "repo_id", repoID, "priority", priority)
}

func runImportFromAugur(cfgPath string, priority int) error {
	bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := loadConfig(cfgPath, bootLog)
	logger := newLogger(cfg)

	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionString(), logger)
	if err != nil {
		return fmt.Errorf("connecting to database: %w", err)
	}
	defer store.Close()
	store.SetGitLabBaseURL(cfg.GitLab.BaseURL) // the host guard (summary/77): GitLab is the configured instance only

	// v0.21.5: store.Migrate(ctx) intentionally NOT called here.
	// import-from-augur trusts that the operator has already run
	// `aveloxis migrate` once for this database.

	// Read all repos from Augur.
	augurRepos, err := db.LoadAugurRepos(ctx, store.Pool())
	if err != nil {
		return fmt.Errorf("reading Augur repos: %w", err)
	}
	logger.Info("found repos in augur_data.repo", "count", len(augurRepos))

	httpClient := importProbeClient(10 * time.Second)
	var imported, skipped, failed int

	for _, ar := range augurRepos {
		// Parse the URL to determine platform and owner/repo (the configured
		// GitLab instance's URLs are GitLab, by the classifier's hint).
		parsed, err := platform.ParseRepoURLWithHints(ar.RepoGit, platform.GitLabHints(cfg.GitLab.BaseURL))
		if err != nil {
			logger.Warn("skipping unparseable URL", "url", platform.RedactURLUserinfo(ar.RepoGit), "augur_repo_id", ar.RepoID, "error", err)
			skipped++
			continue
		}

		// The outbound-address rule (0.29.132, L10 round 2): a poisoned
		// Augur row is not probed from this machine.
		if err := collector.RefuseRepositoryHost(ctx, ar.RepoGit); err != nil {
			if !errors.Is(err, platform.ErrPrivateAddress) {
				// A resolver failure, not a refusal (round 6): the verify arm's
				// outcome, counted as a failure and driving the exit status.
				logger.Warn("error verifying repo", "url", platform.RedactURLUserinfo(ar.RepoGit), "error", err)
				failed++
				continue
			}
			logger.Warn("repo host refused by the outbound-address rule — not probed, skipping", "url", platform.RedactURLUserinfo(ar.RepoGit), "error", err)
			skipped++
			continue
		}
		// Verify the repo still exists on the forge with an HTTP HEAD.
		exists, err := verifyRepoExists(ctx, httpClient, ar.RepoGit)
		if err != nil {
			logger.Warn("error verifying repo", "url", platform.RedactURLUserinfo(ar.RepoGit), "error", err)
			failed++
			continue
		}
		if !exists {
			logger.Warn("repo no longer exists on forge, skipping", "url", platform.RedactURLUserinfo(ar.RepoGit))
			skipped++
			continue
		}

		// Import into Aveloxis.
		repoID, err := store.UpsertRepo(ctx, &model.Repo{
			Platform: parsed.Platform,
			GitURL:   ar.RepoGit,
			Name:     parsed.Repo,
			Owner:    parsed.Owner,
		})
		if err != nil {
			logger.Error("failed to register repo", "url", platform.RedactURLUserinfo(ar.RepoGit), "error", err)
			failed++
			continue
		}

		if err := store.EnqueueRepo(ctx, repoID, priority); err != nil {
			logger.Error("failed to enqueue repo", "url", platform.RedactURLUserinfo(ar.RepoGit), "error", err)
			failed++
			continue
		}

		imported++
		logger.Info("imported repo", "url", platform.RedactURLUserinfo(ar.RepoGit), "repo_id", repoID)
	}

	logger.Info("import complete",
		"imported", imported,
		"skipped", skipped,
		"failed", failed,
		"total_augur_repos", len(augurRepos),
	)
	// v0.29.59 (review round 1): a scripted import must see a refusal in
	// the exit code, as mark-gone-repos and reconcile-repos do; the
	// failed rows are not persisted, so a rerun re-probes them.
	if failed > 0 {
		return fmt.Errorf("import-augur: %d of %d repositories failed (see the log); a rerun retries them", failed, len(augurRepos))
	}
	return nil
}

// importProbeClient is the existence probe's HTTP client: it does NOT
// follow redirects (v0.29.59 review round 1). A followed redirect hid the
// answer — GitLab sends a private or missing repository to
// /users/sign_in, which lands on 403 — so verifyRepoExists classifies
// the 3xx itself, the way the Apache importer's probe does.
func importProbeClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// verifyRepoExists answers whether a repository URL still serves a
// repository. Only DEFINITIVE answers decide (worklist 47, SR-16): a 2xx
// is present; a 3xx whose Location is another repository path on the
// same host is a rename (present) and one that leaves the repository
// space (GitLab's /users/sign_in) is not publicly available (absent);
// the shared gone rule (404/410/451, platform.IsRepoGoneStatus) is
// absent; anything else — a 403/429 rate limit, a 5xx outage — is an
// ERROR the caller counts as failed, so a rerun re-probes it instead of
// dropping the repository from the import as "no longer exists".
func verifyRepoExists(ctx context.Context, client *http.Client, repoURL string) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, repoURL, nil)
	if err != nil {
		return false, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	resp.Body.Close()
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return true, nil
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		return redirectStaysOnARepository(req.URL, resp.Header.Get("Location")), nil
	case platform.IsRepoGoneStatus(resp.StatusCode):
		return false, nil
	default:
		return false, fmt.Errorf("indeterminate status %d from %s — not an answer", resp.StatusCode, platform.RedactURLUserinfo(repoURL))
	}
}

// redirectStaysOnARepository reports whether a probe's redirect target is
// another repository path on the same host (owner/name, at least two
// path segments) — a rename — rather than a sign-in page or another
// site. No Location, an unparseable one, or a different host is not a
// repository.
func redirectStaysOnARepository(from *url.URL, location string) bool {
	if location == "" {
		return false
	}
	to, err := from.Parse(location)
	if err != nil || !strings.EqualFold(to.Host, from.Host) {
		return false
	}
	segs := strings.Split(strings.Trim(to.EscapedPath(), "/"), "/")
	if len(segs) < 2 || segs[0] == "" || segs[1] == "" {
		return false
	}
	// A forge's account or system space, not a repository (the one list:
	// platform.IsForgeAccountSegment, shared with the store's rename rule).
	return !platform.IsForgeAccountSegment(segs[0])
}

// --- add-key: store API keys in the database ---

func addKeyCmd(cfgPath *string) *cobra.Command {
	var (
		plat      string
		name      string
		fromAugur bool
	)

	cmd := &cobra.Command{
		Use:   "add-key [token]",
		Short: "Store API keys in the database",
		Long: `Stores GitHub or GitLab API tokens in aveloxis_ops.worker_oauth.
Keys stored here are loaded automatically by 'aveloxis serve' and 'aveloxis collect'.

Use --from-augur to copy all keys from augur_operations.worker_oauth into
aveloxis_ops.worker_oauth in one shot. Duplicates are skipped.`,
		Args: func(cmd *cobra.Command, args []string) error {
			fromAugur, _ := cmd.Flags().GetBool("from-augur")
			if !fromAugur && len(args) != 1 {
				return fmt.Errorf("requires exactly 1 token argument (or --from-augur)")
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			if fromAugur {
				return runImportKeysFromAugur(*cfgPath)
			}
			return runAddKey(*cfgPath, args[0], plat, name)
		},
	}

	cmd.Flags().StringVar(&plat, "platform", "github", "platform for this key (github or gitlab)")
	cmd.Flags().StringVar(&name, "name", "", "optional label for this key")
	cmd.Flags().BoolVar(&fromAugur, "from-augur", false, "copy all keys from augur_operations.worker_oauth")

	return cmd
}

func runAddKey(cfgPath, token, plat, name string) error {
	bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := loadConfig(cfgPath, bootLog)
	logger := newLogger(cfg)

	if plat != "github" && plat != "gitlab" {
		return fmt.Errorf("platform must be 'github' or 'gitlab', got %q", plat)
	}

	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionString(), logger)
	if err != nil {
		return err
	}
	defer store.Close()

	// v0.21.5: store.Migrate(ctx) intentionally NOT called here.
	// add-key trusts that the operator has already run
	// `aveloxis migrate` once for this database.

	if err := db.SaveAPIKey(ctx, store.Pool(), name, token, plat); err != nil {
		return fmt.Errorf("saving key: %w", err)
	}

	logger.Info("key stored", "platform", plat, "token_hash", platform.TokenHash(token))
	return nil
}

func runImportKeysFromAugur(cfgPath string) error {
	bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := loadConfig(cfgPath, bootLog)
	logger := newLogger(cfg)

	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionString(), logger)
	if err != nil {
		return err
	}
	defer store.Close()

	// v0.21.5: store.Migrate(ctx) intentionally NOT called here.
	// import-keys-from-augur trusts that the operator has already run
	// `aveloxis migrate` once for this database.

	imported, err := db.ImportKeysFromAugur(ctx, store.Pool())
	if err != nil {
		return fmt.Errorf("importing keys from Augur: %w", err)
	}

	logger.Info("keys imported from augur_operations.worker_oauth", "count", imported)
	return nil
}

// --- prioritize: push a repo to top of queue ---

func prioritizeCmd(cfgPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "prioritize [repo-url]",
		Short: "Push a repo to the top of the collection queue",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runPrioritize(*cfgPath, args[0])
		},
	}
}

func runPrioritize(cfgPath, target string) error {
	bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := loadConfig(cfgPath, bootLog)
	logger := newLogger(cfg)

	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionString(), logger)
	if err != nil {
		return err
	}
	defer store.Close()
	store.SetGitLabBaseURL(cfg.GitLab.BaseURL) // the host guard (summary/77): GitLab is the configured instance only

	// Parse as a repo URL, then look up the tracked row (never create one).
	_, parseErr := platform.ParseRepoURLWithHints(target, platform.GitLabHints(cfg.GitLab.BaseURL))
	if parseErr == nil {
		repoID, err := trackedRepoID(ctx, store, target)
		if err != nil {
			return err
		}
		if err := store.PrioritizeRepo(ctx, repoID); err != nil {
			if errors.Is(err, db.ErrRepoCollecting) {
				// 0.29.335: not a failure of the command.
				logger.Info("boost failed. repository already collecting data",
					"url", platform.RedactURLUserinfo(target), "repo_id", repoID)
				return nil
			}
			return err
		}
		logger.Info("repo pushed to top of queue", "url", platform.RedactURLUserinfo(target), "repo_id", repoID)
		return nil
	}

	// Not a URL — error.
	return fmt.Errorf("could not parse %q as a repo URL: %w", target, parseErr)
}

// --- recollect: flag repos for full (since=zero) re-collection ---
//
// v0.18.24: two triggers set the `force_full_collect` flag on a repo's
// collection_queue row:
//
//   - Manual: `aveloxis recollect <url>...` — this command. One or more
//     URLs, each flipped to force_full_collect=TRUE. The flag is picked
//     up on the repo's next scheduled DequeueNext and determineSince
//     returns zero time for a full pass.
//   - Automatic: the scheduler flips the flag itself when a FULL
//     collection or gap fill ends with a GraphQL-batch error
//     (errors.Is(err, platform.ErrPRBatch) in internal/scheduler's
//     buildOutcome; an incremental job's held window covers it, 0.29.339),
//     and on the GitLab host guard's refusal.
//
// The flag is cleared by CompleteJob on the next successful collection.
// This command does NOT prioritize the repo — operators who want it
// sooner should also run `aveloxis prioritize <url>`.

func recollectCmd(cfgPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "recollect [repo-urls...]",
		Short: "Flag one or more repos for a full (since=zero) re-collection on their next scheduled cycle",
		Long: `Sets the force_full_collect flag on each named repo's collection_queue row.
The flag is picked up on the next scheduler cycle — the repo is re-collected
from the beginning of time (since=zero) instead of using the incremental
window, and the flag is cleared on successful completion.

Use this after a bug fix that invalidates a repo's collected data, or after
a GraphQL PR batch error that may have left some PR child data incomplete
(the scheduler auto-flags this case too).

This command does not change queue priority. Combine with 'aveloxis
prioritize <url>' if you want the repo collected immediately.`,
		Args: cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return runRecollect(*cfgPath, args)
		},
	}
}

func runRecollect(cfgPath string, targets []string) error {
	bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	cfg := loadConfig(cfgPath, bootLog)
	logger := newLogger(cfg)

	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionString(), logger)
	if err != nil {
		return err
	}
	defer store.Close()
	store.SetGitLabBaseURL(cfg.GitLab.BaseURL) // the host guard (summary/77): GitLab is the configured instance only

	var firstErr error
	for _, target := range targets {
		if _, parseErr := platform.ParseRepoURLWithHints(target, platform.GitLabHints(cfg.GitLab.BaseURL)); parseErr != nil {
			logger.Error("could not parse repo URL — skipping", "url", platform.RedactURLUserinfo(target), "error", parseErr)
			if firstErr == nil {
				firstErr = parseErr
			}
			continue
		}
		// Look the repository up; never create a row for a URL that was
		// not added (H-5).
		repoID, err := trackedRepoID(ctx, store, target)
		if err != nil {
			logger.Error("failed to resolve repo_id — skipping", "url", platform.RedactURLUserinfo(target), "error", err)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if err := store.SetForceFullCollect(ctx, repoID, true); err != nil {
			logger.Error("failed to set force_full_collect — skipping", "url", platform.RedactURLUserinfo(target), "repo_id", repoID, "error", err)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		logger.Info("force_full_collect set — repo will be fully re-collected on next scheduler cycle",
			"url", platform.RedactURLUserinfo(target), "repo_id", repoID)
	}
	return firstErr
}

// --- migrate ---

func migrateCmd(cfgPath *string) *cobra.Command {
	var skipViews bool
	var noWait bool
	cmd := &cobra.Command{
		Use:   "migrate",
		Short: "Run database schema migrations",
		Long: `Runs the schema migrations and (by default) drops and re-creates
the materialized views used by 8Knot and analytics.

Use --skip-views to skip the 8Knot materialized view block entirely (the three supply-chain views are always re-created; they cost seconds). This is
useful when you're iterating on a schema-error fix on a large database
where the matview rebuild adds significant time per attempt. Without it,
every view is dropped and re-created from its definition — the only step
that applies a changed definition. ` + "`aveloxis refresh-views`" + ` (and
the weekly rebuild) refresh the data of views that already exist, under
the definitions they already have.

Use --no-wait to fail fast if another aveloxis migration is already in
progress (rather than blocking on the advisory lock until the holder
releases). Useful in CI and ` + "`aveloxis stop all && aveloxis start all`" + `
flows where you want a clear error if a stale process is still
running migrations.

Ctrl-C (or SIGTERM) stops a running migration: the statement in flight is
cancelled on the database server, the schema is not stamped, and the exit
status is non-zero. Run the migrate again to finish; every step is safe to
repeat. A second Ctrl-C ends the process at once and can leave that
statement running on the server.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
			cfg := loadConfig(*cfgPath, bootLog)
			logger := newLogger(cfg)
			// The first Ctrl-C or SIGTERM stops the migration: the
			// statement in flight is cancelled on the server and the run
			// ends in its one "stopped" line, unstamped, with a non-zero
			// exit. A second signal ends the process at once
			// (stopOnFirstSignal).
			ctx, done := stopOnFirstSignal(cmd.ErrOrStderr())
			defer done()
			store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionStringWithAppName("aveloxis-migrate"), logger)
			if err != nil {
				return err
			}
			defer store.Close()
			// The explicit migrate command drops and re-creates every view,
			// which is the only path that applies a CHANGED definition —
			// unless --skip-views is passed, or this deployment does not
			// have materialized views at all (v0.29.57).
			mode := db.MatviewsRebuild
			if skipViews || !cfg.Collection.MaterializedViewsValue() {
				mode = db.MatviewsOff
			}
			store.SetMatviewMode(mode)
			// The supply-chain set is re-created by EVERY migrate — with
			// or without --skip-views, with materialized_views on or off
			// (v0.29.61): a few seconds per view, and the
			// only path that applies a changed definition of theirs.
			store.SetSupplyChainViewMode(db.MatviewsRebuild)
			store.SetMigrateNoWait(noWait)
			if err := store.Migrate(ctx); err != nil {
				return err
			}
			seedCapacityContact(ctx, store, cfg, logger)
			return nil
		},
	}
	cmd.Flags().BoolVar(&skipViews, "skip-views", false,
		"skip the 8Knot materialized view block (a later plain 'aveloxis migrate' re-creates those views; 'aveloxis refresh-views' only refreshes existing ones). The three supply-chain views are re-created regardless — seconds, not hours")
	cmd.Flags().BoolVar(&noWait, "no-wait", false,
		"fail fast if another aveloxis migration is in progress (don't block on the advisory lock)")
	return cmd
}

// refreshViewsSets are the values of `refresh-views --set`: the two view
// sets a database can hold (v0.29.61, worklist 48) or both.
var refreshViewsSets = map[string]bool{"all": true, "8knot": true, "supply-chain": true}

func refreshViewsCmd(cfgPath *string) *cobra.Command {
	var aggregates bool
	var set string
	cmd := &cobra.Command{
		Use:   "refresh-views",
		Short: "Refresh the materialized views (8Knot set, supply-chain set, or both)",
		Long: `Refreshes the data of the materialized views this database has. There are two sets: the 20 materialized views used by 8Knot and other analytics tools (optional — collection.materialized_views, default true; refreshed by serve weekly on collection.matview_rebuild_day) and the three Aveloxis-owned supply-chain views the GUI's dependencies page reads (explorer_package_exposure, explorer_package_advisory, explorer_package_usage; refreshed by serve every collection.supply_chain_refresh_hours, seconds each). --set chooses: all (default), 8knot, or supply-chain. A set the database does not have is reported and skipped. A refresh keeps each view's definition: a release that changes an 8Knot view needs a plain ` + "`aveloxis migrate`" + `; every migrate re-creates the supply-chain views.

--aggregates additionally rebuilds the dm_repo_* / dm_repo_group_* aggregate tables after the views — the per-repo pass the weekly rebuild runs unless collection.matview_rebuild_skip_dm_aggregates is set. It is off by default because that pass runs for hours to days at fleet scale; with the skip knob on, this flag is the ONLY way the dm_ tables update (v0.28.18).`,
		RunE: func(cmd *cobra.Command, args []string) error {
			bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
			cfg := loadConfig(*cfgPath, bootLog)
			logger := newLogger(cfg)
			if !refreshViewsSets[set] {
				return fmt.Errorf("--set %q: use all, 8knot or supply-chain", set)
			}
			ctx := context.Background()
			store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionString(), logger)
			if err != nil {
				return err
			}
			defer store.Close()
			// RefreshMaterializedViews itself reports a database that has no
			// views, and it asks the database rather than the config — an
			// operator who turned the knob off still HAS the views built
			// before, and refusing to refresh those would be a silent no-op
			// over real staleness (v0.29.57).
			var viewErr error
			if set == "all" || set == "8knot" {
				viewErr = db.RefreshMaterializedViews(ctx, store, logger)
			}
			if set == "all" || set == "supply-chain" {
				viewErr = errors.Join(viewErr, db.RefreshSupplyChainViews(ctx, store, logger))
			}
			if !aggregates {
				return viewErr // cobra prints it once; no second copy
			}
			if viewErr != nil {
				logger.Error("materialized view refresh reported failures — continuing to the dm_ aggregate pass; both ride the exit", "error", viewErr)
			}
			// The dm_ pass reads only commits/repos, never a matview, so a
			// stale view is no reason to skip it — with the skip knob on
			// this flag is the ONLY way the dm_ tables update. Both halves'
			// failures ride the (nonzero) exit.
			logger.Info("refresh-views --aggregates: rebuilding dm_ aggregate tables (per-repo pass; hours at fleet scale)")
			aggErr := store.RefreshAllRepoAggregates(ctx, logger)
			return errors.Join(viewErr, aggErr)
		},
	}
	cmd.Flags().BoolVar(&aggregates, "aggregates", false, "also rebuild the dm_repo_* / dm_repo_group_* aggregate tables after the views (slow at fleet scale)")
	cmd.Flags().StringVar(&set, "set", "all", "which views to refresh: all, 8knot (the 20 in matviews.sql) or supply-chain (explorer_package_exposure, explorer_package_advisory, explorer_package_usage)")
	return cmd
}

func sbomCmd(cfgPath *string) *cobra.Command {
	var (
		format string
		output string
		store  bool
	)

	cmd := &cobra.Command{
		Use:   "sbom [repo-id]",
		Short: "Generate a Software Bill of Materials for a repository",
		Long: `Generates a CycloneDX or SPDX SBOM from the dependency data collected
for a repository. The repo must have been collected with dependency/libyear
analysis enabled (runs automatically during aveloxis serve).

Examples:
  aveloxis sbom 42                         # CycloneDX JSON to stdout
  aveloxis sbom 42 --format spdx           # SPDX JSON to stdout
  aveloxis sbom 42 -o sbom.json            # Write to file
  aveloxis sbom 42 --store                 # Store in repo_sbom_scans table`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
			cfg := loadConfig(*cfgPath, bootLog)

			repoID, err := strconv.ParseInt(args[0], 10, 64)
			if err != nil {
				return fmt.Errorf("invalid repo ID: %s", args[0])
			}

			ctx := context.Background()
			dbStore, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionString(), bootLog)
			if err != nil {
				return err
			}
			defer dbStore.Close()

			sbomFormat := collector.FormatCycloneDX
			if format == "spdx" {
				sbomFormat = collector.FormatSPDX
			}

			data, err := collector.GenerateSBOM(ctx, dbStore, repoID, sbomFormat)
			if err != nil {
				return err
			}

			if store {
				if err := collector.StoreSBOM(ctx, dbStore, repoID, data); err != nil {
					return fmt.Errorf("storing SBOM: %w", err)
				}
				fmt.Fprintf(os.Stderr, "SBOM stored in repo_sbom_scans for repo_id %d\n", repoID)
			}

			if output != "" {
				if err := os.WriteFile(output, data, 0o644); err != nil {
					return err
				}
				fmt.Fprintf(os.Stderr, "SBOM written to %s\n", output)
			} else {
				fmt.Println(string(data))
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&format, "format", "cyclonedx", "Output format: cyclonedx or spdx")
	cmd.Flags().StringVarP(&output, "output", "o", "", "Write to file instead of stdout")
	cmd.Flags().BoolVar(&store, "store", false, "Also store the SBOM in repo_sbom_scans")

	return cmd
}

func installToolsCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "install-tools",
		Short: "Install all optional analysis tools (scc, scorecard, scancode, etc.)",
		Long: `Installs all optional third-party tools used by Aveloxis collection phases.
Each tool is independently optional — if not installed, its phase is silently skipped.

Requires Go for scc/scorecard. Requires Python 3.10+ for scancode.

A tool already on PATH is left as it is. scancode, installed now or
before, is also asked whether it starts (scancode --version); the command
exits non-zero, with the repair, while it does not.

Tools installed:
  scc        — Code complexity analysis (repo_labor)
  scorecard  — OpenSSF Scorecard security checks (repo_deps_scorecard)
  scancode   — Per-file license/copyright detection (aveloxis_scan, every 30 days)

Non-interactive: each tool runs in its own process group with pip and git
prompts disabled (a Homebrew formula install never prompts), so credentials
must come from configuration or a keyring; a pip or git credential prompt
fails at once. Any other prompt (an ssh host-key or passphrase question) is
not answered and ends at the bound. Each tool is bounded (the same bound as the monthly check);
Ctrl-C ends the walk. Exits non-zero if any tool fails to install or lands
off PATH, so ` + "`aveloxis install-tools && aveloxis start all`" + ` stops before
a start without the tool.`,
		RunE: func(cmd *cobra.Command, args []string) error {
			return runInstallTools(cmd.Context())
		},
	}
}

func webCmd(cfgPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "web",
		Short: "Run the web GUI for group management (OAuth login)",
		Long: `Starts the web GUI where users can sign in with GitHub or GitLab,
create groups, and add repos or organizations to those groups.

Requires OAuth app credentials in aveloxis.json (web.github_client_id, etc.)
Create a GitHub OAuth app at: https://github.com/settings/developers
Create a GitLab OAuth app at: https://gitlab.com/-/profile/applications`,
		RunE: func(cmd *cobra.Command, args []string) error {
			bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
			cfg := loadConfig(*cfgPath, bootLog)
			logger := newLogger(cfg)

			// Written after the schema gate and the bind below (worklist
			// item 49); `aveloxis start` reads readiness from signalReady.
			webPidPath := pidfile.Path("web")

			ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer cancel()

			store, err := db.NewPostgresStore(ctx, cfg.Database.ConnectionStringWithAppName(componentAppName("web")), logger)
			if err != nil {
				return err
			}
			defer store.Close()
			store.SetGitLabBaseURL(cfg.GitLab.BaseURL) // the host guard (summary/77): GitLab is the configured instance only
			// NOTE: web does NOT run migrations. Use `aveloxis migrate` or
			// `aveloxis serve` for that. Running migrations from both serve
			// and web simultaneously causes conflicts.
			// CheckSchemaVersion logs the verdict; RequireSchemaCurrent
			// refuses a schema behind the binary (worklist item 49).
			store.CheckSchemaVersion(ctx, logger)
			if err := store.RequireSchemaCurrent(ctx); err != nil {
				if ctx.Err() != nil {
					return nil // a stop during startup, not a refusal
				}
				return fmt.Errorf("refusing to start web: %w", err)
			}
			store.LogCapacityInForce(ctx, "web")
			// v0.29.89: the sign-up address escrow (validated at load).
			if err := store.SetSignupEscrowRecipient(cfg.Web.SignupEscrowRecipient); err != nil {
				return fmt.Errorf("web.signup_escrow_recipient: %w", err)
			}
			if r := strings.TrimSpace(cfg.Web.SignupEscrowRecipient); r != "" {
				logger.Info("sign-up escrow: each new account's address is sealed to the configured public key and kept for a year",
					"public_key", r, "retention_days", int(db.SignupRecordRetention.Hours()/24))
			} else {
				logger.Info("sign-up escrow: off (web.signup_escrow_recipient is empty); no address is kept past its UTC day")
			}

			// The web process loads no forge keys (stage 1 of summary/59,
			// C2): an org added or approved in the GUI is listed by serve.
			warnAPIPortMismatch(cfg, logger)

			store.SetSessionIdle(cfg.Web.SessionIdle()) // the inactivity bound (0.29.113), the one accessor
			webServer := newWebServer(store, cfg, logger)
			// GitLab accounts from before 0.29.69 carry no instance and
			// match none at sign-in until this stamps them with the
			// configured one (final review round 3).
			webServer.StampLegacyGitLabAccounts(ctx)
			// Bind before the pidfile and the readiness signal: a port in
			// use is a startup refusal, not a running web (review round 2).
			ln, err := net.Listen("tcp", cfg.Web.Addr)
			if err != nil {
				logger.Error("web GUI cannot listen", "addr", cfg.Web.Addr, "error", err)
				return fmt.Errorf("web: listen on %s: %w", cfg.Web.Addr, err)
			}
			if err := pidfile.Write(webPidPath, os.Getpid()); err != nil {
				logger.Warn("failed to write PID file — 'aveloxis stop' will fall back to pgrep", "path", webPidPath, "error", err)
			}
			defer pidfile.RemoveIfOwn(webPidPath, os.Getpid())
			signalReady(logger)

			srv := newWebHTTPServer(cfg, cfg.Web.Addr, webServer.Handler(), logger)
			return serveUntilDone(ctx, srv, ln, logger, "web GUI")
		},
	}
}

func startCmd(cfgPath *string) *cobra.Command {
	var skipDeployCheck bool
	cmd := &cobra.Command{
		Use:   "start [serve|web|api|scancode-worker|all]",
		Short: "Start aveloxis components in the background",
		Long: `Launches the specified component(s) as background processes, writing
output to log files in ~/.aveloxis/:

  aveloxis start serve            → aveloxis.log          (scheduler + monitor)
  aveloxis start web              → web.log               (web GUI)
  aveloxis start api              → api.log               (REST API)
  aveloxis start scancode-worker  → scancode-worker.log   (dedicated scancode host, v0.27.6)
  aveloxis start all              → serve + web + api (never the scancode worker)

PID files are written to ~/.aveloxis/aveloxis-{serve,web,api,scancode-worker}.pid.
Use 'aveloxis stop' to shut them down gracefully.

A dedicated scancode host runs ONLY 'aveloxis start scancode-worker' —
'start serve' there is the full scheduler (it migrates and collects)
regardless of which knobs the config carries.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			components, err := resolveComponents(args[0])
			if err != nil {
				return err
			}

			// v0.29.0: gate `start serve` / `start all` on the release's
			// manual deploy/heal steps so they can't be silently skipped
			// (there is enough data-side healing this release that a
			// missed step would go unnoticed). Fresh installs and
			// already-acknowledged releases pass through silently.
			//
			// Round-8 finding 3: the already-running check comes FIRST.
			// The gate exists to stop a NEW serve from starting against
			// an un-migrated or un-acknowledged fleet; when serve is
			// already up on this host startComponent refuses the start
			// anyway, so the gate can only produce noise — and the noise
			// is misleading: its other-serve probe (a separate,
			// untagged pool) sights the operator's OWN live serve, prints
			// both readings of a "(this host)" entry, and then
			// startComponent says "serve is already running (PID N)" two
			// lines later. `start all` still starts web and api here;
			// neither was ever gated.
			if slices.Contains(components, "serve") {
				// An UNKNOWN liveness state (round-11 finding 2) skips
				// the gate too: startComponent refuses the start a few
				// lines below with the pidfile error, so prompting the
				// operator here would only precede that refusal.
				_, serveUp, livenessErr := componentAlreadyRunning("serve")
				if !serveUp && livenessErr == nil {
					proceed, migrate, err := runDeployGate(*cfgPath, skipDeployCheck)
					if err != nil {
						return fmt.Errorf("deploy-readiness check: %w", err)
					}
					if !proceed {
						return errors.New(startAbortMessage(db.ToolVersion, migrate))
					}
				}
			}

			return startComponents(components, *cfgPath, startComponent)
		},
	}
	cmd.Flags().BoolVar(&skipDeployCheck, "skip-deploy-check", false, "bypass the release deploy-steps prompt (for automation)")
	return cmd
}

// startComponents starts every component in order and returns the
// failures JOINED, so the exit status is nonzero whenever any start was
// refused while the components that CAN start still do.
//
// Round 16 (Copilot round 6, finding 1): the loop used to print
// "Failed to start %s" and return nil, so `aveloxis start serve` with
// an unreadable pidfile — the round-11 finding-2 refusal, the ONLY hard
// double-start guard — exited 0 having started nothing, and a deploy
// script read that as success. Every failure is reported (the
// v0.27.106 nonzero-exit convention); every component is still
// attempted, because `start all` starts web and api even when serve is
// already up (round-8 finding 3) and a refused serve must not take
// them down with it. A no-op start ("already running") returns nil from
// the starter and stays exit 0. The starter is injected so the loop's
// contract is driven by a test without spawning anything.
func startComponents(components []string, cfgPath string, start func(component, cfgPath string) error) error {
	var errs []error
	for _, comp := range components {
		if err := start(comp, cfgPath); err != nil {
			errs = append(errs, fmt.Errorf("failed to start %s: %w", comp, err))
		}
	}
	return errors.Join(errs...)
}

// componentAlreadyRunning is the ONE spelling (SR-17) of "this host is
// already running that component": a pidfile whose PID is live. It
// returns the live PID so a caller that reports it needs no second
// read. Four readers depend on the same answer — startComponent's
// refusal to double-start, `stop all`'s hint about the worker it left
// running, run-scorecard's refusal to compete with a live serve for the
// API budget, and (round-8 finding 3) `start serve`'s decision to skip
// the deploy gate — and a start that is a no-op must look like a no-op
// to all of them.
//
// THREE-VALUED, not two (round-11 finding 2, SR-5: a lookup ERROR is
// not "no"). Only ENOENT is a definitive "not running"; pidfile.Read
// also returns errors for EACCES, EIO and a corrupt or truncated file
// ("invalid PID in %s"), and through v0.29.4 all of those collapsed
// into not-running. A LIVE serve with an unreadable pidfile therefore
// read as stopped — and startComponent, the only HARD double-start
// guard (the other-serve probe warns, never blocks — a documented
// residual), launched a second scheduler against the same queue and API
// keys. A stale pidfile (readable, PID dead) stays a definitive
// not-running: that is what the liveness check is for.
func componentAlreadyRunning(component string) (int, bool, error) {
	_, pid, found, err := readComponentPID(component)
	if err != nil || !found {
		return 0, false, err
	}
	if !pidfile.IsRunning(pid) {
		return 0, false, nil
	}
	return pid, true, nil
}

// readComponentPID is the ONE spelling (SR-17) of the three-valued
// pidfile read every reader in this file depends on: (path, pid,
// found, err). ENOENT is the only definitive "no pidfile" —
// (path, 0, false, nil). Any other read error (EACCES, EIO, a corrupt
// or truncated file) is UNKNOWN and comes back as the error so the
// caller fails closed (SR-5). Round 17 (Copilot round 7, finding 2)
// moved it here: stopComponent had kept its own `err == nil` spelling
// after round 11 fixed componentAlreadyRunning, so a corrupt pidfile
// was silently dropped — the pgrep fallback usually still found and
// stopped the process, but the file was never reported and the next
// `start` refused on it with nothing in the operator's history to say
// why. The class fixed in round 11, one function down.
func readComponentPID(component string) (string, int, bool, error) {
	path := pidfile.Path(component)
	pid, err := pidfile.Read(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return path, 0, false, nil
		}
		return path, 0, false, fmt.Errorf("cannot determine whether %s is running on this host from %s "+
			"(an unreadable or corrupt pidfile is not evidence that it is stopped): %w", component, path, err)
	}
	return path, pid, true, nil
}

func startComponent(component, cfgPath string) error {
	// Check if already running.
	pidPath := pidfile.Path(component)
	pid, running, err := componentAlreadyRunning(component)
	if err != nil {
		// Round-11 finding 2: refuse rather than double-start. This is
		// the only HARD guard against two schedulers on one host.
		return fmt.Errorf("refusing to start %s: %w", component, err)
	}
	if running {
		fmt.Printf("%s is already running (PID %d)\n", component, pid)
		return nil
	}

	logPath := pidfile.LogPath(component)
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) // the owner's alone: sign-ins and administrator actions (ASVS V16.4.2)
	if err != nil {
		return fmt.Errorf("opening log file %s: %w", logPath, err)
	}

	// Build the command. Pass through the config path flag.
	execPath, err := os.Executable()
	if err != nil {
		logFile.Close()
		return fmt.Errorf("finding executable: %w", err)
	}

	// The readiness pipe (readyFDEnv): the child writes on its end once
	// it is past its startup gates; an exit closes it unwritten.
	readyR, readyW, err := os.Pipe()
	if err != nil {
		logFile.Close()
		return fmt.Errorf("readiness pipe for %s: %w", component, err)
	}
	defer readyR.Close()

	cmdArgs := []string{component, "--config", cfgPath}
	proc := exec.Command(execPath, cmdArgs...)
	proc.Stdout = logFile
	proc.Stderr = logFile
	proc.ExtraFiles = []*os.File{readyW} // the child's descriptor readyFD
	proc.Env = append(os.Environ(), readyFDEnv+"="+strconv.Itoa(readyFD))
	// Detach from the parent process group so it survives terminal close.
	proc.SysProcAttr = &syscall.SysProcAttr{Setsid: true}

	if err := proc.Start(); err != nil {
		logFile.Close()
		readyW.Close()
		return fmt.Errorf("starting %s: %w", component, err)
	}

	pid = proc.Process.Pid
	logFile.Close()
	readyW.Close() // the child holds the only other write end

	// Provisional pidfile, written at once: it is the double-start guard
	// (componentAlreadyRunning reads only this file), so it cannot wait
	// for the child (review round 2). web, api and the scancode worker
	// write the same PID once past their gates (a refused one never does);
	// serve writes it at once and removes it itself when it refuses; below,
	// this child's provisional file is removed only while it still holds
	// this PID (round 5).
	if err := pidfile.Write(pidPath, pid); err != nil {
		fmt.Printf("Warning: started %s (PID %d) but failed to write PID file %s: %v\n", component, pid, pidPath, err)
	}

	// Readiness is the child's own word on the pipe (signalReady, past
	// its gates and, for web and api, its bind); an exit before it is a
	// refusal. Wait for one or the other up to deployGateDialTimeout —
	// the gate's dial bound reused as the parent's patience, not a bound
	// on the child's own dial (its pool ping runs on its signal ctx). A
	// child still starting after that (a long startup migration for
	// serve, a stalled primary) is reported as started; if a web, api or
	// scancode worker then refuses, its provisional pidfile is stale until
	// the next start or stop cleans it (they never wrote it, so nothing
	// removes it); serve removes its own.
	// Wait's error is the child's exit status. It is not read: a child
	// that exits here refused or failed, whatever its status, and the
	// message below sends the operator to its log.
	exited := make(chan struct{}, 1)
	go func() { _ = proc.Wait(); exited <- struct{}{} }()
	switch awaitChildStartup(exited, awaitReadyLine(readyR), deployGateDialTimeout) {
	case childUp:
		fmt.Printf("Started %s (PID %d), logging to %s\n", component, pid, logPath)
		return nil
	case childExited:
		// Only THIS child's provisional pidfile: two `start`s inside the
		// guard's read→write window both spawn, the loser's bind fails,
		// and a plain Remove here would take the winner's file with it
		// (review round 3; the children's own deferred removes share the
		// rule since round 5).
		pidfile.RemoveIfOwn(pidPath, pid)
		return fmt.Errorf("%s exited during startup (it refused to start or failed) — see %s", component, logPath)
	default:
		fmt.Printf("Started %s (PID %d, still starting after %s), logging to %s\n", component, pid, deployGateDialTimeout, logPath)
		return nil
	}
}

// childStartOutcome is awaitChildStartup's verdict.
type childStartOutcome int

const (
	childUp      childStartOutcome = iota // the child signalled readiness
	childExited                           // the child exited (ready or not: it is gone)
	childUnknown                          // neither within the bound
)

// awaitReadyLine returns a channel closed when at least one byte arrives on
// the child's readiness pipe. EOF with NOTHING read — the kernel closing the
// child's descriptors at exit — is not readiness (review round 3: a mutant
// that closed the channel on EOF reported "Started" over a refusal whenever
// the EOF beat proc.Wait), so the channel then never closes and the exit
// arm decides.
func awaitReadyLine(r io.Reader) <-chan struct{} {
	ready := make(chan struct{})
	go func() {
		buf := make([]byte, 1)
		if n, _ := r.Read(buf); n > 0 {
			close(ready)
		}
	}()
	return ready
}

// awaitChildStartup waits for the child's readiness signal, its exit, or
// the bound. An exit wins over a readiness signal that arrived with it
// (review round 2 removed the "ready then exited = up" arm: the process
// is gone, and the only way its pidfile could look alive is PID reuse):
// the ready arm re-checks the exit without blocking before reporting up
// (PR #218 review D11 — a check only BEFORE the select missed an exit that
// landed with the signal while the select waited, whenever Go's select
// woke on the ready arm). An exit after that re-check is after "Started"
// was decided; no check can close that window.
// Split out so the decision is testable without spawning a process.
func awaitChildStartup(exited <-chan struct{}, ready <-chan struct{}, bound time.Duration) childStartOutcome {
	select {
	case <-exited:
		return childExited
	case <-ready:
		select {
		case <-exited:
			return childExited
		default:
			return childUp
		}
	case <-time.After(bound):
		return childUnknown
	}
}

// backendVerifier owns the ONE database connection `aveloxis stop` uses
// for its post-SIGTERM checks. Round-11 finding 10: the per-component
// shape opened a fresh pool (MinConns=2, MaxConns=20, plus a Ping) for
// each of serve/web/api, three times over, precisely on the path an
// operator runs when the database is already at max_connections.
//
// Opened LAZILY on the first component actually stopped, so a `stop`
// that finds nothing running never touches the database, and closed
// once. A config that will not load or a dial that fails is reported
// ONCE and then remembered (round-2 finding 9 kept: the skip is said
// out loud, it is just no longer said three times).
type backendVerifier struct {
	out     io.Writer
	cfgPath string
	cfg     *config.Config
	store   *db.PostgresStore
	opened  bool
	broken  bool
}

func (v *backendVerifier) verify(appName string) {
	if v.broken {
		return
	}
	if !v.opened {
		v.opened = true
		bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
		cfg, err := config.Load(v.cfgPath)
		if err != nil {
			// No config means we can't check the DB. Operator gets the
			// SIGTERM result but no verification — said out loud
			// (round-2 finding 9: a `stop` run without -c on a
			// dedicated host used to skip the check in silence).
			fmt.Fprintf(v.out, "(config %s not loaded — backend verification skipped: %v)\n", v.cfgPath, err)
			v.broken = true
			return
		}
		// The dial gets its own bound so a slow connect can never eat
		// into the poll window (pass 41 — the pass-40 shared ctx let a
		// >5s dial reintroduce the mid-poll expiry it was fixing).
		dialCtx, dialCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dialCancel()
		store, err := db.NewPostgresStore(dialCtx, cfg.Database.ConnectionString(), bootLog)
		if err != nil {
			// Generic on purpose: the verifier is opened lazily on the
			// FIRST component stopped and the failure is reported once,
			// so naming that component would let an operator running
			// `stop all` read the other two as verified.
			fmt.Fprintf(v.out, "(database connection failed — backend verification skipped for every component of this stop: %v)\n", err)
			v.broken = true
			return
		}
		// Kept in the verifier, so told the GitLab instance here (review
		// round 2 of 0.29.296, R2A-2). Its logger is WARN, so the store's
		// INFO line about the instance is not printed by `aveloxis stop`.
		store.SetGitLabBaseURL(cfg.GitLab.BaseURL)
		v.cfg, v.store = cfg, store
	}
	verifyBackendsDisconnected(v.out, v.store, v.cfg, appName)
}

// Close releases the shared pool. Safe on a verifier that never opened.
func (v *backendVerifier) Close() {
	if v.store != nil {
		v.store.Close()
		v.store = nil
	}
}

// verifyBackendsDisconnected polls pg_stat_activity for THIS host's
// backends with the given application_name (e.g., "aveloxis-serve")
// and waits up to the serve shutdown budget + margin for them to
// disappear. If any persist, prints the persistent PIDs paired with a
// pg_terminate_backend recipe so the operator can act in seconds
// rather than wait the full TCP keepalive timeout (tens of minutes).
// Backends carrying the same tag from OTHER hosts are reported as such
// and never offered for termination (v0.29.4 — the 2026-09-09
// incident printed 64 recipes for the primary's pool from a dedicated
// scancode host).
//
// v0.20.0 introduced this to close the gap that produced the
// 2026-05-08 26-minute orphan: SIGTERM was sent successfully, but the
// orphaned backend kept grinding a 26-minute UPDATE because the
// operator had no signal it was happening.
//
// The store is supplied by the caller (round-11 finding 10): `stop all`
// verifies three components and used to open a pool per component —
// MinConns=2, MaxConns=20 and a Ping each — on the path most often run
// when the database is at max_connections. backendVerifier opens one.
func verifyBackendsDisconnected(out io.Writer, store *db.PostgresStore, cfg *config.Config, appName string) {
	// Poll once a second for the serve's full shutdown budget plus a
	// margin (pass 39: a serve legitimately inside its bookkeeping wait
	// used to be reported as orphaned backends at 30s). The poll ctx is
	// sized FROM the budget — pass 40: a fixed 35s ctx expired mid-poll,
	// the query error's silent return skipped the WARNING below, and a
	// genuine orphan was never reported.
	budget := shutdownBudget(cfg) + 30*time.Second
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), budget+5*time.Second)
	defer cancel()
	// v0.29.4: the poll is scoped to THIS host's backends and lives in
	// pollBackends (its exit rule is pinned behaviorally). The
	// 2026-09-09 incident: a stop on a second host matched the tag
	// alone, waited the whole budget on the primary's 64 pool
	// backends, and printed a terminate recipe for each of them.
	last, render := pollBackends(
		func() (db.AppNameBackends, error) { return store.BackendsByAppName(ctx, appName) },
		budget,
		func() time.Duration { return time.Since(start) },
		func() { time.Sleep(1 * time.Second) },
		out, appName)
	if !render {
		return
	}
	// Persistent local backends past the FULL budget get the PIDs and
	// the actionable fix; other addresses' backends are only reported.
	printBackendVerdict(out, appName, budget, last)
}

func stopCmd(cfgPath *string) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "stop [serve|web|api|scancode-worker|all]",
		Short: "Stop running aveloxis background processes",
		Long: `Sends SIGTERM to the specified component(s), triggering graceful shutdown.

  aveloxis stop serve            — stop the scheduler
  aveloxis stop web              — stop the web GUI
  aveloxis stop api              — stop the REST API
  aveloxis stop scancode-worker  — stop the dedicated scancode worker
  aveloxis stop all              — stop serve + web + api (never the scancode worker)
  aveloxis stop                  — (no args) same as 'all'

For serve: in-flight API calls and statements are cancelled at once;
workers get up to collection.shutdown_grace_seconds (default 10) to unwind
(a completion reached at the cancel is stamped on a retry bounded by half
the grace, at most 5 s), then queue locks are released and any unprocessed
staging data is preserved for the next startup. For web and api: the listener closes,
in-flight requests get 10 s to finish, then the pool closes. The scancode
worker has its own bounds (collection.scancode_shutdown_grace_minutes; see
docs/architecture/scancode.md §6).
PID files are removed after a successful stop or when they are stale; a
file the command could not read, or whose process it could not signal,
is left in place for you to inspect. After SIGTERM, the command
watches pg_stat_activity for THIS host's backends of the component;
backends of the same component from other hosts (the primary, seen from
a dedicated scancode host) are reported and left alone.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			target := "all"
			if len(args) > 0 {
				target = args[0]
			}
			components, err := resolveComponents(target)
			if err != nil {
				return err
			}

			verifier := &backendVerifier{out: os.Stdout, cfgPath: *cfgPath}
			defer verifier.Close()

			stopped, stopErr := stopComponents(components, stopComponent, func(comp string) {
				// v0.20.0: poll pg_stat_activity for the matching
				// application_name and warn if backends linger past
				// the shutdown budget + margin (pass 39). Surfaces
				// orphans-after-stop without requiring the operator
				// to know about pg_locks. v0.29.4: this host's only.
				//
				// The PREFIX, not the tag: since round 12 the tag
				// carries this host's marker after '@' and every
				// host's differs, so matching on the full tag would
				// find only our own and silently drop the
				// other-hosts count this command exists to report.
				// The prefix is also what the operator-facing
				// strings should name — it is the component.
				verifier.verify(componentAppNamePrefix(comp))
			})
			if nothingRunning(stopped, stopErr) {
				fmt.Println("No running aveloxis processes found.")
			}
			if isAllTarget(target) {
				stopAllHint(os.Stdout, func(component string) bool {
					// The hint is informational; an unknown liveness
					// state (round-11 finding 2) claims nothing.
					_, running, err := componentAlreadyRunning(component)
					return err == nil && running
				})
			}
			return stopErr
		},
	}
	return cmd
}

// stopComponents stops every component in order, runs onStopped for
// each one that actually went down, and returns the count beside the
// failures JOINED. The L11 class sweep of round 16 finding 1: a
// SIGTERM that failed (EPERM on a process owned by another user is the
// ordinary shape) printed "Failed to stop" and the command still exited
// 0 — and, with nothing else stopped, printed "No running aveloxis
// processes found." over a process it had just failed to signal. A
// clean "nothing to stop" is still exit 0 (stop is idempotent); a
// signal failure is not. Every component is still attempted.
func stopComponents(components []string, stop func(component string) (bool, error), onStopped func(component string)) (int, error) {
	stopped := 0
	var errs []error
	for _, comp := range components {
		ok, err := stop(comp)
		switch {
		case err != nil && ok:
			// Stopped (via the pgrep fallback, or one of several pids)
			// but with something the operator must hear about — a
			// corrupt pidfile left in place, a second pid refused. The
			// exit is nonzero; the words must not contradict the
			// "Stopped …" line printed a moment earlier (round 17 L10).
			errs = append(errs, fmt.Errorf("%s stopped, but: %w", comp, err))
		case err != nil:
			// Nothing went down. The inner error already says what
			// happened (a refused signal, an unreadable pidfile, a
			// pgrep failure) — "failed to stop" would be the wrong verb
			// for a corrupt pidfile with nothing else found, so the
			// component name is the only prefix (round 17 L10 pass 2).
			errs = append(errs, fmt.Errorf("%s: %w", comp, err))
		}
		if ok {
			stopped++
			onStopped(comp)
		}
	}
	return stopped, errors.Join(errs...)
}

// nothingRunning is the ONE verdict behind "No running aveloxis
// processes found.": nothing went down AND nothing went wrong. A
// refused signal, an unreadable pidfile or a failed pgrep is not
// "nothing running" — printing that line over a process the command
// just failed to signal is the round-16 incident shape, and this
// predicate is the pin the round-16 fix lacked (round 17 L10 pass 3).
func nothingRunning(stopped int, err error) bool {
	return stopped == 0 && err == nil
}

// stopComponent signals the component's process(es) and reports
// (stopped, err). "Nothing running" is (false, nil) — stop is
// idempotent; a process that was FOUND but could not be signaled is an
// error (round 16, the L11 sweep of finding 1), and its pidfile is left
// in place because the process is still there.
func stopComponent(component string) (bool, error) {
	var errs []error
	// Strategy 1: PID file (preferred — reliable, written by start/serve/web/api).
	// The read is three-valued (readComponentPID): an unreadable or
	// corrupt pidfile is an ERROR that rides the return value — the
	// pgrep fallback still runs (and usually finds the process, since
	// startComponent execs `<binary> <component> --config …`), but the
	// file is reported and left in place (it is neither stale nor live)
	// so the operator knows why the next start will refuse on it.
	pidPath, pid, found, err := readComponentPID(component)
	attempted := 0 // the pidfile's pid, so the pgrep arm never signals it twice
	switch {
	case err != nil:
		errs = append(errs, fmt.Errorf("pidfile left in place — inspect and delete it by hand before the next start: %w", err))
	case !found:
		// no pidfile — fall through to pgrep
	case !stopIsRunning(pid):
		// Only the file read as pid is removed: between the read above and
		// this call a concurrent `start` may have written its own child's
		// pid (or a second `stop` removed the file), and the message
		// follows the report (rounds 7–8) — "cleaned up" was printed before
		// an unconditional Remove once, and stayed after the removal became
		// conditional; then a refused unlink (a ~/.aveloxis another uid
		// created) read as "replaced or removed concurrently".
		switch r := pidfile.RemoveIfOwn(pidPath, pid); {
		case r.Removed:
			fmt.Printf("%s: stale PID file (PID %d not running), cleaned up\n", component, pid)
		case r.Err != nil:
			fmt.Printf("%s: stale PID file (PID %d not running) could not be removed: %v — left in place; delete it by hand\n", component, pid, r.Err)
		default:
			fmt.Printf("%s: stale PID file (PID %d not running) was replaced or removed concurrently — left in place\n", component, pid)
		}
	default:
		attempted = pid
		if serr := signalProcess(component, pid); serr != nil {
			errs = append(errs, serr)
		} else {
			// The process is stopping; a refused unlink leaves its file
			// behind, and the operator hears why (round 9 — the docs say
			// a file stop could not remove carries the error).
			if r := pidfile.RemoveIfOwn(pidPath, pid); r.Err != nil {
				fmt.Printf("%s: stopped (PID %d); its PID file could not be removed: %v — left in place; delete it by hand\n", component, pid, r.Err)
			}
			return true, nil
		}
	}

	// Strategy 2: pgrep fallback — finds processes started before PID file support
	// was added, or started manually without 'aveloxis start'. pgrep's
	// exit status 1 is its documented "no processes matched" — a
	// definitive no; any other failure (2 = usage, 3 = fatal, or a
	// missing binary) is not evidence of absence (SR-5).
	out, err := exec.Command("pgrep", "-f", "aveloxis "+component).Output()
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 {
			errs = append(errs, fmt.Errorf("pgrep for %s: %w", component, err))
		}
		return false, errors.Join(errs...)
	}

	myPID := os.Getpid()
	stopped := false
	for field := range strings.FieldsSeq(strings.TrimSpace(string(out))) {
		pid, err := strconv.Atoi(field)
		if err != nil || pid == myPID || pid == attempted {
			continue
		}
		if serr := signalProcess(component, pid); serr != nil {
			errs = append(errs, serr)
		} else {
			stopped = true
		}
	}
	return stopped, errors.Join(errs...)
}

// stopIsRunning is stop's liveness check on the pidfile's PID — a seam so
// a test can drive the race between stop's read and its removal (a
// concurrent start rewriting the file) that reaches the stale arm's
// default case (deploy-path review round 13). Production default
// pidfile.IsRunning, pinned by TestStopLeavesAConcurrentlyReplacedPidfile.
var stopIsRunning = pidfile.IsRunning

// sendSignal delivers one signal to one PID. It is a seam so the
// kernel's refusal (EPERM on another user's process) can be driven in
// a test without signaling a real process — the round-16 test wrote a
// pidfile naming PID 1, which in a rootless container is the
// container's own init under the same uid (round 17, Copilot round 7,
// finding 1). The production default is the real os.Process path and
// is pinned by TestSendSignalProductionDefaultDeliversRealSignals;
// nothing outside a test may reassign it.
var sendSignal = func(pid int, sig syscall.Signal) error {
	proc, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	return proc.Signal(sig)
}

// signalProcess sends SIGTERM to one process. A failed signal is
// returned, never swallowed: the process is still running and the
// caller's exit status has to say so.
func signalProcess(component string, pid int) error {
	if err := sendSignal(pid, syscall.SIGTERM); err != nil {
		return fmt.Errorf("signaling %s (PID %d): %w", component, pid, err)
	}
	fmt.Printf("Stopped %s (PID %d)\n", component, pid)
	return nil
}

// testMailCmd lets operators verify Gmail SMTP credentials
// without waiting for a new user to sign up. v0.20.14 — added
// after a production diagnostic where the first user signup hit
// `535 5.7.8 Username and Password not accepted` because the
// configured gmail_user wasn't an email address and the password
// wasn't an App Password. Running this once at deploy time
// surfaces both kinds of mistakes immediately.
func testMailCmd(cfgPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "test-mail <recipient>",
		Short: "Send a test email to verify Gmail SMTP credentials",
		Long: `Reads the mail block from aveloxis.json and attempts a single
test send to the supplied recipient. Useful immediately after
configuring Gmail to confirm credentials work before the first user
signs up. The block's shape was already checked when aveloxis.json
loaded: a half-filled block, a gmail_user that is not an address, a
password that is not a 16-letter App Password or a site_url that is
not a URL stops every command with "invalid config: mail: …" naming
the field (0.29.100).

Common failures and what they mean:
  - "invalid config: mail: mail.gmail_user ... is not an email address"
    — gmail_user must be a full address (you@gmail.com or
    you@yourdomain.com), not a bare domain.
  - "invalid config: mail: ... Google App Passwords are exactly 16
    lowercase letters" — you pasted a regular password. Generate an App Password
    at https://myaccount.google.com/apppasswords (2-Step Verification
    must be on first).
  - "535 5.7.8 Username and Password not accepted" from Gmail
    itself — credentials are syntactically valid but Gmail
    rejected them. Most likely an App Password from the wrong
    account, or 2-Step Verification was just disabled.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			recipient := args[0]
			bootLog := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
			cfg := loadConfig(*cfgPath, bootLog)
			logger := newLogger(cfg)

			// No second validation: loadConfig refused an invalid mail block
			// already (config.Load runs mailer.ValidateConfig, 0.29.100).
			mc := mailerConfigFrom(cfg)
			m := mailer.New(mc, logger)
			logger.Info("sending test email", "to", platform.RedactEmail(recipient), "from", platform.RedactEmail(mc.GmailUser))
			if err := m.Send(recipient, "Aveloxis SMTP test",
				"This is a test email from `aveloxis test-mail`.\n\n"+
					"If you received this, your Gmail SMTP credentials are working.\n"+
					"— Aveloxis"); err != nil {
				return fmt.Errorf("send failed: %w", err)
			}
			logger.Info("test email sent successfully", "to", platform.RedactEmail(recipient))
			return nil
		},
	}
}

func versionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print version information",
		Run:   func(cmd *cobra.Command, args []string) { fmt.Println("aveloxis v" + Version) },
	}
}

// --- helpers ---

// outboundPolicyFor is the process's outbound-address rule (0.29.132) from
// the configuration, logged as the EFFECTIVE trust the collector uses. A
// bad entry is refused by config.Load, so a failure here is a defect.
func outboundPolicyFor(cfg *config.Config, logger *slog.Logger) *platform.OutboundPolicy {
	p, err := cfg.OutboundPolicy()
	if err != nil {
		logger.Error("collection.private_network_hosts is invalid — refusing to run", "error", err)
		exitProcess(1)
		return nil
	}
	outboundPolicyLogged.Do(func() { // once per process: serve loads the configuration twice
		logger.Info("outbound-address rule: private repository hosts trusted (collection.private_network_hosts plus the configured forge instances); a configured proxy resolves the probe's targets itself", "trusted", p.Allow(), "proxies", collector.ProxyHosts())
	})
	return p
}

var outboundPolicyLogged sync.Once

func loadConfig(cfgPath string, logger *slog.Logger) *config.Config {
	cfg, err := config.Load(cfgPath)
	if err == nil {
		for _, w := range cfg.LoadWarnings() { // a removed key the file still carries (N15); a remote database without TLS
			logger.Warn(w, "path", cfgPath)
		}
		// The file holds the database password, the OAuth client secrets
		// and the forge keys (ASVS V13.3.2, the 0.29.125 review).
		if st, serr := os.Stat(cfgPath); serr == nil && st.Mode().Perm()&0o077 != 0 {
			logger.Warn("config file is readable by other users — it holds the database password, OAuth secrets and forge keys; chmod 600 it", "path", cfgPath, "mode", fmt.Sprintf("%04o", st.Mode().Perm()))
		}
		db.SetProcessCapacitySources(cfg.CapacitySources()) // v0.29.89: every store this process opens
		collector.SetOutboundPolicy(outboundPolicyFor(cfg, logger))
		collector.SetOSVRejectedQueryCap(cfg.Collection.OSVRejectedQueryCap())    // v0.29.168
		collector.SetOSVPagesPerQuery(cfg.Collection.OSVPagesPerQueryOrDefault()) // v0.29.169
		collector.SetMavenRepositories(cfg.Collection.MavenRepositoryList())      // v0.29.180
		logger.Info("maven repositories", "hosts", cfg.Collection.MavenRepositoryHosts())
		collector.SetDeclaredRepositoryFetch(cfg.Collection.DeclaredRepositoryFetchValue()) // v0.29.184
		logger.Info("declared repositories", "fetched", cfg.Collection.DeclaredRepositoryFetchValue())
		installManifestLimits(cfg, logger) // 0.29.213
		return cfg
	}
	if errors.Is(err, config.ErrNotFound) {
		logger.Warn("config file not found, using defaults", "path", cfgPath, "error", err)
		cfg = config.DefaultConfig()
		db.SetProcessCapacitySources(cfg.CapacitySources())
		collector.SetOutboundPolicy(outboundPolicyFor(cfg, logger))
		collector.SetOSVRejectedQueryCap(cfg.Collection.OSVRejectedQueryCap())    // v0.29.168
		collector.SetOSVPagesPerQuery(cfg.Collection.OSVPagesPerQueryOrDefault()) // v0.29.169
		collector.SetMavenRepositories(cfg.Collection.MavenRepositoryList())      // v0.29.180
		logger.Info("maven repositories", "hosts", cfg.Collection.MavenRepositoryHosts())
		collector.SetDeclaredRepositoryFetch(cfg.Collection.DeclaredRepositoryFetchValue()) // v0.29.184
		logger.Info("declared repositories", "fetched", cfg.Collection.DeclaredRepositoryFetchValue())
		installManifestLimits(cfg, logger) // 0.29.213
		return cfg
	}
	// v0.29.61: a file that EXISTS but does not parse or validate used to
	// fall into the same arm and run every command on the compiled
	// defaults — a wrong database, no keys, every knob silently reset —
	// under a log line that said the file was not found. Refuse instead.
	logger.Error("config file is invalid — refusing to run on defaults", "path", cfgPath, "error", err)
	exitProcess(1)
	return nil
}

// exitProcess is loadConfig's exit; a test replaces it to prove the
// invalid-file path is reached (never the missing-file path).
var exitProcess = os.Exit

// newLogger creates a logger from the config's log_level setting.
func newLogger(cfg *config.Config) *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: cfg.SlogLevel()}))
}

// keyTokens returns the tokens of rows, in order.
func keyTokens(rows []db.APIKeyRow) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.Token)
	}
	return out
}

// keyRefs says, per token, where an operator finds the key: its entry in
// the config file (the section's api_keys list, by position from 0) and its
// database row. A token configured in both places names both, since both
// must go for the key to be gone.
func keyRefs(section string, configTokens []string, rows []db.APIKeyRow) map[string]string {
	refs := make(map[string]string, len(configTokens)+len(rows))
	add := func(token, ref string) {
		if prev, ok := refs[token]; ok {
			ref = prev + "; " + ref
		}
		refs[token] = ref
	}
	for i, t := range configTokens {
		add(t, fmt.Sprintf("config file %s.api_keys[%d]", section, i))
	}
	for _, r := range rows {
		add(r.Token, r.Ref())
	}
	return refs
}

// loadKeys builds key pools. Priority order:
//  1. aveloxis_ops.worker_oauth (always checked)
//  2. augur_operations.worker_oauth (if --augur-keys is set)
//  3. JSON config file (lowest priority, for standalone deployments)
func loadKeys(ctx context.Context, cfg *config.Config, store *db.PostgresStore, useAugurKeys bool, logger *slog.Logger) (*platform.KeyPool, *platform.KeyPool, error) {
	ghTokens := cfg.GitHub.APIKeys
	glTokens := cfg.GitLab.APIKeys

	// Load from database (aveloxis_ops first, augur_operations as fallback).
	// A failed read is fatal for every caller (worklist item 55): each of
	// them is a collection or a one-shot that cannot run without keys, and
	// "no keys configured" would send the operator to add-key instead of to
	// the database. LoadAPIKeys already answers "none" for a missing table.
	dbGH, err := db.LoadAPIKeys(ctx, store.Pool(), "github", useAugurKeys)
	if err != nil {
		return nil, nil, fmt.Errorf("load GitHub API keys from the database: %w", err)
	}
	ghRefs := keyRefs("github", ghTokens, dbGH)
	if len(dbGH) > 0 {
		logger.Info("loaded GitHub keys from database", "count", len(dbGH))
		ghTokens = append(ghTokens, keyTokens(dbGH)...)
	}
	dbGL, err := db.LoadAPIKeys(ctx, store.Pool(), "gitlab", useAugurKeys)
	if err != nil {
		return nil, nil, fmt.Errorf("load GitLab API keys from the database: %w", err)
	}
	glRefs := keyRefs("gitlab", glTokens, dbGL)
	if len(dbGL) > 0 {
		logger.Info("loaded GitLab keys from database", "count", len(dbGL))
		glTokens = append(glTokens, keyTokens(dbGL)...)
	}

	if len(ghTokens) == 0 && len(glTokens) == 0 {
		return nil, nil, fmt.Errorf("no API keys configured for any platform — add keys via 'aveloxis add-key <token> --platform github' or store them in the database. Collection is impossible without API keys")
	}
	if len(ghTokens) == 0 {
		logger.Warn("no GitHub API keys configured — GitHub repos will not be collected")
	}
	if len(glTokens) == 0 {
		logger.Warn("no GitLab API keys configured — GitLab repos will not be collected")
	}

	gh := platform.NewKeyPool(ghTokens, logger)
	gl := platform.NewKeyPool(glTokens, logger)
	// Every log line about a key says where the operator finds it
	// (0.29.146): the pool knows tokens, and a token hash does not name the
	// worker_oauth row to delete.
	gh.SetKeyRefs(ghRefs)
	gl.SetKeyRefs(glRefs)
	// 2026-09-12 admission control: the pool is the single authority for
	// every forge constraint (per-key and pool-wide in-flight ceilings,
	// the foreground budget reservation). The accessors are the one
	// default layer (SR-10); log the EFFECTIVE values at the point of use.
	// GitLab's per-key ceiling is its own (0.29.338), not GitHub's: the
	// GitHub one is derived from GitHub's per-key secondary limits, which
	// GitLab does not have in that shape. gitlab.com allows each user 100
	// requests a minute, and the pool paces a key under such a window with
	// a ceiling equal to its buffer, whatever the number of collectors
	// (UnifiedBudgetInflightPerKey: pacing, not a guarantee). Before, GitLab had no per-key ceiling,
	// and every collector could lease the one key at the same tracked
	// balance. The reserve only ever applies to GraphQL background
	// callers, which the GitLab path never is.
	maxInflight := cfg.Collection.GitHubMaxInflightValue()
	maxPerKey := cfg.Collection.GitHubMaxInflightPerKeyValue()
	reservePct := cfg.Collection.GitHubBudgetForegroundReservePctValue()
	gh.SetAdmission(maxInflight, maxPerKey, reservePct)
	glPerKey, glPerHour := applyGitLabAdmission(gl, cfg) // the values the pool was given, for the log
	logger.Info("API key pool admission",
		"github_keys", gh.Len(), "gitlab_keys", gl.Len(), // the pools' counts: a token listed twice is one key

		"max_inflight", maxInflight, "max_inflight_per_key", maxPerKey,
		"gitlab_max_inflight_per_key", glPerKey,
		"gitlab_max_requests_per_hour", glPerHour, // 0 = no hourly cap
		"foreground_reserve_pct", reservePct)
	return gh, gl, nil
}

// applyGitLabAdmission gives the GitLab key pool its admission settings
// from the configuration and returns the two that are GitLab's own, as
// applied: the per-key in-flight ceiling, which the pool derives for a
// per-minute window, and the hourly request cap (0 = none), which is in no
// response header, so the pool counts its own leases against the
// configured one (0.29.338). One function, so the test that drives a JSON
// value to the pool's behaviour runs what loadKeys runs
// (TestGitLabHourlyCapFromJSONToThePool).
//
// The hourly default depends on the server (0.30.0): 5,000 an hour is
// gitlab.com's limit, so it is the default only when gitlab.base_url is
// gitlab.com. Another server's limit is not known, and before 0.29.338 it
// had no hourly count at all, so it gets none unless the operator sets one.
func applyGitLabAdmission(gl *platform.KeyPool, cfg *config.Config) (perKey, perHour int) {
	c := &cfg.Collection
	perKey = gl.UnifiedBudgetInflightPerKey()
	gl.SetAdmission(c.GitHubMaxInflightValue(), perKey, c.GitHubBudgetForegroundReservePctValue())
	perHour = c.GitLabMaxRequestsPerHourValue(gitLabBaseIsGitLabCom(cfg.GitLab.BaseURL))
	gl.SetHourlyRequestCap(perHour)
	return perKey, perHour
}

// gitLabBaseIsGitLabCom reports whether gitlab.base_url names gitlab.com.
// The scheme is not part of which server it is: the comparison is the one
// the host rules use (model.SchemelessWebBase), so "http://gitlab.com/api/v4"
// is gitlab.com here as it is for them. An empty base is "no GitLab
// instance" (the default is gitlab.com's full URL), and is not gitlab.com.
func gitLabBaseIsGitLabCom(apiBase string) bool {
	web, ok := platform.GitLabWebBaseForAPI(apiBase)
	return ok && model.SchemelessWebBase(web) == model.SchemelessWebBase(platform.PublicGitLabWebBase)
}

// mailerConfigFrom maps the aveloxis.json mail block onto the mailer
// package's dependency-free Config (v0.27.20: single builder so every
// process — serve digest, web, api, test-mail — carries the same fields,
// including OperatorEmail for add-request notifications).
// TestMailerConfigFromCarriesEveryField checks every field.
func mailerConfigFrom(cfg *config.Config) mailer.Config { return cfg.MailerConfig() }

// newWebServer builds `aveloxis web`'s server with its mailer attached.
// TestProcessMailWiring checks the mailer it carries.
func newWebServer(store *db.PostgresStore, cfg *config.Config, logger *slog.Logger) *web.Server {
	return web.New(store, cfg.Web, cfg.GitHub.GitHubAPIBase(), logger).WithMailer(mailer.New(mailerConfigFrom(cfg), logger)).WithGitLabAPIBase(cfg.GitLab.BaseURL).
		WithRepositoryHosts(cfg.Collection.MavenRepositoryHosts())
}

// newMonitorServer, newAPIServer and newWebHTTPServer build the three
// listeners bounded by aveloxis.json's http_timeout_seconds (NET-6,
// 2026-09-29); a request past it is cancelled, answered 503 and logged.
func newMonitorServer(cfg *config.Config, addr string, h http.Handler, logger *slog.Logger) *http.Server {
	return httpserver.New(addr, h, cfg.HTTPTimeout(), logger, "monitor")
}

func newAPIServer(cfg *config.Config, addr string, h http.Handler, logger *slog.Logger) *http.Server {
	return httpserver.New(addr, h, cfg.HTTPTimeout(), logger, "api")
}

func newWebHTTPServer(cfg *config.Config, addr string, h http.Handler, logger *slog.Logger) *http.Server {
	return httpserver.New(addr, h, cfg.HTTPTimeout(), logger, "web")
}

// apiOptions maps aveloxis.json onto `aveloxis api`'s server options.
// TestProcessMailWiring checks the mailer it carries.
func apiOptions(cfg *config.Config, logger *slog.Logger) api.Options {
	return api.Options{
		RateLimitRPS:   cfg.API.RateLimitRPSOrDefault(),
		RateLimitBurst: cfg.API.RateLimitBurstOrDefault(),
		RateLimitDaily: cfg.API.RateLimitDailyOrDefault(),
		ExemptCIDRs:    cfg.API.ExemptCIDRsOrDefault(),
		CORSOrigins:    cfg.API.CORSOrigins,
		TrustedProxy:   cfg.API.TrustedProxy,
		RequireAuth:    cfg.API.RequireAuth,
		SessionIdle:    cfg.Web.SessionIdle(), // the recent-sign-in bound (0.29.113)
		// v0.27.20 per-add approval: add-request notifications +
		// the auto-approve limit for the portal repo-add endpoint.
		Mailer:              mailer.New(mailerConfigFrom(cfg), logger),
		AutoApproveAddLimit: cfg.Web.AutoApproveAddLimitValue(),
		GitHubAPIBase:       cfg.GitHub.GitHubAPIBase(),
		GitLabAPIBase:       cfg.GitLab.BaseURL,
		// v0.29.73: the repository-page cache's budget, its re-warm
		// cadence, and the request bound each re-warm request runs under.
		ResponseCacheBytes: cfg.API.ResponseCacheBytes(),
		RewarmInterval:     cfg.API.CacheRewarmInterval(),
		RequestTimeout:     cfg.HTTPTimeout(),
		StopTimeout:        serverShutdownTimeout, // the re-warm's last save at a stop (pgx's pool Close waits for it)
		FrontEndSecret:     cfg.API.FrontEndSecret,
		SPAURL:             cfg.Web.SPAURL,
	}
}

// digestMailerSetter is the scheduler method wireDigestMailer calls, as an
// interface so TestProcessMailWiring can record the call without a database.
type digestMailerSetter interface {
	SetDigestMailer(scheduler.DigestMailer)
}

// wireDigestMailer gives serve's scheduler its operator-digest mailer. It is
// attached whether or not mail.operator_email is set: the scheduler decides
// at Run whether the digest runs, in one place (vulnDigestReady; without an
// operator_email it silently doesn't, and startVulnDigest logs an ERROR when
// one is set but could never be delivered). Before v0.29.35 serve also
// checked operator_email here.
func wireDigestMailer(sched digestMailerSetter, cfg *config.Config, logger *slog.Logger) {
	sched.SetDigestMailer(digestMailerAdapter{mailer.New(mailerConfigFrom(cfg), logger)})
}

// digestMailerAdapter bridges *mailer.Mailer to the scheduler's
// DigestMailer role interface (v0.27.12). The mailer package stays
// free of aveloxis imports, so the db→mailer item copy happens here.
type digestMailerAdapter struct{ m *mailer.Mailer }

func (a digestMailerAdapter) ItemLimit() int { return mailer.DigestBodyMaxItems }

func (a digestMailerAdapter) SendVulnerabilityDigest(to string, since time.Time, top, items []db.VulnDigestItem, topWaiting int) error {
	return a.m.SendVulnerabilityDigest(to, since, digestMailItems(top), digestMailItems(items), topWaiting)
}

// digestMailItems copies the store's digest items into the mailer's: the
// one place the two item types meet. A field left out here compiles and
// passes both sides' own tests, so TestDigestAdapterCarriesEveryField
// drives a digest through it.
func digestMailItems(items []db.VulnDigestItem) []mailer.VulnDigestItem {
	conv := make([]mailer.VulnDigestItem, len(items))
	for i, it := range items {
		conv[i] = mailer.VulnDigestItem{
			RepoOwner:        it.RepoOwner,
			RepoName:         it.RepoName,
			VulnID:           it.VulnID,
			Severity:         it.Severity,
			PackagePurl:      it.PackagePurl,
			Summary:          it.Summary,
			Class:            it.Class,
			Tier:             it.Tier,
			Malicious:        it.Malicious,
			Exploited:        it.Exploited,
			ExploitedSources: it.ExploitedSources,
		}
	}
	return conv
}

// Deliverable forwards the mailer's up-front check so the scheduler can
// refuse to start a digest that could never be delivered (v0.29.29).
func (a digestMailerAdapter) Deliverable(to string) error { return a.m.Deliverable(to) }

// seedCapacityContact fills the capacity refusal contact from
// mail.operator_email on a deployment whose contact was never set (C6,
// stage 1f of summary/59: new installs take the operator's address or stay
// empty; the migrate no longer seeds the Aveloxis project's). Runs after
// every migrate, in serve and `aveloxis migrate`; a failure is logged, the
// start goes on (the contact is a message's courtesy, not a gate).
func seedCapacityContact(ctx context.Context, store *db.PostgresStore, cfg *config.Config, logger *slog.Logger) {
	seeded, err := store.SeedCapacityContact(ctx, cfg.Mail.OperatorEmail)
	if err != nil {
		if ctx.Err() != nil {
			return // a stop during the start, not a failed seed: the next start seeds
		}
		logger.Warn("capacity contact not seeded from mail.operator_email", "error", err)
		return
	}
	if seeded {
		logger.Info("capacity contact seeded from mail.operator_email — change it on the Capacity page (or POST /api/v1/admin/capacity/contact) if refusals should name another address")
	}
}
