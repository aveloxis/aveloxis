// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/capacity"
	"github.com/aveloxis/aveloxis/internal/safego"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

//go:embed schema.sql
var schemaSQL string

// RunMigrations executes the embedded schema DDL and data cleanup fixes.
// All statements use IF NOT EXISTS / ON CONFLICT DO NOTHING, so it is safe
// to run repeatedly.
//
// Error semantics (v0.19.4): every schema-changing step routes through
// execMigrationStep or addColumnIfMissing, both of which log at ERROR
// and append the error to a collector. The function returns
// errors.Join of every collected error so `aveloxis serve` and
// `aveloxis migrate` print the FULL list of failures and exit
// non-zero — operators can fix everything in one pass instead of
// chasing failures one at a time. Materialized view rebuild and
// pg_trgm extension creation remain warn-only (they're derived
// data / performance optimizations, not schema integrity).
//
// A stop is not a failure. When ctx is cancelled part-way, every step that
// had not run yet fails on the cancelled context. Those failures are still
// collected, so the run never reaches the schema stamp, but they are not
// logged: the steps' logger goes quiet once ctx is cancelled
// (quietOnceStopped), and the run ends with one WARN that says it was
// stopped, and the cancellation as its error (stoppedMigration). A deadline
// is not a stop: its failures are logged and returned like any other.
//
// The caller whose context a signal cancels is `aveloxis serve`, which
// migrates at its start when the database is not at its version: a stop of
// that serve (`aveloxis stop serve`, SIGTERM, Ctrl-C in its terminal) lands
// here. `aveloxis migrate` passes one too (0.30.4): its first Ctrl-C or
// SIGTERM cancels it, and a second ends the process where it stands.
func RunMigrations(ctx context.Context, pg *PostgresStore, logger *slog.Logger) error {
	// F13 fast path (v0.27.131): with the stamp current, skip everything —
	// BEFORE the advisory lock, deliberately: the stamp lands only after
	// a COMPLETE successful run and every step is idempotent, so racing a
	// concurrent full migration is safe, and a matching stamp needs no
	// serialization at all. See SetMigrateFastPath for the contract
	// (serve-only; `aveloxis migrate` always runs fully).
	if pg.migrateFastPath {
		v, verr := pg.schemaVersionProbe(ctx)
		// v0.29.4 (the 2026-09-09 scancode-runner incident): a serve is
		// starting; is another aveloxis-serve already on this database,
		// and from where? Sighted BEFORE the stamp decision so both arms
		// can use it (the ONE confirm-then-list composition, round 6).
		//
		// DECLINED, round-11 finding 13 ("`start serve` probes twice —
		// the parent's deploy gate, then this): true as a fact, and left
		// alone deliberately. The two go to DIFFERENT SINKS — the gate's
		// note is stdout for the human at the terminal, this WARN is the
		// serve log for whoever investigates later — and there is no
		// channel from a parent to a spawned process to carry a result
		// through. The cost is ~2 s of confirmation, paid only when a
		// positive is already confirmed.
		sight, oerr := pg.otherServeSighting(ctx)
		// A shutdown landing inside the probes or the listing is an
		// interruption, not a refusal or a failed probe (round-5 finding
		// 8, round-6 finding 2).
		if cause := ctx.Err(); cause != nil || errors.Is(verr, context.Canceled) || errors.Is(oerr, context.Canceled) || errors.Is(sight.ListErr, context.Canceled) {
			if cause == nil {
				cause = context.Canceled
			}
			return fmt.Errorf("serve startup migration interrupted: %w", cause)
		}
		if sight.ListErr != nil {
			// DECLINED, round-11 finding 14 ("the listing error is
			// rendered twice — here and inside Describe()'s '(listing
			// failed: …)'"): the refusal text below is deliberately
			// self-contained for a reader who sees only the returned
			// error and never this log line, and this WARN is for a
			// reader scanning the log who never sees the refusal (the
			// fast path continues). Each rendering has a reader the
			// other does not reach; the duplication is cosmetic.
			logger.Warn("serve startup: could not list the other aveloxis-serve's client addresses", "error", sight.ListErr)
		}
		if verr == nil && v == ToolVersion {
			switch {
			case oerr != nil:
				// Nothing is about to run, so a failed probe only costs the
				// warning below — said, never folded into "no other serve".
				logger.Warn("serve startup: could not probe for another aveloxis-serve", "error", oerr)
			case sight.Connected && !pg.allowSecondServe:
				// 2026-09-11 (F3): REFUSE. v0.29.4 left this as
				// observation only — a same-version second serve passed
				// every refusal, and whether two serves on one database
				// is ever deliberate was called the operator's decision,
				// so it was named rather than blocked.
				//
				// The production log settled it. From 2026-08-30 to
				// 09-09 a second machine ran a full stack against the
				// live database — 2,733 serve authorizations plus api,
				// web, psql and 13 migrate runs — and on 09-09 it
				// deadlocked the primary serve's staging inserts against
				// its schema DDL four times. Ten days of that, and the
				// only thing between it and the fleet was this WARN, in
				// a log on the wrong host. An operator decision that
				// requires reading the second machine's log to discover
				// is not a decision anyone gets to make.
				//
				// So the default flips and the deliberate case becomes
				// explicit. The verdict that reads the address tags is
				// still OtherServe.Advice (SR-17, the ONE spelling) —
				// restating it here would be a fourth rendering, which
				// survived the round-9 pin only because its walk strips
				// comments (round-10 finding 7).
				// A refusal BLOCKS, so unlike the warning it replaced it
				// owes the operator every way forward — and there are two,
				// because Advice() has just said a "(this host)" entry may
				// be a draining backend rather than a live serve. The
				// ordinary `stop serve` → `start serve` sequence is safe
				// (stop polls until this host's backends are gone), but a
				// serve that was KILLED rather than stopped leaves backends
				// that linger on TCP keepalive for tens of minutes, and for
				// those --allow-second-serve is the wrong remedy: it would
				// start a second scheduler beside a corpse instead of
				// clearing the corpse.
				err := fmt.Errorf("%w: %s. %s A second full scheduler competes with the first for the same queue and API keys. "+
					"If a serve here was killed rather than stopped, its backends can linger on TCP keepalive — terminate the orphan "+
					"(the orphaned-backend runbook in docs/guide/troubleshooting.md) instead of starting a second scheduler beside it. "+
					"If two serves are genuinely wanted, start this one with `aveloxis serve --allow-second-serve`",
					ErrSecondServeRefused, sight.Describe(), sight.Advice())
				logger.Error("serve startup refused — another aveloxis-serve is connected",
					"schema_version", v, "from", sight.Describe(), "error", err)
				return err
			case sight.Connected:
				// Override in force. Byte-identical to the pre-2026-09-11
				// behaviour, including round-10 finding 2's tail: this is
				// the one verdict site where serve CONTINUES (the other
				// refusals exit, and the deploy gate runs before serve
				// starts), so only here is "stop this serve" both true and
				// actionable — runServe writes the pidfile before
				// store.Migrate, so `aveloxis stop serve` finds exactly
				// this process.
				logger.Warn("another aveloxis-serve is connected to this database. "+sight.Advice()+" A second full scheduler competes with the first for the same queue and API keys — and this serve is STARTING anyway because --allow-second-serve was given: nothing here has been stopped, so `aveloxis stop serve` on this host is the way to back out",
					"schema_version", v, "from", sight.Describe())
			}
			logger.Info("schema stamp matches binary — skipping migrations (F13 fast path); run `aveloxis migrate` for a full pass",
				"schema_version", v)
			// The fast path skips the migration WALK. Whether this
			// deployment HAS its materialized views is a different
			// question, and the stamp cannot answer it: an operator who
			// turns collection.materialized_views back on keeps the stamp
			// they already had, so without this the setting would take
			// effect only on a manual `aveloxis migrate` — while the
			// config documents serve as creating the missing ones
			// (v0.29.57, Copilot review 5260880711). One catalog query
			// when the managed set is complete; an empty set is built; a
			// partial set is reported, never rebuilt here (the
			// MatviewsIfMissing contract). Applying a changed definition,
			// or building a missing view into an existing set, is what
			// `aveloxis migrate` is for and why it never fast-paths.
			if pg.matviewMode != MatviewsOff {
				if err := CreateMaterializedViewsIfNotExist(ctx, pg, logger); err != nil {
					logger.Warn("materialized view creation had errors", "error", err)
				}
			}
			// Two-process note (review round 1 finding 5): this runs
			// BEFORE the migrate advisory lock below, like the 8Knot
			// IfMissing block above it. A `migrate` (Rebuild) committing
			// the supply-chain set while a fast-pathing serve probes it
			// absent makes serve's CREATE fail "already exists" after the
			// commit — one false ERROR, the view exists. Declined: the deploy ladder
			// starts with `stop all`, and taking the lock here would
			// serialize every serve start behind any running migrate.
			_ = applySupplyChainViewMode(ctx, pg, logger) // IfMissing on the fast path: WARN only, never an error
			return nil
		}
		// A serve whose binary missed the stamp is about to run the FULL
		// migration — beside a live fleet that is the base-DDL deadlock
		// (ACCESS EXCLUSIVE guards vs 120 workers' row locks; three retries
		// did not help). The single-host ladder never reaches here with a
		// serve connected (stop → migrate → start); a second host does.
		// Refuse, name the way out; a probe ERROR is not "no other serve"
		// (SR-5), so it refuses too. `aveloxis migrate` (fast path off)
		// keeps its documented beside-a-live-serve behavior.
		if oerr != nil {
			logger.Error("serve startup: could not probe for another aveloxis-serve — refusing the startup migration (a probe error is not \"no other serve\")", "error", oerr)
			return fmt.Errorf("probing for another aveloxis-serve before the startup migration: %w", oerr)
		}
		if err := startupMigrateRefusal(v, verr, sight); err != nil {
			logger.Error("serve startup migration refused", "error", err)
			return err
		}
		if verr != nil {
			logger.Warn("schema stamp unreadable — running the full migration", "error", verr)
		}
	}

	// From here logger is the steps' logger: it writes nothing once ctx is
	// cancelled, so a stop does not log every remaining step as a failure.
	// verdict is the caller's logger, for the three lines that say how this
	// run ended (stopped, failed, complete); those are written whatever ctx
	// says.
	verdict := logger
	logger = slog.New(quietOnceStopped{Handler: verdict.Handler(), stopped: func() bool { return migrationStopped(ctx) }})

	logger.Info("running schema migrations")

	// v0.20.1: acquire a postgres advisory lock so two `aveloxis
	// migrate` processes (or migrate + serve's startup-migrate) can't
	// race on table-level locks. The lock is held on a dedicated pool
	// connection for the entire migration; released via defer.
	//
	// Without this, two concurrent migrations contend on schema-level
	// locks and produce the kind of confusion the 2026-05-08 incident
	// surfaced (orphan UPDATE blocking a CREATE INDEX, with no clean
	// way to tell which migrate is doing what).
	lockConn, err := pg.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire migration advisory-lock connection: %w", err)
	}
	defer lockConn.Release()

	if pg.migrateNoWait {
		var ok bool
		if err := lockConn.QueryRow(ctx,
			`SELECT pg_try_advisory_lock($1)`, MigrateAdvisoryLockID).Scan(&ok); err != nil {
			return fmt.Errorf("try advisory lock: %w", err)
		}
		if !ok {
			return fmt.Errorf("another aveloxis migration is in progress (advisory lock held); use without --no-wait to wait, or check pg_stat_activity for the holder")
		}
	} else {
		// Waiting acquire — via pg_try_advisory_lock POLLING, never the
		// blocking pg_advisory_lock() call. A session blocked inside
		// pg_advisory_lock() holds a transaction snapshot for the ENTIRE
		// wait, and CREATE INDEX CONCURRENTLY in the lock HOLDER's
		// migration waits for all older snapshots to go away before it
		// can finish — a mutual deadlock Postgres cannot detect (the
		// snapshot wait isn't a lock wait). Observed 2026-07-16 as
		// paired 10-minute test-package hangs on a fresh CI database
		// (PR #155: scheduler's migration stuck in
		// ensureRepoGitCaseInsensitiveUnique's CIC while internal/db
		// sat inside pg_advisory_lock), and equally possible in
		// production when `aveloxis migrate` runs beside a serve
		// startup-migrate. Between polls this session holds NO
		// snapshot, so the holder's CIC completes and the lock frees.
		logged := false
		start := time.Now()
		for {
			var ok bool
			if err := lockConn.QueryRow(ctx,
				`SELECT pg_try_advisory_lock($1)`, MigrateAdvisoryLockID).Scan(&ok); err != nil {
				return fmt.Errorf("acquire advisory lock: %w", err)
			}
			if ok {
				break
			}
			if !logged && time.Since(start) > 5*time.Second {
				logger.Info("waiting for migration advisory lock — another aveloxis migration is in progress")
				logged = true
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("acquire advisory lock: %w", ctx.Err())
			case <-time.After(time.Second):
			}
		}
	}
	defer func() {
		// Best-effort release. If this fails, the lock release happens
		// on connection close (lockConn.Release returns to pool, where
		// pgxpool's reset handlers eventually close idle connections).
		if _, err := lockConn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, MigrateAdvisoryLockID); err != nil {
			logger.Warn("migrate advisory unlock failed — the lock is released when its connection closes", "error", err)
		}
	}()

	// errs collects every schema-integrity failure across the run. We
	// fail closed: serve refuses to start when this slice is non-empty
	// at the end, even if individual steps wrote successfully.
	var errs []error

	// v0.20.0: spawn a watcher goroutine that surfaces blocked-DDL with
	// PID hints. Pre-v0.20.0, when migrate was blocked on a held lock
	// (the 2026-05-08 incident: orphan PID 10323 holding RowExclusiveLock
	// on commits while the new serve's startup DDL waited 14+ minutes),
	// the only operator-visible signal was migrate sitting silent. The
	// watcher polls pg_stat_activity every 60 seconds for backends that
	// are blocked AND running schema/migration-style queries (filtered
	// by application_name + wait_event_type='Lock'); when blocked, it
	// uses pg_blocking_pids() to surface the holder with a
	// pg_terminate_backend(N) recipe.
	migrateDone := make(chan struct{})
	go watchBlockers(ctx, pg, logger, migrateDone)
	defer close(migrateDone)

	// The base DDL block is the foundation — if it fails, every
	// subsequent step operates against an unknown schema; we still keep
	// going to surface as many follow-up errors as possible, and this
	// one is recorded first. v0.27.114: routed through execMigrationStep
	// so the base DDL gets the same bounded 40P01 retry every OTHER step
	// has had since v0.27.18 — the multi-statement Exec's ALTER/CREATE
	// statements can be picked as the deadlock victim against another
	// session's ordinary statements (parallel test packages on the
	// shared scratch DB reproduced it on every combined run; `aveloxis
	// migrate` beside a live serve is the production shape), and every
	// schema.sql statement is IF NOT EXISTS-idempotent, so the v0.27.18
	// retry rationale applies verbatim.
	execMigrationStep(ctx, pg, logger, &errs, "base schema DDL", schemaSQL)

	// v0.28.4 — the completed-backfill ledger must exist before any
	// runOnce-gated step below probes it (belt over the base DDL's own
	// declaration; see migration_ledger.go for the full contract).
	ensureMigrationLedgerTable(ctx, pg, logger, &errs)

	// Run data cleanup for any garbage timestamps from prior versions.
	// Ledgered (v0.28.4): the per-column probes walked every large
	// table for ~1h on the 2026-08-23 production migrate to fix 38
	// rows; garbage timestamps come from PRIOR-version writers, so
	// once clean the sweep never needs to re-run.
	runOnce(ctx, pg, logger, &errs, "cleanup garbage timestamps from prior versions", func(errs *[]error) {
		if err := cleanupBadTimestamps(ctx, pg, logger); err != nil {
			logger.Error("schema migration error", "step", "cleanupBadTimestamps", "error", err)
			*errs = append(*errs, fmt.Errorf("cleanupBadTimestamps: %w", err))
		}
	})

	// The migration step sequence, split into ordered stages
	// (v0.27.42). Every stage takes the shared error collector; order
	// across stages is part of the contract.
	migrateStage1CoreColumns(ctx, pg, logger, &errs)
	migrateStage2MailingList(ctx, pg, logger, &errs)
	migrateStage3ScancodeDistribution(ctx, pg, logger, &errs)
	migrateStage4DedupAndIndexes(ctx, pg, logger, &errs)
	migrateStage5DistributionRepairs(ctx, pg, logger, &errs)
	migrateStage6CountBackfills(ctx, pg, logger, &errs)
	migrateStage7UsersAndGroups(ctx, pg, logger, &errs)
	migrateStage8FKHardening(ctx, pg, logger, &errs)
	migrateStage9DataQuality(ctx, pg, logger, &errs)
	migrateStage10RecentReleases(ctx, pg, logger, &errs)

	// v0.27.115 (drift-audit finding 1): base-table plain views run on
	// EVERY migrate, unconditionally — including --skip-views. They
	// cost nothing (no storage, no refresh, CREATE OR REPLACE), and
	// this is the ONLY path that reaches a populated fleet: the matview
	// block below skips a complete set and only REPORTS a partial one, so
	// a view stranded in matviews.sql never materializes on an existing
	// installation
	// (mailing_list_pr_equivalents was missing on production from
	// v0.25.7 until this fix). Runs after all stages so every base
	// table + column the views reference exists.
	execMigrationStep(ctx, pg, logger, &errs, "base-table views", viewsSQL)

	// Create/update materialized views for 8Knot and analytics — when this
	// deployment HAS them. They are optional (v0.29.57): the mode's zero
	// value builds none, `aveloxis serve` asks for MatviewsIfMissing and
	// `aveloxis migrate` for MatviewsRebuild, both from
	// collection.materialized_views. MatviewsRebuild is the one path that
	// applies a CHANGED definition; `aveloxis refresh-views` and the weekly
	// rebuild refresh DATA under the definition a view already has.
	//
	// The view block is warn-only — these are derived data, and failing
	// them shouldn't block serve startup. The cost of that: a failed
	// re-create still exits 0 and stamps the schema, with the old
	// definitions in place (matviews.sql runs as one statement batch, so a
	// single failing view rolls back every DROP/CREATE). A release that
	// changes a definition checks the outcome in its deploy checklist
	// (v0.29.57's pg_get_viewdef step).
	//
	// `aveloxis migrate --skip-views` forces MatviewsOff so an operator
	// iterating on schema-error fixes doesn't pay the rebuild cost on every
	// retry; a later plain `aveloxis migrate` re-creates them.
	switch pg.matviewMode {
	case MatviewsRebuild:
		if err := CreateMaterializedViews(ctx, pg, logger); err != nil {
			logger.Warn("materialized view creation had errors", "error", err)
		}
	case MatviewsIfMissing:
		// The three-arm contract is the constant's doc (postgres.go) and
		// CreateMaterializedViewsIfNotExist's: build none→all, skip
		// complete, report partial.
		if err := CreateMaterializedViewsIfNotExist(ctx, pg, logger); err != nil {
			logger.Warn("materialized view creation had errors", "error", err)
		}
	default:
		logger.Info("8Knot materialized views not built by this migration (collection.materialized_views is off, or --skip-views was passed); `aveloxis migrate` with them enabled creates them, `aveloxis refresh-views` refreshes the data of existing ones")
	}

	// The Aveloxis-owned supply-chain set has its own mode and never
	// rides the 8Knot switch (v0.29.61, worklist 48): --skip-views and
	// materialized_views:false leave it alone, because it costs seconds.
	// On the Rebuild path (`aveloxis migrate`) a failed re-create is a
	// FAILED migrate (round 3 on v0.29.61): the set's contract is "every
	// migrate applies the current definition", so the exit tells the truth
	// and the schema is not stamped over an unapplied one — unlike the
	// 8Knot block, whose warn-only reason (hours-long batch, derived data
	// nobody in Aveloxis reads) does not transfer.
	if err := applySupplyChainViewMode(ctx, pg, logger); err != nil {
		errs = append(errs, err)
	}

	// A stopped run ends here, before the verdict on its steps: the errors
	// collected after the stop are the cancellation, once for each step that
	// had not run. It is never stamped.
	if migrationStopped(ctx) {
		return stoppedMigration(ctx, verdict)
	}

	if len(errs) > 0 {
		// Fail closed: surface every collected error so the operator
		// sees the FULL list and can fix them all before retrying.
		// errors.Join produces a multi-line error string by default,
		// which prints cleanly to stderr from cobra.
		//
		// stampSchemaVersion is intentionally NOT called here. A partial
		// migration must not stamp the schema as up-to-date — that would
		// cause CheckSchemaVersion (used by `aveloxis web` and `aveloxis
		// api` at startup) to suppress its "schema behind binary" warning,
		// hiding the incomplete migration from the operator. Pre-v0.25.8
		// stampSchemaVersion was called unconditionally before this check,
		// which is how a lock-blocked addColumnIfMissing could result in a
		// partial schema stamped as complete (observed 2026-06-02 on
		// the larger production database when the ALTER TABLE on contributors waited 1+
		// day for a lock held by the running matview refresh).
		verdict.Error("schema migrations completed with errors — aveloxis serve will refuse to start until these are resolved",
			"count", len(errs))
		return fmt.Errorf("schema migration had %d error(s):\n%w", len(errs), errors.Join(errs...))
	}

	// Stamp schema version so non-migrating commands (web, api) can detect
	// when the schema is behind the binary and warn the operator, and so
	// v0.29.4's `start serve` deploy gate can tell a fleet that has
	// migrated this binary from one that has not.
	// Only reached when ALL migration steps succeeded — see comment above.
	//
	// The stamp is LOAD-BEARING since v0.29.4: deployStepsProvablyUnrun
	// treats a stamp behind the binary as PROOF that no migration of this
	// binary has completed here and refuses the start. So a failed stamp
	// must fail the migration rather than let it report success over a row
	// that still names the previous version. Every step above is
	// idempotent, so the remedy is simply to re-run `aveloxis migrate` —
	// the steps no-op and only the stamp lands.
	if err := stampSchemaVersion(ctx, pg, logger); err != nil {
		return fmt.Errorf("schema migration steps all succeeded but the version stamp failed — "+
			"re-run `aveloxis migrate` (every step is idempotent, so they no-op and only the stamp lands); "+
			"until it lands, `aveloxis start serve` reads the stamp as proof no migration of this binary "+
			"completed here and refuses to start: %w", err)
	}

	verdict.Info("schema migrations complete", "schema_version", ToolVersion)
	return nil
}

// migrationStopped reports whether the migration's context was cancelled: a
// stop (of a serve that migrates at its start; see RunMigrations). A deadline
// that ran out is not a stop.
func migrationStopped(ctx context.Context) bool {
	return errors.Is(ctx.Err(), context.Canceled)
}

// quietOnceStopped is the log handler of the migration's steps. Once the
// migration is stopped it drops every record: each step that has not run yet
// fails on the cancelled context, and a line for each of them (several
// hundred at ERROR, on a stop in an early stage) says nothing but that the
// run was stopped. RunMigrations says that once, through the caller's own
// logger. Until the stop every record passes unchanged.
type quietOnceStopped struct {
	slog.Handler
	stopped func() bool
}

// Handle drops the record once the migration is stopped.
func (h quietOnceStopped) Handle(ctx context.Context, r slog.Record) error {
	if h.stopped() {
		return nil
	}
	return h.Handler.Handle(ctx, r)
}

// WithAttrs keeps the handler quiet once stopped for a logger made with With.
func (h quietOnceStopped) WithAttrs(attrs []slog.Attr) slog.Handler {
	return quietOnceStopped{Handler: h.Handler.WithAttrs(attrs), stopped: h.stopped}
}

// WithGroup keeps the handler quiet once stopped for a logger made with
// WithGroup.
func (h quietOnceStopped) WithGroup(name string) slog.Handler {
	return quietOnceStopped{Handler: h.Handler.WithGroup(name), stopped: h.stopped}
}

// stoppedMigration is how a stopped migration ends: one WARN, and an error
// that is the context's own (context.Canceled), so a caller can tell a stop
// from a failed migration. The schema is stamped with the binary's version
// only by a migration that finishes, so after a stop the stamp still names
// the version of the last finished one, and the next migration runs every
// step again.
func stoppedMigration(ctx context.Context, logger *slog.Logger) error {
	logger.Warn("schema migration stopped before it finished; the next migration runs every step again (each is safe to repeat): run " + DeployStepsAdvice +
		". The schema is stamped with this version only when a migration finishes")
	return fmt.Errorf("schema migration stopped before it finished: %w", ctx.Err())
}

// migrateStage1CoreColumns — recent heals, msg_kind, tool_version defaults, libyear/users/queue/sbom columns, contributor cooldowns.
// Split from the former 1,570-line RunMigrations (v0.27.42, summary/18
// Phase 4); step ORDER across stages is load-bearing and unchanged.

// homeActivityBackfillSQL seeds collection_queue.last_activity_90d —
// ONE named spelling (SR-17) shared by the ledgered migrate step and
// its behavioral test, so the test exercises the exact statement the
// fleet runs. collection_queue.repo_id is the PRIMARY KEY, so the
// q/q0 self-join matches exactly one row and both GROUP BY subqueries
// are repo-unique: every NULL row fills exactly once (zero-activity
// repos fill with 0, never stay NULL).
const homeActivityBackfillSQL = `
		UPDATE aveloxis_ops.collection_queue q
		SET last_activity_90d = COALESCE(iss.c, 0) + COALESCE(prs.c, 0)
		FROM aveloxis_ops.collection_queue q0
		LEFT JOIN (
		    SELECT repo_id, COUNT(*) AS c FROM aveloxis_data.issues
		    WHERE created_at >= NOW() - INTERVAL '90 days' GROUP BY repo_id
		) iss ON iss.repo_id = q0.repo_id
		LEFT JOIN (
		    SELECT repo_id, COUNT(*) AS c FROM aveloxis_data.pull_requests
		    WHERE created_at >= NOW() - INTERVAL '90 days' GROUP BY repo_id
		) prs ON prs.repo_id = q0.repo_id
		WHERE q.repo_id = q0.repo_id
		  AND q.last_activity_90d IS NULL`

func migrateStage1CoreColumns(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// v0.27.38 (summary/18 Phase 1a): messages msg_kind — see
	// msg_kind_migration.go for the full sequence + rationale.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.messages", "msg_kind", "SMALLINT NOT NULL DEFAULT 0")
	// v0.29.0 Part B: quote-stripped body + rule version. msg_text_clean
	// carries NO DEFAULT on purpose (NULL = no clean variant; a DEFAULT
	// the empty string would empty every forge row via the COALESCE read path). The
	// 12.6M-row history strip is `aveloxis strip-quoted-history`, a
	// resumable CLI — NEVER a migrate walker (the F13 class).
	// v0.29.0 C3a: the real Jira internal id gets its OWN column —
	// synthetics keep their negative platform_issue_id (id-space
	// collision + sign-keyed detector class; see schema.sql).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.issues", "jira_issue_id", "BIGINT")
	// v0.29.0 C3a: the notification→native-comment supersession link
	// (see schema.sql). The FK is added only on fresh installs via the
	// base DDL; existing fleets get the bare column — the stamp writer
	// only ever writes ids RETURNING'd from messages in the same
	// process, and a backfilled FK VALIDATE over 12.6M rows is not
	// worth a migrate stall for a link column.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.email_message", "linked_msg_id", "BIGINT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.messages", "msg_text_clean", "TEXT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.messages", "msg_text_clean_rule", "TEXT DEFAULT ''")
	// v0.29.0 round 14: provider edit timestamp — the Jira comment
	// upsert's stale-replay freshness guard compares against it.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.messages", "msg_updated", "TIMESTAMPTZ")
	// v0.29.0 round 15: same-minute tracker-action tie-breaker.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.issues", "last_mail_event_id", "BIGINT")
	// v0.29.1 (Copilot round 22 suppressed #2): the last-applied Jira-API
	// update timestamp — the reliable API clock the freshness guard
	// compares against, immune to mail events clobbering updated_at.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.issues", "jira_api_updated_at", "TIMESTAMPTZ")
	// v0.29.1 (Copilot round 22 suppressed #1): ownership-qualified
	// heartbeat so the Jira project lease measures inactivity, not total
	// scan duration.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.jira_project_serve", "jps_heartbeat_at", "TIMESTAMPTZ")
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.38 create message_heal_worklist", `
		CREATE TABLE IF NOT EXISTS aveloxis_ops.message_heal_worklist (
			msg_id      BIGINT PRIMARY KEY,
			captured_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			healed_at   TIMESTAMPTZ
		)`)
	migrateMessageKinds(ctx, pg, logger, errs)

	setToolVersionDefaults(ctx, pg, logger)

	// No tool_version backfill (removed v0.29.62, worklist 32). The step
	// that stood here scanned ~31 tables in full on every migrate — about
	// 50 min for commits alone on a production fleet, 1.5 h per run — and stamped the
	// current binary on rows an older one gathered, which the v0.25.11
	// provenance rule forbids. The column DEFAULTs above and
	// `tool_version = EXCLUDED.tool_version` on refreshing upserts are the
	// writers; TestMigrateNeverBackfillsToolVersion pins it.

	// Add columns that may not exist on older schemas.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear", "license", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear", "purl", "TEXT DEFAULT ''")

	// Relax users.email constraint for OAuth users who may not have a public email.
	execMigrationStep(ctx, pg, logger, errs, "users.email DROP NOT NULL",
		`ALTER TABLE aveloxis_ops.users ALTER COLUMN email DROP NOT NULL`)
	execMigrationStep(ctx, pg, logger, errs, "users drop user-unique-email",
		`ALTER TABLE aveloxis_ops.users DROP CONSTRAINT IF EXISTS "user-unique-email"`)
	execMigrationStep(ctx, pg, logger, errs, "users.text_phone DROP NOT NULL",
		`ALTER TABLE aveloxis_ops.users ALTER COLUMN text_phone DROP NOT NULL`)
	execMigrationStep(ctx, pg, logger, errs, "users drop user-unique-phone",
		`ALTER TABLE aveloxis_ops.users DROP CONSTRAINT IF EXISTS "user-unique-phone"`)

	// Collection queue: commits column (added in v0.5.4).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.collection_queue", "last_commits", "INT DEFAULT 0")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.collection_queue", "last_activity_90d", "INT")

	// Collection queue: force-full-recollect flag (added in v0.18.24).
	// Set automatically when a job ends with a GraphQL PR batch error
	// class that leaves PR child data incomplete; set manually via
	// `aveloxis recollect <url>`. CompleteJob clears it on success.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.collection_queue", "force_full_collect", "BOOLEAN NOT NULL DEFAULT FALSE")

	// v0.28.15: the v0.27.37 force-full step below WRITES force_full_collect,
	// so it must run after the column add above (it previously sat ~50
	// lines earlier — TestMigrationStepsReferenceColumnsOnlyAfterTheyAreAdded
	// caught it on the day the analyzer landed). Same class as the v0.28.7
	// last_seen_at relocation.
	// v0.27.37 (summary/18 Phase 1b): GitLab conversation comments
	// were silently dropped on the main collection path since
	// inception (client refs carried no parent number). The forward
	// fix makes new cycles collect them, but incremental cycles are
	// since-filtered — only a FULL pass re-walks comment history.
	// One-shot: flag every collected GitLab repo for force-full.
	// v0.28.18: LEDGERED. The old comment called this "self-disabling",
	// but the predicate re-matches every collected GitLab repo the moment
	// CompleteJob clears the flag on a successful pass — so as a plain
	// step it re-flagged the whole GitLab fleet on EVERY migrate (each
	// version bump forced a full recollect of every GitLab repo). The
	// ledger runs it exactly once per database — and a fleet whose stamp
	// already proves a ≥ v0.27.37 migrate completed has ALREADY run it
	// (every migrate did), so the ledger row is seeded instead of
	// forcing one more fleet-wide GitLab full pass on upgrade.
	if runOnceSeedIfApplied(ctx, pg, logger,
		"v0.27.37 force full recollect for GitLab repos (main-path comment drop heal)", "0.27.37") {
		runOnceStep(ctx, pg, logger, errs,
			"v0.27.37 force full recollect for GitLab repos (main-path comment drop heal)", `
		UPDATE aveloxis_ops.collection_queue q
		SET force_full_collect = TRUE
		FROM aveloxis_data.repos r
		WHERE r.repo_id = q.repo_id
		  AND r.platform_id = 2
		  AND q.last_collected IS NOT NULL
		  AND q.force_full_collect = FALSE`)
	}

	// SBOM storage: format and timestamp columns (added in v0.5.4).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_sbom_scans", "sbom_format", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_sbom_scans", "sbom_version", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_sbom_scans", "created_at", "TIMESTAMPTZ DEFAULT NOW()")

	// Contributors: enrichment tracking column (added in v0.14.4).
	// Prevents infinite re-enrichment of users with genuinely empty profiles.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.contributors", "cntrb_last_enriched_at", "TIMESTAMPTZ")

	// Contributors: search-resolve tracking column (v0.19.2). The
	// scheduler's runSearchResolve background task takes contributors
	// with email but no gh_user_id, calls /search/users?q=email, and
	// stamps this column when the search answers (a hit or a definitive
	// no-hit; since v0.29.55 a search that failed without an answer is
	// left unstamped). Used
	// by GetContributorsNeedingSearch as the cooldown filter so the
	// same emails aren't re-searched every cycle, wasting the
	// 30/min/token search-API quota.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.contributors", "cntrb_last_search_attempted_at", "TIMESTAMPTZ")

	// Contributors: breadth tracking column (v0.20.17). The
	// scheduler's runBreadth ticker takes contributors past the
	// configured cooldown, calls /users/{login}/events, and stamps
	// this column after an attempt — even when the response is empty
	// (a circuit trip, an insert failure or a shutdown leaves it
	// unstamped). Pre-v0.20.17 the worker used
	// MAX(contributor_repo.data_collection_date) NULLS FIRST as
	// the "processed" signal, which left contributors with zero
	// public events permanently at the front of the queue. With
	// 1.4M contributors observed on the larger production
	// database, only 225 (0.016%) ever got events recorded because
	// the worker kept reselecting the same dead-end users.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.contributors", "cntrb_last_breadth_at", "TIMESTAMPTZ")

	// v0.27.8 — index serving GetContributorsForBreadth's claim query
	// (`ORDER BY cntrb_last_breadth_at ASC NULLS FIRST LIMIT N`). The
	// column shipped in v0.20.17 with no index, so every breadth cycle
	// full-sorted the contributors table — 2.3M rows on the production
	// fleet, every 15 minutes. ASC NULLS FIRST must be explicit:
	// Postgres's ASC default is NULLS LAST and a default-order index
	// cannot serve this ORDER BY in either scan direction. CONCURRENTLY
	// because contributors is on the hot write path of every collection
	// worker. Must run after the addColumnIfMissing above.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_contributors_last_breadth",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_last_breadth
		 ON aveloxis_data.contributors (cntrb_last_breadth_at ASC NULLS FIRST)`)
}

// migrateStage2MailingList — mailing-list columns and their indexes (v0.25.7+).
// Split from the former 1,570-line RunMigrations (v0.27.42, summary/18
// Phase 4); step ORDER across stages is load-bearing and unchanged.
func migrateStage2MailingList(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// v0.25.7 — mailing-list ingestion. New email_message + email_message_ref
	// tables are created by schema.sql's CREATE TABLE IF NOT EXISTS on every
	// migrate. These add the columns that land on EXISTING tables, plus the
	// idempotency / dedup indexes (the v0.20.1 CONCURRENTLY convention).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.issues", "external_key", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_groups_list_serve", "mlls_system", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_groups_list_serve", "mlls_last_month", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_groups_list_serve", "mlls_scan_complete", "BOOLEAN DEFAULT FALSE")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_groups_list_serve", "mlls_failed_attempts", "INTEGER DEFAULT 0")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_groups_list_serve", "mlls_last_failed_at", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_groups_list_serve", "mlls_last_run", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_groups_list_serve", "mlls_locked_at", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_groups_list_serve", "mlls_locked_pid", "INTEGER")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_groups_list_serve", "mlls_locked_boot_id", "TEXT DEFAULT ''")
	// Phase 3 (summary/12 §10a): projection columns on email_message. NEW since
	// v0.25.7. linked_pr_review_id completes the link triad (issue/pr/review);
	// projected_kind records what the email was projected onto so it's queryable
	// without joins.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.email_message", "linked_pr_review_id",
		"BIGINT REFERENCES aveloxis_data.pull_request_reviews(pr_review_id) DEFERRABLE INITIALLY DEFERRED")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.email_message", "projected_kind", "TEXT DEFAULT ''")
	// Partial unique on (repo_id, external_key): one issue per external key
	// per repo. (issues has no platform_id column — issues are scoped by
	// repo_id, which carries the platform.) Empty external_key (native
	// GitHub/GitLab rows) excluded so they never collide. Mirrors
	// idx_contributors_login's partial shape. external_key holds 'LUCENE-1'
	// parsed from Pattern-A imported titles, giving mail cross-references a
	// stable key to join on.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_issues_external_key",
		`CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_issues_external_key
		 ON aveloxis_data.issues (repo_id, external_key) WHERE external_key <> ''`)
	// v0.28.18: email_message's three v0.25.7 FK columns get their indexes
	// (dedup-repos and the list dedup below repoint by them; the repos
	// delete's deferred FK checks probe them), then the list table is
	// deduplicated BEFORE the UNIQUE below can be attempted (SR-1).
	ensureEmailMessageFKIndexes(ctx, pg, logger, errs)
	// v0.28.18: repo_info_history was created with LIKE … INCLUDING ALL
	// BEFORE idx_repo_info_repo_id existed, so it never inherited a
	// repo_id index — and InsertRepoInfo's unknown-count carry-forward
	// reads the prior snapshot from it (rotation precedes the insert).
	// Migration-owned CONCURRENTLY (SR-2): the history table is
	// fleet-scale (one row per repo per cycle).
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_repo_info_history_repo_id",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repo_info_history_repo_id
		 ON aveloxis_data.repo_info_history (repo_id)`)
	dedupRepoGroupsListServe(ctx, pg, logger, errs)
	// Idempotent list registration: one row per (repo_group, list address).
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_rgls_group_email",
		`CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_rgls_group_email
		 ON aveloxis_data.repo_groups_list_serve (repo_group_id, rgls_email)`)
	// v0.29.8: is_automation_email's list-address clause compares
	// lower(rgls_email) = lower(addr) on every call, and nothing indexed
	// that expression — each call scanned the whole list table (~800 rows
	// on a production fleet), lowercasing every row. Measured 25x on the serial
	// per-call cost (114 µs → 4.5 µs; synthetic benchmark, local PG 18 —
	// summary/changelog/v0.29.md), which multiplies across every
	// email_message / messages row a gated query touches. Non-unique, so
	// no dedup precondition (SR-1); CONCURRENTLY like its sibling above.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_rgls_email_lower",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_rgls_email_lower
		 ON aveloxis_data.repo_groups_list_serve (lower(rgls_email))`)
	// Operator request 2026-09-29 (analytics): make the marker explicit,
	// read back, even where schema.sql's declaration did not apply.
	ensureAutomationEmailParallelSafe(ctx, pg, logger)
	// v0.25.20 — indexes for the mailing-list projection backfill's per-row
	// lookups. Without these, backfill-mailing-list-projection (and the live
	// projection path) sequential-scan messages / email_message per row — the
	// cause of the ~500-rows-per-30-min crawl observed 2026-06-04. node_id is
	// the body-row join key (UpsertMailingListMessageBody sets node_id =
	// Message-ID); thread_root_id is FindIssueForThread's lookup key.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_messages_node_id",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_messages_node_id
		 ON aveloxis_data.messages (node_id) WHERE node_id <> ''`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_email_message_thread_root",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_email_message_thread_root
		 ON aveloxis_data.email_message (thread_root_id) WHERE thread_root_id <> ''`)
	// v0.25.22 — candidate-batch indexes for the projection backfill: each batch
	// becomes an index scan over only the still-unprojected rows instead of a
	// full seq scan + sort of email_message (~4.4s/batch on prod).
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_em_proj_pending_keyed",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_em_proj_pending_keyed
		 ON aveloxis_data.email_message (email_message_id)
		 WHERE msg_class = 'issue_event' AND COALESCE(projected_kind, '') = '' AND linked_external_key <> ''`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_em_proj_pending_threaded",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_em_proj_pending_threaded
		 ON aveloxis_data.email_message (email_message_id)
		 WHERE thread_root_id <> '' AND COALESCE(projected_kind, '') = ''`)
}

// migrateStage3ScancodeDistribution — scancode + distribution worker columns (v0.21.0/v0.23.x/v0.24.x).
// Split from the former 1,570-line RunMigrations (v0.27.42, summary/18
// Phase 4); step ORDER across stages is load-bearing and unchanged.
func migrateStage3ScancodeDistribution(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// v0.21.0 — ScancodeWorker state on aveloxis_data.repos.
	//
	// Decouples the scancode per-file license + copyright + package
	// scan from the per-repo collection pipeline. Pre-v0.21.0, scancode
	// ran inside AnalysisCollector.AnalyzeRepo gated by a 2-slot
	// package-level semaphore. The 2026-05-14 production incident
	// (177 of 180 worker goroutines parked at scancode.go:114 for
	// 7+ hours, queue depth growing monotonically) showed that semaphore
	// shape doesn't survive fleet-scale operation. The ScancodeWorker
	// pool runs in its own goroutines, claims eligible repos via the
	// claim SQL below, and never blocks the main collection cycle.
	//
	// Six new columns. scancode_last_run + scancode_version capture
	// completion state. scancode_locked_at + scancode_locked_pid +
	// scancode_locked_boot_id capture in-flight state across restarts
	// — the boot_id field is the kernel boot UUID from
	// /proc/sys/kernel/random/boot_id, paired with the OS PID so the
	// worker's recovery logic can distinguish "scan still running as
	// orphan after aveloxis crashed" from "scan died, PID was reused
	// by an unrelated process after reboot". scancode_output_path
	// records where the subprocess writes results.json so the
	// recovery monitor knows where to look when it observes the
	// orphan exit.
	//
	// Full lock state machine — including the four post-restart states
	// (reboot survivor, live orphan, recoverable corpse, lost run) —
	// is documented in docs/architecture/scancode.md.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scancode_last_run", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scancode_version", "TEXT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scancode_locked_at", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scancode_locked_pid", "INTEGER")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scancode_locked_boot_id", "TEXT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scancode_output_path", "TEXT")

	// v0.28.1 (A4): completed-vuln-scan stamp (the scancode_last_run
	// pattern). Stamped ONLY at ScanVulnerabilities' completed-scan
	// exits — never on error paths — so NULL means "never scanned"
	// and a date on a zero-finding repo means "scanned, clean".
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "vuln_scan_last_run", "TIMESTAMPTZ")

	// v0.29.73: the repository-page cache's out-of-job change stamp
	// (stampRepoCacheStateSQL). Nullable, no default: an instant ALTER.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "data_changed_at", "TIMESTAMPTZ")

	// v0.28.1 (A6): the distinct "gone" state — prelim's 404/410
	// sideline stamps it alongside repo_archived so the GUI can say
	// "no longer publicly available" instead of misreading the
	// dequeued state as "queued for first collection".
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "repo_gone_at", "TIMESTAMPTZ")
	// v0.29.7: the recheck cadence marker (see schema.sql). NULL on
	// existing gone rows = never rechecked = claimed first.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "repo_gone_checked_at", "TIMESTAMPTZ")
	// v0.29.70 (worklist 82): the forge's message and notice link (see
	// schema.sql). NULL on existing rows = no message captured yet; the
	// next refused clone or blocked answer fills it.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "repo_unavailable_reason", "TEXT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "repo_unavailable_url", "TEXT")
	// v0.29.70 (O11 option 2): the stored commit bounds (see schema.sql).
	// NULL on existing rows = not filled: each repository's next facade run
	// computes them once; the readers scan live until then (today's cost).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "first_commit_at", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "last_commit_at", "TIMESTAMPTZ")
	// v0.29.75: the daily commit table's completeness stamp (see schema.sql).
	addCommitDailyCompleteColumn(ctx, pg, logger, errs)
	// v0.29.82: session tokens hashed at rest, existing rows once.
	addSessionTokenHashedColumn(ctx, pg, logger, errs)
	// v0.29.89 (summary/53): the capacity settings row (the contact
	// address) and one row per quota with its shipped value and
	// mode; never overwrites a row an administrator saved. It runs before
	// the API-token settings seed: it moves an edited 0.29.82–0.29.88 hourly
	// default into its quota row (once, ledgered) and keeps the old column
	// as the rollback mirror.
	seedCapacitySettings(ctx, pg, logger, errs)
	seedAPITokenSettings(ctx, pg, logger, errs)
	// v0.29.89: each API token gets a daily allowance (its own value, like
	// the hour; the default comes from the token_requests_per_day quota).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.api_tokens", "rate_limit_per_day",
		apiTokenDailyLimitColumnType())
	// v0.29.69 (worklist 69): the metadata backfill's attempt stamp (see
	// schema.sql). NULL on existing rows = never answered = still a candidate.
	// No index: the candidate query pages the repos PK and this is one more
	// filter on rows it already reads.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "metadata_backfill_attempted_at", "TIMESTAMPTZ")

	// v0.21.4: failure tracking + exponential backoff.
	//
	// 2026-05-14 production diagnostic: the v0.21.0 ScancodeWorker
	// cleared the lock columns on failure but kept scancode_last_run
	// NULL. The claim query orders NULLS FIRST on scancode_last_run,
	// so failed repos became the highest-priority candidates for the
	// next dispatcher tick. With ~45s failure scans and ~3-min
	// healthy scans, 10 doomed repos dominated visible activity on
	// a 7-worker pool.
	//
	// v0.21.4 adds a counter + last-failure-time column so the claim
	// query can apply per-row exponential backoff (1h, 4h, 9h, ...,
	// 7d cap). After ScancodeMaxFailures consecutive failures the
	// RecordScancodeFailure helper also stamps scancode_last_run =
	// NOW(), letting the cadence gate (default 180 days) shoulder
	// the long-tail "this repo will never scan" cases out of the
	// queue.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scancode_failed_attempts", "INTEGER DEFAULT 0")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scancode_last_failed_at", "TIMESTAMPTZ")
	// v0.23.8: separate counter for wall-clock-timeout failures
	// (subprocess SIGKILL'd by cmd.Cancel). Drives the per-repo
	// adaptive timeout `min(base * 2^attempts, cap)`. Distinct
	// from scancode_failed_attempts so timeout-class failures
	// don't trigger the v0.21.4 10-strike sideline on kernel-class
	// repos.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scancode_timeout_attempts", "INTEGER DEFAULT 0")

	// v0.27.6 — dedicated-scancode-host + skip-policy columns.
	// scancode_locked_host: hostname that recorded the lock; with a
	// dedicated scancode host sharing the table, (pid, boot_id)
	// liveness is only adjudicable on the machine that wrote it.
	// scancode_skip_reason: why the last "run" was a no-scan skip
	// ('generated-content' for the >5 GiB / >=90% HTML+CSS+JS
	// policy); cleared back to the empty string by the next real successful scan.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scancode_locked_host", "TEXT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scancode_skip_reason", "TEXT DEFAULT ''")

	// v0.24.0 — DistributionWorker columns. Mirror the v0.21.0
	// scancode_* triple but for the new package-distribution-evidence
	// subsystem. Off by default (distribution_tracking_enabled in
	// aveloxis.json) but the columns exist on every install so the
	// claim query doesn't fail on a fresh-from-config opt-in.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "distribution_last_run", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "distribution_failed_attempts", "INTEGER DEFAULT 0")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "distribution_last_failed_at", "TIMESTAMPTZ")

	// v0.25.0: distribution_scan_complete tracks whether the most-
	// recent distribution scan was complete (all external sources
	// consulted successfully) or partial (some external source had
	// a transient error or was skipped due to an open circuit
	// breaker). The claim query treats scan_complete=FALSE as
	// immediately re-eligible (bypassing the cadence gate) so the
	// ~10 repos that trip the ecosyste.ms breaker get fully
	// re-collected on the next dispatch cycle after the breaker
	// closes — rotating their partial-scan rows to history.
	//
	// Default TRUE so existing rows (pre-v0.25.0 installs that have
	// already scanned) are not treated as incomplete on first
	// startup. Only NEW scans under v0.25.0+ can mark this false.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "distribution_scan_complete", "BOOLEAN DEFAULT TRUE")
	// 0.29.102 (stage 2c of summary/59): web sessions in user_session_tokens
	// (kind, parent_token) and confirmation links hashed at rest.
	addWebSessionColumns(ctx, pg, logger, errs)
	deleteUnhashedEmailConfirmations(ctx, pg, logger, errs)
	// 0.30.4: the scorecard phase's failure count and the time of the last
	// failure (see schema.sql), beside the scancode and distribution workers'
	// own. A constant default and a nullable column: both ALTERs change the
	// catalogue only, and every existing row reads as "no failures".
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scorecard_failed_attempts", "INTEGER DEFAULT 0")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scorecard_last_failed_at", "TIMESTAMPTZ")
}

// addWebSessionColumns (0.29.102, N12/B2/B4): the session kind ('api' on
// every existing row — they are all Bearer tokens) and the parent session
// of a token /auth/token minted, with the partial index the sign-out
// delete reads. The columns go ahead of the index (SR-8).
func addWebSessionColumns(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.user_session_tokens", "kind", "TEXT NOT NULL DEFAULT 'api'")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.user_session_tokens", "parent_token", "TEXT REFERENCES aveloxis_ops.user_session_tokens(token) ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED")
	// 0.29.113 (ASVS V7.3.1, the stages 3–5 review): the inactivity stamp.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.user_session_tokens", "last_used_at", "BIGINT")
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_ops", "idx_user_session_tokens_parent",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_user_session_tokens_parent
		 ON aveloxis_ops.user_session_tokens (parent_token) WHERE parent_token IS NOT NULL`)
}

// deleteUnhashedEmailConfirmations (0.29.102, DBS-14): every migrate
// deletes confirmation rows an older binary stored raw (no "sha256$"
// tag). A link lives a day, so the owner asks for a new one; a raw value
// is never re-hashed into a credential a backup already shows.
func deleteUnhashedEmailConfirmations(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	tag, err := pg.pool.Exec(ctx, `DELETE FROM aveloxis_ops.email_confirmations WHERE token NOT LIKE $1`, tokenHashTag+"%")
	if err != nil {
		logger.Error("schema migration error", "step", "remove unhashed e-mail confirmation tokens", "error", err)
		*errs = append(*errs, fmt.Errorf("unhashed email confirmations: %w", err))
		return
	}
	if n := tag.RowsAffected(); n > 0 {
		logger.Warn("removed e-mail confirmation links an older binary stored unhashed — their owners request a new link", "rows", n)
	}
}

// reposTrgmIndexSQL creates the trigram index the monitor's search uses,
// with the operator class in the schema the catalog says pg_trgm is in.
func reposTrgmIndexSQL(schema string) string {
	return fmt.Sprintf(`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repos_owner_name_trgm
				ON aveloxis_data.repos
				USING GIN ((repo_owner || '/' || repo_name) %s.gin_trgm_ops)`,
		quoteIdent(schema))
}

// migrateStage4DedupAndIndexes — commit dedup, repo-name cleanup, case-insensitive unique, performance indexes.
// Split from the former 1,570-line RunMigrations (v0.27.42, summary/18
// Phase 4); step ORDER across stages is load-bearing and unchanged.
func migrateStage4DedupAndIndexes(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// Commits: deduplicate and add unique index (added in v0.7.5).
	// Previous versions had no ON CONFLICT on commits INSERT, so re-collection
	// created duplicate rows. Clean up first, then create the unique index.
	deduplicateCommits(ctx, pg, logger)

	// Repos: strip legacy ".git" suffixes from repo_name (added in v0.11.3).
	// Repos added via Augur import / org listing before the normalize fix
	// stored names like "naturf.git", which 404s every API call (/releases,
	// /issues, /pulls). One-time cleanup; idempotent.
	cleanupRepoNameGitSuffix(ctx, pg, logger)

	// repos.repo_git case-insensitive matching (v0.25.32). GitHub and
	// GitLab treat owner/repo paths case-insensitively, so case-variant
	// URLs are the SAME repository — byte-exact matching let the same
	// repo in twice under different casing (1,220 duplicate pairs on the
	// production fleet, each collected in full twice). Two indexes with
	// different contracts:
	//
	// idx_repos_repo_git_lower (non-unique, FAIL-CLOSED) serves the
	// LOWER(repo_git) lookups in FindRepoByURL / resolveCaseVariantURL —
	// without it each lookup sequential-scans the repos table.
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_repos_repo_git_lower",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repos_repo_git_lower
		ON aveloxis_data.repos (LOWER(repo_git))`)

	// uq_repos_repo_git_ci (UNIQUE partial, WARN-ONLY) is the hard
	// backstop against future case-variant duplicates. It can only be
	// created once the fleet has zero case-dup groups — operators run
	// `aveloxis dedup-repos` first, then re-run migrate. Like every
	// unique index over rows that may hold duplicates, it is NOT declared in
	// schema.sql (CREATE UNIQUE INDEX fails on existing duplicates).
	ensureRepoGitCaseInsensitiveUnique(ctx, pg, logger)

	// pg_trgm extension + GIN index on repos for monitor search
	// (v0.18.30). The dashboard's `?q=foo/bar` ILIKE search at v0.18.29
	// was unindexable (leading wildcard). With pg_trgm + a GIN index on
	// (repo_owner || '/' || repo_name), the planner uses the index even
	// for `ILIKE '%foo/bar%'` patterns. Turns the search from O(n) into
	// O(log n + matches). CREATE EXTENSION is idempotent and a no-op if
	// the extension already exists; CREATE INDEX IF NOT EXISTS is safe
	// to run on every startup.
	//
	// pg_trgm extension creation stays warn-only — a trusted extension, it
	// needs the CREATE privilege on the database (or a superuser), and it is
	// a perf optimization, not data integrity.
	//
	// The dependent GIN index is built with a SCHEMA-QUALIFIED operator
	// class (v0.25.30). The earlier code emitted an unqualified
	// `gin_trgm_ops`, whose resolution depends on the session search_path.
	// The extension can be registered in pg_extension while its operator
	// class lives in a schema (typically public) that is NOT on the
	// connecting role's search_path — `CREATE EXTENSION IF NOT EXISTS`
	// returns nil (no-op) but the index DDL then fails with SQLSTATE 42704
	// ("operator class gin_trgm_ops does not exist for access method gin").
	// Observed on a production fleet 2026-06-13 with a search_path that excluded public.
	// We discover the schema that actually contains gin_trgm_ops and
	// qualify the reference (`<schema>.gin_trgm_ops`), so the critical
	// monitor-search index builds on the same migrate run regardless of
	// search_path — no ALTER ROLE, no extra privileges, no global side
	// effects. When the opclass is found, an index-DDL failure is still
	// surfaced as a fatal error (a genuine schema problem). When it is
	// absent entirely (extension not actually installed), we warn-and-skip
	// rather than block serve startup over a perf index.
	//
	// A read of the catalog that fails is neither of the two: only a read
	// that answers with no rows means the class is absent. The failure is
	// logged as a failed read, with its error and no claim about the
	// extension, and the index is left to the next migrate. A cancelled
	// context is a shutdown and is not logged, here or for CREATE EXTENSION.
	// migrateReposTrgmIndex is the whole step; this call only hands it the
	// pool and the index build for the schema it found.
	migrateReposTrgmIndex(ctx, pg.pool, logger, func(schema string) {
		execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_repos_owner_name_trgm", reposTrgmIndexSQL(schema))
	})
	// NOTE: the mailing-list projection's LINK-by-title fallback
	// (`issue_title LIKE '%[KEY-N]%'`) does NOT need a trigram index — the query
	// filters `repo_id` first (idx_issues_repo_id), so the LIKE only scans one
	// repo's issues, not the whole table. The exact external_key match is tried
	// first (idx_issues_external_key) and the fallback runs only on a miss.

	// pull_request_repo: add unique constraint for ON CONFLICT support (v0.12.0).
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_pr_repo_meta_head_base",
		`CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_pr_repo_meta_head_base
		ON aveloxis_data.pull_request_repo (pr_repo_meta_id, pr_repo_head_or_base)`)

	// contributors.gh_login partial index (v0.19.9). The 2026-05-08
	// pg_stat_activity diagnostic on a fleet-scale DB caught 25+
	// concurrent backends running
	// `SELECT cntrb_id FROM contributors WHERE gh_login = $1 LIMIT 1`
	// (FindContributorIDByLogin, called once per resolved commit by
	// CommitResolver.ensureAlias) — each one a sequential scan of the
	// ~5M-row contributors table because cntrb_login was indexed but
	// gh_login wasn't. The same missing index made
	// BackfillCommitAuthorIDs's join probe a hash join over the entire
	// contributors table, producing 2:30-minute UPDATE durations.
	// Partial — `WHERE gh_login != ''` excludes the email-only
	// contributor cohort, mirroring the idx_contributors_login pattern.
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_contributors_gh_login",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_gh_login
		ON aveloxis_data.contributors (gh_login) WHERE gh_login != ''`)

	// v0.27.25 — expression index for BackfillCommitAuthorIDs' Fix H
	// case-insensitive join. The v0.19.9 index above indexes gh_login,
	// NOT LOWER(gh_login) — it cannot serve
	// `LOWER(username) = LOWER(gh_login)`, and with no expression
	// statistics the planner estimated an 86M-row join. The live cost:
	// a 2-day-2-hour orphaned run of the backfill on the larger production database
	// (2026-07-20), against a documented expectation of tens of
	// minutes. v0.20.12's own comment named this index as "the next
	// step" if the join profiled as a bottleneck. Same partial
	// predicate as its sibling: the email-only cohort (empty gh_login)
	// is excluded, matching the query's v0.27.25 non-empty guards.
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_contributors_gh_login_lower",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_gh_login_lower
		ON aveloxis_data.contributors (LOWER(gh_login)) WHERE gh_login != ''`)

	// summary/49 (0.29.73, daily-table review round 3 F2): the daily commit
	// arm attributes a GitHub noreply author by the numeric user id the
	// address carries — the id survives a rename, the login does not — so
	// contributors.gh_user_id gets its first index. Partial on the literal
	// non-zero guard the arm carries (a NULL is excluded by <> 0 as well),
	// the same usability rule as the login index above.
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_contributors_gh_user_id",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_gh_user_id
		ON aveloxis_data.contributors (gh_user_id) WHERE gh_user_id <> 0`)

	// v0.29.0 (review 2026-08-30 #15) — the Jira identity probes.
	// ResolveJiraIdentity matches each first-seen Jira username against
	// lower(cntrb_login) and each display name against
	// lower(cntrb_full_name); without these, every cold identity in the
	// ASF backfill (tens of thousands) is 1-2 sequential scans of the
	// 1.7M-row contributors table (the v0.27.53/54 email-lookup class).
	// Partial, and USABLE because the query carries the literal
	// non-empty guards (the v0.27.125 FindRepoByPlatformRepoID rule —
	// a generic plan cannot prove $1 <> ''). Migration-only per SR-2.
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_contributors_cntrb_login_lower",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_cntrb_login_lower
		ON aveloxis_data.contributors (LOWER(cntrb_login)) WHERE cntrb_login <> ''`)
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_contributors_full_name_lower",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_full_name_lower
		ON aveloxis_data.contributors (LOWER(cntrb_full_name)) WHERE cntrb_full_name <> ''`)

	// v0.29.0 (review 2026-08-30 #3) — the gap healer's synthetic-count
	// lateral (`platform_issue_id < 0` per repo) must not walk every
	// repo's full issues index range. Partial, and usable because the
	// lateral's predicate matches the index predicate verbatim.
	// Synthetics are ~486K rows fleet-wide, so the index stays small.
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_issues_synthetic_repo",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_issues_synthetic_repo
		ON aveloxis_data.issues (repo_id) WHERE platform_issue_id < 0`)

	// v0.21.0 — ScancodeWorker claim-query index.
	//
	// The worker runs a claim query as often as every
	// collection.scancode_start_interval_s / scancode_workers seconds
	// (default 90 / 2), against ALL repos. Without an index the planner falls back to a
	// sequential scan of repos every claim — at fleet scale that's
	// hundreds of thousands of rows examined per minute, all
	// returning the same eligible head.
	//
	// Partial: WHERE COALESCE(repo_archived, FALSE) = FALSE excludes
	// repos whose owning org marked them as archived (we never scan
	// those). NULLS FIRST on scancode_last_run sorts never-scanned
	// repos to the front, mirroring the claim query's ORDER BY.
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_repos_scancode_due",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repos_scancode_due
		ON aveloxis_data.repos (scancode_last_run NULLS FIRST)
		WHERE COALESCE(repo_archived, FALSE) = FALSE`)

	// v0.24.0 — DistributionWorker claim-query index.
	//
	// Same shape as idx_repos_scancode_due. The DistributionWorker's
	// claim query orders by distribution_last_run NULLS FIRST so
	// never-scanned repos move to the front; the partial filter
	// excludes archived repos which we never scan. Without the index
	// the dispatcher's tick scans the entire repos table on every
	// claim attempt.
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_repos_distribution_due",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repos_distribution_due
		ON aveloxis_data.repos (distribution_last_run NULLS FIRST)
		WHERE COALESCE(repo_archived, FALSE) = FALSE`)
}

// migrateStage5DistributionRepairs — v0.24.1/v0.25.x distribution resets and repairs.
// Split from the former 1,570-line RunMigrations (v0.27.42, summary/18
// Phase 4); step ORDER across stages is load-bearing and unchanged.
func migrateStage5DistributionRepairs(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// v0.24.1 — one-shot reset of distribution_last_run for fleets
	// affected by the v0.24.0 deps.dev URL-encoding bug.
	//
	// v0.24.0 built the deps.dev project_id path parameter by URL-
	// encoding owner and repo separately and joining with raw slashes:
	//   /v3/projects/github.com/owner/repo:packageversions   ← 404
	// deps.dev v3 is gRPC-transcoded REST, so the project_id is a
	// single path segment whose internal slashes must be percent-
	// encoded:
	//   /v3/projects/github.com%2Fowner%2Frepo:packageversions ← 200
	// Every v0.24.0 deps.dev call hit 404, the 404 branch returned
	// (nil, nil) silently, and the worker fleet produced zero
	// deps.dev rows fleet-wide while ecosyste.ms / github-* sources
	// kept working — masking the bug behind a partial-success scan.
	//
	// The cadence gate (default 180 days) means an affected repo
	// would not be re-scanned until its last_run elapsed, so we
	// override the gate once here by clearing the timestamp for
	// every scanned repo IFF the fleet has zero deps.dev rows.
	// Self-disabling: once any deps.dev row exists, the NOT EXISTS
	// guard short-circuits and subsequent migrate runs are no-ops.
	// Fresh installs with no scanned repos yet are unaffected
	// because the WHERE clause filters on distribution_last_run IS
	// NOT NULL. Operators who want to force re-scan after this
	// point use the documented manual workflow:
	//   UPDATE aveloxis_data.repos SET distribution_last_run = NULL ...
	execMigrationStep(ctx, pg, logger, errs, "v0.24.1 reset distribution_last_run for fleets affected by v0.24.0 deps.dev URL bug",
		`UPDATE aveloxis_data.repos
		SET distribution_last_run = NULL
		WHERE distribution_last_run IS NOT NULL
		  AND NOT EXISTS (
		      SELECT 1 FROM aveloxis_data.repo_distribution
		      WHERE source = 'deps.dev'
		  )`)

	// v0.25.0 — one-shot reset for the Julia/R/conda cohort and any
	// repo sidelined by the pre-v0.25.0 strict scanner contract.
	//
	// Two compounding issues drove this on a production fleet 2026-05-22/23:
	//
	//   1. The pre-v0.25.0 GitHub manifest classifier didn't recognize
	//      Project.toml (Julia), DESCRIPTION (R/CRAN/Bioconductor),
	//      meta.yaml / recipe.yaml (conda). For these ecosystems the
	//      ONLY working distribution source was ecosyste.ms; when it
	//      went into a 500-storm, every Julia/R/conda repo accumulated
	//      failures under the strict-contract "any error + zero data
	//      = failure" rule, eventually hitting the 10-strike sideline
	//      that stamps distribution_last_run = NOW() to lock the row
	//      out for 180 days.
	//
	//   2. The v0.25.0 loosened scanner contract treats empty-but-
	//      clean responses as success (not failure). Without resetting
	//      the sidelined cohort, those repos stay out of rotation
	//      until their artificial last_run elapses ~6 months later.
	//
	// Reset criterion: distribution_failed_attempts > 0. Specific
	// (only touches repos with failure history), idempotent (a
	// successful subsequent scan zeros the counter; re-running the
	// migration finds nothing to reset), and fresh-install-safe (no
	// repos have failures yet on a clean install).
	//
	// Operators who want to also re-scan repos that scanned to "zero
	// evidence" under the old contract — common for Julia/R repos
	// where ecosyste.ms was the only viable source AND they got NO
	// failure record because the scan technically succeeded — use the
	// documented manual workflow:
	//   UPDATE aveloxis_data.repos SET distribution_last_run = NULL
	//   WHERE repo_id IN (...);
	execMigrationStep(ctx, pg, logger, errs, "v0.25.0 reset distribution state for cohort sidelined under pre-v0.25.0 strict scanner contract",
		`UPDATE aveloxis_data.repos
		SET distribution_last_run = NULL,
		    distribution_failed_attempts = 0,
		    distribution_last_failed_at = NULL
		WHERE distribution_failed_attempts > 0`)

	// v0.25.1 — drop the inherited natural-key UNIQUE constraints
	// on the two distribution history tables. The pre-v0.25.1 schema
	// declared them via `LIKE parent INCLUDING ALL`, which carried the
	// parent's UNIQUE constraints into history. History tables are
	// supposed to hold many snapshots over time per logical key, but
	// the inherited UNIQUE prevented that — the second rotation of any
	// repo tripped 23505 in MarkDistributionComplete and rolled back.
	//
	// In v0.24.0 the bug was rare (cadence = 180 days). In v0.25.0
	// distribution_scan_complete=FALSE makes partial-scan repos
	// immediately re-eligible, so the failure mode became a tight
	// dispatcher loop: 1 ERROR + 1 burned distribution scan every ~30s
	// per stuck repo. Operators saw this on 2026-05-23 with repo_id=70:
	//
	//   level=ERROR msg="distribution: mark complete failed" repo_id=70
	//   error="rotate repo_distribution_manifest to history: ERROR:
	//   duplicate key value violates unique constraint
	//   \"repo_distribution_manifest_history_repo_id_manifest_path_key\""
	//
	// PRIMARY KEY on distribution_id / manifest_id is NOT dropped —
	// the schema still declares LIKE INCLUDING ALL so the PK survives;
	// only the natural-key UNIQUE constraints by their auto-generated
	// names are dropped. IF EXISTS makes the step idempotent for
	// fresh-install DBs (where schema.sql's own DROP already fired
	// during the base DDL exec) and for re-runs after the constraints
	// are gone.
	execMigrationStep(ctx, pg, logger, errs, "v0.25.1 drop inherited natural-key UNIQUEs on distribution history tables",
		`ALTER TABLE aveloxis_data.repo_distribution_history
		    DROP CONSTRAINT IF EXISTS repo_distribution_history_repo_id_ecosystem_package_name_so_key;
		ALTER TABLE aveloxis_data.repo_distribution_manifest_history
		    DROP CONSTRAINT IF EXISTS repo_distribution_manifest_history_repo_id_manifest_path_key;`)

	// v0.25.3 — repair distribution_last_run for repos whose
	// v0.25.0/v0.25.1-window scans hit the 23505 rotation bug.
	// Every MarkDistributionComplete rolled back, so the function's
	// final `distribution_last_run = NOW()` stamp never landed. The
	// work was done (data was gathered, rows are in
	// repo_distribution / repo_distribution_manifest from earlier
	// successful v0.24.x scans), but the most-recent attempt's
	// commit was discarded.
	//
	// Post-v0.25.1 deploy without this repair, the worker treats
	// these repos as "never scanned" (NULL distribution_last_run
	// is the first WHERE-clause branch of the claim query) and
	// re-runs all the scans — burning API budget on work whose
	// results are already in the DB.
	//
	// The repair: stamp distribution_last_run to MAX(data_collection_date)
	// across the existing rows in both distribution tables.
	// Reflects when the data was *actually* gathered (typically
	// the v0.24.x scan months ago, before the rotation bug),
	// NOT NOW() which would falsely promise "fresh as of today"
	// for stale data and prevent natural re-scan when cadence
	// genuinely elapses.
	//
	// Repos with zero rows in either table (genuinely never had a
	// successful scan) stay NULL and get scanned on first dispatch
	// after deploy. The `WHERE distribution_last_run IS NULL`
	// guard makes the step self-disabling: once stamped, the row
	// no longer matches the WHERE and subsequent migrate runs are
	// no-ops.
	//
	// Inner UNION ALL + outer GROUP BY repo_id: each table
	// contributes its own MAX, then the outer aggregate picks the
	// later of the two. The shape matters — a flat MAX across the
	// union would still pick the correct max but loses the
	// per-table-per-repo grouping intermediate.
	//
	// v0.25.x-era escape hatch. Documented for deprecation when
	// v0.24.x support ends (target 2027). See
	// docs/architecture/distribution.md §12.
	execMigrationStep(ctx, pg, logger, errs, "v0.25.3 repair distribution_last_run for cohort whose v0.25.0/v0.25.1 rotations rolled back",
		`UPDATE aveloxis_data.repos r
		SET distribution_last_run = sub.last_observed
		FROM (
		    SELECT repo_id, MAX(observed) AS last_observed
		    FROM (
		        SELECT repo_id, MAX(data_collection_date) AS observed
		        FROM aveloxis_data.repo_distribution
		        GROUP BY repo_id
		        UNION ALL
		        SELECT repo_id, MAX(data_collection_date) AS observed
		        FROM aveloxis_data.repo_distribution_manifest
		        GROUP BY repo_id
		    ) inner_sub
		    GROUP BY repo_id
		) sub
		WHERE r.repo_id = sub.repo_id
		  AND r.distribution_last_run IS NULL`)
}

// migrateStage6CountBackfills — count and placeholder backfills (v0.19.x–v0.21.x).
// Split from the former 1,570-line RunMigrations (v0.27.42, summary/18
// Phase 4); step ORDER across stages is load-bearing and unchanged.
func migrateStage6CountBackfills(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// collection_queue.last_commits backfill (v0.19.11). Pre-v0.19.11
	// the FacadeCollector incremented result.Commits once per inserted
	// ROW rather than once per distinct commit. Since the commits table
	// stores one row per file per commit, the cached last_commits value
	// on collection_queue ended up inflated by the average
	// files-per-commit (typically 5×–50×). That bogus value flowed
	// into GetRepoStatsBatch and from there to every dashboard.
	// v0.19.11 fixes the increment at the source AND runs this one-time
	// backfill so existing rows pick up the correct count without
	// waiting for natural re-collection.
	//
	// `WHERE last_commits IS DISTINCT FROM sub.cnt` ensures the UPDATE
	// only touches mismatched rows — after the first run completes,
	// subsequent migrate runs are effectively no-ops. The
	// COUNT(DISTINCT) subquery itself is the cost; on a 100K-repo
	// fleet with hundreds of millions of commit rows this takes a few
	// minutes once, then never matters again.
	runOnceStep(ctx, pg, logger, errs, "backfill collection_queue.last_commits with distinct counts",
		`UPDATE aveloxis_ops.collection_queue q
		SET last_commits = sub.cnt
		FROM (
		    SELECT repo_id, COUNT(DISTINCT cmt_commit_hash) AS cnt
		    FROM aveloxis_data.commits
		    GROUP BY repo_id
		) sub
		WHERE q.repo_id = sub.repo_id
		  AND q.last_commits IS DISTINCT FROM sub.cnt`)

	// v0.20.5 backfill: set force_full_collect=TRUE on queue rows whose
	// last_prs is materially below the latest repo_info.pr_count. These
	// are repos affected by the pre-v0.20.5 gap-fill silent-failure bug:
	// gap fill aborted with a transient GitHub error, the WARN was
	// logged, the error never reached outcome.errMsg, force_full_collect
	// stayed FALSE, and the repo went back into the incremental cycle
	// where it would never close the historical PR gap. The 5% threshold
	// matches the live gap detector in gap_fill.go (PRGapPctThreshold).
	//
	// Idempotent in two ways:
	//   1. Subsequent migrate runs skip rows whose flag is already TRUE.
	//   2. After a successful full re-collection, CompleteJob clears
	//      force_full_collect AND last_prs catches up to pr_count, so
	//      neither filter matches on the next migrate.
	//
	// DISTINCT ON (repo_id) ... ORDER BY repo_id, data_collection_date
	// DESC picks the latest repo_info row per repo — the previous
	// snapshot rotated to repo_info_history so the live table may hold
	// just one row per repo on a steady-state install, but the
	// DISTINCT ON is correct either way.
	runOnceStep(ctx, pg, logger, errs, "v0.20.5 backfill force_full_collect for repos with PR gap",
		`UPDATE aveloxis_ops.collection_queue q
		SET force_full_collect = TRUE
		FROM (
		    SELECT DISTINCT ON (repo_id) repo_id, pr_count
		    FROM aveloxis_data.repo_info
		    ORDER BY repo_id, data_collection_date DESC
		) ri
		WHERE q.repo_id = ri.repo_id
		  AND ri.pr_count > 0
		  AND q.last_prs::float / ri.pr_count::float < 0.95
		  AND q.force_full_collect = FALSE`)

	// v0.20.12 (Fix I): gh_state column mirrors gl_state (added in
	// v0.20.3). Used to mark placeholder contributor rows that were
	// inserted from commit metadata when the API returned 404 for
	// the login. Value 'unresolved' means "we observed this login
	// in commit data but couldn't get a profile from the API at
	// observation time" — NOT a claim about GitHub's internal state
	// (the login may have been deleted, suspended, or renamed; we
	// can't tell the cases apart from a single 404).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.contributors", "gh_state", "TEXT DEFAULT ''")

	// v0.20.12 backfill placeholder contributors for unresolvable logins
	// in commits. Closes the 22,499-commit gap observed on the
	// larger live production database: commits where cmt_author_platform_username is
	// set but no matching contributor row exists (case-insensitively)
	// today. Without this backfill, BackfillCommitAuthorIDs has
	// nothing to JOIN against and the commits stay perpetually
	// unresolved. The placeholder row uses cntrb_id =
	// uuid_generate_v4() (random — we don't have a GitHub user_id
	// to derive a deterministic UUID, per the v0.20.2 R1 rule), sets
	// cntrb_login = gh_login = the observed username (case preserved
	// from commits), and flags gh_state = 'unresolved' so analysts
	// can filter these out of contributor counts.
	//
	// Idempotent: the NOT EXISTS filter is case-insensitive, so on
	// subsequent runs after Fix H has matched commits to the new
	// placeholders, every distinct unresolvable username already has
	// a contributor row and the filter excludes them all.
	//
	// Composes with Fix H: this migration runs BEFORE the next
	// scheduler cycle calls BackfillCommitAuthorIDs, so the new
	// placeholder rows are available when the case-insensitive JOIN
	// runs.
	// tool_version is omitted from the column list — the per-table
	// DEFAULT set by setToolVersionDefaults fills it in. Same for
	// the other tool_version-bearing tables.
	runOnceStep(ctx, pg, logger, errs, "v0.20.12 backfill placeholder contributors for unresolvable logins",
		`INSERT INTO aveloxis_data.contributors
			(cntrb_id, cntrb_login, gh_login, gh_state,
			 tool_source, data_source, data_collection_date)
		SELECT
			gen_random_uuid(),
			MIN(cmt_author_platform_username),
			MIN(cmt_author_platform_username),
			'unresolved',
			'aveloxis-placeholder-backfill',
			'commits.cmt_author_platform_username',
			NOW()
		FROM aveloxis_data.commits c
		WHERE c.cmt_author_platform_username IS NOT NULL
		  AND c.cmt_author_platform_username != ''
		  AND c.cmt_ght_author_id IS NULL
		  AND NOT EXISTS (
		      SELECT 1 FROM aveloxis_data.contributors cn
		      WHERE LOWER(cn.gh_login) = LOWER(c.cmt_author_platform_username)
		  )
		GROUP BY LOWER(c.cmt_author_platform_username)
		ON CONFLICT (cntrb_login) WHERE cntrb_login != '' DO NOTHING`,
	)

	// v0.20.7 backfill: clear last_error and force_full_collect for
	// rows that were wrongly flagged by the pre-v0.20.7 "no data
	// collected" heuristic. Affected repos have last_commits > 0
	// (proves facade succeeded) AND last_error contains the
	// specific "no data collected" string the heuristic emitted.
	// Idempotent — once last_error is cleared, the row no longer
	// matches the WHERE clause.
	//
	// We DON'T need to flip success state — the queue keeps no success
	// flag (last_error is the last run's message: a failure's error, or
	// since item 83 a successful run's recorded facade failure or skip
	// reason). Clearing the error
	// AND any inappropriately-set force_full_collect lets the next
	// cycle run incrementally, which is the correct cadence for a
	// healthy small repo with no API activity.
	runOnceStep(ctx, pg, logger, errs, "v0.20.7 clear false-positive 'no data collected' errors for repos with real commits",
		`UPDATE aveloxis_ops.collection_queue
		SET last_error = NULL,
		    force_full_collect = FALSE
		WHERE last_commits > 0
		  AND last_error LIKE 'no data collected%'`)

	// v0.21.0 backfill scancode_last_run from aveloxis_scan.scancode_scans.
	//
	// Pre-v0.21.0 scancode results were tracked exclusively via the
	// aveloxis_scan.scancode_scans rows (one per scan run, with a
	// data_collection_date timestamp — the aveloxis-wide convention
	// for "when did we record this"). The v0.21.0 ScancodeWorker
	// reads its cadence gate off aveloxis_data.repos.scancode_last_run
	// instead; this backfill seeds that column from the existing
	// scancode_scans history so repos already scanned in the past 6
	// months don't all re-scan on first v0.21.0 startup. Repos with
	// no prior scan stay at NULL and sort to the front of the
	// worker's claim queue naturally.
	//
	// The ARRAY_AGG(... ORDER BY data_collection_date DESC)[1] picks
	// the scancode_version from the most-recent scan in case
	// different versions ran historically.
	//
	// Idempotent: WHERE r.scancode_last_run IS NULL on the outer
	// UPDATE means a second migrate run is a no-op once backfill
	// completes. Wrapped in execMigrationStep per the v0.19.4
	// fail-closed contract.
	runOnceStep(ctx, pg, logger, errs, "v0.21.0 backfill scancode_last_run from aveloxis_scan.scancode_scans",
		`UPDATE aveloxis_data.repos r
		SET scancode_last_run = sub.last_at,
		    scancode_version = sub.last_version
		FROM (
		    SELECT repo_id,
		           MAX(data_collection_date) AS last_at,
		           (ARRAY_AGG(scancode_version ORDER BY data_collection_date DESC))[1] AS last_version
		    FROM aveloxis_scan.scancode_scans
		    GROUP BY repo_id
		) sub
		WHERE r.repo_id = sub.repo_id
		  AND r.scancode_last_run IS NULL`)

	// v0.21.2 backfill collection_queue.last_issues with cumulative counts.
	//
	// Pre-v0.21.2 the column was the since-filtered per-cycle delta
	// from the most recent collection. v0.21.2 changes CompleteJob
	// to write the cumulative count instead (mirroring v0.19.11's
	// commit-count treatment). This one-shot backfill brings
	// existing rows into the new world without waiting for each
	// repo's next collection cycle — operators on a 40K-repo fleet
	// would otherwise see the misleading "Gathered: 0 / Meta: N"
	// reads on the dashboard for days while the queue rolls.
	//
	// Idempotent in two ways:
	//   1. `IS DISTINCT FROM` filter means once a row's
	//      last_issues matches the cumulative count, subsequent
	//      migrate runs skip it.
	//   2. On a fresh deploy (no historical issues rows), the
	//      subquery returns 0 and the UPDATE skips rows that are
	//      already 0.
	//
	// The COUNT(*) is fast because idx_issues_repo_id exists; the
	// outer subquery scans the full collection_queue but joins
	// each row with a single indexed lookup. On a 40K-repo / 5M-
	// row issues fleet this is a few seconds.
	runOnceStep(ctx, pg, logger, errs, "v0.21.2 backfill collection_queue.last_issues with cumulative counts",
		`UPDATE aveloxis_ops.collection_queue q
		SET last_issues = sub.cnt
		FROM (
		    SELECT repo_id, COUNT(*) AS cnt
		    FROM aveloxis_data.issues
		    GROUP BY repo_id
		) sub
		WHERE q.repo_id = sub.repo_id
		  AND q.last_issues IS DISTINCT FROM sub.cnt`)

	// v0.21.2 backfill collection_queue.last_prs with cumulative counts.
	// See last_issues backfill above for the rationale; same shape
	// against aveloxis_data.pull_requests via idx_pull_requests_repo_id.
	runOnceStep(ctx, pg, logger, errs, "v0.21.2 backfill collection_queue.last_prs with cumulative counts",
		`UPDATE aveloxis_ops.collection_queue q
		SET last_prs = sub.cnt
		FROM (
		    SELECT repo_id, COUNT(*) AS cnt
		    FROM aveloxis_data.pull_requests
		    GROUP BY repo_id
		) sub
		WHERE q.repo_id = sub.repo_id
		  AND q.last_prs IS DISTINCT FROM sub.cnt`)

	// Users table: dedupe + enforce PK/UNIQUE (v0.18.9).
	// Older installs used CREATE TABLE IF NOT EXISTS with inline UNIQUE, which
	// silently skipped on pre-existing tables created without the constraint —
	// duplicate rows accumulated, and pg_restore to a fresh server failed
	// applying users_pkey / users_login_name_key after the data load.
	dedupeUsers(ctx, pg, logger)
}

// migrateStage7UsersAndGroups — web users/email/groups columns + legacy pending-group conversion.
// Split from the former 1,570-line RunMigrations (v0.27.42, summary/18
// Phase 4); step ORDER across stages is load-bearing and unchanged.
func migrateStage7UsersAndGroups(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// Users table OAuth columns (added in v0.5.0).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.users", "avatar_url", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.users", "gh_user_id", "BIGINT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.users", "gh_login", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.users", "gl_user_id", "BIGINT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.users", "gl_username", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.users", "oauth_provider", "TEXT DEFAULT ''")
	// v0.29.69 (final review round 2 F4): the GitLab instance a gl_user_id
	// belongs to. Nullable, no default: an instant ALTER. A NULL host (a row
	// from before it was recorded) matches no instance at sign-in until
	// StampLegacyGitLabHost, run by `aveloxis web` at start, records the
	// configured one (round 3, fail-closed; PR #218 review B1).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.users", "gl_oauth_host", "TEXT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.users", "oauth_token", "TEXT DEFAULT ''")

	// v0.27.89: real join date for the admin users screen. ORDER IS
	// LOAD-BEARING (the v0.27.60 repos.added_at pattern): (1) bare
	// column add — a default at add-time would stamp every legacy row
	// with the migration timestamp; (2) backfill from
	// data_collection_date (an HONEST last-touch approximation — the
	// table has nothing closer to a historical join date; the value
	// is exact for any user who hasn't logged in since signup);
	// (3) only then the NOW() default for future signups. created_at
	// is INSERT-only: UpsertOAuthUser's UPDATE branch never touches it
	// (pinned), so it can't degrade back into last-accessed.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.users", "created_at", "TIMESTAMPTZ")
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.89 backfill users.created_at from data_collection_date (last-touch approximation)",
		`UPDATE aveloxis_ops.users
		 SET created_at = COALESCE(data_collection_date, NOW())
		 WHERE created_at IS NULL`)
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.89 default users.created_at to NOW() for future signups",
		`ALTER TABLE aveloxis_ops.users ALTER COLUMN created_at SET DEFAULT NOW()`)

	// v0.19.0 public-access feature: email confirmation timestamp +
	// group approval workflow. Set email_confirmed_at to NOW() at
	// signup since GitHub OAuth has already verified the address —
	// the column is for audit only, not gating. Group approval
	// columns track admin review of non-admin submissions: status
	// flips between 'pending' (the default for new groups created by
	// non-admins), 'approved', and 'rejected'.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.users", "email_confirmed_at", "TIMESTAMPTZ")

	// v0.20.4 email-verification: email_pending column + tokens table.
	// Manual-entry emails at /account/email are written to email_pending
	// (not directly to users.email) so they can be confirmed via
	// click-through before becoming canonical. OAuth-callback emails
	// (already provider-verified) bypass this flow.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.users", "email_pending", "TEXT")
	execMigrationStep(ctx, pg, logger, errs, "create email_confirmations table",
		`CREATE TABLE IF NOT EXISTS aveloxis_ops.email_confirmations (
			token TEXT PRIMARY KEY,
			user_id INT NOT NULL REFERENCES aveloxis_ops.users(user_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
			email TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			expires_at TIMESTAMPTZ NOT NULL
		)`)
	execMigrationStep(ctx, pg, logger, errs, "create idx_email_confirmations_user",
		`CREATE INDEX IF NOT EXISTS idx_email_confirmations_user
		 ON aveloxis_ops.email_confirmations (user_id)`)
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.user_groups", "status", "TEXT NOT NULL DEFAULT 'approved'")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.user_groups", "approved_by", "INT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.user_groups", "approved_at", "TIMESTAMPTZ")
	// Existing rows from pre-v0.19.0 deployments default to
	// 'approved' so the upgrade doesn't suddenly hide groups that
	// already exist. (v0.27.20: new groups always create 'approved';
	// per-add approval replaced the pending-group flow.)

	// v0.27.20: convert legacy pending groups into pending
	// collection_add_requests, then flip the groups to 'approved' —
	// the approval unit moved from the group to the addition.
	migrateLegacyPendingGroups(ctx, pg, logger, errs)
}

// migrateStage8FKHardening — v0.22.x FK cascade/index/deferrable hardening.
// Split from the former 1,570-line RunMigrations (v0.27.42, summary/18
// Phase 4); step ORDER across stages is load-bearing and unchanged.
func migrateStage8FKHardening(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// v0.22.1: ensure every FK pointing at contributors(cntrb_id)
	// has ON UPDATE CASCADE. Required for v0.22.2's
	// `aveloxis migrate-cntrb-ids` data migration to work — that
	// command UPDATEs random-UUID cntrb_id values to deterministic
	// PlatformUUID form, and Postgres cascades the change to all
	// child FK columns automatically when CASCADE is declared. The
	// pre-v0.22.1 default of NO ACTION would reject any such
	// UPDATE the moment a child row references the old cntrb_id.
	//
	// Idempotent via ensureOnUpdateCascadeOnCntrbIDFKs which
	// checks information_schema.referential_constraints first;
	// already-CASCADE constraints are skipped. ADD CONSTRAINT
	// uses NOT VALID + VALIDATE so the validation scan takes
	// SHARE UPDATE EXCLUSIVE (concurrent reads + writes permitted)
	// instead of ACCESS EXCLUSIVE for the full validation window
	// — important on production where messages and
	// pull_request_commits routinely exceed 50M rows.
	ensureOnUpdateCascadeOnCntrbIDFKs(ctx, pg, logger, errs)

	// v0.22.6: btree indexes on every unindexed FK column pointing
	// at aveloxis_data.contributors(cntrb_id). Cascade (v0.22.1)
	// adds the BEHAVIOR; these indexes make the behavior TRACTABLE.
	// Without them, the cascade fan-out triggered by
	// `aveloxis migrate-cntrb-ids` seq-scans every child table for
	// every cntrb_id being rewritten — observed on the
	// larger production database as a 17-hour stall on batch 1 (0 rows
	// committed) on 2026-05-17 because 15 of 16 cntrb_id child FKs
	// were unindexed.
	//
	// CONCURRENTLY so the build doesn't block running collection
	// workers' INSERTs on the child tables. Build duration varies
	// by table size; on production, messages and
	// pull_request_commits dominate the wall clock.
	ensureCntrbIDFKIndexes(ctx, pg, logger, errs)

	// v0.22.7: btree indexes on the 50 child FK columns identified
	// by the 2026-05-17 schema audit. Covers all unindexed children
	// of pull_requests, issues, messages, pull_request_reviews, and
	// 30 unindexed children of repos. Built CONCURRENTLY so
	// production keeps accepting writes during the build, which is
	// hours on a fleet-scale DB (messages and pull_request_commits
	// dominate). Must run BEFORE ensureExtraFKConstraints below so
	// the new RESTRICT/CASCADE checks run against indexed lookups
	// from minute one.
	ensureExtraFKIndexes(ctx, pg, logger, errs)

	// v0.27.96: the perf-wave indexes from the first pg_stat_statements
	// snapshot (summary/21 F1/F5/F7a) — the number→serial lookup shapes
	// measured at 284h/77h/32h and the 61s staging purge. CONCURRENTLY;
	// see perf_indexes.go for the measurements.
	ensurePerfWaveIndexes(ctx, pg, logger, errs)

	// v0.27.102: forge-numeric-ID lookup index (rename/transfer dedup —
	// see repo_forge_id.go). Partial on non-empty so it stays tiny until
	// Phase 0 backfills the fleet's platform_repo_id values.
	ensureForgeIDIndex(ctx, pg, logger, errs)

	// v0.27.103 backfill releases.data_source: GitHub's ListReleases never
	// set Origin, so data_source was empty on every GitHub release row
	// (1,051,111 of 1,051,111 on production — 2026-08-19 fill audit).
	// Value derived from the owning repo's platform. Self-disabling via
	// the empty-data_source predicate; ~1M rows = one pass, no windows.
	runOnceStep(ctx, pg, logger, errs,
		"v0.27.103 backfill releases.data_source from repo platform", `
		UPDATE aveloxis_data.releases rel
		SET data_source = CASE r.platform_id
			WHEN 2 THEN 'GitLab API'
			ELSE 'GitHub API'
		END
		FROM aveloxis_data.repos r
		WHERE r.repo_id = rel.repo_id
		  AND COALESCE(rel.data_source, '') = ''`)

	// v0.27.104: backfill pull_requests.meta_head_id/meta_base_id from
	// pull_request_meta (100% derivable locally — see pr_meta_links.go).
	// Ledgered (v0.28.4): ~21 keyset windows per side over the 21M-row
	// pull_requests PK on every re-run; forward writes are
	// SetPRMetaLinks' job since v0.27.104.
	runOnce(ctx, pg, logger, errs,
		"v0.27.104 backfill pull_requests.meta_head_id/meta_base_id",
		func(errs *[]error) {
			ensurePRMetaLinks(ctx, pg, logger, errs)
		})

	// v0.27.105: whitespace-walk marker (fill-audit Workstream C).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "whitespace_head_hash", "TEXT DEFAULT ''")

	// v0.27.108: delete poisoned (platform, 0) identity rows — the
	// pre-fix Resolve created ONE shared identity row for every
	// login-only ref (userID==0), its login churning per observation
	// while cntrb_id stayed pinned to the first contributor (production
	// carried exactly one: the codecov Bot actor). Identity rows are
	// meaningless without a real platform_user_id; nothing reads them
	// post-v0.27.106. Self-disabling: once deleted, the fixed writer
	// never recreates them.
	runOnceStep(ctx, pg, logger, errs,
		"v0.27.108 delete poisoned platform_user_id=0 identity rows", `
		DELETE FROM aveloxis_data.contributor_identities
		WHERE platform_user_id = 0`)

	// v0.22.7: apply ON UPDATE CASCADE ON DELETE RESTRICT
	// DEFERRABLE INITIALLY DEFERRED to the same 50 FKs. RESTRICT
	// prevents orphaned-child rows by blocking parent DELETEs;
	// DEFERRABLE INITIALLY DEFERRED lets transactions insert
	// children before parents within a single TX (per-operator
	// design choice on 2026-05-17 for insertion-order robustness).
	// DROP+ADD NOT VALID then VALIDATE so the SHARE UPDATE
	// EXCLUSIVE validation scan permits concurrent reads/writes.
	ensureExtraFKConstraints(ctx, pg, logger, errs)

	// v0.22.7: bring the 16 v0.22.1 cntrb_id FKs to the same full
	// behavior. They previously had only ON UPDATE CASCADE;
	// v0.22.7 adds ON DELETE RESTRICT and DEFERRABLE INITIALLY
	// DEFERRED for consistency across all v0.22.7-touched FKs.
	// Idempotent on fresh installs where schema.sql declared the
	// full clause inline.
	ensureCntrbIDFKsFullBehavior(ctx, pg, logger, errs)

	// v0.22.7: catch-all DEFERRABLE flip for any aveloxis FK still
	// non-deferrable. Covers the ~39 small-parent FKs (platforms,
	// users, repo_groups, libraries, lstm_anomaly_models, the
	// already-indexed "main" repos children like issues.repo_id,
	// pull_requests.repo_id, etc.) that aren't in scope for
	// CASCADE/RESTRICT but should still be DEFERRABLE for the
	// consistency the operator wanted. ALTER CONSTRAINT is a
	// metadata-only flip — no scan, no lock contention.
	// Self-discovering via pg_constraint so future FKs added
	// without DEFERRABLE in their declaration auto-fix on next
	// migrate.
	ensureAllFKsDeferrable(ctx, pg, logger, errs)
}

// The two backfills of contributor_login_history (v0.23.0), stamped with
// the running version.
func loginHistoryFromIdentitiesSQL() string {
	return fmt.Sprintf(`INSERT INTO aveloxis_data.contributor_login_history
			(cntrb_id, platform_id, login, source, tool_version)
		 SELECT i.cntrb_id, i.platform_id, i.login, 'backfill', '%s'
		 FROM aveloxis_data.contributor_identities i
		 JOIN aveloxis_data.contributors c USING (cntrb_id)
		 WHERE COALESCE(i.login, '') != ''
		   AND COALESCE(c.cntrb_deleted, 0) = 0
		 ON CONFLICT (cntrb_id, platform_id, login) DO NOTHING`, ToolVersion)
}

func loginHistoryFromContributorsSQL() string {
	return fmt.Sprintf(`INSERT INTO aveloxis_data.contributor_login_history
			(cntrb_id, platform_id, login, source, tool_version)
		 SELECT DISTINCT c.cntrb_id, i.platform_id, c.cntrb_login, 'backfill', '%s'
		 FROM aveloxis_data.contributors c
		 JOIN aveloxis_data.contributor_identities i USING (cntrb_id)
		 WHERE COALESCE(c.cntrb_login, '') != ''
		   AND COALESCE(c.cntrb_deleted, 0) = 0
		 ON CONFLICT (cntrb_id, platform_id, login) DO NOTHING`, ToolVersion)
}

// migrateStage9DataQuality — languages, vulnerability lifecycle, login history, matview-era fixes (v0.23.x–v0.26.x).
// Split from the former 1,570-line RunMigrations (v0.27.42, summary/18
// Phase 4); step ORDER across stages is load-bearing and unchanged.
func migrateStage9DataQuality(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// v0.23.0: repos.languages JSONB column for the full language
	// breakdown (top entry by value is mirrored in primary_language).
	// Existing rows default to '{}'::jsonb; the staged collector and
	// the startup backfill task populate them on next FetchRepoInfo.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "languages", "JSONB DEFAULT '{}'::jsonb")

	// v0.27.4 — vulnerability lifecycle columns (historical record +
	// resolved marking) and per-user starred repos for the GUI home tab.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "first_detected_at", "TIMESTAMPTZ DEFAULT NOW()")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "last_seen_at", "TIMESTAMPTZ DEFAULT NOW()")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "resolved_at", "TIMESTAMPTZ")

	// v0.28.15: the v0.28.7 stamp backfill below READS last_seen_at, so it
	// must run AFTER the column add above. It originally sat ~870 lines
	// earlier next to the vuln_scan_last_run column add and failed with
	// SQLSTATE 42703 on every fleet upgrading from before v0.27.4 (the
	// 2026-08-26 `aveloxis` DB, 0.25.26 → 0.28.x) — "fails on the first
	// migrate, passes on the retry" because the retry ran after this add.
	// TestMigrationStepsReferenceColumnsOnlyAfterTheyAreAdded now bans the
	// class. Ledgered; label unchanged (the ledger registry pins it).
	// v0.28.7 (Copilot round 3): upgraded fleets get the column as
	// NULL for every repo, but the API documents NULL as "never
	// scanned" — a repo with STORED findings would serve active
	// findings alongside scanned_at:null until its next scan. A
	// finding's last_seen_at PROVES an OSV scan touched the repo at
	// that time (resolved findings included — they were seen once
	// too), so backfill the stamp from the latest finding evidence.
	// Historically CLEAN scans left no evidence and honestly stay
	// NULL until the repo's next scan stamps for real. Ledgered: a
	// one-shot GROUP BY over the fleet's vuln table.
	runOnceStep(ctx, pg, logger, errs,
		"v0.28.7 backfill vuln_scan_last_run from finding evidence (a scan provably ran)", `
		UPDATE aveloxis_data.repos r
		SET vuln_scan_last_run = sub.last_seen
		FROM (
		    SELECT repo_id, MAX(last_seen_at) AS last_seen
		    FROM aveloxis_data.repo_deps_vulnerabilities
		    WHERE last_seen_at IS NOT NULL
		    GROUP BY repo_id
		) sub
		WHERE r.repo_id = sub.repo_id
		  AND r.vuln_scan_last_run IS NULL`)
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.4 create user_repo_stars",
		`CREATE TABLE IF NOT EXISTS aveloxis_ops.user_repo_stars (
			user_id    INT NOT NULL REFERENCES aveloxis_ops.users(user_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
			repo_id    BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
			created_at TIMESTAMPTZ DEFAULT NOW(),
			PRIMARY KEY (user_id, repo_id)
		)`)
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.4 index user_repo_stars by repo",
		`CREATE INDEX IF NOT EXISTS idx_user_repo_stars_repo ON aveloxis_ops.user_repo_stars (repo_id)`)
	// v0.29.77: the v0.27.4 (repo_id, created_at) indexes become covering —
	// INCLUDE the author column — so the top-contributors issue and PR arms
	// are index-only (a production fleet 2026-10-07, repo 94609: 505K PR rows and 58K
	// issue rows read one heap page each; the plan is in the ledger). The
	// same leading columns still serve the home tab's 90-day probes, so
	// the plain forms are dropped once the covering ones exist. New names
	// (SR-4): the dropped names are never reused.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_issues_repo_created_reporter",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_issues_repo_created_reporter
			ON aveloxis_data.issues (repo_id, created_at) INCLUDE (reporter_id)`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_pull_requests_repo_created_author",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pull_requests_repo_created_author
			ON aveloxis_data.pull_requests (repo_id, created_at) INCLUDE (author_id)`)
	// Without the covering ones the home tab's per-job 90-day counts and
	// every /stats would scan, so the plain indexes stay until then.
	dropIndexOnceReplacementIsValid(ctx, pg, logger, errs, "idx_issues_repo_created", "idx_issues_repo_created_reporter")
	dropIndexOnceReplacementIsValid(ctx, pg, logger, errs, "idx_pull_requests_repo_created", "idx_pull_requests_repo_created_author")

	// v0.29.0: seed the home page's cached 90-day activity ranking so
	// the page is fast on the first post-deploy render, not after a
	// full recollect cycle (the v0.21.2 backfill precedent; the
	// per-render aggregation this replaces measured mean 8.1s /
	// max 48.2s on the production fleet for a 143K-repo admin scope —
	// this pass pays it ONCE). Runs AFTER the two composite-index
	// builds above so even a pre-v0.27.4 fleet's one-shot pass is
	// index-served (review 2026-08-31 #4 — the v0.28.15 ordering
	// class, index variant). Ledgered: CompleteJob keeps the column
	// current afterwards; RefreshQueueGatheredCounts covers healed
	// repos.
	runOnceStep(ctx, pg, logger, errs,
		"v0.29.0 backfill collection_queue.last_activity_90d from the 90-day window",
		homeActivityBackfillSQL)

	// v0.27.5 — scorecard execution-mode marker. 'remote' (--repo, ~18
	// checks) vs 'local' (--local, ~11 checks) overall scores are NOT
	// comparable, so every check row and the __overall__ row records
	// which mode produced it. the empty string = pre-v0.27.5 scan. MUST be added to
	// BOTH the main table AND the history table: ReplaceScorecard's rotation
	// does `INSERT INTO ..._history SELECT * FROM ...`, which requires
	// identical column sets — adding the column to only one side breaks
	// every rotation on existing fleets.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_scorecard", "scorecard_mode", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_scorecard_history", "scorecard_mode", "TEXT DEFAULT ''")

	// v0.23.2: idx_staging_repo_id supports the v0.22.4 long-jobs
	// watchdog's per-repo staging COUNT(*) query. Without this index
	// the watchdog falls through to a parallel sequential scan of
	// the entire staging table (~9M rows / 112 GB on production),
	// burning ~4.5s and 64 GB of buffer reads per 30-second poll —
	// 4,754 such scans were cancelled in 5 days of production log.
	// The index is non-partial because the watchdog query has no
	// `WHERE processed` predicate the planner could match against a
	// partial index. CONCURRENTLY because the staging table can be
	// large enough that a blocking CREATE INDEX would lock writes
	// for multi-hour windows on existing fleets.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_ops", "idx_staging_repo_id",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_staging_repo_id ON aveloxis_ops.staging (repo_id)`)

	// v0.29.58: the mailing-list workers bound each pass with
	// MIN(msg_id)/MAX(msg_id) FROM messages WHERE platform_id = 6
	// (MailingListMsgIDFloor/Ceiling). messages has no platform_id
	// index, so each is a pkey scan that walks forge messages until the
	// first mailing-list row — on the 2026-09-22 production log two of
	// them ran 943 s each against 141M rows (the mailing-list rows are
	// NOT the newest: forge messages keep arriving above them). The
	// partial index holds only the platform-6 msg_ids (238K rows on
	// that fleet), so both bounds become an index endpoint read.
	// CONCURRENTLY: messages is fleet-scale (SR-2).
	// v0.29.60: the supply-chain package profile reads one package's
	// findings by (ecosystem, package_name) — the version-agreement
	// panel and the exposed-repositories list are live queries in every
	// scope. The table has only repo_id and cve_id indexes; a package
	// lookup was a sequential scan of 5.5M rows on the production fleet.
	// CONCURRENTLY: fleet-scale (SR-2).
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_repo_deps_vulns_pkg",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repo_deps_vulns_pkg
		 ON aveloxis_data.repo_deps_vulnerabilities (ecosystem, package_name)`)

	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_messages_mailing_list_msg_id",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_messages_mailing_list_msg_id
		 ON aveloxis_data.messages (msg_id) WHERE platform_id = 6`)

	// v0.25.34: FK-side indexes on email_message's projection links
	// (linked_issue_id / linked_pull_request_id / linked_pr_review_id).
	// The columns arrived in v0.25.7, after the v0.22.6/v0.22.7 FK-index
	// audits, and shipped unindexed. Their FKs are NO-ACTION DEFERRABLE:
	// bulk deletes of issues/PRs/reviews (`aveloxis dedup-repos`) queue
	// one deferred check per deleted parent row and run them AT COMMIT —
	// each check a sequential scan of email_message without these.
	// Observed on the 2026-07-08 production dedup run: 18+ minutes inside
	// a single `commit` statement. Partial (IS NOT NULL) — the RI check
	// predicate implies IS NOT NULL, and most emails carry no link.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_email_message_linked_issue",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_email_message_linked_issue
		ON aveloxis_data.email_message (linked_issue_id) WHERE linked_issue_id IS NOT NULL`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_email_message_linked_pr",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_email_message_linked_pr
		ON aveloxis_data.email_message (linked_pull_request_id) WHERE linked_pull_request_id IS NOT NULL`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_email_message_linked_review",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_email_message_linked_review
		ON aveloxis_data.email_message (linked_pr_review_id) WHERE linked_pr_review_id IS NOT NULL`)

	// v0.29.0: email_message.linked_msg_id serves the Part D
	// native>notification dedup in aveloxis-analytics (enumerate
	// notifications whose native twin was collected — linked_msg_id IS
	// NOT NULL — to exclude their body rows) AND enforces the
	// one-notification-per-native-comment invariant. Copilot round 20 on
	// PR #193: that invariant needs a partial UNIQUE index as the hard
	// backstop — the two writers' anti-join is check-then-act and races
	// under concurrent mailing_list_processor drains. ensureLinkedMsgIDUnique
	// RETIRES the earlier non-unique idx_email_message_linked_msg (SR-4:
	// dropped, never recreated) and builds the unique replacement after
	// draining any existing duplicate claims (SR-1). Migration-only per
	// SR-2 (the v0.28.20 precedent on this 13M-row table).
	ensureLinkedMsgIDUnique(ctx, pg, logger, errs)

	// Copilot round 6 on PR #193 (suppressed #1): the comment_count
	// recount excludes superseded notifications by probing
	// email_message_ref BY msg_id — previously unindexed (flagged as a
	// follow-up in v0.28.15; heal-messages' bridge-delete path is the
	// other reader). NON-partial: the probe is a join variable
	// (v0.27.54 — a partial predicate cannot serve it). Migration-only
	// per SR-2 (1.7 GB table on the mailing-list deployment).
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_email_message_ref_msg_id",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_email_message_ref_msg_id
		ON aveloxis_data.email_message_ref (msg_id)`)

	// v0.23.0: contributor_login_history table + backfill. Closes the
	// rename-audit gap documented as a v0.22.13 limitation
	// ("Intermediate login history is NOT stored"). The CREATE TABLE
	// in schema.sql handles fresh installs idempotently; the backfill
	// here populates existing installations from contributor_identities
	// (the only place that stores (cntrb_id, platform_id, login)
	// triples in pre-v0.23.0 data) plus the historical cntrb_login on
	// every contributor (which differs from any current identity.login
	// when a rename happened before v0.23.0 shipped).
	execMigrationStep(ctx, pg, logger, errs, "v0.23.0 create contributor_login_history table",
		`CREATE TABLE IF NOT EXISTS aveloxis_data.contributor_login_history (
			history_id   BIGSERIAL PRIMARY KEY,
			cntrb_id     UUID NOT NULL REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
			platform_id  SMALLINT NOT NULL REFERENCES aveloxis_data.platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
			login        TEXT NOT NULL,
			first_seen   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			last_seen    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			source       TEXT NOT NULL DEFAULT 'observation',
			tool_source  TEXT NOT NULL DEFAULT 'aveloxis',
			tool_version TEXT NOT NULL DEFAULT '',
			CONSTRAINT contributor_login_history_unique UNIQUE (cntrb_id, platform_id, login)
		)`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_clh_cntrb",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_clh_cntrb ON aveloxis_data.contributor_login_history (cntrb_id)`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_clh_login",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_clh_login ON aveloxis_data.contributor_login_history (login)`)

	// v0.23.0 backfill: seed from contributor_identities (the
	// current state) AND from contributors.cntrb_login per platform
	// (the historical-original observation, which differs from any
	// identity row's current login when a rename predated v0.23.0).
	// Idempotent: ON CONFLICT DO NOTHING means re-running the
	// migrate is a no-op once seeded.
	// Inline ToolVersion via fmt.Sprintf — ToolVersion is a binary
	// constant, not user input, so there's no injection vector.
	// execMigrationStep doesn't take SQL parameters; we inline the
	// literal directly into the SQL string.
	runOnceStep(ctx, pg, logger, errs, "v0.23.0 backfill contributor_login_history from identities",
		loginHistoryFromIdentitiesSQL())
	runOnceStep(ctx, pg, logger, errs, "v0.23.0 backfill contributor_login_history from contributors.cntrb_login",
		loginHistoryFromContributorsSQL())

	// v0.25.5 — index pair (idx_contributors_cntrb_canonical,
	// idx_contributors_canonical_eq_email) was added here to accelerate
	// the canonical_full_names CTE in the pre-v0.25.6 matview. Both
	// indexes are dropped in the v0.25.6 block below — the matview no
	// longer uses cntrb_canonical for any JOIN.
	//
	// The other two v0.25.5 indexes stay (still serve other matviews):
	//
	//   idx_commits_author_timestamp_recent
	//     Partial since 2024-01-01. Lets the 13-month time filter in
	//     explorer_contributor_recent_actions short-circuit the commit
	//     scan to an index-range-scan rather than a full 474M-row
	//     sequential scan. Refresh the predicate every 2 years
	//     (create new index, drop old) to keep it aligned.
	//
	//   idx_repo_labor_repo_id_analysis_date
	//     Serves both explorer_repo_files and explorer_repo_languages
	//     "latest scan per repo" lookups. Lets the DISTINCT ON walk
	//     the index in O(repos) instead of sorting 56M rows.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_commits_author_timestamp_recent",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_commits_author_timestamp_recent
		    ON aveloxis_data.commits (cmt_author_timestamp)
		    WHERE cmt_author_timestamp >= '2024-01-01'`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_repo_labor_repo_id_analysis_date",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repo_labor_repo_id_analysis_date
		    ON aveloxis_data.repo_labor (repo_id, rl_analysis_date DESC)`)

	// v0.25.6 — three one-shot operations that pair with the
	// explorer_new_contributors structural rewrite:
	//
	//   1. Backfill cntrb_canonical from contributors_aliases. The
	//      v0.25.6 commit_resolver.ensureAlias fix populates canonical
	//      on every NEW alias insert going forward, but historical
	//      rows with an alias but no canonical (created via
	//      resolution strategies 2 + 4 pre-v0.25.6) stay empty
	//      without this. Picks MIN(alias_email) per cntrb_id for
	//      determinism. COALESCE on cntrb_canonical = '' so we
	//      never overwrite an existing real canonical. Soft-deleted
	//      contributors are skipped per the v0.20.2 contract.
	//
	//   2. Backfill cmt_author_platform_username from
	//      cmt_ght_author_id where the UUID is populated but the
	//      login text isn't. 91.95% of commits have cmt_ght_author_id
	//      but only 77.58% have the login text — the asymmetry comes
	//      from API paths that stamp the UUID without updating the
	//      login on every matching commit row (noreply email parsing,
	//      Commits API resolution, email-based backfill). This step
	//      brings login coverage up to ~92% as well, which makes
	//      legacy queries that JOIN on platform_username work
	//      correctly without code changes.
	//
	//   3. Drop idx_contributors_cntrb_canonical and
	//      idx_contributors_canonical_eq_email. Added in v0.25.5 to
	//      accelerate the canonical_full_names CTE in
	//      explorer_new_contributors; obsolete in v0.25.6 because
	//      the CTE is gone. Keeping them would cost write
	//      amplification on every contributors INSERT/UPDATE with
	//      zero read-side benefit.
	runOnceStep(ctx, pg, logger, errs,
		"v0.25.6 backfill cntrb_canonical from contributors_aliases",
		`UPDATE aveloxis_data.contributors c
		    SET cntrb_canonical = sub.alias_email
		   FROM (
		       SELECT cntrb_id, MIN(alias_email) AS alias_email
		         FROM aveloxis_data.contributors_aliases
		        WHERE COALESCE(alias_email, '') != ''
		        GROUP BY cntrb_id
		   ) sub
		  WHERE c.cntrb_id = sub.cntrb_id
		    AND COALESCE(c.cntrb_canonical, '') = ''
		    AND COALESCE(c.cntrb_deleted, 0) = 0`)

	runOnceStep(ctx, pg, logger, errs,
		"v0.25.6 backfill cmt_author_platform_username from cmt_ght_author_id",
		`UPDATE aveloxis_data.commits co
		    SET cmt_author_platform_username = c.gh_login
		   FROM aveloxis_data.contributors c
		  WHERE c.cntrb_id = co.cmt_ght_author_id
		    AND COALESCE(co.cmt_author_platform_username, '') = ''
		    AND COALESCE(c.gh_login, '') != ''
		    AND COALESCE(c.cntrb_deleted, 0) = 0`)

	execMigrationStep(ctx, pg, logger, errs,
		"v0.25.6 drop idx_contributors_cntrb_canonical (obsoleted by matview rewrite)",
		`DROP INDEX IF EXISTS aveloxis_data.idx_contributors_cntrb_canonical`)

	execMigrationStep(ctx, pg, logger, errs,
		"v0.25.6 drop idx_contributors_canonical_eq_email (obsoleted by matview rewrite)",
		`DROP INDEX IF EXISTS aveloxis_data.idx_contributors_canonical_eq_email`)

	// v0.26.4 — backfill the two SQL-derivable GraphQL parity columns.
	//
	// The GraphQL collection path never populated pr_diff_url or
	// meta_label (surfaced by the 2026-07-09 data-test column-fill
	// diff; dark on production too). The forward fix synthesizes both
	// at collection time, but incremental cycles are since-filtered —
	// only items UPDATED after the fix get re-upserted, so historical
	// rows would stay dark forever without this backfill. Both values
	// are pure derivations of data already in the DB (no API calls):
	// diff_url = html_url + ".diff"; meta_label = "owner:branch" from
	// the paired pull_request_repo row. The other two parity columns
	// (pr_cmt_node_id, issue_assignees.platform_node_id) need API
	// values and heal only via full re-collection.
	//
	// Idempotent: the COALESCE(col, '') = '' predicates stop matching
	// once filled.
	runOnceStep(ctx, pg, logger, errs,
		"v0.26.4 backfill pull_requests.pr_diff_url from pr_html_url",
		`UPDATE aveloxis_data.pull_requests
		 SET pr_diff_url = pr_html_url || '.diff'
		 WHERE COALESCE(pr_diff_url, '') = ''
		   AND COALESCE(pr_html_url, '') <> ''`)

	runOnceStep(ctx, pg, logger, errs,
		"v0.26.4 backfill pull_request_meta.meta_label from pull_request_repo",
		`UPDATE aveloxis_data.pull_request_meta m
		 SET meta_label = split_part(r.pr_repo_full_name, '/', 1) || ':' || m.meta_ref
		 FROM aveloxis_data.pull_request_repo r
		 WHERE r.pr_repo_meta_id = m.pr_meta_id
		   AND r.pr_repo_head_or_base = m.head_or_base
		   AND COALESCE(m.meta_label, '') = ''
		   AND COALESCE(m.meta_ref, '') <> ''
		   AND split_part(COALESCE(r.pr_repo_full_name, ''), '/', 1) <> ''`)

	// v0.25.8 — index on commits.cmt_ght_author_id.
	//
	// cmt_ght_author_id is a plain UUID column with no REFERENCES clause
	// in schema.sql, so it was invisible to the v0.22.6 FK-index audit
	// which queried pg_constraint for formal FK child columns. Every
	// index-building pass since v0.22.6 built on that list, leaving
	// this column unindexed on the 474M-row commits table.
	//
	// v0.25.6 switched the explorer_new_contributors commit branch to
	// join contributors ON c.cntrb_id = co.cmt_ght_author_id. Without
	// an index on the commits side, the planner seqscans 381 GB and
	// hash-aggregates ~434M rows before touching contributors — observed
	// as a 2+ day stalled rebuild on the larger production database (2026-06-02).
	//
	// Partial predicate mirrors the WHERE clause in the matview's commit
	// branch: only the ~92% of commit rows with a resolved author UUID
	// are included, keeping the index ~8% smaller than a full index.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_commits_cmt_ght_author_id",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_commits_cmt_ght_author_id
		 ON aveloxis_data.commits (cmt_ght_author_id)
		 WHERE cmt_ght_author_id IS NOT NULL`)

	// v0.27.7 — repo_labor becomes latest-snapshot-only (the house
	// history pattern: repo_info, repo_deps_scorecard,
	// repo_distribution). Pre-v0.27.7 every scc analysis run INSERTed
	// a full fresh per-file snapshot and NOTHING was ever rotated or
	// deleted — production reached 2.0M live rows / 29 GB, growing
	// unboundedly. Downstream consumers (explorer_repo_files /
	// explorer_repo_languages matviews, LaborInvestmentSnapshot's
	// COCOMO query) already filter to "latest scan per repo", so their
	// output is unchanged by rotation.
	//
	// Step 1: the history table. Belt-and-suspenders — schema.sql's
	// base DDL above already declares it; IF NOT EXISTS no-ops here.
	// LIKE INCLUDING ALL keeps the PK on repo_labor_id. Per the
	// v0.25.1 lesson a parent's natural-key UNIQUEs must not survive
	// into history — repo_labor has none (audited v0.27.7: only the
	// BIGSERIAL PK), so unlike the distribution history tables there
	// is no DROP CONSTRAINT companion. If a UNIQUE is ever added to
	// repo_labor, drop its inherited copy here by its auto-generated
	// (63-char-truncated) name with IF EXISTS.
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.7 create repo_labor_history (latest-snapshot-only pattern for repo_labor)",
		`CREATE TABLE IF NOT EXISTS aveloxis_data.repo_labor_history (
		    LIKE aveloxis_data.repo_labor INCLUDING ALL
		)`)
}

// autovacuumInsertTables are the insert-heavy tables given a lower
// autovacuum insert threshold (v0.29.77).
var autovacuumInsertTables = []string{"commits", "issues", "pull_requests", "pull_request_reviews", "messages"}

// autovacuumInsertFactorSQL is the statement for the i-th of them.
func autovacuumInsertFactorSQL(i int) string {
	tbl := autovacuumInsertTables[i]
	return `ALTER TABLE aveloxis_data.` + tbl + ` SET (autovacuum_vacuum_insert_scale_factor = 0.01)`
}

// migrateStage10RecentReleases — repo_labor history, msg-ref metadata, lockfiles, v0.27.x steps.
// Split from the former 1,570-line RunMigrations (v0.27.42, summary/18
// Phase 4); step ORDER across stages is load-bearing and unchanged.
func migrateStage10RecentReleases(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// Step 2: one-shot rotation of every NON-latest snapshot into
	// history, batched by KEYSET WINDOWS over the repo_labor_id PK
	// (v0.26.6 lesson — never LIMIT-rescan loops, never per-batch
	// DISTINCT-ON global sorts). Idempotent: after the first pass only
	// latest cohorts remain and the movable predicate matches nothing.
	// NULL rl_analysis_date rows rotate as "oldest" whenever the repo
	// has any dated snapshot; all-NULL repos keep their rows (see
	// repo_labor_history.go for the full rule + rationale). Must run
	// AFTER the v0.25.5 idx_repo_labor_repo_id_analysis_date build
	// above — the per-row latest-cohort check is a correlated MAX
	// served by that index. Forward-path rotation happens in
	// ReplaceRepoLaborSnapshot from here on.
	//
	// Disk note for operators: moving ~90% of a 29 GB table leaves
	// dead tuples behind — plain VACUUM won't return the space to the
	// OS; use pg_repack or VACUUM FULL on aveloxis_data.repo_labor in
	// a maintenance window (docs/architecture/analysis.md).
	// Ledgered (v0.28.4): 2,829 no-op windows per re-run on a production fleet.
	runOnce(ctx, pg, logger, errs,
		"v0.27.7 rotate non-latest repo_labor snapshots to repo_labor_history",
		func(errs *[]error) {
			migrateRepoLaborSnapshotsToHistory(ctx, pg, logger, errs)
		})

	// v0.27.18 — natural-key backstop for repo_labor (the W3/v0.27.7
	// follow-up). Post-rotation the table holds one snapshot per repo,
	// so (repo_id, rl_analysis_date, file_path) is the natural key;
	// the unique makes any future writer that bypasses
	// ReplaceRepoLaborSnapshot fail LOUDLY instead of silently
	// re-growing the table. Warn-only: created only when zero dup
	// groups exist (the commits-dedup / uq_repos_repo_git_ci
	// precedent), NOT in schema.sql. All-NULL-date repos keep multiple
	// cohorts by design — NULLs are distinct in unique indexes, so
	// they pass. The history table deliberately stays unique-free
	// (TestRepoLaborHistoryHasNoNaturalKeyUniques pins that).
	ensureRepoLaborNaturalKeyUnique(ctx, pg, logger)

	// v0.27.15 — message-bridge metadata repairs: dedup
	// pull_request_review_message_ref (its bare ON CONFLICT had no
	// unique arbiter — 5.26M duplicate rows on production), create
	// uq_pr_review_msg_ref AFTER the dedup, backfill data_source on
	// all three bridges from the messages rows they point at, and
	// backfill inline review comments (with full line metadata) from
	// review_comments. All from in-database data — zero API calls.
	// See msg_ref_metadata.go.
	// Ledgered (v0.28.4): the dedup's ROW_NUMBER() pass alone scans
	// the 10.5M-row bridge table every re-run; the data_source +
	// inline-comment keyset walks measured ~37-45 min on a production fleet.
	runOnce(ctx, pg, logger, errs,
		"v0.27.15 msg_ref bridge repairs (dedup + data_source + inline-comment backfills)",
		func(errs *[]error) {
			ensureMsgRefMetadata(ctx, pg, logger, errs)
		})
	// v0.29.0 C1: close the permanently-open synthetic Jira issues
	// from the Resolved/Closed/Reopened notifications already in
	// email_message (485,892 open synthetics vs 358,384 Resolved
	// notifications on the aveloxis DB; the parsed action was captured
	// and discarded until this release). Keyset-windowed, event-time
	// guarded, synthetic-gated. Pure SQL — ledger-scoped.
	runOnce(ctx, pg, logger, errs,
		"v0.29.0 backfill synthetic Jira issue state from notification subjects",
		func(errs *[]error) {
			if err := pg.BackfillSyntheticJiraState(ctx, logger); err != nil {
				*errs = append(*errs, err)
			}
		})

	// v0.29.0 C1-pre: repair the automation-phantom identity
	// fabrication (2026-08-31 find): the pre-guard sender-resolve
	// ticker minted email-only contributor rows for relay addresses
	// (jira@apache.org, gitbox@, a list address) and 83,746 messages
	// were attributed to the jira@ phantom on the aveloxis DB.
	// Soft-deletes the phantoms, drops their aliases, NULLs their
	// attributions. Pure SQL, bounded, idempotent — ledger-scoped.
	runOnce(ctx, pg, logger, errs,
		"v0.29.0 heal automation-phantom contributors (relay identity fabrication)",
		func(errs *[]error) {
			if err := pg.HealAutomationPhantomContributors(ctx); err != nil {
				*errs = append(*errs, err)
			}
		})

	// Part G layer-3 find (2026-09-01): the pre-fix drain pools were
	// system-blind — the lore processor (projectionClean=false) drained
	// 90-92% of apache lists' staged rows, stamping ml_system wrong and
	// skipping ALL Layer-2 projection. Restamp + reset those rows to the
	// pending sentinel so `aveloxis backfill-mailing-list-projection`
	// re-runs the keyed + thread passes over exactly that cohort (the
	// operator step is documented in upgrading.md). Keyset-windowed
	// (13M rows on the mailing-list deployment); ledgered — one-shot.
	runOnce(ctx, pg, logger, errs,
		"v0.29.0 heal cross-system mis-drained mailing-list rows",
		func(errs *[]error) {
			if err := pg.HealMisdrainedMailingListRows(ctx, logger); err != nil {
				*errs = append(*errs, err)
			}
		})

	// The uq_pr_review_msg_ref arbiter stays LIVE-healed regardless of
	// the ledger (the plan's "CIC builds are never ledgered" rule): a
	// hand-dropped unique must come back on the next explicit migrate.
	// Redundant with the build inside ensureMsgRefMetadata on the
	// first run — IF NOT EXISTS makes this a catalog no-op then and on
	// every healthy later run; execCreateIndexConcurrently's
	// INVALID-recovery re-checks each time. If duplicates re-enter
	// while the index is dropped, this build fails LOUDLY into the
	// collector and the operator replays the ledgered dedup
	// (DELETE its migration_ledger row, then migrate).
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "uq_pr_review_msg_ref",
		`CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_pr_review_msg_ref
		 ON aveloxis_data.pull_request_review_message_ref (pr_review_id, msg_id)`)

	// v0.28.15 — index every repo_groups FK child BEFORE the v0.27.17
	// consolidation deletes loser groups: each deleted group fires a
	// deferred FK check per child, and an unindexed 12 GB email_message
	// made that a 5.3 s seq scan × 873 losers on the 2026-08-26 `aveloxis`
	// DB upgrade. Migration-owned CONCURRENTLY (SR-2); see
	// repo_group_fk_indexes.go.
	ensureRepoGroupFKIndexes(ctx, pg, logger, errs)

	// v0.28.16 (Copilot round on PR #191, verified): the index step above
	// only RECORDS a failed CONCURRENTLY build — on its own it would let the
	// consolidation below run its loser DELETE unindexed anyway, the exact
	// multi-hour grind the indexes exist to prevent (the decorative-gate
	// class, v0.27.107). So readiness GATES the consolidation: every
	// repo_groups FK-child index must exist and be valid. Skipping is safe —
	// the consolidation is idempotent and runs on the next migrate once the
	// index builds — and the skip is itself an error so the migrate still
	// fails closed (v0.19.4). A probe ERROR is not "ready" (SR-5).
	if pending, perr := listDedupPending(ctx, pg.pool); perr != nil {
		*errs = append(*errs, fmt.Errorf("v0.27.17 repo_groups consolidation skipped: %w", perr))
		logger.Warn("repo_groups consolidation skipped — duplicate list partition probe failed", "error", perr)
	} else if pending > 0 {
		// v0.28.18: a duplicate (group, list) partition the stage-2 dedup
		// left (skipped because a serve is connected, or a failed step) is
		// exactly the row the plain repo_groups_list_serve repoint below
		// would collide on (23505 on idx_rgls_group_email) — and the loser
		// group's DELETE then fails its deferred FK.
		*errs = append(*errs, fmt.Errorf("v0.27.17 repo_groups consolidation skipped: %d duplicate (group, list) partitions still present — either the list dedup skipped them because another aveloxis-serve is connected (see the WARN above; rerun `aveloxis migrate --skip-views` with serve stopped) or a list-dedup step failed (its error is above)", pending))
		logger.Warn("repo_groups consolidation skipped — duplicate list partitions pending", "partitions", pending)
	} else if ready, perr := repoGroupFKIndexesReady(ctx, pg); perr != nil {
		*errs = append(*errs, fmt.Errorf("repo_groups FK-child index readiness probe: %w", perr))
		logger.Warn("skipping v0.27.17 repo_groups consolidation — could not verify the FK-child indexes", "error", perr)
	} else if !ready {
		*errs = append(*errs, fmt.Errorf("v0.27.17 repo_groups consolidation skipped: a repo_groups FK-child index is missing or INVALID (see the index build error above); it runs on the next migrate once the index builds"))
		logger.Warn("skipping v0.27.17 repo_groups consolidation — a repo_groups FK-child index is missing or INVALID; the consolidation runs on the next migrate once it builds")
	} else {
		consolidateRepoGroups(ctx, pg, logger, errs)
	}

	// v0.27.11 — vulnerability version-resolution accuracy. Every
	// finding carries the raw manifest requirement and how the scanned
	// version was chosen ('locked'/'exact'/'bounded-range'/
	// 'range-floor'/'unpinned'). Pre-v0.27.11 rows keep the empty string and heal on
	// the repo's next scan — deliberately NO backfill: the
	// classification must come from the current manifest, which only a
	// scan can read.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "declared_requirement", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "version_resolution", "TEXT DEFAULT ''")

	// v0.27.21 (Phase C1): direct/transitive classification on findings
	// and on lockfile resolutions, plus the incident-response index
	// ("who has package X@V anywhere in their tree").
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "dependency_kind", "TEXT NOT NULL DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "dependency_scope", "TEXT NOT NULL DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_lockfile_packages", "direct", "BOOLEAN NOT NULL DEFAULT TRUE")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_lockfile_packages", "dependency_scope", "TEXT NOT NULL DEFAULT ''")
	// v0.29.59 (worklist 46): the purl namespace a lockfile supplies (a
	// SwiftPM pin's host/owner). Rows written before it carry '' and mint
	// no purl until the repository's next analysis rewrites them.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_lockfile_packages", "purl_namespace", "TEXT NOT NULL DEFAULT ''")
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_lockfile_packages_pkg", `
		CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_lockfile_packages_pkg
		ON aveloxis_data.repo_lockfile_packages (ecosystem, package_name, resolved_version)`)

	// v0.27.11 — lockfile inventory + direct-dep resolutions. When a
	// repo commits a lockfile, the resolved version of each direct
	// dependency is KNOWN — the vulnerability scan uses that version
	// instead of the range floor. Snapshot-replaced per analysis run;
	// no history tables by design. requirements.txt is NEVER a
	// lockfile (operator ruling).
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.11 create repo_lockfiles",
		`CREATE TABLE IF NOT EXISTS aveloxis_data.repo_lockfiles (
			lockfile_id      BIGSERIAL PRIMARY KEY,
			repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id)
			                   ON UPDATE CASCADE ON DELETE RESTRICT
			                   DEFERRABLE INITIALLY DEFERRED,
			ecosystem        TEXT NOT NULL,
			lockfile_path    TEXT NOT NULL,
			lockfile_kind    TEXT NOT NULL,
			entry_count      INTEGER DEFAULT 0,
			direct_count     INTEGER DEFAULT 0,
			tool_source      TEXT DEFAULT 'aveloxis',
			tool_version     TEXT DEFAULT '',
			data_source      TEXT DEFAULT '',
			data_collection_date TIMESTAMPTZ DEFAULT NOW(),
			UNIQUE (repo_id, lockfile_path)
		)`)
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.11 index repo_lockfiles by repo",
		`CREATE INDEX IF NOT EXISTS idx_repo_lockfiles_repo_id
			ON aveloxis_data.repo_lockfiles (repo_id)`)
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.11 create repo_lockfile_packages",
		`CREATE TABLE IF NOT EXISTS aveloxis_data.repo_lockfile_packages (
			lockfile_pkg_id  BIGSERIAL PRIMARY KEY,
			repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id)
			                   ON UPDATE CASCADE ON DELETE RESTRICT
			                   DEFERRABLE INITIALLY DEFERRED,
			ecosystem        TEXT NOT NULL,
			package_name     TEXT NOT NULL,
			resolved_version TEXT NOT NULL,
			lockfile_path    TEXT NOT NULL,
			tool_source      TEXT DEFAULT 'aveloxis',
			tool_version     TEXT DEFAULT '',
			data_source      TEXT DEFAULT '',
			data_collection_date TIMESTAMPTZ DEFAULT NOW(),
			UNIQUE (repo_id, lockfile_path, package_name, resolved_version)
		)`)
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.11 index repo_lockfile_packages by repo",
		`CREATE INDEX IF NOT EXISTS idx_repo_lockfile_packages_repo_id
			ON aveloxis_data.repo_lockfile_packages (repo_id)`)

	// v0.27.133 (C2): lockfile dependency edges — parent-chain
	// attribution's substrate. Same DDL as schema.sql so existing
	// fleets pick the table up on migrate (the v0.27.63 twin pattern).
	// Born empty everywhere; the plain index builds on an empty table.
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.133 create repo_lockfile_edges",
		`CREATE TABLE IF NOT EXISTS aveloxis_data.repo_lockfile_edges (
			lockfile_edge_id BIGSERIAL PRIMARY KEY,
			repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id)
			                   ON UPDATE CASCADE ON DELETE RESTRICT
			                   DEFERRABLE INITIALLY DEFERRED,
			ecosystem        TEXT NOT NULL,
			lockfile_path    TEXT NOT NULL,
			parent_name      TEXT NOT NULL,
			parent_version   TEXT NOT NULL DEFAULT '',
			child_name       TEXT NOT NULL,
			child_constraint TEXT NOT NULL DEFAULT '',
			tool_source      TEXT DEFAULT 'aveloxis',
			tool_version     TEXT DEFAULT '',
			data_source      TEXT DEFAULT '',
			data_collection_date TIMESTAMPTZ DEFAULT NOW(),
			UNIQUE (repo_id, lockfile_path, parent_name, parent_version, child_name)
		)`)
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.133 index repo_lockfile_edges by repo",
		`CREATE INDEX IF NOT EXISTS idx_repo_lockfile_edges_repo_id
			ON aveloxis_data.repo_lockfile_edges (repo_id)`)

	// v0.27.50: reconcile repos.repo_archived with the forge's actual
	// archived status. The GraphQL isArchived bit reaches
	// repo_info.status ('Archived') but was NEVER propagated to the
	// repos.repo_archived boolean — only prelim's dead-repo (404) path
	// set it, so ~17,665 forge-archived-but-alive repos had the flag
	// FALSE. Backfill from the latest repo_info snapshot per repo.
	// Idempotent (IS DISTINCT FROM). Effect: archived repos are now
	// excluded from scancode + distribution claims (read-only source
	// can't change — correct); main collection + matviews + all
	// analytics are unaffected (DequeueNext and the matviews do not
	// filter repo_archived). Going forward, staged Phase 0's
	// UpdateRepoMetadata keeps the flag current in both directions.
	// 0.29.140: a gone-stamped row is left alone — SidelineRepo set its
	// flag, and its snapshot predates its disappearance, so this step
	// un-archived 426 gone repositories on a production fleet (2026-11-05) into the
	// stranded class (non-archived, no queue row) at every deploy; the 469
	// "stranded" repositories reconcile-repos then walked.
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.50 reconcile repo_archived from forge status",
		`UPDATE aveloxis_data.repos r
		 SET repo_archived = (latest.status = 'Archived')
		 FROM (
		     SELECT DISTINCT ON (repo_id) repo_id, status
		     FROM aveloxis_data.repo_info
		     ORDER BY repo_id, data_collection_date DESC NULLS LAST, repo_info_id DESC
		 ) latest
		 WHERE r.repo_id = latest.repo_id
		   AND r.repo_gone_at IS NULL
		   AND COALESCE(r.repo_archived, FALSE) IS DISTINCT FROM (latest.status = 'Archived')`)

	// v0.27.51: dependency_scope stores the WORD 'runtime' instead of
	// the empty string (operator decision — the empty string was uninterpretable for direct table
	// readers). Backfill every empty-scope direct/transitive finding:
	// under the presentation contract the empty string already READ as runtime
	// everywhere (IsRuntimeScope), so this is a spelling change, not a
	// semantic one — and it is SELF-CORRECTING for legacy rows whose
	// dep is really non-runtime: the upsert refreshes scope
	// unconditionally on each repo's next scan, overwriting the
	// backfilled 'runtime' with the fine value. kind='self' rows
	// deliberately stay the empty string — scope vocabulary does not apply to a
	// project's own advisories. Idempotent by predicate.
	// v0.29.71: ledgered. It scanned the whole table on every migrate
	// (7–61 s on a production fleet) because the rule lived in the callers; the store now
	// applies it on every write (storedFindingScope), so no empty-scope row can
	// reappear and one run is enough.
	runOnceStep(ctx, pg, logger, errs,
		"v0.27.51 backfill dependency_scope '' -> 'runtime' on dependency findings",
		`UPDATE aveloxis_data.repo_deps_vulnerabilities
		 SET dependency_scope = 'runtime'
		 WHERE COALESCE(dependency_scope, '') = ''
		   AND COALESCE(dependency_kind, '') <> 'self'`)

	// v0.27.54: email/canonical lookup indexes for the mailing-list
	// identity chain (sender-resolve candidates NOT EXISTS,
	// ResolveContributorIDByEmail join, CreateEmailOnlyContributor
	// probe). Without them the OR-equality anti-join seq-scanned the
	// 9.4 GB contributors heap per outer row — 30-50 min hourly on 5
	// backends (2026-07-29). The v0.25.6 "no reader" rationale for
	// dropping the canonical index was obsoleted by v0.25.7+'s
	// mailing-list readers — do not re-drop these in a future index
	// audit. NEW names because the v0.25.6 DROP steps above still run
	// on every migrate; reusing the dropped names would rebuild each
	// run. NON-partial because the probes are join variables, which
	// cannot prove a partial predicate at plan time.
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_contributors_email_lookup",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_email_lookup
		 ON aveloxis_data.contributors (cntrb_email)`)
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_contributors_canonical_lookup",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_canonical_lookup
		 ON aveloxis_data.contributors (cntrb_canonical)`)

	// v0.29.71 (O11, operator go-ahead 2026-09-30; measured on a production fleet,
	// summary/43 §2 item 9): the API's per-repository windowed reads. The
	// top-contributors messages arm read every message row of a repository
	// to keep the window's (pytorch: 1.24M rows for 347k, 788k buffers), the
	// reviews arm likewise (549k for 224k); INCLUDE (cntrb_id) makes both
	// index-only. The weekly merged/closed series read every PR/issue row of
	// the repository; the partial indexes hold only merged/closed rows.
	// Fleet-scale tables: CONCURRENTLY, migration-only (SR-2); new names
	// (SR-4). Sizes on a production fleet: messages 143M rows (~5-6 GB), reviews 49M
	// (~2 GB), the two partials under 1 GB each.
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_messages_repo_ts_cntrb",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_messages_repo_ts_cntrb
		 ON aveloxis_data.messages (repo_id, msg_timestamp) INCLUDE (cntrb_id)`)
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_pr_reviews_repo_submitted_cntrb",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pr_reviews_repo_submitted_cntrb
		 ON aveloxis_data.pull_request_reviews (repo_id, submitted_at) INCLUDE (cntrb_id)`)
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_pull_requests_repo_merged",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pull_requests_repo_merged
		 ON aveloxis_data.pull_requests (repo_id, merged_at) WHERE merged_at IS NOT NULL`)
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_issues_repo_closed",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_issues_repo_closed
		 ON aveloxis_data.issues (repo_id, closed_at) WHERE closed_at IS NOT NULL`)

	// v0.29.77: an index-only scan is only as good as the visibility map,
	// and these tables are insert-mostly, so the default insert trigger
	// (20% growth) leaves the newest pages — exactly the ones a freshly
	// collected repository's rows sit in — unmarked for months (a production fleet
	// 2026-10-07: messages 48% of pages all-visible, issues 50%, PRs 66%,
	// reviews 81%, commits 89%; the covering reviews/messages indexes
	// fetched 1.99M of 1.85M rows from the heap). The factor is derived
	// from the largest single collection — one repository inserts up to
	// about 2M message rows, 1.4% of the table — so the map is refreshed
	// about once per such collection. Idempotent; a storage parameter
	// survives dumps and restores. The ladder runs one manual VACUUM per
	// table to catch up.
	for i, tbl := range autovacuumInsertTables {
		execMigrationStep(ctx, pg, logger, errs, "v0.29.77 autovacuum insert factor "+tbl,
			autovacuumInsertFactorSQL(i))
	}

	// v0.27.57: GitHub contribution-activity classification columns
	// (GraphQL contributionsCollection — distinguishes publicly-active
	// / privately-active-disclosed / dormant / no-observable-activity
	// for contributors whose REST events feed is empty). GITHUB-ONLY;
	// GitLab has no restrictedContributionsCount equivalent. The
	// claim index is declared ASC NULLS FIRST per the v0.27.8 breadth
	// lesson.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.contributors", "gh_public_contribs_year", "INTEGER")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.contributors", "gh_restricted_contribs_year", "INTEGER")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.contributors", "gh_last_contribution_year", "INTEGER")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.contributors", "gh_activity_class", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.contributors", "gh_activity_checked_at", "TIMESTAMPTZ")
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_contributors_activity_checked",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_activity_checked
		 ON aveloxis_data.contributors (gh_activity_checked_at ASC NULLS FIRST)`)

	// v0.27.79: re-null the activity-check stamps from the 2026-07-30/31
	// RESOURCE_LIMITS_EXCEEDED incident. GitHub answered every
	// 100-alias contributionsCollection batch with per-path resource-
	// limit errors + null nodes; the per-path tolerance turned that into
	// an empty-but-successful fetch and 216,000 contributors were
	// durably stamped "checked, no data" without a single classification
	// landing. Re-nulling puts them back at the head of the claim queue
	// (NULLS FIRST) for the fixed 25-alias fetcher. Self-disabling via
	// the time bound: post-fix stamps are all after 2026-08-03, so
	// legitimately-dataless rows (deleted users, mark-only) stamped by
	// the fixed code never match. Broken-era deleted users get exactly
	// one harmless re-check.
	// Code-review round 2026-09-06 (finding 5/6 historical cohort): every
	// pre-fix merge left the loser's OWN alias rows pointing at the
	// soft-deleted cntrb_id — dead-owned aliases that resolve nothing
	// (the resolver's alias arm filters to active owners) while blocking
	// re-creation. Forward fixes repoint inside each merge tx; these two
	// ledgered steps heal what already accumulated. Step 1 reassigns a
	// dead-owned alias to the ONE active contributor whose
	// cntrb_email/canonical matches the alias_email (SR-6: ambiguous
	// stays — the sender-resolve ticker handles those). Step 2 must run
	// AFTER step 1: it re-opens the TERMINAL resolved=TRUE stamp for
	// senders whose alias is STILL dead-owned and who have no active
	// email-match — without it the round-29 candidate-pool fix can never
	// reach them (the resolved filter runs before the alias anti-join).
	runOnceStep(ctx, pg, logger, errs,
		"v0.29.2 reassign dead-owned contributor aliases to their unambiguous active match",
		`UPDATE aveloxis_data.contributors_aliases a
		 SET cntrb_id = m.active_id, data_collection_date = NOW()
		 FROM (
		     SELECT a2.alias_email,
		            (array_agg(DISTINCT c.cntrb_id))[1] AS active_id
		     FROM aveloxis_data.contributors_aliases a2
		     JOIN aveloxis_data.contributors dead ON dead.cntrb_id = a2.cntrb_id
		         AND COALESCE(dead.cntrb_deleted, 0) <> 0
		     JOIN aveloxis_data.contributors c
		         ON (c.cntrb_email = a2.alias_email OR c.cntrb_canonical = a2.alias_email)
		        AND COALESCE(c.cntrb_deleted, 0) = 0
		     GROUP BY a2.alias_email
		     HAVING count(DISTINCT c.cntrb_id) = 1
		 ) m
		 WHERE a.alias_email = m.alias_email`)
	runOnceStep(ctx, pg, logger, errs,
		"v0.29.2 re-open terminal sender-resolve stamps stranded behind dead-owned aliases",
		`UPDATE aveloxis_ops.mailing_list_sender_resolve r
		 SET resolved = FALSE
		 WHERE r.resolved = TRUE
		   AND EXISTS (
		       SELECT 1 FROM aveloxis_data.contributors_aliases a
		       JOIN aveloxis_data.contributors dead ON dead.cntrb_id = a.cntrb_id
		       WHERE a.alias_email = r.sender_email
		         AND COALESCE(dead.cntrb_deleted, 0) <> 0)
		   AND NOT EXISTS (
		       SELECT 1 FROM aveloxis_data.contributors c
		       WHERE (c.cntrb_email = r.sender_email OR c.cntrb_canonical = r.sender_email)
		         AND COALESCE(c.cntrb_deleted, 0) = 0)`)

	runOnceStep(ctx, pg, logger, errs,
		"v0.27.79 re-null activity-check stamps from the resource-limits incident",
		`UPDATE aveloxis_data.contributors
		 SET gh_activity_checked_at = NULL
		 WHERE gh_activity_checked_at IS NOT NULL
		   AND gh_activity_checked_at < TIMESTAMPTZ '2026-08-03 00:00:00+00'
		   AND COALESCE(gh_activity_class, '') = ''
		   AND COALESCE(gh_public_contribs_year, 0) = 0
		   AND COALESCE(gh_restricted_contribs_year, 0) = 0
		   AND COALESCE(gh_last_contribution_year, 0) = 0`)

	// v0.27.58: daily contributor activity history (see schema.sql for
	// the design rationale — TEXT repo names on purpose, no repos FK).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.contributors", "gh_history_backfilled_at", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.contributors", "gh_history_failed_at", "TIMESTAMPTZ")
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.58 create contributor_activity_days",
		`CREATE TABLE IF NOT EXISTS aveloxis_data.contributor_activity_days (
			activity_day_id BIGSERIAL PRIMARY KEY,
			cntrb_id        UUID NOT NULL REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
			day             DATE NOT NULL,
			repo_full_name  TEXT NOT NULL,
			commit_count    INTEGER NOT NULL DEFAULT 0,
			issue_count     INTEGER NOT NULL DEFAULT 0,
			pr_count        INTEGER NOT NULL DEFAULT 0,
			review_count    INTEGER NOT NULL DEFAULT 0,
			fetched_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (cntrb_id, day, repo_full_name)
		)`)
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.58 create contributor_activity_day_totals",
		`CREATE TABLE IF NOT EXISTS aveloxis_data.contributor_activity_day_totals (
			activity_total_id   BIGSERIAL PRIMARY KEY,
			cntrb_id            UUID NOT NULL REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
			day                 DATE NOT NULL,
			total_contributions INTEGER NOT NULL DEFAULT 0,
			fetched_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
			UNIQUE (cntrb_id, day)
		)`)
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_contributors_history_backfilled",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_history_backfilled
		 ON aveloxis_data.contributors (gh_history_backfilled_at ASC NULLS FIRST)`)

	// v0.27.60: stable fleet-entry timestamp for the new-repositories
	// feeds. ORDER IS LOAD-BEARING: (1) bare column add — a STABLE
	// DEFAULT at add-time would stamp every legacy row with the
	// migration timestamp via attmissingval; (2) backfill legacy rows
	// from data_collection_date (an HONEST last-touch approximation —
	// collection_queue has no created-at to do better; feeds are noisy
	// for one window post-deploy, which is why this ships ahead of the
	// endpoint); (3) only then the NOW() default for future inserts.
	// added_at is deliberately absent from UpsertRepo's DO UPDATE SET
	// (insert-only contract, pinned).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "added_at", "TIMESTAMPTZ")
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.60 backfill repos.added_at from data_collection_date (last-touch approximation)",
		`UPDATE aveloxis_data.repos
		 SET added_at = COALESCE(data_collection_date, created_at, NOW())
		 WHERE added_at IS NULL`)
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.60 default repos.added_at to NOW() for future inserts",
		`ALTER TABLE aveloxis_data.repos ALTER COLUMN added_at SET DEFAULT NOW()`)
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_repos_added_at",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repos_added_at
		 ON aveloxis_data.repos (added_at DESC)`)

	// v0.27.67: msg_id probe index for heal-messages (live diagnosis
	// 2026-08-01: GetMessageHealBatch's review-side LATERAL filter-
	// scanned the 30.5M-entry uq_pr_review_msg_ref per worklist row —
	// 1.67s/probe × 546K pending ≈ 10.5 days for one batch SELECT).
	// CONCURRENTLY: the production table is 41 GB and a blocking
	// build would stall the message writers. Operators can pre-create
	// by hand via scripts/create_message_heal_index.sql — this step
	// then no-ops via IF NOT EXISTS (the v0.27.54 pattern).
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_pull_request_review_message_ref_msg_id",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pull_request_review_message_ref_msg_id
		 ON aveloxis_data.pull_request_review_message_ref (msg_id)`)

	// v0.28.20: node_id probe indexes for GitHub-mirror mailing-list link
	// resolution. ResolveMirrorLinkByNodeID looks an issue/PR up by its
	// GraphQL node ID once per mirror message; the heal
	// (scripts/heal_mirror_links.sh) joins the whole mirror cohort against
	// the same columns. Neither column was indexed (2026-08-29 audit) — the
	// v0.27.54 class exactly: a probe column no write-path audit sees, free
	// until a reader arrives. Unindexed cost measured on `aveloxis`: the
	// heal's node_id join over 396,809 mirrors did not finish in 5 minutes;
	// indexed it returns in ~26s.
	//
	// NON-partial deliberately. A partial variant restricted to non-empty
	// node_id is unusable for the heal, whose probe is a JOIN variable the
	// planner cannot prove the predicate for (the v0.27.54 lesson, second
	// half). Do not "optimize" these to partial in a future audit.
	//
	// Migration-only (SR-2): NOT declared in schema.sql, because the base
	// DDL runs first and would block-build these on fleet-scale tables
	// (the larger production database: 23.0M pull_requests, 9.6M issues) during startup
	// migrate. Operators can pre-create by hand — the step then no-ops via
	// IF NOT EXISTS.
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_pull_requests_node_id",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pull_requests_node_id
		 ON aveloxis_data.pull_requests (node_id)`)
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "idx_issues_node_id",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_issues_node_id
		 ON aveloxis_data.issues (node_id)`)

	// v0.27.115 (2026-08-20 schema-drift audit remediation, operator
	// decisions on findings 3 + 4):
	//   - contributors_old: Augur-import residue — zero writers ever,
	//     zero readers, zero rows on production. Dropped from
	//     schema.sql and from existing installations.
	//   - the composite repo_labor_history index: an accidental
	//     LIKE-INCLUDING-ALL copy of the parent's (repo_id,
	//     rl_analysis_date DESC) index on fleets whose v0.27.7
	//     migration ran after v0.25.5 — 0 scans ever on production,
	//     1.2 GB of pure rotation write amplification. The plain
	//     repo_id copy is KEPT (188 measured scans — dedup-repos'
	//     hygiene delete) and owned by ensureRepoLaborHistoryIndex
	//     below (v0.27.123: MIGRATION-ONLY per the v0.27.98 rule —
	//     a schema.sql declaration would block-build it in base DDL
	//     on fleets lacking the copy). Dropped names are never
	//     re-created (the v0.25.6 rule).
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.115 drop contributors_old (Augur residue, operator-confirmed)",
		`DROP TABLE IF EXISTS aveloxis_data.contributors_old`)
	// v0.27.123 (Copilot round 15, suppressed): CONCURRENTLY — a plain
	// DROP INDEX takes ACCESS EXCLUSIVE on the 1.2 GB history table and
	// blocks rotation writers while this migration runs beside a live
	// serve. Single statement through pool.Exec = implicit transaction,
	// which DROP INDEX CONCURRENTLY permits.
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.115 drop unused composite index copy on repo_labor_history",
		`DROP INDEX CONCURRENTLY IF EXISTS aveloxis_data.repo_labor_history_repo_id_rl_analysis_date_idx`)
	ensureRepoLaborHistoryIndex(ctx, pg, logger, errs)

	// v0.27.63: collections (admin-curated groups-of-groups) — same
	// DDL as schema.sql so existing fleets pick the tables up on
	// migrate. Both idempotent via IF NOT EXISTS.
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.63 create aveloxis_ops.collections",
		`CREATE TABLE IF NOT EXISTS aveloxis_ops.collections (
		    collection_id BIGSERIAL PRIMARY KEY,
		    name          TEXT NOT NULL UNIQUE,
		    description   TEXT NOT NULL DEFAULT '',
		    position      INT NOT NULL DEFAULT 0,
		    created_by    INT REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED,
		    created_at    TIMESTAMPTZ DEFAULT NOW()
		)`)
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.63 create aveloxis_ops.collection_groups",
		`CREATE TABLE IF NOT EXISTS aveloxis_ops.collection_groups (
		    collection_id BIGINT NOT NULL REFERENCES aveloxis_ops.collections(collection_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
		    group_id      BIGINT NOT NULL REFERENCES aveloxis_ops.user_groups(group_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
		    position      INT NOT NULL DEFAULT 0,
		    PRIMARY KEY (collection_id, group_id)
		)`)

	// v0.27.70: per-user collection stars.
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.70 create aveloxis_ops.user_collection_stars",
		`CREATE TABLE IF NOT EXISTS aveloxis_ops.user_collection_stars (
		    user_id       INT NOT NULL REFERENCES aveloxis_ops.users(user_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
		    collection_id BIGINT NOT NULL REFERENCES aveloxis_ops.collections(collection_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
		    starred_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
		    PRIMARY KEY (user_id, collection_id)
		)`)

	// 0.29.140: the gone history (repo_gone.go). The table itself is
	// schema.sql's (born empty on every fleet); this opens an episode for
	// every repository stamped gone before the history existed, starting at
	// the row's own stamp, status unknown (0), source 'backfill-0.29.140'
	// (GoneSourceBackfill) — once, idempotent by the NOT EXISTS.
	runOnceStep(ctx, pg, logger, errs,
		"v0.29.140 open a gone episode for every gone-stamped repository",
		`INSERT INTO aveloxis_data.repo_gone_history (repo_id, gone_at, gone_status, gone_source)
		 SELECT r.repo_id, r.repo_gone_at, 0, 'backfill-0.29.140'
		 FROM aveloxis_data.repos r
		 WHERE r.repo_gone_at IS NOT NULL
		   AND NOT EXISTS (SELECT 1 FROM aveloxis_data.repo_gone_history h
		                   WHERE h.repo_id = r.repo_id AND h.restored_at IS NULL)`)

	// 0.29.140 (Copilot PR #252, second and third reviews): the listing's
	// visibility travels with a recorded forge-ID change, so an adoption
	// resurrects a gone-stamped repository only for a re-creation KNOWN to be
	// public; rows recorded before the column stay NULL (unknown) until a
	// scan observes them again — unknown is not proof (repo_forge_id_changes.go).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_forge_id_changes", "observed_private", "BOOLEAN")

	// 0.29.140 (Copilot PR #252; commit_daily.go restoreEarlierErasInTx): a
	// repository adopted before this release had its earlier era trimmed
	// from the daily table — the buckets before the boundary day (the newest
	// adopted change's forge creation day, else its first observation) come
	// back from the append-only commits table, raise-only: a missing bucket is
	// inserted and one a walk lowered is raised (fifteenth review). The
	// fold is commitDailyFoldColumnsSQL's, literal here for the step-order
	// analyzer. The boundary DAY is refolded from the commits table for the
	// authors with a commit before the exact era start (Copilot PR #252,
	// twelfth review; commit_daily.go refoldEarlierEraSQL), a HAVING bool_or
	// over the author's boundary-day group, never a correlated read of
	// commits (the evaluation of 2026-11-08: 88 s on a 2-million-row copy as
	// an EXISTS, 0.3 s here; TestTheEraFoldsReadCommitsOncePerArm). Once;
	// idempotent (both arms only raise a bucket: a walk that lowered an earlier bucket before 0.29.140 is repaired, fifteenth review). The charts change for every
	// repository a bucket came back for, so the same statement stamps their
	// cache state (data_changed_at, as the adoption's own restore does —
	// Copilot PR #252, seventh review: a cached chart answer from before
	// the migrate stayed valid otherwise) and only theirs.
	runOnceStep(ctx, pg, logger, errs,
		"v0.29.140 restore the earlier era's daily buckets of adopted forge-ID changes",
		`WITH eras AS (
		 SELECT c.repo_id, MAX(COALESCE(c.forge_created_at, c.first_observed_at)) AS era_start
		   FROM aveloxis_data.repo_forge_id_changes c
		  WHERE c.adopted_at IS NOT NULL
		  GROUP BY c.repo_id),
		 restored AS (
		 INSERT INTO aveloxis_data.repo_commit_daily (repo_id, day, author_email, commits, cntrb_id)
		 SELECT co.repo_id, (co.cmt_author_timestamp AT TIME ZONE 'UTC')::date, co.cmt_author_email,
		        COUNT(DISTINCT co.cmt_commit_hash),
		        CASE WHEN COUNT(DISTINCT co.cmt_ght_author_id) = 1 THEN MIN(co.cmt_ght_author_id::text)::uuid END
		 FROM aveloxis_data.commits co
		 JOIN eras b ON b.repo_id = co.repo_id
		 WHERE co.cmt_author_timestamp IS NOT NULL
		   AND (co.cmt_author_timestamp AT TIME ZONE 'UTC')::date < (b.era_start AT TIME ZONE 'UTC')::date
		 GROUP BY 1, 2, 3
		 ON CONFLICT (repo_id, day, author_email) DO UPDATE
		 SET commits = EXCLUDED.commits, cntrb_id = EXCLUDED.cntrb_id, computed_at = NOW()
		 WHERE EXCLUDED.commits > repo_commit_daily.commits
		 RETURNING repo_id),
		 refolded AS (
		 INSERT INTO aveloxis_data.repo_commit_daily (repo_id, day, author_email, commits, cntrb_id)
		 SELECT co.repo_id, (co.cmt_author_timestamp AT TIME ZONE 'UTC')::date, co.cmt_author_email,
		        COUNT(DISTINCT co.cmt_commit_hash),
		        CASE WHEN COUNT(DISTINCT co.cmt_ght_author_id) = 1 THEN MIN(co.cmt_ght_author_id::text)::uuid END
		 FROM aveloxis_data.commits co
		 JOIN eras b ON b.repo_id = co.repo_id
		 WHERE co.cmt_author_timestamp IS NOT NULL
		   AND (co.cmt_author_timestamp AT TIME ZONE 'UTC')::date = (b.era_start AT TIME ZONE 'UTC')::date
		 GROUP BY 1, 2, 3
		 HAVING bool_or(co.cmt_author_timestamp < b.era_start)
		 ON CONFLICT (repo_id, day, author_email) DO UPDATE
		 SET commits = EXCLUDED.commits, cntrb_id = EXCLUDED.cntrb_id, computed_at = NOW()
		 WHERE EXCLUDED.commits > repo_commit_daily.commits
		 RETURNING repo_id)
		 UPDATE aveloxis_data.repos SET data_changed_at = NOW()
		  WHERE repo_id IN (SELECT repo_id FROM restored UNION SELECT repo_id FROM refolded)`)

	// 0.29.141 (aveloxis-cve's request): its author resolution matches a
	// commit's e-mail case-insensitively, lower(<column>) = $email, against
	// these three tables, and nothing indexed the expressions —
	// idx_contributors_email_lookup (above) is on the plain column, so is
	// alias_email's UNIQUE, and contributor_identities.email had no index —
	// so each call (one per 5,000-commit sync batch) read all three in full.
	// aveloxis-cve may not create objects in Aveloxis's schemas. The
	// expressions are exactly lower(<column>): the planner matches an
	// expression index only when the predicate's expression is identical (no
	// trim(), no COLLATE, no partial WHERE). Non-unique, so no dedup first
	// (SR-1); fleet-scale tables, so migration-only CONCURRENTLY (SR-2); new
	// names (SR-4).
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_contributors_email_lower",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_email_lower
		 ON aveloxis_data.contributors (lower(cntrb_email))`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_contributors_aliases_email_lower",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_aliases_email_lower
		 ON aveloxis_data.contributors_aliases (lower(alias_email))`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_contributor_identities_email_lower",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributor_identities_email_lower
		 ON aveloxis_data.contributor_identities (lower(email))`)

	// 0.29.145: before 0.29.143 the GitHub REST fallback stored the star
	// count as watcher_count (REST's watchers_count is an alias of
	// stargazers_count). Those snapshots are identifiable (the fallback's
	// data_source, a tool_version before the fix) and their values known
	// wrong, so they become NULL, once: the /watchers series leaves a NULL
	// point out. Ledgered: two reads and two writes over repo_info and its
	// history with no index on data_source, and the fallback has stored
	// the watcher count since 0.29.143 (ClearStarCountWatchers names the
	// two cases its version test cannot see).
	runOnce(ctx, pg, logger, errs,
		"v0.29.145 clear the star counts the GitHub REST fallback stored as watcher_count",
		func(errs *[]error) {
			history, current, err := pg.ClearStarCountWatchers(ctx)
			if err != nil {
				*errs = append(*errs, fmt.Errorf("clear the star counts the GitHub REST fallback stored as watcher_count: %w", err))
				return
			}
			logger.Info("cleared the star counts the GitHub REST fallback stored as watcher_count before 0.29.143",
				"history_snapshots", history, "current_snapshots", current)
		})

	// v0.29.147 (summary/70, 4.1.1): the libyear rotation copies by column
	// name, so the history table must have every column it names. Depends on
	// stage 1's adds of license and purl to the current table only in
	// subject; it reads neither.
	// v0.29.160 (summary/70, 4.7): the manifest a dependency was declared in,
	// which a failed manifest's rows are carried by. Onto the current table
	// and, in the same step, the history table (ensureLibyearHistoryColumns).
	ensureLibyearHistoryColumns(ctx, pg, logger, errs)
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear", "manifest_path", "TEXT DEFAULT ''")
	// v0.29.161 (summary/70, 4.7): the scan half of the coverage record. The
	// table was created by 0.29.159 without these, so a fleet that ran that
	// release gains them here (schema.sql's CREATE is a no-op there).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "last_scan_attempt_at", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "scan_outcome", "TEXT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "scan_partial", "BOOLEAN")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "scan_targets_sent", "INTEGER")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "scan_targets_dropped", "INTEGER")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "dependencies_unknown", "BOOLEAN")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "first_scan_at", "TIMESTAMPTZ")
	// v0.29.162 (summary/70, 4.2): why a row has a libyear or lacks one. The
	// history table's copy is added by ensureLibyearHistoryColumns above,
	// which adds every column the rotation copies.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear", "libyear_status", "TEXT")
	// v0.29.165 (summary/70, section 3): why a finding closed, when the
	// closure is not a fix. NULL on an open finding, on a closure with no
	// reason, and on every row closed before that release.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "closed_reason", "TEXT")
	// v0.29.166 (summary/70, 4.3): when a finding entered exposure. No
	// backfill: the digest reads first detection where it is NULL.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "entered_exposure_at", "TIMESTAMPTZ")
	// v0.29.172 (summary/70, 4.2): the package key on the inventory and the
	// lockfile packages, and a lookup index on each. The columns come first
	// (SR-8: an existing fleet no-ops the CREATE TABLE, so the index's
	// column needs its own guard ahead of it); the indexes are built
	// CONCURRENTLY here and are not in schema.sql (SR-2).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear", "package_key", "TEXT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_lockfile_packages", "package_key", "TEXT")
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_repo_deps_libyear_package_key",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repo_deps_libyear_package_key
		 ON aveloxis_data.repo_deps_libyear (package_key)`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_repo_lockfile_packages_package_key",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repo_lockfile_packages_package_key
		 ON aveloxis_data.repo_lockfile_packages (package_key)`)
	// v0.29.171 (summary/70, 4.2 and 5.4): the decision guards. No backfill:
	// NULL means "never decided under the rule", and any answer acts.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "decided_asked_at", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "decided_targets_at", "TIMESTAMPTZ")
	// v0.29.168 (summary/70, 4.2 and 4.7): what a scan could not get an
	// answer for, and what it left open because of that.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "scan_targets_rejected", "INTEGER")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "scan_closures_held", "INTEGER")
	// v0.29.181 (summary/70, 4.5): why a Maven dependency has no version.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear", "version_reason", "TEXT")
	// v0.29.177 (summary/70, 4.3): where an inventory row's version came from.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear", "version_source", "TEXT")
	// v0.29.185 (summary/70, 4.5, D14): which hosts a version and a tree
	// depend on.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear", "version_hosts", "TEXT[]")
	// v0.29.187: "which rows came through this host?" is asked by the
	// administrator's page over the whole inventory. Partial (most rows
	// have no hosts) and migration-owned (SR-2).
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_repo_deps_libyear_version_hosts",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repo_deps_libyear_version_hosts
		 ON aveloxis_data.repo_deps_libyear USING GIN (version_hosts)
		 WHERE version_hosts IS NOT NULL`)
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "maven_tree_hosts", "JSONB")
	// v0.29.183 (summary/70, 4.5): Maven trees not read whole.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "maven_trees_not_whole", "JSONB")
	// v0.29.176 (summary/70, 4.3): lockfiles that failed and kept their rows.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "lockfiles_failed", "JSONB")
	// v0.29.169: targets whose OSV answer was longer than the page cap.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "scan_targets_truncated", "INTEGER")
	// v0.29.214: when the lockfiles were last read, and why the last
	// reading did not finish. No backfill: NULL is "not known since this
	// release", and the first lockfile phase after the deploy writes them.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "lockfiles_read_at", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_dependency_coverage", "lockfiles_unread_reason", "TEXT")
	// 0.29.237 (summary/70, 5.1): the advisory store's index, seed and
	// foreign key.
	migrateAdvisoryStore(ctx, pg, logger, errs)
	// Worklist §9.2: expression statistics on the contributors table, so
	// the planner stops guessing 0.5% for COALESCE(cntrb_deleted, 0) = 0
	// and lower(gh_login). The end of stage 10: it depends on no other step.
	migrateContributorExpressionStatistics(ctx, pg, logger, errs)
	// Copilot's review of PR #264: the fence of an enrichment source's load
	// (sourceLoadTx). The table exists on every database that ran 0.29.242,
	// so the column needs its guard (SR-8); 0 on every existing row, and
	// the next load's claim moves it on. No index: four rows. The end of
	// stage 10: it depends on no other step.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.advisory_source_state", "load_generation", "BIGINT NOT NULL DEFAULT 0")
	// 0.29.337: the reviews that were never reviews. Two kinds, both with a
	// platform review id of 0:
	//   - every review of a GitLab repository. GitLab has no review object;
	//     its approvals were stored as reviews, and an approval has no id,
	//     so the unique key (pull_request_id, platform_review_id) kept ONE
	//     per merge request, the last approver collected, with no time.
	//     They cannot be migrated to pull_request_approvals faithfully; a
	//     full collection of the repository fills that table.
	//   - a review with every field empty: a null GraphQL node decoded as a
	//     zero value before 0.29.334 (43 rows on one production database).
	// An id-0 review with any content is kept: what it is cannot be told
	// here. None is written again (the processor stores no review without
	// a platform id since this release).
	// A review comment linked to such a row loses the link (it was a link
	// to "whichever row has id 0", not to its review), a review-body ref to
	// one is removed, and a mailing-list message linked to one is unlinked.
	// It must stay ONE statement: two of the three foreign keys are ON
	// DELETE RESTRICT, which PostgreSQL never defers, and the check passes
	// only because it runs at the end of the statement, after every arm.
	// Split in two, the delete fails (23503). The repositories touched are
	// stamped, so cached API answers follow. Once.
	// The end of stage 10: it depends on no other step.
	runOnceStep(ctx, pg, logger, errs,
		"v0.29.337 remove the reviews stored with platform id 0 that were approvals or empty nodes",
		`WITH doomed AS (
		 SELECT v.pr_review_id, v.repo_id
		   FROM aveloxis_data.pull_request_reviews v
		   JOIN aveloxis_data.repos r ON r.repo_id = v.repo_id
		  WHERE v.platform_review_id = 0
		    AND (r.platform_id = 2
		         OR (v.cntrb_id IS NULL AND v.submitted_at IS NULL
		             AND COALESCE(v.node_id, '') = '' AND COALESCE(v.review_state, '') = ''
		             AND COALESCE(v.review_body, '') = '' AND COALESCE(v.html_url, '') = ''))),
		 unlinked_comments AS (
		 UPDATE aveloxis_data.review_comments SET pr_review_id = NULL
		  WHERE pr_review_id IN (SELECT pr_review_id FROM doomed)),
		 removed_refs AS (
		 DELETE FROM aveloxis_data.pull_request_review_message_ref
		  WHERE pr_review_id IN (SELECT pr_review_id FROM doomed)),
		 unlinked_mail AS (
		 UPDATE aveloxis_data.email_message SET linked_pr_review_id = NULL
		  WHERE linked_pr_review_id IN (SELECT pr_review_id FROM doomed)),
		 stamped AS (
		 UPDATE aveloxis_data.repos SET data_changed_at = NOW()
		  WHERE repo_id IN (SELECT repo_id FROM doomed))
		 DELETE FROM aveloxis_data.pull_request_reviews
		  WHERE pr_review_id IN (SELECT pr_review_id FROM doomed)`)
	// 0.29.337: the step above removed the GitLab reviews that were
	// approvals; only a full collection reads the approvals (and the issue
	// and merge request events, stored from this release) of a merge
	// request that has not changed since the last collection. So every
	// collected GitLab repository is flagged for one, here, whatever its
	// queue status: the deploy steps run the migrate with every process
	// stopped (and a serve that migrates at startup has no worker yet), and
	// a flag set on a repository that is being collected is cleared when
	// that collection completes (the job reads the flag when it claims the
	// repository; CompleteJob clears it on success). That is assumed, not
	// enforced: a migrate run beside a live serve loses the flag of every
	// repository that serve has in flight, and the notes say so. A repository never collected gets a full collection
	// anyway. Once, by the ledger: the predicate matches again as soon as
	// a collection clears the flag (the v0.27.37 step's lesson). After the
	// removal it follows, so it depends on that step and on no other.
	runOnceStep(ctx, pg, logger, errs,
		"v0.29.337 flag every collected GitLab repository for one full collection",
		`UPDATE aveloxis_ops.collection_queue q
		    SET force_full_collect = TRUE
		   FROM aveloxis_data.repos r
		  WHERE r.repo_id = q.repo_id
		    AND r.platform_id = 2
		    AND q.last_collected IS NOT NULL
		    AND q.force_full_collect = FALSE`)
	// 0.30.4: partial indexes for three statements
	// that read far more than they return (pg_stat_statements on production,
	// 2026-11-05 to 2026-12-20). CONCURRENTLY, migration-owned (SR-2); each
	// predicate is its statement's own filter, spelled from the same text
	// where there is one (TestClaimIndexesServeTheirQueries proves the
	// planner can use each for its statement).
	//   - the enrichment claims (thinGitHubClaimSQL, thinGitLabClaimSQL): 8.5 s
	//     and 4.2 s a run, each a full scan of contributors; the predicate is
	//     their common static filter only;
	//   - the open-item refresh's listings (openPRNumbersSQL,
	//     openIssueNumbersSQL): every item of the repository read to find the
	//     open ones, up to 56 s.
	//
	// A partial index keeps the predicate it was built with. On a database
	// that has one of these indexes, CREATE INDEX CONCURRENTLY IF NOT EXISTS
	// finds the name and changes nothing, so an edit to a predicate here
	// reaches new databases only: everywhere else the old predicate stays,
	// the changed statement may no longer imply it, and the planner goes back
	// to the index it used before, without a word. A changed predicate
	// therefore needs a NEW index name (and a step that drops the old index
	// once the new one is valid, dropIndexOnceReplacementIsValid). The old
	// name is never used again: its drop runs at every migrate (SR-4). This
	// holds for idx_contributors_thin_enrich_due and for
	// idx_contributors_history_active_due below.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_contributors_thin_enrich_due",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_thin_enrich_due
		 ON aveloxis_data.contributors (cntrb_last_enriched_at ASC NULLS FIRST)
		 WHERE COALESCE(cntrb_deleted, 0) = 0
			AND (cntrb_company = '' OR cntrb_company IS NULL)
			AND (cntrb_location = '' OR cntrb_location IS NULL)`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_pull_requests_open",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_pull_requests_open
		 ON aveloxis_data.pull_requests (repo_id, pr_number) WHERE pr_state = 'open'`)
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_issues_open",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_issues_open
		 ON aveloxis_data.issues (repo_id, issue_number) WHERE issue_state = 'open' AND platform_issue_id >= 0`)
	// The history claim's priority pass (historyPriorityFilter) takes the
	// active classes in the order of gh_history_backfilled_at. The index of
	// every class (idx_contributors_history_backfilled) does not hold the
	// class, so the pass walked every due row of the other classes that
	// sorts before the first due active row, on every claim: on production
	// about 750 thousand entries, 3.1 to 3.4 s and 803 thousand buffers, as
	// often as once a minute. This index holds the active classes only. Its
	// predicate is historyActiveClassSQL, the constant the pass filters
	// with, so the planner can prove the filter implies it
	// (TestHistoryPriorityClaimReadsOnlyActiveRows). The fallback pass keeps
	// the index of every class. CONCURRENTLY, migration-owned (SR-2).
	// Write cost: gh_activity_class becomes a column an index depends on, so
	// an UPDATE that changes it cannot be a heap-only (HOT) update. Its one
	// writer, UpdateContributorActivityBatch, also stamps
	// gh_activity_checked_at, which is indexed already, so no statement loses
	// HOT; an update of an active contributor that was not HOT before
	// maintains one more index entry.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_contributors_history_active_due",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_history_active_due
		 ON aveloxis_data.contributors (gh_history_backfilled_at ASC NULLS FIRST)
		 WHERE `+historyActiveClassSQL)
	// 0.30.5: the unresolved-address record gets its stamp column, one row
	// per address compared without letter case, and the unique index that
	// keeps it so. The end of stage 10: it depends on no other step.
	migrateUnresolvedEmailRecord(ctx, pg, logger, errs)
}

// migrateAdvisoryStore runs the advisory store's migrate steps
// (advisory_seed.go has each of them and the reasons for their order): the
// findings index; the seed from the finding copies, ledgered (the ledger
// records completion only: an interrupted seed starts again at the first
// window, which is safe because every statement has a real arbiter and
// none overwrites a row); the foreign key with its orphan passes.
func migrateAdvisoryStore(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// 0.29.238: a text cursor for a walk over a text key (the advisory
	// drain). The table exists on every fleet since 0.29.173, so the
	// column needs its own guard.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.program_markers", "cursor_text", "TEXT NOT NULL DEFAULT ''")
	// 0.29.240: the stored facts. The table exists on a database that ran
	// 0.29.237, so each column needs its own guard.
	// relink_on joined advisory_settings at 0.29.244, four versions after
	// the table: a database that ran a build in between has the table
	// without it (review round 5; SR-8).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.advisory_settings", "relink_on", "BOOLEAN NOT NULL DEFAULT FALSE")
	// The band became nullable at the same release (a row can exist for
	// the re-link switch before any band is stored); the same databases
	// have it NOT NULL, and SetAdvisoryRelink's insert of a row with no band
	// failed on every start there (C-F1, round 1 of the chunk-2 review).
	// Idempotent: a nullable column stays so. One row, no rewrite.
	execMigrationStep(ctx, pg, logger, errs, "v0.29.244 advisory_settings band DROP NOT NULL",
		`ALTER TABLE aveloxis_ops.advisory_settings ALTER COLUMN likely_upper DROP NOT NULL, ALTER COLUMN likely_lower DROP NOT NULL`)
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.advisories", "exploited", "BOOLEAN NOT NULL DEFAULT FALSE")
	// 0.29.238's two columns (review round 1, D3): they had no guard, so a
	// database that ran exactly 0.29.237, which creates the table without
	// them, would have failed every drain batch on an undefined column.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.advisories", "fetch_failures", "INTEGER NOT NULL DEFAULT 0")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.advisories", "fetch_retry_at", "TIMESTAMPTZ")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.advisories", "exploited_sources", "TEXT[] NOT NULL DEFAULT '{}'")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.advisories", "likely", "BOOLEAN NOT NULL DEFAULT FALSE")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.advisories", "cve_rejected", "BOOLEAN NOT NULL DEFAULT FALSE")
	// 0.29.244: the findings' package key and its index. The column is
	// added before the index that names it (SR-8); the index is built
	// here, concurrently, never by the base DDL (SR-2).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "package_key", "TEXT")
	// 0.29.256: the scanned version, beside the key it is read with.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_vulnerabilities", "scanned_version", "TEXT")
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_repo_deps_vulns_package_key",
		`CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_repo_deps_vulns_package_key
		 ON aveloxis_data.repo_deps_vulnerabilities (package_key)
		 WHERE package_key IS NOT NULL`)
	ensureAdvisoryFindingsIndex(ctx, pg, logger, errs)
	runOnce(ctx, pg, logger, errs, "v0.29.237 seed the advisory store from the finding copies", func(errs *[]error) {
		seedAdvisoryStoreStep(ctx, pg, logger, errs)
	})
	ensureAdvisoryForeignKey(ctx, pg, logger, errs)
	// 0.29.239: the first-fill hold starts with the deploy that seeds the
	// store (advisory_owed.go). Started once; a later migrate finds it.
	if err := pg.StartAdvisoryFirstFillHold(ctx); err != nil {
		logger.Error("schema migration error", "step", "start the advisory first-fill hold", "error", err)
		*errs = append(*errs, fmt.Errorf("start the advisory first-fill hold: %w", err))
	}
	// R4-4 (2026-12-02): the digest of each advisory's source statements,
	// and its baseline for the rows that have none. The table exists on
	// every database that ran 0.29.237, so the column needs its guard
	// (SR-8). The fill is not ledgered: it runs at every migrate and
	// touches only rows with no digest, which a release before this one
	// may have created meanwhile.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.advisories", "assertions_digest", "TEXT")
	if n, err := pg.fillAdvisoryAssertionsDigests(ctx); err != nil {
		logger.Error("schema migration error", "step", "fill the advisories' assertion digests", "error", err)
		*errs = append(*errs, fmt.Errorf("fill the advisories' assertion digests: %w", err))
	} else if n > 0 {
		logger.Info("filled the assertion digest of advisories that had none; no stamp is owed for it", "advisories", n)
	}
	// R7W-1 (review round 1 of 0.29.301): the clock of the digest's last
	// run, apart from its window's end. The table exists on every database
	// that ran 0.29.248, so the column needs its guard (SR-8). NULL until a
	// run evaluates its window; DigestWindow reads last_sent_at then.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.vuln_digest_state", "last_run_at", "TIMESTAMPTZ")
}

// MigrateAdvisoryLockID is the postgres advisory-lock id used by
// RunMigrations to coordinate with concurrent migrate processes (and
// `aveloxis serve`'s startup migrate). Stable constant — chosen once
// in v0.20.1, must not change across versions or different aveloxis
// instances pointing at the same DB will fail to coordinate.
//
// Value chosen as ASCII "AVELOXIS" packed into 64 bits (just memorable;
// any stable int64 would do).
const MigrateAdvisoryLockID int64 = 0x4156454C4F584953

// trgmStepDB is what the pg_trgm step needs of the database: one statement
// run and one row read. The pool is one, and so is a transaction.
type trgmStepDB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// createPgTrgmSQL installs the extension the monitor's search index needs.
const createPgTrgmSQL = `CREATE EXTENSION IF NOT EXISTS pg_trgm`

// migrateReposTrgmIndex is the pg_trgm step of the migrate, whole: it
// installs the extension, reads from the catalog which schema holds the
// gin_trgm_ops operator class, and hands build that schema; build creates
// idx_repos_owner_name_trgm with the class of that schema
// (reposTrgmIndexSQL). build is called only when the class was found. Each
// other outcome is one warning and no build:
//
//   - CREATE EXTENSION failed: the error and the hint that explains it. The
//     catalog is not read: the class of an extension that is not there cannot
//     be built on.
//   - The read failed: the error. Nothing is known about the class or the
//     extension, so the line claims nothing about them, and an index an
//     earlier migrate built stays as it is. A failed read is not "absent".
//   - The read answered and no schema holds the class: "not found".
//
// All three are warn-only. The index serves the monitor's search and nothing
// else, so none of them fails the migrate; `aveloxis data-verify` reports the
// index when it is missing. A cancelled context is a shutdown, not a failure
// of either statement, and logs nothing: the hints would be wrong advice for
// it.
//
// The hint of a failed CREATE EXTENSION quotes parts of PostgreSQL's English
// messages in single quotes, without the double quotes those messages carry:
// the log's text handler escapes a double quote inside a value, so a search
// of the log for a phrase with one in it finds nothing. The hint's own words
// hold no apostrophe, so that the quoted phrases can be read back by their
// pairs. The cases are explained at length in docs/guide/troubleshooting.md
// ("Search keystrokes freeze the dashboard"); change the two together. A test
// holds each message and hint whole, so a change to one is made on purpose.
func migrateReposTrgmIndex(ctx context.Context, pg trgmStepDB, logger *slog.Logger, build func(schema string)) {
	if _, err := pg.Exec(ctx, createPgTrgmSQL); err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		logger.Warn("failed to create pg_trgm extension; idx_repos_owner_name_trgm is not built in this run (monitor search uses sequential scans unless an earlier migrate built the index)",
			"error", err,
			"hint", "read the error: 'is not available', or 'could not open extension control file' with the reason 'No such file or directory', means the server did not find the files of the extension (install the PostgreSQL contrib package; if it is installed, PostgreSQL 18 also says 'is not available' when extension_control_path leaves out the directory of the files or the server cannot search that directory); 'could not open extension control file' with the reason 'Permission denied' means the server is not allowed to read the file (check the ownership and permissions of the file and its directories), and any other reason there is a problem on the database host that the reason names; 'permission denied to create extension' means the role needs the CREATE privilege on this database (pg_trgm is a trusted extension), or a superuser can run CREATE EXTENSION pg_trgm once; for any other error, go by its text; then re-run migrate")
		return
	}
	schema, err := ginTrgmOpsSchema(ctx, pg)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		logger.Warn("could not read whether the pg_trgm operator class gin_trgm_ops exists; skipping idx_repos_owner_name_trgm for this run",
			"error", err,
			"hint", "the catalog read failed, so this says nothing about whether pg_trgm is installed; an index an earlier migrate built is untouched; re-run migrate")
		return
	}
	if schema == "" {
		logger.Warn("pg_trgm operator class gin_trgm_ops not found; skipping idx_repos_owner_name_trgm (monitor search will use sequential scans)",
			"hint", "CREATE EXTENSION reported success, and the catalog read found no gin_trgm_ops operator class in any schema; "+
				"verify that pg_trgm is installed in this database (\\dx in psql), then re-run migrate")
		return
	}
	build(schema)
}

// ginTrgmOpsSchema returns the name of the schema that contains the
// gin_trgm_ops operator class (for access method gin). The
// idx_repos_owner_name_trgm DDL schema-qualifies the operator class with
// this value so it resolves regardless of the session search_path — pg_trgm's
// objects frequently live in a schema (e.g. public) that isn't on the
// connecting role's path (observed on a production fleet 2026-06-13,
// SQLSTATE 42704).
//
// It returns "" with no error when no schema holds the class (the extension
// is not installed in this database), and the error of any read that did not
// answer: a failed read is not "absent" (SR-5). migrateReposTrgmIndex is the
// migrate's verdict on the two.
func ginTrgmOpsSchema(ctx context.Context, pg lockQuerier) (string, error) {
	return opclassSchema(ctx, pg, "gin", "gin_trgm_ops")
}

// opclassSchemaSQL reads the schema of an operator class ($2) of an access
// method ($1). The catalog's tables are named with their schema, so a table
// of the same name in a schema that the session's search_path puts ahead of
// pg_catalog cannot stand in for them.
const opclassSchemaSQL = `
		SELECT n.nspname
		FROM pg_catalog.pg_opclass oc
		JOIN pg_catalog.pg_am am ON am.oid = oc.opcmethod
		JOIN pg_catalog.pg_namespace n ON n.oid = oc.opcnamespace
		WHERE oc.opcname = $2
		  AND am.amname = $1
		LIMIT 1`

// opclassSchema is ginTrgmOpsSchema's read of the catalog: the schema of the
// operator class of that name for that access method, "" when the catalog
// has none. The two are arguments so that a test can ask a real catalog for
// a class that does not exist. Only pgx.ErrNoRows means absent.
func opclassSchema(ctx context.Context, q lockQuerier, method, opclass string) (string, error) {
	var schema string
	err := q.QueryRow(ctx, opclassSchemaSQL, method, opclass).Scan(&schema)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil // the read answered: no schema holds the class
	}
	if err != nil {
		return "", err
	}
	return schema, nil
}

// quoteIdent wraps a PostgreSQL identifier in double quotes, escaping any
// embedded double quotes, so it is safe to interpolate into DDL. Used to
// qualify the gin_trgm_ops operator class with its discovered schema.
func quoteIdent(ident string) string {
	return pgx.Identifier{ident}.Sanitize() // the same text, by the one quoter the write-policy reader knows (0.29.211)
}

// dropInvalidIndexSQL drops the INVALID index an interrupted CONCURRENTLY
// build left. The names are quoted (0.29.212): until then they stood in
// the text as given, which every caller's lower-case name made the same
// statement.
func dropInvalidIndexSQL(schema, indexName string) string {
	return `DROP INDEX IF EXISTS ` + pgx.Identifier{schema, indexName}.Sanitize()
}

// invalidIndexLeftoverSQL reads whether the index $2 of schema $1 is INVALID
// (true), valid (false), or not there (no row). The catalog's tables are
// named with their schema, as in opclassSchemaSQL.
const invalidIndexLeftoverSQL = `
			SELECT NOT i.indisvalid
			FROM pg_catalog.pg_index i
			JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = $1 AND c.relname = $2`

// execCreateIndexConcurrently wraps a CREATE INDEX CONCURRENTLY
// statement with self-healing INVALID-index cleanup. CONCURRENTLY's
// failure mode (interrupt mid-build, network blip, OOM) leaves an
// INVALID index. `CREATE INDEX CONCURRENTLY IF NOT EXISTS` then finds
// the name taken, prints a NOTICE ("already exists, skipping") and
// succeeds: the INVALID index stays, serves no query, and nothing says
// so. This helper detects the INVALID index via
// pg_index.indisvalid = false and DROPs it before the create, so
// operators don't have to manually intervene.
//
// The schema and indexName are passed separately (rather than parsing
// from the SQL) because the helper needs them for the indisvalid
// query.
func execCreateIndexConcurrently(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error, schema, indexName, sql string) {
	label := "create index " + indexName
	err := buildIndexConcurrently(ctx, pg, logger, label, schema, indexName, sql)
	if err != nil {
		logger.Error("schema migration error", "step", label, "error", err)
		*errs = append(*errs, fmt.Errorf("%s: %w", label, err))
		return
	}
	// An index on an expression is useless to the planner until its table is
	// analyzed (expressionIndexTableWithoutStatistics). Decided on the
	// missing statistics, not on "just built", so a failed ANALYZE, or a host
	// that built the index before this rule, converges at the next migrate.
	// ANALYZE samples a fixed number of rows whatever the table's size and
	// takes a lock that blocks neither reads nor writes.
	// A failed ANALYZE (or probe) is the step's error, as a failed build is:
	// the migrate leaves no schema stamp, so the next serve or migrate walks
	// the step again. It is not a warning: statistics are what make the
	// index usable at all.
	analyzeLabel := "analyze for index " + indexName
	err = retryOnDeadlock(ctx, logger, analyzeLabel, func() error {
		tableSchema, tableName, err := expressionIndexTableWithoutStatistics(ctx, pg, schema, indexName)
		if err != nil || tableName == "" {
			return err
		}
		// The name as the log and the error have always shown it (the
		// statement quotes it; a reader of the log does not need the quotes).
		table := tableSchema + "." + tableName
		start := time.Now()
		if _, err := pg.pool.Exec(ctx, analyzeTableSQL(tableSchema, tableName)); err != nil {
			return fmt.Errorf("analyze %s: %w", table, err)
		}
		logger.Info("analyzed a table for its expression index", "index", schema+"."+indexName, "table", table, "duration", time.Since(start).Round(time.Millisecond))
		return nil
	})
	if err != nil {
		logger.Error("schema migration error", "step", analyzeLabel, "error", err)
		*errs = append(*errs, fmt.Errorf("%s: %w", analyzeLabel, err))
	}
}

// buildIndexConcurrently is the build of execCreateIndexConcurrently: it
// drops an INVALID index of the name and runs the CREATE INDEX CONCURRENTLY
// statement, under the deadlock retry, and returns the build's error for
// its caller to log and collect. execCreateIndexConcurrently is its caller
// for every index but one; ensureUnresolvedEmailFoldedUnique calls it
// itself, because two refusals of that build are the data's state and not
// a failed step (indexBuildMetADuplicate, indexEntryTooLarge).
func buildIndexConcurrently(ctx context.Context, pg *PostgresStore, logger *slog.Logger, label, schema, indexName, sql string) error {
	// The invalid-index drop runs inside the retried unit: a CONCURRENTLY
	// build that lost a deadlock leaves an INVALID index behind, and the
	// next attempt must drop it first.
	return retryOnDeadlock(ctx, logger, label, func() error {
		var isInvalid bool
		err := pg.pool.QueryRow(ctx, invalidIndexLeftoverSQL, schema, indexName).Scan(&isInvalid)
		// Only no rows means "no such index" (nothing to drop). Any other
		// probe failure is the step's error, not "valid" (SR-5, SR-16): a
		// build over an unseen INVALID leftover is skipped as "already
		// exists", and the step reports success over an index no query can
		// use.
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("probe %s.%s for an invalid leftover: %w", schema, indexName, err)
		}
		if err == nil && isInvalid {
			logger.Warn("dropping invalid index from prior interrupted CONCURRENT build",
				"index", schema+"."+indexName)
			if _, derr := pg.pool.Exec(ctx, dropInvalidIndexSQL(schema, indexName)); derr != nil {
				return fmt.Errorf("drop invalid %s: %w", indexName, derr)
			}
		}
		_, err = pg.pool.Exec(ctx, sql)
		return err
	})
}

// indexBuildMetADuplicate reports whether err is PostgreSQL refusing a
// unique index build because two rows hold one key (SQLSTATE 23505,
// unique_violation). Asked only of the error of one index's own build, so
// the violation is that index's. Decided on the typed code.
func indexBuildMetADuplicate(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}

// indexEntryTooLarge reports whether err is PostgreSQL refusing an index
// entry for its size (SQLSTATE 54000, program_limit_exceeded): a btree
// entry holds at most about a third of a page, and a value longer than
// that cannot be entered whatever the migrate does. Decided on the typed
// code, never on the message.
func indexEntryTooLarge(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "54000"
}

// expressionIndexWithoutStatisticsSQL reads the table of the VALID index $2 of
// schema $1 when that index is on an expression and has no statistics yet (no
// row otherwise). The catalog's tables and its pg_stats view are named with
// their schema, as in opclassSchemaSQL.
const expressionIndexWithoutStatisticsSQL = `
		SELECT tn.nspname, t.relname
		FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
		JOIN pg_catalog.pg_namespace tn ON tn.oid = t.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2
		  AND i.indisvalid AND i.indexprs IS NOT NULL
		  AND NOT EXISTS (SELECT 1 FROM pg_catalog.pg_stats s WHERE s.schemaname = $1 AND s.tablename = $2)`

// expressionIndexTableWithoutStatistics names, quoted, the table of a VALID
// index on an expression that has no statistics yet, or "" when there is
// nothing to do (a plain column index, an expression index with statistics,
// no such index — SR-5: no rows means nothing to do, any other failure is the
// caller's error). PostgreSQL gathers an expression's statistics only when
// the table is analyzed, never when the index is built, and until then the
// planner prices every lookup at 0.5% of the table (0.29.142: aveloxis-cve's
// lower(email) joins scanned a production-shaped contributors table, 7.1 s, with
// the 0.29.141 indexes valid; 0.5 s one ANALYZE later). pg_stats shows an
// index's rows to its table's owner, which the migrate is; a role that cannot
// see them reads "none" and analyzes, the safe direction. An empty table
// never gets statistics, so its expression index is analyzed at every
// migrate, which costs nothing.
func expressionIndexTableWithoutStatistics(ctx context.Context, pg *PostgresStore, schema, indexName string) (tableSchema, tableName string, err error) {
	err = pg.pool.QueryRow(ctx, expressionIndexWithoutStatisticsSQL, schema, indexName).Scan(&tableSchema, &tableName)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("probe %s.%s for missing expression statistics: %w", schema, indexName, err)
	}
	return tableSchema, tableName, nil
}

// analyzeTableSQL analyzes the table the catalog named. The names are
// quoted here (0.29.212): until then the database quoted them, with
// quote_ident, and the statement took that text as it came.
func analyzeTableSQL(schema, table string) string {
	return `ANALYZE ` + pgx.Identifier{schema, table}.Sanitize()
}

// contributorExpressionStatistics names the extended statistics
// migrateContributorExpressionStatistics owns on aveloxis_data.contributors,
// in the order its steps create them.
var contributorExpressionStatistics = []string{"contributors_deleted_expr", "contributors_gh_login_lower_expr"}

// migrateContributorExpressionStatistics gives the planner statistics for two
// expressions the contributor SQL filters and joins on (worklist §9.2).
// Without them PostgreSQL prices `COALESCE(cntrb_deleted, 0) = 0` (in about a
// hundred statements: contributor, resolver, mailing-list and view SQL) and
// `lower(gh_login) = …` at its 0.5% default, however current the table's
// statistics are: an expression has none of its own, and the planner ignores
// the statistics of a PARTIAL index, so idx_contributors_gh_login_lower
// (WHERE gh_login != "") gives it nothing. On a production database the
// deleted filter was estimated at 16,730 rows where 3,351,285 pass, and the
// contributor-retention series planned a nested loop over the whole table
// (killed after ten minutes; 195 ms with the statistic).
//
// contributors_deleted_expr is the name an operator gave the same object made
// by hand on that database: CREATE … IF NOT EXISTS keeps it as it is (the
// object is adopted). The lower(gh_login) statistic is on the expression the
// SQL writes, which parses the same whatever its case or table alias
// (LOWER(c.gh_login), lower(gh_login)), and is what the planner matches.
//
// The table is analyzed when any of the statistics has no data yet: a new
// object, one made by hand and never analyzed, or an ANALYZE that failed at an
// earlier migrate — decided on the missing data, as execCreateIndexConcurrently
// decides for an expression index, so a migrate that finds them analyzed never
// analyzes again. The data probe reads pg_stats_ext_exprs, which shows a row's
// statistics only to the table's owner (the migrate's role); another role reads
// "none" and analyzes, the safe direction. An empty table never gets the data,
// so on an empty table the ANALYZE runs at each migrate, which costs nothing.
//
// Locks: CREATE STATISTICS and ANALYZE take SHARE UPDATE EXCLUSIVE on the
// table, which blocks neither reads nor writes, so collection keeps running;
// they wait only behind autovacuum (cancelled for them unless it is a
// wraparound vacuum), another ANALYZE or an index built CONCURRENTLY. ANALYZE
// samples a fixed number of rows whatever the table's size.
//
// A failed probe, CREATE or ANALYZE is the step's error (logged, collected in
// errs): the migrate then leaves no schema stamp and the next one walks the
// step again.
func migrateContributorExpressionStatistics(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	const schema, table = "aveloxis_data", "contributors"
	var present, created []string
	for _, name := range contributorExpressionStatistics {
		exists, _, err := extendedStatisticsState(ctx, pg, schema, name)
		if err != nil {
			// SR-5: an error is not "absent". The step stops here; IF NOT
			// EXISTS would be safe, but the log could not say what it did.
			logger.Error("schema migration error", "step", "statistics "+name, "error", err)
			*errs = append(*errs, fmt.Errorf("statistics %s: %w", name, err))
			return
		}
		if exists {
			present = append(present, name)
		} else {
			created = append(created, name)
		}
	}
	before := len(*errs)
	execMigrationStep(ctx, pg, logger, errs, "statistics contributors_deleted_expr",
		`CREATE STATISTICS IF NOT EXISTS aveloxis_data.contributors_deleted_expr
		 ON (COALESCE(cntrb_deleted, 0)) FROM aveloxis_data.contributors`)
	execMigrationStep(ctx, pg, logger, errs, "statistics contributors_gh_login_lower_expr",
		`CREATE STATISTICS IF NOT EXISTS aveloxis_data.contributors_gh_login_lower_expr
		 ON (lower(gh_login)) FROM aveloxis_data.contributors`)
	if len(*errs) > before {
		return // logged by execMigrationStep; the next migrate creates and analyzes
	}

	analyzeLabel := "analyze " + schema + "." + table + " for its expression statistics"
	analyzed := false
	var took time.Duration
	err := retryOnDeadlock(ctx, logger, analyzeLabel, func() error {
		missing := false
		for _, name := range contributorExpressionStatistics {
			_, hasData, err := extendedStatisticsState(ctx, pg, schema, name)
			if err != nil {
				return err
			}
			missing = missing || !hasData
		}
		if !missing {
			return nil
		}
		start := time.Now()
		if _, err := pg.pool.Exec(ctx, analyzeTableSQL(schema, table)); err != nil {
			return fmt.Errorf("analyze %s.%s: %w", schema, table, err)
		}
		analyzed, took = true, time.Since(start).Round(time.Millisecond)
		return nil
	})
	if err != nil {
		logger.Error("schema migration error", "step", analyzeLabel, "error", err)
		*errs = append(*errs, fmt.Errorf("%s: %w", analyzeLabel, err))
	}
	// The effective action, once per migrate: INFO when it created or
	// analyzed something, DEBUG when everything was already in place.
	level := slog.LevelDebug
	if len(created) > 0 || analyzed {
		level = slog.LevelInfo
	}
	logger.Log(ctx, level, "contributor expression statistics",
		"table", schema+"."+table, "created", created, "already_present", present,
		"analyzed", analyzed, "analyze_duration", took)
}

// extendedStatisticsState reports whether the extended statistics object
// schema.name exists, and whether ANALYZE has stored its expression
// statistics. A statistics object with no data still has rows in
// pg_stats_ext_exprs, with every statistic NULL, so the data is null_frac
// being set. Any query failure is the caller's error (SR-5).
func extendedStatisticsState(ctx context.Context, pg *PostgresStore, schema, name string) (exists, hasData bool, err error) {
	err = pg.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM pg_statistic_ext s
		               JOIN pg_namespace n ON n.oid = s.stxnamespace
		               WHERE n.nspname = $1 AND s.stxname = $2),
		       EXISTS (SELECT 1 FROM pg_stats_ext_exprs e
		               WHERE e.statistics_schemaname = $1 AND e.statistics_name = $2
		                 AND e.null_frac IS NOT NULL)`,
		schema, name).Scan(&exists, &hasData)
	if err != nil {
		return false, false, fmt.Errorf("probe statistics %s.%s: %w", schema, name, err)
	}
	return exists, hasData, nil
}

// watchBlockers periodically polls pg_stat_activity for aveloxis
// backends that are blocked on a lock and surfaces the holder PID(s)
// to the operator log with a pg_terminate_backend(N) recipe.
//
// v0.20.0 introduced this to close the silence-during-blocked-migrate
// gap from the 2026-05-08 incident: when migrate was waiting 14+
// minutes for an orphan to release a lock, the only signal was
// "aveloxis migrate" sitting quiet. The watcher now logs an actionable
// hint within ~60 seconds of the block starting.
//
// Filters on application_name LIKE 'aveloxis-%' AND wait_event_type =
// 'Lock' to scope to OUR backends only — third-party tools holding
// locks elsewhere don't trigger the warning. The first poll fires at
// 30 seconds (ignoring fast migrations) and subsequent polls every
// 60 seconds.
func watchBlockers(ctx context.Context, pg *PostgresStore, logger *slog.Logger, done <-chan struct{}) {
	// Observation only: a panic on a pg_stat_activity row must not take
	// the migrate down with it (O6, v0.29.71).
	defer safego.Recover(logger, "migrate-blocker-watch")
	first := time.NewTimer(30 * time.Second)
	defer first.Stop()
	select {
	case <-done:
		return
	case <-ctx.Done():
		return
	case <-first.C:
	}
	tick := time.NewTicker(60 * time.Second)
	defer tick.Stop()
	for {
		checkBlockers(ctx, pg, logger)
		select {
		case <-done:
			return
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// holderBuckets is one waiter's blocking holders, split by the verdict
// each holder earned. NAMED (round-11 finding 5, SR-18): the five
// buckets were five positional []int parameters, and `thisHost` is the
// one that emits `pg_terminate_backend` recipes — a transposition with
// `hidden` or `otherAddr` reproduces the 2026-09-09 incident's failure
// mode (a terminate recipe for a backend that is not this host's), the
// compiler cannot see it because all five have the same type, and a
// consistent swap on both sides of the caller and the test stays green.
// Named fields make the transposition unrepresentable.
type holderBuckets struct {
	// thisHost holders are the ONLY ones offered for termination.
	thisHost   []int
	otherAddr  []int
	background []int
	hidden     []int
	unseen     []int
}

// blockerAdvice renders the operator hint for one blocked waiter:
// holders on THIS host get the terminate recipe (an orphan is a backend
// no local process owns); holders connected from a different client
// address are named and never offered for termination — the predicate
// knows the ADDRESS, not the machine or the program: normally another
// machine's aveloxis (the primary's serve, seen from a second host), but
// an analytics session or psql can hold the same lock, which is why the
// holder apps are logged beside the PIDs (round-2 finding 2, round-3
// findings 3 and 6). A holder whose address this database role cannot
// see (another role's session, round-7 finding 1) and a holder the
// activity snapshot could not show are neither ours nor another's:
// re-check, never a recipe.
//
// A holder that is not a client session at all gets its own arm
// (round-8 finding 3): the holder join is unfiltered — holders come
// from unnest(pg_blocking_pids(...)) with only the WAITER constrained —
// so a PostgreSQL background worker is a legitimate holder, and
// autovacuum taking ShareUpdateExclusiveLock is the textbook blocker of
// the base-DDL `ADD COLUMN IF NOT EXISTS`. It has no client address, so
// before this arm it landed wherever the address comparison happened to
// put it: for a privileged LOOPBACK migrate — the common case — that was
// the THIS-HOST arm, telling the operator to "end it yourself" beside a
// pg_terminate_backend recipe; from a LAN address, "another machine's
// aveloxis"; for a restricted viewer, "another role's sessions", when
// there is no role at all (measured on PG 18.4: an autovacuum worker
// carries NULL usename and NULL usesysid).
func blockerAdvice(h holderBuckets) string {
	local, other, background, hidden, unknown := h.thisHost, h.otherAddr, h.background, h.hidden, h.unseen
	var parts []string
	if len(local) > 0 {
		parts = append(parts, fmt.Sprintf("holders on this host: %v — an `aveloxis-*` holder app (see holder_apps_this_host) with no such process running on this host is an orphan: run `SELECT pg_terminate_backend(<pid>)` to release the lock; a non-aveloxis app is another client on this host — let it finish or end it yourself", local))
	}
	if len(other) > 0 {
		parts = append(parts, fmt.Sprintf("holders connected from a different client address: %v — not this host's (normally another machine's aveloxis such as the primary's serve, but see holder_apps: any client can hold a lock); do not terminate them from here", other))
	}
	if len(background) > 0 {
		parts = append(parts, fmt.Sprintf("holders that are PostgreSQL background workers, not client sessions: %v (see holder_types_background) — normally autovacuum, which takes ShareUpdateExclusiveLock and is the ordinary blocker of a base-DDL `ADD COLUMN`; let it finish rather than terminating it (autovacuum simply restarts, and an anti-wraparound run has to complete)", background))
	}
	if len(hidden) > 0 {
		parts = append(parts, fmt.Sprintf("holders whose client address is not visible to this database role: %v (sessions of a role whose privileges this one does not hold — pg_stat_activity shows a session's address only to roles that HOLD that session's role's privileges, and to roles that hold pg_read_all_stats's; see holder_apps_hidden) — no verdict from here: re-check as that role, or `GRANT pg_read_all_stats TO <this role>` (a plain grant to a role with INHERIT; a NOINHERIT member holds none of its privileges), and do not terminate them on this evidence", hidden))
	}
	if len(unknown) > 0 {
		parts = append(parts, fmt.Sprintf("holders no longer visible in pg_stat_activity: %v — re-check before acting", unknown))
	}
	return strings.Join(parts, "; ")
}

// checkBlockers runs one poll cycle from the migrate session's own
// client address; only tests drive the address seam.
func checkBlockers(ctx context.Context, pg *PostgresStore, logger *slog.Logger) {
	checkBlockersFrom(ctx, pg, logger, nil)
}

// checkBlockersFrom finds blocked aveloxis backends, resolves their
// blockers via pg_blocking_pids, classifies each holder through the ONE
// this-host verdict `stop` uses (backendOnThisHostSQL: visible to this
// role AND the same host as this session's — SR-17; asIfFrom overrides
// the session's address for the behavioral test), and logs holders +
// advice. Both predicates are total, so a holder absent from the
// activity snapshot is routed by `b.pid IS NOT NULL`, not by a NULL
// guard, and a holder of another role whose address this role cannot
// see is routed by its own visibility column (round-7 finding 1).
//
// A failed row read FLAGS the cycle incomplete and still reports every
// waiter accumulated so far, stamped `report_incomplete` (round-11
// finding 3 — the arm used to `return`, throwing away exactly the
// holder PIDs a blocked migration needs). SR-5 is what forbids the
// other direction: a read error is never rendered as "no blockers".
// Only a session with no pg_stat_activity row of its own ends the cycle
// early, because without it no holder can be placed on this host
// (round-11 finding 9).
func checkBlockersFrom(ctx context.Context, pg *PostgresStore, logger *slog.Logger, asIfFrom *string) {
	rows, err := pg.pool.Query(ctx, `
		SELECT a.pid,
		       me.present,
		       LEFT(a.query, 200)  AS waiter_query,
		       bp.pid              AS holder,
		       b.pid IS NOT NULL   AS seen,
		       COALESCE(b.application_name, '') AS holder_app,
		       COALESCE(b.backend_type, '')     AS holder_type,
		       `+backgroundBackendSQL("b")+` AS background,
		       `+clientAddrVisibleSQL("b")+` AS visible,
		       `+backendOnThisHostSQL("b")+` AS this_host
		FROM pg_stat_activity a
		CROSS JOIN `+probingSessionSQL("$1", "$2")+`
		CROSS JOIN LATERAL unnest(pg_blocking_pids(a.pid)) AS bp(pid)
		LEFT JOIN pg_stat_activity b ON b.pid = bp.pid
		WHERE a.datname = current_database()
		  AND a.application_name LIKE 'aveloxis-%'
		  AND a.wait_event_type = 'Lock'
		  AND a.state = 'active'
		ORDER BY a.pid, bp.pid`, asIfFrom, HostMarker())
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			logger.Warn("migration blocker poll failed", "error", err)
		}
		return
	}
	defer rows.Close()
	type waiter struct {
		query                                     string
		local, other, background, hidden, unknown []int
		localApps, otherApps, hiddenApps          []string
		backgroundTypes                           []string
	}
	var order []int
	// partial marks a cycle whose row set could not be read in full.
	// Round-11 finding 3: the scan-failure arm used to `return`, which
	// threw away every waiter already accumulated — while the log line
	// promised an INCOMPLETE report, not no report, and the holder PIDs
	// are exactly what an operator needs during a blocked migration.
	// Flag-and-fall-through rather than a keep-going arm: `break` and
	// `continue` are banned from this loop (round-3 finding 2 — a
	// keep-going arm is how a failed read became "no blocker"), and a
	// failed Scan leaves the pgx iterator in an error state, so
	// rows.Next() ends the loop on its own and rows.Err() carries the
	// cause.
	partial := false
	waiters := map[int]*waiter{}
	for rows.Next() {
		var waiterPid, holder int
		var waiterQuery, holderApp, holderType string
		var present, seen, background, visible, thisHost bool
		if err := rows.Scan(&waiterPid, &present, &waiterQuery, &holder, &seen, &holderApp, &holderType, &background, &visible, &thisHost); err != nil {
			logger.Warn("migration blocker poll: row read failed — this cycle's report is incomplete", "error", err)
			partial = true
		} else if !present {
			// Round-11 finding 9: with no row for this session every
			// holder would be placed on THIS host and offered for
			// termination — the incident's own shape. Say so; render
			// nothing.
			logger.Warn("migration blocker poll: this session has no pg_stat_activity row, so no holder can be placed on this host — reporting nothing this cycle")
			return
		} else {
			w := waiters[waiterPid]
			if w == nil {
				w = &waiter{query: waiterQuery}
				waiters[waiterPid] = w
				order = append(order, waiterPid)
			}
			switch {
			case !seen:
				w.unknown = append(w.unknown, holder)
			case background:
				// Round-8 finding 3, BEFORE the visibility check: a
				// background worker has no client address to compare and no
				// role to re-check as, so it needs its own arm rather than
				// the hidden bucket's "re-check as that role". The verdict is
				// backgroundBackendSQL (SR-17) — backend_type decides
				// whenever it is visible, usename only when it is not.
				// usename alone would be wrong: a client backend in
				// `state = 'starting'` carries a VISIBLE
				// backend_type = 'client backend' with usename, usesysid and
				// datname all NULL (measured), and the round-8 first draft
				// labeled exactly that row a background worker.
				w.background = append(w.background, holder)
				w.backgroundTypes = append(w.backgroundTypes, holderType)
			case !visible:
				w.hidden = append(w.hidden, holder)
				w.hiddenApps = append(w.hiddenApps, holderApp)
			case thisHost:
				w.local = append(w.local, holder)
				w.localApps = append(w.localApps, holderApp)
			default:
				w.other = append(w.other, holder)
				w.otherApps = append(w.otherApps, holderApp)
			}
		}
	}
	if err := rows.Err(); err != nil {
		if errors.Is(err, context.Canceled) {
			// Shutdown: nothing to report, and a WARN would be noise.
			return
		}
		// A failed Scan above already logged this same error (it leaves
		// the iterator in an error state, which is what ends the loop),
		// so log only when the iteration is the FIRST thing to fail.
		if !partial {
			logger.Warn("migration blocker poll: iteration failed — this cycle's report is incomplete", "error", err)
		}
		partial = true
	}
	for _, pid := range order {
		w := waiters[pid]
		logger.Warn("migration blocked on lock — investigate the holder PID(s)",
			"waiter_pid", pid,
			"holder_pids_this_host", w.local,
			"holder_apps_this_host", w.localApps,
			"holder_pids_other_addresses", w.other,
			"holder_apps_other_addresses", w.otherApps,
			"holder_pids_background", w.background,
			"holder_types_background", w.backgroundTypes,
			"holder_pids_hidden", w.hidden,
			"holder_apps_hidden", w.hiddenApps,
			"holder_pids_unseen", w.unknown,
			"waiter_query_prefix", w.query,
			"report_incomplete", partial,
			"hint", blockerAdvice(holderBuckets{
				thisHost:   w.local,
				otherAddr:  w.other,
				background: w.background,
				hidden:     w.hidden,
				unseen:     w.unknown,
			}))
	}
}

// seedCapacitySettings inserts the capacity settings row once (the
// contact address; the sign-up quota's secret is per UTC day, in
// signup_key_secrets) and each quota's row with its shipped value and mode. The API-token hour
// keeps a value an administrator saved in 0.29.82–0.29.88 (the API tokens
// page's default, api_token_settings.updated_by set); otherwise it takes
// the new shipped 1,000 (operator 2026-10-10: 5,000 was too high).
func seedCapacitySettings(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	err := retryOnDeadlock(ctx, logger, "v0.29.89 seed capacity", func() error {
		if _, err := pg.pool.Exec(ctx, `
			INSERT INTO aveloxis_ops.capacity_settings (id, contact_email)
			VALUES (1, $1) ON CONFLICT (id) DO NOTHING`, seedCapacityContactPlaceholder); err != nil {
			return err
		}
		for _, name := range capacity.QuotaNames() {
			q := capacity.Shipped[name]
			if _, err := pg.pool.Exec(ctx, `
				INSERT INTO aveloxis_ops.capacity_quotas (name, allowed, mode) VALUES ($1, $2, $3)
				ON CONFLICT (name) DO NOTHING`, name, q.Allowed, string(q.Mode)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		logger.Error("schema migration error", "step", "v0.29.89 seed capacity", "error", err)
		*errs = append(*errs, fmt.Errorf("seed capacity: %w", err))
		return
	}
	// An API-token hourly default an administrator saved in 0.29.82-0.29.88
	// moves into its quota row, once (ledgered: a later migrate must never
	// overwrite a Capacity-page edit). Only onto a quota row nobody has
	// saved (L10 r2 F1: a pre-release 0.29.89 moved the value without a
	// ledger entry, and its row must not be reset from the re-added column).
	// Not the old shipped 5,000 (L10 r2 F2): 0.29.82-0.29.88 saved both
	// columns on any edit, so a lifetime-only edit stored 5,000 with
	// updated_by set; the operator lowered the default to 1,000 because
	// 5,000 was too high, and a deliberate 5,000 cannot be told apart (the
	// deploy note says to set it again on the Capacity page). The old
	// column stays as the rollback mirror (writeCapacityQuotasTx keeps it
	// current).
	// A pre-release 0.29.89 kept one sign-up secret beside the keys it made
	// (ASVS review I1: any database reader could invert them); the daily
	// secret replaces it, and the old one is removed. Its NOT NULL address
	// key becomes clearable, and the sealed envelope is added.
	execMigrationStep(ctx, pg, logger, errs, "v0.29.89 remove the single sign-up secret",
		`ALTER TABLE aveloxis_ops.capacity_settings DROP COLUMN IF EXISTS address_key_secret`)
	execMigrationStep(ctx, pg, logger, errs, "v0.29.89 make the sign-up address key clearable",
		`ALTER TABLE aveloxis_ops.account_signups ALTER COLUMN address_key DROP NOT NULL`)
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.account_signups", "address_sealed", "BYTEA")
	// A database a pre-release 0.29.89 migrated has user_capacity without
	// the repo_links_per_day override (SR-8: CREATE TABLE IF NOT EXISTS is a
	// no-op there).
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.user_capacity", "links_per_day",
		"INT CHECK (links_per_day > 0)")
	// A database a pre-release 0.29.89 migrated lost the column (that build
	// dropped it); put it back before the move reads it.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_ops.api_token_settings", "default_rate_limit_per_hour",
		"INT NOT NULL DEFAULT 1000 CHECK (default_rate_limit_per_hour > 0)")
	runOnceStep(ctx, pg, logger, errs, "v0.29.89 move the API-token hourly default into the token_requests_per_hour quota", `
		UPDATE aveloxis_ops.capacity_quotas q SET allowed = s.default_rate_limit_per_hour,
		       updated_by = s.updated_by, updated_at = s.updated_at
		FROM aveloxis_ops.api_token_settings s
		WHERE q.name = 'token_requests_per_hour' AND q.updated_by IS NULL
		  AND s.id = 1 AND s.updated_by IS NOT NULL AND s.default_rate_limit_per_hour <> 5000`)
	// The mirror follows the stored quota on every migrate (idempotent).
	execMigrationStep(ctx, pg, logger, errs, "v0.29.89 sync the API-token hourly default rollback mirror", `
		UPDATE aveloxis_ops.api_token_settings s SET default_rate_limit_per_hour = q.allowed
		FROM aveloxis_ops.capacity_quotas q
		WHERE s.id = 1 AND q.name = 'token_requests_per_hour' AND s.default_rate_limit_per_hour IS DISTINCT FROM q.allowed`)
}

// seedAPITokenSettingsSQL inserts the one settings row, with the shipped
// limits as numbers.
func seedAPITokenSettingsSQL() string {
	return fmt.Sprintf(`INSERT INTO aveloxis_ops.api_token_settings (id, default_rate_limit_per_hour, default_lifetime_days)
		VALUES (1, COALESCE((SELECT allowed FROM aveloxis_ops.capacity_quotas WHERE name = 'token_requests_per_hour'), %d), %d)
		ON CONFLICT (id) DO NOTHING`,
		capacity.Shipped[capacity.QuotaTokenRequestsPerHour].Allowed, DefaultAPITokenLifetimeDays)
}

// seedAPITokenSettings (v0.29.82) seeds the API-token defaults' one row —
// since 0.29.89 only the lifetime (30 days) is decided here; the
// allowances are quotas. Never overwrites an edit.
//
// v0.29.97: the row carries the rollback mirror too. A schema born on
// 0.29.82–0.29.88 declares default_rate_limit_per_hour NOT NULL with no
// default (schema.sql gained DEFAULT 1000 in 0.29.89, and
// addColumnIfMissing above is a no-op on a column that exists), so the
// 0.29.89–0.29.96 seed — which stopped supplying the column — failed with
// 23502 on every such fleet whose row 1 was not there yet (the operator's
// 2026-10-17 migrate on 0.29.96). The INSERT supplies the shipped hourly
// allowance (the mirror's own sync step then follows the stored quota on
// every migrate), and the column gets the default schema.sql declares.
func seedAPITokenSettings(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	execMigrationStep(ctx, pg, logger, errs, "v0.29.97 default_rate_limit_per_hour carries the default schema.sql declares",
		`ALTER TABLE aveloxis_ops.api_token_settings ALTER COLUMN default_rate_limit_per_hour SET DEFAULT 1000`)
	// The mirror is born equal to the STORED hourly quota (an edited value
	// too — review B3: the mirror sync runs before this seed, so a row born
	// with the shipped value was wrong until the next migrate), the shipped
	// value only when the quota row is absent.
	execMigrationStep(ctx, pg, logger, errs, "v0.29.82 seed api_token_settings",
		seedAPITokenSettingsSQL())
}

// execMigrationStep runs a schema-changing SQL statement, logging the
// step at INFO before and recording any error in the collector. Used
// by RunMigrations for ALTER TABLE / CREATE INDEX / etc. statements
// where pre-v0.19.4 the err was discarded entirely.
func execMigrationStep(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error, label, sql string) {
	err := retryOnDeadlock(ctx, logger, label, func() error {
		_, err := pg.pool.Exec(ctx, sql)
		return err
	})
	if err == nil {
		return
	}
	logger.Error("schema migration error", "step", label, "error", err)
	*errs = append(*errs, fmt.Errorf("%s: %w", label, err))
}

// deadlockRetries bounds retryOnDeadlock.
const deadlockRetries = 3

// retryOnDeadlock runs fn, retrying a deadlock (SQLSTATE 40P01) up to
// deadlockRetries times with a growing pause, and returns fn's last error.
// v0.27.18 introduced the retry for execMigrationStep: migration DDL/DML can
// deadlock against ordinary concurrent statements — observed as the
// TestRunJobLifecycleEndToEnd flake when parallel test packages migrated
// one scratch database, and equally possible in production when `aveloxis
// migrate` runs beside a live serve. Postgres kills ONE victim, so a retry
// of an idempotent step (every step's contract, v0.19.4) is safe and almost
// always succeeds; any other error returns at once. Worklist item 37
// (v0.29.68) made it the one retry the three step helpers share —
// execMigrationStep, the CONCURRENTLY index builds and the ADD COLUMN
// steps, which ran a bare Exec (the 2026-09-18 flake class was theirs).
// The one-shot dedup and cleanup functions still run their own statements
// directly (recorded at worklist item 37). A cancelled context abandons the
// pause and returns the deadlock.
func retryOnDeadlock(ctx context.Context, logger *slog.Logger, label string, fn func() error) error {
	var err error
	for attempt := 0; attempt <= deadlockRetries; attempt++ {
		if err = fn(); err == nil {
			return nil
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "40P01" || attempt == deadlockRetries {
			return err
		}
		logger.Warn("schema migration step deadlocked — retrying (idempotent step, deadlock victim is safe to re-run)",
			"step", label, "attempt", attempt+1)
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(attempt+1) * 500 * time.Millisecond):
		}
	}
	return err
}

// stampSchemaVersion writes the current ToolVersion into schema_meta.
// Called at the end of RunMigrations so the version reflects the latest
// successful migration, not just a binary update.
//
// FAIL-CLOSED as of v0.29.4 (Copilot round 1 on PR #197, finding 2).
// Through v0.29.3 a failed stamp was a WARN: the stamp's only consumers
// were CheckSchemaVersion's advisory warning and the v0.27.131 fast
// path, so a stale stamp cost one extra full (idempotent) migration run
// and nothing else. v0.29.4 promoted the stamp to EVIDENCE —
// deployStepsProvablyUnrun reads it as proof that a migration of THIS
// binary completed here and refuses `start serve` when it is behind. A
// swallowed stamp failure therefore makes the gate's premise false in
// exactly the direction that hurts: a fleet that DID migrate is told
// "no migration of this binary has completed here", and the operator's
// visible remedy is a full re-run (hours at fleet scale).
//
// The zero-rows arm is the second silent-failure shape: `UPDATE ...
// WHERE id = TRUE` against a missing row SUCCEEDS and stamps nothing.
// The base schema DDL seeds that row (schema.sql, INSERT ... ON
// CONFLICT DO NOTHING) and runs before every step here, so zero rows is
// impossible on a healthy path — which is precisely why it must be an
// error rather than a silent no-op.
func stampSchemaVersion(ctx context.Context, pg *PostgresStore, logger *slog.Logger) error {
	tag, err := pg.pool.Exec(ctx, `
		UPDATE aveloxis_ops.schema_meta
		SET schema_version = $1, migrated_at = NOW()
		WHERE id = TRUE`, ToolVersion)
	if err != nil {
		logger.Error("failed to stamp schema version — the deploy gate reads this stamp as proof a migration of this binary completed here",
			"schema_version", ToolVersion, "error", err)
		return fmt.Errorf("stamp schema version %s: %w", ToolVersion, err)
	}
	if tag.RowsAffected() == 0 {
		logger.Error("schema version stamp matched no row in aveloxis_ops.schema_meta (id = TRUE) — nothing was stamped",
			"schema_version", ToolVersion)
		return fmt.Errorf("stamp schema version %s: no aveloxis_ops.schema_meta row (id = TRUE) to stamp", ToolVersion)
	}
	return nil
}

// SchemaVersion is schemaVersionProbe for callers outside the package
// (the `aveloxis start serve` deploy gate, v0.29.4) — the error arm
// kept, so a failed read never reads as "unstamped".
func (s *PostgresStore) SchemaVersion(ctx context.Context) (string, error) {
	return s.schemaVersionProbe(ctx)
}

// ErrOtherServeConnected is the serve-startup refusal: another
// aveloxis-serve is connected to this database while this binary's
// schema stamp is not in place. Wrapped by startupMigrateRefusal.
var ErrOtherServeConnected = errors.New("another aveloxis-serve is connected to this database")

// ErrSecondServeRefused is the 2026-09-11 (F3) refusal: another
// aveloxis-serve is connected AND this binary's stamp is current, so
// nothing needs migrating — the objection is to the second SCHEDULER
// itself, not to a migration.
//
// A DISTINCT sentinel from ErrOtherServeConnected on purpose. That one
// guards a serve that would run a FULL migration beside a live fleet,
// which is the base-DDL deadlock of the 2026-09-09 incident; this one
// guards two schedulers competing for one queue and key pool. They have
// different overrides (--allow-second-serve reaches only this one) and
// different remedies, and a shared sentinel would let a future caller's
// errors.Is widen one into the other.
var ErrSecondServeRefused = errors.New("another aveloxis-serve is already connected to this database")

// A positive other-serve read is CONFIRMED by re-probing before it
// refuses a serve start (round-2 finding 1, reproduced at 1-3 % per
// fresh pool): the pool constructs its own connections in the
// background (MinConns at creation, refills later), and such a backend
// is visible in pg_stat_activity — tagged aveloxis-serve — from its
// startup packet, yet joins backendPIDs only when AfterConnect fires
// after the TLS + SCRAM handshake. A single probe inside that window
// counts our own connection as another serve. The window is one
// handshake: milliseconds on loopback, tens to a few hundred ms across
// a LAN, so 8 x 250 ms = 2 s is an order of magnitude above the slowest
// realistic handshake; it is paid only on a positive read, and a real
// serve stays connected through it.
const (
	otherServeConfirmAttempts = 8
	otherServeConfirmInterval = 250 * time.Millisecond
)

// confirmOtherServe re-runs probe while it reads positive: the first
// negative clears it (our own connection registered), the first error
// surfaces (SR-5), and only attempts consecutive positives confirm.
func confirmOtherServe(probe func() (bool, error), attempts int, sleep func()) (bool, error) {
	for i := 1; ; i++ {
		other, err := probe()
		if err != nil || !other {
			return other, err
		}
		if i >= attempts {
			return true, nil
		}
		sleep()
	}
}

// otherServeProbeHook is a test seam: called after every confirmation
// probe with the 1-based attempt number. nil in production. It lets a
// test register a backend as the pool's own BETWEEN probes — what
// AfterConnect does for a MinConns connection mid-confirmation — and
// prove the next probe excludes it.
var otherServeProbeHook func(attempt int)

// The address-tag vocabulary. ONE spelling (SR-17): the listing SQL in
// otherServeAddressesFrom RENDERS these tags and OtherServe.Advice
// BRANCHES on them (round-11 finding 1), so a change to one spelling
// without the other would silently withdraw — or silently restore — the
// wrong-command verdict.
//
// What the tags MEAN, since the host verdict stopped being a pure
// address comparison (v0.29.4 rounds 12-13): they label
// backendOnThisHostSQL's verdict, not a diff of the address text. The
// verdict is the client-address rule vetoed by the `@host` marker, so
// on a pooled deployment a backend can render as
// `10.0.0.99 (other address)` beside an address string identical to
// the reader's own — the marker is what separated them, and that is
// the case the tag exists to surface. The strings are deliberately
// unchanged: they are pinned against docs/guide/commands.md by
// TestOtherServeVerdictMatchesTheDocs and quoted in two runbooks, and
// both now say what the label reports.
const (
	thisHostTag     = " (this host)"
	otherAddressTag = " (other address)"
)

// OtherServe is a sighting of another aveloxis-serve on this database:
// whether one is connected (confirmed per confirmOtherServe), where
// its backends connect from — each address carrying the code's own
// this-host verdict (sameClientHostSQL, SR-17) — and, when the
// listing failed after a confirmed positive, that error. ONE type for
// the serve startup gate and the `start serve` gate (round-6 finding
// 3: two compositions had two policies).
type OtherServe struct {
	Connected bool
	From      []string
	ListErr   error
}

// Describe renders WHERE the other serve connects from — the addresses
// with their verdicts, or an honest "unrecorded" when the listing
// failed or found nothing, never an empty list (round-6 finding 4).
// The callers say "from" (round 7: the fast-path attr read
// from="from ::1 (this host)").
func (o OtherServe) Describe() string {
	switch {
	case len(o.From) > 0:
		return strings.Join(o.From, ", ")
	case o.ListErr != nil:
		return fmt.Sprintf("an unrecorded address (listing failed: %v)", o.ListErr)
	default:
		return "an unrecorded address"
	}
}

// Advice renders the shared operator verdict for a sighting: how to read
// what Describe() just printed, and what to do about it. It is the ONE
// spelling (SR-17) — the fast-path WARN, the startup-migration refusal
// and the `aveloxis start serve` deploy-gate note all compose it, so the
// three cannot drift apart the way they had by v0.29.4 round 8 (two said
// `aveloxis scancode-worker`, one said `aveloxis start scancode-worker`;
// both are real commands, so nothing caught it — the pins match
// SUBSTRINGS and each pinned what its own site happened to say).
//
// The wording is the DOCS inference chain, matching
// docs/guide/commands.md: normally the primary, SO this host is running
// the wrong command (X is the alternative). Round-10 finding 1 (L9):
// round 9 consolidated the three sites onto the ASSERTIVE form (this
// host IS running the wrong command, use X instead), which asserts what
// the code cannot know — sameClientHostSQL knows only that a backend
// connects from a DIFFERENT client address, never which host holds the
// primary. Reverse chair: a runner starts serve first, the primary
// restarts, and the PRIMARY is the one tagged (other address) and told
// it is running the wrong command. The hedge propagates through the
// "so" to the consequent, which is exactly the claim being hedged.
//
// The command form is `aveloxis start scancode-worker`: the mistake this
// verdict corrects is a MANAGED start (`aveloxis start serve`), so the
// correction belongs in the same idiom, and it is the form
// docs/guide/commands.md already uses for this exact verdict. The bare
// `aveloxis scancode-worker` is the foreground/systemd form, documented
// in the dedicated-host recipe.
//
// The receiver is LOAD-BEARING (round-10 finding 3, L9). When the
// listing failed or found nothing, Describe() renders "an unrecorded
// address" — there are no tags on screen, and a legend for tags that
// were never printed is advice about output the operator cannot see.
// That branch states the same two readings without the tag framing.
//
// A THIRD branch (round-11 finding 1, the same class one branch over):
// the verdict is warranted by an (other address) ENTRY, not by a
// non-empty listing. otherServeAddressesFrom tags every address with
// the code's own verdict, and a sighting whose entries are ALL
// "(this host)" is reachable and documented — round-8 finding 4: a
// "(this host)" entry is equally a serve STILL RUNNING here, and a
// foreground `aveloxis serve` beside a running one is reachable. On a
// primary restarting beside its own draining backends the len(From)>0
// branch therefore led with "this host is running the wrong command"
// for a tag that was never printed, and the fast-path WARN's tail then
// added "`aveloxis stop serve` on this host is the way to back out" —
// telling the operator to stop the primary. The same holds for an
// all-HIDDEN sighting: a backend whose address this role cannot see
// carries no verdict at all (round-7 finding 1), so reading it as the
// primary is exactly the inference the hidden bucket exists to refuse.
//
// Callers own the tail: the fast-path WARN says the two schedulers
// compete AND that this serve is starting anyway; the refusal says how
// to clear the draining case and names the ladder. Neither tail belongs
// here — "stop this serve" is true only where serve is still starting.
func (o OtherServe) Advice() string {
	if len(o.From) == 0 {
		return "Another serve is normally the primary, so this host is running the wrong command (`aveloxis start scancode-worker` is the alternative); it may instead be a serve on THIS host — either one still running (check `ps` and the pidfile — only `aveloxis start` refuses to double-start) or a backend of one just stopped here, still draining (`aveloxis stop` reports those)."
	}
	if !hasOtherAddressEntry(o.From) {
		return "Every listed entry is a serve on THIS host, or an address this role cannot see, so nothing here identifies the primary. A (this host) entry is a serve on THIS host: either one still running (check `ps` and the pidfile — only `aveloxis start` refuses to double-start) or a backend of one just stopped here, still draining (`aveloxis stop` reports those). An entry whose client address is not visible carries NO verdict — re-check as the role it names, or as a role holding pg_read_all_stats, before reading it as another host's."
	}
	return "An (other address) entry is normally the primary, so this host is running the wrong command (`aveloxis start scancode-worker` is the alternative). A (this host) entry is a serve on THIS host: either one still running (check `ps` and the pidfile — only `aveloxis start` refuses to double-start) or a backend of one just stopped here, still draining (`aveloxis stop` reports those)."
}

// hasOtherAddressEntry reports whether any listed address carries the
// tag that identifies a DIFFERENT client address — the one datum in the
// listing that can indicate the primary.
func hasOtherAddressEntry(from []string) bool {
	for _, a := range from {
		if strings.Contains(a, otherAddressTag) {
			return true
		}
	}
	return false
}

// OtherServeConnected is otherServeSighting for callers outside the
// package (the `aveloxis start serve` gate's note, v0.29.4 round 4).
func (s *PostgresStore) OtherServeConnected(ctx context.Context) (OtherServe, error) {
	return s.otherServeSighting(ctx)
}

// otherServeSighting is the ONE confirm-then-list composition (SR-17):
// the probe decides (its error is the error), the listing only
// annotates — a listing failure after a confirmed positive rides
// OtherServe.ListErr and never downgrades the sighting to "unknown".
func (s *PostgresStore) otherServeSighting(ctx context.Context) (OtherServe, error) {
	other, err := s.otherServeConnected(ctx)
	if err != nil || !other {
		return OtherServe{Connected: other}, err
	}
	from, lerr := s.otherServeAddresses(ctx)
	return OtherServe{Connected: true, From: from, ListErr: lerr}, nil
}

// otherServeAddresses lists from the session's REAL address (a nil
// override); only the behavioral test drives the seam.
func (s *PostgresStore) otherServeAddresses(ctx context.Context) ([]string, error) {
	return s.otherServeAddressesFrom(ctx, nil)
}

// otherServeAddressesFrom lists the distinct client addresses of the
// aveloxis-serve backends beyond this process's own pool, each tagged
// with the code's own verdict (backendOnThisHostSQL, SR-17) — the datum
// that tells the primary ("other address": wrong command on this host)
// from a backend of a serve on THIS host ("this host"), round-5
// finding 5 and round-6 finding 6. A unix-socket backend reads "local
// socket". A backend of another role whose address this role cannot see
// (round-7 finding 1) is said to be hidden, with the way to a verdict —
// never "this host", never "local socket". asIfFrom overrides the
// session's address for the behavioral test (round-7 finding 3: the
// other-address arm cannot be produced from one machine). A listing
// that fails mid-iteration returns NO list (round-7 finding 4): a
// partial list would render as complete.
//
// The connection is ACQUIRED BEFORE the own-PID set is snapshotted
// (round-8 finding 5): the pool creates backends on demand, and a
// backend is tagged in pg_stat_activity from its startup packet but
// joins backendPIDs only after AfterConnect, so a set read before the
// acquire can miss the very connection this query then runs on — the
// v0.28.18 twelfth-pass rule its sibling serveBackendsBeyondOwnPool
// obeys by re-reading per probe. Acquiring first is sufficient for
// THIS connection: pgxpool runs AfterConnect — the hook that registers
// the PID — as part of establishing a connection, so a connection that
// Acquire has returned is already in the set. A pg_backend_pid() belt
// would be redundant here and would put a second spelling of the
// probing session in the package (SR-17, pinned).
//
// Residual, stated rather than claimed closed: a MinConns refill
// completing between the snapshot and the read can still add one of
// our own addresses. It cannot invent a sighting — the listing runs
// only on an already-confirmed positive — and both readings of a
// "(this host)" entry are now spelled out wherever one is printed
// (round-8 finding 4).
func (s *PostgresStore) otherServeAddressesFrom(ctx context.Context, asIfFrom *string) ([]string, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	own := s.ownBackendPIDs()
	if own == nil {
		own = []int32{}
	}
	rows, err := conn.Query(ctx, `
		SELECT DISTINCT me.present, CASE
		         WHEN NOT `+clientAddrVisibleSQL("a")+` THEN 'a backend of role ' || COALESCE(a.usename::text, '?') || ' (client address not visible to role ' || current_user::text || ': pg_stat_activity shows the address of a session only to roles that HOLD the privileges of that session owner role, and to roles that hold pg_read_all_stats privileges; connect as that role, or GRANT pg_read_all_stats TO this role — a plain grant to a role with INHERIT, since a NOINHERIT member holds none of its privileges and still reads NULL)'
		         WHEN `+backendOnThisHostSQL("a")+` THEN COALESCE(host(a.client_addr), 'local socket') || '`+thisHostTag+`'
		         ELSE COALESCE(host(a.client_addr), 'local socket') || '`+otherAddressTag+`'
		       END
		FROM pg_stat_activity a
		CROSS JOIN `+probingSessionSQL("$3", "$4")+`
		WHERE a.datname = current_database() AND `+appNamePrefixSQL("a.application_name")+` = $1
		  AND a.pid <> ALL($2::int4[])
		ORDER BY 2`, ServeApplicationName, own, asIfFrom, HostMarker())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		var present bool
		if err := rows.Scan(&present, &a); err != nil {
			return nil, err
		}
		if !present {
			return nil, fmt.Errorf("this session has no pg_stat_activity row, so no address can be tagged (this host)/(other address)")
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// otherServeConnected runs the shared other-serve probe (SR-17 — the
// list-dedup gate's serveBackendsBeyondOwnPool, own pool excluded by
// server PID) on an ACQUIRED CONNECTION of its own — the probe needs one
// session for its snapshot-clear-then-read pair, not a transaction —
// confirming a positive per confirmOtherServe. Acquire, not Begin
// (round-11 finding 8): the confirmation loop runs ~1.75 s on a
// positive, and a transaction held across it sits idle-in-transaction
// pinning xmin on every affected serve start, while a cancellation
// leaves Rollback(dead ctx) failing so pgx destroys the pooled
// connection. In autocommit each statement gets a fresh activity view
// anyway; the clear stays because the shared probe also runs inside the
// dedup transaction, where it is load-bearing.
//
// The own-PID set is passed as a METHOD VALUE and re-read on every probe
// (round-3 finding 1): a snapshot hoisted out of the loop would keep
// counting our own connection after it registered.
func (s *PostgresStore) otherServeConnected(ctx context.Context) (bool, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return false, fmt.Errorf("acquire other-serve probe connection: %w", err)
	}
	defer conn.Release()
	attempt := 0
	return confirmOtherServe(
		func() (bool, error) {
			other, err := serveBackendsBeyondOwnPool(ctx, conn, s.ownBackendPIDs)
			attempt++
			if otherServeProbeHook != nil {
				otherServeProbeHook(attempt)
			}
			return other, err
		},
		otherServeConfirmAttempts,
		func() {
			select {
			case <-ctx.Done():
			case <-time.After(otherServeConfirmInterval):
			}
		})
}

// DeployStepsAdvice is what every schema-behind message tells the operator
// to run. A release's deploy checklist can differ from the standard ladder
// (v0.29.57 migrates WITHOUT --skip-views, because only a plain migrate
// applies a changed view definition), and this package cannot see the
// checklists, so the messages point at `aveloxis deploy-checklist
// --pending`, which prints every release's steps this database still needs
// (the start gate's range, PR #218 fix review r3 — the binary's own list
// missed a skipped release's plain migrate) and ends by naming the migrate.
const DeployStepsAdvice = "the steps `aveloxis deploy-checklist --pending` prints, with the migrate its last line names (`aveloxis migrate --skip-views` if it prints none)"

// startupMigrateRefusal is the pure decision behind the serve-startup
// gate: with another serve connected, a stamp that is not this
// binary's (missing, different, or unreadable — the read error is
// shown, never folded into "unstamped") refuses; alone, the full run
// proceeds as it always has.
func startupMigrateRefusal(stamp string, stampErr error, sight OtherServe) error {
	if !sight.Connected {
		return nil
	}
	var stampDesc string
	switch {
	case stampErr != nil:
		stampDesc = fmt.Sprintf("the schema stamp could not be read (%v)", stampErr)
	case stamp == "":
		stampDesc = "the database carries no schema stamp"
	default:
		stampDesc = fmt.Sprintf("the schema stamp is %s", stamp)
	}
	return fmt.Errorf("%w (from %s) and %s while this binary is %s — refusing to run the startup migration beside it (a full pass takes ACCESS EXCLUSIVE locks a live fleet's workers deadlock against). %s If it is draining, retrying once it clears is enough. Otherwise run the upgrade ladder from the primary: `aveloxis stop all`, then %s, then `aveloxis start all`",
		ErrOtherServeConnected, sight.Describe(), stampDesc, ToolVersion, sight.Advice(), DeployStepsAdvice)
}

// schemaVersionProbe reads the stamp with the error arm kept (SR-5: a
// lookup ERROR is not "no"). Its predecessor GetSchemaVersion (deleted in
// stage 0.5 of summary/59) mapped EVERY failure to "", and runOnceSeedIfApplied reads "" as "no stamp,
// so the step has not run" — a transient catalog or connection error
// during migrate therefore re-flagged the ENTIRE GitLab fleet for a
// full recollect, which is the outcome the seed exists to prevent.
// ErrNoRows and an absent schema_meta (42P01, pre-v0.14.5) are the
// only definitive absences; everything else is a failed read.
func (s *PostgresStore) schemaVersionProbe(ctx context.Context) (string, error) {
	return schemaVersionOf(ctx, s.pool)
}

// schemaVersionOf is the one reader of a database's schema stamp
// (schemaVersionProbe, and CatalogDiff for each side): "" when the database
// is definitively unstamped (no row, or no schema_meta at all), the error for
// any other failure (SR-5).
func schemaVersionOf(ctx context.Context, q lockQuerier) (string, error) {
	var version string
	err := q.QueryRow(ctx,
		`SELECT schema_version FROM aveloxis_ops.schema_meta WHERE id = TRUE`,
	).Scan(&version)
	if err == nil {
		return version, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil // definitively unstamped
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
		return "", nil // schema_meta does not exist: pre-v0.14.5 database
	}
	return "", err
}

// CheckSchemaVersion compares the database schema stamp against the running
// binary's ToolVersion and logs an ERROR (since v0.20.15) when the stamp is
// behind the binary, when there is no stamp, or when the stamp cannot be
// read; a stamp AHEAD of the binary (a rollback) is a WARN and the process
// proceeds, since the schema has every column the older binary knows (PR
// #218 review B9). Called by the
// non-migrating commands (web, api, scancode-worker) so the operator gets a
// clear signal to run the release's deploy steps; since v0.29.4 a bare
// `start serve` refuses while the stamp is behind, so restarting serve is
// not the remedy.
func (s *PostgresStore) CheckSchemaVersion(ctx context.Context, logger *slog.Logger) {
	// schemaVersionProbe keeps the error arm: the former GetSchemaVersion
	// mapped every read failure to "", which reported a timeout or a missing grant as "migrate
	// has not run" (SR-5, v0.29.57 L10 round 3).
	stamp, err := s.schemaVersionProbe(ctx)
	logSchemaVersionCheck(logger, stamp, err)
}

// logSchemaVersionCheck is CheckSchemaVersion's verdict on a stamp read,
// split out so what it LOGS is testable without a database (v0.29.57: the
// messages and their action attribute point at the release's deploy steps).
func logSchemaVersionCheck(logger *slog.Logger, dbVersion string, readErr error) {
	if readErr != nil {
		if errors.Is(readErr, context.Canceled) {
			return // shutdown during startup, not a finding
		}
		logger.Error("schema version could not be read — this process cannot tell whether this binary's migration has run. Check the database connection and that this role can read aveloxis_ops.schema_meta; if the schema turns out to be behind, run "+DeployStepsAdvice+", then restart.",
			"error", readErr,
			"binary_version", ToolVersion)
		return
	}
	if dbVersion == "" {
		// schema_meta is empty — either migrate has never run or
		// the row was deleted. Either way the binary is about to
		// query columns/tables that may not exist. v0.20.15
		// bumped this from WARN to ERROR after a production
		// incident where the WARN was missed and the next hour
		// produced repeated `column "email_pending" does not
		// exist` runtime errors.
		logger.Error("schema version unknown — `aveloxis migrate` has not run against this database. Run "+DeployStepsAdvice+", then restart this process. Without it, queries against columns added by recent migrations (e.g. users.email_pending from v0.20.4) will fail at runtime.",
			"action", DeployStepsAdvice)
		return
	}
	if dbVersion != ToolVersion {
		// v0.20.15: ERROR not WARN. The binary is about to
		// query columns/tables that the deployed schema may
		// not have. The recovery action is in the message so
		// operators reading the log don't have to dig through
		// docs.
		if SchemaVersionAtLeast(dbVersion, ToolVersion) {
			// An older binary against a newer schema (a rollback): it
			// proceeds — the schema has every column it knows.
			logger.Warn("schema version ahead of this binary — an older binary is running against a newer schema (a rollback?); it proceeds",
				"db_schema_version", dbVersion,
				"binary_version", ToolVersion)
			return
		}
		logger.Error("schema version mismatch — `aveloxis migrate` is required before this process can function correctly. Run "+DeployStepsAdvice+", then restart. Until then, queries against columns added by intervening migrations will fail at runtime (e.g. `column \"email_pending\" does not exist` was the 2026-05-13 production symptom).",
			"db_schema_version", dbVersion,
			"binary_version", ToolVersion,
			"action", DeployStepsAdvice)
	}
}

// toolVersionDefaultExpr is a (text) tool_version column's default for
// version v, as the sweep below sets it and as PostgreSQL renders it back: the
// one form the sweep writes and compares against, and CatalogDiff normalizes.
func toolVersionDefaultExpr(v string) string {
	return "'" + strings.ReplaceAll(v, "'", "''") + "'::text"
}

// toolVersionDefaultSQL sets the tool_version default of one table the
// catalog names; the names are quoted.
func toolVersionDefaultSQL(schema, name string) string {
	return fmt.Sprintf(
		`ALTER TABLE %s ALTER COLUMN tool_version SET DEFAULT %s`,
		quotedIdentifier(schema, name), toolVersionDefaultExpr(ToolVersion))
}

// setToolVersionDefaults updates the DEFAULT for every tool_version column to
// the current ToolVersion. This way new INSERTs that omit tool_version
// automatically get the correct value without needing it in every INSERT list.
// Only alters tables whose default doesn't already match, so on most startups
// this is a no-op.
func setToolVersionDefaults(ctx context.Context, pg *PostgresStore, logger *slog.Logger) {
	expectedDefault := toolVersionDefaultExpr(ToolVersion)
	rows, err := pg.pool.Query(ctx, `
		SELECT table_schema, table_name
		FROM information_schema.columns
		WHERE column_name = 'tool_version'
		  AND table_schema IN ('aveloxis_data', 'aveloxis_ops')
		  AND (column_default IS NULL OR column_default != $1)`,
		expectedDefault)
	if err != nil {
		// Best-effort by design (stale defaults only mean new rows
		// stamp the previous version), but never silent (v0.27.36).
		logger.Warn("tool_version default sweep: query failed", "error", err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var schema, name string
		if err := rows.Scan(&schema, &name); err != nil {
			logger.Warn("tool_version default sweep: scan failed", "error", err)
			continue
		}
		// The catalog's names, quoted as identifiers (0.29.211: they were
		// put into the statement as they came).
		table := schema + "." + name
		if _, err := pg.pool.Exec(ctx, toolVersionDefaultSQL(schema, name)); err != nil {
			logger.Warn("tool_version default sweep: alter failed", "table", table, "error", err)
		}
	}
	if err := rows.Err(); err != nil {
		logger.Warn("tool_version default sweep: iteration failed", "error", err)
	}
}

// addColumnIfMissing adds a column to a table if it doesn't exist.
// deduplicateCommits removes duplicate rows in the commits table and creates
// a unique index to prevent future duplicates. Previous versions had no
// ON CONFLICT clause on commit inserts, so re-collection runs created
// duplicate (repo_id, cmt_commit_hash, cmt_filename) rows.
func deduplicateCommits(ctx context.Context, pg *PostgresStore, logger *slog.Logger) {
	// A VALID unique index means dedup was already done. An INVALID one (an
	// interrupted CONCURRENTLY build) is not done: it falls through, and the
	// build below drops and rebuilds it (H-2).
	valid, err := validIndexExists(ctx, pg, "aveloxis_data", "idx_commits_repo_hash_file")
	if err != nil {
		logger.Warn("commit-dedup gate: index probe failed — skipping dedup this run", "error", err)
		return
	}
	if valid {
		return // already cleaned up
	}

	// Count duplicates to decide if we need to clean up.
	var dupCount int
	if err := pg.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT cmt_commit_hash, cmt_filename, repo_id
			FROM aveloxis_data.commits
			GROUP BY cmt_commit_hash, cmt_filename, repo_id
			HAVING COUNT(*) > 1
			LIMIT 1
		) sub`).Scan(&dupCount); err != nil {
		logger.Warn("commit-dedup gate: duplicate probe failed — skipping dedup this run", "error", err)
		return
	}

	if dupCount > 0 {
		logger.Info("deduplicating commits table (one-time migration)")
		// Delete duplicates, keeping the row with the lowest cmt_id.
		tag, err := pg.pool.Exec(ctx, `
			DELETE FROM aveloxis_data.commits
			WHERE cmt_id NOT IN (
				SELECT MIN(cmt_id)
				FROM aveloxis_data.commits
				GROUP BY repo_id, cmt_commit_hash, cmt_filename
			)`)
		if err != nil {
			logger.Warn("failed to deduplicate commits", "error", err)
			return
		}
		logger.Info("deduplicated commits", "rows_removed", tag.RowsAffected())
	}

	// Create the unique index now that duplicates are gone, through the one
	// CONCURRENTLY builder (it drops an INVALID leftover first). v0.20.1
	// uses CONCURRENTLY so the build doesn't ShareLock the commits table
	// while the scheduler runs. deduplicateCommits is warn-only (not
	// through the err-collector), so a failure is logged and retried by
	// the next migrate.
	var errs []error
	execCreateIndexConcurrently(ctx, pg, logger, &errs,
		"aveloxis_data", "idx_commits_repo_hash_file",
		`CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_commits_repo_hash_file
		 ON aveloxis_data.commits (repo_id, cmt_commit_hash, cmt_filename)`)
	for _, e := range errs {
		logger.Warn("failed to create commits unique index (warn-only — retried next migrate)", "error", e)
	}
}

// validIndexExists reports whether schema.name exists AND is valid. pg_indexes
// also lists an INVALID index — the leftover of an interrupted CREATE INDEX
// CONCURRENTLY — so a dedup gate that asked pg_indexes took a broken index as
// done and never rebuilt it (H-2). Only "no such index" (no rows) is false
// without an error; any other probe failure is the caller's error (SR-5).
func validIndexExists(ctx context.Context, pg *PostgresStore, schema, name string) (bool, error) {
	var valid bool
	err := pg.pool.QueryRow(ctx, `
		SELECT i.indisvalid
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indexrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 AND c.relname = $2`, schema, name).Scan(&valid)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return valid, nil
}

// ensureRepoGitCaseInsensitiveUnique creates the UNIQUE partial index
// uq_repos_repo_git_ci ON aveloxis_data.repos (LOWER(repo_git)) WHERE
// platform_id IN (1, 2) — the hard backstop that prevents case-variant
// duplicate repositories (GitHub/GitLab treat owner/repo paths
// case-insensitively; generic git hosts on platform 3 may legitimately
// be case-sensitive, so they are excluded and stay byte-exact-unique via
// the existing repos.repo_git UNIQUE constraint).
//
// Create-after-cleanup contract (mirrors deduplicateCommits: a unique
// index is created only after its duplicates are gone): the index is NOT in schema.sql
// and is only created once the fleet has ZERO case-dup groups. Unlike
// deduplicateCommits this function does NOT delete the duplicates itself
// — a duplicate repo pair carries full child-data trees whose merge is
// the operator-invoked `aveloxis dedup-repos` command's job. While
// duplicates remain, this function WARNs (naming the command) and skips.
//
// Deliberately warn-only (no *errs collector): a fleet with pending
// duplicates must still be able to start serve. The application-level
// resolution in FindRepoByURL/resolveCaseVariantURL keeps prevention
// best-effort until the index lands; the next migrate run after
// dedup-repos drains creates it.

// ensureLinkedMsgIDUnique (Copilot round 20 on PR #193): enforces
// one-notification-per-native-comment via a partial UNIQUE index on
// email_message.linked_msg_id. The two writers (UpsertJiraComment,
// LinkCommentNotificationToNative) use a NOT EXISTS anti-join to pick an
// unclaimed native comment, but that is check-then-act: two concurrent
// drains can both see the same native unclaimed and update DIFFERENT
// email_message rows toward it, then both commit under a non-unique index
// (duplicate provenance links, the recount then double-excludes). The
// unique index rejects the second commit with 23505, which the writers
// handle (skip / re-pick the next candidate). This REPLACES the earlier
// non-unique idx_email_message_linked_msg (retired; SR-4). SR-1: any
// existing duplicate claims are drained (keep the lowest email_message_id,
// NULL the rest) and their issues recounted BEFORE the unique build, or
// the CONCURRENTLY create would fail on duplicate data.
func ensureLinkedMsgIDUnique(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// Copilot round 24 (PR #193): capture + dedup + recount must be ATOMIC.
	// The earlier best-effort form captured the affected-issue set, then
	// unconditionally NULLed the duplicate links, then recounted — so a
	// capture FAILURE/PARTIAL (query, Scan, or iteration error) followed by
	// the destructive NULL lost the affected set forever (a rerun
	// re-captures nothing, the losers are already NULLed), and a recount
	// failure after the dedup was never retried. Jira collection is off by
	// default, so no "next sync" self-heals a stale comment_count. One
	// transaction now: any failure rolls back and the migration re-does the
	// whole thing on the next run. The CONCURRENTLY index steps run only
	// AFTER a successful dedup (they cannot run inside a transaction anyway,
	// and must not build the unique backstop over un-deduped data).
	if err := pg.withRetry(ctx, func(ctx context.Context) error {
		return dedupLinkedMsgIDsTx(ctx, pg)
	}); err != nil {
		*errs = append(*errs, fmt.Errorf("linked_msg dedup: %w", err))
		return
	}
	// The hard backstop: one notification per native comment. Built BEFORE
	// the non-unique index is retired (0.29.77 round 6): a build that fails
	// or is left INVALID (a duplicate claim committed by a live serve
	// mid-build, a cancelled statement) must not leave email_message with
	// no index on linked_msg_id until a rerun — the names differ, so both
	// coexist until the replacement is proven valid.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "uq_email_message_linked_msg",
		`CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_email_message_linked_msg
		ON aveloxis_data.email_message (linked_msg_id) WHERE linked_msg_id IS NOT NULL`)
	// Retire the non-unique index (SR-4: dropped, never recreated) only
	// once the unique one is valid.
	dropIndexOnceReplacementIsValid(ctx, pg, logger, errs, "idx_email_message_linked_msg", "uq_email_message_linked_msg")
}

// dedupLinkedMsgIDsTx captures the affected issues, NULLs the duplicate
// email_message.linked_msg_id claims, and recounts those issues' comment_count
// in ONE transaction (Copilot round 24). Capture errors abort BEFORE the
// destructive NULL; a recount failure rolls back the NULL too, so a rerun
// re-captures and retries consistently.
func dedupLinkedMsgIDsTx(ctx context.Context, pg *PostgresStore) error {
	tx, err := pg.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// 1. Capture the issues whose comment_count changes (a loser
	//    notification's body row was excluded from its issue's count; NULLing
	//    it un-supersedes the notification). ANY error aborts before the NULL.
	rows, err := tx.Query(ctx, `
		SELECT DISTINCT imr.issue_id
		FROM (
			SELECT email_message_id FROM (
				SELECT email_message_id,
				       ROW_NUMBER() OVER (PARTITION BY linked_msg_id ORDER BY email_message_id) AS rn
				FROM aveloxis_data.email_message WHERE linked_msg_id IS NOT NULL) r
			WHERE r.rn > 1) losers
		JOIN aveloxis_data.email_message_ref emr ON emr.email_message_id = losers.email_message_id
		JOIN aveloxis_data.issue_message_ref imr ON imr.msg_id = emr.msg_id`)
	if err != nil {
		return fmt.Errorf("capture affected issues: %w", err)
	}
	var affected []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return fmt.Errorf("capture scan: %w", err)
		}
		affected = append(affected, id)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("capture iterate: %w", err)
	}

	// 2. Drain the duplicate claims: keep the lowest email_message_id per
	//    linked_msg_id value, NULL the rest.
	if _, err := tx.Exec(ctx, `
		UPDATE aveloxis_data.email_message SET linked_msg_id = NULL
		WHERE email_message_id IN (
			SELECT email_message_id FROM (
				SELECT email_message_id,
				       ROW_NUMBER() OVER (PARTITION BY linked_msg_id ORDER BY email_message_id) AS rn
				FROM aveloxis_data.email_message WHERE linked_msg_id IS NOT NULL) r
			WHERE r.rn > 1)`); err != nil {
		return fmt.Errorf("dedup: %w", err)
	}

	// 3. Recount the affected issues (freed notifications count again).
	if len(affected) > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE aveloxis_data.issues i SET comment_count = (
				SELECT count(*) FROM aveloxis_data.issue_message_ref imr
				WHERE imr.issue_id = i.issue_id
				  AND NOT EXISTS (
					SELECT 1 FROM aveloxis_data.email_message_ref emr
					JOIN aveloxis_data.email_message em ON em.email_message_id = emr.email_message_id
					WHERE emr.msg_id = imr.msg_id AND em.linked_msg_id IS NOT NULL))
			WHERE i.issue_id = ANY($1)`, affected); err != nil {
			return fmt.Errorf("recount: %w", err)
		}
	}
	return tx.Commit(ctx)
}

func ensureRepoGitCaseInsensitiveUnique(ctx context.Context, pg *PostgresStore, logger *slog.Logger) {
	// Fast path: a VALID index already exists — nothing to do.
	// ErrNoRows = the index doesn't exist yet; other errors are logged
	// and we fall through (the dup-count gate below fails safe).
	var existsValid bool
	if err := pg.pool.QueryRow(ctx, `
		SELECT i.indisvalid
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indexrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'aveloxis_data' AND c.relname = 'uq_repos_repo_git_ci'`).Scan(&existsValid); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		logger.Warn("uq_repos_repo_git_ci validity probe failed", "error", err)
	}
	if existsValid {
		return
	}

	// Gate on remaining case-variant duplicates: attempting the CREATE
	// with duplicates present would fail and leave an INVALID index.
	var dupGroups int
	if err := pg.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT 1
			FROM aveloxis_data.repos
			WHERE platform_id IN (1, 2)
			GROUP BY LOWER(repo_git)
			HAVING COUNT(*) > 1
		) dup`).Scan(&dupGroups); err != nil {
		logger.Warn("could not count case-variant duplicate repos; skipping uq_repos_repo_git_ci", "error", err)
		return
	}
	if dupGroups > 0 {
		logger.Warn("case-variant duplicate repos present; skipping unique index uq_repos_repo_git_ci",
			"duplicate_groups", dupGroups,
			"hint", "run `aveloxis dedup-repos` to merge them, then re-run `aveloxis migrate`")
		return
	}

	// Drop an INVALID leftover from a prior interrupted CONCURRENTLY
	// build, then create. Same recovery shape as deduplicateCommits.
	// ErrNoRows = the index doesn't exist at all — nothing to drop.
	var existsInvalid bool
	if err := pg.pool.QueryRow(ctx, `
		SELECT NOT i.indisvalid
		FROM pg_index i
		JOIN pg_class c ON c.oid = i.indexrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'aveloxis_data' AND c.relname = 'uq_repos_repo_git_ci'`).Scan(&existsInvalid); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		logger.Warn("invalid-index probe failed for uq_repos_repo_git_ci", "error", err)
	}
	if existsInvalid {
		logger.Warn("dropping invalid uq_repos_repo_git_ci from prior interrupted CONCURRENT build")
		if _, err := pg.pool.Exec(ctx, `DROP INDEX IF EXISTS aveloxis_data.uq_repos_repo_git_ci`); err != nil {
			logger.Warn("dropping invalid uq_repos_repo_git_ci failed", "error", err)
		}
	}
	if _, err := pg.pool.Exec(ctx, `
		CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_repos_repo_git_ci
		ON aveloxis_data.repos (LOWER(repo_git))
		WHERE platform_id IN (1, 2)`); err != nil {
		logger.Warn("failed to create uq_repos_repo_git_ci", "error", err)
		return
	}
	logger.Info("created case-insensitive unique index uq_repos_repo_git_ci — case-variant duplicate repos are now blocked at the database level")
}

// unresolvedEmailMigrateHook is a test seam: called at four points of
// ensureUnresolvedEmailFoldedUnique, where a test inserts the row a writer
// left running beside the migrate would, ends the step's context, or makes
// the next statement one the database refuses. ueBeforeLeftoverDrop: an
// INVALID leftover was found and is about to be dropped. ueAfterDedup:
// between the dedup and the count that gates the unique index.
// ueBeforeBuild: between that count and the build. ueBeforeRefusedBuildDrop:
// the build was refused for a duplicate or an entry too large, and what it
// left is about to be dropped. Nil outside tests.
var unresolvedEmailMigrateHook func(at string)

const (
	ueBeforeLeftoverDrop     = "before the drop of an INVALID leftover"
	ueAfterDedup             = "after the dedup"
	ueBeforeBuild            = "before the build"
	ueBeforeRefusedBuildDrop = "before the drop of what a refused build left"
)

// dedupUnresolvedEmailsSQL leaves one row per address of
// unresolved_commit_emails, addresses compared as the record's unique index
// compares them (unresolvedEmailFoldedSQL). Of each group of rows that are
// one address it keeps the first sighting (the lowest email_unresolved_id),
// gives that row the group's newest stamp, and deletes the others. The
// carried stamp is the "no account" answer of the deployment's one GitHub
// API for that same address, recorded on another of its rows: an answer
// that was given, never a made one. One statement, so the rows it deletes
// and the row it keeps are read in one snapshot. It returns the rows
// deleted.
//
// The carry only moves a stamp FORWARD, and its guard says so in the
// UPDATE's own WHERE: the kept row takes the group's newest stamp only
// while it holds none or an older one. On one snapshot that is every kept
// row whose stamp is not already the newest. The form matters beside a
// writer: a resolver that stamps the address while this statement waits
// for the row leaves a NEWER stamp than the one read here, PostgreSQL
// checks the WHERE again against the row as it then is, and the newer
// stamp stays (a guard of "differs from" put the older one back).
const dedupUnresolvedEmailsSQL = `
		WITH grp AS (
			SELECT ` + unresolvedEmailFoldedSQL + ` AS folded, min(email_unresolved_id) AS keep_id, max(last_tried_at) AS newest
			FROM aveloxis_data.unresolved_commit_emails
			GROUP BY ` + unresolvedEmailFoldedSQL + `
			HAVING count(*) > 1),
		carried AS (
			UPDATE aveloxis_data.unresolved_commit_emails kept
			SET last_tried_at = grp.newest
			FROM grp
			WHERE kept.email_unresolved_id = grp.keep_id
			  AND grp.newest IS NOT NULL
			  AND (kept.last_tried_at IS NULL OR kept.last_tried_at < grp.newest))
		DELETE FROM aveloxis_data.unresolved_commit_emails
		USING grp
		WHERE ` + unresolvedEmailFoldedSQL + ` = grp.folded AND email_unresolved_id <> grp.keep_id`

// unresolvedEmailUniqueIndexSQL builds the record's unique index. One
// spelling for the step's two uses of it, and ONE literal: the reader of
// the migrate's steps (the step-order golden; the check that no step names
// a column before it is added) reads a statement passed by name from its
// constant's one literal, and refuses a constant built from pieces. So the
// index's name (unresolvedEmailFoldedUniqueIndex) and its expression
// (unresolvedEmailFoldedSQL) are written out here, and
// TestUnresolvedEmailIndexStatementSpellsTheSharedNameAndFold holds them
// to the two constants.
const unresolvedEmailUniqueIndexSQL = `CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_unresolved_commit_emails_email_lower
		 ON aveloxis_data.unresolved_commit_emails (lower(email))`

// unresolvedEmailDuplicateGroupsSQL counts the addresses that still have
// more than one row.
const unresolvedEmailDuplicateGroupsSQL = `
		SELECT COUNT(*) FROM (
			SELECT 1 FROM aveloxis_data.unresolved_commit_emails
			GROUP BY ` + unresolvedEmailFoldedSQL + `
			HAVING COUNT(*) > 1) dup`

// migrateUnresolvedEmailRecord is the 0.30.5 step of the unresolved-address
// record (aveloxis_data.unresolved_commit_emails), in the order its parts
// need:
//
//  1. the stamp column last_tried_at. The table exists on every database, so
//     the column needs its guard (SR-8). Nullable with no default: a catalog
//     change, no rewrite. NULL is "GitHub has not answered 'no account'
//     for this address", which is true of every row until the resolver
//     writes one: there is no backfill, since a stamp is written only over an
//     answer that was given (SR-3).
//  2. one row per address, addresses compared without letter case
//     (ensureUnresolvedEmailFoldedUnique: the dedup, then the unique index).
//
// When the column could not be added the rest is not tried: the dedup reads
// the column.
func migrateUnresolvedEmailRecord(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	before := len(*errs)
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.unresolved_commit_emails", "last_tried_at", "TIMESTAMPTZ")
	if len(*errs) > before {
		return
	}
	ensureUnresolvedEmailFoldedUnique(ctx, pg, logger, errs)
}

// ensureUnresolvedEmailFoldedUnique leaves unresolved_commit_emails with one
// row per address and the unique index uq_unresolved_commit_emails_email_lower
// on lower(email) that keeps it so. The old writer compared addresses
// exactly and raced with itself, so a database holds exact duplicates and
// rows that differ only in letter case (production, 2026-12: about a
// thousand of 175,000 rows). Shaped as ensureRepoGitCaseInsensitiveUnique:
//
//   - a VALID index of the name is there: the dedup and the count are not
//     run again (no duplicate can exist under the index), and the build
//     step below finds the index and builds nothing;
//   - an INVALID index of the name (an interrupted build, or one that met a
//     duplicate) is dropped at once, BEFORE the dedup. It serves no query,
//     and one whose build got far enough still refuses duplicate keys on
//     every new index entry: the dedup's own stamp carry writes a new row
//     version while its duplicates are still there, and could be refused
//     by the leftover at every migrate;
//   - the dedup (dedupUnresolvedEmailsSQL), which says how many rows it
//     removed. Not ledgered: it gates a unique index, and a database whose
//     index was skipped needs it again at the next migrate;
//   - rows that are duplicates all the same (a writer left running beside the
//     migrate inserted one since the dedup): a WARN with the count, and the
//     index is skipped (SR-1: a unique index is never built over rows that
//     may hold duplicates). The migrate goes on and the next one tries
//     again. The store's statements work without the index;
//   - the build, CONCURRENTLY (SR-2), by the build half of
//     execCreateIndexConcurrently (buildIndexConcurrently, which drops an
//     INVALID leftover itself should a deadlock retry leave one). Two of
//     its refusals are the data's state and are a WARN and a skip too,
//     each with its own message: what the refused build left is dropped
//     and the migrate goes on. A duplicate the build met (SQLSTATE 23505)
//     is "duplicates remain" found after the count, which only checked:
//     the next migrate removes it and builds. An address too long to be an
//     index entry (SQLSTATE 54000): every later migrate warns again until
//     the row is removed by hand;
//   - execCreateIndexConcurrently itself, reached with a valid index
//     (found so, or just built): it builds nothing and analyzes the table
//     when the index's expression has no statistics yet (at this migrate
//     or, should that ANALYZE fail, at the next). The index is not in
//     schema.sql.
//
// The name has never been used for another definition and must not be
// (SR-4). A probe, the dedup, the count, a drop or any other build error is
// the step's error, logged with the part that failed (SR-5: a catalog read
// that failed is not "no index", and a count that failed is not "no
// duplicates"); only duplicates (counted, or met by the build) and an
// address too long to index are warnings.
func ensureUnresolvedEmailFoldedUnique(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	const label = "unresolved_commit_emails: one row per address"
	fail := func(what string, err error) {
		logger.Error("schema migration error", "step", label+": "+what, "error", err)
		*errs = append(*errs, fmt.Errorf("%s: %s: %w", label, what, err))
	}

	// invalidIndexLeftoverSQL answers true for an INVALID index, false for a
	// valid one and no row for none.
	var invalid bool
	err := pg.pool.QueryRow(ctx, invalidIndexLeftoverSQL, "aveloxis_data", unresolvedEmailFoldedUniqueIndex).Scan(&invalid)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		fail("probe "+unresolvedEmailFoldedUniqueIndex, err)
		return
	}
	if valid := err == nil && !invalid; !valid {
		if err == nil {
			if unresolvedEmailMigrateHook != nil {
				unresolvedEmailMigrateHook(ueBeforeLeftoverDrop)
			}
			logger.Warn("dropping invalid index from prior interrupted CONCURRENT build",
				"index", "aveloxis_data."+unresolvedEmailFoldedUniqueIndex)
			if _, derr := pg.pool.Exec(ctx, dropInvalidIndexSQL("aveloxis_data", unresolvedEmailFoldedUniqueIndex)); derr != nil {
				fail("drop the invalid "+unresolvedEmailFoldedUniqueIndex, derr)
				return
			}
		}

		var deleted int64
		err = retryOnDeadlock(ctx, logger, label, func() error {
			tag, err := pg.pool.Exec(ctx, dedupUnresolvedEmailsSQL)
			deleted = tag.RowsAffected()
			return err
		})
		if err != nil {
			fail("dedup", err)
			return
		}
		if deleted > 0 {
			logger.Info("removed duplicate rows of unresolved_commit_emails: one row is kept per address, compared without letter case (the first sighting, with the newest last_tried_at of its duplicates)",
				"rows_deleted", deleted)
		}
		if unresolvedEmailMigrateHook != nil {
			unresolvedEmailMigrateHook(ueAfterDedup)
		}

		var dupGroups int64
		if err := pg.pool.QueryRow(ctx, unresolvedEmailDuplicateGroupsSQL).Scan(&dupGroups); err != nil {
			fail("count the duplicates that remain", err)
			return
		}
		if dupGroups > 0 {
			logger.Warn("duplicate addresses remain in unresolved_commit_emails; skipping its unique index (the commit resolver works without it)",
				"index", "aveloxis_data."+unresolvedEmailFoldedUniqueIndex,
				"duplicate_groups", dupGroups,
				"hint", "something wrote to the table while the migrate ran: stop every aveloxis process, then run "+DeployStepsAdvice)
			return
		}
		if unresolvedEmailMigrateHook != nil {
			unresolvedEmailMigrateHook(ueBeforeBuild)
		}

		// The build, here and not left to execCreateIndexConcurrently below,
		// for its two refusals that are the data's state and not a failed
		// step:
		//
		//   - a duplicate (SQLSTATE 23505). The count above only checked;
		//     a writer left running beside the migrate can commit a
		//     duplicate before the build has read the table. That is
		//     "duplicates remain", found a moment later, and it is the
		//     same warning-and-skip: the next migrate removes it;
		//   - an address too long to be an index entry (SQLSTATE 54000).
		//     Nothing bounded an address before there was an index, no
		//     migrate can index such a row, and a step that failed on it
		//     would fail every migrate of that database. Nothing is deleted
		//     and no length is compared: PostgreSQL's own refusal is the
		//     test.
		//
		// What the refused build left (an index of the name that is not
		// valid) is dropped at once, so that the database is left with no
		// index, which data-verify reports as a warning, and not with an
		// INVALID one, which it reports as a failure. Any other build error
		// is the step's error, as it is for every index.
		buildLabel := "create index " + unresolvedEmailFoldedUniqueIndex
		err = buildIndexConcurrently(ctx, pg, logger, buildLabel, "aveloxis_data", unresolvedEmailFoldedUniqueIndex, unresolvedEmailUniqueIndexSQL)
		duplicate, tooLarge := indexBuildMetADuplicate(err), indexEntryTooLarge(err)
		if duplicate || tooLarge {
			if unresolvedEmailMigrateHook != nil {
				unresolvedEmailMigrateHook(ueBeforeRefusedBuildDrop)
			}
			if _, derr := pg.pool.Exec(ctx, dropInvalidIndexSQL("aveloxis_data", unresolvedEmailFoldedUniqueIndex)); derr != nil {
				fail("drop what the refused build of "+unresolvedEmailFoldedUniqueIndex+" left", derr)
				return
			}
			if duplicate {
				logger.Warn("a duplicate address appeared in unresolved_commit_emails while its unique index was being built; skipping the index (the commit resolver works without it)",
					"step", buildLabel,
					"index", "aveloxis_data."+unresolvedEmailFoldedUniqueIndex,
					"error", err,
					"hint", "something wrote to the table while the migrate ran: stop every aveloxis process, then run "+DeployStepsAdvice)
				return
			}
			logger.Warn("an address in unresolved_commit_emails is too long to index; skipping its unique index (the commit resolver works without it)",
				"step", buildLabel,
				"index", "aveloxis_data."+unresolvedEmailFoldedUniqueIndex,
				"error", err,
				"hint", "a row whose address is too long to be an index entry can be found among the longest (ORDER BY octet_length(lower(email)) DESC) and removed by hand; it is not always the longest one, because an index entry is compressed before it is measured, and there can be several: remove one, migrate, and repeat while this warning returns. Until then the table has no unique index and the commit resolver works without it. To migrate again, stop every aveloxis process and run "+DeployStepsAdvice)
			return
		}
		if err != nil {
			logger.Error("schema migration error", "step", buildLabel, "error", err)
			*errs = append(*errs, fmt.Errorf("%s: %w", buildLabel, err))
			return
		}
	}

	// The index is there and valid (found so, or just built): this builds
	// nothing, and analyzes the table when the expression has no statistics.
	execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "uq_unresolved_commit_emails_email_lower", unresolvedEmailUniqueIndexSQL)
}

// ensureLibyearHistoryColumns adds to repo_deps_libyear_history every column
// the libyear rotation copies (libyearRotatedColumns). The history table was
// created `LIKE repo_deps_libyear INCLUDING ALL`, which follows no later ALTER:
// `license` and `purl` reached the current table through addColumnIfMissing
// and never the history table, so a deployment whose history table predates
// them lacks both, and a rotation that names its columns would fail there.
// A history copy of a column is a plain column: it carries no key, constraint
// or sequence beyond what LIKE gave the table when it was created. The calls
// are written out, one per column, so the step-order golden sees each
// (it reads literal call sites); the old-shape test fails if one is missing.
// Idempotent; runs on every migrate.
func ensureLibyearHistoryColumns(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "repo_deps_libyear_id", "BIGINT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "repo_id", "BIGINT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "name", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "requirement", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "type", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "package_manager", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "current_version", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "latest_version", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "current_release_date", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "latest_release_date", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "libyear", "FLOAT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "license", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "purl", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "tool_source", "TEXT DEFAULT 'aveloxis'")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "tool_version", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "data_source", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "data_collection_date", "TIMESTAMPTZ DEFAULT NOW()")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "manifest_path", "TEXT DEFAULT ''")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "libyear_status", "TEXT")
	// v0.29.172: through rotation only. No index, no fill; older rows NULL.
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "package_key", "TEXT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "version_source", "TEXT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "version_reason", "TEXT")
	addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repo_deps_libyear_history", "version_hosts", "TEXT[]")
}

// addColumnSQL is addColumnIfMissing's statement. Every caller passes
// compiler constants, which the write-policy check reads and runs this with.
func addColumnSQL(table, column, colType string) string {
	return fmt.Sprintf(`ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s`, table, column, colType)
}

// apiTokenDailyLimitColumnType is the type of api_tokens.rate_limit_per_day
// (v0.29.89): its default is the shipped token_requests_per_day quota. A
// function, so that the write-policy check runs it where it reads the
// constants every other caller of addColumnIfMissing passes.
func apiTokenDailyLimitColumnType() string {
	return fmt.Sprintf("INT NOT NULL DEFAULT %d CHECK (rate_limit_per_day > 0)", capacity.Shipped[capacity.QuotaTokenRequestsPerDay].Allowed)
}

// addColumnIfMissing runs ALTER TABLE ... ADD COLUMN IF NOT EXISTS for
// the given table/column/type. Pre-v0.19.4 this helper used the
// `_, _ = pg.pool.Exec(...)` discard-everything pattern, which made
// every failure silent — that's how the v0.19.0 user_groups status/
// approved_by/approved_at columns went missing on a production fleet even
// though `aveloxis migrate` had completed successfully. The fixed
// helper logs at ERROR and appends to the collector so the run
// surfaces every failure, and so RunMigrations can fail closed.
func addColumnIfMissing(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error, table, column, colType string) {
	stmt := addColumnSQL(table, column, colType)
	label := fmt.Sprintf("add column %s.%s (%s)", table, column, colType)
	// An ALTER TABLE takes ACCESS EXCLUSIVE and deadlocks like any other
	// step; through the one retry (worklist item 37).
	err := retryOnDeadlock(ctx, logger, label, func() error {
		_, err := pg.pool.Exec(ctx, stmt)
		return err
	})
	if err != nil {
		logger.Error("schema migration error", "step", label, "error", err)
		*errs = append(*errs, fmt.Errorf("%s: %w", label, err))
	}
}

// addCommitDailyCompleteColumn adds repos.commit_daily_complete_at
// (v0.29.75) and, ONLY on the run that adds it, stamps every repository
// that already has daily rows. Until this column, the readers took "has
// rows" for "complete" (PR #226 review 5448678338); the rows a fleet holds
// were written by a trimming facade walk or by heal-commit-daily — both
// complete — except a walk that swallowed writes on a never-filled
// repository, which nothing could tell apart then either: that repository
// keeps the state it had, and its next clean walk sets the stamp. The
// stamp runs once: after it, an unstamped repository with rows IS that
// partial case, so a later migrate must not stamp it. A probe error is an
// error (SR-5), never "the column is new".
func addCommitDailyCompleteColumn(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	addColumnWithOneTimeStamp(ctx, pg, logger, errs, "aveloxis_data", "repos", "commit_daily_complete_at", "TIMESTAMPTZ", stampCommitDailyCompleteWhereFilledSQL)
}

// sessionTokenTagSteps tag the stored token hashes with their scheme.
var sessionTokenTagSteps = []struct{ name, sql string }{
	{"tag session token hashes", tagSessionTokenHashesSQL},
	{"tag API token hashes", `UPDATE aveloxis_ops.api_tokens SET token_hash = 'sha256$' || token_hash WHERE token_hash NOT LIKE 'sha256$%'`},
}

// sessionTokenTagStepSQL is the statement of the i-th of them.
func sessionTokenTagStepSQL(i int) string { return sessionTokenTagSteps[i].sql }

// addSessionTokenHashedColumn adds user_session_tokens.token_hashed and, in
// the same transaction and only on the run that adds it, replaces every
// stored session token with its SHA-256 hex (v0.29.82). The column's
// arrival is the marker: a raw token and its hash are both 64 hex
// characters, so nothing in a row says which it is. Nobody is signed out —
// the API hashes the token a browser presents before it looks it up. A
// fresh install creates the table without the column, and this adds it
// over no rows. Rolling back below 0.29.82 afterwards signs every API
// session out (the older binary compares the raw token); the sessions any
// older binary then writes are removed by the next migrate (0.29.87).
// Rolling back from 0.29.88 to 0.29.82–0.29.87 makes every session and API
// token unusable until re-upgrade (the hashes are tagged sha256$; the older
// binary looks for the bare hex); re-upgrading restores them.
func addSessionTokenHashedColumn(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// Added already FALSE, and the one-time hash marks what it hashed (L10
	// round 1 on 0.29.87: added TRUE and flipped later, a pre-0.29.82 binary
	// still running could insert a raw row marked hashed in between).
	addColumnWithOneTimeStamp(ctx, pg, logger, errs, "aveloxis_ops", "user_session_tokens", "token_hashed", "BOOLEAN NOT NULL DEFAULT FALSE", hashExistingSessionTokensSQL)
	// Every migrate (Copilot review 5477367612 on PR #228): a binary older
	// than 0.29.87 inserts session rows without naming the column — raw
	// tokens below 0.29.82, hashed ones from 0.29.82 to 0.29.86 — and no row
	// says which (both are 64 hex characters). They are DELETED, with their
	// refresh rows, never hashed: hashing a row an older binary had already
	// hashed made the value a database read or a backup showed BEFORE the
	// migrate a working credential after it (L10 round 2 on 0.29.87). Their
	// sessions are signed out once, the contract a rollback already had.
	// The default is FALSE (createSessionToken, the one writer, writes TRUE); SET DEFAULT is
	// for fleets that added the column TRUE (0.29.82–0.29.86).
	//
	// A database last migrated by 0.29.82–0.29.86 still has the default
	// TRUE: a pre-0.29.82 binary run there stored RAW tokens marked hashed,
	// and no row says which (Copilot review 5477687920 on PR #228). That
	// default is the marker: under one lock, every session is signed out once
	// (with its refresh rows) and the default flipped, so no insert lands in
	// between and it never happens again. Not detected: such a database that
	// 0.29.87 migrated since (it flipped the default without the sign-out);
	// the 0.29.88 deploy note gives the manual sign-out for it (L10 round 1).
	if err := flipSessionTokenDefault(ctx, pg, logger); err != nil {
		logger.Error("schema migration error", "step", "user_session_tokens.token_hashed default FALSE", "error", err)
		*errs = append(*errs, fmt.Errorf("token_hashed default: %w", err))
		return
	}
	var removed int64
	if err := pg.pool.QueryRow(ctx, deleteSessionsSQL("NOT token_hashed")).Scan(&removed); err != nil {
		logger.Error("schema migration error", "step", "remove session tokens an older binary wrote", "error", err)
		*errs = append(*errs, fmt.Errorf("remove unmarked session tokens: %w", err))
		return
	}
	if removed > 0 {
		logger.Info("removed session tokens an older binary wrote (a rollback or a mixed-version deploy); those users sign in again", "sessions", removed)
	}
	// Tag the stored hashes written before the algorithm tag (ASVS review
	// N5): marked session rows (hashes; the unmarked ones were just
	// removed) with their refresh rows, and API tokens (never stored raw).
	// Idempotent: a tagged value is never matched again.
	for i, step := range sessionTokenTagSteps {
		if _, err := pg.pool.Exec(ctx, sessionTokenTagStepSQL(i)); err != nil {
			logger.Error("schema migration error", "step", step.name, "error", err)
			*errs = append(*errs, fmt.Errorf("%s: %w", step.name, err))
			return
		}
	}
}

// hashExistingSessionTokensSQL hashes every session token and the
// refresh_tokens rows that reference it, in one statement (the foreign key
// is deferred, so the pair is checked at commit).
const hashExistingSessionTokensSQL = `
		WITH refreshed AS (
		    UPDATE aveloxis_ops.refresh_tokens
		    SET user_session_token = 'sha256$' || encode(sha256(convert_to(user_session_token, 'UTF8')), 'hex')
		    RETURNING 1
		)
		UPDATE aveloxis_ops.user_session_tokens
		SET token = 'sha256$' || encode(sha256(convert_to(token, 'UTF8')), 'hex'), token_hashed = TRUE`

// tagSessionTokenHashesSQL prefixes every marked, untagged session hash with
// its algorithm, and the refresh_tokens rows that reference it, in one
// statement (the foreign key is checked at commit).
const tagSessionTokenHashesSQL = `
		WITH old AS (
		    SELECT token FROM aveloxis_ops.user_session_tokens WHERE token_hashed AND token NOT LIKE 'sha256$%'
		), refreshed AS (
		    UPDATE aveloxis_ops.refresh_tokens SET user_session_token = 'sha256$' || user_session_token
		    WHERE user_session_token IN (SELECT token FROM old)
		    RETURNING 1
		)
		UPDATE aveloxis_ops.user_session_tokens SET token = 'sha256$' || token
		WHERE token_hashed AND token NOT LIKE 'sha256$%'`

// flipSessionTokenDefault sets user_session_tokens.token_hashed's default
// to FALSE. While it is still TRUE (a fleet that ran 0.29.82–0.29.86) it
// first deletes every session and its refresh rows: rows a pre-0.29.82
// binary wrote there are raw but marked hashed. One transaction, the table
// locked first, so nothing is inserted between the delete and the flip.
func flipSessionTokenDefault(ctx context.Context, pg *PostgresStore, logger *slog.Logger) error {
	tx, err := pg.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `LOCK TABLE aveloxis_ops.user_session_tokens IN ACCESS EXCLUSIVE MODE`); err != nil {
		return err
	}
	var def *string
	if err := tx.QueryRow(ctx, `
		SELECT column_default FROM information_schema.columns
		WHERE table_schema = 'aveloxis_ops' AND table_name = 'user_session_tokens' AND column_name = 'token_hashed'`).Scan(&def); err != nil {
		return fmt.Errorf("read the token_hashed default: %w", err)
	}
	// The ALTER comes before the delete: PostgreSQL refuses to alter a table
	// with pending (deferred foreign-key) trigger events in the same
	// transaction. The lock already keeps inserts out of the whole window.
	if _, err := tx.Exec(ctx, `ALTER TABLE aveloxis_ops.user_session_tokens ALTER COLUMN token_hashed SET DEFAULT FALSE`); err != nil {
		return err
	}
	if def != nil && strings.EqualFold(*def, "true") {
		var removed int64
		if err := tx.QueryRow(ctx, deleteSessionsSQL("TRUE")).Scan(&removed); err != nil {
			return fmt.Errorf("sign every session out: %w", err)
		}
		logger.Warn("signed every API session out once: this database ran 0.29.82-0.29.86, where a session an older binary wrote could be stored raw but marked hashed; users sign in again",
			"sessions", removed)
	}
	return tx.Commit(ctx)
}

// stampCommitDailyCompleteWhereFilledSQL is the one-time stamp of
// addCommitDailyCompleteColumn: every unstamped repository that has daily
// rows. One indexed probe per repository (the daily table's primary key
// starts with repo_id); seconds on a fleet.
const stampCommitDailyCompleteWhereFilledSQL = `
		UPDATE aveloxis_data.repos r
		SET commit_daily_complete_at = NOW()
		WHERE r.commit_daily_complete_at IS NULL
		  AND EXISTS (SELECT 1 FROM aveloxis_data.repo_commit_daily d WHERE d.repo_id = r.repo_id)`

// dropSupersededIndexSQL drops the index a valid replacement supersedes.
// Its inputs are the constants the callers pass.
func dropSupersededIndexSQL(old string) string {
	return `DROP INDEX CONCURRENTLY IF EXISTS aveloxis_data.` + old
}

// dropIndexOnceReplacementIsValid drops the superseded index old ONLY when
// its replacement exists and is valid: a CONCURRENTLY build that failed
// (a cancelled statement, a full disk, an exhausted deadlock retry) leaves
// the replacement absent or INVALID, and an unconditional drop would then
// leave the table with no index on those keys until a rerun (0.29.77 L10
// round 2; the consequence per site is at the caller). "Not valid" is a
// definitive negative: logged at ERROR, the old index kept, no second
// error for the build's one failure; a probe error is an error (SR-5).
func dropIndexOnceReplacementIsValid(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error, old, replacement string) {
	var valid bool
	err := pg.pool.QueryRow(ctx, `
		SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'aveloxis_data' AND c.relname = $1`, replacement).Scan(&valid)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		valid = false
	case err != nil:
		logger.Error("schema migration error", "step", "probe "+replacement+" before dropping "+old, "error", err)
		*errs = append(*errs, fmt.Errorf("probe %s before dropping %s: %w", replacement, old, err))
		return
	}
	if !valid {
		logger.Error("replacement index absent or INVALID — keeping the index it supersedes until a rerun builds it", "replacement", replacement, "kept", old)
		return
	}
	execMigrationStep(ctx, pg, logger, errs, "drop the superseded index "+old,
		dropSupersededIndexSQL(old))
}

// addColumnWithOneTimeStamp adds schema.table.column and, on the run that
// adds it, runs stampSQL — probe, ALTER and stamp in ONE transaction, so a
// stamp that fails (an interrupt, a lock wait on an orphaned backend, a
// deadlock with a still-running heal) rolls the column back with it and
// the rerun redoes both. The first shape gated the stamp on the column's
// EXISTENCE in autocommit, so a failed stamp after a committed ALTER was
// lost for good and silently (L10 round 1 of 0.29.75): the readers would
// have taken the slow path fleet-wide with no line saying why. A probe
// error is an error (SR-5), never "the column is new". The skip arm logs,
// so a rerun says why it stamped nothing. Through the deadlock retry like
// every other ALTER (worklist item 37).
func addColumnWithOneTimeStamp(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error, schema, table, column, colType, stampSQL string) {
	label := fmt.Sprintf("add column %s.%s.%s (%s) with its one-time stamp", schema, table, column, colType)
	var stamped int64
	var added bool
	err := retryOnDeadlock(ctx, logger, label, func() error {
		tx, err := pg.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		stamped, added, err = addColumnWithOneTimeStampTx(ctx, tx, schema, table, column, colType, stampSQL)
		if err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
	if err != nil {
		logger.Error("schema migration error", "step", label, "error", err)
		*errs = append(*errs, fmt.Errorf("%s: %w", label, err))
		return
	}
	if added {
		logger.Info("column added and its one-time stamp applied", "column", schema+"."+table+"."+column, "rows_stamped", stamped)
	} else {
		logger.Info("column already present — the one-time stamp is not re-run (a fleet that added it by migrate was stamped then; a schema born with the column had no rows to stamp)", "column", schema+"."+table+"."+column)
	}
}

// addQualifiedColumnSQL is addColumnWithOneTimeStampTx's ALTER. Its inputs
// are the constants the callers of addColumnWithOneTimeStamp pass.
func addQualifiedColumnSQL(schema, table, column, colType string) string {
	return fmt.Sprintf(`ALTER TABLE %s.%s ADD COLUMN IF NOT EXISTS %s %s`, schema, table, column, colType)
}

// addColumnWithOneTimeStampTx is the transactional body: returns the rows
// the stamp touched and whether this call added the column.
func addColumnWithOneTimeStampTx(ctx context.Context, tx pgx.Tx, schema, table, column, colType, stampSQL string) (int64, bool, error) {
	var exists bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM information_schema.columns
		               WHERE table_schema = $1 AND table_name = $2 AND column_name = $3)`, schema, table, column).Scan(&exists); err != nil {
		return 0, false, fmt.Errorf("probe %s.%s.%s: %w", schema, table, column, err)
	}
	if exists {
		return 0, false, nil
	}
	if _, err := tx.Exec(ctx, addQualifiedColumnSQL(schema, table, column, colType)); err != nil {
		return 0, false, fmt.Errorf("add column: %w", err)
	}
	tag, err := tx.Exec(ctx, stampSQL)
	if err != nil {
		return 0, false, fmt.Errorf("one-time stamp: %w", err)
	}
	return tag.RowsAffected(), true, nil
}

// cleanupRepoNameGitSuffix strips a trailing ".git" from aveloxis_data.repos.repo_name.
// Repos added before the write-side normalization fix (and Augur imports) could
// store slugs like "naturf.git", which 404s every API endpoint that embeds the
// slug (/repos/{owner}/{name}/releases, /issues, /pulls). Idempotent: after the
// first run this matches zero rows.
func cleanupRepoNameGitSuffix(ctx context.Context, pg *PostgresStore, logger *slog.Logger) {
	tag, err := pg.pool.Exec(ctx, `
		UPDATE aveloxis_data.repos
		SET repo_name = regexp_replace(repo_name, '\.git$', '')
		WHERE repo_name LIKE '%.git'`)
	if err != nil {
		logger.Warn("repo_name .git cleanup failed", "error", err)
		return
	}
	if n := tag.RowsAffected(); n > 0 {
		logger.Info("stripped .git suffix from repo_name", "rows_updated", n)
	}
}

// dedupeUsers removes duplicate rows from aveloxis_ops.users and ensures the
// primary key + UNIQUE(login_name) constraints actually exist. Tables created
// by early versions of schema.sql via `CREATE TABLE IF NOT EXISTS` escaped the
// later addition of inline UNIQUE/PRIMARY KEY because IF NOT EXISTS silently
// skips. Duplicate rows then accumulated through OAuth logins, and pg_restore
// to a fresh server failed when applying users_pkey / users_login_name_key
// after the data load. Idempotent: after the first run, matches zero rows.
func dedupeUsers(ctx context.Context, pg *PostgresStore, logger *slog.Logger) {
	// 1. Drop rows that duplicate an existing user_id. Keep the row with the
	//    smallest ctid (physical position — stable within a single transaction
	//    and usable before a PRIMARY KEY exists).
	tag, err := pg.pool.Exec(ctx, `
		DELETE FROM aveloxis_ops.users a
		USING aveloxis_ops.users b
		WHERE a.ctid > b.ctid
		  AND a.user_id = b.user_id`)
	if err != nil {
		logger.Warn("users user_id dedup failed", "error", err)
		return
	}
	if n := tag.RowsAffected(); n > 0 {
		logger.Info("deduped users by user_id", "rows_removed", n)
	}

	// 2. Drop rows that duplicate login_name across distinct user_ids. Keep
	//    the lowest user_id so FKs pointing at the older row stay valid.
	tag, err = pg.pool.Exec(ctx, `
		DELETE FROM aveloxis_ops.users
		WHERE user_id NOT IN (
			SELECT MIN(user_id)
			FROM aveloxis_ops.users
			GROUP BY login_name
		)`)
	if err != nil {
		logger.Warn("users login_name dedup failed", "error", err)
		return
	}
	if n := tag.RowsAffected(); n > 0 {
		logger.Info("deduped users by login_name", "rows_removed", n)
	}

	// 3. Ensure the PRIMARY KEY exists. Postgres has no ADD CONSTRAINT IF NOT
	//    EXISTS, so we check pg_constraint first.
	_, err = pg.pool.Exec(ctx, `
		DO $$
		BEGIN
			IF NOT EXISTS (
				SELECT 1 FROM pg_constraint
				WHERE conrelid = 'aveloxis_ops.users'::regclass
				  AND contype = 'p'
			) THEN
				ALTER TABLE aveloxis_ops.users ADD PRIMARY KEY (user_id);
			END IF;
		END $$`)
	if err != nil {
		logger.Warn("users PRIMARY KEY add failed", "error", err)
	}

	// 4. Ensure UNIQUE(login_name) exists.
	_, err = pg.pool.Exec(ctx, `
		DO $$
		BEGIN
			IF NOT EXISTS (
				SELECT 1 FROM pg_constraint
				WHERE conrelid = 'aveloxis_ops.users'::regclass
				  AND contype = 'u'
				  AND conkey = ARRAY[
				      (SELECT attnum FROM pg_attribute
				       WHERE attrelid = 'aveloxis_ops.users'::regclass
				         AND attname = 'login_name')
				  ]
			) THEN
				ALTER TABLE aveloxis_ops.users
				  ADD CONSTRAINT users_login_name_key UNIQUE (login_name);
			END IF;
		END $$`)
	if err != nil {
		logger.Warn("users UNIQUE(login_name) add failed", "error", err)
	}
}

// badTimestampFixes are the timestamp columns cleanupBadTimestamps repairs.
// Each entry: table, column, useNow (false = SET NULL, true = SET to NOW()).
var badTimestampFixes = []struct {
	table  string
	column string
	useNow bool // if true, replace with NOW() instead of NULL (for NOT NULL columns)
}{
	// repos
	{"aveloxis_data.repos", "created_at", false},
	{"aveloxis_data.repos", "updated_at", false},

	// issues
	{"aveloxis_data.issues", "created_at", false},
	{"aveloxis_data.issues", "updated_at", false},
	{"aveloxis_data.issues", "closed_at", false},

	// pull_requests
	{"aveloxis_data.pull_requests", "created_at", false},
	{"aveloxis_data.pull_requests", "updated_at", false},
	{"aveloxis_data.pull_requests", "closed_at", false},
	{"aveloxis_data.pull_requests", "merged_at", false},

	// messages
	{"aveloxis_data.messages", "msg_timestamp", false},

	// issue_events
	{"aveloxis_data.issue_events", "created_at", false},

	// pull_request_events
	{"aveloxis_data.pull_request_events", "created_at", false},

	// pull_request_reviews
	{"aveloxis_data.pull_request_reviews", "submitted_at", false},

	// pull_request_commits
	{"aveloxis_data.pull_request_commits", "pr_cmt_timestamp", false},

	// releases
	{"aveloxis_data.releases", "created_at", false},
	{"aveloxis_data.releases", "published_at", false},
	{"aveloxis_data.releases", "updated_at", false},

	// repo_info
	{"aveloxis_data.repo_info", "last_updated", false},

	// commits
	{"aveloxis_data.commits", "cmt_committer_timestamp", false},
	{"aveloxis_data.commits", "cmt_author_timestamp", false},
	{"aveloxis_data.commits", "cmt_date_attempted", true},

	// contributors
	{"aveloxis_data.contributors", "cntrb_created_at", false},

	// collection_status
	{"aveloxis_ops.collection_status", "core_data_last_collected", false},
	{"aveloxis_ops.collection_status", "secondary_data_last_collected", false},
	{"aveloxis_ops.collection_status", "facade_data_last_collected", false},
	{"aveloxis_ops.collection_status", "ml_data_last_collected", false},
}

// badTimestampFixSQL is the repair of the i-th of them.
func badTimestampFixSQL(i int) string {
	f := badTimestampFixes[i]
	replacement := "NULL"
	if f.useNow {
		replacement = "NOW()"
	}
	return fmt.Sprintf(
		`UPDATE %s SET "%s" = %s WHERE "%s" IS NOT NULL AND EXTRACT(YEAR FROM "%s") < 1970`,
		f.table, f.column, replacement, f.column, f.column,
	)
}

// cleanupBadTimestamps nullifies any timestamp columns that have garbage values
// (e.g., year 0001 BC from Go zero time.Time). These occur when a struct's
// time fields were not populated before being passed to an INSERT.
//
// A timestamp is considered garbage if its year is before 1970.
func cleanupBadTimestamps(ctx context.Context, pg *PostgresStore, logger *slog.Logger) error {
	totalFixed := 0
	for i, f := range badTimestampFixes {
		tag, err := pg.pool.Exec(ctx, badTimestampFixSQL(i))
		if err != nil {
			// v0.28.4: only the TYPED definitive absences skip —
			// 42P01 undefined_table / 42703 undefined_column mean
			// "nothing to clean here" on older schemas. Every OTHER
			// error (deadlock victim, lock timeout, permissions,
			// dead ctx) must propagate: this step is ledgered now,
			// and the pre-ledger blanket swallow would let runOnce
			// record "complete" over uncleaned columns — after which
			// the step never re-runs (the decorative-gate class,
			// v0.27.107 lesson).
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && (pgErr.Code == "42P01" || pgErr.Code == "42703") {
				continue
			}
			return fmt.Errorf("timestamp cleanup %s.%s: %w", f.table, f.column, err)
		}
		n := tag.RowsAffected()
		if n > 0 {
			logger.Debug("cleaned up garbage timestamps",
				"table", f.table, "column", f.column, "rows", n)
			totalFixed += int(n)
		}
	}

	if totalFixed > 0 {
		logger.Info("timestamp cleanup complete", "total_rows_fixed", totalFixed)
	}
	return nil
}

// ensureRepoLaborNaturalKeyUnique creates uq_repo_labor_natural_key
// once the table is dup-free (v0.27.18). Warn-only: existing fleets
// with residual duplicate groups get a WARN naming the recount query
// instead of a failed migration.
func ensureRepoLaborNaturalKeyUnique(ctx context.Context, pg *PostgresStore, logger *slog.Logger) {
	// Only a VALID index is done; an INVALID leftover is rebuilt below (H-2).
	valid, err := validIndexExists(ctx, pg, "aveloxis_data", "uq_repo_labor_natural_key")
	if err != nil {
		logger.Warn("repo_labor unique: existence check failed — skipping", "error", err)
		return
	}
	if valid {
		return
	}
	var dupGroups int
	if err := pg.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT 1 FROM aveloxis_data.repo_labor
			WHERE rl_analysis_date IS NOT NULL
			GROUP BY repo_id, rl_analysis_date, file_path
			HAVING COUNT(*) > 1 LIMIT 1000) d`).Scan(&dupGroups); err != nil {
		logger.Warn("repo_labor unique: dup probe failed — skipping", "error", err)
		return
	}
	if dupGroups > 0 {
		logger.Warn("repo_labor has duplicate natural-key groups — skipping uq_repo_labor_natural_key; investigate before the backstop can be created",
			"dup_groups_sampled", dupGroups)
		return
	}
	var errs []error
	execCreateIndexConcurrently(ctx, pg, logger, &errs,
		"aveloxis_data", "uq_repo_labor_natural_key",
		`CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_repo_labor_natural_key
		 ON aveloxis_data.repo_labor (repo_id, rl_analysis_date, file_path)`)
	for _, e := range errs {
		logger.Warn("repo_labor unique: build failed (warn-only — retried next migrate)", "error", e)
	}
}

// repoGroupRepointTables are the tables whose repo_group_id is repointed to the canonical group.
var repoGroupRepointTables = []string{
	"aveloxis_data.repo_groups_list_serve",
	"aveloxis_data.email_message",
	"aveloxis_data.email_message_ref",
	"aveloxis_data.repo_group_insights",
	// v0.28.18: no FK, but DrainList reads the first staged row's
	// repo_group_id as the LIST's identity (GetPrimaryRepoForGroup) —
	// a row still stamped with a deleted loser group wedges the drain
	// of the whole list ("no repo for group, leaving staged").
	"aveloxis_ops.mailing_list_staging",
}

// repoGroupRepointSQL is the statement for the i-th of them.
func repoGroupRepointSQL(i int) string {
	tbl := repoGroupRepointTables[i]
	return `UPDATE ` + tbl + ` t SET repo_group_id = c.canon
			 FROM aveloxis_data.repo_groups g,
			      (SELECT rg_name, MIN(repo_group_id) AS canon
			       FROM aveloxis_data.repo_groups GROUP BY rg_name) c
			 WHERE g.repo_group_id = t.repo_group_id
			   AND g.rg_name = c.rg_name AND t.repo_group_id <> c.canon`
}

// repoGroupLoserRowTables are the aggregate tables whose rows of consolidated loser groups are deleted.
var repoGroupLoserRowTables = []string{
	"aveloxis_data.dm_repo_group_annual",
	"aveloxis_data.dm_repo_group_monthly",
	"aveloxis_data.dm_repo_group_weekly",
}

// repoGroupLoserRowsDeleteSQL is the statement for the i-th of them.
func repoGroupLoserRowsDeleteSQL(i int) string {
	tbl := repoGroupLoserRowTables[i]
	return `DELETE FROM ` + tbl + ` t
			 WHERE EXISTS (
			   SELECT 1 FROM aveloxis_data.repo_groups g
			   JOIN (SELECT rg_name, MIN(repo_group_id) AS canon
			         FROM aveloxis_data.repo_groups GROUP BY rg_name) c
			     ON c.rg_name = g.rg_name
			   WHERE g.repo_group_id = t.repo_group_id AND g.repo_group_id <> c.canon)`
}

// consolidateRepoGroups is the v0.27.17 repo_groups consolidation,
// extracted (v0.28.16) so RunMigrations (via migrateStage10RecentReleases) can gate it
// on repoGroupFKIndexesReady. Body unchanged from v0.27.17.
//
// v0.27.17 — repo_groups consolidation. The lazy 'Default'-group
// creation used a bare ON CONFLICT DO NOTHING with NO unique on
// rg_name, so the INSERT succeeded on EVERY UpsertRepo call with
// GroupID=0: production accumulated 93,912 'Default' groups (one
// per repo), making almost every repo its own singleton group in
// every repo_group_id rollup (dm_repo_group_*, rg-name metric
// routes, 8Knot). Consolidate per rg_name to the MIN id, repoint
// every FK table, hygiene-delete the dm_repo_group_* rows of the
// losers (rebuilt by the weekly aggregate pass), delete the loser
// groups, THEN create uq_repo_groups_rg_name (after dedup —
// schema-DDL-ordering rule: NOT in schema.sql). All idempotent.
func consolidateRepoGroups(ctx context.Context, pg *PostgresStore, logger *slog.Logger, errs *[]error) {
	// Baseline for the fail-closed gate below: any repoint that fails
	// appends to errs, and the deletes must not run over a partial
	// repoint. It covers the repos repoint too — that one is first.
	errsBeforeRepoint := len(*errs)

	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.17 repoint repos.repo_group_id to canonical group per rg_name",
		`UPDATE aveloxis_data.repos r SET repo_group_id = c.canon
		 FROM aveloxis_data.repo_groups g,
		      (SELECT rg_name, MIN(repo_group_id) AS canon
		       FROM aveloxis_data.repo_groups GROUP BY rg_name) c
		 WHERE g.repo_group_id = r.repo_group_id
		   AND g.rg_name = c.rg_name AND r.repo_group_id <> c.canon`)
	for i, tbl := range repoGroupRepointTables {
		execMigrationStep(ctx, pg, logger, errs,
			"v0.27.17 repoint "+tbl+".repo_group_id to canonical group",
			repoGroupRepointSQL(i))
	}
	// Copilot round 8: the repoints above are execMigrationStep, which
	// ACCUMULATES a failure and continues. mailing_list_staging has no
	// FK to repo_groups (schema.sql: `repo_group_id BIGINT,`), so a
	// failed repoint followed by the loser-group DELETE below leaves
	// dangling repo_group_id values that wedge DrainList for the whole
	// list ("no repo for group, leaving staged"). Fail closed: a
	// successful repoint is idempotent, so the next migrate retries the
	// failed one and then deletes.
	if len(*errs) > errsBeforeRepoint {
		logger.Warn("repo_groups consolidation: a repoint step failed — skipping the loser-group deletes this migrate (re-run migrate; the repoints are idempotent)",
			"failed_steps", len(*errs)-errsBeforeRepoint)
		return
	}
	for i, tbl := range repoGroupLoserRowTables {
		execMigrationStep(ctx, pg, logger, errs,
			"v0.27.17 drop "+tbl+" rows of consolidated loser groups (weekly rebuild recomputes)",
			repoGroupLoserRowsDeleteSQL(i))
	}
	execMigrationStep(ctx, pg, logger, errs,
		"v0.27.17 delete consolidated loser repo_groups rows",
		`DELETE FROM aveloxis_data.repo_groups g
		 WHERE g.repo_group_id <> (
		   SELECT MIN(g2.repo_group_id) FROM aveloxis_data.repo_groups g2
		   WHERE g2.rg_name = g.rg_name)`)
	execCreateIndexConcurrently(ctx, pg, logger, errs,
		"aveloxis_data", "uq_repo_groups_rg_name",
		`CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS uq_repo_groups_rg_name
		 ON aveloxis_data.repo_groups (rg_name)`)
}

// applySupplyChainViewMode runs the supply-chain set's block of a migrate
// (both the full walk and serve's fast path): Rebuild re-creates every view,
// IfMissing completes the set, the zero value builds none. IfMissing
// (serve) is warn-only, so derived data never blocks a start; Rebuild
// (`aveloxis migrate`) returns the failure, so the migrate exits non-zero
// rather than stamp over a definition it did not apply. The API aggregates
// live while a view is absent.
func applySupplyChainViewMode(ctx context.Context, pg *PostgresStore, logger *slog.Logger) error {
	var err error
	pg.supplyChainBuilt = false
	switch pg.supplyChainMode {
	case MatviewsRebuild:
		err = CreateSupplyChainViews(ctx, pg, logger)
		pg.supplyChainBuilt = err == nil
	case MatviewsIfMissing:
		pg.supplyChainBuilt, err = CreateSupplyChainViewsIfMissing(ctx, pg, logger)
	default:
		logger.Info("supply-chain views not built by this migration (this store did not ask for them; `aveloxis serve` and `aveloxis migrate` always do)")
		return nil
	}
	if err == nil {
		return nil
	}
	if pg.supplyChainMode == MatviewsRebuild {
		// Round 2 finding 1: a re-create that did not run (a probe
		// error) or did not land (rolled back) leaves the PREVIOUS views
		// in place; `aveloxis migrate` is the only path that applies a
		// changed definition, so this is an ERROR the deploy checklist
		// greps for ("supply-chain view") AND the migrate's own failure
		// (round 3: the exit code tells the truth too). "In place" is not
		// "served": a previous view that lacks a column this build reads
		// cannot answer, and its readers aggregate live until the
		// re-create lands (fleetViewCannotAnswer, 0.29.208).
		logger.Error("supply-chain view re-create had errors — the previous views (if any) stay in place, and a reader the previous definition cannot answer aggregates live (slower); fix the cause and re-run `aveloxis migrate`", "error", err)
		return fmt.Errorf("supply-chain views: %w", err)
	}
	logger.Warn("supply-chain view creation had errors — the API aggregates live for the absent view until a migrate builds it", "error", err)
	return nil
}
