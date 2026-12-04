// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package db — matviews.go manages the 8Knot materialized views (matviews.sql,
// one batch). Views are created during migration and refreshed weekly. The
// two Aveloxis-owned supply-chain views live in supply_chain_views.go.
package db

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

//go:embed matviews.sql
var matviewsSQL string

// viewsSQL holds the base-table plain views executed on EVERY migrate
// (v0.27.115 drift-audit finding 1 — see views.sql's header for why
// matviews.sql is structurally unreachable on populated fleets).
//
//go:embed views.sql
var viewsSQL string

// CreateMaterializedViews creates or replaces all materialized views.
// Safe to run repeatedly (uses DROP IF EXISTS + CREATE).
func CreateMaterializedViews(ctx context.Context, pg *PostgresStore, logger *slog.Logger) error {
	logger.Info("creating materialized views")
	_, err := pg.pool.Exec(ctx, matviewsSQL)
	if err != nil {
		return fmt.Errorf("creating materialized views: %w", err)
	}
	logger.Info("materialized views created")
	return nil
}

// MatviewAliasNames are the two plain VIEWs matviews.sql manages beside
// the materialized ones (aliases over a matview, sharing its lifecycle; not
// refreshed, since a plain view has no data of its own). The ONE list
// (SR-17): the startup probe counts them, and the drift test that bans new
// plain views in matviews.sql reads it.
var MatviewAliasNames = []string{"explorer_libyear_all", "augur_new_contributors"}

// CreateMaterializedViewsIfNotExist is serve's startup rule for the views
// (MatviewsIfMissing): an EMPTY managed set is built (a first run, or a
// deployment that turned the feature on); a COMPLETE set is left alone; a
// PARTIAL set is reported at ERROR, naming the missing relations and the
// plain `aveloxis migrate` that rebuilds them, and NOT rebuilt here. The
// probe covers the whole managed set — the 20 matviews and the 2 alias
// views — not one sentinel, so a relation dropped by hand, or a view a new
// release adds to matviews.sql, is noticed at every start (Copilot review
// 5271953014: the sentinel `api_get_all_repo_prs` alone let a partial set
// stay partial silently). Startup does not rebuild a partial set because
// matviews.sql is one batch: rebuilding "the missing one" drops and
// re-creates all twenty, hours of work on a fleet-scale database before
// the scheduler starts — the 2024 decision that startup never does that
// (fix-review round 2 traced it: a release adding a 21st view would have
// rebuilt every fleet's set at its next `serve`). Operator-facing, observation
// only (SR-7); the deploy checklist's plain migrate is the fix.
func CreateMaterializedViewsIfNotExist(ctx context.Context, pg *PostgresStore, logger *slog.Logger) error {
	present, err := managedMatviewsPresent(ctx, pg)
	if err != nil {
		return fmt.Errorf("probing for existing matviews: %w", err)
	}
	managed := len(matviewNames) + len(MatviewAliasNames)
	switch {
	case present == managed:
		logger.Info("materialized views already exist, skipping creation on startup (their data refreshes with 'aveloxis refresh-views' or the weekly rebuild; a changed definition needs a plain 'aveloxis migrate')",
			"views", present)
		return nil
	case present == 0:
		return CreateMaterializedViews(ctx, pg, logger)
	}
	missing, err := managedMatviewsMissing(ctx, pg)
	if err != nil {
		return fmt.Errorf("listing missing matviews: %w", err)
	}
	logger.Error("materialized views are incomplete — NOT rebuilt at startup (matviews.sql is one batch, so that would re-create all of them); run a plain 'aveloxis migrate' (without --skip-views) to build the missing ones",
		"present", present, "managed", managed, "missing", missing)
	return nil
}

// managedMatviewsMissing names the managed relations absent from the
// database, in matviewNames order, then MatviewAliasNames.
func managedMatviewsMissing(ctx context.Context, pg *PostgresStore) ([]string, error) {
	rows, err := pg.pool.Query(ctx, `
		SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'aveloxis_data' AND c.relkind IN ('m', 'v')`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	have := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		have[name] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	var missing []string
	for _, n := range matviewNames {
		if b := strings.TrimPrefix(n, "aveloxis_data."); !have[b] {
			missing = append(missing, b)
		}
	}
	for _, a := range MatviewAliasNames {
		if !have[a] {
			missing = append(missing, a)
		}
	}
	return missing, nil
}

// managedMatviewsPresent counts how many of the managed relations — the
// matviews of matviewNames (schema-qualified in the list) and the alias
// views of MatviewAliasNames — exist in the database, by relation kind in
// pg_class (a typed catalogue view would miss the other kind).
func managedMatviewsPresent(ctx context.Context, pg *PostgresStore) (int, error) {
	bare := make([]string, 0, len(matviewNames)+len(MatviewAliasNames))
	for _, n := range matviewNames {
		bare = append(bare, strings.TrimPrefix(n, "aveloxis_data."))
	}
	bare = append(bare, MatviewAliasNames...)
	var present int
	err := pg.pool.QueryRow(ctx, `
		SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'aveloxis_data' AND c.relkind IN ('m', 'v') AND c.relname = ANY($1)`, bare).Scan(&present)
	return present, err
}

// matviewNames lists the 8Knot materialized views to refresh, in order.
var matviewNames = []string{
	"aveloxis_data.api_get_all_repo_prs",
	"aveloxis_data.api_get_all_repos_commits",
	"aveloxis_data.api_get_all_repos_issues",
	"aveloxis_data.explorer_entry_list",
	"aveloxis_data.explorer_commits_and_committers_daily_count",
	"aveloxis_data.explorer_contributor_actions",
	// augur_new_contributors is a VIEW alias for
	// explorer_contributor_actions as of v0.25.6 (was a MATERIALIZED
	// VIEW pre-v0.25.5, dropped outright in v0.25.5, restored as a
	// plain VIEW in v0.25.6 because operators query it to identify
	// new contributors). VIEWs don't need refresh — they read from
	// the underlying matview live.
	"aveloxis_data.explorer_new_contributors",
	"aveloxis_data.explorer_user_repos",
	"aveloxis_data.explorer_pr_response_times",
	"aveloxis_data.explorer_pr_assignments",
	"aveloxis_data.explorer_issue_assignments",
	"aveloxis_data.explorer_pr_response",
	"aveloxis_data.explorer_repo_languages",
	// explorer_libyear_all converted to a regular VIEW alias in v0.25.5
	// (was byte-for-byte identical SQL to _summary). The alias name stays
	// queryable for downstream tooling but doesn't need a refresh pass.
	"aveloxis_data.explorer_libyear_summary",
	"aveloxis_data.explorer_libyear_detail",
	"aveloxis_data.issue_reporter_created_at",
	"aveloxis_data.explorer_contributor_recent_actions",
	"aveloxis_data.explorer_pr_files",
	"aveloxis_data.explorer_cntrb_per_file",
	"aveloxis_data.explorer_repo_files",
	// The supply-chain package views are NOT here: they are Aveloxis-owned
	// (supply_chain_views.go, v0.29.61) with their own build, probe and
	// refresh cadence; this list is the 8Knot set.
}

// RefreshMaterializedViews refreshes all materialized views concurrently.
// Uses CONCURRENTLY where a unique index exists (doesn't lock reads during refresh).
// Falls back to non-concurrent refresh if the view has never been populated.
func RefreshMaterializedViews(ctx context.Context, pg *PostgresStore, logger *slog.Logger) error {
	start := time.Now()

	// Materialized views are optional (v0.29.57), so ask the DATABASE
	// whether this one has them — not the config, which can disagree with
	// reality in both directions: a deployment that turned them off still
	// HAS the views it built before (turning the knob off does not drop
	// them), and one that turned them on has none until a migrate runs.
	// Refreshing what is not there logged twenty WARNs and a "20 of 20
	// views stale" ERROR on every rebuild day, about a feature the operator
	// had switched off. This check owns the question for BOTH callers —
	// the weekly rebuild and `aveloxis refresh-views`.
	//
	// By NAME (v0.29.61, review round 1): the supply-chain pair lives in
	// the same schema on every deployment now, so "any matview here?"
	// would answer yes for a database without the 8Knot set and this loop
	// would issue twenty REFRESHes of absent views — the very symptom
	// v0.29.57 fixed.
	present, err := eightKnotMatviewsPresent(ctx, pg)
	if err != nil {
		return fmt.Errorf("checking for materialized views: %w", err)
	}
	if present == 0 {
		logger.Info("no 8Knot materialized views in this database — nothing to refresh (collection.materialized_views is off, or no migrate has built them yet; the supply-chain views refresh on their own)")
		return nil
	}

	logger.Info("refreshing materialized views", "set", "8knot", "count", len(matviewNames), "present", present)

	// Pass 26 (v0.28.18): the sibling of the dm_ aggregate fix — a failed
	// REFRESH was a WARN and the function returned nil, so
	// `aveloxis refresh-views` exited 0 over a stale view. Keep going,
	// accumulate, return.
	var failed []error
	for i, name := range matviewNames {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		if err := refreshMatview(ctx, pg, logger, name, matviewRefreshConcurrentlySQL(i), matviewRefreshSQL(i)); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failed = append(failed, err)
			continue // Don't abort all views if one fails.
		}
	}

	if ctx.Err() != nil {
		return ctx.Err() // a cancel inside the last view is one exit, not "complete"
	}
	logger.Info("materialized view refresh complete",
		"total_duration", time.Since(start).Truncate(time.Second), "failed", len(failed))
	if len(failed) > 0 {
		return boundedJoin(fmt.Sprintf("materialized view refresh left %d of %d views stale", len(failed), len(matviewNames)), failed, partialFailureSample)
	}
	return nil
}

// eightKnotMatviewsPresent counts the members of matviewNames that exist,
// by name in pg_matviews (the alias views are plain views and refresh
// nothing).
func eightKnotMatviewsPresent(ctx context.Context, pg *PostgresStore) (int, error) {
	bare := make([]string, 0, len(matviewNames))
	for _, n := range matviewNames {
		bare = append(bare, strings.TrimPrefix(n, "aveloxis_data."))
	}
	var present int
	err := pg.pool.QueryRow(ctx,
		`SELECT count(*) FROM pg_matviews WHERE schemaname = 'aveloxis_data' AND matviewname = ANY($1)`, bare).Scan(&present)
	return present, err
}

// The two refresh statements for the i-th of matviewNames (CONCURRENTLY
// first; plain when the view has never been populated): functions of the
// index, so that the write-policy check runs them for every view.
func matviewRefreshConcurrentlySQL(i int) string {
	name := matviewNames[i]
	return fmt.Sprintf("REFRESH MATERIALIZED VIEW CONCURRENTLY %s", name)
}

func matviewRefreshSQL(i int) string {
	name := matviewNames[i]
	return fmt.Sprintf("REFRESH MATERIALIZED VIEW %s", name)
}

// refreshMatview refreshes ONE materialized view: CONCURRENTLY first (a
// unique index and a populated view; reads keep going), then plainly. A
// shutdown is not a failed view (Copilot round 8: the in-flight Exec that
// OBSERVED the cancellation is past the loop-top guard, and the plain
// retry on the same dead ctx would land as a WARN plus a stale-view
// failure on every `stop serve`) — the caller reads ctx.Err(). Any other
// failure is logged here and returned for the caller to accumulate. Shared
// by the 8Knot set and the supply-chain pair (SR-17).
func refreshMatview(ctx context.Context, pg *PostgresStore, logger *slog.Logger, name, concurrentlySQL, plainSQL string) error {
	viewStart := time.Now()
	_, err := pg.pool.Exec(ctx, concurrentlySQL)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			logger.Info("materialized view refresh interrupted by shutdown", "view", name)
			return err
		}
		_, err = pg.pool.Exec(ctx, plainSQL)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				logger.Info("materialized view refresh interrupted by shutdown", "view", name)
				return err
			}
			logger.Warn("failed to refresh materialized view",
				"view", name, "error", err, "duration", time.Since(viewStart))
			return fmt.Errorf("view %s: %w", name, err)
		}
	}
	logger.Info("refreshed materialized view",
		"view", name, "duration", time.Since(viewStart).Truncate(time.Millisecond))
	return nil
}
