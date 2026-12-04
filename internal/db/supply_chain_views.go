// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

// The supply-chain package views (v0.29.60) are AVELOXIS-OWNED: the GUI's
// dependencies page reads them through the API and nothing in 8Knot does,
// and they are aggregates of a few seconds each, not the hours-long 8Knot
// batch in matviews.sql. v0.29.61 gave them their own
// lifecycle, apart from the 8Knot set in every way that costs something:
//
//   - built from the Go SQL the API runs live for a cohort
//     (PackageExposureMatviewSQL / PackageAdvisoryMatviewSQL — one body,
//     SR-17), never from matviews.sql;
//   - each view is one statement, so a missing member is built alone (the
//     whole-set rule of CreateMaterializedViewsIfNotExist exists because
//     matviews.sql is one batch — that reason does not apply here);
//   - governed by the store's supplyChainMode (serve asks for IfMissing,
//     migrate for Rebuild whether or not --skip-views was passed; the zero
//     value builds none) and NOT by collection.materialized_views, which is
//     the 8Knot switch;
//   - refreshed by the scheduler every collection.supply_chain_refresh_hours
//     (RefreshSupplyChainViews) and by `aveloxis refresh-views` (--set
//     supply-chain or all), never by the weekly 8Knot rebuild.

// supplyChainViewNames are the Aveloxis-owned materialized views, bare
// (schema aveloxis_data). The ONE list: the builder, the probe, the refresh,
// the deploy checklist's count query (SupplyChainViewNamesSQLList) and the
// tests that keep matviews.sql and matviewNames free of them all read it.
var supplyChainViewNames = []string{"explorer_package_exposure", "explorer_package_advisory", "explorer_package_usage"}

// SupplyChainViewNamesSQLList renders, for an SQL IN list, the two views
// the set had before 0.29.253:
// 'explorer_package_exposure', 'explorer_package_advisory'. Its only
// readers are deploy ladders of releases that had those two, whose text is
// frozen (operators ran it, and it says "must print 2"): a view added to
// the set later must not change what they print, so this is the first two
// names and not the list.
func SupplyChainViewNamesSQLList() string {
	const historical = 2
	quoted := make([]string, 0, historical)
	for _, n := range supplyChainViewNames[:historical] {
		quoted = append(quoted, "'"+n+"'")
	}
	return strings.Join(quoted, ", ")
}

type supplyChainView struct {
	name  string
	body  string
	index string // the unique key REFRESH CONCURRENTLY needs
}

func supplyChainViewDefs() []supplyChainView {
	return []supplyChainView{
		{supplyChainViewNames[0], PackageExposureMatviewSQL(), "(ecosystem, package_name)"},
		{supplyChainViewNames[1], PackageAdvisoryMatviewSQL(), "(ecosystem, package_name, vuln_id)"},
		// 0.29.253: repositories declaring each package (package_usage.go).
		{supplyChainViewNames[2], PackageUsageMatviewSQL(), "(package_key)"},
	}
}

// The three statements that (re-)create the i-th of supplyChainViewDefs:
// functions of the index, so that the write-policy check runs them for
// every view.
func supplyChainViewDropSQL(i int) string {
	v := supplyChainViewDefs()[i]
	return fmt.Sprintf("DROP MATERIALIZED VIEW IF EXISTS aveloxis_data.%s CASCADE", v.name)
}

func supplyChainViewCreateSQL(i int) string {
	v := supplyChainViewDefs()[i]
	return fmt.Sprintf("CREATE MATERIALIZED VIEW aveloxis_data.%s AS %s", v.name, v.body)
}

func supplyChainViewIndexSQL(i int) string {
	v := supplyChainViewDefs()[i]
	return fmt.Sprintf("CREATE UNIQUE INDEX idx_%s_pkg ON aveloxis_data.%s %s", v.name, v.name, v.index)
}

// supplyChainLookupIndexes are the non-unique indexes the readers need
// beside each view's unique key.
//
// The exposure view by package key (0.29.264; review round 1, C1): a
// package's profile asks whether any exposure row holds a key, and without
// this index that question read the view whole.
var supplyChainLookupIndexes = []struct{ view, columns string }{
	{"explorer_package_exposure", "(package_key)"},
}

// supplyChainViewLookupIndexSQL is the statement for the i-th of
// supplyChainLookupIndexes. IF NOT EXISTS: it is run after every build of
// the views, and a view that was not rebuilt keeps the index it has.
func supplyChainViewLookupIndexSQL(i int) string {
	d := supplyChainLookupIndexes[i]
	return fmt.Sprintf("CREATE INDEX IF NOT EXISTS idx_%s_key ON aveloxis_data.%s %s", d.view, d.view, d.columns)
}

// ensureSupplyChainLookupIndexes builds each lookup index whose view
// exists. A failure is returned with the view's name: the readers work
// without the index, slower.
func ensureSupplyChainLookupIndexes(ctx context.Context, pg *PostgresStore) error {
	present, err := supplyChainViewsPresentSet(ctx, pg)
	if err != nil {
		return fmt.Errorf("probing for supply-chain views: %w", err)
	}
	var failed []error
	for i := range supplyChainLookupIndexes {
		if !present[supplyChainLookupIndexes[i].view] {
			continue
		}
		if _, err := pg.pool.Exec(ctx, supplyChainViewLookupIndexSQL(i)); err != nil {
			failed = append(failed, fmt.Errorf("lookup index of %s: %w", supplyChainLookupIndexes[i].view, err))
		}
	}
	return errors.Join(failed...)
}

// The two refresh statements for the i-th of supplyChainViewNames.
func supplyChainRefreshConcurrentlySQL(i int) string {
	name := "aveloxis_data." + supplyChainViewNames[i]
	return fmt.Sprintf("REFRESH MATERIALIZED VIEW CONCURRENTLY %s", name)
}

func supplyChainRefreshSQL(i int) string {
	name := "aveloxis_data." + supplyChainViewNames[i]
	return fmt.Sprintf("REFRESH MATERIALIZED VIEW %s", name)
}

// createSupplyChainView drops and re-creates one view with its unique
// index in ONE transaction, so a failing CREATE leaves the previous view
// and its data in place (the 8Knot batch has the same property for the
// opposite reason: one statement batch, all or nothing).
func createSupplyChainView(ctx context.Context, pg *PostgresStore, dropSQL, createSQL, indexSQL string) error {
	tx, err := pg.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // a no-op after Commit
	if _, err := tx.Exec(ctx, dropSQL); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, createSQL); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, indexSQL); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// CreateSupplyChainViews (re-)creates every supply-chain view from its
// current definition — the path that applies a CHANGED definition, and what
// `aveloxis migrate` does on every run because it costs seconds. Every
// failure is logged and returned; the other views are still attempted.
func CreateSupplyChainViews(ctx context.Context, pg *PostgresStore, logger *slog.Logger) error {
	present, err := supplyChainViewsPresentSet(ctx, pg)
	if err != nil {
		return fmt.Errorf("probing for supply-chain views: %w", err)
	}
	// Read BEFORE the build begins: a fill that completes while the views
	// are being built did not key every row they were built from.
	keyed, err := pg.packageKeysFilledForUsage(ctx)
	if err != nil {
		return fmt.Errorf("reading the package key fills: %w", err)
	}
	var failed []error
	for i, v := range supplyChainViewDefs() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		start := time.Now()
		if err := createSupplyChainView(ctx, pg, supplyChainViewDropSQL(i), supplyChainViewCreateSQL(i), supplyChainViewIndexSQL(i)); err != nil {
			logCreateFailure(logger, v.name, present[v.name], err, time.Since(start))
			failed = append(failed, fmt.Errorf("view %s: %w", v.name, err))
			continue
		}
		logger.Info("supply-chain view created", "view", v.name, "duration", time.Since(start).Truncate(time.Millisecond))
	}
	if err := ensureSupplyChainLookupIndexes(ctx, pg); err != nil && ctx.Err() == nil { // a shutdown is not a failure
		// Not a failed view: every view above is built and answers
		// without the index (review round 2: counted as one, it failed
		// the migrate with "the previous views stay in place", which was
		// false, and kept the keyed mark from being written).
		logger.Warn("a supply-chain lookup index could not be built; package profiles are answered without it, slower, until the next `aveloxis migrate`", "error", err)
	}
	if len(failed) == 0 {
		if err := pg.setFleetUsageKeyed(ctx, keyed); err != nil {
			return fmt.Errorf("recording whether the supply-chain views are keyed: %w", err)
		}
	}
	return errors.Join(failed...)
}

// logCreateFailure says what a failed (re-)create leaves behind, by path
// (review round 1 finding 3): the transaction rolled back, so a view that
// EXISTED keeps its previous definition and data — the API keeps serving
// it where it can answer, and aggregates live where the reader selects a
// column the previous definition lacks (fleetViewCannotAnswer) — and a
// view that did not exist is still absent, which the API answers with the
// live aggregate.
func logCreateFailure(logger *slog.Logger, name string, existed bool, err error, took time.Duration) {
	if existed {
		logger.Error("supply-chain view re-create failed — the PREVIOUS definition and its data are kept. A reader it can still answer is served from it; a reader that needs a column this build added aggregates live. Fix the cause and re-run `aveloxis migrate`",
			"view", name, "error", err, "duration", took.Truncate(time.Millisecond))
		return
	}
	logger.Error("supply-chain view creation failed — the view is absent and the API aggregates live for it until a migrate builds it",
		"view", name, "error", err, "duration", took.Truncate(time.Millisecond))
}

// CreateSupplyChainViewsIfMissing is serve's startup rule for the supply-chain
// views: build whichever is absent, leave the present ones alone (their
// data refreshes on the scheduler's cadence). Reports whether ALL of
// them were built here: applySupplyChainViewMode records it on the store,
// and the scheduler skips its startup refresh only then — views built
// seconds earlier are WITH DATA, but a pre-existing view of a partial
// set aged through the downtime and still needs that refresh (round 2
// finding 3).
func CreateSupplyChainViewsIfMissing(ctx context.Context, pg *PostgresStore, logger *slog.Logger) (bool, error) {
	present, err := supplyChainViewsPresentSet(ctx, pg)
	if err != nil {
		return false, fmt.Errorf("probing for supply-chain views: %w", err)
	}
	keyed, err := pg.packageKeysFilledForUsage(ctx)
	if err != nil {
		return false, fmt.Errorf("reading the package key fills: %w", err)
	}
	builtCount := 0
	var failed []error
	for i, v := range supplyChainViewDefs() {
		if present[v.name] {
			continue
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		start := time.Now()
		if err := createSupplyChainView(ctx, pg, supplyChainViewDropSQL(i), supplyChainViewCreateSQL(i), supplyChainViewIndexSQL(i)); err != nil {
			logCreateFailure(logger, v.name, false, err, time.Since(start))
			failed = append(failed, fmt.Errorf("view %s: %w", v.name, err))
			continue
		}
		builtCount++
		logger.Info("supply-chain view created (was missing)", "view", v.name, "duration", time.Since(start).Truncate(time.Millisecond))
	}
	if builtCount == 0 && len(failed) == 0 {
		logger.Info("supply-chain views already exist, left alone at startup (their data refreshes on collection.supply_chain_refresh_hours; a changed definition lands on the next `aveloxis migrate`)",
			"views", len(present))
	}
	if builtCount > 0 {
		if err := ensureSupplyChainLookupIndexes(ctx, pg); err != nil && ctx.Err() == nil { // a shutdown is not a failure
			logger.Warn("a supply-chain lookup index could not be built; package profiles are answered without it, slower, until the next `aveloxis migrate`", "error", err)
		}
	}
	// The whole set built here is as keyed as the fills were when this
	// began. A partial build records nothing: the members that existed may
	// be older than the fills, and the next refresh decides.
	if builtCount == len(supplyChainViewNames) && len(failed) == 0 {
		if err := pg.setFleetUsageKeyed(ctx, keyed); err != nil {
			return true, fmt.Errorf("recording whether the supply-chain views are keyed: %w", err)
		}
	}
	return builtCount == len(supplyChainViewNames), errors.Join(failed...)
}

// supplyChainViewsPresentSet names the supply-chain views that exist.
func supplyChainViewsPresentSet(ctx context.Context, pg *PostgresStore) (map[string]bool, error) {
	rows, err := pg.pool.Query(ctx,
		`SELECT matviewname FROM pg_matviews WHERE schemaname = 'aveloxis_data' AND matviewname = ANY($1)`, supplyChainViewNames)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	present := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		present[name] = true
	}
	return present, rows.Err()
}

// RefreshSupplyChainViews refreshes the data of whichever supply-chain
// views exist (CONCURRENTLY: the unique index is part of the build). It
// asks the database, not the config, for the same reason
// RefreshMaterializedViews does. A view that is not built is not an
// error — serve or migrate builds it: with none built the refresh says so
// and returns, and one missing among built ones is named in a warning and
// skipped while the others are refreshed.
func RefreshSupplyChainViews(ctx context.Context, pg *PostgresStore, logger *slog.Logger) error {
	start := time.Now()
	present, err := supplyChainViewsPresentSet(ctx, pg)
	if err != nil {
		return fmt.Errorf("checking for supply-chain views: %w", err)
	}
	if len(present) == 0 {
		logger.Info("no supply-chain views in this database — nothing to refresh (`aveloxis migrate` or the next `aveloxis serve` start builds them; the API aggregates live meanwhile)")
		return nil
	}
	keyed, err := pg.packageKeysFilledForUsage(ctx)
	if err != nil {
		return fmt.Errorf("reading the package key fills: %w", err)
	}
	var failed []error
	for i, name := range supplyChainViewNames {
		if !present[name] {
			logger.Warn("supply-chain view not built — not refreshed; `aveloxis migrate` or the next `aveloxis serve` start builds it", "view", name)
			continue
		}
		if err := refreshMatview(ctx, pg, logger, "aveloxis_data."+name, supplyChainRefreshConcurrentlySQL(i), supplyChainRefreshSQL(i)); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			failed = append(failed, err)
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	logger.Info("supply-chain view refresh complete",
		"views", len(present), "total_duration", time.Since(start).Truncate(time.Millisecond), "failed", len(failed))
	if len(failed) > 0 {
		return boundedJoin(fmt.Sprintf("supply-chain view refresh left %d of %d views stale", len(failed), len(present)), failed, partialFailureSample)
	}
	// Every view exists and refreshed: the views are as keyed as the fills
	// were when this began. With a member missing nothing is recorded; the
	// build that adds it does.
	if len(present) == len(supplyChainViewNames) {
		if err := pg.setFleetUsageKeyed(ctx, keyed); err != nil {
			return fmt.Errorf("recording whether the supply-chain views are keyed: %w", err)
		}
	}
	return nil
}
