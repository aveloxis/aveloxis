// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
)

// The names the migrate owns, written out here rather than read from
// contributorExpressionStatistics, so a renamed statistic fails this test
// instead of moving it along. contributors_deleted_expr is the name the
// operator gave the object made by hand on a production database
// (worklist §9.2); the migrate must keep it so that object is adopted.
var wantContributorStatistics = []string{"contributors_deleted_expr", "contributors_gh_login_lower_expr"}

// TestMigrateCreatesTheContributorExpressionStatistics: the package database
// was migrated by its TestMain (an established deployment), so both
// statistics must be on aveloxis_data.contributors under their names, each
// on the expression the contributor SQL writes.
func TestMigrateCreatesTheContributorExpressionStatistics(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testMigrate(ctx, t, store)

	defs := contributorStatisticsDefinitions(ctx, t, store)
	for name, frag := range map[string][]string{
		"contributors_deleted_expr":        {"COALESCE(", "cntrb_deleted", ", 0)"},
		"contributors_gh_login_lower_expr": {"lower(gh_login)"},
	} {
		def, ok := defs[name]
		if !ok {
			t.Errorf("no statistics aveloxis_data.%s on aveloxis_data.contributors after a migrate (have %v)", name, defs)
			continue
		}
		for _, f := range frag {
			if !strings.Contains(def, f) {
				t.Errorf("aveloxis_data.%s is %q, want an expression with %q", name, def, f)
			}
		}
	}
}

// TestContributorExpressionStatisticsFixTheEstimateAndAnalyzeOnlyWhenNeeded
// drives migrateContributorExpressionStatistics on a seeded contributors
// table:
//
//   - without the statistics, an analyzed table still gets the planner's
//     0.5% default for COALESCE(cntrb_deleted, 0) = 0 and for
//     lower(gh_login) = $1 (the partial index on LOWER(gh_login) gives the
//     planner nothing: it ignores a partial index's statistics);
//   - the step creates both, analyzes once, and the estimates follow the
//     data;
//   - a second run creates nothing and does not analyze;
//   - an object made by hand under the same name, and analyzed, is adopted
//     and not analyzed again; one made by hand and never analyzed gets its
//     ANALYZE (decided on the missing statistics, as the expression-index
//     helper decides).
//
// The seed is 5,000 rows, enough for 0.5% to be far from the real count.
func TestContributorExpressionStatisticsFixTheEstimateAndAnalyzeOnlyWhenNeeded(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testMigrate(ctx, t, store)

	// Registered first so it runs last: whatever the test dropped, the
	// package database leaves with the migrate's statistics in place.
	t.Cleanup(func() {
		var errs []error
		migrateContributorExpressionStatistics(context.Background(), store, slog.New(slog.DiscardHandler), &errs)
		if len(errs) != 0 {
			t.Errorf("restoring the statistics: %v", errs)
		}
	})
	// Autovacuum off for the test: 5,000 new rows pass its analyze
	// threshold, and an autoanalyze between the step's CREATE and its probe
	// would read as "the step did not analyze".
	mustExecRetry(ctx, t, store, `ALTER TABLE aveloxis_data.contributors SET (autovacuum_enabled = false)`)
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `ALTER TABLE aveloxis_data.contributors RESET (autovacuum_enabled)`)
	})
	const seedDelete = `DELETE FROM aveloxis_data.contributors WHERE cntrb_login LIKE 'exprstat-seed-%'`
	mustExecRetry(ctx, t, store, seedDelete)
	t.Cleanup(func() { cleanupExecRetry(context.Background(), store, seedDelete) })
	// One row in fifty deleted, one in three NULL (the COALESCE's reason).
	mustExecRetry(ctx, t, store, `
		INSERT INTO aveloxis_data.contributors (cntrb_login, gh_login, cntrb_deleted)
		SELECT 'exprstat-seed-' || g, 'ExprStat' || g,
		       CASE WHEN g % 50 = 0 THEN 1 WHEN g % 3 = 0 THEN NULL ELSE 0 END
		FROM generate_series(1, 5000) g`)

	dropBoth := func() {
		t.Helper()
		for _, name := range wantContributorStatistics {
			mustExecRetry(ctx, t, store, `DROP STATISTICS IF EXISTS aveloxis_data.`+name)
		}
	}
	const (
		deletedQuery = `SELECT 1 FROM aveloxis_data.contributors c WHERE COALESCE(c.cntrb_deleted, 0) = 0`
		loginQuery   = `SELECT 1 FROM aveloxis_data.contributors WHERE LOWER(gh_login) = 'exprstat77'`
	)
	var live, liveLogin float64
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE COALESCE(cntrb_deleted, 0) = 0),
		count(*) FILTER (WHERE LOWER(gh_login) = 'exprstat77') FROM aveloxis_data.contributors`).Scan(&live, &liveLogin); err != nil {
		t.Fatal(err)
	}

	// Before: no statistics, the table analyzed.
	dropBoth()
	mustExecRetry(ctx, t, store, `ANALYZE aveloxis_data.contributors`)
	var reltuples float64
	if err := store.pool.QueryRow(ctx, `SELECT reltuples FROM pg_class WHERE oid = 'aveloxis_data.contributors'::regclass`).Scan(&reltuples); err != nil {
		t.Fatal(err)
	}
	beforeDeleted, beforeLogin := planRows(ctx, t, store, deletedQuery), planRows(ctx, t, store, loginQuery)
	t.Logf("before: COALESCE(cntrb_deleted, 0) = 0 estimated %.0f of %.0f live (reltuples %.0f); lower(gh_login) estimated %.0f of %.0f",
		beforeDeleted, live, reltuples, beforeLogin, liveLogin)
	if beforeDeleted > reltuples*0.006+1 || beforeLogin > reltuples*0.006+1 || beforeLogin < 10 {
		t.Fatalf("premise: without the statistics the planner should guess 0.5%% of %.0f rows; got %.0f and %.0f", reltuples, beforeDeleted, beforeLogin)
	}

	// The step creates both and analyzes once.
	rec := runContributorStatisticsStep(ctx, t, store)
	if got := rec.strings("created"); !slices.Equal(got, wantContributorStatistics) {
		t.Errorf("first run: created %v, want %v", got, wantContributorStatistics)
	}
	if !rec.analyzed() || rec.Level != "INFO" {
		t.Errorf("first run: analyzed %v at %s, want an ANALYZE logged at INFO", rec.analyzed(), rec.Level)
	}
	afterDeleted, afterLogin := planRows(ctx, t, store, deletedQuery), planRows(ctx, t, store, loginQuery)
	t.Logf("after: COALESCE(cntrb_deleted, 0) = 0 estimated %.0f of %.0f; lower(gh_login) estimated %.0f of %.0f",
		afterDeleted, live, afterLogin, liveLogin)
	if afterDeleted < live*0.9 || afterDeleted > live*1.1 {
		t.Errorf("after the step: COALESCE(cntrb_deleted, 0) = 0 estimated %.0f, live %.0f: want within 10%%", afterDeleted, live)
	}
	if afterLogin > 3 {
		t.Errorf("after the step: lower(gh_login) = one login estimated %.0f, live %.0f: want at most 3", afterLogin, liveLogin)
	}

	// A second run is a no-op: nothing created, no ANALYZE.
	rec = runContributorStatisticsStep(ctx, t, store)
	if got := rec.strings("created"); len(got) != 0 {
		t.Errorf("second run: created %v, want nothing", got)
	}
	if got := rec.strings("already_present"); !slices.Equal(got, wantContributorStatistics) {
		t.Errorf("second run: already present %v, want %v", got, wantContributorStatistics)
	}
	if rec.analyzed() || rec.Level != "DEBUG" {
		t.Errorf("second run: analyzed %v at %s, want no ANALYZE and the record at DEBUG", rec.analyzed(), rec.Level)
	}

	// Made by hand under the migrate's name, then analyzed (what the
	// operator did on production): adopted, not analyzed again.
	mustExecRetry(ctx, t, store, `DROP STATISTICS aveloxis_data.contributors_deleted_expr`)
	mustExecRetry(ctx, t, store, `CREATE STATISTICS aveloxis_data.contributors_deleted_expr ON (COALESCE(cntrb_deleted, 0)) FROM aveloxis_data.contributors`)
	mustExecRetry(ctx, t, store, `ANALYZE aveloxis_data.contributors`)
	rec = runContributorStatisticsStep(ctx, t, store)
	if got := rec.strings("created"); len(got) != 0 || rec.analyzed() {
		t.Errorf("hand-made and analyzed: created %v, analyzed %v; want it adopted with no ANALYZE", got, rec.analyzed())
	}

	// Made by hand and never analyzed: adopted, and analyzed, because its
	// statistics are missing.
	mustExecRetry(ctx, t, store, `DROP STATISTICS aveloxis_data.contributors_deleted_expr`)
	mustExecRetry(ctx, t, store, `CREATE STATISTICS aveloxis_data.contributors_deleted_expr ON (COALESCE(cntrb_deleted, 0)) FROM aveloxis_data.contributors`)
	rec = runContributorStatisticsStep(ctx, t, store)
	if got := rec.strings("created"); len(got) != 0 || !rec.analyzed() {
		t.Errorf("hand-made, never analyzed: created %v, analyzed %v; want it adopted and analyzed", got, rec.analyzed())
	}
	if got := planRows(ctx, t, store, deletedQuery); got < live*0.9 {
		t.Errorf("hand-made, never analyzed: after the step the estimate is %.0f, live %.0f", got, live)
	}
}

// contributorStatisticsDefinitions maps each statistics object on
// aveloxis_data.contributors to its definition.
func contributorStatisticsDefinitions(ctx context.Context, t *testing.T, store *PostgresStore) map[string]string {
	t.Helper()
	rows, err := store.pool.Query(ctx, `
		SELECT s.stxname, pg_get_statisticsobjdef(s.oid)
		FROM pg_statistic_ext s
		JOIN pg_namespace n ON n.oid = s.stxnamespace
		WHERE n.nspname = 'aveloxis_data' AND s.stxrelid = 'aveloxis_data.contributors'::regclass`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name, def string
		if err := rows.Scan(&name, &def); err != nil {
			t.Fatal(err)
		}
		out[name] = def
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// planRows is the planner's row estimate for the query's top node.
func planRows(ctx context.Context, t *testing.T, store *PostgresStore, query string) float64 {
	t.Helper()
	var raw []byte
	if err := store.pool.QueryRow(ctx, `EXPLAIN (FORMAT JSON) `+query).Scan(&raw); err != nil {
		t.Fatalf("EXPLAIN %s: %v", query, err)
	}
	var plan []struct {
		Plan struct {
			Rows float64 `json:"Plan Rows"`
		} `json:"Plan"`
	}
	if err := json.Unmarshal(raw, &plan); err != nil || len(plan) != 1 {
		t.Fatalf("EXPLAIN %s: %v (%s)", query, err, raw)
	}
	return plan[0].Plan.Rows
}

// statisticsRecord is the one record the step logs per run.
type statisticsRecord struct {
	Level string
	attrs map[string]any
}

func (r statisticsRecord) strings(key string) []string {
	var out []string
	list, _ := r.attrs[key].([]any)
	for _, v := range list {
		s, _ := v.(string)
		out = append(out, s)
	}
	return out
}

func (r statisticsRecord) analyzed() bool {
	b, _ := r.attrs["analyzed"].(bool)
	return b
}

// runContributorStatisticsStep runs the step with a capturing logger, fails
// on any step error, and returns its record.
func runContributorStatisticsStep(ctx context.Context, t *testing.T, store *PostgresStore) statisticsRecord {
	t.Helper()
	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	var errs []error
	migrateContributorExpressionStatistics(ctx, store, logger, &errs)
	if len(errs) != 0 {
		t.Fatalf("migrateContributorExpressionStatistics: %v", errs)
	}
	var found []statisticsRecord
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) != nil || m["msg"] != "contributor expression statistics" {
			continue
		}
		level, _ := m["level"].(string)
		found = append(found, statisticsRecord{Level: level, attrs: m})
	}
	if len(found) != 1 {
		t.Fatalf("want exactly one %q record, got %d in:\n%s", "contributor expression statistics", len(found), buf.String())
	}
	return found[0]
}
