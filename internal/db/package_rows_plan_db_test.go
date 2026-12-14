// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
)

// The SHAPE of the fleet's package statements (review round 1, C1). The
// first form put the exposure rows and the declarations in WITH queries
// that were each read twice; PostgreSQL materializes such a query, so every
// request read both views whole, a single package's profile included,
// which had been one index lookup. No test of results can see that.
//
// With sequential scans disabled the planner shows which index paths a
// statement ALLOWS (a small test database plans sequential scans whatever
// the statement). What is held:
//   - one package from the views: no WITH scan, no sequential scan, and
//     both views' indexes and the exposure view's key index in use;
//   - a list page from the views: no WITH scan, and a request's ecosystem
//     filter reaches the views (it is an index condition, not a filter
//     over a materialized set).
func TestTheFleetPackageStatementsDoNotMaterializeTheViews(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	if err := CreateSupplyChainViews(ctx, store, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	dropSupplyChainViewsAtEnd(t, store)
	conn, err := store.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The setting is the connection's, and the connection goes back to the
	// pool: put it back first. In ONE cleanup, in that order: a deferred
	// release would run before a cleanup that still uses the connection
	// (SR-9).
	t.Cleanup(func() {
		_, _ = conn.Exec(context.Background(), `RESET enable_seqscan`)
		conn.Release()
	})
	if _, err := conn.Exec(ctx, `SET enable_seqscan = off`); err != nil {
		t.Fatal(err)
	}
	plan := func(sql string, args ...any) string {
		t.Helper()
		rows, err := conn.Query(ctx, "EXPLAIN (COSTS OFF) "+sql, args...)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var lines []string
		for rows.Next() {
			var l string
			if err := rows.Scan(&l); err != nil {
				t.Fatal(err)
			}
			lines = append(lines, l)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return strings.Join(lines, "\n")
	}

	one, err := packageOneRowSQL(exposureFromView, true)
	if err != nil {
		t.Fatal(err)
	}
	p := plan(one, "npm", "lodash", "npm|lodash")
	if strings.Contains(p, "CTE Scan") || strings.Contains(p, "Seq Scan") {
		t.Errorf("one package from the views reads a view whole:\n%s", p)
	}
	for _, index := range []string{"idx_explorer_package_exposure_pkg", "idx_explorer_package_usage_pkg", "idx_explorer_package_exposure_key"} {
		if !strings.Contains(p, index) {
			t.Errorf("one package from the views does not use %s:\n%s", index, p)
		}
	}

	page, count, err := packageExposureListSQL(exposureFromView, true, true, false, "repos")
	if err != nil {
		t.Fatal(err)
	}
	for label, p := range map[string]string{"the page": plan(page, "npm", 50, 0), "the count": plan(count, "npm")} {
		if strings.Contains(p, "CTE Scan") {
			t.Errorf("%s from the views scans a materialized WITH query:\n%s", label, p)
		}
		if !strings.Contains(p, "Index Cond: (ecosystem = 'npm'::text)") {
			t.Errorf("%s: the ecosystem filter does not reach the exposure view as an index condition:\n%s", label, p)
		}
	}
	// The cohort's statement DOES use WITH queries, on purpose: each half
	// is an aggregate read twice. Held so that the reason is not lost.
	cohort, _, err := packageExposureListSQL(exposureFromCohort, true, false, false, "repos")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Count(cohort, "WITH xa AS") != 1 || strings.Count(cohort, "ua AS") != 1 {
		t.Error("the cohort's statement no longer computes each aggregate once in a WITH query: read twice inline, each would be computed twice")
	}
}
