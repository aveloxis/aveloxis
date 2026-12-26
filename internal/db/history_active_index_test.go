// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// aChangedPredicateNeedsANewIndexName is what the failure of a test that pins
// the predicate of a partial index tells the person who changed it. Updating
// the pinned text is not enough: the databases that already have the index
// keep the predicate it was built with.
const aChangedPredicateNeedsANewIndexName = "A changed predicate needs a NEW index name in the migrate step, and a step that drops the old index once the new one is valid: " +
	"on a database that already has the index, CREATE INDEX CONCURRENTLY IF NOT EXISTS finds the name and keeps the old predicate, " +
	"the changed statement no longer implies it, and the planner stops using the index without a word. " +
	"The old name is never used again (its drop runs at every migrate). Do not just update this test."

// TestHistoryActiveIndexPredicateIsThePriorityFilter: the partial index
// serves the history claim's priority pass only while the pass's filter
// implies the index predicate, so both are one constant. The migrate writes
// that constant as the predicate, the priority filter is it, the fallback
// filter is "not true of it" (a row in neither pass would never be claimed,
// a row in both would be claimed twice; a row whose class is NULL is in the
// fallback), and the constant names exactly the two active classes. A change
// to one side alone fails here, before the planner quietly stops using the
// index.
// TestHistoryPriorityClaimReadsOnlyActiveRows is the runtime half: the
// planner does use the index for the statement.
func TestHistoryActiveIndexPredicateIsThePriorityFilter(t *testing.T) {
	const wantPredicate = `gh_activity_class IN ('public-active', 'private-active')`
	if historyActiveClassSQL != wantPredicate {
		t.Errorf("historyActiveClassSQL is %q, want %q, the predicate idx_contributors_history_active_due was built with. %s",
			historyActiveClassSQL, wantPredicate, aChangedPredicateNeedsANewIndexName)
	}
	// The classes ClassifyContributorActivity gives a contributor with
	// activity in the trailing year are the two the constant names.
	for _, class := range []string{model.ClassifyContributorActivity(1, 0, 2026), model.ClassifyContributorActivity(0, 1, 2026)} {
		if !strings.Contains(historyActiveClassSQL, "'"+class+"'") {
			t.Errorf("historyActiveClassSQL does not name the active class %q", class)
		}
	}
	for _, class := range []string{model.ClassifyContributorActivity(0, 0, 2026), model.ClassifyContributorActivity(0, 0, 0)} {
		if strings.Contains(historyActiveClassSQL, "'"+class+"'") {
			t.Errorf("historyActiveClassSQL names %q, which is not an active class", class)
		}
	}
	if historyPriorityFilter != "AND "+historyActiveClassSQL {
		t.Errorf("historyPriorityFilter is %q, want the index predicate itself", historyPriorityFilter)
	}
	// IS NOT TRUE, not NOT: the negation of a NULL is NULL, and a row whose
	// class is NULL would be in neither pass.
	if historyFallbackFilter != "AND ("+historyActiveClassSQL+") IS NOT TRUE" {
		t.Errorf("historyFallbackFilter is %q, want every row the index predicate is not true of", historyFallbackFilter)
	}

	stage := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func migrateStage10RecentReleases("))
	const step = `execCreateIndexConcurrently(ctx, pg, logger, errs, "aveloxis_data", "idx_contributors_history_active_due",
		` + "`" + `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_history_active_due
		 ON aveloxis_data.contributors (gh_history_backfilled_at ASC NULLS FIRST)
		 WHERE ` + "`" + `+historyActiveClassSQL)`
	if !srctest.ContainsNormalized(stage, step) {
		t.Errorf("migrateStage10RecentReleases must build the index with historyActiveClassSQL as its predicate:\n%s\n%s", step, aChangedPredicateNeedsANewIndexName)
	}
	// The name is new and stays: a name some step drops would be rebuilt by
	// every migrate.
	pkg := strings.ToUpper(srctest.StripGoComments(srctest.PackageSource(t, "internal/db", 20)))
	for _, drop := range []string{"DROP INDEX IF EXISTS AVELOXIS_DATA.", "DROP INDEX CONCURRENTLY IF EXISTS AVELOXIS_DATA."} {
		if strings.Contains(pkg, drop+"IDX_CONTRIBUTORS_HISTORY_ACTIVE_DUE") {
			t.Errorf("idx_contributors_history_active_due is the target of a %q step, which runs on every migrate", drop)
		}
	}
}
