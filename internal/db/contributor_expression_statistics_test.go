// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestRunMigrationsWiresTheContributorExpressionStatistics is the wiring half
// of the contributor expression statistics (worklist §9.2); the DB tier
// (contributor_expression_statistics_db_test.go) pins the behaviour. The
// step must be called from stage 10, after the advisory store's steps (the
// end of stage 10 when it was added: docs/contributing/schema-migrations.md
// "Where a new step goes"), so every database the ordinary migrate reaches
// gets the statistics. Comments are stripped so prose naming the helper
// cannot satisfy the pin.
func TestRunMigrationsWiresTheContributorExpressionStatistics(t *testing.T) {
	stage := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func migrateStage10RecentReleases("))
	call := strings.Index(stage, "migrateContributorExpressionStatistics(ctx, pg, logger, errs)")
	if call < 0 {
		t.Fatal("migrateStage10RecentReleases does not call migrateContributorExpressionStatistics(ctx, pg, logger, errs): " +
			"no migrate would create the contributor expression statistics, and the planner keeps its 0.5% guess for " +
			"COALESCE(cntrb_deleted, 0) = 0 and lower(gh_login) (worklist §9.2)")
	}
	advisory := strings.Index(stage, "migrateAdvisoryStore(ctx, pg, logger, errs)")
	if advisory < 0 {
		t.Fatal("migrateStage10RecentReleases no longer calls migrateAdvisoryStore; the placement pin needs a new anchor")
	}
	if call < advisory {
		t.Error("the contributor expression statistics run before migrateAdvisoryStore: a new step goes at the end of stage 10")
	}
}

// TestContributorExpressionStatisticsListMatchesItsSteps: the step's ANALYZE
// decision and its log walk contributorExpressionStatistics, while the
// objects are made by the literal CREATE STATISTICS statements (literal so the
// step-order golden sees them). A statement added without its name in the
// list would never be checked for missing data, so its table would not be
// analyzed after it is created; a name in the list without a statement would
// be analyzed for at every migrate.
func TestContributorExpressionStatisticsListMatchesItsSteps(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func migrateContributorExpressionStatistics("))
	var created []string
	for _, m := range regexp.MustCompile(`CREATE STATISTICS IF NOT EXISTS aveloxis_data\.(\w+)\s+ON\s+\([^\n]*\)\s+FROM aveloxis_data\.contributors`).FindAllStringSubmatch(body, -1) {
		created = append(created, m[1])
	}
	if n := strings.Count(body, "CREATE STATISTICS"); n != len(created) {
		t.Fatalf("%d CREATE STATISTICS statements, %d read as IF NOT EXISTS on aveloxis_data.contributors: every statement must be one", n, len(created))
	}
	if !slices.Equal(created, contributorExpressionStatistics) {
		t.Errorf("the step creates %v, contributorExpressionStatistics lists %v: they must name the same objects in the same order", created, contributorExpressionStatistics)
	}
}
