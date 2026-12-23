// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The scorecard failure count is two columns of aveloxis_data.repos. A new
// database gets them from schema.sql; an existing one no-ops that CREATE
// TABLE and gets them from the migrate's ALTER guard. Both halves are
// pinned, with comments stripped so prose cannot satisfy either.
func TestScorecardFailureColumnsAreDeclaredAndMigrated(t *testing.T) {
	schema := srctest.StripSQLComments(srctest.Read(t, "internal/db/schema.sql"))
	start := strings.Index(schema, "CREATE TABLE IF NOT EXISTS aveloxis_data.repos (")
	if start < 0 {
		t.Fatal("schema.sql no longer creates aveloxis_data.repos in the spelling this test looks for")
	}
	repos := schema[start:]
	end := strings.Index(repos, "\n);")
	if end < 0 {
		t.Fatal("the end of the repos table was not found")
	}
	repos = repos[:end]
	for column, decl := range map[string]string{
		"scorecard_failed_attempts": `\n\s+scorecard_failed_attempts\s+INTEGER DEFAULT 0\s*(,|$)`,
		"scorecard_last_failed_at":  `\n\s+scorecard_last_failed_at\s+TIMESTAMPTZ\s*(,|$)`,
	} {
		if !regexp.MustCompile(decl).MatchString(repos) {
			t.Errorf("schema.sql must declare repos.%s (looked for %s inside the repos table)", column, decl)
		}
	}

	stage := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func migrateStage3ScancodeDistribution("))
	for _, add := range []string{
		`addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scorecard_failed_attempts", "INTEGER DEFAULT 0")`,
		`addColumnIfMissing(ctx, pg, logger, errs, "aveloxis_data.repos", "scorecard_last_failed_at", "TIMESTAMPTZ")`,
	} {
		if !strings.Contains(stage, add) {
			t.Errorf("the migrate must add the column for existing databases: %s", add)
		}
	}
}

// After a migrate the two columns exist with the declared types, and the
// count's default is 0, so a repository added later starts with none.
func TestScorecardFailureColumnsExistAfterMigrate(t *testing.T) {
	store, ctx := scorecardModeConnect(t)
	t.Cleanup(store.pool.Close)
	rows, err := store.pool.Query(ctx, `
		SELECT column_name, data_type, COALESCE(column_default, ''), is_nullable
		FROM information_schema.columns
		WHERE table_schema = 'aveloxis_data' AND table_name = 'repos'
		  AND column_name IN ('scorecard_failed_attempts', 'scorecard_last_failed_at')`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	got := map[string][3]string{}
	for rows.Next() {
		var name, typ, def, nullable string
		if err := rows.Scan(&name, &typ, &def, &nullable); err != nil {
			t.Fatal(err)
		}
		got[name] = [3]string{typ, def, nullable}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := map[string][3]string{
		"scorecard_failed_attempts": {"integer", "0", "YES"},
		"scorecard_last_failed_at":  {"timestamp with time zone", "", "YES"},
	}
	for name, w := range want {
		if got[name] != w {
			t.Errorf("repos.%s is %v after the migrate, want %v (type, default, nullable)", name, got[name], w)
		}
	}

	repoID := seedScorecardRepo(t, store, ctx, "_avscbackoffdefault")
	attempts, failedAt, _ := scorecardFailureColumns(t, store, ctx, repoID)
	if attempts == nil || *attempts != 0 || failedAt != nil {
		t.Errorf("a repository added after the migrate: attempts %v, failed at %v; want 0 and NULL", attempts, failedAt)
	}
}
