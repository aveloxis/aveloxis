// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/jackc/pgx/v5"
)

// TestClaimIndexesServeTheirQueries: each partial index of 0.30.4 is usable
// for the exact statement it was built for. With
// sequential scans priced out, the planner picks a partial index only if it
// can PROVE the statement's WHERE implies the index's predicate; a predicate
// spelled differently from the query (an operand order, a missing alias
// strip, a changed literal) leaves the index unused, which this catches. The
// migrate built the indexes for the package's database (TestMain).
//
// The planner chooses by cost, and on the package's nearly empty tables a
// competing index (idx_issues_repo_number also gives the order) can cost the
// same, so the choice was a tie and the test failed in one shuffled run. Each
// case therefore seeds the shape the index exists for, inside the rolled-back
// transaction (thousands of rows, a handful matching), and ANALYZEs it there,
// so the comparison is the one production makes. After the rollback the
// tables are analysed again, so the package's statistics describe its rows.
func TestClaimIndexesServeTheirQueries(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	const n = 5000 // rows the index skips; a handful match (production: thousands to millions)
	for _, tc := range []struct {
		name, index, sql, table string
		// seed fills the transaction with the shape and returns the args.
		seed func(t *testing.T, tx pgx.Tx) []any
	}{
		{"enrichment claim", "idx_contributors_thin_enrich_due", thinGitHubClaimSQL, "aveloxis_data.contributors", func(t *testing.T, tx pgx.Tx) []any {
			// Thin contributors enriched within the cooldown (not due), and
			// three never enriched (due).
			mustTx(t, tx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_login, cntrb_last_enriched_at, data_collection_date)
				SELECT gen_random_uuid(), '_avci_'||i, '_avci_'||i, CASE WHEN i <= 3 THEN NULL ELSE NOW() - INTERVAL '1 day' END, NOW()
				FROM generate_series(1, $1) i`, n)
			return []any{14000, int16(model.PlatformGitHub)}
		}},
		{"GitLab enrichment claim", "idx_contributors_thin_enrich_due", thinGitLabClaimSQL, "aveloxis_data.contributors", func(t *testing.T, tx pgx.Tx) []any {
			// Thin contributors with a GitLab id, enriched within the
			// cooldown, and three never enriched.
			mustTx(t, tx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gl_id, cntrb_last_enriched_at, data_collection_date)
				SELECT gen_random_uuid(), '_avcigl_'||i, 800000000 + i, CASE WHEN i <= 3 THEN NULL ELSE NOW() - INTERVAL '1 day' END, NOW()
				FROM generate_series(1, $1) i`, n)
			return []any{14000, int16(model.PlatformGitHub)}
		}},
		{"history claim, priority pass", historyActiveIndex, historyBackfillClaimSQL(historyPriorityFilter), "aveloxis_data.contributors", func(t *testing.T, tx pgx.Tx) []any {
			// Quiet contributors whose history is due, and three active
			// ones. (TestHistoryPriorityClaimReadsOnlyActiveRows holds the
			// planner's own choice and what the plan reads.)
			mustTx(t, tx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_login, gh_activity_class, gh_history_backfilled_at, data_collection_date)
				SELECT gen_random_uuid(), '_avcih_'||i, '_avcih_'||i, CASE WHEN i <= 3 THEN 'private-active' ELSE 'dormant' END, NOW() - INTERVAL '200 days', NOW()
				FROM generate_series(1, $1) i`, n)
			return []any{50, (90 * 24 * time.Hour).String(), BreadthCooldownJitterFrac, githubSystemAccounts, HistoryFailureCooldown.String()}
		}},
		{"open pull requests", "idx_pull_requests_open", openPRNumbersSQL, "aveloxis_data.pull_requests", func(t *testing.T, tx pgx.Tx) []any {
			repoID := seedTxRepo(t, tx, "_avci_prs")
			mustTx(t, tx, `INSERT INTO aveloxis_data.pull_requests (repo_id, platform_pr_id, pr_number, pr_title, pr_state, created_at)
				SELECT $1, 900000000 + i, i, 't', CASE WHEN i <= 3 THEN 'open' ELSE 'closed' END, NOW() FROM generate_series(1, $2) i`, repoID, n)
			return []any{repoID}
		}},
		{"open issues", "idx_issues_open", openIssueNumbersSQL, "aveloxis_data.issues", func(t *testing.T, tx pgx.Tx) []any {
			repoID := seedTxRepo(t, tx, "_avci_issues")
			mustTx(t, tx, `INSERT INTO aveloxis_data.issues (repo_id, platform_issue_id, issue_number, issue_state, created_at)
				SELECT $1, 900000000 + i, i, CASE WHEN i <= 3 THEN 'open' ELSE 'closed' END, NOW() FROM generate_series(1, $2) i`, repoID, n)
			return []any{repoID}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				_ = tx.Rollback(ctx)
				if _, err := store.pool.Exec(ctx, `ANALYZE `+tc.table); err != nil {
					t.Errorf("re-analyse %s: %v", tc.table, err)
				}
			}()
			args := tc.seed(t, tx)
			mustTx(t, tx, `ANALYZE `+tc.table)
			mustTx(t, tx, `SET LOCAL enable_seqscan = off`)
			rows, err := tx.Query(ctx, `EXPLAIN `+tc.sql, args...)
			if err != nil {
				t.Fatalf("EXPLAIN: %v", err)
			}
			var plan strings.Builder
			for rows.Next() {
				var line string
				if err := rows.Scan(&line); err != nil {
					t.Fatal(err)
				}
				plan.WriteString(line)
				plan.WriteByte('\n')
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(plan.String(), tc.index) {
				t.Fatalf("the plan does not use %s:\n%s", tc.index, plan.String())
			}
		})
	}
}

// mustTx runs one statement in the test's transaction or fails the test.
func mustTx(t *testing.T, tx pgx.Tx, sql string, args ...any) {
	t.Helper()
	if _, err := tx.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", strings.Fields(sql)[0], err)
	}
}

// seedTxRepo inserts a repository inside the transaction and returns its id.
func seedTxRepo(t *testing.T, tx pgx.Tx, owner string) int64 {
	t.Helper()
	var id int64
	if err := tx.QueryRow(context.Background(), `INSERT INTO aveloxis_data.repos (platform_id, repo_git, repo_owner, repo_name)
		VALUES (1, 'https://github.com/'||$1||'/r', $1, 'r') RETURNING repo_id`, owner).Scan(&id); err != nil {
		t.Fatalf("seed repo: %v", err)
	}
	return id
}
