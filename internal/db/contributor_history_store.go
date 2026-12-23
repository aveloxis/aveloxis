// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/jackc/pgx/v5"
)

// contributor_history_store.go — store layer for the v0.27.58 daily
// contributor activity history. One claim mechanism drives both the
// bootstrap (gh_history_backfilled_at IS NULL — newly discovered
// contributors are born NULL and stage themselves) and the quarterly
// re-audit (stamp older than the cooldown; heals disclosure-toggle
// flips and other retroactive changes).

// githubSystemAccounts are GitHub-operated machine accounts typed
// "User" (verified live 2026-08-04), invisible to all three standard
// bot markers, with astronomically dense contributionsCollection
// histories: actions-user is the git author of github-actions
// workflow commits fleet-wide, web-flow signs every web-UI merge, and
// ghost aggregates EVERY deleted user's activity. On 2026-08-04 the
// first post-restart history cycle spent much of its 30m50s grinding
// actions-user through repeated GraphQL 500s — throughput the
// contributor surfaces can't use, since bots are excluded from
// display (v0.27.69).
// v0.28.1 adds the codecov trio: codecov-io and codecov-commenter are
// machine accounts GitHub types as plain 'User' (invisible to every
// type- and pattern-based marker); 'codecov' itself is typed
// Organization on its enriched row — the list entry is
// belt-and-suspenders for un-enriched login-only rows. The list is
// shared with TopContributors' hide-bots filter (v0.28.1), so one
// addition covers both the claim and the display surfaces.
var githubSystemAccounts = []string{
	"actions-user", "web-flow", "ghost",
	"codecov", "codecov-io", "codecov-commenter",
}

// HistoryFailureCooldown retires a persistently-failing contributor from
// the claim head between attempts (code-review round 2026-09-06, finding
// 3): a floor-level window that keeps failing WITHOUT the explicit
// resource-limits marker bubbles un-stamped, and the NULLS FIRST claim
// order would re-pick the same contributor every tick — each claim
// burning a depth-first subdivision chain (tens of minutes of GraphQL
// budget), enough stuck accounts pinning the whole batch (the
// failing-cohort-dominates-pool class). Derivation of one day: the
// failure cost is tens of minutes; the success cadence is 90 days; a
// daily retry bounds the waste to a sliver of one slot while converging
// within days once GitHub's (diurnal) resolver load shifts.
const HistoryFailureCooldown = 24 * time.Hour

// historyActiveClassSQL is true of a contributor whose trailing-year class
// shows activity. It is the one spelling of that test in SQL, built from the
// model's class names: the priority filter is it, the fallback filter is
// "not true of it", and the migrate builds idx_contributors_history_active_due
// with it as the index predicate. PostgreSQL uses a partial index only for a
// statement whose WHERE it can prove implies the predicate, so the priority
// pass is served by that index for as long as both are this one text.
//
// Changing this text (a class added, removed or renamed) changes the index
// predicate only on a database that does not have the index yet. Everywhere
// else CREATE INDEX CONCURRENTLY IF NOT EXISTS finds the name and keeps the
// index as it was built, the new filter no longer implies the old predicate,
// and the priority pass goes back to the index of every class without a
// word, as slow as before. A changed predicate needs a NEW index name in the
// migrate step (and a step that drops the old index once the new one is
// valid); the old name is never used again.
const historyActiveClassSQL = `gh_activity_class IN ('` + model.ActivityPublicActive + `', '` + model.ActivityPrivateActive + `')`

// historyPriorityFilter and historyFallbackFilter are the two class filters
// GetContributorsForHistoryBackfill claims with: the active classes first,
// then every other row. Every row passes exactly one of them.
//
// The fallback is "IS NOT TRUE", not "NOT": for a row whose class is NULL the
// test of the class is NULL, and so is its negation, so with "NOT" such a row
// passed neither filter and its history was never collected. No writer
// stores a NULL class (the column defaults to the empty string), so this is
// a guard for a row written some other way; the fallback takes it as it
// takes the empty class.
const (
	historyPriorityFilter = `AND ` + historyActiveClassSQL
	historyFallbackFilter = `AND (` + historyActiveClassSQL + `) IS NOT TRUE`
)

// historyBackfillClaimSQL is GetContributorsForHistoryBackfill's claim for
// one activity class: classFilter is one of the two predicates that
// function writes at its calls (the write-policy check runs this builder
// for each).
//
// The claim is rendered by cooldownClaimSQL: two ordered index scans with
// index conditions. The priority pass scans
// idx_contributors_history_active_due, which holds the active classes only;
// the fallback pass scans idx_contributors_history_backfilled, which holds
// every contributor.
func historyBackfillClaimSQL(classFilter string) string {
	return cooldownClaimSQL(cooldownClaim{
		innerCols: `cntrb_id::text AS cntrb_id, gh_login`,
		outerCols: `cntrb_id, gh_login`,
		where: `gh_login IS NOT NULL
			  AND gh_login != ''
			  AND COALESCE(cntrb_deleted, 0) = 0
			  AND NOT (
			      COALESCE(gh_type, '') IN ('Bot', 'ProgrammaticAccessBot', 'Organization')
			      OR gh_login ILIKE '%[bot]%'
			      OR gh_login ~* '[-_](bot|robot)[0-9]*$' -- narrower than "Hide bots" (displayBotLoginSQL) on purpose: this decides whose history is collected
			      OR LOWER(gh_login) = ANY($4::text[])
			  )
			  ` + classFilter + `
			  AND (gh_history_failed_at IS NULL
			       OR gh_history_failed_at < NOW() - $5::interval)`,
		col: `gh_history_backfilled_at`,
	})
}

// GetContributorsForHistoryBackfill claims contributors for the daily
// history sweep: never-backfilled first, then oldest — with
// contributors whose trailing-year class shows activity
// ('public-active' / 'private-active') prioritized ahead of the quiet
// pool, because they're the rows the frontend renders. Same jittered
// cooldown as breadth (the quarterly re-audit has the same cohort-echo
// dynamics). The active pass is served by
// idx_contributors_history_active_due, the quiet pass by
// idx_contributors_history_backfilled.
//
// v0.27.81: bot and GitHub system accounts are excluded — the
// v0.27.69 three-marker predicate on gh_login (the claim's fetch key)
// plus the curated githubSystemAccounts list. Their histories are the
// most expensive to fetch and the display surfaces exclude them
// anyway; the exclusion also keeps the 90-day re-audit from
// re-claiming ones already stamped. Consequence: their rows read
// "history pending" indefinitely on the contributor surfaces, which
// is honest — no backfill is coming for them.
func (s *PostgresStore) GetContributorsForHistoryBackfill(ctx context.Context, limit int, cooldown time.Duration) ([]ActivityCheckContributor, error) {
	if limit <= 0 {
		return nil, nil
	}
	if cooldown <= 0 {
		cooldown = 90 * 24 * time.Hour
	}
	claim := func(classFilter string, n int) ([]ActivityCheckContributor, error) {
		rows, err := s.pool.Query(ctx, historyBackfillClaimSQL(classFilter), n, cooldown.String(), BreadthCooldownJitterFrac, githubSystemAccounts,
			HistoryFailureCooldown.String())
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []ActivityCheckContributor
		for rows.Next() {
			var c ActivityCheckContributor
			if err := rows.Scan(&c.ID, &c.Login); err != nil {
				return nil, err
			}
			out = append(out, c)
		}
		return out, rows.Err()
	}
	// Priority pass: active-classified contributors first.
	out, err := claim(historyPriorityFilter, limit)
	if err != nil {
		return nil, fmt.Errorf("history backfill claim (priority): %w", err)
	}
	if len(out) < limit {
		seen := make(map[string]bool, len(out))
		for _, c := range out {
			seen[c.ID] = true
		}
		rest, err := claim(historyFallbackFilter, limit-len(out))
		if err != nil {
			return nil, fmt.Errorf("history backfill claim (fallback): %w", err)
		}
		for _, c := range rest {
			if !seen[c.ID] {
				out = append(out, c)
			}
		}
	}
	return out, nil
}

// The history sweep keeps three columns on a contributor's row, and these two
// statements are their only writers:
//
//   - gh_history_backfilled_at: when the contributor was last done. The claim
//     orders and cools on it.
//   - gh_history_failed_at: when the last fetch failed. The claim skips the
//     contributor for HistoryFailureCooldown after it.
//   - gh_history_failures: how many fetches in a row have failed. Nothing
//     reads it to decide anything: it is there to be seen, in the sweep's log
//     and by an operator's query. No claim names it and no index holds it.
//
// The count is the failure stamp's companion and is written only with it:
// the statement that sets the stamp adds one, the statement that clears the
// stamp sets 0. The two cannot drift apart. A row stamped before the column
// existed keeps its stamp with a count of 0, so the count is of failures
// since the column was added.
//
// Both statements address the row by id alone, so a row soft-deleted by a
// merge between its claim and its stamp is written like any other; the claim
// never takes it again.

// historyDoneStampSQL stamps a contributor as done: its history was stored,
// or the forge answered that there is none to fetch (the account is gone, or
// has no contribution years). Either ends a run of failures, so the failure
// stamp and its count are cleared together.
const historyDoneStampSQL = `
	UPDATE aveloxis_data.contributors
	SET gh_history_backfilled_at = NOW(), gh_history_failed_at = NULL, gh_history_failures = 0
	WHERE cntrb_id = $1::uuid`

// historyFailedStampSQL stamps a failed fetch, counts it, and answers with
// the count it wrote. The increment is in the UPDATE's own SET, so two
// failures stamped at once both count: the second waits for the first's row
// lock and adds to what it wrote. gh_history_backfilled_at is left alone: a
// failure is not done.
//
// Neither column it writes is in an index, so PostgreSQL writes it as a
// heap-only update, with no index entry
// (TestTheHistoryFailureStampIsAHeapOnlyUpdate).
const historyFailedStampSQL = `
	UPDATE aveloxis_data.contributors
	SET gh_history_failed_at = NOW(), gh_history_failures = gh_history_failures + 1
	WHERE cntrb_id = $1::uuid
	RETURNING gh_history_failures`

// StoreContributorActivityHistory upserts a contributor's daily
// history rows and calendar totals AND stamps gh_history_backfilled_at
// in ONE transaction — data and its freshness stamp can never drift.
// The stamp (historyDoneStampSQL) clears the failure stamp and its count.
// Upserts overwrite on the natural keys so the quarterly re-audit
// heals in place. Rows for days that disappeared upstream (deleted
// repos, disclosure changes) are left as historical record.
func (s *PostgresStore) StoreContributorActivityHistory(ctx context.Context, cntrbID string, days []model.ContributorDayActivity, totals []model.ContributorDayTotal) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("store activity history begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	b := &pgx.Batch{}
	for _, d := range days {
		b.Queue(`
			INSERT INTO aveloxis_data.contributor_activity_days
				(cntrb_id, day, repo_full_name, commit_count, issue_count, pr_count, review_count, fetched_at)
			VALUES ($1::uuid, $2::date, $3, $4, $5, $6, $7, NOW())
			ON CONFLICT (cntrb_id, day, repo_full_name) DO UPDATE SET
				commit_count = EXCLUDED.commit_count,
				issue_count  = EXCLUDED.issue_count,
				pr_count     = EXCLUDED.pr_count,
				review_count = EXCLUDED.review_count,
				fetched_at   = NOW()`,
			cntrbID, d.Day, d.RepoFullName, d.Commits, d.Issues, d.PRs, d.Reviews)
	}
	for _, dt := range totals {
		b.Queue(`
			INSERT INTO aveloxis_data.contributor_activity_day_totals
				(cntrb_id, day, total_contributions, fetched_at)
			VALUES ($1::uuid, $2::date, $3, NOW())
			ON CONFLICT (cntrb_id, day) DO UPDATE SET
				total_contributions = EXCLUDED.total_contributions,
				fetched_at          = NOW()`,
			cntrbID, dt.Day, dt.Total)
	}
	b.Queue(historyDoneStampSQL, cntrbID)

	br := tx.SendBatch(ctx, b)
	for i := 0; i < len(days)+len(totals)+1; i++ {
		if _, err := br.Exec(); err != nil {
			_ = br.Close()
			return fmt.Errorf("store activity history exec: %w", err)
		}
	}
	if err := br.Close(); err != nil {
		return fmt.Errorf("store activity history close: %w", err)
	}
	return tx.Commit(ctx)
}

// MarkHistoryBackfilled stamps the claim column WITHOUT writing data —
// the path for contributors whose meta/history fetch found no account
// (deleted/renamed). Marking unconditionally keeps dead-enders off the
// NULLS-FIRST claim head (the v0.20.17 lesson). Such an answer is not a
// failure: the stamp (historyDoneStampSQL) clears the failure stamp and its
// count.
func (s *PostgresStore) MarkHistoryBackfilled(ctx context.Context, cntrbID string) error {
	if _, err := s.pool.Exec(ctx, historyDoneStampSQL, cntrbID); err != nil {
		return fmt.Errorf("mark history backfilled: %w", err)
	}
	return nil
}

// MarkHistoryFetchFailed stamps gh_history_failed_at so the claim's
// HistoryFailureCooldown retires a persistently-failing contributor from
// the head of the queue between attempts. Cleared by both done stamps.
// Best-effort at the call site — a lost stamp just means one extra retry.
//
// The same statement counts the failure, and the answer is the count it
// wrote: how many fetches in a row have now failed for this contributor (1
// for a first failure). The count is for the log; see historyDoneStampSQL
// for when it ends. An id no row has changes nothing and is no error: the
// answer is 0, which no stamped row can have. Any other error is returned,
// with 0.
func (s *PostgresStore) MarkHistoryFetchFailed(ctx context.Context, cntrbID string) (int, error) {
	var failures int
	err := s.pool.QueryRow(ctx, historyFailedStampSQL, cntrbID).Scan(&failures)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil // no such row: nothing was stamped
	}
	if err != nil {
		return 0, fmt.Errorf("mark history fetch failed %s: %w", cntrbID, err)
	}
	return failures, nil
}
