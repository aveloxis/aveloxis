// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"fmt"
	"math/rand"
	"testing"
	"time"
)

// The three claims as 0.30.3 wrote them: the oracle cooldownClaimSQL must
// agree with. Copied verbatim from the 0.30.3 tree; never edit them to make
// a test pass.
const (
	oldBreadthClaimSQL = `
		SELECT cntrb_id::text, gh_login, COALESCE(gh_user_id, 0)
		FROM aveloxis_data.contributors
		WHERE gh_login IS NOT NULL
		  AND gh_login != ''
		  AND COALESCE(cntrb_deleted, 0) = 0
		  AND (cntrb_last_breadth_at IS NULL
		       OR cntrb_last_breadth_at < NOW() - ($2::interval * (1.0 - $3::float8 + random() * 2.0 * $3::float8)))
		ORDER BY cntrb_last_breadth_at ASC NULLS FIRST
		LIMIT $1`
	oldActivityClaimSQL = `
		SELECT cntrb_id::text, gh_login
		FROM aveloxis_data.contributors
		WHERE gh_login IS NOT NULL
		  AND gh_login != ''
		  AND COALESCE(cntrb_deleted, 0) = 0
		  AND (gh_activity_checked_at IS NULL
		       OR gh_activity_checked_at < NOW() - ($2::interval * (1.0 - $3::float8 + random() * 2.0 * $3::float8)))
		ORDER BY gh_activity_checked_at ASC NULLS FIRST
		LIMIT $1`
)

// The two class filters as GetContributorsForHistoryBackfill wrote them at its
// calls in 0.30.3, verbatim. The old side of a comparison uses these, never
// the constants the claim uses today: a change to those must show as a
// difference, not move both sides.
const (
	oldHistoryPriorityFilter = `AND gh_activity_class IN ('public-active', 'private-active')`
	oldHistoryFallbackFilter = `AND gh_activity_class NOT IN ('public-active', 'private-active')`
)

// oldHistoryClaimSQL is 0.30.3's historyBackfillClaimSQL, verbatim with its
// SQL comment and its class-filter slot.
func oldHistoryClaimSQL(classFilter string) string {
	return `
			SELECT cntrb_id::text, gh_login
			FROM aveloxis_data.contributors
			WHERE gh_login IS NOT NULL
			  AND gh_login != ''
			  AND COALESCE(cntrb_deleted, 0) = 0
			  AND NOT (
			      COALESCE(gh_type, '') IN ('Bot', 'ProgrammaticAccessBot', 'Organization')
			      OR gh_login ILIKE '%[bot]%'
			      OR gh_login ~* '[-_](bot|robot)[0-9]*$' -- narrower than "Hide bots" (displayBotLoginSQL) on purpose: this decides whose history is collected
			      OR LOWER(gh_login) = ANY($4::text[])
			  )
			  ` + classFilter + `
			  AND (gh_history_backfilled_at IS NULL
			       OR gh_history_backfilled_at < NOW() - ($2::interval * (1.0 - $3::float8 + random() * 2.0 * $3::float8)))
			  AND (gh_history_failed_at IS NULL
			       OR gh_history_failed_at < NOW() - $5::interval)
			ORDER BY gh_history_backfilled_at ASC NULLS FIRST
			LIMIT $1`
}

// TestCooldownClaimsAgreeWithTheOldStatements seeds a world of contributors
// (never done, long due, not due, deleted, without a login, bots, recently
// failed) and asks each claim, old and new, for the same limits. Every due
// time is drawn OUTSIDE the jitter band [(1-frac)c, (1+frac)c], so both
// statements' random() cannot disagree and the answers must be identical:
// the same never-done set first, then the same ids in the same order.
func TestCooldownClaimsAgreeWithTheOldStatements(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	cooldown := 240 * time.Hour
	frac := BreadthCooldownJitterFrac
	rng := rand.New(rand.NewSource(20261220))

	for _, tc := range []struct {
		name, col, oldSQL, newSQL string
		extra                     []any
	}{
		{"breadth", "cntrb_last_breadth_at", oldBreadthClaimSQL, breadthClaimSQL(), nil},
		{"activity", "gh_activity_checked_at", oldActivityClaimSQL, activityCheckClaimSQL(), nil},
		{"history", "gh_history_backfilled_at", oldHistoryClaimSQL(""), historyBackfillClaimSQL(""), []any{githubSystemAccounts, HistoryFailureCooldown.String()}},
		// The two class filters GetContributorsForHistoryBackfill passes.
		{"history_priority", "gh_history_backfilled_at", oldHistoryClaimSQL(oldHistoryPriorityFilter), historyBackfillClaimSQL(historyPriorityFilter), []any{githubSystemAccounts, HistoryFailureCooldown.String()}},
		{"history_fallback", "gh_history_backfilled_at", oldHistoryClaimSQL(oldHistoryFallbackFilter), historyBackfillClaimSQL(historyFallbackFilter), []any{githubSystemAccounts, HistoryFailureCooldown.String()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := "_avcc_" + tc.name + "_"
			t.Cleanup(func() {
				_, _ = store.pool.Exec(ctx, `DELETE FROM aveloxis_data.contributors WHERE left(cntrb_login, length($1)) = $1`, prefix)
			})
			const n = 240
			for i := 0; i < n; i++ {
				login := fmt.Sprintf("%s%03d", prefix, i)
				due := "NULL"
				switch r := rng.Intn(10); {
				case r < 2: // never done
				case r < 6: // due: older than the band's far edge
					due = fmt.Sprintf("NOW() - '%dh'::interval", int(float64(cooldown/time.Hour)*(1+frac))+1+rng.Intn(2000))
				default: // not due: newer than the band's near edge
					due = fmt.Sprintf("NOW() - '%dh'::interval", rng.Intn(int(float64(cooldown/time.Hour)*(1-frac))-1))
				}
				ghLogin, deleted, ghType, failed := login, 0, "User", "NULL"
				switch rng.Intn(12) {
				case 0:
					ghLogin = "" // not a GitHub account
				case 1:
					deleted = 1
				case 2:
					ghType = "Bot"
				case 3:
					ghLogin = login + "[bot]"
				case 4:
					failed = "NOW() - '1h'::interval" // inside the history failure cooldown
				}
				if _, err := store.pool.Exec(ctx, `
					INSERT INTO aveloxis_data.contributors
						(cntrb_id, cntrb_login, gh_login, gh_type, cntrb_deleted, `+tc.col+`, gh_history_failed_at, gh_activity_class, data_collection_date)
					VALUES (gen_random_uuid(), $1, $2, $3, $4, `+due+`, `+failed+`, $5, NOW())`,
					login, ghLogin, ghType, deleted, []string{"public-active", "private-active", "quiet", "inactive"}[rng.Intn(4)]); err != nil {
					t.Fatalf("seed %s: %v", login, err)
				}
			}
			// Only this world: other tests leave contributors behind, and one
			// whose due time falls inside the jitter band is drawn at random
			// by each statement. Inside one transaction every other row is
			// soft-deleted (both claims skip deleted rows), and the
			// transaction is rolled back. No test in this package runs in
			// parallel, so the row locks it takes block nobody.
			tx, err := store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err := tx.Exec(ctx, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1
				WHERE cntrb_login IS NULL OR left(cntrb_login, length($1)) <> $1`, prefix); err != nil {
				t.Fatalf("hide other contributors: %v", err)
			}
			// due maps each contributor of this world to its due time ("" =
			// never done). The claims are read on their own, in the order they
			// return: a join (to fetch the due time) does not keep its input's
			// order, and once the planner picked a hash join it scrambled both
			// lists (the first version of this test).
			due := map[string]string{}
			drows, err := tx.Query(ctx, `SELECT cntrb_id::text, COALESCE(`+tc.col+`::text, '') FROM aveloxis_data.contributors WHERE left(cntrb_login, length($1)) = $1`, prefix)
			if err != nil {
				t.Fatal(err)
			}
			for drows.Next() {
				var id, d string
				if err := drows.Scan(&id, &d); err != nil {
					t.Fatal(err)
				}
				due[id] = d
			}
			drows.Close()
			claim := func(sql string, limit int) (nulls map[string]bool, ordered []string) {
				t.Helper()
				args := append([]any{limit, cooldown.String(), frac}, tc.extra...)
				rows, err := tx.Query(ctx, sql, args...)
				if err != nil {
					t.Fatalf("claim: %v", err)
				}
				defer rows.Close()
				nulls = map[string]bool{}
				for rows.Next() {
					vals, err := rows.Values()
					if err != nil {
						t.Fatal(err)
					}
					id, _ := vals[0].(string)
					d, ok := due[id]
					if !ok {
						t.Fatalf("the claim returned %s, which is not in this world", id)
					}
					if d == "" {
						nulls[id] = true
					} else {
						ordered = append(ordered, id[:8]+"@"+d)
					}
				}
				if err := rows.Err(); err != nil {
					t.Fatal(err)
				}
				return nulls, ordered
			}
			for _, limit := range []int{1, 17, 60, n + 50} {
				oldNulls, oldOrdered := claim(tc.oldSQL, limit)
				newNulls, newOrdered := claim(tc.newSQL, limit)
				if len(oldNulls) != len(newNulls) {
					t.Fatalf("limit %d: %d never-done rows (old) vs %d (new)", limit, len(oldNulls), len(newNulls))
				}
				if len(oldNulls) < limit {
					// every never-done row fits (they come first): the sets must match too
					for id := range oldNulls {
						if !newNulls[id] {
							t.Fatalf("limit %d: never-done row %s claimed by the old statement only", limit, id)
						}
					}
				}
				if fmt.Sprint(oldOrdered) != fmt.Sprint(newOrdered) {
					t.Fatalf("limit %d: due rows differ:\nold %v\nnew %v", limit, oldOrdered, newOrdered)
				}
				if limit == n+50 && len(oldOrdered) == 0 {
					t.Fatalf("the world claimed no due row; the comparison saw only one branch")
				}
			}
		})
	}
}
