// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// contributor_history_store_test.go — TDD suite for the v0.27.58 daily
// contributor-history store. Contracts:
//   - two new tables (contributor_activity_days keyed (cntrb, day,
//     repo_full_name); contributor_activity_day_totals keyed (cntrb,
//     day)) with the house cntrb_id FK clause — repo_full_name is
//     deliberately TEXT, not a repos FK: these are mostly repositories
//     Aveloxis does not track;
//   - claim: never-backfilled first, active-classified contributors
//     prioritized, jittered quarterly cooldown;
//   - StoreContributorActivityHistory writes rows AND the
//     gh_history_backfilled_at stamp in ONE transaction (data and
//     freshness can't drift); MarkHistoryBackfilled is the dataless
//     path (deleted/renamed users).

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

func TestSchemaDeclaresActivityHistoryTables(t *testing.T) {
	schema := readSourceFile(t, "schema.sql")
	flat := strings.Join(strings.Fields(schema), " ")
	for _, needle := range []string{
		"CREATE TABLE IF NOT EXISTS aveloxis_data.contributor_activity_days",
		"CREATE TABLE IF NOT EXISTS aveloxis_data.contributor_activity_day_totals",
		"UNIQUE (cntrb_id, day, repo_full_name)",
		"UNIQUE (cntrb_id, day)",
	} {
		if !strings.Contains(flat, needle) {
			t.Errorf("schema.sql must contain %q", needle)
		}
	}
	if !strings.Contains(flat, "idx_contributors_history_backfilled ON aveloxis_data.contributors (gh_history_backfilled_at ASC NULLS FIRST)") {
		t.Error("the history claim needs idx_contributors_history_backfilled declared ASC NULLS FIRST (v0.27.8 lesson)")
	}
}

func TestMigrateAddsActivityHistoryPieces(t *testing.T) {
	src := readSourceFile(t, "migrate.go")
	for _, needle := range []string{
		"contributor_activity_days",
		"contributor_activity_day_totals",
		`"gh_history_backfilled_at"`,
		"idx_contributors_history_backfilled",
	} {
		if !strings.Contains(src, needle) {
			t.Errorf("migrate.go must handle %q for existing fleets", needle)
		}
	}
}

func TestHistoryClaimContract(t *testing.T) {
	src := readSourceFile(t, "contributor_history_store.go")
	idx := strings.Index(src, "func (s *PostgresStore) GetContributorsForHistoryBackfill(")
	if idx < 0 {
		t.Fatal("cannot find GetContributorsForHistoryBackfill")
	}
	body := src[idx:]
	if end := strings.Index(body[1:], "\nfunc "); end > 0 {
		body = body[:1+end]
	}
	// 0.29.213: the claim's statement is built by historyBackfillClaimSQL;
	// the needles are looked for in what it BUILDS and in the function
	// that runs it with its arguments.
	// 0.30.4: the two class filters are the constants historyPriorityFilter
	// and historyFallbackFilter, which the function must pass.
	if !strings.Contains(body, "claim(historyPriorityFilter, limit)") || !strings.Contains(body, "claim(historyFallbackFilter,") {
		t.Fatal("GetContributorsForHistoryBackfill must claim with historyPriorityFilter, then historyFallbackFilter")
	}
	flat := strings.Join(strings.Fields(body+" "+historyBackfillClaimSQL(historyPriorityFilter)), " ")
	for _, needle := range []string{
		"gh_history_backfilled_at IS NULL",
		"ORDER BY gh_history_backfilled_at ASC NULLS FIRST",
		"BreadthCooldownJitterFrac",
		// Active-first bootstrap: contributors whose trailing-year class
		// shows activity get their history first — they're the rows the
		// frontend renders.
		"'public-active'",
		"'private-active'",
	} {
		if !strings.Contains(flat, needle) {
			t.Errorf("history claim must contain %q", needle)
		}
	}
}

func TestActivityHistoryEndToEnd(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	cooldown := 90 * 24 * time.Hour

	id := seedHistoryContributor(t, store, "_avhist_active", "public-active", "")
	quiet := seedHistoryContributor(t, store, "_avhist_quiet", "", "")
	done := seedHistoryContributor(t, store, "_avhist_done", "public-active", "NOW()")

	var poolN int
	if err := store.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM aveloxis_data.contributors
		WHERE gh_login IS NOT NULL AND gh_login != '' AND COALESCE(cntrb_deleted, 0) = 0`).Scan(&poolN); err != nil {
		t.Fatal(err)
	}
	claimed, err := store.GetContributorsForHistoryBackfill(ctx, poolN+10, cooldown)
	if err != nil {
		t.Fatalf("GetContributorsForHistoryBackfill: %v", err)
	}
	pos := map[string]int{}
	for i, c := range claimed {
		pos[c.ID] = i + 1 // 1-based; 0 = absent
	}
	if pos[id] == 0 || pos[quiet] == 0 {
		t.Fatal("never-backfilled contributors must be claimable")
	}
	if pos[done] != 0 {
		t.Fatal("recently-backfilled contributor must be excluded by the cooldown")
	}
	if pos[id] > pos[quiet] {
		t.Errorf("active-classified contributor must be claimed before unclassified quiet one (active pos %d, quiet pos %d)", pos[id], pos[quiet])
	}

	// Store history: rows + stamp in one call.
	days := []model.ContributorDayActivity{
		{Day: "2026-03-05", RepoFullName: "aveloxis/aveloxis", Commits: 4, Issues: 1},
		{Day: "2026-03-06", RepoFullName: "chaoss/augur", PRs: 2, Reviews: 1},
	}
	totals := []model.ContributorDayTotal{{Day: "2026-03-05", Total: 9}, {Day: "2026-03-06", Total: 3}}
	if err := store.StoreContributorActivityHistory(ctx, id, days, totals); err != nil {
		t.Fatalf("StoreContributorActivityHistory: %v", err)
	}
	var commits, issues int
	if err := store.pool.QueryRow(ctx, `
		SELECT commit_count, issue_count FROM aveloxis_data.contributor_activity_days
		WHERE cntrb_id = $1::uuid AND day = '2026-03-05' AND repo_full_name = 'aveloxis/aveloxis'`,
		id).Scan(&commits, &issues); err != nil {
		t.Fatal(err)
	}
	if commits != 4 || issues != 1 {
		t.Errorf("day row wrong: commits=%d issues=%d", commits, issues)
	}
	var total int
	if err := store.pool.QueryRow(ctx, `
		SELECT total_contributions FROM aveloxis_data.contributor_activity_day_totals
		WHERE cntrb_id = $1::uuid AND day = '2026-03-06'`, id).Scan(&total); err != nil {
		t.Fatal(err)
	}
	if total != 3 {
		t.Errorf("day total wrong: %d", total)
	}

	// Idempotent re-store (the quarterly re-audit path): same keys, new
	// values overwrite, no duplicate-key error.
	days[0].Commits = 7
	if err := store.StoreContributorActivityHistory(ctx, id, days, totals); err != nil {
		t.Fatalf("re-store must upsert cleanly: %v", err)
	}
	if err := store.pool.QueryRow(ctx, `
		SELECT commit_count FROM aveloxis_data.contributor_activity_days
		WHERE cntrb_id = $1::uuid AND day = '2026-03-05' AND repo_full_name = 'aveloxis/aveloxis'`,
		id).Scan(&commits); err != nil {
		t.Fatal(err)
	}
	if commits != 7 {
		t.Errorf("re-store must overwrite: commits=%d want 7", commits)
	}

	// Dataless path + both leave the claim pool.
	if err := store.MarkHistoryBackfilled(ctx, quiet); err != nil {
		t.Fatalf("MarkHistoryBackfilled: %v", err)
	}
	claimed, err = store.GetContributorsForHistoryBackfill(ctx, poolN+10, cooldown)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range claimed {
		if c.ID == id || c.ID == quiet {
			t.Errorf("contributor %s still claimable after store/mark", c.ID)
		}
	}
}

// seedHistoryContributor inserts a contributor with a GitHub login for the
// history claim's tests and removes it when the test ends. class is the
// activity class, nil for a NULL one; backfilledSQL is the SQL of its history
// stamp, "" for never backfilled.
func seedHistoryContributor(t *testing.T, store *PostgresStore, login string, class any, backfilledSQL string) string {
	t.Helper()
	ctx := t.Context()
	_, _ = store.pool.Exec(ctx, `DELETE FROM aveloxis_data.contributor_activity_days WHERE cntrb_id IN (SELECT cntrb_id FROM aveloxis_data.contributors WHERE cntrb_login = $1)`, login)
	_, _ = store.pool.Exec(ctx, `DELETE FROM aveloxis_data.contributor_activity_day_totals WHERE cntrb_id IN (SELECT cntrb_id FROM aveloxis_data.contributors WHERE cntrb_login = $1)`, login)
	_, _ = store.pool.Exec(ctx, `DELETE FROM aveloxis_data.contributors WHERE cntrb_login = $1`, login)
	stamp := "NULL"
	if backfilledSQL != "" {
		stamp = backfilledSQL
	}
	var id string
	if err := store.pool.QueryRow(ctx, `
		INSERT INTO aveloxis_data.contributors
			(cntrb_id, cntrb_login, gh_login, gh_activity_class, gh_history_backfilled_at, data_collection_date)
		VALUES (gen_random_uuid(), $1, $1, $2, `+stamp+`, NOW())
		RETURNING cntrb_id::text`, login, class).Scan(&id); err != nil {
		t.Fatalf("seed %s: %v", login, err)
	}
	t.Cleanup(func() {
		// The test's own context is cancelled before a cleanup runs, and a
		// delete on it removes nothing: the rows were left behind.
		c, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributor_activity_days WHERE cntrb_id = $1::uuid`, id)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributor_activity_day_totals WHERE cntrb_id = $1::uuid`, id)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
	})
	return id
}

// TestHistoryClaimExcludesBots (v0.27.81) — the 2026-08-04 restart
// diagnostic: the first post-restart history cycle took 30m50s for 25
// contributors, partly because the unprioritized NULL-first cohort
// included actions-user (the GitHub Actions machine account, whose
// contributionsCollection windows drew repeated GraphQL 500s). Bots
// are excluded from the contributor display surfaces (v0.27.69), so
// spending the history worker's constrained throughput on them is
// pure waste — and the GitHub SYSTEM accounts (actions-user,
// web-flow, ghost) are gh_type='User', invisible to all three
// standard bot markers (verified live 2026-08-04), so they need the
// curated list.
func TestHistoryClaimExcludesBots(t *testing.T) {
	src := readSourceFile(t, "contributor_history_store.go")
	idx := strings.Index(src, "func (s *PostgresStore) GetContributorsForHistoryBackfill(")
	if idx < 0 {
		t.Fatal("cannot find GetContributorsForHistoryBackfill")
	}
	body := src[idx:]
	if end := strings.Index(body[1:], "\nfunc "); end > 0 {
		body = body[:1+end]
	}
	// 0.29.213: the claim's statement is built by historyBackfillClaimSQL;
	// the needles are looked for in what it BUILDS and in the function
	// that runs it with its arguments.
	flat := strings.Join(strings.Fields(body+" "+historyBackfillClaimSQL("")), " ")
	for _, needle := range []string{
		// the v0.27.69 three-marker predicate, applied to gh_login (the
		// claim's fetch key). v0.28.1: the type test widened to the
		// full non-human set — Organization is the codecov production
		// shape, ProgrammaticAccessBot the fine-grained-PAT actor;
		// their histories are ghost-class dense and the display
		// surfaces exclude them anyway.
		`COALESCE(gh_type, '') IN ('Bot', 'ProgrammaticAccessBot', 'Organization')`,
		`gh_login ILIKE '%[bot]%'`,
		`gh_login ~* '[-_](bot|robot)[0-9]*$'`,
		// the curated GitHub system-account list
		"githubSystemAccounts",
	} {
		if !strings.Contains(flat, needle) {
			t.Errorf("history claim must exclude bots: missing %q", needle)
		}
	}
	// The list itself must carry the known GitHub system accounts plus
	// the v0.28.1 machine accounts GitHub types as plain 'User'
	// (codecov's own row is typed Organization — the 'codecov' entry
	// is belt-and-suspenders for un-enriched login-only rows).
	for _, acct := range []string{
		`"actions-user"`, `"web-flow"`, `"ghost"`,
		`"codecov"`, `"codecov-io"`, `"codecov-commenter"`,
	} {
		if !strings.Contains(src, acct) {
			t.Errorf("githubSystemAccounts must include %s", acct)
		}
	}
}

// TestHistoryClaimSkipsBotAndSystemAccounts — integration proof that
// the exclusion predicate works against a live schema, including the
// LOWER() match on system accounts and the talbot-survives regex
// safety (mirroring the v0.27.69 pin).
func TestHistoryClaimSkipsBotAndSystemAccounts(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	cooldown := 90 * 24 * time.Hour

	seed := func(login, ghLogin, ghType string) string {
		t.Helper()
		_, _ = store.pool.Exec(ctx, `DELETE FROM aveloxis_data.contributors WHERE cntrb_login = $1`, login)
		var id string
		if err := store.pool.QueryRow(ctx, `
			INSERT INTO aveloxis_data.contributors
				(cntrb_id, cntrb_login, gh_login, gh_type, data_collection_date)
			VALUES (gen_random_uuid(), $1, $2, $3, NOW())
			RETURNING cntrb_id::text`, login, ghLogin, ghType).Scan(&id); err != nil {
			t.Fatalf("seed %s: %v", login, err)
		}
		t.Cleanup(func() {
			_, _ = store.pool.Exec(ctx, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
		})
		return id
	}

	human := seed("_avhistbot_human", "_avhistbot_human", "User")
	talbot := seed("_avhistbot_talbot", "some-talbot", "User") // surname safety
	appBot := seed("_avhistbot_app", "_avhistbot_app", "Bot")
	suffixBot := seed("_avhistbot_x", "_avhistbot_x[bot]", "User")
	robot := seed("_avhistbot_ci", "_avhistbot-ci-robot", "User")
	system := seed("_avhistbot_ghost", "GHOST", "User") // LOWER() must catch case variants
	// v0.28.1: the widened non-human types are excluded too
	// (Organization = the codecov shape); Mannequin stays claimable —
	// it stands in for an unmatched human.
	orgAcct := seed("_avhistbot_org", "_avhistbot_org", "Organization")
	pabAcct := seed("_avhistbot_pab", "_avhistbot_pab", "ProgrammaticAccessBot")
	mannequin := seed("_avhistbot_mann", "_avhistbot_mann", "Mannequin")

	var poolN int
	if err := store.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM aveloxis_data.contributors
		WHERE gh_login IS NOT NULL AND gh_login != '' AND COALESCE(cntrb_deleted, 0) = 0`).Scan(&poolN); err != nil {
		t.Fatal(err)
	}
	claimed, err := store.GetContributorsForHistoryBackfill(ctx, poolN+10, cooldown)
	if err != nil {
		t.Fatalf("GetContributorsForHistoryBackfill: %v", err)
	}
	got := map[string]bool{}
	for _, c := range claimed {
		got[c.ID] = true
	}
	if !got[human] {
		t.Error("plain human must be claimable")
	}
	if !got[talbot] {
		t.Error("talbot-style surname must survive the bot regex (v0.27.69 safety)")
	}
	if !got[mannequin] {
		t.Error("Mannequin rows must stay claimable — they stand in for unmatched humans (v0.28.1)")
	}
	for name, id := range map[string]string{
		"gh_type=Bot":                   appBot,
		"[bot] suffix":                  suffixBot,
		"-ci-robot suffix":              robot,
		"system acct GHOST":             system,
		"gh_type=Organization":          orgAcct,
		"gh_type=ProgrammaticAccessBot": pabAcct,
	} {
		if got[id] {
			t.Errorf("%s must be excluded from the history claim", name)
		}
	}
}

// historyNeverDueCooldown is a cooldown no stamp is older than. Under it only
// a never-backfilled contributor is claimable, so the jitter of the cooldown
// decides nothing and a claim returns the same rows every time.
const historyNeverDueCooldown = 100 * 365 * 24 * time.Hour

// historyPassIDs returns every contributor one pass of the history claim
// takes under historyNeverDueCooldown, in the claim's order.
func historyPassIDs(t *testing.T, store *PostgresStore, classFilter string) []string {
	t.Helper()
	rows, err := store.pool.Query(context.Background(), historyBackfillClaimSQL(classFilter), 1_000_000,
		historyNeverDueCooldown.String(), BreadthCooldownJitterFrac, githubSystemAccounts, HistoryFailureCooldown.String())
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		var login *string
		if err := rows.Scan(&id, &login); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return ids
}

// TestHistoryClaimTotalIsTheLimitAcrossBothPasses (AVELOXIS_TEST_DB): the two
// passes share one limit. When the active contributors do not fill it, the
// other contributors fill what is left and no more: the claim never returns
// more than it was asked for.
func TestHistoryClaimTotalIsTheLimitAcrossBothPasses(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	for i, class := range []string{"public-active", "private-active", "public-active"} {
		seedHistoryContributor(t, store, fmt.Sprintf("_avhlim_active_%d", i), class, "")
	}
	for i, class := range []string{"", "dormant", "no-observable-activity", "", "dormant", ""} {
		seedHistoryContributor(t, store, fmt.Sprintf("_avhlim_quiet_%d", i), class, "")
	}
	inPriority, inFallback := map[string]bool{}, map[string]bool{}
	for _, id := range historyPassIDs(t, store, historyPriorityFilter) {
		inPriority[id] = true
	}
	for _, id := range historyPassIDs(t, store, historyFallbackFilter) {
		inFallback[id] = true
	}
	p, f := len(inPriority), len(inFallback)
	if p < 3 || f < 6 {
		t.Fatalf("the passes claim %d and %d contributors; the test seeded 3 and 6", p, f)
	}
	for _, tc := range []struct {
		name                     string
		limit, wantPri, wantFall int
	}{
		{"the active contributors alone fill the limit", p - 1, p - 1, 0},
		{"the limit is exactly the active contributors", p, p, 0},
		{"the others fill what the active ones leave", p + 2, p, 2},
		{"a limit above every claimable contributor", p + f + 5, p, f},
	} {
		got, err := store.GetContributorsForHistoryBackfill(ctx, tc.limit, historyNeverDueCooldown)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if len(got) != tc.wantPri+tc.wantFall {
			t.Errorf("%s: a limit of %d returned %d contributors; want %d (%d active, then %d others)", tc.name, tc.limit, len(got), tc.wantPri+tc.wantFall, tc.wantPri, tc.wantFall)
			continue
		}
		seen := map[string]bool{}
		for i, c := range got {
			if seen[c.ID] {
				t.Errorf("%s: contributor %s is returned twice", tc.name, c.ID)
			}
			seen[c.ID] = true
			if i < tc.wantPri && !inPriority[c.ID] {
				t.Errorf("%s: row %d is not an active contributor; the active ones come first", tc.name, i)
			}
			if i >= tc.wantPri && !inFallback[c.ID] {
				t.Errorf("%s: row %d is not one of the other contributors", tc.name, i)
			}
		}
	}
}

// TestHistoryClaimTakesAContributorWithNoClass (AVELOXIS_TEST_DB): a
// contributor whose activity class is NULL is claimed, by the pass that takes
// every class but the active ones, after the active contributors. Before, it
// passed the filter of neither pass (the class test of a NULL is NULL, and so
// is its negation) and its history was never collected. Nothing writes a NULL
// class; the claim must not depend on that.
func TestHistoryClaimTakesAContributorWithNoClass(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	active := seedHistoryContributor(t, store, "_avhnull_active", "public-active", "")
	noClass := seedHistoryContributor(t, store, "_avhnull_none", nil, "")
	empty := seedHistoryContributor(t, store, "_avhnull_empty", "", "")
	var isNull bool
	if err := store.pool.QueryRow(ctx, `SELECT gh_activity_class IS NULL FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, noClass).Scan(&isNull); err != nil || !isNull {
		t.Fatalf("the seeded contributor has a class, or could not be read (NULL=%v, %v)", isNull, err)
	}

	count := func(ids []string, id string) (n int) {
		for _, got := range ids {
			if got == id {
				n++
			}
		}
		return n
	}
	priority := historyPassIDs(t, store, historyPriorityFilter)
	fallback := historyPassIDs(t, store, historyFallbackFilter)
	for _, tc := range []struct {
		name, id               string
		inPriority, inFallback int
	}{
		{"an active contributor", active, 1, 0},
		{"a contributor with a NULL class", noClass, 0, 1},
		{"a contributor with the empty class", empty, 0, 1},
	} {
		if got := count(priority, tc.id); got != tc.inPriority {
			t.Errorf("%s is in the priority pass %d times; want %d", tc.name, got, tc.inPriority)
		}
		if got := count(fallback, tc.id); got != tc.inFallback {
			t.Errorf("%s is in the fallback pass %d times; want %d", tc.name, got, tc.inFallback)
		}
	}

	claimed, err := store.GetContributorsForHistoryBackfill(ctx, len(priority)+len(fallback)+10, historyNeverDueCooldown)
	if err != nil {
		t.Fatalf("GetContributorsForHistoryBackfill: %v", err)
	}
	pos := map[string]int{}
	for i, c := range claimed {
		if pos[c.ID] != 0 {
			t.Errorf("contributor %s is claimed twice", c.ID)
		}
		pos[c.ID] = i + 1 // 1-based; 0 = absent
	}
	if pos[noClass] == 0 {
		t.Fatal("a contributor with a NULL class is never claimed for its history")
	}
	if pos[active] == 0 || pos[active] > pos[noClass] {
		t.Errorf("the active contributor is at %d and the one with a NULL class at %d; want the active one first", pos[active], pos[noClass])
	}
}
