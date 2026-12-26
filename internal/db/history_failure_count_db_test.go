// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
	"github.com/jackc/pgx/v5"
)

// contributors.gh_history_failures counts the history fetches that failed in
// a row for one contributor. These tests hold what the three statements that
// write the history stamps do to it, and that nothing reads it to decide
// whose history is fetched.

// historyFailureState is what the history sweep keeps on one contributor row.
type historyFailureState struct {
	failures     int
	failedAt     *time.Time
	backfilledAt *time.Time
}

func readHistoryFailureState(t *testing.T, store *PostgresStore, id string) historyFailureState {
	t.Helper()
	var s historyFailureState
	if err := store.pool.QueryRow(context.Background(), `
		SELECT gh_history_failures, gh_history_failed_at, gh_history_backfilled_at
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id).Scan(&s.failures, &s.failedAt, &s.backfilledAt); err != nil {
		t.Fatalf("read contributor %s: %v", id, err)
	}
	return s
}

// seedFailureCountContributor inserts a contributor the history claim can
// take and returns its id. set is extra column assignments of the insert, as
// "column" to SQL expression.
func seedFailureCountContributor(t *testing.T, store *PostgresStore, login string, set map[string]string) string {
	t.Helper()
	ctx := context.Background()
	cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_login = $1`, login)
	cols, vals := "", ""
	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		cols += ", " + name
		vals += ", " + set[name]
	}
	var id string
	mustQueryRowRetry(ctx, t, store, `
		INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_login, data_collection_date`+cols+`)
		VALUES (gen_random_uuid(), $1, $1, NOW()`+vals+`)
		RETURNING cntrb_id::text`, &id, login)
	t.Cleanup(func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributor_activity_days WHERE cntrb_id = $1::uuid`, id)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributor_activity_day_totals WHERE cntrb_id = $1::uuid`, id)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
	})
	return id
}

func mustFailHistory(t *testing.T, store *PostgresStore, id string) int {
	t.Helper()
	n, err := store.MarkHistoryFetchFailed(context.Background(), id)
	if err != nil {
		t.Fatalf("MarkHistoryFetchFailed: %v", err)
	}
	return n
}

// A failed fetch is counted by the statement that stamps it, and the
// statement answers with the count it wrote.
func TestAFailedHistoryFetchIsCountedWithItsStamp(t *testing.T) {
	store, _ := v0251Connect(t)
	t.Cleanup(store.Close)
	id := seedFailureCountContributor(t, store, "_avhfc_counted", nil)

	if s := readHistoryFailureState(t, store, id); s.failures != 0 || s.failedAt != nil {
		t.Fatalf("a new contributor starts with %d failures and failure stamp %v, want 0 and none", s.failures, s.failedAt)
	}
	if n := mustFailHistory(t, store, id); n != 1 {
		t.Errorf("the first failure answered %d, want 1: the count after the increment", n)
	}
	first := readHistoryFailureState(t, store, id)
	if first.failures != 1 || first.failedAt == nil {
		t.Fatalf("after one failure the row holds %d failures and failure stamp %v, want 1 and a stamp", first.failures, first.failedAt)
	}
	if n := mustFailHistory(t, store, id); n != 2 {
		t.Errorf("the second failure answered %d, want 2", n)
	}
	second := readHistoryFailureState(t, store, id)
	if second.failures != 2 || second.failedAt == nil || second.failedAt.Before(*first.failedAt) {
		t.Errorf("after two failures the row holds %d failures and failure stamp %v (the first was %v), want 2 and a stamp that is not earlier", second.failures, second.failedAt, first.failedAt)
	}
	if second.backfilledAt != nil {
		t.Errorf("a failure stamped the contributor as done (%v): a failed fetch must leave gh_history_backfilled_at alone", second.backfilledAt)
	}
}

// A stored history ends the run of failures: the count goes back to 0 with
// the failure stamp, and the next failure is the first again.
func TestAStoredHistoryClearsTheFailureCount(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	id := seedFailureCountContributor(t, store, "_avhfc_stored", nil)
	for i := 0; i < 3; i++ {
		mustFailHistory(t, store, id)
	}
	if s := readHistoryFailureState(t, store, id); s.failures != 3 {
		t.Fatalf("precondition: %d failures after three failed fetches, want 3", s.failures)
	}
	days := []model.ContributorDayActivity{{Day: "2026-03-05", RepoFullName: "aveloxis/aveloxis", Commits: 1}}
	totals := []model.ContributorDayTotal{{Day: "2026-03-05", Total: 1}}
	if err := store.StoreContributorActivityHistory(ctx, id, days, totals); err != nil {
		t.Fatalf("StoreContributorActivityHistory: %v", err)
	}
	if s := readHistoryFailureState(t, store, id); s.failures != 0 || s.failedAt != nil || s.backfilledAt == nil {
		t.Errorf("after a stored history the row holds %d failures, failure stamp %v, done stamp %v; want 0, none, and a done stamp", s.failures, s.failedAt, s.backfilledAt)
	}
	if n := mustFailHistory(t, store, id); n != 1 {
		t.Errorf("the first failure after a stored history answered %d, want 1: the count is of failures in a row", n)
	}
}

// A contributor marked done without a history (the account is gone, or has
// nothing to fetch) did not fail: the mark clears the count as it clears the
// failure stamp.
func TestAMarkWithoutHistoryClearsTheFailureCount(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	id := seedFailureCountContributor(t, store, "_avhfc_marked", nil)
	mustFailHistory(t, store, id)
	mustFailHistory(t, store, id)
	if err := store.MarkHistoryBackfilled(ctx, id); err != nil {
		t.Fatalf("MarkHistoryBackfilled: %v", err)
	}
	if s := readHistoryFailureState(t, store, id); s.failures != 0 || s.failedAt != nil || s.backfilledAt == nil {
		t.Errorf("after the mark the row holds %d failures, failure stamp %v, done stamp %v; want 0, none, and a done stamp", s.failures, s.failedAt, s.backfilledAt)
	}
	if n := mustFailHistory(t, store, id); n != 1 {
		t.Errorf("the first failure after the mark answered %d, want 1", n)
	}
}

// A failure stamp for an id no row has changes nothing and is no error, as
// before the count: the answer is 0, which no stamped row can have. An id
// that is not a UUID is an error, never "no such row".
func TestAFailureStampForAnUnknownContributorChangesNothing(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	// A row that must stay as it is.
	other := seedFailureCountContributor(t, store, "_avhfc_bystander", nil)
	mustFailHistory(t, store, other)
	before := readHistoryFailureState(t, store, other)
	totals := func() (rows, failures, stamped int64) {
		t.Helper()
		if err := store.pool.QueryRow(ctx, `
			SELECT count(*), COALESCE(sum(gh_history_failures), 0), count(gh_history_failed_at)
			FROM aveloxis_data.contributors`).Scan(&rows, &failures, &stamped); err != nil {
			t.Fatal(err)
		}
		return
	}
	rows0, failures0, stamped0 := totals()

	n, err := store.MarkHistoryFetchFailed(ctx, "00000000-0000-4000-8000-00000000f11a")
	if err != nil || n != 0 {
		t.Errorf("a failure stamp for an unknown id answered (%d, %v), want (0, nil)", n, err)
	}
	if rows, failures, stamped := totals(); rows != rows0 || failures != failures0 || stamped != stamped0 {
		t.Errorf("the table moved from %d rows, %d failures, %d stamps to %d, %d, %d", rows0, failures0, stamped0, rows, failures, stamped)
	}
	if after := readHistoryFailureState(t, store, other); before.failedAt == nil || after.failedAt == nil || after.failures != before.failures || !after.failedAt.Equal(*before.failedAt) {
		t.Errorf("another contributor's row moved from %d failures at %v to %d at %v", before.failures, before.failedAt, after.failures, after.failedAt)
	}

	if n, err := store.MarkHistoryFetchFailed(ctx, "not-a-uuid"); err == nil || n != 0 {
		t.Errorf("an id that is not a UUID answered (%d, %v), want 0 and an error: a statement that failed is not an absent row, and it wrote no count", n, err)
	}
}

// Failures stamped at the same time all count: the increment is in the
// UPDATE's own SET, so each one adds to what the one before it wrote.
func TestConcurrentHistoryFailuresAllCount(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	id := seedFailureCountContributor(t, store, "_avhfc_concurrent", nil)
	const workers, each = 8, 25
	var wg sync.WaitGroup
	var mu sync.Mutex
	answers := map[int]int{}
	errs := make(chan error, workers*each)
	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < each; i++ {
				n, err := store.MarkHistoryFetchFailed(ctx, id)
				if err != nil {
					errs <- err
					return
				}
				mu.Lock()
				answers[n]++
				mu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("MarkHistoryFetchFailed: %v", err)
	}
	if s := readHistoryFailureState(t, store, id); s.failures != workers*each {
		t.Errorf("%d failures stored after %d concurrent failed fetches, want %d", s.failures, workers*each, workers*each)
	}
	// Each answer is the count that statement wrote, so they are 1 to 200,
	// each once.
	for n := 1; n <= workers*each; n++ {
		if answers[n] != 1 {
			t.Fatalf("the count %d was answered %d times, want once (answers: %d distinct)", n, answers[n], len(answers))
		}
	}
}

// A merged contributor is soft-deleted and no longer claimed. When a merge
// lands between a claim and its stamp, the failure stamp is written on that
// row as before, and the count goes with it.
func TestTheFailureCountFollowsTheStampOnASoftDeletedRow(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	id := seedFailureCountContributor(t, store, "_avhfc_merged", map[string]string{"cntrb_deleted": "1"})
	if n := mustFailHistory(t, store, id); n != 1 {
		t.Errorf("a failure on a soft-deleted row answered %d, want 1", n)
	}
	if s := readHistoryFailureState(t, store, id); s.failures != 1 || s.failedAt == nil {
		t.Errorf("the soft-deleted row holds %d failures and failure stamp %v, want 1 and a stamp: the two are written together", s.failures, s.failedAt)
	}
	if err := store.MarkHistoryBackfilled(ctx, id); err != nil {
		t.Fatal(err)
	}
	if s := readHistoryFailureState(t, store, id); s.failures != 0 || s.failedAt != nil {
		t.Errorf("after the mark the soft-deleted row holds %d failures and failure stamp %v, want 0 and none", s.failures, s.failedAt)
	}
}

// The count decides nothing about the claim. Neither pass names the column,
// and in a seeded world the two passes answer the same rows in the same
// order, with the same due times, whether every count is 0 or the counts
// are high.
func TestTheHistoryClaimIsTheSameWhateverTheFailureCount(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	passes := []struct{ name, sql string }{
		{"priority", historyBackfillClaimSQL(historyPriorityFilter)},
		{"fallback", historyBackfillClaimSQL(historyFallbackFilter)},
	}
	for _, p := range passes {
		if strings.Contains(p.sql, "gh_history_failures") {
			t.Errorf("the %s pass of the history claim names gh_history_failures: the count is for observation and must not decide a claim", p.name)
		}
	}

	cooldown := 240 * time.Hour
	frac := BreadthCooldownJitterFrac
	shortest := int(float64(cooldown/time.Hour) * (1 - frac)) // a stamp this old is not yet due
	longest := int(float64(cooldown/time.Hour) * (1 + frac))  // a stamp older than this is always due
	failure := int(HistoryFailureCooldown / time.Hour)

	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
		if _, err := store.pool.Exec(ctx, `ANALYZE aveloxis_data.contributors`); err != nil {
			t.Errorf("re-analyse contributors: %v", err)
		}
	}()
	// Only this world's rows: every other contributor is soft-deleted here,
	// and the claim skips deleted rows.
	mustTx(t, tx, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1`)
	mustTx(t, tx, `SET LOCAL plan_cache_mode = force_custom_plan`)

	// 120 rows: both kinds of class; never backfilled, due (every due time
	// its own, outside the jitter band, so random() decides nothing), and
	// not due; no failure, one inside the failure cooldown, one past it.
	const n = 120
	const prefix = "_avhfcw_"
	var logins, classes []string
	var dueHours, failedHours []*int32
	for i := 0; i < n; i++ {
		logins = append(logins, fmt.Sprintf("%s%03d", prefix, i))
		classes = append(classes, []string{"public-active", "dormant", "private-active", ""}[i%4])
		switch i % 5 {
		case 0:
			dueHours = append(dueHours, nil)
		case 4:
			dueHours = append(dueHours, ptrOf(int32(i%shortest)))
		default:
			dueHours = append(dueHours, ptrOf(int32(longest+1+i)))
		}
		switch i % 7 {
		case 0:
			failedHours = append(failedHours, ptrOf(int32(1)))
		case 1:
			failedHours = append(failedHours, ptrOf(int32(failure+1)))
		default:
			failedHours = append(failedHours, nil)
		}
	}
	mustTx(t, tx, `
		INSERT INTO aveloxis_data.contributors
			(cntrb_id, cntrb_login, gh_login, gh_activity_class, gh_history_backfilled_at, gh_history_failed_at, data_collection_date)
		SELECT gen_random_uuid(), u.login, u.login, u.class,
		       NOW() - make_interval(hours => u.due_hours), NOW() - make_interval(hours => u.failed_hours), NOW()
		FROM unnest($1::text[], $2::text[], $3::int[], $4::int[]) AS u(login, class, due_hours, failed_hours)`,
		logins, classes, dueHours, failedHours)

	type worldRow struct {
		login, due string
		failures   int
		// stamped: the row has a failure stamp; cooling: the stamp is inside
		// the failure cooldown, so the claim must skip the row.
		stamped, cooling bool
	}
	world := func() map[string]worldRow {
		t.Helper()
		rows, err := tx.Query(ctx, `
			SELECT cntrb_id::text, cntrb_login, COALESCE(gh_history_backfilled_at::text, ''), gh_history_failures,
			       gh_history_failed_at IS NOT NULL,
			       COALESCE(gh_history_failed_at >= NOW() - $2::interval, FALSE)
			FROM aveloxis_data.contributors WHERE left(cntrb_login, length($1)) = $1`, prefix, HistoryFailureCooldown.String())
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]worldRow{}
		var id string
		var r worldRow
		if _, err := pgx.ForEachRow(rows, []any{&id, &r.login, &r.due, &r.failures, &r.stamped, &r.cooling}, func() error { out[id] = r; return nil }); err != nil {
			t.Fatal(err)
		}
		if len(out) != n {
			t.Fatalf("the world holds %d rows, seeded %d", len(out), n)
		}
		return out
	}
	run := func(sql string, limit int, rows map[string]worldRow) []claimedRow {
		t.Helper()
		res, err := tx.Query(ctx, sql, limit, cooldown.String(), frac, githubSystemAccounts, HistoryFailureCooldown.String())
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		out, err := pgx.CollectRows(res, func(r pgx.CollectableRow) (claimedRow, error) {
			var id string
			var login *string
			if err := r.Scan(&id, &login); err != nil {
				return claimedRow{}, err
			}
			w, ok := rows[id]
			if !ok {
				return claimedRow{}, fmt.Errorf("the claim returned %s, which is not in this world", id)
			}
			return claimedRow{id, w.due}, nil
		})
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		return out
	}

	// Every count 0: what the claim answers today.
	zero := world()
	whole := map[string][]claimedRow{}
	for _, p := range passes {
		whole[p.name] = run(p.sql, n+50, zero)
		if len(whole[p.name]) < 10 {
			t.Fatalf("the %s pass claims %d rows of the world with every count 0: too few to compare", p.name, len(whole[p.name]))
		}
	}

	// The same world with counts on every row but each fourth one, small and
	// as high as the column goes.
	mustTx(t, tx, `
		UPDATE aveloxis_data.contributors
		SET gh_history_failures = (ARRAY[0, 1, 500, 2147483647])[1 + (right(cntrb_login, 3)::int % 4)]
		WHERE left(cntrb_login, length($1)) = $1`, prefix)
	counted := world()

	// claimAnswerDiffers holds each answer to the one with every count 0:
	// as many rows, the same due time at each position, the same
	// contributors in each group of one due time. With a limit above the
	// world that is the same set in the same order.
	compared, claimedHigh, claimedHighAfterFailure := 0, 0, 0
	for _, p := range passes {
		for _, limit := range []int{1, 7, 25, n + 50} {
			got := run(p.sql, limit, counted)
			if diff := claimAnswerDiffers(whole[p.name], got, limit); diff != "" {
				t.Errorf("%s pass, limit %d: the answer with failure counts differs from the answer with every count 0: %s", p.name, limit, diff)
			}
			compared++
			if limit <= n {
				continue
			}
			for _, r := range got {
				w := counted[r.id]
				if w.cooling {
					t.Errorf("%s pass claimed %s, whose failure stamp is inside the failure cooldown", p.name, w.login)
				}
				if w.failures >= 500 {
					claimedHigh++
					// Past its failure cooldown a contributor is claimed
					// again however often it has failed.
					if w.stamped {
						claimedHighAfterFailure++
					}
				}
			}
		}
	}
	// The comparison saw what it says it saw: every answer, rows with a high
	// count among the claimed ones, and some of those claimed again after a
	// failure cooldown.
	if compared != len(passes)*4 || claimedHigh < 10 || claimedHighAfterFailure < 2 {
		t.Errorf("%d answers compared (want %d), %d claimed rows with 500 failures or more (want 10 or more), %d of them past a failure cooldown (want 2 or more): the world is too thin to show the count is not read",
			compared, len(passes)*4, claimedHigh, claimedHighAfterFailure)
	}
}

// Through the store's own claim: two contributors alike but for the count
// are both claimed once their failure cooldown has passed, and neither
// while it has not.
func TestAHighFailureCountDoesNotSidelineAContributor(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	past := fmt.Sprintf("NOW() - INTERVAL '%d hours'", int(HistoryFailureCooldown/time.Hour)+1)
	ids := map[string]string{
		"none, cooled":   seedFailureCountContributor(t, store, "_avhfc_none_cooled", map[string]string{"gh_history_failed_at": past}),
		"many, cooled":   seedFailureCountContributor(t, store, "_avhfc_many_cooled", map[string]string{"gh_history_failed_at": past, "gh_history_failures": "500"}),
		"none, cooling":  seedFailureCountContributor(t, store, "_avhfc_none_cooling", map[string]string{"gh_history_failed_at": "NOW()"}),
		"many, cooling":  seedFailureCountContributor(t, store, "_avhfc_many_cooling", map[string]string{"gh_history_failed_at": "NOW()", "gh_history_failures": "500"}),
		"many, no stamp": seedFailureCountContributor(t, store, "_avhfc_many_nostamp", map[string]string{"gh_history_failures": "500"}),
	}
	claimed, err := store.GetContributorsForHistoryBackfill(ctx, 1000000, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, c := range claimed {
		got[c.ID] = true
	}
	for name, want := range map[string]bool{"none, cooled": true, "many, cooled": true, "none, cooling": false, "many, cooling": false, "many, no stamp": true} {
		if got[ids[name]] != want {
			t.Errorf("contributor %q: claimed=%v, want %v (the failure cooldown decides, never the count)", name, got[ids[name]], want)
		}
	}
}

// No index of contributors holds the failure stamp or the count, as a key,
// in an expression or in a predicate. PostgreSQL can then write a failure as
// a heap-only update, with no index entry.
func TestNoContributorIndexHoldsTheHistoryFailureColumns(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	rows, err := store.pool.Query(ctx, `
		SELECT indexrelid::regclass::text, pg_get_indexdef(indexrelid)
		FROM pg_index WHERE indrelid = 'aveloxis_data.contributors'::regclass`)
	if err != nil {
		t.Fatal(err)
	}
	names := regexp.MustCompile(`\b(gh_history_failures|gh_history_failed_at)\b`)
	examined := 0
	var name, def string
	if _, err := pgx.ForEachRow(rows, []any{&name, &def}, func() error {
		examined++
		if m := names.FindString(def); m != "" {
			t.Errorf("index %s holds %s: a failure stamp would then write an index entry on every failed fetch\n%s", name, m, def)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// The primary key, the login index, the three claim indexes and more.
	srctest.MinCount(t, "indexes of contributors examined", examined, 8)
}

// PostgreSQL's own verdict on the failure stamp: on a copy of contributors
// with every index of the table, the statement is a heap-only update each
// time. The done stamp moves gh_history_backfilled_at, which the claim
// indexes hold, so it is not heap-only: that is the control, and it was not
// heap-only before the count either.
func TestTheHistoryFailureStampIsAHeapOnlyUpdate(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	mustTx(t, tx, `CREATE TEMP TABLE avhfc_copy (LIKE aveloxis_data.contributors INCLUDING DEFAULTS INCLUDING INDEXES) ON COMMIT DROP`)
	var have, copied int
	if err := tx.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM pg_index WHERE indrelid = 'aveloxis_data.contributors'::regclass),
		       (SELECT count(*) FROM pg_index WHERE indrelid = 'avhfc_copy'::regclass)`).Scan(&have, &copied); err != nil {
		t.Fatal(err)
	}
	if copied != have || have < 8 {
		t.Fatalf("the copy has %d indexes and contributors has %d (want the same, 8 or more): the copy does not stand for the table", copied, have)
	}
	onCopy := func(sql string) string {
		t.Helper()
		if strings.Count(sql, "aveloxis_data.contributors") != 1 {
			t.Fatalf("the statement no longer names aveloxis_data.contributors exactly once; this test cannot point it at the copy:\n%s", sql)
		}
		return strings.Replace(sql, "aveloxis_data.contributors", "avhfc_copy", 1)
	}
	var id string
	if err := tx.QueryRow(ctx, `INSERT INTO avhfc_copy (cntrb_id, cntrb_login, gh_login, data_collection_date)
		VALUES (gen_random_uuid(), '_avhfc_hot', '_avhfc_hot', NOW()) RETURNING cntrb_id::text`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	counters := func() (updated, hot int64) {
		t.Helper()
		if err := tx.QueryRow(ctx, `SELECT pg_stat_get_xact_tuples_updated('avhfc_copy'::regclass), pg_stat_get_xact_tuples_hot_updated('avhfc_copy'::regclass)`).Scan(&updated, &hot); err != nil {
			t.Fatal(err)
		}
		return
	}
	fail := func(wantCount int, wantUpdated, wantHot int64) {
		t.Helper()
		var n int
		if err := tx.QueryRow(ctx, onCopy(historyFailedStampSQL), id).Scan(&n); err != nil {
			t.Fatalf("the failure stamp on the copy: %v", err)
		}
		if updated, hot := counters(); n != wantCount || updated != wantUpdated || hot != wantHot {
			t.Errorf("the failure stamp answered %d with %d updates, %d of them heap-only; want %d with %d and %d", n, updated, hot, wantCount, wantUpdated, wantHot)
		}
	}
	// PostgreSQL 18.7 answered 1 update, 1 heap-only; then 2 and 2.
	fail(1, 1, 1)
	fail(2, 2, 2)
	// The control: 3 updates, still 2 heap-only.
	if _, err := tx.Exec(ctx, onCopy(historyDoneStampSQL), id); err != nil {
		t.Fatalf("the done stamp on the copy: %v", err)
	}
	if updated, hot := counters(); updated != 3 || hot != 2 {
		t.Errorf("after the done stamp: %d updates, %d heap-only; want 3 and 2 (it moves an indexed column, so this probe can tell the two kinds apart)", updated, hot)
	}
	fail(1, 4, 3)
}

// An existing database gains the column from the migrate, with 0 on every
// row it already had, and PostgreSQL does not rewrite the table for it: the
// default is a constant, so the column is added in the catalog only.
func TestAnExistingDatabaseGainsTheFailureCountWithoutARewrite(t *testing.T) {
	base := os.Getenv("AVELOXIS_TEST_DB")
	if base == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := NewPostgresStore(ctx, emptyTestDatabase(t, ctx, base), logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := RunMigrations(ctx, store, logger); err != nil {
		t.Fatalf("the first migrate: %v", err)
	}
	// The database as the release before the column left it: the table and
	// its rows, one of them with a failure stamp, and no count.
	mustExecRetry(ctx, t, store, `ALTER TABLE aveloxis_data.contributors DROP COLUMN gh_history_failures`)
	mustExecRetry(ctx, t, store, `
		INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_login, gh_history_failed_at, data_collection_date)
		SELECT gen_random_uuid(), '_avhfc_old_' || i, '_avhfc_old_' || i, CASE WHEN i = 1 THEN NOW() - INTERVAL '2 hours' END, NOW()
		FROM generate_series(1, 50) i`)
	filenode := func(rel string) int64 {
		t.Helper()
		var n int64
		if err := store.pool.QueryRow(ctx, `SELECT pg_relation_filenode($1::regclass)::bigint`, rel).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := filenode("aveloxis_data.contributors")

	if err := RunMigrations(ctx, store, logger); err != nil {
		t.Fatalf("the migrate of a database without the column: %v", err)
	}

	var dataType, nullable, def string
	var missing bool
	if err := store.pool.QueryRow(ctx, `
		SELECT c.data_type, c.is_nullable, COALESCE(c.column_default, ''), a.atthasmissing
		FROM information_schema.columns c
		JOIN pg_attribute a ON a.attrelid = 'aveloxis_data.contributors'::regclass AND a.attname = c.column_name AND NOT a.attisdropped
		WHERE c.table_schema = 'aveloxis_data' AND c.table_name = 'contributors' AND c.column_name = 'gh_history_failures'`).Scan(&dataType, &nullable, &def, &missing); err != nil {
		t.Fatalf("the migrate did not add contributors.gh_history_failures: %v", err)
	}
	if dataType != "integer" || nullable != "NO" || def != "0" {
		t.Errorf("gh_history_failures is %s, nullable %s, default %q; want integer, NO, 0", dataType, nullable, def)
	}
	var rows, zero int
	if err := store.pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE gh_history_failures = 0) FROM aveloxis_data.contributors WHERE cntrb_login LIKE '\_avhfc\_old\_%'`).Scan(&rows, &zero); err != nil {
		t.Fatal(err)
	}
	if rows != 50 || zero != 50 {
		t.Errorf("%d of the %d rows from before the column read 0, want all 50", zero, rows)
	}
	// PostgreSQL 18.7: the file is the same one, and the catalog holds the
	// value the old rows read (atthasmissing).
	if after := filenode("aveloxis_data.contributors"); after != before || !missing {
		t.Errorf("contributors moved from file %d to %d (atthasmissing=%v): the column was added by rewriting the table", before, after, missing)
	}

	// The control, with the column as schema.sql declares it: on a table
	// with rows, that declaration keeps the file, and a default PostgreSQL
	// must compute per row replaces it. So the check above can see a rewrite.
	m := regexp.MustCompile(`(?m)^ALTER TABLE aveloxis_data\.contributors ADD COLUMN IF NOT EXISTS gh_history_failures ([^;\n]+);`).FindStringSubmatch(schemaSQL)
	if m == nil {
		t.Fatal("schema.sql no longer adds gh_history_failures to an existing contributors table with one ALTER TABLE line")
	}
	if m[1] != "INTEGER NOT NULL DEFAULT 0" {
		t.Errorf("schema.sql declares the column as %q for an existing table, want INTEGER NOT NULL DEFAULT 0", m[1])
	}
	mustExecRetry(ctx, t, store, `CREATE TABLE aveloxis_data.avhfc_rewrite_control AS SELECT i FROM generate_series(1, 50) i`)
	control := filenode("aveloxis_data.avhfc_rewrite_control")
	mustExecRetry(ctx, t, store, `ALTER TABLE aveloxis_data.avhfc_rewrite_control ADD COLUMN gh_history_failures `+m[1])
	if got := filenode("aveloxis_data.avhfc_rewrite_control"); got != control {
		t.Errorf("adding a column declared %q rewrote a table with rows (file %d to %d)", m[1], control, got)
	}
	mustExecRetry(ctx, t, store, `ALTER TABLE aveloxis_data.avhfc_rewrite_control ADD COLUMN computed DOUBLE PRECISION NOT NULL DEFAULT random()`)
	if got := filenode("aveloxis_data.avhfc_rewrite_control"); got == control {
		t.Error("adding a column with a computed default kept the table's file: the file check cannot see a rewrite")
	}
}

// The query the monitoring guide gives operators runs, and lists the
// contributors with the most failures in a row first, with the login, the
// count and the time of the last failure. A soft-deleted row is left out:
// the sweep no longer fetches it.
func TestTheDocumentedFailureCountQueryRuns(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	var queries []string
	for _, block := range regexp.MustCompile("(?s)```sql\n(.*?)```").FindAllStringSubmatch(srctest.Read(t, "docs/guide/monitoring.md"), -1) {
		if strings.Contains(block[1], "gh_history_failures") {
			queries = append(queries, strings.TrimSuffix(strings.TrimSpace(block[1]), ";"))
		}
	}
	if len(queries) != 1 {
		t.Fatalf("docs/guide/monitoring.md has %d sql blocks that read gh_history_failures, want the one query for operators", len(queries))
	}
	query := queries[0]
	if first := strings.ToUpper(strings.Fields(query)[0]); first != "SELECT" || strings.Contains(query, ";") {
		t.Fatalf("the documented query must be one read-only SELECT:\n%s", query)
	}
	// Counts above anything another test leaves behind.
	seedFailureCountContributor(t, store, "_avhfc_doc_most", map[string]string{"gh_history_failures": "900002", "gh_history_failed_at": "NOW() - INTERVAL '3 hours'"})
	seedFailureCountContributor(t, store, "_avhfc_doc_next", map[string]string{"gh_history_failures": "900001", "gh_history_failed_at": "NOW() - INTERVAL '1 hour'"})
	seedFailureCountContributor(t, store, "_avhfc_doc_merged", map[string]string{"gh_history_failures": "900003", "gh_history_failed_at": "NOW()", "cntrb_deleted": "1"})
	seedFailureCountContributor(t, store, "_avhfc_doc_never", nil)

	rows, err := store.pool.Query(ctx, query)
	if err != nil {
		t.Fatalf("the documented query does not run: %v\n%s", err, query)
	}
	type listed struct {
		login    string
		failures int
		failedAt *time.Time
	}
	got, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (listed, error) {
		var l listed
		var login *string
		err := r.Scan(&login, &l.failures, &l.failedAt)
		if login != nil {
			l.login = *login
		}
		return l, err
	})
	if err != nil {
		t.Fatalf("the documented query must answer login, count and last failure time: %v", err)
	}
	if len(got) < 2 || got[0].login != "_avhfc_doc_most" || got[0].failures != 900002 || got[1].login != "_avhfc_doc_next" || got[1].failures != 900001 {
		t.Fatalf("the documented query answered %+v first, want _avhfc_doc_most (900002) then _avhfc_doc_next (900001)", got[:min(2, len(got))])
	}
	if got[0].failedAt == nil || time.Since(*got[0].failedAt) < 2*time.Hour {
		t.Errorf("the last failure time of the first row is %v, want the seeded one of three hours ago", got[0].failedAt)
	}
	for _, l := range got {
		if l.login == "_avhfc_doc_merged" || l.login == "_avhfc_doc_never" || l.failures < 1 {
			t.Errorf("the documented query lists %s with %d failures: a soft-deleted row and a contributor that never failed do not belong", l.login, l.failures)
		}
	}
}
