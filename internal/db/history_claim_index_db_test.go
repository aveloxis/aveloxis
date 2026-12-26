// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// historyActiveIndex is the partial index the history claim's priority pass
// scans; historyEveryClassIndex is the one the fallback pass scans.
const (
	historyActiveIndex     = "idx_contributors_history_active_due"
	historyEveryClassIndex = "idx_contributors_history_backfilled"
)

// claimScan is one scan of contributors in an executed plan.
type claimScan struct {
	nodeType, index string
	// read is what the scan took from the index or the table: the rows it
	// returned plus the rows its filter dropped.
	read float64
}

// explainClaimScans runs sql under EXPLAIN (ANALYZE) inside tx and returns
// every scan of contributors in the plan, with the plan's text for a failure
// message.
func explainClaimScans(t *testing.T, tx pgx.Tx, sql string, args ...any) ([]claimScan, string) {
	t.Helper()
	scans, text, _ := explainClaimPlan(t, tx, sql, args...)
	return scans, text
}

// explainClaimPlan is explainClaimScans with the plan as PostgreSQL wrote it
// (JSON) as a third result, for a test that reads a condition's text.
func explainClaimPlan(t *testing.T, tx pgx.Tx, sql string, args ...any) ([]claimScan, string, string) {
	t.Helper()
	var raw []byte
	if err := tx.QueryRow(context.Background(), `EXPLAIN (ANALYZE, FORMAT JSON) `+sql, args...).Scan(&raw); err != nil {
		t.Fatalf("EXPLAIN: %v", err)
	}
	var doc []struct {
		Plan map[string]any `json:"Plan"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil || len(doc) != 1 {
		t.Fatalf("EXPLAIN gave no plan (%v): %s", err, raw)
	}
	var scans []claimScan
	var text strings.Builder
	var walk func(node map[string]any, depth int)
	walk = func(node map[string]any, depth int) {
		num := func(key string) float64 { f, _ := node[key].(float64); return f }
		str := func(key string) string { s, _ := node[key].(string); return s }
		fmt.Fprintf(&text, "%s%s", strings.Repeat("  ", depth), str("Node Type"))
		if str("Relation Name") == "contributors" {
			s := claimScan{nodeType: str("Node Type"), index: str("Index Name"),
				read: (num("Actual Rows") + num("Rows Removed by Filter")) * num("Actual Loops")}
			scans = append(scans, s)
			fmt.Fprintf(&text, " using %q: %v rows returned, %v dropped by the filter", s.index, num("Actual Rows"), num("Rows Removed by Filter"))
		}
		text.WriteByte('\n')
		children, _ := node["Plans"].([]any)
		for _, c := range children {
			if child, ok := c.(map[string]any); ok {
				walk(child, depth+1)
			}
		}
	}
	walk(doc[0].Plan, 0)
	return scans, text.String(), string(raw)
}

// TestHistoryPriorityClaimReadsOnlyActiveRows: the history claim's priority
// pass (the active classes) reads the rows it returns and little else,
// because it scans an index that holds only those classes.
//
// On the index of every class it did not. The class is not in that index, so
// the pass walked every due row of the other classes that sorts before the
// first due active row, on every claim; and because the claim merges its two
// branches, it walked them even when the never-backfilled active rows alone
// filled the limit. Both shapes are seeded here: a backlog of quiet rows that
// are due and older than every due active row, then, added to it, more
// never-backfilled active rows than the limit. Production's proportions
// (about half the table active) and its low correlation between the stamp and
// the row's place in the table are kept, so the planner's choice is the one
// production makes and the wrong one reads far more than the right one.
//
// The assertion is on what the plan reads, not on time: every scan is of the
// active index, and the rows read are at most the limit, the never-backfilled
// active rows the filter drops (bots, which the claim never takes), and the
// one row the merge takes from the due branch.
//
// Each shape is planned twice. The store's pool runs a statement from a
// prepared statement it keeps, and after a few runs PostgreSQL may plan such
// a statement once for every argument (a generic plan) instead of for the
// arguments of each run (a custom plan). A generic plan does not know the
// limit or the cooldown, so it could choose another index than the custom
// plan does. The generic arm prepares the claim and executes it under
// plan_cache_mode = force_generic_plan, and holds that plan to the same
// index and the same bound. That it is the generic plan is read from the
// plan itself: the due branch's condition names the parameter ($2), not a
// value.
//
// The size is enough for both plans. PostgreSQL 18 prices this claim on the
// index of every class about 13% above the same claim on the active index,
// for the custom plan and for the generic one, and that margin did not move
// when the table was seeded four and ten times as large: the active index is
// the smaller index over the same matching rows, so it is never the dearer
// one. What the wrong choice costs is in what it reads, which is what the
// bound holds: 4,244 buffers here against 34.
func TestHistoryPriorityClaimReadsOnlyActiveRows(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	const (
		limit       = 25
		quietDue    = 4000 // due, older than every due active row
		quietNever  = 800  // never backfilled; the fallback pass claims these
		quietFresh  = 500
		activeDue   = 300
		activeFresh = 5000
		activeBots  = 5 // never backfilled and never claimed
		activeNever = 60
		prefix      = "_avha_"
	)
	cooldown := 90 * 24 * time.Hour
	args := []any{limit, cooldown.String(), BreadthCooldownJitterFrac, githubSystemAccounts, HistoryFailureCooldown.String()}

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
	// Contributors other tests left behind are stamped as just backfilled,
	// so they are in neither branch of the claim.
	mustTx(t, tx, `UPDATE aveloxis_data.contributors SET gh_history_backfilled_at = NOW()`)
	// One insert in random order: the stamp says nothing about where the
	// row lies in the table. Every due stamp is older than the jitter's
	// longest cooldown (99 days), every fresh one newer than its shortest
	// (81 days), so the jitter decides nothing.
	seed := func(kind, class, ghType string, n int, stamp string) string {
		return fmt.Sprintf(`SELECT '%s%s_'||i AS login, '%s'::text AS class, '%s'::text AS gh_type, %s AS stamp FROM generate_series(1, %d) i`,
			prefix, kind, class, ghType, stamp, n)
	}
	world := strings.Join([]string{
		seed("qdue", "dormant", "User", quietDue, `NOW() - INTERVAL '200 days' - (i || ' minutes')::interval`),
		seed("qnever", "", "User", quietNever, `NULL::timestamptz`),
		seed("qfresh", "dormant", "User", quietFresh, `NOW() - (i % 80 || ' days')::interval`),
		seed("adue", "public-active", "User", activeDue, `NOW() - INTERVAL '100 days' - (i || ' minutes')::interval`),
		seed("afresh", "public-active", "User", activeFresh-activeFresh/10, `NOW() - (i % 80 || ' days')::interval`),
		seed("pfresh", "private-active", "User", activeFresh/10, `NOW() - (i % 80 || ' days')::interval`),
		seed("abot", "public-active", "Bot", activeBots, `NULL::timestamptz`),
	}, " UNION ALL ")
	insert := `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_login, gh_type, gh_activity_class, gh_history_backfilled_at, data_collection_date)
		SELECT gen_random_uuid(), login, login, gh_type, class, stamp, NOW() FROM (%s) w ORDER BY random()`
	mustTx(t, tx, fmt.Sprintf(insert, world))
	mustTx(t, tx, `ANALYZE aveloxis_data.contributors`)

	claimed := func(sql string) []string {
		t.Helper()
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		logins, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (string, error) {
			var id, login string
			return login, r.Scan(&id, &login)
		})
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		return logins
	}
	// prepared counts the statements the generic arm prepared: each gets a
	// name of its own, so that a second run of the test in one process does
	// not meet the first run's statement on the pool's connection.
	prepared := 0
	run := time.Now().UnixNano()
	// check fails t when a branch of sql scans anything but wantIndex, or
	// when the plan reads more than bound rows. With generic it prepares sql
	// and reads the plan PostgreSQL makes for every argument; otherwise the
	// plan it makes for these arguments.
	check := func(t *testing.T, sql, wantIndex string, bound float64, generic bool) {
		t.Helper()
		var scans []claimScan
		var plan string
		if !generic {
			scans, plan = explainClaimScans(t, tx, sql, args...)
		} else {
			prepared++
			name := fmt.Sprintf("avha_generic_%d_%d", run, prepared)
			mustTx(t, tx, `SAVEPOINT generic_plan`)
			mustTx(t, tx, `PREPARE `+name+` AS `+sql)
			mustTx(t, tx, `SET LOCAL plan_cache_mode = force_generic_plan`)
			var raw string
			scans, plan, raw = explainClaimPlan(t, tx, fmt.Sprintf(`EXECUTE %s(%d, '%s', %v, ARRAY['%s']::text[], '%s')`,
				name, limit, cooldown.String(), BreadthCooldownJitterFrac, strings.Join(githubSystemAccounts, "','"), HistoryFailureCooldown.String()))
			mustTx(t, tx, `DEALLOCATE `+name)
			mustTx(t, tx, `ROLLBACK TO SAVEPOINT generic_plan`)
			mustTx(t, tx, `RELEASE SAVEPOINT generic_plan`)
			// A generic plan keeps the parameters; a custom plan has their
			// values in their place.
			if !strings.Contains(raw, "$2") {
				t.Fatalf("the plan read as the generic plan holds no parameter, so it is a custom plan:\n%s", plan)
			}
		}
		if len(scans) != 2 {
			t.Fatalf("the claim has two branches, the plan has %d scans of contributors:\n%s", len(scans), plan)
		}
		var read float64
		for _, s := range scans {
			if s.nodeType != "Index Scan" || s.index != wantIndex {
				t.Errorf("a branch is a %s using %q, want an Index Scan using %s", s.nodeType, s.index, wantIndex)
			}
			read += s.read
		}
		if read > bound {
			t.Errorf("the claim read %v rows to return %d, want at most %v", read, limit, bound)
		}
		if t.Failed() {
			t.Fatalf("plan:\n%s", plan)
		}
	}
	// claimsOnly fails t unless sql claims the limit, every row of the kind.
	claimsOnly := func(t *testing.T, sql, kind string) []string {
		t.Helper()
		got := claimed(sql)
		if len(got) != limit {
			t.Fatalf("claimed %d rows, want %d", len(got), limit)
		}
		for _, login := range got {
			if !strings.HasPrefix(login, prefix+kind+"_") {
				t.Fatalf("claimed %q, want only %s rows", login, kind)
			}
		}
		return got
	}
	priority := historyBackfillClaimSQL(historyPriorityFilter)

	// No claimable never-backfilled active row: the limit is filled from the
	// due active rows, oldest first, past none of the quiet backlog.
	t.Run("quiet rows are due before the first active row", func(t *testing.T) {
		check(t, priority, historyActiveIndex, limit+activeBots, false)
		check(t, priority, historyActiveIndex, limit+activeBots, true)
		if got, oldest := claimsOnly(t, priority, "adue"), fmt.Sprintf("%sadue_%d", prefix, activeDue); got[0] != oldest {
			t.Fatalf("the first row claimed is %q, want the oldest due active row %q", got[0], oldest)
		}
	})
	// The fallback pass in the same world scans the index of every class,
	// where the quiet rows come first: it reads no more than the limit, the
	// never-backfilled active rows it steps over, and the due branch's first
	// row. It needs no index of its own.
	t.Run("the fallback pass in the same world", func(t *testing.T) {
		check(t, historyBackfillClaimSQL(historyFallbackFilter), historyEveryClassIndex, limit+activeBots+1, false)
		check(t, historyBackfillClaimSQL(historyFallbackFilter), historyEveryClassIndex, limit+activeBots+1, true)
		claimsOnly(t, historyBackfillClaimSQL(historyFallbackFilter), "qnever")
	})
	// More never-backfilled active rows than the limit: they fill it, and the
	// due branch gives the merge its first row and stops.
	t.Run("never-backfilled active rows fill the limit", func(t *testing.T) {
		mustTx(t, tx, fmt.Sprintf(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_login, gh_type, gh_activity_class, data_collection_date)
			SELECT gen_random_uuid(), '%[1]sanever_'||i, '%[1]sanever_'||i, 'User', 'public-active', NOW() FROM generate_series(1, %[2]d) i`, prefix, activeNever))
		mustTx(t, tx, `ANALYZE aveloxis_data.contributors`)
		check(t, priority, historyActiveIndex, limit+activeBots+1, false)
		check(t, priority, historyActiveIndex, limit+activeBots+1, true)
		claimsOnly(t, priority, "anever")
	})
}

// TestTheMigrateBuildsTheHistoryActiveIndex: the migrate builds the index on
// a database that lacks it, with the predicate the priority pass filters on,
// and leaves one that is there alone. (TestRunMigrationsOnFreshDB builds it
// on an empty database; this is the database that has contributors already.)
func TestTheMigrateBuildsTheHistoryActiveIndex(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	type index struct {
		oid       uint32
		valid     bool
		def, pred string
	}
	read := func() (index, bool) {
		t.Helper()
		var i index
		err := store.pool.QueryRow(ctx, `
			SELECT c.oid, i.indisvalid, pg_get_indexdef(c.oid), COALESCE(pg_get_expr(i.indpred, i.indrelid), '')
			FROM pg_index i
			JOIN pg_class c ON c.oid = i.indexrelid
			JOIN pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = 'aveloxis_data' AND c.relname = $1`, historyActiveIndex).Scan(&i.oid, &i.valid, &i.def, &i.pred)
		if errors.Is(err, pgx.ErrNoRows) {
			return index{}, false
		}
		if err != nil {
			t.Fatalf("reading the index: %v", err)
		}
		return i, true
	}
	migrate := func() {
		t.Helper()
		var errs []error
		migrateStage10RecentReleases(ctx, store, logger, &errs)
		if len(errs) > 0 {
			t.Fatalf("the migrate's stage failed: %v", errs)
		}
	}
	// Whatever happens below, the package's other tests find the index.
	t.Cleanup(func() {
		if _, ok := read(); !ok {
			migrate()
		}
	})

	// The package's database was migrated before any test ran.
	built, ok := read()
	if !ok {
		t.Fatalf("the migrate did not build %s", historyActiveIndex)
	}
	// What PostgreSQL 18 prints for the definition and the predicate.
	const (
		wantDef  = `CREATE INDEX idx_contributors_history_active_due ON aveloxis_data.contributors USING btree (gh_history_backfilled_at NULLS FIRST) WHERE (gh_activity_class = ANY (ARRAY['public-active'::text, 'private-active'::text]))`
		wantPred = `(gh_activity_class = ANY (ARRAY['public-active'::text, 'private-active'::text]))`
	)
	if !built.valid || built.def != wantDef || built.pred != wantPred {
		t.Fatalf("the index is valid=%v\n def  %s\n want %s\n pred %s\n want %s", built.valid, built.def, wantDef, built.pred, wantPred)
	}
	// A database that lacks it: the migrate builds it.
	if _, err := store.pool.Exec(ctx, `DROP INDEX aveloxis_data.`+historyActiveIndex); err != nil {
		t.Fatalf("dropping the index: %v", err)
	}
	migrate()
	rebuilt, ok := read()
	if !ok || !rebuilt.valid || rebuilt.def != wantDef {
		t.Fatalf("after a migrate of a database without the index: present=%v valid=%v def %s", ok, rebuilt.valid, rebuilt.def)
	}
	// A database that has it: the migrate leaves it alone.
	migrate()
	again, ok := read()
	if !ok || again.oid != rebuilt.oid || !again.valid {
		t.Fatalf("a second migrate replaced the index: present=%v, oid %d then %d, valid=%v", ok, rebuilt.oid, again.oid, again.valid)
	}
}
