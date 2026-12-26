// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// claimedRow is one row of a claim's answer: the contributor and its due
// time as text ("" for never backfilled).
type claimedRow struct{ id, due string }

// claimAnswerDiffers compares a claim's answer for a limit with the whole
// ordered answer of the oracle (the old statement asked for more rows than
// the world holds). It returns "" when they agree, else what differs.
//
// The order of a claim is its due time only, so rows with one due time are a
// group whose inner order no statement promises, and a limit that cuts a
// group may return any of its members. The answers agree when: the count is
// the limit or the whole answer, whichever is smaller; the due times are the
// oracle's, position by position; every group that is whole in the answer
// holds exactly the oracle's contributors; and the group the limit cuts
// holds only contributors of the oracle's group, none twice.
func claimAnswerDiffers(whole, got []claimedRow, limit int) string {
	want := min(limit, len(whole))
	if len(got) != want {
		return fmt.Sprintf("%d rows, want %d", len(got), want)
	}
	for i := range got {
		if got[i].due != whole[i].due {
			return fmt.Sprintf("row %d is due %q, want %q", i, got[i].due, whole[i].due)
		}
	}
	for start := 0; start < len(got); {
		due := got[start].due
		end, wholeEnd := start, start
		for end < len(got) && got[end].due == due {
			end++
		}
		for wholeEnd < len(whole) && whole[wholeEnd].due == due {
			wholeEnd++
		}
		group := map[string]bool{}
		for _, r := range whole[start:wholeEnd] {
			group[r.id] = true
		}
		seen := map[string]bool{}
		for _, r := range got[start:end] {
			if !group[r.id] || seen[r.id] {
				return fmt.Sprintf("row %s (due %q) is not one of the oracle's %d rows with that due time, or is there twice", r.id, due, len(group))
			}
			seen[r.id] = true
		}
		// end < wholeEnd only where the limit cut the group; a whole group
		// has as many rows as the oracle's, each one of them, so it is the
		// same set.
		start = end
	}
	return ""
}

// TestClaimAnswerDiffersSeesEachDifference: the comparison the random worlds
// rely on reports each way two answers can differ, and accepts the freedom a
// tie leaves.
func TestClaimAnswerDiffersSeesEachDifference(t *testing.T) {
	whole := []claimedRow{{"a", ""}, {"b", ""}, {"c", "t1"}, {"d", "t1"}, {"e", "t2"}}
	for _, tc := range []struct {
		name  string
		got   []claimedRow
		limit int
		same  bool
	}{
		{"the whole answer", whole, 9, true},
		{"a tie in another order", []claimedRow{{"b", ""}, {"a", ""}, {"d", "t1"}, {"c", "t1"}, {"e", "t2"}}, 9, true},
		{"either member of a group the limit cuts", []claimedRow{{"a", ""}, {"b", ""}, {"d", "t1"}}, 3, true},
		{"a prefix", whole[:2], 2, true},
		{"a row short", whole[:4], 9, false},
		{"a row too many for the limit", whole[:3], 2, false},
		{"another due time at a position", []claimedRow{{"a", ""}, {"b", ""}, {"c", "t1"}, {"e", "t2"}}, 4, false},
		{"a contributor from another group", []claimedRow{{"a", ""}, {"c", ""}}, 2, false},
		{"a contributor the oracle never claims", []claimedRow{{"a", ""}, {"x", ""}}, 2, false},
		{"a contributor twice", []claimedRow{{"a", ""}, {"a", ""}}, 2, false},
		{"never-backfilled rows last", []claimedRow{{"c", "t1"}, {"d", "t1"}, {"e", "t2"}, {"a", ""}, {"b", ""}}, 9, false},
	} {
		if diff := claimAnswerDiffers(whole, tc.got, tc.limit); (diff == "") != tc.same {
			t.Errorf("%s: same=%v, want %v (%s)", tc.name, diff == "", tc.same, diff)
		}
	}
}

// TestHistoryClaimsAgreeWithTheOldStatementInRandomWorlds: over many seeded
// worlds the history claim's two passes return what 0.30.3's statement
// returned, in its order, with the index of the active classes in use.
//
// Each world is a random set of contributors of every class (the two active
// ones, the quiet ones, the empty class, NULL and look-alikes), never
// backfilled, due and not due, with due times drawn from a few values so
// that ties are common, and with the rows the claim must skip (deleted, no
// login, bots, system accounts, a recent failure). Every due time is outside
// the jitter band, on its edges too, so random() decides nothing and the two
// statements must agree.
//
// The old statement answers in the old world: the active index is dropped
// for it inside a savepoint. The new statement answers twice: as the planner
// chooses, and with the index of every class dropped and every other path
// priced out, so that the priority pass is known to run on the active index.
// Everything happens in one transaction that is rolled back.
//
// One difference from 0.30.3 is wanted, and the comparison is cut around it:
// a contributor whose class is NULL. 0.30.3 claimed such a row in neither
// pass (its fallback filter was `gh_activity_class NOT IN (...)`, which is
// NULL for a NULL class), so its history was never collected. The claim now
// takes it in the fallback pass, exactly as it takes the empty class. So the
// old statement, unchanged, answers in a world where every NULL class has
// been made the empty string: what it returns there is what the claim must
// return in the world as seeded. The test also checks the premise on each
// world as seeded: the old statement returns no row with a NULL class, and
// the new fallback pass does.
func TestHistoryClaimsAgreeWithTheOldStatementInRandomWorlds(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	const worlds = 300
	cooldown := 240 * time.Hour
	frac := BreadthCooldownJitterFrac
	shortest := int(float64(cooldown/time.Hour) * (1 - frac)) // 216 h: a stamp this old is not yet due
	longest := int(float64(cooldown/time.Hour) * (1 + frac))  // 264 h: a stamp older than this is always due
	failure := int(HistoryFailureCooldown / time.Hour)
	rng := rand.New(rand.NewSource(20261222))
	args := func(limit int) []any {
		return []any{limit, cooldown.String(), frac, githubSystemAccounts, HistoryFailureCooldown.String()}
	}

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
	// Only each world's rows: every contributor another test left behind is
	// soft-deleted here, and every statement skips deleted rows.
	mustTx(t, tx, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1`)
	// Every execution is planned for its own arguments and settings, so that
	// a plan made before an index was dropped or a path priced out is never
	// run in its place.
	mustTx(t, tx, `SET LOCAL plan_cache_mode = force_custom_plan`)

	// Half the rows are of an active class, as on a large fleet; the rest are
	// the quiet classes, the empty class, NULL, and two look-alikes that are
	// not active.
	classes := []*string{ptrOf("public-active"), ptrOf("public-active"), ptrOf("public-active"), ptrOf("public-active"),
		ptrOf("private-active"), ptrOf("private-active"),
		ptrOf("dormant"), ptrOf("dormant"), ptrOf("no-observable-activity"), ptrOf(""), nil, ptrOf("Public-Active"), ptrOf("active")}
	types := []*string{ptrOf("User"), ptrOf("User"), ptrOf("User"), ptrOf("User"), ptrOf("User"), ptrOf("User"), ptrOf("Mannequin"), ptrOf(""), nil,
		ptrOf("Bot"), ptrOf("Organization"), ptrOf("ProgrammaticAccessBot")}
	run := func(sql string, limit int, due map[string]string) []claimedRow {
		t.Helper()
		rows, err := tx.Query(ctx, sql, args(limit)...)
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (claimedRow, error) {
			var id string
			var login *string
			if err := r.Scan(&id, &login); err != nil {
				return claimedRow{}, err
			}
			d, ok := due[id]
			if !ok {
				return claimedRow{}, fmt.Errorf("the claim returned %s, which is not in this world", id)
			}
			return claimedRow{id, d}, nil
		})
		if err != nil {
			t.Fatalf("claim: %v", err)
		}
		return out
	}
	planOf := func(sql string) string {
		t.Helper()
		rows, err := tx.Query(ctx, `EXPLAIN `+sql, args(5)...)
		if err != nil {
			t.Fatalf("EXPLAIN: %v", err)
		}
		lines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatalf("EXPLAIN: %v", err)
		}
		return strings.Join(lines, "\n")
	}

	passes := []struct{ name, old, new string }{
		{"priority", oldHistoryClaimSQL(oldHistoryPriorityFilter), historyBackfillClaimSQL(historyPriorityFilter)},
		{"fallback", oldHistoryClaimSQL(oldHistoryFallbackFilter), historyBackfillClaimSQL(historyFallbackFilter)},
	}
	var compared, onActiveIndex int
	// nullClassWorlds counts the worlds in which the new fallback pass claimed
	// a contributor with a NULL class; nullClassClaimed counts those rows.
	var nullClassWorlds, nullClassClaimed int
	// saw counts, per pass, what the old statement's answers held.
	saw := map[string]*struct{ rows, never, dueTies, cuts int }{"priority": {}, "fallback": {}}
	for w := 0; w < worlds; w++ {
		mustTx(t, tx, `SAVEPOINT world`)
		n := 40 + rng.Intn(120)
		prefix := fmt.Sprintf("_avhw%03d_", w)
		var logins []string
		var ghLogins, ghTypes, rowClasses []*string
		var deleted, dueHours, failedHours []*int32
		for i := 0; i < n; i++ {
			login := fmt.Sprintf("%s%03d", prefix, i)
			logins = append(logins, login)
			ghLogin := &login
			switch rng.Intn(24) {
			case 0:
				ghLogin = ptrOf("")
			case 1:
				ghLogin = nil
			case 2:
				ghLogin = ptrOf(login + "[bot]")
			case 3:
				ghLogin = ptrOf(login + "-bot")
			case 4:
				ghLogin = ptrOf(login + "_robot7")
			case 5:
				ghLogin = ptrOf([]string{"Ghost", "web-flow", "ACTIONS-USER"}[rng.Intn(3)])
			}
			ghLogins = append(ghLogins, ghLogin)
			ghTypes = append(ghTypes, types[rng.Intn(len(types))])
			rowClasses = append(rowClasses, classes[rng.Intn(len(classes))])
			deleted = append(deleted, []*int32{ptrOf(int32(0)), ptrOf(int32(0)), ptrOf(int32(0)), ptrOf(int32(0)), ptrOf(int32(0)), ptrOf(int32(0)), nil, ptrOf(int32(1))}[rng.Intn(8)])
			var due *int32
			switch r := rng.Intn(10); {
			case r < 3: // never backfilled
			case r < 7: // due: one of a few values past the band, so ties are common
				due = ptrOf(int32(longest + 1 + rng.Intn(6)))
			case r < 8: // due, long ago
				due = ptrOf(int32(longest + 1 + rng.Intn(5000)))
			case r < 9: // the edge that is not yet due
				due = ptrOf(int32(shortest))
			default: // not due
				due = ptrOf(int32(rng.Intn(shortest)))
			}
			dueHours = append(dueHours, due)
			// A failure at exactly the failure cooldown still cools.
			failedHours = append(failedHours, []*int32{nil, nil, nil, nil, nil, nil, nil, ptrOf(int32(1)), ptrOf(int32(failure)), ptrOf(int32(failure + 1))}[rng.Intn(10)])
		}
		mustTx(t, tx, `
			INSERT INTO aveloxis_data.contributors
				(cntrb_id, cntrb_login, gh_login, gh_type, cntrb_deleted, gh_activity_class, gh_history_backfilled_at, gh_history_failed_at, data_collection_date)
			SELECT gen_random_uuid(), u.login, u.gh_login, u.gh_type, u.deleted, u.class,
			       NOW() - make_interval(hours => u.due_hours), NOW() - make_interval(hours => u.failed_hours), NOW()
			FROM unnest($1::text[], $2::text[], $3::text[], $4::smallint[], $5::text[], $6::int[], $7::int[])
			     AS u(login, gh_login, gh_type, deleted, class, due_hours, failed_hours)`,
			logins, ghLogins, ghTypes, deleted, rowClasses, dueHours, failedHours)
		due := map[string]string{}
		drows, err := tx.Query(ctx, `SELECT cntrb_id::text, COALESCE(gh_history_backfilled_at::text, '') FROM aveloxis_data.contributors WHERE left(cntrb_login, length($1)) = $1`, prefix)
		if err != nil {
			t.Fatal(err)
		}
		var id, d string
		if _, err := pgx.ForEachRow(drows, []any{&id, &d}, func() error { due[id] = d; return nil }); err != nil {
			t.Fatal(err)
		}
		if len(due) != n {
			t.Fatalf("world %d holds %d rows, seeded %d", w, len(due), n)
		}
		nullClass := map[string]bool{}
		nrows, err := tx.Query(ctx, `SELECT cntrb_id::text FROM aveloxis_data.contributors WHERE left(cntrb_login, length($1)) = $1 AND gh_activity_class IS NULL`, prefix)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pgx.ForEachRow(nrows, []any{&id}, func() error { nullClass[id] = true; return nil }); err != nil {
			t.Fatal(err)
		}

		// The old statement in the old world: no index of the active classes.
		mustTx(t, tx, `SAVEPOINT old_world`)
		mustTx(t, tx, `DROP INDEX aveloxis_data.`+historyActiveIndex)
		// The premise of the cut: as seeded, 0.30.3 claims no contributor
		// with a NULL class, in either pass.
		for _, p := range passes {
			for _, r := range run(p.old, n+50, due) {
				if nullClass[r.id] {
					t.Fatalf("world %d: the old statement's %s pass claimed %s, whose class is NULL; the comparison below assumes it claims none", w, p.name, r.id)
				}
			}
		}
		// The old statement's world for the comparison: a NULL class is the
		// empty class.
		mustTx(t, tx, `UPDATE aveloxis_data.contributors SET gh_activity_class = '' WHERE gh_activity_class IS NULL AND left(cntrb_login, length($1)) = $1`, prefix)
		whole := map[string][]claimedRow{}
		for _, p := range passes {
			whole[p.name] = run(p.old, n+50, due)
			seen := saw[p.name]
			seen.rows += len(whole[p.name])
			if len(whole[p.name]) > 0 && whole[p.name][0].due == "" {
				seen.never++
			}
			for i := 1; i < len(whole[p.name]); i++ {
				if a, b := whole[p.name][i-1].due, whole[p.name][i].due; a == b && a != "" {
					seen.dueTies++
					break
				}
			}
		}
		mustTx(t, tx, `ROLLBACK TO SAVEPOINT old_world`)
		mustTx(t, tx, `RELEASE SAVEPOINT old_world`)

		limits := []int{1, 2 + rng.Intn(8), 10 + rng.Intn(n), n + 50}
		compare := func(how string) {
			t.Helper()
			for _, p := range passes {
				for _, limit := range limits {
					if diff := claimAnswerDiffers(whole[p.name], run(p.new, limit, due), limit); diff != "" {
						t.Fatalf("world %d (%d rows), %s pass, limit %d, %s: %s", w, n, p.name, limit, how, diff)
					}
					compared++
					if old := whole[p.name]; limit < len(old) && old[limit-1].due == old[limit].due {
						saw[p.name].cuts++
					}
				}
			}
		}
		compare("the planner's choice")
		// The cut is seen: the fallback pass claims the NULL classes of this
		// world, and the priority pass none.
		claimedNull := 0
		for _, r := range run(passes[1].new, n+50, due) {
			if nullClass[r.id] {
				claimedNull++
			}
		}
		for _, r := range run(passes[0].new, n+50, due) {
			if nullClass[r.id] {
				t.Fatalf("world %d: the priority pass claimed %s, whose class is NULL", w, r.id)
			}
		}
		if claimedNull > 0 {
			nullClassWorlds++
			nullClassClaimed += claimedNull
		}
		// The priority pass on the active index, whatever the planner would
		// choose for a table this small.
		mustTx(t, tx, `SAVEPOINT forced`)
		mustTx(t, tx, `DROP INDEX aveloxis_data.`+historyEveryClassIndex)
		mustTx(t, tx, `SET LOCAL enable_seqscan = off`)
		mustTx(t, tx, `SET LOCAL enable_bitmapscan = off`)
		mustTx(t, tx, `SET LOCAL enable_sort = off`)
		// Both branches read the active index in its order: no other scan,
		// and no sort node over a scan the index could not order.
		if plan := planOf(passes[0].new); strings.Count(plan, "Index Scan using "+historyActiveIndex) == 2 &&
			!strings.Contains(plan, "Seq Scan") && !strings.Contains(plan, "Sort  (cost") {
			onActiveIndex++
		} else {
			t.Fatalf("world %d: the priority pass does not run on %s, in its order, with every other path priced out:\n%s", w, historyActiveIndex, plan)
		}
		compare("on the active index")
		mustTx(t, tx, `ROLLBACK TO SAVEPOINT forced`)
		mustTx(t, tx, `RELEASE SAVEPOINT forced`)
		mustTx(t, tx, `ROLLBACK TO SAVEPOINT world`)
		mustTx(t, tx, `RELEASE SAVEPOINT world`)
	}
	// The comparison saw what it claims to have seen: every world on the
	// active index, every answer compared, and in each pass, in at least half
	// the worlds, never-backfilled rows to claim, a tie between due rows, and
	// a limit that cut a tie.
	if want := worlds * len(passes) * 4 * 2; onActiveIndex != worlds || compared != want {
		t.Fatalf("%d of %d worlds ran the priority pass on the active index; %d answers compared, want %d", onActiveIndex, worlds, compared, want)
	}
	t.Logf("the fallback pass claimed %d contributors with a NULL class, in %d of %d worlds", nullClassClaimed, nullClassWorlds, worlds)
	if nullClassWorlds < worlds/2 {
		t.Errorf("only %d of %d worlds had a claimable contributor with a NULL class: too few to hold the claim to taking them", nullClassWorlds, worlds)
	}
	for _, p := range passes {
		seen := saw[p.name]
		t.Logf("%s pass: the old statement claimed %d rows in %d worlds; %d worlds with never-backfilled rows, %d with a tie between due rows; %d limits cut a tie",
			p.name, seen.rows, worlds, seen.never, seen.dueTies, seen.cuts)
		if seen.never < worlds/2 || seen.dueTies < worlds/2 || seen.cuts < worlds/2 {
			t.Errorf("%s pass: the worlds are too thin to tell two statements apart", p.name)
		}
	}
}

// ptrOf returns a pointer to v, for the nullable columns of a seeded row.
func ptrOf[T any](v T) *T { return &v }
