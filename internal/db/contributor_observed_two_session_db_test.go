// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/jackc/pgx/v5"
)

// The alias and replaced-login steps against another session
// (contributor_observed.go). Each test runs the REAL writers in sessions of
// their own and makes their order certain without a seam and without a
// sleep deciding it: a transaction the test holds keeps one row locked, so
// that a writer stops at a known statement; the test sees it waiting in
// pg_stat_activity, starts the other writer, sees that one waiting too, and
// only then lets go.
//
// A step waits for a lock no longer than the server's deadlock_timeout.
// Where the other session ends inside that time or after it is not the
// test's to decide, so where a step may end either way (its statement
// answered, or it was given up) both are accepted and the FINAL ROWS, which
// are the same either way, are asserted exactly.

// sessionStore is a store on ONE connection of its own with a log of its
// own: a writer's session, whose lock_timeout can be read before and after.
func sessionStore(t *testing.T, base *PostgresStore) (*PostgresStore, *bytes.Buffer) {
	t.Helper()
	s, _ := tracedStore(t, base)
	var buf bytes.Buffer
	s.logger = slog.New(slog.NewTextHandler(&lockedWriter{w: &buf}, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return s, &buf
}

// lockWaiters is how many sessions of this database wait for a lock in a
// statement that contains the text.
func lockWaiters(t *testing.T, store *PostgresStore, statementHas string) int {
	t.Helper()
	var n int
	if err := store.pool.QueryRow(context.Background(), `SELECT COUNT(*) FROM pg_stat_activity
		WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()
		  AND position($1 in query) > 0`, statementHas).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// twoSessionPatience bounds every wait of these tests for a state that a
// correct run reaches in milliseconds; reaching it late fails the test
// instead of hanging the suite.
const twoSessionPatience = 30 * time.Second

// awaitLockWaiters returns once want sessions wait for a lock in a statement
// that contains the text. It returns false when ended fires first (the
// writer returned without waiting); it fails the test after the patience.
func awaitLockWaiters(t *testing.T, store *PostgresStore, statementHas string, want int, ended <-chan struct{}) bool {
	t.Helper()
	deadline := time.Now().Add(twoSessionPatience)
	for lockWaiters(t, store, statementHas) < want {
		select {
		case <-ended:
			return false
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d sessions were not waiting in %q within %s", want, statementHas, twoSessionPatience)
		}
		time.Sleep(5 * time.Millisecond) // a poll of pg_stat_activity, not an order
	}
	return true
}

// holdRowUntilReleased is holdRow with a release the test calls.
func holdRowUntilReleased(t *testing.T, store *PostgresStore, selectForUpdate string, args ...any) (release func()) {
	t.Helper()
	ctx := context.Background()
	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	release = func() {
		if !released {
			released = true
			_ = held.Rollback(context.Background())
		}
	}
	t.Cleanup(release)
	tag, err := held.Exec(ctx, selectForUpdate, args...)
	if err != nil {
		t.Fatal(err)
	}
	if tag.RowsAffected() != 1 {
		t.Fatalf("%q locked %d rows, want the one row the test is about", selectForUpdate, tag.RowsAffected())
	}
	return release
}

// awaitResult takes a writer's result or fails the test after the patience.
func awaitResult[T any](t *testing.T, what string, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(twoSessionPatience):
		t.Fatalf("%s did not return within %s", what, twoSessionPatience)
	}
	var zero T
	return zero
}

// contributorRow is what a writer must leave complete whatever its steps did.
func contributorRow(t *testing.T, store *PostgresStore, id string) string {
	t.Helper()
	return pathsText(t, store, `SELECT cntrb_login || '|' || COALESCE(cntrb_email, '') || '|' || COALESCE(cntrb_company, '') || '|' || COALESCE(cntrb_deleted, 0)
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
}

// aliasesOnDeletedRows counts alias rows whose contributor is soft-deleted,
// among the given contributors.
func aliasesOnDeletedRows(t *testing.T, store *PostgresStore, ids ...string) int64 {
	t.Helper()
	return pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases a
		JOIN aveloxis_data.contributors c ON c.cntrb_id = a.cntrb_id
		WHERE a.cntrb_id = ANY($1::uuid[]) AND COALESCE(c.cntrb_deleted, 0) <> 0`, ids)
}

// withCompany is the fixture's observation carrying a company, which the
// batch fills on the row: the sign that the contributor write itself
// landed.
func withCompany(c model.Contributor, company string) model.Contributor {
	c.Company = company
	return c
}

// (a) One address, new for both, observed for two contributors at once.
// Exactly one of them gets the alias; the other's step either sees the
// first one's row and leaves it (reported once, with both ids) or is given
// up for its lock (reported once); neither batch fails, both contributors
// are written, and both sessions keep their lock_timeout.
func TestOneAddressObservedForTwoContributorsAtOnceBecomesOnesAlias(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	first := newCountFixture(t, store, "two-a-1first")
	gate := newCountFixture(t, store, "two-a-2gate")
	second := newCountFixture(t, store, "two-a-3second")
	addr := first.login + "-shared@example.org"
	sa, logsA := sessionStore(t, store)
	sb, logsB := sessionStore(t, store)
	beforeA, beforeB := lockTimeoutOf(t, sa.pool), lockTimeoutOf(t, sb.pool)

	// The first batch writes `first` and its alias, then stops at `gate`,
	// whose row the test holds: its alias is written and not committed.
	release := holdRowUntilReleased(t, store, `SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid FOR UPDATE`, gate.id)
	doneA, doneB := make(chan error, 1), make(chan error, 1)
	endedA, endedB := make(chan struct{}), make(chan struct{})
	go func() {
		doneA <- sa.UpsertContributorBatch(ctx, []model.Contributor{withCompany(first.observed(addr), "first co"), gate.observed("")})
		close(endedA)
	}()
	if !awaitLockWaiters(t, store, "INSERT INTO aveloxis_data.contributors", 1, endedA) {
		t.Fatalf("the first batch returned (%v) before it met the held row: the order was not made", <-doneA)
	}
	// The second batch observes the same address for `second`.
	go func() {
		doneB <- sb.UpsertContributorBatch(ctx, []model.Contributor{withCompany(second.observed(addr), "second co")})
		close(endedB)
	}()
	waited := awaitLockWaiters(t, store, "INSERT INTO aveloxis_data.contributors_aliases", 1, endedB)
	release()
	if err := awaitResult(t, "the first batch", doneA); err != nil {
		t.Errorf("the first batch failed: %v", err)
	}
	if err := awaitResult(t, "the second batch", doneB); err != nil {
		t.Errorf("the second batch failed: %v", err)
	}

	if got := aliasesUnder(t, store, first.login); got != addr+">"+first.id {
		t.Errorf("aliases: %q, want the address for the first contributor and for nobody else", got)
	}
	for id, want := range map[string]string{
		first.id:  first.login + "|" + first.own + "|first co|0",
		second.id: second.login + "|" + second.own + "|second co|0",
	} {
		if got := contributorRow(t, store, id); got != want {
			t.Errorf("contributor row %q, want %q: the batch's own write must be complete", got, want)
		}
	}
	if w := notKeptWarnings(logsA); len(w) != 0 {
		t.Errorf("the batch that got the alias reported: %v", w)
	}
	w := notKeptWarnings(logsB)
	left := len(w) == 1 && strings.Contains(w[0], "addresses_left_with_another_contributor=1") &&
		strings.Contains(w[0], "first_left_observed_for="+second.id) && strings.Contains(w[0], "first_left_held_by="+first.id)
	givenUp := len(w) == 1 && strings.Contains(w[0], "steps_skipped_lock_not_free=1") && strings.Contains(w[0], "addresses_left_with_another_contributor=0")
	if !left && !givenUp {
		t.Errorf("the other batch (its step waited: %v) must report once: the address left with the first contributor, both ids given, or its step given up for the lock. It logged:\n%s", waited, strings.Join(w, "\n"))
	}
	if strings.Contains(logsA.String()+logsB.String(), "steps_failed=1") {
		t.Errorf("a step FAILED (a deadlock or another error reached it):\n%s\n%s", logsA.String(), logsB.String())
	}
	if a, b := lockTimeoutOf(t, sa.pool), lockTimeoutOf(t, sb.pool); a != beforeA || b != beforeB {
		t.Errorf("session lock_timeout after the batches: %s and %s, were %s and %s", a, b, beforeA, beforeB)
	}
}

// A step whose lock does not come free inside the bound is given up, is
// counted and reported once, and the batch (or the resolution) it rides on
// is complete: the rival here never commits while the writers run.
func TestAStepThatCannotHaveItsLockIsGivenUpAndItsWriterIsComplete(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	f := newCountFixture(t, store, "two-skip-1")
	after := newCountFixture(t, store, "two-skip-2after")
	holder := newCountFixture(t, store, "two-skip-holder")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET node_id = 'N' WHERE cntrb_id = $1::uuid`, f.id)
	addr := f.login + "-contested@example.org"
	s, logs := sessionStore(t, store)
	before := lockTimeoutOf(t, s.pool)

	rival, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rival.Rollback(context.Background()) })
	if _, err := rival.Exec(ctx, `INSERT INTO aveloxis_data.contributors_aliases (cntrb_id, canonical_email, alias_email) VALUES ($1::uuid, $2, $2)`, holder.id, addr); err != nil {
		t.Fatal(err)
	}

	if err := s.UpsertContributorBatch(ctx, []model.Contributor{withCompany(f.observed(addr), "its co"), withCompany(after.observed(""), "next co")}); err != nil {
		t.Fatalf("a batch whose alias step could not have its lock failed: %v", err)
	}
	for id, want := range map[string]string{
		f.id:     f.login + "|" + f.own + "|its co|0",
		after.id: after.login + "|" + after.own + "|next co|0",
	} {
		if got := contributorRow(t, store, id); got != want {
			t.Errorf("contributor row %q, want %q: the contributor and the one after it must be written", got, want)
		}
	}
	w := notKeptWarnings(logs)
	if len(w) != 1 || !strings.Contains(w[0], "steps_skipped_lock_not_free=1") || !strings.Contains(w[0], "steps_failed=0") {
		t.Errorf("want one warning, for one step given up:\n%s", strings.Join(w, "\n"))
	}
	if got := lockTimeoutOf(t, s.pool); got != before {
		t.Errorf("the session's lock_timeout after the batch is %s, was %s", got, before)
	}

	// The resolver, against the same rival: it answers, and says so once.
	logs.Reset()
	got, err := NewContributorResolver(s).Resolve(ctx, 1, f.uid, f.login, "", addr, "", "", "N", "User")
	if err != nil || got != f.id {
		t.Errorf("Resolve = (%q, %v), want (%s, nil): a step that is given up never fails the resolution", got, err, f.id)
	}
	if w := notKeptWarnings(logs); len(w) != 1 || !strings.Contains(w[0], "steps_skipped_lock_not_free=1") {
		t.Errorf("want one warning from the resolver, for one step given up:\n%s", strings.Join(w, "\n"))
	}
	if got := lockTimeoutOf(t, s.pool); got != before {
		t.Errorf("the session's lock_timeout after the resolution is %s, was %s", got, before)
	}
	if err := rival.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if got := aliasesUnder(t, store, f.login); got != "" {
		t.Errorf("aliases after the rival went away: %q, want none (nothing was written by the steps given up)", got)
	}
}

// retriedADeadlock: the store's batch was a deadlock's victim and was run
// again (withRetry says so).
func retriedADeadlock(logs *bytes.Buffer) bool {
	return strings.Contains(logs.String(), "deadlock or serialization failure, retrying the transaction")
}

// (b) Two batches that touch the same two contributors in OPPOSITE order
// (each observes them under renamed logins that sort the other way round),
// each stopped after its first one until the other has written its own
// first: a real lock cycle on the two contributor rows, with each batch's
// alias for its first contributor written and not committed. PostgreSQL
// ends the cycle; the victim is run again by the batch's own retry; both
// complete, and the contributor rows, the aliases and the login history
// are complete and the same whichever was the victim.
func TestTwoBatchesOverTheSameContributorsInOppositeOrderBothComplete(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	c1 := newCountFixture(t, store, "two-b-m1")
	c2 := newCountFixture(t, store, "two-b-m2")
	gateA := newCountFixture(t, store, "two-b-gate-a")
	gateB := newCountFixture(t, store, "two-b-gate-b")
	addr1, addr2 := c1.login+"-later@example.org", c2.login+"-later@example.org"
	sa, logsA := sessionStore(t, store)
	sb, logsB := sessionStore(t, store)
	beforeA, beforeB := lockTimeoutOf(t, sa.pool), lockTimeoutOf(t, sb.pool)
	// The logins each batch observes them under: a rename, so that the
	// batch's order (by login) is the test's to choose.
	base := pathsTag("two-b")
	renamed := func(f countFixture, login, addr string) model.Contributor {
		return model.Contributor{Login: login, Email: addr, Identities: []model.ContributorIdentity{{
			Platform: model.PlatformGitHub, UserID: f.uid, Login: login, Email: addr}}}
	}
	a1, aGate, a3 := base+"-a-1", base+"-a-2", base+"-a-3" // batch A: c1, its gate, c2
	b1, bGate, b3 := base+"-b-1", base+"-b-2", base+"-b-3" // batch B: c2, its gate, c1

	releaseA := holdRowUntilReleased(t, store, `SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid FOR UPDATE`, gateA.id)
	releaseB := holdRowUntilReleased(t, store, `SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid FOR UPDATE`, gateB.id)
	doneA, doneB := make(chan error, 1), make(chan error, 1)
	endedA, endedB := make(chan struct{}), make(chan struct{})
	go func() {
		doneA <- sa.UpsertContributorBatch(ctx, []model.Contributor{renamed(c1, a1, addr1), renamed(gateA, aGate, ""), renamed(c2, a3, addr2)})
		close(endedA)
	}()
	// A has written c1 (and its alias) and waits at its gate.
	if !awaitLockWaiters(t, store, "UPDATE aveloxis_data.contributors", 1, endedA) {
		t.Fatalf("batch A returned (%v) before it met its gate", <-doneA)
	}
	go func() {
		doneB <- sb.UpsertContributorBatch(ctx, []model.Contributor{renamed(c2, b1, addr2), renamed(gateB, bGate, ""), renamed(c1, b3, addr1)})
		close(endedB)
	}()
	// B has written c2 (and its alias) and waits at its gate.
	if !awaitLockWaiters(t, store, "UPDATE aveloxis_data.contributors", 2, endedB) {
		t.Fatalf("batch B returned (%v) before it met its gate", <-doneB)
	}
	// Each now goes on to the contributor the other holds.
	releaseA()
	releaseB()
	if err := awaitResult(t, "batch A", doneA); err != nil {
		t.Errorf("batch A failed: %v", err)
	}
	if err := awaitResult(t, "batch B", doneB); err != nil {
		t.Errorf("batch B failed: %v", err)
	}
	if a, b := retriedADeadlock(logsA), retriedADeadlock(logsB); a == b {
		t.Errorf("batch A retried a deadlock: %v, batch B: %v; want exactly one victim, or the lock cycle this test is about was not made", a, b)
	}

	for _, c := range []struct {
		f            countFixture
		addr, la, lb string
	}{{c1, addr1, a1, b3}, {c2, addr2, a3, b1}} {
		if got, want := contributorRow(t, store, c.f.id), c.f.login+"|"+c.f.own+"||0"; got != want {
			t.Errorf("contributor row %q, want %q", got, want)
		}
		if got := aliasesUnder(t, store, c.f.login); got != c.addr+">"+c.f.id {
			t.Errorf("aliases %q, want the later address for its contributor, once", got)
		}
		ghLogin := pathsText(t, store, `SELECT gh_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, c.f.id)
		identLogin := pathsText(t, store, `SELECT login FROM aveloxis_data.contributor_identities WHERE platform_id = 1 AND platform_user_id = $1`, c.f.uid)
		if (ghLogin != c.la && ghLogin != c.lb) || identLogin != ghLogin {
			t.Errorf("gh_login %q and the identity's login %q: want both the login of the batch that wrote last (%q or %q)", ghLogin, identLogin, c.la, c.lb)
		}
		// Every login either batch observed, and the stored one, once each.
		// (In login order: the renamed logins sort before the fixture's.)
		want := "1:" + c.la + ":" + LoginSourceRenameRecovery + " 1:" + c.lb + ":" + LoginSourceRenameRecovery + " 1:" + c.f.login + ":observation"
		if got := historyOf(t, store, c.f.id); got != want {
			t.Errorf("history %q, want %q", got, want)
		}
	}
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_login LIKE $1 || '%'`, base); n != 0 {
		t.Errorf("%d contributor rows were made under the renamed logins, want none", n)
	}
	if w := append(notKeptWarnings(logsA), notKeptWarnings(logsB)...); len(w) != 0 {
		t.Errorf("the batches reported something not kept: %v", w)
	}
	if a, b := lockTimeoutOf(t, sa.pool), lockTimeoutOf(t, sb.pool); a != beforeA || b != beforeB {
		t.Errorf("session lock_timeout after the batches: %s and %s, were %s and %s", a, b, beforeA, beforeB)
	}
}

// (b) A lock cycle that runs THROUGH the alias step: one batch has written
// an alias for an address (not committed) and waits for a contributor row
// the other batch holds; the other batch's alias step then wants that same
// address. One of them yields: the step gives up inside its bound (its
// batch goes on and commits), or PostgreSQL makes the batch that waits for
// the contributor row the victim and its own retry runs it again. Neither
// batch fails, both contributors are written, and the address is the alias
// of exactly one of them.
func TestALockCycleThroughTheAliasStepEndsWithBothBatchesComplete(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	first := newCountFixture(t, store, "two-x-1first")   // only in batch B, before `shared`
	shared := newCountFixture(t, store, "two-x-2shared") // in both batches
	addr := shared.login + "-contested@example.org"
	sa, logsA := sessionStore(t, store)
	sb, logsB := sessionStore(t, store)
	beforeA, beforeB := lockTimeoutOf(t, sa.pool), lockTimeoutOf(t, sb.pool)

	// Batch A writes `shared`'s row and stops at its identity row, which
	// the test holds: it has the contributor's row and has not reached its
	// alias step.
	release := holdRowUntilReleased(t, store, `SELECT 1 FROM aveloxis_data.contributor_identities WHERE platform_id = 1 AND platform_user_id = $1 FOR UPDATE`, shared.uid)
	doneA, doneB := make(chan error, 1), make(chan error, 1)
	endedA, endedB := make(chan struct{}), make(chan struct{})
	go func() {
		doneA <- sa.UpsertContributorBatch(ctx, []model.Contributor{withCompany(shared.observed(addr), "shared co")})
		close(endedA)
	}()
	if !awaitLockWaiters(t, store, "INSERT INTO aveloxis_data.contributor_identities", 1, endedA) {
		t.Fatalf("batch A returned (%v) before it met the held identity row", <-doneA)
	}
	// Batch B writes `first` with the same address as its alias, then
	// waits for `shared`'s row, which A holds.
	go func() {
		doneB <- sb.UpsertContributorBatch(ctx, []model.Contributor{withCompany(first.observed(addr), "first co"), shared.observed("")})
		close(endedB)
	}()
	if !awaitLockWaiters(t, store, "INSERT INTO aveloxis_data.contributors", 1, endedB) {
		t.Fatalf("batch B returned (%v) before it met the row batch A holds", <-doneB)
	}
	// A goes on to its alias step, which wants the address B has written.
	release()
	if err := awaitResult(t, "batch A", doneA); err != nil {
		t.Errorf("batch A failed: %v", err)
	}
	if err := awaitResult(t, "batch B", doneB); err != nil {
		t.Errorf("batch B failed: %v", err)
	}

	for id, want := range map[string]string{
		first.id:  first.login + "|" + first.own + "|first co|0",
		shared.id: shared.login + "|" + shared.own + "|shared co|0",
	} {
		if got := contributorRow(t, store, id); got != want {
			t.Errorf("contributor row %q, want %q: the batch's own write must be complete", got, want)
		}
	}
	got := aliasesUnder(t, store, shared.login)
	if got != addr+">"+shared.id && got != addr+">"+first.id {
		t.Errorf("aliases %q, want the address once, for one of the two contributors", got)
	}
	// How the cycle ended: A's step yielded (given up or failed, reported
	// once by A), or B was the victim and ran again (and then found the
	// address held, reported once by B).
	wa, wb := notKeptWarnings(logsA), notKeptWarnings(logsB)
	stepYielded := len(wa) == 1 && (strings.Contains(wa[0], "steps_skipped_lock_not_free=1") || strings.Contains(wa[0], "steps_failed=1")) && len(wb) == 0 && got == addr+">"+first.id
	victimRetried := retriedADeadlock(logsB) && len(wa) == 0 && len(wb) == 1 && strings.Contains(wb[0], "addresses_left_with_another_contributor=1") && got == addr+">"+shared.id
	if !stepYielded && !victimRetried {
		t.Errorf("the cycle ended in neither of the two ways:\n A: %s\n B: %s\n aliases: %s\n B retried a deadlock: %v", strings.Join(wa, " | "), strings.Join(wb, " | "), got, retriedADeadlock(logsB))
	}
	if retriedADeadlock(logsA) {
		t.Errorf("batch A was run again: a deadlock in its alias step escaped to the batch's retry")
	}
	if a, b := lockTimeoutOf(t, sa.pool), lockTimeoutOf(t, sb.pool); a != beforeA || b != beforeB {
		t.Errorf("session lock_timeout after the batches: %s and %s, were %s and %s", a, b, beforeA, beforeB)
	}
}

// mergeFixture is a pair the merge of duplicate rows consolidates: a loser
// row that holds the identity row of a GitLab user, and the winner it is
// merged into. The loser is the row at that GitLab user's deterministic
// id: a row with any other id keeps no observed address, and these tests
// are about an address that IS kept while a merge moves the identity row.
type mergeFixture struct {
	winner       countFixture
	loserID      string
	loserLogin   string
	loserOwn     string
	gitlabUserID int64
	pair         CntrbIDCollision
}

func newMergeFixture(t *testing.T, store *PostgresStore, what string) mergeFixture {
	t.Helper()
	ctx := context.Background()
	m := mergeFixture{winner: newCountFixture(t, store, what+"-winner"), loserLogin: pathsTag(what + "-loser"), gitlabUserID: pathsUserID()}
	m.loserOwn = m.loserLogin + "-own@example.org"
	t.Cleanup(func() { removeCountRows(store, m.loserLogin) })
	m.loserID = PlatformUUID(int(model.PlatformGitLab), m.gitlabUserID).String()
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted)
		VALUES ($1::uuid, $2, $3, 0)`, m.loserID, m.loserLogin, m.loserOwn)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, node_id) VALUES ($1::uuid, 2, $2, $3, 'N')`, m.loserID, m.gitlabUserID, m.loserLogin)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_login_history (cntrb_id, platform_id, login, source) VALUES ($1::uuid, 2, $2, 'observation')`, m.loserID, m.loserLogin)
	m.pair = CntrbIDCollision{LoserID: m.loserID, LoserLogin: m.loserLogin, WinnerID: m.winner.id, WinnerLogin: m.winner.login, PlatformID: 2, PlatformUserID: m.gitlabUserID}
	return m
}

// (c) A batch against a concurrent merge of one of its contributors, the
// batch first: its alias is written for the contributor while it is live,
// the merge waits for the batch, and then takes the alias to the winner
// with the loser's others. No alias is left on the soft-deleted row.
func TestABatchsAliasFollowsAContributorMergedRightAfterIt(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	m := newMergeFixture(t, store, "two-c-batch")
	gate := newCountFixture(t, store, "zz-two-c-gate") // sorts after the loser's login
	addr := m.loserLogin + "-later@example.org"
	s, logs := sessionStore(t, store)
	before := lockTimeoutOf(t, s.pool)
	observed := model.Contributor{Login: m.loserLogin, Email: addr, Company: "its co", Identities: []model.ContributorIdentity{{
		Platform: model.PlatformGitLab, UserID: m.gitlabUserID, Login: m.loserLogin, Email: addr}}}
	if gate.login < m.loserLogin {
		t.Fatalf("the gate (%s) sorts before the loser (%s): the batch would stop before it wrote the loser", gate.login, m.loserLogin)
	}

	release := holdRowUntilReleased(t, store, `SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid FOR UPDATE`, gate.id)
	doneBatch, doneMerge := make(chan error, 1), make(chan error, 1)
	endedBatch, endedMerge := make(chan struct{}), make(chan struct{})
	go func() {
		doneBatch <- s.UpsertContributorBatch(ctx, []model.Contributor{observed, gate.observed("")})
		close(endedBatch)
	}()
	if !awaitLockWaiters(t, store, "INSERT INTO aveloxis_data.contributors", 1, endedBatch) {
		t.Fatalf("the batch returned (%v) before it met the held row", <-doneBatch)
	}
	go func() {
		doneMerge <- mergeOnePair(ctx, store, m.pair)
		close(endedMerge)
	}()
	// The merge's first statement moves the loser's identity rows, which
	// the batch has written: it waits for the batch.
	if !awaitLockWaiters(t, store, "UPDATE aveloxis_data.contributor_identities", 1, endedMerge) {
		t.Fatalf("the merge returned (%v) before it met the batch's identity row", <-doneMerge)
	}
	release()
	if err := awaitResult(t, "the batch", doneBatch); err != nil {
		t.Errorf("the batch failed: %v", err)
	}
	if err := awaitResult(t, "the merge", doneMerge); err != nil {
		t.Errorf("the merge failed: %v", err)
	}

	if got, want := contributorRow(t, store, m.loserID), m.loserLogin+"|"+m.loserOwn+"|its co|1"; got != want {
		t.Errorf("the loser's row %q, want %q (written by the batch, then soft-deleted by the merge)", got, want)
	}
	if n := aliasesOnDeletedRows(t, store, m.loserID, m.winner.id); n != 0 {
		t.Errorf("%d alias rows are on a soft-deleted contributor", n)
	}
	if got, want := aliasesUnder(t, store, m.loserLogin), addr+">"+m.winner.id+" "+m.loserOwn+">"+m.winner.id; got != want {
		t.Errorf("aliases %q, want %q: the observed address and the loser's own, both with the winner", got, want)
	}
	if w := notKeptWarnings(logs); len(w) != 0 {
		t.Errorf("the batch reported: %v", w)
	}
	if got := lockTimeoutOf(t, s.pool); got != before {
		t.Errorf("the session's lock_timeout after the batch is %s, was %s", got, before)
	}
}

// (c) The merge first: it has moved the loser's identity row and its
// aliases and is about to soft-delete the loser when an observation of the
// loser's forge user arrives with a new address. The read that precedes the
// step still sees the loser as that forge user's contributor. The step's
// statement waits for the identity row the merge moved, reads it again
// once the merge has committed, and writes nothing: no alias is made for
// the row that is now soft-deleted, and the resolution answers.
func TestNoAliasIsWrittenForAContributorAMergeIsTakingAway(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	m := newMergeFixture(t, store, "two-c-merge")
	addr := m.loserLogin + "-later@example.org"
	s, logs := sessionStore(t, store)
	before := lockTimeoutOf(t, s.pool)

	// The merge runs to its last statement and stops there: the loser's
	// row is held.
	release := holdRowUntilReleased(t, store, `SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid FOR UPDATE`, m.loserID)
	doneMerge := make(chan error, 1)
	endedMerge, endedResolve := make(chan struct{}), make(chan struct{})
	go func() {
		doneMerge <- mergeOnePair(ctx, store, m.pair)
		close(endedMerge)
	}()
	if !awaitLockWaiters(t, store, "SET cntrb_deleted = 1", 1, endedMerge) {
		t.Fatalf("the merge returned (%v) before it met the held row", <-doneMerge)
	}
	type resolved struct {
		id  string
		err error
	}
	doneResolve := make(chan resolved, 1)
	go func() {
		id, err := NewContributorResolver(s).Resolve(ctx, 2, m.gitlabUserID, m.loserLogin, "", addr, "", "", "N", "User")
		doneResolve <- resolved{id, err}
		close(endedResolve)
	}()
	waited := awaitLockWaiters(t, store, "INSERT INTO aveloxis_data.contributors_aliases", 1, endedResolve)
	release()
	if err := awaitResult(t, "the merge", doneMerge); err != nil {
		t.Errorf("the merge failed: %v", err)
	}
	got := awaitResult(t, "the resolution", doneResolve)
	if got.err != nil || got.id != m.loserID {
		t.Errorf("Resolve = (%q, %v), want the contributor its read found (%s) and no error", got.id, got.err, m.loserID)
	}
	if !waited {
		t.Errorf("the alias statement did not wait for the identity row the merge had moved: it decided on a row another session was changing")
	}
	if d := r6Deleted(t, store, m.loserID); d != 1 {
		t.Fatalf("the loser's cntrb_deleted is %d: the merge did not complete and the test shows nothing", d)
	}
	if n := aliasesOnDeletedRows(t, store, m.loserID, m.winner.id); n != 0 {
		t.Errorf("%d alias rows are on a soft-deleted contributor", n)
	}
	if got, want := aliasesUnder(t, store, m.loserLogin), m.loserOwn+">"+m.winner.id; got != want {
		t.Errorf("aliases %q, want %q: the merge's own alias and nothing from the observation", got, want)
	}
	// Either the statement answered (nothing written, nothing to report) or
	// it was given up for the lock (reported once). Never a failure.
	w := notKeptWarnings(logs)
	if len(w) > 1 || (len(w) == 1 && !strings.Contains(w[0], "steps_skipped_lock_not_free=1")) || strings.Contains(logs.String(), "steps_failed=1") {
		t.Errorf("the resolver reported:\n%s", strings.Join(w, "\n"))
	}
	if got := lockTimeoutOf(t, s.pool); got != before {
		t.Errorf("the session's lock_timeout after the resolution is %s, was %s", got, before)
	}
}

// (d) The replaced-login step against a concurrent observation of the same
// identity: another session has recorded the same replaced login and not
// committed. The batch's step waits for that row inside its bound; the
// history ends with the login once, the batch is complete, and nothing
// fails.
func TestTheReplacedLoginStepAgainstAConcurrentObservationOfTheSameIdentity(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	f := newCountFixture(t, store, "two-d")
	old := f.login + "-unrecorded"
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET login = $2 WHERE cntrb_id = $1::uuid`, f.id, old)
	s, logs := sessionStore(t, store)
	before := lockTimeoutOf(t, s.pool)

	// The other observation: its replaced-login step has run, its
	// transaction is open.
	other, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	committed := false
	t.Cleanup(func() {
		if !committed {
			_ = other.Rollback(context.Background())
		}
	})
	otherObs := observation{platform: int16(model.PlatformGitHub), userID: f.uid, login: f.login + "-elsewhere"}
	stepErr, fatal := boundedStepInTx(ctx, other, func() error {
		n, err := keepReplacedLogins(ctx, other, otherObs, []string{old})
		if err == nil && n != 1 {
			t.Errorf("the other observation's step wrote %d rows, want 1", n)
		}
		return err
	})
	if stepErr != nil || fatal != nil {
		t.Fatalf("the other observation's step: %v / %v", stepErr, fatal)
	}

	done := make(chan error, 1)
	ended := make(chan struct{})
	go func() {
		done <- s.UpsertContributorBatch(ctx, []model.Contributor{withCompany(f.observed(f.own), "its co")})
		close(ended)
	}()
	waited := awaitLockWaiters(t, store, "SELECT DISTINCT i.cntrb_id, i.platform_id, r.login", 1, ended)
	if err := other.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	committed = true
	if err := awaitResult(t, "the batch", done); err != nil {
		t.Errorf("the batch failed: %v", err)
	}
	if !waited {
		t.Errorf("the batch's replaced-login step did not meet the other session's row")
	}
	if got, want := contributorRow(t, store, f.id), f.login+"|"+f.own+"|its co|0"; got != want {
		t.Errorf("contributor row %q, want %q", got, want)
	}
	if got := pathsText(t, store, `SELECT login FROM aveloxis_data.contributor_identities WHERE platform_id = 1 AND platform_user_id = $1`, f.uid); got != f.login {
		t.Errorf("the identity's login is %q, want the one the batch observed, %q", got, f.login)
	}
	want := "1:" + f.login + ":observation 1:" + old + ":" + LoginSourceReplaced
	if got := historyOf(t, store, f.id); got != want {
		t.Errorf("history %q, want %q: the replaced login once", got, want)
	}
	w := notKeptWarnings(logs)
	if len(w) > 1 || (len(w) == 1 && !strings.Contains(w[0], "steps_skipped_lock_not_free=1")) || strings.Contains(logs.String(), "steps_failed=1") {
		t.Errorf("the batch reported:\n%s", strings.Join(w, "\n"))
	}
	if got := lockTimeoutOf(t, s.pool); got != before {
		t.Errorf("the session's lock_timeout after the batch is %s, was %s", got, before)
	}
}

// The transaction interface the two-session helpers take is the one the
// steps take.
var _ pgSession = pgx.Tx(nil)
