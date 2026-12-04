// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// A login match is never an identification (contributor_observed.go,
// forge_user.go). Before the login rules an identity row was made for
// whichever contributor a LOGIN reached (the batch's INSERT landed on the
// stored row of that login, and the resolver's lookup by cntrb_login did the
// same), and these tests held that such a row kept no address and no
// replaced login of the other forge user. Since the rules the other forge
// user is not attached to the row at all: it gets its own row. The tests are
// kept, with that as what they expect, and still hold what they were
// written for: nothing of the other forge user becomes the row's.

// A contributor (GitHub user A, login L) is stored. ANOTHER forge user (a
// recycled GitHub login, or the same username on GitLab with another
// address) is observed twice under L with its own user id and its own
// address. It gets its own row; the stored row gets no identity row and no
// alias of it; and the two observations cost one statement more than a
// known contributor, once (the insert of the own row).
func TestALoginCollisionInTheBatchKeepsNoAddressOfTheOtherForgeUser(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, sent := tracedStore(t, store)
	logs := observedLogs(traced)
	firstSeen := strings.Replace(batchOfOneKnown, "insert contributor,", "insert contributor, insert contributor,", 1)
	for _, platform := range []model.Platform{model.PlatformGitHub, model.PlatformGitLab} {
		f := newCountFixture(t, store, "coll-batch")
		before := everythingOf(t, store, f.id)
		other := pathsUserID()
		own := detID(int16(platform), other)
		removeContributors(t, store, own)
		addr := f.login + "-stranger@example.org"
		c := model.Contributor{Login: f.login, Email: addr, Identities: []model.ContributorIdentity{{
			Platform: platform, UserID: other, Login: f.login, Email: addr}}}
		for observation, want := range []string{firstSeen, batchOfOneRenamed} {
			sent.take()
			if err := traced.UpsertContributorBatch(ctx, []model.Contributor{c}); err != nil {
				t.Fatal(err)
			}
			if got := strings.Join(sent.take(), ", "); got != want {
				t.Errorf("platform %d, observation %d of another forge user under a stored login sent\n  %s\nwant\n  %s", platform, observation+1, got, want)
			}
		}
		if got := ownerOf(t, store, platform, other); got != own {
			t.Errorf("platform %d: the other forge user's identity row belongs to %q, want its own row, %s (the row its login reached is %s)", platform, got, own, f.id)
		}
		mustBeUntouched(t, store, "the row the login reached", f.id, before)
		if got := aliasesUnder(t, store, f.login); got != "" {
			t.Errorf("platform %d: forge user %d (not the row's own, %d) was observed under the row's LOGIN and an alias was written: %s", platform, other, f.uid, got)
		}
	}
	if w := notKeptWarnings(logs); len(w) != 0 {
		t.Errorf("an address that is not this contributor's to keep is no problem to report: %v", w)
	}
}

// The same through the resolver: a GitLab user with another address under a
// GitHub contributor's login resolves to its own row, on the first run and
// on the next, which finds its identity row by number.
func TestALoginCollisionInTheResolverKeepsNoAddressOfTheOtherForgeUser(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, sent := tracedStore(t, store)
	f := newCountFixture(t, store, "coll-res")
	before := everythingOf(t, store, f.id)
	gl := pathsUserID()
	own := detID(int16(model.PlatformGitLab), gl)
	removeContributors(t, store, own)
	addr := f.login + "-stranger@example.org"
	for run, want := range []string{"select, select, begin, select, insert identity, rollback, begin, insert contributor, insert identity, commit", "select"} {
		sent.take()
		id, err := NewContributorResolver(traced).Resolve(ctx, int16(model.PlatformGitLab), gl, f.login, "", addr, "", "", "N", "User")
		if err != nil {
			t.Fatal(err)
		}
		if id != own {
			t.Errorf("run %d resolved to %s, want the GitLab user's own row, %s (the row of that login is %s)", run+1, id, own, f.id)
		}
		if got := strings.Join(sent.take(), ", "); got != want {
			t.Errorf("run %d sent %q, want %q", run+1, got, want)
		}
	}
	mustBeUntouched(t, store, "the GitHub contributor of that login", f.id, before)
	if got := aliasesUnder(t, store, f.login); got != "" {
		t.Errorf("a GitLab user was resolved under a GitHub contributor's login and an alias was written: %s", got)
	}
}

// The replaced-login step has the same root. A GitLab user with NO address
// under a GitHub contributor's login is still adopted (rule 2: one handle
// on both forges, nothing to tell them apart), so its identity row is on the
// GitHub contributor's row, which is not at the GitLab user's derived id:
// the login stored on that identity row is not a login the contributor had.
// Nothing is sent for it and no history row is written.
func TestALoginCollisionKeepsNoReplacedLoginOfTheOtherForgeUser(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, sent := tracedStore(t, store)
	f := newCountFixture(t, store, "coll-login")
	gl := pathsUserID()
	// The resolver links the GitLab user to the row by its login and
	// records no login history.
	if id, err := NewContributorResolver(store).Resolve(ctx, int16(model.PlatformGitLab), gl, f.login, "", "", "", "", "N", "User"); err != nil || id != f.id {
		t.Fatalf("Resolve = (%q, %v), want the row of that login, %s", id, err, f.id)
	}
	// The batch then observes that GitLab user under another login.
	c := model.Contributor{Login: f.login, Identities: []model.ContributorIdentity{{
		Platform: model.PlatformGitLab, UserID: gl, Login: f.login + "-now"}}}
	sent.take()
	if err := traced.UpsertContributorBatch(ctx, []model.Contributor{c}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(sent.take(), ", "); got != batchOfOneKnown {
		t.Errorf("another forge user under a stored login, with a login that changed, sent\n  %s\nwant what the release before sent\n  %s", got, batchOfOneKnown)
	}
	if got := historyOf(t, store, f.id); strings.Contains(got, ":"+LoginSourceReplaced) {
		t.Errorf("the login of another forge user was recorded as one this contributor had: %s", got)
	}
}

// The statements' own refusal, without a report in front of them: the
// identity row of the forge user id points at the contributor (a login
// match made it), every other check passes, and the contributor is not
// the row at that forge user's deterministic id.
func TestTheStepsRefuseAContributorALoginMatchLinkedToTheForgeUser(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gh, gl := int16(model.PlatformGitHub), int16(model.PlatformGitLab)
	for _, platform := range []int16{gh, gl} {
		f := newCountFixture(t, store, "coll-stmt")
		other := pathsUserID()
		stored := f.login + "-stored"
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login)
			VALUES ($1::uuid, $2, $3, $4)`, f.id, platform, other, stored)
		addr := f.login + "-stranger@example.org"
		o := observation{platform: platform, userID: other, login: f.login, address: addr}

		if outcome, holder := runAliasStep(t, store, f.id, o); outcome != aliasUnchanged || holder != "" {
			t.Errorf("platform %d: the alias step answered (%d, %q) for a contributor a login match linked, want nothing", platform, outcome, holder)
		}
		// A soft-deleted holder's row is not moved to it either.
		dead := newCountFixture(t, store, "coll-stmt-dead")
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, dead.id)
		held := f.login + "-held@example.org"
		insertAlias(t, store, dead.id, held)
		o.address = held
		if outcome, holder := runAliasStep(t, store, f.id, o); outcome != aliasUnchanged || holder != "" {
			t.Errorf("platform %d: the alias step answered (%d, %q) for a soft-deleted holder's address, want nothing", platform, outcome, holder)
		}
		if got, want := aliasesUnder(t, store, f.login), held+">"+dead.id; got != want {
			t.Errorf("platform %d: aliases %q, want %q", platform, got, want)
		}

		before := historyOf(t, store, f.id)
		tx, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		n, err := keepReplacedLogins(ctx, tx, o, []string{stored})
		if err != nil || n != 0 {
			t.Errorf("platform %d: the replaced-login step wrote %d rows (%v), want none", platform, n, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if got := historyOf(t, store, f.id); got != before {
			t.Errorf("platform %d: history %q, was %q", platform, got, before)
		}
	}
}

// A soft-deleted contributor holds the observed address in ANOTHER letter
// case. The insert refuses an address held in any case and the repair
// moves a row for exactly the address, so the step can do nothing: it is
// not sent, on any observation, and a deleted row is never reported as
// another contributor that holds the address. The other-case row stays as
// it is.
func TestASoftDeletedHolderInAnotherLetterCaseCostsNothingAndLogsNothing(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	f := newCountFixture(t, store, "dead-case")
	dead := newCountFixture(t, store, "dead-case-holder")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, dead.id)
	variant := f.login + "-Variant@example.org"
	insertAlias(t, store, dead.id, variant)
	traced, sent := tracedStore(t, store)
	logs := observedLogs(traced)
	for observation := 1; observation <= 2; observation++ {
		sent.take()
		if err := traced.UpsertContributorBatch(ctx, []model.Contributor{f.observed(strings.ToLower(variant))}); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(sent.take(), ", "); got != batchOfOneKnown {
			t.Errorf("observation %d sent\n  %s\nwant what the release before sent\n  %s", observation, got, batchOfOneKnown)
		}
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET node_id = 'N' WHERE cntrb_id = $1::uuid`, f.id)
	sent.take()
	if _, err := NewContributorResolver(traced).Resolve(ctx, int16(model.PlatformGitHub), f.uid, f.login, "", strings.ToLower(variant), "", "", "N", "User"); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(sent.take(), ", "); got != "select" {
		t.Errorf("the resolver sent %q, want the one read", got)
	}
	if w := notKeptWarnings(logs); len(w) != 0 {
		t.Errorf("a soft-deleted holder was reported:\n%s", strings.Join(w, "\n"))
	}
	if got, want := aliasesUnder(t, store, f.login), variant+">"+dead.id; got != want {
		t.Errorf("aliases %q, want the other-case row left as it is, %q", got, want)
	}
	// The step itself, sent anyway: nothing written, nobody named.
	if outcome, holder := runAliasStep(t, store, f.id, f.obs(strings.ToLower(variant))); outcome != aliasUnchanged || holder != "" {
		t.Errorf("the step answered (%d, %q), want nothing written and no holder named", outcome, holder)
	}
	// With a row for exactly the address beside the other-case one, the
	// step is sent and moves that row.
	exact := strings.ToLower(variant)
	insertAlias(t, store, dead.id, exact)
	if err := traced.UpsertContributorBatch(ctx, []model.Contributor{f.observed(exact)}); err != nil {
		t.Fatal(err)
	}
	// The two rows in either order (the database's collation orders them).
	got := strings.Fields(aliasesUnder(t, store, f.login))
	sort.Strings(got)
	want := []string{variant + ">" + dead.id, exact + ">" + f.id}
	sort.Strings(want)
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("aliases %q, want the exact row moved and the other-case row left, %q", got, want)
	}
}

// settingMillis reads a time setting of the session as milliseconds, from
// pg_settings (whose value is in the setting's own unit).
func settingMillis(t *testing.T, q pgSession, name string) int64 {
	t.Helper()
	var ms int64
	var unit string
	if err := q.QueryRow(context.Background(), `SELECT setting::bigint, unit FROM pg_settings WHERE name = $1`, name).Scan(&ms, &unit); err != nil {
		t.Fatal(err)
	}
	if unit != "ms" {
		t.Fatalf("%s is in %q, this test reads milliseconds", name, unit)
	}
	return ms
}

// The step's lock bound never LENGTHENS a lock_timeout the transaction
// already has: the value in force inside the step is the smaller of a
// positive previous value and the server's deadlock_timeout (0 is "no
// limit" and takes the bound), and the previous value is back afterwards.
// The server's deadlock_timeout is read here, not assumed.
func TestAStepNeverLengthensALockTimeoutAlreadyInForce(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, _ := tracedStore(t, store)
	deadlock := settingMillis(t, traced.pool, "deadlock_timeout")
	if deadlock <= 0 {
		t.Fatalf("the server's deadlock_timeout is %d ms", deadlock)
	}
	want := func(previous int64) int64 {
		if previous > 0 && previous < deadlock {
			return previous
		}
		return deadlock
	}
	for _, previous := range []string{"0", "250ms", "1s", "5s", "1min"} {
		t.Run("in a transaction with lock_timeout "+previous, func(t *testing.T) {
			tx, err := traced.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err := tx.Exec(ctx, `SELECT set_config('lock_timeout', $1, true)`, previous); err != nil {
				t.Fatal(err)
			}
			beforeText, before := lockTimeoutOf(t, tx), settingMillis(t, tx, "lock_timeout")
			var inside int64
			stepErr, fatal := boundedStepInTx(ctx, tx, func() error {
				inside = settingMillis(t, tx, "lock_timeout")
				return nil
			})
			if stepErr != nil || fatal != nil {
				t.Fatalf("the step failed: %v / %v", stepErr, fatal)
			}
			if inside != want(before) {
				t.Errorf("inside the step lock_timeout is %d ms; it was %d ms and the server's deadlock_timeout is %d ms: want %d ms", inside, before, deadlock, want(before))
			}
			if got := lockTimeoutOf(t, tx); got != beforeText {
				t.Errorf("after the step lock_timeout is %s, want what it was, %s", got, beforeText)
			}
		})
		t.Run("in a transaction of its own, the session's lock_timeout "+previous, func(t *testing.T) {
			// One connection: the session setting is the next transaction's.
			if _, err := traced.pool.Exec(ctx, `SELECT set_config('lock_timeout', $1, false)`, previous); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _, _ = traced.pool.Exec(context.Background(), `RESET lock_timeout`) })
			beforeText, before := lockTimeoutOf(t, traced.pool), settingMillis(t, traced.pool, "lock_timeout")
			var inside int64
			if err := traced.boundedStepOnPool(ctx, func(tx pgx.Tx) error {
				inside = settingMillis(t, tx, "lock_timeout")
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if inside != want(before) {
				t.Errorf("inside the step lock_timeout is %d ms; it was %d ms and the server's deadlock_timeout is %d ms: want %d ms", inside, before, deadlock, want(before))
			}
			if got := lockTimeoutOf(t, traced.pool); got != beforeText {
				t.Errorf("after the step the session's lock_timeout is %s, want what it was, %s", got, beforeText)
			}
		})
	}
}

// insufficientPrivilege is PostgreSQL's SQLSTATE for a setting this role
// may not change.
const insufficientPrivilege = "42501"

// The bound is the SERVER's deadlock_timeout and not a duration written
// into the statement: a statement with the default written in passes every
// test on a server that runs the default.
//
// Two halves. The statement's text holds no duration (the only quoted
// number in it is the zero a positive previous value is told from). And
// the bound follows a deadlock_timeout that is not the server's: a subtest
// that sets one for a transaction, which takes a role that may (a
// superuser, or one granted SET on the parameter). On a role that may not,
// that subtest is skipped by name, for that environment reason, and the
// skip census lists it.
func TestTheStepsLockBoundIsTheServersDeadlockTimeoutAndNoLiteral(t *testing.T) {
	if !strings.Contains(stepLockBoundSQL, "current_setting('deadlock_timeout')") {
		t.Errorf("the step's lock bound does not read the server's deadlock_timeout:\n%s", stepLockBoundSQL)
	}
	for _, quoted := range regexp.MustCompile(`'\s*[0-9][^']*'`).FindAllString(stepLockBoundSQL, -1) {
		if quoted != "'0'" {
			t.Errorf("the step's lock bound carries the literal %s: the bound is the server's deadlock_timeout", quoted)
		}
	}

	store := openTestStore(t)
	ctx := context.Background()
	traced, _ := tracedStore(t, store)
	t.Run("the bound follows a deadlock_timeout that is not the server's", func(t *testing.T) {
		server := settingMillis(t, traced.pool, "deadlock_timeout")
		// Twice the server's value: another value, whatever the server runs.
		const factor = 2
		other := server * factor
		tx, err := traced.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, `SELECT set_config('deadlock_timeout', $1::bigint::text, true)`, other)
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == insufficientPrivilege {
			// The operator's rule (2026-11-29): this fails, it does not skip. The
			// role the tests run as is given what they need.
			t.Fatalf("the test database role may not set deadlock_timeout (SQLSTATE %s), so the lock bound of the contributor steps cannot be tested. Ask a database superuser to run: GRANT SET ON PARAMETER deadlock_timeout TO <the role in AVELOXIS_TEST_DB>; (PostgreSQL 15 or later)", pgErr.Code)
		}
		if err != nil {
			t.Fatal(err)
		}
		if got := settingMillis(t, tx, "deadlock_timeout"); got != other {
			t.Fatalf("deadlock_timeout is %d ms in the transaction, want %d", got, other)
		}
		var inside int64
		stepErr, fatal := boundedStepInTx(ctx, tx, func() error {
			inside = settingMillis(t, tx, "lock_timeout")
			return nil
		})
		if stepErr != nil || fatal != nil {
			t.Fatalf("the step failed: %v / %v", stepErr, fatal)
		}
		if inside != other {
			t.Errorf("with deadlock_timeout at %d ms and no lock_timeout, the step's lock_timeout is %d ms", other, inside)
		}
	})
}

// restoreFailsTx is a transaction whose lock_timeout restore fails: the
// step's write has succeeded by then and is rolled back with the step.
type restoreFailsTx struct {
	pgx.Tx
	err error
}

// QueryRow fails the restore statement and passes everything else on.
func (r restoreFailsTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if sql == stepLockRestoreSQL {
		return faultRow{err: r.err}
	}
	return r.Tx.QueryRow(ctx, sql, args...)
}

// A replaced login is counted as kept when its step SUCCEEDED. A step
// whose statement wrote the row and which then failed is rolled back, and
// its row is not in the count.
func TestAReplacedLoginIsCountedOnlyWhenItsStepSucceeded(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	f := newCountFixture(t, store, "login-count")
	old := f.login + "-unrecorded"
	rep := observedReport{known: true, replacedLogins: []string{old}}
	before := historyOf(t, store, f.id)

	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var tally observedTally
	boom := &pgconn.PgError{Code: "XX000", Message: "injected"}
	if err := keepObservedInTx(ctx, restoreFailsTx{Tx: tx, err: boom}, f.id, f.obs(""), &rep, &tally); err != nil {
		t.Fatalf("a step's own failure ended the transaction: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := historyOf(t, store, f.id); got != before {
		t.Fatalf("history %q, was %q: the failed step's row was not rolled back, the fixture is not the case", got, before)
	}
	if tally.failures != 1 || !errors.Is(tally.firstFailure, error(boom)) {
		t.Errorf("the tally is %+v, want the one failure", tally)
	}
	if tally.loginsKept != 0 {
		t.Errorf("the tally counts %d replaced logins kept; the step failed and its row was rolled back", tally.loginsKept)
	}

	// The step that succeeds counts its row.
	tx2, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx2.Rollback(ctx) }()
	tally = observedTally{}
	if err := keepObservedInTx(ctx, tx2, f.id, f.obs(""), &rep, &tally); err != nil {
		t.Fatal(err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if tally.loginsKept != 1 || tally.problems() != 0 {
		t.Errorf("the tally is %+v, want one login kept and nothing else", tally)
	}
}
