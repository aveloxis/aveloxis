// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
	"github.com/google/uuid"
)

// Two live rows may carry one gh_login: the row that holds a login and the
// own row of the account the login passed to (forge_user.go; "Login is not
// identity" in docs/architecture/contributor-resolution.md). These tests
// are for the three places that met that state and went by the login all
// the same: the commit resolver's upsert, which made the second row with no
// identity row, and the two lookups by gh_login, which took whichever row
// the database gave first.

// The commit resolver's upsert makes the account's own row WITH its
// identity row, in a login collision and without one. A call with no number
// names no forge user and writes no identity row.
func TestUpsertContributorFullWritesTheIdentityRowOfTheRowItMakes(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gh := model.PlatformGitHub
	identityOf := func(id string) string {
		return pathsText(t, store, `SELECT (SELECT string_agg(platform_id::text || ':' || platform_user_id::text || ':' || login, ',' ORDER BY platform_user_id)
			FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid)`, id)
	}
	t.Run("the login is held by another account", func(t *testing.T) {
		h := newLoginHolder(t, store, "full-ident", gh, holderMirrorAndIdentity, "")
		before := everythingOf(t, store, h.id)
		uid := smallUserID()
		own := detID(int16(gh), uid)
		removeContributors(t, store, own)
		for call := 1; call <= 2; call++ {
			created, got, err := store.UpsertContributorFull(ctx, own, h.login, uid, "")
			if err != nil || got != own || created != (call == 1) {
				t.Fatalf("call %d = (created %v, %s, %v), want the row at the derived id, %s", call, created, got, err, own)
			}
			if owner := ownerOf(t, store, gh, uid); owner != own {
				t.Errorf("call %d: the account's identity row belongs to %q, want the row made for it, %s", call, owner, own)
			}
			if got, want := identityOf(own), fmt.Sprintf("1:%d:%s", uid, h.login); got != want {
				t.Errorf("call %d: the identity rows of the account's row are %q, want %q", call, got, want)
			}
		}
		mustBeUntouched(t, store, "the holder of the login", h.id, before)
	})
	t.Run("nobody holds the login", func(t *testing.T) {
		uid, login := smallUserID(), pathsTag("full-ident-free")
		own := detID(int16(gh), uid)
		removeContributors(t, store, own)
		t.Cleanup(func() { removeCountRows(store, login) })
		if created, got, err := store.UpsertContributorFull(ctx, own, login, uid, ""); err != nil || !created || got != own {
			t.Fatalf("UpsertContributorFull = (created %v, %s, %v), want the row made at %s", created, got, err, own)
		}
		if got, want := identityOf(own), fmt.Sprintf("1:%d:%s", uid, login); got != want {
			t.Errorf("the identity rows of the row just made are %q, want %q", got, want)
		}
		if got := pathsText(t, store, `SELECT cntrb_login || '|' || gh_login || '|' || gh_user_id::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own); got != fmt.Sprintf("%s|%s|%d", login, login, uid) {
			t.Errorf("the row just made reads %q", got)
		}
	})
	t.Run("a call with no number writes no identity row", func(t *testing.T) {
		id, login := uuid.New().String(), pathsTag("full-ident-none")
		removeContributors(t, store, id)
		t.Cleanup(func() { removeCountRows(store, login) })
		if created, got, err := store.UpsertContributorFull(ctx, id, login, 0, ""); err != nil || !created || got != id {
			t.Fatalf("UpsertContributorFull = (created %v, %s, %v), want the row made at %s", created, got, err, id)
		}
		if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid`, id); n != 0 {
			t.Errorf("%d identity rows were written for a call that named no forge user", n)
		}
	})
}

// The identity row of the account turns out to be on ANOTHER row while the
// commit resolver's upsert is making the account's row: another session
// attached the account there after the upsert's probe. The row just made is
// rolled back (it would be a second live row of one account), and the
// upsert answers with the row the account is on.
func TestUpsertContributorFullMakesNoSecondRowWhenTheIdentityIsElsewhere(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gh := model.PlatformGitHub
	uid, login := smallUserID(), pathsTag("full-raced")
	own, elsewhere := detID(int16(gh), uid), uuid.New().String()
	removeContributors(t, store, own)
	seedRow(t, store, elsewhere, "", "", 0, nil, nil, "", "")

	// The other session: the account's identity row on the other row, not
	// yet committed. The upsert's probe cannot see it; its identity INSERT
	// waits for it.
	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(ctx) }()
	if _, err := held.Exec(ctx, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login)
		VALUES ($1::uuid, $2, $3, $4)`, elsewhere, int16(gh), uid, login); err != nil {
		t.Fatal(err)
	}
	session, _ := sessionStore(t, store)
	type answer struct {
		created bool
		id      string
		err     error
	}
	result, ended := make(chan answer, 1), make(chan struct{})
	go func() {
		created, id, err := session.UpsertContributorFull(ctx, own, login, uid, "")
		result <- answer{created, id, err}
		close(ended)
	}()
	if !awaitLockWaiters(t, store, "INSERT INTO aveloxis_data.contributor_identities", 1, ended) {
		t.Fatalf("the upsert returned without waiting for the identity row: it wrote none, or the fixture is not the case (%+v)", <-result)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	got := awaitResult(t, "the commit resolver's upsert", result)
	if got.err != nil || got.created || got.id != elsewhere {
		t.Errorf("UpsertContributorFull = (created %v, %s, %v), want the row the account is on, %s, and nothing created", got.created, got.id, got.err, elsewhere)
	}
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own); n != 0 {
		t.Errorf("a second live row was left for the account at its derived id")
	}
	if owner := ownerOf(t, store, gh, uid); owner != elsewhere {
		t.Errorf("the identity row belongs to %q, want it where the other session put it, %s", owner, elsewhere)
	}
}

// The lookup by gh_login the alias steps use. When several LIVE rows carry
// the login it answers with the one whose number mirror the caller has, and
// with none otherwise (the caller then makes no alias): which of the
// accounts the address belongs to is not something a login says.
func TestFindContributorIDByLoginAnswersNoneWhenSeveralLiveRowsCarryTheLogin(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	find := func(what, login string, number int64, want string) {
		t.Helper()
		if got, err := store.FindContributorIDByLogin(ctx, login, number); err != nil || got != want {
			t.Errorf("%s: FindContributorIDByLogin(number %d) = (%q, %v), want %q", what, number, got, err, want)
		}
	}
	login := pathsTag("one-login")
	a, b, dead := uuid.New().String(), uuid.New().String(), uuid.New().String()
	numA, numB, numDead, stranger := smallUserID(), smallUserID(), smallUserID(), smallUserID()
	seedRow(t, store, a, login, "", 0, numA, nil, login, "")
	seedRow(t, store, b, "", "", 0, numB, nil, login, "")
	seedRow(t, store, dead, "", "", 1, numDead, nil, login, "")
	t.Cleanup(func() { removeCountRows(store, login) })
	find("two live rows, no number in hand", login, 0, "")
	find("two live rows, the first one's number", login, numA, a)
	find("two live rows, the second one's number", login, numB, b)
	find("two live rows, a number neither has", login, stranger, "")
	find("two live rows, the number of the soft-deleted one", login, numDead, "")

	// One live row and a soft-deleted one: the live one, as before, unless
	// the caller's number says it is another account's.
	solo := pathsTag("one-login-solo")
	c, deadToo := uuid.New().String(), uuid.New().String()
	numC := smallUserID()
	seedRow(t, store, c, solo, "", 0, numC, nil, solo, "")
	seedRow(t, store, deadToo, "", "", 1, nil, nil, solo, "")
	t.Cleanup(func() { removeCountRows(store, solo) })
	find("one live row, no number in hand", solo, 0, c)
	find("one live row, its number", solo, numC, c)
	find("one live row that carries another number than the caller has", solo, stranger, "")

	// One live row with an empty mirror: the login names it, with a number
	// in hand or without (a stored 0 is no number either).
	for _, mirror := range []any{nil, int64(0)} {
		bare := pathsTag("one-login-bare")
		d := uuid.New().String()
		seedRow(t, store, d, bare, "", 0, mirror, nil, bare, "")
		t.Cleanup(func() { removeCountRows(store, bare) })
		find(fmt.Sprintf("one live row with mirror %v, no number in hand", mirror), bare, 0, d)
		find(fmt.Sprintf("one live row with mirror %v, a number in hand", mirror), bare, stranger, d)
	}

	// Three live rows: the row of the caller's number is found whichever
	// of them the database reads first.
	three := pathsTag("one-login-three")
	var threeIDs []string
	var threeNumbers []int64
	for i := 0; i < 3; i++ {
		rowLogin := ""
		if i == 0 {
			rowLogin = three
		}
		threeIDs, threeNumbers = append(threeIDs, uuid.New().String()), append(threeNumbers, smallUserID())
		seedRow(t, store, threeIDs[i], rowLogin, "", 0, threeNumbers[i], nil, three, "")
	}
	t.Cleanup(func() { removeCountRows(store, three) })
	for i := range threeIDs {
		find(fmt.Sprintf("three live rows, the number of row %d", i), three, threeNumbers[i], threeIDs[i])
	}
	find("three live rows, no number in hand", three, 0, "")

	// Two live rows whose mirrors hold ONE number: the number does not
	// choose between them either.
	twice := pathsTag("one-login-twice")
	e, f := uuid.New().String(), uuid.New().String()
	numTwice := smallUserID()
	seedRow(t, store, e, twice, "", 0, numTwice, nil, twice, "")
	seedRow(t, store, f, "", "", 0, numTwice, nil, twice, "")
	t.Cleanup(func() { removeCountRows(store, twice) })
	find("two live rows with one number, that number", twice, numTwice, "")

	// An empty login carries nothing.
	find("an empty login", "", 0, "")
	find("an empty login with a number", "", numA, "")
}

// The mailing-list link by a login alone goes through the same lookup: a
// login that several live rows carry is no stable identity, nothing is
// written, and the answer is the typed refusal the wiring reads.
func TestLinkMailingListSenderRefusesALoginSeveralLiveRowsCarry(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	login := pathsTag("one-login-ml")
	a, b := uuid.New().String(), uuid.New().String()
	seedRow(t, store, a, login, "", 0, smallUserID(), nil, login, "")
	seedRow(t, store, b, "", "", 0, smallUserID(), nil, login, "")
	t.Cleanup(func() { removeCountRows(store, login) })
	beforeA, beforeB := everythingOf(t, store, a), everythingOf(t, store, b)
	address := strings.ToLower(login) + "@example.org"
	id, err := store.LinkMailingListSender(ctx, address, login, 0)
	if !errors.Is(err, ErrNoStableIdentity) || id != "" {
		t.Errorf("LinkMailingListSender = (%q, %v), want ErrNoStableIdentity and no contributor", id, err)
	}
	mustBeUntouched(t, store, "the first row of the login", a, beforeA)
	mustBeUntouched(t, store, "the second row of the login", b, beforeB)
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, address); n != 0 {
		t.Errorf("%d alias rows were written for the address", n)
	}
}

// The bulk step that joins commits to contributors by the author login. A
// commit is joined only when exactly ONE live row carries its login
// (compared without letter case, as the join is): with two, either could be
// the author, and the statement took whichever the join met.
func TestBackfillCommitAuthorIDsJoinsOnlyALoginOneLiveRowCarries(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID, _, _ := pathsRepo(t, store, "one-login-backfill", "aveloxis_data.commits")
	tag := pathsTag("blf")
	row := func(ghLogin string, deleted int) string {
		id := uuid.New().String()
		seedRow(t, store, id, "", "", deleted, nil, nil, ghLogin, "")
		return id
	}
	one := row(tag+"-one", 0)
	_, _ = row(tag+"-two", 0), row(tag+"-two", 0)
	live := row(tag+"-live-and-dead", 0)
	_ = row(tag+"-live-and-dead", 1)
	_ = row(tag+"-dead", 1)
	cased := row(tag+"-cased", 0)
	_, _ = row(tag+"-Variants", 0), row(tag+"-variants", 0)
	commits := []struct{ hash, username, want string }{
		{"h-one", tag + "-one", one},
		{"h-two", tag + "-two", ""},
		{"h-live-and-dead", tag + "-live-and-dead", live},
		{"h-dead", tag + "-dead", ""},
		{"h-cased", tag + "-CASED", cased},
		{"h-variants", tag + "-variants", ""},
		{"h-nobody", tag + "-nobody", ""},
	}
	for _, c := range commits {
		for _, file := range []string{"a.go", "b.go"} {
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.commits (repo_id, cmt_commit_hash, cmt_filename, cmt_author_platform_username)
				VALUES ($1, $2, $3, $4)`, repoID, c.hash, file, c.username)
		}
	}
	// A commit of ANOTHER repository by a login one live row carries: this
	// repository's pass leaves it alone.
	otherRepo, _, _ := pathsRepo(t, store, "one-login-backfill-other", "aveloxis_data.commits")
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.commits (repo_id, cmt_commit_hash, cmt_filename, cmt_author_platform_username)
		VALUES ($1, 'h-other', 'a.go', $2)`, otherRepo, tag+"-one")
	// And a commit of this repository that is attributed already keeps
	// what it has.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.commits (repo_id, cmt_commit_hash, cmt_filename, cmt_author_platform_username, cmt_ght_author_id)
		VALUES ($1, 'h-attributed', 'a.go', $2, $3::uuid)`, repoID, tag+"-one", live)
	pass, err := store.BackfillCommitAuthorIDs(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	n := pass.Written
	if got := pathsText(t, store, `SELECT COALESCE(cmt_ght_author_id::text, '') FROM aveloxis_data.commits WHERE repo_id = $1 AND cmt_commit_hash = 'h-other'`, otherRepo); got != "" {
		t.Errorf("a commit of another repository was attributed (to %s) by this repository's pass", got)
	}
	if got := pathsText(t, store, `SELECT cmt_ght_author_id::text FROM aveloxis_data.commits WHERE repo_id = $1 AND cmt_commit_hash = 'h-attributed'`, repoID); got != live {
		t.Errorf("a commit that was attributed already now names %s, want what it had, %s", got, live)
	}
	wantRows := int64(0)
	for _, c := range commits {
		if c.want != "" {
			wantRows += 2
		}
		got := pathsText(t, store, `SELECT (SELECT string_agg(DISTINCT COALESCE(cmt_ght_author_id::text, ''), ',') FROM aveloxis_data.commits WHERE repo_id = $1 AND cmt_commit_hash = $2)`, repoID, c.hash)
		if got != c.want {
			t.Errorf("commit %s (login %s): cmt_ght_author_id = %q, want %q", c.hash, c.username, got, c.want)
		}
	}
	if n != wantRows {
		t.Errorf("BackfillCommitAuthorIDs wrote %d commit rows, want %d", n, wantRows)
	}
	// A second pass has nothing left to do for the logins it refused.
	if again, err := store.BackfillCommitAuthorIDs(ctx, repoID); err != nil || again.Written != 0 {
		t.Errorf("a second pass = (%+v, %v), want 0 rows", again, err)
	}
}

// The backfill finds the one live row of a login in a subquery of its own,
// run for a login: an aggregate the planner cannot turn into a join of the
// contributors table with anything. Two other spellings of "exactly one
// live row" were measured and must not come back: NOT EXISTS (another live
// row of the login) was planned as an anti-join over two sequential scans
// of all contributors at every call, and a correlated COUNT on the joined
// contributor row made the planner read all contributors once and compare
// every commit row with each. An aggregate subquery is not flattened
// whatever the tables hold, so the shape is asserted on the plan of this
// small database.
func TestBackfillCommitAuthorIDsFindsTheOneLiveRowInASubqueryOfItsOwn(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	statement := sqlOfBackfillCommitAuthorIDs(t)
	for _, keeps := range []string{"CROSS JOIN LATERAL (", "OFFSET 0) one", "AND one.live_rows = 1", "WHERE u.repo_id = $1", "WHERE c.repo_id = $1"} {
		if strings.Count(statement, keeps) != 1 {
			t.Errorf("the backfill's statement has %q %d times, want once", keeps, strings.Count(statement, keeps))
		}
	}
	rows, err := store.pool.Query(ctx, `EXPLAIN (COSTS OFF) `+statement, int64(1))
	if err != nil {
		t.Fatal(err)
	}
	var plan []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan = append(plan, line)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	whole := strings.Join(plan, "\n")
	if strings.Contains(whole, "Anti Join") || strings.Contains(whole, "Semi Join") {
		t.Errorf("the backfill's look for the one live row of a login is planned as a join:\n%s", whole)
	}
	// The one read of contributors is below the aggregate of the subquery.
	depth := func(line string) int { return len(line) - len(strings.TrimLeft(line, " ")) }
	reads, aggregateAt := 0, -1
	for _, line := range plan {
		if strings.Contains(line, "Aggregate") && aggregateAt < 0 {
			aggregateAt = depth(line)
		}
		if strings.Contains(line, " on contributors cn") {
			reads++
			if aggregateAt < 0 || depth(line) <= aggregateAt {
				t.Errorf("contributors is read outside the subquery's aggregate:\n%s", whole)
			}
		}
	}
	if reads != 1 {
		t.Errorf("contributors is read %d times in the plan, want once, inside the subquery:\n%s", reads, whole)
	}
}

// sqlOfBackfillCommitAuthorIDs is the statement BackfillCommitAuthorIDs
// sends, read from its source.
func sqlOfBackfillCommitAuthorIDs(t *testing.T) string {
	t.Helper()
	body := srctest.PackageFunc(t, "internal/db", "func (s *PostgresStore) BackfillCommitAuthorIDs(")
	const sends = "s.pool.QueryRow(ctx, `"
	open := strings.Index(body, sends)
	if open < 0 {
		t.Fatal("no statement in BackfillCommitAuthorIDs")
	}
	statement := body[open+len(sends):]
	end := strings.Index(statement, "`")
	if end < 0 {
		t.Fatal("the statement of BackfillCommitAuthorIDs does not end")
	}
	return statement[:end]
}
