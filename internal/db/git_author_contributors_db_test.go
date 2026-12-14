// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Git authors as contributors (git_author_contributors.go; operator,
// 2026-11-29: cntrb_login holds a forge username, never a person's name).
// These tests run the real store against the scratch database.

// gitAuthorFixture names the rows of one test and removes them at its end:
// every address and login of the test starts with the tag.
type gitAuthorFixture struct {
	t     *testing.T
	store *PostgresStore
	tag   string
}

func newGitAuthorFixture(t *testing.T, what string) gitAuthorFixture {
	t.Helper()
	f := gitAuthorFixture{t: t, store: openTestStore(t), tag: pathsTag(what)}
	t.Cleanup(func() {
		c := context.Background()
		const mine = `(SELECT cntrb_id FROM aveloxis_data.contributors
			WHERE cntrb_login LIKE $1 || '%' OR LOWER(cntrb_email) LIKE LOWER($1) || '%')`
		cleanupExecRetry(c, f.store, `DELETE FROM aveloxis_data.contributors_aliases WHERE LOWER(alias_email) LIKE LOWER($1) || '%' OR cntrb_id IN `+mine, f.tag)
		cleanupExecRetry(c, f.store, `DELETE FROM aveloxis_data.contributor_login_history WHERE cntrb_id IN `+mine, f.tag)
		cleanupExecRetry(c, f.store, `DELETE FROM aveloxis_data.contributor_identities WHERE cntrb_id IN `+mine, f.tag)
		cleanupExecRetry(c, f.store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_login LIKE $1 || '%' OR LOWER(cntrb_email) LIKE LOWER($1) || '%'`, f.tag)
	})
	return f
}

// address is an address of this test.
func (f gitAuthorFixture) address(local string) string { return f.tag + "-" + local + "@example.org" }

// ensure runs the batch form and fails the test on an error.
func (f gitAuthorFixture) ensure(authors ...GitAuthor) GitAuthorTally {
	f.t.Helper()
	tally, err := f.store.EnsureGitAuthorContributors(context.Background(), authors)
	if err != nil {
		f.t.Fatalf("EnsureGitAuthorContributors: %v", err)
	}
	return tally
}

// rows is how many contributor rows, soft-deleted ones included, hold the
// address as cntrb_email in any letter case.
func (f gitAuthorFixture) rows(address string) int64 {
	f.t.Helper()
	return pathsInt(f.t, f.store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE LOWER(cntrb_email) = LOWER($1)`, address)
}

// mine is how many contributor rows the test's tag names at all.
func (f gitAuthorFixture) mine() int64 {
	f.t.Helper()
	return pathsInt(f.t, f.store, `SELECT COUNT(*) FROM aveloxis_data.contributors
		WHERE cntrb_login LIKE $1 || '%' OR LOWER(cntrb_email) LIKE LOWER($1) || '%'`, f.tag)
}

// whole is every column of a contributor row as one text, the collection
// date among them: what "not touched" is compared by.
func (f gitAuthorFixture) whole(id string) string {
	f.t.Helper()
	return pathsText(f.t, f.store, `SELECT to_jsonb(c)::text FROM aveloxis_data.contributors c WHERE cntrb_id = $1::uuid`, id)
}

// seed inserts a contributor row as an earlier release left it.
func (f gitAuthorFixture) seed(login, email, fullName string) string {
	f.t.Helper()
	var id string
	if err := f.store.pool.QueryRow(context.Background(), `
		INSERT INTO aveloxis_data.contributors (cntrb_login, cntrb_email, cntrb_full_name, cntrb_deleted)
		VALUES ($1, $2, $3, 0) RETURNING cntrb_id::text`, login, email, fullName).Scan(&id); err != nil {
		f.t.Fatalf("seed contributor: %v", err)
	}
	return id
}

// A git author is stored once: no login, the name in cntrb_full_name, the
// address as cntrb_email, an alias for the address. Observed again in
// another letter case and under another name, it is the same row and its
// first name stays.
func TestAGitAuthorIsStoredOnceByItsAddress(t *testing.T) {
	f := newGitAuthorFixture(t, "gaonce")
	addr := f.address("alex")
	name := f.tag + " Alex Smith"

	if tally := f.ensure(GitAuthor{Email: addr, FullName: name}); tally != (GitAuthorTally{Ensured: 1}) {
		t.Errorf("first observation: tally %+v, want one address ensured", tally)
	}
	got := pathsText(t, f.store, `SELECT cntrb_login || '|' || COALESCE(gh_login, '') || '|' || cntrb_email || '|' || cntrb_canonical
		|| '|' || cntrb_full_name || '|' || tool_source || '|' || data_source
		|| '|' || (gh_user_id IS NULL)::text || '|' || (gl_id IS NULL)::text || '|' || COALESCE(gl_username, '')
		FROM aveloxis_data.contributors WHERE cntrb_email = $1`, addr)
	want := "||" + addr + "|" + addr + "|" + name + "|" + GitAuthorToolSource + "|" + GitAuthorDataSource + "|true|true|"
	if got != want {
		t.Errorf("the git author's row is\n  %s\nwant\n  %s", got, want)
	}
	id := pathsText(t, f.store, `SELECT cntrb_id::text FROM aveloxis_data.contributors WHERE cntrb_email = $1`, addr)
	if owner := pathsText(t, f.store, `SELECT cntrb_id::text FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, addr); owner != id {
		t.Errorf("the address's alias points at %q, want the row made for it, %s", owner, id)
	}
	if n := pathsInt(t, f.store, `SELECT COUNT(*) FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid`, id); n != 0 {
		t.Errorf("a git author has %d identity rows, want none: no forge named it by a user id", n)
	}
	before := f.whole(id)

	// Again: the same address in capitals, another name; and twice in one
	// batch.
	tally := f.ensure(
		GitAuthor{Email: strings.ToUpper(addr), FullName: f.tag + " Somebody Else"},
		GitAuthor{Email: " " + addr + " ", FullName: f.tag + " A Third Name"})
	if tally != (GitAuthorTally{Held: 1}) {
		t.Errorf("second observation: tally %+v, want the one address held and nothing written", tally)
	}
	if n := f.rows(addr); n != 1 {
		t.Errorf("%d contributor rows for the address after the second observation, want 1", n)
	}
	if after := f.whole(id); after != before {
		t.Errorf("the second observation changed the row:\n  %s\nwas\n  %s", after, before)
	}
	if n := pathsInt(t, f.store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE LOWER(alias_email) = LOWER($1)`, addr); n != 1 {
		t.Errorf("%d alias rows for the address in any letter case, want 1", n)
	}
	if n := pathsInt(t, f.store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_login LIKE $1 || '%'`, f.tag); n != 0 {
		t.Errorf("%d rows hold something of this test in cntrb_login, want 0: a name is never a login", n)
	}
}

// Two people with one git author name and two addresses are two rows.
func TestTwoAddressesWithOneAuthorNameAreTwoContributors(t *testing.T) {
	f := newGitAuthorFixture(t, "gatwo")
	name := f.tag + " Sam Lee"
	a, b := f.address("sam.one"), f.address("sam.two")
	if tally := f.ensure(GitAuthor{Email: a, FullName: name}, GitAuthor{Email: b, FullName: name}); tally.Ensured != 2 {
		t.Errorf("tally %+v, want two addresses ensured", tally)
	}
	ida := pathsText(t, f.store, `SELECT cntrb_id::text FROM aveloxis_data.contributors WHERE cntrb_email = $1`, a)
	idb := pathsText(t, f.store, `SELECT cntrb_id::text FROM aveloxis_data.contributors WHERE cntrb_email = $1`, b)
	if ida == "" || idb == "" || ida == idb {
		t.Errorf("the two addresses are rows %q and %q, want two different rows", ida, idb)
	}
	if n := pathsInt(t, f.store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_full_name = $1`, name); n != 2 {
		t.Errorf("%d rows carry the shared name, want 2", n)
	}
}

// The collision the operator's decision removes: a forge user whose LOGIN
// equals a git author's name, observed afterwards on either write path,
// does not land on the author's row.
func TestAForgeUserWhoseLoginIsAnAuthorsNameGetsItsOwnRow(t *testing.T) {
	for _, path := range []string{"batch", "resolver"} {
		t.Run(path, func(t *testing.T) {
			f := newGitAuthorFixture(t, "gacollide")
			ctx := context.Background()
			name := f.tag + "alex" // a git author name that is also a possible login
			addr := f.address("author")
			f.ensure(GitAuthor{Email: addr, FullName: name})
			author := pathsText(t, f.store, `SELECT cntrb_id::text FROM aveloxis_data.contributors WHERE cntrb_email = $1`, addr)
			before := f.whole(author)

			uid := pathsUserID()
			var user string
			switch path {
			case "batch":
				if err := f.store.UpsertContributorBatch(ctx, []model.Contributor{{Login: name, Identities: []model.ContributorIdentity{{
					Platform: model.PlatformGitHub, UserID: uid, Login: name}}}}); err != nil {
					t.Fatal(err)
				}
				user = pathsText(t, f.store, `SELECT cntrb_id::text FROM aveloxis_data.contributors WHERE cntrb_login = $1`, name)
			case "resolver":
				id, err := NewContributorResolver(f.store).Resolve(ctx, int16(model.PlatformGitHub), uid, name, "", "", "", "", "", "")
				if err != nil {
					t.Fatal(err)
				}
				user = id
			}
			if user == "" || user == author {
				t.Fatalf("the forge user %q is row %q, the git author's row is %s: want a row of its own", name, user, author)
			}
			if n := f.mine(); n != 2 {
				t.Errorf("%d contributor rows, want 2: the git author and the forge user", n)
			}
			if n := pathsInt(t, f.store, `SELECT COUNT(*) FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid`, author); n != 0 {
				t.Errorf("the git author's row has %d identity rows after the forge user was observed, want none", n)
			}
			if after := f.whole(author); after != before {
				t.Errorf("observing the forge user changed the git author's row:\n  %s\nwas\n  %s", after, before)
			}
		})
	}
}

// What an earlier release left is found, not doubled, and not touched: a
// row that holds the address as its own cntrb_email is that person,
// whatever it holds in cntrb_login (here the author's NAME, as before this
// change). No row is made, no column of the old row changes, and no alias
// is written for it.
func TestARowThatHoldsTheAddressIsReusedUntouched(t *testing.T) {
	f := newGitAuthorFixture(t, "gareuse")
	name := f.tag + " Old Name"
	addr := f.address("Old.Mixed")
	old := f.seed(name, addr, name)
	before := f.whole(old)

	tally := f.ensure(GitAuthor{Email: strings.ToLower(addr), FullName: f.tag + " Another Spelling"})
	if tally != (GitAuthorTally{Held: 1}) {
		t.Errorf("tally %+v, want the address held and nothing written", tally)
	}
	if n := f.mine(); n != 1 {
		t.Errorf("%d contributor rows, want 1: the old row answers for its address", n)
	}
	if after := f.whole(old); after != before {
		t.Errorf("the old row changed:\n  %s\nwas\n  %s", after, before)
	}
	if n := pathsInt(t, f.store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE cntrb_id = $1::uuid`, old); n != 0 {
		t.Errorf("%d alias rows were written for the old row, want none", n)
	}
}

// A row that holds the author's NAME as its login and ANOTHER address is
// not this person by anything the listing gives: it is not touched, and
// the address gets a row of its own.
func TestARowUnderTheNameWithAnotherAddressIsNotTouched(t *testing.T) {
	f := newGitAuthorFixture(t, "ganame")
	name := f.tag + " Shared Name"
	old := f.seed(name, f.address("first"), name)
	before := f.whole(old)

	second := f.address("second")
	if tally := f.ensure(GitAuthor{Email: second, FullName: name}); tally.Ensured != 1 {
		t.Errorf("tally %+v, want the second address ensured", tally)
	}
	if after := f.whole(old); after != before {
		t.Errorf("the row under the name changed:\n  %s\nwas\n  %s", after, before)
	}
	made := pathsText(t, f.store, `SELECT cntrb_id::text || '|' || cntrb_login FROM aveloxis_data.contributors WHERE cntrb_email = $1`, second)
	if made == "" || made == old+"|"+name || !strings.HasSuffix(made, "|") {
		t.Errorf("the second address is row %q, want a new row with an empty login", made)
	}
}

// An entry with no address a person can be known by makes no row at all,
// and neither does a string that is not an address.
func TestAGitAuthorWithoutAUsableAddressMakesNoRow(t *testing.T) {
	f := newGitAuthorFixture(t, "ganone")
	name := f.tag + " Nobody"
	unusable := []GitAuthor{
		{Email: "", FullName: name},
		{Email: "   ", FullName: name},
		{Email: "123+" + f.tag + "@users.noreply.github.com", FullName: name},
		{Email: f.tag + "-noreply@example.org", FullName: name},
		{Email: f.tag + "-not-an-address", FullName: name},
		{Email: f.tag + "-nul\x00@example.org", FullName: name},
		{Email: f.tag + "-" + strings.Repeat("x", MaxContactEmailBytes) + "@example.org", FullName: name},
	}
	if tally := f.ensure(unusable...); tally != (GitAuthorTally{Unusable: len(unusable)}) {
		t.Errorf("tally %+v, want %d entries left out and nothing else", tally, len(unusable))
	}
	if n := pathsInt(t, f.store, `SELECT COUNT(*) FROM aveloxis_data.contributors
		WHERE cntrb_full_name = $1 OR cntrb_email LIKE '%' || $2 || '%'`, name, f.tag); n != 0 {
		t.Errorf("%d contributor rows were made for entries without a usable address, want 0", n)
	}
	if tally, err := f.store.EnsureGitAuthorContributors(context.Background(), nil); err != nil || tally != (GitAuthorTally{}) {
		t.Errorf("an empty batch: %+v, %v", tally, err)
	}
}

// An existing row the address finds is not written at all, by the row's
// own address or by an alias in another letter case: not even an EMPTY
// cntrb_full_name takes the author name (the name is written only on a row
// this path makes). A soft-deleted row holds nothing: the address gets a
// live row, with the name, and the dead row's alias goes to it.
func TestAHeldRowIsNotWrittenNotEvenAnEmptyName(t *testing.T) {
	f := newGitAuthorFixture(t, "gaheld")
	ctx := context.Background()
	own, viaAlias, named, dead := f.address("own"), f.address("Via.Alias"), f.address("named"), f.address("dead")

	emptyOwn := f.seed(f.tag+"-own", own, "")
	aliasOwner := f.seed(f.tag+"-aliasowner", "", "")
	mustExecRetry(ctx, t, f.store, `INSERT INTO aveloxis_data.contributors_aliases (cntrb_id, canonical_email, alias_email) VALUES ($1::uuid, $2, $2)`, aliasOwner, viaAlias)
	hasName := f.seed(f.tag+"-named", named, f.tag+" Stored Name")
	deadRow := f.seed(f.tag+"-dead", dead, "")
	mustExecRetry(ctx, t, f.store, `INSERT INTO aveloxis_data.contributors_aliases (cntrb_id, canonical_email, alias_email) VALUES ($1::uuid, $2, $2)`, deadRow, dead)
	mustExecRetry(ctx, t, f.store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, deadRow)
	existing := []string{emptyOwn, aliasOwner, hasName, deadRow}
	before := make([]string, len(existing))
	for i, id := range existing {
		before[i] = f.whole(id)
	}

	tally := f.ensure(
		GitAuthor{Email: own, FullName: f.tag + " Own"},
		GitAuthor{Email: strings.ToLower(viaAlias), FullName: f.tag + " Alias"},
		GitAuthor{Email: named, FullName: f.tag + " Incoming"},
		GitAuthor{Email: dead, FullName: f.tag + " Live"})
	if want := (GitAuthorTally{Held: 3, Ensured: 1}); tally != want {
		t.Errorf("tally %+v, want %+v", tally, want)
	}
	for i, id := range existing {
		if after := f.whole(id); after != before[i] {
			t.Errorf("an existing row was written:\n  %s\nwas\n  %s", after, before[i])
		}
	}
	if n := f.rows(viaAlias); n != 0 {
		t.Errorf("%d rows were made for an address a live contributor holds as an alias, want 0", n)
	}
	live := pathsText(t, f.store, `SELECT cntrb_id::text FROM aveloxis_data.contributors
		WHERE cntrb_email = $1 AND COALESCE(cntrb_deleted, 0) = 0`, dead)
	if live == "" || live == deadRow {
		t.Fatalf("the address only a soft-deleted row held is row %q, want a new live row", live)
	}
	if got := pathsText(t, f.store, `SELECT cntrb_full_name FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, live); got != f.tag+" Live" {
		t.Errorf("the row this path made has the name %q, want the author name written at its insert", got)
	}
	if owner := pathsText(t, f.store, `SELECT cntrb_id::text FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, dead); owner != live {
		t.Errorf("the dead row's alias points at %s, want the live row %s", owner, live)
	}
}

// What the batch form SENDS (the tracer of the statement-count tests): one
// read for any number of addresses that are held; for an address nobody
// holds, the one writer's five statements inside a transaction that many
// addresses share. A held address is never written, so a held row with an
// empty name costs nothing more.
func TestTheGitAuthorBatchStatementCount(t *testing.T) {
	f := newGitAuthorFixture(t, "gacount")
	ctx := context.Background()
	traced, tr := tracedStore(t, f.store)
	const authors = 3
	batch := make([]GitAuthor, authors)
	for i := range batch {
		batch[i] = GitAuthor{Email: f.address("n" + string(rune('a'+i))), FullName: f.tag + " N"}
	}

	tr.take()
	if _, err := traced.EnsureGitAuthorContributors(ctx, batch); err != nil {
		t.Fatal(err)
	}
	perNewAddress := []string{"select", "select", "insert contributor", "insert alias", "select"} // lock, holders, row, alias, belt
	want := []string{"select", "begin"}
	for range batch {
		want = append(want, perNewAddress...)
	}
	want = append(want, "commit")
	if got := tr.take(); !reflect.DeepEqual(got, want) {
		t.Errorf("%d new authors sent\n  %v\nwant\n  %v", authors, got, want)
	}

	// The same authors again: every address is held.
	if _, err := traced.EnsureGitAuthorContributors(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if got := tr.take(); !reflect.DeepEqual(got, []string{"select"}) {
		t.Errorf("%d held authors sent %v, want the one read", authors, got)
	}

	// A held row with an empty name: still the one read, and no write.
	f.seed(f.tag+"-noname", f.address("noname"), "")
	if _, err := traced.EnsureGitAuthorContributors(ctx, append(batch, GitAuthor{Email: f.address("noname"), FullName: f.tag + " Not Written"})); err != nil {
		t.Fatal(err)
	}
	if got := tr.take(); !reflect.DeepEqual(got, []string{"select"}) {
		t.Errorf("held authors, one with an empty name, sent %v, want the one read", got)
	}

	// One more address than a transaction locks: two transactions.
	many := make([]GitAuthor, gitAuthorLockChunk+1)
	for i := range many {
		many[i] = GitAuthor{Email: f.address("many" + strings.Repeat("i", i+1))}
	}
	if _, err := traced.EnsureGitAuthorContributors(ctx, many); err != nil {
		t.Fatal(err)
	}
	var begins, commits, inserts int
	for _, kind := range tr.take() {
		switch kind {
		case "begin":
			begins++
		case "commit":
			commits++
		case "insert contributor":
			inserts++
		}
	}
	if begins != 2 || commits != 2 || inserts != len(many) {
		t.Errorf("%d new authors: %d transactions begun, %d committed, %d rows inserted; want 2, 2 and %d (a transaction locks %d addresses)",
			len(many), begins, commits, inserts, len(many), gitAuthorLockChunk)
	}
}

// An unlocked alias writer (the commit resolver) commits an alias for the
// address, to ANOTHER live contributor, while the batch form is about to
// record its own: the batch form adopts that owner and drops the row it
// inserted (the belt of the one writer, reached through the batch form).
// The order is made certain as in
// TestAnEmailOnlyContributorYieldsToTheAliasAnotherWriterCommitted.
func TestTheGitAuthorBatchYieldsToAnAliasAnotherWriterCommitted(t *testing.T) {
	f := newGitAuthorFixture(t, "gabelt")
	ctx := context.Background()
	addr := f.address("raced")
	owner := f.seed(f.tag+"-owner", "", "")
	rival, err := f.store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	committed := false
	t.Cleanup(func() {
		if !committed {
			_ = rival.Rollback(context.Background())
		}
	})
	if _, err := rival.Exec(ctx, `INSERT INTO aveloxis_data.contributors_aliases (cntrb_id, canonical_email, alias_email) VALUES ($1::uuid, $2, $2)`, owner, addr); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	ended := make(chan struct{})
	go func() {
		_, err := f.store.EnsureGitAuthorContributors(ctx, []GitAuthor{{Email: addr, FullName: f.tag + " Raced"}})
		done <- err
		close(ended)
	}()
	if !awaitLockWaiters(t, f.store, "INSERT INTO aveloxis_data.contributors_aliases", 1, ended) {
		t.Fatalf("the batch form returned (%v) before it met the rival's alias: the order this test needs was not established", <-done)
	}
	if err := rival.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	committed = true
	if err := awaitResult(t, "the batch form", done); err != nil {
		t.Fatal(err)
	}
	if n := f.rows(addr); n != 0 {
		t.Errorf("%d email-only contributors were left for the address, want none: the row inserted is dropped", n)
	}
	if got := pathsText(t, f.store, `SELECT cntrb_id::text FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, addr); got != owner {
		t.Errorf("the alias points at %s after the race, want it left with %s", got, owner)
	}
}

// An error is returned, never swallowed, and a stop is the stop's error.
func TestTheGitAuthorBatchReturnsItsErrors(t *testing.T) {
	f := newGitAuthorFixture(t, "gaerr")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := f.store.EnsureGitAuthorContributors(ctx, []GitAuthor{{Email: f.address("stopped"), FullName: f.tag}})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("a cancelled context gave %v, want an error that is context.Canceled", err)
	}
	if n := f.mine(); n != 0 {
		t.Errorf("%d rows were written under a cancelled context, want 0", n)
	}
}

// The any-case alias lookup is the shared active-owner spelling with one
// comparison replaced, not a second spelling of the join (SR-17).
func TestActiveAliasOwnerAnyCaseIsDerivedFromTheCore(t *testing.T) {
	if strings.Count(activeAliasOwnerCoreSQL, activeAliasOwnerExactMatch) != 1 {
		t.Fatalf("activeAliasOwnerCoreSQL must contain %q exactly once for the any-case spelling to be derived from it", activeAliasOwnerExactMatch)
	}
	if activeAliasOwnerAnyCaseSQL == activeAliasOwnerCoreSQL ||
		!strings.Contains(activeAliasOwnerAnyCaseSQL, "LOWER(a.alias_email) = LOWER(%s)") ||
		strings.Contains(activeAliasOwnerAnyCaseSQL, activeAliasOwnerExactMatch) {
		t.Errorf("the any-case spelling is not the core with its comparison replaced:\n%s", activeAliasOwnerAnyCaseSQL)
	}
	back := strings.Replace(activeAliasOwnerAnyCaseSQL, "LOWER(a.alias_email) = LOWER(%s)", activeAliasOwnerExactMatch, 1)
	if back != activeAliasOwnerCoreSQL {
		t.Error("the any-case spelling differs from the core in more than the comparison")
	}
}
