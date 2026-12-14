// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// The commit resolver's cases of review 18: a soft-deleted row is never an
// attribution target (M2); an alias decides between two holders of an
// address only when it names one of them (I1); and the four write rules
// whose reverts no test saw (L3): the contributor of a commit is
// fill-only, its platform username is fill-only, the row the API path
// found is kept for the author's later commits, and a login no row holds
// is not counted as "only on soft-deleted rows".

// apiAccount answers the commit API for hash with an account.
func (f attributionFixture) apiAccount(hash, login string, number int64) {
	f.api[hash] = struct {
		login  string
		number int64
	}{login, number}
}

// testAccountNumber is a GitHub user number no fixture of another test uses
// at the same time, above the 4-byte id layout's range of small fixtures.
func testAccountNumber() int64 {
	return time.Now().UnixNano()%1_000_000_000 + 3_000_000_000
}

// M2. The account's identity row is on a soft-deleted row and no row is at
// its derived id. The API names the account for the commit: the commit is
// left unattributed (its login is set), the soft-deleted row is not named
// anywhere, and the run line counts it.
func TestACommitOfAnAccountOnADeletedRowIsLeftUnattributed(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	n := testAccountNumber()
	login := f.tag + "-dl"
	dead := f.row(t, login, f.tag+"-dead@example.org", 1)
	if _, err := f.pool.Exec(ctx, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 1, $2, $3)`, dead, n, login); err != nil {
		t.Fatal(err)
	}
	h1, h2 := "f1"+strings.Repeat("0", 38), "f2"+strings.Repeat("0", 38)
	f.commit(t, h1, f.tag+"-f@example.org", "")
	f.commit(t, h2, f.tag+"-g@example.org", "")
	f.apiAccount(h1, login, n)
	f.apiAccount(h2, login, n)
	res, err := f.resolver.ResolveCommits(ctx, f.repoID, f.tag, "r")
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range []string{h1, h2} {
		if got := f.authorOf(t, h); got != "" {
			t.Errorf("commit %s attributed to %q (the soft-deleted row is %s), want unattributed", h[:2], got, dead)
		}
	}
	if res.AccountsOnDeletedRows != 2 || res.Errors != 0 {
		t.Errorf("accounts on deleted rows %d, errors %d; want 2 and 0", res.AccountsOnDeletedRows, res.Errors)
	}
	if !strings.Contains(f.logs.String(), "accounts_on_deleted_rows=2") {
		t.Errorf("the run line does not count them:\n%s", f.logs.String())
	}
	var aliases int
	if err := f.pool.QueryRow(ctx, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE cntrb_id = $1::uuid`, dead).Scan(&aliases); err != nil {
		t.Fatal(err)
	}
	if aliases != 0 {
		t.Errorf("the soft-deleted row was given %d aliases", aliases)
	}
}

// I1. Two live rows hold an address as their own; an alias of the address
// names a THIRD row. The alias does not say which of the two the address
// is: the lookup answers none, and the commit is not attributed to the
// third row. An alias naming one of the two holders still decides.
func TestAnAliasDecidesBetweenTwoHoldersOnlyWhenItNamesOne(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	store := f.resolver.store
	addr := f.tag + "-team@example.org"
	h1 := f.row(t, f.tag+"-h1", addr, 0)
	f.row(t, f.tag+"-h2", addr, 0)
	third := f.row(t, f.tag+"-third", f.tag+"-third@example.org", 0)
	if err := store.EnsureContributorAlias(ctx, third, addr, "test", "test"); err != nil {
		t.Fatal(err)
	}
	if got, err := store.FindContributorByEmail(ctx, addr); err != nil || got.CntrbID != "" {
		t.Errorf("the lookup answered %q (%v) with the alias on a third row, want none", got.CntrbID, err)
	}
	h := "a9" + strings.Repeat("0", 38)
	f.commit(t, h, addr, "")
	if _, err := f.resolver.ResolveCommits(ctx, f.repoID, f.tag, "r"); err != nil {
		t.Fatal(err)
	}
	if got := f.authorOf(t, h); got != "" {
		t.Errorf("the commit was attributed to %q (third row %s), want unattributed", got, third)
	}
	// The alias moved to one of the holders decides.
	if _, err := f.pool.Exec(ctx, `UPDATE aveloxis_data.contributors_aliases SET cntrb_id = $1::uuid WHERE alias_email = $2`, h1, addr); err != nil {
		t.Fatal(err)
	}
	if got, err := store.FindContributorByEmail(ctx, addr); err != nil || got.CntrbID != h1 {
		t.Errorf("the lookup answered %q (%v) with the alias on holder %s, want that holder", got.CntrbID, err, h1)
	}
	// An address no row holds as its own, and an alias of it: the alias
	// names the row.
	only := f.tag + "-aliasonly@example.org"
	if err := store.EnsureContributorAlias(ctx, third, only, "test", "test"); err != nil {
		t.Fatal(err)
	}
	if got, err := store.FindContributorByEmail(ctx, only); err != nil || got.CntrbID != third {
		t.Errorf("the lookup answered %q (%v) for an address only an alias of %s holds, want that row", got.CntrbID, err, third)
	}
}

// L3 (a) and (b). SetCommitAuthorLogin fills; it never replaces. A commit
// already attributed keeps its contributor when the resolver names another
// row, and a commit whose platform username is set keeps it when the
// resolver attributes the commit under another login.
func TestTheCommitsAuthorAndUsernameAreFillOnly(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	store := f.resolver.store
	first := f.row(t, f.tag+"-first", f.tag+"-first@example.org", 0)
	second := f.row(t, f.tag+"-second", f.tag+"-second@example.org", 0)
	ha, hb := "b1"+strings.Repeat("0", 38), "b2"+strings.Repeat("0", 38)
	f.commit(t, ha, f.tag+"-x@example.org", "")
	f.commit(t, hb, f.tag+"-y@example.org", f.tag+"-old")
	if _, err := f.pool.Exec(ctx, `UPDATE aveloxis_data.commits SET cmt_ght_author_id = $3::uuid WHERE repo_id = $1 AND cmt_commit_hash = $2`, f.repoID, ha, first); err != nil {
		t.Fatal(err)
	}
	if err := store.SetCommitAuthorLogin(ctx, f.repoID, ha, f.tag+"-second", second); err != nil {
		t.Fatal(err)
	}
	if got := f.authorOf(t, ha); got != first {
		t.Errorf("(a) the commit attributed to %s was re-attributed to %q", first, got)
	}
	if err := store.SetCommitAuthorLogin(ctx, f.repoID, hb, f.tag+"-new", second); err != nil {
		t.Fatal(err)
	}
	var user string
	if err := f.pool.QueryRow(ctx, `SELECT cmt_author_platform_username FROM aveloxis_data.commits WHERE repo_id = $1 AND cmt_commit_hash = $2`, f.repoID, hb).Scan(&user); err != nil {
		t.Fatal(err)
	}
	if user != f.tag+"-old" {
		t.Errorf("(b) the commit's platform username %q was replaced by %q", f.tag+"-old", user)
	}
	if got := f.authorOf(t, hb); got != second {
		t.Errorf("(b) the commit with a username and no contributor was not attributed: %q", got)
	}
}

// L3 (c). The row the API path wrote is kept for the author's later
// commits in the run: a second commit by the same address, which the
// address cache answers, is attributed to it too. The account's login is
// also on another live row, so the login backfill cannot attribute it
// instead.
func TestTheRowTheAPIFoundIsKeptForTheAuthorsLaterCommits(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	n := testAccountNumber()
	login := f.tag + "-api"
	f.row(t, login, f.tag+"-elsewhere@example.org", 0)
	det, err := db.GitHubUserContributorID(n)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = f.pool.Exec(c, `DELETE FROM aveloxis_data.contributors_aliases WHERE cntrb_id = $1::uuid`, det)
		_, _ = f.pool.Exec(c, `DELETE FROM aveloxis_data.contributor_identities WHERE platform_user_id = $1`, n)
		_, _ = f.pool.Exec(c, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, det)
	})
	h1, h2 := "c1"+strings.Repeat("0", 38), "c2"+strings.Repeat("0", 38)
	f.commit(t, h1, f.tag+"-api@example.org", "")
	f.commit(t, h2, f.tag+"-api@example.org", "")
	f.apiAccount(h1, login, n)
	if _, err := f.resolver.ResolveCommits(ctx, f.repoID, f.tag, "r"); err != nil {
		t.Fatal(err)
	}
	for _, h := range []string{h1, h2} {
		if got := f.authorOf(t, h); got != det {
			t.Errorf("commit %s attributed to %q, want the account's row %s", h[:2], got, det)
		}
	}
}

// L3 (d). A login no row holds is not counted as "only on soft-deleted
// rows": that count is of logins that ARE on rows, all soft-deleted.
func TestALoginOnNoRowIsNotCountedAsOnlyOnDeletedRows(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	f.row(t, f.tag+"-gone", f.tag+"-gone@example.org", 1)
	f.commit(t, "d1"+strings.Repeat("0", 38), f.tag+"-p@example.org", f.tag+"-nobody")
	f.commit(t, "d2"+strings.Repeat("0", 38), f.tag+"-q@example.org", f.tag+"-gone")
	got, err := f.resolver.store.BackfillCommitAuthorIDs(ctx, f.repoID)
	if err != nil {
		t.Fatal(err)
	}
	if got.LoginsOnlyOnDeletedRows != 1 || got.RowsOnlyOnDeletedRows != 1 {
		t.Errorf("logins only on deleted rows %d (commit rows %d), want 1 and 1: the login on no row is not one",
			got.LoginsOnlyOnDeletedRows, got.RowsOnlyOnDeletedRows)
	}
}
