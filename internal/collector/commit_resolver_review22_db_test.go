// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"strings"
	"testing"
)

// Review 22, F8. The refusal of an account's upsert is kept for the
// author's later commits in the run: two commits by ONE address of an
// account whose identity row is on a soft-deleted row. The second commit is
// answered by the address cache; it is counted like the first, and nothing
// is written for it (before, it went to the alias step, which wrote the
// address as an alias of whatever live row the login named).
func TestARefusedAccountStaysRefusedForTheAuthorsLaterCommits(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	n := testAccountNumber()
	login := f.tag + "-dl2"
	dead := f.row(t, login, f.tag+"-dead@example.org", 1)
	if _, err := f.pool.Exec(ctx, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 1, $2, $3)`, dead, n, login); err != nil {
		t.Fatal(err)
	}
	// A live row with the login and no number, which the alias step would
	// name for (login, n).
	live := f.row(t, login, f.tag+"-live@example.org", 0)
	addr := f.tag + "-same@example.org"
	h1, h2 := "e1"+strings.Repeat("0", 38), "e2"+strings.Repeat("0", 38)
	f.commit(t, h1, addr, "")
	f.commit(t, h2, addr, "")
	f.apiAccount(h1, login, n)
	res, err := f.resolver.ResolveCommits(ctx, f.repoID, f.tag, "r")
	if err != nil {
		t.Fatal(err)
	}
	if res.AccountsOnDeletedRows != 2 {
		t.Errorf("accounts on deleted rows %d, want 2 (both commits)", res.AccountsOnDeletedRows)
	}
	var aliases int
	if err := f.pool.QueryRow(ctx, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, addr).Scan(&aliases); err != nil {
		t.Fatal(err)
	}
	if aliases != 0 {
		t.Errorf("the address was written as an alias (%d rows; the live row of the login is %s)", aliases, live)
	}
	// (The commits keep their login; the login backfill attributes them to
	// the one live row that carries it, as it does any login-only commit.)
}
