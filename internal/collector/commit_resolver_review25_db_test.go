// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
)

// Review 25, H2. The commit resolver's address cache holds the row a run
// attributed an author's commits to; a merge (here the address search's
// link) then soft-deletes that row. The next run checks its caches against
// the merge epoch at its start, drops the entry and resolves the author's
// next commit to the row the merge kept; before, the cache handed the
// commit to the dead row.
func TestTheCommitResolverDropsACachedRowAMergeSoftDeleted(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	n := testAccountNumber()
	login := f.tag + "-merged"
	y := f.row(t, login, f.tag+"-y@example.org", 0)
	if _, err := f.pool.Exec(ctx, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 1, $2, $3)`, y, n, login); err != nil {
		t.Fatal(err)
	}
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
	addr := f.tag + "-author@example.org"
	h1, h2 := "b1"+strings.Repeat("0", 38), "b2"+strings.Repeat("0", 38)
	f.commit(t, h1, addr, "")
	f.apiAccount(h1, login, n)
	if _, err := f.resolver.ResolveCommits(ctx, f.repoID, f.tag, "r"); err != nil {
		t.Fatal(err)
	}
	if got := f.authorOf(t, h1); got != y {
		t.Fatalf("the first commit is attributed to %q, want the row the identity row is on (%s)", got, y)
	}
	// The merge: the row at the account's derived id appears, and the
	// address search links an address row to the account. The derived-id
	// row wins (the one winner rule); Y is soft-deleted.
	if _, err := f.pool.Exec(ctx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_user_id, gh_login, cntrb_deleted) VALUES ($1::uuid, '', $2, $3, 0)`, det, n, login); err != nil {
		t.Fatal(err)
	}
	z := f.row(t, "", f.tag+"-z@example.org", 0)
	if err := f.resolver.store.LinkContributorToGitHubUser(ctx, z, login, n); err != nil {
		t.Fatal(err)
	}
	// The author's next commit, by the same address; the API has no answer
	// for it, so only the cache or the address lookup can attribute it.
	f.commit(t, h2, addr, "")
	res, err := f.resolver.ResolveCommits(ctx, f.repoID, f.tag, "r")
	if err != nil {
		t.Fatal(err)
	}
	if got := f.authorOf(t, h2); got != det {
		t.Errorf("the second commit is attributed to %q, want the row the merge kept (%s); Y is %s", got, det, y)
	}
	if res.CachedRowsMergedAway == 0 {
		t.Errorf("the run dropped no cache entry")
	}
}
