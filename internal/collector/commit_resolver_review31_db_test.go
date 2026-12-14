// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// countingSearchClient answers every search with no hit and counts them.
type countingSearchClient struct{ users, commits atomic.Int64 }

func (c *countingSearchClient) SearchUserByEmail(context.Context, string) (string, int64, error) {
	c.users.Add(1)
	return "", 0, nil
}

func (c *countingSearchClient) SearchCommitByAuthorEmail(context.Context, string) (string, int64, error) {
	c.commits.Add(1)
	return "", 0, nil
}

// Review 31, R31-1. A run of 1,500 commits, half by three authors the forge
// cannot resolve and half by one author whose row is known, with the merge
// epoch moving before every batch (an operator merge or the address
// search's link running elsewhere). The cached misses carry no contributor
// id: the check neither counts them toward its bound nor drops them, so
// each unresolvable author costs its searches once in the run, as before
// the epoch check existed (3 user searches and 3 commit searches). Before
// this, about 500 resolved commits made every moved epoch drop everything,
// and each such author was searched again at every batch.
func TestAMovedEpochDoesNotSendTheSearchesOfCachedMissesAgain(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	cs := &countingSearchClient{}
	f.resolver.searchClient = cs
	res := &ResolveResult{}
	const authors = 3
	known := f.tag + "-known@example.org"
	f.row(t, f.tag+"-known", known, 0)
	for i := 0; i < 1500; i++ {
		if i%commitEpochCheckEvery == 0 {
			if _, err := f.pool.Exec(ctx, `INSERT INTO aveloxis_ops.program_markers (marker, rows_done) VALUES ('contributor-merge-epoch', 1)
				ON CONFLICT (marker) DO UPDATE SET rows_done = program_markers.rows_done + 1, updated_at = NOW()`); err != nil {
				t.Fatal(err)
			}
			f.resolver.syncCaches(ctx, res)
		}
		email := fmt.Sprintf("%s-a%d@example.org", f.tag, i%authors)
		if i%2 == 1 {
			email = known
		}
		c := unresolvedCommit{Hash: fmt.Sprintf("%040x", i+1), Email: email}
		if _, _, err := f.resolver.resolveOne(ctx, f.repoID, f.tag, "r", c, res); err != nil {
			t.Fatal(err)
		}
	}
	if u, c := cs.users.Load(), cs.commits.Load(); u != authors || c != authors {
		t.Errorf("%d user searches and %d commit searches for %d unresolvable authors, want %d of each", u, c, authors, authors)
	}
	if res.CachedRowsMergedAway != 0 {
		t.Errorf("%d cache entries dropped; no merge took the known row", res.CachedRowsMergedAway)
	}
}

// Review 31, R31-4. The account's row is soft-deleted by a merge while the
// commit resolver writes it; the alias step finds it dead. The resolver then
// knows the id is dead: ensureContributor returns no id (nothing to
// attribute or cache), and the refusal is counted.
func TestEnsureContributorReturnsNoIDForARowMergedAwayDuringItsWrite(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	n := testAccountNumber()
	login := f.tag + "-racing"
	y := f.row(t, login, f.tag+"-y@example.org", 0)
	if _, err := f.pool.Exec(ctx, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 1, $2, $3)`, y, n, login); err != nil {
		t.Fatal(err)
	}
	held, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(ctx) }()
	if _, err := held.Exec(ctx, `SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid FOR UPDATE`, y); err != nil {
		t.Fatal(err)
	}
	res := &ResolveResult{}
	type out struct {
		id  string
		err error
	}
	done := make(chan out, 1)
	go func() {
		id, err := f.resolver.ensureContributor(ctx, login, n, f.tag+"-commit@example.org", res)
		done <- out{id, err}
	}()
	// Wait until the upsert waits for the held row.
	for waited := false; !waited; {
		var k int
		if err := f.pool.QueryRow(ctx, `SELECT COUNT(*) FROM pg_stat_activity WHERE datname = current_database()
			AND wait_event_type = 'Lock' AND position('aveloxis_data.contributors' in query) > 0`).Scan(&k); err != nil {
			t.Fatal(err)
		}
		select {
		case o := <-done:
			t.Fatalf("ensureContributor returned (%q, %v) before it met the held row", o.id, o.err)
		default:
		}
		waited = k > 0
		if !waited {
			time.Sleep(5 * time.Millisecond) // a poll of pg_stat_activity, not an order
		}
	}
	if _, err := held.Exec(ctx, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, y); err != nil {
		t.Fatal(err)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	o := <-done
	if o.id != "" || o.err != nil {
		t.Errorf("ensureContributor returned (%q, %v), want no id and no error for a row merged away during its write", o.id, o.err)
	}
	if res.AliasesOnMergedRows != 1 {
		t.Errorf("aliases not written for a merged row: %d, want 1", res.AliasesOnMergedRows)
	}
}

// Review 31, R31-1, past the bound: more distinct ids than one batch's
// worth, and cached misses beside them. A moved epoch drops every entry that
// carries an id and keeps every miss (the commit resolver's cached "not
// found" and its refusals).
func TestAMovedEpochPastTheBoundKeepsTheCachedMisses(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	res := &ResolveResult{}
	f.resolver.syncCaches(ctx, res) // learn the epoch
	for i := 0; i <= db.MergeEpochRevalidateMax; i++ {
		f.resolver.emailCache[fmt.Sprintf("%s-%d@example.org", f.tag, i)] = commitAuthor{login: "x", cntrbID: fmt.Sprintf("00000000-0000-4000-8000-%012d", i)}
	}
	const misses = 7
	for i := 0; i < misses; i++ {
		f.resolver.emailCache[fmt.Sprintf("%s-miss-%d@example.org", f.tag, i)] = commitAuthor{}
		f.resolver.hashCache[fmt.Sprintf("%040x", i)] = commitAuthor{}
	}
	if _, err := f.pool.Exec(ctx, `INSERT INTO aveloxis_ops.program_markers (marker, rows_done) VALUES ('contributor-merge-epoch', 1)
		ON CONFLICT (marker) DO UPDATE SET rows_done = program_markers.rows_done + 1, updated_at = NOW()`); err != nil {
		t.Fatal(err)
	}
	f.resolver.syncCaches(ctx, res)
	if len(f.resolver.emailCache) != misses || len(f.resolver.hashCache) != misses {
		t.Errorf("%d address and %d commit entries left, want the %d misses of each", len(f.resolver.emailCache), len(f.resolver.hashCache), misses)
	}
	if res.CachedRowsMergedAway != db.MergeEpochRevalidateMax+1 {
		t.Errorf("%d entries counted dropped, want %d", res.CachedRowsMergedAway, db.MergeEpochRevalidateMax+1)
	}
}

// Review 34, R34-2. More cached misses than one batch's worth beside a few
// entries with ids: a moved epoch checks the few ids (the misses are not
// counted toward the bound), drops nothing (the rows are live), and a miss
// asked again sends no search.
func TestManyCachedMissesDoNotMakeASmallCacheOfIdsLarge(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	cs := &countingSearchClient{}
	f.resolver.searchClient = cs
	res := &ResolveResult{}
	f.resolver.syncCaches(ctx, res) // learn the epoch
	for i := 0; i < 3; i++ {
		id := f.row(t, fmt.Sprintf("%s-known%d", f.tag, i), fmt.Sprintf("%s-known%d@example.org", f.tag, i), 0)
		f.resolver.emailCache[fmt.Sprintf("%s-known%d@example.org", f.tag, i)] = commitAuthor{login: "x", cntrbID: id}
	}
	for i := 0; i <= db.MergeEpochRevalidateMax; i++ {
		f.resolver.emailCache[fmt.Sprintf("%s-miss%d@example.org", f.tag, i)] = commitAuthor{}
	}
	before := len(f.resolver.emailCache)
	if _, err := f.pool.Exec(ctx, `INSERT INTO aveloxis_ops.program_markers (marker, rows_done) VALUES ('contributor-merge-epoch', 1)
		ON CONFLICT (marker) DO UPDATE SET rows_done = program_markers.rows_done + 1, updated_at = NOW()`); err != nil {
		t.Fatal(err)
	}
	f.resolver.syncCaches(ctx, res)
	if len(f.resolver.emailCache) != before || res.CachedRowsMergedAway != 0 {
		t.Errorf("%d of %d entries left, %d dropped; want none dropped (3 live ids, the rest misses)", len(f.resolver.emailCache), before, res.CachedRowsMergedAway)
	}
	c := unresolvedCommit{Hash: fmt.Sprintf("%040x", 77), Email: fmt.Sprintf("%s-miss0@example.org", f.tag)}
	if _, _, err := f.resolver.resolveOne(ctx, f.repoID, f.tag, "r", c, res); err != nil {
		t.Fatal(err)
	}
	if u, s := cs.users.Load(), cs.commits.Load(); u != 0 || s != 0 {
		t.Errorf("a cached miss was searched again: %d user and %d commit searches", u, s)
	}
}
