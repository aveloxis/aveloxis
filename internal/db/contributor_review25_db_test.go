// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// The cases review 25 found, each held as a permanent test: the operator
// merge's loser carrying another account (H1), cached contributor ids a
// merge soft-deleted (H2, the merge epoch), and a link candidate that may
// not lose carrying the account (L1). The contention mix of review 25 is
// in contributor_review25_mix_db_test.go.

// liveRowsOfForge is how many live rows carry a forge user: by the mirror
// number, an identity row, or the derived id.
func liveRowsOfForge(t *testing.T, store *PostgresStore, p int16, uid int64) int64 {
	t.Helper()
	// The number mirror of the account's server: gh_user_id is platform 1's
	// and gl_id platform 2's; another server has none (the forge-instances release's rule).
	mirror := "FALSE"
	switch p {
	case int16(model.PlatformGitHub):
		mirror = "c.gh_user_id = $1"
	case int16(model.PlatformGitLab):
		mirror = "c.gl_id = $1"
	}
	return pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors c WHERE COALESCE(c.cntrb_deleted,0)=0
		AND (`+mirror+` OR c.cntrb_id = $2::uuid OR EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities i
			WHERE i.cntrb_id=c.cntrb_id AND i.platform_id=$3 AND i.platform_user_id=$1))`, uid, detID(p, uid), p)
}

// sampled says whether the operator command's sample holds a pair.
func sampled(t *testing.T, store *PostgresStore, loser, winner string) bool {
	t.Helper()
	pairs, err := SampleCntrbIDCollisions(context.Background(), store, 1_000_000)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pairs {
		if p.LoserID == loser && p.WinnerID == winner {
			return true
		}
	}
	return false
}

// H1. A loser that carries another account's numbered identity row is
// never merged by the operator command: not sampled (so it cannot hold the
// command's loop), counted under its own name, and refused by the merge of
// one pair as well. Three shapes: a random-id loser with a GitLab account,
// the GitLab account's OWN derived row as the loser, and a random-id loser
// with two GitHub accounts.
func TestTheOperatorMergeNeverTakesALoserThatCarriesAnotherAccount(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	// The other account's live rows are what they were (each fixture has it
	// on the loser and on its own derived row already: the shape the
	// command must not make worse); the loser stays live.
	check := func(t *testing.T, pair CntrbIDCollision, other int16, otherUID int64) {
		t.Helper()
		otherBefore := liveRowsOfForge(t, store, other, otherUID)
		if sampled(t, store, pair.LoserID, pair.WinnerID) {
			t.Errorf("the sample holds the pair")
		}
		if n, err := CountCntrbIDCollisionsLoserCarriesAnotherAccount(ctx, store); err != nil || n < 1 {
			t.Errorf("the count of pairs left is %d (%v), want at least this one", n, err)
		}
		if err := mergeOnePair(ctx, store, pair); !errors.Is(err, ErrCollisionPairChanged) {
			t.Errorf("the merge of the pair returned %v, want ErrCollisionPairChanged", err)
		}
		if deletedFlag(t, store, pair.LoserID) != 0 {
			t.Errorf("the loser was soft-deleted")
		}
		if l := liveRowsOfForge(t, store, other, otherUID); l != otherBefore {
			t.Errorf("the other account went from %d to %d live rows", otherBefore, l)
		}
		if gitHubNumbersOn(t, store, pair.WinnerID) > 1 {
			t.Errorf("the winner carries two GitHub accounts")
		}
	}
	t.Run("a random-id loser with a GitLab account", func(t *testing.T) {
		tag, a := pathsTag("r25-h1a"), smallUserID()
		g := mixGitLabNumber(t, store, 600_000, 1000)
		l, da, dg := uuid.New().String(), detID(1, a), detID(2, g)
		seedRow(t, store, l, tag, tag+"@example.org", 0, nil, nil, "", "")
		seedIdentity(t, store, l, model.PlatformGitHub, a, tag, "")
		seedIdentity(t, store, l, model.PlatformGitLab, g, tag, "")
		seedRow(t, store, da, "", "", 0, a, nil, tag, "")
		seedRow(t, store, dg, "", "", 0, nil, g, "", tag)
		check(t, CntrbIDCollision{LoserID: l, LoserLogin: tag, WinnerID: da, PlatformID: 1, PlatformUserID: a}, 2, g)
		if got := ownerOf(t, store, model.PlatformGitLab, g); got != l {
			t.Errorf("the GitLab identity row moved to %q", got)
		}
	})
	t.Run("the GitLab account's own derived row as the loser", func(t *testing.T) {
		tag, a := pathsTag("r25-h1b"), smallUserID()
		g := mixGitLabNumber(t, store, 700_000, 1000)
		dg, da := detID(2, g), detID(1, a)
		seedRow(t, store, dg, tag, tag+"@example.org", 0, nil, g, "", tag)
		seedIdentity(t, store, dg, model.PlatformGitLab, g, tag, "")
		seedIdentity(t, store, dg, model.PlatformGitHub, a, tag, "")
		seedRow(t, store, da, "", "", 0, a, nil, tag, "")
		check(t, CntrbIDCollision{LoserID: dg, LoserLogin: tag, WinnerID: da, PlatformID: 1, PlatformUserID: a}, 2, g)
	})
	t.Run("a random-id loser with two GitHub accounts", func(t *testing.T) {
		tag, a, b := pathsTag("r25-h1c"), smallUserID(), smallUserID()
		l, da, db := uuid.New().String(), detID(1, a), detID(1, b)
		seedRow(t, store, l, tag, tag+"@example.org", 0, nil, nil, "", "")
		seedIdentity(t, store, l, model.PlatformGitHub, a, tag, "")
		seedIdentity(t, store, l, model.PlatformGitHub, b, tag+"-b", "")
		seedRow(t, store, da, "", "", 0, a, nil, tag, "")
		seedRow(t, store, db, "", "", 0, b, nil, tag+"-b", "")
		check(t, CntrbIDCollision{LoserID: l, LoserLogin: tag, WinnerID: da, PlatformID: 1, PlatformUserID: a}, 1, b)
		check(t, CntrbIDCollision{LoserID: l, LoserLogin: tag, WinnerID: db, PlatformID: 1, PlatformUserID: b}, 1, a)
		if gitHubNumbersOn(t, store, da) != 1 || gitHubNumbersOn(t, store, db) != 1 {
			t.Errorf("a derived row carries two GitHub accounts")
		}
	})
}

// H1, the count. The pairs left because the loser carries another account
// are counted, and a pair the command merges is not among them: seeding one
// leaves the count as it was. (The count reads the whole table; this
// package's tests run one at a time, and only they make such pairs.)
func TestThePairsLeftAreOnlyTheOnesWhoseLoserCarriesAnotherAccount(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	before, err := CountCntrbIDCollisionsLoserCarriesAnotherAccount(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	tag, a := pathsTag("r25-leftcount"), smallUserID()
	l, da := uuid.New().String(), detID(1, a)
	seedRow(t, store, l, tag, tag+"@example.org", 0, nil, nil, "", "")
	seedIdentity(t, store, l, model.PlatformGitHub, a, tag, "")
	seedRow(t, store, da, "", "", 0, a, nil, tag, "")
	if !sampled(t, store, l, da) {
		t.Fatalf("the mergeable pair is not sampled: the fixture is not the case")
	}
	if after, err := CountCntrbIDCollisionsLoserCarriesAnotherAccount(ctx, store); err != nil || after != before {
		t.Errorf("the count of pairs left went from %d to %d (%v) for a pair the command merges", before, after, err)
	}
}

// H1, the move. The operator merge moves the pair's identity row and no
// other: an unnumbered identity row of the loser (user number 0, written
// by releases before 0.29.278) stays where it is.
func TestTheOperatorMergeMovesOnlyThePairsIdentityRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, a := pathsTag("r25-moveonly"), smallUserID()
	l, da := uuid.New().String(), detID(1, a)
	seedRow(t, store, l, tag, tag+"@example.org", 0, nil, nil, "", "")
	seedIdentity(t, store, l, model.PlatformGitHub, a, tag, "")
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 2, 0, $2)`, l, tag+"-unnumbered")
	seedRow(t, store, da, "", "", 0, a, nil, tag, "")
	if err := mergeOnePair(ctx, store, CntrbIDCollision{LoserID: l, LoserLogin: tag, WinnerID: da, PlatformID: 1, PlatformUserID: a}); err != nil {
		t.Fatal(err)
	}
	if got := ownerOf(t, store, model.PlatformGitHub, a); got != da {
		t.Errorf("the pair's identity row is on %q, want the winner", got)
	}
	if got := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid AND platform_user_id = 0`, l); got != 1 {
		t.Errorf("the loser's unnumbered identity row moved (%d left on the loser)", got)
	}
}

// The operator merge reads its pair under the rows' locks. Another session
// holds the loser's row and gives it a GitLab account's identity row; the
// merge waits for that session, then finds the pair changed and writes
// nothing. A merge that read the pair before the lock moved on with it and
// soft-deleted the loser with the GitLab account on it.
func TestTheOperatorMergeReadsItsPairUnderTheLocks(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, a := pathsTag("r25-mergelock"), smallUserID()
	g := mixGitLabNumber(t, store, 650_000, 1000)
	l, da := uuid.New().String(), detID(1, a)
	seedRow(t, store, l, tag, tag+"@example.org", 0, nil, nil, "", "")
	seedIdentity(t, store, l, model.PlatformGitHub, a, tag, "")
	seedRow(t, store, da, "", "", 0, a, nil, tag, "")
	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(ctx) }()
	if _, err := held.Exec(ctx, lockContributorRowSQL, l); err != nil {
		t.Fatal(err)
	}
	done, ended := make(chan error, 1), make(chan struct{})
	go func() {
		done <- mergeOnePair(ctx, store, CntrbIDCollision{LoserID: l, LoserLogin: tag, WinnerID: da, PlatformID: 1, PlatformUserID: a})
		close(ended)
	}()
	// Whatever statement of the merge meets the held row.
	if !awaitLockWaiters(t, store, "aveloxis_data.contributors", 1, ended) {
		t.Fatalf("the merge did not wait for the held row: %v", <-done)
	}
	if _, err := held.Exec(ctx, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 2, $2, $3)`, l, g, tag); err != nil {
		t.Fatal(err)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := awaitResult(t, "the merge", done); !errors.Is(err, ErrCollisionPairChanged) {
		t.Errorf("the merge returned %v, want ErrCollisionPairChanged", err)
	}
	if deadIdentities(t, store, 2, g) != 0 || deletedFlag(t, store, l) != 0 {
		t.Errorf("the loser was soft-deleted with the GitLab account on it")
	}
}

// L1. Two candidates carry another forge's account each (neither may
// lose); one of them carries the linked account too and is not the winner.
// The link writes nothing: typed, stamped.
func TestALinkWritesNothingWhenAKeptCandidateCarriesTheAccount(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, a := pathsTag("r25-l1"), smallUserID()
	g1, g2 := mixGitLabNumber(t, store, 810_000, 1000), mixGitLabNumber(t, store, 820_000, 1000)
	o1, o2, z := uuid.New().String(), uuid.New().String(), uuid.New().String()
	seedRow(t, store, o1, tag, tag+"-o1@example.org", 0, nil, g1, "", tag)
	seedIdentity(t, store, o1, model.PlatformGitHub, a, tag, "")
	seedIdentity(t, store, o1, model.PlatformGitLab, g1, tag, "")
	seedRow(t, store, o2, tag+"-2", tag+"-o2@example.org", 0, a, g2, tag, tag+"-2")
	seedIdentity(t, store, o2, model.PlatformGitLab, g2, tag+"-2", "")
	removeContributors(t, store, detID(1, a))
	seedRow(t, store, z, "", tag+"-z@example.net", 0, nil, nil, "", "")
	before, lb := everythingOf(t, store, z), liveRowsOf(t, store, a)
	err := store.LinkContributorToGitHubUser(ctx, z, tag, a)
	if !errors.Is(err, ErrAccountIsOnARowTheLinkCannotTake) {
		t.Errorf("the link returned %v, want ErrAccountIsOnARowTheLinkCannotTake", err)
	}
	if diff := columnsChanged(before, everythingOf(t, store, z), "cntrb_last_search_attempted_at"); len(diff) != 0 {
		t.Errorf("the link changed %v on the linked row", diff)
	}
	if got := pathsText(t, store, `SELECT (cntrb_last_search_attempted_at IS NOT NULL)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, z); got != "true" {
		t.Errorf("the attempt was not stamped")
	}
	if l := liveRowsOf(t, store, a); l != lb {
		t.Errorf("the account went from %d to %d live rows", lb, l)
	}
}

// H2, the epoch. Every merge that soft-deletes a contributor bumps the
// merge epoch, in its own transaction: the link, the rename and the
// operator merge; a link that merges nothing does not.
func TestEveryMergeBumpsTheMergeEpoch(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	epoch := func() int64 {
		t.Helper()
		e, err := store.MergeEpoch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return e
	}
	// Each case seeds the account's identity row on Y and its number on the
	// row at its derived id, so that each merge has a loser.
	seed := func(t *testing.T, what string) (tag string, n int64, y, d string) {
		tag, n = pathsTag(what), smallUserID()
		y, d = uuid.New().String(), detID(1, n)
		seedRow(t, store, y, tag, tag+"-y@example.org", 0, n, nil, tag, "")
		seedIdentity(t, store, y, model.PlatformGitHub, n, tag, "")
		seedRow(t, store, d, "", "", 0, n, nil, tag, "")
		return tag, n, y, d
	}
	for _, c := range []struct {
		name  string
		merge func(t *testing.T) error
	}{
		{"the link", func(t *testing.T) error {
			tag, n, _, _ := seed(t, "r25-epoch-link")
			z := uuid.New().String()
			seedRow(t, store, z, "", tag+"-z@example.org", 0, nil, nil, "", "")
			return store.LinkContributorToGitHubUser(ctx, z, tag, n)
		}},
		{"the rename", func(t *testing.T) error {
			tag, n, y, _ := seed(t, "r25-epoch-rename")
			return store.RenameContributorGhLogin(ctx, y, tag+"-new", n)
		}},
		{"the operator merge", func(t *testing.T) error {
			tag, n, y, d := seed(t, "r25-epoch-merge")
			return mergeOnePair(ctx, store, CntrbIDCollision{LoserID: y, LoserLogin: tag, WinnerID: d, PlatformID: 1, PlatformUserID: n})
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			before := epoch()
			if err := c.merge(t); err != nil {
				t.Fatal(err)
			}
			if after := epoch(); after <= before {
				t.Errorf("the epoch is %d after the merge, was %d", after, before)
			}
		})
	}
	t.Run("a link that merges nothing", func(t *testing.T) {
		tag, n := pathsTag("r25-epoch-none"), smallUserID()
		z := uuid.New().String()
		seedRow(t, store, z, "", tag+"@example.org", 0, nil, nil, "", "")
		removeContributors(t, store, detID(1, n))
		// Other tests merge meanwhile; this statement only checks that the
		// link itself sent no bump, so it reads the link's statements.
		traced, sent := tracedStore(t, store)
		sent.take()
		if err := traced.LinkContributorToGitHubUser(ctx, z, tag, n); err != nil {
			t.Fatal(err)
		}
		for _, st := range sent.take() {
			if st == "bump merge epoch" {
				t.Errorf("a link that merged nothing bumped the epoch")
			}
		}
	})
}

// H2, the resolver. A resolver that resolved an account before a link
// merged the row it named away keeps that row in its cache; at its next
// batch (SyncMergeEpoch) it finds the epoch moved, drops the dead row, and
// resolves the account to the row the merge kept.
func TestTheResolverCacheDropsARowAMergeSoftDeleted(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, n := pathsTag("r25-cache"), smallUserID()
	y, d, z := uuid.New().String(), detID(1, n), uuid.New().String()
	seedRow(t, store, y, tag, tag+"-y@example.org", 0, nil, nil, "", "")
	seedIdentity(t, store, y, model.PlatformGitHub, n, tag, "")
	seedRow(t, store, z, "", tag+"-z@example.org", 0, nil, nil, "", "")
	removeContributors(t, store, d)
	res := NewContributorResolver(store)
	if _, err := res.SyncMergeEpoch(ctx); err != nil {
		t.Fatal(err)
	}
	first, err := res.Resolve(ctx, 1, n, tag, "", "", "", "", "N", "User")
	if err != nil || first != y {
		t.Fatalf("Resolve = (%s, %v), want %s", first, err, y)
	}
	seedRow(t, store, d, "", "", 0, n, nil, tag, "")
	if err := store.LinkContributorToGitHubUser(ctx, z, tag, n); err != nil {
		t.Fatal(err)
	}
	dropped, err := res.SyncMergeEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if dropped != 1 || res.StaleDropped != 1 {
		t.Errorf("SyncMergeEpoch dropped %d (StaleDropped %d), want 1", dropped, res.StaleDropped)
	}
	again, err := res.Resolve(ctx, 1, n, tag, "", "", "", "", "N", "User")
	if err != nil || again != d {
		t.Errorf("Resolve after the merge = (%s, %v), want the derived-id row %s", again, err, d)
	}
	// Nothing moved since: the next batch's check costs one read and drops
	// nothing.
	if dropped, err := res.SyncMergeEpoch(ctx); err != nil || dropped != 0 {
		t.Errorf("a second check dropped %d (%v)", dropped, err)
	}
}
