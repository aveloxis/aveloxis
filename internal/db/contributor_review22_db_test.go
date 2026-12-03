// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
	"github.com/google/uuid"
)

// The cases review 22 found, each held as a permanent test: one winner
// rule for every merge of one account's rows (F1), the operator merge
// re-checking its pair under the rows' locks and retrying its deadlocks
// (F1, F5), a soft-deleted caller row (F2), a merge loser that carries
// another forge's identity (F3), the shape of a row that carries two
// accounts (F4), the link's deadlocks with the link and the rename (F7),
// and the extended contention mix with and without the operator merge.

// deadIdentities is how many identity rows of a forge user are on
// soft-deleted rows.
func deadIdentities(t *testing.T, store *PostgresStore, p int16, n int64) int64 {
	t.Helper()
	return pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributor_identities i
		JOIN aveloxis_data.contributors c ON c.cntrb_id = i.cntrb_id
		WHERE i.platform_id = $1 AND i.platform_user_id = $2 AND COALESCE(c.cntrb_deleted, 0) <> 0`, p, n)
}

func deletedFlag(t *testing.T, store *PostgresStore, id string) int64 {
	t.Helper()
	return pathsInt(t, store, `SELECT COALESCE(cntrb_deleted, 0)::bigint FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
}

// retriesIn is how many deadlock retries the store logged.
func retriesIn(bufs []*bytes.Buffer) int {
	n := 0
	for _, b := range bufs {
		n += strings.Count(b.String(), "deadlock or serialization failure")
	}
	return n
}

// F1 (a). One rule decides which of one account's rows survives a merge,
// for the link, the rename and the operator's merge-cntrb-collisions: each
// reaches mergeWinner, and nothing else picks a winner.
func TestEveryMergeOfOneAccountsRowsUsesOneWinnerRule(t *testing.T) {
	for sig, want := range map[string]string{
		"func (s *PostgresStore) LinkContributorToGitHubUser(": "mergePlan(",
		"func (s *PostgresStore) RenameContributorGhLogin(":    "mergePlan(",
		"func mergePlan(":        "mergeWinner(",
		"func mergeOnePairOnce(": "mergeWinner(",
	} {
		if body := srctest.PackageFunc(t, "internal/db", sig); !strings.Contains(body, want) {
			t.Errorf("%s does not reach %s", sig, want)
		}
	}
	if strings.Contains(srctest.PackageSource(t, "internal/db", 50), "func pickMergeWinner(") {
		t.Error("a second winner rule (pickMergeWinner) is back")
	}
}

// F1 (a), the rule. The link merges the row at the account's derived id
// and the row its identity row is on: the derived-id row wins, and the
// identity row moves to it with the merge.
func TestTheLinkKeepsTheDerivedRowAndMovesTheIdentityRowToIt(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, n := pathsTag("r22-rule"), smallUserID()
	y, d, z := uuid.New().String(), detID(1, n), uuid.New().String()
	seedRow(t, store, y, tag, tag+"-y@example.org", 0, nil, nil, "", "")
	seedIdentity(t, store, y, model.PlatformGitHub, n, tag, "")
	seedRow(t, store, d, "", "", 0, n, nil, tag, "")
	seedRow(t, store, z, "", tag+"-z@example.org", 0, nil, nil, "", "")
	if err := store.LinkContributorToGitHubUser(ctx, z, tag, n); err != nil {
		t.Fatal(err)
	}
	if got := ownerOf(t, store, model.PlatformGitHub, n); got != d {
		t.Errorf("the identity row is on %q, want the derived-id row %s", got, d)
	}
	if deletedFlag(t, store, d) != 0 || deletedFlag(t, store, y) == 0 || deletedFlag(t, store, z) == 0 {
		t.Errorf("deleted flags d=%d y=%d z=%d, want the derived-id row alone live",
			deletedFlag(t, store, d), deletedFlag(t, store, y), deletedFlag(t, store, z))
	}
	if live := liveRowsOf(t, store, n); live != 1 {
		t.Errorf("the account is on %d live rows, want 1", live)
	}
}

// F1 (b). The operator's merge sampled a pair (the identity row's row Y,
// the derived-id row D); the link then merged them (and the address row).
// The merge finds the pair changed under its locks and writes nothing; the
// account stays on one live row with its identity row.
func TestTheOperatorMergeSkipsAPairTheLinkMergedSinceItsSample(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, n := pathsTag("r22-opmerge"), smallUserID()
	y, d, z := uuid.New().String(), detID(1, n), uuid.New().String()
	seedRow(t, store, y, tag, tag+"-y@example.org", 0, nil, nil, "", "")
	seedIdentity(t, store, y, model.PlatformGitHub, n, tag, "")
	seedRow(t, store, d, "", "", 0, n, nil, tag, "")
	seedRow(t, store, z, "", tag+"-z@example.org", 0, nil, nil, "", "")
	pair := CntrbIDCollision{LoserID: y, LoserLogin: tag, WinnerID: d, PlatformID: 1, PlatformUserID: n}
	if err := store.LinkContributorToGitHubUser(ctx, z, tag, n); err != nil {
		t.Fatal(err)
	}
	if err := mergeOnePair(ctx, store, pair); !errors.Is(err, ErrCollisionPairChanged) {
		t.Errorf("the merge returned %v, want ErrCollisionPairChanged", err)
	}
	if dead := deadIdentities(t, store, 1, n); dead != 0 {
		t.Errorf("the account's identity row is on a soft-deleted row")
	}
	if live := liveRowsOf(t, store, n); live != 1 {
		t.Errorf("the account is on %d live rows, want 1", live)
	}
	// A pair that is still what was sampled is merged as the command always
	// did: the identity rows go to the derived-id row.
	tag2, m := pathsTag("r22-opmerge-ok"), smallUserID()
	y2, d2 := uuid.New().String(), detID(1, m)
	seedRow(t, store, y2, tag2, tag2+"@example.org", 0, nil, nil, "", "")
	seedIdentity(t, store, y2, model.PlatformGitHub, m, tag2, "")
	seedRow(t, store, d2, "", "", 0, m, nil, tag2, "")
	if err := mergeOnePair(ctx, store, CntrbIDCollision{LoserID: y2, LoserLogin: tag2, WinnerID: d2, PlatformID: 1, PlatformUserID: m}); err != nil {
		t.Fatal(err)
	}
	if got := ownerOf(t, store, model.PlatformGitHub, m); got != d2 || deletedFlag(t, store, y2) == 0 {
		t.Errorf("a valid pair: identity on %q, loser deleted %d; want the derived row and 1", got, deletedFlag(t, store, y2))
	}
}

// F1 (b), the rule at the merge. A pair whose winner the rule does not
// keep (here neither row is at the account's derived id, and the identity
// row is on the loser, so the rule keeps the loser) is not merged: the
// merge is the rule's owner's, not its caller's (SR-18).
func TestTheOperatorMergeRefusesAPairTheWinnerRuleDoesNotKeep(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, n := pathsTag("r22-wrongpair"), smallUserID()
	y, w := uuid.New().String(), uuid.New().String()
	seedRow(t, store, y, tag, tag+"-y@example.org", 0, nil, nil, "", "")
	seedIdentity(t, store, y, model.PlatformGitHub, n, tag, "")
	seedRow(t, store, w, tag+"-w", tag+"-w@example.org", 0, nil, nil, "", "")
	removeContributors(t, store, detID(1, n))
	if err := mergeOnePair(ctx, store, CntrbIDCollision{LoserID: y, LoserLogin: tag, WinnerID: w, PlatformID: 1, PlatformUserID: n}); !errors.Is(err, ErrCollisionPairChanged) {
		t.Errorf("the merge returned %v, want ErrCollisionPairChanged", err)
	}
	if ownerOf(t, store, model.PlatformGitHub, n) != y || deletedFlag(t, store, y) != 0 {
		t.Errorf("the pair was merged")
	}
}

// F1 (a), the rename. The renamed row Y carries the account's identity row;
// the row at the account's derived id holds its number: the rename merges
// them, the derived-id row wins, and the identity row moves to it.
func TestTheRenameMovesTheIdentityRowToTheWinner(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, n := pathsTag("r22-rename-move"), smallUserID()
	y, d := uuid.New().String(), detID(1, n)
	seedRow(t, store, y, tag, tag+"-y@example.org", 0, n, nil, tag, "")
	seedIdentity(t, store, y, model.PlatformGitHub, n, tag, "")
	seedRow(t, store, d, "", "", 0, n, nil, tag, "")
	if err := store.RenameContributorGhLogin(ctx, y, tag+"-new", n); err != nil {
		t.Fatal(err)
	}
	if got := ownerOf(t, store, model.PlatformGitHub, n); got != d {
		t.Errorf("the identity row is on %q, want the derived-id row %s", got, d)
	}
	if deadIdentities(t, store, 1, n) != 0 || liveRowsOf(t, store, n) != 1 {
		t.Errorf("%d identity rows on dead rows, %d live rows", deadIdentities(t, store, 1, n), liveRowsOf(t, store, n))
	}
}

// F5. The operator merge and the link take the same two rows in opposite
// orders; the merge retries its deadlock and both end right.
func TestTheOperatorMergeRetriesItsDeadlock(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, n := pathsTag("r22-mergedl"), smallUserID()
	y, d := uuid.New().String(), detID(1, n)
	seedRow(t, store, y, tag, tag+"-y@example.org", 0, nil, nil, "", "")
	seedIdentity(t, store, y, model.PlatformGitHub, n, tag, "")
	seedRow(t, store, d, "", "", 0, n, nil, tag, "")
	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(ctx) }()
	// The merge waits on the lower id; the other session then takes the
	// higher id and asks for the lower one: a cycle once the hold ends.
	lo, hi := y, d
	if hi < lo {
		lo, hi = hi, lo
	}
	if _, err := held.Exec(ctx, lockContributorRowSQL, lo); err != nil {
		t.Fatal(err)
	}
	sm, bm := sessionStore(t, store)
	done, ended := make(chan error, 1), make(chan struct{})
	go func() {
		done <- mergeOnePair(ctx, sm, CntrbIDCollision{LoserID: y, LoserLogin: tag, WinnerID: d, PlatformID: 1, PlatformUserID: n})
		close(ended)
	}()
	if !awaitLockWaiters(t, store, "FOR UPDATE", 1, ended) {
		t.Fatalf("the merge did not wait: %v", <-done)
	}
	other, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Rollback(ctx) }()
	if _, err := other.Exec(ctx, lockContributorRowSQL, hi); err != nil {
		t.Fatal(err)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	// The merge now holds lo and waits for hi; this session asks for lo.
	awaitLockWaiters(t, store, "FOR UPDATE", 1, ended)
	_, lockErr := other.Exec(ctx, lockContributorRowSQL, lo)
	_ = other.Rollback(ctx)
	if err := awaitResult(t, "the merge", done); err != nil {
		t.Errorf("the merge failed: %v (the other session: %v)", err, lockErr)
	}
	if lockErr == nil && !strings.Contains(bm.String(), "deadlock or serialization failure") {
		t.Logf("the server chose the other session as the deadlock victim; the merge was not retried")
	}
	if got := ownerOf(t, store, model.PlatformGitHub, n); got != d || liveRowsOf(t, store, n) != 1 {
		t.Errorf("identity on %q, %d live rows; want the derived row and 1", got, liveRowsOf(t, store, n))
	}
}

// F2. A link or a rename for a row that is soft-deleted writes nothing of
// the account: a typed answer, and the link stamps the attempt.
func TestALinkOrRenameOfASoftDeletedRowWritesNothing(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	t.Run("the link", func(t *testing.T) {
		tag, n := pathsTag("r22-deadcaller"), smallUserID()
		z := uuid.New().String()
		seedRow(t, store, z, "", tag+"@example.org", 1, nil, nil, "", "")
		removeContributors(t, store, detID(1, n))
		before := everythingOf(t, store, z)
		if err := store.LinkContributorToGitHubUser(ctx, z, tag, n); !errors.Is(err, ErrContributorRowIsDeleted) {
			t.Errorf("the link returned %v, want ErrContributorRowIsDeleted", err)
		}
		if diff := columnsChanged(before, everythingOf(t, store, z), "cntrb_last_search_attempted_at"); len(diff) != 0 {
			t.Errorf("the link changed %v on the soft-deleted row", diff)
		}
		if ownerOf(t, store, model.PlatformGitHub, n) != "" {
			t.Errorf("an identity row was written")
		}
		if got := pathsText(t, store, `SELECT (cntrb_last_search_attempted_at IS NOT NULL)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, z); got != "true" {
			t.Errorf("the attempt was not stamped")
		}
	})
	t.Run("an earlier link of the batch merged it", func(t *testing.T) {
		tag, n1, n2 := pathsTag("r22-batchmerge"), smallUserID(), smallUserID()
		z1, z2 := uuid.New().String(), uuid.New().String()
		seedRow(t, store, z1, "", tag+"-1@example.org", 0, nil, nil, "", "")
		seedRow(t, store, z2, tag+"-l1", tag+"-2@example.org", 0, nil, nil, "", "")
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET data_collection_date = NOW() - interval '10 days' WHERE cntrb_id = $1::uuid`, z1)
		removeContributors(t, store, detID(1, n1), detID(1, n2))
		if err := store.LinkContributorToGitHubUser(ctx, z1, tag+"-l1", n1); err != nil {
			t.Fatal(err)
		}
		if deletedFlag(t, store, z2) == 0 {
			t.Fatalf("the first link did not merge z2: the fixture is not the case")
		}
		if err := store.LinkContributorToGitHubUser(ctx, z2, tag+"-l2", n2); !errors.Is(err, ErrContributorRowIsDeleted) {
			t.Errorf("the second link returned %v, want ErrContributorRowIsDeleted", err)
		}
		if dead := deadIdentities(t, store, 1, n2); dead != 0 || ownerOf(t, store, model.PlatformGitHub, n2) != "" {
			t.Errorf("account n2 was written (identity rows on dead rows %d)", dead)
		}
	})
	t.Run("the rename", func(t *testing.T) {
		tag, n := pathsTag("r22-deadrename"), smallUserID()
		row := uuid.New().String()
		seedRow(t, store, row, "", tag+"@example.org", 1, n, nil, tag, "")
		removeContributors(t, store, detID(1, n))
		before := everythingOf(t, store, row)
		if err := store.RenameContributorGhLogin(ctx, row, tag+"-new", n); !errors.Is(err, ErrContributorRowIsDeleted) {
			t.Errorf("the rename returned %v, want ErrContributorRowIsDeleted", err)
		}
		if diff := columnsChanged(before, everythingOf(t, store, row)); len(diff) != 0 {
			t.Errorf("the rename changed %v on the soft-deleted row", diff)
		}
		if ownerOf(t, store, model.PlatformGitHub, n) != "" {
			t.Errorf("an identity row was written")
		}
	})
}

// F3. A row that carries another account's numbered identity row (here a
// GitLab user's) is never a merge loser: the link merges around it and it
// stays live with that account on it.
func TestAMergeNeverSoftDeletesARowCarryingAnotherAccount(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, n := pathsTag("r22-glloser"), smallUserID()
	g := mixGitLabNumber(t, store, 500_000, 1000)
	x := adoptionHolder(t, store, tag, g)
	seedIdentity(t, store, x, model.PlatformGitLab, g, tag, tag+"-a@example.org")
	d := detID(1, n)
	seedRow(t, store, d, "", "", 0, n, nil, tag, "")
	seedIdentity(t, store, d, model.PlatformGitHub, n, tag, "")
	z := uuid.New().String()
	seedRow(t, store, z, "", tag+"-a@example.org", 0, nil, nil, "", "")
	if err := store.LinkContributorToGitHubUser(ctx, z, tag, n); err != nil {
		t.Fatal(err)
	}
	if deletedFlag(t, store, x) != 0 || deadIdentities(t, store, 2, g) != 0 {
		t.Errorf("X, which carries GitLab account %d, was soft-deleted", g)
	}
	if gitHubNumbersOn(t, store, x) != 0 {
		t.Errorf("X was given the GitHub account")
	}
	if live := liveRowsOf(t, store, n); live != 1 {
		t.Errorf("the GitHub account is on %d live rows, want 1", live)
	}
}

// F4. The shape of a row R that carries two accounts (R at A's derived id,
// mirror B, identity rows of A and B): the address search returns A, then
// B, for two address rows. R is no candidate (it carries another number),
// and the link writes nothing: neither account is put on a second row.
func TestALinkWritesNothingWhenTheAccountIsOnARowItCannotTake(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, a, b := pathsTag("r22-286"), smallUserID(), smallUserID()
	r := detID(1, a)
	seedRow(t, store, r, tag+"-a", tag+"-r@example.org", 0, b, nil, tag+"-b", "")
	seedIdentity(t, store, r, model.PlatformGitHub, a, tag+"-a", "")
	seedIdentity(t, store, r, model.PlatformGitHub, b, tag+"-b", "")
	removeContributors(t, store, detID(1, b))
	for _, c := range []struct {
		who, login string
		n          int64
	}{{"A", tag + "-a", a}, {"B", tag + "-b", b}} {
		z := uuid.New().String()
		seedRow(t, store, z, "", tag+"-"+c.who+"@example.net", 0, nil, nil, "", "")
		before := everythingOf(t, store, z)
		err := store.LinkContributorToGitHubUser(ctx, z, c.login, c.n)
		if !errors.Is(err, ErrAccountIsOnARowTheLinkCannotTake) {
			t.Errorf("%s: the link returned %v, want ErrAccountIsOnARowTheLinkCannotTake", c.who, err)
		}
		if diff := columnsChanged(before, everythingOf(t, store, z), "cntrb_last_search_attempted_at"); len(diff) != 0 {
			t.Errorf("%s: the link changed %v on the address row", c.who, diff)
		}
		if live := liveRowsOf(t, store, c.n); live != 1 {
			t.Errorf("%s: the account is on %d live rows, want 1 (R)", c.who, live)
		}
	}
}

// F7. The link against the rename, and the link against the link, each in
// the opposite lock order: the deadlocks are retried and every run ends
// with each account on one live row and no identity row on a dead row.
func TestTheLinksDeadlocksWithTheLinkAndTheRenameConverge(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	lockBoth := func(t *testing.T, ids ...string) (release func()) {
		t.Helper()
		held, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := held.Exec(ctx, `SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = ANY($1::uuid[]) FOR UPDATE`, ids); err != nil {
			t.Fatal(err)
		}
		return func() { _ = held.Rollback(ctx) }
	}
	retries := 0
	for i := 0; i < 3; i++ {
		tag, n := pathsTag("r22-lr"), smallUserID()
		x, z := uuid.New().String(), uuid.New().String()
		seedRow(t, store, x, tag, tag+"-x@example.org", 0, n, nil, tag, "")
		seedIdentity(t, store, x, model.PlatformGitHub, n, tag, "")
		seedRow(t, store, z, tag+"-2", tag+"-z@example.org", 0, nil, nil, "", "")
		removeContributors(t, store, detID(1, n))
		release := lockBoth(t, x, z)
		sl, bl := sessionStore(t, store)
		sr, br := sessionStore(t, store)
		ld, le := make(chan error, 1), make(chan struct{})
		rd := make(chan error, 1)
		go func() { ld <- sl.LinkContributorToGitHubUser(ctx, z, tag+"-2", n); close(le) }()
		go func() { rd <- sr.RenameContributorGhLogin(ctx, x, tag+"-2", n) }()
		awaitLockWaiters(t, store, "FOR UPDATE", 2, le)
		release()
		// The rename may merge z into x first; the link of z then answers
		// that its row is soft-deleted, and writes nothing.
		if err := awaitResult(t, "the link", ld); err != nil && !errors.Is(err, ErrContributorRowIsDeleted) {
			t.Errorf("link/rename run %d: the link failed: %v", i, err)
		}
		if err := awaitResult(t, "the rename", rd); err != nil {
			t.Errorf("link/rename run %d: the rename failed: %v", i, err)
		}
		retries += retriesIn([]*bytes.Buffer{bl, br})
		if liveRowsOf(t, store, n) != 1 || deadIdentities(t, store, 1, n) != 0 {
			t.Errorf("link/rename run %d: %d live rows, %d identity rows on dead rows", i, liveRowsOf(t, store, n), deadIdentities(t, store, 1, n))
		}
	}
	for i := 0; i < 3; i++ {
		tag, n1, n2 := pathsTag("r22-ll"), smallUserID(), smallUserID()
		z1, z2 := uuid.New().String(), uuid.New().String()
		seedRow(t, store, z1, tag+"-l2", tag+"-1@example.org", 0, nil, nil, "", "")
		seedRow(t, store, z2, tag+"-l1", tag+"-2@example.org", 0, nil, nil, "", "")
		removeContributors(t, store, detID(1, n1), detID(1, n2))
		release := lockBoth(t, z1, z2)
		s1, b1 := sessionStore(t, store)
		s2, b2 := sessionStore(t, store)
		d1, e1 := make(chan error, 1), make(chan struct{})
		d2 := make(chan error, 1)
		go func() { d1 <- s1.LinkContributorToGitHubUser(ctx, z1, tag+"-l1", n1); close(e1) }()
		go func() { d2 <- s2.LinkContributorToGitHubUser(ctx, z2, tag+"-l2", n2) }()
		awaitLockWaiters(t, store, "FOR UPDATE", 2, e1)
		release()
		for _, err := range []error{awaitResult(t, "link 1", d1), awaitResult(t, "link 2", d2)} {
			// Each link finds the other's row by its login; the first to
			// commit merges it (or the other's row now carries the first
			// account): the second answers without writing.
			if err != nil && !errors.Is(err, ErrContributorRowIsDeleted) && !errors.Is(err, ErrContributorIsAnotherAccount) {
				t.Errorf("link/link run %d: %v", i, err)
			}
		}
		retries += retriesIn([]*bytes.Buffer{b1, b2})
		if deadIdentities(t, store, 1, n1)+deadIdentities(t, store, 1, n2) != 0 || liveRowsOf(t, store, n1) > 1 || liveRowsOf(t, store, n2) > 1 {
			t.Errorf("link/link run %d: an identity row on a dead row or an account on two live rows", i)
		}
	}
	t.Logf("deadlock retries over 6 runs: %d", retries)
}

// extendedMixRounds: as mixRounds, per variant.
const extendedMixRounds = 200

// The extended contention mix (review 22): the eight writers of the
// eight-writer mix, a third account under the same login (its old row at
// its derived id, renamed onto the login, and written by the commit
// resolver, the batch and the resolver), a GitLab identity row on X, and,
// with the operator merge, a legacy pair of the second account (Y with its
// identity row, its derived-id row) merged by mergeOnePair at a random
// moment. After each round: each account on exactly one live row, no row
// with two GitHub accounts, no identity row (GitHub or GitLab) on a dead
// row, no writer failed, the merge did not fail (after its retries).
func TestTheExtendedMixWithAndWithoutTheOperatorMerge(t *testing.T) {
	for _, withMerge := range []bool{false, true} {
		t.Run(fmt.Sprintf("operator merge %v", withMerge), func(t *testing.T) {
			extendedMix(t, withMerge)
		})
	}
}

func extendedMix(t *testing.T, withMerge bool) {
	store := openTestStore(t)
	ctx := context.Background()
	w := racedWriters()
	// 13 writers, and two for the second GitLab server (summary/77).
	const writers = 15
	ensureTestPlatform(t, store, secondGitLabServer)
	sessions := make([]*PostgresStore, writers)
	bufs := make([]*bytes.Buffer, writers)
	for i := range sessions {
		sessions[i], bufs[i] = sessionStore(t, store)
	}
	answer := func(err error) error {
		for _, a := range []error{ErrContributorIsAnotherAccount, ErrAccountOnADeletedRow, ErrContributorRowIsDeleted,
			ErrAccountIsOnARowTheLinkCannotTake, ErrCollisionPairChanged} {
			if errors.Is(err, a) {
				return nil // an answer that writes nothing, not a failure
			}
		}
		return err
	}
	notOneRow, twoOnARow, deadGH, deadGL, failed, mergeFailed, twoServers := 0, 0, 0, 0, 0, 0, 0
	var firstErr, firstMergeErr error
	var firstBad []string
	var durations []time.Duration
	retriesBefore, maxRetries := 0, 0
	for r := 0; r < extendedMixRounds; r++ {
		tag := pathsTag("r22mix")
		n1, n2, n3 := smallUserID(), smallUserID(), smallUserID()
		g := mixGitLabNumber(t, store, 400_000, 100_000)
		x := adoptionHolder(t, store, tag, g)
		seedIdentity(t, store, x, model.PlatformGitLab, g, tag, tag+"-a@example.org")
		z1, z2 := uuid.New().String(), uuid.New().String()
		seedRow(t, store, z1, "", tag+"-a@example.org", 0, nil, nil, "", "")
		seedRow(t, store, z2, "", tag+"-z2@example.net", 0, nil, nil, "", "")
		d1, d2, d3 := detID(1, n1), detID(1, n2), detID(1, n3)
		seedRow(t, store, d3, tag+"-old3", tag+"-c@example.com", 0, n3, nil, tag+"-old3", "")
		seedIdentity(t, store, d3, model.PlatformGitHub, n3, tag+"-old3", "")
		// s2 is the second GitLab server's user of X's number g, under X's
		// login with another address: ANOTHER person (rule 2: X carries
		// server 2's g and an address that differs), its own row at its
		// derived id, never X.
		s2 := detID(int16(secondGitLabServer), g)
		removeContributors(t, store, d1, d2, s2)
		rows := []string{x, z1, z2, d1, d2, d3, s2}
		var pair CntrbIDCollision
		if withMerge {
			y := uuid.New().String()
			seedRow(t, store, y, tag+"-y", tag+"-y@example.org", 0, nil, nil, "", "")
			seedIdentity(t, store, y, model.PlatformGitHub, n2, tag, "")
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_user_id, gh_login) VALUES ($1::uuid, '', $2, $3)`, d2, n2, tag)
			rows = append(rows, y)
			pair = CntrbIDCollision{LoserID: y, LoserLogin: tag + "-y", WinnerID: d2, PlatformID: 1, PlatformUserID: n2}
		}
		fns := []func() error{
			func() error {
				return answer(w["full"](sessions[0], model.PlatformGitHub, n1, tag, tag+"-a@example.org"))
			},
			func() error { return w["batch"](sessions[1], model.PlatformGitHub, n1, tag, tag+"-b@example.net") },
			func() error { return w["resolve"](sessions[2], model.PlatformGitHub, n1, tag, tag+"-a@example.org") },
			func() error {
				return answer(w["full"](sessions[3], model.PlatformGitHub, n2, tag, tag+"-a@example.org"))
			},
			func() error { return w["batch"](sessions[4], model.PlatformGitHub, n2, tag, "") },
			func() error { return w["resolve"](sessions[5], model.PlatformGitHub, n2, tag, tag+"-a@example.org") },
			func() error { return answer(sessions[6].LinkContributorToGitHubUser(ctx, z1, tag, n1)) },
			func() error { return answer(sessions[7].LinkContributorToGitHubUser(ctx, z2, tag, n2)) },
			func() error {
				return answer(w["full"](sessions[8], model.PlatformGitHub, n3, tag, tag+"-c@example.com"))
			},
			func() error { return w["batch"](sessions[9], model.PlatformGitHub, n3, tag, tag+"-c@example.com") },
			func() error { return w["resolve"](sessions[10], model.PlatformGitHub, n3, tag, tag+"-c@example.com") },
			func() error { return answer(sessions[11].RenameContributorGhLogin(ctx, d3, tag, n3)) },
			func() error {
				return answer(w["batch"](sessions[13], secondGitLabServer, g, tag, tag+"-gs@example.net"))
			},
			func() error {
				return answer(w["resolve"](sessions[14], secondGitLabServer, g, tag, tag+"-gs@example.net"))
			},
		}
		if withMerge {
			fns = append(fns, func() error {
				// A random moment inside the round, as the command's pass
				// meets the writers at any point of theirs.
				time.Sleep(time.Duration(rand.IntN(15)) * time.Millisecond)
				return answer(mergeOnePair(ctx, sessions[12], pair))
			})
		}
		start := time.Now()
		errs := atOnce(fns...)
		durations = append(durations, time.Since(start))
		for i, err := range errs {
			switch {
			case err == nil:
			case withMerge && i == len(fns)-1:
				mergeFailed++
				if firstMergeErr == nil {
					firstMergeErr = err
				}
			default:
				failed++
				if firstErr == nil {
					firstErr = fmt.Errorf("writer %d: %w", i, err)
				}
			}
		}
		if total := retriesIn(bufs); total-retriesBefore > maxRetries {
			maxRetries = total - retriesBefore
		}
		retriesBefore = retriesIn(bufs)
		var why []string
		for _, n := range []int64{n1, n2, n3} {
			if l := liveRowsOf(t, store, n); l != 1 {
				notOneRow++
				why = append(why, fmt.Sprintf("account %d on %d live rows", n, l))
			}
			if deadIdentities(t, store, 1, n) > 0 {
				deadGH++
				why = append(why, fmt.Sprintf("account %d's identity on a dead row", n))
			}
		}
		if deadIdentities(t, store, 2, g) > 0 {
			deadGL++
			why = append(why, "X's GitLab identity on a dead row")
		}
		if l := liveRowsOfForge(t, store, int16(secondGitLabServer), g); l != 1 || deadIdentities(t, store, int16(secondGitLabServer), g) > 0 {
			notOneRow++
			why = append(why, fmt.Sprintf("server %d's user %d on %d live rows", secondGitLabServer, g, l))
		}
		if own := ownerOf(t, store, secondGitLabServer, g); own != s2 || ownerOf(t, store, model.PlatformGitLab, g) != x {
			twoServers++
			why = append(why, fmt.Sprintf("server %d's user %d on %q (want %s), server 2's on %q (want X %s)", secondGitLabServer, g, own, s2, ownerOf(t, store, model.PlatformGitLab, g), x))
		}
		for _, id := range rows {
			if k := gitHubNumbersOn(t, store, id); k > 1 {
				twoOnARow++
				why = append(why, fmt.Sprintf("row %s carries %d GitHub accounts", id, k))
			}
		}
		if len(why) > 0 && len(firstBad) < 5 {
			firstBad = append(firstBad, fmt.Sprintf("round %d: %s", r, strings.Join(why, "; ")))
		}
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	q := func(f float64) time.Duration { return durations[int(f*float64(len(durations)-1))] }
	t.Logf("RESULT merge=%v rounds=%d not-one-live-row=%d row-with-two-github-accounts=%d github-identity-on-dead-row=%d gitlab-identity-on-dead-row=%d second-server-user-not-its-own=%d writers-failed=%d operator-merge-failed=%d deadlock-retries=%d max-retries-in-a-round=%d round p50=%s p90=%s max=%s",
		withMerge, extendedMixRounds, notOneRow, twoOnARow, deadGH, deadGL, twoServers, failed, mergeFailed, retriesIn(bufs), maxRetries, q(0.5), q(0.9), q(1))
	if notOneRow+twoOnARow+deadGH+deadGL+twoServers+failed+mergeFailed != 0 {
		t.Errorf("want 0 of every class; first writer error %v, first merge error %v; %s", firstErr, firstMergeErr, strings.Join(firstBad, " | "))
	}
}
