// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
	"github.com/google/uuid"
)

// The cases review 28 found: a loser that is another account's row by its
// derived id or its mirror, without that account's identity row (F1), the
// command's loser rule narrower than the link's (F3), the whole-cache drop
// past one batch's worth of ids (F5), and the alias written onto a row a
// merge was soft-deleting (F6). The two-process mix is in
// contributor_review28_mix_db_test.go.

// F3. The loser rule has ONE spelling: the link's candidate read, the
// command's sample and the merge's lock-time re-check all read
// isAnotherAccountsRowSQL, and nothing else in the package spells it.
func TestTheLoserRuleHasOneSpelling(t *testing.T) {
	src := srctest.PackageSource(t, "internal/db", 50)
	for _, decl := range []string{"const mergeCandidatesSQL = `", "const collisionsSQL = `", "const mergePairStateSQL = `"} {
		i := strings.Index(src, decl)
		if i < 0 {
			t.Fatalf("%s moved: retarget this pin", decl)
		}
		end := strings.Index(src[i+len(decl):], "`\n")
		if end < 0 || !strings.Contains(src[i:i+len(decl)+end], "` + isAnotherAccountsRowSQL + `") {
			t.Errorf("%s does not read isAnotherAccountsRowSQL", decl)
		}
	}
	// The predicate read by its operands, in either order and with any
	// spacing or case (review 31, R31-7): exactly one disjunction of the two.
	pred := regexp.MustCompile(`(?i)nums\.(differing|other)\s+or\s+nums\.(differing|other)`)
	n := 0
	for _, m := range pred.FindAllStringSubmatch(src, -1) {
		if !strings.EqualFold(m[1], m[2]) {
			n++
		}
	}
	if n != 1 {
		t.Errorf("the loser rule's predicate is spelled %d times, want 1 (isAnotherAccountsRowSQL)", n)
	}
	for _, old := range []string{"carriesAnotherAccountSQL", "other_acct"} {
		if regexp.MustCompile(`\b` + old + `\b`).MatchString(src) {
			t.Errorf("a second spelling of the loser rule is back: %s", old)
		}
	}
}

// F1. A loser that is another account's row by its derived id and its
// mirror, without that account's identity row: the GitLab account's own
// row (det(2,g), gl_id g) carrying a GitHub account's identity row. The
// command does not sample it or merge it; the link and the rename do not
// soft-delete it.
func TestAMergeNeverTakesAnotherAccountsRowWithoutItsIdentityRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	seed := func(t *testing.T, what string) (tag string, a, g int64, dg, da string) {
		tag, a = pathsTag(what), smallUserID()
		g = mixGitLabNumber(t, store, 750_000, 1000)
		dg, da = detID(2, g), detID(1, a)
		mustExecRetry(ctx, t, store, `DELETE FROM aveloxis_data.contributor_identities WHERE platform_id = 2 AND platform_user_id = $1`, g)
		seedRow(t, store, dg, tag, tag+"-g@example.org", 0, nil, g, "", tag)
		seedIdentity(t, store, dg, model.PlatformGitHub, a, tag, "")
		seedRow(t, store, da, "", "", 0, a, nil, tag, "")
		return tag, a, g, dg, da
	}
	t.Run("the command", func(t *testing.T) {
		tag, a, g, dg, da := seed(t, "r28-f1-command")
		if sampled(t, store, dg, da) {
			t.Errorf("the sample holds the pair")
		}
		if err := mergeOnePair(ctx, store, CntrbIDCollision{LoserID: dg, LoserLogin: tag, WinnerID: da, PlatformID: 1, PlatformUserID: a}); !errors.Is(err, ErrCollisionPairChanged) {
			t.Errorf("the merge returned %v, want ErrCollisionPairChanged", err)
		}
		if deletedFlag(t, store, dg) != 0 || liveRowsOfForge(t, store, 2, g) != 1 {
			t.Errorf("the GitLab account's own row was soft-deleted (%d live rows)", liveRowsOfForge(t, store, 2, g))
		}
	})
	t.Run("the link", func(t *testing.T) {
		tag, a, g, dg, _ := seed(t, "r28-f1-link")
		z := uuid.New().String()
		seedRow(t, store, z, "", tag+"-z@example.net", 0, nil, nil, "", "")
		err := store.LinkContributorToGitHubUser(ctx, z, tag, a)
		if err != nil && !errors.Is(err, ErrAccountIsOnARowTheLinkCannotTake) {
			t.Fatal(err)
		}
		if deletedFlag(t, store, dg) != 0 || liveRowsOfForge(t, store, 2, g) != 1 {
			t.Errorf("the link soft-deleted the GitLab account's own row")
		}
	})
	t.Run("the rename", func(t *testing.T) {
		tag, a, g, dg, da := seed(t, "r28-f1-rename")
		if err := store.RenameContributorGhLogin(ctx, da, tag+"-new", a); err != nil {
			t.Fatal(err)
		}
		if deletedFlag(t, store, dg) != 0 || liveRowsOfForge(t, store, 2, g) != 1 {
			t.Errorf("the rename soft-deleted the GitLab account's own row")
		}
	})
}

// F3. A random-id row carrying account A's identity row and another GitHub
// account B's number in its mirror: the link refuses it as a candidate,
// and the command does not merge it either.
func TestTheCommandAndTheLinkAgreeOnAMirrorOfAnotherAccount(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, a, b := pathsTag("r28-f3"), smallUserID(), smallUserID()
	l, da, db := uuid.New().String(), detID(1, a), detID(1, b)
	seedRow(t, store, l, tag, tag+"-l@example.org", 0, b, nil, tag+"-b", "")
	seedIdentity(t, store, l, model.PlatformGitHub, a, tag, "")
	seedRow(t, store, da, "", "", 0, a, nil, tag, "")
	seedRow(t, store, db, "", "", 0, b, nil, tag+"-b", "")
	seedIdentity(t, store, db, model.PlatformGitHub, b, tag+"-b", "")
	if sampled(t, store, l, da) {
		t.Errorf("the sample holds a loser whose mirror names another account")
	}
	if err := mergeOnePair(ctx, store, CntrbIDCollision{LoserID: l, LoserLogin: tag, WinnerID: da, PlatformID: 1, PlatformUserID: a}); !errors.Is(err, ErrCollisionPairChanged) {
		t.Errorf("the merge returned %v, want ErrCollisionPairChanged", err)
	}
	if deletedFlag(t, store, l) != 0 {
		t.Errorf("the command merged a row the link refuses")
	}
}

// F5. Past one batch's worth of cached ids, a moved epoch drops the
// resolver's whole cache: the check sends the epoch read and nothing else
// (no statement over every id), and every entry is counted as dropped. At
// the bound, the ids are checked (two statements) and only dead ones go.
func TestAMovedEpochDropsALargeResolverCacheWhole(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, sent := tracedStore(t, store)
	for _, c := range []struct {
		entries     int
		wantSent    string
		wantDropped int
	}{
		{MergeEpochRevalidateMax + 1, "select", MergeEpochRevalidateMax + 1},
		{MergeEpochRevalidateMax, "select, select", MergeEpochRevalidateMax},
	} {
		res := NewContributorResolver(traced)
		if _, err := res.SyncMergeEpoch(ctx); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < c.entries; i++ {
			res.cache[resolverCacheKey(int16(model.PlatformGitHub), int64(9_000_000+i), "")] = uuid.New().String()
		}
		mustExecRetry(ctx, t, store, bumpMergeEpochSQL)
		sent.take()
		dropped, err := res.SyncMergeEpoch(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(sent.take(), ", "); got != c.wantSent {
			t.Errorf("%d entries: the check sent %q, want %q", c.entries, got, c.wantSent)
		}
		// The ids name no row, so a check finds every one dead too.
		if dropped != c.wantDropped || len(res.cache) != 0 {
			t.Errorf("%d entries: dropped %d, %d left; want %d dropped", c.entries, dropped, len(res.cache), c.wantDropped)
		}
	}
}

// F6. An alias write for a row a merge is soft-deleting waits for the
// merge and then writes nothing: ErrContributorRowIsDeleted, no alias on
// the dead row.
func TestAnAliasIsNeverWrittenOntoARowAMergeSoftDeleted(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag := pathsTag("r28-f6")
	row := uuid.New().String()
	seedRow(t, store, row, "", tag+"@example.org", 0, nil, nil, "", "")
	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(ctx) }()
	if _, err := held.Exec(ctx, lockContributorRowSQL, row); err != nil {
		t.Fatal(err)
	}
	done, ended := make(chan error, 1), make(chan struct{})
	go func() {
		done <- store.EnsureContributorAlias(ctx, row, tag+"-alias@example.org", "test", "test")
		close(ended)
	}()
	if !awaitLockWaiters(t, store, "aveloxis_data.contributors", 1, ended) {
		t.Fatalf("the alias write did not wait for the row: %v", <-done)
	}
	if _, err := held.Exec(ctx, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, row); err != nil {
		t.Fatal(err)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := awaitResult(t, "the alias write", done); !errors.Is(err, ErrContributorRowIsDeleted) {
		t.Errorf("the alias write returned %v, want ErrContributorRowIsDeleted", err)
	}
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE cntrb_id = $1::uuid`, row); n != 0 {
		t.Errorf("%d aliases on the soft-deleted row", n)
	}
	// A live row still gets its alias.
	live := uuid.New().String()
	seedRow(t, store, live, "", tag+"-live@example.org", 0, nil, nil, "", "")
	if err := store.EnsureContributorAlias(ctx, live, tag+"-live-alias@example.org", "test", "test"); err != nil {
		t.Fatal(err)
	}
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE cntrb_id = $1::uuid`, live); n != 1 {
		t.Errorf("the live row has %d aliases, want 1", n)
	}
}

// F6 in the mailing-list sender link: the account's row is soft-deleted by
// a merge while the link writes it; the alias step finds it dead, and the
// link answers so (ErrSenderRowMergedAway: no link, nothing on the dead
// row), not a failure.
func TestASenderLinkWhoseRowIsMergedAwayMeanwhileIsNotLinked(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, n := pathsTag("r28-f6-sender"), smallUserID()
	d := detID(1, n)
	seedRow(t, store, d, tag, tag+"@example.org", 0, n, nil, tag, "")
	seedIdentity(t, store, d, model.PlatformGitHub, n, tag, "")
	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(ctx) }()
	if _, err := held.Exec(ctx, lockContributorRowSQL, d); err != nil {
		t.Fatal(err)
	}
	type linked struct {
		id  string
		err error
	}
	done, ended := make(chan linked, 1), make(chan struct{})
	go func() {
		id, err := store.LinkMailingListSender(ctx, tag+"-sender@example.org", tag, n)
		done <- linked{id, err}
		close(ended)
	}()
	if !awaitLockWaiters(t, store, "aveloxis_data.contributors", 1, ended) {
		r := <-done
		t.Fatalf("the link did not wait for the row: (%s, %v)", r.id, r.err)
	}
	// The merge: the account's identity row goes to a live winner, and the
	// derived-id row is soft-deleted.
	w := uuid.New().String()
	removeContributors(t, store, w)
	if _, err := held.Exec(ctx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, '', 0)`, w); err != nil {
		t.Fatal(err)
	}
	if _, err := held.Exec(ctx, `UPDATE aveloxis_data.contributor_identities SET cntrb_id = $2::uuid WHERE cntrb_id = $1::uuid`, d, w); err != nil {
		t.Fatal(err)
	}
	if _, err := held.Exec(ctx, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, d); err != nil {
		t.Fatal(err)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	r := awaitResult(t, "the link", done)
	// Its own answer, not ErrNoStableIdentity (review 31, R31-5): the
	// caller retries at its next tick instead of cooling the sender down.
	if !errors.Is(r.err, ErrSenderRowMergedAway) || errors.Is(r.err, ErrNoStableIdentity) || r.id != "" {
		t.Errorf("the link returned (%q, %v), want ErrSenderRowMergedAway and no row", r.id, r.err)
	}
	if k := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE cntrb_id = $1::uuid`, d); k != 0 {
		t.Errorf("%d aliases on the soft-deleted row", k)
	}
}

// Review 31, R31-2. An alias that already maps to the row costs one read:
// no transaction, no lock, no write. A fresh alias takes the locked path.
// An alias already on a soft-deleted row answers that the row is gone.
func TestAnAliasAlreadyOnTheRowCostsOneRead(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, sent := tracedStore(t, store)
	tag := pathsTag("r31-aliashot")
	row := uuid.New().String()
	seedRow(t, store, row, "", tag+"@example.org", 0, nil, nil, "", "")
	addr := tag + "-alias@example.org"
	sent.take()
	if err := traced.EnsureContributorAlias(ctx, row, addr, "test", "test"); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(sent.take(), ", "); got != "select, begin, select, insert alias, commit" {
		t.Errorf("a fresh alias sent %q", got)
	}
	if err := traced.EnsureContributorAlias(ctx, row, addr, "test", "test"); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(sent.take(), ", "); got != "select" {
		t.Errorf("an alias already on the row sent %q, want one select", got)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, row)
	if err := traced.EnsureContributorAlias(ctx, row, addr, "test", "test"); !errors.Is(err, ErrContributorRowIsDeleted) {
		t.Errorf("an alias already on a soft-deleted row returned %v, want ErrContributorRowIsDeleted", err)
	}
}
