// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// The cases review 18 found, each held as a permanent test: the link and
// the rename deciding on rows read with no lock (H1), the commit resolver's
// profile copy from another account's identity row (H2), a merge that
// soft-deleted the row an account's identity row is on (M1), the account
// found on two live rows (L4), the Full/batch deadlock (L1, accepted), and
// the eight-writer contention mix that found what the pairwise matrix
// could not.

// gitHubNumbersOn is how many distinct GitHub user numbers a row carries,
// in its mirror and its identity rows.
func gitHubNumbersOn(t *testing.T, store *PostgresStore, id string) int64 {
	t.Helper()
	return pathsInt(t, store, `SELECT COUNT(DISTINCT v) FROM (
		SELECT gh_user_id v FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid AND gh_user_id > 0
		UNION ALL SELECT platform_user_id FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid AND platform_id = 1) q`, id)
}

// identityOnADeadRow says whether a GitHub account's identity row is on a
// soft-deleted row.
func identityOnADeadRow(t *testing.T, store *PostgresStore, n int64) bool {
	t.Helper()
	return pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributor_identities i
		JOIN aveloxis_data.contributors c ON c.cntrb_id = i.cntrb_id
		WHERE i.platform_id = 1 AND i.platform_user_id = $1 AND COALESCE(c.cntrb_deleted, 0) <> 0`, n) > 0
}

// H1. The link decides its merge candidates, and the rename its row, under
// the rows' locks. While the link waits for the lock of its winner X (a
// GitLab user's row of the login, with the linked row's own address, so
// rule 2 lets it be a candidate), another GitHub account is adopted onto X.
// The link must then not write its account onto X too.
func TestTheLinkDecidesItsCandidatesUnderTheirLocks(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, mirror := range []bool{false, true} {
		t.Run(fmt.Sprintf("the adoption filled the mirror: %v", mirror), func(t *testing.T) {
			tag, n1, n2 := pathsTag("link-locked"), smallUserID(), smallUserID()
			x, z := uuid.New().String(), uuid.New().String()
			seedRow(t, store, x, tag, tag+"-a@example.org", 0, nil, int64(200_000+n1%1000), "", tag)
			seedRow(t, store, z, "", tag+"-a@example.org", 0, nil, nil, "", "")
			// X older than z: X is the merge's winner by age.
			mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET data_collection_date = NOW() - interval '10 days' WHERE cntrb_id = $1::uuid`, x)
			removeContributors(t, store, detID(1, n1), detID(1, n2))
			held, err := store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = held.Rollback(ctx) }()
			if _, err := held.Exec(ctx, lockContributorRowSQL, x); err != nil {
				t.Fatal(err)
			}
			session, _ := sessionStore(t, store)
			done, ended := make(chan error, 1), make(chan struct{})
			go func() {
				done <- session.LinkContributorToGitHubUser(ctx, z, tag, n1)
				close(ended)
			}()
			if !awaitLockWaiters(t, store, "UPDATE", 1, ended) {
				t.Fatalf("the link did not wait for X's lock: the fixture is not the case (%v)", <-done)
			}
			if mirror {
				if _, err := held.Exec(ctx, `UPDATE aveloxis_data.contributors SET gh_user_id = $2, gh_login = $3 WHERE cntrb_id = $1::uuid`, x, n2, tag); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := held.Exec(ctx, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 1, $2, $3)`, x, n2, tag); err != nil {
				t.Fatal(err)
			}
			if err := held.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := awaitResult(t, "the link", done); err != nil {
				t.Fatalf("the link failed: %v", err)
			}
			if got := gitHubNumbersOn(t, store, x); got != 1 {
				t.Errorf("X carries %d GitHub accounts, want only the one adopted onto it", got)
			}
			if got := pathsInt(t, store, `SELECT COALESCE(cntrb_deleted, 0)::bigint FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, x); got != 0 {
				t.Errorf("X, the row another account was adopted onto, was soft-deleted by the link")
			}
			if live := liveRowsOf(t, store, n1); live != 1 {
				t.Errorf("the linked account is on %d live rows, want 1", live)
			}
		})
	}
	t.Run("the rename", func(t *testing.T) {
		tag, n, other := pathsTag("rename-locked"), smallUserID(), smallUserID()
		row := uuid.New().String()
		seedRow(t, store, row, "", tag+"@example.org", 0, n, nil, tag, "")
		held, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = held.Rollback(ctx) }()
		if _, err := held.Exec(ctx, lockContributorRowSQL, row); err != nil {
			t.Fatal(err)
		}
		session, _ := sessionStore(t, store)
		done, ended := make(chan error, 1), make(chan struct{})
		go func() {
			done <- session.RenameContributorGhLogin(ctx, row, tag+"-renamed", n)
			close(ended)
		}()
		if !awaitLockWaiters(t, store, "UPDATE", 1, ended) {
			t.Fatalf("the rename did not wait for the row's lock: the fixture is not the case (%v)", <-done)
		}
		// Meanwhile the row's mirror becomes another account's.
		if _, err := held.Exec(ctx, `UPDATE aveloxis_data.contributors SET gh_user_id = $2, gh_login = 'the-other-account' WHERE cntrb_id = $1::uuid`, row, other); err != nil {
			t.Fatal(err)
		}
		if err := held.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if err := awaitResult(t, "the rename", done); !errors.Is(err, ErrContributorIsAnotherAccount) {
			t.Errorf("the rename returned %v, want ErrContributorIsAnotherAccount: the row became another account's while it waited", err)
		}
		if got := mirrorOf(t, store, row); got != fmt.Sprintf("%d|the-other-account", other) {
			t.Errorf("the mirror is %q after the rename, want the other account's kept", got)
		}
	})
}

// H2. The commit resolver's profile copy (backfillGHColumns) copies from
// the identity row of the account the mirror describes, and from no other:
// a row that carries a second account's identity row keeps its own
// account's profile.
func TestTheCommitResolverCopiesOnlyTheMirrorAccountsProfile(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, a, b := pathsTag("profile-copy"), smallUserID(), smallUserID()
	row := detID(1, a)
	seedRow(t, store, row, tag, "", 0, a, nil, tag, "")
	// The second account's identity row first, so that a join that takes
	// whichever row it meets first meets it.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, avatar_url, node_id, user_type, profile_url)
		VALUES ($1::uuid, 1, $2, $3, 'https://example.org/b-avatar', 'B_NODE', 'Organization', 'https://example.org/b')`, row, b, tag+"-b")
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, avatar_url, node_id, user_type, profile_url)
		VALUES ($1::uuid, 1, $2, $3, 'https://example.org/a-avatar', 'A_NODE', 'User', 'https://example.org/a')`, row, a, tag)
	if _, _, err := store.UpsertContributorFull(ctx, row, tag, a, ""); err != nil {
		t.Fatal(err)
	}
	got := pathsText(t, store, `SELECT COALESCE(gh_avatar_url,'')||'|'||COALESCE(gh_node_id,'')||'|'||COALESCE(gh_type,'')||'|'||COALESCE(gh_url,'') FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row)
	if want := "https://example.org/a-avatar|A_NODE|User|https://example.org/a"; got != want {
		t.Errorf("the row's mirror profile is %q, want its own account's, %q", got, want)
	}
	// A row whose mirror holds no number takes no profile from any identity.
	other, n := uuid.New().String(), smallUserID()
	seedRow(t, store, other, tag+"-nomirror", "", 0, nil, nil, "", "")
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, avatar_url, node_id)
		VALUES ($1::uuid, 1, $2, $3, 'https://example.org/n-avatar', 'N_NODE')`, other, n, tag+"-n")
	store.backfillGHColumns(ctx, other)
	if got := pathsText(t, store, `SELECT COALESCE(gh_avatar_url,'')||'|'||COALESCE(gh_node_id,'') FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, other); got != "|" {
		t.Errorf("a row whose mirror holds no number took a profile: %q", got)
	}
}

// M1. A writer adopts X for an account (its identity row on X); later the
// address search links an OLDER email-only row of the same account. The
// row the identity row is on wins the merge: the identity row stays on a
// live row, and the account is on exactly that one.
func TestAMergeKeepsTheRowTheAccountsIdentityRowIsOn(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	// The row the identity row is on is a candidate by that alone: here it
	// carries neither the login nor the number in its mirror, so no other
	// arm finds it. Left out, the link wrote the account onto the linked row
	// as well: the account on two live rows.
	t.Run("an identity row on a row with neither the login nor the number", func(t *testing.T) {
		tag, n := pathsTag("merge-owner-only"), smallUserID()
		y, z := uuid.New().String(), uuid.New().String()
		seedRow(t, store, y, tag+"-other", "", 0, nil, nil, "", "")
		seedIdentity(t, store, y, model.PlatformGitHub, n, tag, "")
		seedRow(t, store, z, "", tag+"@example.net", 0, nil, nil, "", "")
		removeContributors(t, store, detID(1, n))
		if err := store.LinkContributorToGitHubUser(ctx, z, tag, n); err != nil {
			t.Fatal(err)
		}
		if live := liveRowsOf(t, store, n); live != 1 {
			t.Errorf("the account is on %d live rows, want 1", live)
		}
		if got := ownerOf(t, store, model.PlatformGitHub, n); got != y {
			t.Errorf("the identity row is on %q, want %s", got, y)
		}
		if got := pathsInt(t, store, `SELECT COALESCE(cntrb_deleted, 0)::bigint FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, y); got != 0 {
			t.Errorf("the row the identity row is on was soft-deleted")
		}
	})
	w := racedWriters()
	for _, via := range []string{"full", "batch", "resolve"} {
		t.Run(via, func(t *testing.T) {
			tag, n := pathsTag("merge-keeps-owner"), smallUserID()
			adoptionHolder(t, store, tag, 700_000+n%1000)
			z := uuid.New().String()
			seedRow(t, store, z, "", tag+"-b@example.net", 0, nil, nil, "", "")
			mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET data_collection_date = NOW() - interval '10 days' WHERE cntrb_id = $1::uuid`, z)
			removeContributors(t, store, detID(1, n))
			if err := w[via](store, model.PlatformGitHub, n, tag, tag+"-a@example.org"); err != nil {
				t.Fatal(err)
			}
			owner := ownerOf(t, store, model.PlatformGitHub, n)
			if owner == "" {
				t.Fatalf("%s wrote no identity row: the fixture is not the case", via)
			}
			if err := store.LinkContributorToGitHubUser(ctx, z, tag, n); err != nil {
				t.Fatal(err)
			}
			if identityOnADeadRow(t, store, n) {
				t.Errorf("after the link the account's identity row is on a soft-deleted row")
			}
			if got := ownerOf(t, store, model.PlatformGitHub, n); got != owner {
				t.Errorf("the identity row moved from %s to %s", owner, got)
			}
			if live := liveRowsOf(t, store, n); live != 1 {
				t.Errorf("the account is on %d live rows, want 1", live)
			}
		})
	}
}

// L4. The commit resolver updates the row at the account's derived id (no
// identity row anywhere when it looked) and then finds the account's
// identity row written on ANOTHER live row meanwhile. The account is on two
// live rows: reported with the typed result, at WARN with both ids, and
// nothing more written for it (no profile copy).
func TestTheCommitResolverReportsAnAccountFoundOnTwoLiveRows(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, n := pathsTag("two-live"), smallUserID()
	home, other := detID(1, n), uuid.New().String()
	seedRow(t, store, home, tag, "", 0, nil, nil, "", "")
	removeContributors(t, store, other)
	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(ctx) }()
	if _, err := held.Exec(ctx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, '', 0)`, other); err != nil {
		t.Fatal(err)
	}
	if _, err := held.Exec(ctx, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, avatar_url) VALUES ($1::uuid, 1, $2, $3, 'https://example.org/elsewhere')`, other, n, tag); err != nil {
		t.Fatal(err)
	}
	session, logs := sessionStore(t, store)
	type result struct {
		id  string
		err error
	}
	done, ended := make(chan result, 1), make(chan struct{})
	go func() {
		_, id, err := session.UpsertContributorFull(ctx, home, tag, n, "")
		done <- result{id, err}
		close(ended)
	}()
	if !awaitLockWaiters(t, store, "contributor_identities", 1, ended) {
		r := <-done
		t.Fatalf("the upsert did not wait for the identity row: the fixture is not the case (%s, %v)", r.id, r.err)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	r := awaitResult(t, "the upsert", done)
	if !errors.Is(r.err, ErrAccountOnTwoLiveRows) {
		t.Errorf("the upsert returned (%s, %v), want ErrAccountOnTwoLiveRows", r.id, r.err)
	}
	if !strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), other) || !strings.Contains(logs.String(), home) {
		t.Errorf("the two live rows were not reported at WARN with both ids:\n%s", logs.String())
	}
	if got := ownerOf(t, store, model.PlatformGitHub, n); got != other {
		t.Errorf("the identity row was moved to %q", got)
	}
}

// L1, ACCEPTED (documented in docs/architecture/contributor-resolution.md):
// the commit resolver's adoption locks the login's holder and then writes
// the account's identity row; a batch writing the same account makes the
// identity row first and then waits for the holder (its next entry holds
// that login). The server detects the deadlock, one of the two is retried,
// and both end right: one live row for each account. The order cannot be
// made one without moving the batch's or the adoption's lock order, which
// would reopen R17-1.
func TestTheCommitResolverAndTheBatchEndRightAfterTheirDeadlock(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, n, m := pathsTag("full-batch-deadlock"), smallUserID(), smallUserID()
	x := adoptionHolder(t, store, tag, 600_000+n%1000)
	removeContributors(t, store, detID(1, n), detID(1, m))
	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := held.Exec(ctx, lockContributorRowSQL, x); err != nil {
		t.Fatal(err)
	}
	sf, _ := sessionStore(t, store)
	sb, _ := sessionStore(t, store)
	fullDone, fullEnded := make(chan error, 1), make(chan struct{})
	go func() {
		_, _, err := sf.UpsertContributorFull(ctx, detID(1, n), tag, n, tag+"-a@example.org")
		fullDone <- err
		close(fullEnded)
	}()
	if !awaitLockWaiters(t, store, "FOR UPDATE", 1, fullEnded) {
		t.Fatalf("the upsert did not wait: %v", <-fullDone)
	}
	batchDone, batchEnded := make(chan error, 1), make(chan struct{})
	go func() {
		batchDone <- sb.UpsertContributorBatch(ctx, []model.Contributor{
			observedAs(model.PlatformGitHub, n, "0"+tag, "0"+tag, tag+"-c@example.com"),
			observedAs(model.PlatformGitHub, m, tag, tag, tag+"-d@example.com"),
		})
		close(batchEnded)
	}()
	awaitLockWaiters(t, store, contributorInsertText, 1, batchEnded)
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := awaitResult(t, "the upsert", fullDone); err != nil {
		t.Errorf("the upsert failed: %v", err)
	}
	if err := awaitResult(t, "the batch", batchDone); err != nil {
		t.Errorf("the batch failed: %v", err)
	}
	t.Cleanup(func() { removeCountRows(store, "0"+tag) })
	if l1, l2 := liveRowsOf(t, store, n), liveRowsOf(t, store, m); l1 != 1 || l2 != 1 {
		t.Errorf("the two accounts are on %d and %d live rows, want 1 and 1", l1, l2)
	}
	if got := gitHubNumbersOn(t, store, x); got > 1 {
		t.Errorf("X carries %d GitHub accounts", got)
	}
}

// mixRounds is how many rounds the eight-writer mix runs. Its defects showed
// in about 1 round in 80 (7 of 550 for the rarest class, a merge that
// soft-deleted the identity's row); 200 rounds meet a defect of that rate
// with a probability of about nine in ten.
const mixRounds = 200

// The eight-writer contention mix (review 18). Per round: a GitLab user's
// row X holds the login L with address a; two GitHub accounts n1, n2 under
// L; each written AT ONCE by the commit resolver (address a, which rule 2
// lets adopt X), the batch and the resolver, and linked by the address
// search to an email-only row each (z1 with address a, z2 with another).
// After every round: each account on exactly one live row; X carrying at
// most one GitHub account; no identity row on a soft-deleted row; no
// writer failed. Counted by class, and all must be 0.
func TestEightWritersOnOneLoginAtOnce(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	w := racedWriters()
	sessions := make([]*PostgresStore, 8)
	for i := range sessions {
		sessions[i], _ = sessionStore(t, store)
	}
	link := func(s *PostgresStore, z string, tag string, n int64) func() error {
		return func() error {
			err := s.LinkContributorToGitHubUser(ctx, z, tag, n)
			if errors.Is(err, ErrContributorIsAnotherAccount) {
				return nil // a refused link is an answer, not a failure
			}
			return err
		}
	}
	var mu sync.Mutex
	notOneRow, twoOnX, deadIdentity, failed := 0, 0, 0, 0
	var firstErr error
	var firstBad string
	for r := 0; r < mixRounds; r++ {
		tag := pathsTag("mix")
		n1, n2 := smallUserID(), smallUserID()
		x := adoptionHolder(t, store, tag, 300_000+int64(r))
		z1, z2 := uuid.New().String(), uuid.New().String()
		seedRow(t, store, z1, "", tag+"-a@example.org", 0, nil, nil, "", "")
		seedRow(t, store, z2, "", tag+"-z2@example.net", 0, nil, nil, "", "")
		removeContributors(t, store, detID(1, n1), detID(1, n2))
		for _, err := range atOnce(
			func() error { return w["full"](sessions[0], model.PlatformGitHub, n1, tag, tag+"-a@example.org") },
			func() error { return w["batch"](sessions[1], model.PlatformGitHub, n1, tag, tag+"-b@example.net") },
			func() error { return w["resolve"](sessions[2], model.PlatformGitHub, n1, tag, tag+"-a@example.org") },
			func() error { return w["full"](sessions[3], model.PlatformGitHub, n2, tag, tag+"-a@example.org") },
			func() error { return w["batch"](sessions[4], model.PlatformGitHub, n2, tag, "") },
			func() error { return w["resolve"](sessions[5], model.PlatformGitHub, n2, tag, tag+"-a@example.org") },
			link(sessions[6], z1, tag, n1),
			link(sessions[7], z2, tag, n2),
		) {
			if err != nil {
				mu.Lock()
				failed++
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		}
		bad := false
		if liveRowsOf(t, store, n1) != 1 || liveRowsOf(t, store, n2) != 1 {
			notOneRow++
			bad = true
		}
		if gitHubNumbersOn(t, store, x) > 1 {
			twoOnX++
			bad = true
		}
		if identityOnADeadRow(t, store, n1) || identityOnADeadRow(t, store, n2) {
			deadIdentity++
			bad = true
		}
		if bad && firstBad == "" {
			firstBad = fmt.Sprintf("round %d: n1 on %d live rows, n2 on %d, X carries %d GitHub accounts", r,
				liveRowsOf(t, store, n1), liveRowsOf(t, store, n2), gitHubNumbersOn(t, store, x))
		}
	}
	t.Logf("RESULT rounds=%d not-one-live-row=%d two-accounts-on-X=%d identity-on-a-dead-row=%d failed=%d", mixRounds, notOneRow, twoOnX, deadIdentity, failed)
	if notOneRow+twoOnX+deadIdentity+failed != 0 {
		t.Errorf("not one live row %d, two accounts on X %d, identity on a dead row %d, writers failed %d (first: %v); want 0 of each; first bad %s",
			notOneRow, twoOnX, deadIdentity, failed, firstErr, firstBad)
	}
}

// M2, the mailing-list link. A sender resolved to an account whose identity
// row is on a soft-deleted row (no row at its derived id) is not linked: no
// stable identity, nothing written to the soft-deleted row.
func TestAMailingListSenderOfAnAccountOnADeletedRowIsNotLinked(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, n := pathsTag("ml-dead"), smallUserID()
	dead := uuid.New().String()
	seedRow(t, store, dead, tag, tag+"@example.org", 1, nil, nil, tag, "")
	seedIdentity(t, store, dead, model.PlatformGitHub, n, tag, "")
	removeContributors(t, store, detID(1, n))
	id, err := store.LinkMailingListSender(ctx, tag+"-sender@example.org", tag, n)
	if !errors.Is(err, ErrNoStableIdentity) || id != "" {
		t.Errorf("the link returned (%q, %v), want ErrNoStableIdentity and no row", id, err)
	}
	if got := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE cntrb_id = $1::uuid`, dead); got != 0 {
		t.Errorf("the soft-deleted row was given %d aliases", got)
	}
}
