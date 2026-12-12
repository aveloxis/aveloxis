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

// The cases a pre-apply review of the login rules found (2026-11-30), each
// held here as a permanent test: two accounts adopted at once, the link's
// login arm, an identity row on a soft-deleted row, the commit resolver's
// upsert beside the other two writers, another instance, the addresses of
// rule 2, and the races that left two live rows for one account.

// seedRow stores a contributors row as given, removed at the end.
func seedRow(t *testing.T, store *PostgresStore, id, login, email string, deleted int, ghID, glID any, ghLogin, glUser string) {
	t.Helper()
	removeContributors(t, store, id)
	mustExecRetry(context.Background(), t, store, `INSERT INTO aveloxis_data.contributors
		(cntrb_id, cntrb_login, cntrb_email, cntrb_deleted, gh_user_id, gl_id, gh_login, gl_username)
		VALUES ($1::uuid,$2,$3,$4,$5,$6,$7,$8)`, id, login, email, deleted, ghID, glID, ghLogin, glUser)
}

// seedIdentity stores an identity row for a contributor.
func seedIdentity(t *testing.T, store *PostgresStore, id string, p model.Platform, uid int64, login, email string) {
	t.Helper()
	mustExecRetry(context.Background(), t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, email)
		VALUES ($1::uuid,$2,$3,$4,$5)`, id, int16(p), uid, login, email)
}

// numbersOn is how many DISTINCT forge user numbers a row carries, in its
// mirror columns and its identity rows.
func numbersOn(t *testing.T, store *PostgresStore, id string) int64 {
	t.Helper()
	return pathsInt(t, store, `SELECT COUNT(DISTINCT x) FROM (
		SELECT platform_id||':'||platform_user_id AS x FROM aveloxis_data.contributor_identities WHERE cntrb_id=$1::uuid
		UNION ALL SELECT '1:'||gh_user_id FROM aveloxis_data.contributors WHERE cntrb_id=$1::uuid AND gh_user_id IS NOT NULL
		UNION ALL SELECT '2:'||gl_id FROM aveloxis_data.contributors WHERE cntrb_id=$1::uuid AND gl_id IS NOT NULL) q`, id)
}

// liveRowsOf is how many live rows carry a GitHub account: by the mirror
// number, by an identity row, or by sitting at its derived id.
func liveRowsOf(t *testing.T, store *PostgresStore, uid int64) int64 {
	t.Helper()
	return pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors c WHERE COALESCE(c.cntrb_deleted,0)=0
		AND (c.gh_user_id = $1 OR c.cntrb_id = $2::uuid OR EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities i
			WHERE i.cntrb_id=c.cntrb_id AND i.platform_id=1 AND i.platform_user_id=$1))`, uid, detID(1, uid))
}

// atOnce runs the writers together and returns their errors.
func atOnce(fns ...func() error) []error {
	errs := make([]error, len(fns))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, f := range fns {
		wg.Add(1)
		go func() { defer wg.Done(); <-start; errs[i] = f() }()
	}
	close(start)
	wg.Wait()
	return errs
}

// racedRuns is how often each pair of writers is raced: enough that the
// defect each case was found by showed in most of the runs (23 to 30 of 30).
const racedRuns = 30

// The three writers of a numbered observation, as the races use them.
type racedWriter func(s *PostgresStore, p model.Platform, uid int64, login, addr string) error

func racedWriters() map[string]racedWriter {
	ctx := context.Background()
	return map[string]racedWriter{
		"batch": func(s *PostgresStore, p model.Platform, uid int64, login, addr string) error {
			return s.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, uid, login, login, addr)})
		},
		"resolve": func(s *PostgresStore, p model.Platform, uid int64, login, addr string) error {
			_, err := NewContributorResolver(s).Resolve(ctx, int16(p), uid, login, "", addr, "", "", "N", "User")
			return err
		},
		"full": func(s *PostgresStore, p model.Platform, uid int64, login, addr string) error {
			_, _, err := s.UpsertContributorFull(ctx, detID(int16(p), uid), login, uid, addr)
			if errors.Is(err, ErrAccountOnADeletedRow) {
				// An answer, not a failure: the account's identity row is on a
				// soft-deleted row and nothing was written (review 18, M2).
				return nil
			}
			return err
		},
	}
}

// F1. Two DIFFERENT accounts are observed at once under the login of a row
// that carries no number. One of them may adopt it; never both. On one
// forge that is rule 1; across forges with two different addresses it is
// rule 2. Every pair of writers, raced.
func TestTwoAccountsObservedAtOnceNeverBothAdoptOneRow(t *testing.T) {
	store := openTestStore(t)
	gh, gl := model.PlatformGitHub, model.PlatformGitLab
	w := racedWriters()
	cases := []struct {
		w1, w2 string
		p1, p2 model.Platform
	}{
		{"resolve", "resolve", gh, gh}, {"batch", "resolve", gh, gh}, {"full", "resolve", gh, gh},
		{"batch", "batch", gh, gh}, {"full", "full", gh, gh}, {"full", "batch", gh, gh},
		{"resolve", "resolve", gh, gl}, {"batch", "resolve", gh, gl}, {"batch", "batch", gh, gl},
		{"resolve", "batch", gh, gl}, {"full", "resolve", gh, gl}, {"full", "batch", gh, gl},
	}
	for _, c := range cases {
		t.Run(fmt.Sprintf("%s (platform %d) | %s (platform %d)", c.w1, c.p1, c.w2, c.p2), func(t *testing.T) {
			s1, _ := sessionStore(t, store)
			s2, _ := sessionStore(t, store)
			both, failed := 0, 0
			var firstErr error
			for i := 0; i < racedRuns; i++ {
				tag := pathsTag("race-adopt")
				a, b := smallUserID(), smallUserID()
				holder := uuid.New().String()
				seedRow(t, store, holder, tag, "", 0, nil, nil, "", "")
				removeContributors(t, store, detID(int16(c.p1), a), detID(int16(c.p2), b))
				for _, err := range atOnce(
					func() error { return w[c.w1](s1, c.p1, a, tag, tag+"-a@example.org") },
					func() error { return w[c.w2](s2, c.p2, b, tag, tag+"-b@example.net") }) {
					if err != nil {
						failed++
						if firstErr == nil {
							firstErr = err
						}
					}
				}
				if numbersOn(t, store, holder) > 1 {
					both++
				}
			}
			if both != 0 || failed != 0 {
				t.Errorf("in %d of %d runs the row carries BOTH accounts; %d writers failed (first: %v); want 0 and 0", both, racedRuns, failed, firstErr)
			}
		})
	}
}

// F7. The address search links an account to an email-only row while that
// account is observed acting. Whichever way the two interleave, one live
// row carries the account afterwards.
func TestTheLinkRacingAnObservationLeavesOneLiveRowForTheAccount(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	w := racedWriters()
	// The commit resolver's upsert too (review 17): it writes the account's
	// identity row with the row it makes, and runs again when the identity
	// row turns out to be on the linked row.
	for _, via := range []string{"batch", "resolve", "full"} {
		t.Run("link | "+via, func(t *testing.T) {
			s1, _ := sessionStore(t, store)
			s2, _ := sessionStore(t, store)
			two, failed := 0, 0
			var firstErr error
			for i := 0; i < racedRuns; i++ {
				tag, n, emailOnly := pathsTag("race-link"), smallUserID(), uuid.New().String()
				seedRow(t, store, emailOnly, "", tag+"@example.org", 0, nil, nil, "", "")
				removeContributors(t, store, detID(1, n))
				for _, err := range atOnce(
					func() error { return s1.LinkContributorToGitHubUser(ctx, emailOnly, tag, n) },
					func() error { return w[via](s2, model.PlatformGitHub, n, tag, "") }) {
					if err != nil {
						failed++
						if firstErr == nil {
							firstErr = err
						}
					}
				}
				if liveRowsOf(t, store, n) != 1 {
					two++
				}
			}
			if two != 0 || failed != 0 {
				t.Errorf("in %d of %d runs the account is not on exactly one live row; %d writers failed (first: %v); want 0 and 0", two, racedRuns, failed, firstErr)
			}
		})
	}
}

// F2. The link's and the rename's merge candidates by LOGIN are taken only
// under both rules. A GitLab user's row that holds the login, with an
// address that is not the linked row's, is no candidate: it is not merged,
// not soft-deleted, and does not gain the GitHub number.
func TestTheLinkNeverMergesARowOfTheOtherForgeWhoseAddressDiffers(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, emailRowOlder := range []bool{true, false} {
		t.Run(fmt.Sprintf("the email-only row is the older one: %v", emailRowOlder), func(t *testing.T) {
			tag, glN, ghN := pathsTag("link-rule2"), smallUserID(), smallUserID()
			gitlabRow, emailOnly := detID(2, glN), uuid.New().String()
			seedRow(t, store, gitlabRow, tag, tag+"-gl@example.org", 0, nil, glN, "", tag)
			seedIdentity(t, store, gitlabRow, model.PlatformGitLab, glN, tag, tag+"-gl@example.org")
			seedRow(t, store, emailOnly, "", tag+"-gh@example.net", 0, nil, nil, "", "")
			older := gitlabRow
			if emailRowOlder {
				older = emailOnly
			}
			mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET data_collection_date = NOW() - interval '10 days' WHERE cntrb_id=$1::uuid`, older)
			removeContributors(t, store, detID(1, ghN))
			before := everythingOf(t, store, gitlabRow)
			if err := store.LinkContributorToGitHubUser(ctx, emailOnly, tag, ghN); err != nil {
				t.Fatal(err)
			}
			mustBeUntouched(t, store, "the GitLab user's row", gitlabRow, before)
			if got := mirrorOf(t, store, emailOnly); got != fmt.Sprintf("%d|%s", ghN, tag) {
				t.Errorf("the linked row's mirror is %q, want the account linked to it", got)
			}
			// The rename shares the candidates.
			if err := store.RenameContributorGhLogin(ctx, emailOnly, tag, ghN); err != nil {
				t.Fatal(err)
			}
			mustBeUntouched(t, store, "the GitLab user's row, after the rename", gitlabRow, before)
		})
	}
	t.Run("with the linked row's own address it is a candidate, as before", func(t *testing.T) {
		tag, glN, ghN := pathsTag("link-rule2-same"), smallUserID(), smallUserID()
		gitlabRow, emailOnly := detID(2, glN), uuid.New().String()
		seedRow(t, store, gitlabRow, tag, tag+"@example.org", 0, nil, glN, "", tag)
		seedRow(t, store, emailOnly, "", strings.ToUpper(tag)+"@example.org", 0, nil, nil, "", "")
		tx, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		set, err := loadMergeCandidates(ctx, tx, emailOnly, tag, ghN, false)
		got := set.candidates
		if err != nil || len(got) != 2 {
			t.Errorf("%d candidates (%v), want the linked row and the row of the same handle and address", len(got), err)
		}
	})
}

// F3. The identity row of an account is on a SOFT-DELETED row (a merge's
// loser). Nothing records which row won, so the account is not followed
// there; and it gets NO new row either: a row at its derived id would be a
// row nothing resolves to (the resolver still returns the identity's row).
// The observation is skipped, counted, and reported in one line a batch.
// Whether the loser holds the observed login or not.
func TestAnAccountWhoseIdentityRowIsOnASoftDeletedRowGetsNoNewRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		for _, loserHoldsLogin := range []bool{true, false} {
			t.Run(fmt.Sprintf("platform %d, the loser holds the observed login: %v", p, loserHoldsLogin), func(t *testing.T) {
				tag, n := pathsTag("dead-owner"), smallUserID()
				loser, winner, own := uuid.New().String(), uuid.New().String(), detID(int16(p), n)
				loserLogin := tag
				if !loserHoldsLogin {
					loserLogin = tag + "-merged-away"
				}
				t.Cleanup(func() { removeCountRows(store, tag) })
				seedRow(t, store, loser, loserLogin, "", 1, nil, nil, "", "")
				seedIdentity(t, store, loser, p, n, tag, "")
				seedRow(t, store, winner, "", tag+"-w@example.org", 0, nil, nil, "", "")
				_, numberCol := forgeColumns(p)
				mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET `+numberCol+` = $2 WHERE cntrb_id = ANY($1::uuid[])`, []string{loser, winner}, n)
				removeContributors(t, store, own)
				loserBefore, winnerBefore := everythingOf(t, store, loser), everythingOf(t, store, winner)
				logs := observedLogs(store)
				for observation := 1; observation <= 2; observation++ {
					if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, n, tag, tag, "")}); err != nil {
						t.Fatal(err)
					}
					if got, err := NewContributorResolver(store).Resolve(ctx, int16(p), n, tag, "", "", "", "", "N", "User"); err != nil || got != loser {
						t.Errorf("observation %d resolves to (%s, %v); the resolver still returns the row the identity row is on, %s (not closed, documented)", observation, got, err, loser)
					}
				}
				if k := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own); k != 0 {
					t.Errorf("a row was made at the account's derived id, %s: nothing resolves to it", own)
				}
				mustBeUntouched(t, store, "the merge's winner", winner, winnerBefore)
				if diff := columnsChanged(loserBefore, everythingOf(t, store, loser), "node_id", "user_type"); len(diff) != 0 {
					t.Errorf("the soft-deleted row was written:\n  %s", strings.Join(diff, "\n  "))
				}
				if strings.Contains(logs.String(), "contributor batch sub-statement failed") {
					t.Errorf("the skip was reported as a failed statement:\n%s", logs.String())
				}
				if n := strings.Count(logs.String(), "contributor batch: observations skipped"); n != 2 {
					t.Errorf("%d aggregate lines for the two batches, want one a batch:\n%s", n, logs.String())
				}
			})
		}
	}
}

// F4 and its item-9 twin. The commit resolver's upsert writes the row the
// account's identity row is on, as the batch and the resolver do, and makes
// no second row for it; and it relabels gh_login only for the account the
// row's mirror describes.
func TestTheCommitResolverUpsertWritesTheRowTheAccountLivesOn(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gh := model.PlatformGitHub
	t.Run("a row at one account's derived id that carries another's mirror and identity row", func(t *testing.T) {
		tag, a, b := pathsTag("full-damaged"), smallUserID(), smallUserID()
		row := detID(1, a)
		seedRow(t, store, row, tag, "", 0, b, nil, tag, "")
		seedIdentity(t, store, row, gh, b, tag, "")
		removeContributors(t, store, detID(1, b))
		// The account whose id the row has, under another login: the mirror
		// is not its, so gh_login stays.
		if _, got, err := store.UpsertContributorFull(ctx, row, tag+"-of-a", a, ""); err != nil || got != row {
			t.Fatalf("UpsertContributorFull for the row's own id = (%s, %v)", got, err)
		}
		if got := mirrorOf(t, store, row); got != fmt.Sprintf("%d|%s", b, tag) {
			t.Errorf("the mirror is %q after the upsert of the account the mirror does not describe, want it kept, %d|%s", got, b, tag)
		}
		// The account the mirror describes: the same row, no second one.
		created, got, err := store.UpsertContributorFull(ctx, detID(1, b), tag, b, "")
		if err != nil || created || got != row {
			t.Errorf("UpsertContributorFull for the account whose identity row is on the row = (created %v, %s, %v), want that row, %s", created, got, err, row)
		}
		if k := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE gh_user_id = $1`, b); k != 1 {
			t.Errorf("%d rows carry the account's number, want the one", k)
		}
	})
	t.Run("a row at one account's derived id with an empty mirror and another's identity row", func(t *testing.T) {
		tag, a, b := pathsTag("full-empty-mirror"), smallUserID(), smallUserID()
		row := detID(1, a)
		seedRow(t, store, row, tag, "", 0, nil, nil, "", "")
		seedIdentity(t, store, row, gh, b, tag+"-of-b", "")
		removeContributors(t, store, detID(1, b))
		if _, got, err := store.UpsertContributorFull(ctx, detID(1, b), tag+"-of-b", b, ""); err != nil || got != row {
			t.Fatalf("UpsertContributorFull = (%s, %v), want the row the identity row is on, %s", got, err, row)
		}
		if got := mirrorOf(t, store, row); got != "NULL|" {
			t.Errorf("the mirror is %q after the upsert of the second account, want it left empty: the row is at another account's derived id", got)
		}
	})
	for _, loginHeld := range []bool{true, false} {
		t.Run(fmt.Sprintf("the identity row on a row with a random id, the login held by another row: %v", loginHeld), func(t *testing.T) {
			tag, n := pathsTag("full-owner"), smallUserID()
			owner, holder := uuid.New().String(), uuid.New().String()
			seedRow(t, store, owner, tag+"-old", "", 0, nil, nil, "", "")
			seedIdentity(t, store, owner, gh, n, tag+"-old", "")
			if loginHeld {
				seedRow(t, store, holder, tag, "", 0, nil, nil, "", "")
			}
			removeContributors(t, store, detID(1, n))
			t.Cleanup(func() { removeCountRows(store, tag) })
			before := everythingOf(t, store, holder)
			created, got, err := store.UpsertContributorFull(ctx, detID(1, n), tag, n, "")
			if err != nil || created || got != owner {
				t.Errorf("UpsertContributorFull = (created %v, %s, %v), want the row the identity row is on, %s", created, got, err, owner)
			}
			if k := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, detID(1, n)); k != 0 {
				t.Errorf("a second row was made at the derived id")
			}
			if loginHeld {
				mustBeUntouched(t, store, "the row that holds the login", holder, before)
			}
			if got := mirrorOf(t, store, owner); got != fmt.Sprintf("%d|%s", n, tag) {
				t.Errorf("the mirror of the account's row is %q, want %d|%s", got, n, tag)
			}
		})
	}
}

// F5. Rule 2 in the commit resolver's upsert: the commit address is the
// observation's address. A GitLab user's row with another address is not
// taken by a GitHub account of the same login; with the same address, or
// with a commit address that is no mailbox, it is, as before.
func TestTheCommitResolverUpsertAppliesRule2WithTheCommitAddress(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		commit  func(tag string) string
		adopted bool
	}{
		{"another address", func(tag string) string { return tag + "-commit@example.net" }, false},
		{"the row's address in another letter case", func(tag string) string { return strings.ToUpper(tag) + "-gl@example.org" }, true},
		{"a noreply address", func(string) string { return "7+someone@users.noreply.github.com" }, true},
		{"no address", func(string) string { return "" }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tag, glN, ghN := pathsTag("full-rule2"), smallUserID(), smallUserID()
			gitlabRow, own := detID(2, glN), detID(1, ghN)
			seedRow(t, store, gitlabRow, tag, tag+"-gl@example.org", 0, nil, glN, "", tag)
			seedIdentity(t, store, gitlabRow, model.PlatformGitLab, glN, tag, tag+"-gl@example.org")
			removeContributors(t, store, own)
			before := everythingOf(t, store, gitlabRow)
			_, got, err := store.UpsertContributorFull(ctx, own, tag, ghN, tc.commit(tag))
			if err != nil {
				t.Fatal(err)
			}
			if tc.adopted && got != gitlabRow {
				t.Errorf("returned %s, want the row of the same handle on GitLab, %s", got, gitlabRow)
			}
			if !tc.adopted {
				if got != own {
					t.Errorf("returned %s, want the account's own row, %s", got, own)
				}
				mustBeUntouched(t, store, "the GitLab user's row", gitlabRow, before)
			}
		})
	}
}

// The address the commit resolver leaves on a row it adopts is its
// cntrb_canonical. Rule 2 reads it as one of the row's addresses: an account
// of the other forge with another address is not adopted onto that row.
func TestRule2ReadsTheCanonicalAddress(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, w := range observers {
		tag, ghN, glN := pathsTag("rule2-canonical"), smallUserID(), smallUserID()
		holder := uuid.New().String()
		seedRow(t, store, holder, tag, "", 0, nil, nil, "", "")
		removeContributors(t, store, detID(1, ghN), detID(2, glN))
		if _, got, err := store.UpsertContributorFull(ctx, detID(1, ghN), tag, ghN, tag+"-commit@example.org"); err != nil || got != holder {
			t.Fatalf("UpsertContributorFull = (%s, %v), want the row with no number adopted, %s", got, err, holder)
		}
		if got, own := w.observe(t, store, model.PlatformGitLab, glN, tag, tag+"-other@example.net"), detID(2, glN); got != own {
			t.Errorf("%s: the GitLab account with another address resolved to %s, want its own row, %s", w.name, got, own)
		}
	}
}

// F8. What counts as an address in rule 2: a noreply or an automated
// sender's address is no mailbox on either side, and the row's addresses
// include its alias rows.
func TestRule2ReadsMailboxesAndAliases(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, tc := range []struct {
		name            string
		rowEmail, alias func(tag string) string
		observed        func(tag string) string
		adopted         bool
	}{
		{name: "the row has only a noreply address", rowEmail: func(string) string { return "9+x@users.noreply.github.com" },
			observed: func(tag string) string { return tag + "@example.org" }, adopted: true},
		{name: "the row has only an automated sender's address", rowEmail: func(string) string { return "noreply@example.org" },
			observed: func(tag string) string { return tag + "@example.org" }, adopted: true},
		{name: "the observed address is the row's alias", rowEmail: func(tag string) string { return tag + "-first@example.org" },
			alias: func(tag string) string { return tag + "-second@example.org" }, observed: func(tag string) string { return tag + "-SECOND@example.org" }, adopted: true},
		{name: "the observed address is neither the row's nor its alias", rowEmail: func(tag string) string { return tag + "-first@example.org" },
			alias: func(tag string) string { return tag + "-second@example.org" }, observed: func(tag string) string { return tag + "-third@example.org" }, adopted: false},
		{name: "the row has only an alias and it differs", rowEmail: func(string) string { return "" },
			alias: func(tag string) string { return tag + "-second@example.org" }, observed: func(tag string) string { return tag + "-third@example.org" }, adopted: false},
	} {
		for _, w := range observers {
			t.Run(tc.name+", "+w.name, func(t *testing.T) {
				h := newLoginHolder(t, store, "rule2-mailbox", model.PlatformGitHub, holderMirrorAndIdentity, "")
				mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_email = $2 WHERE cntrb_id = $1::uuid`, h.id, tc.rowEmail(h.login))
				if tc.alias != nil {
					insertAlias(t, store, h.id, tc.alias(h.login))
				}
				uid := smallUserID()
				own := detID(2, uid)
				removeContributors(t, store, own)
				got := w.observe(t, store, model.PlatformGitLab, uid, h.login, tc.observed(h.login))
				if want := map[bool]string{true: h.id, false: own}[tc.adopted]; got != want {
					t.Errorf("resolved to %s, want %s (adopted: %v)", got, want, tc.adopted)
				}
			})
		}
	}
}

// F6. An observation of another SERVER of a forge, as the store sends it
// (obsArgs): the number goes with the server's own platform_id and its own
// derived id, so the rules read it as an account of another forge (rule
// 2), never as a login alone, which is the weakest rule, and never as the
// account of the same number on the database's historical server. Nothing
// is written to that row for it. (Before chunk 2's storage step a second
// server was an instance string and derived no id; it is the server's
// platform_id now, summary/77.)
func TestAnObservationOfAnotherServerIsNeverALoginAlone(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	ensureTestPlatform(t, store, secondGitLabServer)
	h := newLoginHolder(t, store, "server-obs", model.PlatformGitLab, holderMirrorAndIdentity, "row@example.org")
	o := observation{platform: int16(secondGitLabServer), userID: h.uid, login: h.login, address: "other@example.net"}
	args := o.obsArgs()
	if args[1] == nil {
		t.Fatalf("obsArgs sends no user number for an observation of another server: the rules would read it as a login alone")
	}
	if want := PlatformUUID(int(secondGitLabServer), h.uid).String(); args[6] != want {
		t.Errorf("obsArgs sends the derived id %v for server %d, want %s", args[6], secondGitLabServer, want)
	}
	if args[6] == h.id {
		t.Fatalf("server %d's user %d derives the id of server 2's user %d (%s)", secondGitLabServer, h.uid, h.uid, h.id)
	}
	// takes and adoptable are false: the row carries another forge's number
	// (server 2's, in gl_id and its identity row) and another address. The
	// mirror fragment answers for gl_id alone, which is server 2's, so a row
	// that carries no other number of server 198 reads true; no statement
	// writes a mirror without first owning the identity or taking the row.
	got := pathsText(t, store, `
		WITH obs AS (SELECT $2::smallint AS platform_id, $3::bigint AS user_id, $4::text AS address,
		                    $5::text AS login, $6::smallint AS github, $7::smallint AS gitlab,
		                    $8::uuid AS det_id)
		SELECT `+takesObservationSQL+`::text || '|' || `+adoptableByLoginSQL+`::text || '|' || `+mirrorIsOfObservedForgeUserSQL+`::text
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, append([]any{h.id}, args...)...)
	if got != "false|false|true" {
		t.Errorf("an observation of another server, with another address, against a numbered row reads takes|adoptable|mirror = %s, want false|false|true", got)
	}
	// The same number on another server is not the row's account: no
	// login history for it.
	before := historyOf(t, store, h.id)
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := recordLoginObservation(ctx, tx, h.id, o.user(), h.login+"-elsewhere", LoginSourceObservation); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if got := historyOf(t, store, h.id); got != before {
		t.Errorf("login history %q after an observation of another server, was %q", got, before)
	}
}

// F9. A batch entry attaches the identity it is keyed by and no other
// numbered one: a second account inside one entry would be attached to the
// first one's row with no rule asked. It is skipped and counted.
func TestABatchEntryAttachesOnlyTheIdentityItIsKeyedBy(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		tag, a, b := pathsTag("two-idents"), smallUserID(), smallUserID()
		removeContributors(t, store, detID(int16(p), a), detID(int16(p), b))
		logs := observedLogs(store)
		c := model.Contributor{Login: tag, Identities: []model.ContributorIdentity{
			{Platform: p, UserID: a, Login: tag}, {Platform: p, UserID: b, Login: tag + "-second"}}}
		if err := store.UpsertContributorBatch(ctx, []model.Contributor{c}); err != nil {
			t.Fatal(err)
		}
		if got := ownerOf(t, store, p, a) + "|" + ownerOf(t, store, p, b); got != detID(int16(p), a)+"|" {
			t.Errorf("platform %d: the two identities belong to %q, want the first on its row and the second attached nowhere", p, got)
		}
		if !strings.Contains(logs.String(), "contributor batch: observations skipped") {
			t.Errorf("platform %d: the identity that was not attached is not reported:\n%s", p, logs.String())
		}
	}
}

// F10. A mirror number is never left beside a login that came without one.
// A row at an account's derived id with a stored login and NO number (a
// login nothing vouches for) is that account's by its id: when its number is
// filled, the login beside it becomes that account's login.
func TestAMirrorNumberIsNeverFilledBesideAnotherLogin(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		for _, w := range observers {
			t.Run(fmt.Sprintf("platform %d, %s", p, w.name), func(t *testing.T) {
				tag, a := pathsTag("mirror-pair"), smallUserID()
				row := detID(int16(p), a)
				seedRow(t, store, row, tag+"-first", "", 0, nil, nil, "", "")
				loginCol, numberCol := forgeColumns(p)
				mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET `+loginCol+` = $2 WHERE cntrb_id = $1::uuid`, row, tag+"-of-another")
				if got := w.observe(t, store, p, a, tag+"-of-a", ""); got != row {
					t.Fatalf("resolved to %s, want the row at the derived id, %s", got, row)
				}
				got := pathsText(t, store, `SELECT COALESCE(`+numberCol+`::text, 'NULL') || '|' || `+loginCol+` FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row)
				if got != fmt.Sprintf("%d|%s-of-a", a, tag) && got != "NULL|"+tag+"-of-another" {
					t.Errorf("the mirror is %q: a number beside another login. Want the account's number with its login, or neither written", got)
				}
			})
		}
	}
}

// F10, the batch's mirror fill when no relabel runs: the row at the
// account's derived id holds the observed login as its cntrb_login, a stored
// gh_login or gl_username of unknown origin, and no number.
func TestTheBatchFillsTheLoginWithTheNumber(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		tag, a := pathsTag("mirror-fill"), smallUserID()
		row := detID(int16(p), a)
		seedRow(t, store, row, tag, "", 0, nil, nil, "", "")
		loginCol, numberCol := forgeColumns(p)
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET `+loginCol+` = $2 WHERE cntrb_id = $1::uuid`, row, tag+"-of-another")
		if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, a, tag, tag, "")}); err != nil {
			t.Fatal(err)
		}
		if got := pathsText(t, store, `SELECT COALESCE(`+numberCol+`::text, 'NULL') || '|' || `+loginCol+` FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row); got != fmt.Sprintf("%d|%s", a, tag) {
			t.Errorf("platform %d: the mirror is %q, want the account's number with its login, %d|%s", p, got, a, tag)
		}
		// A login beside its own number is kept (fill-only, as before).
		if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, a, tag, tag+"-renamed-on-the-identity", "")}); err != nil {
			t.Fatal(err)
		}
		if got := pathsText(t, store, `SELECT `+loginCol+` FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row); got != tag {
			t.Errorf("platform %d: the login beside an established number is %q after an observation with the same row login, want it kept, %q", p, got, tag)
		}
	}
}

// (i) An id that only LOOKS derived (its last seven bytes zero) and whose
// first byte is not a forge with user numbers carries no number.
func TestAnIDThatIsNoForgesDerivedIDCarriesNoNumber(t *testing.T) {
	store := openTestStore(t)
	probe := `WITH obs AS (SELECT $2::smallint AS platform_id, $3::bigint AS user_id,
		                    $4::smallint AS github, $5::smallint AS gitlab, NULL::uuid AS det_id, ''::text AS address)
		SELECT (SELECT nums.differing::text || '|' || nums.other::text || '|' || (nums.same OR nums.differing)::text FROM obs, LATERAL ` + forgeNumbersOfRowSQL + ` nums)
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`
	tail := fmt.Sprintf("%08d", smallUserID()%100_000_000)
	for _, first := range []string{"00", "03", "ff"} {
		id := first + tail[:6] + "-" + tail[6:] + "00-0000-0000-000000000000"
		seedRow(t, store, id, "", "", 0, nil, nil, "", "")
		for _, p := range bothForges {
			if got := pathsText(t, store, probe, id, int16(p), smallUserID(), int16(model.PlatformGitHub), int16(model.PlatformGitLab)); got != "false|false|false" {
				t.Errorf("the id %s (first byte %s is no forge with user numbers) reads differing|other|of_forge = %s for platform %d, want no number at all", id, first, got, p)
			}
		}
	}
}

// (ii) DOCUMENTED BEHAVIOUR, NOT CLOSED. A SOFT-DELETED row at an account's
// derived id is still written by a numbered observation of that account and
// is what the observation resolves to, as before the login rules: the row
// at the derived id is the account's, and nothing says where a merge sent
// it. Held here so that a change to it is seen.
func TestDocumentedASoftDeletedRowAtTheDerivedIDIsStillWritten(t *testing.T) {
	store := openTestStore(t)
	for _, p := range bothForges {
		for _, w := range observers {
			tag, n := pathsTag("dead-det"), smallUserID()
			row := detID(int16(p), n)
			seedRow(t, store, row, tag, "", 1, nil, nil, "", "")
			if got := w.observe(t, store, p, n, tag, ""); got != row {
				t.Errorf("platform %d, %s: resolved to %s; today a soft-deleted row at the derived id, %s, is what its account resolves to: the documented behaviour has changed", p, w.name, got, row)
			}
			if got := ownerOf(t, store, p, n); got != row {
				t.Errorf("platform %d, %s: the identity row belongs to %q, today it is made on the soft-deleted row at the derived id", p, w.name, got)
			}
		}
	}
}
