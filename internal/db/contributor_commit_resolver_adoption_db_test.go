// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// The commit resolver's upsert (UpsertContributorFull) adopting the row
// that holds its login (review 17, R17-1 and R17-4).
//
// The upsert probes where the account lives, finds nothing, finds the
// login held by a row X that the two login rules let it adopt, and goes to
// lock X. While it waits for the lock the account gets a row elsewhere: its
// derived-id row, an identity row on another row, or the address search's
// link onto an email-only row. The adoption must then not happen: two live
// rows for one account is the defect the rules exist to prevent. And when
// the adoption does happen, it writes the account's identity row on X, so
// that the other writers, which go by identity rows, find X.

// adoptionHolder stores X: a GitLab user's row holding the login, with an
// address, so that a GitHub account observed with that address is adopted
// (rule 2) and one observed with another is not.
func adoptionHolder(t *testing.T, store *PostgresStore, tag string, glNumber int64) string {
	t.Helper()
	x := uuid.New().String()
	seedRow(t, store, x, tag, tag+"-a@example.org", 0, nil, glNumber, "", tag)
	return x
}

// R17-1, deterministic. The other row is made while the upsert waits for
// X's lock, in three ways; after it the account is on exactly ONE live row
// and X carries no GitHub number and no GitHub identity row of it.
func TestTheCommitResolverDoesNotAdoptARowOnceTheAccountHasAnother(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, variant := range []string{"its derived-id row", "its derived-id row with no identity row", "an identity row on another row", "the address search's link"} {
		t.Run(variant, func(t *testing.T) {
			tag, n := pathsTag("full-adopt-late"), smallUserID()
			x := adoptionHolder(t, store, tag, mixGitLabNumber(t, store, 900_000, 50_000))
			z := uuid.New().String()
			removeContributors(t, store, detID(1, n), z)
			if variant == "the address search's link" {
				seedRow(t, store, z, "", tag+"-b@example.net", 0, nil, nil, "", "")
			}
			held, err := store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = held.Rollback(ctx) }()
			if _, err := held.Exec(ctx, lockContributorRowSQL, x); err != nil {
				t.Fatal(err)
			}
			session, _ := sessionStore(t, store)
			result, ended := make(chan error, 1), make(chan struct{})
			go func() {
				_, _, err := session.UpsertContributorFull(ctx, detID(1, n), tag, n, tag+"-a@example.org")
				result <- err
				close(ended)
			}()
			if !awaitLockWaiters(t, store, "FOR UPDATE", 1, ended) {
				t.Fatalf("the upsert did not wait for X's lock: the fixture is not the case (%v)", <-result)
			}
			exec := func(sql string, args ...any) {
				t.Helper()
				if _, err := held.Exec(ctx, sql, args...); err != nil {
					t.Fatalf("%s: %v", sql, err)
				}
			}
			switch variant {
			case "its derived-id row":
				exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_user_id, gh_login) VALUES ($1::uuid, '', $2, $3)`, detID(1, n), n, tag)
				exec(`INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 1, $2, $3)`, detID(1, n), n, tag)
			case "its derived-id row with no identity row":
				// As a writer of an earlier release left it: only the row at
				// the derived id says the account is there.
				exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_user_id, gh_login) VALUES ($1::uuid, '', $2, $3)`, detID(1, n), n, tag)
			case "an identity row on another row":
				exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_user_id, gh_login) VALUES ($1::uuid, '', $2, $3)`, z, n, tag)
				exec(`INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 1, $2, $3)`, z, n, tag)
			case "the address search's link":
				// X is no candidate of this link (rule 2: X's address is not
				// the linked row's), so it never waits for X's lock, which this
				// test holds; bounded, so that a link that does wait fails here
				// instead of hanging the package.
				other, _ := sessionStore(t, store)
				linkCtx, cancel := context.WithTimeout(ctx, twoSessionPatience)
				defer cancel()
				if err := other.LinkContributorToGitHubUser(linkCtx, z, tag, n); err != nil {
					t.Fatalf("the link (it must not wait for X): %v", err)
				}
			}
			if err := held.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := awaitResult(t, "the upsert", result); err != nil {
				t.Fatalf("the upsert failed: %v", err)
			}
			if live := liveRowsOf(t, store, n); live != 1 {
				t.Errorf("the account is on %d live rows, want 1", live)
			}
			if got := pathsText(t, store, `SELECT COALESCE(gh_user_id::text, '') FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, x); got != "" {
				t.Errorf("X took the account's number %s although the account has a row elsewhere", got)
			}
			if got := ownerOf(t, store, model.PlatformGitHub, n); got == x {
				t.Errorf("the account's identity row is on X although the account has a row elsewhere")
			}
		})
	}
}

// R17-1 (b) and R17-4. A row the commit resolver adopts gets the account's
// identity row, so the batch and the resolver, which go by identity rows,
// find the account on X and make no second row; and a row the commit
// resolver updates by its id gets the identity row it lacked. An identity
// row already on another row is never moved.
func TestTheCommitResolverWritesTheIdentityRowOfTheRowItWrites(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	t.Run("an adopted row", func(t *testing.T) {
		tag, n := pathsTag("full-adopt-ident"), smallUserID()
		x := adoptionHolder(t, store, tag, mixGitLabNumber(t, store, 900_000, 50_000))
		removeContributors(t, store, detID(1, n))
		created, got, err := store.UpsertContributorFull(ctx, detID(1, n), tag, n, tag+"-a@example.org")
		if err != nil || created || got != x {
			t.Fatalf("UpsertContributorFull = (created %v, %s, %v), want X adopted, %s", created, got, err, x)
		}
		if owner := ownerOf(t, store, model.PlatformGitHub, n); owner != x {
			t.Errorf("the account's identity row belongs to %q, want the adopted row, %s", owner, x)
		}
		for _, w := range observers {
			if got := w.observe(t, store, model.PlatformGitHub, n, tag, tag+"-b@example.net"); got != x {
				t.Errorf("%s: the account resolves to %s, want the row the commit resolver adopted, %s", w.name, got, x)
			}
		}
		if live := liveRowsOf(t, store, n); live != 1 {
			t.Errorf("the account is on %d live rows, want 1", live)
		}
	})
	t.Run("a row at the derived id with no identity row", func(t *testing.T) {
		tag, n := pathsTag("full-own-ident"), smallUserID()
		row := detID(1, n)
		seedRow(t, store, row, tag, "", 0, nil, nil, "", "")
		for call := 1; call <= 2; call++ {
			if _, got, err := store.UpsertContributorFull(ctx, row, tag, n, ""); err != nil || got != row {
				t.Fatalf("call %d: UpsertContributorFull = (%s, %v), want %s", call, got, err, row)
			}
			if owner := ownerOf(t, store, model.PlatformGitHub, n); owner != row {
				t.Errorf("call %d: the account's identity row belongs to %q, want its row, %s", call, owner, row)
			}
		}
	})
	t.Run("an identity row on a soft-deleted row is not moved", func(t *testing.T) {
		tag, n := pathsTag("full-dead-ident"), smallUserID()
		row, dead := detID(1, n), uuid.New().String()
		seedRow(t, store, row, tag, "", 0, nil, nil, "", "")
		seedRow(t, store, dead, tag+"-merged", "", 1, nil, nil, "", "")
		seedIdentity(t, store, dead, model.PlatformGitHub, n, tag, "")
		if _, got, err := store.UpsertContributorFull(ctx, row, tag, n, ""); err != nil || got != row {
			t.Fatalf("UpsertContributorFull = (%s, %v), want the row at the derived id, %s", got, err, row)
		}
		if owner := ownerOf(t, store, model.PlatformGitHub, n); owner != dead {
			t.Errorf("the identity row belongs to %q after the upsert, want it left where it was, %s", owner, dead)
		}
	})
	t.Run("a call with no number writes no identity row", func(t *testing.T) {
		tag := pathsTag("full-no-number-ident")
		row := uuid.New().String()
		seedRow(t, store, row, tag, "", 0, nil, nil, "", "")
		if _, _, err := store.UpsertContributorFull(ctx, row, tag, 0, ""); err != nil {
			t.Fatal(err)
		}
		if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid`, row); n != 0 {
			t.Errorf("%d identity rows were written for a call with no number", n)
		}
	})
}

// The concurrency matrix's pairs for the commit resolver (review 17): one
// account observed at once by the commit resolver with the address of the
// login's holder X (which rule 2 lets it adopt) and by another writer with
// another address (which rule 2 refuses); and the link racing the commit
// resolver. Every run must leave the account on ONE live row.
func TestOneAccountObservedAtOnceWithTwoAddressesIsOnOneRow(t *testing.T) {
	store := openTestStore(t)
	w := racedWriters()
	for _, via := range []string{"resolve", "batch"} {
		for _, fullFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("full | %s, full started first: %v", via, fullFirst), func(t *testing.T) {
				s1, _ := sessionStore(t, store)
				s2, _ := sessionStore(t, store)
				two, failed := 0, 0
				var firstErr error
				for i := 0; i < racedRuns; i++ {
					tag, n := pathsTag("race-two-addr"), smallUserID()
					adoptionHolder(t, store, tag, 800_000+int64(i))
					removeContributors(t, store, detID(1, n))
					full := func() error { return w["full"](s1, model.PlatformGitHub, n, tag, tag+"-a@example.org") }
					other := func() error { return w[via](s2, model.PlatformGitHub, n, tag, tag+"-b@example.net") }
					fns := []func() error{full, other}
					if !fullFirst {
						fns = []func() error{other, full}
					}
					for _, err := range atOnce(fns...) {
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
}
