// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// The address search must not put account B onto the row of account A
// ("Login is not identity" in docs/architecture/contributor-resolution.md).
//
// The path that did: the resolver made the row of GitHub user A at A's
// derived id with its identity row and an EMPTY gh_user_id; the search's
// candidate query took every live row with an address and an empty
// gh_user_id, so A's row was one; GitHub's user search by address returned
// another account with that public address (an organisation the person
// owns); and the link wrote that account's number and login into the
// row's mirror columns and gave the row a second GitHub identity row.

// searchCandidates is the ids the address search would take, all of them.
func searchCandidates(t *testing.T, store *PostgresStore) map[string]bool {
	t.Helper()
	const all = 10_000_000 // more rows than the test database holds
	got, err := store.GetContributorsNeedingSearch(context.Background(), all)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]bool{}
	for _, c := range got {
		out[c.CntrbID] = true
	}
	return out
}

// The whole path, with the resolver's own row. The person's row is no
// candidate. Should the link be sent for it all the same, it is refused
// with the typed result: nothing of the other account is written onto the
// row (no mirror, no identity row), no row is made for the other account,
// nothing is merged, and the attempt is stamped.
func TestTheAddressSearchLeavesTheRowOfAnotherAccountAlone(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gh := model.PlatformGitHub
	login, person, organisation := pathsTag("person"), smallUserID(), smallUserID()
	addr := login + "@example.org"
	row := detID(int16(gh), person)
	removeContributors(t, store, row, detID(int16(gh), organisation))

	// (1) The resolver makes the person's row from an issue author.
	if got, err := NewContributorResolver(store).Resolve(ctx, int16(gh), person, login, "A Person", addr, "", "", "N", "User"); err != nil || got != row {
		t.Fatalf("Resolve = (%s, %v), want the row at the derived id, %s", got, err, row)
	}
	// (2) It is not a candidate of the address search: it IS a GitHub user.
	if searchCandidates(t, store)[row] {
		t.Errorf("the row of GitHub user %d (%s) is a candidate of the address search: it already is a numbered GitHub user", person, row)
	}
	// (3)+(4) The search answered with an organisation of the same public
	// address, and the link is sent.
	before := everythingOf(t, store, row)
	err := store.LinkContributorToGitHubUser(ctx, row, login+"-org", organisation)
	if !errors.Is(err, ErrContributorIsAnotherAccount) {
		t.Errorf("the link of account %d to the row of account %d returned %v, want ErrContributorIsAnotherAccount", organisation, person, err)
	}
	if diff := columnsChanged(before, everythingOf(t, store, row), "cntrb_last_search_attempted_at"); len(diff) != 0 {
		t.Errorf("the refused link wrote to the person's row:\n  %s", strings.Join(diff, "\n  "))
	}
	if got := pathsText(t, store, `SELECT (cntrb_last_search_attempted_at IS NOT NULL)::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row); got != "true" {
		t.Errorf("the refused link left no attempt stamp: the same address would be searched every cycle")
	}
	if owner := ownerOf(t, store, gh, organisation); owner != "" {
		t.Errorf("the organisation's identity row was made, for %s: it was not observed doing anything", owner)
	}
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, detID(int16(gh), organisation)); n != 0 {
		t.Errorf("a row was made for the organisation from an address search")
	}

	// The organisation has a row of its own (it was observed acting): the
	// link for the person's row merges neither into the other.
	if _, err := NewContributorResolver(store).Resolve(ctx, int16(gh), organisation, login+"-org", "", addr, "", "", "N2", "Organization"); err != nil {
		t.Fatal(err)
	}
	orgRow := detID(int16(gh), organisation)
	before, orgBefore := everythingOf(t, store, row), everythingOf(t, store, orgRow)
	if err := store.LinkContributorToGitHubUser(ctx, row, login+"-org", organisation); !errors.Is(err, ErrContributorIsAnotherAccount) {
		t.Errorf("the second link returned %v, want ErrContributorIsAnotherAccount", err)
	}
	if diff := columnsChanged(before, everythingOf(t, store, row), "cntrb_last_search_attempted_at"); len(diff) != 0 {
		t.Errorf("the refused link wrote to the person's row:\n  %s", strings.Join(diff, "\n  "))
	}
	mustBeUntouched(t, store, "the organisation's own row", orgRow, orgBefore)
}

// mirrorOf is a row's GitHub mirror, "number|login".
func mirrorOf(t *testing.T, store *PostgresStore, id string) string {
	t.Helper()
	return pathsText(t, store, `SELECT COALESCE(gh_user_id::text, 'NULL') || '|' || gh_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
}

// DOCUMENTED BEHAVIOUR FOR EXISTING ROWS, AWAITING THE OPERATOR'S
// CONFIRMATION. Earlier releases attached a second account's identity row
// to a contributor (the address search did, and a login match did). No
// release rewrites those rows, and for them every later numbered
// observation of the second account B is the row's: the resolver finds B's
// identity row (step 2) and returns A's row, and the batch writes B's
// observation to A's row. B's issues, pull requests and comments are
// therefore counted under A. New links of that kind are no longer made
// (TestTheAddressSearchLeavesTheRowOfAnotherAccountAlone and the login
// tests). What a second observation may NOT do any more is fill the row's
// mirror, which describes the account the row belongs to.
func TestDocumentedAwaitingConfirmationAnExistingSecondIdentityIsCountedUnderItsRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			login, person, second := pathsTag("counted"), smallUserID(), smallUserID()
			row := detID(int16(p), person)
			removeContributors(t, store, row, detID(int16(p), second))
			loginCol, numberCol := forgeColumns(p)
			mirror := func() string {
				return pathsText(t, store, `SELECT COALESCE(`+numberCol+`::text, 'NULL') || '|' || `+loginCol+` FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row)
			}
			// As an earlier release left it: the person's row at its derived
			// id with its identity row and an empty mirror, and the second
			// account's identity row on it.
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, $2, 0)`, row, login)
			t.Cleanup(func() { removeCountRows(store, login) })
			for uid, l := range map[int64]string{person: login, second: login + "-app[bot]"} {
				mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, $2, $3, $4)`, row, int16(p), uid, l)
			}
			if got, err := NewContributorResolver(store).Resolve(ctx, int16(p), second, login+"-app[bot]", "", "", "", "", "N2", "Bot"); err != nil || got != row {
				t.Errorf("the second account resolves to (%s, %v); today it resolves to the row its identity row is on, %s: the documented behaviour has changed", got, err, row)
			}
			if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, second, login+"-app[bot]", login+"-app[bot]", "")}); err != nil {
				t.Fatal(err)
			}
			if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, detID(int16(p), second)); n != 0 {
				t.Errorf("the batch made a row of its own for the second account; today its observation goes to the row its identity row is on: the documented behaviour has changed")
			}
			if got := mirror(); got != "NULL|" {
				t.Errorf("the mirror of the row is %q after the second account was observed, want it left empty: it describes the account the row belongs to, %d", got, person)
			}
			// The row's own account fills it.
			if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, person, login, login, "")}); err != nil {
				t.Fatal(err)
			}
			if got := mirror(); got != fmt.Sprintf("%d|%s", person, login) {
				t.Errorf("the mirror of the row is %q after its own account was observed, want %d|%s", got, person, login)
			}
		})
	}
}

// The resolver fills the mirror columns of the row it makes at the derived
// id (it has the number), on both forges, and fills only: a row that is
// already there keeps what it has.
func TestTheResolverFillsTheMirrorOfTheRowItMakes(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			login, uid := pathsTag("mirror-made"), smallUserID()
			row := detID(int16(p), uid)
			removeContributors(t, store, row)
			if got, err := NewContributorResolver(store).Resolve(ctx, int16(p), uid, login, "", "", "", "", "N", "User"); err != nil || got != row {
				t.Fatalf("Resolve = (%s, %v), want %s", got, err, row)
			}
			loginCol, numberCol := forgeColumns(p)
			otherLoginCol, otherNumberCol := forgeColumns(otherForge(p))
			read := func(id string) string {
				return pathsText(t, store, `SELECT cntrb_login || '|' || `+loginCol+` || '|' || COALESCE(`+numberCol+`::text, 'NULL') || '|' || `+otherLoginCol+` || '|' || COALESCE(`+otherNumberCol+`::text, 'NULL')
					FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
			}
			if got, want := read(row), fmt.Sprintf("%s|%s|%d||NULL", login, login, uid); got != want {
				t.Errorf("the row the resolver made is %q, want its own forge's login and number filled and the other forge's empty, %q", got, want)
			}

			// A row already at the derived id, with no identity row and a
			// mirror of its own: the resolver's insert meets it and fills
			// nothing over what is there.
			login2, uid2 := pathsTag("mirror-there"), smallUserID()
			row2 := detID(int16(p), uid2)
			removeContributors(t, store, row2)
			const established = 7 // any number that is not uid2
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, `+loginCol+`, `+numberCol+`, cntrb_deleted)
				VALUES ($1::uuid, $2, 'established', $3, 0)`, row2, login2, established)
			if got, err := NewContributorResolver(store).Resolve(ctx, int16(p), uid2, login2+"-now", "", "", "", "", "N", "User"); err != nil || got != row2 {
				t.Fatalf("Resolve = (%s, %v), want %s", got, err, row2)
			}
			if got, want := read(row2), fmt.Sprintf("%s|established|%d||NULL", login2, established); got != want {
				t.Errorf("the row that was already there is %q, want its mirror kept, %q", got, want)
			}
		})
	}
}

// Who is a candidate of the address search. A row that carries a numbered
// GitHub identity, or sits at a GitHub derived id, is not; an email-only
// row is, as before; so is a row that is only a GitLab user.
func TestTheAddressSearchTakesNoRowThatIsAlreadyAGitHubUser(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gh, gl := int16(model.PlatformGitHub), int16(model.PlatformGitLab)
	tag := pathsTag("cand")
	n := 0
	row := func(id string, identityOn int16, uid int64) string {
		t.Helper()
		n++
		removeContributors(t, store, id)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted)
			VALUES ($1::uuid, '', $2, 0)`, id, fmt.Sprintf("%s-%d@example.org", tag, n))
		if identityOn != 0 {
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login)
				VALUES ($1::uuid, $2, $3, $4)`, id, identityOn, uid, fmt.Sprintf("%s-%d", tag, n))
		}
		return id
	}
	const beyondUint32 = int64(1) << 33 // the derived id's second layout
	cases := []struct {
		what      string
		id        string
		candidate bool
	}{
		{"an email-only row", row(uuid.New().String(), 0, 0), true},
		{"a row with a GitLab identity only", row(uuid.New().String(), gl, smallUserID()), true},
		{"a row at a GitLab derived id", row(detID(gl, smallUserID()), 0, 0), true},
		{"a row with a numbered GitHub identity, at a random id", row(uuid.New().String(), gh, smallUserID()), false},
		{"a row at a GitHub derived id with its identity row", func() string { u := smallUserID(); return row(detID(gh, u), gh, u) }(), false},
		{"a row at a GitHub derived id with no identity row", row(detID(gh, smallUserID()), 0, 0), false},
		{"a row at a GitHub derived id of the second layout", row(detID(gh, beyondUint32+smallUserID()), 0, 0), false},
	}
	got := searchCandidates(t, store)
	for _, tc := range cases {
		if got[tc.id] != tc.candidate {
			t.Errorf("%s (%s): candidate = %v, want %v", tc.what, tc.id, got[tc.id], tc.candidate)
		}
	}
}

// The link and the breadth rename refuse, by rule 1, a row that belongs to
// another GitHub account: one that carries another number in its mirror
// column, in an identity row, or as the number its own id derives from.
// Nothing of the other account is written; the link leaves its attempt
// stamp. A row with no GitHub number, or with the same one, is linked and
// relabelled as before.
func TestTheLinkAndTheRenameRefuseARowOfAnotherGitHubAccount(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gh := model.PlatformGitHub
	for _, kind := range []holderKind{holderMirrorAndIdentity, holderIdentityOnly, holderMirrorOnly} {
		t.Run("a row with its "+kind.String(), func(t *testing.T) {
			h := newLoginHolder(t, store, "link", gh, kind, "h@example.org")
			other := smallUserID()
			removeContributors(t, store, detID(int16(gh), other))
			before := everythingOf(t, store, h.id)
			if err := store.LinkContributorToGitHubUser(ctx, h.id, h.login+"-other", other); !errors.Is(err, ErrContributorIsAnotherAccount) {
				t.Errorf("the link returned %v, want ErrContributorIsAnotherAccount", err)
			}
			if diff := columnsChanged(before, everythingOf(t, store, h.id), "cntrb_last_search_attempted_at"); len(diff) != 0 {
				t.Errorf("the refused link wrote:\n  %s", strings.Join(diff, "\n  "))
			}
			before = everythingOf(t, store, h.id)
			if err := store.RenameContributorGhLogin(ctx, h.id, h.login+"-others-new", other); !errors.Is(err, ErrContributorIsAnotherAccount) {
				t.Errorf("the rename returned %v, want ErrContributorIsAnotherAccount", err)
			}
			mustBeUntouched(t, store, "the row, after the refused rename", h.id, before)
			if owner := ownerOf(t, store, gh, other); owner != "" {
				t.Errorf("an identity row of the other account was made, for %s", owner)
			}
		})
	}
	t.Run("a row at the derived id of another GitHub number, with nothing else", func(t *testing.T) {
		id, other := detID(int16(gh), smallUserID()), smallUserID()
		removeContributors(t, store, id)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted) VALUES ($1::uuid, '', $2, 0)`, id, id+"@example.org")
		if err := store.LinkContributorToGitHubUser(ctx, id, "someone", other); !errors.Is(err, ErrContributorIsAnotherAccount) {
			t.Errorf("the link returned %v, want ErrContributorIsAnotherAccount", err)
		}
		if err := store.RenameContributorGhLogin(ctx, id, "someone-new", other); !errors.Is(err, ErrContributorIsAnotherAccount) {
			t.Errorf("the rename returned %v, want ErrContributorIsAnotherAccount", err)
		}
		if got := mirrorOf(t, store, id); got != "NULL|" {
			t.Errorf("the row's mirror is %q after the refused link and rename, want it empty", got)
		}
		if owner := ownerOf(t, store, gh, other); owner != "" {
			t.Errorf("an identity row of the other account was made, for %s", owner)
		}
	})
	t.Run("an email-only row and a row with the same number are linked as before", func(t *testing.T) {
		id, uid, login := uuid.New().String(), smallUserID(), pathsTag("link-ok")
		removeContributors(t, store, id)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted) VALUES ($1::uuid, '', $2, 0)`, id, login+"@example.org")
		for call := 1; call <= 2; call++ { // the second call meets the same number
			if err := store.LinkContributorToGitHubUser(ctx, id, login, uid); err != nil {
				t.Fatalf("call %d: %v", call, err)
			}
			if got := mirrorOf(t, store, id); got != fmt.Sprintf("%d|%s", uid, login) {
				t.Errorf("call %d: the linked row's mirror is %q", call, got)
			}
			if owner := ownerOf(t, store, gh, uid); owner != id {
				t.Errorf("call %d: the identity row belongs to %q, want %s", call, owner, id)
			}
		}
		if err := store.RenameContributorGhLogin(ctx, id, login+"-now", uid); err != nil {
			t.Fatal(err)
		}
		if got := pathsText(t, store, `SELECT gh_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id); got != login+"-now" {
			t.Errorf("gh_login after the rename is %q", got)
		}
	})
}
