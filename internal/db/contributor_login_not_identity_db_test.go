// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// A login is not an identity (forge_user.go; "Login is not identity" in
// docs/architecture/contributor-resolution.md). The forge's user number
// decides who a numbered observation is. A row found by its LOGIN takes a
// numbered observation only under the operator's two rules; otherwise the
// observed account gets its OWN row at its derived id, with cntrb_login
// empty (the login is taken), its login in the forge's own login column and
// its identity row, and the row that holds the login is not written at all.
//
// Every test here runs the real statements against the test database, on
// GitHub and on GitLab, through the batch upsert and through the resolver.

// bothForges is the two forges an account can be observed on.
var bothForges = []model.Platform{model.PlatformGitHub, model.PlatformGitLab}

// otherForge is the forge that p is not.
func otherForge(p model.Platform) model.Platform {
	if p == model.PlatformGitHub {
		return model.PlatformGitLab
	}
	return model.PlatformGitHub
}

// forgeColumns names the login and number mirror columns of a forge.
func forgeColumns(p model.Platform) (login, number string) {
	if p == model.PlatformGitHub {
		return "gh_login", "gh_user_id"
	}
	return "gl_username", "gl_id"
}

// everythingOf is everything stored for one contributor id: its whole row
// and its identity, alias and login-history rows, each as the database
// gives it, keyed so that two readings can be compared column by column.
func everythingOf(t *testing.T, store *PostgresStore, id string) map[string]string {
	t.Helper()
	out := map[string]string{}
	read := func(prefix, sql string) {
		rows, err := store.pool.Query(context.Background(), sql, id)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		defer rows.Close()
		for n := 0; rows.Next(); n++ {
			var raw []byte
			if err := rows.Scan(&raw); err != nil {
				t.Fatal(err)
			}
			var cols map[string]json.RawMessage
			if err := json.Unmarshal(raw, &cols); err != nil {
				t.Fatal(err)
			}
			for col, v := range cols {
				out[fmt.Sprintf("%s[%d].%s", prefix, n, col)] = string(v)
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
	}
	read("contributors", `SELECT to_jsonb(c) FROM aveloxis_data.contributors c WHERE c.cntrb_id = $1::uuid`)
	read("identities", `SELECT to_jsonb(i) FROM aveloxis_data.contributor_identities i WHERE i.cntrb_id = $1::uuid ORDER BY i.platform_id, i.platform_user_id`)
	read("aliases", `SELECT to_jsonb(a) FROM aveloxis_data.contributors_aliases a WHERE a.cntrb_id = $1::uuid ORDER BY a.alias_email`)
	read("history", `SELECT to_jsonb(h) FROM aveloxis_data.contributor_login_history h WHERE h.cntrb_id = $1::uuid ORDER BY h.platform_id, h.login`)
	return out
}

// columnsChanged lists what differs between two readings of everythingOf,
// leaving out the named columns (by their last path element).
func columnsChanged(before, after map[string]string, except ...string) []string {
	skip := map[string]bool{}
	for _, e := range except {
		skip[e] = true
	}
	var diff []string
	note := func(k, was, is string) {
		if col := k[strings.LastIndex(k, ".")+1:]; !skip[col] && was != is {
			diff = append(diff, fmt.Sprintf("%s: %s -> %s", k, was, is))
		}
	}
	for k, was := range before {
		is, ok := after[k]
		if !ok {
			is = "(gone)"
		}
		note(k, was, is)
	}
	for k, is := range after {
		if _, ok := before[k]; !ok {
			note(k, "(absent)", is)
		}
	}
	sort.Strings(diff)
	return diff
}

// mustBeUntouched fails when anything stored for id differs from before:
// every column of the row and of its identity, alias and history rows.
func mustBeUntouched(t *testing.T, store *PostgresStore, what, id string, before map[string]string) {
	t.Helper()
	if diff := columnsChanged(before, everythingOf(t, store, id)); len(diff) != 0 {
		t.Errorf("%s (%s) was written:\n  %s", what, id, strings.Join(diff, "\n  "))
	}
}

// removeContributors deletes the given contributor rows and what hangs off
// them at the end of the test. Rows with an empty cntrb_login are not found
// by a login prefix, so they are removed by id.
func removeContributors(t *testing.T, store *PostgresStore, ids ...string) {
	t.Helper()
	t.Cleanup(func() {
		c := context.Background()
		for _, table := range []string{"contributors_aliases", "contributor_login_history", "contributor_identities", "contributors"} {
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.`+table+` WHERE cntrb_id = ANY($1::uuid[])`, ids)
		}
	})
}

// holderKind is how the row that holds a login carries its own user number.
type holderKind int

const (
	holderMirrorAndIdentity holderKind = iota // the mirror column and an identity row
	holderIdentityOnly                        // an identity row, the mirror column NULL
	holderMirrorOnly                          // the mirror column, no identity row
	holderNoNumber                            // no number of any forge, a random id
)

func (k holderKind) String() string {
	return [...]string{"number in the mirror column and an identity row", "number in an identity row only",
		"number in the mirror column only", "no number"}[k]
}

// loginHolder is a stored row that holds a login.
type loginHolder struct {
	id, login, email string
	platform         model.Platform
	uid              int64
}

// newLoginHolder stores a contributor that holds a fresh login as its
// cntrb_login, with the user number of forge p carried as kind says, and
// address email on the row and on its identity row.
func newLoginHolder(t *testing.T, store *PostgresStore, what string, p model.Platform, kind holderKind, email string) loginHolder {
	t.Helper()
	ctx := context.Background()
	h := loginHolder{login: pathsTag(what), platform: p, uid: smallUserID(), email: email}
	h.id = detID(int16(p), h.uid)
	if kind == holderNoNumber {
		h.id, h.uid = uuid.New().String(), 0
	}
	removeContributors(t, store, h.id)
	t.Cleanup(func() { removeCountRows(store, h.login) })
	loginCol, numberCol := forgeColumns(p)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted)
		VALUES ($1::uuid, $2, $3, 0)`, h.id, h.login, email)
	if kind == holderMirrorAndIdentity || kind == holderMirrorOnly {
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET `+loginCol+` = $2, `+numberCol+` = $3 WHERE cntrb_id = $1::uuid`, h.id, h.login, h.uid)
	}
	if kind == holderMirrorAndIdentity || kind == holderIdentityOnly {
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, email)
			VALUES ($1::uuid, $2, $3, $4, $5)`, h.id, int16(p), h.uid, h.login, email)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_login_history (cntrb_id, platform_id, login, source)
			VALUES ($1::uuid, $2, $3, 'observation')`, h.id, int16(p), h.login)
	}
	return h
}

// observer is one of the two writers that take a forge user's observation:
// it writes the observation and returns the contributor the forge user's
// references are attributed to afterwards.
type observer struct {
	name    string
	observe func(t *testing.T, store *PostgresStore, p model.Platform, uid int64, login, address string) string
}

// ownerOf is the contributor the identity row of a forge user points at,
// "" when there is none.
func ownerOf(t *testing.T, store *PostgresStore, p model.Platform, uid int64) string {
	t.Helper()
	return pathsText(t, store, `SELECT (SELECT cntrb_id::text FROM aveloxis_data.contributor_identities WHERE platform_id = $1 AND platform_user_id = $2)`, int16(p), uid)
}

var observers = []observer{
	{"batch", func(t *testing.T, store *PostgresStore, p model.Platform, uid int64, login, address string) string {
		t.Helper()
		if err := store.UpsertContributorBatch(context.Background(), []model.Contributor{observedAs(p, uid, login, login, address)}); err != nil {
			t.Fatalf("UpsertContributorBatch: %v", err)
		}
		// What the collectors do next: resolve the reference by its number.
		id, err := NewContributorResolver(store).Resolve(context.Background(), int16(p), uid, login, "", address, "", "", "N", "User")
		if err != nil {
			t.Fatalf("Resolve after the batch: %v", err)
		}
		return id
	}},
	{"resolver", func(t *testing.T, store *PostgresStore, p model.Platform, uid int64, login, address string) string {
		t.Helper()
		id, err := NewContributorResolver(store).Resolve(context.Background(), int16(p), uid, login, "", address, "", "", "N", "User")
		if err != nil {
			t.Fatalf("Resolve: %v", err)
		}
		return id
	}},
}

// rowsNamed counts the contributors rows that carry the login in any of
// the three login columns.
func rowsNamed(t *testing.T, store *PostgresStore, login string) int64 {
	t.Helper()
	return pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_login = $1 OR gh_login = $1 OR gl_username = $1`, login)
}

// mustBeOwnRow asserts the newcomer's row: at the derived id, live, with
// an EMPTY cntrb_login, the login in its forge's login column and nowhere
// else, its number in the mirror column, and its identity row.
func mustBeOwnRow(t *testing.T, store *PostgresStore, p model.Platform, uid int64, login string) {
	t.Helper()
	id := detID(int16(p), uid)
	loginCol, numberCol := forgeColumns(p)
	otherLoginCol, otherNumberCol := forgeColumns(otherForge(p))
	got := pathsText(t, store, `SELECT (SELECT 'cntrb_login=' || cntrb_login || ' login=' || COALESCE(`+loginCol+`, '') ||
			' number=' || COALESCE(`+numberCol+`::text, 'NULL') || ' other_login=' || COALESCE(`+otherLoginCol+`, '') ||
			' other_number=' || COALESCE(`+otherNumberCol+`::text, 'NULL') || ' deleted=' || COALESCE(cntrb_deleted, 0)
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid)`, id)
	want := fmt.Sprintf("cntrb_login= login=%s number=%d other_login= other_number=NULL deleted=0", login, uid)
	if got != want {
		t.Errorf("the newcomer's own row (%s) is\n  %q\nwant\n  %q", id, got, want)
	}
	if owner := ownerOf(t, store, p, uid); owner != id {
		t.Errorf("the newcomer's identity row belongs to %q, want its own row, %s", owner, id)
	}
}

// A recycled login, same forge: the holder has number A, an observation
// brings number B under the holder's login. Two rows. The holder is not
// written, whichever way it carries its number. The newcomer is at its
// derived id and is what the observation resolves to, again and again.
func TestARecycledLoginGetsItsOwnRowAndTheHolderIsNotWritten(t *testing.T) {
	store := openTestStore(t)
	for _, p := range bothForges {
		for _, kind := range []holderKind{holderMirrorAndIdentity, holderIdentityOnly, holderMirrorOnly} {
			for _, w := range observers {
				t.Run(fmt.Sprintf("platform %d, holder with its %s, %s", p, kind, w.name), func(t *testing.T) {
					h := newLoginHolder(t, store, "recycled", p, kind, "")
					before := everythingOf(t, store, h.id)
					newcomer := smallUserID()
					own := detID(int16(p), newcomer)
					removeContributors(t, store, own)
					addr := h.login + "-newcomer@example.org"

					if got := w.observe(t, store, p, newcomer, h.login, addr); got != own {
						t.Errorf("the observation of user %d under the login of user %d resolved to %s, want the newcomer's own row, %s (the holder is %s)", newcomer, h.uid, got, own, h.id)
					}
					mustBeUntouched(t, store, "the holder of the login", h.id, before)
					if w.name == "batch" {
						mustBeOwnRow(t, store, p, newcomer, h.login)
					} else if owner := ownerOf(t, store, p, newcomer); owner != own {
						t.Errorf("the newcomer's identity row belongs to %q, want %s", owner, own)
					}
					if got := pathsText(t, store, `SELECT (SELECT cntrb_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid)`, own); got != "" {
						t.Errorf("the newcomer's cntrb_login is %q, want it empty: the login is the holder's", got)
					}

					// Observed again: the same row, nothing more.
					ownBefore := everythingOf(t, store, own)
					if got := w.observe(t, store, p, newcomer, h.login, addr); got != own {
						t.Errorf("the second observation resolved to %s, want %s", got, own)
					}
					mustBeUntouched(t, store, "the holder of the login, after the second observation", h.id, before)
					if diff := columnsChanged(ownBefore, everythingOf(t, store, own), "data_collection_date", "last_seen", "tool_version"); len(diff) != 0 {
						t.Errorf("the second observation of the newcomer changed its row:\n  %s", strings.Join(diff, "\n  "))
					}
					wantRows := int64(2)
					if got := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = ANY($1::uuid[])`, []string{h.id, own}); got != wantRows {
						t.Errorf("%d rows of the holder and the newcomer, want %d", got, wantRows)
					}
					if got := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributor_identities WHERE platform_id = $1 AND platform_user_id = $2`, int16(p), newcomer); got != 1 {
						t.Errorf("%d identity rows of the newcomer, want 1", got)
					}
				})
			}
		}
	}
}

// The login in another letter case is another cntrb_login (the unique index
// is exact): the numbered observation gets its row at its derived id WITH
// that login, and the holder is not written. As before the rules.
func TestALoginInAnotherLetterCaseIsAnotherRow(t *testing.T) {
	store := openTestStore(t)
	for _, p := range bothForges {
		for _, w := range observers {
			t.Run(fmt.Sprintf("platform %d, %s", p, w.name), func(t *testing.T) {
				h := newLoginHolder(t, store, "case", p, holderMirrorAndIdentity, "")
				before := everythingOf(t, store, h.id)
				newcomer, variant := smallUserID(), strings.ToUpper(h.login)
				own := detID(int16(p), newcomer)
				removeContributors(t, store, own)
				if got := w.observe(t, store, p, newcomer, variant, ""); got != own {
					t.Errorf("resolved to %s, want the row at the derived id, %s", got, own)
				}
				mustBeUntouched(t, store, "the holder of the login in the other case", h.id, before)
				if got := pathsText(t, store, `SELECT cntrb_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own); got != variant {
					t.Errorf("the row at the derived id has cntrb_login %q, want %q: nobody holds that login", got, variant)
				}
			})
		}
	}
}

// A soft-deleted holder is a merge loser: a numbered observation under its
// login is not attached to it, with or without a number on it.
func TestASoftDeletedHolderTakesNoNumberedObservation(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		for _, kind := range []holderKind{holderMirrorAndIdentity, holderNoNumber} {
			for _, w := range observers {
				t.Run(fmt.Sprintf("platform %d, deleted holder with %s, %s", p, kind, w.name), func(t *testing.T) {
					h := newLoginHolder(t, store, "dead", p, kind, "")
					mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, h.id)
					before := everythingOf(t, store, h.id)
					newcomer := smallUserID()
					own := detID(int16(p), newcomer)
					removeContributors(t, store, own)
					if got := w.observe(t, store, p, newcomer, h.login, ""); got != own {
						t.Errorf("resolved to %s, want the newcomer's own row, %s (the soft-deleted holder is %s)", got, own, h.id)
					}
					mustBeUntouched(t, store, "the soft-deleted holder", h.id, before)
					if got := pathsText(t, store, `SELECT (SELECT cntrb_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid)`, own); got != "" {
						t.Errorf("the newcomer's cntrb_login is %q, want it empty: the unique index counts the soft-deleted holder", got)
					}
				})
			}
		}
	}
}

// A holder with NO user number of any forge is adopted by the first
// numbered observation under its login, as before the rules: the identity
// row is attached to it and no second row is made.
func TestAHolderWithNoNumberIsAdoptedAsBefore(t *testing.T) {
	store := openTestStore(t)
	for _, p := range bothForges {
		for _, w := range observers {
			t.Run(fmt.Sprintf("platform %d, %s", p, w.name), func(t *testing.T) {
				h := newLoginHolder(t, store, "nonumber", p, holderNoNumber, "kept@example.org")
				uid := smallUserID()
				own := detID(int16(p), uid)
				removeContributors(t, store, own)
				for observation := 1; observation <= 2; observation++ {
					if got := w.observe(t, store, p, uid, h.login, "another@example.org"); got != h.id {
						t.Errorf("observation %d resolved to %s, want the row of the login, %s", observation, got, h.id)
					}
				}
				if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own); n != 0 {
					t.Errorf("a second row was made at the derived id %s", own)
				}
				if got := storedEmail(t, store, h.id); got != "kept@example.org" {
					t.Errorf("the adopted row's cntrb_email is %q, want its own kept", got)
				}
			})
		}
	}
}

// An email-only row (no login) is not found by a login: the numbered
// observation with that same address gets its row at its derived id with
// its login, and the email-only row is not written.
func TestAnEmailOnlyRowIsNotReachedByALogin(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		for _, w := range observers {
			t.Run(fmt.Sprintf("platform %d, %s", p, w.name), func(t *testing.T) {
				login, uid, emailOnly := pathsTag("emailonly"), smallUserID(), uuid.New().String()
				addr := login + "@example.org"
				own := detID(int16(p), uid)
				removeContributors(t, store, emailOnly, own)
				mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted) VALUES ($1::uuid, '', $2, 0)`, emailOnly, addr)
				before := everythingOf(t, store, emailOnly)
				if got := w.observe(t, store, p, uid, login, addr); got != own {
					t.Errorf("resolved to %s, want the row at the derived id, %s", got, own)
				}
				mustBeUntouched(t, store, "the email-only row", emailOnly, before)
				if got := pathsText(t, store, `SELECT cntrb_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own); got != login {
					t.Errorf("cntrb_login %q, want %q", got, login)
				}
			})
		}
	}
}

// Rule 2, another forge. The holder carries a number of the OTHER forge and
// none of the observed one. It is adopted (one handle on both forges is
// common) unless both sides have an address and the two differ.
func TestTheSameLoginOnTheOtherForgeIsAdoptedUnlessTheAddressesDiffer(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	cases := []struct {
		name                       string
		rowEmail, identityEmail    string
		observed                   func(login string) string
		adopted                    bool
		rowEmailIsLoginPlusAtLocal bool
	}{
		{name: "neither has an address", observed: func(string) string { return "" }, adopted: true},
		{name: "only the observation has one", observed: func(l string) string { return l + "@example.org" }, adopted: true},
		{name: "only the row has one", rowEmail: "row@example.org", observed: func(string) string { return "" }, adopted: true},
		{name: "the same address, another letter case and blanks", rowEmailIsLoginPlusAtLocal: true,
			observed: func(l string) string { return "  " + strings.ToUpper(l) + "@EXAMPLE.org " }, adopted: true},
		{name: "the address of the row's identity row", rowEmail: "row@example.org", identityEmail: "same",
			observed: func(l string) string { return l + "@example.org" }, adopted: true},
		{name: "both have one and they differ", rowEmail: "row@example.org",
			observed: func(l string) string { return l + "@example.org" }, adopted: false},
		{name: "they differ and the row's is on its identity row only", identityEmail: "identity@example.org",
			observed: func(l string) string { return l + "@example.org" }, adopted: false},
	}
	for _, p := range bothForges {
		for _, tc := range cases {
			for _, w := range observers {
				t.Run(fmt.Sprintf("observed on platform %d, %s, %s", p, tc.name, w.name), func(t *testing.T) {
					h := newLoginHolder(t, store, "cross", otherForge(p), holderMirrorAndIdentity, "")
					rowEmail, identityEmail := tc.rowEmail, tc.identityEmail
					if tc.rowEmailIsLoginPlusAtLocal {
						rowEmail = h.login + "@example.org"
					}
					if identityEmail == "same" {
						identityEmail = h.login + "@example.org"
					}
					mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_email = $2 WHERE cntrb_id = $1::uuid`, h.id, rowEmail)
					mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET email = $2 WHERE cntrb_id = $1::uuid`, h.id, identityEmail)
					before := everythingOf(t, store, h.id)
					uid := smallUserID()
					own := detID(int16(p), uid)
					removeContributors(t, store, own)

					got := w.observe(t, store, p, uid, h.login, tc.observed(h.login))
					if !tc.adopted {
						if got != own {
							t.Errorf("resolved to %s, want the newcomer's own row, %s: both sides have an address and they differ", got, own)
						}
						mustBeUntouched(t, store, "the holder on the other forge", h.id, before)
						return
					}
					if got != h.id {
						t.Errorf("resolved to %s, want the row of the login on the other forge, %s", got, h.id)
					}
					if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own); n != 0 {
						t.Errorf("a second row was made at the derived id %s", own)
					}
					// The holder's own forge stays as it was.
					loginCol, numberCol := forgeColumns(h.platform)
					if got := pathsText(t, store, `SELECT `+loginCol+` || ':' || `+numberCol+`::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, h.id); got != fmt.Sprintf("%s:%d", h.login, h.uid) {
						t.Errorf("the adopted row's own forge columns are %q, want them as they were", got)
					}
					if owner := ownerOf(t, store, h.platform, h.uid); owner != h.id {
						t.Errorf("the adopted row's own identity row now belongs to %q", owner)
					}
				})
			}
		}
	}
}

// The account that is observed FIRST under a login holds it; the one that
// comes second is the newcomer, whichever of the two it is.
func TestTheFirstObservedAccountHoldsTheLoginTheSecondGetsItsOwnRow(t *testing.T) {
	store := openTestStore(t)
	for _, p := range bothForges {
		for _, w := range observers {
			t.Run(fmt.Sprintf("platform %d, %s", p, w.name), func(t *testing.T) {
				login, first, second := pathsTag("order"), smallUserID(), smallUserID()
				firstID, secondID := detID(int16(p), first), detID(int16(p), second)
				removeContributors(t, store, firstID, secondID)
				if got := w.observe(t, store, p, first, login, ""); got != firstID {
					t.Fatalf("the first account resolved to %s, want %s", got, firstID)
				}
				// The batch writes the mirror columns, the resolver does not:
				// either way the row carries the first account's identity row.
				before := everythingOf(t, store, firstID)
				if got := w.observe(t, store, p, second, login, ""); got != secondID {
					t.Errorf("the second account resolved to %s, want its own row, %s", got, secondID)
				}
				mustBeUntouched(t, store, "the first account's row", firstID, before)
				if got := pathsText(t, store, `SELECT c1.cntrb_login || '|' || c2.cntrb_login FROM aveloxis_data.contributors c1, aveloxis_data.contributors c2
					WHERE c1.cntrb_id = $1::uuid AND c2.cntrb_id = $2::uuid`, firstID, secondID); got != login+"|" {
					t.Errorf("the two rows' cntrb_login are %q, want the first to hold the login and the second empty", got)
				}
			})
		}
	}
}

// The newcomer RENAMES (same number, another login): the same row, its
// forge login column follows, the GitLab one into gl_username and never
// into gh_login. Then the HOLDER renames away: its cntrb_login is its
// first-observed login for good (R2), so the login does not come free and
// the newcomer's cntrb_login stays empty.
func TestANewcomerThatRenamesKeepsItsRowAndNeverClaimsTheLogin(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			h := newLoginHolder(t, store, "renames", p, holderMirrorAndIdentity, "")
			before := everythingOf(t, store, h.id)
			newcomer := smallUserID()
			own := detID(int16(p), newcomer)
			removeContributors(t, store, own)
			batch := func(uid int64, login string) {
				t.Helper()
				if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, uid, login, login, "")}); err != nil {
					t.Fatal(err)
				}
			}
			batch(newcomer, h.login)
			mustBeOwnRow(t, store, p, newcomer, h.login)

			renamed := h.login + "-renamed"
			t.Cleanup(func() { removeCountRows(store, renamed) })
			batch(newcomer, renamed)
			mustBeOwnRow(t, store, p, newcomer, renamed)
			if n := rowsNamed(t, store, renamed); n != 1 {
				t.Errorf("%d rows carry the newcomer's new login, want its one row", n)
			}
			mustBeUntouched(t, store, "the holder, after the newcomer renamed", h.id, before)
			if got, want := historyOf(t, store, own), fmt.Sprintf("%d:%s:", p, h.login); !strings.Contains(got, want) {
				t.Errorf("the newcomer's login history is %q, want its replaced login in it (%s)", got, want)
			}

			// The holder renames away.
			away := h.login + "-away"
			t.Cleanup(func() { removeCountRows(store, away) })
			batch(h.uid, away)
			loginCol, _ := forgeColumns(p)
			if got := pathsText(t, store, `SELECT cntrb_login || '|' || `+loginCol+` FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, h.id); got != h.login+"|"+away {
				t.Errorf("the holder after its rename is %q, want its first login kept and the new one in %s", got, loginCol)
			}
			batch(newcomer, h.login)
			mustBeOwnRow(t, store, p, newcomer, h.login)
		})
	}
}

// Three accounts under one login over time: three rows, each account's
// references on its own.
func TestThreeAccountsUnderOneLoginAreThreeRows(t *testing.T) {
	store := openTestStore(t)
	for _, p := range bothForges {
		for _, w := range observers {
			t.Run(fmt.Sprintf("platform %d, %s", p, w.name), func(t *testing.T) {
				h := newLoginHolder(t, store, "three", p, holderMirrorAndIdentity, "")
				before := everythingOf(t, store, h.id)
				second, third := smallUserID(), smallUserID()
				ids := []string{detID(int16(p), second), detID(int16(p), third)}
				removeContributors(t, store, ids...)
				for round := 1; round <= 2; round++ {
					for i, uid := range []int64{second, third} {
						if got := w.observe(t, store, p, uid, h.login, ""); got != ids[i] {
							t.Errorf("round %d: account %d resolved to %s, want its own row, %s", round, uid, got, ids[i])
						}
					}
				}
				mustBeUntouched(t, store, "the first account's row", h.id, before)
				if n := pathsInt(t, store, `SELECT COUNT(DISTINCT cntrb_id) FROM aveloxis_data.contributor_identities
					WHERE platform_id = $1 AND platform_user_id = ANY($2::bigint[])`, int16(p), []int64{h.uid, second, third}); n != 3 {
					t.Errorf("the three accounts' identity rows are on %d contributors, want 3", n)
				}
			})
		}
	}
}

// Within ONE batch: two accounts under one login are two contributors; the
// same (number, login) twice is one; an entry with no number beside them
// is a login alone and goes to the row that holds the login.
func TestOneBatchWithTwoAccountsUnderOneLogin(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			login := pathsTag("onebatch")
			a, b := smallUserID(), smallUserID()
			if a > b {
				a, b = b, a
			}
			idA, idB := detID(int16(p), a), detID(int16(p), b)
			removeContributors(t, store, idA, idB)
			t.Cleanup(func() { removeCountRows(store, login) })
			nameOnly := model.Contributor{Login: login, FullName: "A Name Alone", Email: login + "-name@example.org"}
			batch := []model.Contributor{
				nameOnly,
				observedAs(p, b, login, login, login+"-b@example.org"),
				observedAs(p, a, login, login, login+"-a@example.org"),
				observedAs(p, b, login, login, ""),
				observedAs(p, a, login, login, ""),
			}
			for round := 1; round <= 2; round++ {
				if err := store.UpsertContributorBatch(ctx, batch); err != nil {
					t.Fatalf("round %d: %v", round, err)
				}
				if n := rowsNamed(t, store, login); n != 2 {
					t.Fatalf("round %d: %d rows carry the login, want the two accounts' rows", round, n)
				}
				if got := ownerOf(t, store, p, a) + " " + ownerOf(t, store, p, b); got != idA+" "+idB {
					t.Errorf("round %d: the identity rows belong to %q, want each account's own row (%s %s)", round, got, idA, idB)
				}
				// The lower number is written first and holds the login.
				if got := pathsText(t, store, `SELECT c1.cntrb_login || '|' || c2.cntrb_login FROM aveloxis_data.contributors c1, aveloxis_data.contributors c2
					WHERE c1.cntrb_id = $1::uuid AND c2.cntrb_id = $2::uuid`, idA, idB); got != login+"|" {
					t.Errorf("round %d: cntrb_login of the two rows is %q, want %q", round, got, login+"|")
				}
				loginCol, numberCol := forgeColumns(p)
				for uid, id := range map[int64]string{a: idA, b: idB} {
					if got := pathsText(t, store, `SELECT `+loginCol+` || ':' || `+numberCol+`::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id); got != fmt.Sprintf("%s:%d", login, uid) {
						t.Errorf("round %d: the row of account %d has %s:%s = %q", round, uid, loginCol, numberCol, got)
					}
				}
				// Each account's address is its own row's; the name-only
				// entry's is nobody's.
				if got := storedEmail(t, store, idA) + " " + storedEmail(t, store, idB); got != login+"-a@example.org "+login+"-b@example.org" {
					t.Errorf("round %d: the two rows' cntrb_email are %q, want each account's own address", round, got)
				}
				// The entry with no number is a login alone: it reached the
				// row that holds the login, and only that one.
				if got := pathsText(t, store, `SELECT COALESCE(c1.cntrb_full_name, '') || '|' || COALESCE(c2.cntrb_full_name, '') FROM aveloxis_data.contributors c1, aveloxis_data.contributors c2
					WHERE c1.cntrb_id = $1::uuid AND c2.cntrb_id = $2::uuid`, idA, idB); got != "A Name Alone|" {
					t.Errorf("round %d: cntrb_full_name of the two rows is %q, want the name-only entry on the login's holder alone", round, got)
				}
			}
		})
	}
}

// The commit resolver's upsert (GitHub). A row that holds the login and
// carries ANOTHER GitHub number is not updated: gh_login and gh_user_id
// stay, and the account gets the row at its derived id. A holder with no
// GitHub number is updated as before.
func TestUpsertContributorFullDoesNotWriteAnotherAccountsRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gh := model.PlatformGitHub
	for _, kind := range []holderKind{holderMirrorAndIdentity, holderIdentityOnly, holderMirrorOnly} {
		t.Run("holder with its "+kind.String(), func(t *testing.T) {
			h := newLoginHolder(t, store, "full", gh, kind, "")
			before := everythingOf(t, store, h.id)
			uid := smallUserID()
			own := detID(int16(gh), uid)
			removeContributors(t, store, own)
			for call := 1; call <= 2; call++ {
				created, got, err := store.UpsertContributorFull(ctx, own, h.login, uid, h.login+"-commit@example.org")
				if err != nil {
					t.Fatal(err)
				}
				if got != own || created != (call == 1) {
					t.Errorf("call %d = (created %v, %s), want the row at the derived id, %s, created on the first call", call, created, got, own)
				}
				mustBeUntouched(t, store, "the holder of the login", h.id, before)
			}
			if got := pathsText(t, store, `SELECT (SELECT cntrb_login || '|' || gh_login || '|' || gh_user_id::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid)`, own); got != fmt.Sprintf("|%s|%d", h.login, uid) {
				t.Errorf("the account's own row is %q, want an empty cntrb_login, the login in gh_login and its number", got)
			}
		})
	}
	t.Run("a soft-deleted holder is not written either", func(t *testing.T) {
		h := newLoginHolder(t, store, "full-dead", gh, holderNoNumber, "")
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, h.id)
		before := everythingOf(t, store, h.id)
		uid := smallUserID()
		own := detID(int16(gh), uid)
		removeContributors(t, store, own)
		if _, got, err := store.UpsertContributorFull(ctx, own, h.login, uid, ""); err != nil || got != own {
			t.Errorf("UpsertContributorFull = (%s, %v), want the row at the derived id, %s", got, err, own)
		}
		mustBeUntouched(t, store, "the soft-deleted holder", h.id, before)
	})
	t.Run("a holder with no GitHub number is updated, as before", func(t *testing.T) {
		for _, holderForge := range []model.Platform{gh, model.PlatformGitLab} {
			kind := holderNoNumber
			if holderForge == model.PlatformGitLab {
				kind = holderMirrorAndIdentity // a GitLab number only
			}
			h := newLoginHolder(t, store, "full-adopt", holderForge, kind, "")
			uid := smallUserID()
			own := detID(int16(gh), uid)
			removeContributors(t, store, own)
			created, got, err := store.UpsertContributorFull(ctx, own, h.login, uid, "")
			if err != nil || created || got != h.id {
				t.Errorf("holder on platform %d: UpsertContributorFull = (created %v, %s, %v), want the row of the login, %s", holderForge, created, got, err, h.id)
			}
			if got := pathsText(t, store, `SELECT gh_login || '|' || gh_user_id::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, h.id); got != fmt.Sprintf("%s|%d", h.login, uid) {
				t.Errorf("holder on platform %d: the row has gh_login|gh_user_id %q, want them filled", holderForge, got)
			}
		}
	})
}

// The merge candidates of the search link and of the breadth rename. A row
// that holds the login and carries ANOTHER GitHub number is no candidate:
// it is not merged, not soft-deleted and not written. A holder with no
// GitHub number, or with the same one, is a candidate as before.
func TestAMergeNeverTakesARowWithAnotherGitHubNumberByItsLogin(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gh := model.PlatformGitHub
	candidates := func(t *testing.T, id, login string, uid int64) string {
		t.Helper()
		tx, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		set, err := loadMergeCandidates(ctx, tx, id, login, uid, false)
		if err != nil {
			t.Fatal(err)
		}
		var ids []string
		for _, c := range set.candidates {
			ids = append(ids, c.cntrbID)
		}
		sort.Strings(ids)
		return strings.Join(ids, " ")
	}
	emailOnlyRow := func(t *testing.T) string {
		t.Helper()
		id := uuid.New().String()
		removeContributors(t, store, id)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted) VALUES ($1::uuid, '', $2, 0)`, id, id+"@example.org")
		return id
	}
	for _, kind := range []holderKind{holderMirrorAndIdentity, holderIdentityOnly, holderMirrorOnly} {
		t.Run("holder with its "+kind.String(), func(t *testing.T) {
			h := newLoginHolder(t, store, "merge", gh, kind, "holder@example.org")
			before := everythingOf(t, store, h.id)
			row, uid := emailOnlyRow(t), smallUserID()
			if got := candidates(t, row, h.login, uid); got != row {
				t.Errorf("the candidates are %q, want the linked row alone, %s: the holder %s carries another GitHub number", got, row, h.id)
			}
			if err := store.LinkContributorToGitHubUser(ctx, row, h.login, uid); err != nil {
				t.Fatal(err)
			}
			mustBeUntouched(t, store, "the holder of the login, after the search link", h.id, before)

			// The breadth rename onto the holder's login.
			renamedRow, renamedUID := emailOnlyRow(t), smallUserID()
			mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET gh_user_id = $2, gh_login = 'old' WHERE cntrb_id = $1::uuid`, renamedRow, renamedUID)
			if err := store.RenameContributorGhLogin(ctx, renamedRow, h.login, renamedUID); err != nil {
				t.Fatal(err)
			}
			mustBeUntouched(t, store, "the holder of the login, after the breadth rename", h.id, before)
			if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = ANY($1::uuid[]) AND COALESCE(cntrb_deleted, 0) = 0`, []string{h.id, row, renamedRow}); n != 3 {
				t.Errorf("%d of the three rows are live, want all three: nothing was merged", n)
			}
		})
	}
	t.Run("a holder with no GitHub number, or the same one, is a candidate as before", func(t *testing.T) {
		none := newLoginHolder(t, store, "merge-none", gh, holderNoNumber, "")
		row, uid := emailOnlyRow(t), smallUserID()
		want := []string{none.id, row}
		sort.Strings(want)
		if got := candidates(t, row, none.login, uid); got != strings.Join(want, " ") {
			t.Errorf("the candidates are %q, want the linked row and the holder with no number (%s)", got, strings.Join(want, " "))
		}
		same := newLoginHolder(t, store, "merge-same", gh, holderMirrorAndIdentity, "")
		row2 := emailOnlyRow(t)
		want = []string{same.id, row2}
		sort.Strings(want)
		if got := candidates(t, row2, same.login, same.uid); got != strings.Join(want, " ") {
			t.Errorf("the candidates are %q, want the linked row and the holder with the same number (%s)", got, strings.Join(want, " "))
		}
		gitlab := newLoginHolder(t, store, "merge-gitlab", model.PlatformGitLab, holderMirrorAndIdentity, "")
		row3 := emailOnlyRow(t)
		want = []string{gitlab.id, row3}
		sort.Strings(want)
		if got := candidates(t, row3, gitlab.login, smallUserID()); got != strings.Join(want, " ") {
			t.Errorf("the candidates are %q, want the linked row and the holder with a GitLab number only (%s)", got, strings.Join(want, " "))
		}
	})
}

// A rename on GitLab writes gl_username and leaves gh_login alone; one on
// GitHub writes gh_login and leaves gl_username alone. Through both ways
// the batch reaches the relabel: the pre-probe and the primary-key backstop.
func TestARenameWritesTheLoginColumnOfItsOwnForge(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			h := newLoginHolder(t, store, "relabel", p, holderMirrorAndIdentity, "")
			loginCol, _ := forgeColumns(p)
			otherLoginCol, _ := forgeColumns(otherForge(p))
			read := func() string {
				return pathsText(t, store, `SELECT cntrb_login || '|' || `+loginCol+` || '|' || `+otherLoginCol+` FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, h.id)
			}
			now := h.login + "-now"
			if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, h.uid, now, now, "")}); err != nil {
				t.Fatal(err)
			}
			if got, want := read(), h.login+"|"+now+"|"; got != want {
				t.Errorf("after the rename (pre-probe) cntrb_login|%s|%s is %q, want %q", loginCol, otherLoginCol, got, want)
			}
			// The backstop: the relabel statement itself, as the primary-key
			// arm sends it.
			later := h.login + "-later"
			o := observation{platform: int16(p), userID: h.uid, login: later}
			tx, err := store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			var rep observedReport
			if err := relabelRenamed(ctx, tx, h.id, &model.Contributor{Login: later}, o, &rep); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if got, want := read(), h.login+"|"+later+"|"; got != want {
				t.Errorf("after the relabel statement cntrb_login|%s|%s is %q, want %q", loginCol, otherLoginCol, got, want)
			}
		})
	}
}

// The relabel writes no login onto a row that carries ANOTHER number of
// the observed forge (a row an earlier release linked by its login): the
// login of the observed account is not that row's.
func TestTheRelabelWritesNoLoginOntoARowWithAnotherNumber(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		h := newLoginHolder(t, store, "relabel-other", p, holderMirrorAndIdentity, "")
		loginCol, _ := forgeColumns(p)
		stranger := smallUserID()
		o := observation{platform: int16(p), userID: stranger, login: h.login + "-strangers"}
		tx, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var rep observedReport
		if err := relabelRenamed(ctx, tx, h.id, &model.Contributor{Login: o.login}, o, &rep); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if got := pathsText(t, store, `SELECT `+loginCol+` FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, h.id); got != h.login {
			t.Errorf("platform %d: %s is %q after the relabel for another account, want the row's own, %q", p, loginCol, got, h.login)
		}
	}
}
