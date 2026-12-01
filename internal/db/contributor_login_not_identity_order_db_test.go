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
	"github.com/jackc/pgx/v5"
)

// Where a numbered observation goes, in the order that decides
// (takesObservationSQL, forge_user.go): the live contributor of its
// identity row; else the row at its derived id; else a row its login finds,
// under the two rules; else its own new row.

// The row at the derived id comes before a row the login finds. The forge
// user has a row at its derived id with no cntrb_login (its login was taken
// when the row was made) and no identity row yet; a row with NO number holds
// the login and would be adoptable. The reference resolves to the row at the
// derived id, and the login's holder is not written.
func TestTheRowAtTheDerivedIDComesBeforeARowTheLoginFinds(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		for _, w := range observers {
			t.Run(fmt.Sprintf("platform %d, %s", p, w.name), func(t *testing.T) {
				h := newLoginHolder(t, store, "order-det", p, holderNoNumber, "")
				before := everythingOf(t, store, h.id)
				uid := smallUserID()
				own := detID(int16(p), uid)
				removeContributors(t, store, own)
				mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, '', 0)`, own)
				if got := w.observe(t, store, p, uid, h.login, ""); got != own {
					t.Errorf("resolved to %s, want the row at the derived id, %s (the row that holds the login is %s)", got, own, h.id)
				}
				mustBeUntouched(t, store, "the row that holds the login", h.id, before)
			})
		}
	}
}

// The statement of the batch decides the same for itself, without the
// probe in front of it (the probe is a snapshot and can be stale): sent for
// a login whose holder is adoptable while another row sits at the forge
// user's derived id, it writes nothing and returns no row.
func TestTheBatchInsertRefusesTheLoginsHolderWhenARowIsAtTheDerivedID(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		h := newLoginHolder(t, store, "order-stmt", p, holderNoNumber, "")
		before := everythingOf(t, store, h.id)
		uid := smallUserID()
		own := detID(int16(p), uid)
		removeContributors(t, store, own)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, 'another-login-`+own+`', 0)`, own)
		tx := batchTx(t, store)
		var got captured
		sp := 0
		contrib := &model.Contributor{Login: h.login}
		idents := []model.ContributorIdentity{{Platform: p, UserID: uid, Login: h.login}}
		// No home in the probe's answer: as when it went stale.
		if err := store.upsertOneContributor(ctx, tx, contrib.Login, contrib, idents, nil, got.add, &sp, observationOf(contrib, idents), &observedTally{}); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		mustBeUntouched(t, store, fmt.Sprintf("platform %d: the row that holds the login", p), h.id, before)
		if owner := ownerOf(t, store, p, uid); owner != own {
			t.Errorf("platform %d: the identity row belongs to %q, want the row at the derived id, %s", p, owner, own)
		}
	}
}

// The newcomer's insert writes nothing, and returns no row, for a forge
// user whose identity row belongs to another LIVE contributor: that
// contributor is the forge user's, and a second row at the derived id would
// be a row nothing resolves to.
func TestTheNewcomerInsertWritesNothingForAForgeUserThatHasAContributor(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		h := newLoginHolder(t, store, "order-new", p, holderNoNumber, "")
		uid := smallUserID()
		own := detID(int16(p), uid)
		removeContributors(t, store, own)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, $2, $3, $4)`, h.id, int16(p), uid, h.login)
		o := observation{platform: int16(p), userID: uid, login: h.login}
		send := func() error {
			var id string
			var made bool
			var rep observedReport
			return store.pool.QueryRow(ctx, newcomerContributorInsertSQL,
				append([]any{own, "", "", "", "", "", nil, ToolVersion}, o.obsArgs()...)...).
				Scan(append([]any{&id, &made}, append(rep.addressDest(), rep.loginDest()...)...)...)
		}
		if err := send(); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("platform %d: the newcomer insert answered %v for a forge user whose identity row is on a live contributor, want no row", p, err)
		}
		if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own); n != 0 {
			t.Errorf("platform %d: a row was made at the derived id", p)
		}
		// With that contributor soft-deleted the account still has a row
		// (the resolver returns it): no second one is made.
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, h.id)
		if err := send(); !errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("platform %d: the newcomer insert answered %v when the identity row is on a soft-deleted contributor, want no row", p, err)
		}
		// With no identity row anywhere, the account gets its row.
		mustExecRetry(ctx, t, store, `DELETE FROM aveloxis_data.contributor_identities WHERE platform_id = $1 AND platform_user_id = $2`, int16(p), uid)
		if err := send(); err != nil {
			t.Errorf("platform %d: the newcomer insert answered %v for an account with no identity row anywhere, want the row made", p, err)
		}
	}
}

// DOCUMENTED BEHAVIOUR FOR EXISTING ROWS. A row that an earlier release
// gave two accounts of one forge under ONE login: the second account
// observed again under that login is still the row's (its identity row is
// there, and no release moves it). The statement that reaches the row by
// its login takes the observation for the identity row's sake, although the
// row carries another number: nothing is refused, no row is made at the
// second account's derived id, and nothing is reported as failed.
func TestDocumentedAnExistingSecondIdentityUnderTheRowsLoginStaysOnTheRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		h := newLoginHolder(t, store, "order-two", p, holderMirrorAndIdentity, "")
		second := smallUserID()
		own := detID(int16(p), second)
		removeContributors(t, store, own)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, $2, $3, $4)`, h.id, int16(p), second, h.login)
		logs := observedLogs(store)
		for observation := 1; observation <= 2; observation++ {
			if err := store.UpsertContributorBatch(ctx, []model.Contributor{withCompany(observedAs(p, second, h.login, h.login, ""), "seen")}); err != nil {
				t.Fatal(err)
			}
		}
		if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own); n != 0 {
			t.Errorf("platform %d: a row was made at the second account's derived id; today its observation goes to the row its identity row is on", p)
		}
		if got := pathsText(t, store, `SELECT cntrb_company FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, h.id); got != "seen" {
			t.Errorf("platform %d: the row's company is %q: the second account's observation was not written to the row its identity row is on", p, got)
		}
		loginCol, numberCol := forgeColumns(p)
		if got := pathsText(t, store, `SELECT `+loginCol+` || '|' || `+numberCol+`::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, h.id); got != fmt.Sprintf("%s|%d", h.login, h.uid) {
			t.Errorf("platform %d: the row's mirror is %q, want the account it belongs to", p, got)
		}
		if strings.Contains(logs.String(), "contributor batch sub-statement failed") {
			t.Errorf("platform %d: the observation was reported as failed:\n%s", p, logs.String())
		}
	}
}
