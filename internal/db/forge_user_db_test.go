// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// The mirror columns and the login history are written from an identity
// only on the row that identity belongs to: sent for another row, the two
// statements write nothing.
func TestTheMirrorAndTheHistoryAreWrittenOnlyOnTheIdentitysOwnRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			// A row with no number, and another account's identity elsewhere.
			row := newLoginHolder(t, store, "mirror", p, holderNoNumber, "")
			owner := newLoginHolder(t, store, "mirror-owner", p, holderMirrorAndIdentity, "")
			before := everythingOf(t, store, row.id)
			ident := model.ContributorIdentity{Platform: p, UserID: owner.uid, Login: owner.login, NodeID: "N", AvatarURL: "https://example.org/a", URL: "https://example.org/u", Name: "Owner"}
			tx, err := store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if err := backfillDenormalizedIdentity(ctx, tx, row.id, ident); err != nil {
				t.Fatal(err)
			}
			if err := recordLoginObservation(ctx, tx, row.id, forgeUser{platform: int16(p), userID: owner.uid}, owner.login, LoginSourceObservation); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			mustBeUntouched(t, store, "a row the identity does not belong to", row.id, before)

			// Its own row is written.
			ownBefore := everythingOf(t, store, owner.id)
			tx2, err := store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx2.Rollback(ctx) }()
			if err := backfillDenormalizedIdentity(ctx, tx2, owner.id, ident); err != nil {
				t.Fatal(err)
			}
			if err := recordLoginObservation(ctx, tx2, owner.id, forgeUser{platform: int16(p), userID: owner.uid}, owner.login+"-seen", LoginSourceObservation); err != nil {
				t.Fatal(err)
			}
			if err := tx2.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if diff := columnsChanged(ownBefore, everythingOf(t, store, owner.id)); len(diff) == 0 {
				t.Errorf("the identity's own row was not written either: the two statements write nothing at all")
			}
			if got := historyOf(t, store, owner.id); !strings.Contains(got, owner.login+"-seen") {
				t.Errorf("the identity's own row has history %q, want the observed login in it", got)
			}
		})
	}
}

// The fragments read a row's id as a user number too: a row at the derived
// id of a forge user is that user's, with or without a mirror or an
// identity row. The SQL test for "this id is a derived one" must agree with
// the two byte layouts of PlatformUUID and must not take a random id.
func TestARowAtADerivedIDCarriesThatForgesNumber(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	const maxUint32 = int64(1)<<32 - 1
	probe := `WITH obs AS (SELECT $2::smallint AS platform_id, $3::bigint AS user_id, ''::text AS instance,
		                    $4::smallint AS github, $5::smallint AS gitlab, $6::uuid AS det_id, ''::text AS address)
		SELECT ` + carriesAnotherUserOfTheForgeSQL + `::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`
	carries := func(t *testing.T, rowID string, p model.Platform, uid int64) string {
		t.Helper()
		o := observation{platform: int16(p), userID: uid}
		return pathsText(t, store, probe, rowID, int16(p), uid, int16(model.PlatformGitHub), int16(model.PlatformGitLab), o.deterministicID())
	}
	// Fresh numbers of both byte layouts of the derived id: below 2^32, and
	// above it (among them one whose low 32 bits are small).
	fresh := []func() int64{
		smallUserID,
		func() int64 { return maxUint32 + smallUserID() },
		pathsUserID,
		func() int64 { return smallUserID()<<24 + 7 },
	}
	examined := 0
	for _, p := range bothForges {
		for _, next := range fresh {
			uid := next()
			id := detID(int16(p), uid)
			removeContributors(t, store, id)
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, '', 0)`, id)
			if got := carries(t, id, p, uid); got != "false" {
				t.Errorf("platform %d: the row at the derived id of user %d carries ANOTHER number for that very user: %s", p, uid, got)
			}
			if got := carries(t, id, p, uid+1); got != "true" {
				t.Errorf("platform %d: the row at the derived id of user %d does not carry another number for user %d: %s", p, uid, uid+1, got)
			}
			if got := carries(t, id, otherForge(p), uid); got != "false" {
				t.Errorf("platform %d: the row at the derived id of user %d carries a number of the OTHER forge's own: %s", p, uid, got)
			}
			examined++
		}
	}
	for i := 0; i < 20; i++ {
		id := uuid.New().String()
		removeContributors(t, store, id)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, '', 0)`, id)
		for _, p := range bothForges {
			if got := carries(t, id, p, smallUserID()); got != "false" {
				t.Errorf("a row at the random id %s carries a forge user number: %s", id, got)
			}
		}
		examined++
	}
	if examined < 28 {
		t.Fatalf("%d rows examined", examined)
	}
}
