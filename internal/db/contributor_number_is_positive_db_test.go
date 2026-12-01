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

// A forge user number is a POSITIVE number, in a mirror column as in an
// identity row (forge_user.go). Releases before 0.29.215 stored 0 in
// gh_user_id and gl_id for "no number", and nothing rewrites those rows.
// Read as a number, such a 0 made the row "another account's" for every
// numbered observation of its login: the row was never adopted, and the
// first numbered observation of its own account made a SECOND row.
//
// notANumber is the three mirror values that are no number.
var notANumber = []struct {
	name  string
	value any
}{{"zero", int64(0)}, {"a negative number", int64(-7)}, {"NULL", nil}}

// holderWithMirror stores a live row at a random id that holds a fresh
// login as its cntrb_login and carries value in the number mirror of forge
// p, with no identity row.
func holderWithMirror(t *testing.T, store *PostgresStore, what string, p model.Platform, value any) loginHolder {
	t.Helper()
	h := loginHolder{id: uuid.New().String(), login: pathsTag(what), platform: p}
	removeContributors(t, store, h.id)
	t.Cleanup(func() { removeCountRows(store, h.login) })
	_, numberCol := forgeColumns(p)
	mustExecRetry(context.Background(), t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted, `+numberCol+`)
		VALUES ($1::uuid, $2, 0, $3)`, h.id, h.login, value)
	return h
}

// Through the SQL fragments themselves: a mirror value that is no number is
// read as none by every question the write paths ask of a row.
func TestAMirrorValueThatIsNotPositiveIsNoNumberInTheFragments(t *testing.T) {
	store := openTestStore(t)
	ask := `WITH obs AS (SELECT $2::smallint AS platform_id, $3::bigint AS user_id, ''::text AS instance,
		                    $4::smallint AS github, $5::smallint AS gitlab, $6::uuid AS det_id, ''::text AS address)
		SELECT concat_ws(' ', 'another=' || ` + carriesAnotherUserOfTheForgeSQL + `::text,
		                      'of_forge=' || (SELECT nums.same OR nums.differing FROM obs, LATERAL ` + forgeNumbersOfRowSQL + ` nums)::text,
		                      'mirror=' || ` + mirrorIsOfObservedForgeUserSQL + `::text,
		                      'adoptable=' || ` + adoptableByLoginSQL + `::text)
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`
	examined := 0
	for _, p := range bothForges {
		for _, v := range notANumber {
			h := holderWithMirror(t, store, "notnum", p, v.value)
			for _, observed := range []model.Platform{p, otherForge(p)} {
				uid := smallUserID()
				o := observation{platform: int16(observed), userID: uid}
				got := pathsText(t, store, ask, h.id, int16(observed), uid,
					int16(model.PlatformGitHub), int16(model.PlatformGitLab), o.deterministicID())
				if want := "another=false of_forge=false mirror=true adoptable=true"; got != want {
					t.Errorf("mirror of platform %d holds %s, an account of platform %d is observed: the fragments say\n  %q\nwant\n  %q",
						p, v.name, observed, got, want)
				}
				examined++
			}
		}
	}
	if want := len(bothForges) * len(notANumber) * 2; examined != want {
		t.Fatalf("%d cases examined, want %d", examined, want)
	}
}

// Through the writers: the holder's own account, observed with its number
// for the first time, is attached to the holder. One row, as before the
// login rules.
func TestAHolderWhoseMirrorHoldsNoPositiveNumberIsAdopted(t *testing.T) {
	store := openTestStore(t)
	for _, p := range bothForges {
		for _, v := range notANumber {
			for _, w := range observers {
				t.Run(fmt.Sprintf("platform %d, mirror holds %s, %s", p, v.name, w.name), func(t *testing.T) {
					h := holderWithMirror(t, store, "notnumw", p, v.value)
					uid := smallUserID()
					removeContributors(t, store, detID(int16(p), uid))
					if got := w.observe(t, store, p, uid, h.login, ""); got != h.id {
						t.Errorf("the observation resolves to %s, want the holder, %s", got, h.id)
					}
					if n := rowsNamed(t, store, h.login); n != 1 {
						t.Errorf("%d rows carry the login, want 1 (the holder, adopted)", n)
					}
					if owner := ownerOf(t, store, p, uid); owner != h.id {
						t.Errorf("the identity row belongs to %q, want the holder, %s", owner, h.id)
					}
				})
			}
		}
	}
}
