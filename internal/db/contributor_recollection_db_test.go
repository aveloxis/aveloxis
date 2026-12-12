// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"fmt"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// Re-collection of a database written before the login rules creates no new
// row for an account that already has one. Each shape below is a way an
// earlier release left an account's rows; the account is then observed again
// by each of the three writers, twice, and the number of contributors rows
// that carry the account, its login or its derived id must not grow.
func TestReCollectionMakesNoNewRowForAnAccountThatAlreadyHasOne(t *testing.T) {
	store := openTestStore(t)
	// A shape seeds its rows for account n (observed under login) on forge p.
	shapes := map[string]func(t *testing.T, p model.Platform, n int64, login string){
		"its identity row on a row with a random id that holds the login": func(t *testing.T, p model.Platform, n int64, login string) {
			row := uuid.New().String()
			seedRow(t, store, row, login, "", 0, nil, nil, "", "")
			seedIdentity(t, store, row, p, n, login, "")
		},
		"its identity row on a row with a random id under an older login": func(t *testing.T, p model.Platform, n int64, login string) {
			row := uuid.New().String()
			seedRow(t, store, row, login+"-older", "", 0, nil, nil, "", "")
			seedIdentity(t, store, row, p, n, login+"-older", "")
		},
		"its identity row on an email-only row the address search linked": func(t *testing.T, p model.Platform, n int64, login string) {
			row := uuid.New().String()
			seedRow(t, store, row, "", login+"@example.org", 0, nil, nil, "", "")
			seedIdentity(t, store, row, p, n, login, "")
		},
		"its identity row on another account's row": func(t *testing.T, p model.Platform, n int64, login string) {
			other := smallUserID()
			row := detID(int16(p), other)
			seedRow(t, store, row, login+"-theirs", "", 0, nil, nil, "", "")
			seedIdentity(t, store, row, p, other, login+"-theirs", "")
			seedIdentity(t, store, row, p, n, login, "")
		},
		"its identity row on a soft-deleted row that holds the login, the winner elsewhere": func(t *testing.T, p model.Platform, n int64, login string) {
			loser, winner := uuid.New().String(), uuid.New().String()
			seedRow(t, store, loser, login, "", 1, nil, nil, "", "")
			seedIdentity(t, store, loser, p, n, login, "")
			seedRow(t, store, winner, "", login+"-w@example.org", 0, nil, nil, "", "")
		},
		"its identity row on a soft-deleted row under another login": func(t *testing.T, p model.Platform, n int64, login string) {
			loser := uuid.New().String()
			seedRow(t, store, loser, login+"-merged-away", "", 1, nil, nil, "", "")
			seedIdentity(t, store, loser, p, n, login, "")
		},
		"a row at its derived id with no identity row": func(t *testing.T, p model.Platform, n int64, login string) {
			seedRow(t, store, detID(int16(p), n), login, "", 0, nil, nil, "", "")
		},
		"a row at its derived id with no login and no identity row": func(t *testing.T, p model.Platform, n int64, login string) {
			seedRow(t, store, detID(int16(p), n), "", "", 0, nil, nil, "", "")
		},
	}
	// The rows that carry the account, its login or its derived id.
	rows := func(t *testing.T, p model.Platform, n int64, login string) int64 {
		t.Helper()
		_, numberCol := forgeColumns(p)
		return pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors c
			WHERE c.cntrb_id = $1::uuid OR c.`+numberCol+` = $2
			   OR c.cntrb_login LIKE $3 || '%' OR c.gh_login LIKE $3 || '%' OR c.gl_username LIKE $3 || '%'
			   OR EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities i
			              WHERE i.cntrb_id = c.cntrb_id AND i.platform_id = $4 AND i.platform_user_id = $2)`,
			detID(int16(p), n), n, login, int16(p))
	}
	w := racedWriters()
	for name, seed := range shapes {
		for _, p := range bothForges {
			for _, writer := range []string{"batch", "resolve", "full"} {
				if writer == "full" && p != model.PlatformGitHub {
					continue // the commit resolver is GitHub's
				}
				t.Run(fmt.Sprintf("%s, platform %d, %s", name, p, writer), func(t *testing.T) {
					login, n := pathsTag("recollect"), smallUserID()
					removeContributors(t, store, detID(int16(p), n))
					t.Cleanup(func() { removeCountRows(store, login) })
					seed(t, p, n, login)
					before := rows(t, p, n, login)
					for observation := 1; observation <= 2; observation++ {
						if err := w[writer](store, p, n, login, ""); err != nil {
							t.Fatal(err)
						}
						if after := rows(t, p, n, login); after != before {
							t.Fatalf("observation %d: %d rows carry the account, its login or its derived id; %d did before", observation, after, before)
						}
					}
				})
			}
		}
	}
}
