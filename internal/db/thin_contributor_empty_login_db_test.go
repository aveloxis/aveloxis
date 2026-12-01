// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A numbered GitHub user stored with an EMPTY cntrb_login and its login in
// gh_login is NOT offered to the GitHub profile enrichment, although it has
// all the GitHub evidence there is. That is on purpose, and this test is the
// record of it.
//
// The enrichment (collector.EnrichThinContributors) is handed logins. It
// asks GitHub for each, writes the answer back through UpsertContributorBatch,
// whose arbiter is ON CONFLICT (cntrb_login), and stamps the cooldown through
// MarkContributorEnriched, WHERE cntrb_login = the login. Neither statement
// can reach a row whose cntrb_login is empty:
//
//   - when another row holds that login in cntrb_login (the case such a row
//     is written for), the answer and the stamp land on THAT row, which is a
//     different person;
//   - when no row holds it and this row is not at the id derived from its
//     user number, the upsert inserts a second row for the same person;
//   - in every case the row itself is never stamped, so it would be asked
//     about again at every tick.
//
// A thin profile is better than a wrong one. The row becomes eligible when
// the answer is written back to the row it was asked for, by its id and its
// user number, as the GitLab half already does (RecordGitLabProfile); the
// query then offers it by gh_login. Until that writer exists this must stay
// false.
//
// Since this was written the enrichment hands each answer to the store
// beside the id of the row it was asked for (RecordEnrichmentAnswers): the
// stamp is by that id, an answer for another account is written nowhere,
// and no second row is made. The three points above describe the caller as
// it was. The query still offers a row by its cntrb_login alone, so the
// rows below are still not offered; offering them by gh_login is a change
// of its own, and this stays false until it is made.
//
// REGRESSION-PIN: the "want false" rows are today's behaviour kept on
// purpose, not a wish.
func TestANumberedRowWithAnEmptyCntrbLoginIsNotOfferedForGitHubEnrichment(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag := pathsTag("thin-empty")
	uid := time.Now().UnixNano()%1_000_000_000 + 9_500_000_000

	seed := func(cntrbLogin, ghLogin string, ghUserID int64) string {
		t.Helper()
		var id string
		if err := store.pool.QueryRow(ctx, `
			INSERT INTO aveloxis_data.contributors (cntrb_login, gh_login, gh_user_id, cntrb_email)
			VALUES ($1, $2, $3, $4) RETURNING cntrb_id::text`,
			cntrbLogin, ghLogin, ghUserID, tag+"@example.org").Scan(&id); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			c := context.Background()
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid`, id)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
		})
		return id
	}
	// The control: the same evidence with the login in cntrb_login.
	seed(tag+"-held", tag+"-held", uid+1)
	// The row in question, alone: nobody holds its login in cntrb_login.
	seed("", tag+"-alone", uid+2)
	// The row in question beside the row that holds its login: two GitHub
	// accounts that have had the login one after the other.
	seed(tag+"-taken", tag+"-taken", uid+3)
	newcomer := seed("", tag+"-taken", uid+4)
	mustExecRetry(ctx, t, store, `
		INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login)
		VALUES ($1::uuid, $2, $3, $4)`, newcomer, int16(model.PlatformGitHub), uid+4, tag+"-taken")

	thin, err := NewContributorResolver(store).GetThinContributorLogins(ctx, 1_000_000)
	if err != nil {
		t.Fatal(err)
	}
	offered := map[string]int{}
	for _, l := range thin {
		offered[l.Login]++
	}
	for login, want := range map[string]int{
		tag + "-held":  1,
		tag + "-alone": 0,
		// Once, for the row that holds it; never a second time for the
		// newcomer, whose answer would be written onto the holder.
		tag + "-taken": 1,
	} {
		if offered[login] != want {
			t.Errorf("login %s offered for GitHub enrichment %d time(s), want %d", login, offered[login], want)
		}
	}
	if offered[""] != 0 {
		t.Errorf("an empty login was offered %d time(s): there is nothing to ask GitHub about", offered[""])
	}
}
