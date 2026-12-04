// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A row already at the derived id of one of its own identities has nothing
// to migrate (0.29.309, review round 1, IS-1). Before, a GitLab account's own
// row (at PlatformUUID(2, number), its identity on it) was a candidate whose
// new id was its old id: every batch "migrated" it again (rows >= 1, its
// data_collection_date rewritten), so migrate-cntrb-ids without --limit
// never ended, and the plan never said "nothing to migrate".
//
// A row that sits at its own derived id is left out WHOLE, with every other
// identity it carries: the other identity's candidate was one of two join
// rows of one UPDATE ... FROM, and which one PostgreSQL takes is not defined
// (summary/75 §4: "with several identities the target is arbitrary").
// Dropping only the no-op candidate would have made the move to the other
// identity's id certain. Leaving the row out makes it certain the row stays
// where it is, which is the one outcome that is the account's own.
func TestMigrateCntrbIDsLeavesARowAtItsOwnDerivedIDOut(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	before, err := CountCntrbIDMigrationCandidates(ctx, store)
	if err != nil {
		t.Fatal(err)
	}

	// The GitLab account's own row, as the batch upsert makes it.
	gl := pathsTag("own-id-gl")
	t.Cleanup(func() { removeCountRows(store, gl) })
	glUID := smallUserID()
	if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(model.PlatformGitLab, glUID, gl, gl, "")}); err != nil {
		t.Fatal(err)
	}
	glID := detID(int16(model.PlatformGitLab), glUID)
	if got := pathsText(t, store, `SELECT cntrb_id::text FROM aveloxis_data.contributors WHERE cntrb_login = $1`, gl); got != glID {
		t.Fatalf("the GitLab account's row is at %s, want its derived id %s: the fixture is not the case", got, glID)
	}

	// A GitLab account's row at its derived id that ALSO carries a GitHub
	// identity (summary/75 §4 counts such rows). Seeded directly: no write
	// path of this release attaches the second identity.
	both := pathsTag("own-id-both")
	t.Cleanup(func() { removeCountRows(store, both) })
	bothGL, bothGH := smallUserID(), smallUserID()
	bothID := detID(int16(model.PlatformGitLab), bothGL)
	removeContributors(t, store, detID(int16(model.PlatformGitHub), bothGH))
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, $2, 0)`, bothID, both)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login)
		VALUES ($1::uuid, 2, $2, $3), ($1::uuid, 1, $4, $3)`, bothID, bothGL, both, bothGH)

	stamp := func(id string) string {
		return pathsText(t, store, `SELECT data_collection_date::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
	}
	glStamp, bothStamp := stamp(glID), stamp(bothID)

	// The plan: the two rows add no candidate.
	after, err := CountCntrbIDMigrationCandidates(ctx, store)
	if err != nil {
		t.Fatal(err)
	}
	if after.Total != before.Total || after.Safe != before.Safe {
		t.Errorf("the plan counts %d candidates (%d safe) after the two rows were added, %d (%d safe) before: a row at its own derived id is not a migration candidate",
			after.Total, after.Safe, before.Total, before.Safe)
	}
	for _, id := range []string{glID, bothID} {
		if n := pathsInt(t, store, candidateSetSQL+` SELECT COUNT(*) FROM candidates WHERE old_id = $1::uuid`, id); n != 0 {
			t.Errorf("row %s is in the candidate set %d times, want 0", id, n)
		}
	}

	// The command's loop: the first batch may take what other tests of the
	// package left; every batch after it has nothing (the loop ends).
	for round := 1; round <= 3; round++ {
		n, err := MigrateCntrbIDsBatch(ctx, store, 1_000_000)
		if err != nil {
			t.Fatal(err)
		}
		if round > 1 && n != 0 {
			t.Errorf("batch %d migrated %d rows, want 0: the loop of migrate-cntrb-ids never ends", round, n)
		}
	}

	// Neither row moved, and neither was written.
	if got := pathsText(t, store, `SELECT cntrb_id::text FROM aveloxis_data.contributors WHERE cntrb_login = $1`, gl); got != glID {
		t.Errorf("the GitLab account's row moved to %s, want it at %s", got, glID)
	}
	if got := pathsText(t, store, `SELECT cntrb_id::text FROM aveloxis_data.contributors WHERE cntrb_login = $1`, both); got != bothID {
		t.Errorf("the GitLab account's row that carries a GitHub identity moved to %s, want it at its own derived id %s", got, bothID)
	}
	if got := stamp(glID); got != glStamp {
		t.Errorf("the GitLab account's row was written (data_collection_date %s, was %s)", got, glStamp)
	}
	if got := stamp(bothID); got != bothStamp {
		t.Errorf("the row that carries two identities was written (data_collection_date %s, was %s)", got, bothStamp)
	}

	// Unchanged by the fix (a pin, not new behaviour): the rule leaves out
	// only rows that HAD a no-op candidate, so it reads the numbers the set
	// takes (up to 2^32-1). A row at the derived id of an identity whose
	// number is above that has no such candidate; with a second identity of
	// a smaller number it stays the candidate it was. Whether it should is
	// summary/75 item 10, not this fix. Checked in the candidate set only,
	// after the batches, so that nothing moves it.
	wide := pathsTag("own-id-wide")
	t.Cleanup(func() { removeCountRows(store, wide) })
	wideGL, wideGH := pathsUserID(), smallUserID()
	if wideGL <= 4294967295 {
		t.Fatalf("user id %d is not above 2^32-1: the fixture is not the case", wideGL)
	}
	wideID := detID(int16(model.PlatformGitLab), wideGL)
	removeContributors(t, store, detID(int16(model.PlatformGitHub), wideGH))
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, $2, 0)`, wideID, wide)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login)
		VALUES ($1::uuid, 2, $2, $3), ($1::uuid, 1, $4, $3)`, wideID, wideGL, wide, wideGH)
	if n := pathsInt(t, store, candidateSetSQL+` SELECT COUNT(*) FROM candidates WHERE old_id = $1::uuid AND new_id = $2::uuid`,
		wideID, detID(int16(model.PlatformGitHub), wideGH)); n != 1 {
		t.Errorf("the row at the derived id of a number above 2^32-1 with a second, GitHub identity is in the candidate set %d times, want 1 (as before the fix)", n)
	}
}
