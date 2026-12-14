// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// The batch writes no identity row for a platform that is not a forge
// (0.29.310, review round 2, P2-1, P2-2; one rule in Go and SQL, SR-17):
//
//   - a numbered identity of a git-only host ahead of a GitHub identity:
//     the GitHub identity is the entry's forge user, its row and identity
//     row are what an entry with the GitHub identity alone gets, and the
//     git-only host's number is on no row. Before, the git-only number was
//     the entry's key: its identity row went onto the row that held the
//     login (a number no forge issued, made a person's; SR-6), and the
//     GitHub identity was dropped as "another account";
//   - a platform past the int16 range is never narrowed onto a forge:
//     65537 wrote github.com's identity row for the number, at github.com's
//     derived id, and 65538 gitlab.com's;
//   - a numbered identity of a git-only host alone writes no identity row
//     (the entry is a login alone).
func TestABatchWritesNoIdentityRowForAPlatformThatIsNotAForge(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gitOnly := int16(model.PlatformGenericGit)
	removeNonForgeIdentities := func(uids ...int64) {
		t.Cleanup(func() {
			cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.contributor_identities
				WHERE platform_id = ANY($1::smallint[]) AND platform_user_id = ANY($2::bigint[])`, []int16{3, 4}, uids)
		})
	}

	t.Run("a git-only number ahead of a GitHub identity", func(t *testing.T) {
		// Two worlds that differ only in the git-only identity: the entry
		// with it must end where the entry without it ends.
		type world struct {
			login, holder  string
			gh, gitOnlyUID int64
		}
		seed := func(what string) world {
			w := world{login: pathsTag(what), gh: smallUserID(), gitOnlyUID: smallUserID()}
			t.Cleanup(func() { removeCountRows(store, w.login) })
			removeNonForgeIdentities(w.gitOnlyUID)
			w.holder = uuid.New().String()
			removeContributors(t, store, w.holder, detID(1, w.gh), detID(gitOnly, w.gitOnlyUID))
			// A row that holds the login with no number, as any login-only row.
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, $2, 0)`, w.holder, w.login)
			return w
		}
		with, without := seed("nf-with"), seed("nf-without")
		batch := func(w world, idents ...model.ContributorIdentity) {
			if err := store.UpsertContributorBatch(ctx, []model.Contributor{{Login: w.login, Identities: idents}}); err != nil {
				t.Fatalf("batch: %v", err)
			}
		}
		batch(with,
			model.ContributorIdentity{Platform: model.PlatformGenericGit, UserID: with.gitOnlyUID, Login: with.login},
			model.ContributorIdentity{Platform: model.PlatformGitHub, UserID: with.gh, Login: with.login})
		batch(without, model.ContributorIdentity{Platform: model.PlatformGitHub, UserID: without.gh, Login: without.login})

		if owner := ownerOf(t, store, model.PlatformGenericGit, with.gitOnlyUID); owner != "" {
			t.Errorf("the git-only host's number %d has an identity row on %s, want none", with.gitOnlyUID, owner)
		}
		where := func(w world) string {
			switch owner := ownerOf(t, store, model.PlatformGitHub, w.gh); owner {
			case "":
				return "no identity row"
			case w.holder:
				return "on the login's row"
			case detID(1, w.gh):
				return "on the row at the derived id"
			default:
				return "on another row " + owner
			}
		}
		if got, want := where(with), where(without); got != want || want == "no identity row" {
			t.Errorf("the GitHub identity is %s with the git-only identity ahead of it, and %s without", got, want)
		}
	})

	t.Run("a platform past the int16 range", func(t *testing.T) {
		for _, p := range []model.Platform{65536 + model.PlatformGitHub, 65536 + model.PlatformGitLab} {
			login, uid := pathsTag("nf-wide"), smallUserID()
			narrowed := model.Platform(int16(p))
			t.Cleanup(func() { removeCountRows(store, login) })
			removeContributors(t, store, detID(int16(narrowed), uid))
			if err := store.UpsertContributorBatch(ctx, []model.Contributor{{Login: login,
				Identities: []model.ContributorIdentity{{Platform: p, UserID: uid, Login: login}}}}); err != nil {
				t.Fatalf("platform %d: batch: %v", p, err)
			}
			if owner := ownerOf(t, store, narrowed, uid); owner != "" {
				t.Errorf("platform %d was narrowed to %d: the identity row of (%d, %d) is on %s, want none", p, narrowed, narrowed, uid, owner)
			}
			if got := pathsText(t, store, `SELECT (EXISTS (SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid))::text`, detID(int16(narrowed), uid)); got != "false" {
				t.Errorf("platform %d: a row was made at platform %d's derived id for %d", p, narrowed, uid)
			}
			if got := pathsText(t, store, `SELECT count(*)::text FROM aveloxis_data.contributors WHERE cntrb_login = $1`, login); got != "1" {
				t.Errorf("platform %d: %s rows hold the entry's login, want the one login-only row", p, got)
			}
		}
	})

	t.Run("a platform past the int16 range with no number", func(t *testing.T) {
		// No identity row either way (no number); the login history was
		// written under the narrowed platform_id, github.com's.
		login := pathsTag("nf-wide-nonum")
		t.Cleanup(func() { removeCountRows(store, login) })
		p := 65536 + model.PlatformGitHub
		if err := store.UpsertContributorBatch(ctx, []model.Contributor{{Login: login,
			Identities: []model.ContributorIdentity{{Platform: p, Login: login}}}}); err != nil {
			t.Fatalf("batch: %v", err)
		}
		if got := pathsText(t, store, `SELECT count(*)::text FROM aveloxis_data.contributor_login_history h
			JOIN aveloxis_data.contributors c ON c.cntrb_id = h.cntrb_id WHERE c.cntrb_login = $1`, login); got != "0" {
			t.Errorf("platform %d with no number: %s login history rows were written (under platform %d), want none", p, got, int16(p))
		}
		// A forge's identity with no number is recorded as before.
		forgeLogin := pathsTag("nf-forge-nonum")
		t.Cleanup(func() { removeCountRows(store, forgeLogin) })
		if err := store.UpsertContributorBatch(ctx, []model.Contributor{{Login: forgeLogin,
			Identities: []model.ContributorIdentity{{Platform: model.PlatformGitHub, Login: forgeLogin}}}}); err != nil {
			t.Fatalf("batch: %v", err)
		}
		if got := pathsText(t, store, `SELECT count(*)::text FROM aveloxis_data.contributor_login_history h
			JOIN aveloxis_data.contributors c ON c.cntrb_id = h.cntrb_id WHERE c.cntrb_login = $1 AND h.platform_id = 1`, forgeLogin); got != "1" {
			t.Errorf("a GitHub identity with no number: %s login history rows, want the one it always had", got)
		}
	})

	t.Run("a git-only number alone", func(t *testing.T) {
		login, uid := pathsTag("nf-alone"), smallUserID()
		t.Cleanup(func() { removeCountRows(store, login) })
		removeNonForgeIdentities(uid)
		removeContributors(t, store, detID(gitOnly, uid))
		if err := store.UpsertContributorBatch(ctx, []model.Contributor{{Login: login,
			Identities: []model.ContributorIdentity{{Platform: model.PlatformGenericGit, UserID: uid, Login: login}}}}); err != nil {
			t.Fatalf("batch: %v", err)
		}
		if owner := ownerOf(t, store, model.PlatformGenericGit, uid); owner != "" {
			t.Errorf("the git-only host's number %d has an identity row on %s, want none", uid, owner)
		}
		if got := pathsText(t, store, `SELECT count(*)::text FROM aveloxis_data.contributors WHERE cntrb_login = $1`, login); got != "1" {
			t.Errorf("%s rows hold the entry's login, want the one login-only row", got)
		}
	})
}

// The id migration and the collision merge never take an identity row of a
// platform that is not a forge (0.29.310, review round 2, ID2-F1): the SQL
// twin derives no id for it (identityDerivedIDSQL is NULL), and both sets
// leave such a row out. Before, a pair whose loser carried a git-only
// host's identity row was sampled at every batch and skipped at every
// batch (mergeWinner names no winner for an account that is not a forge's),
// so merge-cntrb-collisions never ended; and the migration moved a row to
// the git-only "derived" id.
//
// The migration also leaves out a row that carries such an identity next
// to a forge's. Such a row at the git-only id of its own identity was left
// out before (its own derived id, IS-1); with that id no longer derived, it
// would otherwise be moved now by its forge identity: a move no release
// made. Leaving it out keeps every such row where it is.
func TestTheMigrationAndTheMergeLeaveANonForgeIdentityOut(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gitOnly := int16(model.PlatformGenericGit)
	tag := pathsTag("nf-sets")
	t.Cleanup(func() { removeCountRows(store, tag) })
	pairUID, aloneUID, ownUID, gh := smallUserID(), smallUserID(), smallUserID(), smallUserID()
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.contributor_identities
			WHERE platform_id = $1 AND platform_user_id = ANY($2::bigint[])`, gitOnly, []int64{pairUID, aloneUID, ownUID})
	})
	insertRow := func(id, login string) {
		removeContributors(t, store, id)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, $2, 0)`, id, login)
	}
	insertIdentity := func(id string, p int16, uid int64, login string) {
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, $2, $3, $4)`, id, p, uid, login)
	}

	// A collision "pair": the loser carries a git-only number, and a row
	// sits at that number's would-be derived id.
	winner, loser := detID(gitOnly, pairUID), uuid.New().String()
	insertRow(winner, tag+"-pair-w")
	insertRow(loser, tag+"-pair-l")
	insertIdentity(loser, gitOnly, pairUID, tag+"-pair-l")
	// A migration candidate: a random id with a git-only number alone.
	alone := uuid.New().String()
	insertRow(alone, tag+"-alone")
	insertIdentity(alone, gitOnly, aloneUID, tag+"-alone")
	removeContributors(t, store, detID(gitOnly, aloneUID))
	// A row at the git-only id of its own identity that also carries a
	// GitHub identity, with nobody at the GitHub id.
	own := detID(gitOnly, ownUID)
	insertRow(own, tag+"-own")
	insertIdentity(own, gitOnly, ownUID, tag+"-own")
	insertIdentity(own, int16(model.PlatformGitHub), gh, tag+"-own")
	removeContributors(t, store, detID(1, gh))

	pairs, err := SampleCntrbIDCollisions(ctx, store, 1_000_000)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pairs {
		if p.LoserID == loser {
			t.Errorf("the merge samples the pair of a git-only number: %+v", p)
		}
	}
	cands, err := SampleCntrbIDMigrationCandidates(ctx, store, 1_000_000)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cands {
		switch c.OldID {
		case alone, loser:
			t.Errorf("the migration would move %s, which carries a git-only number only: %+v", c.Login, c)
		case own:
			t.Errorf("the migration would move %s, a row at the id of its own git-only number, which no release moved: %+v", c.Login, c)
		}
	}
}
