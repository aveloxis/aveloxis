// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// What the deterministic-id rule of contributor_observed.go does NOT
// settle, held here as tests of what happens TODAY, and what it does for
// the forge user ids real forges issue (below 2^32; the other fixtures of
// these steps use larger ones, which take PlatformUUID's second layout).

// smallUserID is a forge user id of the size forges issue today: below
// 2^32, PlatformUUID's four-byte layout. pathsUserID is above it.
func smallUserID() int64 {
	const span, floor = 1_000_000_000, 3_000_000_000 // floor + span < 2^32
	return pathsUserID()%span + floor
}

// newForgeFixture is newCountFixture for a given forge and user id: the
// contributor at that forge user's deterministic id, its identity row and
// its login in the history.
func newForgeFixture(t *testing.T, store *PostgresStore, what string, platform model.Platform, uid int64) countFixture {
	t.Helper()
	ctx := context.Background()
	f := countFixture{login: pathsTag(what), uid: uid}
	f.id = detID(int16(platform), uid)
	f.own = f.login + "-own@example.org"
	t.Cleanup(func() { removeCountRows(store, f.login) })
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted)
		VALUES ($1::uuid, $2, $3, 0)`, f.id, f.login, f.own)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, email)
		VALUES ($1::uuid, $2, $3, $4, $5)`, f.id, int16(platform), uid, f.login, f.own)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_login_history (cntrb_id, platform_id, login, source)
		VALUES ($1::uuid, $2, $3, 'observation')`, f.id, int16(platform), f.login)
	return f
}

// observedAs is one batch entry: a forge user under a login, with an
// address.
func observedAs(platform model.Platform, uid int64, rowLogin, forgeLogin, address string) model.Contributor {
	return model.Contributor{Login: rowLogin, Email: address, Identities: []model.ContributorIdentity{{
		Platform: platform, UserID: uid, Login: forgeLogin, Email: address}}}
}

// With a forge user id below 2^32, on GitHub and on GitLab: the row at the
// forge user's deterministic id keeps a later address and a replaced
// login, and another forge user observed under its login gives it neither.
func TestTheStepsWithForgeUserIDsBelowTwoToThe32(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	const twoToThe32 = int64(1) << 32
	for _, platform := range []model.Platform{model.PlatformGitHub, model.PlatformGitLab} {
		uid, strangerUID := smallUserID(), smallUserID()
		if uid >= twoToThe32 || strangerUID >= twoToThe32 {
			t.Fatalf("user ids %d and %d are not below 2^32: the fixture is not the case", uid, strangerUID)
		}
		f := newForgeFixture(t, store, "small", platform, uid)

		// Kept: a later address, and the login the identity row held.
		later, renamed := f.login+"-later@example.org", f.login+"-renamed"
		unrecorded := f.login + "-unrecorded"
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET login = $2 WHERE cntrb_id = $1::uuid`, f.id, unrecorded)
		if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(platform, uid, f.login, renamed, later)}); err != nil {
			t.Fatal(err)
		}
		if got := aliasesUnder(t, store, f.login); got != later+">"+f.id {
			t.Errorf("platform %d, user id %d: aliases %q, want the later address for %s", platform, uid, got, f.id)
		}
		if got, want := historyOf(t, store, f.id), ":"+unrecorded+":"+LoginSourceReplaced; !strings.Contains(got, want) {
			t.Errorf("platform %d, user id %d: history %q, want the replaced login in it (%s)", platform, uid, got, want)
		}

		// Not kept: another forge user of the same forge under the row's
		// login, observed twice, the second time under another login.
		// Since the login rules it is not attached to the row at all: it
		// has its own row.
		removeContributors(t, store, detID(int16(platform), strangerUID))
		stranger := f.login + "-stranger@example.org"
		for _, forgeLogin := range []string{f.login, f.login + "-strangers-next"} {
			if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(platform, strangerUID, f.login, forgeLogin, stranger)}); err != nil {
				t.Fatal(err)
			}
		}
		if got, want := ownerOf(t, store, platform, strangerUID), detID(int16(platform), strangerUID); got != want {
			t.Errorf("platform %d: the other forge user's identity row belongs to %q, want its own row, %s (the row its login reached is %s)", platform, got, want, f.id)
		}
		if got := aliasesUnder(t, store, f.login); got != later+">"+f.id {
			t.Errorf("platform %d: aliases %q after another forge user (%d) was observed under the row's login, want only the row's own later address", platform, got, strangerUID)
		}
		if got := historyOf(t, store, f.id); strings.Count(got, ":"+LoginSourceReplaced) != 1 {
			t.Errorf("platform %d: history %q, want the one replaced login, the row's own", platform, got)
		}
	}
}

// A row the commit resolver makes for a GitHub user (UpsertContributorFull)
// is at that user's deterministic id and is made WITH its identity row (it
// had none until the commit resolver wrote one). The first observation by
// the batch fills the row's empty cntrb_email with its address, which is
// then the stored one and no alias; the next keeps a new address (R5).
func TestARowTheCommitResolverMadeKeepsAnAddressOnceItHasItsIdentityRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	login, uid := pathsTag("resolver-made"), smallUserID()
	t.Cleanup(func() { removeCountRows(store, login) })
	id := detID(int16(model.PlatformGitHub), uid)
	if _, got, err := store.UpsertContributorFull(ctx, id, login, uid, login+"-commit@example.org"); err != nil || got != id {
		t.Fatalf("UpsertContributorFull = (%q, %v), want the row at %s", got, err, id)
	}
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid`, id); n != 1 {
		t.Fatalf("the commit resolver's row has %d identity rows, want the one it is made with: the fixture is not the case", n)
	}
	first, second := login+"-first@example.org", login+"-second@example.org"
	if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(model.PlatformGitHub, uid, login, login, first)}); err != nil {
		t.Fatal(err)
	}
	if got := aliasesUnder(t, store, login); got != "" {
		t.Errorf("aliases after the first observation by the batch: %q, want none (its address became the row's cntrb_email)", got)
	}
	if got := pathsText(t, store, `SELECT cntrb_email FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id); got != first {
		t.Errorf("cntrb_email after the first observation by the batch: %q, want %q", got, first)
	}
	if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(model.PlatformGitHub, uid, login, login, second)}); err != nil {
		t.Fatal(err)
	}
	if got := aliasesUnder(t, store, login); got != second+">"+id {
		t.Errorf("aliases after the next observation: %q, want %s kept for %s", got, second, id)
	}
}

// KNOWN RESIDUAL, not a wanted behaviour (review of 2026-11-29; the
// owner's decision on `aveloxis migrate-cntrb-ids` is pending and belongs
// to a later change). This test holds what happens today so that the
// residual is in the suite and a change to it is seen.
//
// What the login rules (forge_user.go) changed about it: the batch no
// longer attaches a numbered forge user to a row that carries ANOTHER
// number, so collection makes no new row of the kind this command would
// move onto a stranger's id. The row of THIS test carries no number at all
// (it was made from a name), and such a row is still adopted by the first
// numbered observation under its login, as before the rules; rows an
// earlier release linked by login are still in a database. The command
// still does not ask how an identity row came to point at a row.
//
// The deterministic-id rule refuses a row a login match linked to a forge
// user, because such a row is not at that user's deterministic id. The
// id migration (MigrateCntrbIDsBatch, candidateSetSQL) takes every live
// row that has an identity row and is not in GitHub deterministic form and
// MOVES it to the deterministic id of that identity, and does not ask how
// the identity row came to point at the row. So it moves a login-linked
// row onto the other forge user's id, after which that user's observations
// pass the rule and their addresses become the row's aliases.
func TestKnownResidualTheIDMigrationMovesALoginLinkedRowOntoTheOtherForgeUsersID(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, platform := range []model.Platform{model.PlatformGitHub, model.PlatformGitLab} {
		// A row made from a name: a random id, no identity row of its own.
		login := pathsTag("residual-migrate")
		t.Cleanup(func() { removeCountRows(store, login) })
		rowID, strangerUID := uuid.New().String(), smallUserID()
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted)
			VALUES ($1::uuid, $2, $3, 0)`, rowID, login, login+"-own@example.org")
		addr := func(n string) string { return login + "-stranger-" + n + "@example.org" }

		// Before the migration the rule holds: linked by its login, the
		// row keeps nothing of the other forge user.
		for _, n := range []string{"1", "2"} {
			if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(platform, strangerUID, login, login, addr(n))}); err != nil {
				t.Fatal(err)
			}
		}
		if got := aliasesUnder(t, store, login); got != "" {
			t.Fatalf("platform %d: aliases %q before the id migration, want none", platform, got)
		}

		// One batch large enough for every candidate of the test database.
		const everyCandidate = 1_000_000
		if _, err := MigrateCntrbIDsBatch(ctx, store, everyCandidate); err != nil {
			t.Fatal(err)
		}
		moved := pathsText(t, store, `SELECT cntrb_id::text FROM aveloxis_data.contributors WHERE cntrb_login = $1`, login)
		if want := detID(int16(platform), strangerUID); moved != want {
			t.Fatalf("platform %d: after the id migration the row is at %s, want it moved from %s onto the other forge user's deterministic id, %s: the residual this test documents has changed", platform, moved, rowID, want)
		}

		// After it, the other forge user's addresses are the row's aliases.
		for _, n := range []string{"3", "4"} {
			if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(platform, strangerUID, login, login, addr(n))}); err != nil {
				t.Fatal(err)
			}
		}
		if got, want := aliasesUnder(t, store, login), addr("3")+">"+moved+" "+addr("4")+">"+moved; got != want {
			t.Errorf("platform %d: aliases %q after the id migration, want %q: the residual this test documents has changed (if it is now refused, this test and the warnings in docs/guide/commands.md and contributor-resolution.md R5 go)", platform, got, want)
		}
	}
}

// An email-only row the commit resolver's address search links to a GitHub
// user (LinkContributorToGitHubUser), and the batch then observes that
// user. The link leaves the row's id and its empty cntrb_login as they are
// and gives it the identity row.
//
// Before the login rules this test was named "...IsTwoRows..." and held
// what happened then, not a wanted behaviour: the batch found no row of the
// observed login and made a SECOND row, at the derived id, the identity row
// staying with the email-only row. Now the forge user's number decides: its
// identity row belongs to the email-only row, so the observation is that
// row's, and no second row is made. The row still keeps no later address:
// it is not at the derived id (R5, unchanged).
func TestAnEmailOnlyRowLinkedByTheSearchAndThenObservedIsOneRowAndKeepsNoAddress(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag, uid := pathsTag("search-linked"), smallUserID()
	t.Cleanup(func() { removeCountRows(store, tag) })
	emailOnly := uuid.New().String()
	det := detID(int16(model.PlatformGitHub), uid)
	removeContributors(t, store, emailOnly, det)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted)
		VALUES ($1::uuid, '', $2, 0)`, emailOnly, tag+"-commit@example.org")
	if err := store.LinkContributorToGitHubUser(ctx, emailOnly, tag, uid); err != nil {
		t.Fatal(err)
	}
	for _, address := range []string{tag + "-a1@example.org", tag + "-a2@example.org", tag + "-a3@example.org"} {
		if err := store.UpsertContributorBatch(ctx, []model.Contributor{observedAs(model.PlatformGitHub, uid, tag, tag, address)}); err != nil {
			t.Fatal(err)
		}
	}
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, det); n != 0 {
		t.Errorf("the batch made a second row for the forge user, at its derived id %s: its identity row is on the email-only row %s", det, emailOnly)
	}
	if got := ownerOf(t, store, model.PlatformGitHub, uid); got != emailOnly {
		t.Errorf("the identity row belongs to %q, want it left with the email-only row, %s", got, emailOnly)
	}
	if got := pathsText(t, store, `SELECT cntrb_login || '|' || gh_login || '|' || gh_user_id::text || '|' || cntrb_email || '|' || COALESCE(cntrb_deleted, 0)
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, emailOnly); got != fmt.Sprintf("|%s|%d|%s-commit@example.org|0", tag, uid, tag) {
		t.Errorf("the email-only row is %q, want it live with no cntrb_login, the linked login and number, and its own address", got)
	}
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE cntrb_id = ANY($1::uuid[]) AND tool_source = $2`, []string{emailOnly, det}, observedAddressToolSource); n != 0 {
		t.Errorf("%d observed addresses were kept, want none: the row is not at the forge user's derived id", n)
	}
}

// The two measurement queries of the 0.29.284 upgrade note are the store's
// (AliasMeasurementQueries, upgrade_checks.go, built on identityDerivedIDSQL,
// which TestTheSQLTwinOfTheLayoutIsTheGoLayout holds to PlatformUUID): the
// note carries each letter for letter after whitespace, in a block of its
// own beside the operator's statement timeout, each runs, and each counts
// what the rule of contributor_observed.go keeps or leaves, in both
// layouts, and nothing for a git-only host or a row off the derived id.
func TestTheUpgradeNotesMeasurementQueriesAreTheStoresAndRun(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	queries := AliasMeasurementQueries()

	// The note carries both, each in a block whose only other statement is
	// the timeout the ladder's PGOPTIONS sets.
	found := [2]int{}
	for _, block := range regexp.MustCompile("(?s)```sql\n(.*?)```").FindAllStringSubmatch(srctest.Read(t, "docs/getting-started/upgrading.md"), -1) {
		var rest []string
		which := -1
		for _, statement := range strings.Split(block[1], ";") {
			st := srctest.NormalizeWS(statement)
			switch {
			case st == "":
			case st == queries[0]:
				which = 0
			case st == queries[1]:
				which = 1
			default:
				rest = append(rest, st)
			}
		}
		if which < 0 {
			continue
		}
		found[which]++
		if len(rest) != 1 || rest[0] != "SET statement_timeout = '15min'" {
			t.Errorf("the note's block of measurement query %d holds %q beside it, want only SET statement_timeout = '15min'", which+1, rest)
		}
	}
	for i, n := range found {
		if n != 1 {
			t.Errorf("docs/getting-started/upgrading.md carries measurement query %d in %d blocks, want 1: the note is the operator's copy of AliasMeasurementQueries", i+1, n)
		}
	}

	// Each counts what the rule decides. One repeatable-read transaction
	// sees its own fixtures and no other test's commits, so the counts move
	// by the fixtures alone; it is rolled back.
	tx, err := store.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	gain := func() [5]int64 {
		t.Helper()
		var c [5]int64
		if err := tx.QueryRow(ctx, queries[0]).Scan(&c[0], &c[1], &c[2], &c[3], &c[4]); err != nil {
			t.Fatalf("measurement query 1 does not run: %v\n%s", err, queries[0])
		}
		return c
	}
	left := func() [3]int64 {
		t.Helper()
		var c [3]int64
		if err := tx.QueryRow(ctx, queries[1]).Scan(&c[0], &c[1], &c[2]); err != nil {
			t.Fatalf("measurement query 2 does not run: %v\n%s", err, queries[1])
		}
		return c
	}
	gain0, left0 := gain(), left()
	insert := func(id string, platform model.Platform, uid int64, stored, observed string) {
		t.Helper()
		login := pathsTag("measure")
		if _, err := tx.Exec(ctx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted)
			VALUES ($1::uuid, $2, $3, 0)`, id, login, stored); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, email)
			VALUES ($1::uuid, $2, $3, $4, $5)`, id, int16(platform), uid, login, observed); err != nil {
			t.Fatal(err)
		}
	}
	tag := pathsTag("measure-addr")
	// Counted by query 1: a GitHub row at layout A, a GitLab row at layout
	// B', the second with no stored address.
	githubUID := smallUserID()
	insert(detID(int16(model.PlatformGitHub), githubUID), model.PlatformGitHub, githubUID, tag+"-a@example.org", tag+"-a2@example.org")
	gitlabUID := pathsUserID()
	insert(detID(int16(model.PlatformGitLab), gitlabUID), model.PlatformGitLab, gitlabUID, "", tag+"-b2@example.org")
	// Counted by neither: a git-only host's row at its PlatformUUID (the
	// twin derives no id for it), and a row at a random id.
	genericUID := pathsUserID()
	insert(detID(int16(model.PlatformGenericGit), genericUID), model.PlatformGenericGit, genericUID, tag+"-c@example.org", tag+"-c2@example.org")
	insert(uuid.NewString(), model.PlatformGitHub, pathsUserID(), tag+"-d@example.org", tag+"-d2@example.org")
	// Counted by query 2 and not by query 1: the observed address is
	// another live contributor's own.
	holder := uuid.NewString()
	if _, err := tx.Exec(ctx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted)
		VALUES ($1::uuid, $2, $3, 0)`, holder, pathsTag("measure-holder"), tag+"-e2@example.org"); err != nil {
		t.Fatal(err)
	}
	heldUID := pathsUserID()
	insert(detID(int16(model.PlatformGitHub), heldUID), model.PlatformGitHub, heldUID, tag+"-e@example.org", tag+"-e2@example.org")

	gain1, left1 := gain(), left()
	if d := [5]int64{gain1[0] - gain0[0], gain1[1] - gain0[1], gain1[2] - gain0[2], gain1[3] - gain0[3], gain1[4] - gain0[4]}; d != [5]int64{2, 2, 1, 1, 1} {
		t.Errorf("query 1 moved by %v (contributors, identity rows, with no stored address, github, gitlab), want [2 2 1 1 1]", d)
	}
	if d := [3]int64{left1[0] - left0[0], left1[1] - left0[1], left1[2] - left0[2]}; d != [3]int64{1, 0, 0} {
		t.Errorf("query 2 moved by %v (observations left, aliases that are another's address, shared own addresses), want [1 0 0]", d)
	}
}

// The three statements that write for an observation take the
// deterministic id as a parameter. What makes a write for a login-linked
// row impossible is that only keepObservedAddress and keepReplacedLogins
// send them, and those two take the id from the observation. This holds
// that: in the store's non-test code each constant is named in its
// declaration and in its one function, and nowhere else.
func TestTheObservedWriteStatementsAreSentOnlyByTheirTwoFunctions(t *testing.T) {
	owners := map[string]string{
		"observedAliasInsertSQL":  "keepObservedAddress",
		"observedAliasRepairSQL":  "keepObservedAddress",
		"replacedLoginsInsertSQL": "keepReplacedLogins",
	}
	files := srctest.PackageFiles(t, "internal/db", 50)
	for name, owner := range owners {
		word := regexp.MustCompile(`\b` + name + `\b`)
		inOwner, declared := 0, 0
		for file, src := range files {
			for fn, body := range srctest.FuncParts(t, srctest.StripGoComments(src)) {
				n := len(word.FindAllString(body, -1))
				switch {
				case n == 0:
				case fn == owner:
					inOwner += n
				case fn == srctest.PackageLevel:
					declared += n
				default:
					t.Errorf("%s is named in %s (%s): only %s may send it, with the deterministic id it takes from the observation", name, fn, file, owner)
				}
			}
		}
		if declared != 1 {
			t.Errorf("%s is named %d times at package level in the store, want its declaration alone (another constant built from it would be sent elsewhere)", name, declared)
		}
		if inOwner == 0 {
			t.Errorf("%s is not named in %s: this pin no longer reads the code that sends it", name, owner)
		}
	}
}
