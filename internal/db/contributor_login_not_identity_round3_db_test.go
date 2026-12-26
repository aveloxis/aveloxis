// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Behaviour that a review found held only by the pinned TEXT of a statement
// (the write-policy registry), or by nothing: each case here fails by what
// is stored when the rule it is about is taken out.

// A row at a RANDOM id that carries its number in the mirror column alone
// (no identity row, and no derived id to say whose it is): another number
// of that forge under its login is another account and gets its own row;
// its own number is its own account and is attached to it. On both forges:
// the GitLab mirror was read by no test (a row at a derived id says its
// number by its id, whatever the mirror).
func TestARowAtARandomIDThatCarriesOnlyItsMirrorNumber(t *testing.T) {
	store := openTestStore(t)
	for _, p := range bothForges {
		for _, w := range observers {
			t.Run(fmt.Sprintf("platform %d, %s", p, w.name), func(t *testing.T) {
				mine := smallUserID()
				h := holderWithMirror(t, store, "mirror-only", p, mine)
				before := everythingOf(t, store, h.id)
				other := smallUserID()
				removeContributors(t, store, detID(int16(p), other), detID(int16(p), mine))
				if got := w.observe(t, store, p, other, h.login, ""); got != detID(int16(p), other) {
					t.Errorf("another number under the login resolves to %s, want its own row %s (the holder is %s)", got, detID(int16(p), other), h.id)
				}
				mustBeUntouched(t, store, "the holder, whose mirror holds another number", h.id, before)
				mustBeOwnRow(t, store, p, other, h.login)
				if got := w.observe(t, store, p, mine, h.login, ""); got != h.id {
					t.Errorf("the mirror's own number resolves to %s, want the holder %s", got, h.id)
				}
				if owner := ownerOf(t, store, p, mine); owner != h.id {
					t.Errorf("the identity row of the mirror's own number belongs to %q, want the holder %s", owner, h.id)
				}
			})
		}
	}
}

// An identity row says whose a forge user is by its FORGE and its number.
// Number 42 of one forge on a row says nothing about number 42 of the other
// forge: the row does not own that one, its mirror and its history take
// nothing of it, and the other forge's user 42 is not found on it.
func TestAnIdentityRowIsOfItsForgeAndItsNumber(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	fragments := `WITH obs AS (SELECT $2::smallint AS platform_id, $3::bigint AS user_id,
		                    $4::smallint AS github, $5::smallint AS gitlab, $6::uuid AS det_id, ''::text AS address)
		SELECT (` + ownsObservedForgeUserSQL + `)::text || '|' ||
		       COALESCE((SELECT own.cntrb_id::text FROM obs LEFT JOIN LATERAL ` + liveOwnerOfObservedForgeUserSQL + ` own ON TRUE), 'nobody') || '|' ||
		       COALESCE(` + ownerOfObservedForgeUserSQL + `::text, 'nobody')
		FROM obs, aveloxis_data.contributors WHERE contributors.cntrb_id = $1::uuid`
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("an identity row of platform %d, platform %d observed", otherForge(p), p), func(t *testing.T) {
			n := smallUserID()
			row := uuid.New().String()
			seedRow(t, store, row, "", "", 0, nil, nil, "", "")
			seedIdentity(t, store, row, otherForge(p), n, "theirs", "")
			removeContributors(t, store, detID(int16(p), n))
			ask := func(observed model.Platform) string {
				o := observation{platform: int16(observed), userID: n}
				return pathsText(t, store, fragments, row, int16(observed), n,
					int16(model.PlatformGitHub), int16(model.PlatformGitLab), o.deterministicID())
			}
			if got := ask(p); got != "false|nobody|nobody" {
				t.Errorf("owns|live owner|owner of the same number on the OTHER forge read %q, want false|nobody|nobody", got)
			}
			if got, want := ask(otherForge(p)), "true|"+row+"|"+row; got != want {
				t.Errorf("owns|live owner|owner of the row's own forge user read %q, want %q", got, want)
			}

			// The two rule-carrying writers refuse the row for that user.
			before := everythingOf(t, store, row)
			tx, err := store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if err := backfillDenormalizedIdentity(ctx, tx, row, model.ContributorIdentity{Platform: p, UserID: n, Login: "not-theirs"}); err != nil {
				t.Fatal(err)
			}
			if err := recordLoginObservation(ctx, tx, row, forgeUser{platform: int16(p), userID: n}, "not-theirs", LoginSourceObservation); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			mustBeUntouched(t, store, "the row, which owns the number on the other forge only", row, before)

			// And a writer observing that user under a login a row with no
			// number holds finds no owner for it: the holder is adopted.
			for _, w := range observers {
				h := newLoginHolder(t, store, "owner-by-forge", p, holderNoNumber, "")
				m := smallUserID()
				bystander := uuid.New().String()
				seedRow(t, store, bystander, "", "", 0, nil, nil, "", "")
				seedIdentity(t, store, bystander, otherForge(p), m, "theirs", "")
				removeContributors(t, store, detID(int16(p), m))
				bystanderBefore := everythingOf(t, store, bystander)
				if got := w.observe(t, store, p, m, h.login, ""); got != h.id {
					t.Errorf("%s: user %d of platform %d resolves to %s, want the holder of its login %s (a row owns that number on the OTHER forge: %s)", w.name, m, p, got, h.id, bystander)
				}
				mustBeUntouched(t, store, "the row that owns the number on the other forge", bystander, bystanderBefore)
			}
		})
	}
}

// A row that carries the OBSERVED number of the observed forge is that
// account's, whatever else it carries: a number of the other forge and an
// address that is not the observed one do not make it another person (rule
// 2 is for a row that has none of the observed forge's numbers).
func TestARowThatCarriesTheObservedNumberIsAdoptedWhateverElseItCarries(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		for _, w := range observers {
			t.Run(fmt.Sprintf("platform %d, %s", p, w.name), func(t *testing.T) {
				n := smallUserID()
				h := holderWithMirror(t, store, "same-number", p, n)
				_, otherNumberCol := forgeColumns(otherForge(p))
				mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET `+otherNumberCol+` = $2, cntrb_email = $3 WHERE cntrb_id = $1::uuid`,
					h.id, smallUserID(), h.login+"-stored@example.org")
				removeContributors(t, store, detID(int16(p), n))
				if got := w.observe(t, store, p, n, h.login, h.login+"-observed@example.net"); got != h.id {
					t.Errorf("the observation resolves to %s, want the row that carries its number, %s", got, h.id)
				}
				if rows := rowsNamed(t, store, h.login); rows != 1 {
					t.Errorf("%d rows carry the login, want 1", rows)
				}
			})
		}
	}
}

// Each of the fragments a mirror write is made of reads the SERVER by
// itself (in the relabel they stand side by side, and either alone hid the
// other's absence): gh_login is github.com's alone, gl_username every
// GitLab server's (the forge-instances release's mirror rule, summary/77), and a platform that
// is no forge is observed on neither.
func TestEachMirrorFragmentReadsTheServerByItself(t *testing.T) {
	store := openTestStore(t)
	row := uuid.New().String()
	seedRow(t, store, row, "", "", 0, nil, nil, "", "")
	ask := `WITH obs AS (SELECT $2::smallint AS platform_id, $3::bigint AS user_id,
		                    $4::smallint AS github, $5::smallint AS gitlab, NULL::uuid AS det_id, ''::text AS address)
		SELECT concat_ws('|', ` + mirrorIsOfObservedForgeUserSQL + `::text, ` + observedOnGitHubSQL + `::text, ` + observedOnGitLabSQL + `::text)
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`
	examined := 0
	for _, c := range []struct {
		platform model.Platform
		want     string
	}{
		{model.PlatformGitHub, "true|true|false"},
		{model.PlatformGitLab, "true|false|true"},
		{model.GitLabInstanceIDMin, "true|false|true"},
		{secondGitLabServer, "true|false|true"},
		{model.GitLabInstanceIDMax, "true|false|true"},
		{model.GitLabInstanceIDMax + 1, "true|false|false"},
		{model.PlatformGenericGit, "true|false|false"},
	} {
		got := pathsText(t, store, ask, row, int16(c.platform), smallUserID(),
			int16(model.PlatformGitHub), int16(model.PlatformGitLab))
		if got != c.want {
			t.Errorf("platform %d, a row with no number: mirror is its|observed on GitHub|observed on GitLab = %q, want %q", c.platform, got, c.want)
		}
		examined++
	}
	srctest.MinCount(t, "platforms examined", examined, 7)
}

// One batch carries one forge user twice, each time with another address:
// the address that may be kept is the FIRST usable one (R5), and one alias
// is written, not the last address and not both.
func TestTheFirstAddressOfABatchKeyIsTheOneKept(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	f := newCountFixture(t, store, "first-addr")
	first, second := f.login+"-first@example.org", f.login+"-second@example.org"
	if err := store.UpsertContributorBatch(ctx, []model.Contributor{f.observed(first), f.observed(second)}); err != nil {
		t.Fatal(err)
	}
	if got, want := aliasesUnder(t, store, f.login), first+">"+f.id; got != want {
		t.Errorf("the aliases under the fixture are %q, want the first address alone, %q", got, want)
	}
}

// A row with NO cntrb_login (a newcomer whose login another account holds)
// was never renamed: observing it again is not a rename. Nothing is logged
// for it (it is every observation of such a row, in every collection), and
// its login is recorded as an observation. A real rename, of a row that has
// a cntrb_login, is logged and recorded as one.
func TestARowWithNoLoginIsNotLoggedAsARenameAtEveryObservation(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	const renameLine = "contributor rename recovered in batch upsert"
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			h := newLoginHolder(t, store, "no-rename", p, holderMirrorAndIdentity, "")
			newcomer := smallUserID()
			own := detID(int16(p), newcomer)
			removeContributors(t, store, own)
			session, logs := sessionStore(t, store)
			for observation := 1; observation <= 3; observation++ {
				if err := session.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, newcomer, h.login, h.login, "")}); err != nil {
					t.Fatal(err)
				}
			}
			mustBeOwnRow(t, store, p, newcomer, h.login)
			if strings.Contains(logs.String(), renameLine) {
				t.Errorf("a row with no cntrb_login was logged as a rename:\n%s", logs.String())
			}
			if got, want := historyOf(t, store, own), fmt.Sprintf("%d:%s:%s", p, h.login, LoginSourceObservation); got != want {
				t.Errorf("the newcomer's login history is %q, want %q", got, want)
			}

			// The control: the holder renamed is a rename.
			renamed := h.login + "-renamed"
			t.Cleanup(func() { removeCountRows(store, renamed) })
			if err := session.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, h.uid, renamed, renamed, "")}); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(logs.String(), renameLine) {
				t.Errorf("a rename of a row with a cntrb_login was not logged: this test no longer reads the log line")
			}
			if got := historyOf(t, store, h.id); !strings.Contains(got, renamed+":"+LoginSourceRenameRecovery) {
				t.Errorf("the renamed holder's history is %q, want its new login recorded as a rename", got)
			}
		})
	}
}

// One batch carries ONE account under two logins (the forge listed it
// before and after a rename). It is one entry, keyed by the account's
// number: one row, made once, under the login listed first. Keyed by the
// login too it was written twice, the second time colliding with the row
// the first had just made and "recovering a rename" inside one batch.
func TestOneAccountUnderTwoLoginsInOneBatchIsOneEntry(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			uid := smallUserID()
			own := detID(int16(p), uid)
			removeContributors(t, store, own)
			first, second := pathsTag("two-logins-a"), pathsTag("two-logins-b")
			t.Cleanup(func() { removeCountRows(store, first); removeCountRows(store, second) })
			session, logs := sessionStore(t, store)
			if err := session.UpsertContributorBatch(ctx, []model.Contributor{
				observedAs(p, uid, first, first, ""), observedAs(p, uid, second, second, "")}); err != nil {
				t.Fatal(err)
			}
			loginCol, _ := forgeColumns(p)
			if got, want := pathsText(t, store, `SELECT cntrb_login || '|' || `+loginCol+` FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own), first+"|"+first; got != want {
				t.Errorf("the account's row reads cntrb_login|login = %q, want %q", got, want)
			}
			if n := rowsNamed(t, store, first) + rowsNamed(t, store, second); n != 1 {
				t.Errorf("%d rows carry one of the two logins, want the account's one row", n)
			}
			if got, want := historyOf(t, store, own), fmt.Sprintf("%d:%s:%s", p, first, LoginSourceObservation); got != want {
				t.Errorf("the login history is %q, want %q", got, want)
			}
			for _, line := range []string{"contributor rename recovered in batch upsert", "contributor batch sub-statement failed"} {
				if strings.Contains(logs.String(), line) {
					t.Errorf("the batch logged %q: the account was written twice\n%s", line, logs.String())
				}
			}
		})
	}
}

// A login of spaces is a login like any other to the rules: it is stored as
// the forge gave it (as before), and two numbered accounts observed under
// it are two rows, the second with no cntrb_login, neither written onto the
// other.
func TestALoginOfSpacesIsNoSharedIdentity(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	blank := "   "
	cleanup := func() {
		for _, table := range []string{"contributor_login_history", "contributor_identities"} {
			cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.`+table+` WHERE login = $1`, blank)
		}
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_login = $1 OR gh_login = $1 OR gl_username = $1`, blank)
	}
	for _, p := range bothForges {
		for _, w := range observers {
			t.Run(fmt.Sprintf("platform %d, %s", p, w.name), func(t *testing.T) {
				cleanup()
				t.Cleanup(cleanup)
				first, second := smallUserID(), smallUserID()
				removeContributors(t, store, detID(int16(p), first), detID(int16(p), second))
				if got := w.observe(t, store, p, first, blank, ""); got != detID(int16(p), first) {
					t.Fatalf("the first account resolves to %s, want its own row %s", got, detID(int16(p), first))
				}
				before := everythingOf(t, store, detID(int16(p), first))
				if got := w.observe(t, store, p, second, blank, ""); got != detID(int16(p), second) {
					t.Errorf("the second account resolves to %s, want its own row %s", got, detID(int16(p), second))
				}
				mustBeUntouched(t, store, "the first account under the login of spaces", detID(int16(p), first), before)
				if got := pathsText(t, store, `SELECT string_agg(length(cntrb_login)::text, ',' ORDER BY length(cntrb_login) DESC)
					FROM aveloxis_data.contributors WHERE cntrb_id = ANY($1::uuid[])`, []string{detID(int16(p), first), detID(int16(p), second)}); got != "3,0" {
					t.Errorf("the two rows' cntrb_login lengths are %q, want 3,0 (the first holds the login, the second has none)", got)
				}
				if owner := ownerOf(t, store, p, second); owner != detID(int16(p), second) {
					t.Errorf("the second account's identity row belongs to %q, want its own row", owner)
				}
			})
		}
	}
}

// The batch writes a row's login history and its mirror only when the
// forge user's identity row belongs to THAT row. The row at an account's
// derived id whose identity row is on another (soft-deleted) row is
// written as a contributor, and takes neither: the statements on the common
// path ask nothing themselves, so the batch's own check is the rule.
func TestTheBatchWritesNoHistoryAndNoMirrorWhenTheIdentityRowIsElsewhere(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			uid, login := smallUserID(), pathsTag("ident-elsewhere")
			own, dead := detID(int16(p), uid), uuid.New().String()
			seedRow(t, store, own, login, "", 0, nil, nil, "", "")
			t.Cleanup(func() { removeCountRows(store, login) })
			seedRow(t, store, dead, "", "", 1, nil, nil, "", "")
			seedIdentity(t, store, dead, p, uid, login, "")
			deadBefore := everythingOf(t, store, dead)
			traced, sent := tracedStore(t, store)
			for observation := 1; observation <= 2; observation++ {
				sent.take()
				if err := traced.UpsertContributorBatch(ctx, []model.Contributor{withCompany(observedAs(p, uid, login, login, ""), "observed")}); err != nil {
					t.Fatal(err)
				}
				if got, want := strings.Join(sent.take(), ", "), "begin, select, savepoint, insert contributor, release savepoint, savepoint, insert identity, release savepoint, commit"; got != want {
					t.Errorf("observation %d sent\n  %s\nwant (no history statement, no mirror statement)\n  %s", observation, got, want)
				}
			}
			loginCol, numberCol := forgeColumns(p)
			if got := pathsText(t, store, `SELECT COALESCE(cntrb_company, '') || '|' || COALESCE(`+numberCol+`::text, 'NULL') || '|' || COALESCE(`+loginCol+`, '')
				FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own); got != "observed|NULL|" {
				t.Errorf("the row at the derived id reads company|number|login = %q, want observed|NULL| (written as a contributor, its mirror not filled)", got)
			}
			if got := historyOf(t, store, own); got != "" {
				t.Errorf("the row at the derived id has login history %q, want none: the identity row is not its", got)
			}
			if diff := columnsChanged(deadBefore, everythingOf(t, store, dead), "login", "name", "avatar_url", "profile_url", "email"); len(diff) != 0 {
				t.Errorf("the soft-deleted row was written beyond its identity row's own refresh:\n  %s", joinLines(diff))
			}
		})
	}
}

// The address search's link merges the rows of ONE account. A live row that
// shows the linked number in its mirror but is another account's by what
// else it carries (it sits at the derived id of another number) is no
// candidate: it is neither merged with the linked row nor soft-deleted, and
// nothing is written to it.
func TestTheLinkNeverMergesARowThatCarriesAnotherNumberBesideTheLinkedOne(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	gh := int16(model.PlatformGitHub)
	linked, theirs := smallUserID(), smallUserID()
	removeContributors(t, store, detID(gh, linked))
	// The other account's row, by its id; an earlier release left the
	// linked number in its mirror.
	other := detID(gh, theirs)
	seedRow(t, store, other, "", "", 0, linked, nil, "someone", "")
	otherBefore := everythingOf(t, store, other)
	row, login := uuid.New().String(), pathsTag("link-another")
	seedRow(t, store, row, "", login+"@example.org", 0, nil, nil, "", "")
	t.Cleanup(func() { removeCountRows(store, login) })
	if err := store.LinkContributorToGitHubUser(ctx, row, login, linked); err != nil {
		t.Fatalf("the link: %v", err)
	}
	mustBeUntouched(t, store, "the row that carries another number beside the linked one", other, otherBefore)
	if got := pathsText(t, store, `SELECT string_agg(COALESCE(cntrb_deleted, 0)::text, ',' ORDER BY cntrb_id)
		FROM aveloxis_data.contributors WHERE cntrb_id = ANY($1::uuid[])`, []string{other, row}); got != "0,0" {
		t.Errorf("the two rows' cntrb_deleted are %q, want both live: no merge", got)
	}
	if owner := ownerOf(t, store, model.PlatformGitHub, linked); owner != row {
		t.Errorf("the linked account's identity row belongs to %q, want the linked row %s", owner, row)
	}
}

// A user of a second GitLab server is its own account: its number is the
// number of ANOTHER person on server 2, so the batch makes its own row at
// its own derived id (byte 0 its platform_id) and leaves server 2's user of
// that number, its row, mirror and identity, as they were. Until chunk 2's
// storage step such a user derived no id and the batch skipped it
// (summary/77); with the same login and another address, rule 2 keeps the
// two apart.
func TestAUserOfASecondGitLabServerIsItsOwnAccount(t *testing.T) {
	store := openTestStore(t)
	ensureTestPlatform(t, store, secondGitLabServer)
	h := newLoginHolder(t, store, "second-server", model.PlatformGitLab, holderMirrorAndIdentity, "row@example.org")
	before := everythingOf(t, store, h.id)
	own := detID(int16(secondGitLabServer), h.uid)
	removeContributors(t, store, own)
	t.Cleanup(func() { removeContributors(t, store, own) })
	if err := store.UpsertContributorBatch(context.Background(), []model.Contributor{
		observedAs(secondGitLabServer, h.uid, h.login, h.login, "other@example.net")}); err != nil {
		t.Fatal(err)
	}
	if got := ownerOf(t, store, secondGitLabServer, h.uid); got != own {
		t.Errorf("server %d's user %d is on %q, want its own row at its derived id %s", secondGitLabServer, h.uid, got, own)
	}
	if got := ownerOf(t, store, model.PlatformGitLab, h.uid); got != h.id {
		t.Errorf("server 2's user %d moved to %q, want %s", h.uid, got, h.id)
	}
	mustBeUntouched(t, store, "server 2's row of the same number", h.id, before)
	// The mirror rule: gl_username for every GitLab server, gl_id for 2.
	if got := pathsText(t, store, `SELECT COALESCE(gl_username, '') || '|' || COALESCE(gl_id::text, 'null')
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, own); got != h.login+"|null" {
		t.Errorf("server %d's row: gl_username|gl_id = %q, want %q", secondGitLabServer, got, h.login+"|null")
	}
}

// A reference with NO number whose login a soft-deleted row holds: the
// lookup by login finds the holder and says it is not live, the reference
// is not answered from the lookup, and step 3 goes on as before the rules
// (its insert meets the holder on the login and fills it: class B of the
// design, not changed here). What must not happen is the lookup answering
// for a soft-deleted holder as if it were live.
func TestALoginAloneWhoseHolderIsSoftDeletedGoesOnToTheInsert(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, sent := tracedStore(t, store)
	h := newLoginHolder(t, store, "dead-holder", model.PlatformGitHub, holderNoNumber, "")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, h.id)
	sent.take()
	got, err := NewContributorResolver(traced).Resolve(ctx, int16(model.PlatformGitHub), 0, h.login, "A Name", "", "", "", "", "User")
	if err != nil || got != h.id {
		t.Fatalf("resolved to %q, %v; want the holder of the login, %s", got, err, h.id)
	}
	if kinds, want := strings.Join(sent.take(), ", "), "select, begin, insert contributor, commit"; kinds != want {
		t.Errorf("the resolution sent %q, want %q", kinds, want)
	}
	if name := pathsText(t, store, `SELECT COALESCE(cntrb_full_name, '') FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, h.id); name != "A Name" {
		t.Errorf("the holder's name is %q, want the insert's fill, \"A Name\"", name)
	}
}

// The number and the login of a mirror travel together in BOTH mirror
// fills, the lean one of the common path and the rule-carrying one (a row
// adopted by its login, a row the 23505 backstop relabelled): a stored
// login with no number beside it is a login nothing vouched for, and is
// replaced by the login of the account whose number is being filled; a
// login beside an established number is kept.
func TestBothMirrorFillsSetTheLoginWithTheNumber(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	fills := []struct {
		name string
		fill func(context.Context, pgx.Tx, string, model.ContributorIdentity) error
	}{{"under the rules", backfillDenormalizedIdentity}, {"lean", fillProvenMirror}}
	examined := 0
	for _, p := range bothForges {
		loginCol, numberCol := forgeColumns(p)
		for _, f := range fills {
			for _, c := range []struct {
				what       string
				numbered   bool
				wantsLogin string
			}{{"an empty number beside a stored login", false, "observed"}, {"its own number beside a stored login", true, "stored"}} {
				uid, row := smallUserID(), uuid.New().String()
				seedRow(t, store, row, "", "", 0, nil, nil, "", "")
				seedIdentity(t, store, row, p, uid, "observed", "")
				removeContributors(t, store, detID(int16(p), uid))
				var stored any
				if c.numbered {
					stored = uid
				}
				mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET `+loginCol+` = 'stored', `+numberCol+` = $2 WHERE cntrb_id = $1::uuid`, row, stored)
				tx := batchTx(t, store)
				if err := f.fill(ctx, tx, row, model.ContributorIdentity{Platform: p, UserID: uid, Login: "observed"}); err != nil {
					t.Fatal(err)
				}
				if err := tx.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				got := pathsText(t, store, `SELECT `+numberCol+`::text || '|' || `+loginCol+` FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row)
				if want := fmt.Sprintf("%d|%s", uid, c.wantsLogin); got != want {
					t.Errorf("platform %d, the fill %s, %s: number|login = %q, want %q", p, f.name, c.what, got, want)
				}
				examined++
			}
		}
	}
	if examined != 8 {
		t.Fatalf("%d cases examined", examined)
	}
}

// A known home whose mirror is NOT the observed account's: a row at a
// random id that carries the identity rows of two accounts of one forge
// (an earlier release attached the second) and an empty mirror. Each
// account is observed again, under the row's login and under a new one:
// the row is its home and is written as a contributor, and its mirror
// takes neither account's number or login, which the probe says once for
// the batch and the lean mirror fill must not be sent against.
func TestAKnownHomeThatCarriesTwoAccountsOfAForgeTakesNeithersMirror(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			loginCol, numberCol := forgeColumns(p)
			first, second := smallUserID(), smallUserID()
			row, login := uuid.New().String(), pathsTag("two-accounts")
			seedRow(t, store, row, login, "", 0, nil, nil, "", "")
			t.Cleanup(func() { removeCountRows(store, login); removeCountRows(store, login+"-renamed") })
			seedIdentity(t, store, row, p, first, login, "")
			seedIdentity(t, store, row, p, second, login, "")
			removeContributors(t, store, detID(int16(p), first), detID(int16(p), second))
			for _, uid := range []int64{first, second} {
				for _, observed := range []string{login, login + "-renamed"} {
					if err := store.UpsertContributorBatch(ctx, []model.Contributor{withCompany(observedAs(p, uid, observed, observed, ""), "observed")}); err != nil {
						t.Fatal(err)
					}
					got := pathsText(t, store, `SELECT COALESCE(`+numberCol+`::text, 'NULL') || '|' || COALESCE(`+loginCol+`, '') || '|' || COALESCE(cntrb_company, '')
						FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row)
					if got != "NULL||observed" {
						t.Fatalf("account %d observed as %q: the row reads number|login|company = %q, want NULL||observed", uid, observed, got)
					}
				}
			}
			if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = ANY($1::uuid[])`, []string{detID(int16(p), first), detID(int16(p), second)}); n != 0 {
				t.Errorf("%d rows were made at the accounts' derived ids, want none: both live on the one row", n)
			}
		})
	}
}
