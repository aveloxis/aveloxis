// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The rules of the two steps an observation of a contributor may add to
// its write (contributor_observed.go): an address kept as an alias and a
// replaced login kept in the history, each only for a contributor the
// forge's numeric user id names, each at no cost when nothing is new, each
// unable to end the batch or the resolution it rides on.

// observedLogs sends the store's log to a buffer the test reads.
func observedLogs(store *PostgresStore) *bytes.Buffer {
	var buf bytes.Buffer
	store.logger = slog.New(slog.NewTextHandler(&lockedWriter{w: &buf}, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return &buf
}

// notKeptWarnings is the lines of the one WARN the steps report through.
func notKeptWarnings(buf *bytes.Buffer) []string {
	var out []string
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.Contains(line, "level=WARN") && strings.Contains(line, "contributor observation: addresses or replaced logins not kept") {
			out = append(out, line)
		}
	}
	return out
}

// newGitLabFixture is newCountFixture's GitLab twin: one stored GitLab
// contributor (gl_id, gl_username), its identity row and its login in the
// history.
func newGitLabFixture(t *testing.T, store *PostgresStore, what string) countFixture {
	t.Helper()
	ctx := context.Background()
	f := countFixture{login: pathsTag(what), uid: pathsUserID()}
	f.id = PlatformUUID(int(model.PlatformGitLab), f.uid).String()
	f.own = f.login + "-own@example.org"
	t.Cleanup(func() { removeCountRows(store, f.login) })
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, gl_username, gl_id, cntrb_deleted)
		VALUES ($1::uuid, $2, $3, $2, $4, 0)`, f.id, f.login, f.own, f.uid)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, email)
		VALUES ($1::uuid, 2, $2, $3, $4)`, f.id, f.uid, f.login, f.own)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_login_history (cntrb_id, platform_id, login, source)
		VALUES ($1::uuid, 2, $2, 'observation')`, f.id, f.login)
	return f
}

// detID is the deterministic cntrb_id of a forge user, as text: the last
// argument of the alias and replaced-login statements when a test sends
// them alone.
func detID(platform int16, userID int64) string {
	return PlatformUUID(int(platform), userID).String()
}

// obs is the observation of the fixture's forge user with an address.
func (f countFixture) obs(address string) observation {
	return observation{platform: int16(model.PlatformGitHub), userID: f.uid, login: f.login, address: address}
}

// aliasesUnder is every alias row whose address begins with prefix, as
// "address>owner" joined by spaces, in address order.
func aliasesUnder(t *testing.T, store *PostgresStore, prefix string) string {
	t.Helper()
	return pathsText(t, store, `SELECT COALESCE(string_agg(alias_email || '>' || cntrb_id::text, ' ' ORDER BY alias_email), '')
		FROM aveloxis_data.contributors_aliases WHERE LOWER(alias_email) LIKE LOWER($1) || '%'`, prefix)
}

// historyOf is a contributor's login history as "platform:login:source"
// joined by spaces, in login order.
func historyOf(t *testing.T, store *PostgresStore, id string) string {
	t.Helper()
	return pathsText(t, store, `SELECT COALESCE(string_agg(platform_id || ':' || login || ':' || source, ' ' ORDER BY platform_id, login), '')
		FROM aveloxis_data.contributor_login_history WHERE cntrb_id = $1::uuid`, id)
}

// storedEmail is the row's cntrb_email.
func storedEmail(t *testing.T, store *PostgresStore, id string) string {
	t.Helper()
	return pathsText(t, store, `SELECT COALESCE(cntrb_email, '') FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
}

// runAliasStep sends the alias step for a contributor as a batch does: in
// a transaction, in the step's savepoint, under its lock bound.
func runAliasStep(t *testing.T, store *PostgresStore, cntrbID string, o observation) (aliasOutcome, string) {
	t.Helper()
	ctx := context.Background()
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var outcome aliasOutcome
	var holder string
	stepErr, fatal := boundedStepInTx(ctx, tx, func() error {
		var err error
		outcome, holder, err = keepObservedAddress(ctx, tx, cntrbID, o)
		return err
	})
	if stepErr != nil || fatal != nil {
		t.Fatalf("the alias step failed: %v / %v", stepErr, fatal)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return outcome, holder
}

// insertAlias gives a contributor an alias as another writer would have.
func insertAlias(t *testing.T, store *PostgresStore, id, addr string) {
	t.Helper()
	mustExecRetry(context.Background(), t, store, `INSERT INTO aveloxis_data.contributors_aliases (cntrb_id, canonical_email, alias_email, tool_source) VALUES ($1::uuid, $2, $2, 'another-writer')`, id, addr)
}

// An address a forge reports for a contributor it names by number, other
// than the stored one, becomes that contributor's alias, on the batch path
// and on the resolver's; cntrb_email is not replaced; observed again it
// costs nothing and makes no second row.
func TestAnAddressObservedForAKnownForgeUserIsKeptAsItsAlias(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	logs := observedLogs(store)
	traced, sent := tracedStore(t, store)

	t.Run("the batch", func(t *testing.T) {
		f := newCountFixture(t, store, "obs-batch")
		later := f.login + "-later@example.org"
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_canonical = $2 WHERE cntrb_id = $1::uuid`, f.id, f.own)
		sent.take()
		if err := traced.UpsertContributorBatch(ctx, []model.Contributor{f.observed(later)}); err != nil {
			t.Fatal(err)
		}
		// What the new address costs: one step, after the identity rows.
		want := strings.Replace(batchOfOneKnown, ", commit", ", savepoint, lock bound, insert alias, lock bound, release savepoint, commit", 1)
		if got := strings.Join(sent.take(), ", "); got != want {
			t.Errorf("a new address sent\n  %s\nwant\n  %s", got, want)
		}
		if got := pathsText(t, store, `SELECT cntrb_id::text || '|' || canonical_email || '|' || cntrb_active || '|' || tool_source || '|' || data_source
			FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, later); got != f.id+"|"+f.own+"|1|"+observedAddressToolSource+"|"+observedAddressDataSource {
			t.Errorf("the alias row is %q", got)
		}
		if got := storedEmail(t, store, f.id); got != f.own {
			t.Errorf("cntrb_email is %q after another address was observed, want the first one, %q", got, f.own)
		}
		// Again: nothing but what the release before sent, and one row.
		if err := traced.UpsertContributorBatch(ctx, []model.Contributor{f.observed(later)}); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(sent.take(), ", "); got != batchOfOneKnown {
			t.Errorf("the address observed again sent\n  %s\nwant\n  %s", got, batchOfOneKnown)
		}
		if got := aliasesUnder(t, store, f.login); got != later+">"+f.id {
			t.Errorf("aliases: %q, want the one row", got)
		}
	})

	t.Run("the resolver", func(t *testing.T) {
		f := newCountFixture(t, store, "obs-resolve")
		later := f.login + "-later@example.org"
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET node_id = 'N' WHERE cntrb_id = $1::uuid`, f.id)
		sent.take()
		r := NewContributorResolver(traced)
		if got, err := r.Resolve(ctx, 1, f.uid, f.login, "", later, "", "", "N", "User"); err != nil || got != f.id {
			t.Fatalf("Resolve = (%q, %v), want %s", got, err, f.id)
		}
		if got, want := strings.Join(sent.take(), ", "), "select, begin, lock bound, insert alias, commit"; got != want {
			t.Errorf("a new address sent\n  %s\nwant\n  %s", got, want)
		}
		if got := aliasesUnder(t, store, f.login); got != later+">"+f.id {
			t.Errorf("aliases: %q, want the observed address for the contributor", got)
		}
		if got := storedEmail(t, store, f.id); got != f.own {
			t.Errorf("cntrb_email is %q, want the first one", got)
		}
		// The same resolver answers from its cache; a new one reads once.
		if _, err := r.Resolve(ctx, 1, f.uid, f.login, "", later, "", "", "N", "User"); err != nil {
			t.Fatal(err)
		}
		if got := sent.take(); len(got) != 0 {
			t.Errorf("a cached resolution sent %v", got)
		}
		if _, err := NewContributorResolver(traced).Resolve(ctx, 1, f.uid, f.login, "", later, "", "", "N", "User"); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(sent.take(), ", "); got != "select" {
			t.Errorf("the address observed again sent %q, want the one read", got)
		}
	})
	if w := notKeptWarnings(logs); len(w) != 0 {
		t.Errorf("an address that was kept was reported as not kept: %v", w)
	}
}

// The alias statements themselves refuse a contributor that the forge user
// id passed does not name, whatever the caller passes, when the address is
// free and when a soft-deleted contributor holds it (the repair's guard).
// A refused contributor is told of no holder: a soft-deleted contributor
// is never "another contributor that holds the address".
func TestTheAliasStatementsRefuseAContributorTheForgeUserIDDoesNotName(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()

	for _, held := range []bool{false, true} {
		name := "a free address"
		if held {
			name = "an address a soft-deleted contributor holds"
		}
		t.Run(name, func(t *testing.T) {
			known := newCountFixture(t, store, "obs-refuse")
			other := newCountFixture(t, store, "obs-refuse-other")
			gitlab := newGitLabFixture(t, store, "obs-refuse-gl")
			// A row matched by a name: no identity row, no forge id at all.
			nameOnly := pathsTag("obs-refuse-name")
			t.Cleanup(func() { removeCountRows(store, nameOnly) })
			nameID := seedR6Contributor(t, store, nameOnly, nameOnly+"-own@example.org", nil)
			// A row with the mirror column and no identity row (the commit
			// resolver makes these).
			mirror := pathsTag("obs-refuse-mirror")
			t.Cleanup(func() { removeCountRows(store, mirror) })
			mirrorUID := pathsUserID()
			mirrorID := seedR6Contributor(t, store, mirror, mirror+"-own@example.org", mirrorUID)
			// A merge's loser that still has its identity row.
			gone := newCountFixture(t, store, "obs-refuse-gone")
			mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, gone.id)

			addr := known.login + "-new@example.org"
			var dead countFixture
			var aliasRow int64
			if held {
				dead = newCountFixture(t, store, "obs-refuse-dead")
				mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, dead.id)
				insertAlias(t, store, dead.id, addr)
				aliasRow = pathsInt(t, store, `SELECT cntrb_alias_id FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, addr)
			}
			before := aliasesUnder(t, store, known.login)

			gh, gl := int16(model.PlatformGitHub), int16(model.PlatformGitLab)
			for what, c := range map[string]struct {
				cntrbID string
				o       observation
			}{
				"a name-only row, with a forge id that names nobody":          {nameID, observation{platform: gh, userID: pathsUserID(), address: addr}},
				"a name-only row, with another contributor's forge id":        {nameID, observation{platform: gh, userID: known.uid, address: addr}},
				"a name-only row, with no forge id":                           {nameID, observation{address: addr}},
				"a name-only row, with a user id of zero":                     {nameID, observation{platform: gh, userID: 0, address: addr}},
				"a name-only row, with a negative user id":                    {nameID, observation{platform: gh, userID: -1, address: addr}},
				"a known contributor, with another contributor's forge id":    {known.id, observation{platform: gh, userID: other.uid, address: addr}},
				"a known contributor, with its user id under the other forge": {known.id, observation{platform: gl, userID: known.uid, address: addr}},
				"a GitLab contributor, with its user id under GitHub":         {gitlab.id, observation{platform: gh, userID: gitlab.uid, address: addr}},
				"a row with gh_user_id and no identity row":                   {mirrorID, observation{platform: gh, userID: mirrorUID, address: addr}},
				"a soft-deleted contributor, with its own forge id":           {gone.id, gone.obs(addr)},
				"no contributor": {"", known.obs(addr)},
				"a contributor id that is not the forge user's, both existing": {other.id, known.obs(addr)},
			} {
				// The address stays where it is, and its soft-deleted holder
				// is not named as a contributor that holds it.
				if outcome, holder := runAliasStep(t, store, c.cntrbID, c.o); outcome != aliasUnchanged || holder != "" {
					t.Errorf("%s: the step answered (%d, %q), want nothing written and nobody named", what, outcome, holder)
				}
				if got := aliasesUnder(t, store, known.login); got != before {
					t.Fatalf("%s: aliases are now %q, were %q", what, got, before)
				}
			}
			// The statements alone, without the function's own checks.
			for what, args := range map[string][]any{
				"the insert, for a name-only row":                            {nameID, gh, known.uid, addr, "t", "t", detID(gh, known.uid)},
				"the insert, for a name-only row passed as the forge user's": {nameID, gh, known.uid, addr, "t", "t", nameID},
				"the insert, for the mirror-only row":                        {mirrorID, gh, mirrorUID, addr, "t", "t", detID(gh, mirrorUID)},
				"the insert, for a soft-deleted contributor":                 {gone.id, gh, gone.uid, addr, "t", "t", detID(gh, gone.uid)},
				"the insert, for the other forge":                            {known.id, gl, known.uid, addr, "t", "t", detID(gl, known.uid)},
				"the insert, for the other forge and the row's own id":       {known.id, gl, known.uid, addr, "t", "t", known.id},
				"the insert, for no deterministic id":                        {known.id, gh, known.uid, addr, "t", "t", nil},
				"the insert, for another forge user's deterministic id":      {known.id, gh, known.uid, addr, "t", "t", other.id},
				"the insert, for a blank address":                            {known.id, gh, known.uid, "", "t", "t", known.id},
				"the insert, for an address with blanks around it":           {known.id, gh, known.uid, " " + addr + "\t", "t", "t", known.id},
				"the insert, for the stored address in another case":         {known.id, gh, known.uid, strings.ToUpper(known.own), "t", "t", known.id},
			} {
				tag, err := store.pool.Exec(ctx, observedAliasInsertSQL, args...)
				if err != nil || tag.RowsAffected() != 0 {
					t.Errorf("%s wrote %d rows (%v), want none", what, tag.RowsAffected(), err)
				}
			}
			for what, args := range map[string][]any{
				"the repair, for a name-only row":                       {nameID, gh, known.uid, addr, "t", "t", detID(gh, known.uid)},
				"the repair, for the mirror-only row":                   {mirrorID, gh, mirrorUID, addr, "t", "t", detID(gh, mirrorUID)},
				"the repair, for a soft-deleted contributor":            {gone.id, gh, gone.uid, addr, "t", "t", detID(gh, gone.uid)},
				"the repair, for the other forge":                       {known.id, gl, known.uid, addr, "t", "t", detID(gl, known.uid)},
				"the repair, for no deterministic id":                   {known.id, gh, known.uid, addr, "t", "t", nil},
				"the repair, for another forge user's deterministic id": {known.id, gh, known.uid, addr, "t", "t", other.id},
			} {
				tag, err := store.pool.Exec(ctx, observedAliasRepairSQL, args...)
				if err != nil || tag.RowsAffected() != 0 {
					t.Errorf("%s moved %d rows (%v), want none", what, tag.RowsAffected(), err)
				}
			}
			if got := aliasesUnder(t, store, known.login); got != before {
				t.Fatalf("after the statements alone: aliases are %q, were %q", got, before)
			}

			// The contributor the forge id names does get it.
			outcome, _ := runAliasStep(t, store, known.id, known.obs(addr))
			wantOutcome := aliasWritten
			if held {
				wantOutcome = aliasMoved
			}
			if outcome != wantOutcome {
				t.Errorf("the contributor the forge id names: the step answered %d, want %d", outcome, wantOutcome)
			}
			if got := aliasesUnder(t, store, known.login); got != addr+">"+known.id {
				t.Errorf("aliases: %q, want the address for the named contributor", got)
			}
			if held {
				if now := pathsInt(t, store, `SELECT cntrb_alias_id FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, addr); now != aliasRow {
					t.Errorf("the soft-deleted holder's alias row %d is gone and row %d holds the address: it must be the same row, moved", aliasRow, now)
				}
				if src := pathsText(t, store, `SELECT tool_source FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, addr); src != observedAddressToolSource {
					t.Errorf("the moved alias has tool_source %q", src)
				}
			}
		})
	}
}

// Addresses that are never an alias, on every path: none, blanks, the
// stored one in any letter case, a noreply address, an automated sender's,
// and one this contributor already has in another letter case. An address
// with blanks around it is kept trimmed.
func TestAddressesThatAreNeverAnAlias(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	f := newCountFixture(t, store, "obs-never")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET node_id = 'N' WHERE cntrb_id = $1::uuid`, f.id)
	mixed := f.login + "-Mixed@Example.org"
	insertAlias(t, store, f.id, mixed)
	traced, sent := tracedStore(t, store)
	before := aliasesUnder(t, store, f.login)
	aliasCount := func() int64 {
		return pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases WHERE cntrb_id = $1::uuid`, f.id)
	}
	for what, addr := range map[string]string{
		"none":                                    "",
		"a blank":                                 " ",
		"blanks, a tab and a new line":            " \t\n ",
		"the stored one":                          f.own,
		"the stored one in capitals":              strings.ToUpper(f.own),
		"the stored one with blanks around it":    "  " + f.own + " ",
		"a GitHub noreply address":                "12345+" + f.login + "@users.noreply.github.com",
		"a GitHub noreply address in capitals":    strings.ToUpper(f.login) + "@USERS.NOREPLY.GITHUB.COM",
		"a bot's address":                         f.login + "[bot]@example.org",
		"a service's noreply address":             f.login + "-noreply@example.org",
		"a notification relay":                    "jira@apache.org",
		"its own alias in another letter case":    strings.ToLower(mixed),
		"its own alias in capitals, with a blank": strings.ToUpper(mixed) + " ",
	} {
		if err := traced.UpsertContributorBatch(ctx, []model.Contributor{f.observed(addr)}); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if got := strings.Join(sent.take(), ", "); got != batchOfOneKnown {
			t.Errorf("%s, through the batch, sent\n  %s\nwant what the release before sent\n  %s", what, got, batchOfOneKnown)
		}
		if _, err := NewContributorResolver(traced).Resolve(ctx, 1, f.uid, f.login, "", addr, "", "", "N", "User"); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if got := strings.Join(sent.take(), ", "); got != "select" {
			t.Errorf("%s, through the resolver, sent %q, want the one read", what, got)
		}
		if outcome, _ := runAliasStep(t, store, f.id, f.obs(addr)); outcome != aliasUnchanged {
			t.Errorf("%s: the step itself answered %d, want nothing written", what, outcome)
		}
		if got := aliasesUnder(t, store, f.login); got != before || aliasCount() != 1 {
			t.Fatalf("%s: aliases are now %q (%d rows of the contributor), were %q", what, got, aliasCount(), before)
		}
		if got := storedEmail(t, store, f.id); got != f.own {
			t.Fatalf("%s: cntrb_email is now %q", what, got)
		}
	}
	// Blanks around a real address are not part of it.
	padded := f.login + "-padded@example.org"
	if err := traced.UpsertContributorBatch(ctx, []model.Contributor{f.observed("  " + padded + "\n")}); err != nil {
		t.Fatal(err)
	}
	if owner := pathsText(t, store, `SELECT cntrb_id::text FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, padded); owner != f.id {
		t.Errorf("the address observed with blanks around it is the alias of %q, want it kept trimmed for %s", owner, f.id)
	}
	if n := aliasCount(); n != 2 {
		t.Errorf("%d aliases of the contributor, want the two", n)
	}
}

// An address another LIVE contributor holds as an alias stays there:
// nothing is sent, nothing moves, and the batch says so once, with the
// count and the first pair. A resolver, which has no end to report at,
// says so as its count doubles.
func TestAnAddressAnotherLiveContributorHoldsIsLeftAndReportedOnce(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	logs := observedLogs(store)
	holder := newCountFixture(t, store, "obs-left-holder")
	var batch []model.Contributor
	var fixtures []countFixture
	const observers = 3
	for i := 0; i < observers; i++ {
		f := newCountFixture(t, store, fmt.Sprintf("obs-left-%d", i))
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET node_id = 'N' WHERE cntrb_id = $1::uuid`, f.id)
		shared := f.login + "-shared@example.org"
		insertAlias(t, store, holder.id, shared)
		fixtures = append(fixtures, f)
		// In another letter case than the holder's row: the same address.
		batch = append(batch, f.observed(strings.ToUpper(shared)))
	}
	state := func() string {
		var all []string
		for _, f := range fixtures {
			all = append(all, aliasesUnder(t, store, f.login))
		}
		return strings.Join(all, " ")
	}
	before := state()
	if err := store.UpsertContributorBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if got := state(); got != before {
		t.Errorf("aliases after the batch: %q, were %q", got, before)
	}
	w := notKeptWarnings(logs)
	if len(w) != 1 {
		t.Fatalf("%d warnings for a batch with %d such addresses, want one:\n%s", len(w), observers, strings.Join(w, "\n"))
	}
	for _, want := range []string{
		fmt.Sprintf("addresses_left_with_another_contributor=%d", observers),
		"first_left_observed_for=" + fixtures[0].id,
		"first_left_held_by=" + holder.id,
		"steps_skipped_lock_not_free=0", "steps_failed=0",
	} {
		if !strings.Contains(w[0], want) {
			t.Errorf("the warning lacks %q:\n%s", want, w[0])
		}
	}

	// The resolver: three such resolutions on one resolver report at the
	// first and at the second (1, 2, 4, ...), not at each.
	logs.Reset()
	r := NewContributorResolver(store)
	for _, f := range fixtures {
		if got, err := r.Resolve(ctx, 1, f.uid, f.login, "", f.login+"-shared@example.org", "", "", "N", "User"); err != nil || got != f.id {
			t.Fatalf("Resolve = (%q, %v), want %s", got, err, f.id)
		}
	}
	if got := state(); got != before {
		t.Errorf("aliases after the resolutions: %q, were %q", got, before)
	}
	if w := notKeptWarnings(logs); len(w) != 2 || !strings.Contains(w[1], "addresses_left_with_another_contributor=2") {
		t.Errorf("%d warnings for %d resolutions on one resolver, want two (at one and at two):\n%s", len(w), observers, strings.Join(w, "\n"))
	}
}

// An address that is another LIVE contributor's own cntrb_email is held by
// that contributor as surely as by an alias row: it is left and reported,
// by the report (nothing is sent) and by the statements themselves, also
// when a soft-deleted contributor has an alias row for it. Once the other
// contributor is soft-deleted the address is free again.
func TestAnAddressThatIsAnotherLiveContributorsOwnIsLeft(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	logs := observedLogs(store)
	traced, sent := tracedStore(t, store)
	traced.logger = store.logger
	f := newCountFixture(t, store, "obs-own-of-another")
	other := newCountFixture(t, store, "obs-own-holder")
	dead := newCountFixture(t, store, "obs-own-dead")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, dead.id)
	addr := other.own
	args := []any{f.id, int16(model.PlatformGitHub), f.uid, addr, "t", "t", f.id}

	// The insert alone: no alias row holds the address, the other
	// contributor's row does.
	if tag, err := store.pool.Exec(ctx, observedAliasInsertSQL, args...); err != nil || tag.RowsAffected() != 0 {
		t.Errorf("the insert alone wrote %d rows (%v) for an address that is another live contributor's own", tag.RowsAffected(), err)
	}
	// The repair alone, with a soft-deleted contributor's alias row for it.
	insertAlias(t, store, dead.id, addr)
	if tag, err := store.pool.Exec(ctx, observedAliasRepairSQL, args...); err != nil || tag.RowsAffected() != 0 {
		t.Errorf("the repair alone moved %d rows (%v) for an address that is another live contributor's own", tag.RowsAffected(), err)
	}
	if outcome, holder := runAliasStep(t, store, f.id, f.obs(addr)); outcome != aliasLeft || holder != other.id {
		t.Errorf("the step answered (%d, %q), want the address left with the contributor whose own it is, %s", outcome, holder, other.id)
	}
	// The batch: the report says who holds it, and nothing is sent.
	sent.take()
	if err := traced.UpsertContributorBatch(ctx, []model.Contributor{f.observed(strings.ToUpper(addr))}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(sent.take(), ", "); got != batchOfOneKnown {
		t.Errorf("the batch sent\n  %s\nwant what the release before sent\n  %s", got, batchOfOneKnown)
	}
	w := notKeptWarnings(logs)
	if len(w) != 1 || !strings.Contains(w[0], "addresses_left_with_another_contributor=1") || !strings.Contains(w[0], "first_left_held_by="+other.id) {
		t.Errorf("want one warning that names the contributor whose own address it is:\n%s", strings.Join(w, "\n"))
	}
	if got := pathsText(t, store, `SELECT cntrb_id::text FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, addr); got != dead.id {
		t.Errorf("the alias row for the address is now %s's, want it left with %s", got, dead.id)
	}
	// The other contributor merged away: nobody live holds the address,
	// and the soft-deleted holder's alias row moves as any such row does.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, other.id)
	if outcome, _ := runAliasStep(t, store, f.id, f.obs(addr)); outcome != aliasMoved {
		t.Errorf("after the other contributor was soft-deleted the step answered %d, want the alias moved", outcome)
	}
	if got := pathsText(t, store, `SELECT cntrb_id::text FROM aveloxis_data.contributors_aliases WHERE alias_email = $1`, addr); got != f.id {
		t.Errorf("the alias row for the address is %s's, want %s's", got, f.id)
	}
}

// An alias whose holder is a merge's soft-deleted loser goes to the live
// contributor the address is observed for, as the commit resolver's alias
// write has it; the same address in another letter case does not move it,
// and is no problem to report: a soft-deleted row is not another
// contributor that holds the address.
func TestASoftDeletedHoldersAliasMovesToTheContributorItIsObservedFor(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	logs := observedLogs(store)
	f := newCountFixture(t, store, "obs-moved")
	dead := newCountFixture(t, store, "obs-moved-dead")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, dead.id)
	addr, variant := f.login+"-exact@example.org", f.login+"-Variant@example.org"
	insertAlias(t, store, dead.id, addr)
	insertAlias(t, store, dead.id, variant)
	if err := store.UpsertContributorBatch(ctx, []model.Contributor{f.observed(addr)}); err != nil {
		t.Fatal(err)
	}
	if err := store.UpsertContributorBatch(ctx, []model.Contributor{f.observed(strings.ToLower(variant))}); err != nil {
		t.Fatal(err)
	}
	if got, want := aliasesUnder(t, store, f.login), addr+">"+f.id+" "+variant+">"+dead.id; got != want {
		t.Errorf("aliases: %q, want %q (the exact address moved, the other letter case left)", got, want)
	}
	if w := notKeptWarnings(logs); len(w) != 0 {
		t.Errorf("want no warning: the address left in another letter case is held by a soft-deleted row only:\n%s", strings.Join(w, "\n"))
	}
}

// A contributor that an observation links to a forge user by its LOGIN
// (the row was found by its login; the identity row is made by this
// observation) keeps no address of that forge user, from that observation
// or from a later one: the row is not the one at the forge user's
// deterministic id, and a login is no identification. (0.29.284 as first
// built kept the address at the next observation.)
//
// A contributor MADE for a forge user by an observation is at that id: it
// takes the first address as its cntrb_email and keeps a later one.
func TestAContributorALoginLinkedToAForgeUserKeepsNoAddressOfIt(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	login := pathsTag("obs-first")
	t.Cleanup(func() { removeCountRows(store, login) })
	id := seedR6Contributor(t, store, login, login+"-own@example.org", nil)
	uid := pathsUserID()
	addr := login + "-forge@example.org"
	c := model.Contributor{Login: login, Email: addr, Identities: []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: uid, Login: login, Email: addr}}}
	if err := store.UpsertContributorBatch(ctx, []model.Contributor{c}); err != nil {
		t.Fatal(err)
	}
	if got := pathsText(t, store, `SELECT cntrb_id::text FROM aveloxis_data.contributor_identities WHERE platform_id = 1 AND platform_user_id = $1`, uid); got != id {
		t.Fatalf("the identity row belongs to %q, want the row of that login, %s: the fixture is not the case", got, id)
	}
	if got := aliasesUnder(t, store, login); got != "" {
		t.Errorf("aliases after the observation that first linked the row: %q, want none", got)
	}
	if err := store.UpsertContributorBatch(ctx, []model.Contributor{c}); err != nil {
		t.Fatal(err)
	}
	if got := aliasesUnder(t, store, login); got != "" {
		t.Errorf("aliases after the next observation: %q, want none for a row a login match linked", got)
	}

	made := pathsTag("obs-made")
	t.Cleanup(func() { removeCountRows(store, made) })
	madeUID := pathsUserID()
	first, later := made+"-first@example.org", made+"-later@example.org"
	for _, address := range []string{first, later} {
		m := model.Contributor{Login: made, Email: address, Identities: []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: madeUID, Login: made, Email: address}}}
		if err := store.UpsertContributorBatch(ctx, []model.Contributor{m}); err != nil {
			t.Fatal(err)
		}
	}
	madeID := detID(int16(model.PlatformGitHub), madeUID)
	if got := storedEmail(t, store, madeID); got != first {
		t.Fatalf("the row made for the forge user has cntrb_email %q, want the first address at its deterministic id %s", got, madeID)
	}
	if got := aliasesUnder(t, store, made); got != later+">"+madeID {
		t.Errorf("aliases of the row made for the forge user: %q, want its later address", got)
	}
}

// Entries of one batch that share a login are merged in memory, and an
// entry with no forge user id (a git author name) may be one of them. Its
// address is never kept: the address the step takes is the one that came
// with the forge user id.
func TestAnAddressFromANameOnlyEntryOfTheBatchIsNotKept(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	f := newCountFixture(t, store, "obs-merge")
	stranger := f.login + "-a-much-longer-stranger-address@corp.example"
	real := f.login + "-real@example.org"
	nameOnly := model.Contributor{Login: f.login, Email: stranger, FullName: f.login}
	for what, batch := range map[string][]model.Contributor{
		"the name first":   {nameOnly, f.observed("")},
		"the forge first":  {f.observed(""), nameOnly},
		"the name, twice":  {nameOnly, nameOnly},
		"the name, alone":  {nameOnly},
		"the forge, alone": {f.observed("")},
	} {
		if err := store.UpsertContributorBatch(ctx, batch); err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		if got := aliasesUnder(t, store, f.login); got != "" {
			t.Fatalf("%s: aliases %q, want none: the only address came under a name", what, got)
		}
	}
	// With an address of its own beside the stranger's longer one (which
	// the in-memory merge prefers for the row), the forge user's is kept.
	for _, batch := range [][]model.Contributor{{nameOnly, f.observed(real)}, {f.observed(real), nameOnly}} {
		if err := store.UpsertContributorBatch(ctx, batch); err != nil {
			t.Fatal(err)
		}
		if got := aliasesUnder(t, store, f.login); got != real+">"+f.id {
			t.Fatalf("aliases %q, want only the address that came with the forge user id", got)
		}
	}
	if got := storedEmail(t, store, f.id); got != f.own {
		t.Errorf("cntrb_email is %q, want the first one", got)
	}
}

// A login an observation replaces is kept in the history, for the
// contributor the forge user id names, once: the identity row's login the
// batch overwrites, the gh_login a relabel overwrites, and the mirrored
// login that stays behind (gl_username against gl_id).
func TestALoginAnObservationReplacesIsKeptInTheHistory(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	logs := observedLogs(store)
	traced, sent := tracedStore(t, store)
	oneStep := ", savepoint, lock bound, insert history, lock bound, release savepoint, commit"

	t.Run("the identity row's login, written by a writer that records none", func(t *testing.T) {
		f := newCountFixture(t, store, "login-ident")
		// As the contributor resolver leaves it: an identity login that
		// is in no history row. The row's first login stays in gh_login.
		old := f.login + "-unrecorded"
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET login = $2 WHERE cntrb_id = $1::uuid`, f.id, old)
		sent.take()
		if err := traced.UpsertContributorBatch(ctx, []model.Contributor{f.observed(f.own)}); err != nil {
			t.Fatal(err)
		}
		if got, want := strings.Join(sent.take(), ", "), strings.Replace(batchOfOneKnown, ", commit", oneStep, 1); got != want {
			t.Errorf("a replaced login sent\n  %s\nwant\n  %s", got, want)
		}
		want := "1:" + f.login + ":observation 1:" + old + ":" + LoginSourceReplaced
		if got := historyOf(t, store, f.id); got != want {
			t.Errorf("history %q, want %q", got, want)
		}
		if err := traced.UpsertContributorBatch(ctx, []model.Contributor{f.observed(f.own)}); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(sent.take(), ", "); got != batchOfOneKnown {
			t.Errorf("the next observation sent\n  %s\nwant what the release before sent", got)
		}
		if got := historyOf(t, store, f.id); got != want {
			t.Errorf("history after the next observation %q, want %q", got, want)
		}
	})

	t.Run("the gh_login a relabel replaces", func(t *testing.T) {
		f := newCountFixture(t, store, "login-relabel")
		// The commit resolver wrote a second login to gh_login and recorded
		// none; the identity row already has the third. The batch now
		// observes the third: the relabel overwrites the second.
		second, third := f.login+"-second", f.login+"-third"
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET gh_login = $2 WHERE cntrb_id = $1::uuid`, f.id, second)
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET login = $2 WHERE cntrb_id = $1::uuid`, f.id, third)
		c := model.Contributor{Login: third, Identities: []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: f.uid, Login: third}}}
		sent.take()
		if err := traced.UpsertContributorBatch(ctx, []model.Contributor{c}); err != nil {
			t.Fatal(err)
		}
		if got, want := strings.Join(sent.take(), ", "), strings.Replace(batchOfOneRenamed, ", commit", oneStep, 1); got != want {
			t.Errorf("a relabel that replaces an unrecorded login sent\n  %s\nwant\n  %s", got, want)
		}
		if got := pathsText(t, store, `SELECT cntrb_login || '|' || gh_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, f.id); got != f.login+"|"+third {
			t.Errorf("the row is %q, want its first login kept and gh_login the third", got)
		}
		want := "1:" + f.login + ":observation 1:" + second + ":" + LoginSourceReplaced + " 1:" + third + ":" + LoginSourceRenameRecovery
		if got := historyOf(t, store, f.id); got != want {
			t.Errorf("history %q, want %q", got, want)
		}
		if err := traced.UpsertContributorBatch(ctx, []model.Contributor{c}); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(sent.take(), ", "); got != batchOfOneRenamed {
			t.Errorf("the next observation sent\n  %s\nwant what the release before sent", got)
		}
	})

	t.Run("the collision arm of a rename the batch did not foresee", func(t *testing.T) {
		f := newCountFixture(t, store, "login-collide")
		old := f.login + "-unrecorded"
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET gh_login = $2 WHERE cntrb_id = $1::uuid`, f.id, old)
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET login = $2 WHERE cntrb_id = $1::uuid`, f.id, old)
		renamed := f.login + "-renamed"
		idents := []model.ContributorIdentity{{Platform: model.PlatformGitHub, UserID: f.uid, Login: renamed}}
		contrib := &model.Contributor{Login: renamed}
		tx, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(ctx) }()
		var got captured
		var tally observedTally
		sp := 0
		// No pre-probe answer (nil): the INSERT collides on the primary key
		// and the relabel runs from the recovery arm.
		if err := store.upsertOneContributor(ctx, tx, renamed, contrib, idents, nil, got.add, &sp, observationOf(contrib, idents), &tally); err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if tally.loginsKept != 1 || tally.problems() != 0 {
			t.Errorf("the tally is %+v, want one login kept and nothing else", tally)
		}
		want := "1:" + f.login + ":observation 1:" + renamed + ":" + LoginSourceRenameRecovery + " 1:" + old + ":" + LoginSourceReplaced
		if got := historyOf(t, store, f.id); got != want {
			t.Errorf("history %q, want %q", got, want)
		}
	})

	t.Run("GitLab: gl_username against gl_id", func(t *testing.T) {
		f := newGitLabFixture(t, store, "login-gitlab")
		// gl_username is filled once and stays; the identity row follows
		// the forge. A login the mirror holds and the history lacks is
		// kept when the forge user is observed under another.
		stale, now := f.login+"-stale", f.login+"-now"
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET gl_username = $2 WHERE cntrb_id = $1::uuid`, f.id, stale)
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET login = $2 WHERE cntrb_id = $1::uuid`, f.id, now)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_login_history (cntrb_id, platform_id, login, source) VALUES ($1::uuid, 2, $2, 'observation')`, f.id, now)
		// A GitHub contributor with the SAME number as this GitLab user id,
		// observed under another login: the GitLab mirror is not its login.
		gh := countFixture{login: pathsTag("login-gitlab-gh"), uid: f.uid}
		gh.id = PlatformUUID(int(model.PlatformGitHub), gh.uid).String()
		t.Cleanup(func() { removeCountRows(store, gh.login) })
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_login, gh_user_id, gl_username, gl_id, cntrb_deleted) VALUES ($1::uuid, $2, $2, $3, $4, $3, 0)`, gh.id, gh.login, gh.uid, gh.login+"-gl-mirror")
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, 1, $2, $3)`, gh.id, gh.uid, gh.login)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_login_history (cntrb_id, platform_id, login, source) VALUES ($1::uuid, 1, $2, 'observation')`, gh.id, gh.login)

		// The stored login (f.login) is the row's first; the GitLab batch
		// observes the forge's current one.
		c := model.Contributor{Login: f.login, Identities: []model.ContributorIdentity{{Platform: model.PlatformGitLab, UserID: f.uid, Login: now}}}
		if err := store.UpsertContributorBatch(ctx, []model.Contributor{c, gh.observed("")}); err != nil {
			t.Fatal(err)
		}
		want := "2:" + f.login + ":observation 2:" + now + ":observation 2:" + stale + ":" + LoginSourceReplaced
		if got := historyOf(t, store, f.id); got != want {
			t.Errorf("history %q, want %q", got, want)
		}
		if got := pathsText(t, store, `SELECT gl_username FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, f.id); got != stale {
			t.Errorf("gl_username is %q: this change does not write it", got)
		}
		if got, want := historyOf(t, store, gh.id), "1:"+gh.login+":observation"; got != want {
			t.Errorf("the GitHub contributor with the same number: history %q, want %q", got, want)
		}
		sent.take()
		if err := traced.UpsertContributorBatch(ctx, []model.Contributor{c}); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(sent.take(), ", "); got != batchOfOneKnown {
			t.Errorf("the next observation sent\n  %s\nwant what the release before sent", got)
		}
	})

	t.Run("the rename by GitHub user id", func(t *testing.T) {
		f := newCountFixture(t, store, "login-breadth")
		old := f.login + "-unrecorded"
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET gh_login = $2 WHERE cntrb_id = $1::uuid`, f.id, old)
		next := f.login + "-next"
		sent.take()
		if err := traced.RenameContributorGhLogin(ctx, f.id, next, f.uid); err != nil {
			t.Fatal(err)
		}
		if got, want := strings.Join(sent.take(), ", "), "begin, select, select, savepoint, lock bound, insert history, lock bound, release savepoint, select, update contributor, insert identity, insert history, commit"; got != want {
			t.Errorf("a rename that replaces an unrecorded login sent\n  %s\nwant\n  %s", got, want)
		}
		want := "1:" + f.login + ":observation 1:" + next + ":" + LoginSourceRenameBreadth + " 1:" + old + ":" + LoginSourceReplaced
		if got := historyOf(t, store, f.id); got != want {
			t.Errorf("history %q, want %q", got, want)
		}
	})

	if w := notKeptWarnings(logs); len(w) != 0 {
		t.Errorf("replaced logins that were kept were reported as not kept: %v", w)
	}
}

// The replaced-login statement takes its contributor from the identity row
// of the forge user id and from nothing else: no identity row, no history
// row, whatever logins the caller passes; and none for a soft-deleted
// contributor, a blank login, or the login just observed.
func TestTheReplacedLoginStatementRefusesWhatTheForgeUserIDDoesNotName(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	f := newCountFixture(t, store, "login-refuse")
	gone := newCountFixture(t, store, "login-refuse-gone")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, gone.id)
	nameOnly := pathsTag("login-refuse-name")
	t.Cleanup(func() { removeCountRows(store, nameOnly) })
	nameID := seedR6Contributor(t, store, nameOnly, "", pathsUserID())
	total := func() int64 {
		return pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributor_login_history WHERE cntrb_id = ANY($1::uuid[])`, []string{f.id, gone.id, nameID})
	}
	before := total()
	gh, gl := int16(model.PlatformGitHub), int16(model.PlatformGitLab)
	for what, c := range map[string]struct {
		o      observation
		logins []string
	}{
		"a forge id that names nobody":            {observation{platform: gh, userID: pathsUserID(), login: "x"}, []string{"was"}},
		"no forge id":                             {observation{login: "x"}, []string{"was"}},
		"a user id of zero":                       {observation{platform: gh, userID: 0, login: "x"}, []string{"was"}},
		"the user id under the other forge":       {observation{platform: gl, userID: f.uid, login: "x"}, []string{"was"}},
		"a soft-deleted contributor's forge id":   {observation{platform: gh, userID: gone.uid, login: "x"}, []string{"was"}},
		"no logins":                               {f.obs(""), nil},
		"a blank login and the one just observed": {f.obs(""), []string{"", "  ", f.login}},
	} {
		tx, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		n, err := keepReplacedLogins(ctx, tx, c.o, c.logins)
		if err != nil || n != 0 {
			t.Errorf("%s: wrote %d rows (%v), want none", what, n, err)
		}
		if err := tx.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		if got := total(); got != before {
			t.Fatalf("%s: %d history rows, were %d", what, got, before)
		}
	}
	// The statement alone, for the forge ids the function would not send.
	for what, args := range map[string][]any{
		"a user id of zero":                     {gh, int64(0), "x", []string{"was"}, LoginSourceReplaced, ToolVersion, detID(gh, 0)},
		"a soft-deleted contributor":            {gh, gone.uid, "x", []string{"was"}, LoginSourceReplaced, ToolVersion, gone.id},
		"the user id under the other forge":     {gl, f.uid, "x", []string{"was"}, LoginSourceReplaced, ToolVersion, detID(gl, f.uid)},
		"no deterministic id":                   {gh, f.uid, "x", []string{"was"}, LoginSourceReplaced, ToolVersion, nil},
		"another forge user's deterministic id": {gh, f.uid, "x", []string{"was"}, LoginSourceReplaced, ToolVersion, gone.id},
		"the other forge and this row's own id": {gl, f.uid, "x", []string{"was"}, LoginSourceReplaced, ToolVersion, f.id},
	} {
		tag, err := store.pool.Exec(ctx, replacedLoginsInsertSQL, args...)
		if err != nil || tag.RowsAffected() != 0 {
			t.Errorf("the statement alone, %s: wrote %d rows (%v), want none", what, tag.RowsAffected(), err)
		}
	}
	// The forge user it does name: one row a login, and a login already
	// recorded keeps its row as it is.
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	n, err := keepReplacedLogins(ctx, tx, f.obs(""), []string{"was", "was", f.login + "-earlier"})
	if err != nil || n != 2 {
		t.Errorf("wrote %d rows (%v), want one for each of the two logins", n, err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	want := "1:was:" + LoginSourceReplaced + " 1:" + f.login + ":observation 1:" + f.login + "-earlier:" + LoginSourceReplaced
	if got := historyOf(t, store, f.id); got != want {
		t.Errorf("history %q, want %q", got, want)
	}
}

// lockTimeoutOf reads lock_timeout as the session (or transaction) has it.
func lockTimeoutOf(t *testing.T, q pgSession) string {
	t.Helper()
	var v string
	if err := q.QueryRow(context.Background(), `SELECT current_setting('lock_timeout')`).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// stepSavepointGone: the step's savepoint is not defined any more.
func stepSavepointGone(t *testing.T, tx pgx.Tx) {
	t.Helper()
	ctx := context.Background()
	if _, err := tx.Exec(ctx, `SAVEPOINT zz_probe`); err != nil {
		t.Fatal(err)
	}
	_, err := tx.Exec(ctx, observedStepSavepointRollbackSQL)
	var pgErr *pgconn.PgError
	gone := errors.As(err, &pgErr) && pgErr.Code == "3B001"
	if _, err := tx.Exec(ctx, `ROLLBACK TO SAVEPOINT zz_probe`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `RELEASE SAVEPOINT zz_probe`); err != nil {
		t.Fatal(err)
	}
	if !gone {
		t.Errorf("the step's savepoint is still defined after the step (rolling back to it gave %v)", err)
	}
}

// The lock bound of a step: inside it, lock_timeout is the server's own
// deadlock_timeout, or the transaction's own lock_timeout when that is
// positive and shorter (the bound never lengthens one); after it, on both
// exits, lock_timeout is what it was before, in the transaction and in the
// session, and the savepoint is gone.
func TestAStepWaitsNoLongerThanTheServersDeadlockTimeoutAndPutsLockTimeoutBack(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, _ := tracedStore(t, store) // one connection: the session is the same before and after
	deadlock := pathsText(t, traced, `SELECT current_setting('deadlock_timeout')`)
	session := lockTimeoutOf(t, traced.pool)
	if session == deadlock {
		t.Fatalf("the session's lock_timeout is already the deadlock_timeout (%s): this test could not tell a restore from none", deadlock)
	}

	for _, local := range []string{"", "250ms"} {
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("in a transaction, lock_timeout %q before, the step fails: %v", local, fail), func(t *testing.T) {
				tx, err := traced.pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = tx.Rollback(ctx) }()
				before := session
				if local != "" {
					if _, err := tx.Exec(ctx, `SELECT set_config('lock_timeout', $1, true)`, local); err != nil {
						t.Fatal(err)
					}
					before = local
				}
				// The smaller of a positive lock_timeout and the server's
				// deadlock_timeout, read here and not assumed.
				wantInside := deadlock
				if had := settingMillis(t, tx, "lock_timeout"); had > 0 && had < settingMillis(t, tx, "deadlock_timeout") {
					wantInside = before
				}
				var inside string
				stepErr, fatal := boundedStepInTx(ctx, tx, func() error {
					inside = lockTimeoutOf(t, tx)
					if fail {
						_, err := tx.Exec(ctx, `SELECT 1 / (SELECT 0)`)
						return err
					}
					return nil
				})
				if fatal != nil {
					t.Fatalf("the step's savepoint statements failed: %v", fatal)
				}
				if (stepErr != nil) != fail {
					t.Fatalf("the step's own error is %v; it fails: %v", stepErr, fail)
				}
				if inside != wantInside {
					t.Errorf("inside the step lock_timeout is %s, want %s (it was %s before; the server's deadlock_timeout is %s)", inside, wantInside, before, deadlock)
				}
				if got := lockTimeoutOf(t, tx); got != before {
					t.Errorf("after the step lock_timeout is %s in the transaction, want what it was, %s", got, before)
				}
				txAlive(t, tx)
				stepSavepointGone(t, tx)
				if err := tx.Commit(ctx); err != nil {
					t.Fatalf("the transaction did not commit after the step: %v", err)
				}
				if got := lockTimeoutOf(t, traced.pool); got != session {
					t.Errorf("after the transaction the session's lock_timeout is %s, want %s", got, session)
				}
			})
		}
	}

	t.Run("in a transaction of its own", func(t *testing.T) {
		var inside string
		if err := traced.boundedStepOnPool(ctx, func(tx pgx.Tx) error {
			inside = lockTimeoutOf(t, tx)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if inside != deadlock {
			t.Errorf("inside the step lock_timeout is %s, want %s", inside, deadlock)
		}
		if got := lockTimeoutOf(t, traced.pool); got != session {
			t.Errorf("after the step the session's lock_timeout is %s, want %s", got, session)
		}
		// A step that fails returns its error, commits nothing, and leaves
		// the session as it was.
		f := newCountFixture(t, store, "bound-own")
		addr := f.login + "-rolled-back@example.org"
		boom := errors.New("the step's own failure")
		err := traced.boundedStepOnPool(ctx, func(tx pgx.Tx) error {
			if _, _, err := keepObservedAddress(ctx, tx, f.id, f.obs(addr)); err != nil {
				return err
			}
			return boom
		})
		if !errors.Is(err, boom) {
			t.Errorf("the step's failure came back as %v", err)
		}
		if got := aliasesUnder(t, store, f.login); got != "" {
			t.Errorf("a failed step left %q", got)
		}
		if got := lockTimeoutOf(t, traced.pool); got != session {
			t.Errorf("after the failed step the session's lock_timeout is %s, want %s", got, session)
		}
	})
}

// A step's failure is filed by its SQLSTATE: 55P03 is a skip, a shutdown
// is nothing, everything else (a deadlock among them) is a failure. Never
// by the message.
func TestAStepsFailureIsFiledByItsSQLSTATE(t *testing.T) {
	var tally observedTally
	tally.noteStepError(stepAlias, nil)
	tally.noteStepError(stepAlias, context.Canceled)
	tally.noteStepError(stepAlias, fmt.Errorf("wrapped: %w", context.Canceled))
	if tally.problems() != 0 {
		t.Fatalf("no failure and a shutdown were filed: %+v", tally)
	}
	tally.noteStepError(stepAlias, fmt.Errorf("wrapped: %w", &pgconn.PgError{Code: "55P03", Message: "anything"}))
	if tally.lockSkips != 1 || tally.failures != 0 {
		t.Errorf("a lock that was not free in time: %+v, want one skip", tally)
	}
	deadlock := &pgconn.PgError{Code: "40P01", Message: "canceling statement due to lock timeout"}
	tally.noteStepError(stepLogin, deadlock)
	tally.noteStepError(stepAlias, errors.New("canceling statement due to lock timeout"))
	if tally.lockSkips != 1 || tally.failures != 2 || tally.firstFailure != error(deadlock) || tally.failedStep != stepLogin {
		t.Errorf("a deadlock and an error that only reads like a lock timeout: %+v, want two failures, the first one kept", tally)
	}
}
