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
)

// The cost shape of the contributor writers ("The lean guards",
// forge_user.go). The login rules are SQL that reads a row's identity rows
// and compares addresses; carried by the statements of the common paths
// they cost every observed contributor their planning and their execution,
// which a count of statements cannot see (a review measured a batch of
// 1,000 known contributors at 2.6 to 3.3 s against 0.29 s). So the common
// paths send the statements of the release before the rules, each with at
// most a plain guard on the row it writes, and the rules are asked once a
// batch (the home probe) or only when a login finds a row that is not the
// account's home. These tests hold the TEXTS to that, and prove with two
// sessions that a probe gone stale cannot make a lean statement write a
// row, or a mirror, of another account.

// takeTexts returns the statements recorded so far, each with its white
// space collapsed, and forgets them.
func (s *sentTracer) takeTexts() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	texts := make([]string, len(s.sql))
	for i, q := range s.sql {
		texts[i] = oneLine(q)
	}
	s.sql = nil
	return texts
}

// oneLine is a statement with its white space collapsed.
func oneLine(sql string) string { return strings.Join(strings.Fields(sql), " ") }

// ruleFragments is the rules of forge_user.go, by the text a statement that
// carries one contains.
var ruleFragments = map[string]string{
	"forgeNumbersOfRowSQL":            forgeNumbersOfRowSQL,
	"carriesAnotherUserOfTheForgeSQL": carriesAnotherUserOfTheForgeSQL,
	"mirrorIsOfObservedForgeUserSQL":  mirrorIsOfObservedForgeUserSQL,
	"ownsObservedForgeUserSQL":        ownsObservedForgeUserSQL,
	"liveOwnerOfObservedForgeUserSQL": liveOwnerOfObservedForgeUserSQL,
	"ownerOfObservedForgeUserSQL":     ownerOfObservedForgeUserSQL,
	"isAMailboxSQL":                   isAMailboxSQL,
	"adoptableByLoginSQL":             adoptableByLoginSQL,
	"takesObservationSQL":             takesObservationSQL,
	"accountHasNoRowElsewhereSQL":     accountHasNoRowElsewhereSQL,
}

// rulesIn names the rule fragments a statement carries.
func rulesIn(statement string) []string {
	var found []string
	for name, fragment := range ruleFragments {
		if strings.Contains(statement, oneLine(fragment)) {
			found = append(found, name)
		}
	}
	return found
}

// loginLookupWithoutItsIndexCondition finds a lookup by cntrb_login that
// does not name the condition of the partial index on it. The server keeps
// no reusable plan for such a statement and plans it at every execution.
var (
	loginLookup            = regexp.MustCompile(`cntrb_login = \$\d+`)
	loginLookupWithItsCond = regexp.MustCompile(`cntrb_login = \$\d+ AND (\w+\.)?cntrb_login <> ''`)
)

// The lean INSERT of the batch, by the parts that make it lean: the row
// comes from VALUES (the rule-carrying one SELECTs it under the rules), and
// the conflict arm is guarded by the home the probe found.
const (
	leanInsertValues = "VALUES (COALESCE($1::uuid, gen_random_uuid()), $2,$3,$4,$5,$6,$7,$8,'aveloxis',$9,'GitHub API') ON CONFLICT (cntrb_login) WHERE cntrb_login != '' DO UPDATE SET"
	leanInsertGuard  = "WHERE $11::bigint IS NULL OR (contributors.cntrb_id = $18::uuid AND (contributors.cntrb_id = $1::uuid OR COALESCE(contributors.cntrb_deleted, 0) = 0)) RETURNING cntrb_id, (xmax = 0),"
	leanLoginLookup  = "SELECT cntrb_id::text, COALESCE(cntrb_deleted, 0) = 0 FROM aveloxis_data.contributors WHERE cntrb_login = $1 AND cntrb_login <> ''"
)

func TestTheCommonPathsSendOnlyTheLeanStatements(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, sent := tracedStore(t, store)

	// examine checks every statement a common path sent: none carries a
	// rule but the one home probe, every lookup by login names its index's
	// condition, and the statements that have a lean text ARE that text.
	examined := 0
	var leanInsert string // the batch's lean INSERT, as sent
	examine := func(t *testing.T, path string, probes int, mustSend ...string) {
		t.Helper()
		texts := sent.takeTexts()
		gotProbes := 0
		for _, q := range texts {
			examined++
			if strings.Contains(q, leanInsertGuard) {
				leanInsert = q
			}
			kind := sentKind(q)
			if q == oneLine(knownHomesSQL) {
				gotProbes++
				continue
			}
			if rules := rulesIn(q); len(rules) != 0 {
				t.Errorf("%s: a statement of the common path carries the rules %v (they belong in the home probe, once a batch, or on the rare path):\n  %s", path, rules, q)
			}
			if loginLookup.MatchString(q) && !loginLookupWithItsCond.MatchString(q) {
				t.Errorf("%s: a lookup by cntrb_login does not name the partial index's condition (AND cntrb_login <> ''), so the server plans it at every execution:\n  %s", path, q)
			}
			switch kind {
			case "insert history":
				if q != oneLine(recordOwnLoginObservationSQL) {
					t.Errorf("%s: the login history statement is not the lean one (recordOwnLoginObservationSQL):\n  %s", path, q)
				}
			case "update contributor":
				if q != oneLine(gitHubProvenMirrorFillSQL) && q != oneLine(gitLabProvenMirrorFillSQL) &&
					q != oneLine(upsertFullOwnRowSQL) && !strings.Contains(q, "FROM aveloxis_data.contributor_identities ci") {
					t.Errorf("%s: an UPDATE of contributors is none of the lean ones (the two proven mirror fills, the commit resolver's own-row write, its column backfill):\n  %s", path, q)
				}
			case "insert contributor":
				if strings.Contains(q, "ON CONFLICT (cntrb_login)") && strings.Contains(q, "WITH obs AS") &&
					!(strings.Contains(q, leanInsertValues) && strings.Contains(q, leanInsertGuard)) {
					t.Errorf("%s: the batch INSERT is not the lean one (VALUES, and the conflict arm guarded by the probe's home):\n  %s", path, q)
				}
			}
		}
		if gotProbes != probes {
			t.Errorf("%s: the home probe (knownHomesSQL) was sent %d times, want %d", path, gotProbes, probes)
		}
		for _, want := range mustSend {
			found := false
			for _, q := range texts {
				found = found || q == oneLine(want) || strings.Contains(q, want)
			}
			if !found {
				t.Errorf("%s did not send\n  %s\nit sent\n  %s", path, oneLine(want), strings.Join(texts, "\n  "))
			}
		}
	}
	batch := func(t *testing.T, cs ...model.Contributor) {
		t.Helper()
		sent.take()
		if err := traced.UpsertContributorBatch(ctx, cs); err != nil {
			t.Fatal(err)
		}
	}

	gh := newCountFixture(t, store, "lean-gh")
	batch(t, gh.observed(gh.own))
	examine(t, "batch: a known GitHub contributor", 1, leanInsertValues, leanInsertGuard, recordOwnLoginObservationSQL, gitHubProvenMirrorFillSQL)

	gl := newLoginHolder(t, store, "lean-gl", model.PlatformGitLab, holderMirrorAndIdentity, "")
	batch(t, observedAs(model.PlatformGitLab, gl.uid, gl.login, gl.login, ""))
	examine(t, "batch: a known GitLab contributor", 1, leanInsertValues, leanInsertGuard, recordOwnLoginObservationSQL, gitLabProvenMirrorFillSQL)

	batch(t, gh.observed(gh.own), observedAs(model.PlatformGitLab, gl.uid, gl.login, gl.login, ""),
		model.Contributor{Login: gh.login + "-a-name-alone", FullName: "A Name"})
	examine(t, "batch: two known contributors and a login alone", 1, gitHubProvenMirrorFillSQL, gitLabProvenMirrorFillSQL)
	t.Cleanup(func() { removeCountRows(store, gh.login+"-a-name-alone") })

	batch(t, model.Contributor{Login: gh.login, FullName: "A Name"})
	examine(t, "batch: a login alone", 0, leanInsertValues, leanInsertGuard)

	for _, p := range bothForges {
		login, uid := pathsTag("lean-new"), smallUserID()
		removeContributors(t, store, detID(int16(p), uid))
		t.Cleanup(func() { removeCountRows(store, login) })
		batch(t, observedAs(p, uid, login, login, ""))
		examine(t, fmt.Sprintf("batch: a new forge user of platform %d, login free", p), 1, leanInsertValues, recordOwnLoginObservationSQL)
		mustBeAt := detID(int16(p), uid)
		if owner := ownerOf(t, store, p, uid); owner != mustBeAt {
			t.Fatalf("platform %d: the new forge user's identity row is on %q, want its own row %s: the fixture is not the case", p, owner, mustBeAt)
		}
	}

	resolve := func(t *testing.T, platform int16, uid int64, login string) {
		t.Helper()
		sent.take()
		if _, err := NewContributorResolver(traced).Resolve(ctx, platform, uid, login, "", "", "", "", "N", "User"); err != nil {
			t.Fatal(err)
		}
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET node_id = 'N', user_type = 'User' WHERE cntrb_id = $1::uuid`, gh.id)
	resolve(t, 1, gh.uid, gh.login)
	examine(t, "resolver: a known forge user", 0)
	resolve(t, 1, 0, gh.login)
	examine(t, "resolver: a login alone, held", 0, leanLoginLookup)
	nobody := pathsTag("lean-nobody")
	t.Cleanup(func() { removeCountRows(store, nobody) })
	resolve(t, 1, 0, nobody)
	examine(t, "resolver: a login alone, nobody holds it", 0, leanLoginLookup)
	fresh, freshUID := pathsTag("lean-fresh"), smallUserID()
	removeContributors(t, store, detID(1, freshUID))
	t.Cleanup(func() { removeCountRows(store, fresh) })
	resolve(t, 1, freshUID, fresh)
	examine(t, "resolver: a new forge user, login free", 0, leanLoginLookup)

	sent.take()
	if _, _, err := traced.UpsertContributorFull(ctx, gh.id, gh.login, gh.uid, ""); err != nil {
		t.Fatal(err)
	}
	examine(t, "commit resolver: the row exists at the derived id", 0, upsertFullHomeSQL, upsertFullOwnRowSQL)
	sent.take()
	if _, _, err := traced.UpsertContributorFull(ctx, gh.id, gh.login, 0, ""); err != nil {
		t.Fatal(err)
	}
	examine(t, "commit resolver: a login alone", 0, upsertFullHomeSQL, upsertFullOwnRowSQL)

	account, accountUID := pathsTag("lean-full-new"), smallUserID()
	removeContributors(t, store, detID(1, accountUID))
	t.Cleanup(func() { removeCountRows(store, account) })
	sent.take()
	if created, _, err := traced.UpsertContributorFull(ctx, detID(1, accountUID), account, accountUID, ""); err != nil || !created {
		t.Fatalf("the commit resolver's new account: created %v, %v", created, err)
	}
	examine(t, "commit resolver: a new account, login free", 0, upsertFullHomeSQL,
		"SELECT cntrb_id FROM aveloxis_data.contributors WHERE cntrb_login = $1 AND cntrb_login <> ''")

	srctest.MinCount(t, "statements of the common paths examined", examined, 60)

	// The detector sees a rule when one is sent: the rare path (a login
	// another account holds) carries them.
	holder := newLoginHolder(t, store, "lean-rare", model.PlatformGitHub, holderMirrorAndIdentity, "")
	newcomer := smallUserID()
	removeContributors(t, store, detID(1, newcomer))
	batch(t, observedAs(model.PlatformGitHub, newcomer, holder.login, holder.login, ""))
	withRules := 0
	var ruledInsert string
	for _, q := range sent.takeTexts() {
		if q != oneLine(knownHomesSQL) && len(rulesIn(q)) != 0 {
			withRules++
			if strings.Contains(q, "ON CONFLICT (cntrb_login)") {
				ruledInsert = q
			}
		}
	}
	if withRules == 0 {
		t.Fatal("the collision path sent no statement that carries a rule: this test no longer sees the rules in a statement's text")
	}
	// The two INSERTs differ in who may be written, and in nothing they
	// write or report: one SET list, one RETURNING list.
	part := func(q, from, to string) string {
		a := strings.Index(q, from)
		if a < 0 {
			return "(no " + from + ")"
		}
		b := strings.Index(q[a:], to)
		if b < 0 {
			return q[a:]
		}
		return q[a : a+b]
	}
	if lean, ruled := part(leanInsert, "DO UPDATE SET", " WHERE "), part(ruledInsert, "DO UPDATE SET", " WHERE "); lean != ruled || !strings.Contains(lean, "tool_version = EXCLUDED.tool_version") {
		t.Errorf("the lean and the rule-carrying INSERT have different SET lists:\n  %s\n  %s", lean, ruled)
	}
	if lean, ruled := part(leanInsert, "RETURNING", "\x00"), part(ruledInsert, "RETURNING", "\x00"); lean != ruled || len(lean) < 100 {
		t.Errorf("the lean and the rule-carrying INSERT report different things:\n  %s\n  %s", lean, ruled)
	}
}

// The home probe answers each entry of the batch by itself: a nested loop
// over the entries, whatever the batch size, the per-entry subquery kept
// from being flattened into a join of the whole batch with the table (the
// first form of the probe was planned as a hash join over a sequential scan
// of all contributors: 27,761 buffers for 1,000 entries on a table of
// 200,000). What each entry then costs depends on the table (on the
// measured one: index probes only); a test database is too small for its
// plan to say, so this test holds the shape and the cost probe of the
// review holds the rest.
func TestTheHomeProbeAnswersEachEntryByItselfAtAnyBatchSize(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, keeps := range []string{"CROSS JOIN LATERAL (", "OFFSET 0", "lh.cntrb_login = e.login AND lh.cntrb_login <> ''"} {
		if strings.Count(knownHomesSQL, keeps) != 1 {
			t.Errorf("knownHomesSQL has %q %d times, want once", keeps, strings.Count(knownHomesSQL, keeps))
		}
	}
	for _, size := range []int{1, 100, 1000, 5000} {
		ids, logins := make([]string, size), make([]string, size)
		platforms, users := make([]int16, size), make([]int64, size)
		for i := range ids {
			p := bothForges[i%len(bothForges)]
			users[i], platforms[i] = int64(700_000_000+i), int16(p)
			ids[i], logins[i] = detID(int16(p), users[i]), fmt.Sprintf("plan-probe-%d", i)
		}
		rows, err := store.pool.Query(ctx, `EXPLAIN (COSTS OFF) `+knownHomesSQL, ids, platforms, users, logins,
			int16(model.PlatformGitHub), int16(model.PlatformGitLab))
		if err != nil {
			t.Fatal(err)
		}
		var plan []string
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			plan = append(plan, line)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		if len(plan) < 2 || strings.TrimSpace(plan[0]) != "Nested Loop" || strings.TrimSpace(plan[1]) != "->  Function Scan on e" {
			t.Errorf("%d entries: the probe is not planned as a nested loop over its entries:\n%s", size, strings.Join(plan, "\n"))
		}
	}
}

// staleProbeRow is a live row at a random id that holds a fresh login and
// that the identity row of a forge user of p points at, with an empty
// mirror: the home the batch's probe finds for that forge user, with a
// mirror that is the forge user's to write.
func staleProbeRow(t *testing.T, store *PostgresStore, what string, p model.Platform) loginHolder {
	t.Helper()
	h := loginHolder{id: uuid.New().String(), login: pathsTag(what), platform: p, uid: smallUserID()}
	seedRow(t, store, h.id, h.login, "", 0, nil, nil, "", "")
	t.Cleanup(func() { removeCountRows(store, h.login) })
	removeContributors(t, store, detID(int16(p), h.uid))
	seedIdentity(t, store, h.id, p, h.uid, h.login, "")
	return h
}

// betweenTheProbeAndTheWrite runs one batch of one observation in a session
// of its own, stops it between its home probe and its first write to the
// row (the write waits for the row's lock, which this function holds), has
// change alter the stored rows in the lock holder's transaction, commits
// that, and returns once the batch has returned. So the batch writes on a
// probe that has gone stale in exactly the way change says.
func betweenTheProbeAndTheWrite(t *testing.T, store *PostgresStore, rowID string, o model.Contributor, change func(exec func(sql string, args ...any))) {
	t.Helper()
	ctx := context.Background()
	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(ctx) }()
	if tag, err := held.Exec(ctx, `SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid FOR UPDATE`, rowID); err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("locking the row: %v (%d rows)", err, tag.RowsAffected())
	}
	session, _ := sessionStore(t, store)
	result, ended := make(chan error, 1), make(chan struct{})
	go func() {
		result <- session.UpsertContributorBatch(ctx, []model.Contributor{o})
		close(ended)
	}()
	if !awaitLockWaiters(t, store, contributorInsertText, 1, ended) {
		t.Fatalf("the batch returned without waiting for the row: the fixture is not the case (%v)", <-result)
	}
	change(func(sql string, args ...any) {
		t.Helper()
		if _, err := held.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	})
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := awaitResult(t, "the batch", result); err != nil {
		t.Fatalf("the batch failed: %v", err)
	}
}

// The lean INSERT's guard. The probe read row H as the account's home (its
// identity row pointed at it, live). Before the batch's INSERT reaches H, a
// merge takes the account away: the identity row moves to the winner W and
// H is soft-deleted. H is then no row of this account that may be written,
// and W was never approved by the probe. Nothing of the observation may
// land on H (the lean statement's guard refuses a home that is no longer
// live), nothing on W, and no second row is made for the account.
func TestAStaleProbeCannotWriteAHomeThatAMergeTookAway(t *testing.T) {
	store := openTestStore(t)
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			h := staleProbeRow(t, store, "stale-merged", p)
			w := uuid.New().String()
			seedRow(t, store, w, "", "", 0, nil, nil, "", "")
			wBefore := everythingOf(t, store, w)
			betweenTheProbeAndTheWrite(t, store, h.id,
				withCompany(observedAs(p, h.uid, h.login, h.login, ""), "the observed company"),
				func(exec func(string, ...any)) {
					exec(`UPDATE aveloxis_data.contributor_identities SET cntrb_id = $2::uuid WHERE cntrb_id = $1::uuid`, h.id, w)
					exec(`UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, h.id)
				})
			if got := pathsText(t, store, `SELECT COALESCE(cntrb_company, '') || '|' || cntrb_deleted FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, h.id); got != "|1" {
				t.Errorf("the merged-away home reads company|deleted = %q, want nothing of the observation on it (|1)", got)
			}
			// The identity row the fixture moved is on W now; nothing else of W may differ.
			for _, d := range columnsChanged(wBefore, everythingOf(t, store, w)) {
				if !strings.HasPrefix(d, "identities[") {
					t.Errorf("the merge winner, which the probe never approved, was written: %s", d)
				}
			}
			if got := pathsText(t, store, `SELECT login FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid`, w); got != h.login {
				t.Errorf("the moved identity row reads login %q, want it as the merge left it, %q", got, h.login)
			}
			if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, detID(int16(p), h.uid)); n != 0 {
				t.Errorf("a second row was made for the account at its derived id")
			}
			if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributor_login_history WHERE cntrb_id = $1::uuid`, h.id); n != 0 {
				t.Errorf("%d login history rows were written for the merged-away home", n)
			}
		})
	}
}

// The lean mirror fill's guard. The probe read the home's mirror as empty
// and the forge user's to write. Before the batch's statements reach the
// row, the mirror takes ANOTHER number (as a row has it that an earlier
// release linked to a second account). The batch still writes the row's
// profile (it is the account's home: its identity row is there), but the
// mirror is not this forge user's any more: neither its number nor its
// login may be put beside the other number.
func TestAStaleProbeCannotPutANumberBesideAnotherInTheMirror(t *testing.T) {
	store := openTestStore(t)
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			h := staleProbeRow(t, store, "stale-mirror", p)
			loginCol, numberCol := forgeColumns(p)
			avatarCol := map[model.Platform]string{model.PlatformGitHub: "gh_avatar_url", model.PlatformGitLab: "gl_avatar_url"}[p]
			other := smallUserID()
			// The observation carries an avatar: the number and the login of
			// a mirror are filled only, so their values alone cannot show
			// whether the guard held (review 17: the test passed with the
			// guard removed). The avatar is a column the fill writes when it
			// is empty, and it must stay empty beside another account's
			// number.
			o := withCompany(observedAs(p, h.uid, h.login, h.login, ""), "the observed company")
			o.Identities[0].AvatarURL = "https://example.org/avatar-of-" + h.login
			betweenTheProbeAndTheWrite(t, store, h.id, o,
				func(exec func(string, ...any)) {
					exec(`UPDATE aveloxis_data.contributors SET `+numberCol+` = $2, `+loginCol+` = 'the-other-account' WHERE cntrb_id = $1::uuid`, h.id, other)
				})
			got := pathsText(t, store, `SELECT `+numberCol+`::text || '|' || `+loginCol+` || '|' || COALESCE(`+avatarCol+`, '') || '|' || COALESCE(cntrb_company, '') FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, h.id)
			if want := fmt.Sprintf("%d|the-other-account||the observed company", other); got != want {
				t.Errorf("the home reads number|login|avatar|company = %q, want %q: the mirror keeps the other account's number and login and takes none of the observed account's profile, the row's own columns are written", got, want)
			}
		})
	}
}

// The same guard with nothing stale, through the SQL: the lean mirror fill
// writes a mirror that is empty (NULL, or the 0 of an old release, which it
// leaves in place: fill-only) or holds this very number, and no other.
func TestTheLeanMirrorFillWritesOnlyAnEmptyMirrorOrItsOwnNumber(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	examined := 0
	for _, p := range bothForges {
		loginCol, numberCol := forgeColumns(p)
		uid := smallUserID()
		for _, c := range []struct {
			what   string
			stored any
			want   string
		}{
			{"NULL", nil, fmt.Sprintf("%d|observed", uid)},
			{"zero", int64(0), "0|observed"},
			{"this number", uid, fmt.Sprintf("%d|observed", uid)},
			{"another number", uid + 1, fmt.Sprintf("%d|", uid+1)},
		} {
			id := uuid.New().String()
			removeContributors(t, store, id)
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted, `+numberCol+`) VALUES ($1::uuid, '', 0, $2)`, id, c.stored)
			tx := batchTx(t, store)
			if err := fillProvenMirror(ctx, tx, id, model.ContributorIdentity{Platform: p, UserID: uid, Login: "observed"}); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if got := pathsText(t, store, `SELECT COALESCE(`+numberCol+`::text, 'NULL') || '|' || COALESCE(`+loginCol+`, '') FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id); got != c.want {
				t.Errorf("platform %d, mirror holding %s: number|login = %q after the lean fill, want %q", p, c.what, got, c.want)
			}
			examined++
		}
	}
	if examined != 8 {
		t.Fatalf("%d cases examined", examined)
	}
}

// The commit resolver's lean write. Its probe read the row at the account's
// derived id; before its UPDATE reaches the row the mirror takes another
// number. The UPDATE's guard is evaluated on the row as it is when written:
// the other number and its login stay.
func TestTheCommitResolversWriteKeepsAMirrorThatTookAnotherNumber(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	uid, other := smallUserID(), smallUserID()
	id, login := detID(int16(model.PlatformGitHub), uid), pathsTag("stale-full")
	seedRow(t, store, id, login, "", 0, nil, nil, "", "")
	t.Cleanup(func() { removeCountRows(store, login) })

	held, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Rollback(ctx) }()
	if _, err := held.Exec(ctx, `SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid FOR UPDATE`, id); err != nil {
		t.Fatal(err)
	}
	session, _ := sessionStore(t, store)
	result, ended := make(chan error, 1), make(chan struct{})
	go func() {
		_, _, err := session.UpsertContributorFull(ctx, id, login+"-renamed", uid, "")
		result <- err
		close(ended)
	}()
	if !awaitLockWaiters(t, store, "UPDATE aveloxis_data.contributors", 1, ended) {
		t.Fatalf("the commit resolver's write returned without waiting for the row: the fixture is not the case (%v)", <-result)
	}
	if _, err := held.Exec(ctx, `UPDATE aveloxis_data.contributors SET gh_user_id = $2, gh_login = 'the-other-account' WHERE cntrb_id = $1::uuid`, id, other); err != nil {
		t.Fatal(err)
	}
	if err := held.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := awaitResult(t, "the commit resolver's write", result); err != nil {
		t.Fatal(err)
	}
	got := pathsText(t, store, `SELECT gh_user_id::text || '|' || gh_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
	if want := fmt.Sprintf("%d|the-other-account", other); got != want {
		t.Errorf("the row reads gh_user_id|gh_login = %q, want %q", got, want)
	}
}

// The commit resolver's lean write, nothing stale, through the SQL: at the
// account's own derived id it fills an empty mirror and sets the login,
// keeps the login of a mirror that holds another number, and a call with no
// number relabels whatever the mirror holds (as before the rules).
func TestTheCommitResolversOwnRowWriteByTheMirrorNumber(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	uid := smallUserID()
	for _, c := range []struct {
		what   string
		stored any
		number int64
		want   string
	}{
		{"an empty mirror", nil, uid, fmt.Sprintf("%d|new", uid)},
		{"a mirror holding 0", int64(0), uid, "0|new"},
		{"a mirror holding this number", uid, uid, fmt.Sprintf("%d|new", uid)},
		{"a mirror holding another number", uid + 1, uid, fmt.Sprintf("%d|stored", uid+1)},
		{"another number, a call with no number", uid + 1, 0, fmt.Sprintf("%d|new", uid+1)},
		{"an empty mirror, a call with no number", nil, 0, "NULL|new"},
	} {
		id := detID(int16(model.PlatformGitHub), uid)
		removeContributors(t, store, id)
		// The upsert writes the account's identity row on its row since
		// review 17 (R17-4): it goes with the row between the cases.
		mustExecRetry(ctx, t, store, `DELETE FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid`, id)
		mustExecRetry(ctx, t, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted, gh_user_id, gh_login) VALUES ($1::uuid, '', 0, $2, 'stored')`, id, c.stored)
		if _, _, err := store.UpsertContributorFull(ctx, id, "new", c.number, ""); err != nil {
			t.Fatal(err)
		}
		if got := pathsText(t, store, `SELECT COALESCE(gh_user_id::text, 'NULL') || '|' || gh_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id); got != c.want {
			t.Errorf("%s: gh_user_id|gh_login = %q, want %q", c.what, got, c.want)
		}
	}
}

// The set-wise spelling the address search's candidate list uses and the
// reading of a row's numbers that the rules use say the same of every shape
// of row: a row carries a GitHub user number, or it does not.
func TestTheSetwiseGitHubUserTestAgreesWithTheFragment(t *testing.T) {
	store := openTestStore(t)
	gh, gl := model.PlatformGitHub, model.PlatformGitLab
	both := `WITH obs AS (SELECT $2::smallint AS platform_id, $3::bigint AS user_id, ''::text AS instance,
		                    $2::smallint AS github, $4::smallint AS gitlab, NULL::uuid AS det_id, ''::text AS address)
		SELECT ` + carriesNoGitHubUserSetwiseSQL + `::text || '|' ||
		       (SELECT NOT (nums.same OR nums.differing) FROM obs, LATERAL ` + forgeNumbersOfRowSQL + ` nums)::text
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`
	const beyondUint32 = int64(1) << 33
	shapes := []struct {
		what     string
		id       string
		ghID     any
		glID     any
		identity model.Platform
		identUID int64
		carries  bool
	}{
		{"an email-only row", uuid.New().String(), nil, nil, 0, 0, false},
		{"a GitHub mirror number", uuid.New().String(), smallUserID(), nil, 0, 0, true},
		{"a GitHub mirror of 0", uuid.New().String(), int64(0), nil, 0, 0, false},
		{"a negative GitHub mirror", uuid.New().String(), int64(-3), nil, 0, 0, false},
		{"a GitLab mirror number only", uuid.New().String(), nil, smallUserID(), 0, 0, false},
		{"a GitHub identity row", uuid.New().String(), nil, nil, gh, smallUserID(), true},
		{"a GitLab identity row only", uuid.New().String(), nil, nil, gl, smallUserID(), false},
		{"a row at a GitHub derived id", detID(int16(gh), smallUserID()), nil, nil, 0, 0, true},
		{"a row at a GitHub derived id of the second layout", detID(int16(gh), beyondUint32+smallUserID()), nil, nil, 0, 0, true},
		{"a row at a GitLab derived id", detID(int16(gl), smallUserID()), nil, nil, 0, 0, false},
		{"a row at a GitLab derived id with a GitHub identity row", detID(int16(gl), smallUserID()), nil, nil, gh, smallUserID(), true},
	}
	for _, s := range shapes {
		seedRow(t, store, s.id, "", "", 0, s.ghID, s.glID, "", "")
		if s.identity != 0 {
			seedIdentity(t, store, s.id, s.identity, s.identUID, "x", "")
		}
		got := pathsText(t, store, both, s.id, int16(gh), smallUserID(), int16(gl))
		if want := fmt.Sprintf("%v|%v", !s.carries, !s.carries); got != want {
			t.Errorf("%s: set-wise|fragment say \"carries no GitHub user\" = %s, want %s", s.what, got, want)
		}
	}
	// A GitHub identity row with no number is no number to either.
	zero := uuid.New().String()
	seedRow(t, store, zero, "", "", 0, nil, nil, "", "")
	pre := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributor_identities WHERE platform_id = 1 AND platform_user_id = 0`)
	if pre == 0 {
		seedIdentity(t, store, zero, gh, 0, "x", "")
		if got := pathsText(t, store, both, zero, int16(gh), smallUserID(), int16(gl)); got != "true|true" {
			t.Errorf("a GitHub identity row with user id 0: set-wise|fragment = %s, want true|true", got)
		}
	}
}

// A batch of 1,000: one probe, the statements of 1,000 known contributors,
// and every one of them written.
func TestABatchOfAThousandKnownContributorsIsOneProbeAndLeanStatements(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, sent := tracedStore(t, store)
	const size = 1000
	tag := pathsTag("thousand")
	t.Cleanup(func() { removeCountRows(store, tag) })
	base := int64(600_000_000) + smallUserID()%1_000_000*size
	// 1,000 known contributors, as a collection left them: the row at the
	// derived id with its mirror, its identity row and its login in the
	// history. Stored by three statements; observed by ONE batch.
	batch := make([]model.Contributor, size)
	ids, logins := make([]string, size), make([]string, size)
	platforms, users := make([]int16, size), make([]int64, size)
	for i := range batch {
		p := bothForges[i%len(bothForges)]
		logins[i], users[i], platforms[i] = fmt.Sprintf("%s-%04d", tag, i), base+int64(i), int16(p)
		ids[i] = detID(int16(p), users[i])
		batch[i] = withCompany(observedAs(p, users[i], logins[i], logins[i], ""), "observed again")
	}
	removeContributors(t, store, ids...)
	const seeded = `FROM unnest($1::uuid[], $2::smallint[], $3::bigint[], $4::text[]) AS s(id, platform_id, user_id, login)`
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted, gh_user_id, gh_login, gl_id, gl_username)
		SELECT s.id, s.login, 0, CASE WHEN s.platform_id = 1 THEN s.user_id END, CASE WHEN s.platform_id = 1 THEN s.login END,
		       CASE WHEN s.platform_id = 2 THEN s.user_id END, CASE WHEN s.platform_id = 2 THEN s.login ELSE '' END `+seeded, ids, platforms, users, logins)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login)
		SELECT s.id, s.platform_id, s.user_id, s.login `+seeded, ids, platforms, users, logins)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_login_history (cntrb_id, platform_id, login, source)
		SELECT s.id, s.platform_id, s.login, 'observation' `+seeded, ids, platforms, users, logins)
	sent.take()
	if err := traced.UpsertContributorBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	kinds := map[string]int{}
	for _, q := range sent.takeTexts() {
		kinds[sentKind(q)]++
		if q != oneLine(knownHomesSQL) {
			if rules := rulesIn(q); len(rules) != 0 {
				t.Fatalf("a statement of the batch carries the rules %v:\n  %s", rules, q)
			}
		}
	}
	want := map[string]int{"begin": 1, "select": 1, "savepoint": 2 * size, "release savepoint": 2 * size,
		"insert contributor": size, "insert identity": size, "insert history": size, "update contributor": size, "commit": 1}
	for kind, n := range want {
		if kinds[kind] != n {
			t.Errorf("the batch sent %d %q statements, want %d (all it sent: %v)", kinds[kind], kind, n, kinds)
		}
	}
	if len(kinds) != len(want) {
		t.Errorf("the batch sent other kinds of statement too: %v", kinds)
	}
	if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors c
		JOIN aveloxis_data.contributor_identities i ON i.cntrb_id = c.cntrb_id
		WHERE c.cntrb_login LIKE $1 AND c.cntrb_company = 'observed again'
		  AND COALESCE(c.gh_user_id, c.gl_id) = i.platform_user_id`, tag+"-%"); n != size {
		t.Errorf("%d of the %d contributors are written with their mirror and identity, want all", n, size)
	}
}

// Every lookup of a contributors row BY ITS cntrb_login names the condition
// of the index that serves it. idx_contributors_login is a partial index
// (on the logins that are not empty), and for a login passed as a parameter
// the planner can use it only when the statement itself says the login is
// not empty. Without that the server keeps no reusable plan for the
// statement and plans it at every execution: measured on 202,000
// contributors, the resolver's lookup by login was planned 600 times in 600
// calls, and the link's candidate statement, which carries the rules, cost
// 0.85 ms a call against 0.22 ms with the condition named.
func TestEveryLookupByCntrbLoginNamesItsPartialIndexCondition(t *testing.T) {
	// No lookup is excused. (One was: MarkContributorEnriched stamped by
	// login until the enrichment went by the row's id.)
	without := func(code string) (lookups, bare int) {
		code = oneLine(code)
		for _, at := range loginLookup.FindAllStringIndex(code, -1) {
			lookups++
			if !loginLookupWithItsCond.MatchString(code[at[0]:min(len(code), at[1]+40)]) {
				bare++
			}
		}
		return lookups, bare
	}
	examined, found := 0, 0
	for file, src := range srctest.PackageFiles(t, "internal/db", 50) {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		lookups, bare := without(srctest.StripGoComments(src))
		examined += lookups
		if found += bare; bare > 0 {
			t.Logf("%s: %d lookups by cntrb_login = $n without the index condition", file, bare)
		}
	}
	srctest.MinCount(t, "lookups by cntrb_login examined", examined, 4)
	if found != 0 {
		t.Errorf("%d lookups by cntrb_login = $n do not say `AND cntrb_login <> ''` (the files are logged above): the server plans such a statement at every execution", found)
	}
	if lookups, bare := without("WHERE cntrb_login = $1 AND x; WHERE c.cntrb_login = $2 AND c.cntrb_login <> ''"); lookups != 2 || bare != 1 {
		t.Errorf("the reader counts %d lookups, %d without the condition, in an example with two and one", lookups, bare)
	}
}

// The resolver's adoption of a row its login found, when the adoption
// FAILS. The reference still resolves to the holder when the rules say the
// holder is its (as before: the resolution succeeds, nothing is cached, the
// next observation retries the adoption). It does NOT resolve to a holder
// that is another account's: the failure is returned. The lean lookup that
// found the holder asked no rule, so the failed adoption is the first time
// the rules would have spoken, and a row of another account must not be
// handed this account's references because a statement failed.
func TestALoginAdoptionThatFailsNeverHandsOverAnotherAccountsRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	const trigger = "_avtest_adoption_fails"
	drop := func() {
		cleanupExecRetry(ctx, store, `DROP TRIGGER IF EXISTS `+trigger+` ON aveloxis_data.contributor_identities`)
		cleanupExecRetry(ctx, store, `DROP FUNCTION IF EXISTS aveloxis_data.`+trigger+`()`)
	}
	drop()
	t.Cleanup(drop)
	// Every INSERT into contributor_identities fails while the trigger is
	// there, one that inserts no row included (the adoption of a holder the
	// rules refuse writes none).
	fail := func() {
		mustExecRetry(ctx, t, store, `CREATE FUNCTION aveloxis_data.`+trigger+`() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'the test fails every identity insert'; END $$`)
		mustExecRetry(ctx, t, store, `CREATE TRIGGER `+trigger+` BEFORE INSERT ON aveloxis_data.contributor_identities
			FOR EACH STATEMENT EXECUTE FUNCTION aveloxis_data.`+trigger+`()`)
	}
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			mine := newLoginHolder(t, store, "adopt-fails-mine", p, holderNoNumber, "")
			theirs := newLoginHolder(t, store, "adopt-fails-theirs", p, holderMirrorAndIdentity, "")
			theirsBefore := everythingOf(t, store, theirs.id)
			uid, other := smallUserID(), smallUserID()
			removeContributors(t, store, detID(int16(p), uid), detID(int16(p), other))
			session, logs := sessionStore(t, store)
			resolver := NewContributorResolver(session)
			fail()
			got, err := resolver.Resolve(ctx, int16(p), uid, mine.login, "", "", "", "", "N", "User")
			if err != nil || got != mine.id {
				t.Errorf("a holder the rules give the reference: resolved to %q, %v; want the holder %s and no error", got, err, mine.id)
			}
			gotTheirs, errTheirs := resolver.Resolve(ctx, int16(p), other, theirs.login, "", "", "", "", "N", "User")
			drop()
			if errTheirs == nil || gotTheirs == theirs.id {
				t.Errorf("a holder that is another account's: resolved to %q, %v; want the failure and never the holder %s", gotTheirs, errTheirs, theirs.id)
			}
			mustBeUntouched(t, store, "the other account's row", theirs.id, theirsBefore)
			if !strings.Contains(logs.String(), "leaving resolver cache cold") {
				t.Errorf("the failed adoption was not logged:\n%s", logs.String())
			}
			// Nothing was cached: the same resolver adopts on the next call.
			if got, err := resolver.Resolve(ctx, int16(p), uid, mine.login, "", "", "", "", "N", "User"); err != nil || got != mine.id {
				t.Errorf("the next observation: resolved to %q, %v; want the holder %s", got, err, mine.id)
			}
			if owner := ownerOf(t, store, p, uid); owner != mine.id {
				t.Errorf("after the retry the identity row belongs to %q, want the holder %s: the first failure was cached", owner, mine.id)
			}
		})
	}
}

// The rules' order under a stale probe: the identity owner comes first.
// The probe found no home for the account and its login held by a row with
// no number, so the batch asks the rules, and its INSERT waits for the
// holder's row. Meanwhile another session attaches the account to ANOTHER
// row (as the address search's link does). The account then lives there:
// the holder of the login, which the rules would let a homeless account
// adopt, takes nothing of the observation, and no row is made for the
// account at its derived id.
func TestAnAccountAttachedElsewhereWhileTheBatchWaitsIsNotWrittenToTheLoginsHolder(t *testing.T) {
	store := openTestStore(t)
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			h := newLoginHolder(t, store, "stale-owner", p, holderNoNumber, "")
			before := everythingOf(t, store, h.id)
			uid, elsewhere := smallUserID(), uuid.New().String()
			removeContributors(t, store, detID(int16(p), uid), elsewhere)
			betweenTheProbeAndTheWrite(t, store, h.id,
				withCompany(observedAs(p, uid, h.login, h.login, ""), "the observed company"),
				func(exec func(string, ...any)) {
					exec(`INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_deleted) VALUES ($1::uuid, '', 0)`, elsewhere)
					exec(`INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, $2, $3, 'attached')`, elsewhere, int16(p), uid)
				})
			mustBeUntouched(t, store, "the holder of the login", h.id, before)
			if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, detID(int16(p), uid)); n != 0 {
				t.Errorf("a second row was made for the account at its derived id")
			}
			if owner := ownerOf(t, store, p, uid); owner != elsewhere {
				t.Errorf("the account's identity row belongs to %q, want the row it was attached to, %s", owner, elsewhere)
			}
		})
	}
}
