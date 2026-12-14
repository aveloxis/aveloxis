// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// What the contributor paths SEND, statement by statement, for the
// observations that are the bulk of every collection: a contributor that is
// already stored, seen again with nothing new. Keeping observed addresses
// and replaced logins must cost these observations no statement
// (docs/architecture/contributor-resolution.md, R5): the lists below were
// recorded from the release before the alias and replaced-login steps were
// built, by running this same test there, and this test holds the paths to
// them.
//
// The statements are recorded by a tracer on a pool of one connection that
// the store under test owns, so everything the call sends is seen, in
// order, the transaction statements among them.

// sentTracer records every statement a pool sends.
type sentTracer struct {
	mu  sync.Mutex
	sql []string
}

func (s *sentTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sql = append(s.sql, d.SQL)
	return ctx
}

func (s *sentTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// take returns the kinds of the statements recorded so far and forgets them.
func (s *sentTracer) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	kinds := make([]string, len(s.sql))
	for i, q := range s.sql {
		kinds[i] = sentKind(q)
	}
	s.sql = nil
	return kinds
}

// sentKinds names a statement by what it does to which contributor table,
// most specific first (the table names nest).
var sentKinds = []struct{ has, kind string }{
	{"INSERT INTO aveloxis_data.contributors_aliases", "insert alias"},
	{"UPDATE aveloxis_data.contributors_aliases", "update alias"},
	{"INSERT INTO aveloxis_data.contributor_login_history", "insert history"},
	{"INSERT INTO aveloxis_data.contributor_identities", "insert identity"},
	{"UPDATE aveloxis_data.contributor_identities", "update identity"},
	{"INSERT INTO aveloxis_data.contributors", "insert contributor"},
	{"UPDATE aveloxis_data.contributors", "update contributor"},
	{"set_config('lock_timeout'", "lock bound"},
	{"INSERT INTO aveloxis_ops.program_markers", "bump merge epoch"},
}

func sentKind(sql string) string {
	q := strings.TrimSpace(sql)
	for _, word := range []string{"begin", "commit", "rollback to savepoint", "rollback", "release savepoint", "savepoint"} {
		if len(q) >= len(word) && strings.EqualFold(q[:len(word)], word) {
			return word
		}
	}
	for _, k := range sentKinds {
		if strings.Contains(q, k.has) {
			return k.kind
		}
	}
	if up := strings.ToUpper(q); strings.HasPrefix(up, "SELECT") || strings.HasPrefix(up, "WITH") {
		return "select"
	}
	return "other: " + q
}

// tracedStore is a store on a pool of ONE connection of its own, with what
// that connection sends recorded. One connection also makes the session's
// settings readable before and after a call.
func tracedStore(t *testing.T, base *PostgresStore) (*PostgresStore, *sentTracer) {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(os.Getenv("AVELOXIS_TEST_DB"))
	if err != nil {
		t.Fatal(err)
	}
	tr := &sentTracer{}
	cfg.ConnConfig.Tracer = tr
	cfg.MaxConns = 1
	pool, err := OpenPoolConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return &PostgresStore{pool: pool, logger: base.logger}, tr
}

// countFixture is one stored GitHub contributor with its identity row and
// its login in the history, written by plain inserts (as an earlier
// release's collection left it), and removed at the end of the test.
type countFixture struct {
	id, login, own string
	uid            int64
}

func newCountFixture(t *testing.T, store *PostgresStore, what string) countFixture {
	t.Helper()
	ctx := context.Background()
	f := countFixture{login: pathsTag(what), uid: pathsUserID()}
	f.id = PlatformUUID(int(model.PlatformGitHub), f.uid).String()
	f.own = f.login + "-own@example.org"
	t.Cleanup(func() { removeCountRows(store, f.login) })
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, gh_login, gh_user_id, cntrb_deleted)
		VALUES ($1::uuid, $2, $3, $2, $4, 0)`, f.id, f.login, f.own, f.uid)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, email)
		VALUES ($1::uuid, 1, $2, $3, $4)`, f.id, f.uid, f.login, f.own)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_login_history (cntrb_id, platform_id, login, source)
		VALUES ($1::uuid, 1, $2, 'observation')`, f.id, f.login)
	return f
}

// removeCountRows deletes every row a test made under a login prefix (its
// tag): the contributors whose first login begins with it and what hangs
// off them, and the aliases for addresses that begin with it.
func removeCountRows(store *PostgresStore, prefix string) {
	c := context.Background()
	const mine = `(SELECT cntrb_id FROM aveloxis_data.contributors WHERE cntrb_login LIKE $1 || '%')`
	cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributors_aliases WHERE LOWER(alias_email) LIKE LOWER($1) || '%' OR cntrb_id IN `+mine, prefix)
	cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributor_login_history WHERE cntrb_id IN `+mine, prefix)
	cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributor_identities WHERE cntrb_id IN `+mine, prefix)
	cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_login LIKE $1 || '%'`, prefix)
}

func (f countFixture) observed(email string) model.Contributor {
	return model.Contributor{Login: f.login, Email: email, Identities: []model.ContributorIdentity{{
		Platform: model.PlatformGitHub, UserID: f.uid, Login: f.login, Email: email}}}
}

// The batch statements for one stored contributor with one identity, as
// the release before sent them.
const (
	batchOfOneKnown = "begin, select, savepoint, insert contributor, release savepoint, " +
		"savepoint, insert identity, insert history, update contributor, release savepoint, commit"
	batchOfOneNameOnly = "begin, savepoint, insert contributor, release savepoint, commit"
	batchOfOneRenamed  = "begin, select, savepoint, update contributor, release savepoint, " +
		"savepoint, insert identity, insert history, update contributor, release savepoint, commit"
)

func TestAnObservationWithNothingNewSendsWhatTheReleaseBeforeSent(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	traced, sent := tracedStore(t, store)

	check := func(t *testing.T, want string) {
		t.Helper()
		if got := strings.Join(sent.take(), ", "); got != want {
			t.Errorf("the call sent\n  %s\nthe release before sent\n  %s", got, want)
		}
	}
	batch := func(t *testing.T, c model.Contributor) {
		t.Helper()
		sent.take()
		if err := traced.UpsertContributorBatch(ctx, []model.Contributor{c}); err != nil {
			t.Fatal(err)
		}
	}
	alias := func(t *testing.T, id, addr string) {
		t.Helper()
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors_aliases (cntrb_id, canonical_email, alias_email) VALUES ($1::uuid, $2, $2)`, id, addr)
	}

	t.Run("batch: the stored address again", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-same")
		batch(t, f.observed(f.own))
		check(t, batchOfOneKnown)
	})
	t.Run("batch: the stored address in another letter case", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-case")
		batch(t, f.observed(strings.ToUpper(f.own)))
		check(t, batchOfOneKnown)
	})
	t.Run("batch: no address", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-none")
		batch(t, f.observed(""))
		check(t, batchOfOneKnown)
	})
	t.Run("batch: an address that is already the contributor's alias", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-own")
		later := f.login + "-later@example.org"
		alias(t, f.id, later)
		batch(t, f.observed(later))
		check(t, batchOfOneKnown)
	})
	t.Run("batch: an address another live contributor holds", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-held")
		other := newCountFixture(t, store, "cnt-holder")
		shared := f.login + "-shared@example.org"
		alias(t, other.id, shared)
		batch(t, f.observed(shared))
		check(t, batchOfOneKnown)
	})
	t.Run("batch: an address that is another live contributor's own", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-others")
		other := newCountFixture(t, store, "cnt-others-own")
		batch(t, f.observed(other.own))
		check(t, batchOfOneKnown)
	})
	t.Run("batch: a noreply address", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-noreply")
		batch(t, f.observed("12345+someone@users.noreply.github.com"))
		check(t, batchOfOneKnown)
	})
	t.Run("batch: a name alone with another address", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-name")
		batch(t, model.Contributor{Login: f.login, Email: f.login + "-stranger@example.org", FullName: f.login})
		check(t, batchOfOneNameOnly)
	})
	t.Run("batch: a rename already recorded, observed again", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-renamed")
		now := f.login + "-now"
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET gh_login = $2 WHERE cntrb_id = $1::uuid`, f.id, now)
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET login = $2 WHERE cntrb_id = $1::uuid`, f.id, now)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_login_history (cntrb_id, platform_id, login, source) VALUES ($1::uuid, 1, $2, 'rename_recovery')`, f.id, now)
		batch(t, model.Contributor{Login: now, Email: f.own, Identities: []model.ContributorIdentity{{
			Platform: model.PlatformGitHub, UserID: f.uid, Login: now, Email: f.own}}})
		check(t, batchOfOneRenamed)
	})

	// The batch under the login rules. A numbered forge user first seen
	// under a stored login whose row carries no number is adopted by the
	// statements a known contributor costs. One whose login is another
	// account's costs ONE statement more, once: the insert of its own row,
	// in the same savepoint. From then on it is a known contributor whose
	// row holds another cntrb_login than its login, which costs what a
	// recorded rename costs.
	t.Run("batch: a forge user first seen under the login of a row with no number, adopted", func(t *testing.T) {
		for _, platform := range bothForges {
			h := newLoginHolder(t, store, "cnt-adopt", platform, holderNoNumber, "")
			uid := smallUserID()
			removeContributors(t, store, detID(int16(platform), uid))
			batch(t, observedAs(platform, uid, h.login, h.login, ""))
			// The adoption itself costs THREE statements more than a known
			// contributor, once an account: the write is taken back, the
			// row is locked, and the INSERT decides again with the lock
			// held.
			check(t, strings.Replace(batchOfOneKnown, "insert contributor,", "insert contributor, rollback to savepoint, select, insert contributor,", 1))
			if owner := ownerOf(t, store, platform, uid); owner != h.id {
				t.Fatalf("platform %d: the identity row belongs to %q, want the adopted row, %s: the fixture is not the case", platform, owner, h.id)
			}
			batch(t, observedAs(platform, uid, h.login, h.login, ""))
			check(t, batchOfOneKnown)
		}
	})
	t.Run("batch: a forge user under another account's login, its own row", func(t *testing.T) {
		for _, platform := range bothForges {
			h := newLoginHolder(t, store, "cnt-coll", platform, holderMirrorAndIdentity, "")
			uid := smallUserID()
			own := detID(int16(platform), uid)
			removeContributors(t, store, own)
			batch(t, observedAs(platform, uid, h.login, h.login, ""))
			check(t, strings.Replace(batchOfOneKnown, "insert contributor,", "insert contributor, insert contributor,", 1))
			if owner := ownerOf(t, store, platform, uid); owner != own {
				t.Fatalf("platform %d: the identity row belongs to %q, want the forge user's own row, %s: the fixture is not the case", platform, owner, own)
			}
			for observation := 2; observation <= 3; observation++ {
				batch(t, observedAs(platform, uid, h.login, h.login, ""))
				check(t, batchOfOneRenamed)
			}
		}
	})

	// An account whose identity row is on a soft-deleted row gets no row
	// and costs the probe, the INSERT that writes nothing and the insert of
	// its own row that writes nothing either.
	t.Run("batch: a forge user whose identity row is on a soft-deleted contributor", func(t *testing.T) {
		for _, platform := range bothForges {
			h := newLoginHolder(t, store, "cnt-dead-owner", platform, holderNoNumber, "")
			mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET cntrb_deleted = 1 WHERE cntrb_id = $1::uuid`, h.id)
			uid, login := smallUserID(), pathsTag("cnt-dead-owner-login")
			removeContributors(t, store, detID(int16(platform), uid))
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login) VALUES ($1::uuid, $2, $3, $4)`, h.id, int16(platform), uid, login)
			for observation := 1; observation <= 2; observation++ {
				batch(t, observedAs(platform, uid, login, login, ""))
				check(t, "begin, select, savepoint, insert contributor, insert contributor, release savepoint, commit")
			}
		}
	})
	// The commit resolver's upsert for a login another GitHub account holds:
	// its look, a transaction that locks the holder and sends the
	// conditional update (which writes nothing), and the insert of the
	// account's own row with no cntrb_login, in one attempt. Then the row is
	// found by its id. The lock costs three statements (begin, the lock,
	// commit) and only on this path, where a row holds the login. The row is
	// made with its identity row in one transaction (begin, the identity
	// INSERT, commit: three statements more, once in an account's life).
	// Since review 17 the refused adoption's transaction is rolled back
	// rather than committed (its UPDATE wrote nothing; with an identity row
	// found elsewhere it would have written something to take back).
	t.Run("commit resolver upsert: a login another account holds", func(t *testing.T) {
		h := newLoginHolder(t, store, "cnt-full", model.PlatformGitHub, holderMirrorAndIdentity, "")
		uid := smallUserID()
		own := detID(int16(model.PlatformGitHub), uid)
		removeContributors(t, store, own)
		for call, want := range []string{"select, select, begin, select, update contributor, rollback, begin, insert contributor, insert identity, commit, update contributor", "select, update contributor, update contributor"} {
			sent.take()
			if _, got, err := traced.UpsertContributorFull(ctx, own, h.login, uid, ""); err != nil || got != own {
				t.Fatalf("call %d = (%s, %v), want the account's own row, %s", call+1, got, err, own)
			}
			check(t, want)
		}
	})

	resolve := func(t *testing.T, platform int16, uid int64, login, email string) string {
		t.Helper()
		sent.take()
		id, err := NewContributorResolver(traced).Resolve(ctx, platform, uid, login, "", email, "", "", "N", "User")
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	t.Run("resolver: a known forge user, the stored address", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-res-same")
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET node_id = 'N' WHERE cntrb_id = $1::uuid`, f.id)
		if got := resolve(t, 1, f.uid, f.login, f.own); got != f.id {
			t.Fatalf("resolved to %s, want %s", got, f.id)
		}
		check(t, "select")
	})
	t.Run("resolver: a known forge user, no address", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-res-none")
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET node_id = 'N' WHERE cntrb_id = $1::uuid`, f.id)
		resolve(t, 1, f.uid, f.login, "")
		check(t, "select")
	})
	t.Run("resolver: a known forge user, an address that is already its alias", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-res-own")
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET node_id = 'N' WHERE cntrb_id = $1::uuid`, f.id)
		later := f.login + "-later@example.org"
		alias(t, f.id, later)
		resolve(t, 1, f.uid, f.login, later)
		check(t, "select")
	})
	t.Run("resolver: a known forge user, an address another live contributor holds", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-res-held")
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET node_id = 'N' WHERE cntrb_id = $1::uuid`, f.id)
		other := newCountFixture(t, store, "cnt-res-holder")
		shared := f.login + "-shared@example.org"
		alias(t, other.id, shared)
		resolve(t, 1, f.uid, f.login, shared)
		check(t, "select")
	})
	t.Run("resolver: a known forge user, an address that is another live contributor's own", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-res-others")
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributor_identities SET node_id = 'N' WHERE cntrb_id = $1::uuid`, f.id)
		other := newCountFixture(t, store, "cnt-res-others-own")
		resolve(t, 1, f.uid, f.login, other.own)
		check(t, "select")
	})
	t.Run("resolver: a login alone, with another address", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-res-name")
		if got := resolve(t, 2, 0, f.login, f.login+"-stranger@example.org"); got != f.id {
			t.Fatalf("resolved to %s, want the row of that login, %s", got, f.id)
		}
		check(t, "select")
	})
	// A numbered forge user first seen under a stored login. The lookup by
	// login is the lean one of the release before, and the login rules
	// (forge_user.go) decide in ONE place, with the row locked: the row the
	// login finds is ADOPTED in a transaction of its own (a GitLab user
	// under a GitHub contributor's login, no address to tell them apart),
	// the identity INSERT deciding, which is three statements more than
	// the unlocked adoption cost (begin, the lock, commit), once an
	// account. It is REFUSED by the same transaction, which then writes
	// nothing and is rolled back (the addresses differ): four statements
	// more than a new forge user costs, once an account, and none at all
	// for every other reference (a rule-carrying lookup cost each of them
	// its planning).
	t.Run("resolver: a forge user first seen under a stored login, adopted", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-res-link")
		if got := resolve(t, 2, pathsUserID(), f.login, ""); got != f.id {
			t.Fatalf("resolved to %s, want the row of that login, %s: the fixture is not the case", got, f.id)
		}
		check(t, "select, select, begin, select, insert identity, commit")
	})
	t.Run("resolver: a forge user first seen under a stored login, not adopted", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-res-coll")
		for _, platform := range []int16{1, 2} {
			uid := pathsUserID()
			own := detID(platform, uid)
			removeContributors(t, store, own)
			if got := resolve(t, platform, uid, f.login, f.login+"-other@example.org"); got != own {
				t.Fatalf("platform %d: resolved to %s, want the forge user's own row, %s: the fixture is not the case", platform, got, own)
			}
			check(t, "select, select, begin, select, insert identity, rollback, begin, insert contributor, insert identity, commit")
			resolve(t, platform, uid, f.login, f.login+"-other@example.org")
			check(t, "select")
		}
	})
	t.Run("resolver: a new forge user", func(t *testing.T) {
		login := pathsTag("cnt-res-new")
		t.Cleanup(func() { removeCountRows(store, login) })
		resolve(t, 1, pathsUserID(), login, login+"@example.org")
		check(t, "select, select, begin, insert contributor, insert identity, commit")
	})

	t.Run("rename by id: the replaced login is already in the history", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-rename")
		sent.take()
		if err := traced.RenameContributorGhLogin(ctx, f.id, f.login+"-next", f.uid); err != nil {
			t.Fatal(err)
		}
		// One select more than the release before: the row lock taken before
		// the row is read (review 18, H1: a rename decided on a row read
		// with no lock).
		check(t, "begin, select, select, select, update contributor, insert identity, insert history, commit")
	})
	t.Run("link by id", func(t *testing.T) {
		f := newCountFixture(t, store, "cnt-link")
		sent.take()
		if err := traced.LinkContributorToGitHubUser(ctx, f.id, f.login, f.uid); err != nil {
			t.Fatal(err)
		}
		// The fixture already has its identity row, so the link's INSERT
		// writes none and the link asks whose it is: one read, sent only
		// when the account is met a second time.
		// One select more than the release before: the linked row's lock,
		// taken before the merge candidates are read (review 18, H1).
		check(t, "begin, select, select, update contributor, insert identity, select, commit")
	})
	t.Run("link by id: an account linked for the first time", func(t *testing.T) {
		login, uid, row := pathsTag("cnt-link-first"), smallUserID(), uuid.New().String()
		removeContributors(t, store, row)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, cntrb_deleted) VALUES ($1::uuid, '', $2, 0)`, row, login+"@example.org")
		sent.take()
		if err := traced.LinkContributorToGitHubUser(ctx, row, login, uid); err != nil {
			t.Fatal(err)
		}
		check(t, "begin, select, select, update contributor, insert identity, commit") // the lock (H1)
	})
}
