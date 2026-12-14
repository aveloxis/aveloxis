// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The login rules against another session (forge_user.go), in the harness
// of contributor_observed_two_session_db_test.go: the real writers in
// sessions of their own, their order made certain by a row lock the test
// holds and by what pg_stat_activity shows waiting, never by a sleep.

// contributorInsertText is in every statement that writes a contributors
// row by INSERT, which is where a writer waits for the holder of a login.
const contributorInsertText = "INSERT INTO aveloxis_data.contributors"

// Two sessions observe the SAME newcomer under a held login at once. Both
// wait for the holder's row, both are refused it, both go to the newcomer's
// own row: one row, one identity row, no error, and the holder not written.
func TestTwoSessionsObservingTheSameNewcomerEndWithOneRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			h := newLoginHolder(t, store, "race-same", p, holderMirrorAndIdentity, "")
			before := everythingOf(t, store, h.id)
			newcomer := smallUserID()
			own := detID(int16(p), newcomer)
			removeContributors(t, store, own)

			release := holdRowUntilReleased(t, store, `SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid FOR UPDATE`, h.id)
			const writers = 2
			results := make(chan error, writers)
			ended := make(chan struct{})
			var wg sync.WaitGroup
			for i := 0; i < writers; i++ {
				session, _ := sessionStore(t, store)
				wg.Add(1)
				go func() {
					defer wg.Done()
					results <- session.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, newcomer, h.login, h.login, "")})
				}()
			}
			go func() { wg.Wait(); close(ended) }()
			if !awaitLockWaiters(t, store, contributorInsertText, writers, ended) {
				t.Fatalf("the writers returned without waiting for the holder's row: the fixture is not the case")
			}
			release()
			for i := 0; i < writers; i++ {
				if err := awaitResult(t, "a writer", results); err != nil {
					t.Errorf("a writer failed: %v", err)
				}
			}
			mustBeUntouched(t, store, "the holder of the login", h.id, before)
			mustBeOwnRow(t, store, p, newcomer, h.login)
			if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributor_identities WHERE platform_id = $1 AND platform_user_id = $2`, int16(p), newcomer); n != 1 {
				t.Errorf("%d identity rows of the newcomer, want 1", n)
			}
		})
	}
}

// The holder and a newcomer are observed at once under the one login. The
// holder's own observation lands on its row; nothing of the newcomer does.
func TestTheHolderAndANewcomerObservedAtOnce(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		t.Run(fmt.Sprintf("platform %d", p), func(t *testing.T) {
			h := newLoginHolder(t, store, "race-both", p, holderMirrorAndIdentity, "")
			before := everythingOf(t, store, h.id)
			newcomer := smallUserID()
			own := detID(int16(p), newcomer)
			removeContributors(t, store, own)

			release := holdRowUntilReleased(t, store, `SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid FOR UPDATE`, h.id)
			observations := []model.Contributor{
				withCompany(observedAs(p, h.uid, h.login, h.login, ""), "the holder's company"),
				withCompany(observedAs(p, newcomer, h.login, h.login, ""), "the newcomer's company"),
			}
			results := make(chan error, len(observations))
			ended := make(chan struct{})
			var wg sync.WaitGroup
			for _, o := range observations {
				session, _ := sessionStore(t, store)
				wg.Add(1)
				go func() {
					defer wg.Done()
					results <- session.UpsertContributorBatch(ctx, []model.Contributor{o})
				}()
			}
			go func() { wg.Wait(); close(ended) }()
			if !awaitLockWaiters(t, store, contributorInsertText, len(observations), ended) {
				t.Fatalf("the writers returned without waiting for the holder's row: the fixture is not the case")
			}
			release()
			for range observations {
				if err := awaitResult(t, "a writer", results); err != nil {
					t.Errorf("a writer failed: %v", err)
				}
			}
			if diff := columnsChanged(before, everythingOf(t, store, h.id), "cntrb_company", "data_collection_date", "tool_version", "last_seen", "gh_site_admin"); len(diff) != 0 {
				t.Errorf("the holder's row has more than its own observation:\n  %s", joinLines(diff))
			}
			if got := pathsText(t, store, `SELECT c1.cntrb_company || '|' || c2.cntrb_company FROM aveloxis_data.contributors c1, aveloxis_data.contributors c2
				WHERE c1.cntrb_id = $1::uuid AND c2.cntrb_id = $2::uuid`, h.id, own); got != "the holder's company|the newcomer's company" {
				t.Errorf("the two rows' companies are %q, want each observation on its own row", got)
			}
			mustBeOwnRow(t, store, p, newcomer, h.login)
		})
	}
}

// joinLines joins lines for a failure message.
func joinLines(lines []string) string {
	out := ""
	for i, l := range lines {
		if i > 0 {
			out += "\n  "
		}
		out += l
	}
	return out
}

// The login is taken by another session BETWEEN a writer's look and its
// insert: the holder's row is inserted and not yet committed when the
// writer looks (it sees nobody), and committed while the writer's insert
// waits on the unique index. No writer fails, none adopts the holder, and
// the newcomer has its own row with an empty cntrb_login.
func TestALoginTakenWhileAWriterInsertsNeverFailsAndNeverAdopts(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	writersOf := func(p model.Platform) map[string]func(s *PostgresStore, uid int64, login string) (string, error) {
		w := map[string]func(s *PostgresStore, uid int64, login string) (string, error){
			"batch": func(s *PostgresStore, uid int64, login string) (string, error) {
				return "", s.UpsertContributorBatch(ctx, []model.Contributor{observedAs(p, uid, login, login, "")})
			},
			"resolver": func(s *PostgresStore, uid int64, login string) (string, error) {
				return NewContributorResolver(s).Resolve(ctx, int16(p), uid, login, "", "", "", "", "N", "User")
			},
		}
		if p == model.PlatformGitHub {
			w["commit resolver upsert"] = func(s *PostgresStore, uid int64, login string) (string, error) {
				_, id, err := s.UpsertContributorFull(ctx, detID(int16(p), uid), login, uid, "")
				return id, err
			}
		}
		return w
	}
	for _, p := range bothForges {
		for name, write := range writersOf(p) {
			t.Run(fmt.Sprintf("platform %d, %s", p, name), func(t *testing.T) {
				login, holder, newcomer := pathsTag("race-taken"), smallUserID(), smallUserID()
				holderID, own := detID(int16(p), holder), detID(int16(p), newcomer)
				removeContributors(t, store, holderID, own)
				loginCol, numberCol := forgeColumns(p)

				// The holder arrives in a transaction the test keeps open.
				arriving, err := store.pool.Begin(ctx)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = arriving.Rollback(context.Background()) })
				if _, err := arriving.Exec(ctx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, `+loginCol+`, `+numberCol+`, cntrb_deleted)
					VALUES ($1::uuid, $2, $2, $3, 0)`, holderID, login, holder); err != nil {
					t.Fatal(err)
				}
				if _, err := arriving.Exec(ctx, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login)
					VALUES ($1::uuid, $2, $3, $4)`, holderID, int16(p), holder, login); err != nil {
					t.Fatal(err)
				}

				session, _ := sessionStore(t, store)
				type result struct {
					id  string
					err error
				}
				done := make(chan result, 1)
				ended := make(chan struct{})
				go func() {
					id, err := write(session, newcomer, login)
					done <- result{id, err}
					close(ended)
				}()
				if !awaitLockWaiters(t, store, contributorInsertText, 1, ended) {
					t.Fatalf("the writer returned without waiting for the arriving holder: the fixture is not the case")
				}
				if err := arriving.Commit(ctx); err != nil {
					t.Fatal(err)
				}
				r := awaitResult(t, "the writer", done)
				if r.err != nil {
					t.Fatalf("the writer failed when the login was taken under it: %v", r.err)
				}
				if r.id != "" && r.id != own {
					t.Errorf("the writer returned %s, want the newcomer's own row, %s (the holder is %s)", r.id, own, holderID)
				}
				if got := pathsText(t, store, `SELECT (SELECT cntrb_login FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid)`, own); got != "" {
					t.Errorf("the newcomer's cntrb_login is %q, want it empty", got)
				}
				if got := pathsText(t, store, `SELECT cntrb_login || '|' || `+loginCol+` || '|' || `+numberCol+`::text FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, holderID); got != fmt.Sprintf("%s|%s|%d", login, login, holder) {
					t.Errorf("the holder's row is %q, want it as it arrived", got)
				}
				if owner := ownerOf(t, store, p, holder); owner != holderID {
					t.Errorf("the holder's identity row belongs to %q", owner)
				}
				if owner := ownerOf(t, store, p, newcomer); owner != "" && owner != own {
					t.Errorf("the newcomer's identity row belongs to %q, want its own row, %s", owner, own)
				}
			})
		}
	}
}

// Many resolvers resolve the same newcomer under a held login at once, with
// no order imposed: every one returns the newcomer's own row and none
// fails.
func TestManyResolversOfOneNewcomerAgree(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, p := range bothForges {
		h := newLoginHolder(t, store, "race-many", p, holderMirrorAndIdentity, "")
		before := everythingOf(t, store, h.id)
		newcomer := smallUserID()
		own := detID(int16(p), newcomer)
		removeContributors(t, store, own)
		const resolvers = 8
		type result struct {
			id  string
			err error
		}
		results := make(chan result, resolvers)
		for i := 0; i < resolvers; i++ {
			go func() {
				id, err := NewContributorResolver(store).Resolve(ctx, int16(p), newcomer, h.login, "", "", "", "", "N", "User")
				results <- result{id, err}
			}()
		}
		for i := 0; i < resolvers; i++ {
			if r := awaitResult(t, "a resolver", results); r.err != nil || r.id != own {
				t.Errorf("platform %d: a resolver returned (%s, %v), want the newcomer's own row, %s", p, r.id, r.err, own)
			}
		}
		mustBeUntouched(t, store, "the holder of the login", h.id, before)
	}
}
