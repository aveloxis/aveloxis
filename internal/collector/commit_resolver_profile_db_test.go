// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// profileFixture is an attribution fixture plus the contributor rows a test
// seeds, removed with their aliases, login history and identity rows.
type profileFixture struct {
	attributionFixture
	ids *[]string
}

func newProfileFixture(t *testing.T) profileFixture {
	t.Helper()
	f := profileFixture{attributionFixture: newAttributionFixture(t), ids: new([]string)}
	// Registered after the attribution fixture's cleanup, so it runs first:
	// the commits that may name the rows go before the rows.
	t.Cleanup(func() {
		c := context.Background()
		if _, err := f.pool.Exec(c, `DELETE FROM aveloxis_data.commits WHERE repo_id = $1`, f.repoID); err != nil {
			t.Logf("cleanup of commits: %v", err)
		}
		for _, table := range []string{"contributors_aliases", "contributor_login_history", "contributor_identities", "contributors"} {
			if _, err := f.pool.Exec(c, `DELETE FROM aveloxis_data.`+table+` WHERE cntrb_id = ANY($1::uuid[])`, *f.ids); err != nil {
				t.Logf("cleanup of %s: %v", table, err)
			}
		}
	})
	return f
}

// number is a GitHub user number no other test uses.
func (f profileFixture) number(n int64) int64 {
	return 5_000_000_000 + time.Now().UnixNano()%900_000_000 + n*1_000_003
}

// mirrorRow stores a contributor whose GitHub mirror holds login and number
// and whose profile columns hold avatar and url ("" leaves them empty).
func (f profileFixture) mirrorRow(t *testing.T, login string, number int64, email, avatar, url string, deleted int) string {
	t.Helper()
	id := uuid.New().String()
	*f.ids = append(*f.ids, id)
	if _, err := f.pool.Exec(context.Background(), `INSERT INTO aveloxis_data.contributors
		(cntrb_id, cntrb_login, cntrb_email, gh_login, gh_user_id, gh_avatar_url, gh_url, gh_html_url, cntrb_deleted)
		VALUES ($1::uuid, $2, $3, $2, $4, NULLIF($5, ''), NULLIF($6, ''), NULLIF($6, ''), $7)`,
		id, login, email, number, avatar, url, deleted); err != nil {
		t.Fatal(err)
	}
	return id
}

// identity stores a github.com identity row of account number on row id.
func (f profileFixture) identity(t *testing.T, id string, number int64, login, avatar, profile string) {
	t.Helper()
	if _, err := f.pool.Exec(context.Background(), `INSERT INTO aveloxis_data.contributor_identities
		(cntrb_id, platform_id, platform_user_id, login, avatar_url, profile_url)
		VALUES ($1::uuid, 1, $2, $3, $4, $5)`, id, number, login, avatar, profile); err != nil {
		t.Fatal(err)
	}
}

// profile reads a row's gh_login, gh_user_id, avatar and the two profile
// urls, '|'-joined.
func (f profileFixture) profile(t *testing.T, id string) string {
	t.Helper()
	var got string
	if err := f.pool.QueryRow(context.Background(), `SELECT COALESCE(gh_login,'')||'|'||COALESCE(gh_user_id::text,'')||'|'||
		COALESCE(gh_avatar_url,'')||'|'||COALESCE(gh_url,'')||'|'||COALESCE(gh_html_url,'')
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id).Scan(&got); err != nil {
		t.Fatal(err)
	}
	return got
}

func (f profileFixture) resolve(t *testing.T) *ResolveResult {
	t.Helper()
	res, err := f.resolver.ResolveCommits(context.Background(), f.repoID, f.tag, "r")
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func hashOf(prefix string) string {
	return prefix + strings.Repeat("0", 40-len(prefix))
}

// 0.29.331 (the sunpy data test, 0.29.235 against 0.29.330: rajul and
// zacharyburnett). A commit whose address names a row the store already
// holds (the database hit) attributes the commit to that row; the row's
// GitHub mirror profile (gh_avatar_url, gh_url, gh_html_url) is copied from
// the identity row of the account its mirror names, as the API arm's upsert
// copies it. Before, the database hit wrote nothing, and a row the staged
// processor's resolver had given a login and a number (it writes those, not
// the profile) kept an empty avatar and empty profile urls, where 0.29.235
// (whose lookup did not find such a row and asked the API) filled them.
func TestADatabaseHitCopiesTheMirrorAccountsProfile(t *testing.T) {
	ctx := context.Background()

	// The shape the data test met: the staged processor's resolver writes
	// the row, its mirror's login and number, and the account's identity row
	// with the avatar and the profile url; the commit's address is the row's.
	t.Run("a row the staged processor's resolver wrote", func(t *testing.T) {
		f := newProfileFixture(t)
		n := f.number(1)
		login, email := f.tag+"-staged", f.tag+"-staged@example.org"
		id, err := db.NewContributorResolver(f.resolver.store).Resolve(ctx, int16(model.PlatformGitHub), n, login, "A Person", email,
			"https://avatars.example.org/u/staged", "https://api.example.org/users/staged", "NODE_STAGED", "User")
		if err != nil {
			t.Fatal(err)
		}
		*f.ids = append(*f.ids, id)
		if got, want := f.profile(t, id), fmt.Sprintf("%s|%d|||", login, n); got != want {
			t.Fatalf("the seeded row is %q, want %q: the staged resolver's write is not the shape this test is about", got, want)
		}
		var identityAvatar string
		if err := f.pool.QueryRow(ctx, `SELECT COALESCE(avatar_url,'') FROM aveloxis_data.contributor_identities WHERE platform_id = 1 AND platform_user_id = $1`, n).Scan(&identityAvatar); err != nil {
			t.Fatal(err)
		}
		if identityAvatar != "https://avatars.example.org/u/staged" {
			t.Fatalf("the seeded identity row's avatar is %q: the staged resolver's write is not the shape this test is about", identityAvatar)
		}
		f.commit(t, hashOf("aa1"), email, "")
		f.commit(t, hashOf("aa2"), email, "")
		res := f.resolve(t)
		if res.ResolvedDBHit != 2 || res.ResolvedAPI != 0 {
			t.Fatalf("db_hit=%d api=%d, want 2 and 0: the commits must reach the database arm", res.ResolvedDBHit, res.ResolvedAPI)
		}
		want := fmt.Sprintf("%s|%d|https://avatars.example.org/u/staged|https://api.example.org/users/staged|https://api.example.org/users/staged", login, n)
		if got := f.profile(t, id); got != want {
			t.Errorf("after the run the row is %q, want %q", got, want)
		}
		if got := f.authorOf(t, hashOf("aa1")); got != id {
			t.Errorf("the commit is attributed to %q, want %s", got, id)
		}
	})

	// The row and its identity row seeded as such; the author's commits come
	// from two addresses (the row's own and an alias), so the run's caches
	// replay the row for most of them: one copy statement for the row.
	t.Run("an empty mirror is filled once per row per run", func(t *testing.T) {
		f := newProfileFixture(t)
		n := f.number(2)
		login, email, alias := f.tag+"-empty", f.tag+"-empty@example.org", f.tag+"-empty-alias@example.org"
		id := f.mirrorRow(t, login, n, email, "", "", 0)
		f.identity(t, id, n, login, "https://avatars.example.org/u/empty", "https://api.example.org/users/empty")
		if _, err := f.pool.Exec(ctx, `INSERT INTO aveloxis_data.contributors_aliases (cntrb_id, canonical_email, alias_email, cntrb_active)
			VALUES ($1::uuid, $2, $3, 1)`, id, email, alias); err != nil {
			t.Fatal(err)
		}
		for _, h := range []string{"bb1", "bb2", "bb3"} {
			f.commit(t, hashOf(h), email, "")
		}
		f.commit(t, hashOf("bb4"), alias, "")
		res := f.resolve(t)
		if res.ResolvedDBHit != 4 {
			t.Fatalf("db_hit=%d, want 4", res.ResolvedDBHit)
		}
		want := fmt.Sprintf("%s|%d|https://avatars.example.org/u/empty|https://api.example.org/users/empty|https://api.example.org/users/empty", login, n)
		if got := f.profile(t, id); got != want {
			t.Errorf("after the run the row is %q, want %q", got, want)
		}
		if res.ProfileCopyChecks != 1 {
			t.Errorf("the run sent %d profile copies for one row, want 1", res.ProfileCopyChecks)
		}
		if !strings.Contains(f.logs.String(), "db_hit_profile_copy_checks=1") {
			t.Errorf("the run's line does not report the copies:\n%s", f.logs.String())
		}
	})

	t.Run("a stored value is kept", func(t *testing.T) {
		f := newProfileFixture(t)
		n := f.number(3)
		login, email := f.tag+"-kept", f.tag+"-kept@example.org"
		id := f.mirrorRow(t, login, n, email, "https://avatars.example.org/u/stored", "https://api.example.org/users/stored", 0)
		f.identity(t, id, n, login, "https://avatars.example.org/u/identity", "https://api.example.org/users/identity")
		f.commit(t, hashOf("cc1"), email, "")
		f.resolve(t)
		want := fmt.Sprintf("%s|%d|https://avatars.example.org/u/stored|https://api.example.org/users/stored|https://api.example.org/users/stored", login, n)
		if got := f.profile(t, id); got != want {
			t.Errorf("after the run the row is %q, want its stored values %q", got, want)
		}
	})

	// The row carries an identity row of another account (one the address
	// search attached, kept by decision) and none of its mirror's: nothing is
	// copied, and the mirror's login and number stay.
	t.Run("another account's identity row gives nothing", func(t *testing.T) {
		f := newProfileFixture(t)
		n, other := f.number(4), f.number(5)
		login, email := f.tag+"-other", f.tag+"-other@example.org"
		id := f.mirrorRow(t, login, n, email, "", "", 0)
		f.identity(t, id, other, login+"-b", "https://avatars.example.org/u/b", "https://api.example.org/users/b")
		f.commit(t, hashOf("dd1"), email, "")
		res := f.resolve(t)
		if res.ResolvedDBHit != 1 {
			t.Fatalf("db_hit=%d, want 1", res.ResolvedDBHit)
		}
		if got, want := f.profile(t, id), fmt.Sprintf("%s|%d|||", login, n); got != want {
			t.Errorf("after the run the row is %q, want %q: another account's profile was copied", got, want)
		}
	})

	// A soft-deleted row is no attribution target and is never written: its
	// address names no row (FindContributorByEmail reads live rows), and the
	// copy's own WHERE refuses it (pinned on the store in internal/db).
	t.Run("a soft-deleted row is never written", func(t *testing.T) {
		f := newProfileFixture(t)
		n := f.number(6)
		login, email := f.tag+"-gone", f.tag+"-gone@example.org"
		id := f.mirrorRow(t, login, n, email, "", "", 1)
		f.identity(t, id, n, login, "https://avatars.example.org/u/gone", "https://api.example.org/users/gone")
		f.commit(t, hashOf("ee1"), email, "")
		f.resolve(t)
		if got, want := f.profile(t, id), fmt.Sprintf("%s|%d|||", login, n); got != want {
			t.Errorf("after the run the soft-deleted row is %q, want %q", got, want)
		}
		if got := f.authorOf(t, hashOf("ee1")); got != "" {
			t.Errorf("the commit is attributed to the soft-deleted row %q", got)
		}
	})

	// The positive pin: the API arm (the commit lookup answers for an
	// account whose row no address of the commit names) still writes the
	// account's row and copies the profile from its identity row as before.
	// A later commit from another address of that row (a database hit) asks
	// no second copy for it in the run.
	t.Run("the API arm still copies", func(t *testing.T) {
		f := newProfileFixture(t)
		n := f.number(7)
		login, email, second := f.tag+"-api", f.tag+"-api@example.org", f.tag+"-api-second@example.org"
		row, err := db.GitHubUserContributorID(n)
		if err != nil {
			t.Fatal(err)
		}
		*f.ids = append(*f.ids, row)
		// The account's row with its identity row and an empty profile,
		// under no address of the commit: the database arm misses, the API
		// arm answers, and its upsert writes this row.
		if _, err := f.pool.Exec(ctx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, gh_login, gh_user_id)
			VALUES ($1::uuid, $2, $4, $2, $3)`, row, login, n, second); err != nil {
			t.Fatal(err)
		}
		f.identity(t, row, n, login, "https://avatars.example.org/u/api", "https://api.example.org/users/api")
		f.commit(t, hashOf("ff1"), email, "")
		f.commit(t, hashOf("ff2"), email, "")
		// Resolved after ff1 and ff2 (the run goes in hash order).
		f.commit(t, hashOf("ff3"), second, "")
		f.api[hashOf("ff1")] = struct {
			login  string
			number int64
		}{login, n}
		res := f.resolve(t)
		if res.ResolvedAPI != 1 || res.ResolvedDBHit != 2 {
			t.Fatalf("api=%d db_hit=%d, want 1 and 2 (ff2 from the run's cache, ff3 from the store)", res.ResolvedAPI, res.ResolvedDBHit)
		}
		want := fmt.Sprintf("%s|%d|https://avatars.example.org/u/api|https://api.example.org/users/api|https://api.example.org/users/api", login, n)
		if got := f.profile(t, row); got != want {
			t.Errorf("after the run the row is %q, want %q", got, want)
		}
		if res.ProfileCopyChecks != 0 {
			t.Errorf("the run sent %d database-hit copies for a row its upsert had written, want 0", res.ProfileCopyChecks)
		}
	})
}
