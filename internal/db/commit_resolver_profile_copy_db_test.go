// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"strconv"
	"testing"

	"github.com/google/uuid"
)

// 0.29.331. The commit resolver's profile copy (backfillGHColumns, run after
// UpsertContributorFull and, through FillGitHubMirrorProfile, on a database
// hit) never writes a soft-deleted row: a merge's loser is no attribution
// target, and the guard is in the statement's own WHERE so that a merge that
// soft-deleted the row while the copy waited for its lock is seen. A live
// row with the same seed is filled, so the guard is the only difference.
func TestTheProfileCopyNeverWritesASoftDeletedRow(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		deleted int
		want    string
	}{
		{"a live row is filled", 0, "https://example.org/avatar|https://example.org/profile|https://example.org/profile"},
		{"a soft-deleted row is not written", 1, "||"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tag, n := pathsTag("profile-copy-deleted"), smallUserID()
			row := uuid.New().String()
			seedRow(t, store, row, tag, tag+"@example.org", tc.deleted, n, nil, tag, "")
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, avatar_url, profile_url)
				VALUES ($1::uuid, 1, $2, $3, 'https://example.org/avatar', 'https://example.org/profile')`, row, n, tag)
			store.backfillGHColumns(ctx, row)
			got := pathsText(t, store, `SELECT COALESCE(gh_avatar_url,'')||'|'||COALESCE(gh_url,'')||'|'||COALESCE(gh_html_url,'') FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row)
			if got != tc.want {
				t.Errorf("after the copy the row's profile is %q, want %q", got, tc.want)
			}
		})
	}
}

// FillGitHubMirrorProfile is the copy itself (the collector's handle on
// backfillGHColumns, SR-17): it fills an empty mirror profile from the
// identity row of the mirror's number, keeps a stored value, takes nothing
// from another number's identity row, and never writes gh_login or
// gh_user_id.
func TestFillGitHubMirrorProfileIsTheResolversCopy(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	read := func(t *testing.T, row string) string {
		t.Helper()
		return pathsText(t, store, `SELECT COALESCE(gh_login,'')||'|'||COALESCE(gh_user_id::text,'')||'|'||COALESCE(gh_avatar_url,'')||'|'||COALESCE(gh_url,'')||'|'||COALESCE(gh_html_url,'')
			FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row)
	}
	t.Run("an empty profile is filled from the mirror's account", func(t *testing.T) {
		tag, n, other := pathsTag("fill-mirror"), smallUserID(), smallUserID()
		row := uuid.New().String()
		seedRow(t, store, row, tag, "", 0, n, nil, tag, "")
		// The other account's identity row first, so that a join taking the
		// first row it meets would meet it.
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, avatar_url, profile_url)
			VALUES ($1::uuid, 1, $2, $3, 'https://example.org/b-avatar', 'https://example.org/b')`, row, other, tag+"-b")
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, avatar_url, profile_url)
			VALUES ($1::uuid, 1, $2, $3, 'https://example.org/a-avatar', 'https://example.org/a')`, row, n, tag)
		store.FillGitHubMirrorProfile(ctx, row)
		if got, want := read(t, row), tag+"|"+strconv.FormatInt(n, 10)+"|https://example.org/a-avatar|https://example.org/a|https://example.org/a"; got != want {
			t.Errorf("the row is %q, want %q", got, want)
		}
	})
	t.Run("a stored value is kept", func(t *testing.T) {
		tag, n := pathsTag("fill-mirror-kept"), smallUserID()
		row := uuid.New().String()
		seedRow(t, store, row, tag, "", 0, n, nil, tag, "")
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors SET gh_avatar_url = 'https://example.org/stored' WHERE cntrb_id = $1::uuid`, row)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, avatar_url, profile_url)
			VALUES ($1::uuid, 1, $2, $3, 'https://example.org/identity', 'https://example.org/p')`, row, n, tag)
		store.FillGitHubMirrorProfile(ctx, row)
		if got, want := read(t, row), tag+"|"+strconv.FormatInt(n, 10)+"|https://example.org/stored|https://example.org/p|https://example.org/p"; got != want {
			t.Errorf("the row is %q, want %q", got, want)
		}
	})
	t.Run("another number's identity row alone gives nothing, and no number is written", func(t *testing.T) {
		tag, other := pathsTag("fill-mirror-none"), smallUserID()
		row := uuid.New().String()
		// No number in the mirror: the identity row's number must not reach
		// gh_user_id or gh_login, and no profile is copied.
		seedRow(t, store, row, tag, "", 0, nil, nil, "", "")
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login, avatar_url, profile_url)
			VALUES ($1::uuid, 1, $2, $3, 'https://example.org/n-avatar', 'https://example.org/n')`, row, other, tag)
		store.FillGitHubMirrorProfile(ctx, row)
		if got := read(t, row); got != "||||" {
			t.Errorf("the row is %q, want nothing written", got)
		}
	})
}
