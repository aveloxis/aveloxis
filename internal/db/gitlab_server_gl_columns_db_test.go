// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The forge-instances release's mirror rule, ported with its test (feat/gitlab-multitenancy's
// TestGitLabInstanceIdentityFillsGlColumnsButGlIDOnlyForInstance2, adapted
// to this branch's writers; summary/77 §1 item 3, the operator's choice of
// 2026-12-02): the gl_* columns mirror a GitLab identity of ANY server, so
// a second server's user's username, URL, avatar, name and state reach the
// contributor row the display and bot filters read; gl_id is written only
// for server 2 (platform_id 2): a numeric user id is meaningful only
// together with its server, and the column has no server beside it.
//
// The same number is given to an account of each server: two people, two
// rows, ids that differ in byte 0.

import (
	"context"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

func TestGitLabInstanceIdentityFillsGlColumnsButGlIDOnlyForInstance2(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	ensureTestPlatform(t, store, secondGitLabServer)
	n := mixGitLabNumber(t, store, 1_200_000, 100_000)
	tag := pathsTag("glcols")
	t.Cleanup(func() { removeCountRows(store, tag) })

	cases := []struct {
		login    string
		platform model.Platform
		wantGlID bool
	}{
		{tag + "-legacy", model.PlatformGitLab, true},
		{tag + "-selfhosted", secondGitLabServer, false},
	}
	for _, tc := range cases {
		ident := model.ContributorIdentity{
			Platform: tc.platform, UserID: n, Login: tc.login,
			URL: "https://example.invalid/" + tc.login, AvatarURL: "https://example.invalid/a/" + tc.login,
			Name: "Name " + tc.login, State: "active",
		}
		// Twice: the first batch makes the row (the rule-carrying mirror
		// fill), the second finds it known (the lean path's fill).
		for pass := 1; pass <= 2; pass++ {
			if err := store.UpsertContributorBatch(ctx, []model.Contributor{{
				Login: tc.login, Identities: []model.ContributorIdentity{ident},
			}}); err != nil {
				t.Fatalf("%s pass %d: UpsertContributorBatch: %v", tc.login, pass, err)
			}
		}
		id := detID(int16(tc.platform), n)
		var glID *int64
		var glUsername, glState, glWebURL, glAvatar, glName, login string
		if err := store.pool.QueryRow(ctx, `
			SELECT gl_id, COALESCE(gl_username, ''), COALESCE(gl_state, ''), COALESCE(gl_web_url, ''),
			       COALESCE(gl_avatar_url, ''), COALESCE(gl_full_name, ''), cntrb_login
			FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id,
		).Scan(&glID, &glUsername, &glState, &glWebURL, &glAvatar, &glName, &login); err != nil {
			t.Fatalf("%s: the row at the derived id %s of platform %d: %v", tc.login, id, tc.platform, err)
		}
		if login != tc.login {
			t.Errorf("platform %d: the row at %s has the login %q, want %q", tc.platform, id, login, tc.login)
		}
		if glUsername != tc.login || glState != "active" || glWebURL != ident.URL || glAvatar != ident.AvatarURL || glName != ident.Name {
			t.Errorf("platform %d: gl_username=%q gl_state=%q gl_web_url=%q gl_avatar_url=%q gl_full_name=%q, want the identity's for every GitLab server",
				tc.platform, glUsername, glState, glWebURL, glAvatar, glName)
		}
		if tc.wantGlID && (glID == nil || *glID != n) {
			t.Errorf("platform 2: gl_id = %v, want %d", glID, n)
		}
		if !tc.wantGlID && glID != nil {
			t.Errorf("platform %d: gl_id = %d, want NULL — a user id means nothing without its server", tc.platform, *glID)
		}
		if got := ownerOf(t, store, tc.platform, n); got != id {
			t.Errorf("platform %d: user %d's identity row is on %q, want %s", tc.platform, n, got, id)
		}
	}
	if a, b := detID(int16(model.PlatformGitLab), n), detID(int16(secondGitLabServer), n); a == b || a[2:] != b[2:] {
		t.Errorf("user %d of servers 2 and %d: ids %s and %s, want two that differ in byte 0 alone", n, secondGitLabServer, a, b)
	}

	// The resolver's insert follows the same rule.
	rn := mixGitLabNumber(t, store, 1_300_000, 100_000)
	rlogin := tag + "-resolved"
	got, err := NewContributorResolver(store).Resolve(ctx, int16(secondGitLabServer), rn, rlogin, "", "", "", "", "N", "User")
	if err != nil {
		t.Fatal(err)
	}
	if want := detID(int16(secondGitLabServer), rn); got != want {
		t.Errorf("the resolver put server %d's user %d on %s, want its derived id %s", secondGitLabServer, rn, got, want)
	}
	if v := pathsText(t, store, `SELECT COALESCE(gl_username, '') || '|' || COALESCE(gl_id::text, 'null') || '|' || COALESCE(gh_user_id::text, 'null')
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, got); v != rlogin+"|null|null" {
		t.Errorf("the resolver's row for server %d: gl_username|gl_id|gh_user_id = %q, want %q", secondGitLabServer, v, rlogin+"|null|null")
	}
}
