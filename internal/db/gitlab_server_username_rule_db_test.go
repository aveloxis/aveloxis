// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// One rule for the gl_* mirror (review round 1 of 0.29.296, A1): an
// observation of a GitLab server other than 2 writes the row's gl_* mirror
// only when the row's gl_id holds no number (NULL or not positive). gl_id is
// server 2's, so a row that holds a server-2 account keeps that account's
// username, URL, avatar, name and state; a row with no server-2 account shows
// the most recently observed GitLab username. An observation of server 2
// behaves exactly as before.
//
// Before the rule the batch's relabel tested the GitLab FAMILY, so a server-198
// observation of the second account a row carries overwrote server 2's
// username while gl_id stayed server 2's, and a later server-2 batch under the
// same login never put it back (its login equals cntrb_login: no relabel).

import (
	"context"
	"strconv"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

func TestASecondGitLabServerNeverOverwritesServer2sMirror(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	ensureTestPlatform(t, store, secondGitLabServer)
	tag := pathsTag("glrule")
	g := mixGitLabNumber(t, store, 1_400_000, 100_000)
	h := mixGitLabNumber(t, store, 1_500_000, 100_000)
	row := detID(int16(model.PlatformGitLab), g)
	login := tag + "-L"

	// The row of server 2's user g, which also carries server 198's user h
	// (one person, two servers' accounts). Its gl_* mirror is g's, except
	// for the columns left empty, which no write of h may fill either.
	seedRow(t, store, row, login, tag+"@example.org", 0, nil, g, "", login)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.contributors
		SET gl_web_url = '', gl_avatar_url = '', gl_full_name = '', gl_state = '' WHERE cntrb_id = $1::uuid`, row)
	seedIdentity(t, store, row, model.PlatformGitLab, g, login, tag+"@example.org")
	seedIdentity(t, store, row, secondGitLabServer, h, login, tag+"@example.org")

	mirror := func() string {
		t.Helper()
		return pathsText(t, store, `SELECT concat_ws('|', COALESCE(gl_id::text, 'null'), COALESCE(gl_username, ''),
			COALESCE(gl_web_url, ''), COALESCE(gl_avatar_url, ''), COALESCE(gl_full_name, ''), COALESCE(gl_state, ''), cntrb_login)
			FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row)
	}
	batch := func(p model.Platform, uid int64, l string) {
		t.Helper()
		if err := store.UpsertContributorBatch(ctx, []model.Contributor{{
			Login: l, Identities: []model.ContributorIdentity{{
				Platform: p, UserID: uid, Login: l,
				URL: "https://example.invalid/" + l, AvatarURL: "https://example.invalid/a/" + l,
				Name: "Name " + l, State: "active",
			}},
		}}); err != nil {
			t.Fatalf("UpsertContributorBatch of platform %d's user %d under %q: %v", p, uid, l, err)
		}
	}
	want := func(when, w string) {
		t.Helper()
		if got := mirror(); got != w {
			t.Errorf("%s: gl_id|gl_username|gl_web_url|gl_avatar_url|gl_full_name|gl_state|cntrb_login = %q, want %q", when, got, w)
		}
	}
	itsOwn := func(uid int64) string { return strconv.FormatInt(uid, 10) }

	// Server 198's h, renamed: the relabel reaches the row (its identity
	// row is there) and must keep server 2's username; the fill must not
	// put h's URL, avatar, name or state beside g's number.
	batch(secondGitLabServer, h, login+"-s198")
	want("after server 198's user under another login", itsOwn(g)+"|"+login+"||||"+"|"+login)
	if got := ownerOf(t, store, secondGitLabServer, h); got != row {
		t.Errorf("server 198's user %d's identity row is on %q, want %s (the row it was seeded on)", h, got, row)
	}

	// Server 2's g under its own login: unchanged, as before the rule.
	batch(model.PlatformGitLab, g, login)
	want("after server 2's user under the row's login", itsOwn(g)+"|"+login+"|https://example.invalid/"+login+"|https://example.invalid/a/"+login+"|Name "+login+"|active|"+login)

	// Server 2's g renamed: server 2 still relabels its own username.
	batch(model.PlatformGitLab, g, login+"-renamed")
	want("after server 2's user renamed", itsOwn(g)+"|"+login+"-renamed|https://example.invalid/"+login+"|https://example.invalid/a/"+login+"|Name "+login+"|active|"+login)
}

// The other side of the rule: a row with no server-2 account (gl_id NULL)
// takes a server-198 rename, the operator's choice of 2026-12-02 for such a
// row (the most recently observed GitLab username).
func TestASecondGitLabServerRenamesARowWithNoServer2Account(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	ensureTestPlatform(t, store, secondGitLabServer)
	tag := pathsTag("glrule198")
	h := mixGitLabNumber(t, store, 1_600_000, 100_000)
	row := detID(int16(secondGitLabServer), h)
	login := tag + "-L"
	seedRow(t, store, row, login, tag+"@example.org", 0, nil, nil, "", login)
	seedIdentity(t, store, row, secondGitLabServer, h, login, tag+"@example.org")

	if err := store.UpsertContributorBatch(ctx, []model.Contributor{{
		Login: login + "-new", Identities: []model.ContributorIdentity{{Platform: secondGitLabServer, UserID: h, Login: login + "-new"}},
	}}); err != nil {
		t.Fatal(err)
	}
	if got := pathsText(t, store, `SELECT COALESCE(gl_username, '') || '|' || COALESCE(gl_id::text, 'null')
		FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, row); got != login+"-new|null" {
		t.Errorf("gl_username|gl_id = %q, want %q: a row with no server-2 account shows the most recently observed GitLab username", got, login+"-new|null")
	}
}
