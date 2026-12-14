// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The automation-phantom heal soft-deletes contributor rows that were
// minted for a relay or list address, and takes their attributions away. It
// knew such a row by "the address is an automation address and the three
// login columns are empty". That also describes a NUMBERED forge user whose
// login columns are empty: a machine account (its address carries "[bot]"
// or "noreply") stored at its forge user id with no login of its own, which
// is the row a later release writes when another row already holds the
// login. A row with a forge user number, on the row or on an identity row,
// is somebody the forge named and is never a phantom.
//
// What the heal does to a row with NO number is unchanged, and pinned here:
// an email-only row with an automation address is a phantom, one with an
// ordinary address is not.
func TestAutomationPhantomHealNeverTakesANumberedForgeUser(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	tag := pathsTag("phantom")
	uid := time.Now().UnixNano()%1_000_000_000 + 9_600_000_000
	relay := func(suffix string) string { return tag + suffix + "-noreply@example.org" }
	repoID, _, _ := pathsRepo(t, store, "phantom", "aveloxis_data.issues")

	type row struct {
		name, email    string
		cntrb          string
		gh, gl         string
		ghUserID, glID any
		identity       model.Platform // an identity row on this forge...
		identityUserID int64          // ...with this user id
		deleted        int
		phantom        bool
		id             string
	}
	rows := []*row{
		// (i) No number anywhere: what the heal was written for.
		{name: "email-only, automation address", email: relay("-i"), phantom: true},
		{name: "email-only, ordinary address", email: tag + "-person@example.org"},
		{name: "user id 0 is no number", email: relay("-zero"), ghUserID: int64(0), glID: int64(0), phantom: true},
		{name: "an identity row with user id 0 is no number", email: relay("-idzero"), identity: model.PlatformGitHub, phantom: true},
		// (ii) A number and three empty login columns.
		{name: "GitHub user id on the row", email: relay("-gh"), ghUserID: uid + 1},
		{name: "GitLab user id on the row", email: relay("-gl"), glID: uid + 2},
		{name: "GitHub identity row", email: relay("-ghid"), identity: model.PlatformGitHub, identityUserID: uid + 3},
		{name: "GitLab identity row", email: relay("-glid"), identity: model.PlatformGitLab, identityUserID: uid + 4},
		{name: "numbered and already soft-deleted", email: relay("-gone"), ghUserID: uid + 5, deleted: 1},
		// (iii) A number, an empty cntrb_login and a forge login column.
		{name: "GitHub user id and gh_login", email: relay("-ghlogin"), gh: tag + "-gh", ghUserID: uid + 6},
		{name: "GitLab user id and gl_username", email: relay("-gllogin"), gl: tag + "-gl", glID: uid + 7},
		// A login on any of the three columns and no number: it never
		// matched, and must not start to.
		{name: "cntrb_login only", email: relay("-login"), cntrb: tag + "-login"},
		{name: "gh_login only", email: relay("-ghonly"), gh: tag + "-ghonly"},
		{name: "gl_username only", email: relay("-glonly"), gl: tag + "-glonly"},
	}
	for i, r := range rows {
		if err := store.pool.QueryRow(ctx, `
			INSERT INTO aveloxis_data.contributors
				(cntrb_login, gh_login, gl_username, gh_user_id, gl_id, cntrb_email, cntrb_canonical, cntrb_deleted)
			VALUES ($1, $2, $3, $4, $5, $6, $6, $7) RETURNING cntrb_id::text`,
			r.cntrb, r.gh, r.gl, r.ghUserID, r.glID, r.email, r.deleted).Scan(&r.id); err != nil {
			t.Fatalf("seed %q: %v", r.name, err)
		}
		id := r.id
		t.Cleanup(func() {
			c := context.Background()
			// The issues first: this cleanup runs before the repository's (it is
			// registered later), and an issue that still names the row would
			// make the delete of the row fail and leave it behind.
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.issues WHERE reporter_id = $1::uuid`, id)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributors_aliases WHERE cntrb_id = $1::uuid`, id)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid`, id)
			cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id)
		})
		if r.identity != 0 {
			mustExecRetry(ctx, t, store, `
				INSERT INTO aveloxis_data.contributor_identities (cntrb_id, platform_id, platform_user_id, login)
				VALUES ($1::uuid, $2, $3, '')
				ON CONFLICT (platform_id, platform_user_id) DO UPDATE SET cntrb_id = EXCLUDED.cntrb_id`,
				r.id, int16(r.identity), r.identityUserID)
		}
		mustExecRetry(ctx, t, store, `
			INSERT INTO aveloxis_data.contributors_aliases (cntrb_id, canonical_email, alias_email)
			VALUES ($1::uuid, $2, $2)`, r.id, r.email)
		mustExecRetry(ctx, t, store, `
			INSERT INTO aveloxis_data.issues (repo_id, platform_issue_id, issue_number, reporter_id, created_at)
			VALUES ($1, $2, $3, $4::uuid, NOW())`, repoID, repoID*1000+int64(i), i+1, r.id)
	}

	if err := store.HealAutomationPhantomContributors(ctx); err != nil {
		t.Fatal(err)
	}

	for _, r := range rows {
		var deleted, aliases, reported int
		if err := store.pool.QueryRow(ctx, `
			SELECT COALESCE(c.cntrb_deleted, 0),
			       (SELECT count(*) FROM aveloxis_data.contributors_aliases a WHERE a.cntrb_id = c.cntrb_id),
			       (SELECT count(*) FROM aveloxis_data.issues i WHERE i.reporter_id = c.cntrb_id AND i.repo_id = $2)
			  FROM aveloxis_data.contributors c WHERE c.cntrb_id = $1::uuid`, r.id, repoID).Scan(&deleted, &aliases, &reported); err != nil {
			t.Fatalf("%s: %v", r.name, err)
		}
		if r.phantom {
			if deleted != 1 || aliases != 0 || reported != 0 {
				t.Errorf("%s: a phantom must be soft-deleted with its alias and attribution taken away; got cntrb_deleted=%d, %d alias(es), %d issue(s) reported", r.name, deleted, aliases, reported)
			}
			continue
		}
		if deleted != r.deleted {
			t.Errorf("%s: cntrb_deleted = %d after the heal, was %d: the row is not a phantom", r.name, deleted, r.deleted)
		}
		if aliases != 1 {
			t.Errorf("%s: the heal dropped its address alias (%d left, want 1): the row is not a phantom", r.name, aliases)
		}
		if reported != 1 {
			t.Errorf("%s: the heal took its issue away (%d left, want 1): the row is not a phantom", r.name, reported)
		}
	}
}
