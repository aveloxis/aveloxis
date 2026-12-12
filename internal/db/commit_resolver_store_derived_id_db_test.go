// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
)

// UpsertContributorFull writes the row of the GitHub account it is given,
// and that row's id is the account's derived id (0.29.309, review round 1,
// IS-3; SR-18: the owning layer enforces it). Before, the id was the
// caller's: given any other id with a number, it made a row at that id with
// the account's identity row on it, and the account's own derived id stayed
// free for a second row. Both callers derive the id (the commit resolver
// through GitHubUserContributorID, the mailing-list link through the key);
// a mismatch is refused with a typed error and nothing is written. A call
// with no number (the mailing-list link by login alone) names its row by
// the id the caller found, as before.
func TestUpsertContributorFullRefusesAnIDThatIsNotTheAccounts(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	login := pathsTag("full-derived")
	t.Cleanup(func() { removeCountRows(store, login) })
	uid := smallUserID()
	own := GithubUUID(uid).String()
	removeContributors(t, store, own)

	for _, other := range []string{
		uuid.New().String(),                       // a random id
		PlatformUUID(2, uid).String(),             // the same number's id on GitLab
		GithubUUID(uid + 1).String(),              // another account's id
		strings.ToUpper(GithubUUID(uid).String()), // the account's own id, in capitals: the same id
	} {
		created, got, err := store.UpsertContributorFull(ctx, other, login, uid, "")
		if strings.EqualFold(other, own) {
			if err != nil || got != own {
				t.Errorf("the account's own id spelled %s: (%v, %q, %v), want it written at %s", other, created, got, err, own)
			}
			continue
		}
		if !errors.Is(err, ErrContributorIDNotTheAccounts) || got != "" || created {
			t.Errorf("id %s for GitHub account %d: (%v, %q, %v), want nothing written and ErrContributorIDNotTheAccounts", other, uid, created, got, err)
		}
		if n := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, other); n != 0 {
			t.Errorf("a row was made at %s for GitHub account %d, whose id is %s", other, uid, own)
		}
	}
	if owner := pathsText(t, store, `SELECT cntrb_id::text FROM aveloxis_data.contributor_identities WHERE platform_id = 1 AND platform_user_id = $1`, uid); owner != own {
		t.Errorf("GitHub account %d's identity row is on %q, want its own row %s", uid, owner, own)
	}
}
