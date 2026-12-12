// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"math"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// One rule for "a forge platform" (0.29.310, review round 2, P2-1, P2-2):
// the observation a batch entry carries is its first identity that is of a
// FORGE (model.Platform.IsForge, read on the identity's full platform value)
// and has a user number. Before, the platform was narrowed to int16 first
// and the forge test came after, so 65537 was read as github.com (1), 65538
// as gitlab.com (2) and 65636 as GitLab server 100; and the first numbered
// identity was taken whatever its platform, so a git-only host's (3) number
// ahead of a GitHub identity left the entry with no forge user at all (the
// GitHub identity was then "another account" and dropped). TestTheForgeUser
// KeyRefusesAPlatformThatIsNotAForge (IS-2) covers the int16 range; this one
// covers what lies past it and the order of the identities.
func TestAnObservationIsTheFirstForgeIdentityOnTheFullPlatformValue(t *testing.T) {
	const uid = 5
	pastInt16 := []model.Platform{
		65536 + model.PlatformGitHub, 65536 + model.PlatformGitLab, 65536 + model.GitLabInstanceIDMin,
		65536 + model.GitLabInstanceIDMax, 2*65536 + 1, -65536 + model.PlatformGitHub, -65536 + model.PlatformGitLab,
		math.MaxInt32, math.MinInt32 + 1, 1 << 40,
	}
	checked := 0
	for _, p := range pastInt16 {
		if p.IsForge() {
			t.Fatalf("platform %d is a forge: the fixture is wrong", p)
		}
		idents := []model.ContributorIdentity{{Platform: p, UserID: uid, Login: "x"}}
		if o := observationOf(&model.Contributor{Email: "x@example.org"}, idents); o != (observation{}) {
			t.Errorf("platform %d (int16 %d): the observation is %+v, want none (not a forge, never narrowed onto one)", p, int16(p), o)
		}
		if id := desiredCntrbIDFor(idents); id != "" {
			t.Errorf("platform %d (int16 %d): the entry derives the id %s, want none", p, int16(p), id)
		}
		checked++
	}
	// A numbered identity of a platform that is not a forge, ahead of a
	// forge's: the forge's is the observation, with its login and the
	// entry's address.
	notForges := append([]model.Platform{model.PlatformGenericGit, 0, 4, 99, 200, 255, 256, 257, 258, -1}, pastInt16...)
	for _, p := range notForges {
		for _, forge := range []model.Platform{model.PlatformGitHub, model.PlatformGitLab, model.GitLabInstanceIDMin} {
			idents := []model.ContributorIdentity{
				{Platform: p, UserID: 7, Login: "not-a-forge", Email: "nf@example.org"},
				{Platform: forge, UserID: 9, Login: "forge-user", Email: "forge@example.org"},
			}
			want := observation{platform: int16(forge), userID: 9, login: "forge-user", address: "entry@example.org"}
			if o := observationOf(&model.Contributor{Email: " entry@example.org "}, idents); o != want {
				t.Errorf("identities (%d, 7), (%d, 9): the observation is %+v, want %+v", p, forge, o, want)
			}
			if id, want := desiredCntrbIDFor(idents), PlatformUUID(int(forge), 9).String(); id != want {
				t.Errorf("identities (%d, 7), (%d, 9): the entry derives %q, want %s", p, forge, id, want)
			}
			checked++
		}
	}
	// The forges themselves are read as before: the first numbered one.
	for _, forge := range []model.Platform{model.PlatformGitHub, model.PlatformGitLab, model.GitLabInstanceIDMin, model.GitLabInstanceIDMax} {
		idents := []model.ContributorIdentity{{Platform: forge, UserID: 0, Login: "no-number"}, {Platform: forge, UserID: 11, Login: "first", Email: "first@example.org"}, {Platform: model.PlatformGitHub, UserID: 12}}
		want := observation{platform: int16(forge), userID: 11, login: "first", address: "first@example.org"}
		if o := observationOf(nil, idents); o != want {
			t.Errorf("forge %d: the observation is %+v, want %+v", forge, o, want)
		}
		checked++
	}
	srctest.MinCount(t, "identity lists checked", checked, 50)
}
