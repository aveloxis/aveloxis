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

// The mixes and the adoption tests seed GitLab accounts whose numbers are
// small on purpose (a GitLab-derived contributor id has the 4-byte layout).
// They used to draw them as `400_000 + round + n%100_000` from a clock-based
// n: on a clock with nanosecond resolution (Linux, CI) two of 200 rounds pick
// the same number about one run in five, and the second seedIdentity of that
// number fails on the unique (platform_id, platform_user_id) key (PR #264,
// both migrate jobs). macOS's clock ticks in microseconds, which made the
// draws nearly increasing, so the collision never showed locally.
// freshGitLabTestNumber hands out a number no row of the database holds and
// that this process has not handed out before.

var (
	testGitLabNumbersMu   sync.Mutex
	testGitLabNumbersUsed = map[int64]bool{}
)

// secondGitLabServer is the platform_id the tests give a second GitLab
// server (inside model.GitLabInstanceIDMin..Max, as the forge-instances release numbers them).
// Its platforms row is seeded by the test that uses it (ensureTestPlatform):
// nothing on this release registers one.
const secondGitLabServer model.Platform = 198

// ensureTestPlatform seeds the platforms row a test's identity rows of
// platform p reference. It is left in place: the per-package database is
// the test run's own, and identity rows of other tests may reference it.
func ensureTestPlatform(t *testing.T, store *PostgresStore, p model.Platform) {
	t.Helper()
	mustExecRetry(context.Background(), t, store, `
		INSERT INTO aveloxis_data.platforms (platform_id, platform_name)
		VALUES ($1, $2) ON CONFLICT (platform_id) DO NOTHING`, int16(p), fmt.Sprintf("_test GitLab server %d", p))
}

// freshGitLabTestNumber returns the first number draw gives that is not an
// identity row's GitLab number, on server 2 or on the tests' second server
// (secondGitLabServer), not the id derived for it on either server of a
// contributor row, and not a number this process handed out already: the
// mixes give one number to an account of each server. It fails the test
// after many draws in a row are taken (the range is then too small).
func freshGitLabTestNumber(t *testing.T, store *PostgresStore, draw func() int64) int64 {
	t.Helper()
	const attempts = 10_000
	testGitLabNumbersMu.Lock()
	defer testGitLabNumbersMu.Unlock()
	for i := 0; i < attempts; i++ {
		n := draw()
		if n <= 0 || testGitLabNumbersUsed[n] {
			continue
		}
		var taken bool
		if err := store.pool.QueryRow(context.Background(), `
			SELECT EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities
			               WHERE platform_id IN ($1, $4) AND platform_user_id = $2)
			    OR EXISTS (SELECT 1 FROM aveloxis_data.contributors WHERE cntrb_id IN ($3::uuid, $5::uuid))`,
			int16(model.PlatformGitLab), n, PlatformUUID(int(model.PlatformGitLab), n).String(),
			int16(secondGitLabServer), PlatformUUID(int(secondGitLabServer), n).String()).Scan(&taken); err != nil {
			t.Fatalf("freshGitLabTestNumber: %v", err)
		}
		if taken {
			continue
		}
		testGitLabNumbersUsed[n] = true
		return n
	}
	t.Fatalf("freshGitLabTestNumber: %d draws in a row were taken: widen the range", attempts)
	return 0
}

// mixGitLabNumber is the mixes' draw: a number in [base, base+span).
func mixGitLabNumber(t *testing.T, store *PostgresStore, base, span int64) int64 {
	t.Helper()
	return freshGitLabTestNumber(t, store, func() int64 { return base + smallUserID()%span })
}

// The allocator skips a number an identity row holds, one a contributor row
// sits at the derived id of, and one it handed out before, whatever the draw
// repeats: the shape of the PR #264 failure (two rounds drawing one number).
func TestTheTestGitLabNumbersAreNeverTakenTwice(t *testing.T) {
	store := openTestStore(t)
	tag := pathsTag("gl-numbers")
	base := 7_000_000 + smallUserID()%1_000_000
	held, atDerived, handed, free := base, base+1, base+2, base+3
	x := adoptionHolder(t, store, tag, held)
	seedIdentity(t, store, x, model.PlatformGitLab, held, tag, tag+"-a@example.org")
	seedRow(t, store, PlatformUUID(int(model.PlatformGitLab), atDerived).String(), "", tag+"-b@example.org", 0, nil, nil, "", "")
	t.Cleanup(func() {
		removeContributors(t, store, x, PlatformUUID(int(model.PlatformGitLab), atDerived).String())
	})

	first := freshGitLabTestNumber(t, store, func() int64 { return handed })
	if first != handed {
		t.Fatalf("a free number came back as %d, want %d", first, handed)
	}
	seq := []int64{held, atDerived, handed, held, free}
	i := 0
	got := freshGitLabTestNumber(t, store, func() int64 { v := seq[i%len(seq)]; i++; return v })
	if got != free {
		t.Fatalf("got %d, want %d: a number held by an identity row (%d), at a derived id (%d) or handed out before (%d) was returned", got, free, held, atDerived, handed)
	}
	if i != 5 {
		t.Fatalf("took %d draws, want 5 (the first four are taken)", i)
	}
}
