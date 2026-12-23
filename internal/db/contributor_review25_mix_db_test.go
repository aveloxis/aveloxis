// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/google/uuid"
)

// rowIsLive says whether a contributor row exists and is not soft-deleted.
func rowIsLive(t *testing.T, store *PostgresStore, id string) bool {
	t.Helper()
	return pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors WHERE cntrb_id=$1::uuid AND COALESCE(cntrb_deleted,0)=0`, id) == 1
}

// forgeAccountsOn is how many distinct accounts of one forge a row carries,
// in its mirror and its identity rows.
func forgeAccountsOn(t *testing.T, store *PostgresStore, id string, p int16) int64 {
	t.Helper()
	// The number mirror of the server: gh_user_id is platform 1's and gl_id
	// platform 2's; another server has none (the forge-instances release's rule).
	mirror := "SELECT NULL::bigint AS v WHERE FALSE"
	switch p {
	case int16(model.PlatformGitHub):
		mirror = "SELECT gh_user_id v FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid AND gh_user_id > 0"
	case int16(model.PlatformGitLab):
		mirror = "SELECT gl_id v FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid AND gl_id > 0"
	}
	return pathsInt(t, store, `SELECT COUNT(DISTINCT v) FROM (
		`+mirror+`
		UNION ALL SELECT platform_user_id FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid AND platform_id = $2 AND platform_user_id > 0) q`, id, p)
}

// review25MixRounds: as mixRounds.
const review25MixRounds = 200

// The contention mix of review 25. Per round: four GitHub accounts and two
// GitLab accounts. X, a GitLab user's row with the login and an address,
// carries that GitLab account's identity row; the second and fourth GitHub
// accounts each have a legacy pair (a random-id row with the identity row,
// the row at the derived id) that the operator command merges, in three
// batches (each a sample, then its merges) at random moments; the third
// account's old row is renamed onto the login. The commit resolver, the
// batch, the address search's link and the resolver write them, five of
// the resolvers CACHED and reused across every round. After each round
// (a batch boundary for the cached resolvers, which check the merge
// epoch): every account on exactly one live row, no identity row on a
// dead row, no row with two accounts of one forge, no writer failed, and
// each cached resolver answers a live row. Every round's accounts are
// checked again at the end.
func TestTheContentionMixOfReview25(t *testing.T) {
	review25Mix(t, review25MixRounds)
}

func review25Mix(t *testing.T, rounds int) {
	store := openTestStore(t)
	ctx := context.Background()
	w := racedWriters()
	// 19 writers, and two for the second GitLab server (summary/77).
	const writers = 21
	ensureTestPlatform(t, store, secondGitLabServer)
	sessions := make([]*PostgresStore, writers)
	bufs := make([]*bytes.Buffer, writers)
	for i := range sessions {
		sessions[i], bufs[i] = sessionStore(t, store)
	}
	// One resolver per cached-resolve slot, reused across every round.
	cached := map[int]*ContributorResolver{}
	for _, i := range []int{2, 5, 10, 13, 15} {
		cached[i] = NewContributorResolver(sessions[i])
	}
	typed := map[string]int{}
	var tmu sync.Mutex
	answer := func(err error) error {
		// The answers that write nothing. ErrAccountOnTwoLiveRows is not
		// among them: it reports the defect class the mix counts.
		for _, a := range []error{ErrContributorIsAnotherAccount, ErrAccountOnADeletedRow, ErrContributorRowIsDeleted,
			ErrAccountIsOnARowTheLinkCannotTake, ErrCollisionPairChanged} {
			if errors.Is(err, a) {
				tmu.Lock()
				typed[a.Error()]++
				tmu.Unlock()
				return nil
			}
		}
		return err
	}
	full := func(s *PostgresStore, p model.Platform, uid int64, login, addr string) error {
		_, _, err := s.UpsertContributorFull(ctx, detID(int16(p), uid), login, uid, addr)
		return answer(err)
	}
	cres := func(i int, p model.Platform, uid int64, login, addr string) (string, error) {
		return cached[i].Resolve(ctx, int16(p), uid, login, "", addr, "", "", "N", "User")
	}
	cls := map[string]int{}
	var firstBad []string
	var firstErrs []string
	merged, skipped, stale := 0, 0, 0
	var durations []time.Duration
	type acct struct {
		p   int16
		uid int64
	}
	var allAccts []acct
	for r := 0; r < rounds; r++ {
		tag := pathsTag("r25mix")
		n1, n2, n3, n4 := smallUserID(), smallUserID(), smallUserID(), smallUserID()
		g := mixGitLabNumber(t, store, 400_000, 100_000)
		g2 := mixGitLabNumber(t, store, 900_000, 50_000)
		x := adoptionHolder(t, store, tag, g)
		seedIdentity(t, store, x, model.PlatformGitLab, g, tag, tag+"-a@example.org")
		z1, z2, z4 := uuid.New().String(), uuid.New().String(), uuid.New().String()
		seedRow(t, store, z1, "", tag+"-a@example.org", 0, nil, nil, "", "")
		seedRow(t, store, z2, "", tag+"-z2@example.net", 0, nil, nil, "", "")
		seedRow(t, store, z4, "", tag+"-z4@example.net", 0, nil, nil, "", "")
		d1, d2, d3, d4 := detID(1, n1), detID(1, n2), detID(1, n3), detID(1, n4)
		seedRow(t, store, d3, tag+"-old3", tag+"-c@example.com", 0, n3, nil, tag+"-old3", "")
		seedIdentity(t, store, d3, model.PlatformGitHub, n3, tag+"-old3", "")
		// s2 is the second GitLab server's user of the number g2: ANOTHER
		// person than server 2's g2, under the same login with another
		// address (rule 2 keeps them apart). Two rows, ids that differ in
		// byte 0.
		s2 := detID(int16(secondGitLabServer), g2)
		removeContributors(t, store, d1, d2, d4, detID(2, g), detID(2, g2), s2)
		y2, y4 := uuid.New().String(), uuid.New().String()
		seedRow(t, store, y2, tag+"-y", tag+"-y@example.org", 0, nil, nil, "", "")
		seedIdentity(t, store, y2, model.PlatformGitHub, n2, tag, "")
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_user_id, gh_login) VALUES ($1::uuid, '', $2, $3)`, d2, n2, tag)
		seedRow(t, store, y4, tag+"-y4", tag+"-y4@example.org", 0, nil, nil, "", "")
		seedIdentity(t, store, y4, model.PlatformGitHub, n4, tag+"-y4", "")
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, gh_user_id, gh_login) VALUES ($1::uuid, '', $2, $3)`, d4, n4, tag+"-y4")
		rows := []string{x, z1, z2, z4, d1, d2, d3, d4, y2, y4, detID(2, g), detID(2, g2), s2}
		losers := map[string]bool{y2: true, y4: true}
		accts := []acct{{1, n1}, {1, n2}, {1, n3}, {1, n4}, {2, g}, {2, g2}, {int16(secondGitLabServer), g2}}
		allAccts = append(allAccts, accts...)
		type cachedAsk struct {
			i     int
			p     model.Platform
			uid   int64
			login string
			addr  string
		}
		asks := []cachedAsk{{2, 1, n1, tag, tag + "-a@example.org"}, {5, 1, n2, tag, tag + "-a@example.org"},
			{10, 1, n3, tag, tag + "-c@example.com"}, {13, 1, n4, tag + "-y4", ""}, {15, 2, g, tag, tag + "-a@example.org"}}
		var mmu sync.Mutex
		fns := []func() error{
			func() error { return full(sessions[0], 1, n1, tag, tag+"-a@example.org") },
			func() error { return answer(w["batch"](sessions[1], 1, n1, tag, tag+"-b@example.net")) },
			func() error { _, err := cres(2, 1, n1, tag, tag+"-a@example.org"); return answer(err) },
			func() error { return full(sessions[3], 1, n2, tag, tag+"-a@example.org") },
			func() error { return answer(w["batch"](sessions[4], 1, n2, tag, "")) },
			func() error { _, err := cres(5, 1, n2, tag, tag+"-a@example.org"); return answer(err) },
			func() error { return answer(sessions[6].LinkContributorToGitHubUser(ctx, z1, tag, n1)) },
			func() error {
				time.Sleep(time.Duration(rand.IntN(6)) * time.Millisecond)
				return answer(sessions[7].LinkContributorToGitHubUser(ctx, z2, tag, n2))
			},
			func() error { return full(sessions[8], 1, n3, tag, tag+"-c@example.com") },
			func() error { return answer(w["batch"](sessions[9], 1, n3, tag, tag+"-c@example.com")) },
			func() error { _, err := cres(10, 1, n3, tag, tag+"-c@example.com"); return answer(err) },
			func() error { return answer(sessions[11].RenameContributorGhLogin(ctx, d3, tag, n3)) },
			func() error {
				time.Sleep(time.Duration(rand.IntN(6)) * time.Millisecond)
				return answer(sessions[12].LinkContributorToGitHubUser(ctx, z4, tag+"-y4", n4))
			},
			func() error { _, err := cres(13, 1, n4, tag+"-y4", ""); return answer(err) },
			func() error { return full(sessions[14], 1, n4, tag+"-y4", tag+"-y4@example.org") },
			func() error { _, err := cres(15, 2, g, tag, tag+"-a@example.org"); return answer(err) },
			func() error { return answer(w["batch"](sessions[16], 2, g2, tag+"-g2", tag+"-g2@example.org")) },
			func() error { return answer(w["resolve"](sessions[17], 2, g2, tag+"-g2", tag+"-g2@example.org")) },
			func() error {
				return answer(w["batch"](sessions[19], secondGitLabServer, g2, tag+"-g2", tag+"-g2s@example.net"))
			},
			func() error {
				return answer(w["resolve"](sessions[20], secondGitLabServer, g2, tag+"-g2", tag+"-g2s@example.net"))
			},
			func() error {
				// The operator merge: several batches, each a sample then the
				// merges, at random moments of the round.
				for b := 0; b < 3; b++ {
					time.Sleep(time.Duration(rand.IntN(3)*b) * time.Millisecond)
					pairs, err := SampleCntrbIDCollisions(ctx, sessions[18], 100000)
					if err != nil {
						return err
					}
					time.Sleep(time.Duration(rand.IntN(2)) * time.Millisecond)
					for _, p := range pairs {
						if !losers[p.LoserID] {
							continue
						}
						err := mergeOnePair(ctx, sessions[18], p)
						mmu.Lock()
						if errors.Is(err, ErrCollisionPairChanged) {
							skipped++
						} else if err == nil {
							merged++
						}
						mmu.Unlock()
						if err := answer(err); err != nil {
							return fmt.Errorf("operator merge: %w", err)
						}
					}
				}
				return nil
			},
		}
		start := time.Now()
		errs := atOnce(fns...)
		durations = append(durations, time.Since(start))
		var why []string
		for i, err := range errs {
			if err != nil {
				cls["writer-failed"]++
				if len(firstErrs) < 6 {
					firstErrs = append(firstErrs, fmt.Sprintf("round %d writer %d: %v", r, i, err))
				}
			}
		}
		for _, a := range accts {
			if l := liveRowsOfForge(t, store, a.p, a.uid); l != 1 {
				cls["not-one-live-row"]++
				why = append(why, fmt.Sprintf("account %d:%d on %d live rows", a.p, a.uid, l))
			}
			if deadIdentities(t, store, a.p, a.uid) > 0 {
				cls["identity-on-dead-row"]++
				why = append(why, fmt.Sprintf("account %d:%d identity on a dead row", a.p, a.uid))
			}
		}
		for _, id := range rows {
			if k := forgeAccountsOn(t, store, id, 1); k > 1 {
				cls["row-with-two-github-accounts"]++
				why = append(why, fmt.Sprintf("row %s carries %d GitHub accounts", id, k))
			}
			if k := forgeAccountsOn(t, store, id, 2); k > 1 {
				cls["row-with-two-gitlab-accounts"]++
				why = append(why, fmt.Sprintf("row %s carries %d GitLab accounts", id, k))
			}
			if k := forgeAccountsOn(t, store, id, int16(secondGitLabServer)); k > 1 {
				cls["row-with-two-second-server-accounts"]++
				why = append(why, fmt.Sprintf("row %s carries %d accounts of server %d", id, k, secondGitLabServer))
			}
		}
		if a, b := ownerOf(t, store, model.PlatformGitLab, g2), ownerOf(t, store, secondGitLabServer, g2); a == "" || a == b {
			cls["two-servers-user-on-one-row"]++
			why = append(why, fmt.Sprintf("user %d of server 2 on %q and of server %d on %q", g2, a, secondGitLabServer, b))
		}
		// The end of the round is a batch boundary for the cached resolvers:
		// each checks its cache against the merge epoch (SyncMergeEpoch),
		// as the staged processor does at every batch, then is asked again.
		for _, i := range []int{2, 5, 10, 13, 15} {
			n, err := cached[i].SyncMergeEpoch(ctx)
			if err != nil {
				cls["epoch-check-failed"]++
			}
			stale += n
		}
		for _, a := range asks {
			id, err := cres(a.i, a.p, a.uid, a.login, a.addr)
			if err != nil {
				if answer(err) != nil {
					cls["cached-resolve-error"]++
				}
				continue
			}
			if !rowIsLive(t, store, id) {
				cls["cached-cntrb_id-on-dead-row"]++
				why = append(why, fmt.Sprintf("cached resolver %d answers dead row %s for %d:%d", a.i, id, a.p, a.uid))
			}
			freshID, ferr := NewContributorResolver(store).Resolve(ctx, int16(a.p), a.uid, a.login, "", a.addr, "", "", "N", "User")
			if ferr == nil && !rowIsLive(t, store, freshID) {
				cls["fresh-resolve-on-dead-row"]++
			}
		}
		if len(why) > 0 && len(firstBad) < 8 {
			firstBad = append(firstBad, fmt.Sprintf("round %d: %s", r, strings.Join(why, "; ")))
		}
	}
	// Every round's accounts again at the end (a later round's merges).
	lateBad := 0
	for _, a := range allAccts {
		if liveRowsOfForge(t, store, a.p, a.uid) != 1 || deadIdentities(t, store, a.p, a.uid) > 0 {
			lateBad++
		}
	}
	retries := 0
	for _, b := range bufs {
		retries += strings.Count(b.String(), "deadlock or serialization failure")
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	keys := make([]string, 0, len(cls))
	for k := range cls {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, cls[k]))
	}
	t.Logf("RESULT rounds=%d %s late-bad=%d merged=%d skipped=%d stale-cache-entries-dropped=%d deadlock-retries=%d typed=%v p50=%s max=%s",
		rounds, strings.Join(parts, " "), lateBad, merged, skipped, stale, retries, typed, durations[len(durations)/2], durations[len(durations)-1])
	if len(cls) != 0 || lateBad != 0 {
		t.Errorf("want 0 of every class and no late-bad account; BAD %s; ERR %s", strings.Join(firstBad, " | "), strings.Join(firstErrs, " | "))
	}
}
