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

// review28MixRounds: as mixRounds.
const review28MixRounds = 200

// The contention mix of review 28: the mix of review 25 (four GitHub and
// two GitLab accounts, every writer, the operator command in batches,
// cached resolvers reused across rounds) plus TWO collector processes, each
// with its own resolver kept across rounds and its own batch boundaries at
// random moments inside the round (a SyncMergeEpoch at each). In each batch
// a process resolves the round's accounts and writes what the commit
// resolver writes with the id it got: an alias for a fresh address and the
// canonical address. After each round every rule class of review 25's mix
// is 0, no alias is on a dead row, and each process answers a live row at
// its next batch boundary.
//
// Since review round 1 of 0.29.296 (A1) a row also holds a server-2 account
// and a server-198 account (one person on two GitLab servers), and three
// writers race on it each round: server 198's user renamed, server 2's user
// renamed and server 2's user under the row's own login. The row's gl_* mirror
// stays server 2's: gl_id its number and gl_username one of its logins, never
// the other server's (class "server-2-mirror-took-another-servers-username").
func TestTheContentionMixWithTwoCollectorProcesses(t *testing.T) {
	rounds := review28MixRounds
	store := openTestStore(t)
	ctx := context.Background()
	w := racedWriters()
	// 19 writers, two for the second GitLab server (summary/77) and three
	// for the row with an account on each GitLab server (A1).
	const writers = 24
	ensureTestPlatform(t, store, secondGitLabServer)
	sessions := make([]*PostgresStore, writers)
	bufs := make([]*bytes.Buffer, writers)
	for i := range sessions {
		sessions[i], bufs[i] = sessionStore(t, store)
	}
	procSess := make([]*PostgresStore, 2)
	procRes := make([]*ContributorResolver, 2)
	for i := range procSess {
		procSess[i], _ = sessionStore(t, store)
		procRes[i] = NewContributorResolver(procSess[i])
	}
	cached := map[int]*ContributorResolver{}
	for _, i := range []int{2, 5, 10, 13, 15} {
		cached[i] = NewContributorResolver(sessions[i])
	}
	typed := map[string]int{}
	var tmu sync.Mutex
	answer := func(err error) error {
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
	var cmu sync.Mutex
	bump := func(k string, n int) {
		cmu.Lock()
		cls[k] += n
		cmu.Unlock()
	}
	var firstBad, firstErrs []string
	merged, skipped, stale, procStale := 0, 0, 0, 0
	type acct struct {
		p   int16
		uid int64
	}
	var allAccts []acct
	for r := 0; r < rounds; r++ {
		tag := pathsTag("r28mix")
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
		// m: one person's row with server 2's g3 (its mirror) and server
		// 198's h3 (an identity row only), under one login and one address.
		g3 := mixGitLabNumber(t, store, 1_700_000, 100_000)
		h3 := mixGitLabNumber(t, store, 1_800_000, 100_000)
		m, mh := detID(2, g3), detID(int16(secondGitLabServer), h3)
		removeContributors(t, store, mh)
		seedRow(t, store, m, tag+"-m", tag+"-m@example.org", 0, nil, g3, "", tag+"-m")
		seedIdentity(t, store, m, model.PlatformGitLab, g3, tag+"-m", tag+"-m@example.org")
		seedIdentity(t, store, m, secondGitLabServer, h3, tag+"-m", tag+"-m@example.org")
		rows := []string{x, z1, z2, z4, d1, d2, d3, d4, y2, y4, detID(2, g), detID(2, g2), s2, m, mh}
		losers := map[string]bool{y2: true, y4: true}
		accts := []acct{{1, n1}, {1, n2}, {1, n3}, {1, n4}, {2, g}, {2, g2}, {int16(secondGitLabServer), g2},
			{2, g3}, {int16(secondGitLabServer), h3}}
		allAccts = append(allAccts, accts...)
		type ask struct {
			p     model.Platform
			uid   int64
			login string
			addr  string
		}
		asks := []ask{{1, n1, tag, tag + "-a@example.org"}, {1, n2, tag, tag + "-a@example.org"},
			{1, n3, tag, tag + "-c@example.com"}, {1, n4, tag + "-y4", ""}}
		var mmu sync.Mutex
		process := func(pi int) func() error {
			return func() error {
				for b := 0; b < 4; b++ {
					time.Sleep(time.Duration(rand.IntN(4)) * time.Millisecond)
					n, err := procRes[pi].SyncMergeEpoch(ctx)
					if err != nil {
						return fmt.Errorf("process %d epoch: %w", pi, err)
					}
					mmu.Lock()
					procStale += n
					mmu.Unlock()
					for k, a := range asks {
						id, err := procRes[pi].Resolve(ctx, int16(a.p), a.uid, a.login, "", a.addr, "", "", "N", "User")
						if err != nil {
							if answer(err) != nil {
								return fmt.Errorf("process %d resolve: %w", pi, err)
							}
							continue
						}
						liveBefore := rowIsLive(t, store, id)
						if !liveBefore {
							bump("process-id-dead-when-used(decided)", 1)
						}
						// Every other batch reuses the address of the batch
						// before it, so the alias write's fast path (the alias
						// already this row's: one read, no lock) runs under the
						// merges too (review 34, R34-3).
						addr := fmt.Sprintf("%s-p%d-b%d-k%d@example.net", tag, pi, b-b%2, k)
						if owner := pathsText(t, store, `SELECT COALESCE((SELECT cntrb_id::text FROM aveloxis_data.contributors_aliases WHERE alias_email=$1), '')`, addr); owner == id {
							bump("alias-fast-path(already this row's)", 1)
						}
						if err := procSess[pi].EnsureContributorAlias(ctx, id, addr, "r28", "r28"); err != nil {
							if errors.Is(err, ErrContributorRowIsDeleted) {
								// The row was merged away: no alias, and the
								// commit resolver writes no canonical either.
								bump("alias-not-written-row-merged", 1)
								continue
							}
							return fmt.Errorf("process %d alias: %w", pi, err)
						}
						if err := procSess[pi].SetContributorCanonical(ctx, id, addr); err != nil {
							if errors.Is(err, ErrContributorRowIsDeleted) {
								bump("canonical-not-written-row-merged", 1)
								continue
							}
							return fmt.Errorf("process %d canonical: %w", pi, err)
						}
						// The owner and its liveness in ONE statement, so one
						// snapshot: a merge repoints the loser's aliases and
						// soft-deletes it in one transaction, so an alias on a
						// dead row in one snapshot is real. Two reads (the owner,
						// then rowIsLive) let a merge commit between them and read
						// the alias's old, now dead owner: a false alarm the
						// round-end check (one statement) never saw (0.29.331,
						// about 1 run in 10 under load, on 0.29.330 as well).
						deadOwner := pathsText(t, store, `SELECT COALESCE((SELECT a.cntrb_id::text
							FROM aveloxis_data.contributors_aliases a
							JOIN aveloxis_data.contributors c ON c.cntrb_id = a.cntrb_id
							WHERE a.alias_email = $1 AND COALESCE(c.cntrb_deleted, 0) <> 0), '')`, addr)
						if deadOwner != "" {
							if liveBefore {
								bump("alias-on-dead-row(merge-around-write)", 1)
							} else {
								bump("alias-on-dead-row(stale-id)", 1)
							}
						}
					}
				}
				return nil
			}
		}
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
				return answer(w["batch"](sessions[21], secondGitLabServer, h3, tag+"-m-s198", tag+"-m@example.org"))
			},
			func() error { return answer(w["batch"](sessions[22], 2, g3, tag+"-m-renamed", tag+"-m@example.org")) },
			func() error { return answer(w["batch"](sessions[23], 2, g3, tag+"-m", tag+"-m@example.org")) },
			func() error {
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
			process(0),
			process(1),
		}
		errs := atOnce(fns...)
		var why []string
		for i, err := range errs {
			if err != nil {
				bump("writer-failed", 1)
				if len(firstErrs) < 6 {
					firstErrs = append(firstErrs, fmt.Sprintf("round %d writer %d: %v", r, i, err))
				}
			}
		}
		for _, a := range accts {
			if l := liveRowsOfForge(t, store, a.p, a.uid); l != 1 {
				bump("not-one-live-row", 1)
				why = append(why, fmt.Sprintf("account %d:%d on %d live rows", a.p, a.uid, l))
			}
			if deadIdentities(t, store, a.p, a.uid) > 0 {
				bump("identity-on-dead-row", 1)
				why = append(why, fmt.Sprintf("account %d:%d identity on a dead row", a.p, a.uid))
			}
		}
		for _, id := range rows {
			if k := forgeAccountsOn(t, store, id, 1); k > 1 {
				bump("row-with-two-github-accounts", 1)
				why = append(why, fmt.Sprintf("row %s carries %d GitHub accounts", id, k))
			}
			if k := forgeAccountsOn(t, store, id, 2); k > 1 {
				bump("row-with-two-gitlab-accounts", 1)
				why = append(why, fmt.Sprintf("row %s carries %d GitLab accounts", id, k))
			}
			if k := forgeAccountsOn(t, store, id, int16(secondGitLabServer)); k > 1 {
				bump("row-with-two-second-server-accounts", 1)
				why = append(why, fmt.Sprintf("row %s carries %d accounts of server %d", id, k, secondGitLabServer))
			}
		}
		if a, b := ownerOf(t, store, model.PlatformGitLab, g3), ownerOf(t, store, secondGitLabServer, h3); a != m || b != m {
			bump("two-servers-accounts-left-their-row", 1)
			why = append(why, fmt.Sprintf("server 2's %d on %q and server %d's %d on %q, want both on %s", g3, a, secondGitLabServer, h3, b, m))
		}
		if v := pathsText(t, store, `SELECT COALESCE(gl_id::text, 'null') || '|' || COALESCE(gl_username, '')
			FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, m); v != fmt.Sprint(g3)+"|"+tag+"-m" && v != fmt.Sprint(g3)+"|"+tag+"-m-renamed" {
			bump("server-2-mirror-took-another-servers-username", 1)
			why = append(why, fmt.Sprintf("row %s's gl_id|gl_username = %q, want server 2's %d with one of its logins", m, v, g3))
		}
		if a, b := ownerOf(t, store, model.PlatformGitLab, g2), ownerOf(t, store, secondGitLabServer, g2); a == "" || a == b {
			bump("two-servers-user-on-one-row", 1)
			why = append(why, fmt.Sprintf("user %d of server 2 on %q and of server %d on %q", g2, a, secondGitLabServer, b))
		}
		// Process aliases of this round left on a dead row at the round's end.
		if k := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors_aliases a JOIN aveloxis_data.contributors c ON c.cntrb_id = a.cntrb_id
			WHERE a.alias_email LIKE $1 AND COALESCE(c.cntrb_deleted,0) <> 0`, tag+"-p%"); k > 0 {
			bump("process-alias-on-dead-row-at-round-end", int(k))
		}
		// Dead rows whose canonical is a process address (written onto a dead row).
		if k := pathsInt(t, store, `SELECT COUNT(*) FROM aveloxis_data.contributors c
			WHERE c.cntrb_canonical LIKE $1 AND COALESCE(c.cntrb_deleted,0) <> 0`, tag+"-p%"); k > 0 {
			bump("process-canonical-on-dead-row-at-round-end", int(k))
		}
		for _, i := range []int{2, 5, 10, 13, 15} {
			n, err := cached[i].SyncMergeEpoch(ctx)
			if err != nil {
				bump("epoch-check-failed", 1)
			}
			stale += n
		}
		// Each process at its next batch boundary answers a live row.
		for pi := range procRes {
			n, err := procRes[pi].SyncMergeEpoch(ctx)
			if err != nil {
				bump("epoch-check-failed", 1)
			}
			procStale += n
			for _, a := range asks {
				id, err := procRes[pi].Resolve(ctx, int16(a.p), a.uid, a.login, "", a.addr, "", "", "N", "User")
				if err != nil {
					if answer(err) != nil {
						bump("process-resolve-error", 1)
					}
					continue
				}
				if !rowIsLive(t, store, id) {
					bump("process-cntrb_id-on-dead-row-after-boundary", 1)
					why = append(why, fmt.Sprintf("process %d answers dead row %s for %d:%d", pi, id, a.p, a.uid))
				}
			}
		}
		if len(why) > 0 && len(firstBad) < 8 {
			firstBad = append(firstBad, fmt.Sprintf("round %d: %s", r, strings.Join(why, "; ")))
		}
	}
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
	keys := make([]string, 0, len(cls))
	for k := range cls {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var parts []string
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, cls[k]))
	}
	t.Logf("RESULT rounds=%d %s late-bad=%d merged=%d skipped=%d stale-cached=%d stale-process=%d deadlock-retries=%d typed=%v",
		rounds, strings.Join(parts, " "), lateBad, merged, skipped, stale, procStale, retries, typed)
	// The rule classes, and an alias on a dead row, must be 0. What is
	// reported only: an id a process used within a batch after a merge
	// soft-deleted it (stale within the batch: the epoch is read once per
	// batch, by decision), the alias writes refused because the row was
	// merged away, and a canonical address written onto a row a merge
	// soft-deleted between the alias and the canonical write.
	reported := map[string]bool{"process-id-dead-when-used(decided)": true, "alias-not-written-row-merged": true,
		"alias-fast-path(already this row's)": true, "canonical-not-written-row-merged": true,
		"process-canonical-on-dead-row-at-round-end": true}
	for _, k := range keys {
		if !reported[k] && cls[k] != 0 {
			t.Errorf("class %s = %d, want 0", k, cls[k])
		}
	}
	if lateBad != 0 {
		t.Errorf("%d accounts are not on exactly one live row at the end", lateBad)
	}
	if len(firstBad) > 0 || len(firstErrs) > 0 {
		t.Logf("BAD %s; ERR %s", strings.Join(firstBad, " | "), strings.Join(firstErrs, " | "))
	}
}

// P1b: the same loser shape under the address search's link.
