// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/platform/github"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// 0.30.5, the hold on unresolved addresses. Until this release every
// collection asked GitHub again about every address it had already answered
// "no account" for: on production, 99,452 e-mail searches in 20 hours found
// one author. Now an address is stamped (last_tried_at) when the commit
// lookup answers "no account is linked to the author" AND the e-mail
// searches end with an answer about the address: no match from the user
// search and from the commit search, or GitHub's refusal of the address
// itself as one it cannot search (a 422, at which the searches end). For
// the hold (db.SearchResolveCooldown, 30 days) no run then asks about it
// again: neither the commit lookup nor the searches. The database lookup
// still runs first, so an address the store has learned since resolves at
// once.

// TestFreshStampSkipsTheLookupAndTheSearches: an address stamped inside the
// hold makes no request of either kind, for any of its commits; each is
// counted as unresolved and as cached; and the stamp does not move (a skip
// that moved it would never let it expire). An address beside it that was
// never asked about gets the whole chain.
func TestFreshStampSkipsTheLookupAndTheSearches(t *testing.T) {
	f := newHoldFixture(t)
	held, fresh := f.addr("held"), f.addr("new")
	f.seedRow(held, "-3 days")
	was := f.row(held)
	heldHashes := f.commits(held, 2)
	newHash := f.commit(fresh)
	heldHashes = append(heldHashes, f.commits(held, 2)...)

	res := f.mustCycle()

	for _, h := range heldHashes {
		if n := f.api.lookupsOf(h); n != 0 {
			t.Errorf("commit %s of the held address was looked up %d time(s)", h[32:], n)
		}
	}
	if u, c := f.search.calls(held); u != 0 || c != 0 {
		t.Errorf("the held address was searched (%d user, %d commit) times, want none", u, c)
	}
	if res.UnresolvedCached != len(heldHashes) || res.Unresolved != len(heldHashes)+1 {
		t.Errorf("unresolved_cached=%d unresolved=%d; want %d cached (every commit of the held address, replays from the run's cache included) of %d unresolved",
			res.UnresolvedCached, res.Unresolved, len(heldHashes), len(heldHashes)+1)
	}
	if now := f.row(held); now.rows != 1 || now.stamp == nil || !now.stamp.Equal(*was.stamp) {
		t.Errorf("the held address's stamp moved from %v to %v (rows %d): a skip must leave it", was.stamp, now.stamp, now.rows)
	}
	if got := f.recordsOf(held); len(got) != 0 {
		t.Errorf("the run wrote the record of the held address %d time(s): %v", len(got), got)
	}
	// The other address is not held: one lookup, both searches, stamped.
	if n := f.api.lookupsOf(newHash); n != 1 {
		t.Errorf("the new address's commit was looked up %d times, want 1", n)
	}
	if u, c := f.search.calls(fresh); u != 1 || c != 1 {
		t.Errorf("the new address was searched (%d, %d) times, want once each", u, c)
	}
	if res.AddressesStamped != 1 || res.LookupNoLink != 1 {
		t.Errorf("addresses_stamped=%d lookup_no_link=%d, want 1 and 1 (the new address)", res.AddressesStamped, res.LookupNoLink)
	}
	// No commit of either address is credited to anyone.
	for _, h := range append(heldHashes, newHash) {
		if c := f.credit(h); c.login != "" || c.authorID != "" {
			t.Errorf("commit %s is credited to (%q, %q)", h[32:], c.login, c.authorID)
		}
	}
	f.accountedFor(res)
}

// TestStaleStampIsAskedAgainAndMoves: a stamp older than the hold no longer
// holds the address. The lookup and both searches run, and when GitHub
// says no again the stamp moves to now. The hold is the constant the store
// reads (db.SearchResolveCooldown): a minute inside it holds, a minute past
// it does not.
func TestStaleStampIsAskedAgainAndMoves(t *testing.T) {
	f := newHoldFixture(t)
	stale, almost := f.addr("stale"), f.addr("almost")
	f.seedRow(stale, "-"+db.SearchResolveCooldown+" -1 minute")
	f.seedRow(almost, "-"+db.SearchResolveCooldown+" +1 minute")
	staleWas := f.row(stale)
	staleHash, almostHash := f.commit(stale), f.commit(almost)

	res := f.mustCycle()

	if n := f.api.lookupsOf(staleHash); n != 1 {
		t.Errorf("the stale address's commit was looked up %d times, want 1", n)
	}
	if u, c := f.search.calls(stale); u != 1 || c != 1 {
		t.Errorf("the stale address was searched (%d, %d) times, want once each", u, c)
	}
	now := f.row(stale)
	if now.rows != 1 || now.stamp == nil || !now.stamp.After(*staleWas.stamp) || time.Since(*now.stamp) > time.Minute {
		t.Errorf("the stale address's stamp is %v (was %v); want it moved to now", now.stamp, staleWas.stamp)
	}
	if n := f.api.lookupsOf(almostHash); n != 0 {
		t.Errorf("an address stamped a minute inside the hold was looked up %d time(s)", n)
	}
	if res.UnresolvedCached != 1 || res.AddressesStamped != 1 || res.Unresolved != 2 {
		t.Errorf("unresolved_cached=%d addresses_stamped=%d unresolved=%d, want 1, 1, 2", res.UnresolvedCached, res.AddressesStamped, res.Unresolved)
	}
	f.accountedFor(res)
}

// TestHeldAddressTheStoreNowKnowsResolvesAtOnce pins the ORDER: the hold is
// consulted after the database lookup. An address with a fresh stamp that a
// contributor row has since come to hold (another collector wrote it) is
// credited through the database, with no request, in the very run that
// meets it. The stamp only ever delays the API path.
func TestHeldAddressTheStoreNowKnowsResolvesAtOnce(t *testing.T) {
	f := newHoldFixture(t)
	known := f.addr("known")
	f.seedRow(known, "-1 day")
	login := f.tag + "_known"
	cntrbID := f.knownContributor(login, known)
	hashes := f.commits(known, 3)

	res := f.mustCycle()

	for _, h := range hashes {
		if c := f.credit(h); c.login != login || c.authorID != cntrbID {
			t.Errorf("commit %s is credited to (%q, %q), want the row the store knows (%q, %q)", h[32:], c.login, c.authorID, login, cntrbID)
		}
	}
	if res.ResolvedDBHit != 3 || res.Unresolved != 0 || res.UnresolvedCached != 0 {
		t.Errorf("db_hit=%d unresolved=%d unresolved_cached=%d, want 3, 0, 0", res.ResolvedDBHit, res.Unresolved, res.UnresolvedCached)
	}
	if f.api.lookups() != 0 || f.search.totalCalls() != 0 {
		t.Errorf("%d lookups and %d searches for an address the store knows", f.api.lookups(), f.search.totalCalls())
	}
	f.accountedFor(res)
}

// errSearchRejected is the search API's 422 on an address it cannot
// process, as the platform client returns it (both sentinels): the one
// search error that is an answer about the address.
func errSearchRejected() error {
	return fmt.Errorf("%w: https://api.github.com/search/users: %w", platform.ErrUnprocessableEntity, platform.ErrRequestRejected)
}

// searchErrorsNotAboutTheAddress are search answers the platform classifies
// as definitive (platform.IsDefinitiveAnswer) that say nothing about the
// address: they are about the key, the path or the request. The commit is
// handled as before (unresolved, cached for the run, no error); the address
// is not stamped.
func searchErrorsNotAboutTheAddress() map[string]error {
	const at = "https://api.github.com/search/users"
	return map[string]error{
		"a plain 403 (a key the forge refuses)": fmt.Errorf("%w: %s (not a rate limit)", platform.ErrForbidden, at),
		"a 404":                                 fmt.Errorf("%w: %s", platform.ErrNotFound, at),
		"a 410, a 451 or the redirect cap":      fmt.Errorf("%w: %s", platform.ErrGone, at),
		"a 409":                                 fmt.Errorf("%w: %s", platform.ErrConflict, at),
		"a 204":                                 platform.ErrNoContent,
		"a 400":                                 fmt.Errorf("bad request: %s: %w", at, platform.ErrRequestRejected),
		// A 422 on the wire, and still not about the address: GitHub's cap
		// on how far a result list can be read. It has its own sentinel
		// and carries neither of the 422's.
		"the pagination cap (a 422 by status)": fmt.Errorf("%w: %s", platform.ErrPaginationLimitExceeded, at),
		"an answer of another kind of entity":  fmt.Errorf("%w: %s", platform.ErrWrongEntityKind, at),
	}
}

// errSearchTransient is a search that failed without an answer.
func errSearchTransient() error {
	return fmt.Errorf("search/users timed out on GitHub's side (incomplete_results) with no items: %w", platform.ErrTransient)
}

// TestUnresolvedStampIsWrittenOnlyOverAProvenAnswer: one case per way a
// commit can end unresolved. The address is stamped in exactly two: the
// commit lookup answered "no account linked" and the searches answered no
// match, or the lookup answered so and a search answered that the address
// itself cannot be searched (422). The stamp needs proof ABOUT THE ADDRESS:
// a search refused for any other reason (the key, the path, the request)
// is no such proof, however definitive the platform calls it. In every
// other case nothing proves that GitHub knows no account for the address,
// and it is asked again at the next collection.
func TestUnresolvedStampIsWrittenOnlyOverAProvenAnswer(t *testing.T) {
	type outcome struct {
		stamped bool
		// rows is how many rows the record holds of the address after the run.
		rows int
		// unresolved, errors, transientSkipped, notOnBranch: where the
		// address's two commits are counted.
		unresolved, errors, transientSkipped, notOnBranch int
	}
	type stampCase struct {
		name  string
		setup func(f *holdFixture, addr string, hashes []string)
		want  outcome
	}
	cases := []stampCase{
		{"200 no link, both searches no match: stamped",
			func(*holdFixture, string, []string) {},
			outcome{stamped: true, rows: 1, unresolved: 2}},
		{"200 no link, the user search a definitive 422: stamped",
			func(f *holdFixture, addr string, _ []string) {
				f.search.user[addr] = holdSearchAnswer{err: errSearchRejected()}
			},
			outcome{stamped: true, rows: 1, unresolved: 2}},
		{"200 no link, the commit search a definitive 422: stamped",
			func(f *holdFixture, addr string, _ []string) {
				f.search.commit[addr] = holdSearchAnswer{err: errSearchRejected()}
			},
			outcome{stamped: true, rows: 1, unresolved: 2}},
		{"404 (not on the forge), searches no match: NOT stamped",
			func(f *holdFixture, _ string, hashes []string) {
				f.api.deflt = answerStatus(http.StatusNotFound)
			},
			outcome{stamped: false, rows: 1, unresolved: 2}},
		{"404, a definitive 422 from the search: NOT stamped",
			func(f *holdFixture, addr string, _ []string) {
				f.api.deflt = answerStatus(http.StatusNotFound)
				f.search.user[addr] = holdSearchAnswer{err: errSearchRejected()}
			},
			outcome{stamped: false, rows: 1, unresolved: 2}},
		{"a 200 that is not the commit asked about: NOT stamped",
			func(f *holdFixture, _ string, _ []string) {
				f.api.deflt = answerBody(`{"author":null,"committer":null}`)
			},
			outcome{stamped: false, rows: 1, unresolved: 2}},
		{"200 no link, the user search failed without an answer: NOT stamped, not recorded",
			func(f *holdFixture, addr string, _ []string) {
				f.search.user[addr] = holdSearchAnswer{err: errSearchTransient()}
			},
			outcome{stamped: false, rows: 0, errors: 1, transientSkipped: 1}},
		{"200 no link, the commit search failed without an answer: NOT stamped, not recorded",
			func(f *holdFixture, addr string, _ []string) {
				f.search.commit[addr] = holdSearchAnswer{err: errSearchTransient()}
			},
			outcome{stamped: false, rows: 0, errors: 1, transientSkipped: 1}},
		{"not on the default branch: NOT stamped, not recorded",
			func(f *holdFixture, _ string, _ []string) {
				// The branch is listed and holds neither commit (history
				// rewritten upstream): no API lookup is made for them.
				f.tune = func(r *CommitResolver) { r.listed, r.defaultBranch = true, map[string]bool{} }
			},
			outcome{stamped: false, rows: 0, notOnBranch: 2}},
		{"a 200 that is not the commit asked about, then a 422 from the search: NOT stamped",
			func(f *holdFixture, addr string, _ []string) {
				f.api.deflt = answerBody(`{"author":null,"committer":null}`)
				f.search.user[addr] = holdSearchAnswer{err: errSearchRejected()}
			},
			outcome{stamped: false, rows: 1, unresolved: 2}},
	}
	for name, err := range searchErrorsNotAboutTheAddress() {
		cases = append(cases,
			stampCase{"200 no link, the user search answered " + name + ": NOT stamped",
				func(f *holdFixture, addr string, _ []string) { f.search.user[addr] = holdSearchAnswer{err: err} },
				outcome{stamped: false, rows: 1, unresolved: 2}},
			stampCase{"200 no link, the commit search answered " + name + ": NOT stamped",
				func(f *holdFixture, addr string, _ []string) { f.search.commit[addr] = holdSearchAnswer{err: err} },
				outcome{stamped: false, rows: 1, unresolved: 2}})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newHoldFixture(t)
			addr := f.addr("case")
			hashes := f.commits(addr, 2)
			tc.setup(f, addr, hashes)

			res := f.mustCycle()

			row := f.row(addr)
			if (row.stamps > 0) != tc.want.stamped || row.rows != tc.want.rows {
				t.Errorf("the record of the address: %+v; want stamped %v, %d row(s)", row, tc.want.stamped, tc.want.rows)
			}
			if stamped := res.AddressesStamped == 1; stamped != tc.want.stamped || res.AddressesStamped > 1 {
				t.Errorf("addresses_stamped=%d, want stamped %v", res.AddressesStamped, tc.want.stamped)
			}
			if res.Unresolved != tc.want.unresolved || res.Errors != tc.want.errors || res.TransientSkipped != tc.want.transientSkipped || res.NotOnDefaultBranch != tc.want.notOnBranch {
				t.Errorf("unresolved=%d errors=%d transient_skipped=%d not_on_default_branch=%d; want %d, %d, %d, %d",
					res.Unresolved, res.Errors, res.TransientSkipped, res.NotOnDefaultBranch,
					tc.want.unresolved, tc.want.errors, tc.want.transientSkipped, tc.want.notOnBranch)
			}
			if res.UnresolvedCached != 0 {
				t.Errorf("unresolved_cached=%d for an address that was not held", res.UnresolvedCached)
			}
			for _, h := range hashes {
				if c := f.credit(h); c.login != "" || c.authorID != "" {
					t.Errorf("commit %s is credited to (%q, %q)", h[32:], c.login, c.authorID)
				}
			}
			f.accountedFor(res)

			// What was not stamped is asked again by the next collection;
			// what was stamped is not.
			before := f.api.lookups()
			f.search.user, f.search.commit = map[string]holdSearchAnswer{}, map[string]holdSearchAnswer{}
			f.mustCycle()
			asked := f.api.lookups() > before
			if tc.want.notOnBranch == 0 && asked == tc.want.stamped {
				t.Errorf("the next collection asked about the address = %v, want %v", asked, !tc.want.stamped)
			}
		})
	}
}

// TestUnresolvedStampCounters: the commit lookups that answered "no account
// linked", "not on the forge" and "not the commit asked about" are counted
// apart, once per lookup made.
func TestUnresolvedStampCounters(t *testing.T) {
	f := newHoldFixture(t)
	f.commit(f.addr("nolink-a"))
	f.commit(f.addr("nolink-b"))
	f.api.set(f.commit(f.addr("gone")), answerStatus(http.StatusNotFound))
	f.api.set(f.commit(f.addr("odd")), answerBody(`{}`))
	res := f.mustCycle()
	if res.LookupNoLink != 2 || res.LookupNotFound != 1 || res.LookupNotTheCommit != 1 || res.AddressesStamped != 2 {
		t.Errorf("lookup_no_link=%d lookup_not_found=%d lookup_unrecognised=%d addresses_stamped=%d; want 2, 1, 1, 2",
			res.LookupNoLink, res.LookupNotFound, res.LookupNotTheCommit, res.AddressesStamped)
	}
	f.accountedFor(res)
}

// TestKeyExhaustionStampsNothing: the commit lookup said "no account
// linked", and then the key pool could serve no search. The run stops as it
// did before, and the address is neither stamped nor recorded: GitHub was
// not asked the second question.
func TestKeyExhaustionStampsNothing(t *testing.T) {
	f := newHoldFixture(t)
	addr := f.addr("nokeys")
	f.commits(addr, 3)
	f.search.user[addr] = holdSearchAnswer{err: fmt.Errorf("search: %w", platform.ErrNoKeys)}

	res := f.mustCycle()

	if row := f.row(addr); row.rows != 0 {
		t.Errorf("the record of the address after key exhaustion: %+v, want nothing", row)
	}
	if res.AddressesStamped != 0 || res.KeyExhausted != 3 || res.Unresolved != 0 {
		t.Errorf("addresses_stamped=%d key_exhausted=%d unresolved=%d, want 0, 3, 0", res.AddressesStamped, res.KeyExhausted, res.Unresolved)
	}
	if len(f.records) != 0 {
		t.Errorf("the record was written %d time(s)", len(f.records))
	}
}

// TestShutdownStampsNothingAndLogsNothing: a stop that arrives while the
// address is being asked about ends the run without a stamp, without a
// record and without a failure line. Three places: in the search, in the
// record write, and in the load at the start of the run.
func TestShutdownStampsNothingAndLogsNothing(t *testing.T) {
	quiet := func(t *testing.T, f *holdFixture, addr string, err error) {
		t.Helper()
		if !errors.Is(err, context.Canceled) {
			t.Errorf("ResolveCommits = %v, want the stop (context.Canceled)", err)
		}
		if row := f.row(addr); row.stamps != 0 {
			t.Errorf("the address was stamped by a run that was stopped: %+v", row)
		}
		for _, level := range []string{"WARN", "ERROR"} {
			if got := f.logged(level, ""); len(got) != 0 {
				t.Errorf("a stop logged %d %s line(s): %v", len(got), level, got)
			}
		}
		if got := f.logged("INFO", "commit resolution complete"); len(got) != 0 {
			t.Errorf("a stopped run logged its completion line: %v", got)
		}
	}
	t.Run("in the search", func(t *testing.T) {
		f := newHoldFixture(t)
		addr := f.addr("stop-search")
		f.commits(addr, 2)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		f.search.user[addr] = holdSearchAnswer{before: cancel, err: context.Canceled}
		_, err := f.resolver().ResolveCommits(ctx, f.repoID, f.tag, "r")
		quiet(t, f, addr, err)
		if row := f.row(addr); row.rows != 0 {
			t.Errorf("the address was recorded: %+v", row)
		}
	})
	t.Run("in the record write", func(t *testing.T) {
		f := newHoldFixture(t)
		addr := f.addr("stop-write")
		f.commits(addr, 2)
		ctx, cancel := context.WithCancel(f.ctx)
		defer cancel()
		r := f.resolver()
		inner := r.recordUnresolved
		r.recordUnresolved = func(c context.Context, a string, tried bool) error {
			cancel()
			return inner(c, a, tried)
		}
		res, err := r.ResolveCommits(ctx, f.repoID, f.tag, "r")
		quiet(t, f, addr, err)
		if res.UnresolvedRecordFailed != 0 || res.AddressesStamped != 0 {
			t.Errorf("unresolved_record_failed=%d addresses_stamped=%d after a stop, want 0 and 0", res.UnresolvedRecordFailed, res.AddressesStamped)
		}
	})
	t.Run("in the load", func(t *testing.T) {
		f := newHoldFixture(t)
		addr := f.addr("stop-load")
		f.commits(addr, 2)
		ctx, cancel := context.WithCancel(f.ctx)
		r := f.resolver()
		inner := r.loadUnresolved
		r.loadUnresolved = func(c context.Context, addrs []string) (map[string]bool, map[string]bool, error) {
			cancel()
			return inner(c, addrs)
		}
		_, err := r.ResolveCommits(ctx, f.repoID, f.tag, "r")
		quiet(t, f, addr, err)
		if f.api.lookups() != 0 || f.search.totalCalls() != 0 {
			t.Errorf("%d lookups and %d searches after the load was stopped", f.api.lookups(), f.search.totalCalls())
		}
	})
}

// TestLoadFailureIsNotAnEmptyRecord (SR-5): when the record cannot be read,
// the run fails with that error and asks GitHub NOTHING. Read as "no
// address is held", a database blip would spend, in one run, the requests
// the record exists to save. Nothing is written and no commit is credited.
func TestLoadFailureIsNotAnEmptyRecord(t *testing.T) {
	f := newHoldFixture(t)
	held, other := f.addr("held"), f.addr("other")
	f.seedRow(held, "-1 day")
	was := f.row(held)
	f.commits(held, 2)
	f.commit(other)
	failure := errors.New("the record could not be read")
	var asked [][]string
	f.tune = func(r *CommitResolver) {
		r.loadUnresolved = func(_ context.Context, addrs []string) (map[string]bool, map[string]bool, error) {
			asked = append(asked, addrs)
			return nil, nil, failure
		}
	}

	res, err := f.cycle()

	if !errors.Is(err, failure) || !strings.Contains(fmt.Sprint(err), "loading the unresolved-address state") {
		t.Fatalf("ResolveCommits = %v; want the load's error, named", err)
	}
	if f.api.lookups() != 0 || f.search.totalCalls() != 0 {
		t.Errorf("%d lookups and %d searches were made after the load failed", f.api.lookups(), f.search.totalCalls())
	}
	if len(f.records) != 0 {
		t.Errorf("the record was written %d time(s) after its load failed", len(f.records))
	}
	if now := f.row(held); now.stamp == nil || !now.stamp.Equal(*was.stamp) {
		t.Errorf("the held stamp changed: %v -> %v", was.stamp, now.stamp)
	}
	if res == nil || res.TotalCommits != 3 || res.resolved() != 0 || res.Unresolved != 0 {
		t.Errorf("the failed run's result: %+v; want its 3 commits found and none given an outcome", res)
	}
	// It asked about each distinct address once, in the commits' own
	// spellings.
	if len(asked) != 1 || len(asked[0]) != 2 {
		t.Fatalf("the load was asked %v; want one call with the two addresses", asked)
	}
}

// TestLoadAsksOnlyAboutAddresses: what the run hands the load is its
// distinct author addresses, as the commits spell them. A string with no
// "@" is not an address and is not asked about.
func TestLoadAsksOnlyAboutAddresses(t *testing.T) {
	f := newHoldFixture(t)
	a, b := f.addr("one"), f.addr("two")
	f.commits(a, 3)
	f.commit(strings.ToUpper(a))
	f.commit(b)
	f.commit(f.tag + " a name and no address")
	f.commit("")
	var asked []string
	f.tune = func(r *CommitResolver) {
		inner := r.loadUnresolved
		r.loadUnresolved = func(ctx context.Context, addrs []string) (map[string]bool, map[string]bool, error) {
			asked = append(asked, addrs...)
			return inner(ctx, addrs)
		}
	}
	res := f.mustCycle()
	want := map[string]bool{a: true, strings.ToUpper(a): true, b: true}
	if len(asked) != len(want) {
		t.Fatalf("the load was asked about %q, want the three spellings %v", asked, want)
	}
	for _, addr := range asked {
		if !want[addr] {
			t.Errorf("the load was asked about %q", addr)
		}
	}
	// Nor is such a string recorded: no write is tried for it (an empty one
	// would be a refused write and a WARN at every run), and no row holds it.
	for _, r := range f.records {
		if !strings.Contains(r.addr, "@") {
			t.Errorf("a record write was made for %q, which is not an address", r.addr)
		}
	}
	if len(f.records) != 2 || res.UnresolvedRecordFailed != 0 || len(f.logged("WARN", "could not be recorded")) != 0 {
		t.Errorf("record writes %v, unresolved_record_failed=%d; want one write for each of the two addresses and no failure", f.records, res.UnresolvedRecordFailed)
	}
	var stored int
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM aveloxis_data.unresolved_commit_emails WHERE email = '' OR email = $1`,
		f.tag+" a name and no address").Scan(&stored); err != nil || stored != 0 {
		t.Errorf("%d row(s) of the record hold a string that is not an address (err %v)", stored, err)
	}
	if res.Unresolved != 7 {
		t.Errorf("unresolved=%d, want all 7 commits", res.Unresolved)
	}
}

// TestAutomationAddressIsRecordedAndNeverStamped: an automated sender's
// address never reaches the API, so nothing GitHub said can be stamped
// on it. It still gets its first-seen row, as before this release, once:
// a later collection writes nothing for it.
func TestAutomationAddressIsRecordedAndNeverStamped(t *testing.T) {
	f := newHoldFixture(t)
	bot := "builder[bot]@" + f.tag + ".example.invalid"
	if !IsAutomationEmail(bot) {
		t.Fatalf("the fixture's address %q is not an automation address", bot)
	}
	f.commits(bot, 3)

	res := f.mustCycle()

	if f.api.lookups() != 0 || f.search.totalCalls() != 0 {
		t.Errorf("%d lookups and %d searches for an automation address", f.api.lookups(), f.search.totalCalls())
	}
	if row := f.row(bot); row.rows != 1 || row.stamps != 0 {
		t.Errorf("the record of the automation address: %+v, want one row, not stamped", row)
	}
	if got := f.recordsOf(bot); len(got) != 1 || got[0].tried {
		t.Errorf("record calls for the automation address: %v, want one, as seen only", got)
	}
	if res.Unresolved != 3 || res.AddressesStamped != 0 || res.UnresolvedCached != 0 {
		t.Errorf("unresolved=%d addresses_stamped=%d unresolved_cached=%d, want 3, 0, 0", res.Unresolved, res.AddressesStamped, res.UnresolvedCached)
	}
	f.records = nil
	res = f.mustCycle()
	if len(f.records) != 0 {
		t.Errorf("the next collection wrote the record again: %v", f.records)
	}
	if row := f.row(bot); row.rows != 1 || row.stamps != 0 {
		t.Errorf("after the next collection: %+v, want the same one row, not stamped", row)
	}
	if res.UnresolvedCached != 0 {
		t.Errorf("unresolved_cached=%d: an address that was never stamped is not held", res.UnresolvedCached)
	}
}

// TestOneRecordWritePerAddressPerRun: fifty unresolved commits of one
// address issue one write. An address that is already recorded and was not
// stamped in this run issues none.
func TestOneRecordWritePerAddressPerRun(t *testing.T) {
	f := newHoldFixture(t)
	many, recorded := f.addr("many"), f.addr("recorded")
	f.commits(many, 50)
	// Already in the record, never stamped; this run's lookups for it answer
	// 404, which stamps nothing.
	f.seedRow(recorded, "")
	for _, h := range f.commits(recorded, 5) {
		f.api.set(h, answerStatus(http.StatusNotFound))
	}

	res := f.mustCycle()

	if got := f.recordsOf(many); len(got) != 1 || !got[0].tried {
		t.Errorf("record calls for an address with 50 unresolved commits: %v; want one, with the stamp", got)
	}
	if got := f.recordsOf(recorded); len(got) != 0 {
		t.Errorf("record calls for an address already recorded and not stamped: %v; want none", got)
	}
	if row := f.row(recorded); row.rows != 1 || row.stamps != 0 {
		t.Errorf("the recorded address: %+v, want its one row unchanged", row)
	}
	if res.Unresolved != 55 || res.AddressesStamped != 1 {
		t.Errorf("unresolved=%d addresses_stamped=%d, want 55 and 1", res.Unresolved, res.AddressesStamped)
	}
	f.accountedFor(res)
}

// TestTwoSpellingsOfOneAddressAreAskedAboutOnce: an author who commits as
// Dev@Example and as dev@example is one address. The first spelling met is
// asked about and stamped; the other, later in the same run, makes no
// request and adds no row.
func TestTwoSpellingsOfOneAddressAreAskedAboutOnce(t *testing.T) {
	f := newHoldFixture(t)
	lower := f.addr("dev.name")
	upper := strings.ToUpper(lower)
	spaced := "Dev.Name" + lower[len("dev.name"):]
	f.commits(lower, 2)
	f.commits(upper, 3)
	f.commit(spaced)
	f.commit(lower)

	res := f.mustCycle()

	if n := f.api.lookups(); n != 1 {
		t.Errorf("%d commit lookups for one address in three spellings, want 1", n)
	}
	if n := f.search.totalCalls(); n != 2 {
		t.Errorf("%d searches for one address in three spellings, want one pair", n)
	}
	if row := f.row(lower); row.rows != 1 || row.stamps != 1 || row.email != lower {
		t.Errorf("the record: %+v; want one row, stamped, in the first spelling met (%q)", row, lower)
	}
	if len(f.records) != 1 {
		t.Errorf("record calls: %v, want one", f.records)
	}
	// The first spelling's commits were answered for by this run's own
	// request; the other spellings' by the stamp it wrote.
	if res.Unresolved != 7 || res.UnresolvedCached != 4 || res.AddressesStamped != 1 {
		t.Errorf("unresolved=%d unresolved_cached=%d addresses_stamped=%d, want 7, 4, 1", res.Unresolved, res.UnresolvedCached, res.AddressesStamped)
	}
	f.accountedFor(res)
}

// TestTwoSpellingsKeepTheirOwnStoreAnswers (the split this release keeps on
// purpose): the store's lookup that CREDITS a commit compares addresses
// exactly, so two spellings of one address can have different answers
// there: a contributor row holds "Dev.Known@..." and none holds
// "dev.known@...". Each commit takes the answer of ITS spelling, in either
// order of the commits. Folding the run's cache of answers while that
// lookup stays exact would hand the second spelling the first one's answer,
// and a run's attribution would depend on which spelling it met first. The
// crediting lookups and the cache are folded together, in the release that
// repairs the stored case collisions.
func TestTwoSpellingsKeepTheirOwnStoreAnswers(t *testing.T) {
	for _, knownFirst := range []bool{true, false} {
		t.Run(fmt.Sprintf("the known spelling first = %v", knownFirst), func(t *testing.T) {
			f := newHoldFixture(t)
			unknown := f.addr("dev.known")
			known := "Dev.Known" + unknown[len("dev.known"):]
			login := f.tag + "_known"
			cntrbID := f.knownContributor(login, known)
			var knownHashes, unknownHashes []string
			if knownFirst {
				knownHashes = f.commits(known, 2)
				unknownHashes = f.commits(unknown, 2)
			} else {
				unknownHashes = f.commits(unknown, 2)
				knownHashes = f.commits(known, 2)
			}
			knownHashes = append(knownHashes, f.commit(known))
			unknownHashes = append(unknownHashes, f.commit(unknown))

			res := f.mustCycle()

			for _, h := range knownHashes {
				if c := f.credit(h); c.login != login || c.authorID != cntrbID {
					t.Errorf("commit %s of the spelling the store knows is credited to (%q, %q), want (%q, %q)", h[32:], c.login, c.authorID, login, cntrbID)
				}
			}
			for _, h := range unknownHashes {
				if c := f.credit(h); c.login != "" || c.authorID != "" {
					t.Errorf("commit %s of the spelling the store does not know is credited to (%q, %q): it took the other spelling's answer", h[32:], c.login, c.authorID)
				}
			}
			if res.ResolvedDBHit != 3 || res.Unresolved != 3 {
				t.Errorf("db_hit=%d unresolved=%d, want 3 and 3", res.ResolvedDBHit, res.Unresolved)
			}
			// The unknown spelling went down the chain on its own account.
			if n := f.api.lookupsOf(unknownHashes[0]); n != 1 {
				t.Errorf("the first commit of the unknown spelling was looked up %d times, want 1", n)
			}
			f.accountedFor(res)
		})
	}
}

// TestEveryCommitIsCountedOnce: a run with every kind of outcome this
// release adds or touches (held by a stamp, stamped now, a 404, resolved by
// a noreply address, by the database and by the commit lookup). Each commit
// has one outcome: the held commits are a part of the unresolved ones, not
// commits counted a second time, and none reads as lost to key exhaustion.
func TestEveryCommitIsCountedOnce(t *testing.T) {
	f := newHoldFixture(t)
	held := f.addr("held")
	f.seedRow(held, "-2 days")
	f.commits(held, 4)
	f.commits(f.addr("asked"), 3)
	for _, h := range f.commits(f.addr("gone"), 2) {
		f.api.set(h, answerStatus(http.StatusNotFound))
	}
	// A noreply address with no account number names a login and writes no
	// contributor row. Its second commit is answered by the run's cache,
	// which counts under db_hit.
	f.commits(fmt.Sprintf("avholdnr%d@users.noreply.github.com", f.committerID), 2)
	known := f.addr("known")
	f.knownContributor(f.tag+"_known", known)
	f.commits(known, 3)
	linkedHash := f.commit(f.addr("linked"))
	f.api.set(linkedHash, answerLinked(f.tag+"_linked", f.committerID+6, f.committerLogin, f.committerID))

	res := f.mustCycle()

	if res.TotalCommits != 15 || res.Unresolved != 9 || res.UnresolvedCached != 4 || res.ResolvedNoreply != 1 || res.ResolvedDBHit != 4 || res.ResolvedAPI != 1 {
		t.Errorf("total=%d unresolved=%d unresolved_cached=%d noreply=%d db_hit=%d api=%d; want 15, 9, 4, 1, 4, 1 (%+v)",
			res.TotalCommits, res.Unresolved, res.UnresolvedCached, res.ResolvedNoreply, res.ResolvedDBHit, res.ResolvedAPI, *res)
	}
	if res.UnresolvedCached > res.Unresolved {
		t.Errorf("unresolved_cached (%d) is more than unresolved (%d): it is a part of it", res.UnresolvedCached, res.Unresolved)
	}
	if !res.IsSuccess() {
		t.Error("the run reads as failed")
	}
	f.accountedFor(res)
}

// TestRecordWriteFailureIsOneWarningAndTheRunGoesOn: the record cannot be
// written (three addresses). The run completes, each failure is counted,
// one WARN says how many and gives the first error, and no address is
// treated as held on the strength of a stamp that was not stored: a later
// spelling of one of them is asked about again.
func TestRecordWriteFailureIsOneWarningAndTheRunGoesOn(t *testing.T) {
	f := newHoldFixture(t)
	a, b, c := f.addr("fail-a"), f.addr("fail-b"), f.addr("fail-c")
	f.commits(a, 2)
	f.commits(b, 2)
	f.api.set(f.commit(c), answerStatus(http.StatusNotFound))
	aAgain := f.commit(strings.ToUpper(a))
	failure := errors.New("the record could not be written")
	writes := 0
	f.tune = func(r *CommitResolver) {
		r.recordUnresolved = func(context.Context, string, bool) error {
			writes++
			return fmt.Errorf("write %d: %w", writes, failure)
		}
	}

	res := f.mustCycle()

	if res.UnresolvedRecordFailed != 3 || res.AddressesStamped != 0 {
		t.Errorf("unresolved_record_failed=%d addresses_stamped=%d, want 3 and 0", res.UnresolvedRecordFailed, res.AddressesStamped)
	}
	if writes != 3 {
		t.Errorf("%d record writes were tried, want one per address (a failed write is not tried again in the run)", writes)
	}
	warns := f.logged("WARN", "could not be recorded")
	if len(warns) != 1 {
		t.Fatalf("want one WARN for the run's failed record writes, got %d: %v", len(warns), warns)
	}
	if n, _ := warns[0]["failed"].(float64); n != 3 {
		t.Errorf("the WARN counts %v failures, want 3: %v", warns[0]["failed"], warns[0])
	}
	if first, _ := warns[0]["first_error"].(string); !strings.Contains(first, "write 1") || !strings.Contains(first, failure.Error()) {
		t.Errorf("the WARN's first error is %q, want the first write's", first)
	}
	if id, _ := warns[0]["repo_id"].(float64); int64(id) != f.repoID {
		t.Errorf("the WARN names repository %v, want %d", warns[0]["repo_id"], f.repoID)
	}
	if n := f.api.lookupsOf(aAgain); n != 1 {
		t.Errorf("another spelling of an address whose stamp was not stored was looked up %d times, want 1 (it is not held)", n)
	}
	if res.Unresolved != 6 || res.Errors != 0 || res.UnresolvedCached != 0 {
		t.Errorf("unresolved=%d errors=%d unresolved_cached=%d, want 6, 0, 0", res.Unresolved, res.Errors, res.UnresolvedCached)
	}
	if got := f.logged("INFO", "commit resolution complete"); len(got) != 1 {
		t.Errorf("the run did not log its completion line once: %v", got)
	}
	f.accountedFor(res)
}

// TestCompletionLineCarriesTheHoldCounters: the run's one line says what the
// hold did, under the names the documentation gives.
func TestCompletionLineCarriesTheHoldCounters(t *testing.T) {
	f := newHoldFixture(t)
	held := f.addr("held")
	f.seedRow(held, "-2 days")
	f.commits(held, 3)
	f.commits(f.addr("asked-a"), 2)
	f.commit(f.addr("asked-b"))
	f.api.set(f.commit(f.addr("gone")), answerStatus(http.StatusNotFound))
	f.api.set(f.commit(f.addr("odd")), answerBody(`{"sha":"another"}`))

	f.mustCycle()

	lines := f.logged("INFO", "commit resolution complete")
	if len(lines) != 1 {
		t.Fatalf("want one completion line, got %v", lines)
	}
	for field, want := range map[string]float64{
		"total": 8, "unresolved": 8,
		"unresolved_cached":        3,
		"addresses_stamped":        2,
		"lookup_no_link":           2,
		"lookup_not_found":         1,
		"lookup_unrecognised":      1,
		"unresolved_record_failed": 0,
		"api":                      0,
		"search_attempts":          4,
	} {
		got, ok := lines[0][field].(float64)
		if !ok || got != want {
			t.Errorf("the completion line's %s is %v, want %v", field, lines[0][field], want)
		}
	}
}

// TestUnresolvedAddressHoldIsLoggedAsItIsUsed: the scheduler's start line
// gives the EFFECTIVE hold, the value the store compares stamps with. There
// is no configured value: the two can only differ if the line reads another
// constant.
func TestUnresolvedAddressHoldIsLoggedAsItIsUsed(t *testing.T) {
	var buf bytes.Buffer
	LogUnresolvedAddressHold(slog.New(slog.NewJSONHandler(&buf, nil)))
	var line map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &line); err != nil {
		t.Fatalf("want one log line, got %q (%v)", buf.String(), err)
	}
	if line["level"] != "INFO" || line["hold"] != db.SearchResolveCooldown {
		t.Errorf("the line is %v; want INFO with hold = %q", line, db.SearchResolveCooldown)
	}
	if msg, _ := line["msg"].(string); !strings.Contains(msg, "commit resolver") {
		t.Errorf("the line does not say what it is about: %q", msg)
	}
	// And the hold the line names is the hold the resolver keeps
	// (TestStaleStampIsAskedAgainAndMoves holds a stamp a minute inside
	// db.SearchResolveCooldown and asks again a minute past it).
}

// TestTwoCyclesThenExpiry is the shape the release exists for: the first
// collection after the upgrade asks about every unresolved address once and
// stamps it; the next makes no request at all; and once the stamps are
// older than the hold, the collection after asks again, once, and stamps
// again. The fake commit API counts its requests per path.
func TestTwoCyclesThenExpiry(t *testing.T) {
	f := newHoldFixture(t)
	const addresses, commitsEach = 6, 3
	var firstHashes []string
	for i := range addresses {
		hashes := f.commits(f.addr(fmt.Sprintf("author%d", i)), commitsEach)
		firstHashes = append(firstHashes, hashes[0])
	}
	// Rows of an older release: recorded, never stamped. No stamp is
	// backfilled; the first cycle asks about them like any other.
	f.seedRow(f.addr("author0"), "")
	f.seedRow(f.addr("author1"), "")

	// Cycle 1: every address asked about once.
	res := f.mustCycle()
	if f.api.lookups() != addresses || f.search.totalCalls() != 2*addresses {
		t.Fatalf("cycle 1: %d lookups and %d searches, want %d and %d", f.api.lookups(), f.search.totalCalls(), addresses, 2*addresses)
	}
	if res.AddressesStamped != addresses || res.UnresolvedCached != 0 || res.Unresolved != addresses*commitsEach {
		t.Fatalf("cycle 1: addresses_stamped=%d unresolved_cached=%d unresolved=%d, want %d, 0, %d",
			res.AddressesStamped, res.UnresolvedCached, res.Unresolved, addresses, addresses*commitsEach)
	}
	for i := range addresses {
		if row := f.row(f.addr(fmt.Sprintf("author%d", i))); row.rows != 1 || row.stamps != 1 {
			t.Fatalf("cycle 1: author%d's record is %+v, want one row, stamped", i, row)
		}
	}

	// Cycle 2: nothing asked.
	res = f.mustCycle()
	if f.api.lookups() != addresses || f.search.totalCalls() != 2*addresses {
		t.Fatalf("cycle 2 made %d lookups and %d searches, want none", f.api.lookups()-addresses, f.search.totalCalls()-2*addresses)
	}
	if res.UnresolvedCached != addresses*commitsEach || res.AddressesStamped != 0 || res.SearchAttempts != 0 {
		t.Fatalf("cycle 2: unresolved_cached=%d addresses_stamped=%d search_attempts=%d, want %d, 0, 0",
			res.UnresolvedCached, res.AddressesStamped, res.SearchAttempts, addresses*commitsEach)
	}
	f.accountedFor(res)

	// A day short of the hold: still nothing.
	f.age(db.SearchResolveCooldown, "1 day")
	f.mustCycle()
	if f.api.lookups() != addresses {
		t.Fatalf("a cycle a day short of the hold made %d lookups", f.api.lookups()-addresses)
	}

	// Past the hold: each address asked about once more, and stamped anew.
	f.age("2 days", "0 days")
	res = f.mustCycle()
	if f.api.lookups() != 2*addresses || f.search.totalCalls() != 4*addresses {
		t.Fatalf("the cycle after expiry: %d lookups and %d searches in all, want %d and %d", f.api.lookups(), f.search.totalCalls(), 2*addresses, 4*addresses)
	}
	for _, h := range firstHashes {
		if n := f.api.lookupsOf(h); n != 2 {
			t.Errorf("commit %s was looked up %d times over the four cycles, want 2 (cycle 1 and the cycle after expiry)", h[32:], n)
		}
	}
	if res.AddressesStamped != addresses || res.UnresolvedCached != 0 {
		t.Errorf("the cycle after expiry: addresses_stamped=%d unresolved_cached=%d, want %d and 0", res.AddressesStamped, res.UnresolvedCached, addresses)
	}

	// And the cycle after that is quiet again.
	f.mustCycle()
	if f.api.lookups() != 2*addresses || f.search.totalCalls() != 4*addresses {
		t.Errorf("the cycle after the re-stamp made requests: %d lookups, %d searches in all", f.api.lookups(), f.search.totalCalls())
	}
}

// infoCallsOf returns, for each `.Info("<msg>", ...)` call in a function
// body whose comments have been taken out (comments are not code), the text
// of the whole call up to its closing parenthesis. A call whose parenthesis
// never closes is returned as far as the body goes, so that it is seen and
// not skipped.
func infoCallsOf(body, msg string) []string {
	open := `.Info("` + msg + `"`
	var calls []string
	for from := 0; ; {
		at := strings.Index(body[from:], open)
		if at < 0 {
			return calls
		}
		start := from + at
		depth, end := 0, len(body)
		for i := start; i < len(body); i++ {
			if body[i] == '(' {
				depth++
			} else if body[i] == ')' {
				if depth--; depth == 0 {
					end = i + 1
					break
				}
			}
		}
		calls = append(calls, body[start:end])
		from = end
	}
}

// oneShotLineCarriesTheHeldCommits reports whether the body's "commit
// resolution complete" line gives unresolved_cached from the run's result.
// The body's comments have been taken out.
func oneShotLineCarriesTheHeldCommits(body string) bool {
	calls := infoCallsOf(body, "commit resolution complete")
	return len(calls) == 1 && srctest.ContainsNormalized(calls[0], `"unresolved_cached", resolveResult.UnresolvedCached`)
}

// TestOneShotCollectLineCarriesTheHeldCommits: `aveloxis collect` logs its
// own short line after the commit resolution (Collector.CollectRepo), and
// it too says how many unresolved commits were held by a stamp. A source
// pin: running CollectRepo needs a whole collection. The scheduler's twin
// of the line is driven for real
// (scheduler.TestSchedulerCommitResolutionLineCarriesTheHeldCommits), and
// the counter itself by the tests above.
func TestOneShotCollectLineCarriesTheHeldCommits(t *testing.T) {
	const head = "func (c *Collector) CollectRepo() {\n"
	for _, tc := range []struct {
		name, body string
		want       bool
	}{
		{"the field from the result", head + "\tc.logger.Info(\"commit resolution complete\",\n\t\t\"unresolved\", resolveResult.Unresolved,\n\t\t\"unresolved_cached\", resolveResult.UnresolvedCached)\n}", true},
		{"the field with another value", head + "\tc.logger.Info(\"commit resolution complete\",\n\t\t\"unresolved_cached\", resolveResult.Unresolved)\n}", false},
		{"the field on another line of the log", head + "\tc.logger.Info(\"commit resolution complete\", \"unresolved\", resolveResult.Unresolved)\n\tc.logger.Info(\"facade complete\", \"unresolved_cached\", resolveResult.UnresolvedCached)\n}", false},
		{"only in a comment", head + "\tc.logger.Info(\"commit resolution complete\", // \"unresolved_cached\", resolveResult.UnresolvedCached\n\t\t\"unresolved\", resolveResult.Unresolved)\n}", false},
		{"no such line", head + "}", false},
		{"the line twice", head + "\tc.logger.Info(\"commit resolution complete\", \"unresolved_cached\", resolveResult.UnresolvedCached)\n\tc.logger.Info(\"commit resolution complete\", \"unresolved_cached\", resolveResult.UnresolvedCached)\n}", false},
	} {
		if got := oneShotLineCarriesTheHeldCommits(srctest.StripGoComments(tc.body)); got != tc.want {
			t.Errorf("planted %q: %v, want %v", tc.name, got, tc.want)
		}
	}
	if !oneShotLineCarriesTheHeldCommits(srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func (c *Collector) CollectRepo("))) {
		t.Error(`Collector.CollectRepo's "commit resolution complete" line does not carry "unresolved_cached", resolveResult.UnresolvedCached`)
	}
}

// TestReusedResolverDoesNotStampFromItsCaches: the stamp is written for an
// answer a call got from GitHub, never for one replayed from the resolver's
// caches. A resolver is built per job, so a replay is always of an answer
// of the same run; should one ever be run twice, its second run answers
// from its caches, asks GitHub nothing, and so must not move the stamp its
// first run wrote: a stamp that moves without a new answer never expires.
func TestReusedResolverDoesNotStampFromItsCaches(t *testing.T) {
	f := newHoldFixture(t)
	addr := f.addr("reused")
	f.commits(addr, 2)
	r := f.resolver()
	if _, err := r.ResolveCommits(f.ctx, f.repoID, f.tag, "r"); err != nil {
		t.Fatal(err)
	}
	if row := f.row(addr); row.stamps != 1 || len(f.records) != 1 {
		t.Fatalf("the first run: record %+v, %d write(s); want one stamped row from one write", row, len(f.records))
	}
	// Time passes: the stamp is a week old when the same resolver runs again.
	f.age("7 days", "0 days")
	was := f.row(addr)
	lookups := f.api.lookups()

	res, err := r.ResolveCommits(f.ctx, f.repoID, f.tag, "r")
	if err != nil {
		t.Fatal(err)
	}
	if f.api.lookups() != lookups {
		t.Fatalf("the second run of the resolver made %d lookup(s); the test needs it to answer from its caches", f.api.lookups()-lookups)
	}
	if len(f.records) != 1 || res.AddressesStamped != 0 {
		t.Errorf("the second run wrote the record (%d writes in all, addresses_stamped=%d): a replayed answer is not a new one", len(f.records), res.AddressesStamped)
	}
	if now := f.row(addr); now.stamp == nil || !now.stamp.Equal(*was.stamp) {
		t.Errorf("the stamp moved from %v to %v with no new answer from GitHub", was.stamp, now.stamp)
	}
}

// TestStoredStateHoldsEverySpellingOfTheAddress: what the record holds of
// an address holds for every spelling a commit gives it. The store answers
// per spelling asked, compared in the database; the run keys the answers
// by model.EmailKey, so a commit spelled in another letter case than the
// stored row is held by its stamp (no request), and one whose address is
// recorded without a stamp is not written again.
func TestStoredStateHoldsEverySpellingOfTheAddress(t *testing.T) {
	f := newHoldFixture(t)
	// Held: stored in mixed case, committed in lower and upper case.
	held := f.addr("mixed.case")
	f.seedRow("Mixed.Case"+held[len("mixed.case"):], "-1 day")
	f.commits(held, 2)
	f.commit(strings.ToUpper(held))
	// Held, and committed ONLY in a spelling that is not its own key: the
	// run never meets the folded spelling, and the stamp holds all the same.
	upperOnly := f.addr("upper.only")
	f.seedRow(upperOnly, "-1 day")
	f.commits(strings.ToUpper(upperOnly), 2)
	// Recorded, never stamped: stored in lower case, committed in upper
	// case; this run's lookup answers 404, which stamps nothing.
	recorded := f.addr("recorded")
	f.seedRow(recorded, "")
	f.api.set(f.commit(strings.ToUpper(recorded)), answerStatus(http.StatusNotFound))

	res := f.mustCycle()

	if n := f.api.lookups(); n != 1 {
		t.Errorf("%d commit lookups, want 1 (the recorded address; the held one is asked nothing in any spelling)", n)
	}
	if u, c := f.search.calls(held); u != 0 || c != 0 {
		t.Errorf("the held address was searched (%d, %d) times", u, c)
	}
	if u, c := f.search.calls(strings.ToUpper(held)); u != 0 || c != 0 {
		t.Errorf("the held address, in upper case, was searched (%d, %d) times", u, c)
	}
	if u, c := f.search.calls(strings.ToUpper(upperOnly)); u != 0 || c != 0 {
		t.Errorf("the address committed only in upper case was searched (%d, %d) times: its stored stamp holds it", u, c)
	}
	if res.UnresolvedCached != 5 || res.Unresolved != 6 {
		t.Errorf("unresolved_cached=%d unresolved=%d, want 5 and 6", res.UnresolvedCached, res.Unresolved)
	}
	if len(f.records) != 0 {
		t.Errorf("the record was written %v; the one address not held is recorded already, in another spelling", f.records)
	}
	if row := f.row(recorded); row.rows != 1 || row.stamps != 0 || row.email != recorded {
		t.Errorf("the recorded address: %+v, want its one row unchanged", row)
	}
	f.accountedFor(res)
}

// TestAddressTooLongForTheIndexIsCountedAndAskedAgain: PostgreSQL refuses a
// row of the record whose address is too long to be an entry of its unique
// index (SQLSTATE 54000). The resolver has no rule of its own for that: it
// is a record write that failed. Counted, named in the run's one WARN (the
// first error is PostgreSQL's refusal, code included), the run completes,
// nothing is stored, and the next collection asks about the address again
// and warns again. The refusal is the real store's against the real index:
// the address is handed to the store in place of the commit's, because the
// commits table's own indexes on the author address refuse such a commit
// before a resolver could meet it.
func TestAddressTooLongForTheIndexIsCountedAndAskedAgain(t *testing.T) {
	f := newHoldFixture(t)
	var valid bool
	if err := f.pool.QueryRow(f.ctx, `SELECT COALESCE((SELECT x.indisvalid FROM pg_catalog.pg_index x
		JOIN pg_catalog.pg_class i ON i.oid = x.indexrelid JOIN pg_catalog.pg_namespace n ON n.oid = i.relnamespace
		WHERE n.nspname = 'aveloxis_data' AND i.relname = 'uq_unresolved_commit_emails_email_lower'), FALSE)`).Scan(&valid); err != nil || !valid {
		t.Fatalf("the package's database has no valid unique index on the record (valid %v, err %v): the migrate builds it", valid, err)
	}
	addr := f.addr("author")
	hash := f.commit(addr)
	// 4,000 characters that do not compress, then the fixture's domain.
	long := ""
	for i := 0; len(long) < 4000; i++ {
		long += fmt.Sprintf("%08x", uint32(i)*2654435761)
	}
	long = f.addr(long)
	f.tune = func(r *CommitResolver) {
		inner := r.recordUnresolved
		r.recordUnresolved = func(ctx context.Context, _ string, tried bool) error {
			return inner(ctx, long, tried)
		}
	}

	for cycle := 1; cycle <= 2; cycle++ {
		res := f.mustCycle()
		if res.UnresolvedRecordFailed != 1 || res.AddressesStamped != 0 || res.Unresolved != 1 || res.Errors != 0 {
			t.Fatalf("cycle %d: unresolved_record_failed=%d addresses_stamped=%d unresolved=%d errors=%d; want 1, 0, 1, 0",
				cycle, res.UnresolvedRecordFailed, res.AddressesStamped, res.Unresolved, res.Errors)
		}
		if n := f.api.lookupsOf(hash); n != cycle {
			t.Errorf("cycle %d: the commit was looked up %d time(s) in all; an address that could not be recorded is asked about at every collection", cycle, n)
		}
		warns := f.logged("WARN", "could not be recorded")
		if len(warns) != cycle {
			t.Fatalf("cycle %d: %d WARN(s) in all, want one per run", cycle, len(warns))
		}
		if first, _ := warns[cycle-1]["first_error"].(string); !strings.Contains(first, "54000") || !strings.Contains(first, "uq_unresolved_commit_emails_email_lower") {
			t.Errorf("cycle %d: the WARN's first error does not name PostgreSQL's refusal and the index: %q", cycle, first)
		}
		if got := f.logged("INFO", "commit resolution complete"); len(got) != cycle {
			t.Errorf("cycle %d: %d completion line(s) in all, want one per run", cycle, len(got))
		}
		f.accountedFor(res)
	}
	if row := f.row(long); row.rows != 0 {
		t.Errorf("the address too long to index was stored: %d row(s)", row.rows)
	}
	if row := f.row(addr); row.rows != 0 {
		t.Errorf("the commit's own address was stored although every write was the long one's: %+v", row)
	}
}

// searchStatusServer is a GitHub API whose user search answers with the
// given status (and a body as GitHub would send with it), whose commit
// search answers "no match", and whose every other path is the fixture's
// commit API. It counts the searches of each kind.
func searchStatusServer(f *holdFixture, status int, body string) (srv *httptest.Server, user, commit *atomic.Int64) {
	user, commit = new(atomic.Int64), new(atomic.Int64)
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case strings.HasPrefix(req.URL.Path, "/search/users"):
			user.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			fmt.Fprint(w, body)
		case strings.HasPrefix(req.URL.Path, "/search/commits"):
			commit.Add(1)
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"total_count":0,"incomplete_results":false,"items":[]}`)
		default:
			f.api.ServeHTTP(w, req)
		}
	}))
	return srv, user, commit
}

// TestOnlyAnAnswerAboutTheAddressStamps drives the real GitHub search client
// against a server, after a commit lookup that answered 200 with no linked
// author. The address is stamped when the searches answer about it: no
// match from both, or a 422 from the first (GitHub's "this cannot be
// searched", at which the pair ends). It is NOT stamped when the search is
// refused for a reason that is not the address: a plain 403 is an answer
// about the key that happened to be drawn, a 404 or 410 about the path, a
// 400 about the request. One refused key in the pool would otherwise stamp
// every address whose search drew it, for 30 days, with no search having
// said anything about it.
func TestOnlyAnAnswerAboutTheAddressStamps(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		stamped bool
		// commitSearches: whether the commit search is reached.
		commitSearches int64
	}{
		{"200, no match", http.StatusOK, `{"total_count":0,"incomplete_results":false,"items":[]}`, true, 1},
		{"422, the address cannot be searched", http.StatusUnprocessableEntity, `{"message":"Validation Failed","errors":[{"resource":"Search","field":"q","code":"invalid"}]}`, true, 0},
		// The same status with the pagination cap's body is not about the
		// address: the rule asks for the sentinel, never for "was it a 422".
		{"422, the pagination cap", http.StatusUnprocessableEntity, `{"message":"Only the first 1000 search results are available","documentation_url":"https://docs.github.com/v3/search/"}`, false, 0},
		{"403, not a rate limit", http.StatusForbidden, `{"message":"Resource not accessible by personal access token","status":"403"}`, false, 0},
		{"404", http.StatusNotFound, `{"message":"Not Found"}`, false, 0},
		{"410", http.StatusGone, `{"message":"Gone"}`, false, 0},
		{"451", http.StatusUnavailableForLegalReasons, `{"message":"Unavailable"}`, false, 0},
		{"409", http.StatusConflict, `{"message":"Conflict"}`, false, 0},
		{"400", http.StatusBadRequest, `{"message":"Bad Request"}`, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHoldFixture(t)
			addr := f.addr("asked")
			hashes := f.commits(addr, 2)
			srv, user, commit := searchStatusServer(f, tc.status, tc.body)
			defer srv.Close()
			f.tune = func(r *CommitResolver) {
				lg := slog.New(slog.NewJSONHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
				keys := platform.NewKeyPool([]string{"x"}, lg)
				r.http = platform.NewHTTPClient(srv.URL, keys, lg, platform.AuthGitHub)
				r.searchClient = github.New(srv.URL, keys, lg)
			}

			res := f.mustCycle()

			if user.Load() != 1 || commit.Load() != tc.commitSearches {
				t.Fatalf("%d user and %d commit searches were sent, want 1 and %d", user.Load(), commit.Load(), tc.commitSearches)
			}
			row := f.row(addr)
			if (row.stamps > 0) != tc.stamped || row.rows != 1 || (res.AddressesStamped == 1) != tc.stamped {
				t.Errorf("the record of the address: %+v, addresses_stamped=%d; want one row, stamped = %v", row, res.AddressesStamped, tc.stamped)
			}
			// The commits are handled as before either way: unresolved,
			// cached for the run, no error and no abort.
			if res.Unresolved != 2 || res.Errors != 0 || res.TransientSkipped != 0 || res.KeyExhausted != 0 || res.LookupNoLink != 1 {
				t.Errorf("unresolved=%d errors=%d transient_skipped=%d key_exhausted=%d lookup_no_link=%d; want 2, 0, 0, 0, 1",
					res.Unresolved, res.Errors, res.TransientSkipped, res.KeyExhausted, res.LookupNoLink)
			}
			for _, h := range hashes {
				if c := f.credit(h); c.login != "" || c.authorID != "" {
					t.Errorf("commit %s is credited to (%q, %q)", h[32:], c.login, c.authorID)
				}
			}
			f.accountedFor(res)
			// The next collection asks again exactly when nothing was stamped.
			before := f.api.lookups()
			f.mustCycle()
			if asked := f.api.lookups() > before; asked == tc.stamped {
				t.Errorf("the next collection asked about the address = %v, want %v", asked, !tc.stamped)
			}
		})
	}
}

// TestEveryCommitHandledWithoutAnErrorStartsTheStaleCloneCountAgain: fifty
// lookups IN A ROW that answer 422 mean the clone's commits are not this
// repository's, and the run stops. The rule is 0.30.4's, applied to every
// commit alike: any commit handled without an error starts the fifty
// again, whatever handled it. One address has a commit every 30 among 120
// commits that answer 422; in each case the run must NOT abort.
//
// That includes a commit held by a stamp, and the replays of its address,
// although no request was made for them. This is a decision (the plan's
// risk R9), with a cost that is accepted and written at the count: on a
// wholly stale clone whose held commits sit fewer than fifty apart, the
// abort does not fire and every commit that is not held costs its lookup
// and a WARN at every run. The other choice (a held commit does not start
// the count again) made a partly stale clone abort at every run where
// 0.30.4 did not, and left the commits behind the abort with no strategy
// at all: TestPartlyStaleCloneIsNotAbortedOnceItsAnsweredAddressIsHeld.
func TestEveryCommitHandledWithoutAnErrorStartsTheStaleCloneCountAgain(t *testing.T) {
	// The control: with nothing in between, the fifty are counted and the
	// run stops, having asked about fifty commits.
	t.Run("nothing in between: the run stops at fifty", func(t *testing.T) {
		f := newHoldFixture(t)
		f.api.deflt = answerStatus(http.StatusUnprocessableEntity)
		for i := range 120 {
			f.commit(f.addr(fmt.Sprintf("stale%d", i)))
		}
		res := f.mustCycle()
		if n := f.api.lookups(); n != 50 || res.Consecutive422 != 50 || len(f.logged("ERROR", "commits do not belong to this repo")) != 1 {
			t.Errorf("%d lookups, consecutive_422=%d; want the run to stop at 50 in a row with its ERROR", n, res.Consecutive422)
		}
		f.accountedFor(res)
	})
	for _, tc := range []struct {
		name string
		// between prepares the address whose commits stand every 30, and
		// returns it with the answer its commits' lookups get (nil: the
		// lookup is never made, or answers the default 422 and must not be
		// reached).
		between func(f *holdFixture) (email string, answer *holdAnswer)
		// lookups: how many commit lookups the address itself costs.
		lookups int
	}{
		{"held by a stamp (the skip, then replays of its address)", func(f *holdFixture) (string, *holdAnswer) {
			held := f.addr("held")
			f.seedRow(held, "-1 day")
			return held, nil
		}, 0},
		{"answered no account (then replays)", func(f *holdFixture) (string, *holdAnswer) {
			a := answerNoLink(f.committerLogin, f.committerID)
			return f.addr("answered"), &a
		}, 1},
		{"a plain miss: not on the forge (then replays)", func(f *holdFixture) (string, *holdAnswer) {
			a := answerStatus(http.StatusNotFound)
			return f.addr("gone"), &a
		}, 1},
		{"an automation address", func(f *holdFixture) (string, *holdAnswer) {
			return "builder[bot]@" + f.tag + ".example.invalid", nil
		}, 0},
		{"resolved by the commit lookup (then replays)", func(f *holdFixture) (string, *holdAnswer) {
			a := answerLinked(f.tag+"_linked", f.committerID+3, f.committerLogin, f.committerID)
			return f.addr("linked"), &a
		}, 1},
		{"resolved by the database (then replays)", func(f *holdFixture) (string, *holdAnswer) {
			known := f.addr("known")
			f.knownContributor(f.tag+"_known", known)
			return known, nil
		}, 0},
		{"resolved by a no-reply address (then replays)", func(f *holdFixture) (string, *holdAnswer) {
			return fmt.Sprintf("avholdnr%d@users.noreply.github.com", f.committerID), nil
		}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHoldFixture(t)
			f.api.deflt = answerStatus(http.StatusUnprocessableEntity)
			email, answer := tc.between(f)
			for i := range 120 {
				if i%30 == 15 {
					h := f.commit(email)
					if answer != nil {
						f.api.set(h, *answer)
					}
				}
				f.commit(f.addr(fmt.Sprintf("stale%d", i)))
			}
			res := f.mustCycle()
			if len(f.logged("ERROR", "commits do not belong to this repo")) != 0 || res.Consecutive422 >= 50 {
				t.Errorf("the run aborted (consecutive_422=%d): a commit handled without an error did not start the count again", res.Consecutive422)
			}
			if n := f.api.lookups(); n != 120+tc.lookups {
				t.Errorf("%d lookups, want %d (the 120 that answer 422, and %d for the address in between)", n, 120+tc.lookups, tc.lookups)
			}
			if res.Errors != 120 {
				t.Errorf("errors=%d, want the 120 commits that answer 422", res.Errors)
			}
			f.accountedFor(res)
		})
	}
}

// TestPartlyStaleCloneIsNotAbortedOnceItsAnsweredAddressIsHeld: a clone
// whose branch holds some commits GitHub does not have for the repository
// (60 here, in runs of 25, 25 and 10) among commits it does have. In 0.30.4
// the commits of an address with no account, standing between those runs,
// were looked up or replayed at every collection and started the fifty
// again, so the repository never aborted. From the second collection of
// 0.30.5 those commits are held. They must go on starting the count again:
// otherwise the run aborts at every collection from then on, and the abort
// ends the loop, so a commit behind it gets no strategy at all, not even
// the ones that cost nothing. A no-reply author's commit that arrives after
// the first collection must be credited by the second.
func TestPartlyStaleCloneIsNotAbortedOnceItsAnsweredAddressIsHeld(t *testing.T) {
	f := newHoldFixture(t)
	f.api.deflt = answerStatus(http.StatusUnprocessableEntity)
	answered := f.addr("answered")
	noLink := answerNoLink(f.committerLogin, f.committerID)
	stale := 0
	for _, run := range []int{25, 25, 10} {
		f.api.set(f.commit(answered), noLink)
		for range run {
			f.commit(f.addr(fmt.Sprintf("stale%d", stale)))
			stale++
		}
	}

	res := f.mustCycle()
	if n := f.api.lookups(); n != 61 || len(f.logged("ERROR", "commits do not belong to this repo")) != 0 || res.AddressesStamped != 1 {
		t.Fatalf("cycle 1: %d lookups, addresses_stamped=%d; want 61 (the 60 that answer 422 and the answered address once), no abort, the address stamped", n, res.AddressesStamped)
	}

	// A commit arrives whose author is found for free.
	login := fmt.Sprintf("avholdnr%d", f.committerID)
	late := f.commit(login + "@users.noreply.github.com")

	res = f.mustCycle()
	if aborts := f.logged("ERROR", "commits do not belong to this repo"); len(aborts) != 0 {
		t.Errorf("cycle 2 aborted (%v): the held commits of the answered address no longer start the count again", aborts[0]["remaining"])
	}
	if c := f.credit(late); c.login != login {
		t.Errorf("the no-reply author's commit is credited to %q, want %q: the run never reached it", c.login, login)
	}
	if n := f.api.lookups(); n != 121 {
		t.Errorf("%d lookups after two cycles, want 121 (cycle 2 asks about the 60 again and about nothing else)", n)
	}
	if res.UnresolvedCached != 3 || res.ResolvedNoreply != 1 || res.Errors != 60 {
		t.Errorf("cycle 2: unresolved_cached=%d noreply=%d errors=%d, want 3, 1, 60", res.UnresolvedCached, res.ResolvedNoreply, res.Errors)
	}
	f.accountedFor(res)
}

// TestSecondArrivalOfACommitTakesItsFirstAnswer: a run answers a commit
// once. The run reads distinct pairs of commit hash and author address, and
// the rows of one commit normally carry one address; should they carry two,
// the commit arrives twice. Its second arrival takes the answer of its
// first by the commit's hash, whatever that answer was, held included: no
// second database lookup and no request for a commit already decided, as
// after every other answer of the chain.
func TestSecondArrivalOfACommitTakesItsFirstAnswer(t *testing.T) {
	f := newHoldFixture(t)
	held, other := f.addr("held"), f.addr("other")
	f.seedRow(held, "-1 day")
	const hash = "00000000000000000000000000000000030500cc"
	r := f.resolver()
	commits := []unresolvedCommit{{Hash: hash, Email: held}, {Hash: hash, Email: other}}
	if err := r.loadUnresolvedRun(f.ctx, commits); err != nil {
		t.Fatal(err)
	}
	res := &ResolveResult{}
	first, cached, err := r.resolveOne(f.ctx, f.repoID, f.tag, "r", commits[0], res)
	if err != nil || cached || first.miss != missHeld {
		t.Fatalf("the first arrival: (%+v, cached %v, %v); want the address held", first, cached, err)
	}
	second, cached, err := r.resolveOne(f.ctx, f.repoID, f.tag, "r", commits[1], res)
	if err != nil || !cached || second.miss != missHeld || second.login != "" {
		t.Errorf("the second arrival of the commit, under another address: (%+v, cached %v, %v); want its first answer from the run's cache", second, cached, err)
	}
	if n := f.api.lookups() + f.search.totalCalls(); n != 0 {
		t.Errorf("%d request(s) were made for a commit the run had already answered", n)
	}
}

// TestSearchHitAfterANoLinkLookupIsCredited: what must still work. The
// commit lookup says no account is linked to the author (the answer the
// removed committer fallback used to swallow), and then a search finds the
// author: by the user search, or by the commit search when the user search
// finds no one. The commit is credited to that account, the address is its
// alias, and nothing is stamped or recorded: a "no link" lookup is half of
// the proof, and a search hit is the other half going the other way.
func TestSearchHitAfterANoLinkLookupIsCredited(t *testing.T) {
	for _, byCommitSearch := range []bool{false, true} {
		name := "the user search finds the author"
		if byCommitSearch {
			name = "the commit search finds the author"
		}
		t.Run(name, func(t *testing.T) {
			f := newHoldFixture(t)
			addr := f.addr("found")
			hashes := f.commits(addr, 2)
			login, id := f.tag+"_found", f.committerID+9
			hit := holdSearchAnswer{login: login, id: id}
			if byCommitSearch {
				f.search.commit[addr] = hit
			} else {
				f.search.user[addr] = hit
			}

			res := f.mustCycle()

			for _, h := range hashes {
				if c := f.credit(h); c.login != login || c.authorID == "" {
					t.Errorf("commit %s is credited to (%q, %q), want the account the search found (%q) and its contributor", h[32:], c.login, c.authorID, login)
				}
			}
			if got := res.ResolvedSearch + res.ResolvedCommitSearch; got != 1 || (res.ResolvedCommitSearch == 1) != byCommitSearch || res.ResolvedDBHit != 1 {
				t.Errorf("search=%d commit_search=%d db_hit=%d; want one commit resolved by the search that found the author and its second commit by the run's cache",
					res.ResolvedSearch, res.ResolvedCommitSearch, res.ResolvedDBHit)
			}
			if res.LookupNoLink != 1 || res.Unresolved != 0 || res.AddressesStamped != 0 || len(f.records) != 0 {
				t.Errorf("lookup_no_link=%d unresolved=%d addresses_stamped=%d record writes=%v; want 1, 0, 0, none", res.LookupNoLink, res.Unresolved, res.AddressesStamped, f.records)
			}
			if row := f.row(addr); row.rows != 0 {
				t.Errorf("a resolved address is in the unresolved record: %+v", row)
			}
			if n := f.contributorsOf(login); n != 1 {
				t.Errorf("%d contributor rows for the account the search found, want 1", n)
			}
			if n := f.contributorsOf(f.committerLogin); n != 0 {
				t.Errorf("%d contributor row(s) for the committer", n)
			}
			f.accountedFor(res)
		})
	}
}

// TestHeldAddressIsDecidedOncePerRun: a held address is looked up in the
// database once in a run, for its first commit; its other commits take that
// answer from the run's cache. Held commits are the bulk of every run once
// the record is stamped, and one statement per held COMMIT is the cost
// class 0.30.4 removed. Shown by what the run does when the database comes
// to know the address in the middle of it (here: while another address is
// being searched): the held address's later commit is still held, as any
// address decided earlier in a run is; the next collection credits it.
func TestHeldAddressIsDecidedOncePerRun(t *testing.T) {
	f := newHoldFixture(t)
	held, other := f.addr("held"), f.addr("other")
	f.seedRow(held, "-1 day")
	login := f.tag + "_late"
	first := f.commit(held)
	f.commit(other)
	later := f.commits(held, 2)
	f.search.user[other] = holdSearchAnswer{before: func() { f.knownContributor(login, held) }}

	res := f.mustCycle()

	for _, h := range append(later, first) {
		if c := f.credit(h); c.login != "" || c.authorID != "" {
			t.Errorf("commit %s of the held address is credited to (%q, %q) in the run that had already decided the address", h[32:], c.login, c.authorID)
		}
	}
	if res.UnresolvedCached != 3 || res.ResolvedDBHit != 0 {
		t.Errorf("unresolved_cached=%d db_hit=%d, want 3 and 0: the address is decided once per run", res.UnresolvedCached, res.ResolvedDBHit)
	}
	// The next collection asks the database first, as always (the other
	// address, stamped by the first run, is the one held commit).
	res = f.mustCycle()
	if res.ResolvedDBHit != 3 || res.UnresolvedCached != 1 {
		t.Errorf("the next collection: db_hit=%d unresolved_cached=%d, want 3 and 1", res.ResolvedDBHit, res.UnresolvedCached)
	}
}

// TestHeldAddressOffTheBranchIsCountedAsOffTheBranch: the hold is consulted
// after the check that the commit is still on the default branch. Either
// way no request is made; the order decides only the counter: a held
// address's commit that history rewriting took off the branch is counted
// not_on_default_branch, as it was before the hold existed, not
// unresolved_cached.
func TestHeldAddressOffTheBranchIsCountedAsOffTheBranch(t *testing.T) {
	f := newHoldFixture(t)
	held := f.addr("held")
	f.seedRow(held, "-1 day")
	f.commits(held, 3)
	f.tune = func(r *CommitResolver) { r.listed, r.defaultBranch = true, map[string]bool{} }

	res := f.mustCycle()

	if res.NotOnDefaultBranch != 3 || res.UnresolvedCached != 0 || res.Unresolved != 0 {
		t.Errorf("not_on_default_branch=%d unresolved_cached=%d unresolved=%d, want 3, 0, 0", res.NotOnDefaultBranch, res.UnresolvedCached, res.Unresolved)
	}
	if f.api.lookups() != 0 || f.search.totalCalls() != 0 {
		t.Errorf("%d lookups and %d searches were made", f.api.lookups(), f.search.totalCalls())
	}
	f.accountedFor(res)
}
