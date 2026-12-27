// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"fmt"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestResetObservationChangesNothingThePoolDoes drives the pool through one
// scripted run of answers on a fake clock and compares everything the pool
// decides from them with a recorded trace: every key's tracked balances and
// resets, the end of every bench, the key each bucket would lease next, and
// the four reset-agreement totals.
//
// The trace below was recorded by running this same test against the code
// as it stood before the reset-agreement counts were split by distance and
// before the refusal log lines said what the pool tracked. Those two changes
// only observe. If this test fails, one of them has changed what the pool
// tracks, benches or leases, and that is the defect: fix the code, never the
// trace.
//
// The script covers: the first answer on a key, answers naming the tracked
// reset, an earlier one and a later one, each one second away, two seconds
// away, three seconds away and ten minutes away, on both buckets; an answer
// with no reset, with a reset of 0 and with one that is not a number; a
// refusal whose reset is ahead (earlier than, equal to and later than the
// tracked one, as a 403 and as a 429); a refusal answered inside its own
// reset second, on a key with a tracked window and on one with none; search
// refusals; a refusal on a resource the pool does not track; a GitLab key;
// and the clock crossing the end of a bench and the end of a window.
func TestResetObservationChangesNothingThePoolDoes(t *testing.T) {
	kp := NewKeyPool([]string{"k0", "k1", "k2", "k3"}, testLogger())
	kp.RecordResetAgreement()
	t0 := time.Unix(fakeClockEpoch, 0)
	w := t0.Add(40 * time.Minute) // the reset of the window the script starts on

	var trace []string
	rel := func(at time.Time) string {
		if at.IsZero() {
			return "-"
		}
		return at.Sub(t0).String()
	}
	// one is a key as the pool holds it: each tracked balance at its tracked
	// reset, the end of the core, graphql and search benches, the refusal
	// count, and the two flags of a key with one unified budget.
	one := func(k *APIKey) string {
		return fmt.Sprintf("core=%d@%s gql=%d@%s bench=%s/%s/%s refusals=%d unified=%t unread=%t",
			k.Remaining, rel(k.ResetAt), k.GraphQLRemaining, rel(k.GraphQLResetAt),
			rel(k.refusedUntil), rel(k.graphQLRefusedUntil), rel(k.searchRefusedUntil),
			k.refusals, k.unifiedBudget, k.windowUnread)
	}
	all := func(pool *KeyPool) string {
		var b strings.Builder
		for i, k := range pool.keys {
			fmt.Fprintf(&b, " | k%d %s", i, one(k))
		}
		return b.String()
	}
	// answerOn applies one response to one key at now, as UpdateFromResponse
	// does, and records that key. A response changes no other key.
	answerOn := func(pool *KeyPool, name string, key int, resp *http.Response, now time.Time) {
		pool.mu.Lock()
		pool.updateFromResponseLocked(pool.keys[key], resp, now)
		trace = append(trace, fmt.Sprintf("%s (k%d at %s): %s", name, key, rel(now), one(pool.keys[key])))
		pool.mu.Unlock()
	}
	answer := func(name string, key int, resp *http.Response, now time.Time) { answerOn(kp, name, key, resp, now) }
	// leaseOn asks, for each bucket, which key the pool would lease at now,
	// three times over (the order the cursor gives), as Acquire does before
	// it counts the lease. It records every key afterwards.
	leaseOn := func(pool *KeyPool, name string, now time.Time) {
		pool.mu.Lock()
		var b strings.Builder
		for _, res := range []Resource{ResourceCore, ResourceGraphQL, ResourceSearch} {
			for range 3 {
				pool.refillLocked(now, res)
				key, verdict, wake, _ := pool.selectLocked(now, res, false)
				if verdict == verdictAdmit {
					fmt.Fprintf(&b, " %s=k%d", res, slices.Index(pool.keys, key))
				} else {
					fmt.Fprintf(&b, " %s=blocked(%d until %s)", res, verdict, rel(wake))
				}
			}
		}
		trace = append(trace, fmt.Sprintf("%s at %s:%s%s", name, rel(now), b.String(), all(pool)))
		pool.mu.Unlock()
	}
	lease := func(now time.Time) { leaseOn(kp, "lease", now) }
	refusal := func(status int, resource string, reset int64) *http.Response {
		resp := exhausted403(reset)
		resp.StatusCode = status
		if resource == "" {
			resp.Header.Del("X-RateLimit-Resource")
		} else {
			resp.Header.Set("X-RateLimit-Resource", resource)
		}
		return resp
	}
	withReset := func(resp *http.Response, reset string) *http.Response {
		if reset == "" {
			resp.Header.Del("X-RateLimit-Reset")
		} else {
			resp.Header.Set("X-RateLimit-Reset", reset)
		}
		return resp
	}
	at := func(d time.Duration) time.Time { return t0.Add(d) }
	sec := func(base time.Time, d int) int64 { return base.Unix() + int64(d) }

	// The first answer on a key, then answers that name the tracked reset.
	answer("core first answer", 0, windowResp("core", "4900", w.Unix()), at(0))
	answer("core equal, lower", 0, windowResp("core", "4890", w.Unix()), at(time.Second))
	answer("core equal, higher", 0, windowResp("core", "4895", w.Unix()), at(2*time.Second))
	// Earlier resets, near and far.
	answer("core 1s earlier", 0, windowResp("core", "4000", sec(w, -1)), at(3*time.Second))
	answer("core 2s earlier", 0, windowResp("core", "3990", sec(w, -2)), at(4*time.Second))
	answer("core 3s earlier", 0, windowResp("core", "3000", sec(w, -3)), at(5*time.Second))
	answer("core 10m earlier", 0, windowResp("core", "100", sec(w, -600)), at(6*time.Second))
	lease(at(7 * time.Second))
	// Later resets, near and far. Each one moves the tracked window.
	answer("core 1s later", 0, windowResp("core", "4800", sec(w, 1)), at(8*time.Second))
	answer("core 2s later", 0, windowResp("core", "4790", sec(w, 3)), at(9*time.Second))
	answer("core 3s later", 0, windowResp("core", "4780", sec(w, 6)), at(10*time.Second))
	answer("core 10m later", 0, windowResp("core", "4999", sec(w, 606)), at(11*time.Second))
	// No reset, a reset of 0, a reset that is not a number.
	answer("core no reset, lower", 0, withReset(windowResp("core", "4990", 0), ""), at(12*time.Second))
	answer("core no reset, higher", 0, withReset(windowResp("core", "4995", 0), ""), at(13*time.Second))
	answer("core reset 0", 0, windowResp("core", "7", 0), at(14*time.Second))
	answer("core reset not a number", 0, withReset(windowResp("core", "4980", 0), "soon"), at(15*time.Second))
	answer("no resource header, equal", 0, windowResp("", "4970", sec(w, 606)), at(16*time.Second))
	// The same walk on the graphql bucket.
	answer("graphql first answer", 0, windowResp("graphql", "4700", w.Unix()), at(17*time.Second))
	answer("graphql equal, lower", 0, windowResp("graphql", "4690", w.Unix()), at(18*time.Second))
	answer("graphql 2s earlier", 0, windowResp("graphql", "4000", sec(w, -2)), at(19*time.Second))
	answer("graphql 3s earlier", 0, windowResp("graphql", "3000", sec(w, -3)), at(20*time.Second))
	answer("graphql 2s later", 0, windowResp("graphql", "4600", sec(w, 2)), at(21*time.Second))
	answer("graphql 3s later", 0, windowResp("graphql", "4500", sec(w, 5)), at(22*time.Second))
	lease(at(23 * time.Second))

	// Refusals whose reset is ahead, on a key that tracks a later window.
	answer("k1 core window", 1, windowResp("core", "4310", w.Unix()), at(30*time.Second))
	answer("k1 graphql window", 1, windowResp("graphql", "4200", w.Unix()), at(31*time.Second))
	answer("k1 core 403, reset 7m ahead, earlier than tracked", 1, refusal(403, "core", sec(t0, 420)), at(32*time.Second))
	answer("k1 graphql 403, reset equal to tracked", 1, refusal(403, "graphql", w.Unix()), at(33*time.Second))
	lease(at(34 * time.Second))
	answer("k2 core window", 2, windowResp("core", "4305", w.Unix()), at(35*time.Second))
	answer("k2 core 429, reset later than tracked", 2, refusal(429, "core", sec(w, 300)), at(36*time.Second))
	answer("k2 403 with no resource header, reset earlier than its bench", 2, refusal(403, "", sec(t0, 500)), at(37*time.Second))
	// Refusals answered inside their own reset second.
	answer("k3 core 403 inside its reset second, nothing tracked", 3, refusal(403, "core", sec(t0, 40)), at(40*time.Second+400*time.Millisecond))
	answer("k0 graphql 403 inside its reset second, window tracked", 0, refusal(403, "graphql", sec(t0, 41)), at(41*time.Second+900*time.Millisecond))
	// Search keeps no balance; a refusal benches search only.
	answer("k0 search 403, reset 30s ahead", 0, refusal(403, "search", sec(t0, 72)), at(42*time.Second))
	answer("k1 search 403 inside its reset second", 1, refusal(403, "search", sec(t0, 43)), at(43*time.Second+100*time.Millisecond))
	answer("k0 search answer", 0, windowResp("search", "29", sec(t0, 72)), at(44*time.Second))
	// A resource the pool does not track.
	answer("k0 code_search 403", 0, refusal(403, "code_search", sec(t0, 90)), at(45*time.Second))
	lease(at(46 * time.Second))
	// The order keys are lent to a subprocess in (it reads the real clock,
	// by which every bench above ended long ago).
	lent, giveBack := kp.LendTokens(0)
	giveBack()
	trace = append(trace, "lend order: "+strings.Join(lent, ","))

	// A refusal on a key nothing was ever tracked for, then a second refusal
	// that names an earlier reset than the first: a bench is never shortened.
	kp2 := NewKeyPool([]string{"fresh"}, testLogger())
	answerOn(kp2, "fresh key core 403, reset 15m ahead", 0, refusal(403, "core", sec(t0, 900)), at(50*time.Second))
	answerOn(kp2, "fresh key core 403, reset 10m ahead", 0, refusal(403, "core", sec(t0, 600)), at(51*time.Second))
	answerOn(kp2, "fresh key graphql 429", 0, refusal(429, "graphql", sec(t0, 700)), at(52*time.Second))
	leaseOn(kp2, "fresh pool lease", at(53*time.Second))

	// A GitLab key: one window, whatever reset an answer names for it.
	kp3 := NewKeyPool([]string{"gl"}, testLogger())
	for _, a := range []struct {
		remaining string
		reset     int
		now       time.Duration
	}{
		{"90", 60, 0}, {"80", 59, time.Second}, {"85", 62, 2 * time.Second}, {"70", 30, 3 * time.Second},
		{"60", 2, 4 * time.Second}, {"95", 120, 70 * time.Second},
	} {
		answerOn(kp3, "gitlab answer naming "+strconv.Itoa(a.reset)+"s", 0, glResp(200, a.remaining, sec(t0, a.reset)), at(a.now))
	}
	answerOn(kp3, "gitlab 429", 0, glResp(429, "0", sec(t0, 130)), at(71*time.Second))
	leaseOn(kp3, "gitlab lease", at(72*time.Second))
	leaseOn(kp3, "gitlab lease", at(132*time.Second))

	// The end of a bench, in lease order: the refused key holds the higher
	// tracked balance, so it is the first choice from the instant it can be
	// leased again. That is the first instant after its reset second.
	kp4 := NewKeyPool([]string{"refused", "other"}, testLogger())
	answerOn(kp4, "bench pool, refused key window", 0, windowResp("core", "4310", w.Unix()), at(0))
	answerOn(kp4, "bench pool, other key window", 1, windowResp("core", "100", w.Unix()), at(0))
	answerOn(kp4, "bench pool, core 403 with reset 7m ahead", 0, refusal(403, "core", sec(t0, 420)), at(time.Second))
	for _, now := range []time.Duration{2 * time.Second, 420 * time.Second, 420*time.Second + 999*time.Millisecond, 421 * time.Second, 421*time.Second + time.Millisecond} {
		leaseOn(kp4, "bench pool lease", at(now))
	}

	// Much later the clock crosses the end of every bench and every window
	// of the first pool.
	lease(at(421 * time.Second))
	lease(w.Add(time.Second))
	lease(w.Add(607 * time.Second))

	// The four totals the reset-agreement line has always carried.
	counts := kp.DrainResetAgreement()
	var keys []string
	for k := range counts {
		keys = append(keys, k.Bucket+" "+k.Endpoint)
	}
	sort.Strings(keys)
	for _, name := range keys {
		for k, c := range counts {
			if k.Bucket+" "+k.Endpoint == name {
				trace = append(trace, "agreement "+name+" earlier="+strconv.Itoa(c.Earlier)+" equal="+strconv.Itoa(c.Equal)+
					" later="+strconv.Itoa(c.Later)+" untracked="+strconv.Itoa(c.Untracked))
			}
		}
	}

	got := strings.Join(trace, "\n")
	if got != strings.TrimSpace(resetObservationBaseTrace) {
		gotLines, wantLines := trace, strings.Split(strings.TrimSpace(resetObservationBaseTrace), "\n")
		for i := 0; i < len(gotLines) || i < len(wantLines); i++ {
			var g, w string
			if i < len(gotLines) {
				g = gotLines[i]
			}
			if i < len(wantLines) {
				w = wantLines[i]
			}
			if g != w {
				t.Errorf("line %d differs from the recorded trace:\n got: %s\nwant: %s", i+1, g, w)
			}
		}
		t.Fatalf("the pool no longer does what it did before the observation fields were added. Full trace:\n%s", got)
	}
}

// resetObservationBaseTrace is the trace of the script above, recorded from
// the code before the change (see the test's comment). It is not regenerated
// from the current code.
const resetObservationBaseTrace = `
core first answer (k0 at 0s): core=4900@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core equal, lower (k0 at 1s): core=4890@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core equal, higher (k0 at 2s): core=4890@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core 1s earlier (k0 at 3s): core=4890@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core 2s earlier (k0 at 4s): core=4890@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core 3s earlier (k0 at 5s): core=4890@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core 10m earlier (k0 at 6s): core=4890@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
lease at 7s: core=k1 core=k2 core=k3 graphql=k0 graphql=k1 graphql=k2 search=k0 search=k1 search=k2 | k0 core=4890@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false | k1 core=5000@- gql=5000@- bench=-/-/- refusals=0 unified=false unread=false | k2 core=5000@- gql=5000@- bench=-/-/- refusals=0 unified=false unread=false | k3 core=5000@- gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core 1s later (k0 at 8s): core=4800@40m1s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core 2s later (k0 at 9s): core=4790@40m3s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core 3s later (k0 at 10s): core=4780@40m6s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core 10m later (k0 at 11s): core=4999@50m6s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core no reset, lower (k0 at 12s): core=4990@50m6s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core no reset, higher (k0 at 13s): core=4990@50m6s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core reset 0 (k0 at 14s): core=4990@50m6s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
core reset not a number (k0 at 15s): core=4980@50m6s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
no resource header, equal (k0 at 16s): core=4970@50m6s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
graphql first answer (k0 at 17s): core=4970@50m6s gql=4700@40m0s bench=-/-/- refusals=0 unified=false unread=false
graphql equal, lower (k0 at 18s): core=4970@50m6s gql=4690@40m0s bench=-/-/- refusals=0 unified=false unread=false
graphql 2s earlier (k0 at 19s): core=4970@50m6s gql=4690@40m0s bench=-/-/- refusals=0 unified=false unread=false
graphql 3s earlier (k0 at 20s): core=4970@50m6s gql=4690@40m0s bench=-/-/- refusals=0 unified=false unread=false
graphql 2s later (k0 at 21s): core=4970@50m6s gql=4600@40m2s bench=-/-/- refusals=0 unified=false unread=false
graphql 3s later (k0 at 22s): core=4970@50m6s gql=4500@40m5s bench=-/-/- refusals=0 unified=false unread=false
lease at 23s: core=k3 core=k1 core=k2 graphql=k3 graphql=k1 graphql=k2 search=k3 search=k0 search=k1 | k0 core=4970@50m6s gql=4500@40m5s bench=-/-/- refusals=0 unified=false unread=false | k1 core=5000@- gql=5000@- bench=-/-/- refusals=0 unified=false unread=false | k2 core=5000@- gql=5000@- bench=-/-/- refusals=0 unified=false unread=false | k3 core=5000@- gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
k1 core window (k1 at 30s): core=4310@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
k1 graphql window (k1 at 31s): core=4310@40m0s gql=4200@40m0s bench=-/-/- refusals=0 unified=false unread=false
k1 core 403, reset 7m ahead, earlier than tracked (k1 at 32s): core=4310@40m0s gql=4200@40m0s bench=7m1s/-/- refusals=1 unified=false unread=false
k1 graphql 403, reset equal to tracked (k1 at 33s): core=4310@40m0s gql=0@40m0s bench=7m1s/40m1s/- refusals=2 unified=false unread=false
lease at 34s: core=k2 core=k3 core=k2 graphql=k3 graphql=k2 graphql=k3 search=k3 search=k0 search=k1 | k0 core=4970@50m6s gql=4500@40m5s bench=-/-/- refusals=0 unified=false unread=false | k1 core=4310@40m0s gql=0@40m0s bench=7m1s/40m1s/- refusals=2 unified=false unread=false | k2 core=5000@- gql=5000@- bench=-/-/- refusals=0 unified=false unread=false | k3 core=5000@- gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
k2 core window (k2 at 35s): core=4305@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
k2 core 429, reset later than tracked (k2 at 36s): core=0@45m0s gql=5000@- bench=45m1s/-/- refusals=1 unified=false unread=false
k2 403 with no resource header, reset earlier than its bench (k2 at 37s): core=0@45m0s gql=5000@- bench=45m1s/-/- refusals=2 unified=false unread=false
k3 core 403 inside its reset second, nothing tracked (k3 at 40.4s): core=0@40s gql=5000@- bench=5m40.4s/-/- refusals=1 unified=false unread=false
k0 graphql 403 inside its reset second, window tracked (k0 at 41.9s): core=4970@50m6s gql=4500@40m5s bench=-/5m41.9s/- refusals=1 unified=false unread=false
k0 search 403, reset 30s ahead (k0 at 42s): core=4970@50m6s gql=4500@40m5s bench=-/5m41.9s/1m13s refusals=2 unified=false unread=false
k1 search 403 inside its reset second (k1 at 43.1s): core=4310@40m0s gql=0@40m0s bench=7m1s/40m1s/5m43.1s refusals=3 unified=false unread=false
k0 search answer (k0 at 44s): core=4970@50m6s gql=4500@40m5s bench=-/5m41.9s/1m13s refusals=2 unified=false unread=false
k0 code_search 403 (k0 at 45s): core=4970@50m6s gql=4500@40m5s bench=-/5m41.9s/1m13s refusals=2 unified=false unread=false
lease at 46s: core=k0 core=k0 core=k0 graphql=k2 graphql=k3 graphql=k2 search=k2 search=k3 search=k2 | k0 core=4970@50m6s gql=4500@40m5s bench=-/5m41.9s/1m13s refusals=2 unified=false unread=false | k1 core=4310@40m0s gql=0@40m0s bench=7m1s/40m1s/5m43.1s refusals=3 unified=false unread=false | k2 core=0@45m0s gql=5000@- bench=45m1s/-/- refusals=2 unified=false unread=false | k3 core=5000@- gql=5000@- bench=5m40.4s/-/- refusals=1 unified=false unread=false
lend order: k3,k0,k2,k1
fresh key core 403, reset 15m ahead (k0 at 50s): core=0@15m0s gql=5000@- bench=15m1s/-/- refusals=1 unified=false unread=false
fresh key core 403, reset 10m ahead (k0 at 51s): core=0@15m0s gql=5000@- bench=15m1s/-/- refusals=2 unified=false unread=false
fresh key graphql 429 (k0 at 52s): core=0@15m0s gql=0@11m40s bench=15m1s/11m41s/- refusals=3 unified=false unread=false
fresh pool lease at 53s: core=blocked(2 until 15m1s) core=blocked(2 until 15m1s) core=blocked(2 until 15m1s) graphql=blocked(2 until 11m41s) graphql=blocked(2 until 11m41s) graphql=blocked(2 until 11m41s) search=k0 search=k0 search=k0 | k0 core=0@15m0s gql=0@11m40s bench=15m1s/11m41s/- refusals=3 unified=false unread=false
gitlab answer naming 60s (k0 at 0s): core=90@1m0s gql=5000@- bench=-/-/- refusals=0 unified=true unread=false
gitlab answer naming 59s (k0 at 1s): core=80@1m0s gql=5000@- bench=-/-/- refusals=0 unified=true unread=false
gitlab answer naming 62s (k0 at 2s): core=80@1m2s gql=5000@- bench=-/-/- refusals=0 unified=true unread=false
gitlab answer naming 30s (k0 at 3s): core=70@1m2s gql=5000@- bench=-/-/- refusals=0 unified=true unread=false
gitlab answer naming 2s (k0 at 4s): core=60@1m2s gql=5000@- bench=-/-/- refusals=0 unified=true unread=false
gitlab answer naming 120s (k0 at 1m10s): core=95@2m0s gql=5000@- bench=-/-/- refusals=0 unified=true unread=false
gitlab 429 (k0 at 1m11s): core=0@2m10s gql=5000@- bench=2m11s/-/- refusals=1 unified=true unread=false
gitlab lease at 1m12s: core=blocked(2 until 2m11s) core=blocked(2 until 2m11s) core=blocked(2 until 2m11s) graphql=k0 graphql=k0 graphql=k0 search=k0 search=k0 search=k0 | k0 core=0@2m10s gql=5000@- bench=2m11s/-/- refusals=1 unified=true unread=false
gitlab lease at 2m12s: core=k0 core=k0 core=k0 graphql=k0 graphql=k0 graphql=k0 search=k0 search=k0 search=k0 | k0 core=5000@- gql=5000@- bench=2m11s/-/- refusals=1 unified=true unread=true
bench pool, refused key window (k0 at 0s): core=4310@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
bench pool, other key window (k1 at 0s): core=100@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
bench pool, core 403 with reset 7m ahead (k0 at 1s): core=4310@40m0s gql=5000@- bench=7m1s/-/- refusals=1 unified=false unread=false
bench pool lease at 2s: core=k1 core=k1 core=k1 graphql=k0 graphql=k1 graphql=k0 search=k0 search=k1 search=k0 | k0 core=4310@40m0s gql=5000@- bench=7m1s/-/- refusals=1 unified=false unread=false | k1 core=100@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
bench pool lease at 7m0s: core=k1 core=k1 core=k1 graphql=k1 graphql=k0 graphql=k1 search=k0 search=k1 search=k0 | k0 core=4310@40m0s gql=5000@- bench=7m1s/-/- refusals=1 unified=false unread=false | k1 core=100@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
bench pool lease at 7m0.999s: core=k1 core=k1 core=k1 graphql=k0 graphql=k1 graphql=k0 search=k0 search=k1 search=k0 | k0 core=4310@40m0s gql=5000@- bench=7m1s/-/- refusals=1 unified=false unread=false | k1 core=100@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
bench pool lease at 7m1s: core=k0 core=k0 core=k0 graphql=k1 graphql=k0 graphql=k1 search=k1 search=k0 search=k1 | k0 core=4310@40m0s gql=5000@- bench=7m1s/-/- refusals=1 unified=false unread=false | k1 core=100@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
bench pool lease at 7m1.001s: core=k0 core=k0 core=k0 graphql=k0 graphql=k1 graphql=k0 search=k1 search=k0 search=k1 | k0 core=4310@40m0s gql=5000@- bench=7m1s/-/- refusals=1 unified=false unread=false | k1 core=100@40m0s gql=5000@- bench=-/-/- refusals=0 unified=false unread=false
lease at 7m1s: core=k3 core=k3 core=k3 graphql=k3 graphql=k2 graphql=k3 search=k0 search=k1 search=k2 | k0 core=4970@50m6s gql=4500@40m5s bench=-/5m41.9s/1m13s refusals=2 unified=false unread=false | k1 core=4310@40m0s gql=0@40m0s bench=7m1s/40m1s/5m43.1s refusals=3 unified=false unread=false | k2 core=0@45m0s gql=5000@- bench=45m1s/-/- refusals=2 unified=false unread=false | k3 core=5000@- gql=5000@- bench=5m40.4s/-/- refusals=1 unified=false unread=false
lease at 40m1s: core=k3 core=k1 core=k3 graphql=k1 graphql=k2 graphql=k3 search=k0 search=k1 search=k2 | k0 core=4970@50m6s gql=4500@40m5s bench=-/5m41.9s/1m13s refusals=2 unified=false unread=false | k1 core=5000@- gql=5000@- bench=7m1s/40m1s/5m43.1s refusals=3 unified=false unread=false | k2 core=0@45m0s gql=5000@- bench=45m1s/-/- refusals=2 unified=false unread=false | k3 core=5000@- gql=5000@- bench=5m40.4s/-/- refusals=1 unified=false unread=false
lease at 50m7s: core=k3 core=k0 core=k1 graphql=k0 graphql=k1 graphql=k2 search=k2 search=k3 search=k0 | k0 core=5000@- gql=5000@- bench=-/5m41.9s/1m13s refusals=2 unified=false unread=false | k1 core=5000@- gql=5000@- bench=7m1s/40m1s/5m43.1s refusals=3 unified=false unread=false | k2 core=5000@- gql=5000@- bench=45m1s/-/- refusals=2 unified=false unread=false | k3 core=5000@- gql=5000@- bench=5m40.4s/-/- refusals=1 unified=false unread=false
agreement core / earlier=7 equal=3 later=5 untracked=4
agreement graphql / earlier=3 equal=2 later=2 untracked=2
`
