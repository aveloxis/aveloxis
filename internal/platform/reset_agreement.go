// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

// ResetAgreementKey identifies a reset-agreement count: the rate-limit
// bucket and the endpoint template (Phase 0, worklist items 27/81).
type ResetAgreementKey struct {
	Bucket   string // "core" or "graphql"
	Endpoint string // endpointTemplate of the request path
}

// ResetAgreementCounts classifies responses by how their rate-limit reset
// compares with the window the pool tracks for that bucket, BEFORE the
// window guard updates it: Earlier/Equal/Later than the tracked reset, or
// Untracked (no window tracked yet). Whether GitHub's resets agree with one
// tracked window per key and bucket is what item 28 decides the tracking
// model from.
//
// EarlierFar and LaterFar count the part of Earlier and of Later whose reset
// is more than ResetNearSpread away from the tracked one. The rest of each
// (Earlier - EarlierFar, Later - LaterFar) is near. Earlier and Later stay
// the totals they have always been.
type ResetAgreementCounts struct {
	Earlier, Equal, Later, Untracked int
	EarlierFar, LaterFar             int
}

// ResetNearSpread is how far apart two resets can be and still be two
// readings of one rate-limit window. A reset further than this from the
// tracked one names another window.
//
// It is two units of the header. The header is a whole epoch second, so a
// reset worked out as "now plus the time left" comes out one second apart
// when a second boundary falls between two answers, and the second unit
// covers two answering servers whose clocks differ. Measured on a production
// fleet over 20 hours, where the only resets the log records are those of
// refusals: of 601 pairs of consecutive refusals on one key and bucket, 141
// named the identical reset and 460 named resets at least 61 seconds apart
// (the search window is 60 seconds long). None was between 1 and 60 seconds
// apart. So two seconds is at or above the largest spread a whole-second
// calculation gives one window, and far below the nearest second window
// seen.
//
// What the split cannot tell: two windows that began within two seconds of
// each other count as near.
const ResetNearSpread = 2 * resetHeaderUnit

// RecordResetAgreement turns the counting on for this pool. The caller that
// drains the counts (the scheduler's key-pool summary, for the GitHub pool)
// opts in; a pool nobody drains never records.
func (kp *KeyPool) RecordResetAgreement() {
	kp.mu.Lock()
	kp.recordResetAgreement = true
	kp.mu.Unlock()
}

// noteResetAgreement counts one response. kp.mu is held (UpdateFromResponse).
func (kp *KeyPool) noteResetAgreement(bucket string, tracked time.Time, resp *http.Response, reset string) {
	if !kp.recordResetAgreement {
		return
	}
	epoch, err := strconv.ParseInt(reset, 10, 64)
	if reset == "" || err != nil {
		return // no reset: nothing to compare
	}
	path := ""
	if resp.Request != nil && resp.Request.URL != nil {
		path = resp.Request.URL.Path
	}
	k := ResetAgreementKey{Bucket: bucket, Endpoint: endpointTemplate(path)}
	if kp.resetAgreement == nil {
		kp.resetAgreement = make(map[ResetAgreementKey]ResetAgreementCounts)
	}
	c := kp.resetAgreement[k]
	got := time.Unix(epoch, 0)
	switch {
	case tracked.IsZero():
		c.Untracked++
	case got.Before(tracked):
		c.Earlier++
		if tracked.Sub(got) > ResetNearSpread {
			c.EarlierFar++
		}
	case got.After(tracked):
		c.Later++
		if got.Sub(tracked) > ResetNearSpread {
			c.LaterFar++
		}
	default:
		c.Equal++
	}
	kp.resetAgreement[k] = c
}

// DrainResetAgreement returns the counts since the last drain and resets
// them (the 5-minute key pool summary reads them).
func (kp *KeyPool) DrainResetAgreement() map[ResetAgreementKey]ResetAgreementCounts {
	kp.mu.Lock()
	defer kp.mu.Unlock()
	out := kp.resetAgreement
	kp.resetAgreement = nil
	return out
}

// endpointTemplate reduces a request path to a bounded-cardinality template:
// owner, repo, login, org and project ids become placeholders, and only the
// resource segment after them is kept ("…" marks a deeper path).
func endpointTemplate(path string) string {
	segs := strings.Split(strings.Trim(path, "/"), "/")
	if len(segs) == 1 && segs[0] == "" {
		return "/"
	}
	var prefix, rest []string
	switch {
	case segs[0] == "repos" && len(segs) >= 3:
		prefix, rest = []string{"repos", "{owner}", "{repo}"}, segs[3:]
	case (segs[0] == "users" || segs[0] == "user") && len(segs) >= 2:
		prefix, rest = []string{segs[0], "{login}"}, segs[2:]
	case segs[0] == "orgs" && len(segs) >= 2:
		prefix, rest = []string{"orgs", "{org}"}, segs[2:]
	case len(segs) >= 4 && segs[0] == "api" && segs[2] == "projects":
		prefix, rest = []string{"api", segs[1], "projects", "{id}"}, segs[4:]
	default:
		prefix, rest = segs[:1], segs[1:]
	}
	out := "/" + strings.Join(prefix, "/")
	if len(rest) > 0 {
		out += "/" + rest[0]
		if len(rest) > 1 {
			out += "/…"
		}
	}
	return out
}

// resetHeaderTime is a response's rate-limit reset as a time, for a log
// (Phase 0: the GraphQL refusal lines); zero when absent or unparseable.
func resetHeaderTime(resp *http.Response) time.Time {
	if resp == nil {
		return time.Time{}
	}
	epoch, err := strconv.ParseInt(firstHeader(resp, "X-RateLimit-Reset", "RateLimit-Reset"), 10, 64)
	if err != nil {
		return time.Time{}
	}
	return time.Unix(epoch, 0)
}

// refusalResetAttrs is the "reset" attribute of a refusal's log line: when
// the refusal ends, as the response names it. It is empty when the response
// names no reset that is a time after the epoch (none, a non-number, 0, a
// negative), so a line never carries a reset the forge did not send. The
// three GraphQL refusal lines share it.
func refusalResetAttrs(resp *http.Response) []any {
	reset := resetHeaderTime(resp)
	if reset.Unix() <= 0 {
		return nil
	}
	return []any{"reset", reset}
}

// TrackedBudget is what the pool held for one key and one budget at one
// instant: the balance, and the reset of the window that balance belongs to.
// UpdateFromResponse returns it as it stood before the answer was applied,
// which for a refusal is what the pool believed about the key when the forge
// refused it.
type TrackedBudget struct {
	// Tracked is false when the pool keeps no balance for the answer's
	// budget (search, or a resource it does not track). The other fields
	// then say nothing.
	Tracked  bool
	Resource Resource
	// Remaining is the tracked balance. For GitHub's GraphQL budget it is
	// already one lower for each request leased on the key and not yet
	// answered, the refused one included (Acquire reserves a point).
	Remaining int
	// ResetAt is the tracked reset; zero when no window is tracked (a key
	// with no answer yet, or one whose window has passed and been refilled).
	ResetAt time.Time
}

// trackedBudget is what the pool holds for k's budget res right now. Caller
// holds kp.mu.
func (k *APIKey) trackedBudget(res Resource) TrackedBudget {
	if !res.tracksBudget() {
		return TrackedBudget{}
	}
	return TrackedBudget{Tracked: true, Resource: res, Remaining: k.remaining(res), ResetAt: k.resetAt(res)}
}

// trackedBudgetAttrs are the attributes a refusal's log line gains to say
// what the pool believed about the refused key (observation only). before is
// UpdateFromResponse's answer for resp. One spelling for every refusal line,
// REST and GraphQL.
//
//   - tracked_remaining: the tracked balance.
//   - tracked_reset: the tracked reset, in epoch seconds, the unit of the
//     reset header.
//   - tracked_reset_delta_seconds: the refusal's reset minus the tracked one.
//     Negative: the refusing window ends before the tracked one. Zero: the
//     pool tracked the refusing window.
//
// What is not known is left out, never printed as 0. No attribute at all:
// the pool keeps no balance for the refused budget. No tracked_reset and no
// delta: no window was tracked for the key. No delta alone: the refusal
// named no reset, or one that is not a positive number of seconds.
func trackedBudgetAttrs(before TrackedBudget, resp *http.Response) []any {
	if !before.Tracked {
		return nil
	}
	attrs := []any{"tracked_remaining", before.Remaining}
	// Not after the epoch: no window was tracked (the zero time lies long
	// before the epoch), or a reset header of 0 or less was taken as one.
	// Neither is a time to print.
	trackedReset := before.ResetAt.Unix()
	if trackedReset <= 0 {
		return attrs
	}
	attrs = append(attrs, "tracked_reset", trackedReset)
	refusalReset, err := strconv.ParseInt(firstHeader(resp, "X-RateLimit-Reset", "RateLimit-Reset"), 10, 64)
	if err != nil || refusalReset <= 0 {
		return attrs
	}
	return append(attrs, "tracked_reset_delta_seconds", refusalReset-trackedReset)
}
