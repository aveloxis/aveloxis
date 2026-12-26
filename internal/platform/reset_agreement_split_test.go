// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"net/http"
	"reflect"
	"strconv"
	"testing"
	"time"
)

// TestResetNearSpreadIsTwoSeconds: the value is part of what the split
// counts mean, and the docs name it. The header is a whole second; two
// seconds cover a second boundary between two answers of one window and a
// clock difference between two answering servers. On a production fleet no
// two refusals on one key named resets between 1 and 60 seconds apart.
func TestResetNearSpreadIsTwoSeconds(t *testing.T) {
	if ResetNearSpread != 2*time.Second {
		t.Fatalf("ResetNearSpread = %v, want 2s: changing it changes what earlier_near and earlier_far count, in the log and in the docs", ResetNearSpread)
	}
}

// TestResetAgreementSplitsEarlierAndLaterByDistance: an answer whose reset
// is not the tracked one is counted as earlier or later, as before, and now
// also as far when it is MORE than two seconds from the tracked reset. One
// and two seconds are near; three seconds are far.
func TestResetAgreementSplitsEarlierAndLaterByDistance(t *testing.T) {
	for _, bucket := range []string{"core", "graphql"} {
		for _, tc := range []struct {
			name   string
			offset int64 // the answer's reset minus the tracked one, in seconds
			want   ResetAgreementCounts
		}{
			{"an hour earlier", -3600, ResetAgreementCounts{Earlier: 1, EarlierFar: 1}},
			{"three seconds earlier", -3, ResetAgreementCounts{Earlier: 1, EarlierFar: 1}},
			{"two seconds earlier", -2, ResetAgreementCounts{Earlier: 1}},
			{"one second earlier", -1, ResetAgreementCounts{Earlier: 1}},
			{"the tracked reset", 0, ResetAgreementCounts{Equal: 1}},
			{"one second later", 1, ResetAgreementCounts{Later: 1}},
			{"two seconds later", 2, ResetAgreementCounts{Later: 1}},
			{"three seconds later", 3, ResetAgreementCounts{Later: 1, LaterFar: 1}},
			{"an hour later", 3600, ResetAgreementCounts{Later: 1, LaterFar: 1}},
		} {
			t.Run(bucket+" "+tc.name, func(t *testing.T) {
				kp := NewKeyPool([]string{"k"}, testLogger())
				kp.RecordResetAgreement()
				key := kp.keys[0]
				now := time.Unix(fakeClockEpoch, 0)
				tracked := now.Add(30 * time.Minute).Unix()
				kp.mu.Lock()
				kp.updateFromResponseLocked(key, windowResp(bucket, "4000", tracked), now)
				kp.updateFromResponseLocked(key, windowResp(bucket, "3990", tracked+tc.offset), now)
				kp.mu.Unlock()
				want := tc.want
				want.Untracked = 1 // the first answer, which set the tracked reset
				got := kp.DrainResetAgreement()[ResetAgreementKey{Bucket: bucket, Endpoint: "/"}]
				if got != want {
					t.Errorf("counts = %+v, want %+v", got, want)
				}
			})
		}
	}
}

// TestResetAgreementCountsAnswersWithoutAUsableReset: what was counted
// before the split is counted the same after it. The first answer on a key
// has nothing to be near or far from. An answer with no reset, or one that
// is not a number, is not counted at all. A reset of 0 is a number: the
// window guard discards it as an older window, so it is earlier, and far.
func TestResetAgreementCountsAnswersWithoutAUsableReset(t *testing.T) {
	now := time.Unix(fakeClockEpoch, 0)
	tracked := now.Add(30 * time.Minute).Unix()
	withReset := func(reset string) *http.Response {
		resp := windowResp("core", "3990", 0)
		if reset == "" {
			resp.Header.Del("X-RateLimit-Reset")
		} else {
			resp.Header.Set("X-RateLimit-Reset", reset)
		}
		return resp
	}
	for _, tc := range []struct {
		name    string
		tracked bool // whether an answer set a tracked reset first
		reset   string
		want    ResetAgreementCounts
	}{
		{"the first answer on a key", false, strconv.FormatInt(tracked, 10), ResetAgreementCounts{Untracked: 1}},
		{"the first answer on a key, naming 0", false, "0", ResetAgreementCounts{Untracked: 1}},
		{"no reset", true, "", ResetAgreementCounts{Untracked: 1}},
		{"a reset that is not a number", true, "soon", ResetAgreementCounts{Untracked: 1}},
		{"a reset of 0", true, "0", ResetAgreementCounts{Untracked: 1, Earlier: 1, EarlierFar: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kp := NewKeyPool([]string{"k"}, testLogger())
			kp.RecordResetAgreement()
			key := kp.keys[0]
			kp.mu.Lock()
			if tc.tracked {
				kp.updateFromResponseLocked(key, windowResp("core", "4000", tracked), now)
			}
			kp.updateFromResponseLocked(key, withReset(tc.reset), now)
			kp.mu.Unlock()
			if got := kp.DrainResetAgreement()[ResetAgreementKey{Bucket: "core", Endpoint: "/"}]; got != tc.want {
				t.Errorf("counts = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestUpdateFromResponseReturnsWhatWasTrackedBeforeTheAnswer: the return
// value is the key's balance and reset for the answer's budget as they stood
// BEFORE the answer was applied. A refusal is the case that matters: applied,
// it lowers the balance to 0 or moves the window, and the log line must show
// what the pool believed when the forge refused the key.
func TestUpdateFromResponseReturnsWhatWasTrackedBeforeTheAnswer(t *testing.T) {
	now := time.Unix(fakeClockEpoch, 0)
	w := now.Add(40 * time.Minute)
	kp := NewKeyPool([]string{"k"}, testLogger())
	key := kp.keys[0]
	apply := func(resp *http.Response) TrackedBudget {
		kp.mu.Lock()
		defer kp.mu.Unlock()
		return kp.updateFromResponseLocked(key, resp, now)
	}
	refusal := func(resource string, reset int64) *http.Response {
		resp := exhausted403(reset)
		resp.Header.Set("X-RateLimit-Resource", resource)
		return resp
	}
	for _, step := range []struct {
		name string
		resp *http.Response
		want TrackedBudget
	}{
		{"the first core answer: a full key and no window", windowResp("core", "4310", w.Unix()),
			TrackedBudget{Tracked: true, Resource: ResourceCore, Remaining: 5000}},
		{"a second core answer: what the first left", windowResp("core", "4300", w.Unix()),
			TrackedBudget{Tracked: true, Resource: ResourceCore, Remaining: 4310, ResetAt: w}},
		{"an answer with no resource header is core", windowResp("", "4290", w.Unix()),
			TrackedBudget{Tracked: true, Resource: ResourceCore, Remaining: 4300, ResetAt: w}},
		{"the first graphql answer: its own budget", windowResp("graphql", "4200", w.Unix()+60),
			TrackedBudget{Tracked: true, Resource: ResourceGraphQL, Remaining: 5000}},
		{"a search answer: no balance is kept", windowResp("search", "29", now.Unix()+30), TrackedBudget{}},
		{"a search refusal: no balance is kept", refusal("search", now.Unix()+30), TrackedBudget{}},
		{"a resource the pool does not track", refusal("code_search", now.Unix()+30), TrackedBudget{}},
		{"a core refusal naming the tracked reset: the balance before it", refusal("core", w.Unix()),
			TrackedBudget{Tracked: true, Resource: ResourceCore, Remaining: 4290, ResetAt: w}},
		{"the next core answer: the refusal has been applied", windowResp("core", "0", w.Unix()),
			TrackedBudget{Tracked: true, Resource: ResourceCore, Remaining: 0, ResetAt: w}},
		{"a graphql refusal naming a later reset: the window before it", refusal("graphql", w.Unix()+600),
			TrackedBudget{Tracked: true, Resource: ResourceGraphQL, Remaining: 4200, ResetAt: w.Add(time.Minute)}},
		{"the next graphql answer: the refusal has been applied", windowResp("graphql", "0", w.Unix()+600),
			TrackedBudget{Tracked: true, Resource: ResourceGraphQL, Remaining: 0, ResetAt: w.Add(10 * time.Minute)}},
	} {
		if got := apply(step.resp); !reflect.DeepEqual(got, step.want) {
			t.Fatalf("%s: UpdateFromResponse returned %+v, want %+v", step.name, got, step.want)
		}
	}

	// The exported call returns the same value as the locked one.
	kp2 := NewKeyPool([]string{"k"}, testLogger())
	reset := time.Unix(time.Now().Add(40*time.Minute).Unix(), 0)
	kp2.UpdateFromResponse(kp2.keys[0], windowResp("core", "4310", reset.Unix()))
	got := kp2.UpdateFromResponse(kp2.keys[0], windowResp("core", "4300", reset.Unix()))
	if want := (TrackedBudget{Tracked: true, Resource: ResourceCore, Remaining: 4310, ResetAt: reset}); !reflect.DeepEqual(got, want) {
		t.Fatalf("UpdateFromResponse returned %+v, want %+v", got, want)
	}

	// A key has no tracked budget for search, whoever asks: the 0 the pool
	// answers for a search balance is not a balance.
	if got := key.trackedBudget(ResourceSearch); got != (TrackedBudget{}) {
		t.Fatalf("trackedBudget(search) = %+v, want the zero value: no balance is kept for search", got)
	}
}

// TestTrackedBudgetAttrs: the three attributes a refusal line gains, and
// which of them are left out when something is not known. A value that is
// not known is never printed as 0; a difference that IS 0 is printed.
func TestTrackedBudgetAttrs(t *testing.T) {
	const tracked = int64(fakeClockEpoch + 3300)
	at := time.Unix(tracked, 0)
	refusal := func(header, reset string) *http.Response {
		h := http.Header{}
		if reset != "" {
			h.Set(header, reset)
		}
		return &http.Response{StatusCode: http.StatusForbidden, Header: h}
	}
	gh := func(reset string) *http.Response { return refusal("X-RateLimit-Reset", reset) }
	core := func(remaining int, resetAt time.Time) TrackedBudget {
		return TrackedBudget{Tracked: true, Resource: ResourceCore, Remaining: remaining, ResetAt: resetAt}
	}
	for _, tc := range []struct {
		name   string
		before TrackedBudget
		resp   *http.Response
		want   []any
	}{
		{"no balance is kept for the budget", TrackedBudget{}, gh(strconv.FormatInt(tracked, 10)), nil},
		{"no balance is kept, whatever else the value holds", TrackedBudget{Remaining: 9, ResetAt: at}, gh(strconv.FormatInt(tracked, 10)), nil},
		{"the refusal names an earlier reset: negative", core(4310, at), gh(strconv.FormatInt(tracked-3000, 10)),
			[]any{"tracked_remaining", 4310, "tracked_reset", tracked, "tracked_reset_delta_seconds", int64(-3000)}},
		{"the refusal names a later reset: positive", core(4310, at), gh(strconv.FormatInt(tracked+300, 10)),
			[]any{"tracked_remaining", 4310, "tracked_reset", tracked, "tracked_reset_delta_seconds", int64(300)}},
		{"the refusal names the tracked reset: a real 0 is printed", core(12, at), gh(strconv.FormatInt(tracked, 10)),
			[]any{"tracked_remaining", 12, "tracked_reset", tracked, "tracked_reset_delta_seconds", int64(0)}},
		{"one second apart", core(4310, at), gh(strconv.FormatInt(tracked-1, 10)),
			[]any{"tracked_remaining", 4310, "tracked_reset", tracked, "tracked_reset_delta_seconds", int64(-1)}},
		{"GitLab spells the header without X-", core(60, at), refusal("RateLimit-Reset", strconv.FormatInt(tracked+20, 10)),
			[]any{"tracked_remaining", 60, "tracked_reset", tracked, "tracked_reset_delta_seconds", int64(20)}},
		{"a tracked balance of 0 is a real 0", core(0, at), gh(strconv.FormatInt(tracked, 10)),
			[]any{"tracked_remaining", 0, "tracked_reset", tracked, "tracked_reset_delta_seconds", int64(0)}},
		{"no window was tracked", core(5000, time.Time{}), gh(strconv.FormatInt(tracked, 10)),
			[]any{"tracked_remaining", 5000}},
		{"the tracked reset is the epoch (a reset header of 0 taken as a window)", core(7, time.Unix(0, 0)), gh(strconv.FormatInt(tracked, 10)),
			[]any{"tracked_remaining", 7}},
		{"the tracked reset is before the epoch", core(7, time.Unix(-5, 0)), gh(strconv.FormatInt(tracked, 10)),
			[]any{"tracked_remaining", 7}},
		{"the tracked reset is one second after the epoch", core(7, time.Unix(1, 0)), gh("3"),
			[]any{"tracked_remaining", 7, "tracked_reset", int64(1), "tracked_reset_delta_seconds", int64(2)}},
		{"the refusal names no reset", core(4310, at), gh(""),
			[]any{"tracked_remaining", 4310, "tracked_reset", tracked}},
		{"the refusal names a reset that is not a number", core(4310, at), gh("soon"),
			[]any{"tracked_remaining", 4310, "tracked_reset", tracked}},
		{"the refusal names a reset of 0", core(4310, at), gh("0"),
			[]any{"tracked_remaining", 4310, "tracked_reset", tracked}},
		{"the refusal names a negative reset", core(4310, at), gh("-5"),
			[]any{"tracked_remaining", 4310, "tracked_reset", tracked}},
		{"the refusal names a reset of 1", core(4310, at), gh("1"),
			[]any{"tracked_remaining", 4310, "tracked_reset", tracked, "tracked_reset_delta_seconds", 1 - tracked}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := trackedBudgetAttrs(tc.before, tc.resp); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("attributes = %#v, want %#v", got, tc.want)
			}
		})
	}
}
