// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// gitlab.com's burst limit, measured 2026-12-17 (0.29.338): 100 requests a
// minute for each user, every endpoint and GraphQL on the one counter. The
// counter lives for 60 seconds from the FIRST request of its window. Its
// servers do not agree on when that is: of 100 answers in one window, about
// 95 named the next clock minute as RateLimit-Reset and about 5 named the
// real end, up to a minute later. Both carried the true RateLimit-Remaining.

// glResp is a gitlab.com answer: the unprefixed header spelling, no
// resource header.
func glResp(status int, remaining string, reset int64) *http.Response {
	h := http.Header{}
	h.Set("RateLimit-Limit", "100")
	h.Set("RateLimit-Name", "burst_traffic_per_user_free_plan")
	h.Set("RateLimit-Remaining", remaining)
	h.Set("RateLimit-Reset", strconv.FormatInt(reset, 10))
	return &http.Response{StatusCode: status, Header: h}
}

// TestGitLabEarlierLiveResetStillLowersTheBalance: once one answer has named
// the window's real end, the answers naming the clock minute carry an
// EARLIER reset. They were discarded as a stale window, so the pool stopped
// counting down and ran into the limit believing budget remained (68
// refusals in one 100-minute collection of a 356-merge-request project).
func TestGitLabEarlierLiveResetStillLowersTheBalance(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	key := kp.keys[0]
	now := time.Now()
	clockMinute := now.Add(30 * time.Second).Unix()
	realEnd := now.Add(45 * time.Second).Unix()

	kp.UpdateFromResponse(key, glResp(200, "97", clockMinute))
	kp.UpdateFromResponse(key, glResp(200, "96", realEnd))
	for rem := 95; rem >= 10; rem-- {
		kp.UpdateFromResponse(key, glResp(200, strconv.Itoa(rem), clockMinute))
	}
	if key.Remaining != 10 {
		t.Fatalf("tracked Remaining = %d, want 10: the answers naming the earlier, still-future reset describe the same live window and must lower the balance", key.Remaining)
	}
	if got := key.ResetAt.Unix(); got != realEnd {
		t.Errorf("tracked ResetAt = %d, want the later reset %d: an earlier reset must never pull the wake time forward", got, realEnd)
	}
	if kp.spendable(key, ResourceCore, time.Now()) {
		t.Error("the key is still spendable at 10 remaining with a buffer of 15")
	}
}

// TestGitLabLaterResetInALiveWindowDoesNotRaiseTheBalance: answers come
// back out of order, and the first one to name the window's real end (a
// LATER reset than the tracked clock minute) can be an old one, counted
// when more remained. It was taken for a new window and its balance raised
// a stopped key: 15 requests then went into a counter holding 3 (review
// round 3). Inside a live window a GitLab key's balance only goes down; the
// later reset is still taken, as the time to wait for.
func TestGitLabLaterResetInALiveWindowDoesNotRaiseTheBalance(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	key := kp.keys[0]
	now := time.Now()
	clockMinute := now.Add(30 * time.Second).Unix()
	realEnd := now.Add(45 * time.Second).Unix()

	kp.UpdateFromResponse(key, glResp(200, "40", clockMinute))
	kp.UpdateFromResponse(key, glResp(200, "3", clockMinute))
	kp.UpdateFromResponse(key, glResp(200, "20", realEnd)) // sent earlier, answered last
	if key.Remaining != 3 {
		t.Fatalf("tracked Remaining = %d, want 3: a late answer naming a later reset raised the balance of a live window", key.Remaining)
	}
	if got := key.ResetAt.Unix(); got != realEnd {
		t.Errorf("tracked ResetAt = %d, want the later reset %d", got, realEnd)
	}
	// And a third naming of the same window (the real end, a second later).
	kp.UpdateFromResponse(key, glResp(200, "25", realEnd+1))
	if key.Remaining != 3 || key.ResetAt.Unix() != realEnd+1 {
		t.Errorf("after a third reset: Remaining = %d (want 3), ResetAt = %d (want %d)", key.Remaining, key.ResetAt.Unix(), realEnd+1)
	}
}

// Once the tracked reset has PASSED, the window is no longer live, and an
// answer naming a future reset is a reading of the key: its balance is
// taken whole, up as well as down. The pool cannot tell the reader's
// answer from one that was counted long before and arrives now, so a very
// late answer is read the same way: a stated, accepted case (review round
// 4, R4-2; platform-layer.md, "When gitlab.com can still refuse").
func TestGitLabAnswerAfterThePassedResetIsAReading(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	key := kp.keys[0]
	now := time.Now()
	kp.UpdateFromResponse(key, glResp(200, "30", now.Add(-time.Second).Unix()))
	kp.UpdateFromResponse(key, glResp(200, "99", now.Add(55*time.Second).Unix()))
	if key.Remaining != 99 {
		t.Errorf("tracked Remaining = %d, want 99: an answer for the window after a passed reset was held to the old balance", key.Remaining)
	}
}

// GitHub's later reset is a new window, as it always was: both values are
// taken.
func TestGitHubLaterResetIsANewWindow(t *testing.T) {
	kp := NewKeyPool([]string{"gh"}, testLogger())
	key := kp.keys[0]
	now := time.Now()
	kp.UpdateFromResponse(key, windowResp("core", "3", now.Add(5*time.Minute).Unix()))
	kp.UpdateFromResponse(key, windowResp("core", "4999", now.Add(65*time.Minute).Unix()))
	if key.Remaining != 4999 {
		t.Errorf("tracked Remaining = %d, want 4999: GitHub's new window was not taken", key.Remaining)
	}
}

// TestGitLabJustPassedClockResetStillLowersTheBalance: the reset most
// answers name is the clock minute, and the counter outlives it. A burst
// counted just before the clock minute and answered just after it names a
// reset that has PASSED, and those answers were discarded as a finished
// window while the tracked reset was the (later) real end: tracked stayed
// at 16 with the counter at 1, and 15 more went out (review round 4).
// While the tracked reset has not passed, every GitLab answer may lower
// the balance. A past reset never becomes the time to wait for.
func TestGitLabJustPassedClockResetStillLowersTheBalance(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	key := kp.keys[0]
	now := time.Now()
	realEnd := now.Add(40 * time.Second).Unix()
	justPassed := now.Add(-time.Second).Unix()
	kp.UpdateFromResponse(key, glResp(200, "16", realEnd))
	for rem := 15; rem >= 1; rem-- {
		kp.UpdateFromResponse(key, glResp(200, strconv.Itoa(rem), justPassed))
	}
	if key.Remaining != 1 {
		t.Fatalf("tracked Remaining = %d, want 1: answers naming the clock minute that just passed were discarded", key.Remaining)
	}
	if got := key.ResetAt.Unix(); got != realEnd {
		t.Errorf("tracked ResetAt = %d, want %d: a reset that has passed must not replace the one being waited for", got, realEnd)
	}
}

// The rule is GitLab's. GitHub was seen (2026-09-17) answering one token
// under `core` with two windows holding DIFFERENT balances, so an earlier
// reset's balance there is another bucket's, not this one's; a refusal
// benches the key by its own mechanism (markRefusedLocked).
func TestGitHubEarlierResetBalanceIsNotTaken(t *testing.T) {
	kp := NewKeyPool([]string{"gh"}, testLogger())
	key := kp.keys[0]
	now := time.Now()
	kp.UpdateFromResponse(key, windowResp("core", "4305", now.Add(55*time.Minute).Unix()))
	kp.UpdateFromResponse(key, windowResp("core", "12", now.Add(5*time.Minute).Unix()))
	if key.Remaining != 4305 {
		t.Errorf("tracked Remaining = %d, want 4305: GitHub's earlier-reset balance was applied to the tracked window", key.Remaining)
	}
	// An answer carrying GitHub's spelling is GitHub's, whatever else it
	// carries: the unprefixed header beside it does not make the budget
	// unified.
	both := windowResp("core", "9", now.Add(5*time.Minute).Unix())
	both.Header.Set("RateLimit-Remaining", "9")
	kp.UpdateFromResponse(key, both)
	if key.Remaining != 4305 {
		t.Errorf("tracked Remaining = %d, want 4305: an answer with X-RateLimit-Remaining was read as a unified budget", key.Remaining)
	}
}

// TestGitLabKeyAfterItsResetIsReadByOneRequest: when the tracked reset
// passes, the pool does not know a GitLab key's balance. The reset most
// answers name is the clock minute, and the counter ends up to a minute
// after it, so "full again" was a guess: a window in which no answer named
// the real end sent 15 requests into the few it had left (a reviewer's
// probe of the first 0.29.338 draft: 5 to 13 refusals each time). One
// request goes out and the rest wait for its answer.
func TestGitLabKeyAfterItsResetIsReadByOneRequest(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	kp.SetAdmission(40, kp.UnifiedBudgetInflightPerKey(), 25)
	key := kp.keys[0]
	kp.UpdateFromResponse(key, glResp(200, "15", time.Now().Add(-time.Second).Unix())) // its window's named reset has passed

	_, release, err := kp.Acquire(context.Background(), ResourceCore)
	if err != nil {
		t.Fatalf("the first request after the reset must be admitted: %v", err)
	}
	short, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	_, release2, err := kp.Acquire(short, ResourceCore)
	cancel()
	if err == nil {
		release2()
		t.Fatal("a second request was admitted before the first one's answer said what the key holds")
	}

	// The answer: the counter had not ended (still the old window, 14 left,
	// and the next clock minute named). Nothing more may go out.
	kp.UpdateFromResponse(key, glResp(200, "14", time.Now().Add(50*time.Second).Unix()))
	release()
	if kp.spendable(key, ResourceCore, time.Now()) {
		t.Fatalf("the key is spendable at Remaining=%d after an answer of 14", key.Remaining)
	}
}

// The other answer: the counter had ended. The window is open to as many
// requests as the per-key ceiling allows, at once.
func TestGitLabKeyReadAsFreshServesItsCeiling(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	ceiling := kp.UnifiedBudgetInflightPerKey()
	kp.SetAdmission(40, ceiling, 25)
	key := kp.keys[0]
	kp.UpdateFromResponse(key, glResp(200, "15", time.Now().Add(-time.Second).Unix()))
	_, release, err := kp.Acquire(context.Background(), ResourceCore)
	if err != nil {
		t.Fatal(err)
	}
	kp.UpdateFromResponse(key, glResp(200, "99", time.Now().Add(50*time.Second).Unix()))
	release()
	for i := range ceiling {
		short, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _, err := kp.Acquire(short, ResourceCore) // held: all in flight together
		cancel()
		if err != nil {
			t.Fatalf("request %d of %d was not admitted to a window read as fresh: %v", i+1, ceiling, err)
		}
	}
}

// A request that fails without an answer (a transport error) does not leave
// the key waiting for one for ever: the next request is the reader.
func TestGitLabKeyReaderThatFailsIsReplaced(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	kp.SetAdmission(40, kp.UnifiedBudgetInflightPerKey(), 25)
	key := kp.keys[0]
	kp.UpdateFromResponse(key, glResp(200, "15", time.Now().Add(-time.Second).Unix()))
	_, release, err := kp.Acquire(context.Background(), ResourceCore)
	if err != nil {
		t.Fatal(err)
	}
	release() // no answer
	short, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, release2, err := kp.Acquire(short, ResourceCore)
	if err != nil {
		t.Fatalf("after the reader failed, the next request must be admitted as the reader: %v", err)
	}
	release2()
}

// An answer with no rate-limit headers ends the reading too. It read
// nothing, so the key is leased as full, as before 0.29.338; the other
// choice (wait for headers) would leave an instance that sends them only on
// refusals at one request at a time for good.
func TestGitLabKeyReaderAnsweredWithoutHeadersEndsTheReading(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	kp.SetAdmission(40, kp.UnifiedBudgetInflightPerKey(), 25)
	key := kp.keys[0]
	kp.UpdateFromResponse(key, glResp(200, "15", time.Now().Add(-time.Second).Unix()))
	_, release, err := kp.Acquire(context.Background(), ResourceCore)
	if err != nil {
		t.Fatal(err)
	}
	kp.UpdateFromResponse(key, &http.Response{StatusCode: http.StatusBadGateway, Header: http.Header{}})
	release()
	for i := range 2 {
		short, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _, err := kp.Acquire(short, ResourceCore) // held
		cancel()
		if err != nil {
			t.Fatalf("request %d after a header-less answer was held back: %v", i+1, err)
		}
	}
}

// A GitHub key is unchanged: a passed reset refills it, and requests go out
// together as before.
func TestGitHubKeyAfterItsResetIsNotReadOneAtATime(t *testing.T) {
	kp := NewKeyPool([]string{"gh"}, testLogger())
	key := kp.keys[0]
	kp.UpdateFromResponse(key, windowResp("core", "15", time.Now().Add(-time.Second).Unix()))
	for i := range 3 {
		short, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _, err := kp.Acquire(short, ResourceCore)
		cancel()
		if err != nil {
			t.Fatalf("GitHub request %d after the reset was held back: %v", i+1, err)
		}
	}
}

// The hourly limit (collection.gitlab_max_requests_per_hour; gitlab.com:
// 5,000 for each user). No header carries it, so the pool counts what it
// sends: a key that has been leased cap-minus-buffer times in the last 60
// minutes is not leased again until enough of those are an hour old.
func TestHourlyCapStopsAKeyAtTheCapLessTheBuffer(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	kp.SetHourlyRequestCap(40)
	want := 40 - kp.buffer
	for i := range want {
		short, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, release, err := kp.Acquire(short, ResourceCore)
		cancel()
		if err != nil {
			t.Fatalf("request %d of %d under the hourly cap was refused a key: %v", i+1, want, err)
		}
		release()
	}
	short, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	_, release, err := kp.Acquire(short, ResourceCore)
	cancel()
	if err == nil {
		release()
		t.Fatalf("request %d was leased: the key had already been leased %d times this hour under a cap of 40 and a buffer of %d", want+1, want, kp.buffer)
	}
}

// The count is over the last 60 minutes, whenever they began: gitlab.com's
// hour may be a clock hour or run from a first request, and a count over
// every 60-minute span is under the limit in either. A lease is given
// again as soon as the oldest counted one is an hour old.
func TestHourlyCapIsASlidingHour(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	kp.SetHourlyRequestCap(40)
	key := kp.keys[0]
	full := 40 - kp.buffer
	now := time.Now()
	// One lease almost an hour ago, the rest just now.
	key.hourLeases = append(key.hourLeases, now.Add(-time.Hour+300*time.Millisecond))
	for range full - 1 {
		key.hourLeases = append(key.hourLeases, now)
	}
	if kp.spendable(key, ResourceCore, now) {
		t.Fatal("the key is spendable with a full hour's leases counted")
	}
	if until := kp.hourlyBlockedUntil(key, now); !until.Equal(now.Add(300 * time.Millisecond)) {
		t.Errorf("blocked until %v, want the moment the oldest lease is an hour old (%v)", until, now.Add(300*time.Millisecond))
	}
	later := now.Add(301 * time.Millisecond)
	if !kp.spendable(key, ResourceCore, later) {
		t.Error("the key is still held after its oldest lease became an hour old")
	}
	if got := len(key.hourLeases); got != full-1 {
		t.Errorf("%d leases are still counted, want %d: the hour-old one was not dropped", got, full-1)
	}
}

// Acquire waits for that moment by itself: no answer, release or reset
// wakes it.
func TestHourlyCapAcquireWakesWhenTheOldestLeaseAges(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	kp.SetHourlyRequestCap(40)
	key := kp.keys[0]
	now := time.Now()
	for range 40 - kp.buffer {
		key.hourLeases = append(key.hourLeases, now.Add(-time.Hour+200*time.Millisecond))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second) // the wake adds 1 to 3 s of jitter
	defer cancel()
	_, release, err := kp.Acquire(ctx, ResourceCore)
	if err != nil {
		t.Fatalf("Acquire did not resume after the counted leases became an hour old: %v", err)
	}
	release()
}

// No cap (a GitHub pool; a GitLab pool with the knob negative): nothing is
// counted and nothing is held.
func TestNoHourlyCapCountsNothing(t *testing.T) {
	kp := NewKeyPool([]string{"gh"}, testLogger())
	for i := range 200 {
		_, release, err := kp.Acquire(context.Background(), ResourceCore)
		if err != nil {
			t.Fatalf("request %d: %v", i+1, err)
		}
		release()
	}
	if n := len(kp.keys[0].hourLeases); n != 0 {
		t.Errorf("%d leases were counted on a pool with no hourly cap", n)
	}
}

// A second key carries on when the first is at its cap.
func TestHourlyCapRotatesToAnotherKey(t *testing.T) {
	kp := NewKeyPool([]string{"a", "b"}, testLogger())
	kp.SetHourlyRequestCap(40)
	a, b := kp.keys[0], kp.keys[1]
	for range 40 - kp.buffer {
		a.hourLeases = append(a.hourLeases, time.Now())
	}
	for i := range 5 {
		short, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		key, release, err := kp.Acquire(short, ResourceCore)
		cancel()
		if err != nil {
			t.Fatalf("request %d: %v", i+1, err)
		}
		release()
		if key != b {
			t.Fatalf("request %d was leased the key at its hourly cap", i+1)
		}
	}
}

// hourlyWaitLines runs one Acquire that must wait and returns the wait
// lines it logged, by message.
func hourlyWaitLines(t *testing.T, setup func(kp *KeyPool, key *APIKey, now time.Time), acquires int) map[string]int {
	t.Helper()
	var (
		mu  sync.Mutex
		buf bytes.Buffer
	)
	logger := slog.New(slog.NewJSONHandler(lockedWriter{&mu, &buf}, &slog.HandlerOptions{Level: slog.LevelInfo}))
	kp := NewKeyPool([]string{"gl"}, logger)
	kp.SetHourlyRequestCap(40)
	setup(kp, kp.keys[0], time.Now())
	for range acquires {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		if _, release, err := kp.Acquire(ctx, ResourceCore); err == nil {
			release()
		}
		cancel()
	}
	mu.Lock()
	defer mu.Unlock()
	got := map[string]int{}
	for _, l := range strings.Split(buf.String(), "\n") {
		var rec map[string]any
		if json.Unmarshal([]byte(l), &rec) == nil && rec["level"] == "INFO" {
			got[rec["msg"].(string)]++
			if rec["msg"] == hourlyCapWaitMsg && (rec["hourly_cap"] != float64(40) || rec["keys_at_hourly_cap"] != float64(1)) {
				t.Errorf("the hourly line's attributes are hourly_cap=%v keys_at_hourly_cap=%v, want 40 and 1", rec["hourly_cap"], rec["keys_at_hourly_cap"])
			}
		}
	}
	return got
}

// The hourly line is logged when the hour is what the caller waits for.
func TestHourlyCapWaitIsNamedInTheLog(t *testing.T) {
	got := hourlyWaitLines(t, func(kp *KeyPool, key *APIKey, now time.Time) {
		for range 40 - kp.buffer {
			key.hourLeases = append(key.hourLeases, now.Add(-30*time.Minute))
		}
	}, 1)
	if got[hourlyCapWaitMsg] != 1 {
		t.Errorf("lines logged: %v; want one %q", got, hourlyCapWaitMsg)
	}
}

// When the key is also below the buffer for the minute and THAT reset is
// the later one, the wait is for the minute, and the line must not say the
// hour (a key at the edge of its hourly count is there at the end of every
// burst; review round 5).
func TestHourlyCapIsNotNamedWhenTheMinuteIsWaitedFor(t *testing.T) {
	got := hourlyWaitLines(t, func(kp *KeyPool, key *APIKey, now time.Time) {
		for range 40 - kp.buffer {
			key.hourLeases = append(key.hourLeases, now.Add(-time.Hour+2*time.Second))
		}
		kp.UpdateFromResponse(key, glResp(200, "3", now.Add(40*time.Second).Unix()))
	}, 1)
	if got[hourlyCapWaitMsg] != 0 || got["all API keys unavailable (rate-limited or quarantined), waiting"] != 1 {
		t.Errorf("lines logged: %v; want the per-minute line and no hourly line", got)
	}
}

// Under the sliding count every aged-out lease moves the wake, so "once for
// each distinct wake" is no bound: the hourly line is logged again only
// when the wake has moved a minute or more from the last one logged for
// the pool, however many callers wait.
func TestHourlyCapWaitLineIsNotRepeatedForEveryWake(t *testing.T) {
	got := hourlyWaitLines(t, func(kp *KeyPool, key *APIKey, now time.Time) {
		// Each lease is an hour old 20 ms after the one before, the first in
		// 100 ms: a caller is held, the next is leased as one ages out,
		// the next is held on a wake 20 ms later, and so on.
		for i := range 40 - kp.buffer {
			key.hourLeases = append(key.hourLeases, now.Add(-time.Hour+100*time.Millisecond+time.Duration(i)*20*time.Millisecond))
		}
	}, 6)
	if got[hourlyCapWaitMsg] != 1 {
		t.Errorf("six waiting callers logged %d hourly lines, want 1; lines: %v", got[hourlyCapWaitMsg], got)
	}
}

// A LONG hold that starts less than a minute after a short one was logged
// must still be logged: its line is the only word the operator gets for
// the minutes that follow, since parked callers make no new Acquire. (The
// first form of the once-a-minute gate went by the clock and swallowed it:
// review round 6.) The gate is by how far the wait has moved: a wake a
// minute or more beyond the last one logged is a new line.
func TestHourlyCapLongHoldAfterAShortOneIsLogged(t *testing.T) {
	var (
		mu  sync.Mutex
		buf bytes.Buffer
	)
	logger := slog.New(slog.NewJSONHandler(lockedWriter{&mu, &buf}, &slog.HandlerOptions{Level: slog.LevelInfo}))
	kp := NewKeyPool([]string{"gl"}, logger)
	kp.SetHourlyRequestCap(kp.buffer + 2) // two leases an hour
	key := kp.keys[0]
	now := time.Now()
	key.hourLeases = []time.Time{now.Add(-time.Hour + 200*time.Millisecond), now.Add(-30 * time.Minute)}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_, release, err := kp.Acquire(ctx, ResourceCore) // a hold of 0.2 s: logged, then leased
	cancel()
	if err != nil {
		t.Fatalf("the short hold did not end: %v", err)
	}
	release()
	ctx, cancel = context.WithTimeout(context.Background(), 200*time.Millisecond)
	if _, release, err := kp.Acquire(ctx, ResourceCore); err == nil { // a hold of about 30 minutes
		release()
		t.Fatal("the second request was leased; it should be held by the hourly cap")
	}
	cancel()

	mu.Lock()
	defer mu.Unlock()
	var waits []any // slog writes a duration as its nanoseconds
	for _, l := range strings.Split(buf.String(), "\n") {
		var rec map[string]any
		if json.Unmarshal([]byte(l), &rec) == nil && rec["msg"] == hourlyCapWaitMsg {
			waits = append(waits, rec["wait"])
		}
	}
	if len(waits) != 2 {
		t.Fatalf("hourly lines logged with waits %v; want two: the short hold and then the long one", waits)
	}
}

// With several keys, the wait is named for the hour when the wake being
// waited for is ANY key's hour hold ending, whatever holds the other keys.
func TestHourlyCapWaitIsNamedWithSeveralKeys(t *testing.T) {
	var (
		mu  sync.Mutex
		buf bytes.Buffer
	)
	logger := slog.New(slog.NewJSONHandler(lockedWriter{&mu, &buf}, &slog.HandlerOptions{Level: slog.LevelInfo}))
	kp := NewKeyPool([]string{"a", "b"}, logger)
	kp.SetHourlyRequestCap(kp.buffer + 2)
	a, b := kp.keys[0], kp.keys[1]
	now := time.Now()
	// a: its hour hold ends in 5 minutes, but its minute balance is spent until +40 minutes.
	a.hourLeases = []time.Time{now.Add(-55 * time.Minute), now.Add(-50 * time.Minute)}
	kp.UpdateFromResponse(a, glResp(200, "3", now.Add(40*time.Minute).Unix()))
	// b: only the hour holds it, until +20 minutes. That is the wake.
	b.hourLeases = []time.Time{now.Add(-40 * time.Minute), now.Add(-35 * time.Minute)}
	for range 3 {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		if _, release, err := kp.Acquire(ctx, ResourceCore); err == nil {
			release()
		}
		cancel()
	}
	mu.Lock()
	defer mu.Unlock()
	if n := strings.Count(buf.String(), hourlyCapWaitMsg); n != 1 {
		t.Errorf("three callers waiting for key b's hour hold logged %d hourly lines, want 1; log:\n%s", n, buf.String())
	}
	if strings.Contains(buf.String(), "all API keys unavailable") {
		t.Errorf("the wait for an hour hold was logged with the per-minute text; log:\n%s", buf.String())
	}
}

// A cap too small to use is said at the start, not found as a stalled key.
func TestHourlyCapAtOrUnderTheBufferWarns(t *testing.T) {
	for _, tc := range []struct {
		cap  int
		warn bool
	}{{0, false}, {-1, false}, {1, true}, {DefaultBuffer + 1, true}, {DefaultBuffer + 2, false}, {5000, false}} {
		var buf bytes.Buffer
		kp := NewKeyPool([]string{"gl"}, slog.New(slog.NewJSONHandler(&buf, nil)))
		kp.SetHourlyRequestCap(tc.cap)
		if got := strings.Contains(buf.String(), `"level":"WARN"`); got != tc.warn {
			t.Errorf("cap %d: warned = %v, want %v; log: %s", tc.cap, got, tc.warn, buf.String())
		}
	}
}

// fakeGitLabBurst answers as gitlab.com's burst limiter does inside one
// window: an exact count, a 429 with Retry-After past the limit, and two
// spellings of the reset. served429 counts the refusals it had to give.
type fakeGitLabBurst struct {
	mu          sync.Mutex
	observed    int
	clockMinute int64
	realEnd     int64
	served429   atomic.Int64
	peak        atomic.Int64 // most requests in flight at once
	inflight    atomic.Int64
}

func (f *fakeGitLabBurst) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	cur := f.inflight.Add(1)
	defer f.inflight.Add(-1)
	for {
		p := f.peak.Load()
		if cur <= p || f.peak.CompareAndSwap(p, cur) {
			break
		}
	}
	f.mu.Lock()
	f.observed++
	n := f.observed
	f.mu.Unlock()
	time.Sleep(15 * time.Millisecond) // answers overlap, as they do on the wire

	reset := f.clockMinute
	if n%20 == 3 { // the rare server that names the real end
		reset = f.realEnd
	}
	h := w.Header()
	h.Set("RateLimit-Limit", "100")
	h.Set("RateLimit-Name", "burst_traffic_per_user_free_plan")
	h.Set("RateLimit-Observed", strconv.Itoa(n))
	h.Set("RateLimit-Reset", strconv.FormatInt(reset, 10))
	if n > 100 {
		f.served429.Add(1)
		h.Set("RateLimit-Remaining", "0")
		h.Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	h.Set("RateLimit-Remaining", strconv.Itoa(100-n))
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{}`))
}

// TestGitLabPoolStopsBeforeTheBurstLimit drives the REST client, with the
// admission the GitLab pool runs under, against that limiter from 60
// collectors at once. The pool must stop before the limit: no request is
// refused, and none is sent past the 100th.
func TestGitLabPoolStopsBeforeTheBurstLimit(t *testing.T) {
	now := time.Now()
	fake := &fakeGitLabBurst{clockMinute: now.Add(40 * time.Second).Unix(), realEnd: now.Add(55 * time.Second).Unix()}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	kp := NewKeyPool([]string{"gl"}, testLogger())
	kp.SetAdmission(40, kp.UnifiedBudgetInflightPerKey(), 25)
	c := NewHTTPClient(srv.URL, kp, testLogger(), AuthGitLab)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for range 60 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				var v map[string]any
				_ = c.GetJSON(ctx, "/projects/1", &v) // ends on the deadline, parked in Acquire
			}
		}()
	}
	wg.Wait()

	fake.mu.Lock()
	observed := fake.observed
	fake.mu.Unlock()
	if n := fake.served429.Load(); n != 0 {
		t.Errorf("the limiter refused %d request(s): the pool sent past the limit of 100 (sent %d)", n, observed)
	}
	if observed > 100 {
		t.Errorf("%d requests were sent in one window of 100", observed)
	}
	// It must also USE the window: stopping far short would pass the two
	// checks above with a pool that sends nothing.
	if want := 100 - kp.buffer - kp.UnifiedBudgetInflightPerKey(); observed < want {
		t.Errorf("only %d requests were sent; at least %d fit under the buffer", observed, want)
	}
	// The ceiling is the buffer, by the derivation at
	// UnifiedBudgetInflightPerKey: a larger one lets the tracked balance
	// lead the true one by more than the buffer covers.
	if got := kp.UnifiedBudgetInflightPerKey(); got != kp.buffer {
		t.Errorf("the per-key ceiling is %d, want the buffer, %d", got, kp.buffer)
	}
	if p, max := fake.peak.Load(), int64(kp.buffer); p > max {
		t.Errorf("%d requests were in flight on the one key at once; the ceiling is %d", p, max)
	}
}

// fakeGitLabClockOnly is the window no answer of which names the real end:
// every answer names the next "clock" boundary, and the counter ends later
// than that (as gitlab.com's does, scaled from a minute to seconds).
type fakeGitLabClockOnly struct {
	mu        sync.Mutex
	start     time.Time // first request of the live window
	observed  int
	life      time.Duration // the counter's life from its first request
	boundary  time.Duration // spacing of the named resets
	epoch     time.Time
	served429 atomic.Int64
	sent      atomic.Int64
}

func (f *fakeGitLabClockOnly) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	f.mu.Lock()
	if f.start.IsZero() || now.Sub(f.start) >= f.life {
		f.start, f.observed = now, 0
	}
	f.observed++
	n := f.observed
	f.mu.Unlock()
	f.sent.Add(1)
	named := f.epoch.Add((now.Sub(f.epoch)/f.boundary + 1) * f.boundary)
	h := w.Header()
	h.Set("RateLimit-Limit", "100")
	h.Set("RateLimit-Name", "burst_traffic_per_user_free_plan")
	h.Set("RateLimit-Reset", strconv.FormatInt(named.Unix(), 10))
	if n > 100 {
		f.served429.Add(1)
		h.Set("RateLimit-Remaining", "0")
		h.Set("Retry-After", "1")
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	h.Set("RateLimit-Remaining", strconv.Itoa(100-n))
	_, _ = w.Write([]byte(`{}`))
}

// TestGitLabPoolReadsTheKeyWhenOnlyTheClockResetIsNamed runs the
// client across the named reset of such a window. The pool wakes one to
// three seconds after the named reset, which is before the counter ends
// (five seconds after its first request here): what it sends then must be
// one request, whose answer shows the window is still the old one. It
// takes fourteen seconds of real time: the pool's wake cannot be hurried.
func TestGitLabPoolReadsTheKeyWhenOnlyTheClockResetIsNamed(t *testing.T) {
	epoch := time.Now().Truncate(time.Second).Add(2 * time.Second) // the first named reset
	// Named resets fall at about +2, +6 and +10 seconds; the counter lives
	// five. The wake after the first named reset (+3 to +5) is inside the
	// old counter; the wake after the second (+7 to +9) is past it, so the
	// pool resumes at about nine seconds at the latest; the test runs fourteen.
	fake := &fakeGitLabClockOnly{life: 5 * time.Second, boundary: 4 * time.Second, epoch: epoch.Add(-4 * time.Second)}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	kp := NewKeyPool([]string{"gl"}, testLogger())
	kp.SetAdmission(40, kp.UnifiedBudgetInflightPerKey(), 25)
	c := NewHTTPClient(srv.URL, kp, testLogger(), AuthGitLab)
	ctx, cancel := context.WithTimeout(context.Background(), 14*time.Second) // the second wake is at most about 9 s in
	defer cancel()
	var wg sync.WaitGroup
	for range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				var v map[string]any
				_ = c.GetJSON(ctx, "/projects/1", &v)
			}
		}()
	}
	wg.Wait()
	if n := fake.served429.Load(); n != 0 {
		t.Errorf("the limiter refused %d request(s) of %d sent: the pool took the named reset for the end of the counter", n, fake.sent.Load())
	}
	// More than one window's worth must have gone out, or the wake was
	// never exercised.
	if sent := fake.sent.Load(); sent <= 100 {
		t.Errorf("only %d requests were sent in fourteen seconds; the pool never resumed after the first window", sent)
	}
}

// TestRateLimited429NamesTheLimiter: a refusal's log line says which of the
// forge's limiters refused and what it counted, so a refusal the pool did
// not expect (the hourly limit, a limit on one endpoint) can be told apart
// from the burst limit in the log.
func TestRateLimited429NamesTheLimiter(t *testing.T) {
	restore := SetGraphQLSleepForTest(func(context.Context, time.Duration) error { return nil })
	defer restore()
	for _, tc := range []struct {
		name, msg string
		call      func(ctx context.Context, c *HTTPClient)
	}{
		{"rest", "rate limited", func(ctx context.Context, c *HTTPClient) {
			var v map[string]any
			_ = c.GetJSON(ctx, "/projects/1", &v)
		}},
		{"graphql", "graphql 429 rate limited", func(ctx context.Context, c *HTTPClient) {
			var v map[string]any
			_ = c.GraphQL(ctx, "{ currentUser { id } }", nil, &v)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var hits atomic.Int64
			reset := time.Now().Add(30 * time.Second).Unix()
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				h := w.Header()
				h.Set("RateLimit-Limit", "100")
				h.Set("RateLimit-Name", "burst_traffic_per_user_free_plan")
				h.Set("RateLimit-Reset", strconv.FormatInt(reset, 10))
				if hits.Add(1) == 1 {
					h.Set("RateLimit-Observed", "101")
					h.Set("RateLimit-Remaining", "0")
					h.Set("Retry-After", "1")
					w.WriteHeader(http.StatusTooManyRequests)
					return
				}
				h.Set("RateLimit-Observed", "1")
				h.Set("RateLimit-Remaining", "99")
				_, _ = w.Write([]byte(`{"data":{}}`))
			}))
			t.Cleanup(srv.Close)

			var (
				mu  sync.Mutex
				buf bytes.Buffer
			)
			logged := func() string { mu.Lock(); defer mu.Unlock(); return buf.String() }
			logger := slog.New(slog.NewJSONHandler(lockedWriter{&mu, &buf}, &slog.HandlerOptions{Level: slog.LevelInfo}))
			kp := NewKeyPool([]string{"gl"}, logger)
			c := NewHTTPClient(srv.URL, kp, logger, AuthGitLab)
			// The refusal zeroes the balance until the reset; this test is
			// about the line, so the call is ended once the line is there
			// (or after a bound a loaded machine cannot miss).
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			done := make(chan struct{})
			go func() { defer close(done); tc.call(ctx, c) }()
			for ctx.Err() == nil && !strings.Contains(logged(), tc.msg) {
				time.Sleep(5 * time.Millisecond)
			}
			cancel()
			<-done

			var line map[string]any
			for _, l := range strings.Split(logged(), "\n") {
				var rec map[string]any
				if json.Unmarshal([]byte(l), &rec) == nil && rec["msg"] == tc.msg {
					line = rec
				}
			}
			if line == nil {
				t.Fatalf("no %q line was logged for the 429; log:\n%s", tc.msg, logged())
			}
			for attr, want := range map[string]string{
				"limiter": "burst_traffic_per_user_free_plan", "limit": "100", "remaining": "0", "observed": "101",
				"reset": strconv.FormatInt(reset, 10), "retry_after": "1",
			} {
				if got, _ := line[attr].(string); got != want {
					t.Errorf("the 429 line's %s = %q, want %q", attr, line[attr], want)
				}
			}
		})
	}
}

// lockedWriter serialises a log handler's writes with a test's reads.
type lockedWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w lockedWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

// A rate-limit header is the host's text and is bounded on the log line.
func TestRefusalLimiterAttrsBoundAHeader(t *testing.T) {
	resp := glResp(429, "0", 1)
	resp.Header.Set("RateLimit-Name", strings.Repeat("n", 5000)+"\nlevel=ERROR forged")
	for i, a := range refusalLimiterAttrs(resp) {
		// TruncateForLog adds its mark after the cut.
		if v, ok := a.(string); ok && (len(v) > refusalHeaderLogMax+len("...(truncated)") || strings.ContainsAny(v, "\r\n")) {
			t.Errorf("attribute %d is %d bytes or holds a line break: %.40q...", i, len(v), v)
		}
	}
}
