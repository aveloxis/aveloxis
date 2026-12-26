// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"
)

// GitHub names a rate-limit reset as a whole epoch second, and it refuses
// the exhausted window through that second. Measured on a production fleet
// over 20 hours: of 663 primary refusals, 152 were answered in the second
// their own reset header named, spread over the whole of that second, the
// latest 0.03 s after it ended. 141 of them were on a key the pool had
// benched until exactly that reset and leased again within a second of the
// bench lifting. Of 511 benches, none was followed by a refusal naming the
// same reset once the second had passed, and none by a refusal of the new
// window within 10 s. So the window is closed through its reset second and
// open from the next one.
//
// The fake clock of these tests starts long before the real one. A rule
// that read the real clock would see every reset here as long past.
const fakeClockEpoch = 1_000_000_000

// resetSecondForge answers for one key as GitHub does at the end of an
// exhausted window: a refusal naming the reset through the reset second
// itself, an answer from a new window after it.
type resetSecondForge struct {
	resource string
	reset    int64 // the exhausted window's reset, epoch seconds
	refused  int   // refusals answered
}

func (f *resetSecondForge) answer(at time.Time) *http.Response {
	if at.Unix() <= f.reset {
		f.refused++
		resp := exhausted403(f.reset)
		resp.Header.Set("X-RateLimit-Resource", f.resource)
		return resp
	}
	return windowResp(f.resource, "4999", f.reset+3600)
}

// TestARefusedKeyIsNotAskedAgainInsideItsResetSecond walks a fake clock
// across the end of a refusal, on each bucket the pool benches. Every instant
// is handed to the pool, so nothing here sleeps or reads the real clock. The
// key must cost one refused request, the one that found the window
// exhausted, and must serve again at the first instant after the reset
// second: no earlier (the request is refused and the key then sits out the
// probe window with a full budget) and no later.
func TestARefusedKeyIsNotAskedAgainInsideItsResetSecond(t *testing.T) {
	for _, res := range []Resource{ResourceCore, ResourceGraphQL, ResourceSearch} {
		t.Run(res.String(), func(t *testing.T) {
			kp := NewKeyPool([]string{"k"}, testLogger())
			resetAt := time.Unix(fakeClockEpoch, 0)
			forge := &resetSecondForge{resource: res.String(), reset: resetAt.Unix()}

			// ask leases the key at now if the pool admits it, sends the
			// request to the forge and applies the answer, as Acquire and
			// UpdateFromResponse do. It reports whether a request was sent.
			ask := func(now time.Time) bool {
				kp.mu.Lock()
				defer kp.mu.Unlock()
				kp.refillLocked(now, res)
				key, verdict, _, _ := kp.selectLocked(now, res, false)
				if verdict != verdictAdmit {
					return false
				}
				kp.updateFromResponseLocked(key, forge.answer(now), now)
				return true
			}

			// Ten minutes before the reset the window is found exhausted.
			if !ask(resetAt.Add(-10 * time.Minute)) {
				t.Fatal("a fresh key was not leased")
			}
			if forge.refused != 1 {
				t.Fatalf("refusals = %d, want the one that found the window exhausted", forge.refused)
			}

			var firstAsk time.Time
			for now := resetAt.Add(-2 * time.Second); now.Before(resetAt.Add(3 * time.Second)); now = now.Add(50 * time.Millisecond) {
				if ask(now) && firstAsk.IsZero() {
					firstAsk = now
				}
			}
			if forge.refused != 1 {
				t.Errorf("the key was refused %d more time(s) after its bench: it was asked again %v after its reset second began, while the forge still refuses that window",
					forge.refused-1, firstAsk.Sub(resetAt))
			}
			if want := resetAt.Add(time.Second); !firstAsk.Equal(want) {
				if firstAsk.IsZero() {
					t.Errorf("the key was not asked again within 3 s of its reset: a key with a new window sat benched")
				} else {
					t.Errorf("the key was first asked again %v after its reset second began, want exactly 1s: the first instant after that second", firstAsk.Sub(resetAt))
				}
			}
		})
	}
}

// TestRefusalEndIsTheFirstInstantAfterTheResetSecond pins the one rule both
// the pool's bench and the REST client's wait read. A reset still ahead ends
// one second after the instant it names, however near it is. A reset whose
// second has begun or passed, an absent one and an unparseable one give no
// end.
func TestRefusalEndIsTheFirstInstantAfterTheResetSecond(t *testing.T) {
	reset := time.Unix(fakeClockEpoch, 0)
	header := strconv.FormatInt(reset.Unix(), 10)
	for _, tc := range []struct {
		name   string
		reset  string
		now    time.Time
		wantOK bool
	}{
		{"ten minutes ahead", header, reset.Add(-10 * time.Minute), true},
		{"one nanosecond ahead", header, reset.Add(-time.Nanosecond), true},
		{"the reset second has just begun", header, reset, false},
		{"inside the reset second", header, reset.Add(400 * time.Millisecond), false},
		{"two seconds past", header, reset.Add(2 * time.Second), false},
		{"absent", "", reset.Add(-time.Minute), false},
		{"unparseable", "soon", reset.Add(-time.Minute), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end, ok := refusalEnd(tc.reset, tc.now)
			if ok != tc.wantOK {
				t.Fatalf("refusalEnd ok = %v, want %v (end %v)", ok, tc.wantOK, end)
			}
			if ok && !end.Equal(reset.Add(time.Second)) {
				t.Fatalf("refusalEnd = %v after the reset instant, want 1s", end.Sub(reset))
			}
			if !ok && !end.IsZero() {
				t.Fatalf("refusalEnd = %v with ok false, want the zero time", end)
			}
		})
	}
}

// TestRefusalInsideItsOwnResetSecondKeepsTheProbeWindow: a refusal that is
// answered after its reset second has begun names a reset that is not ahead,
// and the pool gives it the probe window, as before. The window does open a
// moment later, but a short bench here would let a server that names the
// current second in every refusal be asked about once a second. The probe
// window is the bound on that, and such a refusal is rare once a benched key
// is no longer leased inside the second (11 in the 20 measured hours).
func TestRefusalInsideItsOwnResetSecondKeepsTheProbeWindow(t *testing.T) {
	for _, res := range []Resource{ResourceCore, ResourceGraphQL, ResourceSearch} {
		t.Run(res.String(), func(t *testing.T) {
			kp := NewKeyPool([]string{"k"}, testLogger())
			key := kp.keys[0]
			reset := time.Unix(fakeClockEpoch, 0)
			now := reset.Add(400 * time.Millisecond)
			resp := exhausted403(reset.Unix())
			resp.Header.Set("X-RateLimit-Resource", res.String())
			kp.mu.Lock()
			kp.updateFromResponseLocked(key, resp, now)
			until := key.refusedUntilFor(res)
			kp.mu.Unlock()
			if want := now.Add(graphQLDepletedProbe); !until.Equal(want) {
				t.Fatalf("bench ends %v after the answer, want the probe window %v", until.Sub(now), graphQLDepletedProbe)
			}
		})
	}
}

// TestUpdateFromResponseLockedJudgesTheWindowByTheClockItIsGiven: the
// window guard gets the same clock as the refusal rule. A GitLab key's
// tracked reset is 30 s ahead of the fake clock, so its window is live and a
// late answer naming a later reset must not raise the balance. By the real
// clock that tracked reset passed long ago, and the answer would be taken
// whole.
func TestUpdateFromResponseLockedJudgesTheWindowByTheClockItIsGiven(t *testing.T) {
	kp := NewKeyPool([]string{"gl"}, testLogger())
	key := kp.keys[0]
	now := time.Unix(fakeClockEpoch, 0)
	kp.mu.Lock()
	defer kp.mu.Unlock()
	kp.updateFromResponseLocked(key, glResp(200, "3", now.Add(30*time.Second).Unix()), now)
	kp.updateFromResponseLocked(key, glResp(200, "20", now.Add(45*time.Second).Unix()), now.Add(time.Second))
	if key.Remaining != 3 {
		t.Fatalf("tracked Remaining = %d, want 3: the live window was judged by another clock than the one given", key.Remaining)
	}
}

// TestUnbenchedRefusalIsNotRetriedInsideItsResetSecond: a refusal on a
// bucket the pool does not bench cannot be rotated around, so the REST
// client waits for its reset and sends again. That wait ends after the
// reset second too: a request sent inside it is refused again and spends an
// attempt and a backoff. Real clock, at most 2.5 s: the reset is 0.5 to 1.5 s
// ahead, and the fake refuses through its reset second as GitHub does.
func TestUnbenchedRefusalIsNotRetriedInsideItsResetSecond(t *testing.T) {
	reset := time.Now().Add(1500 * time.Millisecond).Unix()
	var mu sync.Mutex
	var sentIn []int64 // the epoch second each request arrived in
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		second := time.Now().Unix()
		mu.Lock()
		sentIn = append(sentIn, second)
		mu.Unlock()
		w.Header().Set("X-RateLimit-Resource", "code_search")
		w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(reset, 10))
		if second <= reset {
			w.Header().Set("X-RateLimit-Remaining", "0")
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("X-RateLimit-Remaining", "9")
		_, _ = w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	c := NewHTTPClient(srv.URL, NewKeyPool([]string{"only"}, testLogger()), testLogger(), AuthGitHub)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := c.Get(ctx, "/search/code?q=x")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	resp.Body.Close()
	mu.Lock()
	defer mu.Unlock()
	if len(sentIn) != 2 {
		t.Fatalf("requests = %d (in seconds %v, reset %d), want 2: the refused one and one after the reset second", len(sentIn), sentIn, reset)
	}
	if sentIn[1] <= reset {
		t.Fatalf("the retry was sent in second %d, inside the reset second %d", sentIn[1], reset)
	}
}
