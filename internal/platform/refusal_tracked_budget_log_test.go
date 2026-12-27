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
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// A refusal line says what the pool believed about the refused key. On a
// production fleet the pool tracked, per key, the balance of the window with
// the latest reset it had seen, and in nine of nine exhaustion refusals the
// refusing window was another one: the key was still tracked as nearly full.
// The log could not show that. These tests read the log record itself.

// logRecords collects a logger's records as decoded JSON objects.
type logRecords struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logRecords) logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(lockedWriter{&l.mu, &l.buf}, &slog.HandlerOptions{Level: slog.LevelInfo}))
}

// withMsg returns the records logged with exactly msg.
func (l *logRecords) withMsg(t *testing.T, msg string) []map[string]any {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []map[string]any
	for _, line := range strings.Split(l.buf.String(), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line is not JSON: %v: %s", err, line)
		}
		if rec["msg"] == msg {
			out = append(out, rec)
		}
	}
	return out
}

// attrNames are a record's attribute names, without the handler's own three.
func attrNames(rec map[string]any) []string {
	var names []string
	for k := range rec {
		if k != "time" && k != "level" && k != "msg" {
			names = append(names, k)
		}
	}
	sort.Strings(names)
	return names
}

// trackedFields are the three attributes under test, as the record carries
// them: a number, or absent.
type trackedFields struct {
	remaining, reset, delta any
}

func trackedOf(rec map[string]any) trackedFields {
	return trackedFields{rec["tracked_remaining"], rec["tracked_reset"], rec["tracked_reset_delta_seconds"]}
}

// num is a JSON number as the decoder gives it, for comparing with a record.
func num(n int64) any { return float64(n) }

// String writes the three fields as a log line would, for a failure message.
func (f trackedFields) String() string {
	show := func(v any) string {
		n, ok := v.(float64)
		if !ok {
			return "absent"
		}
		return strconv.FormatFloat(n, 'f', -1, 64)
	}
	return "tracked_remaining=" + show(f.remaining) + " tracked_reset=" + show(f.reset) + " tracked_reset_delta_seconds=" + show(f.delta)
}

// TestRateLimitExhaustedLineSaysWhatThePoolTracked sends one REST request
// that is refused on a prepared key and then served by another, and reads
// the refusal's line. tracked_remaining and tracked_reset are the key's
// balance and reset for the refused budget as the pool held them BEFORE the
// refusal was applied; tracked_reset_delta_seconds is the refusal's reset
// minus the tracked one. What is not known is left out, never printed as 0.
func TestRateLimitExhaustedLineSaysWhatThePoolTracked(t *testing.T) {
	now := time.Now()
	tracked := now.Add(55 * time.Minute).Unix()
	const absent = "absent"
	for _, tc := range []struct {
		name     string
		status   int
		path     string
		prepare  func(kp *KeyPool, refused *APIKey) // the refused key's state before the request
		resource string                             // X-RateLimit-Resource of the refusal; "" sends none
		reset    string                             // X-RateLimit-Reset of the refusal; "" sends none
		rotates  bool
		want     trackedFields
	}{
		{
			name: "the refusal names an earlier reset than the tracked one", status: 403, path: "/users/x",
			prepare:  func(kp *KeyPool, k *APIKey) { kp.UpdateFromResponse(k, windowResp("core", "4310", tracked)) },
			resource: "core", reset: strconv.FormatInt(tracked-3000, 10), rotates: true,
			want: trackedFields{num(4310), num(tracked), num(-3000)},
		},
		{
			// Applied, this refusal lowers the tracked balance to 0. The
			// line must carry the balance from before it.
			name: "the refusal names the tracked reset", status: 403, path: "/users/x",
			prepare:  func(kp *KeyPool, k *APIKey) { kp.UpdateFromResponse(k, windowResp("core", "4310", tracked)) },
			resource: "core", reset: strconv.FormatInt(tracked, 10), rotates: true,
			want: trackedFields{num(4310), num(tracked), num(0)},
		},
		{
			// Applied, this refusal moves the tracked window to its own
			// reset. The line must carry the reset from before it.
			name: "the refusal names a later reset than the tracked one", status: 429, path: "/users/x",
			prepare:  func(kp *KeyPool, k *APIKey) { kp.UpdateFromResponse(k, windowResp("core", "4310", tracked)) },
			resource: "core", reset: strconv.FormatInt(tracked+300, 10), rotates: true,
			want: trackedFields{num(4310), num(tracked), num(300)},
		},
		{
			name: "no resource header is the core budget", status: 403, path: "/users/x",
			prepare:  func(kp *KeyPool, k *APIKey) { kp.UpdateFromResponse(k, windowResp("core", "4310", tracked)) },
			resource: "", reset: strconv.FormatInt(tracked-1, 10), rotates: true,
			want: trackedFields{num(4310), num(tracked), num(-1)},
		},
		{
			// The first answer on a key: a balance (the full one a key
			// starts with) and no window.
			name: "nothing was tracked for the key yet", status: 403, path: "/users/x",
			prepare:  func(kp *KeyPool, k *APIKey) {},
			resource: "core", reset: strconv.FormatInt(tracked, 10), rotates: true,
			want: trackedFields{num(5000), nil, nil},
		},
		{
			name: "the refusal names no reset", status: 403, path: "/users/x",
			prepare:  func(kp *KeyPool, k *APIKey) { kp.UpdateFromResponse(k, windowResp("core", "4310", tracked)) },
			resource: "core", reset: absent, rotates: true,
			want: trackedFields{num(4310), num(tracked), nil},
		},
		{
			name: "the refusal names a reset of 0", status: 403, path: "/users/x",
			prepare:  func(kp *KeyPool, k *APIKey) { kp.UpdateFromResponse(k, windowResp("core", "4310", tracked)) },
			resource: "core", reset: "0", rotates: true,
			want: trackedFields{num(4310), num(tracked), nil},
		},
		{
			name: "the refusal names a reset that is not a number", status: 403, path: "/users/x",
			prepare:  func(kp *KeyPool, k *APIKey) { kp.UpdateFromResponse(k, windowResp("core", "4310", tracked)) },
			resource: "core", reset: "soon", rotates: true,
			want: trackedFields{num(4310), num(tracked), nil},
		},
		{
			// Search keeps no balance: there is nothing to say.
			name: "a search refusal", status: 403, path: "/search/users?q=x",
			prepare:  func(kp *KeyPool, k *APIKey) { kp.UpdateFromResponse(k, windowResp("core", "4310", tracked)) },
			resource: "search", reset: strconv.FormatInt(now.Add(40*time.Second).Unix(), 10), rotates: true,
			want: trackedFields{nil, nil, nil},
		},
		{
			// A resource the pool keeps no balance for: the request waits
			// for the reset on the same key, and the line has nothing to add.
			name: "a refusal on a resource the pool does not track", status: 403, path: "/search/code?q=x",
			prepare:  func(kp *KeyPool, k *APIKey) { kp.UpdateFromResponse(k, windowResp("core", "4310", tracked)) },
			resource: "code_search", reset: strconv.FormatInt(now.Add(40*time.Second).Unix(), 10), rotates: false,
			want: trackedFields{nil, nil, nil},
		},
		{
			// The fields describe the budget the line's resource names,
			// here graphql, whatever budget the request was leased from.
			name: "a refusal that names another budget than the request's", status: 403, path: "/users/x",
			prepare: func(kp *KeyPool, k *APIKey) {
				kp.UpdateFromResponse(k, windowResp("core", "4310", tracked))
				kp.UpdateFromResponse(k, windowResp("graphql", "4200", tracked+60))
			},
			resource: "graphql", reset: strconv.FormatInt(tracked, 10), rotates: false,
			want: trackedFields{num(4200), num(tracked + 60), num(-60)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "token refused" {
					w.Header().Set("X-RateLimit-Resource", "core")
					w.Header().Set("X-RateLimit-Remaining", "4300")
					w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(tracked, 10))
					_, _ = w.Write([]byte(`{}`))
					return
				}
				if tc.resource != "" {
					w.Header().Set("X-RateLimit-Resource", tc.resource)
				}
				if tc.reset != absent {
					w.Header().Set("X-RateLimit-Reset", tc.reset)
				}
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()
			var logs logRecords
			kp := NewKeyPool([]string{"refused", "healthy"}, testLogger())
			refused, healthy := kp.keys[0], kp.keys[1]
			tc.prepare(kp, refused)
			// The other key holds less, so the prepared key is leased first.
			kp.UpdateFromResponse(healthy, windowResp("core", "4000", tracked))
			c := NewHTTPClient(srv.URL, kp, logs.logger(), AuthGitHub)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			done := make(chan error, 1)
			go func() {
				resp, err := c.Get(ctx, tc.path)
				if err == nil {
					resp.Body.Close()
				}
				done <- err
			}()
			var recs []map[string]any
			if tc.rotates {
				if err := <-done; err != nil {
					t.Fatalf("Get: %v", err)
				}
				recs = logs.withMsg(t, "rate limit exhausted")
			} else {
				// A refusal the pool cannot rotate around waits for its reset
				// on the same key. The line is logged before that wait: the
				// test reads it and stops the request, without sitting the
				// wait out.
				for deadline := time.Now().Add(10 * time.Second); len(recs) == 0 && time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
					recs = logs.withMsg(t, "rate limit exhausted")
				}
				cancel()
				<-done
			}
			if len(recs) != 1 {
				t.Fatalf("%d %q lines, want the one refusal: %v", len(recs), "rate limit exhausted", recs)
			}
			rec := recs[0]
			if got := trackedOf(rec); got != tc.want {
				t.Errorf("the line carries %s, want %s", got, tc.want)
			}
			if rec["rotating_to_another_key"] != tc.rotates {
				t.Errorf("rotating_to_another_key=%v, want %v: the line this test reads is not the one it means to", rec["rotating_to_another_key"], tc.rotates)
			}
			// Every attribute the line carries is listed here. One that
			// names a key (token_hash and key do, and nothing else may) or
			// any other new one must be added on purpose.
			want := []string{"attempt", "key", "reset", "resource", "rotating_to_another_key", "status", "token_hash", "url"}
			if !tc.rotates {
				want = append(want, "wait")
			}
			for name, v := range map[string]any{"tracked_remaining": tc.want.remaining, "tracked_reset": tc.want.reset, "tracked_reset_delta_seconds": tc.want.delta} {
				if v != nil {
					want = append(want, name)
				}
			}
			sort.Strings(want)
			if got := attrNames(rec); strings.Join(got, " ") != strings.Join(want, " ") {
				t.Errorf("the line's attributes are %v, want exactly %v", got, want)
			}
		})
	}
}

// TestRateLimitExhaustedLineOnGitLabSaysWhatThePoolTracked: GitLab has one
// budget, tracked as core, and spells its headers without the X- prefix.
func TestRateLimitExhaustedLineOnGitLabSaysWhatThePoolTracked(t *testing.T) {
	now := time.Now()
	tracked := now.Add(30 * time.Minute).Unix()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("PRIVATE-TOKEN") != "refused" {
			_, _ = w.Write([]byte(`{}`))
			return
		}
		w.Header().Set("RateLimit-Remaining", "0")
		w.Header().Set("RateLimit-Reset", strconv.FormatInt(tracked+20, 10))
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()
	var logs logRecords
	kp := NewKeyPool([]string{"refused", "healthy"}, testLogger())
	kp.UpdateFromResponse(kp.keys[0], glResp(200, "60", tracked))
	kp.UpdateFromResponse(kp.keys[1], glResp(200, "50", tracked))
	c := NewHTTPClient(srv.URL, kp, logs.logger(), AuthGitLab)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := c.Get(ctx, "/projects/1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	resp.Body.Close()
	recs := logs.withMsg(t, "rate limit exhausted")
	if len(recs) != 1 {
		t.Fatalf("%d refusal lines, want 1: %v", len(recs), recs)
	}
	if got, want := trackedOf(recs[0]), (trackedFields{num(60), num(tracked), num(20)}); got != want {
		t.Errorf("the line carries %s, want %s", got, want)
	}
}

// TestGraphQLRefusalLinesSayWhatThePoolTracked: the three lines the GraphQL
// client logs for an exhausted key carry the same fields, for the budget its
// requests are leased from (graphql on GitHub, the one budget on GitLab).
// The tracked balance is one lower than the last answer left it: the lease
// reserved a point for this request. An answer that names another budget
// than the leased one says nothing about it, and the fields are left out.
func TestGraphQLRefusalLinesSayWhatThePoolTracked(t *testing.T) {
	restore := SetGraphQLSleepForTest(func(context.Context, time.Duration) error { return nil })
	defer restore()
	now := time.Now()
	tracked := now.Add(55 * time.Minute).Unix()
	refusalReset := now.Add(3 * time.Minute).Unix()
	delta := refusalReset - tracked
	const (
		exhausted = "graphql rate limit exhausted"
		inBody    = "graphql in-body rate limit — rotating to a fresh key"
	)
	for _, tc := range []struct {
		name   string
		auth   AuthStyle
		status int
		hdr    map[string]string
		body   string
		msg    string
		attrs  []string // the line's attributes before this change
		want   trackedFields
	}{
		{"403 naming graphql", AuthGitHub, http.StatusForbidden,
			map[string]string{"X-RateLimit-Resource": "graphql", "X-RateLimit-Remaining": "0"}, `{}`,
			exhausted, []string{"key", "reset", "token_hash", "url"},
			trackedFields{num(4998), num(tracked), num(delta)}},
		{"429 naming graphql", AuthGitHub, http.StatusTooManyRequests,
			map[string]string{"X-RateLimit-Resource": "graphql", "X-RateLimit-Remaining": "0"}, `{}`,
			exhausted, []string{"key", "reset", "status", "token_hash", "url"},
			trackedFields{num(4998), num(tracked), num(delta)}},
		{"in-body RATE_LIMITED", AuthGitHub, http.StatusOK,
			map[string]string{"X-RateLimit-Resource": "graphql", "X-RateLimit-Remaining": "0"},
			`{"errors":[{"type":"RATE_LIMITED","message":"API rate limit exceeded"}]}`,
			inBody, []string{"attempt", "error", "key", "reset", "token_hash", "url"},
			trackedFields{num(4998), num(tracked), num(delta)}},
		{"403 with no resource header is filed under core, not the leased graphql budget", AuthGitHub, http.StatusForbidden,
			map[string]string{"X-RateLimit-Remaining": "0"}, `{}`,
			exhausted, []string{"key", "reset", "token_hash", "url"},
			trackedFields{nil, nil, nil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hdr := map[string]string{"X-RateLimit-Reset": strconv.FormatInt(refusalReset, 10)}
			for k, v := range tc.hdr {
				hdr[k] = v
			}
			srv := graphqlRefusalServer(t, tc.status, hdr, tc.body)
			var logs logRecords
			kp := NewKeyPool([]string{"dead", "live"}, testLogger())
			kp.UpdateFromResponse(kp.keys[0], windowResp("graphql", "4999", tracked))
			kp.UpdateFromResponse(kp.keys[1], windowResp("graphql", "4000", tracked))
			c := NewHTTPClient(srv.URL, kp, logs.logger(), tc.auth)
			var got map[string]any
			if err := c.GraphQL(context.Background(), "{ hello }", nil, &got); err != nil {
				t.Fatalf("GraphQL: %v", err)
			}
			recs := logs.withMsg(t, tc.msg)
			if len(recs) != 1 {
				t.Fatalf("%d %q lines, want the one refusal: %v", len(recs), tc.msg, recs)
			}
			if got := trackedOf(recs[0]); got != tc.want {
				t.Errorf("the line carries %s, want %s", got, tc.want)
			}
			want := append([]string(nil), tc.attrs...)
			if tc.want.remaining != nil {
				want = append(want, "tracked_remaining", "tracked_reset", "tracked_reset_delta_seconds")
			}
			sort.Strings(want)
			if got := attrNames(recs[0]); strings.Join(got, " ") != strings.Join(want, " ") {
				t.Errorf("the line's attributes are %v, want exactly %v", got, want)
			}
		})
	}
}

// TestGitLabGraphQLRefusalLineSaysWhatThePoolTracked: a GitLab GraphQL
// request is leased from the one budget, tracked as core, and its refusal
// line carries that budget's fields.
func TestGitLabGraphQLRefusalLineSaysWhatThePoolTracked(t *testing.T) {
	restore := SetGraphQLSleepForTest(func(context.Context, time.Duration) error { return nil })
	defer restore()
	tracked := time.Now().Add(30 * time.Minute).Unix()
	srv := graphqlRefusalServer(t, http.StatusForbidden, map[string]string{
		"RateLimit-Remaining": "0", "RateLimit-Reset": strconv.FormatInt(tracked+20, 10)}, `{}`)
	var logs logRecords
	kp := NewKeyPool([]string{"dead", "live"}, testLogger())
	kp.UpdateFromResponse(kp.keys[0], glResp(200, "60", tracked))
	kp.UpdateFromResponse(kp.keys[1], glResp(200, "50", tracked))
	c := NewHTTPClient(srv.URL, kp, logs.logger(), AuthGitLab)
	var got map[string]any
	if err := c.GraphQL(context.Background(), "{ hello }", nil, &got); err != nil {
		t.Fatalf("GraphQL: %v", err)
	}
	recs := logs.withMsg(t, "graphql rate limit exhausted")
	if len(recs) != 1 {
		t.Fatalf("%d refusal lines, want 1: %v", len(recs), recs)
	}
	if got, want := trackedOf(recs[0]), (trackedFields{num(60), num(tracked), num(20)}); got != want {
		t.Errorf("the line carries %s, want %s", got, want)
	}
}
