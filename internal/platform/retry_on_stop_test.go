// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// stopAfterAnswer is a transport that delivers the forge's answer whole and
// THEN stops the request's context: the client holds a response it would
// retry while the process is shutting down. That is the order the flaky
// `TestAGitContributorsStopIsSilent` hit about one run in two in CI, made
// certain here.
type stopAfterAnswer struct {
	base    http.RoundTripper
	stop    context.CancelFunc
	after   int32         // the answer after which to stop (1: the first)
	answers *atomic.Int32 // answers delivered so far
}

func (s stopAfterAnswer) RoundTrip(r *http.Request) (*http.Response, error) {
	resp, err := s.base.RoundTrip(r)
	if err != nil {
		return resp, err
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil {
		return nil, readErr
	}
	resp.Body = io.NopCloser(bytes.NewReader(body))
	if s.answers.Add(1) >= s.after {
		s.stop()
	}
	return resp, nil
}

func stoppingClient(t *testing.T, status int, header map[string]string, body string) (*HTTPClient, context.Context, *bytes.Buffer) {
	t.Helper()
	return stoppingClientAfter(t, 1, []string{"t"}, status, header, body)
}

// stoppingClientAfter stops after the Nth answer, with the given keys (a
// later attempt needs a key that is not resting).
func stoppingClientAfter(t *testing.T, after int32, keys []string, status int, header map[string]string, body string) (*HTTPClient, context.Context, *bytes.Buffer) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for k, v := range header {
			w.Header().Set(k, v)
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	c := NewHTTPClient(srv.URL, NewKeyPool(keys, logger), logger, AuthGitHub)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	c.inner.Transport = stopAfterAnswer{base: c.inner.Transport, stop: cancel, after: after, answers: new(atomic.Int32)}
	return c, ctx, &logs
}

// poolStrikeLine is the one WARN a stop may still log: the key pool records
// a 401 strike under the lease, before any arm runs. It reports what the
// key answered, which a stop does not make untrue; it announces no retry.
const poolStrikeLine = "API key 401 — treating as transient"

// retryLoggedOnStop names what a stopped request logged that it should not
// have: the arm's own line, or any WARN other than the pool's strike line
// (allowed only where the answer was a 401).
func retryLoggedOnStop(logs, armLine string, strikeAllowed bool) string {
	if armLine != "" && strings.Contains(logs, armLine) {
		return "the arm's line " + armLine
	}
	for _, line := range strings.Split(logs, "\n") {
		if !strings.Contains(line, "level=WARN") {
			continue
		}
		if strikeAllowed && strings.Contains(line, poolStrikeLine) {
			continue
		}
		return "a WARN: " + line
	}
	return ""
}

// An answer the client would retry, received while the process stops, is a
// shutdown: the request returns the context's error and logs no retry it
// will never make (0.30.3; the transport-error arm has followed this since
// v0.27.28). Before, each of these arms logged its retry line and then
// returned the context's error from its wait.
func TestARetriedAnswerDuringAStopIsSilent(t *testing.T) {
	cases := map[string]struct {
		status int
		header map[string]string
		body   string
		quiet  string // a line that must not appear
	}{
		"server error":           {http.StatusServiceUnavailable, nil, `{"message":"unavailable"}`, "server error, retrying"},
		"internal error":         {http.StatusInternalServerError, nil, ``, "server error, retrying"},
		"unexpected status":      {http.StatusTeapot, nil, `teapot`, "unexpected status"},
		"403 rate-limit body":    {http.StatusForbidden, nil, `{"message":"You have exceeded a secondary rate limit."}`, "treating as throttled"},
		"429 with a Retry-After": {http.StatusTooManyRequests, map[string]string{"Retry-After": "30"}, ``, "rate limited"},
		// REST's 401 arm logs nothing itself: the WARN scan is the check.
		"401": {http.StatusUnauthorized, nil, `{"message":"Bad credentials"}`, ""},
		// 0.30.3 round 1 (C-2): the secondary-limit arm.
		"403 with a Retry-After": {http.StatusForbidden, map[string]string{"Retry-After": "30"}, `{"message":"secondary"}`, "secondary rate limit"},
	}
	for name, tc := range cases {
		t.Run("rest "+name, func(t *testing.T) {
			c, ctx, logs := stoppingClient(t, tc.status, tc.header, tc.body)
			resp, err := c.Get(ctx, "/repos/o/r/issues")
			if resp != nil {
				_ = resp.Body.Close()
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("err = %v; want the context's error", err)
			}
			if what := retryLoggedOnStop(logs.String(), tc.quiet, tc.status == http.StatusUnauthorized); what != "" {
				t.Errorf("a stop logged %s\n%s", what, logs.String())
			}
		})
	}
	graphql := map[string]struct {
		status int
		header map[string]string
		body   string
		quiet  string
	}{
		"server error":            {http.StatusBadGateway, nil, ``, "graphql server error, retrying"},
		"unexpected status":       {http.StatusTeapot, nil, `teapot`, "graphql unexpected status"},
		"403 rate-limit body":     {http.StatusForbidden, nil, `{"message":"You have exceeded a secondary rate limit."}`, "key rested, retrying"},
		"secondary limit":         {http.StatusForbidden, map[string]string{"Retry-After": "30"}, `{"message":"secondary"}`, "graphql secondary rate limit"},
		"401":                     {http.StatusUnauthorized, nil, `{"message":"Bad credentials"}`, "graphql 401"},
		"execution timeout (200)": {http.StatusOK, nil, githubExecutionTimeoutBody, "graphql execution timeout, retrying"},
		// 0.30.3 round 1 (C-1, C-2): the plain 429 arm, and the body-read
		// retry an empty 200 body reaches.
		"429 with a Retry-After": {http.StatusTooManyRequests, map[string]string{"Retry-After": "30"}, ``, "graphql 429 rate limited"},
		"empty body (200)":       {http.StatusOK, nil, ``, "graphql body read error"},
	}
	for name, tc := range graphql {
		t.Run("graphql "+name, func(t *testing.T) {
			c, ctx, logs := stoppingClient(t, tc.status, tc.header, tc.body)
			var dest map[string]any
			err := c.GraphQL(ctx, `{ x }`, nil, &dest)
			if !errors.Is(err, context.Canceled) {
				t.Errorf("err = %v; want the context's error", err)
			}
			if what := retryLoggedOnStop(logs.String(), tc.quiet, tc.status == http.StatusUnauthorized); what != "" {
				t.Errorf("a stop logged %s\n%s", what, logs.String())
			}
		})
	}
}

// What a stop does NOT silence (0.30.3 round 1, C-2): the ERROR for a
// rate-limit body that names an unauthenticated request reports a request
// that left without a key, a bug a stop does not make untrue. It still logs,
// and the call still returns the stop.
func TestAStopStillReportsAnUnauthenticatedRequest(t *testing.T) {
	body := `{"message":"API rate limit exceeded for 192.0.2.1. (But here's the good news: Authenticated requests get a higher rate limit.)"}`
	t.Run("rest", func(t *testing.T) {
		c, ctx, logs := stoppingClient(t, http.StatusForbidden, nil, body)
		resp, err := c.Get(ctx, "/repos/o/r/issues")
		if resp != nil {
			_ = resp.Body.Close()
		}
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v; want the context's error", err)
		}
		if !strings.Contains(logs.String(), "403 with unauthenticated rate-limit body") {
			t.Errorf("the unauthenticated-request ERROR was not logged at a stop:\n%s", logs.String())
		}
	})
	t.Run("graphql", func(t *testing.T) {
		c, ctx, logs := stoppingClient(t, http.StatusForbidden, nil, body)
		var dest map[string]any
		err := c.GraphQL(ctx, `{ x }`, nil, &dest)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v; want the context's error", err)
		}
		if !strings.Contains(logs.String(), "graphql 403 with unauthenticated rate-limit body") {
			t.Errorf("the unauthenticated-request ERROR was not logged at a stop:\n%s", logs.String())
		}
	})
}

// On the LAST attempt of a GraphQL budget the retry wait is skipped, so an
// arm with no stop check returned its exhausted error (a rate limit) for a
// stop (0.30.3 round 1, C-1). A fast-fail budget of three attempts, four
// keys (a resting key is not reused), the stop after the third answer. Round
// 2 (R2A-1): the primary refusals and the in-body RATE_LIMITED rotate with no
// stop check of their own; the loop's exit now returns the stop for every
// arm. The waits are stubbed (they returned ctx.Err() at once anyway).
func TestAStopOnTheLastGraphQLAttemptIsAStop(t *testing.T) {
	t.Cleanup(SetGraphQLSleepForTest(func(ctx context.Context, _ time.Duration) error { return ctx.Err() }))
	refused := map[string]string{
		"X-RateLimit-Limit":     "5000",
		"X-RateLimit-Remaining": "0",
		"X-RateLimit-Resource":  "graphql",
		"X-RateLimit-Reset":     strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10),
	}
	for name, tc := range map[string]struct {
		status int
		header map[string]string
		body   string
	}{
		"429 with a Retry-After": {http.StatusTooManyRequests, map[string]string{"Retry-After": "1"}, ``},
		"403 unauthenticated":    {http.StatusForbidden, nil, `{"message":"API rate limit exceeded for 192.0.2.1. (But here's the good news: Authenticated requests get a higher rate limit.)"}`},
		"502":                    {http.StatusBadGateway, nil, ``},
		"403 primary refusal":    {http.StatusForbidden, refused, `{"message":"API rate limit exceeded"}`},
		"429 primary refusal":    {http.StatusTooManyRequests, refused, ``},
		"in-body RATE_LIMITED":   {http.StatusOK, nil, `{"errors":[{"type":"RATE_LIMITED","message":"API rate limit exceeded for user ID 1."}]}`},
	} {
		t.Run(name, func(t *testing.T) {
			c, ctx, _ := stoppingClientAfter(t, 3, []string{"t1", "t2", "t3", "t4"}, tc.status, tc.header, tc.body)
			var dest map[string]any
			err := c.GraphQL(WithGraphQLFastFail(ctx), `{ x }`, nil, &dest)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("err = %v (class %v); a stop on the last attempt must return the stop, not the exhausted error", err, ClassifyError(err))
			}
		})
	}
}

// REST's loop exit (round 2, R2A-1): a stop on the tenth and last attempt
// returned "exhausted 10 retries" (ClassTransient). Ten keys answer 401 once
// each (none is quarantined), and the stop comes after the tenth answer.
func TestAStopOnTheLastRESTAttemptIsAStop(t *testing.T) {
	keys := make([]string, 10)
	for i := range keys {
		keys[i] = "t" + strconv.Itoa(i)
	}
	c, ctx, _ := stoppingClientAfter(t, 10, keys, http.StatusUnauthorized, nil, `{"message":"Bad credentials"}`)
	resp, err := c.Get(ctx, "/repos/o/r/issues")
	if resp != nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v (class %v); a stop on the last attempt must return the stop", err, ClassifyError(err))
	}
}
