// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"time"
)

// GitHub spells a primary refusal as a 403 or as a 429, and the GraphQL
// client logs both under one message. The 403 line says when the refusal
// ends (reset); the 429 line did not. It carries the same attribute now, in
// the same form, when the response names a reset, and leaves it out when
// the response names none.

// graphQLRefusalLine sends one GraphQL request that the first key's forge
// answer refuses with status and hdr, and returns the refusal's line.
func graphQLRefusalLine(t *testing.T, status int, hdr map[string]string) map[string]any {
	t.Helper()
	restore := SetGraphQLSleepForTest(func(context.Context, time.Duration) error { return nil })
	defer restore()
	srv := graphqlRefusalServer(t, status, hdr, `{}`)
	var logs logRecords
	kp := NewKeyPool([]string{"dead", "live"}, testLogger())
	c := NewHTTPClient(srv.URL, kp, logs.logger(), AuthGitHub)
	var got map[string]any
	if err := c.GraphQL(context.Background(), "{ hello }", nil, &got); err != nil {
		t.Fatalf("GraphQL: %v", err)
	}
	recs := logs.withMsg(t, "graphql rate limit exhausted")
	if len(recs) != 1 {
		t.Fatalf("%d refusal lines, want one: %v", len(recs), recs)
	}
	return recs[0]
}

func TestGraphQL429RefusalLineSaysWhenTheRefusalEnds(t *testing.T) {
	reset := time.Now().Add(3 * time.Minute).Unix()
	hdr := map[string]string{"X-RateLimit-Resource": "graphql", "X-RateLimit-Remaining": "0", "X-RateLimit-Reset": strconv.FormatInt(reset, 10)}
	forbidden := graphQLRefusalLine(t, http.StatusForbidden, hdr)
	tooMany := graphQLRefusalLine(t, http.StatusTooManyRequests, hdr)

	// The form the 403 line has always had: the reset as a time.
	want, ok := forbidden["reset"].(string)
	if !ok {
		t.Fatalf("the 403 line's reset is %v (%T); want a time", forbidden["reset"], forbidden["reset"])
	}
	at, err := time.Parse(time.RFC3339Nano, want)
	if err != nil || at.Unix() != reset {
		t.Fatalf("the 403 line's reset is %q (%v); want the response's reset, %d", want, err, reset)
	}
	if got := tooMany["reset"]; got != want {
		t.Errorf("the 429 line's reset is %v; want %q, as the 403 line says it", got, want)
	}
	// The 429 line keeps the status the 403 line does not carry.
	if got := tooMany["status"]; got != float64(http.StatusTooManyRequests) {
		t.Errorf("the 429 line's status is %v; want 429", got)
	}
}

// A response that names no reset, or one that is not a time after the epoch,
// puts no reset on the line: the attribute is absent, never a zero time.
func TestGraphQL429RefusalLineLeavesOutAResetTheResponseDoesNotName(t *testing.T) {
	for name, reset := range map[string]string{
		"no reset header":            "",
		"a reset that is no number":  "soon",
		"a reset of 0":               "0",
		"a reset before the epoch":   "-5",
		"a reset that is not whole":  "1893456000.5",
		"a reset with a unit suffix": "60s",
	} {
		hdr := map[string]string{"X-RateLimit-Resource": "graphql", "X-RateLimit-Remaining": "0"}
		if reset != "" {
			hdr["X-RateLimit-Reset"] = reset
		}
		line := graphQLRefusalLine(t, http.StatusTooManyRequests, hdr)
		if got, present := line["reset"]; present {
			t.Errorf("%s: the 429 line carries reset=%v; want no reset attribute", name, got)
		}
		if line["status"] != float64(http.StatusTooManyRequests) || line["key"] == nil || line["token_hash"] == nil || line["url"] == nil {
			t.Errorf("%s: the 429 line lost one of its own attributes: %v", name, line)
		}
	}
}

// GitLab names its reset in another header, and the line reads it too.
func TestGraphQL429RefusalLineReadsGitLabsResetHeader(t *testing.T) {
	restore := SetGraphQLSleepForTest(func(context.Context, time.Duration) error { return nil })
	defer restore()
	reset := time.Now().Add(40 * time.Second).Unix()
	srv := graphqlRefusalServer(t, http.StatusTooManyRequests, map[string]string{
		"RateLimit-Remaining": "0", "RateLimit-Reset": strconv.FormatInt(reset, 10)}, `{}`)
	var logs logRecords
	kp := NewKeyPool([]string{"dead", "live"}, testLogger())
	c := NewHTTPClient(srv.URL, kp, logs.logger(), AuthGitLab)
	var got map[string]any
	if err := c.GraphQL(context.Background(), "{ hello }", nil, &got); err != nil {
		t.Fatalf("GraphQL: %v", err)
	}
	recs := logs.withMsg(t, "graphql rate limit exhausted")
	if len(recs) != 1 {
		t.Fatalf("%d refusal lines, want one: %v", len(recs), recs)
	}
	text, _ := recs[0]["reset"].(string)
	if at, err := time.Parse(time.RFC3339Nano, text); err != nil || at.Unix() != reset {
		t.Errorf("the 429 line's reset is %v (%v); want the response's RateLimit-Reset, %d", recs[0]["reset"], err, reset)
	}
}
