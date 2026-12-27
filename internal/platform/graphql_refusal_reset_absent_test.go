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

// The 403 line and the in-body line of a GraphQL refusal said when the
// refusal ends with the response's reset, and printed the zero time
// (reset=0001-01-01T00:00:00Z) when the response named none: a value the
// forge did not send. They leave the attribute out, as the 429 line does,
// through one helper (refusalResetAttrs).

// graphQLRefusalLineOf sends one GraphQL request that the first key's forge
// answer refuses with status, hdr and body, and returns the one line with
// that message.
func graphQLRefusalLineOf(t *testing.T, message string, status int, hdr map[string]string, body string) map[string]any {
	t.Helper()
	restore := SetGraphQLSleepForTest(func(context.Context, time.Duration) error { return nil })
	defer restore()
	srv := graphqlRefusalServer(t, status, hdr, body)
	var logs logRecords
	kp := NewKeyPool([]string{"dead", "live"}, testLogger())
	c := NewHTTPClient(srv.URL, kp, logs.logger(), AuthGitHub)
	var got map[string]any
	if err := c.GraphQL(context.Background(), "{ hello }", nil, &got); err != nil {
		t.Fatalf("GraphQL: %v", err)
	}
	recs := logs.withMsg(t, message)
	if len(recs) != 1 {
		t.Fatalf("%d lines %q, want one: %v", len(recs), message, recs)
	}
	return recs[0]
}

func TestGraphQLRefusalLinesLeaveOutAResetTheResponseDoesNotName(t *testing.T) {
	const inBody = `{"errors":[{"type":"RATE_LIMITED","message":"API rate limit exceeded"}]}`
	lines := []struct {
		name, message string
		status        int
		body          string
	}{
		{"the 403 line", "graphql rate limit exhausted", http.StatusForbidden, `{}`},
		{"the in-body line", "graphql in-body rate limit — rotating to a fresh key", http.StatusOK, inBody},
	}
	for _, l := range lines {
		for what, reset := range map[string]string{
			"no reset header":           "",
			"a reset that is no number": "soon",
			"a reset of 0":              "0",
			"a reset before the epoch":  "-5",
		} {
			hdr := map[string]string{"X-RateLimit-Resource": "graphql", "X-RateLimit-Remaining": "0"}
			if reset != "" {
				hdr["X-RateLimit-Reset"] = reset
			}
			line := graphQLRefusalLineOf(t, l.message, l.status, hdr, l.body)
			if got, present := line["reset"]; present {
				t.Errorf("%s, %s: it carries reset=%v; want no reset attribute", l.name, what, got)
			}
			if line["key"] == nil || line["token_hash"] == nil || line["url"] == nil {
				t.Errorf("%s, %s: it lost one of its own attributes: %v", l.name, what, line)
			}
		}
		// What must still work: a reset the response names is on the line,
		// as a time.
		reset := time.Now().Add(3 * time.Minute).Unix()
		line := graphQLRefusalLineOf(t, l.message, l.status, map[string]string{
			"X-RateLimit-Resource": "graphql", "X-RateLimit-Remaining": "0",
			"X-RateLimit-Reset": strconv.FormatInt(reset, 10)}, l.body)
		text, _ := line["reset"].(string)
		if at, err := time.Parse(time.RFC3339Nano, text); err != nil || at.Unix() != reset {
			t.Errorf("%s: its reset is %v (%v); want the response's reset, %d", l.name, line["reset"], err, reset)
		}
	}
}
