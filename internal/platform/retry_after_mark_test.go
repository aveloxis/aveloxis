// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"bytes"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

func resetRetryAfterMarksForTest() {
	retryAfterMu.Lock()
	retryAfterMax = map[string]time.Duration{}
	retryAfterMu.Unlock()
}

// A forge's Retry-After is obeyed in full: the key rests and the caller
// waits for as long as it says, with no bound (operator, 2026-12-16:
// bounding either makes collection inconsistent). What was missing is that
// an abnormal value was invisible, one INFO line among thousands. The
// largest wait seen from a host is a high-water mark: the first is the
// baseline (INFO), and each LARGER one is a WARN, so no threshold is chosen.
func TestRetryAfterHighWaterMark(t *testing.T) {
	resetRetryAfterMarksForTest()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	lines := func() (info, warn int) {
		return strings.Count(buf.String(), "level=INFO"), strings.Count(buf.String(), "level=WARN")
	}

	NoteRetryAfter(logger, "https://api.github.com/repos/o/r/issues", "k1", time.Minute)
	if i, w := lines(); i != 1 || w != 0 {
		t.Fatalf("the first wait is the baseline: %d INFO, %d WARN\n%s", i, w, buf.String())
	}
	NoteRetryAfter(logger, "https://api.github.com/search/users?q=x", "k2", time.Minute)
	NoteRetryAfter(logger, "https://api.github.com/graphql", "k2", 30*time.Second)
	if i, w := lines(); i != 1 || w != 0 {
		t.Fatalf("an equal or smaller wait from the same host logged: %d INFO, %d WARN\n%s", i, w, buf.String())
	}
	NoteRetryAfter(logger, "https://api.github.com/graphql", "k3", 6*time.Hour)
	if i, w := lines(); i != 1 || w != 1 {
		t.Fatalf("a larger wait must WARN once: %d INFO, %d WARN\n%s", i, w, buf.String())
	}
	if out := buf.String(); !strings.Contains(out, "wait=6h0m0s") || !strings.Contains(out, "previous_max=1m0s") || !strings.Contains(out, "host=api.github.com") {
		t.Errorf("the WARN lacks the wait, the previous maximum or the host:\n%s", out)
	}
	// Another host has its own mark.
	NoteRetryAfter(logger, "https://gitlab.example/api/v4/projects", "k9", 2*time.Minute)
	if i, w := lines(); i != 2 || w != 1 {
		t.Errorf("a second host's first wait is its own baseline: %d INFO, %d WARN", i, w)
	}
}

// Only a wait the HOST asked for is a mark. With no Retry-After header, or
// one this client does not read (the HTTP-date form), the caller waits the
// 60-second default, which is this client's number, not the host's (review
// round 1, B-6).
func TestOnlyAWaitTheHostAskedForIsNoted(t *testing.T) {
	resetRetryAfterMarksForTest()
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	c := NewHTTPClient("https://api.example", NewKeyPool([]string{"t"}, logger), logger, AuthGitHub)
	key := &APIKey{Token: "t"}
	for _, value := range []string{"0", "-5"} { // a number that is no wait (round 2, C-9)
		resp := &http.Response{Header: http.Header{"Retry-After": []string{value}}}
		c.notedRetryAfter(resp, "https://api.example/x", key)
	}
	for _, value := range []string{"", "Wed, 21 Oct 2026 07:28:00 GMT"} {
		resp := &http.Response{Header: http.Header{}}
		if value != "" {
			resp.Header.Set("Retry-After", value)
		}
		if wait := c.notedRetryAfter(resp, "https://api.example/x", key); wait != time.Minute {
			t.Errorf("Retry-After %q: wait %v, want the 60 s default", value, wait)
		}
	}
	if strings.Contains(buf.String(), "high-water mark") {
		t.Fatalf("the client's own default was logged as a wait the host asked for:\n%s", buf.String())
	}
	resp := &http.Response{Header: http.Header{"Retry-After": []string{"120"}}}
	if wait := c.notedRetryAfter(resp, "https://api.example/x", key); wait != 2*time.Minute {
		t.Errorf("Retry-After 120: wait %v", wait)
	}
	if !strings.Contains(buf.String(), "high-water mark") || !strings.Contains(buf.String(), "wait=2m0s") {
		t.Errorf("a wait the host asked for was not noted:\n%s", buf.String())
	}
	// A URL that does not parse is not logged as a host.
	buf.Reset()
	NoteRetryAfter(logger, "https://user:secret@%zz/x", "k", time.Hour)
	if strings.Contains(buf.String(), "secret") {
		t.Errorf("an unparsed URL was logged raw:\n%s", buf.String())
	}
}

// Wiring: each place a caller WAITS out a Retry-After notes it.
func TestEveryRetryAfterWaitIsNoted(t *testing.T) {
	code := srctest.StripGoComments(srctest.PackageSource(t, "internal/platform", 20))
	if n := strings.Count(code, "wait := c.notedRetryAfter(resp, "); n != 4 {
		t.Errorf("%d noted Retry-After waits, the reviewed count is 4 (REST and GraphQL, the 403 and the 429 of each)", n)
	}
	if strings.Contains(code, "wait := parseRetryAfter(resp)") {
		// notedRetryAfter's own body is the one place this stands.
		if strings.Count(code, "wait := parseRetryAfter(resp)") != 1 {
			t.Error("a Retry-After wait is taken without being noted")
		}
	}
}
