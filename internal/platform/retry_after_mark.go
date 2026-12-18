// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"
)

// Retry-After high-water marks (0.29.334; operator decision 2026-12-16). A
// forge's Retry-After is obeyed in full: the key rests and the caller waits
// for as long as it says, and neither is bounded, because bounding them
// makes collection inconsistent for no gain. So an abnormal value (hours,
// from a proxy or a misconfigured server) parks a key and a worker for that
// long, and before this it was one INFO line among thousands. The largest
// wait seen from each host since the process started is kept, as the
// response sizes are (NoteResponseSize): observation only.
var (
	retryAfterMu  sync.Mutex
	retryAfterMax = map[string]time.Duration{}
)

// NoteRetryAfter records a wait a forge asked for. The first from a host is
// that host's baseline and logs at INFO; each LARGER one logs a WARN with
// the previous maximum. No threshold is chosen. For scale: on a production
// instance of about 186,000 repositories that had been collecting for about
// eight months, 48.7 hours of logs across 61,828 collection jobs (2026-12-14
// to 16) held 4,334 waits of one minute and 3 of five, and nothing longer,
// which is one INFO and one WARN. An equal or smaller wait logs nothing.
func NoteRetryAfter(logger *slog.Logger, rawURL, keyRef string, wait time.Duration) {
	// A URL that does not parse is not logged: it may carry credentials.
	host, shown := "(unparsed URL)", ""
	if u, err := url.Parse(rawURL); err == nil && u.Host != "" {
		host, shown = u.Host, rawURL
	}
	retryAfterMu.Lock()
	prev, seen := retryAfterMax[host]
	if seen && wait <= prev {
		retryAfterMu.Unlock()
		return
	}
	retryAfterMax[host] = wait
	retryAfterMu.Unlock()
	if logger == nil {
		logger = slog.Default()
	}
	if !seen {
		logger.Info("Retry-After high-water mark: the first wait this host asked for", "host", host, "wait", wait, "key", keyRef, "url", RedactURLUserinfo(shown))
		return
	}
	logger.Warn("Retry-After high-water mark: this host asked for a longer wait than any before it in this process; the key rests and the caller waits for all of it (nothing is bounded)",
		"host", host, "wait", wait, "previous_max", prev, "key", keyRef, "url", RedactURLUserinfo(shown))
}

// notedRetryAfter is parseRetryAfter for a caller about to WAIT it out: the
// same value, noted first when the HOST gave it. With no header, or one
// parseRetryAfter does not read (the HTTP-date form), the wait is this
// client's 60-second default and is no mark of the host's.
func (c *HTTPClient) notedRetryAfter(resp *http.Response, rawURL string, key *APIKey) time.Duration {
	wait := parseRetryAfter(resp)
	if _, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && wait > 0 { // 0 or a negative number is no wait
		NoteRetryAfter(c.logger, rawURL, key.Ref(), wait)
	}
	return wait
}

// refusalLimiterAttrs are the log attributes that say WHICH limiter refused
// a request and what it had counted (0.29.338), in either forge's header
// spelling; an absent header is an empty value. GitLab names its limiter
// (RateLimit-Name) and its count (RateLimit-Observed), so a refusal by the
// hourly limit or by one endpoint's own limit can be told from the
// per-minute one. retry_after is the header as sent: `wait` on the same
// line is the client's reading of it.
func refusalLimiterAttrs(resp *http.Response) []any {
	// A header is the host's text: bounded, so a misbehaving one cannot put
	// a page on every refusal's line.
	h := func(v string) string { return TruncateForLog([]byte(v), refusalHeaderLogMax) }
	return []any{
		"limiter", h(firstHeader(resp, "RateLimit-Name", "X-RateLimit-Resource")),
		"limit", h(firstHeader(resp, "X-RateLimit-Limit", "RateLimit-Limit")),
		"remaining", h(firstHeader(resp, "X-RateLimit-Remaining", "RateLimit-Remaining")),
		"observed", h(firstHeader(resp, "RateLimit-Observed", "X-RateLimit-Used")),
		"reset", h(firstHeader(resp, "X-RateLimit-Reset", "RateLimit-Reset")),
		"retry_after", h(resp.Header.Get("Retry-After")),
	}
}

// refusalHeaderLogMax bounds one rate-limit header value on a log line.
// The longest real one is a limiter's name (gitlab.com's is 32 bytes); 80
// leaves room for a longer name and keeps six of them on a line.
const refusalHeaderLogMax = 80
