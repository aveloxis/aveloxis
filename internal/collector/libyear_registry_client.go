// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// libyear_registry_client.go — v0.29.56. The shared request path, pacing,
// answer cache and keyed GitHub lookups behind the libyear resolvers.
//
// Measured in two hours of the 2026-09-17 production log and in production
// the same day:
//   - crates.io answered 429 on 40 lines (3,153 deps). Its data-access
//     policy allows at most 1 request per second, and 70 workers resolved
//     with no shared pacing; a 429 failed the dependency at once.
//   - Go module licenses and SwiftPM releases were fetched from
//     api.github.com anonymously (60 requests an hour per IP): 99.5% of
//     821,230 Go libyear rows written in 7 days had no license, and the
//     license lookup failed without a log line.
//   - 168,510 libyear rows in 24 hours came from 34,434 distinct
//     (name, version) pairs, so about 80% of registry requests were
//     repeats of an answer already fetched that day.

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// registryRetryBudget bounds the total time one registry request may
// spend waiting out 429/503 answers. It is the per-request timeout
// (registryHTTPClient.Timeout): a lookup may wait out a throttled
// registry about as long as it may wait on one slow response. A
// Retry-After past what is left of the budget fails the lookup (a failure
// without an answer, so it is never cached and the dependency is retried
// on the repo's next analysis).
//
// It does NOT bound the per-host PACING wait, which is separate and comes
// first: see paceRegistryHost.
var registryRetryBudget = registryHTTPClient.Timeout

// registryMinRetryStep is the smallest wait a retry may be charged, which
// bounds the number of retries at registryRetryBudget / this. One second:
// the pace the strictest registry policy we honour asks for (crates.io's
// one request per second), so a retry never re-requests faster than the
// most restrictive registry allows.
const registryMinRetryStep = time.Second

// registrySleep is the ctx-aware wait used for pacing and Retry-After.
// Package-level seam so tests assert the waits without spending them.
var registrySleep = func(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// registryHostIntervals holds the minimum spacing between requests to a
// registry host that publishes a request-rate limit. Shared by every
// worker in the process.
//   - crates.io: "A maximum of 1 request per second" for its API
//     (crates.io data-access policy, svelte/src/routes/data-access in
//     rust-lang/crates.io, read 2026-09-17).
var (
	registryPaceMu        sync.Mutex
	registryHostIntervals = map[string]time.Duration{
		"crates.io": time.Second,
		// EUVD publishes no rate; its capacity for automated use is
		// reported as limited. One request a second walks its exploited
		// list (19 pages on 2026-11-28) in under half a minute.
		"euvdservices.enisa.europa.eu": time.Second,
	}
	registryNextSlot    = map[string]time.Time{}
	registryPaceLastLog = map[string]time.Time{}
)

// paceRegistryHost reserves the host's next request slot and waits for
// it. Reservation under the lock makes the spacing hold across workers.
//
// The wait is OUTSIDE registryRetryBudget and is not capped: honouring a
// registry's published rate is the point, and failing instead would just
// discard the dependency. It is bounded in practice by how many callers
// are queued — each holds at most one reservation, so the worst wait is
// (concurrent callers × interval), e.g. 70 workers × 1 s for crates.io.
// A wait longer than one request's whole timeout is reported (throttled
// per host) so a queue this deep is visible rather than looking like a
// hang.
func paceRegistryHost(ctx context.Context, host string, logger *slog.Logger) error {
	registryPaceMu.Lock()
	interval := registryHostIntervals[host]
	if interval <= 0 {
		registryPaceMu.Unlock()
		return nil
	}
	now := time.Now()
	slot := registryNextSlot[host]
	if slot.Before(now) {
		slot = now
	}
	registryNextSlot[host] = slot.Add(interval)
	wait := slot.Sub(now)
	report := wait > registryHTTPClient.Timeout && now.Sub(registryPaceLastLog[host]) >= registryPaceLogEvery
	if report {
		registryPaceLastLog[host] = now
	}
	registryPaceMu.Unlock()
	if report && logger != nil {
		logger.Info("registry pacing queue is deep — lookups are waiting for their turn",
			"host", host, "wait", wait.Round(time.Second).String(), "interval", interval.String())
	}
	return registrySleep(ctx, wait)
}

// registryPaceLogEvery throttles the deep-queue report to once per host
// per minute: it describes a condition that lasts as long as the queue,
// not an event.
const registryPaceLogEvery = time.Minute

// ctxKeyRegistryLogger carries the collection's logger to the registry
// layer. The resolvers are package functions with a fixed signature
// (shared with the behavioral-test table), so there is no receiver to hang
// a logger on, and slog.Default() is NOT the process logger here: nothing
// calls slog.SetDefault, so it would write unformatted lines that ignore
// `log_level`. scanLibyear seeds it; anything else falls back to the
// default logger rather than dropping the line.
type ctxKeyRegistryLogger struct{}

// withRegistryLogger returns a context carrying the logger the registry
// layer reports through.
func withRegistryLogger(ctx context.Context, logger *slog.Logger) context.Context {
	if logger == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKeyRegistryLogger{}, logger)
}

// registryLoggerFrom reads that logger, falling back to the default.
func registryLoggerFrom(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(ctxKeyRegistryLogger{}).(*slog.Logger); ok && l != nil {
		return l
	}
	return slog.Default()
}

// errRegistryNotFound is what a *registryStatusError for 404/410 unwraps
// to: the registry answered that the package or version does not exist.
var errRegistryNotFound = errors.New("registry: not found")

// errRegistryCannotBeAsked is the other answer that is not a failure: the
// registry cannot be asked about this dependency at all. The coordinate is
// invalid (a Maven name with no group, a Go module path the proxy protocol
// cannot encode), or the host is one the resolver does not support. Asking
// again changes nothing, so, like a definitive miss, it is cached. It is NOT
// a miss: nothing was asked, and "the package does not exist" was not said.
var errRegistryCannotBeAsked = errors.New("registry: cannot be asked")

// registryStatusError is a non-2xx registry answer. Its text keeps the
// `registry URL: HTTP n` form the libyear WARN has always carried.
type registryStatusError struct {
	url    string
	status int
}

// Error names the URL asked with its userinfo blanked. No URL asked today
// carries any (a configured repository is validated, and a declared one
// with credentials is not fetched); this is the one place every non-2xx
// answer is put into words, so it is where the guard belongs.
func (e *registryStatusError) Error() string {
	return fmt.Sprintf("registry %s: HTTP %d", platform.RedactURLUserinfo(e.url), e.status)
}

func (e *registryStatusError) Unwrap() error {
	if e.status == http.StatusNotFound || e.status == http.StatusGone {
		return errRegistryNotFound
	}
	return nil
}

// isDefinitiveRegistryMiss reports whether err is the registry's answer
// that the thing does not exist (safe to cache), as opposed to a failure
// that says nothing (rate limit, 5xx, timeout, decode error — never
// cached, SR-5). GitHub-sourced lookups use the platform's definitive
// answers.
func isDefinitiveRegistryMiss(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, errRegistryNotFound) || platform.IsDefinitiveAnswer(err)
}

// registryAnsweredNotFound reports whether err is a registry's answer that
// the package or version is not there: a 404 or 410, or a resolver's own
// errRegistryNotFound (for Maven, from every configured repository asked:
// resolveMavenLibyear; for npm, also its document for an unpublished
// package). The libyear loop counts such a dependency on an INFO line, as
// an answer, and every other error on the failures WARN (0.30.4). It is
// also what the loop compares with the stored inventory: when no lookup of
// an ecosystem found a package and such a dependency had a registry's
// answer stored, one WARN is raised (registriesThatStoppedAnswering).
// Deliberately narrower than isDefinitiveRegistryMiss: a forge's definitive
// answer (platform.IsDefinitiveAnswer, SwiftPM's path) covers more than a
// 404, and keeps the WARN it always had.
func registryAnsweredNotFound(err error) bool {
	return errors.Is(err, errRegistryNotFound)
}

// registryAnswerNamesNoVersion is the error of a registry's 200 answer that
// names no version of the package: no latest version and no version list.
// Such a body is an error document served with a 200, a changed response
// shape or a proxy's placeholder as easily as an empty package, and an
// unexpected shape is not a "no" (SR-5; Packagist, Hex, Hackage, CRAN and
// Maven have treated theirs so since 0.29.156). It is deliberately NOT
// typed as "the package does not exist": it is a failure without an answer,
// never cached, counted on the failures WARN, and its row is stored
// lookup_failed and asked about again at the next analysis.
//
// The one spelling for the resolvers that had built a row from such a body
// (npm, PyPI, the Go proxy, crates.io, RubyGems, NuGet, pub.dev).
func registryAnswerNamesNoVersion(registry, name string) error {
	return fmt.Errorf("%s answered for %s with a body that names no version", registry, name)
}

// isCacheableRegistryAnswer reports whether err is an answer, and so safe to
// cache: the package does not exist, or it cannot be asked about. Every other
// error is a failure that says nothing and is never cached (SR-5).
func isCacheableRegistryAnswer(err error) bool {
	return isDefinitiveRegistryMiss(err) || errors.Is(err, errRegistryCannotBeAsked)
}

// doRegistryRequest sends one registry request through the shared path:
// identifying User-Agent, host pacing, and 429/503 retries within
// registryRetryBudget. It returns the response only for a 2xx status; the
// caller closes the body.
func doRegistryRequest(ctx context.Context, method, rawURL string, headers ...string) (*http.Response, error) {
	return doRegistryRequestBody(ctx, method, rawURL, nil, headers...)
}

// doRegistryRequestBody is doRegistryRequest with a request body (nil for
// none), sent again on each retry.
func doRegistryRequestBody(ctx context.Context, method, rawURL string, body []byte, headers ...string) (*http.Response, error) {
	logger := registryLoggerFrom(ctx)
	host := ""
	if u, err := url.Parse(rawURL); err == nil {
		host = u.Host
	}
	breaker := registryBreakerFor(host)
	var waited time.Duration
	for attempt := 0; ; attempt++ {
		// A host that keeps failing is rested (0.29.179): not asked, and
		// not paced for, until its rest ends.
		if breaker.IsOpen() {
			return nil, registryHostResting(host)
		}
		if err := paceRegistryHost(ctx, host, logger); err != nil {
			return nil, err
		}
		// Through a proxy the dial is the proxy's, so the rule cannot be
		// applied to the connection: the target is judged by name here.
		if len(proxyHosts) > 0 {
			if err := registryPolicyFor(ctx).RefuseHost(ctx, host); err != nil {
				return nil, err
			}
		}
		var reqBody io.Reader
		if body != nil {
			reqBody = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, rawURL, reqBody)
		if err != nil {
			// net/url's error quotes the address as written, credentials
			// included: it is named as a request that got no answer is.
			return nil, requestErrorNamingAsked("registry request", rawURL, err)
		}
		// crates.io REJECTS anonymous default User-Agents with HTTP 403
		// (its policy wants an identifying UA with a contact URL), which
		// silently zeroed every cargo libyear row until v0.27.19.
		req.Header.Set("User-Agent", "aveloxis/"+db.ToolVersion+" (+https://github.com/aveloxis/aveloxis)")
		for _, h := range headers {
			if k, v, ok := strings.Cut(h, ": "); ok {
				req.Header.Set(k, v)
			}
		}
		resp, err := registryClientFor(ctx).Do(req)
		if err != nil {
			if isRegistryHostFailure(ctx, err) {
				breaker.RecordTransientFailure()
			}
			// A refused redirect is reported by its reason and the URL
			// that was ASKED for: net/http's own error names the target,
			// which can carry credentials.
			return nil, requestErrorNamingAsked("registry request", rawURL, err)
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			breaker.RecordSuccess()
			return resp, nil
		}
		_ = resp.Body.Close()
		statusErr := &registryStatusError{url: rawURL, status: resp.StatusCode}
		if isRegistryHostFailure(ctx, statusErr) && resp.StatusCode != http.StatusServiceUnavailable {
			breaker.RecordTransientFailure()
		} else if resp.StatusCode < 500 {
			breaker.RecordSuccess() // the host answered
		}
		if resp.StatusCode != http.StatusTooManyRequests && resp.StatusCode != http.StatusServiceUnavailable {
			return nil, statusErr
		}
		wait, ok := registryRetryAfter(resp.Header.Get("Retry-After"), attempt)
		if !ok {
			return nil, statusErr
		}
		// Floor the wait at one step. `Retry-After: 0` is legal, and an
		// HTTP-date header can already be in the past by the time it is
		// parsed (clock skew, round trip) — both ask for a zero wait, which
		// would neither pace the retry nor advance the budget: the loop
		// re-requested at full speed forever (300,376 requests in 10 seconds
		// in the test that found this), holding a collection worker until
		// `stop serve`.
		wait = max(wait, registryMinRetryStep)
		// Compare against what is LEFT, never `waited + wait`: a Retry-After
		// date centuries out saturates time.Until at the maximum Duration,
		// and the sum overflows int64 and goes negative — it passed a
		// "> budget" check and the loop slept ~292 years, holding the worker
		// until `stop serve`. Here `registryRetryBudget` and `waited` are
		// both non-negative with waited ≤ budget (this check is what keeps
		// it so), and neither is a value the registry chose, so the
		// subtraction cannot overflow however large `wait` is.
		if wait > registryRetryBudget-waited {
			return nil, statusErr
		}
		if err := registrySleep(ctx, wait); err != nil {
			return nil, err
		}
		waited += wait
	}
}

// requestErrorNamingAsked is the error of an outbound request that got no
// answer, named by the URL that was ASKED for (its credentials removed).
//
// net/http's own error (*url.Error) names the URL of the hop that failed.
// After a redirect that is the target, which a download host signs in its
// query string, so its text must never reach a log or a caller: a boundary
// refusal is reported by its reason, and any other failure by its cause
// (review round 1: only refusals were rewritten, and a refused connection
// or a timeout on a redirect hop carried the target's query string). The
// cause stays reachable with errors.Is and errors.As. An error that names
// no URL is passed on as it is.
func requestErrorNamingAsked(what, asked string, err error) error {
	if err == nil {
		return nil
	}
	if refusal := redirectRefusal(err); refusal != nil {
		return fmt.Errorf("%s %s: %w", what, platform.RedactURLUserinfo(asked), refusal)
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		cause := ue.Err
		// net/http writes a Location header it could not parse INTO the
		// cause's text (review round 2), so the cause can name the target
		// too. Only a cause of a kind known not to quote an address keeps
		// its text; any other keeps its identity for errors.Is and
		// errors.As, and is named by its type.
		if cause != nil && !causeTextIsSafe(cause) {
			cause = withheldCause{cause}
		}
		return fmt.Errorf("%s %s: %w", what, platform.RedactURLUserinfo(asked), cause)
	}
	return err
}

// causeTextIsSafe reports whether a request's cause is of a kind whose
// text does not quote a URL: a context end, a network operation (it names
// a dialled host and port, never a path or query), a timeout, a
// certificate failure, or a body that ended early. It is decided by type,
// never by the text. Its limit: errors.Is and errors.As look through any
// wrapper, so a recognised error inside a wrapper that carries text of its
// own passes. Neither net/http nor this package builds one.
func causeTextIsSafe(cause error) bool {
	// A *url.Error anywhere in the cause prints its own URL, and it is a
	// net.Error, so it would pass below (review round 3).
	var nested *url.Error
	if errors.As(cause, &nested) {
		return false
	}
	if errors.Is(cause, context.Canceled) || errors.Is(cause, context.DeadlineExceeded) ||
		errors.Is(cause, io.EOF) || errors.Is(cause, io.ErrUnexpectedEOF) {
		return true
	}
	// A *net.OpError prints what it wraps, so it is safe only when what
	// it wraps is.
	var op *net.OpError
	if errors.As(cause, &op) {
		var sys syscall.Errno
		var dns *net.DNSError
		return op.Err == nil || errors.As(op.Err, &sys) || errors.As(op.Err, &dns) || isTimeout(op.Err) ||
			errors.Is(op.Err, context.Canceled) || errors.Is(op.Err, context.DeadlineExceeded) || errors.Is(op.Err, io.EOF)
	}
	var cert *tls.CertificateVerificationError
	return isTimeout(cause) || errors.As(cause, &cert)
}

// isTimeout reports a net.Error that timed out.
func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// withheldCause is a request's cause of a kind whose text may quote an
// address. It prints its type and unwraps to the cause.
type withheldCause struct{ cause error }

func (w withheldCause) Error() string {
	// A network operation names itself: its Op and Net are Go's own words
	// ("remote error" for a TLS alert, "proxyconnect" for a proxy that
	// refused), never the peer's, and they are most of what an operator
	// needs (review round 4: a registry that dropped a TLS version, or a
	// proxy answering 407, left a line with no reason in it).
	var op *net.OpError
	if errors.As(w.cause, &op) {
		on := ""
		if op.Net != "" { // empty for an OpError the TLS layer builds
			on = fmt.Sprintf(" on %q", op.Net)
		}
		return fmt.Sprintf("the request failed in %q%s with a %T (its text is withheld: it can name another address)", op.Op, on, op.Err)
	}
	return fmt.Sprintf("the request failed with a %T (its text is withheld: it can name another address)", w.cause)
}

func (w withheldCause) Unwrap() error { return w.cause }

// redirectRefusal returns the reason a request was refused by the boundary
// (the address rule or the redirect rule), or nil when err is not such a
// refusal. A caller reports that reason with the URL it ASKED for:
// net/http's own error text names the redirect target, which can carry
// credentials.
func redirectRefusal(err error) error {
	for _, refusal := range []error{platform.ErrLinkLocalAddress, platform.ErrPrivateAddress,
		platform.ErrRedirectTargetUserinfo, errRegistryRedirectScheme, errRegistryRedirectDistrusted, errTooManyRedirects} {
		if errors.Is(err, refusal) {
			return refusal
		}
	}
	return nil
}

// registryRetryAfter reads a Retry-After header (delta-seconds or an HTTP
// date). Without one it doubles from one second per attempt, which the
// budget cuts off.
func registryRetryAfter(v string, attempt int) (time.Duration, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return time.Second << attempt, true
	}
	if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
		// Refuse before multiplying: `time.Duration(secs) * time.Second`
		// wraps int64 past ~9.2e9 seconds, and a wrapped value would be
		// floored to one second — silently ignoring a registry that asked
		// for an enormous back-off, while one second smaller correctly
		// gives up. Anything past the budget fails the lookup anyway.
		if secs > int(registryRetryBudget/time.Second) {
			return 0, false
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(v); err == nil {
		return max(time.Until(t), 0), true
	}
	return 0, false
}

// fetchRegistryLastModified sends a HEAD request and returns the
// response's Last-Modified as RFC 3339 ("" when the header is absent).
// Maven Central carries a file's publication time only in this header.
func fetchRegistryLastModified(ctx context.Context, rawURL string) (string, error) {
	resp, err := doRegistryRequest(ctx, http.MethodHead, rawURL)
	if err != nil {
		return "", err
	}
	_ = resp.Body.Close()
	lm := resp.Header.Get("Last-Modified")
	if lm == "" {
		return "", nil
	}
	t, err := http.ParseTime(lm)
	if err != nil {
		return "", fmt.Errorf("registry %s: unparseable Last-Modified %q: %w", platform.RedactURLUserinfo(rawURL), lm, err)
	}
	return t.UTC().Format(time.RFC3339), nil
}

// registryCacheTTL is how long a registry answer is reused. One day: the
// 80% repeat rate above was measured over a 24-hour window, and a package
// released today reaches libyear by the next day's scans, well inside
// the fleet's recollection interval (days_until_recollect, 12 days on
// a production fleet). Memory is bounded by the TTL: entries ≈ distinct lookups
// per day (34,434 successful pairs measured), each a few hundred bytes.
const registryCacheTTL = 24 * time.Hour

// ttlCache is a process-wide map of answers with an expiry. It stores a
// value or a definitive error; callers decide what is safe to cache.
type ttlCache[V any] struct {
	mu        sync.Mutex
	ttl       time.Duration
	now       func() time.Time
	entries   map[string]ttlEntry[V]
	lastSweep time.Time
	// inflight coalesces concurrent misses for the same key (v0.29.57).
	// Analysis workers start together and share dependencies, so without
	// it the same crate is resolved once per worker — and on a host paced
	// to one request per second each duplicate reserves another second.
	inflight map[string]*inflightCall[V]
}

// inflightCall is one resolution other callers for the same key wait on.
type inflightCall[V any] struct {
	done chan struct{}
	val  V
	err  error
}

type ttlEntry[V any] struct {
	val     V
	err     error
	expires time.Time
}

func newTTLCache[V any](ttl time.Duration) *ttlCache[V] {
	return &ttlCache[V]{ttl: ttl, now: time.Now, entries: map[string]ttlEntry[V]{},
		inflight: map[string]*inflightCall[V]{}}
}

// lease returns either a cached answer, or a call to wait on, or a call THIS
// caller owns and must complete with finish. Exactly one of the three.
func (c *ttlCache[V]) lease(key string) (val V, hit bool, wait, own *inflightCall[V], err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok && c.now().Before(e.expires) {
		return e.val, true, nil, nil, e.err
	}
	if call, ok := c.inflight[key]; ok {
		var zero V
		return zero, false, call, nil, nil
	}
	call := &inflightCall[V]{done: make(chan struct{})}
	c.inflight[key] = call
	var zero V
	return zero, false, nil, call, nil
}

// errWaitedLookupPanicked is what a caller that waited on another caller's
// lookup of the same key is handed when that lookup panicked. The panic
// itself goes to the caller that ran the lookup; a waiter learned nothing
// about the key, and must not be handed the zero answer, which reads as an
// answer (no row and no error from the libyear cache; from the licence
// cache an empty licence, which means "the repository has none"). It is a
// failure without an answer: never cached, and asked again.
var errWaitedLookupPanicked = errors.New("the lookup this one waited for panicked in the analysis that ran it, so nothing was learned")

// finish publishes an owned call's result to the waiters and clears it.
// Storing the answer in the cache stays the caller's decision (only
// answers are cached), so finish never writes an entry itself.
func (c *ttlCache[V]) finish(key string, call *inflightCall[V], val V, err error) {
	call.val, call.err = val, err
	c.mu.Lock()
	delete(c.inflight, key)
	c.mu.Unlock()
	close(call.done)
}

// put stores an answer and sweeps expired entries at most once per TTL,
// so an entry lives at most two TTLs.
func (c *ttlCache[V]) put(key string, val V, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if now.Sub(c.lastSweep) >= c.ttl {
		for k, e := range c.entries {
			if !now.Before(e.expires) {
				delete(c.entries, k)
			}
		}
		c.lastSweep = now
	}
	c.entries[key] = ttlEntry[V]{val: val, err: err, expires: now.Add(c.ttl)}
}

// libyearRowCache and githubLicenseCache are shared by every analysis in
// the process (a collector is built per repo).
var (
	libyearRowCache    = newTTLCache[*model.LibyearRow](registryCacheTTL)
	githubLicenseCache = newTTLCache[string](registryCacheTTL)
)

// libyearCacheKey identifies one registry answer. SwiftPM resolves from
// the requirement's repository URL, not the package label, so its URL is
// part of the key.
func libyearCacheKey(dep model.LibyearDep) string {
	key := dep.Manager + "\x00" + dep.Name + "\x00" + dep.Version
	if dep.Manager == "swiftpm" {
		key += "\x00" + dep.Requirement
	}
	return key
}

// resolveLibyearCached answers dep from the cache or the resolver. A hit
// is a copy carrying this dependency's own requirement text, scope and
// manifest path.
// Only answers are cached: a resolved row, a definitive miss, or "cannot be
// asked" (isCacheableRegistryAnswer).
func resolveLibyearCached(ctx context.Context, cache *ttlCache[*model.LibyearRow], dep model.LibyearDep,
	resolve func(context.Context, model.LibyearDep) (*model.LibyearRow, error)) (*model.LibyearRow, error) {
	key := libyearCacheKey(dep)
	if dep.Manager == "maven" {
		// v0.29.186: a Maven answer is only as good as the repositories
		// that could give it. The effective list is part of the key, so an
		// answer cached before a host was distrusted (or restored) is a
		// miss afterwards, with no host recorded on the entry.
		key += "\x00" + strings.Join(usableMavenRepositories(ctx), "\x00")
	}
	// mine returns the answer shaped for THIS dependency: the row is always
	// copied, because a cached or coalesced answer was built for some other
	// caller's requirement text and scope.
	mine := func(shared *model.LibyearRow, err error) (*model.LibyearRow, error) {
		if err != nil {
			return nil, err
		}
		if shared == nil {
			return nil, nil
		}
		row := *shared
		row.Requirement = dep.Requirement
		row.Type = dep.Type
		row.ManifestPath = dep.ManifestPath
		// Every per-dependency field is copied (0.29.177): a cached answer
		// was built for another repository's dependency, whose version may
		// have come from a lockfile when this one's did not.
		row.VersionSource = dep.VersionSource
		row.VersionReason = dep.VersionReason
		row.VersionHosts = dep.VersionHosts
		return &row, nil
	}

	cached, hit, wait, own, cerr := cache.lease(key)
	switch {
	case hit:
		return mine(cached, cerr)
	case wait != nil:
		// Another caller is already resolving this key. Waiting costs
		// nothing; resolving again costs a paced host another slot.
		select {
		case <-wait.done:
			return mine(wait.val, wait.err)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	// DEFERRED, so a panicking resolver cannot strand the key (v0.29.57).
	// Collection jobs run under `defer safego.Recover`: a panic is
	// deliberately survivable and costs one job — but an in-flight entry
	// cleared only on the success path would leave an unclosed channel
	// behind, and every later caller for that dependency would block on it,
	// holding a worker slot until `stop serve`. The panic still propagates
	// to this caller's own recover. The callers that waited are released
	// with errWaitedLookupPanicked: a failed lookup, counted and sampled
	// as one. They do not resolve again themselves; the dependency is
	// asked about at the next analysis.
	var (
		row      *model.LibyearRow
		err      error
		returned bool
	)
	defer func() {
		if !returned {
			cache.finish(key, own, nil, errWaitedLookupPanicked)
			return
		}
		cache.finish(key, own, row, err)
	}()

	row, err = resolve(ctx, dep)
	returned = true
	if row == nil && err == nil {
		// No resolver returns this. One that did said nothing, and nothing
		// is an error for this caller and for every caller that waited: a
		// lookup with no row and no error must never read as an answer.
		err = errLibyearNoRowNoError
	}
	switch {
	case err == nil && row != nil:
		stored := *row
		cache.put(key, &stored, nil)
	case err != nil && isCacheableRegistryAnswer(err):
		cache.put(key, nil, err)
	}
	return mine(row, err)
}

// githubAPIGetter is the key-pooled GitHub REST client analysis uses
// (*platform.HTTPClient on https://api.github.com). Every request leases
// a key from the shared pool (SR-20); nothing reaches api.github.com
// anonymously.
type githubAPIGetter interface {
	GetJSON(ctx context.Context, path string, dest any) error
}

// errNoGitHubClient: analysis has no keyed GitHub client (no GitHub keys),
// so a GitHub-hosted lookup cannot run. Reported, never read as "none".
var errNoGitHubClient = errors.New("no GitHub API client (no GitHub keys loaded)")

// githubModuleLicense returns the SPDX license of the GitHub repository
// hosting a Go module. Non-GitHub modules have no lookup (""). A 404 or
// another definitive answer means the repository has no detectable
// license (""), cached per owner/repo. A failure without an answer is
// returned as an error for the caller to count and log.
func githubModuleLicense(ctx context.Context, gh githubAPIGetter, cache *ttlCache[string], modulePath string) (string, error) {
	if !strings.HasPrefix(modulePath, "github.com/") {
		return "", nil
	}
	parts := strings.SplitN(strings.TrimPrefix(modulePath, "github.com/"), "/", 3)
	if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
		return "", nil
	}
	owner, repo := parts[0], parts[1]
	key := strings.ToLower(owner + "/" + repo)
	// Coalesced like the libyear cache (v0.29.57): this is the same
	// ttlCache, and analysis workers starting together hit the same module
	// repeatedly — v0.29.56 measured 86,304 Go rows across 3,863 distinct
	// module names. Every duplicate spends a lease from the one shared
	// key-pool budget (SR-20). Sweeping the sibling was missed when the
	// libyear cache was fixed, which is the drift SR-17 names.
	cached, hit, wait, own, _ := cache.lease(key)
	switch {
	case hit:
		return cached, nil
	case wait != nil:
		select {
		case <-wait.done:
			return wait.val, wait.err
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	var (
		lic      string
		licErr   error
		returned bool
	)
	// Deferred so a panic cannot strand the key and wedge every later
	// caller for this module (the libyear cache learned this the same day).
	// The callers that waited on a lookup that panicked get
	// errWaitedLookupPanicked, which the libyear loop counts on its licence
	// WARN. Here the zero answer cannot be told from a real one by its
	// value (an empty licence with no error is "the repository has none"),
	// so whether the lookup returned is recorded.
	defer func() {
		if !returned {
			cache.finish(key, own, "", errWaitedLookupPanicked)
			return
		}
		cache.finish(key, own, lic, licErr)
	}()

	lic, licErr = lookupGitHubModuleLicense(ctx, gh, cache, key, owner, repo)
	returned = true
	return lic, licErr
}

// lookupGitHubModuleLicense asks GitHub for the licence of owner/repo and
// caches an answer under key: the licence, or "" for a definitive "none".
// A failure without an answer is returned and not cached.
func lookupGitHubModuleLicense(ctx context.Context, gh githubAPIGetter, cache *ttlCache[string], key, owner, repo string) (string, error) {
	if gh == nil {
		return "", errNoGitHubClient
	}
	var info struct {
		License struct {
			SpdxID string `json:"spdx_id"`
		} `json:"license"`
	}
	path := "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(repo) + "/license"
	if err := gh.GetJSON(ctx, path, &info); err != nil {
		if platform.IsDefinitiveAnswer(err) {
			cache.put(key, "", nil)
			return "", nil
		}
		return "", fmt.Errorf("license for %s/%s: %w", owner, repo, err)
	}
	lic := info.License.SpdxID
	if lic == "NOASSERTION" {
		lic = ""
	}
	cache.put(key, lic, nil)
	return lic, nil
}
