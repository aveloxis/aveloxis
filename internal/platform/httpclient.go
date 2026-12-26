// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrNotModified is returned by Get when the server returns 304.
// Callers should use their cached copy of the data.
var ErrNotModified = errors.New("not modified (304)")

// ErrNotFound wraps 404 responses from the forge API. Callers that want to
// treat a missing optional resource (e.g. /releases on a repo that never
// cut a release) as non-fatal can check errors.Is(err, ErrNotFound).
var ErrNotFound = errors.New("not found")

// ErrForbidden wraps 403 responses that are NOT rate-limit exhaustions
// (no Retry-After, non-zero X-RateLimit-Remaining). These usually mean the
// token can't see a particular resource — private GitLab project, repo
// with restricted visibility, endpoint requiring a scope the token lacks.
// Callers can check errors.Is(err, ErrForbidden) to skip the endpoint
// without failing the whole collection.
var ErrForbidden = errors.New("forbidden")

// ErrGone wraps 410 Gone responses and unfollowable 3xx redirects (the
// Location header was missing or the redirect chain looped). A redirect that
// would leave the client's host or scheme is ErrOffHostRefused instead. Distinct from
// ErrNotFound: 404 means "never existed or cannot see it", 410 means
// "existed and was deliberately removed". Callers can check errors.Is(err,
// ErrGone) to skip the resource without failing the whole collection.
var ErrGone = errors.New("gone")

// ErrNoContent wraps 204 No Content responses (v0.20.6). GitHub
// returns 204 for /repos/{owner}/{repo}/contributors when the repo
// has zero commits (empty / archived repo) or 5,000+ contributors
// (GitHub gives up enumerating). The pre-v0.20.6 HTTPClient treated
// 204 as "unexpected status" and burned the full 10-retry budget
// before giving up — wasting ~110s of backoff and 10 API requests
// per call. The fix: return ErrNoContent so the pagination engine
// observes it as a clean end-of-iteration with zero items. Pre-fix
// production logs (May 9–12) showed 1,430 such warnings across 143
// unique repos = ~5.3h of wasted wall-clock per cycle.
var ErrNoContent = errors.New("no content (204)")

// GitHubAPIVersion is the REST API version every GitHub request names
// (X-GitHub-Api-Version; worklist item 15). GitHub supports 2022-11-28 until
// 2028-03-10 and its pull-request shape still carries merge_commit_sha; the
// 2026-03-10 version drops that field, which the `rest` collection escape
// hatch and the per-PR REST rescue read (internal/platform/github). Moving
// this pin past 2026-03-10 needs those two paths to take mergeCommit from
// GraphQL first (TestGitHubAPIVersionPredatesTheMergeCommitSHADrop).
const GitHubAPIVersion = "2022-11-28"

// ErrRequestRejected wraps a 400 or a non-pagination-cap 422: the forge
// rejected the request itself (malformed query, validation failure). It is
// still ClassFatal; the sentinel exists so IsDefinitiveAnswer can tell this
// ANSWER apart from the Fatal-class failures that say nothing about the
// item, such as an empty key pool (v0.29.55 review round 1).
var ErrRequestRejected = errors.New("request rejected")

// ErrConflict wraps a 409 on a read: GitHub's documented answer on the Git
// Database and Commits endpoints (the trees fallback, /commits/{sha}) for a
// repository that is "empty or unavailable". It is definitive (ClassSkip)
// and never retried; through v0.29.67 it took the "unexpected status" arm —
// about 110 s of retries, then ErrTransient, which the distribution scanner
// counted as a non-answer and struck toward the sideline (worklist item 23;
// 451 was the same class, v0.29.58). Whether it says "no files" is the
// CALLER's question: the trees fallback, which runs after a listing proved
// the repository populated, treats it as a non-answer.
var ErrConflict = errors.New("conflict (409)")

// ErrTransient marks transient-class errors that should route
// to ClassTransient via platform.ClassifyError. Originally added
// v0.20.19 (Fix J) for "exhausted N retries" wrappers in
// HTTPClient.Get and HTTPClient.GraphQL; v0.25.0 also wraps it
// around single-attempt 5xx responses from the ecosyste.ms /
// deps.dev clients (which do NOT have an inner retry loop).
//
// Message rationale (v0.25.0): the sentinel text is intentionally
// generic ("transient") rather than the pre-v0.25.0
// "transient (retries exhausted)" so single-attempt wrappers
// don't claim retries that never happened. Retry-loop callers
// (httpclient.go:exhausted-N-retries wrapper, graphql.go's
// exhausted-N-retries wrapper) already prepend an explicit
// "exhausted N retries for URL: " prefix, so they continue to
// communicate the retry-loop semantics in their error string.
// Source-contract pin in transient_retry_test.go protects the
// %w-wrapping contract that callers depend on.
//
// Production diagnostic on 2026-05-13: 6 of 7 stuck repos had
// last_error starting with "graphql PR batch: graphql:
// exhausted 10 retries for https://api.github.com/graphql" and
// were looping indefinitely via v0.20.5's force_full_collect
// path. With the sentinel, ClassifyError returns ClassTransient
// and Fix C's subdivision actually fires — halving the batch
// until it's small enough to fit inside what GitHub will serve.
//
// Subsequent diagnostic on 2026-05-23: the v0.24.0 ecosyste.ms
// client wrapped 5xx into ErrTransient on a SINGLE call (no
// retry budget). With the pre-v0.25.0 sentinel text, every
// production log line read "transient (retries exhausted)" and
// operators reasonably concluded we were over-retrying — when
// in fact the ecosyste.ms client doesn't retry at all. The
// message change makes the log line accurate.
var ErrTransient = errors.New("transient")

// ErrPaginationLimitExceeded marks GitHub's hard cap on
// certain endpoints' result count (notably /releases). Past
// roughly 1000 results, GitHub returns HTTP 422 with body
// "Only the first 1000 are available." Pre-v0.20.19 the
// HTTPClient treated 422 as a fatal "unprocessable entity"
// error and killed the entire collection job. Production
// diagnostic on 2026-05-13: Azure/azure-sdk-for-java had
// last_error = "releases: unprocessable entity:
// .../releases?per_page=100&page=101" for this reason.
// Classified as ClassSkip — same semantic as 304/204:
// "no more data to fetch here." The paginator stops iterating
// cleanly without bubbling an error.
var ErrPaginationLimitExceeded = errors.New("pagination limit exceeded (GitHub serves at most 1000 results)")

// maxRedirectHops caps how many 301/302/307/308 follows a single Get call
// will perform before giving up. GitHub's best-practices guide says to
// always follow redirects; this cap protects against pathological chains
// (loops, rename-of-rename-of-rename) that would otherwise burn minutes
// per endpoint under the old "retry unexpected status" path.
const maxRedirectHops = 5

// AuthStyle controls how API tokens are sent in HTTP requests.
// GitHub and GitLab use different authentication header formats.
type AuthStyle int

const (
	// AuthGitHub sends "Authorization: token <key>" (GitHub PAT format).
	AuthGitHub AuthStyle = iota
	// AuthGitLab sends "PRIVATE-TOKEN: <key>" (GitLab PAT format).
	AuthGitLab
)

// HTTPClient wraps http.Client with rate-limiting, key rotation, retries, and
// pagination. Used by both GitHub and GitLab implementations.
type HTTPClient struct {
	inner     *http.Client
	keys      *KeyPool
	logger    *slog.Logger
	baseURL   string // e.g. "https://api.github.com" or "https://gitlab.com/api/v4"
	authStyle AuthStyle

	// etagCache stores ETags from previous responses, keyed by URL path.
	// When a cached ETag exists, Get sends If-None-Match, which saves API quota
	// when the data hasn't changed (GitHub returns 304 without counting against
	// the rate limit). The cache is bounded by typical usage patterns (one entry
	// per unique endpoint path hit during a collection cycle).
	etagMu    sync.RWMutex
	etagCache map[string]string
	// etagIndex groups the cached paths by repo prefix (etagRepoPrefix)
	// so ForgetETagsWithPrefix — called on EVERY failed job since pass 30
	// — touches only that repo's entries. The first cut walked the whole
	// cache under the write lock every Get shares: with the cache at its
	// 500K cap that is a fleet-wide stall per failure (Copilot round 7,
	// v0.28.18). Maintained at the three cache writers below
	// (indexETagLocked / unindexETagLocked / resetETagCacheLocked); a
	// path outside both repo namespaces is not indexed.
	etagIndex map[string]map[string]struct{}
	// maxETagEntries bounds etagCache (v0.27.40, summary/18 Phase 3).
	// Keys include query strings, and incremental-collection URLs carry
	// per-cycle since= values and page numbers — mostly write-once,
	// never-hit-again entries. Unbounded, a weeks-long serve over 100K
	// repos accumulates millions of dead entries. When full, the cache
	// is RESET (map re-alloc): crude but O(1), and the cost of a lost
	// ETag is one non-304 response, not correctness.

	// onPermanentRedirect is invoked whenever Get observes a 301 or 308
	// response it's about to follow. The callback receives the from URL
	// (the one Get was trying to reach) and the to URL (the Location
	// header target, resolved to an absolute URL). Intended for the
	// scheduler to detect repo renames and update repos.repo_git.
	//
	// Not invoked for 302/307 — those are temporary and must not mutate
	// durable state. Guarded against nil at each call site.
	redirectMu          sync.RWMutex
	onPermanentRedirect func(from, to string)
}

// restTransportRetrySleep is Get's wait after a failed Do (transport
// error), before the next attempt. A package var so tests can observe
// the pool DURING the wait — the lease must already be released there
// (fresh-context review of the v0.29.8 round-2 fixes: nothing drove that
// ordering once the round-1 shape pin was replaced). Production value
// only; tests restore it with t.Cleanup.
var restTransportRetrySleep = func(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// defaultForgeBase is where an empty GitHub base becomes public GitHub for
// a client (GitHubAPIBaseOrPublic, the one spelling). GitLab has no
// deployment-wide default at this layer: its clients are built per instance
// with the instance's own base.
func defaultForgeBase(baseURL string, authStyle AuthStyle) string {
	if authStyle == AuthGitHub {
		return GitHubAPIBaseOrPublic(baseURL)
	}
	return baseURL
}

// NewHTTPClient creates a platform-aware HTTP client with the given auth style.
// AuthGitHub sends "Authorization: token <key>"; AuthGitLab sends "PRIVATE-TOKEN: <key>".
// Uses a transport tuned for high-throughput API collection: keepalives enabled,
// generous idle connection pool, and HTTP/2 support (Go's default).
func NewHTTPClient(baseURL string, keys *KeyPool, logger *slog.Logger, authStyle AuthStyle) *HTTPClient {
	// The GitHub default is applied HERE, in the one constructor every
	// GitHub client passes through, and not at the callers: seven commands
	// passed the raw config field, empty when unset, and issued hostless
	// requests (v0.29.57, Copilot review 5261384568). A caller-side sweep
	// stopped one site short in seven consecutive reviews.
	transport := &http.Transport{
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 20, // GitHub/GitLab APIs are few hosts with many requests
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
		// ResponseHeaderTimeout caps how long we wait for the server's
		// response headers after sending the request. A stalled
		// connection (firewall drop, server hang) would otherwise hold
		// a worker slot for the full whole-request Timeout. 15s is well
		// above GitHub's normal response-header latency (~200ms) but
		// below the whole-request budget so stalls fail fast.
		ResponseHeaderTimeout: 15 * time.Second,
	}
	return &HTTPClient{
		inner: &http.Client{
			// 60s whole-request timeout. Accommodates the ~1 MB responses
			// GraphQL queries return for batches of 25 parents with full
			// nested children, and leaves a 6× margin above observed p99
			// GraphQL response times (~10s) for firewall-induced jitter.
			// Previously 30s, which left only 3× margin.
			Timeout:   60 * time.Second,
			Transport: transport,
			// Our Get loop owns redirect handling explicitly so the logic is
			// in one place (hop cap, logging, Location-absent → ErrGone).
			// ErrUseLastResponse tells Go to return the 3xx to us without
			// attempting its own follow.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		keys:      keys,
		logger:    logger,
		baseURL:   strings.TrimSuffix(defaultForgeBase(baseURL, authStyle), "/"),
		authStyle: authStyle,
		etagCache: make(map[string]string),
		etagIndex: make(map[string]map[string]struct{}),
	}
}

// etagRepoPrefix returns the repo namespace a request path belongs to —
// "/repos/{owner}/{repo}/" on GitHub, "/projects/{escaped path}/" on
// GitLab (the forge clients build every repo-scoped path from exactly
// these roots; the repo-root read "/repos/o/r" itself belongs to its
// namespace) — or "" for a path outside both (users, orgs, search,
// rate_limit). The query string never participates.
func etagRepoPrefix(path string) string {
	if i := strings.IndexByte(path, '?'); i >= 0 {
		path = path[:i]
	}
	seg := strings.Split(strings.TrimPrefix(path, "/"), "/")
	switch {
	case len(seg) >= 3 && seg[0] == "repos" && seg[1] != "" && seg[2] != "":
		return "/repos/" + seg[1] + "/" + seg[2] + "/"
	case len(seg) >= 2 && seg[0] == "projects" && seg[1] != "":
		return "/projects/" + seg[1] + "/"
	}
	return ""
}

// indexETagLocked records path under its repo prefix. Caller holds etagMu.
func (c *HTTPClient) indexETagLocked(path string) {
	key := etagRepoPrefix(path)
	if key == "" {
		return
	}
	set := c.etagIndex[key]
	if set == nil {
		set = make(map[string]struct{}, 8)
		c.etagIndex[key] = set
	}
	set[path] = struct{}{}
}

// unindexETagLocked removes path from its repo prefix, dropping the
// prefix once empty. Caller holds etagMu.
func (c *HTTPClient) unindexETagLocked(path string) {
	key := etagRepoPrefix(path)
	if key == "" {
		return
	}
	if set := c.etagIndex[key]; set != nil {
		delete(set, path)
		if len(set) == 0 {
			delete(c.etagIndex, key)
		}
	}
}

// resetETagCacheLocked drops the whole cache AND its index together —
// the maxETagEntries cap (v0.27.40). Caller holds etagMu.
func (c *HTTPClient) resetETagCacheLocked() {
	c.etagCache = make(map[string]string, 1024)
	c.etagIndex = make(map[string]map[string]struct{}, 64)
}

// Keys returns the underlying key pool, allowing callers to get keys for
// non-standard requests (e.g., GraphQL via POST).
func (c *HTTPClient) Keys() *KeyPool {
	return c.keys
}

// basePath is the path component of the client's base URL ("/api/v4",
// "/api/v3" or ""), the prefix every request path and same-host redirect
// carries ahead of the forge's own path shape.
func (c *HTTPClient) basePath() string {
	u, err := url.Parse(c.baseURL)
	if err != nil {
		return ""
	}
	return strings.TrimSuffix(u.EscapedPath(), "/")
}

// OnPermanentRedirect installs a callback that fires whenever Get observes
// a 301 or 308 response it's about to follow. The callback receives the
// from URL (the request that received the redirect) and the to URL
// (resolved absolute target). Use case: the scheduler installs a hook per
// job that updates repos.repo_git / repo_owner / repo_name when the
// redirect is on the repo root, so the DB stays in sync with GitHub's
// rename/transfer events.
//
// Only permanent redirects fire the hook. 302/307 are temporary — the
// repo's canonical URL hasn't changed, so mutating the DB would be wrong.
//
// Passing a nil hook clears any previously-installed callback.
// Safe to call at any time; internally synchronized.
func (c *HTTPClient) OnPermanentRedirect(hook func(from, to string)) {
	c.redirectMu.Lock()
	c.onPermanentRedirect = hook
	c.redirectMu.Unlock()
}

const maxRetries = 10

// maxPageReadRetries bounds per-page BODY-read retries in paginate
// (v0.27.37, Phase 1g) — same budget as Fix C's GraphQL read retries.
const maxPageReadRetries = 3

// maxETagEntries caps the per-client ETag cache (see the etagCache
// field comment). Sized generously above the fleet's ~100K-repo hot
// set of stable (query-less) endpoint paths.
const maxETagEntries = 500_000

// ctxKeyBypassETag is a context value key used by WithoutETag to
// suppress the ETag conditional layer on a single Get call. Distinct
// type per Go context-key convention so other packages can't collide
// on the key.
type ctxKeyBypassETag struct{}

// WithoutETag returns a derived context that suppresses both the
// If-None-Match send and the ETag cache write for any Get call made
// with it (GetJSON applies it unconditionally since v0.28.17 — see its
// doc; callers only need WithoutETag for bare Get / paginate paths). Use this for endpoints where a 304 is
// not a usable answer — the v0.24.0 DistributionWorker is the canonical
// case: through v0.29.67 the scanner read a 304 as empty data,
// MarkDistributionComplete rotated the prior rows to history and never
// reinserted them, so the repo's distribution evidence quietly
// disappeared even though GitHub had said "you already have this"; since
// v0.29.68 a 304 there is a non-answer that fails the scan, so a
// solicited one would strike an unchanged repository for nothing.
//
// At 180-day distribution cadence the wasted GitHub API budget
// from disabling ETag is ~1.6% of the pool — well worth not striking
// an unchanged repository (and, through v0.29.67, not wiping its
// snapshot).
func WithoutETag(ctx context.Context) context.Context {
	return context.WithValue(ctx, ctxKeyBypassETag{}, true)
}

// ctxKeyPageObserver carries WithPageObserver's function.
type ctxKeyPageObserver struct{}

// WithPageObserver has a paginated listing under ctx call observe with the
// path of every page it read, before that page's items are handed on. It is
// for a caller that must know how far a walk got and not only what it
// yielded: a forge that stops offering a next page at an item offset ends
// the walk exactly as a complete listing does (PageStartOffset; the GitLab
// events feed, 0.29.337).
func WithPageObserver(ctx context.Context, observe func(path string)) context.Context {
	return context.WithValue(ctx, ctxKeyPageObserver{}, observe)
}

// PageStartOffset is the item offset a page request starts at: its page
// number less one, times its page size, as parsePage reads them from the
// path (the one reader of a listing path's page and size). -1 when the path
// does not say: no page size, or a page that is not a number.
func PageStartOffset(path string) int {
	perPage, page, ok := parsePage(path)
	if !ok {
		return -1
	}
	return (page - 1) * perPage
}

func bypassETag(ctx context.Context) bool {
	v, _ := ctx.Value(ctxKeyBypassETag{}).(bool)
	return v
}

// forgetETag drops the cached ETag for a path. Load-bearing for the
// v0.27.37 page-read retry: Get caches the ETag at HEADER time, before
// the body is read, so after a mid-body failure the cache holds an
// ETag for content we never stored. Replaying it on the retry (or on
// the NEXT collection cycle) would yield 304 → paginate ends cleanly →
// silent truncation. Forgetting the entry makes the re-fetch
// unconditional and lets the retry's own response repopulate the cache.
func (c *HTTPClient) forgetETag(path string) {
	c.etagMu.Lock()
	delete(c.etagCache, path)
	c.unindexETagLocked(path)
	c.etagMu.Unlock()
}

// ForgetETagsWithPrefix drops every cached ETag under one repo
// namespace and reports how many. prefix must be a repo prefix exactly
// as etagRepoPrefix spells it ("/repos/{owner}/{repo}/" or
// "/projects/{escaped path}/") — that is the shape the forge clients'
// ForgetRepoETags pass; anything else forgets nothing and is logged,
// never silently treated as a match. A collection job that fetched a
// repo's listing pages and then FAILED leaves their ETags cached; the
// retry in the same process would be answered 304 on those pages —
// zero items — and, with the facade's commits keeping the outcome
// green, advance last_collected past a window it never stored (pass
// 30, v0.28.18). The scheduler calls this on every failed job, so the
// work is bounded by the repo's own entry count via etagIndex — never
// by the size of the whole cache (Copilot round 7). Continuation pages
// are in the namespace too: nextPageGitHub rebases the /repositories/
// {id}/ Link targets GitHub emits for page ≥2 (pass 34).
func (c *HTTPClient) ForgetETagsWithPrefix(prefix string) int {
	if key := etagRepoPrefix(prefix); key == "" || key != prefix {
		c.logger.Warn("ForgetETagsWithPrefix: not a repo prefix — nothing forgotten", "prefix", prefix)
		return 0
	}
	c.etagMu.Lock()
	defer c.etagMu.Unlock()
	set := c.etagIndex[prefix]
	for path := range set {
		delete(c.etagCache, path)
	}
	delete(c.etagIndex, prefix)
	return len(set)
}

// Get performs a single authenticated GET request with retries and rate-limit handling.
func (c *HTTPClient) Get(ctx context.Context, path string) (*http.Response, error) {
	url := c.baseURL + path
	// Redirect hops consumed by this call. Counted separately from retry
	// attempts so a rename-then-rate-limited chain doesn't prematurely
	// exhaust the retry budget, and a loop doesn't run forever.
	redirectHops := 0
	skipETag := bypassETag(ctx)
	stepDownBudget, stepDown := pageStepDownBudget(ctx)
	budgetFailures := 0 // over-budget 502/504 answers to this URL (WithPageSizeStepDown)
	// 2026-09-17: a primary refusal (403/429 + Remaining: 0) is a key
	// ROTATION, not a transport retry. The pool has benched the refused key
	// for every collector, so the next Acquire returns a different key, or
	// waits for the earliest reset when none has budget. A rotation hands
	// its attempt back, bounded by the key count so every key is considered
	// before the retry budget is spent: the GraphQL client's round-24 rule.
	// On a production fleet one URL spent all ten attempts on one refused key while
	// 53 others were idle.
	maxRotations := c.keys.Len()
	rotations := 0
	// The bucket this request is admitted against. GitHub's search
	// endpoints spend the separate per-user search budget (review round 1
	// on v0.29.55), so a search refusal benches the key for search only and
	// the request rotates like a core one. GitLab has one unified budget.
	res := ResourceCore
	if c.authStyle == AuthGitHub && strings.HasPrefix(path, "/search/") {
		res = ResourceSearch
	}

	for attempt := 0; attempt < maxRetries; attempt++ {
		// v0.29.12: the layer that attaches the key enforces the host rule
		// for every request, whatever built the URL (a path joined onto the
		// base, a redirect, a pagination continuation) — before a key is
		// leased or a byte is sent.
		if herr := onClientHostString(c.baseURL, url); herr != nil {
			c.logger.Error("off-host request refused — the URL leaves this client's API host or scheme, so no API key is sent",
				"url", RedactURLUserinfo(url), "error", herr)
			return nil, herr
		}
		// 2026-09-12: Acquire is a LEASE against the key's and the pool's
		// in-flight ceilings (least-loaded key wins). Released once Do
		// returns and the response's header state is applied, BEFORE
		// handleResponse (and the caller) read the body and BEFORE any
		// Retry-After sleep — so a throttled caller never pins a slot
		// while it waits. The lease is held through a body read only where
		// the body decides the key's state: here a GitHub headerless 403
		// (below, worklist 67); in graphql.go, the twin, a 200 body (its
		// in-body mark) and the same headerless 403 (PR #218 review E2/E3).
		key, release, err := c.keys.Acquire(ctx, res)
		if err != nil {
			return nil, fmt.Errorf("getting API key: %w", err)
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			release()
			return nil, err
		}
		// Set platform-appropriate auth header.
		// GitHub: "Authorization: token <key>" (PATs and old OAuth tokens).
		// GitLab: "PRIVATE-TOKEN: <key>" (Personal Access Tokens).
		switch c.authStyle {
		case AuthGitLab:
			req.Header.Set("PRIVATE-TOKEN", key.Token)
		default: // AuthGitHub
			req.Header.Set("Authorization", "token "+key.Token)
			// Pinned (worklist item 15): GitHub documents that unversioned
			// requests default to 2022-11-28 today; pinning it makes the
			// version ours to move. On 2026-03-10 the REST pull-request
			// shape drops merge_commit_sha, which the `rest` escape hatch
			// and the per-PR rescue read.
			req.Header.Set("X-GitHub-Api-Version", GitHubAPIVersion)
		}
		req.Header.Set("Accept", "application/json")

		// Conditional request: send If-None-Match when we have a cached ETag.
		// GitHub does not count 304 responses against the rate limit.
		// Skipped when the caller used WithoutETag(ctx) — see the
		// WithoutETag docstring for the rationale.
		if !skipETag {
			c.etagMu.RLock()
			if etag, ok := c.etagCache[path]; ok {
				req.Header.Set("If-None-Match", etag)
			}
			c.etagMu.RUnlock()
		}

		doStart := time.Now()
		resp, err := c.inner.Do(req)
		err = RedactTransportError(err)
		doElapsed := time.Since(doStart)
		if err != nil {
			// A failed Do has no response state to apply, so release
			// at once.
			release()
			// v0.27.28: a cancelled context is not a retryable failure —
			// bail BEFORE the "retrying" WARN. Pre-fix, every request
			// in flight at `aveloxis stop` logged a retry it would
			// never make (87 misleading WARNs in one minute of the
			// 2026-07-21 shutdown). Debug, not Warn: "we were told to
			// stop" is not an error.
			if ctx.Err() != nil {
				c.logger.Debug("HTTP request aborted by context cancellation", "url", RedactURLUserinfo(url))
				return nil, ctx.Err()
			}
			c.logger.Warn("HTTP request failed, retrying",
				"url", RedactURLUserinfo(url), "attempt", attempt+1, "error", err)
			// Context-aware sleep: a cancelled job wakes immediately
			// instead of sitting here for 20+s across the retry chain.
			if err := restTransportRetrySleep(ctx, time.Duration(attempt+1)*2*time.Second); err != nil {
				return nil, err
			}
			continue
		}

		// Copilot review on PR #203: apply the response's primary budget,
		// secondary-limit rest and (round 2) 401 auth strike to the pool
		// BEFORE releasing the lease, so a waiter woken by the release
		// never selects this key on stale state. Released here — before any retry sleep or key
		// rotation below — so the slot is never held across a wait
		// (lease_every_exit_test.go drives every exit).
		// tracked is the budget the pool held for this key before the
		// answer, for the refusal log line only (primaryRefusal).
		tracked := c.keys.UpdateFromResponse(key, resp)
		// A headerless 403 whose BODY says rate limit is GitHub's secondary
		// limit with no Retry-After to size a rest by (worklist 67; the
		// v0.29.9 decision rule was met on a production fleet: 18.1% of retry
		// opportunities reused the SAME key against a ~1.9% baseline).
		// Its body is read here, under the lease, so the key rests for
		// GitHub's documented floor before any waiter can re-lease it; the
		// body is re-attached for handleResponse below. The unauthenticated
		// shape is a key-leak bug, not this key's throttle, and rests nothing.
		// GitHub only (PR #218 review E4): the 60 s floor is GitHub's
		// documented rule, and a GitLab 403 must not bench a key on it.
		if c.authStyle == AuthGitHub && resp.StatusCode == http.StatusForbidden &&
			resp.Header.Get("Retry-After") == "" && !isPrimaryRefusal(resp) {
			body, readErr := ReadErrorBody(resp.Body)
			resp.Body.Close()
			resp.Body = io.NopCloser(bytes.NewReader(body))
			if readErr == nil && isRateLimitBody(body) && !isAnonymousRateLimitBody(body) {
				c.keys.MarkSecondaryLimited(key, parseRetryAfter(resp)) // no Retry-After: GitHub's 60 s floor
			}
		}
		release()

		// Log rate limit state on every response so operators can monitor usage.
		if remaining := resp.Header.Get("X-RateLimit-Remaining"); remaining != "" {
			resource := resp.Header.Get("X-RateLimit-Resource")
			if resource == "" {
				resource = "core"
			}
			limit := resp.Header.Get("X-RateLimit-Limit")
			reset := resp.Header.Get("X-RateLimit-Reset")
			c.logger.Debug("rate limit status",
				"resource", resource, "remaining", remaining,
				"limit", limit, "reset", reset)
		}

		// Cache ETag from successful responses for future conditional requests.
		// Skipped when the caller opted into WithoutETag — we don't want to
		// poison the cache for OTHER callers that might use the same path
		// without the bypass.
		if !skipETag {
			if etag := resp.Header.Get("ETag"); etag != "" && resp.StatusCode == http.StatusOK {
				c.etagMu.Lock()
				if len(c.etagCache) >= maxETagEntries {
					c.resetETagCacheLocked()
				}
				c.etagCache[path] = etag
				c.indexETagLocked(path)
				c.etagMu.Unlock()
			}
		}

		// v0.29.72: under WithPageSizeStepDown a page the forge keeps
		// answering 502/504 only after running out its request budget is
		// over that budget, not down — report it so paginate can ask for
		// fewer items at the same offset instead of spending the whole retry
		// budget on a URL that cannot succeed. A FAST 502/504 is an outage
		// or a blip and takes the ordinary retry path (review round 1).
		// Answers in between (a rate-limit wait, a dropped connection, a
		// fast 502) do not reset the count: two budget failures on this URL
		// are the evidence whatever came between them.
		if stepDown && isRequestBudgetStatus(resp.StatusCode) && doElapsed >= stepDownBudget {
			budgetFailures++
			if budgetFailures >= stepDownAfterGatewayErrors {
				resp.Body.Close()
				c.keys.NoteServerError() // the outage breaker still sees every 5xx
				return nil, fmt.Errorf("%w: status %d on %d attempts for %s: %w",
					ErrPageTooSlow, resp.StatusCode, budgetFailures, RedactURLUserinfo(url), ErrTransient)
			}
		}

		verdict, out, err := c.handleResponse(ctx, resp, &url, path, attempt, &redirectHops, key, res, doElapsed, tracked)
		switch verdict {
		case respDone:
			return out, err
		case respRotate:
			if rotations < maxRotations {
				rotations++
				attempt-- // the loop post-increment re-adds it
			}
		}
	}

	// A stop on the last attempt is a stop, not an exhausted budget
	// (0.30.3 round 2, R2A-1; the same check ends GraphQLAt's loop).
	if err := stoppedBeforeRetry(ctx); err != nil {
		return nil, err
	}
	// v0.20.19 (Fix J): wrap with ErrTransient so
	// platform.ClassifyError returns ClassTransient instead of
	// ClassFatal. Callers can then make informed retry/skip
	// decisions (e.g. fetchPRBatchWithSubdivide subdivides
	// the batch on transient classifications).
	return nil, fmt.Errorf("exhausted %d retries for %s: %w", maxRetries, RedactURLUserinfo(url), ErrTransient)
}

// respAction is handleResponse's verdict for one attempt.
type respAction int

const (
	// respDone: Get returns (resp, err) as-is.
	respDone respAction = iota
	// respRetry: continue the attempt loop (backoff sleeps, key
	// rotation, and redirect URL rewrites have already happened
	// inside handleResponse).
	respRetry
	// respRotate: the response was a primary refusal the pool has
	// recorded; continue at once on another key without spending an
	// attempt (bounded by the key count in Get).
	respRotate
)

// stoppedBeforeRetry is the shutdown rule of every arm that answers a
// response with a retry (0.30.3): when the request's context is already
// done, the arm returns its error BEFORE the line that announces the retry.
// The line announced a retry that never happened, and every request in
// flight at a stop logged one (the transport-error arms have done this since
// v0.27.28; `TestAGitContributorsStopIsSilent` failed about one CI run in two
// on the server-error arm). It also decides the result: on GraphQL's LAST
// attempt the retry wait is skipped, so an arm without it returned its
// exhausted error (a rate limit, a transient) for a stop. What the answer
// told the key pool is already recorded. A context past its deadline (not a
// stop) takes the same path: the caller gets DeadlineExceeded either way,
// and only the arm's line is not written.
func stoppedBeforeRetry(ctx context.Context) error {
	return ctx.Err()
}

// handleResponse classifies one HTTP response and performs the arm's
// side effects (body drain/close, backoff sleeps, key bookkeeping,
// redirect URL rewrite via urlp, redirect-hop accounting via hopsp).
// Extracted verbatim from the former 351-line Get (v0.27.42,
// summary/18 Phase 4); behavior identical — the case arms below are
// the accumulated production knowledge of five versions of retry
// hardening and every line is load-bearing.
//
// tracked is what the pool held for the key before this response was
// applied to it (UpdateFromResponse). Only the refusal log line reads it.
func (c *HTTPClient) handleResponse(ctx context.Context, resp *http.Response, urlp *string, path string, attempt int, hopsp *int, key *APIKey, res Resource, elapsed time.Duration, tracked TrackedBudget) (respAction, *http.Response, error) {
	url := *urlp
	_ = url
	switch {
	case resp.StatusCode == http.StatusOK:
		// The data body's size is noted when the caller closes it
		// (response-size high-water marks, operator 2026-09-30).
		resp.Body = CountResponseBody(resp.Body, c.logger, c.sizeSource("rest"), url)
		return respDone, resp, nil
	case resp.StatusCode == http.StatusNoContent:
		// 204: legitimate "empty result" response. GitHub returns
		// 204 for /contributors on empty or 5000+-contributor
		// repos. Pre-v0.20.6 this fell into the default retry arm
		// and burned the full 10-retry budget per call. Return
		// ErrNoContent so the pagination engine completes the
		// iteration with zero items.
		resp.Body.Close()
		return respDone, nil, ErrNoContent
	case resp.StatusCode == http.StatusNotModified:
		// 304: data hasn't changed since our last request.
		// This does NOT count against GitHub's rate limit.
		resp.Body.Close()
		return respDone, nil, ErrNotModified
	case resp.StatusCode == http.StatusNotFound:
		resp.Body.Close()
		return respDone, nil, fmt.Errorf("%w: %s", ErrNotFound, RedactURLUserinfo(url))
	case resp.StatusCode == http.StatusUnavailableForLegalReasons:
		// 451 — blocked for legal reasons (a DMCA takedown on GitHub).
		// Definitive, like 404/410: never retried. v0.29.58 — before this
		// arm the status took the default ten-attempt backoff on EVERY
		// endpoint of the repository, every cycle (log review finding 3).
		body, _ := ReadErrorBody(resp.Body)
		resp.Body.Close()
		notice, hasBlock := blockNotice(body)
		c.logger.Warn("resource blocked for legal reasons (451) — not retried; prelim sidelines the repository",
			"url", RedactURLUserinfo(url), "reason", notice.Reason, "notice_url", RedactURLUserinfo(notice.URL))
		reason := notice.Reason
		if reason == "" {
			reason = "unspecified"
		}
		err := fmt.Errorf("%w: %w: %s (reason %s)", ErrGone, ErrLegallyBlocked, RedactURLUserinfo(url), reason)
		if hasBlock {
			// Item 82: the forge's own words ride the error to the
			// repository page (the scheduler stores them).
			err = &NoticeError{Notice: notice, Err: err}
		}
		return respDone, nil, err
	case resp.StatusCode == http.StatusConflict:
		body, _ := ReadErrorBody(resp.Body)
		resp.Body.Close()
		return respDone, nil, fmt.Errorf("%w: %s: %s", ErrConflict, RedactURLUserinfo(url), truncateBody(string(body), 200))
	case resp.StatusCode == http.StatusGone:
		// 410 — the resource existed but was deliberately removed (e.g.,
		// a deleted GitHub issue). Never retryable; distinct from 404 so
		// callers can tell "never existed / can't see it" apart from
		// "existed and was deleted". isOptionalEndpointSkip treats
		// ErrGone like ErrNotFound so the containing job continues.
		body, _ := ReadErrorBody(resp.Body)
		resp.Body.Close()
		c.logger.Warn("resource is gone (410)",
			"url", RedactURLUserinfo(url), "body_snippet", truncateBody(string(body), 200))
		return respDone, nil, fmt.Errorf("%w: %s", ErrGone, RedactURLUserinfo(url))
	case resp.StatusCode == http.StatusMovedPermanently ||
		resp.StatusCode == http.StatusFound ||
		resp.StatusCode == http.StatusTemporaryRedirect ||
		resp.StatusCode == http.StatusPermanentRedirect:
		// 301/302/307/308 — follow the Location header. GitHub uses 301
		// for permanent repo rename/transfer (the prelim phase updates
		// repo_git separately via resolveRedirects); 302/307 for
		// temporary redirects; 308 is the strict permanent variant. In
		// all cases the contract is: re-issue the request against the
		// URL in the Location header.
		location := resp.Header.Get("Location")
		body, _ := ReadErrorBody(resp.Body)
		resp.Body.Close()
		if location == "" {
			// GitHub returns 3xx with no Location when it cannot determine
			// the target (observed for individual issues that were moved
			// during a rename where the issue numbering doesn't line up).
			// The body often contains {"message":"Moved Permanently","url":""}.
			// Nothing useful to retry — surface as ErrGone so callers skip.
			c.logger.Warn("redirect with empty Location header — treating as gone",
				"url", RedactURLUserinfo(url), "status", resp.StatusCode,
				"body_snippet", truncateBody(string(body), 200))
			return respDone, nil, fmt.Errorf("%w: %s (redirect with empty Location)", ErrGone, RedactURLUserinfo(url))
		}
		if *hopsp >= maxRedirectHops {
			c.logger.Warn("redirect hop cap exceeded — treating as gone",
				"url", RedactURLUserinfo(url), "status", resp.StatusCode,
				"location", RedactURLUserinfo(location), "hops", *hopsp)
			return respDone, nil, fmt.Errorf("%w: %s (redirect loop or chain longer than %d)",
				ErrGone, RedactURLUserinfo(url), maxRedirectHops)
		}
		*hopsp++
		// v0.29.12: the next attempt re-sets the pool key's auth header, so
		// a redirect is followed only while it stays on this client's API
		// scheme and host (redirectTarget) — and a relative Location is
		// resolved against the requested URL, not appended to the base
		// (the old join doubled a GitLab /api/v4 path). Checked BEFORE the
		// permanent-redirect hook, so a refused target is never recorded
		// as a repository's new location.
		newURL, rerr := redirectTarget(c.baseURL, url, location)
		if rerr != nil {
			if errors.Is(rerr, ErrOffHostRefused) {
				c.logger.Error("redirect refused — the Location leaves this client's API host or scheme, so neither the request nor its API key is sent there",
					"url", RedactURLUserinfo(url), "status", resp.StatusCode, "location", RedactURLUserinfo(location), "error", rerr)
			} else {
				c.logger.Warn("redirect with an unparseable Location — treating as gone",
					"url", RedactURLUserinfo(url), "status", resp.StatusCode, "location", RedactURLUserinfo(location), "error", rerr)
			}
			return respDone, nil, fmt.Errorf("%w (redirected from %s)", rerr, RedactURLUserinfo(url))
		}
		// v0.29.58 (2026-09-22 log review, finding 5): an issue-scoped
		// request answered with a redirect into ANOTHER repository is an
		// issue or merge request that was TRANSFERRED there (GitHub:
		// /repos/A/B/issues/118 → /repos/A/C/issues/7614). The resource
		// has left the repository being collected; following it returned
		// repo C's issue to a caller staging repo B, which stored C's
		// labels, assignees and (on the open-issue refresh) the whole
		// issue under B. Treat it as gone — the sentinel every per-issue
		// caller already skips on — and keep it away from the rename
		// hook: 1,419 of these in one run were logged as "possible repo
		// rename". A rename keeps the issue number, so a redirect that
		// changes only the repository segment still follows below.
		if issueScopedRedirectLeavesRepository(c.basePath(), url, newURL) {
			c.logger.Info("issue-level redirect leaves the repository — the issue or merge request was transferred; not followed",
				"from", RedactURLUserinfo(url), "to", RedactURLUserinfo(newURL), "status", resp.StatusCode)
			return respDone, nil, fmt.Errorf("%w: %s (transferred to %s)", ErrGone, RedactURLUserinfo(url), RedactURLUserinfo(newURL))
		}
		c.logger.Info("following redirect",
			"from", RedactURLUserinfo(url), "to", RedactURLUserinfo(newURL),
			"status", resp.StatusCode, "hop", *hopsp)

		// Notify the permanent-redirect hook on 301/308 only. 302/307
		// are temporary and must not mutate durable state.
		if resp.StatusCode == http.StatusMovedPermanently ||
			resp.StatusCode == http.StatusPermanentRedirect {
			c.redirectMu.RLock()
			hook := c.onPermanentRedirect
			c.redirectMu.RUnlock()
			if hook != nil {
				hook(url, newURL)
			}
		}

		url = newURL
		*urlp = url
		// A redirect spends an attempt like a retry does: at most
		// maxRedirectHops=5 of the maxRetries=10, which leaves room for
		// the request itself.
		return respRetry, nil, nil
	case resp.StatusCode == http.StatusUnauthorized:
		// 401 = bad credentials — but GitHub's auth backend returns this
		// transiently for valid tokens during incidents, so a single 401
		// must NOT kill the key. The pool quarantines only after
		// several consecutive failures (any success resets the count), and
		// even then the key auto-recovers after a cooldown. Either way we
		// just rotate to the next key on the next loop iteration. The
		// strike itself was recorded by UpdateFromResponse under the lease
		// (Copilot review round 2 on PR #203) — not here, after release.
		resp.Body.Close()
		return respRetry, nil, nil
	case resp.StatusCode == http.StatusBadRequest:
		// 400 = malformed request. GitHub returns HTML "Whoa there!" for
		// invalid queries (e.g., bad search syntax). Not retryable.
		body, _ := ReadErrorBody(resp.Body)
		resp.Body.Close()
		c.logger.Warn("bad request (not retrying)",
			"url", RedactURLUserinfo(url), "status", 400, "body_snippet", truncateBody(string(body), 200))
		return respDone, nil, fmt.Errorf("bad request: %s: %w", RedactURLUserinfo(url), ErrRequestRejected)
	case resp.StatusCode == http.StatusUnprocessableEntity:
		// 422 = validation failed. Not retryable for the same
		// request shape. v0.20.19 (Fix K) carves out one
		// subtype: GitHub's hard pagination cap (~1000
		// results on /releases and similar) returns 422 with
		// a body containing "Only the first 1000 are
		// available" or "Only the first 1000 results are
		// available." That's end-of-data, not a fatal
		// validation problem — the paginator should stop
		// cleanly via the ClassSkip path.
		body, _ := ReadErrorBody(resp.Body)
		resp.Body.Close()
		bodyStr := string(body)
		if strings.Contains(bodyStr, "Only the first 1000") {
			c.logger.Info("pagination limit reached (GitHub serves at most 1000 results)",
				"url", RedactURLUserinfo(url), "body_snippet", truncateBody(bodyStr, 200))
			return respDone, nil, fmt.Errorf("%w: %s", ErrPaginationLimitExceeded, RedactURLUserinfo(url))
		}
		c.logger.Warn("unprocessable entity (not retrying)",
			"url", RedactURLUserinfo(url), "status", 422, "body_snippet", truncateBody(bodyStr, 200))
		return respDone, nil, fmt.Errorf("%w: %s: %w", ErrUnprocessableEntity, RedactURLUserinfo(url), ErrRequestRejected)
	case resp.StatusCode == http.StatusForbidden:
		// 403 can mean rate limit, secondary rate limit, or resource not
		// accessible. Header signals are authoritative — they carry the
		// reset timing that retry-after plumbing relies on, so they are
		// always consulted first. Body inspection is the fallback net
		// for cases where a proxy strips the headers, GitHub's response
		// shape changes, or an unauthenticated request leaks through
		// (the "for <IP>" body shape).
		if resp.Header.Get("Retry-After") != "" {
			resp.Body.Close()
			if err := stoppedBeforeRetry(ctx); err != nil {
				return respDone, nil, err
			}
			wait := c.notedRetryAfter(resp, url, key)
			c.logger.Info("secondary rate limit", "url", RedactURLUserinfo(url), "wait", wait,
				"token_hash", TokenHash(key.Token), "key", key.Ref())
			// 2026-09-12 (Bug C): THIS key is resting in the pool for the
			// Retry-After so other callers are routed to healthy keys —
			// applied by UpdateFromResponse under the lease (PR #203
			// review); this branch is only this attempt's own pacing.
			select {
			case <-ctx.Done():
				return respDone, nil, ctx.Err()
			case <-time.After(wait):
			}
			return respRetry, nil, nil
		}
		// isPrimaryRefusal, the pool's own predicate (SR-17): it also reads
		// GitLab's RateLimit-Remaining. Testing only X-RateLimit-Remaining
		// here benched the key in the pool and then returned the same
		// response as ErrForbidden (Copilot review on PR #209).
		if isPrimaryRefusal(resp) {
			resp.Body.Close()
			return c.primaryRefusal(ctx, resp, url, key, attempt, res, tracked)
		}
		// Headers said nothing definitive. Read the body and check whether
		// the message text reveals a rate limit anyway.
		body, _ := ReadErrorBody(resp.Body)
		resp.Body.Close()
		if isAnonymousRateLimitBody(body) {
			// Unauthenticated request reached us. Every code path that
			// builds an HTTPClient call goes through Acquire() — getting
			// this body shape means a key was unset, the wrong client
			// was used, or a proxy stripped the Authorization header.
			// Log at ERROR so on-call sees the regression, then back off
			// like a regular rate limit so we don't hot-loop on the bug.
			c.logger.Error("403 with unauthenticated rate-limit body — possible key-leak or unauthenticated request bug",
				"url", RedactURLUserinfo(url),
				"token_hash", TokenHash(key.Token), "key", key.Ref(),
				"attempt", attempt+1,
				"body_snippet", truncateBody(string(body), 240))
			wait := jitteredBackoff(attempt)
			select {
			case <-ctx.Done():
				return respDone, nil, ctx.Err()
			case <-time.After(wait):
			}
			return respRetry, nil, nil
		}
		if isRateLimitBody(body) {
			// The key was rested in the pool under the lease, before the
			// release (worklist 67: the v0.29.9 log review showed the pool
			// re-leasing the throttled key inside GitHub's one-minute floor);
			// this arm keeps its logging and this attempt's own pacing.
			// token_hash and attempt stay in the line so the next review
			// can confirm the same-key rate fell to the ~1/K baseline.
			if err := stoppedBeforeRetry(ctx); err != nil {
				return respDone, nil, err
			}
			c.logger.Warn("403 with rate-limit body but no rate-limit headers — treating as throttled",
				"url", RedactURLUserinfo(url),
				"token_hash", TokenHash(key.Token), "key", key.Ref(),
				"attempt", attempt+1,
				"body_snippet", truncateBody(string(body), 240))
			wait := jitteredBackoff(attempt)
			select {
			case <-ctx.Done():
				return respDone, nil, ctx.Err()
			case <-time.After(wait):
			}
			return respRetry, nil, nil
		}
		// 403 for other reasons (private repo, no permission). The key is
		// named (0.30.3): a key the forge refuses (a suspended account, a
		// token without SSO for a SAML organization) answers this while the
		// others read the repository, and a later page of a listing that
		// drew it ends there (paginate).
		err := fmt.Errorf("%w: %s (not a rate limit — may be a private repo, insufficient scope, or a key the forge refuses; token_hash %s, key %s)",
			ErrForbidden, RedactURLUserinfo(url), TokenHash(key.Token), key.Ref())
		if notice, ok := blockNotice(body); ok {
			// A 403 carrying GitHub's block object (a repository disabled
			// by staff): the classification is unchanged — whether it
			// sidelines waits for the one-repository probe (summary/40
			// §9) — but the forge's words ride the error for the
			// repository page (item 82).
			err = &NoticeError{Notice: notice, Err: err}
		}
		return respDone, nil, err
	case resp.StatusCode == http.StatusTooManyRequests:
		resp.Body.Close()
		if isPrimaryRefusal(resp) {
			// GitHub also spells primary exhaustion as a 429.
			return c.primaryRefusal(ctx, resp, url, key, attempt, res, tracked)
		}
		if err := stoppedBeforeRetry(ctx); err != nil {
			return respDone, nil, err
		}
		wait := c.notedRetryAfter(resp, url, key)
		c.logger.Info("rate limited", append([]any{"url", RedactURLUserinfo(url), "wait", wait,
			"token_hash", TokenHash(key.Token), "key", key.Ref()}, refusalLimiterAttrs(resp)...)...)
		// 429 is the same per-key throttle as 403 + Retry-After: the key
		// is already resting (UpdateFromResponse, under the lease — PR
		// #203 review); this is only this attempt's own pacing.
		select {
		case <-ctx.Done():
			return respDone, nil, ctx.Err()
		case <-time.After(wait):
		}
		return respRetry, nil, nil
	case resp.StatusCode == http.StatusInternalServerError ||
		resp.StatusCode == http.StatusBadGateway ||
		resp.StatusCode == http.StatusServiceUnavailable ||
		resp.StatusCode == http.StatusGatewayTimeout:
		// 500/502/503/504 — server/gateway error. These are transient.
		// 500 was added to this branch in v0.22.12 after a 2026-05-18
		// production incident where GitHub returned 500 with empty
		// body (upstream proxy hiccup) on ~1,400 /users/<login>/events
		// requests. Previously 500 fell into the default arm with
		// linear backoff and the generic "unexpected status" log line,
		// making the incident look like an uncategorized error rather
		// than a transient 5xx.
		resp.Body.Close()
		// v0.27.34: feed the fleet-level API-outage breaker — a hard
		// outage (consecutive 5xx with no success anywhere) pauses
		// new collection claims scheduler-side.
		c.keys.NoteServerError()
		if err := stoppedBeforeRetry(ctx); err != nil {
			return respDone, nil, err
		}
		backoff := time.Duration(1<<min(attempt, 6)) * time.Second // 1s, 2s, 4s, 8s, 16s, 32s, 64s
		jitter := time.Duration(rand.IntN(int(backoff/2) + 1))
		wait := backoff + jitter
		// elapsed (v0.29.72, review round 2): how long the answer took, so
		// the step-down's request-budget boundary can be checked against
		// what the forge actually does.
		c.logger.Warn("server error, retrying with backoff",
			"url", RedactURLUserinfo(url), "status", resp.StatusCode, "wait", wait, "attempt", attempt+1,
			"elapsed", elapsed.Round(time.Millisecond))
		if err := serverErrorRetrySleep(ctx, wait); err != nil {
			return respDone, nil, err
		}
		return respRetry, nil, nil
	default:
		body, _ := ReadErrorBody(resp.Body)
		resp.Body.Close()
		if err := stoppedBeforeRetry(ctx); err != nil {
			return respDone, nil, err
		}
		c.logger.Warn("unexpected status",
			"url", RedactURLUserinfo(url), "status", resp.StatusCode, "body_snippet", truncateBody(string(body), 200), "attempt", attempt+1)
		select {
		case <-ctx.Done():
			return respDone, nil, ctx.Err()
		case <-time.After(time.Duration(attempt+1) * 2 * time.Second):
		}
		return respRetry, nil, nil
	}
}

// primaryRefusal logs a primary rate-limit refusal (isPrimaryRefusal) and
// says how Get continues. When the refusal's bucket is the one this request
// was admitted against (res), UpdateFromResponse has already benched the key
// for it under the lease, so the request rotates at once: the next Acquire
// cannot return this key. Otherwise nothing benched the key for res — an
// untracked resource label, or a label that does not match the request —
// and a rotation would hand the same key straight back, so the request
// waits for the refusal to end, as GitHub instructs, then retries: until the
// reset second has passed (refusalEnd), or a jittered backoff when the reset
// is unknown. "rate limit exhausted" is the ops-grepped text.
//
// Both lines end with what the pool tracked for the key and the refused
// budget before this refusal (trackedBudgetAttrs): a refusal on a key still
// tracked as nearly full, on another window, is the case the pool cannot see
// coming, and the line is where it shows.
func (c *HTTPClient) primaryRefusal(ctx context.Context, resp *http.Response, url string, key *APIKey, attempt int, res Resource, tracked TrackedBudget) (respAction, *http.Response, error) {
	resource := resp.Header.Get("X-RateLimit-Resource")
	if resource == "" {
		resource = "core"
	}
	reset := firstHeader(resp, "X-RateLimit-Reset", "RateLimit-Reset")
	if resource == res.String() && res != ResourceGraphQL {
		c.logger.Info("rate limit exhausted", append([]any{
			"url", RedactURLUserinfo(url), "status", resp.StatusCode, "resource", resource, "reset", reset,
			"token_hash", TokenHash(key.Token), "key", key.Ref(), "attempt", attempt + 1,
			"rotating_to_another_key", true}, trackedBudgetAttrs(tracked, resp)...)...)
		return respRotate, nil, nil
	}
	wait := jitteredBackoff(attempt)
	if end, ok := refusalEnd(reset, time.Now()); ok {
		wait = time.Until(end)
	}
	c.logger.Info("rate limit exhausted", append([]any{
		"url", RedactURLUserinfo(url), "status", resp.StatusCode, "resource", resource, "reset", reset,
		"token_hash", TokenHash(key.Token), "key", key.Ref(), "attempt", attempt + 1,
		"rotating_to_another_key", false, "wait", wait}, trackedBudgetAttrs(tracked, resp)...)...)
	select {
	case <-ctx.Done():
		return respDone, nil, ctx.Err()
	case <-time.After(wait):
	}
	return respRetry, nil, nil
}

// GetJSON fetches one JSON document and decodes it into dest.
//
// v0.28.17: ALWAYS ETag-free. A body-decoding reader can never use a
// 304 (there is no body to decode), and no GetJSON caller handles
// ErrNotModified (the distribution readers, since v0.29.68, do handle an
// UNSOLICITED one, as a non-answer) — so every repeat single-object read in one process
// (GitHub's FetchPRMeta/FetchPRRepos after FetchPRByNumber on the same
// /pulls/N; GitLab's labels/assignees/reviewers/meta/repos readers on
// the same /merge_requests/N; both forges' issue readers) either
// errored ("not modified (304)" — petsc/petsc's 0 of 9,450 MRs) or
// silently returned empty children (the v0.20.20 huge-body REST
// fallback tolerated ClassNotModified as a skip and dropped meta/repos).
// The v0.28.15 GitLab batch fix covered one call site; Copilot round 2
// on PR #191 pointed out the REST waterfall still had it — this is the
// class-kill. Conditional requests keep their legitimate meaning in
// paginate(), which fetches via Get: on a listing, 304 = "nothing new
// since last time" and ends pagination cleanly.
func (c *HTTPClient) GetJSON(ctx context.Context, path string, dest any) error {
	resp, err := c.Get(WithoutETag(ctx), path)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	return json.NewDecoder(resp.Body).Decode(dest)
}

// nextPageFunc determines the next page path from an HTTP response,
// relative to the client base URL. Returns "" when there are no more pages,
// and an error (wrapping ErrOffHostRefused) when the continuation would leave
// the client's host or base path (v0.29.12).
type nextPageFunc func(resp *http.Response, basePath, clientBase string) (string, error)

// nextPageGitHub extracts the next page URL from GitHub's Link header,
// rebased onto the listing's own namespace (rebaseContinuation).
func nextPageGitHub(resp *http.Response, basePath, clientBase string) (string, error) {
	next, err := extractNextLink(resp, clientBase)
	if err != nil {
		return "", err
	}
	return rebaseContinuation(next, basePath), nil
}

// rebaseContinuation rewrites a GitHub Link-header continuation onto
// the listing's /repos/{owner}/{repo}/ namespace. GitHub spells page ≥2
// of a repo listing under the numeric alias — `<https://api.github.com/
// repositories/1300192/issues?page=2>; rel="next"` — and that alias was
// the cache key of every continuation page, so ForgetRepoETags (which
// only knows /repos/o/r/) could never reach them: a failed job's retry
// re-read page 1 unconditionally and was answered 304 from page 2 on —
// the pass-30 truncation, surviving behind the pass-30 fix (pass 34,
// v0.28.18). The two spellings name the same resource; requesting the
// /repos form keeps every page of one walk in one namespace. Paths
// that are not a /repositories/{id}/… continuation of a /repos/o/r/
// listing pass through unchanged.
func rebaseContinuation(next, basePath string) string {
	ns := etagRepoPrefix(basePath)
	if ns == "" || !strings.HasPrefix(ns, "/repos/") || !strings.HasPrefix(next, "/repositories/") {
		return next
	}
	rest := strings.TrimPrefix(next, "/repositories/")
	i := strings.IndexByte(rest, '/')
	if i < 0 {
		return next
	}
	return ns + rest[i+1:]
}

// nextPageGitLab checks X-Next-Page first, then falls back to Link header.
func nextPageGitLab(resp *http.Response, basePath, clientBase string) (string, error) {
	if nextPage := resp.Header.Get("X-Next-Page"); nextPage != "" {
		pageNum, err := strconv.Atoi(nextPage)
		if err != nil || pageNum < 0 {
			// 0.29.334: not a page number. Answering "", nil here ended
			// the listing as complete on the pages read so far.
			return "", fmt.Errorf("%w: X-Next-Page %q is not a page number", ErrListingTruncated, truncateBody(nextPage, 64))
		}
		if pageNum == 0 {
			return "", nil
		}
		p := setQueryParam(basePath, "page", nextPage)
		if !strings.Contains(p, "per_page=") {
			p += "&per_page=100"
		}
		return p, nil
	}
	return extractNextLink(resp, clientBase)
}

// paginate is the shared pagination engine used by both PaginateGitHub and
// PaginateGitLab. The only behavioral difference is how the next page is
// determined, which is injected via the nextPage function.
func paginate[T any](ctx context.Context, c *HTTPClient, path string, nextPage nextPageFunc) iter.Seq2[T, error] {
	return func(yield func(T, error) bool) {
		currentPath := ensurePerPage(path)
		basePath := currentPath
		pageReadRetries := 0
		// pastFirstPage: the walk has moved beyond item offset 0. Tracked
		// apart from basePath because a page-size step-down (v0.29.72)
		// rewrites both paths, and a stepped first page is still page 1.
		pastFirstPage := false
		_, stepDown := pageStepDownBudget(ctx)
		// Step-down state (v0.29.72; see page_step_down.go). startSize is
		// the size a stepped walk climbs back to; probeWaits[size] is how
		// many successful pages the walk waits before probing size again,
		// doubled by each probe of that size still over budget and reset by
		// one that succeeds — per rung, because a probe that succeeds to one
		// size says nothing about the size above it (review round 3: one
		// shared wait re-probed a size that never fit every few pages);
		// probedSize is the size of the probe in flight, 0 when none;
		// floorPlain sends the per_page=1 page with the ordinary retry
		// budget.
		startSize, _, _ := parsePage(currentPath)
		probeWaits := map[int]int{}
		waitFor := func(size int) int { return max(probeWaits[size], 1) }
		pagesAtSize := 0
		probedSize := 0
		floorPlain := false

		for currentPath != "" {
			reqCtx := ctx
			if floorPlain {
				reqCtx = WithPageSizeStepDown(ctx, 0) // the ordinary retry budget
			}
			resp, err := c.Get(reqCtx, currentPath)
			if err != nil {
				// 304 Not Modified means the data hasn't changed since our last
				// FETCH of this URL (ETag match) — not since last_collected. This
				// is not an error — zero new items — for an INCREMENTAL listing
				// whose previous fetch was fully consumed. A full-snapshot listing
				// (since zero) is a truth set and a listing used as an iteration
				// DRIVER (the GitLab comment walks) must never be answered this
				// way: the forge clients bypass the cache for those (WithoutETag);
				// a job that FAILED after fetching forgets its repo's cached ETags
				// (ForgetRepoETags) so the retry re-reads the pages (v0.28.18) —
				// continuation pages included, because nextPageGitHub rebases
				// GitHub's /repositories/{id}/ Link targets onto the listing's
				// /repos/o/r/ namespace (pass 34).
				if errors.Is(err, ErrNotModified) {
					if pastFirstPage {
						// A 304 MID-pagination is unusual (per-page ETag matched
						// on page N≥2 while earlier pages changed) and ends the
						// iteration with pages 1..N-1 only — leave a trace so a
						// truncation here is diagnosable (summary/18 audit).
						c.logger.Debug("304 on a non-first page ended pagination early",
							"path", currentPath)
					}
					return // no new data, stop pagination
				}
				// 204 No Content (v0.20.6) is the legitimate empty-result
				// response GitHub returns for /contributors on empty or
				// 5,000+-contributor repos. Treat it like 304: end
				// iteration cleanly with zero items, no error surfaced
				// to the caller. Without this branch, every contributor
				// fetch on an empty repo would yield (zero, ErrNoContent)
				// to the caller, who would treat the error as a fatal
				// "exhausted retries" equivalent.
				if errors.Is(err, ErrNoContent) {
					return
				}
				// v0.20.19 (Fix K): GitHub's hard 1000-result
				// pagination cap on /releases and similar
				// endpoints returns 422 with body "Only the
				// first 1000 are available." End the iteration
				// cleanly with whatever pages we've already
				// yielded — no error surfaced to the caller.
				if errors.Is(err, ErrPaginationLimitExceeded) {
					// v0.27.39: the result set is TRUNCATED at the
					// platform's hard cap. Callers that treat the
					// listing as a complete universe (gap fill's
					// expected-numbers enumeration) would otherwise
					// silently under-detect — leave a loud trace.
					c.logger.Warn("pagination ended at the platform's hard result cap — result set is TRUNCATED",
						"path", currentPath)
					return
				}
				// A skip-class answer past the first page truncates the
				// listing: it is not a skip of the endpoint, whose pages
				// were just being read. v0.29.12 did this for an off-host
				// refusal (a redirect refused mid-walk); 0.30.3 for the
				// rest of the class (404, 410, 409, 451), because every
				// listing loop breaks on a skip and took the pages read as
				// the whole listing (worklist §16.11). On the first page it
				// stays the skip it was. A 304 or 204, and GitHub's own
				// pagination cap, ended the walk above.
				//
				// Except a 403 (operator, 2026-12-18): every page leases its
				// own key, and a key the forge refuses answers 403 while the
				// others read the repository; truncating would fail a long
				// listing on every cycle while that key is in the pool. It
				// stays the skip it was, with a WARN whose error names the
				// key (the worklist has the rest).
				if pastFirstPage && ClassifyError(err) == ClassSkip {
					if errors.Is(err, ErrForbidden) {
						c.logger.Warn("a later page of a listing answered 403: the listing ends here with the pages read, as before; if this repeats on readable repositories, the key named in the error is one the forge refuses",
							"path", RedactURLUserinfo(currentPath), "error", err)
					} else {
						// The wording names the cause (round 3, 3B-1): "after
						// page 1" read as a redirect problem for a page 5 404.
						err = fmt.Errorf("%w: a later page of the listing answered: %w", ErrListingTruncated, err)
					}
				}
				// v0.29.72: a page over the forge's request budget is asked
				// for again at the same item offset with fewer items.
				if stepDown && errors.Is(err, ErrPageTooSlow) {
					wasProbe := probedSize > 0
					if wasProbe {
						// That size is still over budget here: wait twice as
						// long before probing it again.
						probeWaits[probedSize] = waitFor(probedSize) * 2
						probedSize = 0
					}
					next, from, to, offset, ok, atFloor := stepDownPage(currentPath)
					if !ok {
						if atFloor && !floorPlain {
							// A degraded forge answers every request slowly,
							// so the floor gets the ordinary retry budget
							// before the listing fails (review round 2).
							c.logger.Warn("listing page exceeded the forge's time budget at the smallest page size — retrying it with the ordinary retry budget",
								"path", currentPath, "per_page", from, "error", err)
							// pageReadRetries is NOT reset here: the floor's
							// size cannot change, so a reset would let a page
							// alternating slow 502s and cut-off bodies be
							// re-fetched without bound (review round 3).
							floorPlain = true
							continue
						}
						if atFloor {
							// Unreachable while the fallback request runs
							// with the step-down off; a guard so a change
							// that breaks that fails the listing instead of
							// looping on the floor page forever.
							c.logger.Error("listing page exceeded the forge's time budget at the smallest page size, also on the ordinary retry budget — the listing is incomplete",
								"path", currentPath, "per_page", from, "error", err)
						} else {
							c.logger.Error("listing page exceeded the forge's time budget but its path has no page size to step down — the listing is incomplete",
								"path", currentPath, "error", err)
						}
						var zero T
						yield(zero, err)
						return
					}
					c.logger.Warn("listing page exceeded the forge's time budget — stepping the page size down",
						"path", currentPath, "per_page_from", from, "per_page_to", to, "item_offset", offset,
						"step_up_probe", wasProbe, "next_probe_after_pages", waitFor(from), "error", err)
					currentPath = next
					pagesAtSize = 0
					// GitLab continuations are built from basePath
					// (X-Next-Page), so the new size must live there too.
					basePath = setQueryParam(basePath, "per_page", strconv.Itoa(to))
					pastFirstPage = offset > 0
					// A smaller page is a different request, with a body a
					// fraction of the size: it gets a fresh read budget
					// (review round 4). Bounded: at one offset the size
					// only goes down, so at most one budget per rung. The
					// floor fallback (above) keeps its budget, because
					// there the size cannot change.
					pageReadRetries = 0
					continue
				}
				if floorPlain && errors.Is(err, ErrTransient) {
					c.logger.Error("listing page exceeded the forge's time budget at the smallest page size, and the ordinary retry budget too — the listing is incomplete",
						"path", currentPath, "error", err)
					err = fmt.Errorf("%w at the smallest page size: %w", ErrPageTooSlow, err)
				}
				var zero T
				yield(zero, err)
				return
			}
			floorPlain = false

			// v0.27.37 (summary/18 Phase 1g): the body decode runs
			// OUTSIDE Get's retry loop, so a mid-body RST_STREAM/
			// CANCEL from GitHub's edge used to surface here as a
			// terminal "decoding page" error and kill the whole job.
			// On force-full walks of the fleet's largest repos
			// (~10-15K sequential pages) that compounded to
			// near-certain failure per attempt — pytorch-class repos
			// could never complete. Retryable read failures now
			// re-fetch the SAME page on a fresh stream, after
			// forgetting the header-time-cached ETag (see forgetETag —
			// without that the retry gets 304 and truncates silently).
			var page []T
			decodeErr := json.NewDecoder(resp.Body).Decode(&page)
			resp.Body.Close()
			if decodeErr != nil {
				if isRetryableReadError(decodeErr) && pageReadRetries < maxPageReadRetries {
					pageReadRetries++
					c.forgetETag(currentPath)
					c.logger.Warn("page body read failed, retrying on a fresh stream",
						"path", currentPath, "attempt", pageReadRetries, "error", decodeErr)
					continue
				}
				// PR #224 review: a probe is optional — the size the walk
				// came from was serving — so a probe whose body cannot be
				// read (a cut body is a size-related failure, like an
				// over-budget answer) is a failed probe: back to that size
				// at the same offset, with the probed size's wait doubled.
				// A malformed body, or a cut body with no probe in flight,
				// stays terminal as before.
				if probedSize > 0 && isRetryableReadError(decodeErr) {
					if back, from, to, offset, ok, _ := stepDownPage(currentPath); ok {
						probeWaits[probedSize] = waitFor(probedSize) * 2
						c.logger.Warn("listing walk's larger-page probe's body could not be read — the probe failed; back to the smaller page size",
							"path", currentPath, "per_page_from", from, "per_page_to", to, "item_offset", offset,
							"read_retries", pageReadRetries, "next_probe_after_pages", waitFor(probedSize), "error", decodeErr)
						probedSize = 0
						// Get cached the probe's ETag when its headers
						// arrived; its body was never stored, and a walk
						// that succeeds never runs the failed job's
						// ForgetRepoETags, so forget it here (re-review of
						// this fix: a replay would 304 and truncate).
						c.forgetETag(currentPath)
						currentPath = back
						basePath = setQueryParam(basePath, "per_page", strconv.Itoa(to))
						// pagesAtSize is already 0: the probe was issued
						// with it reset, and nothing counts before decode.
						pageReadRetries = 0 // a smaller page is a different request (round 4)
						continue
					}
				}
				var zero T
				if isRetryableReadError(decodeErr) {
					yield(zero, fmt.Errorf("decoding page after %d read retries: %w: %w", maxPageReadRetries, decodeErr, ErrTransient))
				} else {
					yield(zero, fmt.Errorf("decoding page: %w", decodeErr))
				}
				return
			}
			pageReadRetries = 0
			// A probe counts as served only once its body decodes: a cut
			// body re-fetched into an over-budget answer is a failed probe
			// and must double its size's wait (review round 5).
			if probedSize > 0 {
				delete(probeWaits, probedSize) // that size is served again
				probedSize = 0
			}

			if observe, ok := ctx.Value(ctxKeyPageObserver{}).(func(string)); ok && observe != nil {
				observe(currentPath)
			}
			for _, item := range page {
				if !yield(item, nil) {
					return
				}
			}

			next, nerr := nextPage(resp, basePath, c.baseURL)
			if nerr != nil {
				// v0.29.12: a continuation that is refused (off-host, or
				// outside the base path) or does not parse stops the walk
				// LOUDLY, and as ErrListingTruncated when refused — the pages
				// after this one were never listed, so the endpoint must fail
				// rather than be skipped with last_collected advancing.
				if errors.Is(nerr, ErrOffHostRefused) {
					nerr = fmt.Errorf("%w: %w", ErrListingTruncated, nerr)
					c.logger.Error("pagination stopped — the next-page link leaves this client's API host, scheme or base path, so no API key is sent there; the listing is incomplete",
						"path", currentPath, "error", nerr)
				} else {
					c.logger.Error("pagination stopped — the next-page link could not be used; the listing is incomplete",
						"path", currentPath, "error", nerr)
				}
				var zero T
				yield(zero, nerr)
				return
			}
			if next != "" && next == currentPath {
				// 0.29.334: a continuation that names the page just read
				// would be read again without end.
				nerr := fmt.Errorf("%w: the next page is the page just read", ErrListingTruncated)
				c.logger.Error("pagination stopped — the next-page link names the page just read; the listing is incomplete",
					"path", currentPath, "error", nerr)
				var zero T
				yield(zero, nerr)
				return
			}
			// A stepped walk probes the next larger size at the first
			// offset that size divides, once it has waited waitFor(size) pages.
			if stepDown && next != "" {
				pagesAtSize++
				cur, _, _ := parsePage(currentPath)
				if up := stepUpSize(cur, startSize); up > 0 && pagesAtSize >= waitFor(up) {
					if upPath, offset, ok := resizePage(next, up); ok {
						c.logger.Info("listing walk is stepping the page size back up — probing the next larger size",
							"path", upPath, "per_page_from", cur, "per_page_to", up, "item_offset", offset,
							"pages_waited", pagesAtSize)
						next = upPath
						basePath = setQueryParam(basePath, "per_page", strconv.Itoa(up))
						probedSize = up
						pagesAtSize = 0
					}
				}
			}
			currentPath = next
			pastFirstPage = true
		}
	}
}

// ensurePerPage adds per_page=100 if not already present.
func ensurePerPage(path string) string {
	if strings.Contains(path, "per_page=") {
		return path
	}
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	return path + sep + "per_page=100"
}

// PaginateGitHub yields items from a paginated GitHub API endpoint.
// GitHub uses Link headers for pagination.
func PaginateGitHub[T any](ctx context.Context, c *HTTPClient, path string) iter.Seq2[T, error] {
	return paginate[T](ctx, c, path, nextPageGitHub)
}

// PaginateGitLab yields items from a paginated GitLab API endpoint.
// GitLab uses X-Next-Page or Link headers.
func PaginateGitLab[T any](ctx context.Context, c *HTTPClient, path string) iter.Seq2[T, error] {
	return paginate[T](ctx, c, path, nextPageGitLab)
}

func setQueryParam(path, key, value string) string {
	base := path
	query := ""
	if idx := strings.IndexByte(path, '?'); idx >= 0 {
		base = path[:idx]
		query = path[idx+1:]
	}

	// Remove existing key= param.
	parts := strings.Split(query, "&")
	var filtered []string
	for _, p := range parts {
		if p != "" && !strings.HasPrefix(p, key+"=") {
			filtered = append(filtered, p)
		}
	}
	filtered = append(filtered, key+"="+value)
	return base + "?" + strings.Join(filtered, "&")
}

// jitteredBackoff returns a capped exponential backoff with random jitter,
// used by 403-with-rate-limit-body fallback paths that lack an authoritative
// Retry-After or X-RateLimit-Reset to honor. Caps at 64s + jitter so a
// pathological loop on a permanent 403 doesn't burn a worker for hours.
func jitteredBackoff(attempt int) time.Duration {
	base := time.Duration(1<<min(attempt, 6)) * time.Second // 1s..64s
	jitter := time.Duration(rand.IntN(int(base/2) + 1))
	return base + jitter
}

// truncateBody returns the first n bytes of a response body for logging,
// stripping HTML tags and collapsing whitespace for readability.
func truncateBody(body string, n int) string {
	// Strip HTML tags for cleaner log output.
	var clean strings.Builder
	inTag := false
	for _, r := range body {
		switch {
		case r == '<':
			inTag = true
		case r == '>':
			inTag = false
		case !inTag && r != '\r':
			if r == '\n' || r == '\t' {
				r = ' '
			}
			clean.WriteRune(r)
		}
	}
	s := strings.Join(strings.Fields(clean.String()), " ")
	if len(s) > n {
		return s[:n] + "..."
	}
	return s
}

func parseRetryAfter(resp *http.Response) time.Duration {
	ra := resp.Header.Get("Retry-After")
	if ra == "" {
		return 60 * time.Second
	}
	if secs, err := strconv.Atoi(ra); err == nil {
		return time.Duration(secs) * time.Second
	}
	return 60 * time.Second
}
