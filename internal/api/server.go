// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package api provides a REST API for Aveloxis data access.
// Started via `aveloxis api` as a separate process from the collection scheduler.
// The web GUI and monitoring dashboard call this API for repo statistics.
//
// Endpoints:
//
//	GET /api/v1/repos/{repoID}/stats    — gathered vs metadata counts for one repo
//	GET /api/v1/repos/stats?ids=1,2,3   — batch stats for multiple repos
//	GET /api/v1/repos/{repoID}/sbom?format=cyclonedx|spdx — download SBOM
//	GET /api/v1/health                   — health check
package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aveloxis/aveloxis/internal/admin"
	"github.com/aveloxis/aveloxis/internal/capacity"
	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/httpserver"
	"github.com/aveloxis/aveloxis/internal/mailer"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// Server is the Aveloxis REST API server.
type Server struct {
	store *db.PostgresStore
	// sessionIdle is Options.SessionIdle: the "recent sign-in" bound of a
	// sensitive change (ASVS V7.5.1, 0.29.113).
	sessionIdle time.Duration
	logger      *slog.Logger
	mux         *http.ServeMux
	limiter     *rateLimiter   // v0.27.0: nil only when construction failed
	auth        *authenticator // v0.27.1: Bearer sessions + repo scope
	cmpCache    *compareCache  // v0.27.2: 60s TTL for hot compare responses
	homeCache   homeReposCache // v0.27.4 + v0.29.0: per-user cache, stale-while-revalidate

	// v0.29.0: the home-repos loader seam (defaults to
	// store.GetHomeRepos at construction; a bare test Server injects a
	// fake so the stale-while-revalidate cache is behaviorally
	// testable — the sharedWithMeStore precedent).
	homeLoader func(ctx context.Context, userID, limit int) ([]db.HomeRepo, error)

	// v0.27.20 per-add approval: optional mailer for add-request
	// notifications + the auto-approve limit for the portal repo-add
	// endpoint. Both zero-valued when unconfigured.
	mailer              *mailer.Mailer
	autoApproveAddLimit int
	ghAPIBase           string // github.base_url, normalised; travels with every org registration

	// v0.27.82: narrow seam for the shared-link auto-add in
	// authorizeRepo (set to the store at construction; nil in bare
	// test Servers, which fail closed to the 403).
	sharedWithMe sharedWithMeStore
	// scopeHelp reads what an API token's out-of-scope refusal says (the
	// repository's URL, the owner's groups; v0.29.86).
	scopeHelp scopeHelpStore
	// newDayWindow wakes RunCapacity when the meter opens a UTC-day window
	// (v0.29.89); nil without a store.
	newDayWindow chan struct{}
	// capacityMaint is what RunCapacity prunes (the store; a test fake).
	capacityMaint capacityMaintenance
	autoAdds      *autoAddLimiter // v0.29.82: the per-user cap on Shared-with-Me auto-adds
	refusals      *refusalLog     // ASVS review G5: refusals logged once a minute per user and kind

	// accounts serves /me's account fields; the store, or a fake.
	accounts accountStore
	// admin is the administrative service this process adapts (stage 1 of
	// summary/59): groups, additions, approvals, roles, forge-ID adoption
	// and the account e-mail flow. nil in a bare test Server.
	admin *admin.Service

	// v0.27.59 (repo count) → v0.27.77 (full fleet payload): 60s
	// stale-on-error cache for GET /public/stats — repos, commits,
	// issues, PRs, contributors.
	publicStats *publicStatsCache

	// v0.27.61: general 60s body cache for per-repo read endpoints
	// (contributor elsewhere, new repos; top contributors moved to the
	// collection-generation cache in v0.29.71, then to pageCache in
	// v0.29.73). Same shape as cmpCache; separate instance
	// so a compare-traffic flood can't evict these bodies (both maps are
	// bounded at 1000).
	respCache *compareCache

	// v0.29.71 (O11 option 4): each compare entity's series cached under
	// the entities' collection generation (collection_cache.go). The
	// repository page's own answers moved to pageCache in v0.29.73.
	seriesCache *collectionCache

	// v0.29.73: the repository-page response cache (repo_page_cache.go)
	// and the state read it is validated against (store.RepoCacheStates;
	// a seam so the cache is testable without a database).
	pageCache      *repoPageCache
	repoStates     func(ctx context.Context, repoIDs []int64) (map[int64]db.RepoCacheState, error)
	rewarmInterval time.Duration
	requestTimeout time.Duration   // http_timeout_seconds, bounds each re-warm request
	lifetime       context.Context // the process's stop ends a leader's detached run (BindLifetime; nil = none)
	frontEndSecret string          // api.front_end_secret; empty = every request counted

	// 0.29.122 (D2): the saved re-warm list (aveloxis_ops.page_cache_replay)
	// and what the last save wrote — each request and its cost in
	// milliseconds — so each pass writes only the difference. claimReplay
	// takes the list for this process (one owner per database, A1);
	// replayStore is the claimed list, nil when another process owns it.
	// Read and written by the re-warm goroutine alone.
	claimReplay       func(ctx context.Context) (pageReplayStore, func(), error)
	replayStore       pageReplayStore
	replayRelease     func()      // the claimed list's release (runs once)
	replayClaim       replayClaim // the last claim's outcome, so each change is logged once
	replaySaveFailing bool        // the last save failed (its WARN is logged once per run)
	savedReplay       map[db.PageCacheReplayKey]int64
	stopTimeout       time.Duration // Options.StopTimeout: a stop's bound on the list's last save

	// The re-warm's last pass (D4, 0.29.123): written by the re-warm, read
	// by the administrator's cache view.
	rewarmMu         sync.Mutex
	rewarmLast       rewarmPassStats
	savedReplayCount int // len(savedReplay) as last saved or loaded (savedReplay itself is the re-warm goroutine's)
}

// pageReplayStore is the saved re-warm list's store (a seam: tests use an
// in-memory one). Held reports whether its lock is still held — false once
// the lock's database session ended.
type pageReplayStore interface {
	LoadPageCacheReplay(ctx context.Context) ([]db.PageCacheReplayRow, error)
	SavePageCacheReplay(ctx context.Context, upserts []db.PageCacheReplayRow, deletes []db.PageCacheReplayKey) error
	Held() bool
}

// replayClaim is the last outcome of claiming the saved re-warm list.
type replayClaim int

const (
	replayUnclaimed     replayClaim = iota // never tried
	replayOwned                            // this process holds it
	replayHeldElsewhere                    // another api process holds it
	replayClaimFailed                      // the claim itself failed
	replayLost                             // held, then its session ended
)

// New creates an API server with default middleware options
// (rate limiting active with defaults, LAN exempt, no CORS origins).
// Kept for tests and backward compatibility; runAPI uses
// NewWithOptions with the aveloxis.json `api` block.
func New(store *db.PostgresStore, logger *slog.Logger) *Server {
	s, _ := NewWithOptions(store, logger, Options{ExemptCIDRs: DefaultExemptCIDRs})
	return s
}

// NewWithOptions creates an API server whose Handler routes every
// request through the CORS + rate-limit middleware chain (v0.27.0 —
// plan: summary/api-analytics-plan-2026-07-10.md).
func NewWithOptions(store *db.PostgresStore, logger *slog.Logger, opts Options) (*Server, error) {
	if logger == nil {
		// A server built without a sink (tests): every log call still has a
		// logger, none of them a nil dereference (Copilot PR #249, second
		// round: the page cache's leader WARN was the first such call on a
		// path a caller's disconnect reaches).
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	s := &Server{store: store, logger: logger, mux: http.NewServeMux(),
		mailer: opts.Mailer, autoApproveAddLimit: opts.AutoApproveAddLimit,
		ghAPIBase:    platform.GitHubAPIBaseOrPublic(opts.GitHubAPIBase),
		sharedWithMe: store}
	s.homeLoader = store.GetHomeRepos
	if store != nil { // a nil store in an interface is non-nil and panics when called
		s.scopeHelp = store
	}
	s.seriesCache = newCollectionCache()
	s.pageCache = newRepoPageCache(opts.ResponseCacheBytes)
	// A method value of a nil store is a non-nil func that panics when
	// called: a Server without a database has no state reader, so the
	// cache answers live (cachedRepoGET's guard).
	if store != nil {
		s.repoStates = store.RepoCacheStates
		s.accounts = store
		s.claimReplay = func(ctx context.Context) (pageReplayStore, func(), error) {
			list, err := store.ClaimPageCacheReplay(ctx)
			if err != nil {
				return nil, nil, err
			}
			return list, list.Release, nil
		}
	}
	if store != nil {
		adminOpts := admin.Options{GitHubAPIBase: opts.GitHubAPIBase, GitLabAPIBase: opts.GitLabAPIBase, AutoApproveAddLimit: opts.AutoApproveAddLimit, SPAURL: opts.SPAURL, SessionIdle: opts.SessionIdle}
		if opts.Mailer != nil { // a nil *Mailer must not become a non-nil interface
			adminOpts.Mailer = opts.Mailer
		}
		s.admin = admin.New(store, adminOpts, apiHooks{s}, logger)
	}
	s.rewarmInterval = opts.RewarmInterval
	s.requestTimeout = opts.RequestTimeout
	s.stopTimeout = opts.StopTimeout
	s.frontEndSecret = opts.FrontEndSecret
	// SR-10: the effective values, after the zero defaults.
	// Neither cache ages its answers (D6, 0.29.120): each is valid until
	// its repositories change, so no TTL is reported.
	logger.Info("API collection cache", "max_entries", collectionCacheMaxEntries,
		"valid_until", "a member's next collection or data_changed_at stamp")
	logger.Info("API repository page cache", "max_bytes", s.pageCache.maxBytes,
		"kept_without_budget", s.pageCache.keptWithoutBudget(), // per pool at max_bytes=0: /timeseries + /contributors/top, and /metric-series
		"kept_pools", s.pageCache.keptPools(),
		"rewarm_interval", s.rewarmInterval,
		"front_end_secret_set", s.frontEndSecret != "", // never the value
		"source", "api.response_cache_mb, api.cache_rewarm_seconds")
	s.mux.HandleFunc("GET /api/v1/health", s.handleHealth)
	// v0.27.59/v0.27.77: the landing page's public fleet stats — on
	// the publicPaths allowlist (auth.go); 60s stale-on-error cache.
	s.publicStats = newPublicStatsCache(time.Minute, func() (db.PublicFleetStats, error) {
		return store.GetPublicFleetStats(context.Background())
	})
	s.mux.HandleFunc("GET /api/v1/public/stats", s.handlePublicStats)
	s.mux.HandleFunc("GET /api/v1/mailing-list/stats", s.handleMailingListStats)
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/stats", s.handleRepoStats)
	s.mux.HandleFunc("GET /api/v1/repos/stats", s.handleRepoStatsBatch)
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/sbom", s.cachedRepoGET(pageExact, s.handleSBOMDownload))
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/timeseries", s.cachedRepoGET(pageExactKept, s.handleTimeSeries))
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/metric-series", s.cachedRepoGET(pageSeriesKept, s.handleRepoMetricSeries))
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/licenses", s.cachedRepoGET(pageExact, s.handleLicenses))
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/scancode-licenses", s.cachedRepoGET(pageExact, s.handleScancodeLicenses))
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/scancode-files", s.cachedRepoGET(pageExact, s.handleScancodeFiles))
	// v0.29.60: the supply-chain package view (package-centred findings).
	s.mux.HandleFunc("GET /api/v1/supply-chain/packages", s.handleSupplyChainPackages)
	s.mux.HandleFunc("GET /api/v1/supply-chain/packages/{ecosystem}/{name...}", s.handleSupplyChainPackage)
	// v0.23.10 — list-of-identities + affiliation-breakdown over an
	// operator-supplied time window. Nested under contributions/ so the
	// paths don't collide with the Augur-compatible
	// /api/v1/repos/{repoID}/contributors metric (which returns
	// aggregated counts per Augur's swagger spec). The two endpoints
	// share a single SQL CTE on the store side (contributorsInWindowCTE)
	// so they can never drift on the definition of "contribution."
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/contributions/identities", s.cachedRepoGET(pageEnriched, s.handleRepoContributors))
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/contributions/affiliations", s.cachedRepoGET(pageEnriched, s.handleRepoAffiliations))
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/contributions/coverage", s.cachedRepoGET(pageEnriched, s.handleRepoContributionsCoverage))
	s.mux.HandleFunc("GET /api/v1/repos/search", s.handleRepoSearch)
	// v0.29.73: may this caller read this repository? (204/401/403, no data)
	s.mux.HandleFunc("GET /api/v1/authz/repos/{repoID}", s.handleRepoAuthz)
	// v0.27.2 — comparison analytics (plan §4): metric catalog
	// (docs-as-data), ≤7-entity temporal + snapshot comparison,
	// three-class entity picker search.
	s.mux.HandleFunc("GET /api/v1/metrics", s.handleMetricsCatalog)
	s.mux.HandleFunc("GET /api/v1/compare", s.handleCompare)
	s.mux.HandleFunc("GET /api/v1/compare/snapshot", s.handleCompareSnapshot)
	s.mux.HandleFunc("GET /api/v1/entities/search", s.handleEntitiesSearch)
	// v0.27.3 — portal + admin endpoints for the SPA pages. ALWAYS
	// require a Bearer identity (admin routes require admin), even
	// while api.require_auth is off for the read endpoints.
	s.mux.HandleFunc("GET /api/v1/me", s.handleMe)
	s.mux.HandleFunc("POST /api/v1/me/email", s.handleMeEmail)
	// 0.29.113 (ASVS V7.5.2, V7.4.5): an account's sessions, listed and ended.
	s.mux.HandleFunc("GET /api/v1/me/sessions", s.handleMeSessions)
	s.mux.HandleFunc("POST /api/v1/me/sessions/revoke", s.handleMeSessionsRevoke)
	s.mux.HandleFunc("POST /api/v1/admin/users/{userID}/sessions/revoke", s.handleAdminUserSessionsRevoke)
	s.mux.HandleFunc("POST /api/v1/me/email/confirm", s.handleMeEmailConfirm)
	s.mux.HandleFunc("GET /api/v1/groups", s.handleGroupsList)
	s.mux.HandleFunc("POST /api/v1/groups", s.handleGroupCreate)
	s.mux.HandleFunc("GET /api/v1/groups/{groupID}/repos", s.handleGroupRepos)
	s.mux.HandleFunc("POST /api/v1/groups/{groupID}/repos", s.handleGroupAddRepo)
	// 2026-07-21 — the group page's "Organizations tracked in this
	// group" section (read-only; registration stays on the POST above
	// with kind=org).
	s.mux.HandleFunc("GET /api/v1/groups/{groupID}/orgs", s.handleGroupOrgs)
	s.mux.HandleFunc("GET /api/v1/admin/users", s.handleAdminUsers)
	s.mux.HandleFunc("POST /api/v1/admin/users/{userID}/admin", s.handleAdminSetUserAdmin)
	s.mux.HandleFunc("POST /api/v1/admin/groups/{groupID}/reject", s.handleAdminGroupReject)
	// v0.27.20 per-add approval queue (summary/15).
	s.mux.HandleFunc("GET /api/v1/groups/{groupID}/pending-adds", s.handleGroupPendingAdds)
	s.mux.HandleFunc("GET /api/v1/admin/forge-id-changes", s.handleAdminForgeIDChanges)               // v0.29.63
	s.mux.HandleFunc("POST /api/v1/admin/forge-id-changes/{repoID}/adopt", s.handleAdminForgeIDAdopt) // v0.29.63
	s.mux.HandleFunc("GET /api/v1/admin/add-requests", s.handleAdminAddRequests)
	// v0.29.82: sign-out ends the API session token (the ASVS review).
	s.mux.HandleFunc("POST /api/v1/auth/logout", s.handleLogout)
	// v0.29.82: operator-issued API tokens (aveloxis-gui's admin page).
	s.mux.HandleFunc("GET /api/v1/admin/api-tokens", s.handleAdminAPITokens)
	s.mux.HandleFunc("POST /api/v1/admin/api-tokens", s.handleAdminAPITokenGrant)
	s.mux.HandleFunc("POST /api/v1/admin/api-tokens/{tokenID}/revoke", s.handleAdminAPITokenRevoke)
	s.mux.HandleFunc("GET /api/v1/admin/api-token-settings", s.handleAdminAPITokenSettings)
	s.mux.HandleFunc("POST /api/v1/admin/api-token-settings", s.handleAdminAPITokenSettingsUpdate)
	// v0.29.89 (summary/53) — the Capacity page; removing a repository
	// from one of the caller's groups (how an account makes room).
	s.mux.HandleFunc("GET /api/v1/admin/capacity", s.handleAdminCapacity)
	s.mux.HandleFunc("GET /api/v1/admin/capacity/largest", s.handleAdminCapacityLargest)
	s.mux.HandleFunc("POST /api/v1/admin/capacity/quotas/{name}", s.handleAdminCapacityQuota)
	s.mux.HandleFunc("POST /api/v1/admin/capacity/contact", s.handleAdminCapacityContact)
	s.mux.HandleFunc("GET /api/v1/admin/capacity/accounts", s.handleAdminCapacityAccount)
	s.mux.HandleFunc("POST /api/v1/admin/capacity/accounts/{userID}", s.handleAdminCapacityOverride)
	s.mux.HandleFunc("POST /api/v1/admin/capacity/signup-allowlist", s.handleAdminSignupAllowlistAdd)
	s.mux.HandleFunc("POST /api/v1/admin/capacity/signup-allowlist/remove", s.handleAdminSignupAllowlistRemove)
	s.mux.HandleFunc("POST /api/v1/groups/{groupID}/repos/{repoID}/remove", s.handleGroupRemoveRepo)
	s.mux.HandleFunc("POST /api/v1/admin/add-requests/{requestID}/{decision}", s.handleAdminAddRequestDecision)
	s.mux.HandleFunc("GET /api/v1/admin/monitor/stats", s.handleAdminMonitorStats)
	s.mux.HandleFunc("GET /api/v1/admin/monitor/queue", s.handleAdminMonitorQueue)
	// D4 (0.29.123): what the api's caches hold and whether it is current.
	s.mux.HandleFunc("GET /api/v1/admin/cache", s.handleAdminCache)
	s.mux.HandleFunc("GET /api/v1/admin/cache/repos", s.handleAdminCacheRepos)
	s.mux.HandleFunc("GET /api/v1/admin/cache/repos/{repoID}", s.handleAdminCacheRepo)
	// v0.27.14 — SPA monitor "Boost": pure reuse of store.PrioritizeRepo.
	s.mux.HandleFunc("POST /api/v1/admin/monitor/queue/{repoID}/prioritize", s.handleAdminPrioritizeRepo)
	// v0.27.4 — per-repo vulnerabilities + home-tab stars/activity.
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/vulnerabilities", s.cachedRepoGET(pageExact, s.handleRepoVulnerabilities))
	// 0.29.247: outside the page cache on purpose (advisory_routes.go).
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/vulnerability-scores", s.handleRepoVulnerabilityScores)
	s.mux.HandleFunc("GET /api/v1/vulnerability-settings", s.handleVulnerabilitySettings)
	s.mux.HandleFunc("GET /api/v1/advisories/{vulnID}", s.handleAdvisory)
	s.mux.HandleFunc("PUT /api/v1/repos/{repoID}/star", s.handleStarRepo)
	s.mux.HandleFunc("DELETE /api/v1/repos/{repoID}/star", s.handleStarRepo)
	// v0.27.85 — the repo page's star toggle reads its current state.
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/star", s.handleRepoStarState)
	s.mux.HandleFunc("GET /api/v1/home/repos", s.handleHomeRepos)
	// v0.27.62 — the "New Repositories" home feed (fleet + mine arms).
	s.mux.HandleFunc("GET /api/v1/home/new-repos", s.handleNewRepos)
	// v0.27.63 — collections (admin-curated groups-of-groups). Reads
	// for every authenticated user; mutations admin-only and
	// POST-everywhere (CORS Allow-Methods only advertises GET/POST).
	s.mux.HandleFunc("GET /api/v1/collections", s.handleCollectionsList)
	s.mux.HandleFunc("GET /api/v1/collections/{collectionID}", s.handleCollectionDetail)
	s.mux.HandleFunc("POST /api/v1/collections/{collectionID}/copy", s.handleCollectionCopy)
	// v0.27.70 — per-user collection stars (sort preference, mirrors
	// the repo-star PUT/DELETE pattern).
	s.mux.HandleFunc("PUT /api/v1/collections/{collectionID}/star", s.handleStarCollection)
	s.mux.HandleFunc("DELETE /api/v1/collections/{collectionID}/star", s.handleStarCollection)
	s.mux.HandleFunc("POST /api/v1/admin/collections", s.handleAdminCollectionCreate)
	s.mux.HandleFunc("POST /api/v1/admin/collections/{collectionID}", s.handleAdminCollectionUpdate)
	s.mux.HandleFunc("POST /api/v1/admin/collections/{collectionID}/delete", s.handleAdminCollectionDelete)
	s.mux.HandleFunc("POST /api/v1/admin/collections/{collectionID}/groups", s.handleAdminCollectionAddGroup)
	s.mux.HandleFunc("POST /api/v1/admin/collections/{collectionID}/groups/{groupID}/remove", s.handleAdminCollectionRemoveGroup)
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/scorecard", s.cachedRepoGET(pageExact, s.handleRepoScorecard))
	// v0.29.118 — the stored GitHub traffic history (aveloxis/aveloxis#234).
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/traffic", s.cachedRepoGET(pageExact, s.handleRepoTraffic))
	// v0.27.61 — ranked per-contributor activity for the repo page's
	// "Top contributors" card.
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/contributors/top", s.cachedRepoGET(pageEnrichedKept, s.handleTopContributors))
	// v0.27.64 — cross-repo contributor history (the v0.27.58 daily
	// tables): where-else matrix + person-level monthly view.
	s.mux.HandleFunc("GET /api/v1/repos/{repoID}/contributors/elsewhere", s.handleContributorsElsewhere)
	s.mux.HandleFunc("GET /api/v1/contributors/{cntrbID}/activity", s.handleContributorActivity)
	s.registerMetricRoutes()
	rl, err := newRateLimiter(opts)
	if err != nil {
		return nil, err
	}
	s.limiter = rl
	rl.uncounted = s.frontEndAuthorized
	rl.logger = s.logger
	// v0.29.89 (summary/53): the quotas in force, and the meter that counts
	// them; daily counts are shared through the store (RunCapacity).
	if store != nil {
		rl.policy = &capacityPolicy{store: store, now: time.Now, logger: s.logger}
		s.capacityMaint = store
		s.newDayWindow = make(chan struct{}, 1)
		rl.meter = capacity.NewMeter(capacity.MeterOptions{MaxWindows: maxTrackedIPs,
			Persister: requestCountsPersister{store: store},
			// A new UTC-day window saves promptly (RunCapacity) to learn the
			// shared total (ASVS review I4); never blocks a request.
			OnNewDayWindow: func() {
				select {
				case s.newDayWindow <- struct{}{}:
				default:
				}
			}})
	}
	s.autoAdds = newAutoAddLimiter()
	s.refusals = newRefusalLog(time.Now)
	s.auth = newAuthenticator(store, opts.RequireAuth, s.logger)
	s.sessionIdle = opts.SessionIdle
	s.cmpCache = &compareCache{m: map[string]compareCacheEntry{}}
	s.respCache = &compareCache{m: map[string]compareCacheEntry{}}
	return s, nil
}

// serverError answers a server-side failure: the cause goes to the log at
// ERROR with the handler's name, and the body is generic (worklist follow-up
// 4: handlers wrote the store's error text into 500 bodies — schema and host
// names a client cannot act on). Client-side refusals keep their own bodies.
func (s *Server) serverError(w http.ResponseWriter, r *http.Request, handler string, err error) {
	if httpserver.RequestEnded(r.Context(), err) {
		// The client left mid-request, or http_timeout_seconds fired (every
		// handler passes r.Context() to the store; the bound's WARN reports
		// a timeout — NET-6 review r2 F2): nobody is listening, and
		// refuseStoreError classifies the same event as Debug.
		s.logger.Debug("request ended before its handler finished", "handler", handler, "error", err)
		return
	}
	s.logger.Error("request failed", "handler", handler, "error", err)
	http.Error(w, "internal error; try again", http.StatusInternalServerError)
}

// Handler returns the HTTP handler (requestChain).
func (s *Server) Handler() http.Handler {
	return requestChain(s.limiter, s.auth, s.mux)
}

// requestChain is the order every request passes through: CORS outermost
// (preflights are never rate-limited), then identify (the Bearer token is
// resolved once, v0.29.82), then the rate limiter (which reads that answer:
// a valid session is not counted, an API token has its own hourly
// allowance), then Bearer auth + scope, then the routes.
func requestChain(rl *rateLimiter, a *authenticator, next http.Handler) http.Handler {
	return secureHeaders(rl.cors(a.identify(rl, rl.middleware(a.middleware(rl, next)))))
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, r, map[string]string{"status": "ok", "version": db.ToolVersion})
}

// handleMailingListStats (v0.25.7, #11) surfaces the mailing-list collection
// coverage rollup over the REST API.
func (s *Server) handleMailingListStats(w http.ResponseWriter, r *http.Request) {
	st, err := s.store.MailingListStats(r.Context())
	if err != nil {
		s.serverError(w, r, "handleMailingListStats", err)
		return
	}
	s.writeJSON(w, r, st)
}

func (s *Server) handleRepoStats(w http.ResponseWriter, r *http.Request) {
	repoID, ok := s.repoFromPath(w, r)
	if !ok {
		return
	}
	stats, err := s.store.GetRepoStats(r.Context(), repoID)
	if err != nil {
		s.serverError(w, r, "handleRepoStats", err)
		return
	}
	s.writeJSON(w, r, stats)
}

func (s *Server) handleRepoStatsBatch(w http.ResponseWriter, r *http.Request) {
	idsParam := r.URL.Query().Get("ids")
	if idsParam == "" {
		http.Error(w, "ids parameter required (comma-separated repo IDs)", http.StatusBadRequest)
		return
	}
	var ids []int64
	for _, raw := range strings.Split(idsParam, ",") {
		id, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
		if err != nil || id <= 0 {
			// N23 (stage 1b): an entry that is not a repository id is a
			// 400, never skipped — a skipped typo read as a shorter list.
			http.Error(w, "invalid repo_id in ids", http.StatusBadRequest)
			return
		}
		ids = append(ids, id)
	}
	// v0.28.10 (Copilot round 7): the batch is bounded — its queueless
	// fallback runs live aggregates for gone repos, so an uncapped id
	// list was an unbounded-cost surface. 500 comfortably covers every
	// real caller (monitor 200/page, group pages 100/page); the store
	// clamps as backstop (v0.27.65 pattern), this 400 is the honest UX.
	if len(ids) > db.RepoStatsBatchMaxIDs {
		http.Error(w, fmt.Sprintf("at most %d ids per request", db.RepoStatsBatchMaxIDs), http.StatusBadRequest)
		return
	}
	// A non-administrator reads only its groups here, API token or session
	// (v0.29.86 for tokens; ASVS review G1b for sessions: 500 ids a call
	// bypassed the auto-add cap a session's single-repository view goes
	// through). Out-of-scope ids are left out of the answer. An
	// administrator's session, and a caller without an identity (an exempt
	// network, the cache warm), are unscoped.
	if info, ok := callerIdentity(w, r); ok && !info.IsAdmin {
		in := ids[:0]
		for _, id := range ids {
			if info.Scope[id] {
				in = append(in, id)
			}
		}
		ids = in
		if len(ids) == 0 {
			s.writeJSON(w, r, map[int64]*db.RepoStats{})
			return
		}
	}
	stats, err := s.store.GetRepoStatsBatch(r.Context(), ids)
	if err != nil {
		s.serverError(w, r, "handleRepoStatsBatch", err)
		return
	}
	s.writeJSON(w, r, stats)
}

// handleSBOMDownload generates and returns an SBOM for a repo.
// Query param: format=cyclonedx (default) or format=spdx
func (s *Server) handleSBOMDownload(w http.ResponseWriter, r *http.Request) {
	repoID, ok := s.repoFromPath(w, r)
	if !ok {
		return
	}
	args := parseSBOMArgs(r)

	var sbomFormat collector.SBOMFormat
	var filename string
	switch args.format {
	case sbomDefaultFormat:
		sbomFormat = collector.FormatCycloneDX
		// *.cdx.json is CycloneDX's recognized filename convention.
		filename = fmt.Sprintf("sbom-repo-%d.cdx.json", repoID)
	case "spdx":
		sbomFormat = collector.FormatSPDX
		// *.spdx.json is the SPDX 2.3 §4.4 suggested naming convention
		// ("easy to recognize in a file system without opening the file").
		filename = fmt.Sprintf("sbom-repo-%d.spdx.json", repoID)
	default:
		http.Error(w, "format must be 'cyclonedx' or 'spdx'", http.StatusBadRequest)
		return
	}

	withVulns := args.withVulns

	// v0.27.46 (summary/19 P3, decision #3): the full scoped document
	// is the default; ?scope=runtime filters to the shipped surface.
	var sbomOpts collector.SBOMOptions
	switch args.scope {
	case "", "all":
	case "runtime":
		sbomOpts.RuntimeOnly = true
		filename = strings.Replace(filename, ".cdx.json", "-runtime.cdx.json", 1)
		filename = strings.Replace(filename, ".spdx.json", "-runtime.spdx.json", 1)
	default:
		http.Error(w, "scope must be 'all' or 'runtime'", http.StatusBadRequest)
		return
	}

	data, err := collector.GenerateSBOMWithOptions(r.Context(), s.store, repoID, sbomFormat, sbomOpts)
	if errors.Is(err, db.ErrRepoNotFound) {
		// An admin's scope admits any id, so the generator is the first to
		// learn the repository does not exist (batch 5b review round 1).
		http.Error(w, "repo not found", http.StatusNotFound)
		return
	}
	if err != nil {
		s.serverError(w, r, "handleSBOMDownload", err)
		return
	}

	// v0.27.4: annotate the CURRENT SBOM with the repo's unresolved
	// findings. CycloneDX gets its native vulnerabilities array
	// (affects.ref = component purl/bom-ref); SPDX (v0.27.46) gets
	// package-level SECURITY/advisory externalRefs — the 2.3 spec's
	// conformant vehicle, replacing the old 400.
	if withVulns {
		vulns, verr := s.store.GetRepoVulnerabilities(r.Context(), repoID)
		if verr != nil {
			s.serverError(w, r, "handleSBOMDownload", verr)
			return
		}
		if sbomFormat == collector.FormatCycloneDX {
			data, err = collector.AnnotateCycloneDXWithVulns(data, vulns)
		} else {
			data, err = collector.AnnotateSPDXWithVulns(data, vulns)
		}
		if err != nil {
			s.serverError(w, r, "handleSBOMDownload", err)
			return
		}
		filename = strings.Replace(filename, ".cdx.json", "-with-vulns.cdx.json", 1)
		filename = strings.Replace(filename, ".spdx.json", "-with-vulns.spdx.json", 1)
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, filename))
	w.Write(data)
}

func (s *Server) handleTimeSeries(w http.ResponseWriter, r *http.Request) {
	repoID, ok := s.repoFromPath(w, r)
	if !ok {
		return
	}
	// Default window: from two years before the week anchor (the UTC
	// Monday, 0.29.120) with no upper bound, so the cached answer lasts the
	// week (pageWindows keys it by that window). Both ends overridable via
	// ?since=YYYY-MM-DD and ?until=YYYY-MM-DD (inclusive); an invalid value
	// is a 400 (D7, stage 1b; it fell back to the default before).
	// parseWindow is the contributions routes' reader too, and its queryDay
	// is the cache key's (PR #226 review 5403959037).
	since, until, err := parseWindow(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	// Cached by the route's cachedRepoGET (pageExactKept; v0.29.73), which
	// replaced the v0.29.71 collection-generation cache here.
	ts, err := s.store.GetRepoTimeSeries(r.Context(), repoID, since, until)
	if err != nil {
		s.serverError(w, r, "handleTimeSeries", err)
		return
	}
	s.writeJSON(w, r, ts)
}

func (s *Server) handleRepoSearch(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query().Get("q")
	if q == "" {
		http.Error(w, "q parameter required", http.StatusBadRequest)
		return
	}
	repos, err := s.store.SearchRepos(r.Context(), q, 20)
	if err != nil {
		s.serverError(w, r, "handleRepoSearch", err)
		return
	}
	// v0.27.4: annotate star state when the caller presented a Bearer
	// identity, so the GUI renders the correct toggle on search rows.
	if info, ok := callerIdentity(w, r); ok {
		starred, serr := s.store.GetUserStarredRepoIDs(r.Context(), info.UserID)
		if serr != nil {
			// 0.29.335: the rows are still answered, without their stars,
			// and the failure is said (it was dropped).
			httpserver.LogFailure(r.Context(), s.logger, slog.LevelWarn, serr,
				"repository search: the caller's stars could not be read — results are shown without them",
				"user_id", info.UserID, "error", serr)
		}
		if serr == nil {
			for i := range repos {
				repos[i].Starred = starred[repos[i].ID]
			}
		}
	}
	s.writeJSON(w, r, repos)
}

func (s *Server) handleLicenses(w http.ResponseWriter, r *http.Request) {
	repoID, ok := s.repoFromPath(w, r)
	if !ok {
		return
	}
	// v0.27.46 (summary/19 P3, decision #8): ?scope=runtime filters
	// to runtime-scope deps — the compliance-relevant set. Default is
	// all deps (pre-v0.27.46 behavior); the GUI defaults its VIEW to
	// runtime via this parameter.
	runtimeOnly := false
	switch scope := r.URL.Query().Get("scope"); scope {
	case "", "all":
	case "runtime":
		runtimeOnly = true
	default:
		http.Error(w, "scope must be 'all' or 'runtime'", http.StatusBadRequest)
		return
	}
	licenses, err := s.store.GetRepoLicensesScoped(r.Context(), repoID, runtimeOnly)
	if err != nil {
		s.serverError(w, r, "handleLicenses", err)
		return
	}
	// v0.27.4: `scanned` lets the GUI distinguish "dependency analysis
	// hasn't run yet" from "this repository declares no dependencies".
	scanned, err := s.store.HasDependencyData(r.Context(), repoID)
	if err != nil {
		// Served as "not scanned"; never cached (v0.29.73).
		s.partialAnswer(r, err, "dependency-data probe failed — licenses served as not scanned", "repo_id", repoID, "error", err)
	}
	// 0.29.198: how many dependencies are outside the table because the
	// registry was never asked about their licence. Not part of "Unknown".
	leftOut, lerr := s.store.CountRepoLicenseRowsLeftOut(r.Context(), repoID, runtimeOnly)
	resp := map[string]any{
		"scanned":  scanned,
		"scope":    map[bool]string{true: "runtime", false: "all"}[runtimeOnly],
		"licenses": licenses,
	}
	if lerr != nil {
		// Served without the count, and not cached: absent is "not known",
		// a 0 would say every dependency is in the table.
		s.partialAnswer(r, lerr, "licence left-out count failed", "repo_id", repoID, "error", lerr)
	} else {
		resp["left_out"] = leftOut
	}
	s.writeJSON(w, r, resp)
}

// handleScancodeLicenses returns source code license detections from ScanCode.
// Response includes per-license file counts, copyrights, and scan metadata.
func (s *Server) handleScancodeLicenses(w http.ResponseWriter, r *http.Request) {
	repoID, ok := s.repoFromPath(w, r)
	if !ok {
		return
	}

	licenses, err := s.store.GetScancodeSourceLicenses(r.Context(), repoID)
	if err != nil {
		s.partialAnswer(r, err, "failed to get scancode licenses", "repo_id", repoID, "error", err)
	}
	copyrights, err := s.store.GetScancodeCopyrights(r.Context(), repoID)
	if err != nil {
		s.partialAnswer(r, err, "failed to get scancode copyrights", "repo_id", repoID, "error", err)
	}

	// v0.21.0 — Freshness fields surface the cadence/run state of
	// the decoupled ScancodeWorker. Web UI uses these to render
	// "Last run YYYY-MM-DD" above the per-file table. NULL
	// last_run on the repos row means scancode hasn't yet run for
	// this repo and the dashboard should say "Not yet run" instead
	// of "Loading...".
	lastRun, scancodeVer, err := s.store.ScancodeFreshness(r.Context(), repoID)
	if err != nil {
		s.partialAnswer(r, err, "failed to get scancode freshness", "repo_id", repoID, "error", err)
	}
	var lastRunStr string
	if !lastRun.IsZero() {
		lastRunStr = lastRun.UTC().Format("2006-01-02")
	}

	resp := struct {
		Licenses        []db.ScancodeSourceLicense   `json:"licenses"`
		Copyrights      []db.ScancodeSourceCopyright `json:"copyrights"`
		LastRun         string                       `json:"last_run"`
		ScancodeVersion string                       `json:"scancode_version"`
	}{
		Licenses:        licenses,
		Copyrights:      copyrights,
		LastRun:         lastRunStr,
		ScancodeVersion: scancodeVer,
	}

	s.writeJSON(w, r, resp)
}

// handleScancodeFiles returns per-file scancode data for the sortable web GUI table.
// Each entry has: path, normalized SPDX license, truncated copyright holder.
func (s *Server) handleScancodeFiles(w http.ResponseWriter, r *http.Request) {
	repoID, ok := s.repoFromPath(w, r)
	if !ok {
		return
	}
	files, err := s.store.GetScancodeFileEntries(r.Context(), repoID)
	if err != nil {
		s.partialAnswer(r, err, "failed to get scancode file entries", "repo_id", repoID, "error", err)
	}
	if files == nil {
		files = []db.ScancodeFileEntry{}
	}
	s.writeJSON(w, r, files)
}
