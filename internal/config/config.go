// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package config handles Aveloxis configuration.
package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"math"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"golang.org/x/net/idna"

	"filippo.io/age"
	"github.com/aveloxis/aveloxis/internal/capacity"
	"github.com/aveloxis/aveloxis/internal/hostguard"
	"github.com/aveloxis/aveloxis/internal/httpserver"
	"github.com/aveloxis/aveloxis/internal/mailer"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

func defaultCloneDir() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return "/tmp/aveloxis-repos"
	}
	return filepath.Join(home, "aveloxis-repos")
}

// Config is the top-level Aveloxis configuration.
type Config struct {
	loadWarnings []string // LoadWarnings: removed keys the file still carries

	Database DatabaseConfig `json:"database"`
	GitHub   PlatformConfig `json:"github"`
	GitLab   PlatformConfig `json:"gitlab"`
	Mail     MailConfig     `json:"mail"` // v0.19.0: Gmail-backed transactional mailer

	// Collection controls how repositories are collected.
	Collection CollectionConfig `json:"collection"`

	// Web GUI settings.
	Web WebConfig `json:"web"`

	// v0.23.0: Monitor dashboard settings.
	Monitor MonitorConfig `json:"monitor"`

	// v0.27.0: public analytics API settings (rate limiting + CORS).
	API APIConfig `json:"api"`

	// LogLevel sets the minimum log level: "debug", "info", "warn", or "error".
	LogLevel string `json:"log_level"`

	// HTTPTimeoutSeconds bounds the monitor, api and web servers (header
	// and body reads, each request's handler — past it the request's
	// context, and so its database query, is cancelled, the client gets a
	// 503 and a WARN names the request — each flushed response's write
	// window, and the idle keep-alive); the web
	// GUI's /api proxy runs under the web's bound (NET-6, 2026-09-29). Default 180
	// (httpserver.DefaultTimeout): a backstop above nginx's 60 s defaults —
	// tune nginx shorter, never this below it. Zero, negative or above
	// MaxHTTPTimeoutSeconds is refused at load.
	HTTPTimeoutSeconds int `json:"http_timeout_seconds"`

	// Capacity says, per quota, who decides it (v0.29.89, operator
	// 2026-10-10; summary/53 §9): "WEB" (the admin Capacity page sets the
	// value and mode; what a missing line means), "DEFAULT" (the shipped
	// value, enforced), "SHADOW" (the shipped value, observed and logged,
	// never refused) or "OFF" (not applied). Keys are the quota names
	// (capacity.QuotaNames); an unknown name or word is refused at load.
	Capacity map[string]string `json:"capacity"`
}

// defaultCapacityWords is WEB for every quota: the one default layer (a
// file's lines are merged over it, so a missing line means WEB).
func defaultCapacityWords() map[string]string {
	out := make(map[string]string, len(capacity.Shipped))
	for _, name := range capacity.QuotaNames() {
		out[name] = string(capacity.SourceWeb)
	}
	return out
}

// validateTrustedProxy is the one rule for a trusted_proxy value (api and
// web): compared byte for byte with the peer address, which Go reports in
// canonical form, so anything else (stray spaces, a host name, a CIDR,
// ::ffff:127.0.0.1 for 127.0.0.1) would never match and X-Forwarded-For
// would silently be ignored.
func validateTrustedProxy(field, tp string) error {
	if tp == "" {
		return nil
	}
	if ip := net.ParseIP(tp); ip == nil || ip.String() != tp {
		canonical := ""
		if ip != nil {
			canonical = " (written " + ip.String() + ")"
		}
		return fmt.Errorf("%s is %q — use the proxy's IP address in canonical form%s, e.g. 127.0.0.1 for nginx on the same host, or omit it", field, tp, canonical)
	}
	return nil
}

// CapacitySources is the capacity section as words the store applies;
// validate has refused anything unparseable, so this is total.
func (c *Config) CapacitySources() map[string]capacity.Source {
	out := make(map[string]capacity.Source, len(c.Capacity))
	for name, word := range c.Capacity {
		if src, err := capacity.ParseSource(word); err == nil {
			out[name] = src
		}
	}
	return out
}

// HTTPTimeout is http_timeout_seconds as a duration. validate guarantees a
// positive value, so there is no second default layer here (SR-10).
func (c *Config) HTTPTimeout() time.Duration {
	return time.Duration(c.HTTPTimeoutSeconds) * time.Second
}

// MaxHTTPTimeoutSeconds is the largest http_timeout_seconds whose socket
// write deadline (the value plus httpserver.WriteMargin) a time.Duration
// can hold (NET-6 review r1 F2: the margin overflowed the largest values
// into a negative — i.e. no — write deadline).
const MaxHTTPTimeoutSeconds = (math.MaxInt64 - int64(httpserver.WriteMargin)) / int64(time.Second)

// MonitorConfig governs the /monitor dashboard.
//
// v0.23.0 — added so operators can tune the meta-refresh cadence per
// deployment. The pre-v0.23.0 60-second hard-coded value (v0.18.30
// raised from 10s after the per-render scans started hammering the
// DB) is now just the default; large fleets that want even less
// pressure can set refresh_seconds=120 or higher. Phone-pinned
// operator dashboards that want faster feedback can set 30.
type MonitorConfig struct {
	// RefreshSeconds is the HTML meta-refresh interval emitted on
	// the dashboard. Clamped to [10, 3600] at consumption time so a
	// fat-fingered 0 doesn't produce a refresh storm and a fat-
	// fingered 99999 doesn't make the dashboard appear frozen.
	RefreshSeconds int `json:"refresh_seconds"`
}

// MonitorRefreshSecondsOrDefault returns the configured refresh
// cadence, falling back to 60 (the v0.18.30 default) when the
// configured value is zero or out of safe bounds.
func (m MonitorConfig) MonitorRefreshSecondsOrDefault() int {
	if m.RefreshSeconds < 10 || m.RefreshSeconds > 3600 {
		return 60
	}
	return m.RefreshSeconds
}

// DatabaseConfig holds PostgreSQL connection details.
type DatabaseConfig struct {
	Host     string `json:"host"`
	Port     int    `json:"port"`
	User     string `json:"user"`
	Password string `json:"password"`
	DBName   string `json:"dbname"`
	SSLMode  string `json:"sslmode"`
	// PoolMaxConns caps serve's connection pool (v0.29.58). 0 (the
	// default) derives the size: the scheduler's connection DEMAND
	// (every goroutine class that acquires from the pool, see
	// scheduler.PoolDemand) capped by the server's budget (max_connections
	// minus the superuser reserve and the web/api pools). serve logs the
	// effective size with that derivation at startup. Set it when the
	// database is disk-bound and fewer concurrent statements serve the
	// fleet better than more — a pool below demand is a deliberate
	// throttle, and the health probe then reports "connection pool
	// exhausted", never "database unavailable".
	PoolMaxConns int `json:"pool_max_conns"`
}

// ConnectionString returns a PostgreSQL DSN.
func (d DatabaseConfig) ConnectionString() string {
	return d.connectionURL(nil)
}

// connectionURL builds the DSN with every part escaped (old problem O8: the
// password, user and database were formatted in raw, so a password holding
// `@ / % ? # :` or a space broke every connection). A host that is a path
// is a Unix-socket directory: it goes in the host parameter, where pgx
// reads it. extra carries further query parameters (application_name).
func (d DatabaseConfig) connectionURL(extra url.Values) string {
	q := url.Values{"sslmode": {d.EffectiveSSLMode()}}
	for k, v := range extra {
		q[k] = v
	}
	u := url.URL{Scheme: "postgres", User: url.UserPassword(d.User, d.Password), Path: "/" + d.DBName}
	if strings.HasPrefix(d.Host, "/") {
		q.Set("host", d.Host)
		q.Set("port", strconv.Itoa(d.Port))
	} else {
		// A bracketed IPv6 literal ("[::1]") was accepted by the pre-O8
		// DSN; JoinHostPort adds its own brackets (review round 1).
		host := strings.TrimSuffix(strings.TrimPrefix(d.Host, "["), "]")
		u.Host = net.JoinHostPort(host, strconv.Itoa(d.Port))
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// EffectiveSSLMode is the sslmode the DSN carries: the configured one, or
// libpq's `prefer` when none is set (the one default layer, SR-10).
func (d DatabaseConfig) EffectiveSSLMode() string {
	if d.SSLMode == "" {
		return "prefer"
	}
	return d.SSLMode
}

// tlsWarning is the load-time warning for a remote database reached with
// an sslmode weaker than `require` (ASVS V12.3.1/V12.3.2, the 0.29.125
// review): `disable`, `allow` and `prefer` may send the password and every
// row in clear, and none verifies the server's certificate. A Unix socket
// or a loopback host is the usual deployment and gets no warning; the
// message names the effective mode. Empty when there is nothing to say.
func (d DatabaseConfig) tlsWarning() string {
	if strings.HasPrefix(d.Host, "/") {
		return ""
	}
	host := strings.TrimSuffix(strings.TrimPrefix(d.Host, "["), "]")
	if strings.EqualFold(host, "localhost") {
		return ""
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() {
		return ""
	}
	switch mode := d.EffectiveSSLMode(); mode {
	case "disable", "allow", "prefer":
		return fmt.Sprintf("database.sslmode is %q for the remote host %q: the connection may be unencrypted and the server is not verified — use require, or verify-full with the server's CA in PGSSLROOTCERT", mode, d.Host)
	}
	return ""
}

// ConnectionStringWithAppName returns a PostgreSQL DSN with an
// `application_name` parameter set, so pg_stat_activity rows from
// long-running queries can be filtered down to a specific aveloxis
// process (serve / web / api). v0.20.0 introduced this so
// `aveloxis stop` can verify backend disconnection post-SIGTERM.
func (d DatabaseConfig) ConnectionStringWithAppName(name string) string {
	return d.connectionURL(url.Values{"application_name": {name}})
}

// PlatformConfig holds API keys and settings for a forge platform.
type PlatformConfig struct {
	APIKeys []string `json:"api_keys"`
	BaseURL string   `json:"base_url,omitempty"` // override for self-hosted instances
}

// removedKeys are configuration keys that no longer exist, each with what
// replaced it. The loader ignores unknown keys silently (json.Unmarshal),
// so a file still carrying one is reported through LoadWarnings — an
// operator who relied on the documented behaviour learns that it never
// ran (stage 1 of summary/59, N15: gitlab.gitlab_hosts was read nowhere;
// the configured gitlab.base_url names the instance a URL is classified
// against).
var removedKeys = map[string]string{
	"gitlab.gitlab_hosts": "the GitLab instance is gitlab.base_url; a repository URL under its web URL is classified as GitLab (the key was never read)",
	"web.session_secret":  "sessions are hashed rows of aveloxis_ops.user_session_tokens that sign nothing (0.29.102; the key was never read)",
}

// LoadWarnings are the warnings Load collected about the file: one line
// per removed key it still carries. The caller logs them at WARN.
func (c *Config) LoadWarnings() []string { return c.loadWarnings }

// WebConfig configures the web GUI and OAuth.
type WebConfig struct {
	// Addr is the listen address for the web GUI (default ":8082").
	Addr string `json:"addr"`

	// web.session_secret was REMOVED in 0.29.102 (CORE-11): sessions are
	// hashed random rows of aveloxis_ops.user_session_tokens that survive a
	// restart and sign nothing, so nothing could ever read it. A file that
	// still carries the key loads with a LoadWarnings line (removedKeys,
	// 0.29.106); scripts/session_secret_removed_test.go keeps it out of the
	// code, the examples and the docs.

	// BaseURL is the external URL for OAuth callbacks (e.g., "https://aveloxis.example.com").
	BaseURL string `json:"base_url"`

	// DevMode is for local development only. It disables the Secure flag on
	// cookies, allowing the web GUI to work over plain HTTP, and lets a
	// loopback request build an email confirmation link when mail.site_url
	// is unset (v0.29.30). In production (the default), cookies are always
	// marked Secure and confirmation links come only from mail.site_url.
	// HttpOnly is always set regardless of this flag.
	DevMode bool `json:"dev_mode"`

	// SessionIdleMinutes (0.29.113, ASVS V7.3.1) signs a web session out
	// after this many minutes without a request; 0 means the default,
	// DefaultSessionIdleMinutes. Refused at load when negative or past the
	// session's own 24-hour life. The SPA's /auth/token tokens are not
	// subject to it (documented in docs/guide/security.md).
	SessionIdleMinutes int `json:"session_idle_minutes"`

	// GitHub OAuth app credentials (from https://github.com/settings/developers).
	GitHubClientID     string `json:"github_client_id"`
	GitHubClientSecret string `json:"github_client_secret"`

	// GitLab OAuth app credentials (from https://gitlab.com/-/profile/applications).
	GitLabClientID     string `json:"gitlab_client_id"`
	GitLabClientSecret string `json:"gitlab_client_secret"`
	// GitLabBaseURL is the web base of the GitLab instance people sign in
	// through (its OAuth endpoints and /api/v4/user read are appended to
	// it; the users rows record it as the account's instance). Read
	// through GitLabOAuthBase; validated at load. Default
	// platform.PublicGitLabWebBase.
	GitLabBaseURL string `json:"gitlab_base_url"`

	// APIInternalURL is where the web server reaches the `aveloxis api` process
	// server-to-server. The web server reverse-proxies /api/* requests to this
	// URL so the browser talks only to the web origin — eliminating the old
	// hardcoded `http://localhost:8383` JS fetch that broke for any
	// non-localhost browser and was further broken by CORS tightening on
	// 2026-04-14. Default assumes the api process runs on the same host as
	// the web process, which matches `aveloxis start all`. Override to point
	// at a remote API instance.
	APIInternalURL string `json:"api_internal_url"`

	// SPAURL is the trusted origin of the separate-repo SPA
	// (aveloxis-gui). When set, OAuth callbacks honor a ?next=
	// parameter pointing there (or any relative path), so signing in
	// from the SPA returns the user TO the SPA instead of the
	// server-rendered /dashboard. Empty (default) = only relative
	// next paths are honored. v0.27.4.
	SPAURL string `json:"spa_url"`

	// AutoApproveAddLimit (v0.27.20 per-add approval, summary/15):
	// when > 0, a non-admin batch of NOT-yet-tracked repo URLs whose
	// size is at or under this limit is added and enqueued
	// immediately (with an auto-approved audit request row) instead
	// of waiting on an admin decision. 0 (the default) means every
	// non-admin addition of new repos requires approval. A NEW org
	// registration always requires approval regardless of this knob —
	// an org is an unbounded mass add by definition; an org already
	// registered in another group auto-approves (v0.27.84: a duplicate
	// registration adds no collection). Already-tracked repos never need
	// approval (they link instantly for everyone).
	AutoApproveAddLimit int `json:"auto_approve_add_limit"`

	// TrustedProxy is the peer IP whose X-Forwarded-For the web believes
	// (v0.29.89): the sign-in callback's client address counts toward
	// capacity.signups_per_address_per_day. Set it to nginx's address
	// (127.0.0.1 on the same host) when the web runs behind it; otherwise
	// every sign-up looks like the proxy's. Canonical form, like
	// api.trusted_proxy; empty believes no header.
	TrustedProxy string `json:"trusted_proxy,omitempty"`

	// SignupEscrowRecipient is the operator's age public key ("age1…",
	// v0.29.89): each new account's network address is sealed to it and
	// kept for a year, to be opened only offline with the private key (for
	// a legal requirement; docs/guide/signup-escrow.md). Empty seals
	// nothing. Generate the pair with `aveloxis signup-escrow keygen`; the
	// private key never goes on the server. Refused at load if invalid.
	SignupEscrowRecipient string `json:"signup_escrow_recipient,omitempty"`
}

// GitLabOAuthBase is the GitLab instance's web base the OAuth endpoints
// and the stored instance key are built from: web.gitlab_base_url trimmed
// of space and trailing slashes (a trailing slash made the token URL
// "//oauth/token" and every GitLab sign-in failed, 2026-09-28), or
// platform.PublicGitLabWebBase when empty. The ONE default (0.29.101,
// WEB-14 of summary/59: the web server, the callback and the store each
// spelled it). Load has validated a non-empty value as an instance web
// URL (model.NormalizeInstanceWebBase's rule); the spelling is kept as
// typed, since an instance path is case-sensitive.
func (w WebConfig) GitLabOAuthBase() string {
	base := strings.TrimRight(strings.TrimSpace(w.GitLabBaseURL), "/")
	if base == "" {
		return platform.PublicGitLabWebBase
	}
	return base
}

// DefaultSessionIdleMinutes is the inactivity bound when
// web.session_idle_minutes is 0: NIST SP 800-63B's AAL2 reauthentication
// bound (30 minutes of inactivity), the published number for a session
// that also administers; Aveloxis delegates authentication to the forges
// and runs no second factor itself, so it takes the stricter of the two
// published bounds (AAL1's is 30 days).
const DefaultSessionIdleMinutes = 30

// MaxSessionIdleMinutes is the session's own absolute life
// (db.WebSessionLifetime, 24 hours): a longer bound would never apply.
const MaxSessionIdleMinutes = 24 * 60

// SessionIdle is the effective inactivity bound as a duration (the ONE
// default layer, SR-10; validate refused a negative or over-long value).
func (w WebConfig) SessionIdle() time.Duration {
	if w.SessionIdleMinutes == 0 {
		return DefaultSessionIdleMinutes * time.Minute
	}
	return time.Duration(w.SessionIdleMinutes) * time.Minute
}

// AutoApproveAddLimitValue returns the effective auto-approve limit:
// the configured value, with negatives collapsed to 0 (fully gated).
func (w WebConfig) AutoApproveAddLimitValue() int {
	if w.AutoApproveAddLimit < 0 {
		return 0
	}
	return w.AutoApproveAddLimit
}

// CollectionConfig controls collection behavior.
//
// Note (v0.20.18): the former BatchSize / "batch_size" field was
// removed here. It defaulted to 1000 but no production code
// ever read it — operators tuning it saw no behavior change.
// The actual batch sizes in the system are hardcoded constants
// (stagingFlushSize = 500 in internal/db/staging.go, prBatchSize
// = 10 in internal/platform/github/graphql_pr_batch.go, etc.).
// If a tunable knob is genuinely needed later, add it with a
// name that says what it controls (e.g. "staging_flush_size")
// and wire it through to the actual consumer.
type CollectionConfig struct {
	// DaysUntilRecollect is how many days before re-collecting a repo.
	DaysUntilRecollect int `json:"days_until_recollect"`
	// ArchivedRecollectMultiplier (v0.28.1 A7) stretches the recollect
	// interval for ARCHIVED repos: their due_at becomes
	// days_until_recollect × this multiplier. On the 2026-08 fleet,
	// 19,497 archived repos consumed ~21% of queue churn on
	// mostly-304 cycles; 6× recovers most of that for live repos while
	// still re-checking archived repos (they can be unarchived or
	// gain activity). Set 1 to disable the stretch. 0/absent = the
	// default 6. Applied inside BOTH due_at writers (CompleteJob +
	// RealignDueDates), so changing it takes effect fleet-wide on the
	// next serve restart.
	ArchivedRecollectMultiplier int `json:"archived_recollect_multiplier"`

	// Workers is the number of concurrent collection goroutines.
	Workers int `json:"workers"`

	// RepoCloneDir is the directory where repos are cloned for facade/commit
	// analysis. Can be terabytes for large instances. Defaults to $HOME/aveloxis-repos.
	RepoCloneDir string `json:"repo_clone_dir"`

	// ForceFullCollection when true makes every collection pass a full collection
	// (since=zero) regardless of when the repo was last collected. Use this to
	// re-collect all data after a bug fix (e.g., fixing contributor resolution).
	// Set to false after the full pass completes.
	ForceFullCollection bool `json:"force_full"`

	// MaterializedViews says whether this deployment HAS the materialized
	// views at all. They are derived data for 8Knot and the analytics
	// queries; a deployment that never reads them pays twenty view builds
	// on `aveloxis migrate` for nothing, and the refresh schedule below
	// then has nothing to refresh.
	//
	// Default: TRUE — an existing deployment is unchanged. Setting it
	// false stops `serve` and `migrate` creating them; it does NOT drop
	// views that already exist (dropping collected objects is an operator
	// decision, not a config one). v0.29.57.
	MaterializedViews *bool `json:"materialized_views,omitempty"`

	// MatviewRebuildDay is the day of the week to rebuild materialized views.
	// Valid values: "monday" through "sunday", or "disabled" to never auto-rebuild.
	// Default: "saturday". Views are rebuilt once per week on this day.
	MatviewRebuildDay string `json:"matview_rebuild_day"`

	// MatviewRebuildSkipDMAggregates skips the dm_ aggregate table
	// refresh (RefreshAllRepoAggregates) inside the weekly scheduler
	// rebuild, keeping only the materialized-view step. v0.27.56 —
	// added after the 2026-07-27→30 incident where the dm_ step (a
	// 93K-repo × two-pass per-repo loop) ran 3+ days holding
	// MatviewRebuildActive, silently pausing all collection claims.
	// With the skip on, the dm_ tables update ONLY via the explicit
	// operator command `aveloxis refresh-views --aggregates` (v0.28.18;
	// plain refresh-views and migrate refresh the materialized views only).
	// The FULL weekly-rebuild off-switch is matview_rebuild_day:
	// "disabled".
	MatviewRebuildSkipDMAggregates bool `json:"matview_rebuild_skip_dm_aggregates"`

	// SupplyChainRefreshHours is the scheduler's cadence for refreshing the
	// Aveloxis-owned supply-chain views (three since 0.29.253: explorer_package_exposure,
	// explorer_package_advisory), which the GUI's dependencies page reads
	// through the API. They are apart from the 8Knot set above in every
	// way: built by every migrate and by serve when missing regardless of
	// materialized_views, refreshed on THIS cadence instead of
	// matview_rebuild_day, and never part of the hours-long weekly rebuild
	// (v0.29.61, worklist 48).
	//
	// Absent → 24: the profile's time figure (median_days_open) has day
	// resolution and the exposure counts move as repositories are
	// re-collected over days, so a daily refresh is the finest cadence
	// that changes what a reader sees; the fleet aggregate costs seconds.
	// An explicit 0 → no scheduled refresh (`aveloxis refresh-views` still
	// does it). Negative, or above MaxSupplyChainRefreshHours (the Duration
	// would overflow) → refused at load. SupplyChainRefreshInterval is
	// the ONE default layer (SR-10).
	SupplyChainRefreshHours *int `json:"supply_chain_refresh_hours,omitempty"`

	// OSVRejectedQueriesPerBatch (0.29.168) is how many queries OSV may
	// refuse in one batch of a vulnerability scan before the scan fails. A
	// refused query (a purl OSV will not parse) is taken out and the rest
	// of the batch is sent again, so each one costs one more request of up
	// to 1,000 queries. Absent: DefaultOSVRejectedQueriesPerBatch. 0: none
	// is isolated and the first refusal fails the scan (the behaviour
	// before 0.29.168). Negative, or above the 1,000 queries of a batch,
	// is refused at load. Read through OSVRejectedQueryCap.
	OSVRejectedQueriesPerBatch *int `json:"osv_rejected_queries_per_batch,omitempty"`

	// OSVPagesPerQuery (0.29.169) is how many pages of one query's answer
	// a vulnerability scan reads. OSV cuts an answer at about 1,000
	// advisories and hands back a token for the rest; a query with no
	// version (a GitHub Action, the repository's own published package, a
	// dependency declared with none) returns its package's whole history
	// and can run to several pages. Absent or 0: no cap, every answer is
	// read to its end (the default since 0.29.201). A number caps it: an
	// answer longer than that many pages is recorded as incomplete, what
	// was read is kept and nothing is closed for that package. Negative,
	// or above MaxOSVPagesPerQuery, is refused at load. Read through
	// OSVPagesPerQueryOrDefault.
	OSVPagesPerQuery *int `json:"osv_pages_per_query,omitempty"`

	// PackageKeyFillRows (0.29.173) is the number of rows one step of the
	// package-key fill visits. The fill runs once per database, in `serve`:
	// it gives a package key to dependency rows written before 0.29.172 in
	// repositories that are not analysed again, one step a second. Absent:
	// DefaultPackageKeyFillRows. 0 turns the fill off. Negative, or above
	// MaxPackageKeyFillRows, is refused at load. Read through
	// PackageKeyFillRowsOrDefault.
	PackageKeyFillRows *int `json:"package_key_fill_rows,omitempty"`

	// AdvisoryDrain (0.29.238; summary/70, 5.1) turns the advisory drain
	// on or off: the standing loop in serve that fetches a record from
	// OSV for every advisory the store holds without one (rows seeded by
	// the 0.29.237 migrate, and identifiers a scan stored when their
	// detail could not be fetched). Unset is ON. Off, those rows keep
	// what they have until a scan of a repository that holds them fetches
	// their detail. Read through AdvisoryDrainValue, never the raw field.
	AdvisoryDrain *bool `json:"advisory_drain,omitempty"`

	// AdvisorySettleMinutes (0.29.239; summary/70, 5.3) is the rest, in
	// minutes, between two passes of the advisory settler: the loop in
	// serve that replaces the cached pages of every repository holding an
	// advisory whose displayed values changed. A cached page follows such
	// a change within the pass in progress, this interval and the settling
	// pass. Unset is DefaultAdvisorySettleMinutes. 0 or negative is refused
	// at load: cached answers have no time limit, so with the settler off
	// they would stop following advisory changes with no bound. Read
	// through AdvisorySettleInterval.
	AdvisorySettleMinutes *int `json:"advisory_settle_minutes,omitempty"`

	// AdvisoryFirstFillHoldHours (0.29.239; summary/70, 5.3) bounds the
	// first-fill hold: after the migrate that seeds the advisory store,
	// the page replacements owed by an advisory's FIRST fetched record
	// wait until the drain's first pass is complete, or until this many
	// hours after that migrate, whichever is first, and are then settled
	// once. Unset is DefaultAdvisoryFirstFillHoldHours. 0 means no hold.
	// Negative, or above MaxAdvisoryFirstFillHoldHours, is refused at
	// load. Read through AdvisoryFirstFillHold.
	AdvisoryFirstFillHoldHours *int `json:"advisory_first_fill_hold_hours,omitempty"`

	// AdvisoryTicker (0.29.245; summary/70, 5.5) turns re-linking on or
	// off: when an advisory is new or what it affects changed, the
	// repositories holding its package are matched against it at once,
	// without waiting for their next scan. Unset is ON. Off, nothing is
	// recorded for re-linking and scans carry every change, as before.
	// Read through AdvisoryTickerValue.
	AdvisoryTicker *bool `json:"advisory_ticker,omitempty"`

	// The enrichment sources (0.29.242; summary/70, 5.6). Each is read
	// through its accessor, the single default layer.
	//
	// ExploitedCatalogues names the exploitation catalogues serve loads:
	// "kev" (CISA's catalogue of known exploited vulnerabilities) and
	// "euvd" (ENISA's exploited list). Unset is ["kev"]; an empty list
	// loads none. EUVD is not on by default. Its terms were read on
	// 2026-11-29 (ENISA's legal notice: reproduction with ENISA credited;
	// no API terms, key or stated rate limit); configuration.md has them.
	ExploitedCatalogues *[]string `json:"exploited_catalogues,omitempty"`
	// EPSSScores turns the daily exploit-probability scores on or off.
	// Unset is ON. Off, no advisory is "likely".
	EPSSScores *bool `json:"epss_scores,omitempty"`
	// CVERecordsDays is how often the bulk file of CVE records is
	// downloaded (about 700 MB) to learn which CVEs are rejected. Unset is
	// DefaultCVERecordsDays; 0 turns it off.
	CVERecordsDays *int `json:"cve_records_days,omitempty"`
	// AdvisorySourceHours is how often the catalogues and the scores are
	// loaded. Unset is DefaultAdvisorySourceHours.
	AdvisorySourceHours *int `json:"advisory_source_hours,omitempty"`
	// LikelyUpperPercent and LikelyLowerPercent are the band of the
	// "likely" fact, in percent of exploit probability: set when the
	// score reaches the upper value, cleared only below the lower one.
	LikelyUpperPercent *float64 `json:"likely_upper_percent,omitempty"`
	LikelyLowerPercent *float64 `json:"likely_lower_percent,omitempty"`
	// SourceClearSharePercent and SourceClearMin are the mass-clear guard:
	// a load that would clear at least SourceClearMin facts and more than
	// SourceClearSharePercent of the facts its source accounts for has
	// its removals held for the operator's confirmation.
	SourceClearSharePercent *float64 `json:"source_clear_share_percent,omitempty"`
	SourceClearMin          *int     `json:"source_clear_min,omitempty"`
	// RepositoryHostCheckHours (0.29.189; summary/70, 4.5, D14) is how often
	// serve looks at each package repository host for signs that it has
	// been abandoned or taken over (it no longer resolves, it resolves to
	// an address the outbound-address rule refuses, its certificate is not
	// valid). The check only records what it sees for the administrator's
	// Repository hosts page; it never distrusts a host. nil is
	// DefaultRepositoryHostCheckHours; 0 turns the check off; negative, or
	// above MaxSupplyChainRefreshHours, is refused at load. Read through
	// RepositoryHostCheckInterval.
	RepositoryHostCheckHours *int `json:"repository_host_check_hours,omitempty"`
	// ManifestReadCPUSeconds and ManifestReadMemoryMB (0.29.213) bound the
	// child process that reads one repository's dependency manifests and
	// lockfiles (internal/collector/manifest_child.go): the CPU time it may
	// use and the heap it may hold, for the whole of one analysis's
	// reading. A repository that passes either has that reading stopped;
	// what it had not finished (the dependency inventory, the lockfile
	// rows) stands as it was, and the coverage record says which limit. nil is the default
	// (DefaultManifestReadCPUSeconds, DefaultManifestReadMemoryMB). There
	// is no "unlimited": 0, a negative number, and a number too large to be
	// a duration or a size are refused at load. Read through
	// ManifestReadCPULimit and ManifestReadMemoryLimit.
	ManifestReadCPUSeconds *int `json:"manifest_read_cpu_seconds,omitempty"`
	ManifestReadMemoryMB   *int `json:"manifest_read_memory_mb,omitempty"`
	// RepositoryHostRegistrationCheck (0.29.190) is whether the repository
	// host check also asks each host's domain registry, through the public
	// registration-data service (RDAP), when the domain was registered: a
	// date later than Aveloxis's first fetch from the host is the direct
	// sign of a name that lapsed and was registered by someone else. It
	// contacts IANA's bootstrap file and the registries it names, never the
	// host, and discloses each domain only to the registry that already
	// holds it. nil is on. Read through RepositoryHostRegistrationCheckValue.
	RepositoryHostRegistrationCheck *bool `json:"repository_host_registration_check,omitempty"`
	// RepositoryHostThreatListURL (0.29.191) is a public list of host names
	// reported as malicious, one per line (a hosts-file line is read too).
	// The repository host check downloads it whole once a pass and matches
	// the repository hosts against it locally, so no host is disclosed to
	// the list's publisher. A hit is a hint, never a verdict. nil is
	// DefaultRepositoryHostThreatListURL; an empty string turns the signal
	// off; anything but an https URL with no credentials, query or fragment
	// is refused at load. Read through RepositoryHostThreatListURLValue.
	RepositoryHostThreatListURL *string `json:"repository_host_threat_list_url,omitempty"`

	// MavenRepositories (0.29.180) are the Maven repositories asked about a
	// Maven dependency, in order: its age, and (in a later release of the
	// vulnerability program) a parent pom or BOM that is not in the
	// repository being analysed. Each is an https URL with no credentials
	// and no query. Their hosts are trusted by name under the
	// outbound-address rule, as the fixed registries are. Absent:
	// DefaultMavenRepositories. An explicit empty list: none is asked.
	// Read through MavenRepositoryList.
	MavenRepositories *[]string `json:"maven_repositories,omitempty"`

	// DeclaredRepositoryFetch (0.29.184; operator decision N1) is whether a
	// Maven repository that a collected repository's own build files
	// declare is asked for a parent pom or BOM the configured repositories
	// do not have. It sends an identifying User-Agent and the coordinates
	// asked for to hosts that collected repositories choose. Absent: on.
	// Off: no such host is contacted; what one already served stays stored
	// and is still used. Read through DeclaredRepositoryFetchValue.
	DeclaredRepositoryFetch *bool `json:"declared_repository_fetch,omitempty"`

	// ActivityHistoryWindowDays is the span of each GitHub
	// contributionsCollection window the v0.27.58 daily-history
	// backfill queries (operator decision 2026-07-30: parameterizable,
	// default 180). GitHub validates from/to at max one year, so the
	// accessor clamps at 365; the subdivision-on-cap logic halves
	// windows below this at runtime when a window hits the 100-repo or
	// page caps, so this is the STARTING span, not a guarantee.
	ActivityHistoryWindowDays int `json:"activity_history_window_days"`

	// v0.28.3 (the "breadth worker slow" PDF item — actually the
	// history backfill): the sweep's four knobs, promoted from
	// hardcoded constants after the serial design measured
	// ~1,170 contributors/day against a 2.4M pool (~5.6 years).
	// Rate limit was never the constraint — request serialization
	// was (each contributor is ~21 GraphQL round-trips; the old loop
	// ran them ALL on one goroutine). Defaults are derived:
	// concurrency 8 × window-concurrency 4 × batch 150 ≈ 6-minute
	// cycles ≈ 35-50K contributors/day ≈ 13-18% of a 54-key pool's
	// GraphQL point budget (each contributor ≈ 21 one-point queries).
	ActivityHistoryIntervalMinutes   int `json:"activity_history_interval_minutes"`
	ActivityHistoryBatch             int `json:"activity_history_batch"`
	ActivityHistoryConcurrency       int `json:"activity_history_concurrency"`
	ActivityHistoryWindowConcurrency int `json:"activity_history_window_concurrency"`
	ActivityHistoryCooldownDays      int `json:"activity_history_cooldown_days"`

	// v0.29.7: the gone-repo recheck cadence. A repository whose URL
	// returned a definitive 404/410/451 is dequeued, so no collection cycle
	// ever probes it again; organizations do flip repositories private
	// and back. The scheduler re-probes each gone-stamped repo once
	// every GoneRepoRecheckDays (default 28 — operator-chosen, a
	// four-week cadence that needs no month arithmetic) with the same
	// unauthenticated HEAD prelim uses (no API-key budget), and
	// resurrects it on a definitive 2xx. Absent/non-positive → 28.
	GoneRepoRecheckDays int `json:"gone_repo_recheck_days"`
	// GoneRepoRecheckDisabled switches the ticker off entirely; the
	// manual `aveloxis mark-gone-repos` remains available. Zero-value
	// (absent) = enabled.
	GoneRepoRecheckDisabled bool `json:"gone_repo_recheck_disabled"`

	// 2026-09-12 GitHub key-pool admission control (the "54 keys behaving
	// like 3" analysis — 46,612 secondary-rate-limit rejections in five
	// days, 179 in one second). The pool now LEASES keys under a global
	// and a per-key in-flight ceiling and reserves a share of budget for
	// foreground collection. Defaults are derived from measurement (see
	// platform.DefaultMaxInflight and siblings); the accessors are the
	// single default layer (SR-10). 0/absent = default; these are not
	// disable switches — the whole point is that every caller is bound.
	GitHubMaxInflight                int `json:"github_max_inflight"`
	GitHubMaxInflightPerKey          int `json:"github_max_inflight_per_key"`
	GitHubBudgetForegroundReservePct int `json:"github_budget_foreground_reserve_pct"`
	// GitLabMaxRequestsPerHour is the hourly request limit of the GitLab
	// instance for one user (0.29.338). No response header carries it, so
	// the key pool counts what it sends and stops a key short of it. 0 or
	// absent is the default: gitlab.com's 5,000 when gitlab.base_url is
	// gitlab.com, no cap for another server (0.30.0). A NEGATIVE value is
	// no hourly cap on any server. See GitLabMaxRequestsPerHourValue.
	GitLabMaxRequestsPerHour int `json:"gitlab_max_requests_per_hour"`
	// ScorecardMaxConcurrent bounds concurrent scorecard SUBPROCESSES.
	// A subprocess cannot hold a pool lease, so it is bounded here and
	// its tokens are BORROWED through the pool (LendTokens) rather than
	// handed out invisibly. Derivation: 8 x ~40 calls per remote run sits
	// inside one key's per-minute secondary budget.
	ScorecardMaxConcurrent int `json:"scorecard_max_concurrent"`

	// matview_rebuild_on_startup was removed in v0.29.57: serve set it after
	// the startup migration that reads it, so it never did anything. A plain
	// `aveloxis migrate` re-creates the views; the tripwire is
	// TestDeadMatviewRebuildOnStartupNotReintroduced.

	// PRChildMode selects between the REST per-PR child waterfall
	// ("rest", default) and the batched GraphQL fetcher ("graphql").
	// When "graphql", the staged collector, open-item refresh, and gap
	// filler all use platform.Client.FetchPRBatch — one query for up
	// to 25 PRs and all their children. GitLab's FetchPRBatch falls
	// back to REST composition because GitLab's GraphQL API is weaker
	// on merge_request fields; parity is preserved at the column level.
	//
	// Default "rest" so existing deployments pick up v0.18.1 without a
	// behavior change until operators explicitly opt in.
	PRChildMode string `json:"pr_child_mode"`

	// ListingMode selects between two separate REST iterators for
	// issues and PRs ("rest", default) and the unified GraphQL
	// listing ("graphql") added in phase 2 of the REST→GraphQL
	// refactor. When "graphql", the staged collector calls
	// platform.Client.ListIssuesAndPRs once per repo instead of
	// iterating ListIssues and ListPullRequests separately. On GitHub
	// this is a pair of paginated GraphQL queries; on GitLab it
	// composes the existing REST iterators (GitLab's GraphQL MR
	// surface is too limited to use directly). Column parity is
	// preserved in both modes.
	//
	// Default "rest" so existing deployments pick up v0.18.2 without
	// a behavior change until operators explicitly opt in.
	ListingMode string `json:"listing_mode"`

	// ThreadingMode selects between single-goroutine PR batch fetching
	// ("single", default — pre-phase-3 behavior) and sharded multi-
	// goroutine fetching ("sharded"). In sharded mode, when the PR
	// count exceeds ShardSize, the enumerated PR list is partitioned
	// and each shard runs in its own goroutine with its own GraphQL
	// batch calls. Added in phase 3 of the REST→GraphQL refactor.
	// Uses ParallelSlots to coordinate with the scheduler's worker
	// pool so the total goroutine count stays within the configured
	// workers budget.
	//
	// Default "single" so v0.18.3 is a no-op for operators who don't
	// opt in. Sharding only activates when threading_mode=sharded
	// AND pr_child_mode=graphql (the REST child path is per-PR
	// sequential and doesn't benefit from shard-level fan-out).
	ThreadingMode string `json:"threading_mode"`

	// ShardSize is the item-count threshold above which sharded mode
	// fans out. Default 3000 per the refactor plan ("1 additional
	// worker per 3000 issues and PRs"). Operators running very large
	// fleets may want a smaller value to exercise sharding on medium
	// repos; the equivalence-test harness overrides it to 500 to
	// trigger sharding on augur (2,623 PRs).
	//
	// Ignored when ThreadingMode != "sharded".
	ShardSize int `json:"shard_size"`

	// IssueChildMode selects between per-issue REST label+assignee
	// fetching (the legacy waterfall, ~2 REST calls per issue) and
	// inline GraphQL delivery ("graphql" — labels and assignees arrive
	// in the issue listing). When "graphql", the staged collector
	// skips ListIssueLabels and ListIssueAssignees per-issue REST
	// iterators; data comes from the IssueLabels / IssueAssignees
	// maps on IssueAndPRBatch. GitLab repos keep running the REST
	// path regardless of mode (GitLab's REST-composition
	// ListIssuesAndPRs leaves the maps nil).
	//
	// Phase 5 of the REST → GraphQL refactor. See
	// summary/06-issue-graphql-children.md for the full plan.
	//
	// Default flipped from "rest" to "graphql" in v0.22.3 after
	// shadow-diff equivalence testing on augur confirmed zero
	// regressions on the phase-5 target tables (issue_labels,
	// issue_assignees, issue_message_ref). REST mode stays
	// available as an escape hatch — same posture as PRChildMode
	// after its v0.19.0 default flip. The known parity gap
	// (issue_labels.platform_label_id stays 0 on GraphQL because
	// GitHub's GraphQL Label type has no databaseId) is documented
	// in CLAUDE.md v0.22.0; the column has no SELECT/JOIN/WHERE
	// consumers anywhere in the codebase.
	IssueChildMode string `json:"issue_child_mode"`

	// EnrichIntervalMinutes controls how often thin-contributor profile
	// enrichment runs as a periodic scheduler task. v0.18.29 moved
	// enrichment off the per-job hot path because every worker calling
	// EnrichThinContributors(14000) after its own repo finished
	// exhausted the GitHub key pool in ~11 minutes on a 120-worker
	// fleet. The periodic task runs once per interval on a single
	// goroutine, well under the rate-limit budget.
	//
	// Default 30 (minutes) when unset. Faster (10) catches up enrichment
	// sooner; slower (60) leaves more REST headroom. With 14K thin
	// contributors and 73 keys, even 60 minutes is comfortably within
	// the 5K/key/hour budget.
	EnrichIntervalMinutes int `json:"enrich_interval_minutes"`

	// SearchResolveIntervalMinutes controls how often the v0.19.2
	// search-resolve background task runs. The task takes
	// contributors with email but no gh_user_id and calls GitHub's
	// search API to backfill the platform identity. GitHub search
	// is rate-limited to 30/min/token (separate budget from the
	// 5000/hour core API), so this runs at a deliberately low
	// cadence. Default 60 (minutes) when unset.
	SearchResolveIntervalMinutes int `json:"search_resolve_interval_minutes"`

	// AffiliationIntervalMinutes controls how often the v0.19.7
	// PopulateAffiliations task runs as a periodic singleton.
	// Pre-v0.19.7 this fired from every worker after every repo
	// completed (Phase 5b in runJob), producing fan-out contention on
	// UNIQUE (ca_domain) and the ShareLock pile-up the operator
	// caught on 2026-05-08. The domain→company map is global state;
	// recomputing it from contributor data once an hour is sufficient
	// because the source data (cntrb_company) is itself bounded by
	// the 30-day enrichment cooldown. Default 60 (minutes) when unset.
	AffiliationIntervalMinutes int `json:"affiliation_interval_minutes"`

	// BreadthIntervalMinutes controls how often the contributor
	// breadth worker ticks. v0.20.17: pre-fix the ticker was
	// hardcoded to 6 hours and batch=100, capping throughput to
	// 400 contributors/day — 9.6 years to cover a 1.4M-contributor
	// fleet once. Combined with BreadthBatchSize=2000 the new
	// 15-minute default targets ~192K contributors/day, putting
	// first-pass coverage of a 1.4M fleet at about 7 days.
	BreadthIntervalMinutes int `json:"breadth_interval_minutes"`

	// BreadthBatchSize is the maximum number of contributors the
	// breadth worker processes per tick. v0.20.17 default 2000.
	// Each contributor takes 1–3 API calls (most users have ≤300
	// recent events fitting in one page) so 2000 × 3 = 6000 API
	// calls/tick is well under the 73-key budget at typical
	// scheduler intervals.
	BreadthBatchSize int `json:"breadth_batch_size"`

	// BreadthCooldownDays is the minimum interval between
	// successive attempts on the same contributor. v0.20.17
	// default 7. Steady-state load with this cooldown over 1.4M
	// contributors is 200K/day = 8K/hour ≈ 2% of the 365K/hr
	// budget for a 73-key fleet.
	BreadthCooldownDays int `json:"breadth_cooldown_days"`

	// BreadthFetchConcurrency is the number of fetcher goroutines the
	// contributor breadth worker runs per cycle (v0.27.8). Pre-v0.27.8
	// the Run loop was strictly sequential — one contributor, one HTTP
	// request in flight — so cycle throughput was bounded by HTTP RTT
	// (~1–2 contributors/sec) regardless of API budget. With N fetchers
	// the cycle scales ~N× until the key pool's rate limits pace it.
	// Default 8 when unset. Raising this trades API-budget burn rate
	// for wall-clock; the 73-key production fleet has headroom for far
	// more, but 8 keeps a single breadth cycle from dominating the
	// shared pool.
	BreadthFetchConcurrency int `json:"breadth_fetch_concurrency"`

	// ShutdownGraceSeconds caps how long Scheduler.Run's ctx-cancel
	// branch waits for in-flight workers to unwind before closing the
	// pgx pool. Default 10 (seconds) when unset. Pre-v0.20.0 the wait
	// was unbounded — a 26-minute commits UPDATE blocked shutdown for
	// the full duration. Statements are cancelled at once whatever the
	// value; too low shrinks the completion-stamp retry (half the grace,
	// at most 5 s — stampRetryBound) and closes the pool under workers
	// still unwinding; too high means a slow shutdown. 10 seconds matches
	// the pollInterval.
	ShutdownGraceSeconds int `json:"shutdown_grace_seconds"`

	// v0.21.0 — Scancode is now run by a dedicated ScancodeWorker pool
	// rather than inline in AnalysisCollector.AnalyzeRepo. The 2026-05-14
	// production incident showed that gating scancode behind a 2-slot
	// package-level semaphore at fleet scale parked 177 of 180 collection
	// workers behind the queue for 7+ hours. The decoupled pool runs in
	// its own goroutines, never blocks the main collection cycle, and
	// re-clones repos shallowly on demand so scancode runs are
	// independent of facade/analysis state.
	//
	// ScancodeWorkers is the maximum concurrent scancode invocations.
	// Default 2 when unset — matches pre-v0.21.0 concurrency so
	// operators upgrading don't see a sudden change in scancode CPU
	// load. Operators on machines with spare CPU cores should raise
	// this (operator running the larger production database at 64 cores has tested 12
	// without issues).
	//
	// v0.27.6: an EXPLICIT `"scancode_workers": 0` in aveloxis.json
	// disables the scancode pool on `aveloxis serve` entirely — the
	// dedicated-scancode-host recipe (the adjacent machine runs
	// `aveloxis scancode-worker` against the shared DB; see
	// docs/guide/dedicated-scancode-host.md). An ABSENT key keeps the
	// default of 2 (config.Load overlays aveloxis.json onto
	// DefaultConfig, so only a written 0 reaches the scheduler's
	// disable gate). Pre-v0.27.6 an explicit 0 was silently clamped
	// to 2.
	ScancodeWorkers int `json:"scancode_workers"`

	// ScancodeStartIntervalSec is the start gap PER WORKER: successful
	// scancode starts are spaced ScancodeStartIntervalSec / workers apart
	// (v0.29.70, worklist item 65 option (c); through v0.29.69 the whole
	// interval separated every start, capping starts at 3600/interval per
	// hour whatever the worker count). Default 90 seconds when unset.
	//
	// Pacing reasoning: each scancode start triggers a shallow git
	// clone followed by a scancode invocation. Evenly spaced starts keep
	// a freshly-restarted serve with hundreds of eligible repos from
	// bursting the network/disk with clones.
	ScancodeStartIntervalSec int `json:"scancode_start_interval_s"`

	// ScancodeCadenceDays is the minimum interval between successive
	// scancode runs on the same repo. Default 180 days (6 months) when
	// unset. Pre-v0.21.0 was 30 days; the change reflects that
	// per-file license + copyright headers in source files change
	// rarely on the timescale we care about, and the I/O cost of
	// scanning a Linux-kernel-scale mirror doesn't justify monthly
	// re-scans.
	//
	// Dependency-level licenses (which DO change as packages are
	// updated) still flow through the per-cycle Phase 4 dependency
	// scan + Phase 6 SBOM generation; scancode is specifically the
	// per-source-file scan and benefits from a longer cadence.
	ScancodeCadenceDays int `json:"scancode_cadence_days"`

	// ScancodeCloneDir is the parent directory for the per-run
	// shallow clones the ScancodeWorker creates. Each scan creates
	// <ScancodeCloneDir>/repo_<id>_<unix_ts> and removes it on
	// completion (success or failure). Default
	// "/tmp/aveloxis-scancode" when unset.
	//
	// Disk-space budget: each clone is the working tree only
	// (`git clone --depth 1`), so size ≈ checked-out repo size. With
	// the default 2 workers and average ~50 MB clones, ~100 MB peak.
	// On a fleet with 12 workers and Linux-kernel-scale repos, peak
	// can reach several GB; size /tmp accordingly or set
	// scancode_clone_dir to a dedicated mount.
	ScancodeCloneDir string `json:"scancode_clone_dir"`

	// ScancodeShutdownGraceMinutes caps how long the ScancodeWorker
	// waits, on aveloxis stop, for the runners' POST-KILL DB
	// bookkeeping — it cannot let a scan finish (see below). Default
	// 0 (immediate kill) as of v0.23.7.
	//
	// Why 0 by default: a scancode subprocess that outlives aveloxis
	// can't deliver its output back — the JSON file is read by Go
	// code inside aveloxis. A scan finishing after `aveloxis stop`
	// produces a file no one will ever ingest. The v0.21.0
	// recoverOrphans path on next startup notices the orphaned lock
	// row, attempts to ingest from disk if a usable file exists,
	// otherwise clears the lock and the row goes back to the active
	// queue. Either way, lingering past stop buys nothing — it just
	// delays shutdown AND increases ghost-process risk.
	//
	// A positive value CANNOT let a scan finish: since v0.23.3 the
	// scan's ctx derives from the worker's, so cmd.Cancel SIGKILLs
	// each process group at t=0 of the cancel — the grace window
	// contains no live scans (pass 44 corrected this block; the
	// pre-v0.23.3 model it described was retired three releases
	// earlier). What the value lengthens is the wait for the
	// runners' POST-kill DB bookkeeping (lock clear / completion-
	// stamp retry): the worker waits
	// shutdownGrace + collector.ScancodeShutdownBookkeepingGrace,
	// and the scheduler holds the pgx pool open for the same window.
	// See docs/architecture/scancode.md §6.
	//
	// Separate from collection.shutdown_grace_seconds (which paces
	// the main scheduler's stop).
	ScancodeShutdownGraceMinutes int `json:"scancode_shutdown_grace_minutes"`

	// ScancodeRunTimeoutHours is the BASE wall-clock timeout for a
	// single scancode subprocess invocation. Default 2 hours
	// (matches the pre-v0.23.8 hardcoded constant).
	//
	// v0.23.8 also adds per-repo adaptive scaling: when a scan exits
	// with `signal: killed` (the cmd.Cancel signature when scanCtx
	// times out), the row's scancode_timeout_attempts counter
	// increments, and the next attempt uses
	// `min(base * 2^attempts, cap_hours)`. Kernel-class repos
	// (~80K files, ~3h scan minimum) discover their natural runtime
	// over a few cycles without operator intervention.
	//
	// Operators with a fleet skewed toward big repos can raise this
	// directly (e.g., 8 hours) instead of waiting for adaptive
	// scaling to converge.
	ScancodeRunTimeoutHours int `json:"scancode_run_timeout_hours"`

	// ScancodeRunTimeoutCapHours bounds the adaptive timeout's
	// upper limit. Default 24 hours. Even kernel-class repos
	// shouldn't need a single scan slot for more than a day; a row
	// that genuinely takes longer than this is more likely broken
	// than legitimately big.
	//
	// Together with the v0.21.4 ScancodeMaxFailures (10-strike
	// sideline on the SEPARATE scancode_failed_attempts counter),
	// the cap ensures no single repo monopolizes worker capacity
	// indefinitely. Note that timeout-class failures do NOT
	// increment scancode_failed_attempts — kernel-class repos
	// hitting the cap repeatedly stay in the active queue, they
	// just won't get any bigger timeout.
	ScancodeRunTimeoutCapHours int `json:"scancode_run_timeout_cap_hours"`

	// ScancodeMaxInMemory caps how many file scan results scancode
	// keeps in RAM before spilling intermediate state to a tempfile
	// on disk. Default 5000 — matches the pre-v0.25.2 hardcoded
	// constant so legacy aveloxis.json files keep working unchanged.
	//
	// The default is conservative for low-memory dev machines. On
	// production hosts with hundreds of GB of RAM, raising this
	// reduces tempfile I/O on monorepos (linux kernel, chromium,
	// etc.) where the default forces spill early in the scan.
	// scancode passes the value through to its
	// `--max-in-memory N` flag verbatim. Set 0 or negative to
	// fall back to the default; the accessor clamps so a bogus
	// value can't reach the scancode subprocess.
	ScancodeMaxInMemory int `json:"scancode_max_in_memory"`

	// VulnScanTransitive (v0.27.21 Phase C1, summary/14): scan the
	// FULL transitive closure each committed lockfile enumerates, not
	// just declared direct dependencies — and (v0.27.133 C2) store
	// the dependency EDGES that power introduced_by attribution and
	// the SBOM graphs. DEFAULT FLIPPED TO TRUE in v0.27.136 on the
	// 2026-08-21 canary evidence (operator decision): +242 transitive
	// findings on the 22-repo canary AND -81 range-floor false
	// positives on junit5 alone (lockfile-locked resolution deflates
	// advisory-history matches), 93.5% chain-attribution floor,
	// +45% scan targets well inside the C0 cache's dedup envelope.
	// Pointer-to-bool (the v0.25.0 cross_check_sources pattern) so
	// the decoder distinguishes "absent" (use the default = true)
	// from an explicit false — the escape hatch for fleets that want
	// declared-direct-only scanning. Read via
	// VulnScanTransitiveValue(), never the raw field. Transitive
	// findings carry dependency_kind='transitive' and are excluded
	// from the operator digest unless
	// mail.vuln_digest_include_transitive is set.
	VulnScanTransitive *bool `json:"vuln_scan_transitive,omitempty"`

	// DevBuildDeps (v0.27.45, summary/19 P2): expand Python dependency
	// collection to the dev/test/build/optional manifest families —
	// requirements-variant files (requirements-dev.txt,
	// test_requirements.txt, or another .txt directly inside a
	// requirements/ directory — never requirements.txt itself), pyproject
	// [build-system].requires / [project.optional-dependencies] /
	// PEP 735 [dependency-groups] / poetry groups, Pipfile
	// [dev-packages], setup.py tests_require + extras_require, and
	// setup.cfg [options.extras_require]. Default false (opt-in): this
	// is the findings-volume driver — Python dev tooling is
	// stale-pin-dense, so vulnerability counts jump when it flips on.
	// Canary on a small database before fleet enablement (the
	// v0.27.19 npm/cargo first-wave lesson). The Go test-only relabel
	// and the P1 scope relabels are NOT behind this knob (they add no
	// rows).
	DevBuildDeps bool `json:"dev_build_deps"`

	// GitHubActionsDeps (v0.27.47, summary/19 P4): inventory workflow
	// `uses:` action references as build-scope dependencies
	// (manager='githubactions', libyear NULL) and scan them against
	// OSV's "GitHub Actions" ecosystem (versionless query +
	// client-side ref evaluation — OSV's Actions advisories carry no
	// purl and no version comparator). Its own knob rather than
	// riding dev_build_deps: a new ecosystem, not a scope refinement.
	// Default false until the small-DB canary sizes the wave.
	GitHubActionsDeps bool `json:"github_actions_deps"`

	// OwnPackageNamesCompare (0.30.5; MEASURE ONLY): with true, each
	// analysis also reads, from the clone, the package name every
	// name-bearing manifest declares for itself (package.json, pom.xml,
	// Cargo.toml and the rest of the distribution worker's manifest
	// types), compares those names with the rows the distribution worker
	// stored for the repository (repo_distribution_manifest), and logs the
	// counts in ONE INFO line per analysed repository ("own package names:
	// the analysis compared with the distribution worker"). Nothing is
	// stored and nothing reads the result: no finding, no own-package list
	// and no stored name changes. Default false: the child process that
	// reads a clone is then asked exactly as before, and no line is
	// written. The cost of true, for each analysis, after its three passes
	// over the clone are complete: the clone is walked again for the poms
	// and again for the names (and the Maven reader indexes it once more
	// when a pom declares a dependency); every pom.xml is read a second
	// time and the Maven trees are settled a second time, from the clone's
	// files alone; each name-bearing manifest whose type has a name reader
	// is read once more for its name; and the repository's distribution
	// rows are read from the database in one statement. All of the
	// reading is inside the limits the manifest reader already has
	// (manifest_read_cpu_seconds, manifest_read_memory_mb), which the
	// passes have drawn on first: a clone whose reading they stop gets a
	// WARN and no line, and its analysis is unchanged. A bool whose zero
	// value is its default: the field is the one layer.
	OwnPackageNamesCompare bool `json:"own_package_names_compare"`

	// SkipLargestPercent (v0.27.35): TEMPORARY throughput lever —
	// exclude the fleet's top-N% repos (by forge-reported commit count
	// OR PR count, either qualifies) from collection claims so a
	// handful of kernel/pytorch-class monsters can't occupy every
	// worker slot and hold back the rest of the fleet. 0 (default) =
	// disabled. Skipped repos stay 'queued', overdue, and untouched —
	// remove the knob (and restart serve) and they collect normally.
	// NOTE: this is an absolute gate while enabled: a monitor "Boost"
	// cannot override it for a skipped repo.
	SkipLargestPercent float64 `json:"skip_largest_percent"`

	// ScorecardTimeoutMinutes is the per-ATTEMPT wall-clock cap for a
	// single OpenSSF Scorecard invocation (v0.27.5). Default 15
	// minutes when unset. The remote-primary phase applies it to the
	// remote attempt AND, when a fallback fires, again to the local
	// attempt — so a repo can hold a scorecard slot for at most
	// 2×timeout. Motivated by the production multi-DAY hang class:
	// remote scorecard with a single shared token sleeps through
	// rate-limit resets; the timeout converts "hung for days" into
	// "fell back to local mode after 15 minutes" (11 checks beat
	// none).
	ScorecardTimeoutMinutes int `json:"scorecard_timeout_minutes"`

	// ScorecardTokenCount caps how many key-pool tokens are handed to
	// scorecard as a comma-separated GITHUB_TOKEN (scorecard
	// round-robins the list per request). Default 0 = ALL non-invalid
	// pool tokens; N>0 = the first N. Multi-token is what makes remote
	// mode viable at fleet scale — a single token shared with 40
	// collection workers is the measured cause of the multi-day remote
	// hangs (scorecard sleeps until the token's reset). Negative
	// values collapse to 0 (all tokens).
	ScorecardTokenCount int `json:"scorecard_token_count"`
	// ScancodeTimeoutCapStrikes (v0.27.6) is the number of CONSECUTIVE
	// wall-clock timeouts AT the adaptive-timeout cap
	// (scancode_run_timeout_cap_hours) after which the repo is
	// sidelined exactly like the v0.21.4 10-strike failure path
	// (scancode_last_run is stamped so the cadence gate excludes it
	// for the full cadence window). Default 3 when unset or
	// non-positive.
	//
	// Why this exists: the v0.23.8 adaptive-timeout design
	// deliberately never sidelined timeout-class failures — a repo
	// that needs more time is big, not broken. That held until the
	// June 2026 production logs showed pytorch/docs and
	// WHO/smart-html claimed 27× EACH: stretched timeout reaches the
	// 24h cap → "signal: killed" → RecordScancodeTimeout (grows the
	// next timeout, which is already capped) → re-claimed → repeat
	// forever. Once a repo times out at the cap, no bigger timeout is
	// coming; N consecutive at-cap timeouts is proof the repo cannot
	// be scanned within the operator's budget. The diagnostic trail
	// stays in scancode_timeout_attempts (never reset by the
	// sideline).
	ScancodeTimeoutCapStrikes int `json:"scancode_timeout_cap_strikes"`

	// ScancodeIgnoreGlobs (v0.27.6) is an optional list of path globs
	// passed to the scancode subprocess as repeated `--ignore <glob>`
	// flags. Empty by default (no flags added — identical behavior to
	// pre-v0.27.6). Operators use it to exclude generated or vendored
	// trees fleet-wide (e.g. "*.min.js", "*/node_modules/*",
	// "*/docs/_build/*") without waiting for the per-repo
	// generated-content skip policy to trigger.
	ScancodeIgnoreGlobs []string `json:"scancode_ignore_globs"`

	// PhaseWatchdogMinutes controls the v0.22.4 observation watchdog's
	// stall threshold. If staging row count for a repo does not grow
	// for this many minutes, the watchdog appends an event to
	// ~/.aveloxis/aveloxis-long-jobs.log plus a goroutine dump under
	// ~/.aveloxis/long-jobs/. Default 75 minutes — chosen so that
	// large first-cycle collections (microsoft/vscode-class) are
	// observed for prevalence but never killed. The watchdog NEVER
	// cancels the job or requeues the repo. Operators tune up to
	// reduce noise on very-slow-but-legitimate workloads, or down
	// (e.g. 30) to spot smaller hangs during incident triage.
	PhaseWatchdogMinutes int `json:"phase_watchdog_minutes"`

	// StagingRetentionHours is how long processed staging rows are kept
	// before the hourly PurgeStagedProcessed sweep deletes them. Default
	// 1 hour when unset. v0.22.4: pre-v0.22.4 the window was hardcoded
	// to 7 days, which stacked 3–5 cycles of processed JSONB tombstones
	// per frequently-re-collected repo and wasted multiple GB of disk
	// across the fleet. Operators who need forensic retention (e.g. for
	// shadow-diff debugging) can raise this to a value of their choice;
	// 24 (one day) is a reasonable middle ground.
	StagingRetentionHours int `json:"staging_retention_hours"`

	// v0.24.0 — DistributionWorker (package-distribution evidence).
	//
	// A periodic worker pool that examines each repo against deps.dev,
	// ecosyste.ms, GitHub Packages, GitHub release assets, and the
	// GitHub Contents API to determine whether/where the repo is
	// distributed via package managers. Captures intent signals
	// (manifests in the repo) alongside registry-side facts so
	// operators can answer "which repos declare packaging intent but
	// were never published?".
	//
	// OFF BY DEFAULT. Operators opt in by setting
	// distribution_tracking_enabled = true and restarting serve.
	DistributionTrackingEnabled bool `json:"distribution_tracking_enabled"`

	// DistributionTrackingIntervalDays is the per-repo cadence between
	// successive scans. Default 180 (6 months) when unset. Package-
	// distribution mappings are stable on this timescale; re-scanning
	// more frequently buys little signal at the cost of registry API
	// load.
	DistributionTrackingIntervalDays int `json:"distribution_tracking_interval_days"`

	// DistributionTrackingWorkers is the number of concurrent runners
	// fetching against the external HTTP services. Default 4 when
	// unset. Each runner performs a sequence of ~5 cheap HTTP calls per
	// claimed repo; concurrency is bounded primarily to keep total
	// outbound traffic predictable, not because any individual call is
	// expensive.
	DistributionTrackingWorkers int `json:"distribution_tracking_workers"`

	// DistributionTrackingStartIntervalSec is the minimum gap between
	// successful scan STARTS, enforced by the one dispatcher (a deadline
	// stamped after each handoff — not a ticker, and the worker count does
	// not enter the rate: workers set concurrency, this sets the start
	// rate). Default 30 seconds when unset → at most 120 starts/hour
	// (2,880/day), comfortably under any known external rate limit and
	// well below the GitHub key pool's budget.
	DistributionTrackingStartIntervalSec int `json:"distribution_tracking_start_interval_s"`

	// DistributionTrackingPoliteEmail is the value passed in the
	// `From:` HTTP request header to ecosyste.ms so the operator's
	// traffic lands in their "polite pool" priority queue. Optional;
	// missing values fall back to the lower-priority "common pool".
	// ecosyste.ms documents the polite-pool contract at
	// https://ecosyste.ms/.
	DistributionTrackingPoliteEmail string `json:"distribution_tracking_polite_email"`

	// DistributionTrackingUserAgent overrides the User-Agent header
	// sent to deps.dev / ecosyste.ms / GitHub. When empty the client
	// uses `aveloxis/<tool_version>`. Operators behind shared egress
	// IPs may want a more identifying string so registry operators
	// can route diagnostics to the right person.
	DistributionTrackingUserAgent string `json:"distribution_tracking_user_agent"`

	// DistributionTrackingCrossCheckSources, when true (the default
	// in v0.25.0), guarantees BOTH deps.dev AND ecosyste.ms are
	// queried for every repo even when one returns non-empty data.
	// Each source persists its own rows into repo_distribution; the
	// UNIQUE constraint includes the source column so two-source
	// rows for the same package coexist.
	//
	// Rationale (operator direction, 2026-05-23): operators want
	// explicit lock-in that we don't optimize one external registry
	// away. The trade-off is roughly 2× external-registry API calls
	// per scan; at 180-day cadence the absolute budget is tiny
	// (~5K calls/hour fleet-wide on a 100K-repo cohort), and the
	// signal value of cross-checking — being able to see when
	// deps.dev and ecosyste.ms disagree about which packages are
	// indexed for a repo — is worth it.
	//
	// Set to false only when an operator needs to halve registry
	// traffic at the cost of single-source-of-truth dependence.
	// Pointer-to-bool (not bare bool) so the JSON decoder can
	// distinguish "absent" (use v0.25.0 default = true) from
	// "explicitly false." A bare bool would default to false on
	// missing-key, silently breaking the lock-in guarantee for
	// every aveloxis.json that pre-dates v0.25.0.
	DistributionTrackingCrossCheckSources *bool `json:"distribution_tracking_cross_check_sources,omitempty"`

	// DistributionTrackingImmediatePartialReclaim, when true (the
	// default in v0.25.3), keeps the v0.25.0 behavior: a repo whose
	// last scan was partial (distribution_scan_complete = FALSE) is
	// immediately re-eligible on the next dispatcher cycle,
	// bypassing the cadence gate. The ClaimNextDistributionRepo
	// WHERE clause includes `OR COALESCE(scan_complete, TRUE) = FALSE`.
	//
	// Set to false to suppress that re-claim behavior. Partial-scan
	// repos then wait for normal cadence like everything else — the
	// claim WHERE drops the scan_complete branch. The ORDER BY's
	// `scan_complete ASC` tiebreaker stays in both modes, so among
	// cadence-elapsed rows, partial scans still get priority.
	//
	// Operator framing (2026-05-24): the v0.25.0 immediate-reclaim
	// design is correct *during* a v0.24.x → v0.25.x transition
	// when partial-scan repos legitimately need urgent re-collection.
	// Once a fleet is through that cohort and steady-state cadence
	// resumes, the immediate-reclaim mechanism becomes operational
	// churn rather than a recovery tool. This knob is the explicit
	// off-switch.
	//
	// v0.25.x-era escape hatch. See docs/architecture/distribution.md
	// §12 for the planned deprecation horizon when v0.24.x support
	// ends in 2027.
	//
	// Pointer-to-bool (not bare bool) so the JSON decoder distinguishes
	// "absent" (use v0.25.3 default = true, preserving v0.25.0
	// behavior on aveloxis.json files that pre-date v0.25.3) from
	// "explicitly false." Same pattern as DistributionTrackingCrossCheckSources.
	DistributionTrackingImmediatePartialReclaim *bool `json:"distribution_tracking_immediate_partial_reclaim,omitempty"`

	// v0.25.7 — MailingListWorker (Apache Pony Mail + lore public-inbox).
	// Off by default. Collects dev@/users@ discussion + governance into
	// email_message + messages; jira@/commits@ are mirror-aware.
	MailingListEnabled        bool   `json:"mailing_list_enabled"`
	MailingListWorkers        int    `json:"mailing_list_workers"`                   // concurrent list runners (default 2)
	MailingListCadenceDays    int    `json:"mailing_list_cadence_days"`              // tail-refresh cadence (default 30)
	MailingListBackfillMonths *int   `json:"mailing_list_backfill_months,omitempty"` // history window when a list has no checkpoint (absent → 6; explicit 0 or negative → full history from the list's first month)
	MailingListPoliteEmail    string `json:"mailing_list_polite_email"`              // contact in the User-Agent so archive admins can reach us
	MailingListMirrorHandling string `json:"mailing_list_mirror_handling"`           // skip | metadata_only (default) | full
	// MailingListProcessorWorkers is how many drain goroutines per system pull
	// staged messages through the resolve+write half (summary/12 §11). Default
	// 1 — draining is single-threaded PER LIST; >1 only fans out across
	// DISTINCT lists (an in-process per-list guard keeps two goroutines off the
	// same list). Keep at 1 unless a deep per-list backlog needs cross-list
	// parallelism.
	MailingListProcessorWorkers int `json:"mailing_list_processor_workers"` // drain goroutines per system (default 1)

	// JiraEnabled turns on the Jira collector (C3): registered
	// projects (aveloxis_ops.jira_project_serve) sync incrementally
	// from their Jira Server instance — issues, state, reporter and
	// comment-author identity, native comment bodies. OFF by default
	// (the mailing-list posture).
	JiraEnabled bool `json:"jira_enabled"`
	// JiraWorkers is the number of concurrent project runners (default
	// 1 — politeness first: issues.apache.org is a shared community
	// server with no rate limiting of its own).
	JiraWorkers int `json:"jira_workers"`
	// JiraCadenceHours is the per-project incremental-sync cadence
	// (default 24). The sync JQL is updated >= <checkpoint>, so a
	// cycle costs one cheap search per quiet project.
	JiraCadenceHours int `json:"jira_cadence_hours"`
	// JiraPoliteEmail lands in the User-Agent so the Jira instance's
	// admins can reach us (the ecosyste.ms polite-pool pattern).
	JiraPoliteEmail string `json:"jira_polite_email"`

	// MailingListSenderBackfillMinutes is the cadence of the DB-side
	// sender→cntrb_id backfill ticker (runMailingListSenderBackfill),
	// which re-joins retained sender emails against the ever-fuller
	// contributors/aliases tables. Default 60. One full keyset pass over
	// the production aveloxis DB measures ~5-10 minutes, so hourly full
	// passes mean identities converge within the hour ("hours, not
	// days"). Distinct from the API-side sender-RESOLVE ticker, which
	// keeps its own interval.
	MailingListSenderBackfillMinutes int `json:"mailing_list_sender_backfill_interval_minutes"`
	// PrivateNetworkHosts (0.29.132, the outbound-address rule) lists the
	// repository hosts on private networks the collector may reach: a host
	// name (trusted as written) or an address range in CIDR form (a
	// standalone git host on the LAN). The configured forge instances —
	// github.base_url, gitlab.base_url, web.gitlab_base_url — are trusted
	// without an entry. Every other host whose address is loopback, private
	// (RFC 1918, ULA), carrier-grade NAT or otherwise special-use is refused
	// at collection, logged with this key; link-local is never allowed.
	PrivateNetworkHosts []string `json:"private_network_hosts"`
}

// MailingListProcessorWorkersOrDefault falls back to 1 drain goroutine per
// system (single-threaded per list).
func (c *CollectionConfig) MailingListProcessorWorkersOrDefault() int {
	if c.MailingListProcessorWorkers <= 0 {
		return 1
	}
	return c.MailingListProcessorWorkers
}

// MailingListCadenceDuration returns the per-list tail-refresh cadence.
// Falls back to 30 days when unset.
func (c *CollectionConfig) MailingListCadenceDuration() time.Duration {
	if c.MailingListCadenceDays <= 0 {
		return 30 * 24 * time.Hour
	}
	return time.Duration(c.MailingListCadenceDays) * 24 * time.Hour
}

// MailingListWorkersOrDefault falls back to 2 concurrent runners.
func (c *CollectionConfig) MailingListWorkersOrDefault() int {
	if c.MailingListWorkers <= 0 {
		return 2
	}
	return c.MailingListWorkers
}

// MailingListBackfillMonthsOrDefault returns the history window for a list
// with no checkpoint. A nil field (absent from aveloxis.json) → the bounded
// default of 6 months. An explicit value is passed through unchanged,
// INCLUDING 0 or negative, which the worker interprets as "full history from
// the list's first month". Coercing <= 0 to 6 (the pre-v0.25.12 bug) made
// full-history mode unreachable, so lists only collected the recent ~6 months.
func (c *CollectionConfig) MailingListBackfillMonthsOrDefault() int {
	if c.MailingListBackfillMonths == nil {
		return 6
	}
	return *c.MailingListBackfillMonths
}

// JiraWorkersOrDefault falls back to 1 concurrent project runner.
func (c *CollectionConfig) JiraWorkersOrDefault() int {
	if c.JiraWorkers <= 0 {
		return 1
	}
	return c.JiraWorkers
}

// JiraCadenceDuration returns the per-project sync cadence
// (default 24h). SR-10: the accessor is the single default layer.
// jiraCadenceMaxHours bounds jira_cadence_hours before the multiply
// (Copilot round 18 on PR #193): a large positive value overflows
// time.Duration(h)*time.Hour into a NEGATIVE duration, and a negative
// cadence makes ClaimNextJiraProject treat every completed project as
// immediately due — continuous resyncs instead of the configured
// delay. ~10 years is far beyond any real cadence and leaves headroom
// under time.Duration's ~292-year max.
const jiraCadenceMaxHours = 24 * 365 * 10

func (c *CollectionConfig) JiraCadenceDuration() time.Duration {
	if c.JiraCadenceHours <= 0 {
		return 24 * time.Hour
	}
	h := c.JiraCadenceHours
	if h > jiraCadenceMaxHours {
		h = jiraCadenceMaxHours
	}
	return time.Duration(h) * time.Hour
}

// MailingListSenderBackfillInterval returns the sender-backfill ticker
// cadence. SR-10: this accessor is the SINGLE default layer — zero or
// negative falls back to 60 minutes; no downstream re-clamp.
// senderBackfillMaxMinutes bounds mailing_list_sender_backfill_interval_minutes
// before the multiply (Copilot round 18): an overflow to a
// NON-POSITIVE duration is passed straight to time.NewTicker, which
// PANICS and terminates serve. ~10 years of minutes is the clamp.
const senderBackfillMaxMinutes = 60 * 24 * 365 * 10

func (c *CollectionConfig) MailingListSenderBackfillInterval() time.Duration {
	if c.MailingListSenderBackfillMinutes <= 0 {
		return 60 * time.Minute
	}
	m := c.MailingListSenderBackfillMinutes
	if m > senderBackfillMaxMinutes {
		m = senderBackfillMaxMinutes
	}
	return time.Duration(m) * time.Minute
}

// MailingListMirrorHandlingOrDefault falls back to "metadata_only".
func (c *CollectionConfig) MailingListMirrorHandlingOrDefault() string {
	switch c.MailingListMirrorHandling {
	case "skip", "metadata_only", "full":
		return c.MailingListMirrorHandling
	default:
		return "metadata_only"
	}
}

// PhaseWatchdogDuration returns the v0.22.4 long-jobs watchdog
// threshold. Falls back to 75 minutes when unset.
func (c *CollectionConfig) PhaseWatchdogDuration() time.Duration {
	if c.PhaseWatchdogMinutes <= 0 {
		return 75 * time.Minute
	}
	return time.Duration(c.PhaseWatchdogMinutes) * time.Minute
}

// StagingRetentionDuration converts StagingRetentionHours to a
// time.Duration. Falls back to 1 hour when unset. v0.22.4 default.
func (c *CollectionConfig) StagingRetentionDuration() time.Duration {
	if c.StagingRetentionHours <= 0 {
		return time.Hour
	}
	return time.Duration(c.StagingRetentionHours) * time.Hour
}

// EnrichIntervalDuration converts EnrichIntervalMinutes to a time.Duration.
// Falls back to 30 minutes when unset (zero) so existing aveloxis.json
// files without the new key keep the documented default.
// RecollectAfterDuration converts days_until_recollect to a duration.
// Defaults to 24h when unset/non-positive — the single place this
// default lives (v0.25.37; the scheduler's mirror fallback is gone).
func (c *CollectionConfig) RecollectAfterDuration() time.Duration {
	if c.DaysUntilRecollect <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(c.DaysUntilRecollect) * 24 * time.Hour
}

// ArchivedRecollectMultiplierValue is the SINGLE default layer for
// the archived-cadence stretch (SR-10): 0/absent → 6; negative
// (nonsense for a multiplier) → 1 (no stretch); 1 disables the
// stretch explicitly.
func (c *CollectionConfig) ArchivedRecollectMultiplierValue() int {
	switch {
	case c.ArchivedRecollectMultiplier == 0:
		return 6
	case c.ArchivedRecollectMultiplier < 1:
		return 1
	default:
		return c.ArchivedRecollectMultiplier
	}
}

func (c *CollectionConfig) EnrichIntervalDuration() time.Duration {
	if c.EnrichIntervalMinutes <= 0 {
		return 30 * time.Minute
	}
	return time.Duration(c.EnrichIntervalMinutes) * time.Minute
}

// SearchResolveIntervalDuration converts SearchResolveIntervalMinutes to
// a time.Duration. Falls back to 60 minutes when unset.
func (c *CollectionConfig) SearchResolveIntervalDuration() time.Duration {
	if c.SearchResolveIntervalMinutes <= 0 {
		return 60 * time.Minute
	}
	return time.Duration(c.SearchResolveIntervalMinutes) * time.Minute
}

// AffiliationIntervalDuration converts AffiliationIntervalMinutes to
// a time.Duration. Falls back to 60 minutes when unset.
func (c *CollectionConfig) AffiliationIntervalDuration() time.Duration {
	if c.AffiliationIntervalMinutes <= 0 {
		return 60 * time.Minute
	}
	return time.Duration(c.AffiliationIntervalMinutes) * time.Minute
}

// ShutdownGraceDuration converts ShutdownGraceSeconds to a
// time.Duration. Falls back to 10 seconds when unset.
func (c *CollectionConfig) ShutdownGraceDuration() time.Duration {
	if c.ShutdownGraceSeconds <= 0 {
		return 10 * time.Second
	}
	return time.Duration(c.ShutdownGraceSeconds) * time.Second
}

// BreadthIntervalDuration converts BreadthIntervalMinutes to a
// time.Duration. Falls back to 15 minutes when unset — see field
// comment for the throughput math behind that default.
func (c *CollectionConfig) BreadthIntervalDuration() time.Duration {
	if c.BreadthIntervalMinutes <= 0 {
		return 15 * time.Minute
	}
	return time.Duration(c.BreadthIntervalMinutes) * time.Minute
}

// BreadthBatchSizeOrDefault returns BreadthBatchSize or 2000 when
// unset.
func (c *CollectionConfig) BreadthBatchSizeOrDefault() int {
	if c.BreadthBatchSize <= 0 {
		return 2000
	}
	return c.BreadthBatchSize
}

// BreadthCooldownDuration converts BreadthCooldownDays to a
// time.Duration. Falls back to 7 days when unset.
func (c *CollectionConfig) BreadthCooldownDuration() time.Duration {
	if c.BreadthCooldownDays <= 0 {
		return 7 * 24 * time.Hour
	}
	return time.Duration(c.BreadthCooldownDays) * 24 * time.Hour
}

// BreadthFetchConcurrencyOrDefault returns BreadthFetchConcurrency or
// 8 when unset/invalid — the v0.27.8 fetcher-pool size for the
// contributor breadth worker.
func (c *CollectionConfig) BreadthFetchConcurrencyOrDefault() int {
	if c.BreadthFetchConcurrency <= 0 {
		return 8
	}
	return c.BreadthFetchConcurrency
}

// DistributionTrackingInterval converts DistributionTrackingIntervalDays
// to a time.Duration. Falls back to 180 days (6 months) when unset —
// the v0.24.0 design default.
func (c *CollectionConfig) DistributionTrackingInterval() time.Duration {
	if c.DistributionTrackingIntervalDays <= 0 {
		return 180 * 24 * time.Hour
	}
	return time.Duration(c.DistributionTrackingIntervalDays) * 24 * time.Hour
}

// DistributionTrackingWorkersOrDefault returns
// DistributionTrackingWorkers or 4 when unset.
func (c *CollectionConfig) DistributionTrackingWorkersOrDefault() int {
	if c.DistributionTrackingWorkers <= 0 {
		return 4
	}
	return c.DistributionTrackingWorkers
}

// DistributionTrackingStartInterval converts
// DistributionTrackingStartIntervalSec to a time.Duration. Falls back
// to 30 seconds when unset.
func (c *CollectionConfig) DistributionTrackingStartInterval() time.Duration {
	if c.DistributionTrackingStartIntervalSec <= 0 {
		return 30 * time.Second
	}
	return time.Duration(c.DistributionTrackingStartIntervalSec) * time.Second
}

// AdvisoryDrainValue is the effective advisory-drain setting: unset means
// on. The single default layer of the knob (SR-10).
func (c *CollectionConfig) AdvisoryDrainValue() bool {
	if c.AdvisoryDrain == nil {
		return true
	}
	return *c.AdvisoryDrain
}

// VulnScanTransitiveValue returns the effective transitive-scan
// setting. nil (absent from aveloxis.json) means the v0.27.136
// default: TRUE. An explicit false is the opt-out escape hatch.
// This accessor is the SINGLE default layer (SR-10) — consumers must
// never read the raw pointer.
func (c *CollectionConfig) VulnScanTransitiveValue() bool {
	if c.VulnScanTransitive == nil {
		return true
	}
	return *c.VulnScanTransitive
}

// DistributionTrackingCrossCheckSourcesValue returns the effective
// cross-check setting, defaulting to true when the JSON field is
// absent. v0.25.0 default. See the field doc on
// DistributionTrackingCrossCheckSources for the rationale.
func (c *CollectionConfig) DistributionTrackingCrossCheckSourcesValue() bool {
	if c.DistributionTrackingCrossCheckSources == nil {
		return true
	}
	return *c.DistributionTrackingCrossCheckSources
}

// DistributionTrackingImmediatePartialReclaimValue returns the
// effective immediate-reclaim setting (v0.25.3). Default true
// preserves v0.25.0/v0.25.1 behavior when the JSON field is
// absent — pointer-to-bool so we can tell "absent" from
// "explicitly false." See the field comment on
// CollectionConfig.DistributionTrackingImmediatePartialReclaim
// for the operator-framing rationale.
func (c *CollectionConfig) DistributionTrackingImmediatePartialReclaimValue() bool {
	if c.DistributionTrackingImmediatePartialReclaim == nil {
		return true
	}
	return *c.DistributionTrackingImmediatePartialReclaim
}

// defaultScancodeCloneDir returns the default scancode clone parent
// directory. Kept as a function (not a constant) so unit tests can
// adjust on OSes where /tmp is unconventional. Mirrors the pattern in
// defaultCloneDir for the main collection clone directory.
func defaultScancodeCloneDir() string {
	return "/tmp/aveloxis-scancode"
}

// ScancodeWorkersOrDefault returns ScancodeWorkers or 2 when unset
// (v0.21.0). Default 2 matches pre-v0.21.0 hardcoded concurrency. See
// CollectionConfig.ScancodeWorkers for the tuning rationale.
func (c *CollectionConfig) ScancodeWorkersOrDefault() int {
	if c.ScancodeWorkers <= 0 {
		return 2
	}
	return c.ScancodeWorkers
}

// ScancodeStartInterval converts ScancodeStartIntervalSec to a
// time.Duration. Falls back to 90 seconds when unset.
func (c *CollectionConfig) ScancodeStartInterval() time.Duration {
	if c.ScancodeStartIntervalSec <= 0 {
		return 90 * time.Second
	}
	return time.Duration(c.ScancodeStartIntervalSec) * time.Second
}

// ScancodeCadence converts ScancodeCadenceDays to a time.Duration.
// Falls back to 180 days (6 months) when unset.
func (c *CollectionConfig) ScancodeCadence() time.Duration {
	if c.ScancodeCadenceDays <= 0 {
		return 180 * 24 * time.Hour
	}
	return time.Duration(c.ScancodeCadenceDays) * 24 * time.Hour
}

// ScancodeCloneDirOrDefault returns ScancodeCloneDir or the default
// "/tmp/aveloxis-scancode" when unset.
func (c *CollectionConfig) ScancodeCloneDirOrDefault() string {
	if c.ScancodeCloneDir == "" {
		return defaultScancodeCloneDir()
	}
	return c.ScancodeCloneDir
}

// ScancodeShutdownGrace converts ScancodeShutdownGraceMinutes to a
// time.Duration.
//
// v0.23.7: zero (the default) maps to zero — immediate kill on stop.
// Pre-v0.23.7 the accessor returned 30 min on a zero input. The
// behavior change was driven by the operator observation that
// subprocesses surviving `aveloxis stop` can't deliver their output
// anyway. See the field docstring above for the full rationale.
//
// A positive value does NOT keep in-flight scans alive (they die at
// cancel since v0.23.3); it only lengthens the wait for the runners'
// post-kill DB bookkeeping. See the field docstring above.
func (c *CollectionConfig) ScancodeShutdownGrace() time.Duration {
	if c.ScancodeShutdownGraceMinutes <= 0 {
		return 0
	}
	return time.Duration(c.ScancodeShutdownGraceMinutes) * time.Minute
}

// ScancodeRunTimeout returns the BASE wall-clock timeout for a
// single scancode subprocess. v0.23.8. Defaults to 2 hours when
// unset (matching the pre-v0.23.8 hardcoded constant). The
// effective per-job timeout is computed by runOne as
// `min(base * 2^attempts, cap)` where attempts is the row's
// scancode_timeout_attempts counter.
func (c *CollectionConfig) ScancodeRunTimeout() time.Duration {
	if c.ScancodeRunTimeoutHours <= 0 {
		return 2 * time.Hour
	}
	return time.Duration(c.ScancodeRunTimeoutHours) * time.Hour
}

// ScancodeRunTimeoutCap returns the upper bound on the per-job
// adaptive scancode timeout. v0.23.8. Defaults to 24 hours.
func (c *CollectionConfig) ScancodeRunTimeoutCap() time.Duration {
	if c.ScancodeRunTimeoutCapHours <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(c.ScancodeRunTimeoutCapHours) * time.Hour
}

// ScancodeMaxInMemoryOrDefault returns the scancode --max-in-memory
// cap (v0.25.2). Defaults to 5000, matching the pre-v0.25.2
// hardcoded constant so legacy configs are unaffected. Negative or
// zero inputs collapse to the default — the value flows directly to
// a scancode CLI argument so a bogus number must never reach the
// subprocess.
func (c *CollectionConfig) ScancodeMaxInMemoryOrDefault() int {
	if c.ScancodeMaxInMemory <= 0 {
		return 5000
	}
	return c.ScancodeMaxInMemory
}

// ScorecardTimeout returns the per-attempt wall-clock cap for a
// single scorecard invocation (v0.27.5). Defaults to 15 minutes when
// unset or non-positive. Applied per ATTEMPT: the remote attempt gets
// the full window, and the local fallback (when one fires) gets a
// fresh window of its own.
func (c *CollectionConfig) ScorecardTimeout() time.Duration {
	if c.ScorecardTimeoutMinutes <= 0 {
		return 15 * time.Minute
	}
	return time.Duration(c.ScorecardTimeoutMinutes) * time.Minute
}

// ScorecardTokenCountOrDefault returns how many pool tokens to hand
// scorecard (v0.27.5). 0 means "all tokens" — the default. Negative
// inputs collapse to 0 so a bogus config value can't panic a slice
// bound downstream.
func (c *CollectionConfig) ScorecardTokenCountOrDefault() int {
	if c.ScorecardTokenCount < 0 {
		return 0
	}
	return c.ScorecardTokenCount
}

// ScancodeTimeoutCapStrikesOrDefault returns the consecutive at-cap
// timeout count after which a repo is sidelined (v0.27.6). Defaults
// to 3 when unset or non-positive — there is deliberately no "0 =
// disabled" escape hatch, because an at-cap timeout can never be
// cured by another attempt (the timeout is already at its maximum)
// and unlimited retries are exactly the pytorch/docs 27-claim spin
// loop this knob exists to end.
func (c *CollectionConfig) ScancodeTimeoutCapStrikesOrDefault() int {
	if c.ScancodeTimeoutCapStrikes <= 0 {
		return 3
	}
	return c.ScancodeTimeoutCapStrikes
}

// ScancodeIgnoreGlobsOrDefault returns the operator's scancode
// --ignore globs, normalizing "absent" and "empty list" to nil so
// the two JSON spellings produce identical effective behavior
// (no --ignore flags at all). v0.27.6.
func (c *CollectionConfig) ScancodeIgnoreGlobsOrDefault() []string {
	if len(c.ScancodeIgnoreGlobs) == 0 {
		return nil
	}
	return c.ScancodeIgnoreGlobs
}

// MailConfig configures the Gmail-backed transactional mailer
// (v0.19.0). When GmailUser is empty the mailer is a no-op — the rest
// of the application works without email enabled.
//
// Setup:
//  1. Enable 2-Step Verification on the Gmail account
//  2. Generate an App Password (https://myaccount.google.com/apppasswords)
//  3. Paste the 16-character password into GmailAppPassword
//
// SiteURL goes into outbound email bodies as the link target. Set it
// to the public-facing URL operators land on (e.g.
// https://your-host.example).
type MailConfig struct {
	GmailUser        string `json:"gmail_user"`
	GmailAppPassword string `json:"gmail_app_password"`
	FromName         string `json:"from_name"`
	SiteURL          string `json:"site_url"`

	// OperatorEmail (v0.27.12) is where fleet-level operator
	// notifications go — currently the new-vulnerabilities digest.
	// Empty (the default) disables operator notifications entirely;
	// the digest ticker never starts.
	OperatorEmail string `json:"operator_email"`

	// VulnDigestIncludeTransitive (v0.27.21): include
	// dependency_kind='transitive' findings in the operator digest.
	// Default false — the first transitive-enabled cycles would
	// otherwise blast a 50-item email of utility-package findings.
	VulnDigestIncludeTransitive bool `json:"vuln_digest_include_transitive"`

	// VulnDigestIncludeDev (v0.27.46, summary/19 P3 — decision #1):
	// include findings on non-runtime-scope dependencies
	// (dev/test/build/optional/peer) in the operator digest. Default
	// false so the P2 Python dev-tooling expansion never floods the
	// email; runtime-scope findings always digest.
	VulnDigestIncludeDev bool `json:"vuln_digest_include_dev"`

	// VulnDigestMinSeverity is the severity floor for the digest:
	// CRITICAL, HIGH (default — admits CRITICAL+HIGH), MEDIUM, LOW,
	// or ALL (everything incl. UNKNOWN). Unrecognized values fall
	// back to HIGH.
	VulnDigestMinSeverity string `json:"vuln_digest_min_severity"`

	// VulnDigestIntervalHours is the minimum gap between digest
	// emails (default 24). The ticker checks hourly; a digest is
	// sent only when the interval has elapsed (less half a check,
	// db.DigestWindow; 0.29.303) AND new findings exist — quiet
	// windows produce no email.
	VulnDigestIntervalHours int `json:"vuln_digest_interval_hours"`
}

// VulnDigestMinSeverityOrDefault returns the configured digest floor,
// defaulting to HIGH when unset.
func (m MailConfig) VulnDigestMinSeverityOrDefault() string {
	if strings.TrimSpace(m.VulnDigestMinSeverity) == "" {
		return "HIGH"
	}
	return m.VulnDigestMinSeverity
}

// VulnDigestInterval returns the configured digest interval,
// defaulting to 24h when unset or non-positive.
func (m MailConfig) VulnDigestInterval() time.Duration {
	if m.VulnDigestIntervalHours <= 0 {
		return 24 * time.Hour
	}
	return time.Duration(m.VulnDigestIntervalHours) * time.Hour
}

// Load reads configuration from a JSON file.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("%w: %w", ErrNotFound, err)
	}
	if err != nil {
		return nil, fmt.Errorf("reading config: %w", err)
	}

	cfg := DefaultConfig()
	if err := json.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parsing config: %w", err)
	}
	if err := cfg.validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}
	cfg.loadWarnings = removedKeyWarnings(data)
	if w := cfg.Database.tlsWarning(); w != "" {
		cfg.loadWarnings = append(cfg.loadWarnings, w)
	}
	return cfg, nil
}

// removedKeyWarnings names every removed key the raw file still carries.
func removedKeyWarnings(data []byte) []string {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil
	}
	var out []string
	for key, replacement := range removedKeys {
		block, field, _ := strings.Cut(key, ".")
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw[block], &fields); err != nil {
			continue
		}
		if _, present := fields[field]; present {
			out = append(out, fmt.Sprintf("config key %s is ignored — it was removed: %s", key, replacement))
		}
	}
	sort.Strings(out)
	return out
}

// ErrNotFound is Load's answer to a config file that does not exist — the
// ONE case a command may run on the compiled defaults (cmd/aveloxis
// loadConfig). Every other Load error (unreadable, unparsable, invalid)
// is a file the operator wrote and must not be silently replaced.
var ErrNotFound = errors.New("config file not found")

// MailerConfig is the mailer's configuration as aveloxis.json gives it —
// the one derivation every process's mailer is built from (cmd's
// newWebServer, apiOptions, wireDigestMailer and test-mail; stage 1f of
// summary/59 moved it here from cmd so Load validates the same value).
func (c *Config) MailerConfig() mailer.Config {
	return mailer.Config{
		GmailUser:        c.Mail.GmailUser,
		GmailAppPassword: c.Mail.GmailAppPassword,
		FromName:         c.Mail.FromName,
		SiteURL:          c.Mail.SiteURL,
		OperatorEmail:    c.Mail.OperatorEmail,
		SPAURL:           c.Web.SPAURL,
	}
}

// validate refuses values no accessor can honour without a silent
// coercion (SR-10: one default layer, never a clamp the operator cannot
// see). Every refusal names the JSON key.
func (c *Config) validate() error {
	// An invalid mail block is fatal at load (N7, stage 1f of summary/59),
	// as every other invalid value is since v0.29.61: a half-filled block
	// (one of gmail_user / gmail_app_password), a user that is not an
	// address, a password that is not an App Password, a bad site_url.
	// Until now mailer.New logged a WARN and ran with mail disabled, so an
	// operator who mistyped the password found out at the first refused
	// confirmation link. An empty block (mail off) is valid.
	if err := mailer.ValidateConfig(c.MailerConfig()); err != nil {
		return fmt.Errorf("mail: %w", err)
	}
	// github.base_url has no twin of the two GitLab rules below (0.29.101
	// round 1, declined): GitHub Enterprise is finished as a designed feature
	// on the forge-instances shape (worklist 44, the 0.29.57 decision), and
	// until then the public default is the only supported value — an https
	// rule applies at key-lend time (platform.IsPublicGitHubBase).
	// gitlab.base_url names the one instance the GitLab keys are sent to
	// and the web base every classifier takes as its hint (0.29.100). A
	// value from which no web base derives (no scheme, a query, …) would
	// build keyed clients from one string while every gate read "no
	// instance" (round-4 review): refused here. Empty means no instance.
	if b := strings.TrimSpace(c.GitLab.BaseURL); b != "" {
		if _, ok := platform.GitLabWebBaseForAPI(b); !ok {
			// Echoed redacted (the refusal lands in the log; a pasted token
			// must not). The suffix is required from 0.29.101: the REST
			// client appends to the base as given.
			return fmt.Errorf("gitlab.base_url %q is not an absolute http:// or https:// URL of the instance's API ending in %s, such as https://gitlab.example.org%s (no query, fragment or user name); empty it to run without a GitLab instance", platform.RedactURLUserinfo(b), platform.GitLabAPISuffix, platform.GitLabAPISuffix)
		}
	}
	// web.session_idle_minutes (0.29.113): 0 is the default; a negative
	// value, or one past the session's absolute life, is refused here.
	if c.Web.SessionIdleMinutes < 0 || c.Web.SessionIdleMinutes > MaxSessionIdleMinutes {
		return fmt.Errorf("web.session_idle_minutes %d is not between 1 and %d (0 for the default, %d)", c.Web.SessionIdleMinutes, MaxSessionIdleMinutes, DefaultSessionIdleMinutes)
	}
	// web.gitlab_base_url is the instance people sign in through: the
	// OAuth endpoints and the /api/v4/user read are appended to it and the
	// users rows record it (0.29.101, the round-6 sibling of the rule
	// above). A value that is not an instance's web URL — the API URL, no
	// scheme, a query, a user name — is refused here, not at the first
	// failed sign-in; its error text is not wrapped (it echoes the raw
	// value). Empty means gitlab.com.
	if b := strings.TrimSpace(c.Web.GitLabBaseURL); b != "" {
		if _, err := model.NormalizeInstanceWebBase(b); err != nil {
			return fmt.Errorf("web.gitlab_base_url %q is not an absolute http:// or https:// URL of the GitLab instance's web site, such as https://gitlab.example.org (not its %s API URL; no query, fragment or user name); empty it to sign in through %s", platform.RedactURLUserinfo(b), platform.GitLabAPISuffix, platform.PublicGitLabWebBase)
		}
	}
	for name, word := range c.Capacity {
		if _, known := capacity.Shipped[name]; !known {
			return fmt.Errorf("capacity.%s is not a quota — the quotas are %s", name, strings.Join(capacity.QuotaNames(), ", "))
		}
		if _, err := capacity.ParseSource(word); err != nil || strings.TrimSpace(word) == "" {
			return fmt.Errorf("capacity.%s is %q — use WEB (the admin Capacity page decides; what a missing line means), DEFAULT, SHADOW or OFF", name, word)
		}
	}
	if t := int64(c.HTTPTimeoutSeconds); t <= 0 || t > MaxHTTPTimeoutSeconds {
		return fmt.Errorf("http_timeout_seconds is %d — use a number of seconds between 1 and %d, or omit it for the %v default", c.HTTPTimeoutSeconds, MaxHTTPTimeoutSeconds, httpserver.DefaultTimeout)
	}
	if c.Collection.MavenRepositories != nil {
		for i, raw := range *c.Collection.MavenRepositories {
			if err := validateMavenRepositoryURL(raw); err != nil {
				// The value is not echoed: it may hold a credential.
				return fmt.Errorf("collection.maven_repositories[%d] %w", i, err)
			}
		}
	}
	if u := c.Collection.RepositoryHostThreatListURL; u != nil && strings.TrimSpace(*u) != "" {
		if err := validateMavenRepositoryURL(*u); err != nil {
			return fmt.Errorf("collection.repository_host_threat_list_url %s — use an https URL of a list of host names, or an empty string to turn the threat-list signal off", err)
		}
	}
	if m := c.Collection.AdvisorySettleMinutes; m != nil && (*m <= 0 || *m > MaxAdvisorySettleMinutes) {
		return fmt.Errorf("collection.advisory_settle_minutes is %d — use 1 to %d (unset: %d). The settler cannot be turned off: cached repository pages have no time limit, so without it they would stop following advisory changes",
			*m, MaxAdvisorySettleMinutes, DefaultAdvisorySettleMinutes)
	}
	if h := c.Collection.AdvisoryFirstFillHoldHours; h != nil && (*h < 0 || *h > MaxAdvisoryFirstFillHoldHours) {
		return fmt.Errorf("collection.advisory_first_fill_hold_hours is %d — use 0 (no hold) to %d (unset: %d)",
			*h, MaxAdvisoryFirstFillHoldHours, DefaultAdvisoryFirstFillHoldHours)
	}
	if err := c.Collection.validateAdvisorySources(); err != nil {
		return err
	}
	if h := c.Collection.RepositoryHostCheckHours; h != nil && (*h < 0 || *h > MaxSupplyChainRefreshHours) {
		return fmt.Errorf("collection.repository_host_check_hours is %d — use a number of hours between 1 and %d, 0 for no check, or omit it for the default of %d",
			*h, MaxSupplyChainRefreshHours, DefaultRepositoryHostCheckHours)
	}
	if n := c.Collection.ManifestReadCPUSeconds; n != nil && (*n < 1 || *n > MaxManifestReadCPUSeconds) {
		return fmt.Errorf("collection.manifest_read_cpu_seconds is %d — use a number of seconds between 1 and %d, or omit it for the default of %d (there is no unlimited: a hostile repository would hold a collection worker for as long as its files asked)",
			*n, MaxManifestReadCPUSeconds, DefaultManifestReadCPUSeconds)
	}
	if n := c.Collection.ManifestReadMemoryMB; n != nil && (*n < 1 || *n > MaxManifestReadMemoryMB) {
		return fmt.Errorf("collection.manifest_read_memory_mb is %d — use a number of mebibytes between 1 and %d, or omit it for the default of %d (there is no unlimited)",
			*n, MaxManifestReadMemoryMB, DefaultManifestReadMemoryMB)
	}
	if n := c.Collection.PackageKeyFillRows; n != nil && (*n < 0 || *n > MaxPackageKeyFillRows) {
		return fmt.Errorf("collection.package_key_fill_rows is %d — use a number of rows between 1 and %d, 0 to turn the fill off, or omit it for the default of %d",
			*n, MaxPackageKeyFillRows, DefaultPackageKeyFillRows)
	}
	if n := c.Collection.OSVPagesPerQuery; n != nil && (*n < 0 || *n > MaxOSVPagesPerQuery) {
		return fmt.Errorf("collection.osv_pages_per_query is %d — use a number of pages between 1 and %d to cap an answer, or 0 (or omit it) to read every answer to its end",
			*n, MaxOSVPagesPerQuery)
	}
	if n := c.Collection.OSVRejectedQueriesPerBatch; n != nil && (*n < 0 || *n > MaxOSVRejectedQueriesPerBatch) {
		return fmt.Errorf("collection.osv_rejected_queries_per_batch is %d — use a number between 0 (isolate none: the first query OSV refuses fails the scan) and %d (the queries in one batch), or omit it for the default of %d",
			*n, MaxOSVRejectedQueriesPerBatch, DefaultOSVRejectedQueriesPerBatch)
	}
	if h := c.Collection.SupplyChainRefreshHours; h != nil && (*h < 0 || *h > MaxSupplyChainRefreshHours) {
		return fmt.Errorf("collection.supply_chain_refresh_hours is %d — use a number of hours between 1 and %d, 0 for no scheduled refresh, or omit it for the daily default", *h, MaxSupplyChainRefreshHours)
	}
	if mb := c.API.ResponseCacheMB; mb != nil && (*mb < 0 || int64(*mb) > MaxResponseCacheMB) {
		return fmt.Errorf("api.response_cache_mb is %d — use a number of megabytes between 1 and %d to turn the response cache on, or 0 (the default, and what omitting it means) to keep only the weekly time series and top contributors (at most 1,000 answers) and the metric series (at most another 1,000)", *mb, MaxResponseCacheMB)
	}
	if spa := c.Web.SPAURL; spa != "" {
		// With it set, spa_url starts the mailed page links (group, pending
		// approvals, email confirmation; welcome and digest links stay on
		// mail.site_url) and the OAuth return: the rule
		// mail.site_url has, plus the canonical form, because every reader
		// appends "/page.html" to the value as written (2026-10-04).
		if err := mailer.ValidateSiteURL("web.spa_url", spa); err != nil {
			return err
		}
		if strings.HasSuffix(spa, "/") {
			return errors.New("web.spa_url ends with a slash — use the front end's origin as is, such as https://gui.example (each link appends /page.html to it)")
		}
		// The OAuth return compares the front end's next (built from the
		// browser's location.origin) against this value as written, and the
		// front end is served at its origin's root, so the value must be
		// exactly what the address bar shows: one normaliser computes that
		// origin and anything else is refused (reviews 2026-10-04: a default
		// port, a leading zero, a trailing colon, uppercase, a Unicode host,
		// an uncompressed IPv6 literal or a path each sent every SPA sign-in
		// to /dashboard with only a WARN). Parsed once more here rather than
		// inside the helper so no url.Parse error can echo the value.
		u, err := url.Parse(spa)
		if err != nil {
			return errors.New("web.spa_url is not a URL")
		}
		if origin, err := browserOrigin(u); err != nil || origin != spa {
			return errors.New("web.spa_url is not the origin as the browser's address bar shows it (lowercase scheme and ASCII host, an IPv4 address in dotted-decimal form, no default port, no leading zero, no path), such as https://gui.example or http://localhost:8000")
		}
	}
	if n := len(c.API.FrontEndSecret); n > 0 && n < MinFrontEndSecretLen {
		return fmt.Errorf("api.front_end_secret is %d characters — use at least %d (openssl rand -hex 32), or omit it to count every request", n, MinFrontEndSecretLen)
	}
	if r := strings.TrimSpace(c.Web.SignupEscrowRecipient); r != "" {
		if _, err := age.ParseX25519Recipient(r); err != nil {
			// The value is a public key: safe to name.
			return fmt.Errorf("web.signup_escrow_recipient is not an age public key (age1…): %v — generate one with aveloxis signup-escrow keygen, or omit it", err)
		}
	}
	for field, tp := range map[string]string{"api.trusted_proxy": c.API.TrustedProxy, "web.trusted_proxy": c.Web.TrustedProxy} {
		if err := validateTrustedProxy(field, tp); err != nil {
			return err
		}
	}
	if c.API.FrontEndSecret != "" && c.API.TrustedProxy == "" {
		// The API believes the mark only from trusted_proxy: without one the
		// secret would be logged as set and never take effect.
		return fmt.Errorf("api.front_end_secret is set but api.trusted_proxy is empty — the secret is believed only from the trusted proxy; set api.trusted_proxy (127.0.0.1 for nginx on the same host) or omit api.front_end_secret")
	}
	if sec := c.API.CacheRewarmSeconds; sec != nil && (*sec < 0 || int64(*sec) > MaxCacheRewarmSeconds) {
		return fmt.Errorf("api.cache_rewarm_seconds is %d — use a number of seconds between 1 and %d, 0 to turn the re-warm off, or omit it for the %d s default (it applies only while api.response_cache_mb is set)", *sec, MaxCacheRewarmSeconds, DefaultCacheRewarmSeconds)
	}
	// The outbound-address rule's trust is parsed by the one parser the
	// collector uses (0.29.132): a bad entry refuses the file here, with
	// the key, rather than at the first collection.
	if _, err := platform.NewOutboundPolicy(c.Collection.PrivateNetworkHosts); err != nil {
		return fmt.Errorf("collection.private_network_hosts: %w — each entry is a host name or an address range in CIDR form (link-local is never allowed)", err)
	}
	// The forge hosts under their own keys: a link-local base_url is refused
	// as such, not as a private_network_hosts entry.
	for key, raw := range map[string]string{"github.base_url": c.GitHub.BaseURL, "gitlab.base_url": c.GitLab.BaseURL, "web.gitlab_base_url": c.Web.GitLabBaseURL} {
		if host := forgeHost(raw); host != "" {
			if _, err := platform.NewOutboundPolicy([]string{host}); err != nil {
				return fmt.Errorf("%s: its host is trusted by the outbound-address rule, which refuses it: %w", key, err)
			}
		}
	}
	return nil
}

// forgeHost is the host of a configured forge URL, "" when none.
func forgeHost(raw string) string {
	if u, err := url.Parse(strings.TrimSpace(raw)); err == nil {
		return u.Hostname()
	}
	return ""
}

// OutboundAllowlist is the trust of the outbound-address rule (0.29.132):
// collection.private_network_hosts as written, plus the hosts of the
// configured forge instances (github.base_url, gitlab.base_url,
// web.gitlab_base_url), which a self-hosted forge on a private network
// needs and an operator should not have to repeat.
func (c *Config) OutboundAllowlist() []string {
	out := append([]string(nil), c.Collection.PrivateNetworkHosts...)
	for _, raw := range []string{c.GitHub.BaseURL, c.GitLab.BaseURL, c.Web.GitLabBaseURL} {
		if host := forgeHost(raw); host != "" {
			out = append(out, host)
		}
	}
	return out
}

// OutboundPolicy is the outbound-address rule built from OutboundAllowlist
// — what loadConfig installs for the collector (SR-17: one parser, one rule).
func (c *Config) OutboundPolicy() (*platform.OutboundPolicy, error) {
	return platform.NewOutboundPolicy(c.OutboundAllowlist())
}

// MaxSupplyChainRefreshHours is the largest cadence a time.Duration can
// hold: above it the hours-to-Duration product overflows and the ticker
// panics at serve start on a value Load had accepted (review round 1).
const MaxSupplyChainRefreshHours = int(math.MaxInt64 / int64(time.Hour))

// browserIDNA is the WHATWG domain-to-ASCII profile (UTS 46, nontransitional,
// no STD3 rules, no hyphen placement check): browsers accept an underscore
// or a hyphen anywhere in a label, and the spa_url rule must accept what a
// browser shows (idna.Lookup refuses both; round-3 review).
var browserIDNA = idna.New(idna.MapForLookup(), idna.BidiRule(), idna.CheckJoiners(true), idna.StrictDomainName(false), idna.CheckHyphens(false), idna.Transitional(false))

// ipv4Candidate is WHATWG's "ends in a number" test: a host whose last
// label (a trailing dot stripped) is all digits or 0x-hex is parsed as an
// IPv4 address, so 127.1, 010.1.2.3 and 0xa.1.2.3 are rewritten.
func ipv4Candidate(host string) bool {
	labels := strings.Split(strings.TrimSuffix(host, "."), ".")
	last := labels[len(labels)-1]
	if last == "" {
		return false
	}
	if strings.HasPrefix(strings.ToLower(last), "0x") {
		return strings.Trim(strings.ToLower(last[2:]), "0123456789abcdef") == ""
	}
	return strings.Trim(last, "0123456789") == ""
}

// browserOrigin is the origin a browser reports as location.origin for u
// (WHATWG URL serialisation): lowercase scheme; the host as a browser shows
// it — a bracketed IPv6 literal compressed, an IPv4 candidate only in its
// dotted-decimal form, a name through browserIDNA; the port only when it is
// not the scheme's default; and nothing else — no path, no trailing colon.
// The one normaliser the spa_url rule compares against (SR-17).
func browserOrigin(u *url.URL) (string, error) {
	scheme := strings.ToLower(u.Scheme)
	host := u.Hostname()
	switch {
	case strings.HasPrefix(u.Host, "["):
		// Declined for the IPv4-mapped form ([::ffff:10.1.2.3]): Go prints
		// the embedded address dotted, a browser prints ::ffff:a01:203, so
		// the two can never agree and the value is refused — nobody serves a
		// front end at that literal (round-3 review).
		ip := net.ParseIP(host)
		if ip == nil {
			return "", errors.New("not an IPv6 literal")
		}
		host = "[" + ip.String() + "]"
	case ipv4Candidate(host):
		ip := net.ParseIP(host)
		if ip == nil || ip.To4() == nil || ip.String() != host {
			return "", errors.New("an IPv4 address a browser rewrites")
		}
	default:
		ascii, err := browserIDNA.ToASCII(host)
		if err != nil {
			return "", err
		}
		host = ascii
	}
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil {
			return "", err
		}
		if !((scheme == "https" && n == 443) || (scheme == "http" && n == 80)) {
			host += ":" + strconv.Itoa(n)
		}
	}
	return scheme + "://" + host, nil
}

// SlogLevel returns the slog.Level corresponding to the LogLevel string.
func (c *Config) SlogLevel() slog.Level {
	switch strings.ToLower(c.LogLevel) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// GitHubAPIBase is the REST host this deployment's GitHub keys belong to:
// the operator's github.base_url when set, else public GitHub. One spelling,
// because every caller that holds the key pool needs the same answer and the
// ones that guessed sent Enterprise tokens to api.github.com (v0.29.57).
// Safe on a nil receiver: a config with no github block means public GitHub.
func (p *PlatformConfig) GitHubAPIBase() string {
	if p != nil {
		return platform.GitHubAPIBaseOrPublic(p.BaseURL)
	}
	return platform.PublicGitHubAPIBase
}

// MaterializedViewsValue returns whether this deployment has materialized
// views, defaulting to TRUE when the field is absent. This accessor is the
// SINGLE default layer (SR-10) — consumers must never read the raw pointer.
func (c *CollectionConfig) MaterializedViewsValue() bool {
	if c.MaterializedViews == nil {
		return true
	}
	return *c.MaterializedViews
}

// DefaultOSVRejectedQueriesPerBatch is ten times the most refused queries
// any repository's batch has had in production (one each, four repositories,
// 2026-09-22 log): room for a repository with several malformed purls,
// while a repository whose every purl is refused costs eleven requests per
// batch, not a thousand. MaxOSVRejectedQueriesPerBatch is OSV's own limit on
// the queries in one batch: no batch can have more to isolate.
const (
	DefaultOSVRejectedQueriesPerBatch = 10
	MaxOSVRejectedQueriesPerBatch     = 1000
)

// DefaultMavenRepositories is Maven Central, and the Jenkins project's public
// repository, where Jenkins plugins and their parents are published and
// Central does not carry them (summary/69's sample).
var DefaultMavenRepositories = []string{"https://repo1.maven.org/maven2", "https://repo.jenkins-ci.org/public"}

// DeclaredRepositoryFetchValue is the effective value: on unless set off.
// The single default layer.
func (c *CollectionConfig) DeclaredRepositoryFetchValue() bool {
	return c.DeclaredRepositoryFetch == nil || *c.DeclaredRepositoryFetch
}

// MavenRepositoryList is the effective list of Maven repositories, each
// with no trailing slash. The single default layer.
func (c *CollectionConfig) MavenRepositoryList() []string {
	if c.MavenRepositories == nil {
		return append([]string(nil), DefaultMavenRepositories...)
	}
	out := make([]string, 0, len(*c.MavenRepositories))
	for _, raw := range *c.MavenRepositories {
		out = append(out, strings.TrimRight(strings.TrimSpace(raw), "/"))
	}
	return out
}

// MavenRepositoryHosts are the hosts of the effective list (a host is never
// a secret, a URL may be), each in hostguard's one spelling, WITH its port
// when it has one other than the default: the console lists them, the
// daily check looks at them and a distrust decision names them, and each
// must mean the host the fetch path asks (it used to drop the port, so
// distrusting `nexus.corp` did nothing to `nexus.corp:8443`).
func (c *CollectionConfig) MavenRepositoryHosts() []string {
	var out []string
	for _, raw := range c.MavenRepositoryList() {
		if h := hostguard.OfURL(raw); h != "" {
			out = append(out, h)
		}
	}
	return out
}

// validateMavenRepositoryURL is the load-time rule for one configured
// repository. Its errors do not repeat the value.
func validateMavenRepositoryURL(raw string) error {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return errors.New("is not a URL")
	}
	switch {
	case u.Scheme != "https":
		return errors.New("must be an https URL")
	case u.User != nil:
		return errors.New("must not carry credentials (a user name or a password in the URL)")
	case u.Hostname() == "":
		return errors.New("has no host")
	case u.RawQuery != "" || u.Fragment != "":
		return errors.New("must not carry a query or a fragment")
	}
	if addr, perr := netip.ParseAddr(u.Hostname()); perr == nil {
		a := addr.Unmap().WithZone("")
		if a.IsLinkLocalUnicast() || a.IsLinkLocalMulticast() {
			return errors.New("names a link-local address, which is never reached")
		}
	}
	return nil
}

// The limits on the process that reads one repository's manifests (0.29.213).
// PROVISIONAL (summary/71, section 8): the operator sets them.
//
// DefaultManifestReadCPUSeconds. What an honest build costs was measured in
// the child itself, on the largest shapes the review built (an Apple
// M-series machine): a Maven reactor of 2,000 modules under a fetched parent
// that manages a thousand artifacts and imports twenty BOMs used half a
// second of CPU time, and a Gradle build of 3,000 projects under a platform
// that imports thirty BOMs used 0.7 s (CPU time on every thread, the garbage
// collector's included). Remeasured for 0.30.4 on the same kind of machine:
// about 2.1 s for that Gradle build and 0.8 s for the Maven one (the rise came
// between 0.29.213 and 0.29.316), so three minutes is now some 85 times the
// larger. It was some 250 times the larger when chosen, for a
// machine several times slower and a build many times larger than any
// measured, and it is what a hostile repository can cost one worker in CPU
// time per analysis. (120 until 0.29.214; raised by the operator, 2026-11-20:
// the measurements are an M-series machine's with nothing else running, and
// a production host's cores are slower and loaded.) TestTheLargestHonestBuildsAreFarInsideTheDefaultLimits
// (internal/collector) reads both under the defaults and holds them to a
// fiftieth of this.
//
// DefaultManifestReadMemoryMB. 2,048 since 0.29.217 (operator, 2026-11-21:
// "Raise the default memory setting to 2048 MiB. That doubles the largest
// file read for every format, and doubles the worst case one reading can
// use."); 1,024 before. The same two builds hold about 100 MiB (the Gradle
// build of 3,000 projects; 97 MiB measured 2026-12-21) and about 30 MiB (the
// Maven reactor of 2,000 modules; 26 MiB) at most, so the default is some
// twenty times the larger (the test holds them to a tenth). It is also what a worker's CHILD may take from the host at worst:
// the limit is on the Go heap, resident memory has been measured at up to
// about one and a half times it (1.47, the largest ratio a reviewer saw,
// round 9; the table below, of honest files at 1,024 MiB, saw 1.3), so
// with forty workers all reading hostile
// repositories at the same moment, eighty gibibytes of heap and up to
// about a hundred and twenty resident in the children. The worker itself
// also holds what the child returns of names and declarations, up to this
// same setting (collector: runManifestChild's held), so in that worst case
// up to about eighty gibibytes more inside serve; nothing was measured for
// that holding at 2,048.
//
// The lockfiles are read by the same child and are the larger demand: a
// lockfile is read whole and has no largest size. Measured THROUGH THE CHILD
// AT 1,024 MiB, the default then and half the default now (the table is as
// measured, not rescaled), on an Apple M-series machine (0.29.214, review round 7:
// honest generated files, sizes stepped; "read" is the largest step read
// and "stopped" the next, at which the child ended itself at the limit):
//
//	format                       read     stopped   heap peak   resident peak
//	package-lock.json (v3)       448 MB   512 MB    2.2 x file  1,234 MiB
//	package-lock.json (v1)       448 MB   512 MB    2.3 x       1,212 MiB
//	composer.lock                512 MB   640 MB    1.7 x         975 MiB
//	yarn.lock (v1)               320 MB   384 MB    2.6 x       1,089 MiB
//	yarn.lock (berry)            320 MB   384 MB    2.7 x       1,180 MiB
//	Gemfile.lock                  96 MB   128 MB    8.9 x       1,188 MiB
//	stack.yaml.lock               80 MB    96 MB   11.2 x       1,087 MiB
//	pnpm-lock.yaml (v9)           79 MB    95 MB   12.5 x       1,318 MiB
//	pnpm-lock.yaml (v6)           64 MB    80 MB   13.0 x         832 MiB heap, 1,065 resident
//	pubspec.lock                  64 MB    80 MB   13.6 x       1,076 MiB
//
// So a limit of 1,024 MiB could hold a YAML lockfile (pnpm, pubspec, stack)
// of some 64 MB and the JSON and yarn formats past 300 MB; what is READ
// since 0.29.215 is decided before the read, by the file's size times its
// format's cost (collector.readCostMeasured). Two things these numbers are
// not. The heap peak is the largest the child's watchdog SAW, ten times a
// second, with Go's collector pressed to nine tenths of the limit; a
// reading that is near the limit is stopped on some runs and not others.
// And the limit is on the Go heap's objects: what the system counted
// resident was up to 1.3 times the setting in THESE runs (a later review
// saw 1.47, as above), which is what a worker's child can take from the
// host. Each reading took under 35 s of CPU time (the
// YAML formats, most of it the collector's), and the others under 13 s. The
// largest lockfile among the 50,000 of the fleet this was sized against
// holds 6,749 packages, under a megabyte.
//
// A file whose size alone is more than the limit leaves is not read at all
// and is one manifest or lockfile that failed (collector.cloneFileTooLarge).
//
// The maxima. MaxManifestReadCPUSeconds is a day: the longest an analysis
// is ever let read one clone for, and small enough that everything derived
// from the limit is a valid Duration (the parent's clock allowance is a
// minute and four times it, four days; until 0.29.214 the maximum was what
// fits a Duration, and the allowance derived from the largest values
// overflowed to a negative one, so the reader was stopped at its first
// check). MaxManifestReadMemoryMB is what fits a count of bytes; nothing is
// derived from the memory limit but a share of it.
const (
	DefaultManifestReadCPUSeconds = 180
	DefaultManifestReadMemoryMB   = 2048
	MaxManifestReadCPUSeconds     = 24 * 60 * 60
	MaxManifestReadMemoryMB       = int(math.MaxInt64 >> 20)
)

// ManifestReadCPULimit is the effective CPU time the manifest-reading child
// may use. The single default layer.
func (c *CollectionConfig) ManifestReadCPULimit() time.Duration {
	n := DefaultManifestReadCPUSeconds
	if c.ManifestReadCPUSeconds != nil {
		n = *c.ManifestReadCPUSeconds
	}
	return time.Duration(n) * time.Second
}

// ManifestReadMemoryLimit is the effective heap, in bytes, the
// manifest-reading child may hold. The single default layer.
func (c *CollectionConfig) ManifestReadMemoryLimit() int64 {
	n := DefaultManifestReadMemoryMB
	if c.ManifestReadMemoryMB != nil {
		n = *c.ManifestReadMemoryMB
	}
	return int64(n) << 20
}

// The advisory settler's interval. The default is five minutes: a page then
// follows an advisory change within a few minutes, and the changes one wave
// of scans makes to an advisory are settled as one stamp per holder, not
// one per scan. The maximum is a day.
const (
	DefaultAdvisorySettleMinutes = 5
	MaxAdvisorySettleMinutes     = 24 * 60
)

// AdvisorySettleInterval is the effective rest between two passes of the
// advisory settler. The single default layer.
func (c *CollectionConfig) AdvisorySettleInterval() time.Duration {
	n := DefaultAdvisorySettleMinutes
	if c.AdvisorySettleMinutes != nil {
		n = *c.AdvisorySettleMinutes
	}
	return time.Duration(n) * time.Minute
}

// The first-fill hold's bound. The default is a day: the drain asks for one
// advisory at a time, and the fleet measured on 2026-11-28 held 29,193
// advisories, which at one to four requests a second is two to eight hours;
// a day leaves three times the slowest of those. A fleet with more
// advisories, or a slower link, raises it: advisories divided by the
// requests a second its drain makes. The maximum is thirty days.
const (
	DefaultAdvisoryFirstFillHoldHours = 24
	MaxAdvisoryFirstFillHoldHours     = 30 * 24
)

// AdvisoryFirstFillHold is the effective bound of the first-fill hold. The
// single default layer.
func (c *CollectionConfig) AdvisoryFirstFillHold() time.Duration {
	n := DefaultAdvisoryFirstFillHoldHours
	if c.AdvisoryFirstFillHoldHours != nil {
		n = *c.AdvisoryFirstFillHoldHours
	}
	return time.Duration(n) * time.Hour
}

// The exploitation catalogues a configuration may name.
const (
	CatalogueKEV  = "kev"
	CatalogueEUVD = "euvd"
)

// The enrichment sources' defaults, each with its reason.
const (
	// The catalogue and the score file are published once a day.
	DefaultAdvisorySourceHours = 24
	MaxAdvisorySourceHours     = 7 * 24
	// The CVE file is about 700 MB and a record's state changes rarely: a
	// week bounds how long a newly rejected CVE goes unmarked without a
	// daily download of that size.
	DefaultCVERecordsDays = 7
	MaxCVERecordsDays     = 90
	// The band. 10% is the reference threshold of the score's own
	// published evaluation; on 2026-11-28 it marked 686 of the 18,754
	// scored CVEs production's findings carry (3.7%). The lower value is
	// half of it: over three consecutive daily files no score crossed
	// from above 10% to below 5%, and one crossed 10% itself.
	DefaultLikelyUpperPercent = 10.0
	DefaultLikelyLowerPercent = 5.0
	// The guard. On ordinary days a source's file clears one fact or none
	// (measured on the same files); 5% and 20 are far above that and far
	// below a file that has lost a real part of itself.
	DefaultSourceClearSharePercent = 5.0
	DefaultSourceClearMin          = 20
)

func (c *CollectionConfig) validateAdvisorySources() error {
	if c.ExploitedCatalogues != nil {
		seen := map[string]bool{}
		for _, name := range *c.ExploitedCatalogues {
			if name != CatalogueKEV && name != CatalogueEUVD {
				return fmt.Errorf("collection.exploited_catalogues names %q — use %q, %q, both, or an empty list for none", name, CatalogueKEV, CatalogueEUVD)
			}
			if seen[name] {
				return fmt.Errorf("collection.exploited_catalogues names %q twice", name)
			}
			seen[name] = true
		}
	}
	if d := c.CVERecordsDays; d != nil && (*d < 0 || *d > MaxCVERecordsDays) {
		return fmt.Errorf("collection.cve_records_days is %d — use 1 to %d, 0 for no CVE records, or omit it for the default of %d", *d, MaxCVERecordsDays, DefaultCVERecordsDays)
	}
	if h := c.AdvisorySourceHours; h != nil && (*h < 1 || *h > MaxAdvisorySourceHours) {
		return fmt.Errorf("collection.advisory_source_hours is %d — use 1 to %d (unset: %d); turn a source off with exploited_catalogues or epss_scores", *h, MaxAdvisorySourceHours, DefaultAdvisorySourceHours)
	}
	upper, lower := c.LikelyBand()
	if !(upper > 0 && upper <= 1) || !(lower >= 0 && lower <= upper) {
		return fmt.Errorf("collection.likely_upper_percent is %v and likely_lower_percent is %v — use 0 <= lower <= upper <= 100 with upper above 0 (unset: %v and %v)",
			upper*100, lower*100, DefaultLikelyUpperPercent, DefaultLikelyLowerPercent)
	}
	if p := c.SourceClearSharePercent; p != nil && !(*p > 0 && *p <= 100) {
		return fmt.Errorf("collection.source_clear_share_percent is %v — use a value above 0 and at most 100 (unset: %v). 100 holds no load", *p, DefaultSourceClearSharePercent)
	}
	if m := c.SourceClearMin; m != nil && *m < 1 {
		return fmt.Errorf("collection.source_clear_min is %d — use 1 or more (unset: %d)", *m, DefaultSourceClearMin)
	}
	return nil
}

// AdvisoryTickerValue is the effective re-linking setting: unset means on.
func (c *CollectionConfig) AdvisoryTickerValue() bool {
	return c.AdvisoryTicker == nil || *c.AdvisoryTicker
}

// relinkAgeOutCycles is how many recollection cycles a re-link row may
// wait before it is deleted: one cycle in which every holder is scanned,
// and one more for a scan that was running late or failed once.
const relinkAgeOutCycles = 2

// RelinkAgeOut is the age past which unconsumed re-link work is deleted:
// relinkAgeOutCycles recollection intervals, taken over the interval
// stretched by the archived multiplier, so that an archived holder has
// been scanned too. One value for every row.
func (c *CollectionConfig) RelinkAgeOut() time.Duration {
	return time.Duration(relinkAgeOutCycles*c.ArchivedRecollectMultiplierValue()) * c.RecollectAfterDuration()
}

// ExploitedCatalogueList is the effective list of exploitation catalogues.
func (c *CollectionConfig) ExploitedCatalogueList() []string {
	if c.ExploitedCatalogues == nil {
		return []string{CatalogueKEV}
	}
	return append([]string{}, *c.ExploitedCatalogues...)
}

// EPSSScoresValue is the effective exploit-probability setting.
func (c *CollectionConfig) EPSSScoresValue() bool {
	return c.EPSSScores == nil || *c.EPSSScores
}

// CVERecordsInterval is how often the CVE file is loaded; 0 is off.
func (c *CollectionConfig) CVERecordsInterval() time.Duration {
	n := DefaultCVERecordsDays
	if c.CVERecordsDays != nil {
		n = *c.CVERecordsDays
	}
	return time.Duration(n) * 24 * time.Hour
}

// AdvisorySourceInterval is how often the catalogues and scores are loaded.
func (c *CollectionConfig) AdvisorySourceInterval() time.Duration {
	n := DefaultAdvisorySourceHours
	if c.AdvisorySourceHours != nil {
		n = *c.AdvisorySourceHours
	}
	return time.Duration(n) * time.Hour
}

// LikelyBand is the effective band as probabilities from 0 to 1.
func (c *CollectionConfig) LikelyBand() (upper, lower float64) {
	u, l := DefaultLikelyUpperPercent, DefaultLikelyLowerPercent
	if c.LikelyUpperPercent != nil {
		u = *c.LikelyUpperPercent
	}
	if c.LikelyLowerPercent != nil {
		l = *c.LikelyLowerPercent
	}
	return u / 100, l / 100
}

// SourceClearGuard is the effective mass-clear guard: the share as a
// fraction from 0 to 1, and the minimum count.
func (c *CollectionConfig) SourceClearGuard() (share float64, min int) {
	p, m := DefaultSourceClearSharePercent, DefaultSourceClearMin
	if c.SourceClearSharePercent != nil {
		p = *c.SourceClearSharePercent
	}
	if c.SourceClearMin != nil {
		m = *c.SourceClearMin
	}
	return p / 100, m
}

// DefaultPackageKeyFillRows: one step is one round trip of at most this many
// single-row updates by primary key, and the loop takes one step a second,
// so the default bounds the fill at 1,000 such updates a second; ten million
// rows take under three hours. MaxPackageKeyFillRows keeps one step's
// transaction, which holds the marker's lock, to a size that commits in well
// under the second between steps.
const (
	DefaultPackageKeyFillRows = 1000
	MaxPackageKeyFillRows     = 50000
)

// PackageKeyFillRowsOrDefault is the effective step of the package-key fill;
// 0 means off. The single default layer.
func (c *CollectionConfig) PackageKeyFillRowsOrDefault() int {
	if c.PackageKeyFillRows == nil {
		return DefaultPackageKeyFillRows
	}
	return *c.PackageKeyFillRows
}

// DefaultOSVPagesPerQuery is 0, no cap: an answer is read to its end
// (operator, 2026-11-19: "read for as long as you can, don't limit to 10
// pages until we have a production measurement"; 0.29.169 to 0.29.200 had a
// provisional 10). A page holds about 1,000 advisories (OSV's documented
// cut). A cap may be set once the longest answer in production is known;
// MaxOSVPagesPerQuery bounds an explicit cap at a thousand requests for one
// query.
const (
	DefaultOSVPagesPerQuery = 0
	MaxOSVPagesPerQuery     = 1000
)

// OSVPagesPerQueryOrDefault is the effective page cap. The single default
// layer.
func (c *CollectionConfig) OSVPagesPerQueryOrDefault() int {
	if c.OSVPagesPerQuery == nil {
		return DefaultOSVPagesPerQuery
	}
	return *c.OSVPagesPerQuery
}

// OSVRejectedQueryCap is the effective number of refused queries one batch
// may isolate: absent → the default; an explicit 0 → none. The single
// default layer.
func (c *CollectionConfig) OSVRejectedQueryCap() int {
	if c.OSVRejectedQueriesPerBatch == nil {
		return DefaultOSVRejectedQueriesPerBatch
	}
	return *c.OSVRejectedQueriesPerBatch
}

// RepositoryHostRegistrationCheckValue is the effective value: on unless set
// off.
func (c *CollectionConfig) RepositoryHostRegistrationCheckValue() bool {
	return c.RepositoryHostRegistrationCheck == nil || *c.RepositoryHostRegistrationCheck
}

// DefaultRepositoryHostThreatListURL is the Phishing.Database project's list
// of active phishing domains (summary/70, 4.5): public, plain text, one host
// name per line.
const DefaultRepositoryHostThreatListURL = "https://raw.githubusercontent.com/Phishing-Database/Phishing.Database/master/phishing-domains-ACTIVE.txt"

// RepositoryHostThreatListURLValue is the effective list: the default when
// the setting is absent, none ("") when it is set empty.
func (c *CollectionConfig) RepositoryHostThreatListURLValue() string {
	if c.RepositoryHostThreatListURL == nil {
		return DefaultRepositoryHostThreatListURL
	}
	return strings.TrimSpace(*c.RepositoryHostThreatListURL)
}

// DefaultRepositoryHostCheckHours is once a day. What the check looks for (a
// lapsed name, a certificate left to expire) changes over days, and a day
// is the cadence serve's other daily housekeeping already runs at
// (SupplyChainRefreshInterval).
const DefaultRepositoryHostCheckHours = 24

// RepositoryHostCheckInterval is the effective cadence of the repository
// host check and whether it runs at all: absent, the default; an explicit
// 0, off; n, n hours. The single default layer.
func (c *CollectionConfig) RepositoryHostCheckInterval() (time.Duration, bool) {
	h := DefaultRepositoryHostCheckHours
	if c.RepositoryHostCheckHours != nil {
		h = *c.RepositoryHostCheckHours
	}
	if h <= 0 {
		return 0, false
	}
	return time.Duration(h) * time.Hour, true
}

// SupplyChainRefreshInterval is the effective cadence of the scheduler's
// supply-chain view refresh and whether one is scheduled at all: absent →
// 24h on; an explicit 0 → off; n → n hours. The single default layer.
func (c *CollectionConfig) SupplyChainRefreshInterval() (time.Duration, bool) {
	if c.SupplyChainRefreshHours == nil {
		return 24 * time.Hour, true
	}
	if *c.SupplyChainRefreshHours <= 0 {
		return 0, false
	}
	return time.Duration(*c.SupplyChainRefreshHours) * time.Hour, true
}

// MatviewRebuildWeekday returns the time.Weekday for the configured matview
// rebuild day, or -1 if disabled.
// ActivityHistoryWindowDaysOrDefault returns the configured history
// window span, clamped to GitHub's 1-year contributionsCollection
// limit (365); non-positive values fall back to the 180-day default.
func (c *CollectionConfig) ActivityHistoryWindowDaysOrDefault() int {
	switch {
	case c.ActivityHistoryWindowDays <= 0:
		return 180
	case c.ActivityHistoryWindowDays > 365:
		return 365
	default:
		return c.ActivityHistoryWindowDays
	}
}

// The v0.28.3 history-sweep accessors — each the SINGLE default
// layer (SR-10) for its knob.

func (c *CollectionConfig) ActivityHistoryIntervalValue() time.Duration {
	if c.ActivityHistoryIntervalMinutes <= 0 {
		return time.Minute
	}
	return time.Duration(c.ActivityHistoryIntervalMinutes) * time.Minute
}

func (c *CollectionConfig) ActivityHistoryBatchValue() int {
	if c.ActivityHistoryBatch <= 0 {
		return 150
	}
	return c.ActivityHistoryBatch
}

func (c *CollectionConfig) ActivityHistoryConcurrencyValue() int {
	if c.ActivityHistoryConcurrency <= 0 {
		return 8
	}
	return c.ActivityHistoryConcurrency
}

func (c *CollectionConfig) ActivityHistoryWindowConcurrencyValue() int {
	if c.ActivityHistoryWindowConcurrency <= 0 {
		return 4
	}
	return c.ActivityHistoryWindowConcurrency
}

// GoneRepoRecheckInterval is the per-repo cadence between gone-state
// re-verifications (v0.29.7). Absent/non-positive → 28 days; 0 is NOT
// a disable switch (GoneRepoRecheckDisabled is). Clamped to 365 like
// ActivityHistoryWindowDaysOrDefault (review round 1: days × 24h
// overflows time.Duration past ~106,751 days into a NEGATIVE interval,
// which would make every gone row due every tick).
func (c *CollectionConfig) GoneRepoRecheckInterval() time.Duration {
	switch {
	case c.GoneRepoRecheckDays <= 0:
		return 28 * 24 * time.Hour
	case c.GoneRepoRecheckDays > 365:
		return 365 * 24 * time.Hour
	default:
		return time.Duration(c.GoneRepoRecheckDays) * 24 * time.Hour
	}
}

// GoneRepoRecheckEnabled is the ticker's on/off state (v0.29.7).
func (c *CollectionConfig) GoneRepoRecheckEnabled() bool {
	return !c.GoneRepoRecheckDisabled
}

func (c *CollectionConfig) ActivityHistoryCooldownValue() time.Duration {
	if c.ActivityHistoryCooldownDays <= 0 {
		return 90 * 24 * time.Hour
	}
	return time.Duration(c.ActivityHistoryCooldownDays) * 24 * time.Hour
}

// GitHubMaxInflightValue is the pool-wide in-flight ceiling (absent → 40:
// ~1.5x the measured saturation of 26, 2.5x under GitHub's ~100).
func (c *CollectionConfig) GitHubMaxInflightValue() int {
	if c.GitHubMaxInflight <= 0 {
		return 40
	}
	return c.GitHubMaxInflight
}

// GitLabComRequestsPerHour is gitlab.com's limit on one user's requests in
// an hour (stated by the operator 2026-12-17; in force since 2026-10-19,
// with 100 a minute, which the key pool reads from the response headers).
const GitLabComRequestsPerHour = 5000

// GitLabMaxRequestsPerHourValue is the hourly cap the GitLab key pool
// counts against (the single default layer, SR-10). A positive value is the
// instance's own limit and a negative value returns 0, which the pool reads
// as no cap. Absent or 0 is the default, and the default depends on the
// server (0.30.0): gitlab.com's limit when the configured server is
// gitlab.com, and no cap for any other server, whose limit is not known
// and which had no hourly count before 0.29.338.
func (c *CollectionConfig) GitLabMaxRequestsPerHourValue(gitLabCom bool) int {
	switch {
	case c.GitLabMaxRequestsPerHour < 0:
		return 0
	case c.GitLabMaxRequestsPerHour == 0:
		if gitLabCom {
			return GitLabComRequestsPerHour
		}
		return 0
	}
	return c.GitLabMaxRequestsPerHour
}

// GitHubMaxInflightPerKeyValue is the per-key in-flight ceiling (absent →
// 4: bounds per-key points/minute by construction at any latency ≥ 120 ms).
func (c *CollectionConfig) GitHubMaxInflightPerKeyValue() int {
	if c.GitHubMaxInflightPerKey <= 0 {
		return 4
	}
	return c.GitHubMaxInflightPerKey
}

// GitHubBudgetForegroundReservePctValue is the percentage of the pool's
// budget background sweeps may not spend into. Absent or non-positive →
// 25 (collection measured at ~9%, x~3 safety). Explicit values are
// clamped to [1, 99]: the reservation is always on (1 = nominal) and it
// is never a disable switch in EITHER direction — at 100 the reserve
// line equals a full pool, so background would never be admitted and a
// non-fast-fail sweep would wait for its ctx (review round on the
// 2026-09-12 change).
func (c *CollectionConfig) GitHubBudgetForegroundReservePctValue() int {
	switch {
	case c.GitHubBudgetForegroundReservePct <= 0:
		return 25
	case c.GitHubBudgetForegroundReservePct > 99:
		return 99
	}
	return c.GitHubBudgetForegroundReservePct
}

// ScorecardMaxConcurrentValue bounds concurrent scorecard subprocesses
// (absent → 8).
func (c *CollectionConfig) ScorecardMaxConcurrentValue() int {
	if c.ScorecardMaxConcurrent <= 0 {
		return 8
	}
	return c.ScorecardMaxConcurrent
}

func (c *CollectionConfig) MatviewRebuildWeekday() int {
	switch strings.ToLower(c.MatviewRebuildDay) {
	case "sunday":
		return int(time.Sunday)
	case "monday":
		return int(time.Monday)
	case "tuesday":
		return int(time.Tuesday)
	case "wednesday":
		return int(time.Wednesday)
	case "thursday":
		return int(time.Thursday)
	case "friday":
		return int(time.Friday)
	case "saturday":
		return int(time.Saturday)
	// v0.27.96: "disable" added to the alias list. The operator set it on
	// production 2026-08-18 believing rebuilds were off; the silent
	// Saturday fallback kept the 11-hour weekly rebuild firing. Be liberal
	// in what disable spellings we accept, and see
	// MatviewRebuildDayRecognized for the WARN-on-typo companion.
	case "disabled", "disable", "none", "off":
		return -1
	default:
		return int(time.Saturday) // default
	}
}

// MatviewRebuildDayRecognized reports whether MatviewRebuildDay maps to a
// deliberate schedule choice — a real weekday, a disable alias, or empty
// (the documented default). False means the value is a typo and
// MatviewRebuildWeekday is silently falling back to Saturday; the scheduler
// WARNs at startup so the fallback is never invisible (v0.27.96,
// log-the-effective-value rule).
func (c *CollectionConfig) MatviewRebuildDayRecognized() bool {
	switch strings.ToLower(c.MatviewRebuildDay) {
	case "", "sunday", "monday", "tuesday", "wednesday", "thursday",
		"friday", "saturday", "disabled", "disable", "none", "off":
		return true
	default:
		return false
	}
}

// DefaultConfig returns configuration with sensible defaults.
func DefaultConfig() *Config {
	return &Config{
		HTTPTimeoutSeconds: int(httpserver.DefaultTimeout / time.Second),
		Capacity:           defaultCapacityWords(),
		Database: DatabaseConfig{
			Host:    "localhost",
			Port:    5432,
			User:    "augur",
			DBName:  "augur",
			SSLMode: "prefer",
		},
		GitHub: PlatformConfig{
			BaseURL: platform.PublicGitHubAPIBase,
		},
		GitLab: PlatformConfig{
			BaseURL: platform.PublicGitLabAPIBase,
		},
		Web: WebConfig{
			Addr:           ":8082",
			GitLabBaseURL:  platform.PublicGitLabWebBase,
			APIInternalURL: "http://127.0.0.1:8383",
		},
		Collection: CollectionConfig{
			DaysUntilRecollect:               1,
			ArchivedRecollectMultiplier:      6,
			ActivityHistoryIntervalMinutes:   1,
			ActivityHistoryBatch:             150,
			ActivityHistoryConcurrency:       8,
			ActivityHistoryWindowConcurrency: 4,
			ActivityHistoryCooldownDays:      90,
			// 2026-09-12 key-pool admission (derived, not picked — see the
			// field docs and platform.DefaultMaxInflight): saturation is
			// ~26 in flight, so 40 is 1.5x headroom; 4 per key bounds
			// per-key points/minute by construction; 25% reserves ~3x the
			// measured foreground share; 8 scorecard subprocesses keep
			// 8 x ~40 calls inside one key's per-minute secondary budget.
			GitHubMaxInflight:                40,
			GitHubMaxInflightPerKey:          4,
			GitHubBudgetForegroundReservePct: 25,
			ScorecardMaxConcurrent:           8,
			Workers:                          12,
			RepoCloneDir:                     defaultCloneDir(),
			MatviewRebuildDay:                "saturday",
			ActivityHistoryWindowDays:        180,
			// v0.26.0 (tech-debt Action 3, phase A): GraphQL is the
			// default for GitHub PR-child fetch and issue+PR listing —
			// the flip the v0.19.0 sunset plan scheduled but never
			// executed. Shadow-diffed to column equivalence across the
			// v0.18–v0.22 phases; ~5× faster wall-clock on the reference
			// repo. REST remains a first-class escape hatch: set
			// "pr_child_mode"/"listing_mode" to "rest" in aveloxis.json.
			// Path DELETION (phase B) is a separate operator go/no-go.
			PRChildMode:    "graphql",
			ListingMode:    "graphql",
			ThreadingMode:  "single",
			ShardSize:      3000,
			IssueChildMode: "graphql",
			// v0.21.0 ScancodeWorker defaults — see CollectionConfig
			// field docs for the full rationale.
			ScancodeWorkers:              2,
			ScancodeStartIntervalSec:     90,
			ScancodeCadenceDays:          180,
			ScancodeCloneDir:             defaultScancodeCloneDir(),
			ScancodeShutdownGraceMinutes: 0,    // v0.23.7: immediate kill on stop
			ScancodeRunTimeoutHours:      2,    // v0.23.8: base wall-clock per scan
			ScancodeRunTimeoutCapHours:   24,   // v0.23.8: upper bound on adaptive timeout
			ScancodeMaxInMemory:          5000, // v0.25.2: matches pre-v0.25.2 hardcoded value; bump on RAM-rich production hosts
			ScancodeTimeoutCapStrikes:    3,    // v0.27.6: sideline after 3 consecutive at-cap timeouts (the pytorch/docs 27× spin loop)
			// v0.24.0 DistributionWorker defaults. Off by default;
			// 6-month cadence; modest concurrency. See CollectionConfig
			// field docs for the full rationale.
			DistributionTrackingEnabled:          false,
			DistributionTrackingIntervalDays:     180,
			DistributionTrackingWorkers:          4,
			DistributionTrackingStartIntervalSec: 30,
			// v0.25.7 MailingListWorker. Off by default.
			MailingListEnabled:     false,
			MailingListWorkers:     2,
			MailingListCadenceDays: 30,
			// MailingListBackfillMonths left nil → MailingListBackfillMonthsOrDefault()
			// returns 6. Set it explicitly to 0 (or negative) in aveloxis.json for
			// full-history collection from each list's first month.
			MailingListMirrorHandling:        "metadata_only",
			MailingListProcessorWorkers:      1,
			MailingListSenderBackfillMinutes: 60,
			PrivateNetworkHosts:              []string{}, // the example files teach the empty list (0.29.132)
			// v0.29.0 Jira collector. Off by default.
			JiraEnabled:      false,
			JiraWorkers:      1,
			JiraCadenceHours: 24, // one incremental JQL sweep per project per day
		},
		LogLevel: "info",
	}
}

// APIConfig configures the public analytics API (v0.27.0). Rate
// limits apply ONLY to clients whose resolved IP is outside
// ExemptCIDRs — same-box / same-LAN traffic is never limited.
type APIConfig struct {
	// RateLimitRPS is the sustained per-IP request rate. Default 1.
	RateLimitRPS float64 `json:"rate_limit_rps,omitempty"`
	// RateLimitBurst is the per-IP burst capacity. Default 10.
	RateLimitBurst int `json:"rate_limit_burst,omitempty"`
	// RateLimitDaily is the per-IP daily request quota — the actual
	// anti-bulk-crawl control. Default 1000.
	RateLimitDaily int `json:"rate_limit_daily,omitempty"`
	// ExemptCIDRs lists client networks that bypass the per-IP limits
	// (an API token is still counted against its own allowance, v0.29.88).
	// Default: loopback + RFC1918 (+ ::1).
	ExemptCIDRs []string `json:"exempt_cidrs,omitempty"`
	// CORSOrigins lists browser origins allowed to call the API. Empty
	// sends Access-Control-Allow-Origin: * (any origin); a list is a
	// strict allowlist (ratelimit.go cors).
	CORSOrigins []string `json:"cors_origins,omitempty"`
	// TrustedProxy is the peer IP whose X-Forwarded-For header is
	// believed when resolving the client address (the nginx-on-
	// same-box layout). Empty = XFF ignored.
	TrustedProxy string `json:"trusted_proxy,omitempty"`
	// Addr is the listen address for `aveloxis api`. Default
	// 127.0.0.1:8383 — loopback only, because the API serves the
	// whole catalog and its rate limiter exempts loopback and RFC1918
	// by default. Set a routable address ONLY together with
	// require_auth and a reviewed exempt_cidrs; see the "Reaching the
	// API from another host" section of
	// docs/getting-started/configuration.md.
	//
	// v0.28.19: `aveloxis start api` spawns the process with only
	// --config, so before this existed the address could be changed
	// only by launching `aveloxis api --addr …` by hand, and two
	// instances on one host collided on 8383.
	Addr string `json:"addr,omitempty"`

	// RequireAuth gates every data endpoint (all but /health) behind
	// Bearer session tokens. Default FALSE: flip it on once the
	// aveloxis-gui token flow is deployed — enabling it earlier
	// breaks the server-rendered GUI's browser-side chart fetches.
	// Exempt-CIDR clients bypass auth even when enabled.
	RequireAuth bool `json:"require_auth,omitempty"`

	// ResponseCacheMB bounds the API's repository-page response cache in
	// megabytes (v0.29.73; off by default — an advanced option a deployment
	// turns on by setting it). Absent → DefaultResponseCacheMB (0); an explicit 0
	// keeps only the /timeseries and /contributors/top answers main always
	// kept (0.29.78) and the /metric-series answers (0.29.119), each pool
	// bounded at 1,000 answers (every answer is still tagged and
	// revalidated);
	// negative or past MaxResponseCacheMB → refused at load.
	ResponseCacheMB *int `json:"response_cache_mb,omitempty"`

	// CacheRewarmSeconds is how often the API looks for cached repository
	// pages a finished collection made outdated and recomputes them
	// (v0.29.73). Absent → DefaultCacheRewarmSeconds; an explicit 0 turns
	// the re-warm off; negative or past MaxCacheRewarmSeconds → refused at
	// load.
	CacheRewarmSeconds *int `json:"cache_rewarm_seconds,omitempty"`

	// FrontEndSecret is the value a front end sends in X-Aveloxis-Authorized
	// on a request it forwards after GET /api/v1/authz/repos/{id} admitted
	// the visitor, so that request is not counted against the visitor's rate
	// limit a second time (v0.29.73). Believed only from trusted_proxy.
	// Empty (the default): every request is counted. Shorter than
	// MinFrontEndSecretLen → refused at load. Never logged.
	FrontEndSecret string `json:"front_end_secret,omitempty"`
}

// MinFrontEndSecretLen is the shortest api.front_end_secret accepted: 32
// characters, 128 bits as hex (openssl rand -hex 16 prints 32; -hex 32
// prints 64). A guessable value would let any visitor skip the rate limit.
const MinFrontEndSecretLen = 32

// DefaultResponseCacheMB is 0: the repository-page response cache is an
// advanced option, off unless api.response_cache_mb is set (operator
// decision 2026-10-04 — a fresh deployment should not reserve gigabytes
// for a cache it did not ask for). Sizing, for a deployment that turns it
// on: about a hundred of the largest repository pages (a 56,000-file
// scancode listing is ~7 MB of JSON, a 600-finding vulnerability list
// ~1 MB) plus ten thousand typical ones (~100 KB) is 2 GB.
const DefaultResponseCacheMB = 0

// MaxResponseCacheMB keeps the byte count inside an int64 (an int64
// constant: on a 32-bit build it does not fit an int, and the int field
// cannot exceed it there anyway).
const MaxResponseCacheMB int64 = math.MaxInt64 >> 20

// DefaultCacheRewarmSeconds is the re-warm's default cadence while the
// cache is on: a visitor who arrives within a minute of a collection's end
// may still pay for the recomputation; each pass costs one primary-key
// read per cached repository. With the cache off (ResponseCacheBytes 0)
// the effective cadence is 0: the answers still kept then (the time series,
// top contributors and the metric series) are not re-warmed, and no
// re-warm list is saved (their key carries the repository's state, so a
// collection makes a new answer, not a stale one).
const DefaultCacheRewarmSeconds = 60

// MaxCacheRewarmSeconds is the largest cadence a time.Duration can hold
// (int64, as MaxResponseCacheMB).
const MaxCacheRewarmSeconds int64 = math.MaxInt64 / int64(time.Second)

// ResponseCacheBytes is the effective budget in bytes (the single default
// layer).
func (a APIConfig) ResponseCacheBytes() int64 {
	if a.ResponseCacheMB == nil {
		return int64(DefaultResponseCacheMB) << 20
	}
	if *a.ResponseCacheMB <= 0 {
		return 0
	}
	return int64(*a.ResponseCacheMB) << 20
}

// CacheRewarmInterval is the effective re-warm cadence; zero means off —
// and it is off whenever response_cache_mb is 0 (one knob turns the
// feature on).
func (a APIConfig) CacheRewarmInterval() time.Duration {
	if a.ResponseCacheBytes() == 0 {
		return 0
	}
	if a.CacheRewarmSeconds == nil {
		return DefaultCacheRewarmSeconds * time.Second
	}
	if *a.CacheRewarmSeconds <= 0 {
		return 0
	}
	return time.Duration(*a.CacheRewarmSeconds) * time.Second
}

// AddrOrDefault returns the configured listen address, or the
// loopback default. Empty means unset: an address is a host:port
// string with no meaningful zero value.
func (a APIConfig) AddrOrDefault() string {
	if strings.TrimSpace(a.Addr) == "" {
		return "127.0.0.1:8383"
	}
	return a.Addr
}

// RateLimitRPSOrDefault returns the configured sustained rate, or 1.
func (a APIConfig) RateLimitRPSOrDefault() float64 {
	if a.RateLimitRPS <= 0 {
		return 1
	}
	return a.RateLimitRPS
}

// RateLimitBurstOrDefault returns the configured burst, or 10.
func (a APIConfig) RateLimitBurstOrDefault() int {
	if a.RateLimitBurst <= 0 {
		return 10
	}
	return a.RateLimitBurst
}

// RateLimitDailyOrDefault returns the configured daily quota, or 1000.
func (a APIConfig) RateLimitDailyOrDefault() int {
	if a.RateLimitDaily <= 0 {
		return 1000
	}
	return a.RateLimitDaily
}

// ExemptCIDRsOrDefault returns the configured exempt networks, or the
// loopback + RFC1918 default set.
func (a APIConfig) ExemptCIDRsOrDefault() []string {
	if len(a.ExemptCIDRs) == 0 {
		return []string{"127.0.0.0/8", "::1/128", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"}
	}
	return a.ExemptCIDRs
}

// SkipLargestFraction converts collection.skip_largest_percent into
// the (0,1) fraction LargestRepoIDs consumes. Out-of-range values
// (negative, or >= 100 — certainly a misconfiguration) disable the
// skip entirely; 0 = disabled. The scheduler logs the EFFECTIVE
// threshold values at refresh time, per the effective-value rule.
func (c CollectionConfig) SkipLargestFraction() float64 {
	if c.SkipLargestPercent <= 0 || c.SkipLargestPercent >= 100 {
		return 0
	}
	return c.SkipLargestPercent / 100
}
