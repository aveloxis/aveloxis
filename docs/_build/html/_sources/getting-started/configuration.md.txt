# Configuration

Aveloxis is configured via a JSON file named `aveloxis.json` in the current working directory.

---

## Creating the config file

Copy the example configuration and edit it with your database credentials and API tokens:

```bash
cp aveloxis.example.json aveloxis.json
```

A minimal configuration only needs the `database` section:

```json
{
  "database": {
    "host": "localhost",
    "port": 5432,
    "user": "aveloxis",
    "password": "your-password",
    "dbname": "aveloxis",
    "sslmode": "prefer",
    "pool_max_conns": 0
  }
}
```

A full configuration with **every** supported option.
`TestConfigurationDocSnippetMatchesEffectiveDefaults` enforces that
claim on two axes, and they have different reach:

- **Presence — every block, every key.** Each section of the snippet
  must carry every field of its Go config struct. An omitted key is
  invisible to any value check (absent simply means "use the
  default"), so presence is asserted separately.
- **Values — every block, every field, plus the top-level scalars.**
  Each field is compared against the compiled default: through its
  effective accessor where it has one, and by value where it does
  not. Where a field has an accessor the snippet must also *state* the
  value rather than leave it zero, since the accessor would map zero
  back to the default and hide the drift. The set of what is checked
  is derived from the `Config` type, so a block or option added later
  is covered the day it is declared. The only exceptions are the
  genuinely site-specific fields — tokens, secrets, OAuth client ids,
  your database role and name, your public URLs — each named in the
  test with a reason, under a check that fails if an exception stops
  suppressing anything. So the values below are real defaults unless
  the field is obviously yours to fill in.

The value check exists because the snippet taught
`scancode_shutdown_grace_minutes: 30` for three months after the
default flipped to `0`, and `threading_mode: "sharded"` for three and
a half against its own reference table below:

```json
{
  "database": {
    "host": "localhost",
    "port": 5432,
    "user": "aveloxis",
    "password": "your-password",
    "dbname": "aveloxis",
    "sslmode": "prefer",
    "pool_max_conns": 0
  },
  "github": {
    "api_keys": ["ghp_your_token_here"],
    "base_url": "https://api.github.com"
  },
  "gitlab": {
    "api_keys": ["glpat-your_token_here"],
    "base_url": "https://gitlab.com/api/v4"
  },
  "mail": {
    "gmail_user": "aveloxis-ops@yourdomain.com",
    "gmail_app_password": "xxxx xxxx xxxx xxxx",
    "from_name": "Aveloxis",
    "site_url": "https://your-host.example",
    "operator_email": "",
    "vuln_digest_min_severity": "HIGH",
    "vuln_digest_interval_hours": 24,
    "vuln_digest_include_transitive": false,
    "vuln_digest_include_dev": false
  },
  "collection": {
    "days_until_recollect": 1,
    "archived_recollect_multiplier": 6,
    "workers": 12,
    "repo_clone_dir": "/data/aveloxis-repos",
    "force_full": false,
    "materialized_views": true,
    "matview_rebuild_day": "saturday",
    "matview_rebuild_skip_dm_aggregates": false,
    "supply_chain_refresh_hours": 24,
    "osv_rejected_queries_per_batch": 10,
    "osv_pages_per_query": 0,
    "package_key_fill_rows": 1000,
    "advisory_drain": true,
    "advisory_settle_minutes": 5,
    "advisory_first_fill_hold_hours": 24,
    "advisory_ticker": true,
    "exploited_catalogues": ["kev"],
    "epss_scores": true,
    "cve_records_days": 7,
    "advisory_source_hours": 24,
    "likely_upper_percent": 10,
    "likely_lower_percent": 5,
    "source_clear_share_percent": 5,
    "source_clear_min": 20,
    "repository_host_check_hours": 24,
    "manifest_read_cpu_seconds": 180,
    "manifest_read_memory_mb": 2048,
    "repository_host_registration_check": true,
    "repository_host_threat_list_url": "https://raw.githubusercontent.com/Phishing-Database/Phishing.Database/master/phishing-domains-ACTIVE.txt",
    "maven_repositories": ["https://repo1.maven.org/maven2", "https://repo.jenkins-ci.org/public"],
    "declared_repository_fetch": true,
    "activity_history_window_days": 180,
    "activity_history_interval_minutes": 1,
    "activity_history_batch": 150,
    "activity_history_concurrency": 8,
    "activity_history_window_concurrency": 4,
    "activity_history_cooldown_days": 90,
    "pr_child_mode": "graphql",
    "listing_mode": "graphql",
    "threading_mode": "single",
    "shard_size": 3000,
    "issue_child_mode": "graphql",
    "enrich_interval_minutes": 30,
    "search_resolve_interval_minutes": 60,
    "affiliation_interval_minutes": 60,
    "breadth_interval_minutes": 15,
    "breadth_batch_size": 2000,
    "breadth_cooldown_days": 7,
    "breadth_fetch_concurrency": 8,
    "shutdown_grace_seconds": 10,
    "scancode_workers": 2,
    "scancode_start_interval_s": 90,
    "scancode_cadence_days": 180,
    "scancode_clone_dir": "/tmp/aveloxis-scancode",
    "scancode_shutdown_grace_minutes": 0,
    "scancode_run_timeout_hours": 2,
    "scancode_run_timeout_cap_hours": 24,
    "scancode_max_in_memory": 5000,
    "vuln_scan_transitive": true,
    "dev_build_deps": false,
    "github_actions_deps": false,
    "own_package_names_compare": false,
    "skip_largest_percent": 0,
    "scorecard_timeout_minutes": 15,
    "scorecard_token_count": 0,
    "scorecard_max_concurrent": 8,
    "github_max_inflight": 40,
    "github_max_inflight_per_key": 4,
    "github_budget_foreground_reserve_pct": 25,
    "gitlab_max_requests_per_hour": 0,
    "gone_repo_recheck_days": 28,
    "gone_repo_recheck_disabled": false,
    "scancode_timeout_cap_strikes": 3,
    "scancode_ignore_globs": [],
    "staging_retention_hours": 1,
    "phase_watchdog_minutes": 75,
    "distribution_tracking_enabled": false,
    "distribution_tracking_interval_days": 180,
    "distribution_tracking_workers": 4,
    "distribution_tracking_start_interval_s": 30,
    "distribution_tracking_polite_email": "",
    "distribution_tracking_user_agent": "",
    "distribution_tracking_cross_check_sources": true,
    "distribution_tracking_immediate_partial_reclaim": true,
    "mailing_list_enabled": false,
    "mailing_list_workers": 2,
    "mailing_list_cadence_days": 30,
    "mailing_list_backfill_months": 6,
    "mailing_list_polite_email": "",
    "mailing_list_mirror_handling": "metadata_only",
    "mailing_list_processor_workers": 1,
    "mailing_list_sender_backfill_interval_minutes": 60,
    "jira_enabled": false,
    "jira_workers": 1,
    "jira_cadence_hours": 24,
    "jira_polite_email": "",
    "private_network_hosts": []
  },
  "web": {
    "addr": ":8082",
    "base_url": "https://aveloxis.example.com",
    "dev_mode": false,
    "session_idle_minutes": 30,
    "github_client_id": "your-github-oauth-app-client-id",
    "github_client_secret": "your-github-oauth-app-client-secret",
    "gitlab_client_id": "your-gitlab-oauth-app-id",
    "gitlab_client_secret": "your-gitlab-oauth-app-secret",
    "gitlab_base_url": "https://gitlab.com",
    "api_internal_url": "http://127.0.0.1:8383",
    "spa_url": "",
    "auto_approve_add_limit": 0,
    "trusted_proxy": "",
    "signup_escrow_recipient": ""
  },
  "monitor": {
    "refresh_seconds": 60
  },
  "api": {
    "addr": "127.0.0.1:8383",
    "rate_limit_rps": 1,
    "rate_limit_burst": 10,
    "rate_limit_daily": 1000,
    "exempt_cidrs": ["127.0.0.0/8", "::1/128", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"],
    "cors_origins": [],
    "trusted_proxy": "",
    "require_auth": false,
    "response_cache_mb": 0,
    "cache_rewarm_seconds": 60,
    "front_end_secret": ""
  },
  "log_level": "info",
  "http_timeout_seconds": 180,
  "capacity": {
    "repo_links_per_day": "WEB",
    "repos_per_account": "WEB",
    "requests_per_day": "WEB",
    "requests_per_hour": "WEB",
    "signups_per_address_per_day": "WEB",
    "token_requests_per_day": "WEB",
    "token_requests_per_hour": "WEB"
  }
}
```

Every field is optional except `database` credentials and at least one API key source (config or `worker_oauth` table). Sections you don't need can be omitted entirely.

---

## Full config reference

### Database

| Field | Type | Default | Description |
|---|---|---|---|
| `database.host` | string | `"localhost"` | PostgreSQL server hostname or IP address. |
| `database.port` | integer | `5432` | PostgreSQL server port. |
| `database.user` | string | (required) | Database username. |
| `database.password` | string | (required) | Database password. |
| `database.dbname` | string | (required) | Database name. |
| `database.sslmode` | string | `"prefer"` | PostgreSQL SSL mode. Options: `disable`, `allow`, `prefer`, `require`, `verify-ca`, `verify-full`. Fine for a Unix socket or a loopback host; for a remote host anything weaker than `require` is warned about at start (the connection may be unencrypted and the server unverified) — use `verify-full`, with the server's CA in the process's `PGSSLROOTCERT`. |
| `database.pool_max_conns` | int | `0` | Caps `aveloxis serve`'s connection pool (v0.29.58). `0` derives the size from the scheduler's connection demand capped by the server's budget and logs the derivation at startup; a positive value is honored as written. See [Database connection pool](../guide/scaling.md#database-connection-pool). Other commands always use a pool of 20. A pool of one connection cannot link vulnerability findings (a link holds its repository's lock on one connection and runs its statements on another; 0.29.301), so every scan fails with `1`. A process holds at most one such lock per five connections, at least one. |

### GitHub

| Field | Type | Default | Description |
|---|---|---|---|
| `github.api_keys` | string[] | `[]` | GitHub personal access tokens for API access. Multiple tokens enable round-robin rotation. |
| `github.base_url` | string | `"https://api.github.com"` | GitHub API base URL. Change this for GitHub Enterprise Server installations. It also names the one host the `github.api_keys` are sent to (v0.29.57), and so the web host a GitHub organization URL must be on: an organization on any other host is refused when added (web, API, CLI loaders, admin approval) and never enumerated, and the periodic refresh skips such a pre-existing row with a WARN. When the base is not public GitHub, the OpenSSF Scorecard subprocess — which resolves its own host — is not lent a token in any mode: remote mode is skipped and a retained clone gets a local run, unless a remote result is stored (a local result cannot replace it; `skip_reason=remote_set_kept`). The base must be `https`: a plaintext base is treated as a foreign host (nothing is lent to it, no github.com organization matches it). **What this setting does NOT change (v0.29.57):** web login always uses public GitHub (`web.github_client_id` is a github.com OAuth app), and a repository URL on an Enterprise host is classified as generic git by the GUI and CLI and collected git-only. Serving public GitHub AND one or more Enterprise hosts on one deployment, each with its own API keys, is designed for a later release as a per-instance list mirroring the GitLab one. The commit resolver's 30-day holds on unresolved author addresses record this API's answers: after a change of this value, the holds recorded from the old server stay in force until they end ([the hold](../architecture/contributor-resolution.md#the-unresolved-address-hold-0305)). |

### GitLab

| Field | Type | Default | Description |
|---|---|---|---|
| `gitlab.api_keys` | string[] | `[]` | GitLab personal access tokens. |
| `gitlab.base_url` | string | `"https://gitlab.com/api/v4"` | GitLab API base URL. Change for self-hosted GitLab instances (and see `collection.gitlab_max_requests_per_hour`: the hourly request count is on by default only for gitlab.com). It names the one instance the `gitlab.api_keys` are sent to (v0.29.11) and, from 0.29.100, the instance whose organization and repository URLs are classified as GitLab whatever the host name says: a GitLab group on another instance is refused when added (web, API, CLI loaders, admin approval), as a GitHub organization off `github.base_url` is, and the periodic group refresh skips a pre-existing such row with a WARN. The value must be an absolute `http://` or `https://` URL of the instance's API, ending in `/api/v4` (from 0.29.101: the REST client appends paths to the value as given, so a bare `https://gitlab.example.org` would send every call to the wrong path), with no query, fragment or user name, or the process refuses to start naming it; an explicit `""` runs without a GitLab instance (every GitLab group is then refused). |

### Collection

The `collection` block holds every knob for the staged-pipeline scheduler and its periodic background tasks. Group them by category:

**Throughput / scheduling**

| Field | Type | Default | Description |
|---|---|---|---|
| `collection.days_until_recollect` | integer | `1` | Minimum number of days before a repo is re-collected. After a successful job, `due_at = last_collected + days_until_recollect`. Changing this value takes effect on the next `aveloxis serve` restart (v0.16.6's startup-time `RealignDueDates` rewrites queued rows); a repository whose last collection failed keeps its retry time and picks up the new interval at its next completion (v0.29.69). |
| `collection.archived_recollect_multiplier` | integer | `6` | v0.28.1: stretches the recollect interval for ARCHIVED repos (`due_at = last_collected + days_until_recollect × multiplier`). Archived repos still recollect — they can be unarchived or gain issues — just less often; on a large fleet this recovers the ~20% of queue churn otherwise spent on mostly-304 cycles over frozen repos. Set `1` to disable the stretch. Applied inside both due_at writers, so config changes take effect fleet-wide on the next serve restart. |
| `collection.private_network_hosts` | array of strings | `[]` | 0.29.132, the outbound-address rule. Every repository URL is probed and cloned from the serve host, so a host whose address is loopback, private (RFC 1918, ULA), carrier-grade NAT or otherwise special-use is refused at collection unless the operator trusts it: list a host name (trusted as written, no port) or an address range in CIDR form (a standalone git host on the LAN, as `"192.168.10.0/24"`). The configured forge instances — `github.base_url`, `gitlab.base_url`, `web.gitlab_base_url` — are trusted without an entry, so a self-hosted GitLab or GitHub Enterprise on a private network needs nothing here. Link-local addresses (`169.254.0.0/16`, `fe80::/10`, where cloud metadata services live) are never reached and cannot be listed — a trusted name resolving to one is refused too (0.29.134), so a trusted name must resolve from the serve host even when a proxy carries the connection. With `HTTP_PROXY`/`HTTPS_PROXY` set, the probe's connection is the proxy's and the proxy resolves the target itself: the rule checks each hop by name, the proxy's resolution is the operator's, and a host named in `NO_PROXY` is dialed directly, pinned (0.29.135). The serve log's trust line names the configured proxies. A refused repository is logged with an ERROR line naming this key (`repository host is a private address`) and never marked gone for it: a GitHub or GitLab repository's job records the refused clone and completes its API collection, returning at its normal due time; a git-only repository's job fails and retries on its backoff. The rule applies to the redirect probe (each hop, with the probe's connection pinned to the checked address when no proxy carries it), the fetch or clone of every repository (the git endpoint's own redirect chain is walked under the rule first, and git runs with `http.followRedirects=false`) and the scorecard run; the go-module closure keeps the host's effective `GOPROXY` list with its `direct` entry removed (the public proxy when none is set; `GOPRIVATE` and `GONOPROXY` overridden with a pattern no module path matches, `GONOSUMDB` passed as its effective value, `GOSUMDB` untouched); a numeric host that is not a dotted-decimal address (octal, hexadecimal or integer forms) is refused as written, because resolvers and git read it differently. GitHub Enterprise with subdomain isolation names `api.HOST` in `github.base_url`: list `HOST` here for the clone. A range of `0.0.0.0/0` or `::/0` trusts every address but link-local — the rule off, by the operator's hand. The serve process logs the effective trust at start. |
| `collection.workers` | integer | `12` | Number of concurrent collection workers when running `aveloxis serve`. `aveloxis serve` sizes its connection pool from the scheduler's connection demand (v0.29.58; each slot can hold five connections at once), capped by the server's budget, or set outright by `database.pool_max_conns` — see [Database connection pool](../guide/scaling.md#database-connection-pool). |
| `collection.repo_clone_dir` | string | `~/aveloxis-repos` (computed at startup) | Directory for bare git clones used by the facade phase. Can grow to terabytes for large instances (400K+ repos). |
| `collection.force_full` | boolean | `false` | Fleet-wide: when `true`, every collection pass runs `since=zero` regardless of `last_collected`. Use this once after a systemic bug fix that invalidates collected data, then revert to `false`. For per-repo full re-collection, use `aveloxis recollect <url>` instead (sets a queue flag, doesn't touch this setting). |

**Materialized views**

| Field | Type | Default | Description |
|---|---|---|---|
| `collection.materialized_views` | boolean | `true` | Whether this deployment HAS the 20 8Knot materialized views (the three supply-chain views are not governed by this — see `supply_chain_refresh_hours`). They are derived data for 8Knot and the analytics queries; a deployment that never reads them can set this to `false` and skip building them on every `aveloxis migrate`. Setting it `false` does not DROP views that already exist — that is an operator action, not a config one — so a deployment that turns it off keeps refreshing the views it already built, by the weekly schedule and by `aveloxis refresh-views` alike. Both ask the database what it has: on a database without the 8Knot set they say so and do nothing. |
| `collection.matview_rebuild_day` | string | `"saturday"` | Day of the week the scheduler refreshes the 20 8Knot materialized views. Values: `"sunday"`–`"saturday"`, or `"disabled"` / `"none"` / `"off"` to never auto-rebuild. One attempt on that day, in the server's local time (the last attempt is kept in memory, so a `serve` restarted on that day can make another). Independent of `aveloxis refresh-views` which always refreshes on demand. A refresh keeps each view's definition; a changed definition is applied only by a plain `aveloxis migrate` (see [Upgrading](upgrading.md)). |
| `collection.activity_history_window_days` | integer | `180` | Span of each GitHub `contributionsCollection` window the daily contributor-history backfill queries (v0.27.58). Clamped to 365 (GitHub's hard 1-year window limit); non-positive falls back to 180. This is the STARTING span — when a window hits the 100-repositories-per-type cap or a contribution page cap, the worker halves the window recursively and logs the cap hit at INFO so loss rate is trackable. It also halves a window that GitHub reports as too expensive, that fails with a transient error, or (since 0.29.339) that comes back null with no error on the account itself; the floor is 48 hours. |
| `collection.activity_history_interval_minutes` | integer | `1` | v0.28.3: the history sweep's tick interval. Ticks arriving while a cycle is still running are dropped (single-flight), so a shorter interval never overlaps cycles. |
| `collection.activity_history_batch` | integer | `150` | v0.28.3: contributors claimed per sweep cycle. |
| `collection.activity_history_concurrency` | integer | `8` | v0.28.3: contributors fetched concurrently within a cycle (the worker pool). The pre-v0.28.3 sweep was fully serial — ~1,170 contributors/day against a multi-million pool. |
| `collection.activity_history_window_concurrency` | integer | `4` | v0.28.3: history windows fetched concurrently per contributor (a 10-year account is ~20 windows; the serial chain was the dominant per-contributor cost). |
| `collection.activity_history_cooldown_days` | integer | `90` | v0.28.3: the re-audit cooldown — how long a backfilled contributor stays out of the claim pool (jittered like the breadth cooldown). |
| `collection.matview_rebuild_skip_dm_aggregates` | boolean | `false` | When `true`, the weekly scheduler rebuild refreshes ONLY the materialized views and skips the `dm_` aggregate table pass (a per-repo loop that can run for days on fleet-scale databases — while it runs, new collection claims are paused). With the skip on, `dm_repo_*` / `dm_repo_group_*` tables update only when an operator runs `aveloxis refresh-views --aggregates` (v0.28.18; plain `refresh-views` and `aveloxis migrate` refresh the materialized views only). To disable the weekly rebuild entirely (matviews AND aggregates), set `matview_rebuild_day` to `"disabled"`. |
| `collection.supply_chain_refresh_hours` | integer | `24` | v0.29.61: how often `aveloxis serve` refreshes the three Aveloxis-owned supply-chain views (`explorer_package_exposure`, `explorer_package_advisory` and, since 0.29.253, `explorer_package_usage` — the GUI\'s dependencies page reads them through the API). Independent of `materialized_views` and `matview_rebuild_day`: every `aveloxis migrate` re-creates the three supply-chain views from their Go definitions and `serve` builds each one that is missing, on every deployment; the refresh runs CONCURRENTLY and takes seconds at fleet scale, never pausing collection. `0` turns the schedule off (`aveloxis refresh-views --set supply-chain` still refreshes them); a negative value, or one above 2,562,047 (where the hours no longer fit a Go duration), is refused at load. Default 24 because the profile\'s `median_days_open` has day resolution and exposure counts move as repositories are re-collected over days. |
| `collection.osv_rejected_queries_per_batch` | integer | `10` | v0.29.168: how many queries OSV may refuse in one batch of a vulnerability scan before the scan fails. OSV refuses a query it cannot parse (a malformed package identifier), and used to fail the repository's whole scan for it. A refused query is now taken out and the rest of the batch is sent again, so each one costs one more request of up to 1,000 queries; the dependency it belongs to is not scanned, its findings are kept as they are, and the repository's scan is recorded as partial. A repository with more refused queries in a batch than this number fails its scan every time until its manifests change or the number is raised. `0` isolates none (the first refusal fails the scan, the behaviour before 0.29.168). Negative values and values above 1,000 are refused at load. The default is ten times the most refused queries one batch has had in production. |
| `collection.osv_pages_per_query` | integer | `0` | A cap on how many pages of one query's answer a vulnerability scan reads from OSV. `0`, the default since 0.29.201, is no cap: every answer is read to its end. OSV cuts an answer at about 1,000 advisories and returns a token for the rest; before 0.29.169 the rest was never read, and the missing advisories looked fixed. A query with no version (a GitHub Action, the repository's own published package, a dependency declared with no version) returns the package's whole history and is the kind that runs to several pages. With no cap a read still ends: if OSV hands back a page token it has already given for the same query, that query stops there and is recorded as incomplete. Each scan's summary line carries `osv_longest_answer_pages`, the most pages one answer took, which is how to choose a cap if you want one. A number from 1 to 1,000 caps an answer: one longer than that is recorded as incomplete (the advisories read are stored, nothing is closed for that package, the scan is partial, and the log names the package on every scan). Negative values and values above 1,000 are refused at load. From 0.29.169 to 0.29.200 the default was a provisional 10. |
| `collection.package_key_fill_rows` | integer | `1000` | v0.29.173: the rows one step of the package-key fill visits. From 0.29.172 every dependency row is stored with a package key; rows written earlier, in repositories that are not analysed again (archived, gone, failing), have none. `aveloxis serve` gives them one, once per database: it walks the dependency inventory and the lockfile packages from start to end, one step a second, and remembers where it is, so a restart resumes and a finished fill never starts over. The start log line `package-key fill` shows the effective value and `package-key fill complete` reports each table. `0` turns the fill off (the rows then get a key only when their repository is analysed again). Negative values and values above 50,000 are refused at load. |
| `collection.advisory_drain` | bool | `true` | 0.29.238: the advisory drain, a loop in `serve` that fetches a record from OSV for every stored advisory that has none: the rows the 0.29.237 migrate filled from the findings, and the identifiers a scan stored when their detail could not be fetched. It asks for one advisory at a time, walks the store in passes, and rests an hour between passes. A fetch that fails is retried later, after 1, 4, 9 hours and so on up to a week. An advisory OSV answers not-found for twice, a day or more apart, is marked `upstream_gone` and not asked for again by the drain (the feed asks again if OSV lists it as modified, and a scan that names it restores it); its findings are unaffected. `false` turns the loop off: those advisories then keep what they have until a scan of a repository that holds them fetches their detail. That includes an advisory the feed tried to fetch and could not, of which only an empty row was kept: with the drain off, nothing asks for it again once it has left the feed's 24 hours of overlap. |
| `collection.advisory_settle_minutes` | integer | `5` | 0.29.239: the rest between two passes of the advisory settler. Since that release a repository's pages show what the stored advisory says, and a cached page has no time limit. When an advisory's displayed values change (a new severity, a corrected summary, a withdrawal), the settler replaces the cached pages of every repository that holds it. A page follows such a change within the pass in progress, this interval, and the pass that settles it. `1` to `1440`. `0` is refused: the settler cannot be turned off. |
| `collection.advisory_first_fill_hold_hours` | integer | `24` | 0.29.239: the bound of the first-fill hold. After the migrate that fills the advisory store, nearly every advisory changes once, when the drain fetches its record. Replacing every repository's pages as that goes would replay them once per pass for hours. The replacements owed by an advisory's first record therefore wait until the drain's first pass is complete, or until this many hours after that migrate, whichever is first, and are settled once. Any other change settles at the usual interval meanwhile. Size it as the number of advisories divided by the requests a second the drain makes (one at a time; the fleet measured for the default held about 29,000 advisories). `0` means no hold; at most `720`. |
| `collection.advisory_ticker` | bool | `true` | 0.29.245: re-linking. When an advisory is new, or the packages and versions it affects change, `serve` matches the repositories that hold one of its packages against it at once, one repository at a time, without waiting for each repository's next scan. It starts once the background package-key fills are complete (it finds repositories by that key; with `collection.package_key_fill_rows: 0`, or after a fill step fails until `serve` is restarted, they never complete and re-linking never starts), and it uses the same OSV requests a scan makes, for those packages only. From 0.29.246 the same key switches the feed: every 15 minutes `serve` reads the top of OSV's per-ecosystem lists of modified advisories (anonymous, from `osv-vulnerabilities.storage.googleapis.com`) and fetches what is new or changed. `false`: nothing is read and nothing is recorded for re-linking; a change reaches a repository at its next scan, as before 0.29.245. |
| `collection.exploited_catalogues` | list of strings | `["kev"]` | 0.29.242: the exploitation catalogues `serve` loads. `kev` is CISA's catalogue of known exploited vulnerabilities, read anonymously from cisa.gov. `euvd` is ENISA's European Vulnerability Database exploited list, read from its public API at one request a second; it is not on by default. Each load reads the list's one file of every entry (0.29.279; each entry by its CVE and EUVD identifier) and then walks the paged list, which carries each entry's other identifiers (GHSA). A completed walk replaces what the catalogue listed with the identifiers of the file and the walk together. A walk that fails part-way adds the identifiers of the file and of the pages it read, removes nothing, and the load is reported as failed. If the file cannot be read, a warning is logged and the walk alone is used. Its terms as read on 2026-11-29: the EUVD site publishes no terms of its own for the API and links to ENISA's legal notice, which allows reproduction of the site's material, data included, provided ENISA is credited, and gives no warranty of accuracy; the API page asks for no key and states no rate limit beyond 100 records a request; the site's robots file excludes nothing. Aveloxis names the catalogue wherever it shows the flag, which is the credit. Read the notice yourself before turning it on: it can change. An advisory any enabled catalogue lists is shown as "known exploited", with the catalogues named. `[]` loads none. Removing a catalogue from the list stops its loads and removes nothing: what it listed at its last load stays "known exploited" under its name and is still applied to new advisories. The digest still mails on it when the catalogue had completed a load; for one that only ever added entries part-way (an EUVD walk that never finished, with or without the list's file), findings are recorded and never mailed. No command clears it (`advisory-sources confirm` is refused for a catalogue that is not listed). |
| `collection.epss_scores` | bool | `true` | 0.29.242: load the daily EPSS exploit-probability file (about 3 MB, anonymous). A score is kept only for a CVE some stored advisory carries. `false`: the file is no longer loaded. On a database that never loaded it, no advisory is "likely"; on one that did, the scores of the last load stay, with their date, and are applied to any advisory that carries a CVE the store already held then; an advisory for a CVE first seen later gets no score. |
| `collection.cve_records_days` | integer | `7` | 0.29.242: how often, in days, the bulk file of CVE records is downloaded from the CVE programme's GitHub releases to learn which CVEs are rejected. The file is about 700 MB and is unpacked on disk in a per-process directory under the system's temporary directory, which needs about 1.5 GB free while a load runs. `0` turns the download off; what an earlier load recorded as rejected stays (for the CVEs the store held then). `1` to `90`. |
| `collection.advisory_source_hours` | integer | `24` | 0.29.242: how often the catalogues and the scores are loaded. They are published daily. `1` to `168`. A source that fails is tried again after 1, 4, 9 hours and so on, at most one interval. |
| `collection.likely_upper_percent` | number | `10` | 0.29.242: an advisory becomes "likely" when the highest EPSS score among its CVEs reaches this percentage. 10% is the reference threshold of EPSS's own published evaluation. |
| `collection.likely_lower_percent` | number | `5` | 0.29.242: a "likely" advisory stops being so only when that score falls below this percentage, so a score near the upper value does not move the label, and every page that shows it, with each daily file. At most the upper value. When either value changes, the next `serve` start sets every label again from the upper value alone. |
| `collection.source_clear_share_percent` | number | `5` | 0.29.242: the mass-clear guard. A source's file that would clear more than this share of the advisory facts that source accounts for (and at least `source_clear_min`) has its additions applied and its removals held until `aveloxis advisory-sources confirm`. On ordinary days a file clears one fact or none. `100` holds nothing. Also the floor of the score file's size: a file with this share fewer rows than the one before it is refused as incomplete. |
| `collection.source_clear_min` | integer | `20` | 0.29.242: the least number of facts a load must clear to be held, so that a source accounting for a handful of advisories is not held over one removal. |
| `collection.repository_host_check_hours` | integer | `24` | v0.29.189: how often `serve` looks at each package repository host (the configured Maven repositories and, with `declared_repository_fetch` on, hosts a collected repository's pom declared and that have answered) for signs that it has been abandoned or taken over: the name no longer resolves, it resolves to an address the outbound-address rule refuses, or its certificate is not valid for it. Each look resolves the name and completes one TLS handshake with the host; nothing is requested. What it sees is listed on the administrator's Repository hosts page. The check never distrusts a host: that is an administrator's decision. A look that cannot tell (a timeout, a connection refused) is shown as "not known", never as clear and never as a signal. A distrusted host is not looked at. `0` turns the check off; negative is refused at load. |
| `collection.manifest_read_cpu_seconds` | integer | `180` | 0.29.213 (default 180 since 0.29.214): the processor time one analysis may use to read a repository's clone: its dependency manifests and its lockfiles. Each analysis reads the clone in a child process of its own, which holds no database connection and no credentials. If the reading passes the limit while the manifests are being read, the analysis is stopped: the previous dependency inventory stays as it was, and the coverage record's last attempt says `manifest_read_cpu_limit`. The largest honest builds measured use about two seconds on an Apple M-series machine (a Gradle build of 3,000 projects; a Maven reactor of 2,000 modules uses under one second) and about twice that on a slower machine, and the largest lockfiles tested about 34 seconds. Accepted values are 1 to 86400; anything else is refused at load. There is no "unlimited". |
| `collection.manifest_read_memory_mb` | integer | `2048` | 0.29.213 (default 2048 since 0.29.217; 1024 before): the memory, in mebibytes, that the process reading one repository's manifests and lockfiles may hold (its Go heap, checked ten times a second). Since 0.29.215 a manifest or lockfile is read only when its size times its format's cost fits in the memory left; a larger one is recorded as one file that could not be read, the rest of the repository is read, and a lockfile left unread this way keeps its previous rows and raises the caution on the repository's page. The costs, and the largest file of each format the default reads, are in the table under [What reading each file format costs](#what-reading-each-file-format-costs-029216); 0.29.216 raised every cost, which made the largest file read smaller than in 0.29.215, and 0.29.217 doubled the default, which doubles each largest size and doubles the most one reading can use. Raising this setting raises every largest size in proportion. The largest honest builds measured hold about 30 MiB (a Maven reactor of 2,000 modules) and about 100 MiB (a Gradle build of 3,000 projects), so an ordinary reading uses a small part of the limit. The limit is what the reading process (the child) may use at worst: 2048 MiB of Go heap, and its resident memory has been measured at up to about one and a half times the setting, about 3 GiB. The worker that started it also holds what the child returns for the declarations pass, the names and declarations of the repository's manifests, up to the same setting (2048 MiB; it is one of the holdings the [analysis page's table](../architecture/analysis.md) lists as not bounded by a number of its own, and nothing was measured for it at 2048). With `--workers N` the worst case is N readings at their limit at once: for 40 workers, 80 GiB of heap and up to about 120 GiB resident in the children, and up to about 80 GiB more inside `serve` if every one of those repositories also returns that much, so about 200 GiB in all. That needs 40 repositories with very large or hostile files being read at the same moment; allow for it on the host, or set the value lower. An operator who has set the value keeps it. `0` or a negative number is refused at load. |
| `collection.repository_host_registration_check` | boolean | `true` | v0.29.190: whether the repository host check also asks, for each host that has answered, when its domain was registered. A registration later than Aveloxis's first fetch from the host is the direct sign of a name that lapsed and was registered by someone else, and is listed on the Repository hosts page. The date comes from the registries' public registration-data service (RDAP): Aveloxis fetches IANA's bootstrap file (`data.iana.org`), which names each top-level domain's server, and asks that server about the domain, so each domain is disclosed only to the registry that already holds it. The host itself is not contacted by this part, so it runs whatever `declared_repository_fetch` says. A registry that publishes no registration data, does not answer, or has no date is shown as "not known". Has no effect when `repository_host_check_hours` is `0`. |
| `collection.repository_host_threat_list_url` | string | the Phishing.Database project's list of active domains | v0.29.191: a public list of host names reported as malicious, one per line (a hosts-file line, an address then the name, is read too; `#` starts a comment). Once a pass the repository host check downloads the list whole and matches the repository hosts against it on your machine, so no repository host is disclosed to the list's publisher; the only request is the download. A host is a match when it, or a domain above it down to the one a registry holds, is listed. A match is listed on the Repository hosts page as a hint, never a verdict: such lists also name shared hosting. Must be an `https` URL with no credentials, query or fragment (refused at load otherwise). An empty string turns the signal off. A list that cannot be fetched, is empty, or is longer than 128 MiB makes every host's answer "not known". Has no effect when `repository_host_check_hours` is `0`. |
| `collection.maven_repositories` | list of URLs | Maven Central, then `https://repo.jenkins-ci.org/public` | v0.29.180: the Maven repositories asked about a Maven dependency, in order. Maven Central is not the only public repository: Jenkins plugins, for one, are published on the Jenkins project's own, and a dependency found only there was recorded as not being on any registry. The first repository that has the artifact answers; a dependency is "not on a registry" only when every repository in the list answered that it does not have it. Each entry is an `https` URL with no credentials and no query; anything else is refused at load. The hosts named here are trusted under the outbound-address rule the way the built-in registries are (any address except link-local), so a repository manager on your own network can be listed. Each miss on an earlier repository costs one request to the next. An empty list (`[]`) asks none: Maven dependencies then keep their rows with no age. The start log line `maven repositories` shows the hosts in use. |
| `collection.declared_repository_fetch` | boolean | `true` | v0.29.184: whether a Maven repository that a collected repository's own build files declare (a pom's `<repositories>`, or a Gradle build's `repositories { }`) is asked for a parent pom or BOM that the repositories in `maven_repositories` do not have. **On, `serve` contacts hosts that the repositories you collect choose**, sending an identifying User-Agent and the coordinates of the pom asked for. Such a host is never trusted, by name or by address range, whatever `private_network_hosts` and your forge instances allow (0.29.208): it is reached only at a public address, over `https` on every redirect, and never when its address carries credentials. Every declared repository is recorded in `repo_declared_repositories`, fetched from or not. Off, no such host is contacted; a pom one already served stays stored and is still used, so switching this off does not change any dependency's version. The start log line `declared repositories` shows the effective value. |

**REST → GraphQL refactor (v0.18.x phases)**

These four settings control the staged collector's request shape. **GraphQL is the default** for `pr_child_mode`, `listing_mode`, and `issue_child_mode` (flipped in v0.26.0 after shadow-diff validation) — the ~5× wall-clock speedup observed in benchmarks (augurlabs/augur, 73 keys: 125 min REST → 24 min GraphQL) is what a fresh deployment gets out of the box. Set any of them to "rest" as the escape hatch for a systemic GraphQL outage; the REST path remains first-class.

| Field | Type | Default | Description |
|---|---|---|---|
| `collection.pr_child_mode` | string | `"graphql"` (v0.26.0; was `"rest"`) | `"rest"` uses the per-PR REST waterfall (8 calls per PR). `"graphql"` (v0.18.1+) uses `FetchPRBatch` — one GraphQL query per 10 PRs returning all child data inline. GitLab path is REST composition in both modes (column parity preserved). |
| `collection.listing_mode` | string | `"graphql"` (v0.26.0; was `"rest"`) | `"rest"` uses separate iterators for `/issues` and `/pulls`. `"graphql"` (v0.18.2+) calls `ListIssuesAndPRs` once per repo — a pair of paginated GraphQL queries instead of two REST scans. Setting both this AND `pr_child_mode` to `"graphql"` activates v0.18.5's `fullGraphQLMode` gate: conversation comments are delivered inline, eliminating one repo-wide REST call. |
| `collection.threading_mode` | string | `"single"` | `"single"` fetches PR batches sequentially. `"sharded"` (v0.18.3+) partitions the enumerated PR list and runs each shard in its own goroutine when the PR count exceeds `shard_size`. Only activates when `pr_child_mode=graphql`. |
| `collection.shard_size` | integer | `3000` | Item-count threshold for `threading_mode=sharded`. Number of shards = `ceil(prs / shard_size)`. Smaller values fan out earlier on medium repos. Ignored when `threading_mode != "sharded"`. |
| `collection.issue_child_mode` | string | `"graphql"` | `"graphql"` (v0.22.3+ default, phase 5.2) drains labels and assignees from the inline maps delivered by `ListIssuesAndPRs`, eliminating two per-issue REST calls. ~100× speedup on the issue phase on repos with thousands of issues; ~13–15× speedup on full augur collection (verified by shadow-diff on 2026-05-16). `"rest"` keeps the legacy waterfall (two REST calls per issue) — available as an escape hatch, same posture as `pr_child_mode` after its v0.19.0 default flip. Requires `listing_mode=graphql` to take effect (the inline maps come from that path). GitLab path is REST composition in both modes (column parity preserved at the row level). **Known parity gap**: `issue_labels.platform_label_id` stays 0 on the GraphQL path because GitHub's GraphQL `Label` type has no `databaseId` — same gap as `pull_request_labels.platform_label_id`. The column has no SELECT/JOIN/WHERE consumers anywhere in the codebase (verified by grep over `internal/db/`, `queries/`, `internal/api/`), so this is a known parity gap, not a regression. The only material loss is detection of label renames within a project: renamed labels show as two rows instead of one. |

**Background tasks**

Periodic tickers that run on the scheduler. v0.16.5 / v0.18.29 / v0.19.7 moved each of these out of the per-repo hot path (where they caused fan-out contention) into single-goroutine periodic tasks. Cadence is configurable; defaults are conservative.

| Field | Type | Default | Description |
|---|---|---|---|
| `collection.enrich_interval_minutes` | integer | `30` | Cadence (minutes) of the thin-contributor profile enrichment ticker. Each tick processes one batch of up to 14,000 thin contributors on GitHub via `GET /users/{login}`, and then up to 100 GitLab members on the configured GitLab instance via `GET /users/:id` (0.29.283). With 14K candidates and 73 keys, even 60 minutes is well under the rate budget. From 0.29.71 to 0.29.119 it also aged `aveloxis api`'s cached answers; since 0.29.120 it does not (they are valid until the repository is collected again, and a name filled in between collections shows after the next collection). |
| `collection.search_resolve_interval_minutes` | integer | `60` | Cadence (minutes) of the v0.19.2 search-resolve ticker. Each tick takes 100 contributors with email-but-no-`gh_user_id` and calls GitHub's search API to backfill the identity. GitHub search is rate-limited to 30/min/token (separate budget from the 5000/hour core API), so this runs at a deliberately low cadence. |
| `collection.affiliation_interval_minutes` | integer | `60` | Cadence (minutes) of the v0.19.7 affiliation-population ticker. Recomputes the global domain→company map from `contributor_affiliations`. Pre-v0.19.7 this fired from every worker after every repo and caused `UNIQUE (ca_domain)` ShareLock contention. |
| `collection.breadth_interval_minutes` | integer | `15` | Cadence (minutes) of the v0.20.17 contributor breadth ticker. Each tick calls `/users/{login}/events` for up to `breadth_batch_size` contributors past their cooldown window and stamps `contributors.cntrb_last_breadth_at`. Pre-v0.20.17 this was hardcoded to 6 hours / 100 batch / no cooldown (400 contributors/day — 9.6 years for one pass over a 1.4M fleet). At 15-min interval × 2000 batch a cycle-per-tick cadence targets ~192K contributors/day → first pass over a 2.3M-contributor fleet in ~12 days, provided each cycle actually finishes within the interval — which is what `breadth_fetch_concurrency` controls (a sequential cycle over 2000 contributors at HTTP-RTT speed takes ~15–30 min; 8 concurrent fetchers bring it to ~2–4 min). |
| `collection.breadth_batch_size` | integer | `2000` | Maximum contributors processed per breadth tick. Each contributor takes 1–3 API calls (most users have ≤300 recent events fitting in one page). Operators raising this toward fleet scale (e.g. 18000) should raise `breadth_fetch_concurrency` in step so the cycle completes within `breadth_interval_minutes`. |
| `collection.breadth_cooldown_days` | integer | `7` | Minimum interval between successive breadth attempts on the same contributor. After this window the contributor becomes eligible again via the `cntrb_last_breadth_at IS NULL OR < NOW() - interval` filter. Steady-state load with a 7-day cooldown over a 2.3M-contributor fleet is ~330K/day ≈ 14K/hour ≈ 4% of the 365K/hr budget of a 73-key fleet. |
| `collection.breadth_fetch_concurrency` | integer | `8` | Number of fetcher goroutines the breadth worker runs per cycle (v0.27.8). Pre-v0.27.8 the worker was strictly sequential — one contributor, one HTTP request in flight — so throughput was bounded by HTTP round-trip time (~1–2 contributors/sec) no matter how large the key pool. Fetches run concurrently; persistence (event inserts + `cntrb_last_breadth_at` stamps) stays on a single coordinator that writes in batches. The cycle-complete log line reports `contributors_per_sec` and `fetch_concurrency` so you can measure the effect of changes. Raising it burns the shared API budget faster; 8 keeps one breadth cycle from dominating the pool. |

**Shutdown**

| Field | Type | Default | Description |
|---|---|---|---|
| `collection.shutdown_grace_seconds` | integer | `10` | v0.20.0: ctx-cancel grace window for in-flight workers before `Scheduler.Run` closes the pgx pool. Pre-v0.20.0 the wait was unbounded — a 26-minute `commits` UPDATE blocked shutdown for the full duration. Statements are cancelled at once whatever the value; too low shrinks the completion-stamp retry (half the grace, at most 5 s) and closes the pool under workers still unwinding; too high means a slow shutdown. |

#### What reading each file format costs (0.29.216)

Before the reader opens a manifest or a lockfile, it multiplies the file's size by a factor for its format and compares the result with the memory left under `collection.manifest_read_memory_mb`. A file that does not fit is not read. It is recorded as one manifest or lockfile that could not be read, and the rest of the repository is read. A lockfile left unread keeps its previous rows, and the repository's page shows the caution with the reason `lockfiles_too_large`.

Each factor is the highest cost measured for that format, plus a margin of one half (so one and a half times it), rounded up. The cost was measured through the real reader on a set of shapes: the plain file, the shapes real tools write, and files built to cost more per byte by making entries and keys as short as the format allows. It is the highest over the shapes measured, not over every file a reader accepts; the paragraph under the tables says what was found to cost more. The numbers are provisional: they were measured on one machine.

"Largest file read" is for a file read first, with the whole limit free, and is the limit divided by the factor: the reader itself holds about 2 MiB before the first file, so the largest file actually read is a little under the size shown (measured at the default: a 44.3 MiB `pnpm-lock.yaml` and a 145.6 MiB `package-lock.json` are read, 44.7 and 147.0 MiB are refused). What decides is the room left when the file is reached, so a file somewhat smaller can be refused late in a large repository. Raising the setting raises every size in proportion: at `4096` each is twice the size shown, and at `1024` (the default before 0.29.217) half.

Lockfiles:

| File | Measured cost (times its length) | Factor used | Largest file read at 2048 MiB |
|---|---|---|---|
| `pubspec.lock` | 34.21 | 52 | 39.4 MiB |
| `stack.yaml.lock` | 33.90 | 51 | 40.2 MiB |
| `pnpm-lock.yaml` | 30.41 | 46 | 44.5 MiB |
| `packages.lock.json` | 12.87 | 20 | 102.4 MiB |
| `mix.lock` | 12.21 | 19 | 107.8 MiB |
| `package-lock.json` | 8.82 | 14 | 146.3 MiB |
| `yarn.lock` | 9.14 | 14 | 146.3 MiB |
| `Gemfile.lock` | 8.80 | 14 | 146.3 MiB |
| `composer.lock` | 8.96 | 14 | 146.3 MiB |
| `Cargo.lock` | 6.87 | 11 | 186.2 MiB |
| `Pipfile.lock` | 6.65 | 10 | 204.8 MiB |
| `pdm.lock` | 6.36 | 10 | 204.8 MiB |
| `renv.lock` | 6.36 | 10 | 204.8 MiB |
| `poetry.lock` | 5.72 | 9 | 227.6 MiB |
| `uv.lock` | 5.52 | 9 | 227.6 MiB |
| `bun.lock` | 4.96 | 8 | 256.0 MiB |
| `gradle.lockfile` | 5.27 | 8 | 256.0 MiB |
| `Package.resolved` | 3.40 | 6 | 341.3 MiB |

Manifests:

| File | Measured cost (times its length) | Factor used | Largest file read at 2048 MiB |
|---|---|---|---|
| `requirements.txt` | 66.20 | 100 | 20.5 MiB |
| `Gemfile` | 40.62 | 61 | 33.6 MiB |
| `Pipfile` | 36.13 | 55 | 37.2 MiB |
| `package.json` | 35.40 | 54 | 37.9 MiB |
| `composer.json` | 33.90 | 51 | 40.2 MiB |
| `pubspec.yaml` | 33.90 | 51 | 40.2 MiB |
| `pyproject.toml` | 33.90 | 51 | 40.2 MiB |
| `Cargo.toml` | 32.49 | 49 | 41.8 MiB |
| `go.mod` | 26.74 | 41 | 50.0 MiB |
| `build.gradle` | 24.44 | 37 | 8 MiB (the build-file limit; 55.4 MiB by the factor) |
| `mix.exs` | 17.05 | 26 | 78.8 MiB |
| `pom.xml` | 9.58 | 15 | 8 MiB (the build-file limit; 136.5 MiB by the factor) |
| any other manifest (for example `build.gradle.kts`) | not measured: the costliest manifest's is taken | 100 | 20.5 MiB; 8 MiB for a Maven or Gradle build file (the build-file limit) |

A Maven or Gradle build file larger than 8 MiB is not read whatever the setting.

A file can cost more than its factor. Two kinds were found. The first is a file its reader accepts, of a shape that was not among those measured: a lockfile whose entries are almost all dependency edges with one-letter names cost about one and a half to three and a half times the factor in review (`Cargo.lock`, `uv.lock`, `pdm.lock`, `poetry.lock`, `Gemfile.lock`, `renv.lock`, `gradle.lockfile`), and a `requirements.txt` of one-letter lines twice its factor. The second is text that is not a file of its kind, which can cost more before the reader rejects it (measured: a `pnpm-lock.yaml` of collections nested nine thousand deep, 97 times its length, against 30 for the costliest measured that parses). Either passes the check when it is small. If it then takes the reader past its memory limit, the reader is stopped: that repository's reading ends with the memory-limit reason and no other repository is affected.

#### Scancode worker (v0.21.0)

The scancode per-file license + copyright + package scan is run by a dedicated `ScancodeWorker` pool, decoupled from the per-repo collection pipeline. Pre-v0.21.0 scancode ran inline in `AnalysisCollector.AnalyzeRepo` gated by a 2-slot package-level semaphore; the 2026-05-14 production incident showed that shape doesn't survive fleet-scale operation (177 of 180 collection workers parked behind the semaphore for 7+ hours). The decoupled pool fixes the structural problem and adds operator-tunable cadence + concurrency. See `docs/architecture/scancode.md` for the full architecture write-up.

| Field | Type | Default | Description |
|---|---|---|---|
| `collection.scancode_workers` | integer | `2` | Maximum concurrent scancode invocations. Pre-v0.21.0 the limit was hardcoded to 2; the default matches that so upgrading operators don't see a sudden change in scancode CPU load. Operators with spare CPU cores should raise this (the user running the fleet that surfaced the 2026-05-14 incident has tested 12 against 64 cores). v0.27.6: an EXPLICIT `0` disables the scancode pool on `aveloxis serve` entirely — the dedicated-scancode-host recipe (an adjacent machine runs `aveloxis scancode-worker` against the shared DB; see the [dedicated scancode host guide](../guide/dedicated-scancode-host.md)). An absent key keeps the default of 2; pre-v0.27.6 an explicit 0 was silently clamped to 2. |
| `collection.scancode_start_interval_s` | integer | `90` | The scancode start gap **per worker**: successful claim starts are spaced `scancode_start_interval_s / scancode_workers` apart (v0.29.70; the startup line logs it as `start_gap`) — 45 s at 2 workers, ~13 s at 7 — so throughput scales with the workers while starts stay evenly spaced after a restart (no burst of clones). Through v0.29.69 the whole interval separated every start, capping starts at 3600/interval per hour whatever the worker count (40/hour at the default). |
| `collection.scancode_cadence_days` | integer | `180` | Minimum days between successive scancode runs on the same repo. Pre-v0.21.0 was 30 days; the change reflects that per-file license + copyright headers in source files change rarely on the timescale that matters, and the I/O cost of scanning a Linux-kernel-scale mirror doesn't justify monthly re-scans. Dependency-level licenses (which DO change as packages update) still flow through the per-cycle Phase 4 dependency scan + Phase 6 SBOM generation. |
| `collection.scancode_clone_dir` | string | `"/tmp/aveloxis-scancode"` | Parent directory for per-run shallow clones. Each scan creates `<dir>/repo_<id>_<unix_ts>` and removes it on completion (success or failure). Size budget: each clone is the working tree only (`git clone --depth 1`), so ≈ checked-out repo size. With default 2 workers and average ~50 MB clones, ~100 MB peak; raise expectations for big-repo / many-worker installs. |
| `collection.scancode_shutdown_grace_minutes` | integer | `0` | Extra time the `ScancodeWorker` waits, on top of the fixed bookkeeping allowance, for the runners' POST-kill DB bookkeeping on `aveloxis stop` — it cannot let a scan finish (every scan is killed at cancel since v0.23.3). v0.23.7 flipped the default from 30 minutes to 0. Rationale: a scancode subprocess that outlives `aveloxis stop` cannot deliver its output back — the JSON file is read by Go code inside aveloxis. The v0.21.0 `recoverOrphans` path on next startup notices orphaned lock rows and either ingests from disk if a usable file exists or clears the lock; either way, lingering past stop buys nothing. Since v0.23.3 the scan subprocess is killed at cancel regardless of this value — it cannot let a scan finish; it only lengthens the wait for the runners' post-kill bookkeeping (lock clear / completion-stamp retry), and `aveloxis stop`, the `serve` process join and the documented systemd `TimeoutStopSec` size their budgets from it (v0.28.18). |
| `collection.scancode_run_timeout_hours` | integer | `2` | v0.23.8. BASE wall-clock timeout for a single scancode subprocess. Default 2h matches the pre-v0.23.8 hardcoded constant. The effective per-job timeout is `min(base * 2^scancode_timeout_attempts, scancode_run_timeout_cap_hours)`: every time a scan exits with `signal: killed` (cmd.Cancel signature when the wall-clock fires), the row's `scancode_timeout_attempts` counter increments and the next attempt gets twice the timeout. Kernel-class repos (~80K files, ~3h scan minimum) discover their natural runtime over a few cycles. Operators with a fleet skewed toward big repos can raise the base directly (e.g., `8`) rather than waiting for adaptive scaling. Timeout-class failures do NOT increment `scancode_failed_attempts` (the v0.21.4 10-strike sideline counter) — kernel-class repos legitimately need long timeouts and shouldn't be sidelined. |
| `collection.scancode_run_timeout_cap_hours` | integer | `24` | v0.23.8. Upper bound on the adaptive per-job scancode timeout. Even kernel-class repos shouldn't need a single scan slot for more than a day; rows that genuinely take longer are more likely broken than legitimately big. Combined with the cap, a repo's effective timeout is `min(base * 2^attempts, cap)` — so attempts 0/1/2/3/4 with base=2h compute to 2h/4h/8h/16h/24h-capped. Operators with extremely large fleets can raise the cap; the v0.21.4 ScancodeMaxFailures (10-strike sideline on the SEPARATE `scancode_failed_attempts` counter) still bounds genuine-failure risk. |
| `collection.scancode_max_in_memory` | integer | `5000` | v0.25.2. Caps how many file scan results scancode keeps in RAM before spilling intermediate state to a tempfile. The value flows verbatim to scancode's `--max-in-memory N` argument. Default 5000 matches the pre-v0.25.2 hardcoded value and is conservative — appropriate for low-memory dev hosts. Production hosts with hundreds of GB of RAM can safely raise this (e.g. `50000` or higher) to speed up monorepo scans where the default forces an early disk spill; the linux kernel and chromium-class repos benefit most. Memory cost is roughly per-process: `--processes N` × `--max-in-memory M` × per-file working set, so account for the multiplier when sizing on RAM-rich hosts. Zero or negative values fall back to the default; the value never reaches the scancode CLI unchecked. |
| `collection.vuln_scan_transitive` | bool | `true` (since v0.27.136) | Scan the FULL transitive closure each committed lockfile enumerates, in addition to declared direct dependencies, and store the dependency edges that power `introduced_by` chain attribution (v0.27.133) and the real SBOM dependency graphs (v0.27.134). Transitive findings carry `dependency_kind='transitive'` and render behind a toggle in the GUI (direct view is the default). The default flipped from `false` on 2026-08-21 canary evidence: the knob both ADDS transitive findings and REMOVES range-floor false positives (lockfile-resolved versions scan as `locked`). Set explicitly to `false` to opt out — turning it off resolves the transitive findings on each repo's next scan (rows remain as historical record). |
| `collection.dev_build_deps` | bool | `false` | v0.27.45: expand Python dependency collection to dev/test/build/optional manifest families — requirements-variant files (`requirements-dev.txt`, `test_requirements.txt`, or another `.txt` directly inside a `requirements/` directory — never `requirements.txt` itself), pyproject `[build-system].requires` / `[project.optional-dependencies]` / PEP 735 `[dependency-groups]` / poetry groups, Pipfile `[dev-packages]`, setup.py `tests_require`/`extras_require`, setup.cfg `[options.extras_require]`. OPT-IN: this is the findings-volume driver — Python dev tooling is stale-pin-dense, so vulnerability counts jump when it flips on. Canary on a small database first. The Go test-only relabel and the per-ecosystem scope relabels (v0.27.44) are always on — they relabel existing rows without adding any. |
| `collection.github_actions_deps` | bool | `false` | v0.27.47: inventory GitHub Actions workflow `uses:` references as build-scope dependencies (`manager='githubactions'`, libyear NULL) and scan them against OSV's "GitHub Actions" ecosystem. OSV carries no purl and no version comparator for Actions, so the query is versionless and the pinned ref is evaluated client-side; commit-SHA pins produce no findings (cannot be compared — and are the recommended mitigation posture anyway). Its own knob — a new ecosystem, not a scope refinement. Canary before fleet enablement. |
| `collection.own_package_names_compare` | bool | `false` | 0.30.5. A measurement, and nothing else. With `true`, each analysis also reads from its clone the package name that a manifest declares for itself (every file named as one of the distribution worker's manifests whose type has a name reader, at any depth), compares those names with the rows the distribution worker stored for the repository, and writes one INFO line of counts per analysed repository (`own package names: the analysis compared with the distribution worker`). It does so for repositories on GitHub, GitLab and other git hosts, in `serve` and in `collect --analysis`; the distribution worker itself lists manifests on GitHub only, and where it has not been running (`collection.distribution_tracking_enabled` is off by default) the line has nothing to compare with. Nothing is stored, and no finding, own-package list, coverage record or stored name changes. A comparison that fails is a WARN or an ERROR in the log and changes nothing else. With `false`, the default, the process that reads a clone is asked exactly as before and no such line is written. The cost of `true`: after its three readings that process walks the clone twice more, once for the poms and once for the names, and the Maven reader walks it a third time to index the poms when it reads a `pom.xml`. It reads each `pom.xml` from disk four times (three while it works out the Maven builds, once for the name) and every other such manifest once. All of that is inside `collection.manifest_read_cpu_seconds` and `collection.manifest_read_memory_mb`. The analysis waits for it, and then reads the repository's row and the worker's rows from the database in one statement. A repository whose readings already use most of the processor limit gets a WARN and no line, and its analysis is unchanged. The line is INFO, so with `log_level` at `warn` or `error` the setting produces nothing. The value is read at start: restart `serve` after changing it. The scheduler logs the value in use once at start (`own package names compare`, also INFO). [Declared package names compared with the distribution worker](../architecture/analysis.md#declared-package-names-compared-with-the-distribution-worker-0305) has every field of the line, what the counts do not mean, and what was measured of the cost. |
| `collection.skip_largest_percent` | float | `0` | TEMPORARY throughput lever (v0.27.35): exclude the fleet's top-N% repos — by forge-reported commit count OR pull-request count, either qualifies — from collection claims, so a handful of kernel/pytorch-class monsters can't occupy every worker slot and starve the rest of the fleet. `0.5` skips the top 0.5%. Skipped repos stay queued and untouched; remove the knob and restart serve and they collect normally (they'll be immediately due). The excluded set refreshes every 6 hours and its effective thresholds are logged (`large-repo skip ACTIVE`). While enabled the gate is absolute — a monitor "Boost" cannot override it. Repos never measured (no repo_info yet) are never skipped. |
| `collection.scorecard_timeout_minutes` | integer | `15` | v0.27.5. Per-ATTEMPT wall-clock cap for a single OpenSSF Scorecard invocation. The scorecard phase is remote-primary for GitHub repos (`--repo`, ~18 checks) with a local backstop against the retained analysis clone (`--local`, ~11 checks) — the remote attempt gets this timeout, and the local fallback gets a fresh window, so a repo holds the phase for at most 2× this value. Motivation: the measured multi-DAY remote hangs on production (scorecard with one shared token sleeps through rate-limit resets). Zero or negative falls back to 15. Since 0.30.4 a run in which an attempt ends at this limit and nothing is stored is counted for its repository, and the collection job then waits the square of the count times `collection.days_until_recollect`, at most 30 days, before it runs scorecard for that repository again (`skip_reason=backoff` on the phase line; see [the collection pipeline guide](../guide/collection-pipeline.md)). There is no setting for the wait. |
| `collection.scorecard_token_count` | integer | `0` | v0.27.5. How many key-pool tokens to hand scorecard as a comma-separated `GITHUB_TOKEN` (scorecard round-robins the list per request). `0` (the default) = every USABLE pool token — a key the pool would refuse to `Acquire` (quarantined after repeated 401s, resting on a secondary limit, or — since v0.29.55 — refused by GitHub until its rate-limit reset, on core or GraphQL) is not lent either; `N>0` = the N least-borrowed of those. If no token can be lent (no GitHub keys configured, or every key resting or refused), remote mode is not attempted (v0.29.10): scorecard's remote mode without a token waits up to an hour for GitHub's rate limit, longer than the default 15-minute timeout. Instead the collection phase runs local mode at once on the retained analysis clone, unless a remote result is stored (then nothing runs: `skip_reason=remote_set_kept`); without a clone it skips the repo with a WARN (`skip_reason=no_usable_token` on the phase line) and retries it next cycle. Multi-token is what makes remote-primary mode viable: a moderate repo costs ~40 API calls in remote mode, and spreading them across the pool prevents any single token from being drained by scorecard while collection workers share it. Negative values collapse to 0. Since v0.29.6 the tokens are BORROWED through the pool (`LendTokens`) rather than copied out of it, so the pool knows which keys each subprocess holds. |
| `collection.scorecard_max_concurrent` | integer | `8` | v0.29.6. Concurrent scorecard SUBPROCESSES across the whole worker pool. A subprocess cannot hold a pool lease, so it is bounded here instead. Derivation: 8 subprocesses × ~40 remote calls each sits inside one key's per-minute secondary budget. A worker whose repo reaches the scorecard phase while all slots are taken waits (the phase is inline in the job by design — a finished cycle is fully finished). Non-positive falls back to 8. |
| `collection.github_max_inflight` | integer | `40` | v0.29.6. Pool-wide ceiling on requests in flight against the forge, across every subsystem (collection workers, the history sweep, refreshers, gap fill). Derived by Little's Law from the fleet: 54 keys × 5,000 points/hr = 75 points/sec, at the measured ~341 ms per GraphQL query ≈ 26 in flight saturates the ENTIRE budget — more concurrency cannot buy throughput, only secondary-limit rejections. 40 is 1.5× headroom and 2.5× under GitHub's ~100-concurrent secondary limit. Applied to the GitLab pool too as a conservative backstop. Non-positive falls back to 40. |
| `collection.github_max_inflight_per_key` | integer | `4` | v0.29.6. Per-key ceiling on requests in flight. Non-binding at 54 keys under a global 40 (~0.7 per key); it is the structural guarantee that load can never concentrate onto one token however the pool is otherwise depleted (the 2026-09-12 analysis measured up to 96% of 192 concurrent history-sweep requests landing on ONE key). It also bounds per-key points/minute by construction: 4 in flight at ≥ 120 ms latency is ≤ 2,000/min, GitHub's GraphQL secondary line. Non-positive falls back to 4. GitHub only: the GitLab pool's per-key ceiling is not this key. It is the pool's buffer (15) (0.29.338), and has no configuration key; it applies to a self-hosted GitLab instance too. |
| `collection.github_budget_foreground_reserve_pct` | integer | `25` | v0.29.6. Share of the pool's hourly budget that BACKGROUND sweeps (contributor history and classification) may not spend into; foreground collection is admitted while any budget remains. Replaces the v0.29.0 per-key 500-point cliff, which shrank the background-eligible key set as keys depleted and funnelled the whole sweep onto the survivors. Derived: collection measured at ~9% of budget, × ~3 safety. Background is admitted while the usable pool total (keys resting on a secondary limit or a 401 quarantine do not count, and since v0.29.55 neither does the tracked balance of a key GitHub has refused) is ABOVE the line. At or below it — while at least one usable key still holds spendable budget — a WAITING sweep (contributor history) waits for the next window reset, the next resting key's return or the next refusal's end and logs `GraphQL background sweep paced by the foreground reserve`; the FAST-FAILING classification sweep instead receives `ErrGraphQLBudgetExhausted` and its ticker retries next interval — nothing is logged by the pool; the scheduler's `activity classification: some chunks failed — fetched rows kept, unanswered logins retry next tick` WARN is where that starvation is visible. When no usable key holds spendable budget the pool is exhausted, not paced: the waiting sweep logs the same `all API keys exhausted for GraphQL` line foreground callers see, and the fast-failing sweep again gets the error rather than a log line. Absent or non-positive falls back to 25; explicit values are clamped to [1, 99] — the reservation is never a disable switch in either direction (1 = nominal; 100 would equal a full pool and switch background off entirely). |
| `collection.gitlab_max_requests_per_hour` | integer | `0` (the default by server) | 0.29.338. The GitLab instance's limit on one user's requests in an hour. `0` or absent is the default, and the default depends on the server: gitlab.com's 5,000 when `gitlab.base_url` is gitlab.com, and no hourly count for any other GitLab server, whose limit Aveloxis cannot know (0.30.0). A positive value is used as given on any server, so a line copied from elsewhere with `5000` in it holds a self-hosted server to 5,000 an hour: remove it or set that server's limit. The start-up line `API key pool admission` shows the applied value; `gitlab_max_requests_per_hour=0` there means no hourly count. No response header carries this limit, so the key pool counts the requests it sends on each GitLab key over the last 60 minutes and stops the key at this value less the pool's buffer (15) until its oldest counted requests are an hour old. Set it to your instance's or plan's limit: on a self-hosted server that is the only way to get an hourly count. A negative value turns the hourly count off on any server. The smallest useful value is 17: at 16 or less each key is given one request an hour, and a warning says so at start. The count is kept for each key: with two tokens of one GitLab user, set this to half that user's limit. The per-minute limit needs no key: it is read from the response headers. |
| `collection.gone_repo_recheck_days` | integer | `28` | v0.29.7. Per-repo cadence on which `aveloxis serve` re-verifies a "gone" repository against its forge. A repository whose URL returned a definitive 404/410/451 is dequeued, so no collection cycle ever probes it again — without this ticker a repository made private and later public again stayed gone until an operator ran `aveloxis mark-gone-repos`. Every hour the scheduler claims up to 500 gone-stamped repos whose last check is older than this many days (never-checked rows first), probes each with the same unauthenticated `HEAD` prelim uses (no API-key budget, except one API request for the notice of a GitHub repository that answers 451), and on a definitive 2xx clears the gone state and re-enqueues the repo; a 404/410/451, an indeterminate status (403/429/5xx) or a transport error restamps the check and the repo waits another cadence (the probe already makes four attempts on transient network errors, and an unbounded retry-next-tick arm would let a permanently unreachable cohort head every claim). The 500-per-hour batch cycles a 300K-repo gone cohort inside the 28-day default when the hosts answer (a HEAD to github.com takes ~200 ms). A host that never answers costs up to 73 seconds per repository (the probe's retry ladder), once per cadence, so the cadence holds for at most `gone_repo_recheck_days × 86,400 / 73` such repositories (about 33,000 at the default of 28, about 1,200 at 1). Any single cycle that runs longer than its hour logs `gone recheck cycle overran its tick` with the achieved `probes_per_hour`. About 50 unreachable repositories in one batch are enough to trigger it, so the warning means "this batch was slow", not "the cadence slipped". Absent or non-positive falls back to 28 — `0` is not a disable switch; values above 365 are clamped to 365. |
| `collection.gone_repo_recheck_disabled` | boolean | `false` | v0.29.7. Set `true` to switch the recheck ticker off; `aveloxis mark-gone-repos` remains the manual path. |
| `collection.scancode_timeout_cap_strikes` | integer | `3` | v0.27.6. Number of CONSECUTIVE wall-clock timeouts **at the adaptive-timeout cap** (`scancode_run_timeout_cap_hours`) after which the repo is sidelined exactly like the v0.21.4 10-strike failure path (`scancode_last_run` is stamped so the cadence gate excludes it for the full cadence window, default 180 days). The v0.23.8 design deliberately never sidelined timeout-class failures — correct while the timeout can still grow, but once a repo times out AT the cap no bigger timeout is coming. June 2026 production logs showed the consequence: pytorch/docs and WHO/smart-html (multi-GB generated-HTML repos) were claimed 27× each, every cycle burning a 24-hour worker slot forever. Below-cap timeouts still never count toward the sideline; the diagnostic trail stays in `scancode_timeout_attempts` (not reset by the sideline). Zero or negative values fall back to 3 — there is deliberately no "unlimited retries" setting. |
| `collection.scancode_ignore_globs` | string array | `[]` | v0.27.6. Optional path globs passed to the scancode subprocess as repeated `--ignore <glob>` flags (e.g. `["*.min.js", "*/node_modules/*", "*/docs/_build/*"]`). Empty by default — no flags are added and scan behavior is byte-identical to pre-v0.27.6. Use it to exclude generated or vendored trees fleet-wide; per-repo skips of overwhelmingly-generated repos are handled automatically by the v0.27.6 generated-content skip policy (`scancode_skip_reason = 'generated-content'`). |
| `collection.staging_retention_hours` | integer | `1` | How long processed staging rows are kept before the hourly `PurgeStagedProcessed` sweep deletes them. v0.22.4 cut from the prior hardcoded 7-day window: 2026-05-16 production diagnostics showed JSONB tombstones stacking 3–5× on frequently-re-collected repos (zephyr had 84K issue rows against an actual 28K count). Not a correctness bug (`Processor` reads `WHERE NOT processed`) but real disk waste. Operators who need forensic retention (shadow-diff debugging, post-mortem analysis) can raise this — `24` (one day) is a reasonable middle ground. |
| `collection.phase_watchdog_minutes` | integer | `75` | Stall threshold for the v0.22.4 observation-only long-jobs watchdog. If a repo's staging row count has not grown for this many minutes, the watchdog appends one JSON-lines event to `~/.aveloxis/aveloxis-long-jobs.log` and writes a per-event goroutine dump under `~/.aveloxis/long-jobs/`. The watchdog **NEVER cancels the job, NEVER requeues the repo, NEVER kills anything** — large first-cycle collections (microsoft/vscode-class) may legitimately run for days, and aborting them would prevent them from ever completing. Re-emits every `phase_watchdog_minutes` while the stall persists; emits a `stall_resumed` event when staging row count grows again so analysts can compute total stall duration. Lower this (e.g. `30`) during active incident triage to spot smaller hangs; raise it on installations whose largest-repo collection routinely takes many hours. |

**Force-rerun cookbook** — to invalidate the cadence gate and trigger a fresh scan on the next worker tick, set `scancode_last_run` back to NULL:

```sql
-- Single repo:
UPDATE aveloxis_data.repos SET scancode_last_run = NULL WHERE repo_owner = 'apache' AND repo_name = 'doris';

-- Whole fleet (e.g. after a scancode major-version upgrade):
UPDATE aveloxis_data.repos SET scancode_last_run = NULL;
```

The worker's claim query orders `NULLS FIRST`, so cleared repos move to the front of the queue.

#### DistributionWorker (v0.24.0)

| Field | Type | Default | Description |
|---|---|---|---|
| `collection.distribution_tracking_enabled` | bool | `false` | v0.24.0. Master switch for the DistributionWorker — the periodic worker pool that records evidence of where each repo is *published* (deps.dev, ecosyste.ms, GitHub Packages, GitHub release assets) and which manifests it carries (intent). **Off by default**: the subsystem makes outbound calls to deps.dev + ecosyste.ms and operators should explicitly opt in. Independent of every other collection setting; flipping this on does not affect the per-repo collection pipeline. |
| `collection.distribution_tracking_interval_days` | integer | `180` | v0.24.0. Per-repo cadence (in days) between successive distribution scans. Default 180 (6 months) — package-distribution mappings are stable on this timescale; re-scanning more frequently buys little signal at the cost of registry API load. The next scan picks up: new ecosystems the repo was published to, deprecated packages no longer in the registry, and updated `latest_published_at` timestamps. The prior snapshot rotates into `repo_distribution_history` so analysts can observe drift over time. |
| `collection.distribution_tracking_workers` | integer | `4` | v0.24.0. Concurrent runner goroutines fetching against deps.dev / ecosyste.ms / GitHub. Each runner performs ~5 cheap HTTP calls per claimed repo; concurrency is bounded primarily to keep total outbound traffic predictable. Workers set concurrency, not the scan rate (the start interval does); raise this only when scans run long enough that the 30 s start gap is no longer the binding limit. |
| `collection.distribution_tracking_start_interval_s` | integer | `30` | v0.24.0. Minimum gap between successful scan STARTS, enforced by the one dispatcher whatever the worker count: at most 120 starts/hour (2,880/day) at the default, comfortably under any known external rate limit. A single gap for the whole pool — unlike scancode, whose gap is per worker since v0.29.70; the gap binds while the average scan is shorter than gap × workers, and here scans take seconds, so at the default (30 s × 4 workers = 2 min) it is the binding start-rate cap. |
| `collection.distribution_tracking_polite_email` | string | `""` | v0.24.0. Value sent in the `From:` HTTP request header to ecosyste.ms so the operator's traffic lands in their "polite pool" priority queue. Optional but recommended: ecosyste.ms documents the polite-pool contract at https://ecosyste.ms — provide a real email address so they can contact you should rate-limit discussions be needed. Missing value falls back to the lower-priority "common pool". |
| `collection.distribution_tracking_user_agent` | string | `""` | v0.24.0. Overrides the User-Agent header sent to deps.dev / ecosyste.ms / GitHub. When empty the client uses `aveloxis/<tool_version>`. Operators behind shared egress IPs may want a more identifying string so registry operators can route diagnostics. |
| `collection.distribution_tracking_cross_check_sources` | bool | `true` | v0.25.0. When true (the default), guarantees BOTH deps.dev AND ecosyste.ms are queried for every repo even when one returns non-empty data. Each source persists its own rows into `repo_distribution` (UNIQUE constraint includes the `source` column so two rows for the same package coexist). The trade-off is ~2× external-registry API calls per scan, but at 180-day cadence the absolute budget is tiny (~5K calls/hour on a 100K-repo fleet). Operator-mandated lock-in for v0.25.0 — set to false only when you explicitly want to halve registry traffic at the cost of single-source-of-truth dependence. The field is a JSON boolean; when omitted from `aveloxis.json`, the v0.25.0 default of `true` applies (pointer-to-bool internally so the decoder distinguishes "absent" from "explicit false"). **v0.25.x-era escape hatch** — see [v0.25.x distribution-tracking knobs](#v025x-distribution-tracking-knobs) for the planned deprecation horizon. |
| `collection.distribution_tracking_immediate_partial_reclaim` | bool | `true` | v0.25.3. When true (the default), keeps the v0.25.0 behavior: a repo whose last scan was partial (`distribution_scan_complete = FALSE` — typically because the ecosyste.ms circuit breaker was open during the scan) is immediately re-eligible on the next dispatcher cycle, bypassing the cadence gate. The `ClaimNextDistributionRepo` WHERE clause includes `OR COALESCE(scan_complete, TRUE) = FALSE` in this mode. **Set to `false`** to suppress that behavior: partial-scan rows then wait for normal cadence like everything else. The `ORDER BY scan_complete ASC` tiebreaker stays in both modes — among cadence-elapsed rows, partial scans still get priority, just don't bypass the gate. Operator framing: the immediate-reclaim design is correct *during* a v0.24.x → v0.25.x transition when partial-scan repos legitimately need urgent re-collection; once a fleet is through that cohort and steady-state cadence resumes, the mechanism becomes operational churn rather than a recovery tool. This knob is the explicit off-switch. Pointer-to-bool internally — when omitted from `aveloxis.json`, the v0.25.3 default of `true` applies, preserving v0.25.0/v0.25.1 behavior on existing fleets. **v0.25.x-era escape hatch** — see [v0.25.x distribution-tracking knobs](#v025x-distribution-tracking-knobs) for the planned deprecation horizon. |

#### Mailing-list worker (v0.25.7)

| Field | Type | Default | Description |
|---|---|---|---|
| `collection.mailing_list_enabled` | bool | `false` | v0.25.7. Master switch for the MailingListWorker — the decoupled pool that ingests mailing-list archives (Apache Pony Mail today; lore.kernel.org public-inbox planned) into `email_message` + `messages`. **Off by default**: makes outbound calls to archive hosts and depends on a populated per-PMC `repo_group` (run `load-foundation-orgs` first). Independent of the per-repo collection pipeline. |
| `collection.mailing_list_workers` | integer | `2` | v0.25.7. Concurrent list-runner goroutines. Each claims one list and scans it month-by-month with adaptive (AIMD) pacing, so modest concurrency is intentional — these are community archive servers, not a CDN. |
| `collection.mailing_list_cadence_days` | integer | `30` | v0.25.7. Per-list tail-refresh cadence in days. A list re-scans (from its `mlls_last_month` checkpoint forward) once this elapses. Deep history is collected once on the first pass; subsequent passes only fetch new months. |
| `collection.mailing_list_backfill_months` | integer | `6` | v0.25.7. How many months of history to scan when a list has no checkpoint yet. Bounds the first-pass cost — full-archive backfill would be enormous on high-volume lists, so the default is a recent window. Raise it to deepen history, or set it to **`0` (or negative) for full history** from each list's first month (v0.25.12 — `0` was previously coerced to 6, so full history was unreachable and lists only collected the recent window). **Applies only to un-checkpointed lists:** once scanned, a list resumes forward from its checkpoint, so changing this value does NOT re-backfill already-scanned lists. To re-scan from the beginning, reset the checkpoint: `UPDATE aveloxis_data.repo_groups_list_serve SET mlls_last_month='', mlls_scan_complete=FALSE, mlls_last_run=NULL WHERE mlls_system <> ''` then restart serve. |
| `collection.mailing_list_polite_email` | string | `""` | v0.25.7. Contact address embedded in the `User-Agent` sent to archive hosts, so admins can reach the operator instead of blocking (Apache/lore actively gate scrapers). Recommended whenever `mailing_list_enabled` is true. |
| `collection.mailing_list_mirror_handling` | string | `"metadata_only"` | v0.25.7. How to handle messages that mirror data we already collect from GitHub (`github_mirror`/`commit_notify` classes). `metadata_only` (default): record the `email_message` provenance row + link, but do NOT re-copy the body into `messages`. `skip`: drop mirrors entirely. `full`: keep everything (belt-and-suspenders completeness). §5 of the design — awareness, not zero-overlap zealotry. |
| `collection.mailing_list_processor_workers` | integer | `1` | v0.25.x. Drain goroutines **per mailing-list system** for the resolve+write half of the pipeline. The fetch+classify worker stages classified messages into `aveloxis_ops.mailing_list_staging`; the `MailingListProcessor` drains that staging table and does the DB-dependent work (sender→contributor resolution, mirror-link, signaled-repo, and the `email_message` / `messages` / `email_message_ref` writes). This staging→batch boundary is what keeps the mailing-list pipeline off the per-message direct-upsert path that reproduced Augur's lock contention on the hot tables. Draining is **single-threaded per list**; `1` (default) drains one list at a time. `>1` fans out across **distinct** lists only — an in-process per-list guard keeps two goroutines off the same list. Keep at `1` unless a deep per-list backlog needs cross-list parallelism. |
| `collection.mailing_list_sender_backfill_interval_minutes` | integer | `60` | Cadence of the DB-side sender→contributor backfill ticker: retained `sender_email` values on mailing-list message bodies are re-joined against the ever-fuller `contributors` / `contributors_aliases` tables (email, canonical, and alias chains) in keyset windows, so attribution converges as commit resolution and search-resolve add identities. One full pass measures ~5–10 minutes on a 12.6M-body fleet, so the hourly default means new identities attach to their mail within the hour. For an immediate full pass (after a migrate or an identity backfill), run `aveloxis resolve-email-identities` instead of waiting for the ticker. Distinct from the API-side sender-*resolve* ticker, which looks unknown senders up on the forge. |
| `collection.jira_enabled` | boolean | `false` | v0.29.0. Turns on the Jira collector: projects registered in `aveloxis_ops.jira_project_serve` (see `aveloxis register-jira-projects`) sync incrementally from their Jira Server instance — issue state, reporter and comment-author identity, and native comment bodies, all converging on the SAME issues rows the mailing-list projection creates (one logical ticket per `(repo, external_key)`; the deterministic negative id means the two writers converge at write time in either arrival order). Off by default. |
| `collection.jira_workers` | integer | `1` | Concurrent Jira project runners. issues.apache.org is a shared community server with NO rate limiting of its own (measured: zero 429s, no limit headers) — politeness is self-imposed, so keep this low. |
| `collection.jira_cadence_hours` | integer | `24` | Per-project incremental-sync cadence. The sync JQL is `updated >= <checkpoint>`, so a quiet project costs one cheap search per cycle. |
| `collection.jira_polite_email` | string | `""` | Contact email embedded in the User-Agent on every Jira API request so the instance's admins can reach us (the polite-pool pattern). Set it before enabling the collector. |

### Web (OAuth + GUI)

The `web` block configures the `aveloxis web` server. Optional — if you only run `serve` (collection scheduler), you can omit this entirely.

| Field | Type | Default | Description |
|---|---|---|---|
| `web.addr` | string | `":8082"` | Listen address for the web GUI. |
| `web.base_url` | string | (none) | Public-facing external URL of the web GUI (e.g. `https://aveloxis.example.com`). Used to build OAuth callback URLs only. Links in emails, including account-email confirmation links, come from `mail.site_url`; when `web.spa_url` is set, the group, pending-approvals and confirmation links lead to that front end's pages instead (see `web.spa_url`). |
| `web.dev_mode` | boolean | `false` | When `true`, disables the `Secure` flag on cookies so the GUI works over plain HTTP, and lets a loopback request (`localhost`, `127.0.0.1`, `[::1]`) build email confirmation links when `mail.site_url` is unset. **Production must leave this `false`** so browsers only send cookies over HTTPS and confirmation links always come from `mail.site_url` (or `web.spa_url`). `HttpOnly` is always set regardless. |
| `web.session_idle_minutes` | int | `30` | Signs a browser session out after this many minutes without a request (0.29.113; OWASP ASVS V7.3.1). `0` means the default, 30 — NIST SP 800-63B's AAL2 inactivity bound, the stricter of the two published numbers, since the same session administers. At most `1440`, the session's own 24-hour life; a negative value or more is refused at start. A session in use is re-stamped at most once a minute (every half bound when the bound is under two minutes). The SPA's `/auth/token` tokens are not subject to it (see [Security](../guide/security.md)). |
| `web.github_client_id` | string | (none) | GitHub OAuth App client ID. Create one at <https://github.com/settings/developers>. The callback URL must match `<base_url>/auth/github/callback`. |
| `web.github_client_secret` | string | (none) | GitHub OAuth App client secret. |
| `web.gitlab_client_id` | string | (none) | GitLab OAuth Application ID. Create one at <https://gitlab.com/-/profile/applications> (or your self-hosted instance's `/admin/applications`). |
| `web.gitlab_client_secret` | string | (none) | GitLab OAuth Application secret. |
| `web.gitlab_base_url` | string | `"https://gitlab.com"` | GitLab base URL for OAuth (the HTML site, NOT the API URL — the OAuth endpoints and the `/api/v4/user` read are appended to it). Override for self-hosted GitLab; a trailing slash is dropped and an empty value means gitlab.com. From 0.29.101 the value must be an absolute `http://` or `https://` URL with no `/api/v4` suffix, query, fragment or user name, or the process refuses to start naming the field (it used to fail at the first sign-in). Accounts signed in through GitLab belong to this instance (v0.29.69): after moving to another instance, the same people sign in as new accounts, and a name the old instance's accounts hold is refused until an administrator frees it (see [Login Flow](../guide/web-gui.md#login-flow)). GitLab accounts from before v0.29.69 carry no instance; `aveloxis web` records this value on them at every start with GitLab sign-in configured (`web.gitlab_client_id` set), so start 0.29.69 once that way, with the instance those accounts came from, before you change this setting or turn GitLab sign-in on under another instance. |
| `web.api_internal_url` | string | `"http://127.0.0.1:8383"` | Server-to-server URL where the web process reaches `aveloxis api`. The web server reverse-proxies `/api/*` requests to this URL so the browser only talks to the web origin. Set this to a remote URL if running the API on a different host. |
| `web.spa_url` | string | `""` | Trusted origin of the separate-repo SPA (aveloxis-gui), e.g. `https://gui.example.org` (or `http://localhost:8000` in dev). Since 0.29.102 it is also the one foreign origin whose `POST /auth/token` and `POST /logout` the web process accepts (the cross-site guard refuses every other origin), so a GUI on its own origin needs it set. When set, the OAuth flow honors a `?next=` URL under this origin so signing in from the SPA returns the user to the SPA instead of the server-rendered `/dashboard`. Relative `next` paths are always honored; anything else is rejected (open-redirect protection). When set, the emails the web AND api processes send link to that front end's pages (its group, pending-approvals and profile pages; the confirmation link carries its token in the URL fragment) instead of the web process's own — restart both processes after changing it; empty keeps the web process's pages. Must be the origin exactly as the browser's address bar shows it (lowercase scheme and ASCII host, no default port, no path, no trailing slash, query or fragment): the loader refuses anything else and names the key. |
| `web.auto_approve_add_limit` | int | `0` | Per-add approval (v0.27.20): when > 0, a non-admin batch of NOT-yet-tracked repo URLs at or under this size is collected immediately (with an auto-approved audit request); larger batches — and a NEW org registration — wait for admin approval on the Approvals page. An org already registered in a group that is not rejected auto-approves (it adds no new collection). `0` (default) = every non-admin addition of new repos requires approval. Already-collected repos always link instantly for everyone; approval gates collection load, never visibility. The repositories an automatically approved paste adds count toward `capacity.repo_links_per_day` (v0.29.91). |
| `web.trusted_proxy` | string | `""` | The address of the proxy in front of the web GUI (`127.0.0.1` for nginx on the same host), in canonical form (v0.29.89). Only from it is `X-Forwarded-For` believed, which gives the sign-in callback the browser's address for `capacity.signups_per_address_per_day`. Behind nginx without it, every sign-up looks like nginx's address and the quota counts them all as one. Empty believes no header. It also decides the one client address the web's `/api` proxy forwards to the api (v0.29.91). |
| `web.signup_escrow_recipient` | string | `""` | Your age public key (`age1…`, v0.29.89). Each new account's network address is sealed to it and kept for one year, so it can be opened offline with the matching private key if a legal requirement demands it; the server can never open it. Empty keeps no address past its UTC day. Make the pair with `aveloxis signup-escrow keygen` on an offline machine. The whole procedure, including opening an envelope, is in [Sign-up address escrow](../guide/signup-escrow.md). An invalid key is refused at startup. |

### Monitor (dashboard, v0.23.0)

The `monitor` block tunes the `/monitor` dashboard served by `aveloxis serve` on port `:5555`.

| Field | Type | Default | Description |
|---|---|---|---|
| `monitor.refresh_seconds` | int | `60` | Meta-refresh interval emitted in the dashboard HTML (`<meta http-equiv="refresh" content="N">`). Clamped to `[10, 3600]` at consumption — values outside that range fall back to the default. Lower values give snappier updates at the cost of more frequent server-side scans; higher values reduce DB pressure on large fleets. The pre-v0.23.0 hard-coded `60` is the same default. |

Mobile detection (also v0.23.0) is automatic and not configurable: when the dashboard handler observes a known mobile User-Agent (`iPhone`, `iPad`, `Android`, `Mobile`, `Windows Phone`, `BlackBerry`), it emits a `body.is-mobile` class that stacks the queue table into vertical cards. Desktop users at narrow window widths also pick up the same layout via a `@media (max-width: 768px)` block — UA detection is just an extra signal for phones with non-standard viewports.

### Mail (Gmail SMTP, optional)

See the [Email section below](#email-gmail-smtp-optional) for setup details. The `mail` block fields:

| Field | Type | Description |
|---|---|---|
| `mail.gmail_user` | string | Gmail address used for SMTP auth and as the `From` address. Empty disables the mailer: nothing is sent (see [Disabling](#disabling) for what changes). |
| `mail.operator_email` | string | Where fleet-level operator notifications go: the new-vulnerabilities digest (v0.27.12) and new add-request submissions awaiting approval (v0.27.20). Empty (default) disables operator notifications entirely. |
| `mail.vuln_digest_min_severity` | string | Severity floor for the vulnerability digest: `CRITICAL`, `HIGH` (default — admits CRITICAL+HIGH), `MEDIUM`, `LOW`, or `ALL`. Unrecognized values fall back to `HIGH`. |
| `mail.vuln_digest_interval_hours` | int | Minimum gap between digest emails (default 24). The scheduler checks hourly; a digest is sent only when the interval has elapsed (less half an hour, half the hourly check, so a check that falls on the interval is not missed by a moment; since 0.29.303) AND new findings exist — quiet windows produce no email. |
| `mail.vuln_digest_include_transitive` | bool | `false` | Include `dependency_kind='transitive'` findings in the operator vulnerability digest (v0.27.21). Default off so the first transitive-enabled cycles don't flood the digest with utility-package findings. |
| `mail.vuln_digest_include_dev` | bool | `false` | v0.27.46: include findings on non-runtime-scope dependencies (dev/test/build/optional/peer) in the operator digest. Default off so the `dev_build_deps` Python expansion never floods the email; runtime-scope findings always digest. |
| `mail.gmail_app_password` | string | The 16-character App Password (spaces allowed). Not the account's regular password. |
| `mail.from_name` | string | Display name shown in recipients' inboxes. |
| `mail.site_url` | string | Public-facing URL used in email body links (with `web.spa_url` set, the group, pending-approvals and confirmation links lead to the front end's pages instead; the rest still start here): an absolute `http://` or `https://` URL with a host and no query, fragment or user name (any other value fails mail validation, which disables the mailer). Set it in production: without it, email confirmation links are sent only with `web.dev_mode` on and a loopback request Host (`localhost`, `127.0.0.1`, `[::1]`, optionally with a numeric port — the local-development case), and refused with an ERROR log line otherwise. A reverse proxy on the same host that does not forward `Host` makes every request look loopback, which is why dev_mode is required. |

### Logging

| Field | Type | Default | Description |
|---|---|---|---|
| `log_level` | string | `"info"` | Log verbosity level. Options: `debug`, `info`, `warn`, `error`. |
| `http_timeout_seconds` | int | `180` | Bounds the monitor, api and web servers: reading a request's headers and body, each request's handling (past the bound its database query is cancelled, the client gets a **503** "request exceeded http_timeout_seconds", and a WARN in that process's log names the request), and idle keep-alive connections. The web GUI's `/api` proxy runs under the web's bound, with no wait of its own. A **backstop**, not the latency knob: keep every nginx timeout in front of Aveloxis (`proxy_read_timeout`, `proxy_send_timeout`, `send_timeout`, `client_header_timeout`, `client_body_timeout`) **below** it, so nginx answers first with a 504 you can see in its log. Raise it only if a legitimate request (a large repository's charts, an SBOM download) needs longer than nginx allows. Zero, negative or too large is refused at startup. |

### Capacity (fair-use quotas, v0.29.89)

Aveloxis runs on limited hardware, so each account has fair-use quotas. A caller who reaches one gets a kind refusal that names the limit, says when it resets (or, for repositories, how to make room) and gives the contact address, so heavy users can ask for more. Each quota has one line in `capacity`, saying who decides it:

| Word | Who decides | Value | Mode |
|---|---|---|---|
| `WEB` (or no line) | The admin **Capacity** page | The page's value (the shipped one until it is changed) | The page's mode: enforce, shadow or off |
| `DEFAULT` | This file | The shipped value | Enforced |
| `SHADOW` | This file | The shipped value | Observed: what enforcement would refuse is logged once per window per account, and nothing is refused |
| `OFF` | This file | — | Not applied and not counted |

A quota set by `DEFAULT`, `SHADOW` or `OFF` is read-only on the Capacity page (the built-in web GUI's Administration → Capacity since 0.29.109, and aveloxis-gui's capacity page; both call the same service). An unknown quota name or word is refused at startup.

| Quota | Counts | Shipped value | Shipped mode |
|---|---|---|---|
| `requests_per_hour` | Requests by a signed-in session, per account, per hour from its first request | 5,000 | shadow |
| `requests_per_day` | The same, per UTC day (shared by every api process) | 10,000 | shadow |
| `token_requests_per_hour` | Requests by one API token per hour; the value is the default a new token is granted with | 1,000 | enforce |
| `token_requests_per_day` | The same, per UTC day | 10,000 | shadow |
| `repos_per_account` | Repositories in an account's groups at one time, pending additions included | 1,000 | shadow |
| `repo_links_per_day` | Repositories newly added to one account's groups per UTC day (removing one does not give the addition back; repositories of an organization an administrator approved for that group are not counted, while one approved automatically because it is already tracked elsewhere is counted; repositories a paste brings under `web.auto_approve_add_limit` count too) | 1,000 | shadow |
| `signups_per_address_per_day` | New accounts from one network address per UTC day: an IPv4 address, or an IPv6 /64. Everyone behind one shared address (an office, a lab behind NAT) shares the 3; add that network to the sign-up allowlist on the Capacity page | 3 | shadow |

An approved organization is collected in full, but the account links its repositories only up to its repository value: when you approve a large organization for an account, raise that account's value. An administrator can raise or lower one account's repository and request values on the Capacity page; their own signed-in session is never refused (it is still counted). A new quota ships in shadow so its effect can be read in the logs for about a week before it is turned on.

**Set your own contact address before you enforce any quota.** The address every refusal names comes from `aveloxis_ops.capacity_settings`. A new install (0.29.100 on) seeds it from `mail.operator_email` when that key is set, and leaves it empty otherwise (a refusal then names no address); a deployment first migrated by 0.29.89–0.29.99 was seeded with `aveloxis.io@gmail.com`, the Aveloxis project's address, and keeps it until you change it — left as it is, heavy users of your host are told to write to the Aveloxis project. Set it on the Capacity page, or with `POST /api/v1/admin/capacity/contact` and `{"contact_email": "…"}` from an administrator's session (an empty value offers no address); see the API guide, "Capacity (admin)".

Log level descriptions:

- **`debug`** -- Very verbose. Includes individual API calls, staging writes, and contributor resolution details. Use for troubleshooting.
- **`info`** -- Default. Logs per-repo progress (start/finish, entity counts, phase transitions). Good for production monitoring.
- **`warn`** -- Logs non-fatal issues like individual entity upsert failures, missing contributors, and skipped repos.
- **`error`** -- Logs only fatal errors that prevent collection from continuing.

---

## API key sources

API keys are loaded from three sources, merged together in priority order:

1. **`aveloxis_ops.worker_oauth` table** -- Always checked first. Store keys here via `aveloxis add-key`. This is the recommended approach for production.

2. **`augur_operations.worker_oauth` table** -- Only checked when the `--augur-keys` flag is passed to `serve` or `collect`. Useful during migration before you have copied keys over.

3. **`aveloxis.json` config file** -- Lowest priority. The `github.api_keys` and `gitlab.api_keys` arrays. Convenient for standalone deployments or quick testing.

Keys from all sources are merged and deduplicated. If a key appears in multiple sources, it is used only once.

```{tip}
For production, store keys in the database with `aveloxis add-key` and leave the config file arrays empty. This keeps secrets out of configuration files and allows key management without restarting the service.
```

---

## API key rotation behavior

All loaded keys are rotated via **round-robin** to fully utilize every key's rate limit.

- Each GitHub token provides 5000 requests per hour.
- When a key's remaining requests drop to the **buffer threshold** (default: 15), it is skipped until its rate-limit window resets.
- Keys that return HTTP 401 (bad credentials) are **permanently invalidated** for the lifetime of the process.
- Keys that return HTTP 403 (rate limited) are temporarily skipped until their reset time.

### Throughput math

With N tokens, total throughput is approximately:

```
N * (5000 - 15) = N * 4985 requests/hour
```

| Tokens | Requests/hour | Notes |
|---|---|---|
| 1 | ~4,985 | Minimum viable for small instances |
| 4 | ~19,940 | Good for a few hundred repos |
| 10 | ~49,850 | Good for a few thousand repos |
| 74 | ~368,890 | Large-scale (Augur production) |

---

## Clone directory

The `collection.repo_clone_dir` setting controls where bare git clones are stored. These clones are permanent and used for incremental `git fetch` on subsequent collection cycles.

- **Default:** `~/aveloxis-repos` — computed from the process's home directory at startup when the key is absent.
- **No environment expansion:** values in `aveloxis.json` are used LITERALLY — `$HOME` or `~` in the JSON becomes a relative directory named `$HOME`/`~` under the working directory. Use a real absolute path, or omit the key to get the computed default.
- **Sizing:** Each bare clone is typically 10-500 MB. For 400K repos, plan for multiple terabytes.
- **Performance:** Use an SSD or fast local storage. NFS can work but may slow the facade phase.
- **Full clones:** Temporary full checkouts (for analysis) are created inside this directory and deleted after use.

```{warning}
Do not delete this directory while Aveloxis is running. If deleted while stopped, the facade phase will re-clone all repos from scratch on the next run.
```

---


## Public analytics API (`api`)

v0.27.0: rate limiting + CORS for the `aveloxis api` process. The per-IP
limits below apply only to callers without a valid token whose resolved IP
falls outside `exempt_cidrs`; same-box and same-LAN traffic is not limited
per IP. A valid token is counted against its own quotas from every address,
exempt ones included (v0.29.89): a signed-in session against
`requests_per_hour` and `requests_per_day` for its account, and an API token
against its own hour and day. Each of those quotas runs in the mode set on
the admin Capacity page or in the `capacity` section of this file (see
[Capacity](#capacity-fair-use-quotas-v02989)); the session quotas ship in
shadow, so a signed-in session is counted and logged but not refused until
you enforce them.

| Field | Default | Meaning |
|---|---|---|
| `addr` | `"127.0.0.1:8383"` | Listen address for `aveloxis api`, as `host:port`. v0.28.19 — before it, the address could only be set by running `aveloxis api --addr …` by hand, because `aveloxis start api` spawns the process with only `--config`; two instances on one host therefore collided on 8383. `--addr` still wins when given. Read "Reaching the API from another host" below before binding anything routable. |
| `rate_limit_rps` | `1` | Sustained per-IP requests/second (token bucket). |
| `rate_limit_burst` | `10` | Per-IP burst capacity. |
| `rate_limit_daily` | `1000` | Per-IP daily request quota, counted per UTC day — the anti-bulk-crawl control. Exceeding returns 429 with a `Retry-After` of the seconds until 00:00 UTC, when the count starts over. |
| `exempt_cidrs` | loopback + RFC1918 + `::1/128` | Client networks that bypass the per-IP limits and `require_auth`. A valid token is still counted from them: a signed-in session against `requests_per_hour` and `requests_per_day`, an API token against its own hour and day (v0.29.89). |
| `cors_origins` | `[]` | Browser origins allowed to call the API. Empty sends `Access-Control-Allow-Origin: *` (any origin); a list makes it a strict allowlist — set it on a public host, naming the origins whose pages fetch the API. |
| `trusted_proxy` | `""` | Peer IP whose `X-Forwarded-For` is believed when resolving the client address. Set it to the address the API sees the proxy connect from (`127.0.0.1` for nginx on the same host) — otherwise every request appears to come from the proxy and the exemption/limits misapply. Empty = XFF ignored (spoof-safe default). Must be an IP address in canonical form, as the API sees peers (dotted IPv4 such as `127.0.0.1`, lowercase compressed IPv6 such as `::1`); anything else (spaces, a host name, a CIDR, `::ffff:127.0.0.1`) is refused at load, and the error names the canonical spelling (0.29.73). Left empty behind a reverse proxy, every client appears as the proxy's loopback address, which the default `exempt_cidrs` exempts: the per-IP limits do not apply to anyone and `require_auth` is bypassed for every client. The API logs a WARN naming `api.trusted_proxy` when it sees this; set the key to the proxy's address (`"trusted_proxy": "127.0.0.1"` under `"api"` for nginx on the same host) and restart the api. Traffic through the web GUI's own `/api` proxy arrives from the web's address, carrying the client the web resolved under `web.trusted_proxy`: set that key too. |
| `require_auth` | `false` | Gate every data endpoint (all but `/health` and `/public/stats`) behind the Bearer session tokens the web process mints at `/auth/token`. It can be `true` with the built-in web GUI since 0.29.110: the web process mints a token for each signed-in session on its first `/api/` request (held in the web process, revoked by sign-out) and attaches it to every request it forwards, so the pages are scoped to the account; before 0.29.110 it had to stay `false`. Those page loads are counted against the account's `requests_per_hour` and `requests_per_day` (shadow by default). Exempt-CIDR clients bypass auth even when enabled. Scoped users receive structured 403s for repos outside their approved groups. |
| `response_cache_mb` | `0` | **Advanced, off by default.** Memory for the API's per-repository response cache, in megabytes, on top of the process's baseline; set it to turn the cache on (see "Response caching" below). `0` keeps no response bodies in memory except, as before 0.29.73, up to 1,000 weekly time series and top-contributor answers and up to 1,000 metric series (two pools, 2,000 answers in all). Negative values, and values above the maximum, are refused at load. |
| `front_end_secret` | `""` | A shared secret for a separate front end that documents it; leave it empty otherwise (every request is then counted against its visitor). At least 32 characters, and `trusted_proxy` must be set with it; shorter, or without `trusted_proxy`, is refused at load. The start-up line reports `front_end_secret_set`, never the value. |
| `cache_rewarm_seconds` | `60` | With the cache on: how often the API recomputes cached repository answers after their repository is collected again. `0` turns the re-warm off; it is off whenever `response_cache_mb` is `0`. Negative values, and values above the maximum, are refused at load. |

### Reaching the API from another host

The default `127.0.0.1:8383` is loopback-only, and deliberately so:
the API serves the whole catalog, `require_auth` is `false` by
default, and `exempt_cidrs` waives the per-IP rate limits (a valid token is
still counted against its own quotas, v0.29.89) **and** auth for
loopback and RFC1918. Those three defaults are safe together only
because nothing outside the machine can connect.

Changing `addr` alone changes all three. There are two ways to expose
the API, and only one of them is a one-line change:

**Proxy it (recommended).** Leave `addr` on loopback and terminate TLS
in nginx on the same host, forwarding to `127.0.0.1:8383`. Set
`trusted_proxy` to the proxy's peer IP, or every request will appear
to come from the proxy's loopback address. The default `exempt_cidrs`
exempts that address, so the per-IP limits stop applying and `require_auth` is bypassed for every
client; the API logs a WARN naming `api.trusted_proxy` when it sees
this, which also happens when browsers reach the API through the web's
own `/api` proxy with the key empty. Nothing else changes.

**Bind it directly.** Set `addr` to a routable address — `0.0.0.0:8383`
for every interface, or a specific one such as `10.0.0.5:8383`. Then,
before starting it:

- Set `require_auth: true`. Without it every endpoint is open to
  anyone who can reach the port.
- Review `exempt_cidrs`. Its entries bypass the per-IP rate limits (not
  the quotas of a valid session or API token, v0.29.89) *and* auth,
  so the RFC1918 defaults hand unauthenticated access to everything
  else on the private network. On a shared network, narrow it.
- Put a firewall in front of the port regardless.

**Running two instances on one host** (a test and a production
deployment, say) is what `addr` is mainly for: give each its own port
and its own `aveloxis.json`, and remember each also needs a distinct
`web.addr`.

**Whichever you choose, `web.api_internal_url` must follow.** The web
GUI proxies `/api/*` to that URL; if the API moves and the URL does
not, every chart returns 502 while both processes report healthy. The
web process warns at startup when the URL names a loopback port the
API is not listening on — but it cannot detect the case where the URL
names a different host, so check that one yourself.

The end-to-end layout for a public host — proxy, OAuth callbacks, the
first admin, systemd, upgrades — is [Production Deployment](deployment.md).
A separate front end with its own token flow documents the settings it
needs (`cors_origins`, `require_auth`, `front_end_secret`) itself.

```jsonc
{
  // ... the rest of aveloxis.json, unchanged
  "api": {
    "addr": "127.0.0.1:8383",
    "rate_limit_rps": 1,
    "rate_limit_burst": 10,
    "rate_limit_daily": 1000,
    "exempt_cidrs": ["127.0.0.0/8", "::1/128", "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"],
    "cors_origins": ["https://aveloxis.example.org"],
    "trusted_proxy": "127.0.0.1",
    "require_auth": false,
    "response_cache_mb": 0,
    "cache_rewarm_seconds": 60,
    "front_end_secret": ""
  }
}
```

### Response caching (advanced, off by default)

With `response_cache_mb` set, the `api` process keeps each repository's
own answers (time series, metric charts, licenses, dependencies and libyear,
scancode, vulnerabilities, scorecard, SBOM, traffic, contributors) in memory,
up to that many megabytes, until
that repository is collected or scanned again (no answer expires on a timer
since 0.29.120: a contributor name filled in between collections shows
after the next collection) and recomputes a viewed
repository's answers after its collection ends, or when their window moves
(once a week), every `cache_rewarm_seconds`. Since 0.29.122 the list of
answers it keeps warm is saved in `aveloxis_ops.page_cache_replay` and read
back when the api starts, so a restart rebuilds them without a warm-up run.
The start-up line `API repository page cache`
shows the values in effect. Cached GETs carry an `ETag` and answer
`If-None-Match` with 304 whether or not the cache is on; the cache only
decides whether a body is kept. With it unset, the weekly time series and top contributors are still kept, at most 1,000 answers, as they were before the setting existed, and the metric series (0.29.119), at most another 1,000 (the start-up line reports `kept_without_budget=1000 kept_pools=2`). Size it from the largest repositories you
want held (a 56,000-file scancode listing is about 7 MB of JSON, a
600-finding vulnerability list about 1 MB, a typical page about 100 KB);
the Aveloxis project's own site uses 2048. Past the budget the oldest
bodies are evicted; an evicted answer still gets a 304, because its ETag
is computed from the repository's state, not from the cache.

The re-warm replays only the answers that were requested again since they
were computed, so a repository nobody came back to costs nothing; a restart
recomputes what the stopped process held of them, and of the answers its
own replays had stored, until the repository's state or the answer's window
moves or the budget evicts them (the list is bounded by `response_cache_mb`). It
follows every change of a repository's state — a scheduled collection, a
one-shot `aveloxis collect`, a repair command that stamps the repository —
and the weekly move of a default window. It is off when the cache is
(`response_cache_mb` unset); so is its saved list.

## Email (Gmail SMTP, optional)

Aveloxis can send transactional emails (welcome on first signup, account-email confirmation links, the operator's notice of a pending addition and its decision, the vulnerability digest) via Gmail SMTP. The mailer is **optional** — when not configured, the application works fine without sending email.

### Setup

1. Pick a Gmail account dedicated to the deployment. This can be a personal Gmail account (`something@gmail.com`) or a Google Workspace account on a custom domain (`ops@aveloxis.io`). Either way, the value you put into `gmail_user` must be the **full email address**, not just the domain.
2. Enable **2-Step Verification** on that account: <https://myaccount.google.com/security>. App Passwords cannot be generated without 2SV, and regular account passwords stopped working with SMTP when Google deprecated "less secure app access" in 2022.
3. Generate an **App Password** for "Mail": <https://myaccount.google.com/apppasswords>. Google displays the password as `xxxx xxxx xxxx xxxx` (four groups of four lowercase letters). The actual auth token is the **16 contiguous lowercase letters**; the spaces are display formatting only. Aveloxis strips the spaces on load, so either form in `aveloxis.json` works.
4. Add a `mail` block to `aveloxis.json`:

```json
{
  "mail": {
    "gmail_user": "ops@aveloxis.io",
    "gmail_app_password": "abcd efgh ijkl mnop",
    "from_name": "Aveloxis",
    "site_url": "https://your-host.example"
  }
}
```

| Field | Required format | Purpose |
|---|---|---|
| `gmail_user` | Full email address with `@`. **Not** the bare domain. | Used both as the SMTP auth username and as the `From` address. Leaving this empty (along with `gmail_app_password`) disables the mailer: no email is sent, the account-email form refuses new addresses (no confirmation link could reach them), and users without an address are let into the dashboard instead of being sent to that form. |
| `gmail_app_password` | Exactly 16 lowercase ASCII letters (display-format spaces fine). **Not** a regular account password. | The App Password generated in step 3. Validation rejects anything else at startup with a clear error message. |
| `from_name` | Free-form string | Display name shown in recipients' inboxes. Defaults to the bare email address when omitted. |
| `site_url` | Full URL | Public-facing URL for your Aveloxis deployment. Used in email body links. Must be an absolute `http://` or `https://` URL with a host and no query, fragment or user name; any other value fails validation. Required for email confirmation links outside local development: the request `Host` header is client-controlled (and a same-host proxy can make it read `127.0.0.1`), so it builds a link only when `web.dev_mode` is on. Without `site_url`, the account-email form refuses new addresses and users without an address are let into the dashboard. |

### Validation at startup

The `mail` block is checked when `aveloxis.json` loads, by every command (0.29.100 on): an invalid block stops the process with `invalid config: mail: …` naming the field, before any user can sign up. A valid block is reported once at startup by `aveloxis web`, `aveloxis api` and `aveloxis serve`: `mailer configured` (with `operator_email`; since 0.29.71 both addresses on that line are masked to their first character and domain, e.g. `o***@example.com`) or `mailer disabled`. The refusals:

- `mail.gmail_user "aveloxis.io" is not an email address` — you set the bare domain. Use the full address (`ops@aveloxis.io`).
- `mail.gmail_app_password is N character(s) after removing display-format spaces but Google App Passwords are exactly 16 lowercase letters` — you pasted a regular password or something else. Generate an actual App Password.
- `mail.gmail_user is empty but mail.gmail_app_password is set` (or vice versa) — partial config. Either fill both fields or empty both.
- `mail.site_url must be an absolute http:// or https:// URL with a host` (or `must not contain a query (?), a fragment (#), a user name or spaces`) — the value would make links that cannot be followed, such as a bare domain or a comma-separated list of URLs. Use the one full public URL (`https://aveloxis.example`). A set `site_url` is checked even with the Gmail pair empty: a value that is set must be right.

When validation fails, every process refuses to start (0.29.100 on): `aveloxis.json` is loaded with `invalid config: mail: …` naming the field, as for any other invalid value — a half-filled block (`gmail_user` without `gmail_app_password` or the reverse), a `gmail_user` that is not an address, a password that is not a 16-letter App Password, a `site_url` that is not a URL. Until 0.29.99 the mailer ran with mail disabled and a WARN instead, so a mistyped password surfaced only at the first refused confirmation link. Fix the block, or empty it to run without mail, then start the processes again.

### Verifying the setup with `aveloxis test-mail`

After fixing the config, send a one-shot test email without waiting for a user to sign up:

```bash
aveloxis test-mail your-personal-address@example.com
```

The mail block was already checked when `aveloxis.json` loaded (an invalid one stops the command like any other, naming the field); the command then calls `mailer.Send` against `smtp.gmail.com:587`. Output:

- **Success**: `test email sent successfully to=...` — Gmail accepted the message, so the credentials are working. The test email arrives within seconds.
- **Not sent**: `send failed: mailer: mail is not configured` (the `mail` block is empty) or `send failed: mailer: recipient skipped: …` (the recipient is not one deliverable address — a list, a quoted local part, or longer than the SMTP limits). The command exits non-zero; no SMTP attempt is made.
- **Invalid mail block**: the command stops at load with `invalid config: mail: …` naming the field. Fix `aveloxis.json` and try again. No SMTP attempt is made.
- **SMTP error from Gmail itself** (e.g. `535 5.7.8 Username and Password not accepted`): credentials look syntactically correct but Gmail rejected them. Most likely: App Password generated against a different account, or 2-Step Verification was just disabled on the account that owns the App Password.

### Transport details

The mailer uses Go's stdlib `net/smtp` against `smtp.gmail.com:587` with STARTTLS and PLAIN auth. No third-party email library is required.

### Common failure modes

- **`535 5.7.8 Username and Password not accepted`** — credentials passed `ValidateConfig`'s syntactic check but Gmail rejected them at auth time. Causes: App Password was revoked, 2SV was disabled after the password was generated, or the App Password belongs to a different account than the one named in `gmail_user`.
- **`550 5.7.0 Mail relay denied`** — Gmail considers the recipient address invalid. Re-check the captured email in `aveloxis_ops.users`.
- **No log entry at all** — `gmail_user` is empty (mailer disabled). Add the config block and restart.

### Disabling

Remove or empty BOTH `gmail_user` AND `gmail_app_password`. Setting only one without the other is treated as a misconfiguration. With both empty, nothing is sent and the rest of the application continues to work, with these visible differences:

- The account-email form refuses new addresses ("Email confirmation is not configured on this site"), and a user whose login provided no address goes straight to the dashboard.
- `aveloxis serve` does not start the operator vulnerability digest and logs `operator vulnerability digest NOT started` at ERROR if `mail.operator_email` is set.
- `aveloxis test-mail` exits non-zero with `mail is not configured`.

---

## v0.25.x distribution-tracking knobs

Several settings in the `collection` block exist specifically to give operators control over edge-case behavior introduced during the v0.24.0 → v0.25.x transition of the DistributionWorker subsystem. They are documented here as a coherent group because they share the same lifecycle: useful now during the transition cohort, scheduled for removal once v0.24.x support ends.

### The settings in this group

| JSON key | Introduced | Purpose |
|---|---|---|
| `collection.distribution_tracking_cross_check_sources` | v0.25.0 | When `true` (default), always queries BOTH deps.dev AND ecosyste.ms even when one returns data. Locks in cross-source verification. Operator-mandated lock-in flag. |
| `collection.distribution_tracking_immediate_partial_reclaim` | v0.25.3 | When `true` (default), partial-scan repos (`distribution_scan_complete = FALSE`) bypass the cadence gate and re-collect on the next dispatcher tick. When `false`, they wait for normal cadence. |

In addition, three migration steps run on every `aveloxis migrate`. Each is held back only by its own predicate, and two of the predicates keep matching, so those two steps act again at every migrate ([the distribution page](../architecture/distribution.md) says what each then does):

- **v0.24.1 reset** — `distribution_last_run = NULL` for fleets with zero deps.dev rows, fixing the v0.24.0 URL-encoding bug's silent-data-loss cohort.
- **v0.25.0 reset** — clears the failure-tracking columns for repos that hit the 10-strike sideline under the pre-v0.25.0 strict scanner contract.
- **v0.25.3 repair** — stamps `distribution_last_run = MAX(data_collection_date)` for repos whose v0.25.0/v0.25.1-window scans were thrown away by the 23505 rotation bug fixed in v0.25.1, so the post-v0.25.1 worker doesn't redo their work.

### Why they exist

Each one corresponds to a specific operational incident from the v0.24.0–v0.25.x evolution of the DistributionWorker:

- The DistributionWorker shipped in v0.24.0 had a deps.dev URL-encoding bug and a strict scanner contract that surfaced as silent data loss on Julia/R/conda repos.
- v0.25.0 loosened the contract, added cross-source lock-in, added a per-source circuit breaker, added a `distribution_scan_complete` column, and added immediate-reclaim for partial scans.
- v0.25.1 fixed a downstream history-table UNIQUE constraint bug that v0.25.0's immediate-reclaim exposed as a tight dispatcher loop.
- v0.25.3 added the explicit off-switch for immediate-reclaim (this section) plus the repair migration for the cohort whose work v0.25.1 indirectly rescued.

The knobs and migrations represent operator control over a *transitional* problem. Fleets that started on v0.25.1+ never experienced the underlying bugs and don't need the migrations to fire (the WHERE clauses make them no-ops automatically). Fleets that crossed the transition lean on these knobs to recover gracefully.

### Lifecycle and deprecation horizon

These settings are **explicitly ephemeral**:

- They have no value for new deployments started on v0.25.1 or later. The defaults preserve the intended v0.25.x behavior; operators don't need to set or change them.
- They have transient value for operators who upgraded *through* the v0.24.x → v0.25.x transition. The `_reclaim` knob lets them turn off the urgent-re-collection mechanism once their transition cohort is processed; the migrations heal the residual data state from the bug window.
- They will be **removed when v0.24.x support officially ends (target: 2027)**. By then, no operator should still be running a fleet that was first collected under v0.24.0–v0.25.0, and the only purpose of these knobs and migrations will have been served.

The removal will be staged:

1. **v0.26.x or v0.27.x (when v0.24.x ends mainstream support):** the knobs are marked deprecated in `aveloxis.json` schema validation. Aveloxis logs a WARN at startup if either knob is present in `aveloxis.json`. The defaults stay the same; behavior is unchanged.
2. **Two minor versions later:** the JSON fields are removed from the config struct. Operators with the keys still in their `aveloxis.json` get a fatal "unknown config key" startup error. The reset/repair migrations stay (they're idempotent and cost nothing to keep) but their docs get pruned.
3. **Reset and repair migrations stay indefinitely** as cheap historical scaffolding — they don't fire on healthy data and document the v0.25.x-era recovery story for any operator who finds an extremely old DB.

The intent is operator clarity: when you read `aveloxis.json` and see these keys, you know they're not part of the stable long-term surface. When you stop seeing them in the example config (post-deprecation), they've fully aged out.

### What operators on fresh installs should do

Nothing. Leave both knobs absent from `aveloxis.json` and the defaults handle the rest. The migrations are no-ops on a fresh DB because there are no rows matching the WHERE clauses.

### What operators upgrading through v0.25.x should do

1. Deploy v0.25.1 to fix the rotation bug.
2. Deploy v0.25.3 — the v0.25.3 repair migration runs on next `aveloxis migrate`, stamping `distribution_last_run` for the lost-completion cohort.
3. Watch the worker for a cycle to confirm new partial scans are still re-claimable (the v0.25.0 immediate-reclaim is still on by default).
4. Once the fleet is steady-state and the urgent-re-collection cohort is empty, optionally set `"distribution_tracking_immediate_partial_reclaim": false` in `aveloxis.json` to switch to cadence-only operation. This is the steady-state stable mode.

See `docs/architecture/distribution.md` §12 for the full design rationale.

---

## Next steps

- [Quick Start](quickstart.md) -- get collecting in 5 steps
- [Commands Reference](../guide/commands.md) -- full CLI reference


## Operator vulnerability digest (v0.27.12)

When `mail.operator_email` is set (and the Gmail mailer is configured),
`aveloxis serve` emails a digest of **newly detected, unresolved
vulnerability findings** at or above `mail.vuln_digest_min_severity`.

Semantics worth knowing:

- The scheduler checks hourly, but sends at most one digest per
  `vuln_digest_interval_hours` (default 24). A digest is due once that
  interval, less half an hour (half the hourly check), has passed since
  the last one read its window, so each digest comes exactly one interval
  after the one before (0.29.303; 0.29.302 sent each one an hour late);
  after a `serve` restart moves the hourly checks, one digest can come up
  to half an hour early. Quiet windows (no new
  findings) produce **no email** — the window still advances.
- The very first digest after enabling covers only one interval back,
  NOT all history — enabling the feature on an established fleet does
  not dump the entire findings table into one email.
- A failed send, or a findings query that fails or is interrupted by a
  shutdown, is retried with the SAME window on the next check (nothing
  is dropped); the window only advances after a successful send or a
  quiet evaluation. That holds on the very first run too: a first run
  whose query or send fails pins its window (v0.29.29 for a send,
  v0.29.50 for the query; in the database since 0.29.248, in the stamp
  file before).
- The digest only starts when it could be delivered. With the mailer
  disabled, or an `operator_email` that is not one deliverable address
  (a comma list, say), `aveloxis serve` logs
  `operator vulnerability digest NOT started` at ERROR once and runs no
  digest queries. The mailer is built at startup, so fix the config and
  restart `serve` (v0.29.29; v0.29.28 logged "enabled" and retried
  hourly, and earlier releases advanced the window and never mailed
  those findings).
- The email body itemizes up to 100 findings, 50 in each of its two
  sections (the top section first; the ordinary section most severe
  first, after any flagged finding that waits, see below), and states the
  totals of what the mail carries. Of the top section one digest names at most 50; when more are new, the subject and the body say how many wait, and the next digests name them, longest detected first (0.29.267). The ordinary section names at most 50 as well, on a budget of its own (0.29.277; before, a full top section left it no line). A finding that waits is named in the top section when its turn comes. In the digest it waits through, it is also named in the ordinary section, first there and with what it is flagged as, if it is new in that digest's window, at or above the severity floor, and passes `mail.vuln_digest_include_transitive` and `mail.vuln_digest_include_dev`; otherwise its only sign there is the count of findings to follow, and if its flag clears before its turn, no mail names it. The ordinary section's 50 lines go to waiting findings first: when 50 or more of them are new in the window, the other findings of that window, critical ones included, are counted in that digest and not named, and waiting findings past the 50th are not named there either. The subject counts a waiting finding listed below both among the "other new" and among those "to follow". One whose repository leaves the collection queue while it waits is recorded and never named. The digest's state
  lives in the database (`aveloxis_ops.vuln_digest_state`) since
  0.29.248, so two `serve` processes share one window; until then it was
  the file `~/.aveloxis/vuln-digest-last`, which the first start on
  0.29.248 reads. The file is still written after every digest, for a
  release before 0.29.248 started after a rollback; a file newer than
  the stored time advances it at a start, when the owner file beside it
  (`vuln-digest-last.owner`) names this database (0.29.266). Two `serve` processes on ONE
  database still both mail a digest that is due: run the digest from
  one of them.
- **Writes in flight at a digest.** The ordinary section lists findings
  by the time their scan's write began. Each digest covers the times
  from where the previous one ended up to, not including, the start of
  the oldest transaction still open in the database under Aveloxis's
  role (or its own clock less one second when none is open: a second
  covers the moment between a transaction's start and its appearing in
  `pg_stat_activity`), and the next one begins exactly there. So a
  finding whose write was still open while a digest ran is listed by
  the next one (releases up to 0.29.300 left such a finding out of
  every digest's ordinary section). A transaction left open
  for longer than `vuln_digest_interval_hours` holds every later
  finding back until it ends; `serve` logs it at WARN (`a transaction
  open for longer than the digest interval holds the window's end`,
  with the pid). It does not make digests more frequent: whether a
  digest is due goes by the clock of the last run that evaluated its
  window, whatever the window's end (0.29.302). Sessions of other database roles, a backup's
  for example, do not hold the window. With `track_activities` off on
  the server no open transaction can be seen, so each window ends at
  its run's clock; `serve` logs that at WARN once (`this session's
  transaction start is not in pg_stat_activity`). The top section goes
  by its own record and is not affected.
- **The top section (0.29.248).** Findings whose advisory marks a
  malicious package, or is listed as known exploited, are mailed once
  each, ahead of everything else, whatever their severity and whatever
  the two include settings say: a malicious-package record carries no
  severity. They are mailed by a stored record, not by a time window, so
  a late detection, a changed interval or a mail outage cannot lose one.
  The first digest run after the upgrade records the findings already
  flagged and does not mail them; so does the first load of each
  exploitation catalogue. A finding flagged again after its flag cleared
  is mailed again. A finding about the repository's own published
  package is never in this section.
- Findings enter the ordinary section by the time they entered exposure
  (their first detection, for one that was exposure from the start), so a finding is
  reported once when first seen — re-scans of the same vulnerability
  do not re-notify.
