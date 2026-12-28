# Commands Reference

Complete reference for every Aveloxis CLI command.

---

## `aveloxis serve`

Starts the long-running scheduler that continuously collects repos from the priority queue, plus a web monitoring dashboard.

```bash
aveloxis serve [flags]
```

### Flags

| Flag | Type | Default | Description |
|---|---|---|---|
| `--monitor` | string | `"127.0.0.1:5555"` | Address for the monitoring dashboard (the REST API is a separate process — see `aveloxis api`). Always started with serve. No sign-in: keep it on the loopback address; it is diagnostics for the host, never a public page (the web GUI's `/monitor` is the signed-in one). |
| `--workers` | integer | config `collection.workers` (default `12`); flag overrides | Number of concurrent collection workers. Each worker claims one repo at a time from the queue. The cobra flag default is 1, but when the flag is not explicitly set, serve uses `collection.workers` from `aveloxis.json`. |
| `--augur-keys` | boolean | `false` | Also load API keys from Augur's `augur_operations.worker_oauth` table. |

### Behavior

- Uses the **staged collection pipeline** (API -> staging -> processing -> facade -> commit resolution -> analysis).
- The queue is Postgres-backed (`aveloxis_ops.collection_queue`) and uses `SELECT ... FOR UPDATE SKIP LOCKED` for atomic job claiming.
- Safe to stop and restart at any time. On shutdown (`Ctrl-C` / `SIGTERM`), in-flight API calls and statements are cancelled at once; workers get up to `collection.shutdown_grace_seconds` (default 10) to unwind (a completion reached at the cancel is stamped on a retry bounded by half the grace, at most 5 s), then queue locks are released and staging data is preserved.
- On startup, reclaims a previous serve's locks at once (except a running heal's parked rows), resumes collection, and drains any leftover staged data from an interrupted run in the background.
- Stale locks from crashed instances are recovered after 1 hour by a running instance, or at once by the next serve start.
- Multiple instances can share the same queue for horizontal scaling.

### Periodic tasks

The scheduler also runs these background tasks:

| Task | Interval | Description |
|---|---|---|
| Org refresh | Every 4 hours | Re-fetches org membership lists |
| Contributor breadth | Every 15 minutes (config `breadth_interval_minutes`) | Discovers cross-repo contributor activity via GitHub Events API |
| Materialized view rebuild | Weekly (Saturday) | Pauses collection, refreshes the 20 8Knot materialized views, resumes |
| Supply-chain view refresh | Every `collection.supply_chain_refresh_hours` (default 24) | Refreshes the three Aveloxis-owned supply-chain views CONCURRENTLY; seconds, collection never pauses |
| Stale lock recovery | Every 5 minutes | Re-queues jobs locked for more than 1 hour |

### Scancode worker tuning

`aveloxis serve` also runs a decoupled `ScancodeWorker` pool (v0.21.0+) for per-file license + copyright scanning. The pool's behavior is tuned via the `collection` block of `aveloxis.json` — no CLI flag. The most operationally relevant knobs:

| `aveloxis.json` field | Default | What to change it for |
|---|---|---|
| `scancode_workers` | `2` | More concurrent scancode invocations (cap by CPU cores). |
| `scancode_max_in_memory` | `5000` | **Raise on RAM-rich hosts** (e.g. `50000` on a host with hundreds of GB) so scancode keeps more per-file scan state in memory instead of spilling to a tempfile. Linux-kernel / chromium-class monorepos benefit most. Memory cost is roughly `scancode_workers × --processes × scancode_max_in_memory × per-file working set`, so account for the multiplier when sizing. v0.25.2+. |
| `scancode_run_timeout_hours` | `2` | Raise on fleets skewed toward big repos so the per-job timeout starts higher (default is adaptive — every wall-clock timeout doubles the next attempt's budget up to `scancode_run_timeout_cap_hours`). |
| `scancode_cadence_days` | `180` | Lower for testing or when source-license churn is unusually high. |

See [`configuration.md` -> scancode worker](../getting-started/configuration.md) for the full per-field reference and the v0.21.x → v0.25.x context.

### Examples

```bash
# Start with the defaults: collection.workers, which is 12, and the dashboard on 127.0.0.1:5555
aveloxis serve

# Start with 4 workers and a custom dashboard address, 8082 is the port of the web GUI
aveloxis serve --workers 4 --monitor 127.0.0.1:5556

# Start using the API keys of Augur
aveloxis serve --workers 4 --augur-keys
```

---

## `aveloxis web`

Starts the web GUI for OAuth-based group management. Users log in via GitHub or GitLab, create groups, and add repositories or entire organizations for collection.

```bash
aveloxis web
```

### Configuration

The `web` command has no CLI flags. All settings come from the `web` section of `aveloxis.json`:

| Config field | Type | Default | Description |
|---|---|---|---|
| `web.addr` | string | `":8082"` | Listen address for the web server. |
| `web.base_url` | string | `"http://localhost:8082"` | External URL used to construct OAuth callback URLs. |
| `web.dev_mode` | bool | `false` | Local HTTP development: cookies without `Secure`, loopback confirmation links. Never in production. |
| `web.api_internal_url` | string | `"http://127.0.0.1:8383"` | Where `web` proxies `/api/*`; must follow `api.addr`. |
| `web.spa_url` | string | `""` | The origin of a separate front end whose `?next=` the login flow may honor; empty otherwise. |
| `web.auto_approve_add_limit` | int | `0` | Ordinary users' repository batches up to this size are approved automatically; `0` means every addition waits for an admin; organizations always do. |
| `web.github_client_id` | string | `""` | GitHub OAuth app client ID. |
| `web.github_client_secret` | string | `""` | GitHub OAuth app client secret. |
| `web.gitlab_client_id` | string | `""` | GitLab OAuth app client ID (Application ID). |
| `web.gitlab_client_secret` | string | `""` | GitLab OAuth app client secret. |
| `web.gitlab_base_url` | string | `"https://gitlab.com"` | GitLab instance URL for self-hosted instances. |

### OAuth app setup

- **GitHub**: Create an OAuth app at [https://github.com/settings/developers](https://github.com/settings/developers). Set the callback URL to `{web.base_url}/auth/github/callback`.
- **GitLab**: Create an OAuth app at [https://gitlab.com/-/profile/applications](https://gitlab.com/-/profile/applications). Set the redirect URI to `{web.base_url}/auth/gitlab/callback`. Check the `read_user` scope.

### Behavior

- Serves the web GUI on the configured listen address.
- Users authenticate via OAuth, then create groups and add repos or orgs through the browser.
- Breadcrumb navigation shows `Home / {Group Name}` for easy navigation.
- Group detail pages display repos 25 per page with pagination controls. A case-insensitive search box filters by repo name, owner, or URL.
- Repos added through the web GUI are inserted into the same collection queue used by `aveloxis add-repo`.
- When a user adds a GitHub org or GitLab group, a `user_org_requests` row is created. A background task scans tracked orgs every 4 hours to discover and queue new repos.
- Sessions are rows of `aveloxis_ops.user_session_tokens` (hashed; 24-hour expiry, since 0.29.102). Restarting the process signs nobody out.
- Runs as a separate process from `aveloxis serve`. Both share the database.

### Examples

```bash
# Start the web GUI, uses settings from aveloxis.json
aveloxis web

# Then open http://localhost:8082 in your browser
```

See the [Web GUI guide](web-gui.md) for detailed setup instructions.

---

## `aveloxis api`

Starts the REST API server on `127.0.0.1:8383` unless configured
otherwise. Serves repo statistics, weekly time series, dependency
licenses, scancode results, SBOM downloads, repo search, and the
Augur-compatible metric endpoints. The web GUI's charts and the
comparison page load their data from this process.

```bash
# 127.0.0.1:8383, or api.addr from the config
aveloxis api
# override for this invocation
aveloxis api --addr 0.0.0.0:9383
```

| Flag | Type | Default | Description |
|---|---|---|---|
| `--addr` | string | *(from config)* | Listen address for the API server. Overrides `api.addr`; when neither is set the default is `127.0.0.1:8383`. |

The listen address is normally set with `api.addr` in `aveloxis.json`
(v0.28.19), because `aveloxis start api` spawns the process with only
`--config` — a flag-only setting could not reach a backgrounded API,
and two instances on one host collided on 8383. The default is
loopback on purpose; see
[Reaching the API from another host](../getting-started/configuration.md#reaching-the-api-from-another-host)
before binding a routable address, and remember that
`web.api_internal_url` has to follow the API when it moves.

Run alongside `aveloxis serve` and `aveloxis web` — `aveloxis start all`
starts all three. See the [REST API guide](api.md) for the endpoint
reference.

---

## `aveloxis scancode-worker`

Runs ONLY the ScancodeWorker pool against the configured database (v0.27.6)
— the dedicated-scancode-host deployment, following the `aveloxis api`
single-purpose-process precedent. Scancode is the one subsystem whose
resource profile (multi-GB shallow clones, CPU-pinned Python subprocesses,
24-hour worst-case wall clocks) is nothing like the API-bound main pipeline;
moving it to an adjacent machine isolates its disk/CPU blast radius while
the shared tables (`FOR UPDATE SKIP LOCKED` claims + the
`scancode_locked_host` column) provide all the coordination needed.

```bash
aveloxis scancode-worker -c /etc/aveloxis/aveloxis.json
```

- **The primary server opts out** by setting `"scancode_workers": 0`
  (an EXPLICIT 0 — an absent key keeps the default of 2) in its own
  `aveloxis.json`.
- **No API keys required** — scancode clones anonymously; this command
  starts without any `worker_oauth` rows (unlike `aveloxis serve`).
- **Does NOT run schema migrations** (the v0.21.5 contract: only `serve`
  and `migrate` do). It checks the schema version at startup and logs an
  ERROR pointing at `aveloxis migrate` when the DB is behind.
- Writes its PID to `~/.aveloxis/aveloxis-scancode-worker.pid`, and is
  managed like the other components: `aveloxis start scancode-worker` /
  `aveloxis stop scancode-worker` (v0.29.4). It is never part of `all`
  (a primary that still runs its in-serve pool would double up).
- All `collection.scancode_*` knobs apply (workers, cadence, clone dir,
  adaptive timeouts, ignore globs, timeout-cap strikes).
- **Do not run `aveloxis serve` on the dedicated host.** `serve` is the
  full scheduler — it migrates and collects — whatever knobs the config
  carries. Since v0.29.4 the incident's shape (a binary AHEAD of the
  schema stamp) is refused twice: the `start serve` deploy gate refuses
  when the stamp is behind the binary (no migration of that binary has
  completed here — the ladder's step 2: the release checklist's migrate,
  `aveloxis migrate --skip-views` on the standard ladder),
  and serve's own startup migration refuses to run a full pass while
  another `aveloxis-serve` is connected. Since 2026-09-11 a
  **same-version** `start serve` is refused too: serve will not start a
  second full scheduler against a database that already has one, because
  the two compete for the same queue and API keys. If you genuinely want
  two, say so explicitly with `aveloxis serve --allow-second-serve`.
  `stop` scopes its backend check to this host.

Full recipe — Postgres remote access, minimal config template, systemd
unit, libmagic version-lock — in the
[dedicated scancode host guide](dedicated-scancode-host.md).

---

## `aveloxis test-mail`

Sends a test email through the configured Gmail SMTP settings (v0.20.14).
Validates the `mail` block of `aveloxis.json` first (fail-fast on syntactic
mistakes like a bare domain in `gmail_user` or a non-App-Password), then
actually exercises the credentials.

```bash
aveloxis test-mail you@example.org
```

Use at deploy time so the first user signup isn't the first SMTP attempt.

---

## `aveloxis signup-escrow`

The sign-up address escrow (v0.29.89). New accounts' network addresses are
kept only sealed to the operator's offline public key
(`web.signup_escrow_recipient`), for one year, so that one can be opened if a
legal requirement demands it; the server can seal but never open them. The
whole procedure, with the reasons for each step, is in
[Sign-up address escrow](signup-escrow.md).

### `aveloxis signup-escrow keygen`

Run on the offline machine. Writes the private key to the file named by
`--out` (mode 600; refuses to overwrite) and prints the public key line for
`aveloxis.json`. Needs no database.

### `aveloxis signup-escrow export`

Run on the server. Writes one account's sealed records (`--user` id or
`--login`) to the file named by `--out`. Needs no key; the envelopes stay
sealed. Prints an audit line to standard error (the account id, the number of
records and the file); keep it with the request record.

### `aveloxis signup-escrow open`

Run on the offline machine. Decrypts an export file with the private key
(`--identity`) and prints each record's id, user id, login, sign-up time
(UTC) and address. Needs no database and no network.

## `aveloxis collect`

One-shot collection of specific repos without the scheduler. Runs the same staged pipeline as `serve`, outside the queue. Best for testing or collecting a small number of repos.

Like every command but `serve` and `migrate`, it does not migrate: on a database whose schema stamp is behind the binary, a run that writes refuses before loading keys, with a message naming the deploy steps (0.29.140).

```text
aveloxis collect [flags] <url> [<url> ...]
```

### Flags

| Flag | Type | Default | Description |
|---|---|---|---|
| `--full` | boolean | `false` | Full historical collection. Ignores the stored `last_collected` of the repository and fetches all data from the beginning. |
| `--augur-keys` | boolean | `false` | Also load API keys from Augur's `augur_operations.worker_oauth` table. |
| `--analysis` | boolean | `false` | After each repository's collection (whether or not every part of it succeeded, as for a job of `serve`), also run the analysis-side phases the scheduler runs for every job, in its order: dependency analysis, SBOM generation, vulnerability scan. See below. |

### Exit code

`collect` works through every URL it is given and then exits with status **3** if any of them failed (since 0.29.336; before, it exited 0 for these). A target failed when it could not be stored, when its collection returned an error, or when its collection recorded errors (a listing that stopped part-way, a pull request batch that failed, and so on). The error it prints names each failed URL with its reason. Status **1** means `collect` could not run at all: no API keys, an unreachable database, a schema behind the binary, an invalid configuration. Rows that were collected and could not be written are logged and are not a failure, as for a scheduler job.

### What `collect` runs, and `--analysis`

Without `--analysis`, `collect` runs the forge (API) collection, the facade (bare clone and `git log`) and commit resolution. It does not run dependency analysis, SBOM generation, the vulnerability scan or OpenSSF Scorecard, so the tables those phases fill are not written.

With `--analysis`, each repository collected also gets, in the scheduler's order:

1. **dependency analysis** (dependencies, libyear, lockfile packages, scc), on a temporary full clone made from the bare clone under `aveloxis-analysis` in the system temp dir and removed when the analysis ends;
2. **SBOM generation** (CycloneDX and SPDX);
3. the **vulnerability scan**.

The phases use the same settings as `serve` (`collection.vuln_scan_transitive`, `collection.dev_build_deps`, `collection.github_actions_deps`, `collection.own_package_names_compare`, the GitHub key pool for the lookups GitHub hosts); both build them through one constructor, and `collect` logs the effective values once at start. `own_package_names_compare` (0.30.5, a measurement that only logs: see [the analysis page](../architecture/analysis.md#declared-package-names-compared-with-the-distribution-worker-0305)) is on that line only when it is `true`. A phase that fails is logged and does not stop the ones after it. A repository with no bare clone (the facade could not fetch it) is not analysed; that is recorded in its coverage record, and SBOMs and the scan still run, as in a scheduler job.

- **Network.** These phases contact the package registries (libyear) and OSV.dev (the scan) from the host `collect` runs on.
- **Scorecard is not run.** OpenSSF Scorecard is a remote run with its own concurrency limits, which only `serve` applies (see also `aveloxis run-scorecard`).

### Examples

```bash
# Incremental collection, only new data since last run
aveloxis collect https://github.com/chaoss/augur

# Full collection, then dependency analysis, SBOMs and the vulnerability scan
aveloxis collect --full --analysis https://github.com/chaoss/augur

# Full historical collection
aveloxis collect --full https://github.com/chaoss/augur

# Multiple repos, mixed platforms
aveloxis collect \
  https://github.com/torvalds/linux \
  https://gitlab.com/fdroid/fdroidclient
```

---

## `aveloxis add-repo`

Adds repositories to the collection queue. Platform is auto-detected from the URL.

```text
aveloxis add-repo [flags] <url> [<url> ...]
```

### Flags

| Flag | Type | Default | Description |
|---|---|---|---|
| `--priority` | integer | `100` | Queue priority. Lower numbers are collected first. |
| `--from-augur` | boolean | `false` | Import all repos from `augur_data.repo`. Each URL is verified via HTTP HEAD -- dead repos are skipped. |

### URL formats

```bash
# Single GitHub repo
aveloxis add-repo https://github.com/chaoss/augur

# Single GitLab repo, including nested subgroups
aveloxis add-repo https://gitlab.com/group/subgroup/project

# GitHub organization: registered as an org group, and serve lists its
# repositories on its next org refresh, collection.org_refresh_hours
aveloxis add-repo https://github.com/chaoss

# Multiple repos at once
aveloxis add-repo \
  https://github.com/torvalds/linux \
  https://github.com/curl/curl

# High priority
aveloxis add-repo --priority 10 https://github.com/kubernetes/kubernetes

# Import from Augur
aveloxis add-repo --from-augur
```

### Platform detection

- URLs on `github.com` are treated as GitHub
- A URL under the configured GitLab instance's web URL (`gitlab.base_url` without its `/api/v4`, an install under a sub-path included; `https://gitlab.com` by default) is treated as GitLab, whatever its host name says; the `gitlab_hosts` key of releases before 0.29.100 was never read and is reported as ignored at start
- A GitLab URL on any **other** host (one whose host name contains `gitlab`, such as `gitlab.example.org` while the configured instance is gitlab.com, or `gitlab.com` while the configured instance is self-hosted) is stored as a **generic git** repository and collected git-only, with a warning in the log. Its users are numbered by another GitLab server, and their numbers must not be read as the configured server's. Host names are compared without letter case, a leading `www.`, a trailing dot (`gitlab.example.org.`) or the scheme's default port (443 for `https`, 80 for `http`); another port is another server, the scheme itself is not compared, and a URL must also be under the instance's path prefix when it is installed under one. This is the same rule on every add path (`add-repo`, `add-repo --from-augur`, `import-foundations`, the web GUI and the REST API, and org scans) and at collection: a repository an earlier release stored as GitLab on such a host runs its git-only phases, and its job records why in `last_error` (see [collection pipeline](collection-pipeline.md#a-gitlab-repository-off-the-configured-instance)). An organization scan stores each project under the `web_url` GitLab reports, so `gitlab.base_url` must be on the host GitLab gives as its external URL, or the scanned projects are stored as generic git. Collecting from more than one GitLab server arrives in a later release, with `gitlab.instances`

---

## `aveloxis add-key`

Stores API keys in the database for use during collection.

```text
aveloxis add-key [flags] [<token>]
```

### Flags

| Flag | Type | Default | Description |
|---|---|---|---|
| `--platform` | string | (required unless `--from-augur`) | Platform for the key: `github` or `gitlab`. |
| `--from-augur` | boolean | `false` | Bulk import all keys from `augur_operations.worker_oauth`. Duplicates are skipped. |

### Examples

```bash
# Store a GitHub token
aveloxis add-key ghp_your_github_token --platform github

# Store a GitLab token
aveloxis add-key glpat-your_gitlab_token --platform gitlab

# Bulk import from Augur
aveloxis add-key --from-augur
```

---

## `aveloxis prioritize`

Pushes a repository to the front of the collection queue.

```text
aveloxis prioritize <url>
```

Sets the repo's priority to 0 and due time to now. The scheduler will collect it next. The repository must already be tracked: a URL Aveloxis does not know (a typo, or a repository never added) is refused with a message to add it first with `aveloxis add-repo`, and nothing is created (since 0.29.93).

A repository whose queue row a worker holds (status `collecting`) is left exactly as it is: nothing is restarted and its priority is not changed, because the priority and the due time are set again when that collection ends. Prioritize it again after the collection has finished. The command prints `boost failed. repository already collecting data` and exits 0, and the monitor and API endpoints answer `409` with `repository already collecting data` (since 0.29.335; before, the row was set back to `queued` with no lock, and a second worker could start on the same repository while the first was still writing). A row held by a worker that has died is released by the scheduler's stale-lock recovery (an hour after its last heartbeat, checked every five minutes, and at a restart), not by `prioritize`; the troubleshooting guide's stuck-lock steps cover a faster manual release.

```bash
aveloxis prioritize https://github.com/chaoss/augur
```

Also available via the REST API:

```bash
curl -X POST http://localhost:5555/api/prioritize/42
```

Where `42` is the repo's `repo_id`.

---

## `aveloxis recollect`

Flags one or more repositories for a **full** (`since=zero`) re-collection on their next scheduler cycle.

```text
aveloxis recollect <url>...
```

Sets the `force_full_collect` flag on each named repo's `aveloxis_ops.collection_queue` row. Each repository must already be tracked; an unknown URL is reported and skipped, nothing is created, and the command exits with an error (since 0.29.93). When the scheduler dequeues a flagged repo, `determineSince()` returns zero time, triggering a full re-collection regardless of `last_collected`. The flag clears itself on the next successful completion.

```bash
aveloxis recollect https://github.com/chaoss/augur
# multiple
aveloxis recollect https://github.com/a/b https://github.com/c/d
```

Use this command:

- After a bugfix or schema change that invalidates previously-collected data for a specific repo.
- To manually force a refresh when you suspect the incremental-since window missed something.
- In combination with `aveloxis prioritize <url>` to start the full re-collection immediately rather than at the repo's normal due time.

### Automatic triggering (v0.18.24+)

The scheduler also sets this flag **automatically** in three cases, each of which leaves data that the next ordinary cycle would not fetch:

- A **full** collection (a first collection, or one already flagged) that ends with a GraphQL pull request batch error. The flag keeps the next cycle full even if `collection.force_full` is turned off in between.
- **Gap fill** that ends with a GraphQL pull request batch error. Gap fill fetches pull requests by number from outside the cycle's window.
- A GitLab repository on a host that is not the configured GitLab instance: no API collection ran at all.

An **incremental** collection that ends with a pull request batch error does not set the flag (since 0.29.339). The job fails, so `last_collected` does not advance, and the next cycle lists the same window and fetches those pull requests and their children again. Before 0.29.339 one failed batch made the next cycle walk the repository's whole history.

The flag clears on the next successful collection, so a flagged repository whose jobs keep failing collects in full each cycle until one succeeds. Operators see a `force_full_recollect set` WARN log line when auto-flagging fires.

See the [troubleshooting guide](troubleshooting.md#graphql-pr-batch-errors-on-large-repos) for details on the error classes that trigger auto-flagging.

---

## `aveloxis migrate`

Creates or updates the database schema. Without `--skip-views` it also drops
and re-creates every materialized view from its definition, which is the only
command that applies a changed view definition; with `--skip-views` the views
are left as they are.

```bash
aveloxis migrate
```

Creates 187 tables across three PostgreSQL schemas, plus 20 8Knot materialized views when `collection.materialized_views` is enabled (the default) and, always, the three supply-chain views:

- **`aveloxis_data`** (121 tables + 23 materialized views) -- all collected data
- **`aveloxis_ops`** (62 tables) -- operational state
- **`aveloxis_scan`** (4 tables) -- scancode per-file license/copyright results

Also performs a data cleanup pass that nullifies garbage timestamps (year < 1970) across all tables, preventing BC-era dates from poisoning queries.

Safe to run repeatedly. All DDL uses `CREATE ... IF NOT EXISTS` and inserts use `ON CONFLICT DO NOTHING`. Does not touch Augur schemas if sharing a database.

**Stopping a running migrate (0.30.4).** Press Ctrl-C once, or send SIGTERM once. The migrate prints one line to the terminal, cancels the statement that is running on the database server, logs one WARN (`schema migration stopped before it finished`) and exits with status 1. The schema stamp is left as it was. Run the migrate again to finish: every step is safe to repeat. A second Ctrl-C ends the process at once and can leave the statement running on the server (see the orphaned-backend entry in [Troubleshooting](troubleshooting.md)). A signal that arrives after the schema is stamped finds nothing to stop: the terminal line is still printed, no WARN follows and the exit status is 0.

What a stop leaves: a schema statement is rolled back. A `CREATE INDEX CONCURRENTLY` leaves an index marked INVALID, which the next migrate drops and builds again. A one-shot data step is not recorded as done and runs again. The 8Knot materialized views are rebuilt in one transaction: a stop leaves them as they were before the migrate, and the next plain migrate starts the rebuild over. Each supply-chain view is rebuilt in its own transaction. A stop while waiting for another migration ends the wait at once; nothing has run, and the error is `acquire advisory lock: context canceled`.

The migrate usually returns in under a second. The cancel goes to the server on a separate connection; when the server is slow to take it, the migrate waits up to 15 seconds for it. When the server has stopped answering altogether, the migrate's last step (releasing its migration lock) waits until the connection fails; a second Ctrl-C ends the process.

Upgrading an existing deployment across many releases? `migrate` covers every schema change and one-shot SQL backfill, but a separate set of operator-run heal commands (API-calling or long-running repairs) is deliberately not a migration — see [Upgrading](../getting-started/upgrading.md) for the ordered list with the release that introduced each.

### The completed-backfill ledger (v0.28.4)

Expensive **one-shot data steps** — keyset backfills, history rotations, dedups, the timestamp cleanup — record their completion in `aveloxis_ops.migration_ledger` and are skipped on every later migrate. Before the ledger, every version bump re-walked all of them as no-ops (~1.5–2.5 hours on a fleet-scale database). DDL steps (tables, columns, indexes, views) are deliberately **not** ledgered: an explicit `aveloxis migrate` still heals hand-dropped objects on every run.

A step is recorded only after it completes with zero errors — a failed step re-runs on the next migrate automatically. To force a specific step to re-run (for example after hand-repairing data it targets), delete its ledger row and migrate again:

```sql
-- See what has been recorded:
SELECT step_label, completed_at, tool_version FROM aveloxis_ops.migration_ledger ORDER BY completed_at;

-- Replay one step:
DELETE FROM aveloxis_ops.migration_ledger WHERE step_label = 'v0.27.104 backfill pull_requests.meta_head_id/meta_base_id';
```

then run `aveloxis migrate --skip-views`. Every ledgered step is idempotent, so replays are always safe.

---

## `aveloxis backfill-identities`

One-off repair for missing identity attribution (v0.26.5). A 2026-07-09
audit found `cntrb_id` 0% populated on `issue_assignees`,
`pull_request_assignees`, `pull_request_reviewers`, and
`pull_request_meta`, and `issues.closed_by_id` at 0.015% — while the
raw identity material (platform user ids) was stored at ~100%.

Since 0.29.337 the first phase also covers GitLab's merge request approvals
(`pull_request_approvals`). An approval is attributed as it is written: by the
contributor the collection resolved, else by the forge identity of the
approver's numeric user id on the repository's platform
(`contributor_identities`), else by the contributor the row already had for
that approver. This command fills an approval whose identity
arrived only afterwards.

```bash
# candidate counts, no writes
aveloxis backfill-identities --dry-run
# all phases
aveloxis backfill-identities
# assignment joins + pr_meta owners + pr_repo owners, SQL only
aveloxis backfill-identities --phase 1
# closed_by from issue events, SQL only
aveloxis backfill-identities --phase 2
# closed_by GraphQL timeline sweep, needs API keys
aveloxis backfill-identities --phase 3
```

Flags: `--dry-run`, `--batch-size` (primary-key window width per UPDATE batch, default
100000; on fleet-scale tables use 1000000), `--limit` (cap per phase, 0 = unbounded), `--phase`
(`all|1|2|3`), `--sweep-batch` (issues per GraphQL query in phase 3,
default 100).

Phases 1–2 are pure SQL derivation (no API calls; measured production
coverage 99.87–99.98% for assignments). Since v0.27.104, phase 1 also
runs the `pull_request_repo.pr_cntrb_id` owner pass — keyset windows
over `pr_repo_id` on a table that is ~41.2M rows on the production
fleet, so expect phase 1's wall time to be dominated by it on large
installations (use `--batch-size 1000000` there). Like the other
phases it is resumable and idempotent: interrupted runs re-walk
windows cheaply because filled rows (`pr_cntrb_id IS NOT NULL`) drop
out of the candidate set. Owner logins that match zero contributors
(deleted forks) or MORE THAN ONE active contributor (ambiguous —
v0.27.123) stay NULL; no fabricated attributions. Both owner passes
are GitHub-only — GitLab rows heal forward via ID-qualified owner
refs on re-collection. Phase 3 fetches closers the
history-capped events feed cannot reach, via per-issue
`timelineItems(itemTypes:[CLOSED_EVENT])` batched ~100 issues per
GraphQL query (~3 points each). Run phase 2 after the v0.26.3
event-healing cohort completes for best coverage; all phases are
idempotent and resumable. Rows whose identity genuinely isn't
derivable stay NULL — no data is fabricated.

## `aveloxis dedup-repos`

Merges case-variant duplicate repositories (v0.25.32). GitHub and GitLab
treat owner/repo URLs case-insensitively, so
`github.com/azure/azure-sdk-tools` and `github.com/Azure/azure-sdk-tools`
are the **same repository** — but fleets that predate v0.25.32 could
accumulate both as separate rows, each collected in full (doubled API
budget, storage, and double-counted analytics).

Like every command but `serve` and `migrate`, it does not migrate: on a database whose schema stamp is behind the binary, a run that writes refuses before reading anything, with a message naming the deploy steps; `--dry-run` still previews (0.29.140).

```bash
# show the plan, the first 20 pairs
aveloxis dedup-repos --dry-run
# canary batch
aveloxis dedup-repos --limit 50
# full run — re-run until it reports 0 pairs
aveloxis dedup-repos
```

### Flags

| Flag | Default | Purpose |
|---|---|---|
| `--dry-run` | false | Print the merge plan without writing. Shows winner/loser URLs + repo_ids, per-side last-collected dates, and whether either side is mid-collection. |
| `--batch-size` | 50 | Pairs merged per batch. Each pair is one heavy transaction (repoints + child-data deletes). |
| `--limit` | 0 | Cap total pairs merged this run (0 = no cap). |

### What each merge does

Per pair, winner = the **oldest** `repo_id`, in one transaction:

1. Repoints `user_repos` to the winner — every user group that
   referenced either variant keeps the repo and immediately sees the
   winner's collected data.
2. Repoints shared-copy rows (`messages`, `email_message`,
   `commit_comment_ref`, `foundation_membership`) — these tables are
   globally unique, so the pair shares one copy. (`contributor_repo` is
   deliberately untouched: it is the breadth worker's observational
   record of contributors' GitHub-wide activity, keyed by the numeric
   `gh_repo_id`, not a catalog reference.)
3. Deletes the loser's duplicated child data (issues, PRs, commits,
   releases, dependency scans, ...) leaves-first, then the loser row
   itself. Nothing is lost: both sides collected the same repository.
4. Enqueues the winner if it has never been collected.

Pairs with either side `status='collecting'` are **left out of each
batch's window** so they cannot stall the run (a mid-collection pair at
the head of the alphabetical order used to occupy a slot every round);
the end-of-run summary reports how many groups remain — re-run once
those jobs finish. The command is idempotent; merged pairs drop out of
the candidate set.

### Precondition

The merge refuses to start until the v0.28.18 migrate has built the
`email_message` FK indexes (`idx_email_message_repo_id` /
`idx_email_message_signaled_repo_id`) — without them every pair would
sequential-scan that table on the repoints and again at commit. Run the
pending deploy steps first (`aveloxis deploy-checklist --pending` prints
them and names the migrate); the refusal names the
missing index. The precondition checks the indexes, not the schema stamp,
so a fleet that built them in an earlier release passes it on a binary
that is not yet deployed: keeping that order is up to you.

### After the run

Once the pending deploy steps are done (so the views already carry the
release's definitions):

```bash
# builds uq_repos_repo_git_ci — the permanent DB-level backstop,
# skipped with a WARN while duplicates remain
aveloxis migrate --skip-views
# matviews stop double-counting immediately
aveloxis refresh-views
```

Generic-git repos (platform 3) are never touched: unknown hosts may
legitimately be case-sensitive, so their URLs stay byte-exact.

---

## `aveloxis migrate-cntrb-ids`

One-shot opt-in data migration (v0.22.2): rewrites contributors whose
`cntrb_id` is a legacy random UUID to the deterministic
`PlatformUUID(platform_id, platform_user_id)` form, cascading through all
child tables via the v0.22.1 `ON UPDATE CASCADE` FKs.

```bash
# show the plan
aveloxis migrate-cntrb-ids --dry-run
# execute, in batched transactions
aveloxis migrate-cntrb-ids
# incremental run
aveloxis migrate-cntrb-ids --limit 10000
```

| Flag | Default | Description |
|---|---|---|
| `--dry-run` | `false` | Show the plan and a sample without writing. |
| `--batch-size` | `5000` | Rows per transaction (use 500 on fleet-scale DBs). |
| `--limit` | `0` | Cap rows migrated this run (0 = no cap). |
| `--skip-precheck` | `false` | DANGEROUS: skip the ON UPDATE CASCADE precheck. |

Run `aveloxis refresh-views` afterwards. Collision pairs are left for
`merge-cntrb-collisions`.

**Do not run this to make more contributors keep observed addresses and
replaced logins** (0.29.284 keeps them only for the row at a forge user's
deterministic id). The command moves a row to the deterministic id of an
identity row that points at it and does not test how that identity was
linked. A row that a login match linked to another person's forge account
is moved onto that account's id, and from then on that person's addresses
and replaced logins are kept for the row. With several identity rows on one
contributor the target is whichever the query meets first. See
[R5](../architecture/contributor-resolution.md#r5-email-aliasing).

---

## `aveloxis merge-cntrb-collisions`

Soft-merges the rename-collision pairs `migrate-cntrb-ids` skips (v0.22.3):
same platform user under two rows. Moves the pair's identity row to the
winner, merges non-empty fields, inserts an alias, marks the loser
`cntrb_deleted = 1` (row stays in place — no FK rewrites).

A pair whose loser is (also) another account's row (another user number
in its mirror, its identity rows or its derived id: a GitLab account's own
row, or a second GitHub account an earlier release attached) is never
merged: merging it would put that account on the winner's row, or
soft-delete that account's own row. Such pairs are left out of the sample
and counted in the plan line (on a dry run too) and in the final line
(`left_loser_carries_another_account`).

The winner is the row at the account's derived id, by the same rule the
address search's link uses ([which row wins a
merge](../architecture/contributor-resolution.md#which-row-wins-a-merge)).
Each pair is merged in its own transaction, which locks the two rows first
and checks the pair again: a pair that changed since it was sampled (one
row soft-deleted, the identity row no longer on the loser, or the loser
now carrying another account) is skipped,
counted in the batch line (`batch_skipped_changed_since_sampled`) and in the
final line. A batch that merges nothing ends the run: a WARN names the
first 20 pairs it skipped and counts them all, the final line counts them
too (`left_skipped_by_the_last_batch`), and a later run takes them again. A
deadlock with a collection writer is retried.

```bash
aveloxis merge-cntrb-collisions --dry-run
aveloxis merge-cntrb-collisions
```

| Flag | Default | Description |
|---|---|---|
| `--dry-run` | `false` | Show the merge plan without writing. |
| `--batch-size` | `500` | Pairs merged per batch (one transaction each). |
| `--limit` | `0` | Cap total pairs merged this run. |

---

## `aveloxis heal-collection-gaps`

```bash
# list candidates + gap sizes
aveloxis heal-collection-gaps --dry-run
# heal one repo
aveloxis heal-collection-gaps --repo-id 49290
# the fleet pass
aveloxis heal-collection-gaps --workers 4
```

The isolated healer (v0.27.140) for issues/PRs lost to the
pre-v0.27.139 incremental blind-window bug. Finds repos whose metadata
issue/PR counts exceed the stored counts and runs a threshold-0 gap
fill on each: list every issue/PR number from the API, diff against
the database, fetch ONLY the missing items (with children and
comments), stage, process.

Targeted by construction — only count-gap candidates are visited
(~5% of a typical fleet), never a 100% rescan. A healed repository keeps
its place in the recollection cycle (v0.29.68: the heal's release leaves
`due_at` alone; before, every healed repository became due at once), and a
`serve` started while a heal runs leaves the heal's parked repositories to
it (its heartbeat keeps them fresh; only a heal whose heartbeat stopped for
longer than the stale-lock window is reclaimed). The candidate query is
the resume state: healed repos drop out, so the workflow is re-running
until "0 candidates". Safe beside a running serve: each repo is
drain-locked for the duration of its heal, and repos mid-collection
are skipped (a rerun catches them). Neither the lock nor the heal
touches `last_collected`. While a repo is locked the monitors count it
under **Parked (drain / heal)**. Ctrl-C (or SIGTERM) stops the run
cleanly, releases every repo it still holds, and exits nonzero
(v0.29.65). The log line names the `after_repo_id` of the interrupted
page's start, so `--after-repo-id` revisits that page; a plain rerun
works too.

Flags: `--dry-run` (list the candidates and their gap sizes, healing
nothing; with `--repo-id`, print that repo and whether a real run could
lock it — before v0.29.65 that combination actually healed the repo),
`--limit N`, `--workers N` (default 4),
`--repo-id N`, `--after-repo-id N` (keyset resume), `--all` (sweep
every collected repo — the completeness mode for repos whose
stored-but-deleted rows numerically hide the gap; not recommended for
routine use). Exits nonzero when any repo's heal failed, and with
`--repo-id` also when the repo could not be locked: the message says
whether it is being collected, is parked by a staging drain or another
heal run, has no queue row (gone or dequeued, so nothing will heal it),
became queued again in the meantime (rerun now), or whether its queue
status could not be read.

Sizing, measured on a ~140K-repo fleet (2026-08-23): 6,809 candidates /
279,100 items took ~65 hours at `--workers 4` (the largest single repo
filled 24,845 items); reruns then converged in minutes. Expect a small
residual candidate set that heals with `filled=0` on every rerun — repos
whose forge metadata count exceeds what the forge's own listing returns
(transferred or hidden items); that is the floor, not unfinished work.

Run it on a binary at v0.27.139 or later — earlier binaries re-open
the blind window on the next routine cycle. Typical ordering after an
upgrade across the v0.27.13x train: `aveloxis migrate` first, then
this command, then `aveloxis refresh-views` once the heal settles.

## `aveloxis refresh-views`

Manually refreshes the materialized views this database has — both sets, or one.

```bash
# both sets, the same as --set all
aveloxis refresh-views
# the 20 views in matviews.sql, for 8Knot and analytics
aveloxis refresh-views --set 8knot
# the three supply-chain views, in seconds
aveloxis refresh-views --set supply-chain
# + the dm_repo and dm_repo_group aggregate tables
aveloxis refresh-views --aggregates
```

Uses `REFRESH MATERIALIZED VIEW CONCURRENTLY` where unique indexes exist, so reads are not blocked during the refresh. A set the database does not have is reported and skipped. `aveloxis serve` refreshes the 8Knot set weekly (default Saturday; `collection.matview_rebuild_day`, which can also disable it) and the three supply-chain views every `collection.supply_chain_refresh_hours` (default 24; `0` disables the schedule). A refresh keeps each view's definition: a release that changes an 8Knot view needs a plain `aveloxis migrate`, which re-creates that set; every migrate re-creates the three supply-chain views.

`--aggregates` (v0.28.18) additionally runs the `dm_` aggregate pass after the views — the same per-repo loop the weekly rebuild runs unless `collection.matview_rebuild_skip_dm_aggregates` is set. It is off by default because that pass runs for hours to days at fleet scale; with the skip knob on, this flag is the only way the `dm_` tables update. The pass holds a database advisory lock for its whole duration — if the weekly scheduler rebuild (or another `--aggregates` run) is already in it, the command exits nonzero with `another dm_ aggregate rebuild is already running` instead of interleaving two DELETE+INSERT passes over tables that have no unique key.

Both halves keep going past a failing view or repo but **exit nonzero** when any failed (v0.28.18): the error names the first ten failures with the full count, the rest of the pass's work stands, and a view failure does not skip the aggregate pass. Scripts wrapping the command will see exits they never saw before — that is the point; re-run after fixing the named view or repo.

---

## `aveloxis sbom`

Generates a CycloneDX or SPDX Software Bill of Materials from the
dependency data collected for a repository.

```bash
aveloxis sbom 42 --format cyclonedx -o sbom.json
```

| Flag | Default | Description |
|---|---|---|
| `--format` | `cyclonedx` | Output format: `cyclonedx` or `spdx`. |
| `--output`, `-o` | stdout | Write to a file instead of stdout. |
| `--store` | `false` | Also store the SBOM in `repo_sbom_scans`. |

The repo must have been collected with dependency analysis (automatic
under `aveloxis serve`). SBOMs are also downloadable from the web GUI and
the REST API.

---

## `aveloxis install-tools`

Installs optional analysis tools.

```bash
aveloxis install-tools
```

Installs three external analysis tools: [scc](https://github.com/boyter/scc) (per-file code complexity; requires Go), [scorecard](https://github.com/ossf/scorecard) (OpenSSF security posture; release tarball), and [scancode](https://github.com/nexB/scancode-toolkit) (per-file license/copyright scanning; requires **Python 3.10+** and pipx — also injects the `typecode-libmagic` plugin, and since 0.29.230 holds one of scancode's dependencies below the version it cannot start with: `pipx inject --force scancode-toolkit-mini 'pluggy<1.7'`). If the Python prerequisite is missing, scancode installation fails and per-file license scanning never runs; see `aveloxis upgrade-tools` for updating installed tools.

If `scc` is not installed, the code complexity phase is silently skipped during collection.

Exits non-zero if any tool fails to install or installs off PATH (the same `LookPath` serve's phases use), so `aveloxis install-tools && aveloxis start all` stops before a start without the tool (v0.29.68). Since 0.29.234 it also runs `scancode --version` on a scancode it finds installed or has just installed, and exits non-zero with the repair commands while scancode does not start. If scancode installs but its `pluggy<1.7` bound cannot be applied, the run fails with the retry command; retry with that command or with `aveloxis upgrade-tools` (a second `install-tools` does not retry the bound, it reports whether scancode starts). Both `install-tools` and `upgrade-tools` are non-interactive: each tool runs in its own process group with pip and git prompts disabled (`PIP_NO_INPUT`, `GIT_TERMINAL_PROMPT=0`; a Homebrew formula install never prompts), so credentials must come from configuration or a keyring and a pip or git credential prompt fails at once (any other prompt, such as an ssh host-key or passphrase question when git fetches over ssh, is not answered and ends at the bound); each tool is bounded by the same limit as the monthly update check, and Ctrl-C kills the tool in flight and ends the walk. `upgrade-tools` and the monthly update check count a scorecard upgrade as failed when an older scorecard earlier on PATH would still be the one serve runs, and name both paths (v0.29.69); since 0.29.144 the same holds for scc, whose upgrade also fails when the installed scc does not report the pinned version.

---

## `aveloxis upgrade-tools`

Upgrades the external analysis tools in place (v0.23.6). Unlike
`install-tools` (which short-circuits when a tool exists), this re-runs
the install path to pull updates: `go install` of the one pinned scc
version Aveloxis validates (since 0.29.144; see the analysis architecture
page), a fresh
release tarball for scorecard, and `pipx upgrade` for scancode (preserving
venv customizations) plus a `typecode-libmagic` re-injection and, since
0.29.230, the same `pluggy<1.7` bound `install-tools` applies. Since
0.29.234 a bound that could not be applied is a failed upgrade, with the
retry command in the message.

```bash
aveloxis upgrade-tools
```

Exits non-zero if any tool fails to upgrade, so it can run from a
maintenance cron. Beside a running serve, an scc scan the upgrade
overlaps records its rows as `scc` (version unknown) rather than the
version; a deploy that moves the scc pin (0.29.144) runs it with the
processes stopped, before the start.

---

## `aveloxis start`

Launches aveloxis components as detached background processes with log output redirected to files in `~/.aveloxis/`.

```bash
# scheduler + monitor, logs to ~/.aveloxis/aveloxis.log
aveloxis start serve
# web GUI, logs to ~/.aveloxis/web.log
aveloxis start web
# REST API, logs to ~/.aveloxis/api.log
aveloxis start api
# dedicated scancode worker, logs to ~/.aveloxis/scancode-worker.log
aveloxis start scancode-worker
# serve + web + api, never the scancode worker
aveloxis start all
```

PID files are written to `~/.aveloxis/aveloxis-{serve,web,api,scancode-worker}.pid`. If a component is already running, the command reports it and skips the launch. `scancode-worker` (v0.29.4) is the dedicated-host process from [Dedicated Scancode Host](dedicated-scancode-host.md); `all` deliberately excludes it.

The exit status is the contract for scripts: a component that could not
be started — a pidfile that cannot be read (the command refuses rather
than risk a second scheduler on the host), a log file that cannot be
opened, a failed exec — makes the command exit nonzero, naming each
failure, after every requested component has been attempted. `start all`
therefore still tries web and api beside a refused serve, and says so.
Since v0.29.68 `start` writes the child's pidfile at once (the
"already running" guard reads that file, so a second `start` during the
child's startup is refused), then waits for the child's readiness signal
on an inherited pipe and reports a child that exited first. web and api
signal readiness once the schema gate has passed AND the port is bound (a
port in use is a refusal the process exits on); the scancode worker once
the schema gate has passed; serve once its keys are loaded and its startup
migration is done. web, api and the scancode worker refuse to start while
the schema stamp is behind their binary, so a `--skip-deploy-check` start
on an un-migrated fleet reports them as exited; start them again after the
migrate. A child still starting after 30 seconds (a long migration for
serve) is reported as started. An already-running component is a no-op
and exits 0.

Log files are opened in append mode — existing content is preserved across restarts.

Note: `start` does NOT survive a reboot. For production hosts that should
come back automatically after a restart, run the three processes under
systemd instead — see [Running Aveloxis as a Service](running-as-a-service.md).
Pick one manager per host: once the systemd units own the processes,
`aveloxis start`/`stop` must not be used there.

---

## `aveloxis stop`

Gracefully stops background aveloxis processes.

```bash
# stop only the scheduler
aveloxis stop serve
# stop only the web GUI
aveloxis stop web
# stop only the REST API
aveloxis stop api
# stop the dedicated scancode worker
aveloxis stop scancode-worker
# stop serve + web + api, never the scancode worker
aveloxis stop all
# with no argument, the same as all
aveloxis stop
```

Sends `SIGTERM` to the specified component(s) using PID files in `~/.aveloxis/`. For `serve`: in-flight API calls and statements are cancelled at once; workers get up to `collection.shutdown_grace_seconds` (default 10) to unwind (a completion reached at the cancel is stamped on a retry bounded by half the grace, at most 5 s), then queue locks are released; staging data is preserved. For `web` and `api`: the listener closes, in-flight requests get 10 s to finish, then the pool closes. The scancode worker has its own bounds (`collection.scancode_shutdown_grace_minutes`; see [Graceful shutdown](../architecture/scancode.md#6-graceful-shutdown)). PID files are removed after a successful stop or when they are stale (process no longer running); a file the command could not read, whose process it could not signal, or that it could not remove (the message carries the error) is left in place for you to inspect; a stale file another `start` replaced meanwhile is left to that start. `stop all` names a scancode worker it left running.

Nothing to stop is exit 0 — `stop` is idempotent. A process that was
found but could not be signaled (typically `operation not permitted` on a
process another user started) is a failure: its pidfile is left in place,
every other requested component is still stopped, and the command exits
nonzero naming the one it could not. A pidfile that exists but cannot be
read — unreadable, or carrying something that is not a PID — is the third
arm: it is not evidence that the component is stopped, so the command
still tries the `pgrep` fallback — which normally finds a component that
`start` launched, so you will see `Stopped serve (PID N)` AND a nonzero
exit reading `serve stopped, but: pidfile left in place …`. The file is
neither stale nor live, so it is left for you to inspect and delete by
hand; the next `start` refuses on it until you do. If `pgrep` finds
nothing either, the exit is still nonzero and reads `serve: pidfile left
in place …` — nothing was stopped, and nothing could be confirmed. A
`pgrep` that itself fails (not installed, or any exit other than its
documented "no match") is likewise not evidence of absence: the command
exits nonzero reading `serve: pgrep for serve: …`.

After SIGTERM the command watches `pg_stat_activity` for the component's
backends and, past the shutdown budget, prints the persistent PIDs with a
`pg_terminate_backend` recipe. Since v0.29.4 that recipe is offered for
**this host's** backends only — the ones whose client address is this
session's own, or local to the database host (a unix socket, or loopback
in either address family). Every other backend carrying the same tag
falls into one of two reported arms, is never waited on, and is never
offered for termination:

- **Another client address** — normally another machine running this
  component against the same database (the primary's serve seen from a
  dedicated scancode host, or the reverse). The check knows the address,
  not the machine, so a serve on THIS host that dialed a different DSN
  address reads the same way.
- **Address not visible** — a backend of a database role whose privileges
  this one does not hold. `pg_stat_activity` shows a session's
  `client_addr` only to roles that HOLD that session's role's privileges
  and to roles that hold `pg_read_all_stats`'s; everyone else reads NULL,
  the same NULL a unix socket shows. `stop` prints a no-verdict note for
  these — neither this host's nor another's.

To get a verdict on the second arm, run `stop` as that role, or grant
this one the stats privileges:

```sql
GRANT pg_read_all_stats TO <role>;
```

Holding is the test, not membership: a `NOINHERIT` role, or one granted
`WITH INHERIT FALSE`, is a member of `pg_read_all_stats` with none of its
privileges and still reads NULL. On PostgreSQL 16 and later a grant's
inherit option is fixed at GRANT time, so if the grant already exists and
does not inherit, re-grant it with
`GRANT pg_read_all_stats TO <role> WITH INHERIT TRUE`. Check with
`SELECT pg_has_role(current_user, 'pg_read_all_stats', 'USAGE')`.

The check needs the config (`-c`) to reach the database; without it the
command says the check was skipped.

### How a backend is placed on a host

Each component tags its connection pool with an `application_name` that
carries the component and this machine's hostname, separated by `@`:

```
aveloxis-serve@myhost
aveloxis-scancode-worker@runner-01
aveloxis-web@myhost
aveloxis-api@myhost
```

`stop` matches on the part **before** the `@` (the component) and
compares the part **after** it (the host) against its own machine.

**The rule in one sentence: a marker can only separate hosts, never
merge them.** The client address decides, and the marker can only
*veto* it. A backend is placed on this host when its client address is
this host's **and** its marker does not contradict that — so a backend
that reaches the database from a different address is never this
host's, whatever its marker says, and two backends sharing an address
but carrying different markers are correctly separated. Either marker
being absent means the marker abstains and the address rule alone
decides.

The composition is deliberately one-directional: it never places a
backend *here* that the client-address rule alone would have placed
elsewhere. That is what keeps marker quality out of the safety
argument — `os.Hostname()` is not unique across machines (two
container hosts running the same compose file report the same
hostname), so a marker collision degrades to the address rule rather
than to a `pg_terminate_backend` recipe for a machine you are not on.

Your own `pg_stat_activity` queries should match with `LIKE
'aveloxis-%'` (which still works unchanged) or with
`split_part(application_name, '@', 1) = 'aveloxis-serve'`. Matching the
full tag by equality will find only the backends of one specific host.

A host whose kernel will not report a hostname tags un-suffixed
(`aveloxis-serve`) and falls back to the client-address rule.

```{warning}
**Behind a transaction pooler (pgbouncer in `transaction` or `statement`
mode, pgcat, Odyssey), the client address is useless — the host marker
is not.** Every client reaches PostgreSQL through the pooler, so
`pg_stat_activity.client_addr` is the *pooler's* address for every
backend, this host's and every other host's alike. The address rule
alone would read them all as one host and offer a terminate recipe for
another machine's serve. The `@host` marker survives the collapse
because PostgreSQL stores the `application_name` the client sent and
never rewrites it.

**The residual is the upgrade window.** A backend tagged by a
binary older than v0.29.4 carries no marker, so it falls back to the
address rule — and behind a pooler that rule reads it as this host's.
Until every host on the database runs a build with the marker, treat a
"Persistent PIDs (this host)" entry on a **pooled** deployment as
unverified and confirm with `ps` on each host before terminating. Once
every component is upgraded, the verdict holds through a pooler.

**The other residual: one host reached over two addresses reads as
two.** If a component was started against a DSN naming this machine's
LAN address while `stop` runs against a `localhost` DSN (or one side
goes through a pooler and the other does not), the addresses differ,
the address rule says "another host", and the marker cannot overrule
it. `stop` then reports the component's own backends under "other
hosts" and returns without waiting out their drain. From inside the
database that case is indistinguishable from two machines that happen
to share a hostname, and only one of the two readings can print a
terminate recipe for a machine you are not on — so aveloxis takes the
safe one. **Run `stop` with the same `-c` config the component was
started with** and the addresses match.

A `session`-mode pooler is unaffected in principle only if it preserves
the client address, which pgbouncer does not — but with markers in place
that no longer matters for the host verdict.
```

```{note}
`aveloxis stop` also works for processes started in the foreground (e.g., `aveloxis serve`), because all foreground processes write PID files on startup.
```

---

## `aveloxis data-test`

Operator-driven shadow-database verification harness for schema
changes. Builds binaries from a git ref (a release tag or `origin/main`)
and the local working tree, provisions two scratch databases
(`aveloxis_released` and `aveloxis_new`), collects the same repositories
into each (by default the standing set), and reports
row-count differences. Catches data-loss regressions before they
ship. Shipped in v0.22.8.

See the full guide: [Schema-change verification](data-test.md).

### Flags

- `--released-tag REF` — the git ref to compare against: a release
  tag (e.g., `v0.22.6`), a branch such as `origin/main`, or a commit.
  It must exist in the local clone; `git fetch` if missing. **Required.**
- `--repo URL` — git URL of a repository to collect into both
  scratch DBs; repeatable. Without it the harness collects its
  standing set: `backstage/backstage`, `MISP/MISP` and `sunpy/sunpy`.
- `--keep-dbs` — retain the scratch DBs after the run. Default is
  to drop them. Pass when you want to inspect a failing table via
  `psql` after the report is written.
- `--work-dir PATH` — where to put binaries, logs, the report, and
  each side's bare clones (`clones-released/`, `clones-new/`; never
  the deployment's `repo_clone_dir`). Default is a fresh
  `aveloxis-data-test-<UTC-timestamp>` under the system temp dir
  (`$TMPDIR`, or `/tmp`).

### Behavior

- Builds the released binary via `git worktree add` (reuses local
  clone's objects — no remote fetch).
- Builds the local binary from the current working tree.
- Connects to the configured PostgreSQL host using the operator's
  `aveloxis.json` credentials. The user must have **CREATEDB
  privilege** because the harness creates and drops scratch
  databases.
- Copies API keys from the operator's primary `aveloxis_ops.worker_oauth`
  table into both scratch DBs — operator doesn't re-paste tokens.
- Collections run **sequentially**, not in parallel, because both sides
  share the API key pool. Each is a full collection: tens of minutes for
  a mid-size repository, hours for `backstage/backstage`, so a run of the
  standing set can take most of a day.
- Exit code 0 on PASS or FLAG-only; exit code 1 on any FAIL (row
  loss detected) — suitable for CI gating.

### Examples

```bash
# Validate the current working tree against main, on the standing set
aveloxis data-test --released-tag origin/main

# Keep scratch DBs for ad-hoc inspection after a FAIL
aveloxis data-test --released-tag origin/main --keep-dbs

# One repository only, against a release tag
aveloxis data-test --released-tag v0.22.6 \
  --repo https://github.com/sunpy/sunpy

# Custom work directory, useful for CI artifact retention
aveloxis data-test --released-tag origin/main \
  --work-dir /var/cache/aveloxis-data-test

# Snapshot mode, 0.29.142: compare only the two migrations, timed and row
# by row, on clones of one database shaped like the production fleet
aveloxis data-test --released-tag origin/main --from-db aveloxis \
  --seed-shape cmd/aveloxis/testdata/shape-provisional.json \
  --expect cmd/aveloxis/testdata/expect-0.29.141.json --reps 3 --keep-dbs
```

The full report is written to `<work-dir>/report.md`. See
[Schema-change verification](data-test.md) for guidance on
interpreting PASS / FLAG / FAIL results.

---

### Column-fill diff (v0.26.1)

Row counts can't see a column the new binary stopped populating (the
canonical case: `issue_labels.platform_label_id` is `0` on every row
under the GraphQL path while row counts match exactly). After the
row-count diff, data-test therefore also compares per-column FILL
COUNTS — how many rows carry a meaningful value, type-aware (`<> ''`
for text, `<> 0` for numerics, `IS NOT NULL` otherwise) — across every
column of every base table in `aveloxis_data`, `aveloxis_ops` and
`aveloxis_scan`. The fourth schema, `aveloxis_augur_data`, holds only
the Augur-compatibility views — derived data with no base tables to
diff — so it is deliberately out of scope.

- **FAIL** (exit code 1): a column populated under the released binary
  is *completely* unpopulated under the new one — a dropped mapping or
  renamed JSON tag.
- **FLAG**: fill counts differ — review; small drift is expected since
  the two collections run against a live repo minutes apart.


## `aveloxis shadow-diff`

Semantic equivalence diff of issue/PR collection between two databases
(the harness behind the REST → GraphQL refactor's per-phase validation).
Compares issues, PRs, labels, assignees, reviewers, reviews, approvals, commits,
files, messages, and bridge tables by platform-stable keys.

```bash
aveloxis shadow-diff --rest-dsn postgres://.../aveloxis_shadow_rest \
                     --graphql-dsn postgres://.../aveloxis_shadow_graphql
```

| Flag | Default | Description |
|---|---|---|
| `--rest-dsn` | (required) | Postgres DSN for the baseline database. |
| `--graphql-dsn` | (required) | Postgres DSN for the comparison database. |
| `--repo-id` | `0` | Restrict the diff to one repo_id (0 = all). |
| `--json` | `false` | Machine-readable report for CI pipes. |

Exit code 1 on any FAIL-level difference. For a coarser whole-schema
row-count comparison, see `aveloxis data-test`.

---

## `aveloxis reconcile-repos`

Heals the stranded-repo class: non-archived `repos` rows with no
`collection_queue` row — invisible to the scheduler forever. Production
audit (2026-07-21) root-caused the cohort to GitHub renames + prelim's
duplicate skip+dequeue (which dequeues without archiving), plus a
smaller lost-enqueue share.

Like every command but `serve` and `migrate`, it does not migrate: on a database whose schema stamp is behind the binary, a run that writes refuses before reading anything, with a message naming the deploy steps; `--dry-run` still previews (0.29.140).

Each stranded repo is classified by a LIVE redirect check:

- dead upstream (404/410/451) → gone-stamped and archived, the outcome
  prelim applies (0.29.140; before, the archived flag alone, so these rows
  never joined the gone recheck and a transient 404 was final); the gone
  episode names `reconcile-repos`. Prelim's own sideline is one statement
  since 0.29.140 (stamp, episode and dequeue together), so an org scan's
  resurrection can no longer land between the stamp and the dequeue and
  leave a repository unstamped and queueless.
- redirects to a **tracked** repo → dataless duplicates heal onto the
  winner (`HealRenamedDuplicate`); data-bearing duplicates consolidate
  through the dedup-repos per-pair machinery (repoints + leaves-first
  deletes)
- redirects to an **untracked** URL → re-enqueued (prelim renames it
  in place on the next cycle — rename detection is prelim's job)
- alive at its own URL (a 2xx) → re-enqueued (a lost queue row); a stale
  gone stamp on the row is cleared with the same statement (0.29.140)
- any other answer (403, 429, 5xx, an unresolved redirect) → re-enqueued
  only: nothing is proven about the repository, so a gone stamp stays for
  prelim's own probe to decide

```bash
# per-repo classification, no writes
aveloxis reconcile-repos --dry-run
# canary
aveloxis reconcile-repos --limit 50
# everything
aveloxis reconcile-repos
```

The scheduler also logs a startup gauge (`non-archived repos with no
collection_queue row`) pointing here whenever the count is non-zero. Before
0.29.140 that gauge rose at every deploy: the migrate step that mirrors the
forge's archived flag onto `repos.repo_archived` un-archived every
gone-stamped repository whose last metadata snapshot was not archived (the
snapshot predates the disappearance), so the gone cohort re-entered the
stranded set each time; the step leaves gone-stamped rows alone now, and a
non-zero gauge is a real finding again.
Re-run until stranded = 0; healed repos drop out of the set. Since
v0.29.68 `Ctrl-C` or a SIGTERM (`kill <pid>`) cancels the in-flight probe
or statement, ends the walk and prints an interruption summary (what was
archived, healed, consolidated and enqueued so far, with the dry-run marker
when set); the exit is nonzero, every outcome is idempotent, and a rerun
walks the whole cohort again (there is no resume marker).

Both consolidation arms (the dataless heal and the per-pair merge)
share `dedup-repos`' precondition: the v0.28.18 migrate must have built
the `email_message` FK indexes, or each such repo is skipped with a
warning naming the migrate to run first (the other classifications —
dead, re-enqueue — proceed) and the run exits nonzero at the end so a
script cannot read a refused run as success. The same nonzero exit
applies when a stranded repository's stored URL carries credentials
(v0.29.57): the row is not probed, is logged as an error and counted as
`refused`; correct `repo_git` and re-run.

## `aveloxis generate-showcase`

Renders the PUBLIC collection showcase pages (v0.27.77 growth plan):
every admin-curated collection becomes a static, SEO-indexable HTML
page under `<out>/showcase/`, plus a showcase index, plus the site
`sitemap.xml` (when `--gui-root` is given — the generator is the
single writer of the sitemap once deployed). Pages carry full
meta/OG/JSON-LD and render ONLY collection metadata + cached per-repo
counts — never user names, stars, or group ownership (queries run
anonymously). Writes are atomic (tmp+rename) and pages whose
collection was deleted or renamed are pruned.

Since v0.27.78 the collection tables order by **collected issues**
(commit counts are bot-floodable — automation repos with millions of
machine commits headlined the tables), and the **top 5 non-fork
repositories of each collection** also get a public repo snapshot
page under `<out>/repos/`, deduped across collections. Forks
(`repos.forked_from` non-empty, captured by Phase 0 since v0.27.78)
are skipped and the next non-fork slides into the freed slot. Each
snapshot carries the cached commit/issue/PR counts, description and
primary language, a **static weekly-activity chart** in the signed-in
grammar (commits + issues + PRs-opened stacked bars, PRs-merged line
overlay; trailing 12 months, baked SVG — no JS, no endpoints), **every
temporal CHAOSS-metric chart the signed-in repo page shows** (the
seven store-backed metrics plus burstiness, project velocity, and the
drive-by/repeat retention cohorts — computed through the SAME
functions the compare API uses), each line chart carrying the live
site's full trend grammar (dashed OLS trend, ±2σ residual tube, red
breach dots, slope/R² chip — a Go port of `lib/trend.js` with
identical formulas), the latest OpenSSF Scorecard table,
and the open-vulnerability posture — with honest "not yet scanned" /
"analysis pending" / "no collected activity" states instead of
fabricated zeros. Collection pages highlight the featured rows and
carry a sign-in reminder as its own row directly under them;
everything below the cut stays forge-linked. Snapshot pages ride the
same sitemap, prune pass, and privacy contract.

v0.27.80 also emits `/showcase/compare.html` — a fully static
comparison demo of the four featured repos with the most comparable
activity levels, one baked SVG chart per headline metric (commits,
issues, change requests, contributors), linked from the showcase
index. The slug `compare` is reserved (a collection literally named
"Compare" gets `compare-2`).

```bash
aveloxis generate-showcase \
  --out /var/www/aveloxis-gui/showcase \
  --gui-root /var/www/aveloxis-gui \
  --base-url https://aveloxis.io
```

The whole run is bounded by `--timeout` (default **60m**; accepts any
Go duration like `90m` or `2h`; `0` or negative disables the deadline
entirely). The pre-v0.27.88 hardcoded 10-minute budget was sized
before the snapshot pages carried the full chart set — on a fleet
whose featured repos include kubernetes-scale projects, the ~16
snapshot pages × ~10 analytics queries each exceed 10 minutes and the
run died with a misleading per-query `context deadline exceeded` on
whichever chart the clock expired at (aborting `compare.html`, the
sitemap, and the prune pass with it). If a run still times out, raise
`--timeout` — the first run on a cold Postgres cache is the slowest;
subsequent hourly runs benefit from warm buffers.

Runs hourly from a systemd timer (the Aveloxis project's own site keeps
its unit with the site). Read-only on the schema; does not run migrations
(v0.21.5 policy). Safe alongside an active `aveloxis serve`.

## `aveloxis adopt-forge-id`

Treats a repository that was deleted and re-created on its forge under the
same URL as a continuation of the one Aveloxis already tracks (v0.29.62).

Like every command but `serve` and `migrate`, it does not migrate: on a database whose schema stamp is behind the binary an adoption refuses before loading keys or asking the forge, with a message naming the deploy steps; `--list` still works, the visibility shown as not recorded (0.29.140).

```bash
# recorded changes: pending, superseded, adopted
aveloxis adopt-forge-id --list
aveloxis adopt-forge-id --repo-id 126257 --repo-id 98226
aveloxis adopt-forge-id --repo-id 126257 --note "upstream re-created by the org"
```

A re-created repository gets a new numeric forge ID. The org scan notices
the stored and the forge's ID differ, logs a `forge-ID mismatch` ERROR, and
records the change as pending; it never changes the repository row itself.
`--repo-id` asks GitHub or GitLab for the repository's current ID and
creation date, replaces the stored ID, and records the change as adopted.
It refuses, changing nothing, when the forge lookup fails, when the forge
still reports the stored ID, or when the stored ID changed in the meantime.
A GitLab repository is only looked up on the configured GitLab instance
(project IDs are per instance, and the keys stay on that host); a generic
git repository has no API to ask.

The repository page then says that two histories share the name: when the
forge created the new repository (the era boundary), the two forge IDs, when
collection first saw the change and who adopted it, and that commits and
activity before the boundary belong to the earlier repository; every chart
marks the boundary with a dashed "new upstream" line (0.29.140). The row
holds data from both upstream repositories: the daily commit table keeps the
earlier era (the facade's trim stops at the boundary day, and the adoption
restores from the commits table the buckets a walk had already trimmed; a
set of repositories on the compare page keeps the per-file path, which
counts a commit shared by a fork and its upstream once), issue and pull
request numbers restart in the new repository. That restore is a fold of
the repository's commit rows inside the adoption, so a very large
re-created repository (minutes of commit rows) is adopted with this command
rather than from the web GUI or the API, whose request deadline would roll
the adoption back. The mismatch ERROR stops once
the change is adopted. An adoption also brings a gone-stamped repository
back (0.29.140) when the re-created repository is PUBLIC — the forge's own
answer here, the scan's recorded listing on the admin page: the stamp is
cleared, its gone episode closed and the repository re-queued in the
adoption's own transaction. A private or GitLab-internal re-creation is
adopted as the continuation but stays gone (an unauthenticated probe cannot
see it; `--list` and the admin page mark such a change "listed private"), and
so is a change whose listing's visibility was never recorded (one recorded
before 0.29.140, marked "visibility not recorded") when adopted from the admin
page — this command asks the forge and decides on its answer.
Before, an adopted repository that prelim had probed while it was still 404
stayed "no longer publicly available" and out of the queue until the 28-day
recheck.

An admin can do the same from the web GUI (v0.29.63): the approvals page
lists pending changes under "Re-created repositories", each with an Adopt
button, one per recorded change. The button adopts exactly that change, with
the creation date the scan saw; it does not ask the forge again, because the api
process holds no forge keys. The card is hidden when nothing is pending.
When the scan recorded two changes for one repository and one is adopted,
the other no longer starts from the stored ID: `--list` marks it
superseded, it leaves the card, and adopting it is refused.

## `aveloxis backfill-repo-metadata`

Operator-driven fleet sweep (v0.27.79) that refreshes
`repos.repo_description`, `primary_language`, `languages`,
`repo_archived`, and `forked_from` from the forge APIs — one
`FetchRepoInfo` per GitHub/GitLab repo, written through the same
`UpdateRepoMetadata` path the collector's Phase 0 uses. Generic-git
repos are skipped (no API).

Like every command but `serve` and `migrate`, it does not migrate: on a database whose schema stamp is behind the binary, a run that writes refuses before loading keys, with a message naming the deploy steps (0.29.140).

Built as a launch accelerator for fork status: v0.27.78 added fork
capture to Phase 0, but the per-cycle forward path takes ~6–21 days
to cover the fleet. This command front-loads it — roughly an hour for
a 94K-repo fleet at the default 8 workers, costing ~94K GraphQL
points (about a quarter of one hour of a 73-key pool's budget).

```bash
# candidate count only
aveloxis backfill-repo-metadata --dry-run
# canary
aveloxis backfill-repo-metadata --limit 100
# full sweep
aveloxis backfill-repo-metadata
# resume
aveloxis backfill-repo-metadata --after-repo-id 51234
```

Idempotent (every write is the forge's current truth) and resumable —
the summary's `resume_hint`, and the error an interrupted run ends on,
name the id to pass to `--after-repo-id`. After an interruption that is the
id before the lowest repository still in flight, so none is skipped; the few
already refreshed above it are refreshed again. One exit is the exception: an
interrupt that lands while the command reads its next page of candidates
ends in an error that starts `paging candidates after repo_id N:` and ends in `context canceled`, with no
summary line, and `N` is the last id handed out, not the lowest still in
flight. That exit gives no id that is safe to resume from: `N` and ids
near it can be above a repository that was still in flight. After that
error, start the run again with the `--after-repo-id` it was started with
(or with none, if it had none). Every write is idempotent, so the
repositories already refreshed are refreshed again and none is skipped. Repos that 404
(renamed/deleted/private) are skipped and left to prelim's normal
rename/dead-repo handling. Does not run migrations (v0.21.5 policy).

## `aveloxis rewalk-whitespace`

One-time full-history whitespace bootstrap (v0.27.105 — the fill-audit
Workstream C). `commits.cmt_whitespace` was never measured while
`SUM(cmt_whitespace)` feeds six live aggregate queries; the facade now
measures it per cycle with Augur-parity semantics (an added blank line
counts as whitespace, not added; a whitespace-only reformat of a
>8-character line counts as whitespace instead of an add/remove pair —
so `cmt_added`/`cmt_removed` on walked rows become the ADJUSTED Augur
numbers). The per-cycle phase is incremental past a stamped marker
(`repos.whitespace_head_hash`); this command does the full-history walk
per repo, reusing the facade's persistent bare clones, and stamps the
marker so every later cycle stays incremental.

```bash
# canary first
aveloxis rewalk-whitespace --limit 5
# fleet run
aveloxis rewalk-whitespace --workers 8
# single repo
aveloxis rewalk-whitespace --repo-id 12345
# keyset skip-ahead
aveloxis rewalk-whitespace --after-repo-id 51234
```

**Runtime expectation** (grounded 2026-08-19): `git log -p` measured
~209 MB/s single-threaded; the fleet's patch volume estimates at
~5–10 TB (162.7M commits, ~146B changed lines). At 8 workers expect
roughly **8–24 hours wall-clock** (outer bound ~2 days if disk-bound);
the per-repo progress lines and every-50-repos running totals let you
extrapolate from the first hour. Safe alongside a running serve —
repos mid-collection are skipped this pass, and overlapping updates
are same-value idempotent. Resumable by construction: the marker IS
the resume state, so a re-run skips every already-walked repo. After
the fleet run, `aveloxis refresh-views --aggregates` (or the next
scheduled aggregate rebuild) picks the corrected sums into the `dm_`
tables.
Does not run migrations (v0.21.5 policy) — run `aveloxis migrate`
first so the marker column exists.

## `aveloxis data-verify`

The standing data-verification program (v0.27.43): runs the read-only
invariant probe battery against the configured database and exits 1 on
any FAIL — suitable for gating releases and cron runs. Probes:
structural invariants (case-duplicate repos, Default-group singleton,
stranded repos, stale >24h locks, cross-kind message corruption with
migration-state awareness; since 0.29.142 also one open gone episode per
gone-stamped repository and none on a reachable one, gone-stamped
repositories that are queued (a WARN: pending re-probes), INVALID indexes,
earlier-era daily buckets below their fold from the commits table, and the
three lower(email) indexes; since 0.29.144 a concurrent index build still
running is reported apart as `index builds in progress`, a WARN, and the
INVALID-index advice is to drop the index concurrently, since the migrate
rebuilds only the indexes it builds itself; since 0.29.146 repository rows
with no owner or no name, a WARN: a URL that is not a repository's, such as
an organization page, stored by an earlier release's add or redirect path,
and GitHub or GitLab rows whose URL is under the forge's own account pages,
also a WARN: a sign-in page stored as a redirect target; since 0.29.251
`finding copies hold nothing the advisory store lacks`, described below;
since 0.30.4 `repository search index`, a WARN when
`idx_repos_owner_name_trgm`, the index of the monitor's repository search,
is missing or INVALID: the migrate only warns when it cannot create or find the `pg_trgm` operator class, and builds nothing then;
since 0.30.5 `unresolved-address index`, a WARN when
`uq_unresolved_commit_emails_email_lower`, the unique index that keeps the
commit resolver's table of unresolved author addresses at one row per
address, is missing or INVALID: the migrate only warns when duplicate rows
remain or an address is too long to be an index entry, and leaves no index
then. The commit resolver works without it; the
[troubleshooting page](troubleshooting.md#the-migrate-skipped-the-unresolved-address-index)
has what to do in each case),
sampled count-integrity (cached queue
counts vs actual rows, gathered vs forge metadata at the gap
detector's 5% line, batch-vs-single stats agreement), and fill rates
(report-only unless floors are set).

**The finding-copies check (0.29.251).** Each finding still carries its own
copy of nine things its advisory says: summary, details, severity, score,
vector, aliases, CVE, references and source. Every reader takes them from
the advisory store; the copies are to be dropped by a later release. This
check reads every finding and says, per column, how many copies are
`empty` (they carry nothing), `equal` to the store, `explained` (equal to a
form the advisory had earlier, kept in its history) or `fail` (a value the
store holds nowhere, or a finding with no advisory). A non-zero `fail` is
reported as a WARN and names up to 20 findings; it does not fail the
battery, because the release that drops the columns first saves such
values into the history. The counts are the proof for that drop only once
the advisory fill has completed its first pass over the store, and the
check says so when it has not. With `collection.advisory_drain` off that
pass never completes, so the proof cannot be produced.

```bash
# full battery, human report
aveloxis data-verify
# automation form
aveloxis data-verify --json
# wider drift/equality sample
aveloxis data-verify --sample 500
# ALSO re-fetch live GitHub metadata for 10 sampled repos
# and compare, needs API keys
aveloxis data-verify --ground-truth 10
# optional floors → WARN below
aveloxis data-verify --min-identity-fill 95
# sample by a hash of the id, so two copies of one database
# read alike: the snapshot mode of data-test
aveloxis data-verify --deterministic-sample
```

Severities: FAIL = a code-enforced invariant is broken (exit 1);
WARN = known-and-healing state or operator-attention signal (pending
heal worklist, stranded repos, schema behind the binary — each WARN
names its fix command); OK = verified. Safe against production: every
probe is read-only and bounded.

## `aveloxis heal-messages`

Repairs message rows corrupted by the pre-v0.27.38 cross-kind ID
collision (issue/PR conversation comments, inline review comments, and
review bodies share overlapping GitHub ID sequences; under the old
two-column arbiter the later writer silently overwrote the earlier
kind's text — 198,237 rows on the production fleet). The v0.27.38
migration captures the affected rows into
`aveloxis_ops.message_heal_worklist`; this command consumes it.

Each pass refetches the claiming parents' comments per-item
(parent-deduplicated — API cost is per distinct issue/PR, not per
collision), re-creates the correct rows under the kinded arbiter,
deletes the stale cross-kind bridge links, and stamps `healed_at`.
Failed parents leave their rows pending; re-run until "nothing
pending".

Since v0.28.1 the command loops internally in 25,000-row passes and
stamps `healed_at` at the end of EACH pass, so an interrupted run
(Ctrl-C, reboot, kill) keeps everything already healed — at most one
pass of progress attribution is lost. Hand-chunking with `--limit`
is no longer load-bearing; `--limit` caps the rows CONSIDERED this
run (claimed rows + parent refetches — a failure-heavy canary stays
a canary).

Since v0.28.8 passes walk the worklist by a strictly increasing
msg_id cursor: a fully-failing batch no longer stops the run (or
starves the rows behind it) — the run continues past it, failed rows
stay pending, and a re-run retries them from the bottom. The command
exits **nonzero** whenever any claimed row failed to heal, so
cron/scripts notice incomplete runs.

```bash
# plan: pending rows, distinct parents
aveloxis heal-messages --dry-run
# canary pass
aveloxis heal-messages --limit 1000
# everything pending
aveloxis heal-messages
```

Flags: `--limit` (0 = all pending), `--dry-run`, `--augur-keys`.
Requires GitHub API keys (this healer refetches). Safe with serve
stopped; after a fleet restart, run it once the force-full wave
crests so it doesn't compete with collection for the key pool.

## `aveloxis heal-libyear`

One-shot healer for libyear values that could never be computed.

A dependency's libyear is the age gap between the version in use and the
latest release, so it needs both release dates. When either is missing the
calculation returns 0 — which is indistinguishable from a dependency that
really is on the latest release, and `avg()` counts a 0 while it skips a
NULL. Measured on a 3.6M-row fleet in September 2026, 87% of every row
reading `libyear = 0` actually meant "unknown", and the reported fleet
average was less than half the honest figure.

Since v0.29.57 the collector stores NULL for those rows as each repository
is re-analysed. This command corrects the rows already stored that
re-analysis can never fix: a dependency declared with **no pinned version**
has no release date to measure from, whatever the registry says later.

```bash
# dry run: report how many rows qualify
aveloxis heal-libyear
# replace those numbers with NULL
aveloxis heal-libyear --apply
# make explorer_libyear_summary reflect it
aveloxis refresh-views
```

**The dry run is the default** — unlike `reconcile-repos`, where `--dry-run`
is the opt-in flag. This rewrites hundreds of thousands of rows of collected
data, so the mutation is the flag and the preview is free.

Rows whose version IS pinned but whose release date was missing are
deliberately left alone: v0.29.56 fixed the Go and Maven resolvers
responsible for most of them, so re-analysis fills in real dates. NULLing
them here would erase rows the next collection cycle is about to answer
properly.

Walks keyset windows over the primary key, so it is safe alongside a running
`serve` and a cancelled run simply resumes on the next invocation.

## `aveloxis heal-commit-daily`

One-shot filler for `aveloxis_data.repo_commit_daily`, the table the
repository page's weekly commit series and top-contributors commit counts
read (0.29.73).

The commits table holds one row per file per commit, and one repository's
rows lie scattered about one per page across the whole table, so the two
commit answers for a large repository read millions of pages (a kernel fork:
two minutes, past the front end's budget). The facade now folds the walk it
already makes of the whole default branch into one row per repository, UTC
day and author email, and replaces the repository's rows after every
completed walk; the readers (the weekly series, top contributors and, since 0.29.137, the contributors, committers and code_change_commits charts) sum that table when the repository's
picture is complete (`repos.commit_daily_complete_at`, set by a facade walk
whose every commit was proven written and by this command — never by a
walk that swallowed writes; 0.29.75) and the window is UTC-day aligned,
and read the commits table otherwise. Author
identity: the commits table's stored id when this command carried it and
its contributor is still live (not merged away; 0.29.81), else
GitHub's numeric user id a noreply address carries (it survives a rename),
else the login it names (through `LOWER(gh_login)`), else the house email
rule (the contributor's own emails, then `contributors_aliases`), each only
when unambiguous among live contributors.

A repository collected before 0.29.73 has no rows until its next collection,
and one whose only walk since swallowed commit writes has rows but no stamp;
both are listed. This command fills such repositories now, largest first,
by one scan of each repository's commit rows — the cost its first page view pays today, paid
once here:

```bash
# dry run: how many repositories need it
aveloxis heal-commit-daily
# fill them, largest first
aveloxis heal-commit-daily --apply
# only the 200 largest
aveloxis heal-commit-daily --apply --limit 200
```

Each repository is its own transaction, so an interrupt loses at most the
one in flight; rerun to finish. It can run beside a running `serve`: every
repository's own next collection fills it anyway, so this only brings the
largest forward — and a repository whose collection finishes between this
command's listing and its turn is skipped, because that walk's fold is the
authoritative default-branch picture (a rebuild from the commits table
would bring back force-pushed commits); the closing line counts them. Minutes per kernel fork, seconds for most repositories; on a
large fleet run it under `nohup` and read its log.

## `aveloxis heal-vulnerabilities`

One-shot healer that re-scans every repository with stored
vulnerability rows. Two healing classes it covers:

- Rows stored before v0.27.4's two-phase OSV fetch (they carry
  `severity=UNKNOWN` and empty summaries — the querybatch endpoint
  only returns id stubs). The re-scan fills severity, CVSS, summary,
  fix versions, aliases, and references from `/v1/vulns/{id}`.
- False positives from malformed dependency versions (v0.27.71 — the
  "6.0.3, fixed in 5.4" class: an unparseable version defeats OSV's
  version matching and every advisory in the package's history is
  reported). As of v0.27.72 the scan normalizes stored versions and
  rebuilds purls at read time, so this command heals those findings
  immediately after deploy — no need to wait for each repo's
  analysis phase to rewrite its dependency rows.

```bash
# all repos with findings
aveloxis heal-vulnerabilities
# bounded canary run
aveloxis heal-vulnerabilities --limit 50
```

Idempotent (prefer-nonempty upserts never downgrade filled data) and
safe alongside a running `serve`. Without this command the same
healing happens gradually as each repo's next scheduled collection
cycle re-scans it.

## `aveloxis mark-gone-repos`

Probes repositories that have no collection-queue row against their
forge and maintains the "gone" state (v0.28.1). Background: when a
tracked repository is deleted — or its whole organization goes
private, as the US Department of Veterans Affairs did in mid-2026 —
the URL returns 404 and prelim sidelines it (archives +
removes from the queue). All collected data is kept, but before
v0.28.1 nothing distinguished that state from "never collected", so
the GUI showed a false "queued for first collection" banner over
real data.

Like every command but `serve` and `migrate`, it does not migrate: on a database whose schema stamp is behind the binary, a run that writes refuses before reading anything, with a message naming the deploy steps; `--dry-run` still previews (0.29.140).

The probe is bidirectional and only DEFINITIVE answers decide:

- **404/410/451** → stamp `repos.repo_gone_at`. The repo page then shows
  "This repository is no longer publicly available or traceable on
  GitHub" over the data we hold.
- **200 on a previously-stamped repo** → clear the stamp and
  re-enqueue: if the organization re-publicizes, collection resumes
  automatically on the next run of this command.
- **200 on a repo archived without a stamp** (0.29.140) → put the
  archived flag back to the forge's latest recorded status and
  re-enqueue, counted as `lifted_archived`. Before 0.29.140
  `reconcile-repos` set the archived flag alone on a 404, and a
  repository the forge archived keeps its queue row, so an archived,
  unstamped, queueless row is that sideline — at its own URL, or renamed
  to a URL no row tracks (prelim renames it in place once queued).
  Renamed onto a repository that IS tracked, the row is a duplicate
  prelim dequeued: counted `alive`, left as it is, and logged with where
  it redirects (no command consolidates an archived row today).
- **200 from a page that is not a repository's** (0.29.146) → nothing is
  written. A redirect can end on an owner's page or on the forge's
  sign-in page (where gitlab.com sends a request for a project that went
  private). That page answering says nothing about the repository, so a
  gone stamp is not cleared (the row is counted `already_gone`) and an
  archived row is not lifted (counted `alive`). The row is logged with
  where it redirects.
- **200 on any other candidate** (a queueless row that is neither
  stamped nor archived) → counted as `alive` and left as it is;
  `aveloxis reconcile-repos` re-queues it if it answers at its own URL
  and consolidates it if it redirects to a tracked repository.
- **Anything else** (transport errors, rate limits, 5xx,
  unresolvable redirects) → the repo is skipped and a re-run
  retries it.
- **A stored URL carrying credentials** (`https://user:token@…`, a row
  written before v0.29.57 refused such URLs) → not probed, logged as an
  error naming the repository, counted as `refused`, and the command
  exits nonzero: a re-run cannot help until `repo_git` is corrected.
  Scripts wrapping the command will see an exit they never saw before.

```bash
# list what each probe would do
aveloxis mark-gone-repos --dry-run
# stamp / clear / re-enqueue
aveloxis mark-gone-repos
# bounded canary
aveloxis mark-gone-repos --limit 100
```

Idempotent and re-runnable on any cadence. Since v0.29.68 `Ctrl-C` or a
SIGTERM (`kill <pid>`; `aveloxis stop` knows only the four long-running
components) cancels the in-flight probe or statement, ends the walk and
prints an interruption summary (what was probed, stamped, cleared and
skipped so far); every stamp is its own statement, so what landed stays,
and a rerun walks the whole cohort again — every verdict is idempotent,
so nothing is lost, only time. Dataless stranded rows
(no queue row, no data, no archived flag) are not candidates — there
is nothing to display for them either way. New gone repos are
stamped automatically by prelim at collection time; this command
exists for the historical cohort and for resurrection checks.

**Since v0.29.7 `aveloxis serve` re-checks gone repositories on its
own.** A 404/410/451 removes the repository's queue row, and the scheduler
only ever visits queued repositories, so prelim never probes it again;
before v0.29.7 a repository made private and later public again stayed
"gone" until this command ran. The scheduler's recheck ticker now
re-probes every gone-stamped repository once per
`collection.gone_repo_recheck_days` (default 28, up to 500 per hour,
never-checked rows first) with the same probe and the same verdict
rule, and logs `gone recheck: repository is reachable again` when it
resurrects one. A 200 from a page that is not a repository's (the
probe redirected to an owner's page or the forge's sign-in page) is not
that: the repository stays gone and is tried again at the next cadence.
This command remains the immediate, whole-cohort form:
run it after an upgrade or when you know an organization has flipped
back, and it resets the cadence clock on every repository it verifies.
The probe is one unauthenticated `HEAD` per candidate and consumes no
API-key budget: at roughly 200 ms per probe a few thousand candidates
take minutes and tens of thousands take an hour or more of wall-clock,
and nothing else; `--limit` bounds a first run. See [Recurring
maintenance](../getting-started/upgrading.md#recurring-maintenance-not-tied-to-a-release).

## `aveloxis run-scorecard`

Bulk remote-primary OpenSSF Scorecard pass (v0.27.5). Walks every
non-archived, at-least-once-collected **GitHub** repo and runs
scorecard in remote mode (`--repo`, the full ~18-check set including
Code-Review, Maintained, Contributors, Branch-Protection, CI-Tests,
CII-Best-Practices, Signed-Releases), oldest-scorecard-first — repos
that have never been scanned come first. Exists because the per-cycle
collection phase historically ran local mode (~11 checks); this
command upgrades the fleet's scorecard data without waiting for each
repo's recollect cadence.

```bash
# the whole backlog
aveloxis run-scorecard
# canary run
aveloxis run-scorecard --limit 50
# only stale/never-scanned repos
aveloxis run-scorecard --older-than 180
# default NumCPU/2, capped at NumCPU
aveloxis run-scorecard --workers 8
```

Details:

- **Refuses to start while `aveloxis serve` is running on this host**
  (checked via the serve pidfile + process liveness) — the pass would
  compete with the collection workers for the shared GitHub API
  budget. Stop serve first: `aveloxis stop serve`. It also writes its
  own pidfile (`~/.aveloxis/aveloxis-run-scorecard.pid`) so two bulk
  passes can't overlap.
- Uses the SAME invoke/persist code as the collection phase: the
  comma-separated multi-token `GITHUB_TOKEN` built from the key pool
  (`collection.scorecard_token_count`), the per-attempt wall-clock
  timeout (`collection.scorecard_timeout_minutes`, default 15), and
  the `scorecard_mode` marker on every stored row.
- The tokens are borrowed from the pool for each repo, not once for
  the whole pass (v0.29.10).
- No analysis clone exists in this pass, so there is no local
  backstop: a failed remote attempt is logged, counted, and skipped —
  the repo's next collection cycle retries. If no GitHub token can be
  lent (a misconfigured empty key), the repo is skipped at once and
  counted as failed rather than run without a token (v0.29.10):
  scorecard's remote mode without a token waits up to an hour for
  GitHub's rate limit, longer than the default 15-minute timeout.
- Progress prints every 100 repos: done/total, cumulative
  `api_calls_used`, elapsed, and ETA. `api_calls_used` is a sum of
  one-token samples (`instrument_token_sample`): each run's
  `/rate_limit` used-delta on the first lent token. It misses calls
  scorecard makes on the other lent tokens and counts other callers'
  calls on the same token, so read it as an order of magnitude, not an
  exact count. Runs whose sample is unknown (a probe failed, or the
  rate-limit window reset mid-run) are excluded and counted as
  `unknown`. Interrupting with Ctrl-C is safe; the
  oldest-first ordering makes a re-run resume where it left off.
- It runs every repository it lists, including one the collection job
  is waiting on after runs that ended at the time limit (0.30.4). Its
  runs are counted and its stored results clear the count, as the
  collection job's do; see [When scorecard keeps running into its time
  limit](collection-pipeline.md#when-scorecard-keeps-running-into-its-time-limit).
- Requires GitHub API keys (`aveloxis add-key`). Like every command but
  `serve` and `migrate`, it does not migrate. Since 0.30.4, on a database
  whose schema stamp is behind the binary it refuses once, before it
  loads keys or runs a repository, with a message that names the deploy
  steps to run.

## `aveloxis staging-stats`

Read-only view of the JSONB staging table, per repo and entity type
(v0.22.4): row counts, processed/unprocessed split, oldest/newest
timestamps, and approximate bytes.

```bash
# the top 10 cohorts by repo and entity_type
aveloxis staging-stats
aveloxis staging-stats --top 50
aveloxis staging-stats --repo microsoft/vscode
```

Use it to confirm the `staging_retention_hours` cleanup is working and to
spot repos whose staged rows aren't being processed.

---

## `aveloxis advisory-sources`

Lists the four enrichment sources (0.29.242), whether or not the
configuration loads them: CISA's catalogue of known exploited
vulnerabilities (`kev`), the EPSS exploit-probability scores (`epss`), the
CVE records (`cve`) and ENISA's exploited list (`euvd`). For each it shows
the file last read, when it was last read successfully (a look at an
unchanged file counts; a source never loaded shows "never"), and whether
removals are held.

```bash
# The state of every source.
aveloxis advisory-sources
# Apply the current file of one source, removals included.
aveloxis advisory-sources confirm kev
```

### `aveloxis advisory-sources confirm`

`aveloxis advisory-sources confirm SOURCE` applies the current file of `kev`,
`epss` or `euvd`, removals included, after showing what it would clear.

**Held removals.** A file that would clear more advisory facts than
`collection.source_clear_share_percent`, and at least
`collection.source_clear_min`, has its additions applied and its removals
held: a catalogue that has lost part of itself must not un-flag the fleet
without a person saying so. While removals are held, `serve` logs an error on
every load of that source and the affected facts stay set, so a page can show
"known exploited" for an advisory the catalogue no longer lists. Look at the
source. When the removals are right (a score-model revision, a real cleanup
of the catalogue), run `confirm`: it fetches the source's current file,
checks it, prints how many facts it would clear against the database as it is
now, and applies it when you type `yes` (`--yes` skips the question). It
takes the same lock as `serve`'s loader, so a load cannot land between its
fetch and its apply. A running `serve` then replaces the cached pages of the
repositories concerned; with no `serve` running they wait for the next start.

`kev`, `epss` and `euvd` can be confirmed. `cve` only adds and updates
records and never holds anything. `confirm` is refused, before anything is
contacted, for a catalogue that `collection.exploited_catalogues` does not
list (0.29.265) and for `epss` when `collection.epss_scores` is off
(0.29.266). When `serve` is loading the same source at that moment,
nothing is applied and the command exits non-zero (0.29.271; it exited 0
before): run it again when the load has ended. Declining at the prompt
exits 0.

---

## `aveloxis distribution-stats`

Read-only rollup of the distribution-tracking subsystem (v0.24.0): which
repos publish to package registries, and which declare packaging manifests
without any registry evidence.

```bash
# fleet rollup
aveloxis distribution-stats
# manifest-without-registry list
aveloxis distribution-stats --orphans
# per-repo drill-down
aveloxis distribution-stats --repo owner/repo
```

Requires `collection.distribution_tracking_enabled: true`. See the
[distribution architecture doc](../architecture/distribution.md).

---

## Mailing-list commands

These commands register and verify the mailing-list ingestion subsystem
(off by default; set `collection.mailing_list_enabled = true` to collect).
See [Mailing-list ingestion](../architecture/mailing-list.md) for how the
subsystem works.

### `aveloxis load-foundation-core-repos`

Loads one core/primary repository per project across the tracked open-source
foundations (Apache TLPs + podlings). Idempotently registers each project's
flagship repo into a foundation group. Renamed from `import-foundations`
(kept as a hidden alias so existing scripts keep working).

```bash
aveloxis load-foundation-core-repos
aveloxis load-foundation-core-repos --dry-run
```

### `aveloxis load-foundation-orgs`

Registers each foundation's GitHub org(s) as **tracked orgs** under your
user, so the periodic org-refresh ticker continuously discovers new repos.
Tracking the `apache` org pulls all ~3,000 `apache/*` repos (a large
collection-budget commitment — surfaced in the output) so sibling repos
like `arrow-rs` get collected and mailing-list repo signals resolve.

```bash
aveloxis load-foundation-orgs --dry-run
aveloxis load-foundation-orgs --yes
```

| Flag | Description |
|---|---|
| `--user-id` | owning user (default 1) |
| `--dry-run` | print planned registrations without writing |
| `--yes` | proceed without the interactive confirmation |

### `aveloxis load-apache-lists`

For each Apache PMC, ensures a per-PMC `repo_group`, links the PMC's primary
repo, and registers the `dev@` and `users@` lists for collection. Run
`load-foundation-core-repos` first so the primary repos exist; PMCs whose
repo isn't in the catalog are skipped.

```bash
aveloxis load-apache-lists --dry-run
aveloxis load-apache-lists
```

### `aveloxis register-mailing-list`

Registers a single mailing list for collection under any archive system —
used for curated, non-catalog lists like the kernel's lore public-inbox.
The list is attached to the repo's `repo_group` (named after the repo, so
multiple lists for one repo share a group).

```bash
aveloxis register-mailing-list \
    --system lore_public_inbox \
    --list linux-pci@vger.kernel.org \
    --repo https://github.com/torvalds/linux
```

| Flag | Description |
|---|---|
| `--system` | archive system (`apache_ponymail`, `lore_public_inbox`) |
| `--list` | list address |
| `--repo` | repo URL to attach the list's discussion to (must already exist in the catalog) |

### `aveloxis backfill-issue-external-keys`

Populates `issues.external_key` from bracketed `[KEY-N]` title prefixes
(Apache Jira → GitHub issue imports). This is what lets `issue_event`
mailing-list mail bridge to the imported issue by its Jira key.

```bash
aveloxis backfill-issue-external-keys
```

### `aveloxis mailing-list-stats`

Read-only coverage rollup: registered lists, `email_message` counts, mirror
rate, signaled-repo resolution, sender-identity resolution, and the
per-class distribution. Safe to run alongside an active `serve`.

```bash
aveloxis mailing-list-stats
```

The same data is available over HTTP at `GET /api/v1/mailing-list/stats`
(see [REST API](api.md)).

### `aveloxis verify-mailing-list`

The Phase 4 branch-coverage harness. Reads the collected data and prints a
PASS / EMPTY / DEFER table for every logic branch (each `msg_class`, both
backends, each routing outcome, threading, signaled/sender resolution,
`external_key` backfill), plus the contributor-resolution assessment.

```bash
# report only, exit 0
aveloxis verify-mailing-list
# exit non-zero if a required branch is empty
aveloxis verify-mailing-list --strict
```

| Flag | Description |
|---|---|
| `--strict` | exit non-zero when a *required* (mailing-list-native) branch produced zero rows |

`--strict` gates only the mailing-list-native branches. Cross-subsystem
branches (bridged-to-issue/PR, mirror-linked, sender-resolved,
`external_key`) report as **DEFER** and never gate — they fill in
steady-state operation once the linked repos' GitHub data is collected and
the periodic backfills run. See
[Mailing-list ingestion §12](../architecture/mailing-list.md) for the
collection-ordering caveat.

---

## `aveloxis deploy-checklist`

Prints the current release's manual deploy/heal steps (read-only).
Releases that heal data a plain restart does not touch — v0.29.0 is
one — register a checklist here.

```bash
aveloxis deploy-checklist
# every step THIS database still needs — the range the start gate enforces — and the migrate to run
aveloxis deploy-checklist --pending
# the steps of every release after the last acknowledged deploy, oldest first
aveloxis deploy-checklist --since 0.29.64
# the same, with the steps of 0.29.64 itself
aveloxis deploy-checklist --since 0.29.64 --inclusive
```

`--pending` reads the database's last acknowledged deploy and schema stamp
and prints the range `aveloxis start serve` enforces, computed by the same
code: after the acknowledged release; from the stamp, inclusive, when
nothing was acknowledged or the stamp is behind the acknowledgement; the
binary's own steps when neither can be used. It prints `nothing pending`
only when the schema stamp is readable and current and this release's steps
are acknowledged (or it has none); a missing, unreadable or malformed stamp
prints the steps, with a first line saying why, and so does a database
with no collected data yet (the start gate does not require the steps on a
fresh install). Otherwise it ends with
the migrate to run. It does not take `--since` or `--inclusive`. Use it for
upgrades ([Upgrading](../getting-started/upgrading.md)).

Every note wraps at the terminal's column width: `COLUMNS` when it is set
(`COLUMNS=120 aveloxis deploy-checklist --pending`; the shell's own
`COLUMNS` is not exported unless you export it), otherwise 80. A step's
command line, and a command in backticks inside a note, are never split
across lines, so they copy into a shell whole. A command an older note
carries without backticks wraps like prose (the notes are frozen as their
operators saw them): copy it from the note's lines, not the screen. The
start gate's refusals and `aveloxis stop`'s verdict wrap the same way
(0.29.136).

`--since` is the offline form: it takes a version you name — typically the
last acknowledged deploy, the highest version in `aveloxis_ops.deploy_ack`
compared as a version — and prints every later release's block up to this
binary, oldest first, without reading the database. It is exclusive: that release's steps already
ran. When no deploy was ever acknowledged, pass the schema stamp (`SELECT
schema_version FROM aveloxis_ops.schema_meta`, read before the migrate
moves it) with `--inclusive`, which prints the stamp release's own block as
well: its steps were never acknowledged either.
`--inclusive` without `--since` is an error. Consecutive releases print as one block,
labelled with the range it covers, when they have the same steps or each later release
says everything the one before it does: since 0.29.207 a release that only prepends notes
to the one before it; since 0.29.329 also one that adds steps, turns its migrate into a
plain one, or replaces a step it supersedes. A block lists the checks to run before
the stop step first, and a plain migrate an earlier release needs is carried onto the
later block with its check, unless a later release in the range lifts it (two releases in a range that each need a plain migrate share the one migrate step, the newer release's note and check first). When more than one release has steps, a
header comes first: run the checks each block lists before its stop step (they read
the running release's database), then `aveloxis stop all`, the migrate and `aveloxis
start all` **once**, not once per block — the migrate is the strongest any block
asks for (a plain `aveloxis migrate` if any block needs one and no later
release in the range lifts it, as 0.29.61 lifts 0.29.60's; otherwise
`aveloxis migrate --skip-views`) — then every block's checks, heals and
audits, oldest first, then `aveloxis ack-deploy`, then `aveloxis start all`,
and a step that needs the running release (such as `adopt-forge-id` or the
approvals page) after the start. The start gate's refusal names the same
migrate for the range it prints. A `--since` value
that is not a version (dotted non-negative numbers such as `0.29.64`) is an
error: the command names the flag and exits non-zero.

`aveloxis start serve` prints the same accumulated list, with the same
header and collapsing, when the last acknowledged deploy is behind the
binary: the heals of a skipped release never ran (v0.29.68).
[Upgrading](../getting-started/upgrading.md) puts both commands in order.

## `aveloxis ack-deploy`

Records that the current binary version's deploy/heal steps were run,
so `aveloxis start serve` / `aveloxis start all` stops prompting for
them. Run it AFTER completing the steps `deploy-checklist --pending` prints. It cannot
stand in for step 2: while the schema stamp is behind the binary the
start gate refuses regardless of the acknowledgement (v0.29.4) — only a
completed migration of that binary (the checklist's migrate step —
`aveloxis migrate --skip-views` on the standard ladder, a plain `aveloxis
migrate` for v0.29.57) moves the stamp.

```bash
aveloxis ack-deploy [--note "..."]
```

**The start gate:** on an EXISTING fleet, `aveloxis start serve` and
`aveloxis start all` refuse to start (or, in an interactive terminal,
prompt) when the current release has un-acknowledged deploy steps —
the release's data-side healing must not be silently skipped. Since
v0.29.4 the gate also reads the schema stamp, on EVERY release and
BEFORE the ledger: a stamp behind the binary proves no migration of
that binary has completed here (the ladder's step 2), so it refuses
without a prompt and records nothing — an acknowledgement cannot clear
it, only a completed migration of that binary (the checklist's migrate
step, which the refusal names — `aveloxis migrate --skip-views` on the
standard ladder) can. Fresh installs, releases without deploy
steps on a current stamp, and acknowledged releases whose stamp is
current, start silently. When another `aveloxis-serve` is already
connected to the database the gate prints a note (never a refusal)
with the other serve's client addresses, each carrying the code's own
verdict: an "(other address)" entry is normally the primary, so this
host is running the wrong command (`aveloxis start scancode-worker` is
the alternative); a "(this host)" entry is a serve on THIS host,
either one still running or a backend of one just stopped here still
draining (only `aveloxis start` refuses to double-start a component).
The two labels report the host **verdict**, not a comparison of the
address text alone: since v0.29.4 the verdict also consults the
`@host` marker, so behind a pooler a backend can be tagged "(other
address)" beside an address string identical to your own — the marker
is what separated them.
When NO "(other address)" entry appears — every listed entry is
"(this host)", or an address this database role cannot see — the note
withdraws the wrong-command reading, because nothing in the listing
identifies the primary: on a primary restarting beside its own
draining backends that verdict would be exactly backwards. Automation
can bypass with `--skip-deploy-check`, which prints the evidence, then
the release's deploy steps, and proceeds (serve's own startup
migration still refuses beside another serve).

---

## `aveloxis register-jira-projects`

Seeds `aveloxis_ops.jira_project_serve` from the synthetic Jira issues
the mailing-list projection already minted — one registration per
distinct project key, each
mapped to its repo. Idempotent; re-running never clobbers an
operator-fixed repo mapping. Makes no network calls: dead upstream
keys are disabled by the collector on their first 400.

```bash
aveloxis register-jira-projects --dry-run
aveloxis register-jira-projects
```

| Flag | Default | Description |
|---|---|---|
| `--dry-run` | off | List derivable projects without registering. |
| `--base-url` | `https://issues.apache.org/jira` | Jira Server base URL for the registrations. |

---

## `aveloxis backfill-jira-identities`

The one-shot identity + state pass over every registered Jira
project: bulk-searches each registration's Jira Server (identity and
state fields; comments are the collector's job) and writes reporter
and assignee identity + authoritative issue state onto the synthetic issues
through the same provider-precedence writers the collector uses. The
registrations in `jira_project_serve` are the ONLY project source —
their repo mapping and `base_url` are operator-correctable, and the
command refuses to run before `aveloxis register-jira-projects` has
created them. Assignee identities are banked into `jira_identities`
alongside reporters (the username is the perishable half). A
resolve/mint failure skips that issue and the command exits nonzero —
rerun to retry; all writes are idempotent. The full-history pass uses
the same drift-safe walk as the incremental worker (window cursor +
fixed ceiling — never bare offsets over a mutable ordering), and
carries NO resume marker: `--limit` is a canary only, and a rerun
restarts from the beginning (harmless — every write is idempotent).
Measured cost: ~2–3 polite hours for the full 844,401-issue ASF
corpus at 1,000 issues per search call.

**Run it soon regardless of whether the collector is enabled**: the
stable Server-era username this matches on (49.2% of issues
unambiguous by login, +17.6% by display name) does not exist in Jira
Cloud's API — if the ASF instance migrates to Atlassian Cloud, the
whole corpus's usernames become unfetchable at once.

Identity policy (SR-6): unambiguous matches link to existing
contributors; pure Jira-only identities (zero candidates) mint a
contributor so networks include the person; ambiguous identities
stay recorded in `jira_identities` with a NULL link.

```bash
# once, first
aveloxis register-jira-projects
aveloxis backfill-jira-identities --dry-run
# canary
aveloxis backfill-jira-identities --project KAFKA --limit 2000
# the full pass
aveloxis backfill-jira-identities
```

| Flag | Default | Description |
|---|---|---|
| `--dry-run` | off | Report per-project issue totals without writing. |
| `--project` | `""` | Restrict to one project key. |
| `--limit` | `0` | Stop after N issues (canary). |

---

## `aveloxis strip-quoted-history`

Fills `messages.msg_text_clean` — the quote-stripped body — on
mailing-list messages ingested before the ingest-time stripper
existed. Measured corpus facts that motivate it: 82.5% of Apache list
mail embeds the thread it replies to (64% of body characters are
quotation), so raw email bodies average ~4,800 characters against
GitHub comments' ~274; stripping brings the email median to ~300.
Consumers read `COALESCE(msg_text_clean, msg_text)` — until this walker
completes, unstripped historical rows serve their raw text.

Resumable: `msg_text_clean IS NULL` is the resume state, so rerunning
after an interruption skips completed rows automatically. After a
pattern-library version bump, run with `--rule-rerun` to re-strip rows
stamped under the older rule.

```bash
# canary
aveloxis strip-quoted-history --limit 50000
# full history, about 30 to 45 min on a 12.6M-body fleet
aveloxis strip-quoted-history
```

| Flag | Default | Description |
|---|---|---|
| `--limit` | `0` | Stop after N rows (canary); 0 = run to completion. |
| `--rule-rerun` | off | Re-strip rows stamped under an older rule version. |
| `--batch` | `5000` | Rows per read+stamp batch. |

---

## `aveloxis resolve-email-identities`

Resolves mailing-list sender identities in one fast pass: every
retained `sender_email` on an unattributed mailing-list message body is
re-joined against the current `contributors` / `contributors_aliases`
tables (email, canonical, and alias chains — the same chain commit
resolution uses), walking `msg_id` keyset windows from floor to
ceiling. A full pass over a 12.6M-body fleet measures ~5–10 minutes.

The serve-side backfill ticker
(`collection.mailing_list_sender_backfill_interval_minutes`, default
hourly) does the same walk continuously; this command is for
"converge NOW" — after `aveloxis migrate`, after
`backfill-identities`, or on a freshly healed fleet. Safe beside a
running serve (row-scoped UPDATEs on `cntrb_id IS NULL` rows, with
deadlock retry). Rerun until it reports 0: unresolved rows stay
pending, and an interrupted run resumes with `--after-msg-id` from the
printed cursor.

```bash
# count resolvable rows
aveloxis resolve-email-identities --dry-run
# the full pass
aveloxis resolve-email-identities
```

| Flag | Default | Description |
|---|---|---|
| `--dry-run` | off | Count currently-resolvable rows and exit without writing. |
| `--after-msg-id` | `0` | Resume cursor from an interrupted run. |
| `--window` | `500000` | `msg_id` keyset-window width per statement. |

---

## `aveloxis backfill-mailing-list-projection`

Projects already-ingested mailing-list `issue_event` mail onto issues
(mailing-list Phase 5). In-place and idempotent; batched.

```bash
aveloxis backfill-mailing-list-projection --batch 500
```

| Flag | Default | Description |
|---|---|---|
| `--batch` | `500` | Rows per batch. |

---

## `aveloxis load-numfocus-projects`

Loads the embedded NumFocus project catalog (v0.25.4): creates the
"NumFocus Sponsored" / "NumFocus Affiliated" user groups and adds each
project's flagship repository.

```bash
aveloxis load-numfocus-projects --dry-run
aveloxis load-numfocus-projects
# report catalog drift vs numfocus.org
aveloxis load-numfocus-projects --detect-new
```

| Flag | Default | Description |
|---|---|---|
| `--user-id` | `1` | Owner of the created groups. |
| `--dry-run` | `false` | Preview without writing. |
| `--detect-new` | `false` | Crawl numfocus.org and report projects missing from the embedded catalog. |
| `--catalog-file` | (embedded) | Override the embedded YAML catalog. |

---

## `aveloxis load-numfocus-orgs`

Companion to `load-numfocus-projects`: registers each NumFocus project's
GitHub organization for ongoing repo-discovery refresh ("NumFocus
Sponsored Orgs" / "NumFocus Affiliated Orgs" groups). Same flag surface as
`load-numfocus-projects`.

```bash
aveloxis load-numfocus-orgs --dry-run
aveloxis load-numfocus-orgs
```

---

## `aveloxis version`

Prints the Aveloxis version.

```bash
aveloxis version
```

---

## `aveloxis manifest-read`

Not a command to run by hand, and not listed by `--help`. Each analysis starts it once, to read one repository's clone in a process of its own: the dependency names, then the declarations and their versions, then the lockfiles. It takes its request on standard input and answers on standard output. It reads no configuration file, opens no database connection and makes no network request; when a Maven build needs a parent pom or a BOM that is not in the clone, it asks the analysis that started it, which answers from the configured repositories as before.

It exists so that what a repository's files say cannot hold a collection worker, or the host's memory, past two limits: `collection.manifest_read_cpu_seconds` (default 180) and `collection.manifest_read_memory_mb` (default 2048). The process watches its own processor time and memory and ends itself when it passes either; the analysis also stops it if it runs too long by the clock, and it ends itself if the analysis that started it is gone. On Linux it is started from the running program's own image, so replacing the `aveloxis` file on disk under a running `serve` does not change what the child is; on other systems it is started from the file on disk and refuses a request from another version. What a stopped reading leaves behind is described in [the analysis architecture page](../architecture/analysis.md) and, for an operator, in [troubleshooting](troubleshooting.md).

---

## Global behavior

### Config file

Every command reads the file named by `-c`/`--config`, default `aveloxis.json` in the **current working directory**. A missing file is not an error: the command logs `config file not found, using defaults` at WARN and runs on compiled defaults (the database `augur` as user `augur` on `localhost:5432`, every other key at its default) — so a `migrate` or `add-key` run from the wrong directory acts on that default database. Pass `-c /path/to/aveloxis.json` on every command in scripts, units and runbooks; an invalid file (bad JSON, a value refused at load) is fatal. `version` and `install-tools` read no configuration.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | Success |
| 1 | General error (invalid arguments, config not found, database connection failed) |
| 3 | `aveloxis collect` only: it ran, and one or more of the repositories it was given failed (since 0.29.336) |

### Signal handling

`aveloxis serve` handles the following signals:

- **`SIGTERM`** / **`SIGINT`** (`Ctrl-C`) -- graceful shutdown. In-flight API calls and statements are cancelled at once; workers get up to `collection.shutdown_grace_seconds` to unwind (a completion reached at the cancel is stamped on a retry bounded by half the grace, at most 5 s), then locks are released; staging data is preserved.
- **`SIGTERM`** sent by `aveloxis stop` -- same graceful shutdown.
