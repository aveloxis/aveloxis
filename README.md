# Aveloxis

**Open source community health analytics at fleet scale — the Go successor to [Augur](https://github.com/augurlabs/augur), built by CHAOSS co-founders**, as a solution to [CHAOSS governance removing protections for software creators](https://www.seangoggins.net/open-source-software-health-and-sustainability/). CHAOSS metrics, contributor analytics, SBOMs, and vulnerability scanning for GitHub and GitLab. Live at [aveloxis.io](https://aveloxis.io).

[![Tests](https://github.com/aveloxis/aveloxis/actions/workflows/test.yml/badge.svg)](https://github.com/aveloxis/aveloxis/actions/workflows/test.yml)
[![Lint](https://github.com/aveloxis/aveloxis/actions/workflows/lint.yml/badge.svg)](https://github.com/aveloxis/aveloxis/actions/workflows/lint.yml)
[![CodeQL](https://github.com/aveloxis/aveloxis/actions/workflows/codeql.yml/badge.svg)](https://github.com/aveloxis/aveloxis/actions/workflows/codeql.yml) 
[![Container Build](https://github.com/aveloxis/aveloxis/actions/workflows/container-build.yml/badge.svg)](https://github.com/aveloxis/aveloxis/actions/workflows/container-build.yml)
[![Docker Publish](https://github.com/aveloxis/aveloxis/actions/workflows/docker-publish.yml/badge.svg)](https://github.com/aveloxis/aveloxis/actions/workflows/docker-publish.yml)

![Static Badge](https://img.shields.io/badge/DataCollection-tested-green) ![Static Badge](https://img.shields.io/badge/AugurConversion-untested-red) ![Static Badge](https://img.shields.io/badge/Containers-tested-green)  ![Static Badge](https://img.shields.io/badge/8Knot-tested-green)

#### [Documentation can be found on readthedocs.io at aveloxis.readthedocs.io/en/latest](https://aveloxis.readthedocs.io/en/latest/) 

[Read about the way Claude Code was used to create Aveloxis](https://seanpgoggins.substack.com/p/artificial-intelligence-can-erase)

<img width="1200" height="300" alt="aveloxis-banner-1200x300" src="https://github.com/user-attachments/assets/c3276b26-357d-404c-b6d9-d47a4778ca63" />

Copyright © 2026 University of Missouri, Sean Goggins, and Derek Howard. This software is possible through the support of [The Sloan Foundation](https://sloan.org). Learn more in the [Detailed LCF](#detailed-lcf). $\color{red}{\text{Augur user?}}$ [Compare with Augur](#comparison-with-augur)

## Requirements
**Note: RHEL/CentOS installations are based on internet searches, as we do not have access to a machine with those OS's**
- **Go 1.26+** ([install](https://go.dev/doc/install))
- **PostgreSQL 14+** (local, Docker, or remote)
- **git** (for the facade/commit collection phase)
- **GitHub and/or GitLab API tokens** (personal access tokens with `repo` scope, or `public_repo` for public repositories only)
- **Python 3.10+** and **libmagic** (optional, for ScanCode license/copyright scanning — installed automatically by `aveloxis install-tools`)
  - macOS: `brew install libmagic`
  - Debian/Ubuntu: `sudo apt-get install libmagic1`
  - RHEL/CentOS: `sudo yum install file-libs`
- **pipx** (You may need to install pipx for scancode's installation to run)
  - macOS: `brew install pipx`
  - Debian/Ubuntu: `sudo apt install pipx`
  - RHEL/CentOS: `sudo yum install pipx`
- **python-setuptools** (Necessary for scancode)
  - macOS: `brew install python-setuptools`
  - Debian/Ubuntu: `sudo apt install python3-setuptools`
  - RHEL/CentOS: `sudo dnf install python3-setuptools`
    
[See Development Mode Notes if you're running locally to evaluate](#development-mode)

## Installation

**Option 1: Install to your PATH** (recommended — lets you run `aveloxis` from anywhere).
Optionally install analysis tools for code complexity scanning:
```bash
git clone https://github.com/aveloxis/aveloxis.git
cd aveloxis
go mod tidy
go install ./cmd/aveloxis

# Verify it works, binary is now in $GOPATH/bin or $HOME/go/bin:
aveloxis version

# Install optional analysis tools, scc for code complexity:
aveloxis install-tools
```

> If `aveloxis: command not found`, add Go's bin directory to your PATH:
> ```bash
> export PATH="$PATH:$(go env GOPATH)/bin"
> ```

**Option 2: Build locally** (binary stays in the repository directory):
```bash
git clone https://github.com/aveloxis/aveloxis.git
cd aveloxis
go mod tidy
go build -o bin/aveloxis ./cmd/aveloxis

# Must use the explicit path — the binary is NOT on your PATH:
./bin/aveloxis version
```

All examples below use `aveloxis` (assumes Option 1). If you used Option 2, replace `aveloxis` with `./bin/aveloxis` everywhere.

### Database Setup

Aveloxis needs a PostgreSQL database. You can use an existing Augur database (Aveloxis creates its own `aveloxis_data` and `aveloxis_ops` schemas and does not touch Augur's schemas) or a fresh one:

**Option A: Use an existing Augur database** — just point `aveloxis.json` at the same host/port/dbname. Aveloxis creates its own schemas and does not touch Augur's.

Create an `aveloxis.json` file by copying [`aveloxis.example.json`](./aveloxis.example.json) and placing your credentials in that file.

**Option B: Create a fresh database** (run in `psql` as a superuser):
```sql
CREATE DATABASE aveloxis;
CREATE USER aveloxis WITH ENCRYPTED PASSWORD 'password';
GRANT ALL PRIVILEGES ON DATABASE aveloxis TO aveloxis;
ALTER DATABASE aveloxis OWNER TO aveloxis;
```

**Option C: Docker** (one command, no psql needed):
```bash
docker run -d --name aveloxis-db -p 5432:5432 \
  -e POSTGRES_DB=aveloxis \
  -e POSTGRES_USER=aveloxis \
  -e POSTGRES_PASSWORD=aveloxis \
  postgres:16
```

Then run migrations:
```bash
aveloxis migrate
```

This creates 187 tables (121 in `aveloxis_data`, 62 in `aveloxis_ops`, 4 in `aveloxis_scan`) with full parity to Augur's schema. All DDL uses `CREATE ... IF NOT EXISTS` and `ON CONFLICT DO NOTHING`, so `migrate` is safe to run repeatedly.

### OAUTH App Setup
You will need a github OAUTH application for login to work on the web view. And there's nothing available without login. You can also use GitLab's OAUTH, or configure both. 

**Example Values for GitHub OAuth**: 
- Homepage URL: https://aveloxis.io (this one is not important)
- Authorization Callback URL: http://localhost:8082/auth/github/callback (This one is important, and if you are running locally this is exactly what you need)

**Example Values for GitLab OAuth:**
- Callback URL: http://localhost:8082/auth/gitlab/callback 

Put those into your `aveloxis.json` file as described in the [Configuration Section](#configuration)

If you are running on bare metal, at this point you are ready to go!
```bash
# Start all three processes in the background, logs to ~/.aveloxis/*.log
aveloxis start all

# Or start individually
# logs to ~/.aveloxis/aveloxis.log
aveloxis start serve
# logs to ~/.aveloxis/web.log
aveloxis start web
# logs to ~/.aveloxis/api.log
aveloxis start api
```

Then you can open the interfaces:
```bash
# Web GUI: login, visualizations, comparison
open http://localhost:8082
# Collection monitor dashboard, requires login
open http://localhost:8082/monitor
# REST API
open http://localhost:8383/api/v1/health
```

## Docker / Podman

Aveloxis runs in containers via Docker Compose or Podman Compose. All instructions below work with either — substitute `podman` for `docker` if you use Podman.

### Step 1: Configure `aveloxis.docker.json`

This file is **required**. It's mounted into all containers as the config file. You must add at least one API key — without keys, the scheduler (`serve`) will refuse to start.

```bash
# An example of the file already exists in the repo — copy, then edit it directly:
cp aveloxis.docker.example.json aveloxis.docker.json
vim aveloxis.docker.json
```

**Minimum changes needed:**

```jsonc
{
  // ... the rest of aveloxis.docker.json, unchanged
  "github": {
    // ... the other github settings, unchanged
    "api_keys": ["ghp_YOUR_GITHUB_TOKEN"]     // ← REQUIRED: at least one PAT
  },
  "web": {
    // ... the other web settings, unchanged
    "dev_mode": true,                         // ← Required for HTTP (no HTTPS)
    "github_client_id": "Iv1.abc123...",      // ← For OAuth login (see below)
    "github_client_secret": "deadbeef..."     // ← For OAuth login (see below)
  }
}
```

**GitHub API token:** Go to [github.com/settings/tokens](https://github.com/settings/tokens) and create a Personal Access Token with `repo` (or `public_repo`) scope. Add it to `github.api_keys`.

**GitHub OAuth app (for web GUI login):** Go to [github.com/settings/developers](https://github.com/settings/developers) → New OAuth App:
- **Homepage URL:** `http://localhost:8082`
- **Authorization callback URL:** `http://localhost:8082/auth/github/callback`

Copy the Client ID and Client Secret into `github_client_id` and `github_client_secret`.

**`dev_mode: true`** is needed because the containers run over plain HTTP. Without it, session cookies are marked `Secure` and browsers won't send them over HTTP, causing login to fail silently.

### Step 2: Start everything

```bash
# Docker
docker compose up -d --build

# Podman
podman compose up -d --build
```

This starts 5 containers:
| Container | Purpose | Port |
|---|---|---|
| `postgres` | PostgreSQL 16 database | 5432 |
| `migrate` | Runs schema migrations, then exits | — |
| `serve` | Collection scheduler | — |
| `web` | Web GUI (OAuth login, visualizations, monitor) | **8082** |
| `api` | REST API (stats, charts, SBOMs) | **8383** |

### Step 3: Open the interfaces

```
http://localhost:8082                # Web GUI (login with GitHub, create groups, add repos)
http://localhost:8082/monitor        # Collection monitor (queue status, repo progress)
http://localhost:8383/api/v1/health  # REST API health check
```

### Adding repos

```bash
# Via CLI, run inside a container
docker compose exec serve aveloxis add-repo https://github.com/chaoss/augur

# Via the web GUI
# Log in at http://localhost:8082, create a group, and add repos through the browser
```

### Managing containers

```bash
# View logs
# Follow scheduler logs
docker compose logs -f serve
# Follow web GUI logs
docker compose logs -f web
# Check migration output
docker compose logs migrate

# Stop, data is preserved in volumes
docker compose down

# Stop AND delete all data, database + clones, which is destructive
docker compose down -v

# Restart with different worker count
AVELOXIS_WORKERS=40 docker compose up -d

# Set a custom database password
AVELOXIS_DB_PASSWORD=secret docker compose up -d
```

### Persistent volumes

| Volume | Contents | Survives `down`? | Destroyed by `down -v`? |
|---|---|---|---|
| `aveloxis-pgdata` | PostgreSQL database (all collected data) | Yes | **Yes** |
| `aveloxis-repos` | Bare git clones for facade/analysis | Yes | **Yes** |

### Build from source

```bash
# Docker
docker build -t aveloxis .

# Podman
podman build -t aveloxis .

# Then use the local image
docker compose up -d --build
```

### Troubleshooting containers

**`serve` exits immediately:**
Check `docker compose logs serve`. The most common cause is missing API keys — you'll see `"no API keys configured for any platform"`. Add at least one key to `aveloxis.docker.json` and restart.

**Web GUI login fails (no error, just redirects back):**
Set `"dev_mode": true` in the `"web"` section of `aveloxis.docker.json`. Without this, session cookies require HTTPS.

**`migrate` fails:**
Check `docker compose logs migrate`. If it says a relation doesn't exist, you may need to rebuild: `docker compose down -v && docker compose up -d --build`.

**Monitor shows no repos:**
Add repos via `docker compose exec serve aveloxis add-repo <url>` or through the web GUI.

## Quick Start for Existing Augur Users

If you already have Augur running with repos and API keys in its database, you can be collecting in four commands:

```bash
# 1. Point Aveloxis at your existing Augur database.
#    Create a minimal config with just the database connection:
cat > aveloxis.json <<'EOF'
{
  "database": {
    "host": "localhost",
    "port": 5432,
    "user": "augur",
    "password": "your-augur-db-password",
    "dbname": "augur",
    "sslmode": "prefer"
  }
}
EOF

# 2. Create the aveloxis_data and aveloxis_ops schemas in your Augur database.
#    This does NOT touch augur_data or augur_operations.
aveloxis migrate

# 3. Copy your API keys from augur_operations.worker_oauth into aveloxis_ops.worker_oauth.
aveloxis add-key --from-augur

# 4. Import your repos from augur_data.repo.
#    Each URL is verified against the forge via HTTP HEAD — dead repos are skipped.
aveloxis add-repo --from-augur

# 5. Start collecting. Open http://localhost:8082/monitor to watch progress.
aveloxis start all
```

After step 3, your keys live in `aveloxis_ops.worker_oauth` and are loaded automatically — no `--augur-keys` flag needed going forward. After step 4, all your verified Augur repos are in the Aveloxis queue and will be collected on the scheduler's priority order.

## Quick Start (Fresh Install)

```bash
# 1. Create a config file
cp aveloxis.example.json aveloxis.json
# Edit aveloxis.json with your database credentials and API tokens
#
# IMPORTANT for local development: set "dev_mode": true in the "web" section
# so session cookies work over plain HTTP, without HTTPS.
# See the "Development Mode" note below.

# 2. Create the database schemas and tables
aveloxis migrate

# 3. Store your API keys in the database
aveloxis add-key ghp_your_github_token --platform github
aveloxis add-key glpat-your_gitlab_token --platform gitlab

# 4. Add repos to the collection queue, CLI method
aveloxis add-repo https://github.com/chaoss/augur https://gitlab.com/fdroid/fdroidclient

# -- OR add repos and orgs through the web GUI after step 5: configure
# OAuth credentials in aveloxis.json, see Configuration, open
# http://localhost:8082, log in with GitHub/GitLab, create a group,
# and add repos or orgs through the UI.

# 5. Start the three processes, logs under ~/.aveloxis/
aveloxis start all

# Open http://localhost:8082, the web GUI, whose first account to sign in is the admin,
# and http://127.0.0.1:5555, the monitor of the scheduler, to watch collection progress.
# A public host: docs/getting-started/deployment.md
```

## Configuration

Create `aveloxis.json` (or copy from `aveloxis.example.json`).

**The canonical reference for every supported `aveloxis.json` field** lives at [`docs/getting-started/configuration.md`](./docs/getting-started/configuration.md) (also rendered at the ReadTheDocs site). That document has the full table — every supported field across every section — including all the v0.18.x REST→GraphQL options (`pr_child_mode`, `listing_mode`, `threading_mode`, `shard_size`), the v0.18.29+ periodic-task cadence knobs (`enrich_interval_minutes`, `search_resolve_interval_minutes`, `affiliation_interval_minutes`), v0.20.0's `shutdown_grace_seconds`, v0.21.0's decoupled scancode worker (`scancode_workers`, `scancode_cadence_days`, `scancode_start_interval_s`, `scancode_clone_dir`, `scancode_shutdown_grace_minutes` — see [`docs/architecture/scancode.md`](./docs/architecture/scancode.md) for the design), and the v0.19.0 Gmail-SMTP `mail` block.

A minimal example to get started; see `aveloxis.example.json` for an all-fields template and the doc above for the full reference:

```json
{
  "database": {
    "host": "localhost",
    "port": 5432,
    "user": "aveloxis",
    "password": "your-password",
    "dbname": "aveloxis",
    "sslmode": "prefer"
  },
  "github": {
    "api_keys": ["ghp_your_token_here"]
  },
  "gitlab": {
    "api_keys": ["glpat-your_token_here"]
  },
  "collection": {
    "workers": 12,
    "repo_clone_dir": "/data/aveloxis-repos"
  },
  "web": {
    "addr": ":8082",
    "base_url": "http://localhost:8082",
    "dev_mode": false,
    "github_client_id": "your-github-oauth-app-client-id",
    "github_client_secret": "your-github-oauth-app-client-secret"
  },
  "log_level": "info"
}
```

The settings most operators tune (defaults shown for reference):

| Field | Default | Notes |
|---|---|---|
| `database.*` | localhost:5432 | PostgreSQL connection. |
| `github.api_keys` / `gitlab.api_keys` | `[]` | Round-robin rotated. Production should prefer the `worker_oauth` table via `aveloxis add-key`. |
| `collection.workers` | `12` | Concurrent collection goroutines. `serve` sizes its connection pool from the scheduler's demand (five connections per worker slot plus every background consumer), capped by the server's budget, or set outright by `database.pool_max_conns` — see `docs/guide/scaling.md`. |
| `collection.days_until_recollect` | `1` | After collection, `due_at = last_collected + days_until_recollect`. |
| `collection.repo_clone_dir` | `$HOME/aveloxis-repos` | Bare clones. Plan TB-scale for large fleets. |
| `collection.pr_child_mode` | `"graphql"` | GraphQL is the default GitHub path (~5× faster, v0.26.0+); set `"rest"` as the escape hatch. |
| `collection.listing_mode` | `"graphql"` | Default since v0.26.0; `"rest"` restores the repo-wide REST issue/PR scans. |
| `collection.threading_mode` | `"single"` | Set to `"sharded"` with `pr_child_mode=graphql` to parallelize large-repo PR batches (v0.18.3+). |
| `collection.matview_rebuild_day` | `"saturday"` | Or `"disabled"` to turn off the weekly 8Knot view rebuild. |
| `collection.supply_chain_refresh_hours` | `24` | Cadence of the three supply-chain views' refresh (seconds each); `0` turns the schedule off (`aveloxis refresh-views --set supply-chain` still works). |
| `web.dev_mode` | `false` | Set `true` for local HTTP development (see Development Mode below): plain-HTTP cookies, and loopback email confirmation links when `mail.site_url` is unset. Never enable in production. |
| `log_level` | `"info"` | `debug` / `info` / `warn` / `error`. |

Every other setting (mail/SMTP, periodic-task cadences, OAuth credentials, shutdown grace, etc.) is documented in [`docs/getting-started/configuration.md`](./docs/getting-started/configuration.md).

### Development Mode

> **If you are developing locally over HTTP** (the typical case), you must set `"dev_mode": true` in the `"web"` section of `aveloxis.json`. Without this, session cookies are marked `Secure` and your browser will refuse to send them over plain `http://localhost`, making login fail silently.
>
> ```json
> "web": {
>   "dev_mode": true,
>   ...
> }
> ```
>
> **Do not enable `dev_mode` in production.** In production, run behind a TLS-terminating reverse proxy (nginx, Caddy) and leave `dev_mode` at its default (`false`) so cookies are only sent over HTTPS. `HttpOnly` is always enabled regardless of this setting.

### API Key Sources and Rotation

Keys are loaded from three sources, merged together:

1. **`aveloxis_ops.worker_oauth`** — always checked. Store keys via `aveloxis add-key`.
2. **`augur_operations.worker_oauth`** — checked when `--augur-keys` flag is set.
3. **`aveloxis.json`** — lowest priority, for standalone deployments without a database pre-populated with keys.

**Startup validation:** `aveloxis serve` and `aveloxis collect` require at least one API key (GitHub or GitLab) to start. If no keys are found in any source, the process exits with a clear error message. If keys are found for only one platform, a warning is logged but the process continues (repos for the unconfigured platform will not be collected). If key loading fails (e.g., database connection error), the error is logged at ERROR level.

**Key rotation:** All keys are rotated via round-robin so every key's rate limit is fully utilized. When a key's remaining requests drop to the buffer threshold (default: 15), it's skipped until its rate-limit window resets. With N tokens at 5000 req/hr each, total throughput is N * ~4985 req/hr. For example, 74 tokens give ~368K lookups/hour. Keys that return 401 (bad credentials) are permanently invalidated.

## Commands

### `aveloxis serve` — Run the collection scheduler

Starts the long-running scheduler that continuously collects repos from the queue. Uses the **staged collection pipeline** (see Architecture). The monitor dashboard is integrated into `aveloxis web` at `/monitor`.

```bash
aveloxis serve
```

```text
Flags:
  --workers int      Concurrent collection workers. When the flag is not set,
                     serve uses collection.workers from aveloxis.json (default 12).
  --augur-keys       Load API keys from Augur's worker_oauth table
```

The scheduler uses a **Postgres-backed priority queue** (`aveloxis_ops.collection_queue`). Jobs are claimed atomically with `SELECT ... FOR UPDATE SKIP LOCKED`, so multiple Aveloxis instances can share the same queue for horizontal scaling. No Redis, no RabbitMQ, no Celery.

**Restart/resume:** Aveloxis is safe to stop and restart at any time. On shutdown (`Ctrl-C` / `SIGTERM` / `pkill aveloxis`), in-flight API calls and statements are cancelled at once; workers get up to `collection.shutdown_grace_seconds` to unwind (a completion reached at the cancel is stamped on a retry bounded by half the grace, at most 5 s), then all queue locks are released so repos go back to `queued` immediately. On startup, it automatically:
- Reclaims the locks a previous serve left behind, whatever their age (except a still-running `heal-collection-gaps`' parked rows), then any stale lock
- Drains any leftover staged data from the interrupted run into relational tables in the background (so you don't lose what was already fetched from the API) while collection resumes at once
- Repos that were mid-collection resume from the beginning of their current collection cycle, but data already in the relational tables is upserted (duplicates are harmless)

### `aveloxis web` — Start the web GUI

Starts the web GUI for group management with OAuth login. Users can log in via GitHub or GitLab, create groups, and add repositories or entire organizations to those groups for collection.

```bash
aveloxis web
```

No flags -- all configuration comes from the `web` section of `aveloxis.json` (see Configuration below). Default listen address is `:8082`.

Requires OAuth app credentials in `aveloxis.json`. Create a GitHub OAuth app at [https://github.com/settings/developers](https://github.com/settings/developers) or a GitLab OAuth app at [https://gitlab.com/-/profile/applications](https://gitlab.com/-/profile/applications). Set the callback URL to `{web.base_url}/auth/github/callback` or `{web.base_url}/auth/gitlab/callback` respectively.

### `aveloxis collect` — One-shot collection (no queue)

For ad-hoc collection of specific repos without the scheduler. Since v0.26.2 this delegates to the same **staged collection pipeline** `serve` uses (staging → processing), so one-shot runs and scheduled runs produce identical data. Best for testing or collecting a handful of repos.

```bash
# Incremental, only data since last collection window
aveloxis collect https://github.com/chaoss/augur

# Full historical collection
aveloxis collect --full https://github.com/chaoss/augur

# Multiple repos, mixed platforms
aveloxis collect \
  https://github.com/torvalds/linux \
  https://gitlab.com/fdroid/fdroidclient
```

```text
Flags:
  --full             Full historical collection (ignore the stored last_collected)
  --augur-keys       Load API keys from Augur's worker_oauth table
  --analysis         After each repository's collection, also run dependency
                     analysis, SBOMs and the vulnerability scan
```

### `aveloxis add-repo` — Add repos to the queue

```bash
# Add at default priority, 100
aveloxis add-repo https://github.com/chaoss/augur

# Add at high priority, where a lower number is collected sooner
aveloxis add-repo --priority 10 https://gitlab.com/gitlab-org/gitlab

# Add multiple repos at once
aveloxis add-repo \
  https://github.com/torvalds/linux \
  https://github.com/curl/curl \
  https://gitlab.com/fdroid/fdroidclient

# Import all repos from an existing Augur installation, checking that each URL is alive
aveloxis add-repo --from-augur
```

Platform is auto-detected from the URL. GitLab nested subgroups are supported:
```
https://gitlab.com/group/subgroup/project  ->  owner="group/subgroup", repo="project"
```

A self-hosted GitLab instance is collected when it is the configured instance: a repository URL under `gitlab.base_url`'s web URL is GitLab whatever its host name says. A GitLab URL on any other host (gitlab.com included, when the configured instance is self-hosted) is stored as a generic git repository and collected git-only, since its users are numbered by another server; one GitLab server per deployment until a later release adds `gitlab.instances`.

### `aveloxis add-key` — Store API keys

```bash
# Store a GitHub token
aveloxis add-key ghp_your_github_token --platform github

# Store a GitLab token
aveloxis add-key glpat-your_gitlab_token --platform gitlab

# Bulk import all keys from Augur, duplicates are skipped
aveloxis add-key --from-augur
```

### `aveloxis prioritize` — Push a repo to the top

```bash
aveloxis prioritize https://github.com/chaoss/augur
```

Sets priority to 0 and due time to now. The scheduler will collect this repo next.

Also available via the monitor dashboard's "Boost" button at `/monitor`, or by clicking "Boost" next to any queued repo.

### `aveloxis recollect` — Flag a repo for full (since=zero) re-collection

```bash
aveloxis recollect https://github.com/chaoss/augur
# batch
aveloxis recollect https://github.com/a/b https://github.com/c/d
```

Sets `force_full_collect` on the named repos' queue rows. On each repo's next scheduler cycle the collector ignores `last_collected` and re-collects from the beginning of time; the flag clears itself on successful completion. Use this after a bugfix that invalidates collected data, or when you want to make sure a specific repo is fully refreshed.

The scheduler also sets this flag **automatically** when a full collection or gap fill ends with a GraphQL PR batch error class (stream CANCEL, validation timeout, retry exhaustion), or for a GitLab repository on a host that is not the configured instance, so that the next pass backfills whatever the failed batch missed. An incremental collection is not flagged since 0.29.339: its job fails and the same window is listed again. See [docs/guide/troubleshooting.md](docs/guide/troubleshooting.md) for details.

Combine with `aveloxis prioritize <url>` if you want the re-collection to start immediately rather than on the repo's normal cycle.

### `aveloxis migrate` — Set up the database schema

```bash
aveloxis migrate
```

Creates 187 tables across three PostgreSQL schemas, plus 20 8Knot materialized views when `collection.materialized_views` is enabled (the default) and, on every deployment, the three supply-chain views the GUI reads:
- **`aveloxis_data`** (121 tables + 23 materialized views) — all collected data plus analytics views
- **`aveloxis_ops`** (62 tables) — operational tables: collection queue, JSONB staging store, collection status, API credentials, users/auth, config, worker state
- **`aveloxis_scan`** (4 tables) — scancode per-file license/copyright results and history
- **`aveloxis_augur_data`** (6 views) — Augur compatibility layer for 8Knot. Contains views that alias Aveloxis column names to Augur conventions (e.g., `star_count` → `stars_count`, `pr_number` → `pr_src_number`). Only tables with column name differences have views here; identical tables resolve via search_path fallback to `aveloxis_data`.

Safe to run repeatedly. Does not touch Augur schemas if sharing a database. Also creates the 20 8Knot materialized views (when `collection.materialized_views` is enabled, the default) and re-creates the three supply-chain views from their Go definition (always, with or without `--skip-views`; seconds) and runs a data cleanup pass that fixes any garbage timestamps (e.g., year 0001 BC from uninitialized fields) by setting them to NULL.

**8Knot integration:** Set `AUGUR_SCHEMA=aveloxis_augur_data,aveloxis_data` (no space after comma) in 8Knot's `.env`. The two-schema search path resolves Augur-named columns from `aveloxis_augur_data` first, then falls through to `aveloxis_data` for tables with identical schemas. For existing Augur databases, use `AUGUR_SCHEMA=augur_data` as before — the compatibility schema is not needed.

### `aveloxis refresh-views` — Refresh materialized views

```bash
aveloxis refresh-views
```

Manually refreshes the materialized views: `--set all` (default), `--set 8knot` (the 20 views used by [8Knot](https://github.com/oss-aspen/8Knot) and other analytics tools) or `--set supply-chain` (the three views the GUI's dependencies page reads; seconds). Uses `REFRESH MATERIALIZED VIEW CONCURRENTLY` where unique indexes exist (doesn't block reads). `aveloxis serve` refreshes the 8Knot set weekly (default Saturday; `collection.matview_rebuild_day`, or `"disabled"`) and the supply-chain views every `collection.supply_chain_refresh_hours` (default 24; `0` turns that schedule off). A refresh keeps each view's definition; a release that changes an 8Knot view needs a plain `aveloxis migrate`, which re-creates that set, while every migrate re-creates the supply-chain views. A set the database does not have (no 8Knot views on a deployment with `collection.materialized_views` set to `false`) is said so and skipped.

### `aveloxis install-tools` — Install all optional analysis tools

```bash
aveloxis install-tools
```

Installs all optional third-party tools used by Aveloxis. Each tool is independently optional — if not installed, its analysis phase is silently skipped.

| Tool | Install command | Purpose |
|---|---|---|
| [scc](https://github.com/boyter/scc) | `go install github.com/boyter/scc/v4@v4.1.1-0.20261108043418-62ac0b03d79a` | Code complexity analysis — populates `repo_labor` with lines of code, comments, blanks, and complexity per file per language. Pinned to the version Aveloxis validates (scc's master at commit 62ac0b03, which reports `4.2.0 (beta)`); each row records the scc that produced it in `data_source` (`scc 4.2.0 (beta)`; `scc` for rows written before 0.29.144) |
| [scorecard](https://github.com/ossf/scorecard) | `go install github.com/ossf/scorecard/v5/cmd/scorecard@latest` | OpenSSF Scorecard — evaluates security practices (Code-Review, Maintained, Vulnerabilities, etc.) and populates `repo_deps_scorecard` |
| [scancode](https://github.com/aboutcode-org/scancode-toolkit) | `pipx install scancode-toolkit-mini` (+ `pipx inject --force scancode-toolkit-mini 'pluggy<1.7'` and `pipx inject scancode-toolkit-mini typecode-libmagic`) | Per-file license and copyright detection — populates `aveloxis_scan.scancode_file_results` with SPDX license expressions, copyrights, holders, and package data. Runs on its own decoupled worker pool every 180 days per repo (`scancode_cadence_days`). Requires Python 3.10+ and libmagic (`brew install libmagic` on macOS, `apt-get install libmagic1` on Debian/Ubuntu). |

Tools that are already installed are skipped. The command verifies each tool is on PATH after installation, and that scancode starts (`scancode --version`), whether it was just installed or already there; it exits non-zero if either check fails.

**Automatic updates:** On scheduler startup, Aveloxis checks if it has been more than 30 days since the last tool update. If so, it updates each installed tool (the pinned `go install` above for scc, so every host runs the validated version, the latest release tarball for scorecard, `pipx upgrade` + the `pluggy<1.7` bound + libmagic re-inject for scancode). Only tools already on PATH are updated — missing tools are not auto-installed. `aveloxis upgrade-tools` runs the same update pass on demand. The check timestamp is stored at `~/.aveloxis-tool-check`.

### `aveloxis start` — Start background processes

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

Launches the specified component(s) as detached background processes. Output is appended to log files in `~/.aveloxis/`. PID files are written to `~/.aveloxis/aveloxis-{serve,web,api,scancode-worker}.pid` for reliable process tracking. If a component is already running, the command reports it and skips the launch.

### `aveloxis stop` — Stop background processes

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

Sends SIGTERM to the specified component(s) using PID files in `~/.aveloxis/`. For `serve`: in-flight API calls and statements are cancelled at once; workers get up to `collection.shutdown_grace_seconds` (default 10) to unwind (a completion reached at the cancel is stamped on a retry bounded by half the grace, at most 5 s), then queue locks are released; staging data is preserved. For `web` and `api`: the listener closes, in-flight requests get 10 s to finish, then the pool closes. The scancode worker has its own bounds (`collection.scancode_shutdown_grace_minutes`; see [docs/architecture/scancode.md §6](./docs/architecture/scancode.md#6-graceful-shutdown)). PID files are removed after a successful stop or when they are stale (process no longer running); a file the command could not read, whose process it could not signal, or that it could not remove (the message carries the error) is left in place for you to inspect; a stale file another `start` replaced meanwhile is left to that start.

### `aveloxis sbom` — Generate Software Bill of Materials

Generates a [CycloneDX](https://cyclonedx.org/) 1.7 or [SPDX](https://spdx.dev/) 2.3 SBOM from the dependency data collected for a repository. The repo must have been collected with dependency/libyear analysis (runs automatically during `aveloxis serve`).

```bash
# Generate CycloneDX JSON to stdout
aveloxis sbom 42

# Generate SPDX JSON
aveloxis sbom 42 --format spdx

# Write to file
aveloxis sbom 42 -o sbom.json

# Store in database, repo_sbom_scans table
aveloxis sbom 42 --store

# Both file and database
aveloxis sbom 42 -o sbom.json --store

Flags:
  --format string   Output format: cyclonedx or spdx (default "cyclonedx")
  -o, --output      Write to file instead of stdout
  --store           Also store the SBOM in repo_sbom_scans table
```

**What's in the SBOM:**

| Format | Contents |
|---|---|
| **CycloneDX 1.7** | bomFormat, specVersion, tool metadata (aveloxis), root component with `evidence.licenses` (concluded from ScanCode source analysis) and `evidence.copyright` (detected holders), all dependencies as library components with purl, version, license, and a scope that follows the dependency's real role (runtime → `required`, optional/peer → `optional`, dev/test/build → `excluded`) |
| **SPDX 2.3** | CC0-1.0 data license, root package with `licenseConcluded` from ScanCode source analysis (vs. `licenseDeclared` from registry), `copyrightText` from detected holders, all dependencies as packages with purl external refs, and scope-typed relationships (`DEPENDS_ON` for runtime; `DEV_`/`TEST_`/`BUILD_`/`OPTIONAL_DEPENDENCY_OF` and `PROVIDED_DEPENDENCY_OF` for the rest) |

Both formats support `?scope=runtime` (only the shipped surface) and `?vulns=1` (annotate with the repo's current unresolved findings — CycloneDX via its native vulnerabilities array, SPDX via SECURITY/advisory external references).

**License capture** from 13 package registries:

| Registry | Ecosystem | License source |
|---|---|---|
| npm | JavaScript | `license` field from `npm view` JSON |
| PyPI | Python | `info.license` from pypi.org API |
| crates.io | Rust | `license` field from crates.io version data |
| RubyGems | Ruby | `licenses` array from rubygems.org API |
| Go proxy | Go | Not available from proxy (would need pkg.go.dev) |
| Maven Central | Java/Scala | `timestamp` from search API |
| Packagist | PHP | `license` array from repo.packagist.org API |
| Hex.pm | Elixir | `licenses` from hex.pm API |
| NuGet | .NET | `licenseExpression` from nuget.org registration API |
| pub.dev | Dart/Flutter | From pub.dev API |
| Hackage | Haskell | Upload time from hackage.haskell.org |
| GitHub Releases | Swift (SwiftPM) | Via GitHub releases API (no central registry) |
| CRAN (via crandb) | R | `License` field of the latest version, from crandb.r-pkg.org (CRAN has no JSON interface); CRAN's licence names are given their SPDX form where one is not in doubt |

**Package URLs (purl)** are generated for each dependency following the [purl spec](https://github.com/package-url/purl-spec): `pkg:npm/express@4.18.0`, `pkg:pypi/flask@2.3.0`, `pkg:golang/github.com/spf13/cobra@1.8.1`, `pkg:cargo/serde@1.0`, `pkg:gem/rails@7.0`, `pkg:maven/junit/junit@4.13`, `pkg:composer/laravel/framework@10.0`, `pkg:hex/phoenix@1.7.0`, `pkg:nuget/Newtonsoft.Json@13.0.3`, `pkg:pub/http@0.13.6`, `pkg:hackage/aeson@2.0`.

## Monitoring Dashboard

The monitor dashboard is integrated into the web GUI at `/monitor` (requires login). It shows:

- Queue statistics (total, queued, collecting)
- Every repo with: status, priority, due time, last run duration
- **Gathered vs Metadata columns**: Gathered Issues, Meta Issues, Gathered PRs, Meta PRs, Gathered Commits, Meta Commits — so you can see collection completeness at a glance
- A **Boost** button to push any queued repo to the top
- Pagination at 200 repos per page
- Auto-refreshes every 60 seconds by default (configurable via `monitor.refresh_seconds`)

Navigate to the monitor from any page via the "Monitor" link in the top nav bar.

### REST API (`aveloxis api`)

Separate process (default `127.0.0.1:8383`). Start alongside `serve` and `web`.

The API has grown far past this README. Every operation is in the OpenAPI 3.1 document [`docs/api/openapi.yaml`](docs/api/openapi.yaml), rendered as the reference in [`docs/api/`](docs/api/index.md) with the design conventions (`scripts/openapi_routes_test.go` keeps it equal to the registered routes); [`docs/guide/api.md`](docs/guide/api.md) is the narrative guide. Families:

| Family | Highlights |
|---|---|
| Repo data | `/repos/{id}/stats` (gathered vs metadata, gone state), batch `/repos/stats?ids=` (≤500 ids), `/timeseries`, `/licenses` (+ drill-down via `/deps?license=`), `/scancode-files`, `/scorecard`, `/vulnerabilities` (kind/scope/resolution labels, `introduced_by` chains, `scanned_at`), `/sbom?format=cyclonedx\|spdx` (`?vulns=1` annotation, real dependency graphs) |
| Contributors | `/repos/{id}/contributors/top`, `/contributors/elsewhere`, `/contributions/{identities,affiliations,coverage}`, `/contributors/{id}/activity` |
| Analytics | `/metrics` catalog (CHAOSS-derived), `/compare` + `/compare/snapshot` (≤7 entities, orgs included), `/entities/search`, ~30 Augur-swagger-compatible metric routes |
| Workspace | `/me`, `/groups`, `/home/repos`, `/home/new-repos`, `/collections`, repo + collection stars, `/admin/*` (users, approvals, monitor) |
| Auth & limits | Bearer session tokens (minted by the web process at `/auth/token`), per-user repo scope, per-IP rate limiting + daily quota, CORS allowlist; `/api/v1/health` and `/api/v1/public/stats` are the only unauthenticated routes |

## Web GUI

The web GUI (`aveloxis web`) provides a browser-based interface for managing repository groups with OAuth authentication.

- **OAuth login flow:** Users authenticate via GitHub or GitLab OAuth apps. The login redirects to the provider's authorization page, then back to the callback URL with an auth code that is exchanged for an access token. The token is used to fetch the user's profile (login, email, avatar).
- **Group management:** Authenticated users create named groups and add repos or entire GitHub orgs / GitLab groups. Repos are automatically queued for collection. GitLab parity: a GitLab group is enumerated like a GitHub organization — by its full path, subgroups included, on the configured `gitlab.base_url` instance when GitLab API keys exist (0.29.100) — with one difference: a project shared into the group from another namespace is not added (GitHub has no equivalent); add it by its own URL.
- **Bulk repo paste:** The add-repo form accepts a textarea with line-delimited URLs — paste a list and they're all added at once.
- **Gathered vs metadata stats:** Each repo shows Gathered Issues, Meta Issues, Gathered PRs, Meta PRs, Gathered Commits, Meta Commits — collection completeness at a glance.
- **SBOM download:** CDX and SPDX download buttons per repo, generating SBOMs on-the-fly. Authenticated users only.
- **Breadcrumb navigation:** Home / Group Name hierarchy. 25-per-page pagination with 5-page sliding window and case-insensitive search.
- **Org tracking:** When a user adds an org, a scheduler task scans it every 4 hours, discovers new repos, and queues them automatically.
- **URL validation:** All URLs are validated before adding. GitHub and GitLab URLs require owner/repo path. Other URLs are accepted as git-only repos.
- **Session management:** sessions are rows of the database (hashed; 24-hour expiry). Restarting `aveloxis web` signs nobody out; signing out ends the API tokens that sign-in minted.

The web GUI runs as a separate process from `aveloxis serve` — they share the same database but do not need to run on the same host. **Note:** `aveloxis web` does NOT run migrations. Use `aveloxis migrate` or `aveloxis serve` for that.

### Interactive Visualizations

The web GUI includes built-in interactive visualizations powered by [Chart.js](https://www.chartjs.org/), served by the web process itself (vendored since 0.29.102; no CDN, no build step). Requires the REST API (`aveloxis api`) to be running alongside `aveloxis web`.

**Repository detail page** — clicking a repo name in a group opens `/groups/{gid}/repos/{rid}` with:
- **4 weekly time-series charts:** Commits/week, PRs Opened/week, PRs Merged/week, Issues/week (last 2 years by default)
- **Summary stat cards:** Issues, PRs, Commits, Vulnerabilities (critical count highlighted)
- **Dependency license table:** All licenses in the project's dependency tree with counts and OSI compliance indicators (checkmark for [OSI-approved](https://opensource.org/licenses/) licenses, per the SPDX license list's `isOsiApproved`). A dual license such as `MIT OR Apache-2.0` is approved when any of its options is; an `AND` needs every term. Every option must be a recognized license: a string with free text in it (`MIT OR proprietary`) is not read as an expression, so it is not approved. A `LicenseRef-` option counts as recognized (`MIT OR LicenseRef-Proprietary` is approved through MIT). `MIT/Apache-2.0`, `Apache-2.0 OR MIT` and `MIT OR Apache-2.0` are one row.
- **Source code license table:** Per-file license detections from ScanCode with SPDX expressions, file counts, OSI compliance, and copyright holders list
- **SBOM download buttons:** CycloneDX 1.7 and SPDX 2.3

**Comparison page** (`/compare`) — accessible from the dashboard home page:
- **Search any repo** in the database via autocomplete
- **Select up to 5 repos** — each shown as a color-coded tag
- **Two comparison modes:**
  - **Raw Counts** — actual weekly values, best for repos of similar size
  - **Z-Score** — values as standard deviations from the mean, best for comparing trends while explicitly controlling for community size differences
- **4 overlaid charts** with mode toggle, one per metric
- **URL-shareable:** `/compare?repos=1,2,3` pre-populates the selection

The design follows the [GHData/CHAOSS visualization principles](https://wiki.linuxfoundation.org/oss-health-metrics/start): temporal context for all data, cross-project comparison with normalization, and rapid iteration.

## Generic Git Repository Support

Aveloxis can collect data from any git-hosted repository, not just GitHub and GitLab. When a user enters a URL that doesn't match `github.com` or `gitlab.com` (e.g., `https://git.kernel.org/pub/scm/linux/kernel/git/torvalds/linux.git`), it is accepted as a **git-only** repository.

**What's collected for git-only repos:**
- Git commits (bare clone + `git log --numstat` on the default branch) — full commit history with per-file stats
- Commit messages and parent relationships
- Dependencies (from manifest files in the checkout)
- Libyear (dependency age from package registries)
- Code complexity (scc)
- OpenSSF Scorecard
- SBOM generation (CycloneDX + SPDX)

**What's NOT collected** (requires a forge API):
- Issues, pull requests, events, messages, releases, repo info metadata
- Contributors (from API). Commit authors are stored with the name and email from the git log and are not linked to a forge account.

**Commit author resolution for git-only repos:** The commit author resolution phase runs for GitHub repositories only. It is skipped for git-only repositories and for GitLab repositories, so their commits keep the author name and email from the git log and are not linked to a forge account.

**In the web GUI:** Git-only repos are marked with a purple **Git-only** badge in the repository list.

**URL validation:** All URLs entered in the web GUI are validated. GitHub and GitLab URLs must have an owner/repo path. Other URLs are accepted if they have a valid host and path structure — the scheduler will attempt to clone them and report an error if cloning fails.

## Architecture

### Collection Pipelines

Aveloxis has one collection pipeline — the **staged pipeline** — used by both `aveloxis serve` (scheduled) and `aveloxis collect` (one-shot).

#### Staged Pipeline (`serve`)

Designed for 400K+ repos. Eliminates database contention on the contributors table by decoupling API collection from relational persistence:

**Prelim phase:** Before any data collection, each repo's URL is checked with an HTTP HEAD request. If the URL redirects (repo was renamed or transferred):
- If the new URL already exists in our database: the old repo is marked as a duplicate and dequeued. This prevents collecting the same repo twice.
- If the new URL is new: the old repo's URL is updated to the canonical URL, and all stored URLs in issues, PRs, reviews, releases are bulk-updated via `REPLACE()` to reflect the new org/repo path.
- If the URL returns 404/410/451: the repo is skipped as gone (deleted, private, or legally blocked).

**Phase 1 — Collect (fast, no contention):** Raw API responses are written to a JSONB staging table (`aveloxis_ops.staging`). No FK lookups, no contributor resolution. Multiple workers can blast data concurrently with zero contention on any relational table. Issues and PRs are staged as **envelope types** that bundle the parent entity with all its children (labels, assignees, reviewers, reviews, commits, files, head/base metadata) in a single JSONB row. Data is collected in this order:

1. Repo info, releases, clone/traffic stats (collected first for commit count metadata)
2. Contributors (seed from member/contributor lists)
3. Issues + labels + assignees (bundled per issue)
4. Pull requests + all children (bundled per PR)
5. Events (issue + PR)
6. Messages (issue comments, PR comments, inline review comments)

For repos with **>10,000 commits** (detected from repo_info metadata), steps 3-5 run in **parallel** across 3 goroutines (each with its own staging writer), then messages are collected after all three complete.

**Heartbeat locking:** During staged collection, workers send heartbeats every 30 seconds (`HeartbeatJob`) to update `locked_at`. This prevents `RecoverStaleLocks` (1-hour timeout) from stealing active jobs on large repos that take hours to collect. Without heartbeats, the stale lock recovery would repeatedly reclaim the lock and purge accumulated staging data.

**Phase 2 — Process (single-threaded per repo):** Staged data is drained in 500-row batches by entity type, in dependency order (contributors first, then issues, then PRs, then events/messages, then metadata). Contributors are resolved in bulk with an in-memory write-through cache (platform ID -> email -> login deduplication). When an envelope is processed, the parent is upserted first to obtain its database ID, then all bundled children are upserted using that ID.

- **Review messages**: PR review bodies are stored in the `messages` table with a link in `pull_request_review_message_ref` — the same bridge-table pattern used for issue comments (`issue_message_ref`) and PR comments (`pull_request_message_ref`). Only reviews with non-empty bodies get a message row.
- **Repo info rotation**: Before inserting a new `repo_info` snapshot, the previous snapshot is moved to `repo_info_history`, preserving all metadata columns. The main `repo_info` table always has only the latest data per repo.
- **Repo info source**: GitHub uses a GraphQL query that returns PR/issue/commit counts, community profile files (CONTRIBUTING.md, CHANGELOG.md, CODE_OF_CONDUCT.md, SECURITY.md), license, and archive status in one API call. GitLab uses REST (`/projects/{id}?statistics=true`) plus `/issues_statistics` for issue breakdowns and per-state MR counts via `X-Total` headers.

**Phase 2b — Gap fill:** After processing, gathered issue/PR counts are compared against `repo_info` metadata. If the gap exceeds 5%, all issue/PR numbers are listed from the API and diffed against collected numbers in the database. Only the specific missing items are fetched, plus 2 already-collected items on each side of each gap to verify their associated data (comments, events, reviews) is complete. Handles multiple distinct gaps per repo. This catches incomplete collections from any cause — interrupted runs, API errors, rate limit exhaustion.

**Phase 2c — Contributor enrichment:** Thin contributor records (missing company/location from the basic Contributors API or lazy resolution) are enriched by calling `GET /users/{login}` for full profile data (company, location, email, name, created_at). Up to 500 contributors per pass — over multiple collection cycles, all contributors eventually get enriched.

**Phase 3 — Facade (git):** After API data is processed, the repo is cloned as a bare repo (or fetched if a clone already exists). `git log --numstat` is run on the **default branch only** (via `git symbolic-ref HEAD`), so the gathered commit count matches the forge's metadata count. For each commit:
- Per-file rows are inserted into `commits` (one row per file touched per commit, matching Augur's model)
- Parent-child relationships are inserted into `commit_parents`
- Commit messages are inserted into `commit_messages`
- **Whitespace analysis** (Augur-parity): blank-line and reformat-only changes are measured per commit into `cmt_whitespace`, with `cmt_added`/`cmt_removed` adjusted to Augur's semantics
- **Contributor affiliations** are resolved: email domains are matched against the `contributor_affiliations` table to populate `cmt_author_affiliation` and `cmt_committer_affiliation`
- After all commits are inserted, **Facade aggregates** are computed: `dm_repo_annual`, `dm_repo_monthly`, `dm_repo_weekly` (and their repo_group counterparts) are refreshed by aggregating commit data by email, affiliation, and time period

**Phase 4 — Analysis (on-demand full clone):** A temporary full checkout is created from the bare clone (local, no network). Five analysis phases run against it, then the checkout is retained for scorecard before deletion:

1. **Dependency scanning** (`repo_dependencies`): walks the checkout for manifest files across 14 ecosystems — JavaScript (package.json), Python (requirements.txt, pyproject.toml, Pipfile), Go (go.mod), Rust (Cargo.toml), Ruby (Gemfile), Java/Kotlin (pom.xml, build.gradle, build.gradle.kts), PHP (composer.json), Elixir (mix.exs), Swift (Package.swift), Dart (pubspec.yaml), Scala (build.sbt), .NET (*.csproj, *.fsproj, *.vbproj, packages.config, Directory.Packages.props), Haskell (package.yaml), C/C++ (Makefile, CMakeLists.txt). Extracts dependency names and counts. Additionally, 19 lockfile formats (package-lock, yarn incl. berry, pnpm, poetry, Cargo.lock, Gemfile.lock, composer.lock, and more) are parsed for locked versions, the **transitive dependency closure**, and parent→child dependency edges (`vuln_scan_transitive`, default on since v0.27.136) — feeding exact-version vulnerability matching, `introduced_by` chains, and real dependency graphs in SBOMs.
2. **Libyear** (`repo_deps_libyear`): for each versioned dependency, queries its package registry (npm, PyPI, Go proxy, crates.io, RubyGems, Maven Central, Packagist, Hex.pm, NuGet, pub.dev, Hackage, CRAN, SwiftPM/GitHub) to compare the current version against the latest. Calculates libyear = (latest_release_date - current_release_date) / 365.
3. **Code complexity** (`repo_labor`): if `scc` is installed, runs `scc -f json --by-file` to get per-file metrics — programming language, total lines, code lines, comment lines, blank lines, and complexity. Install via `aveloxis install-tools`.
4. **ScanCode license/copyright detection** (`aveloxis_scan.scancode_file_results`): runs on its **own decoupled worker pool** (v0.21.0), not inside the per-repo pipeline — each repo is scanned from a fresh shallow clone every 180 days (`scancode_cadence_days`), with crash recovery, adaptive timeouts, and failure backoff. Detects per-file licenses (SPDX expressions), copyrights, holders, and packages; results stored in the dedicated `aveloxis_scan` schema with history rotation. Install via `aveloxis install-tools` (requires Python 3.10+).
5. **OpenSSF Scorecard** (`repo_deps_scorecard`): if the `scorecard` binary is installed, GitHub repos run **remote-first** (`--repo`, 18 checks, multi-token round-robin) with automatic fallback to `--local` against the checkout when no remote result is stored (a local result never replaces a remote one); GitLab and generic-git repos run local-only (11 checks). A repository whose scorecard run keeps ending at the time limit with nothing stored is tried less often: the wait before the next try grows to at most 30 days (`skip_reason=backoff` on the phase line), and it is never given up on. Each check (Code-Review, Maintained, Vulnerabilities, etc.) is stored with its score, reason, and details as JSONB. Previous results are rotated to `repo_deps_scorecard_history`. Install via `aveloxis install-tools`.

**Phase 5 — Commit Author Resolution (GitHub only):** After facade completes, resolves git commit author emails to GitHub user accounts. This is the Go implementation of the [augur-contributor-resolver](https://github.com/aveloxis/augur-contributor-resolver) scripts. Resolution strategy, cheapest first:

1. **Noreply email parse** (free) — `12345+user@users.noreply.github.com` extracts login and `gh_user_id` directly from the email format
2. **Database lookup** — checks `contributors` (cntrb_email, cntrb_canonical) and `contributors_aliases` (alias_email)
3. **GitHub Commits API** — `GET /repos/{owner}/{repo}/commits/{sha}` names the GitHub account linked to the commit's **author**. Only that account is taken, and only its login and user id are kept from the answer
4. **GitHub Search API** — `GET /search/users?q=email+in:email`, then, when that finds no one, the commit search `GET /search/commits?q=author-email:email`

Two rules since 0.30.5:

- **A commit is credited only to its author's account.** Until 0.30.5, when GitHub named no account for a commit's author, the commit was credited to the account that committed it, if GitHub named one: the account GitHub commits web edits and merges with, a mirror bot, a maintainer who applied a patch. Now such a commit goes on to step 4 and stays unresolved when the searches find no one. Attributions stored before 0.30.5 are not changed.
- **An address GitHub has no account for is held for 30 days.** When step 3 answers that no account is linked to the commit's author, and step 4 finds no one for the address (or GitHub answers that the address cannot be searched), the address is recorded with the time in `unresolved_commit_emails.last_tried_at`. While that time is less than 30 days old, steps 3 and 4 are skipped for the address. Steps 1 and 2 still run first at every collection. A commit lookup that answers 404, and a search that was refused or failed for another reason, do not start a hold. An author who links the address to an account during a hold is credited through steps 3 and 4 only after the hold ends, at the next collection of a repository that still has an unresolved commit of the address. There is no setting for the 30 days. A hold is not a promise that an address is asked about once in 30 days: [contributor resolution](docs/architecture/contributor-resolution.md#the-unresolved-address-hold-0305) lists the cases in which it is asked about sooner.

This phase does not run for GitLab repositories or for git-only repositories: their commits are not resolved to forge accounts, so none was ever credited to a committer. See [contributor resolution](docs/architecture/contributor-resolution.md) for the exact rules.

For each resolved commit author:
- `cmt_author_platform_username` is set on all commit rows with that hash
- The contributor row is created/updated with the deterministic `GithubUUID` (Augur-compatible). It gets the account's login and user id; five profile columns (`gh_node_id`, `gh_avatar_url`, `gh_url`, `gh_html_url`, `gh_type`) are filled where they are empty, from the account's identity row when it has one
- Login renames are detected (same `gh_user_id`, different login) and the contributor's `gh_login` is updated
- An alias is created in `contributors_aliases` linking the commit email to the contributor
- After all commits are resolved, a bulk SQL backfill sets `cmt_ght_author_id` by joining `cmt_author_platform_username` to `contributors.gh_login`

**Phase 6 — Canonical Email Enrichment:** For contributors that have `gh_login` but no `cntrb_canonical`, calls `GET /users/{login}` to get their profile email and sets `cntrb_canonical`.

**Phase 7 — SBOM Generation:** Both CycloneDX 1.7 and SPDX 2.3 SBOMs are generated from the `repo_deps_libyear` data and stored in `repo_sbom_scans` with format metadata. SBOMs include dependency names, versions, licenses, and package URLs from all 13 registries. Available for download via the web GUI or REST API.

**Phase 8 — Vulnerability Scanning (OSV.dev):** All dependencies with package URLs (purls) are batch-queried against the [OSV.dev](https://osv.dev) API to identify known vulnerabilities. Findings carry three distinguishing labels: `dependency_kind` (a problem in the project's own releases, in a direct dependency, or anywhere in the transitive lockfile closure), `dependency_scope` (shipped runtime code vs dev/test/build tooling), and `version_resolution` (whether the exact affected version is known or only a declared range floor — a finding is never presented as more certain than the evidence supports). OSV aggregates data from NVD (CVEs), GitHub Advisory Database (GHSA), PyPI advisories, RustSec, Go Vulnerability Database, and OSS-Fuzz — providing comprehensive coverage across all supported ecosystems. Results are stored in `repo_deps_vulnerabilities` with:
- Vulnerability ID (GHSA, PYSEC, RUSTSEC, GO, etc.) and CVE cross-reference
- CVSS severity and score (approximated from vector)
- Affected and fixed version ranges
- Summary, details, and reference URLs
- Source attribution

The OSV.dev batch endpoint (`POST /v1/querybatch`) accepts purls natively — no CPE mapping needed. No API key required. NIST NVD is not queried directly because it uses CPE identifiers where the vendor field is unpredictable from package names alone.

**Periodic — Contributor Breadth:** Every 15 minutes (`breadth_interval_minutes`), the scheduler runs the breadth worker which calls `GET /users/{login}/events` for each contributor to discover their activity in repos outside the tracked set. Each event (PushEvent, PullRequestEvent, IssuesEvent, etc.) is stored in `contributor_repo`, mapping contributors to their cross-repo activity. Contributors are prioritized by those never attempted first, then by a 7-day jittered cooldown (`breadth_cooldown_days`); up to 2,000 contributors are processed per cycle (`breadth_batch_size`) through a concurrent fetch pool with a circuit breaker for GitHub 5xx storms.

#### One-shot collection (`collect`)

`aveloxis collect` runs the SAME staged pipeline as `serve` for the named repos (since v0.26.2 — the legacy direct-write path was removed after it was found to silently drop event rows). One-shot and scheduled collections are byte-equivalent; `--full` forces a since-zero historical pass.

### Postgres-Backed Queue

The scheduler queue lives in `aveloxis_ops.collection_queue` and uses `FOR UPDATE SKIP LOCKED` for atomic job claiming:

- **Durability**: Queue survives process restarts — no in-memory state lost
- **Horizontal scaling**: Multiple `aveloxis serve` instances can share the same queue
- **Transparency**: Queue state is queryable with plain SQL
- **Stale lock recovery**: Jobs locked by crashed workers are automatically re-queued after 1 hour
- **Priority override**: Any repo can be pushed to the top at any time via CLI or API
- **No extra infrastructure**: No Redis, RabbitMQ, or Celery

### Platform Abstraction

GitHub and GitLab implement the same `platform.Client` interface with 7 sub-interfaces:

| Sub-interface | Methods | Notes |
|---|---|---|
| `RepoCollector` | `FetchRepoInfo`, `FetchCloneStats`, `FetchTraffic` | GitLab clone counts come from `GET /projects/:id/statistics`; its `FetchTraffic` returns nothing |
| `IssueCollector` | `ListIssues`, `ListIssueLabels`, `ListIssueAssignees` | |
| `PullRequestCollector` | `ListPullRequests`, `ListPRLabels`, `ListPRAssignees`, `ListPRReviewers`, `ListPRReviews`, `ListPRCommits`, `ListPRFiles`, `FetchPRMeta` | GitLab MRs mapped to PR model. GitLab has no review object: `ListPRReviews` yields nothing there, and approvals are read through the optional `PRApprovalLister` (`ListPRApprovals`) |
| `EventCollector` | `ListRepoEvents` (issue and pull request events in one pass) | GitLab's project events feed (`/projects/:id/events`), read once for both kinds: opened, closed, merged and approved. Label, assignee and milestone changes are not in that feed and are not collected. |
| `MessageCollector` | `ListIssueComments`, `ListPRComments`, `ListReviewComments` | GitLab review comments use `/merge_requests/:iid/discussions` with diff position filtering |
| `ReleaseCollector` | `ListReleases` | |
| `ContributorCollector` | `ListContributors`, `EnrichContributor` | GitLab combines `/members/all` + `/repository/contributors`; a git author of the second has no username and is yielded with an empty login |

All methods use Go 1.23 iterators (`iter.Seq2`) for memory-efficient streaming pagination.

### Contributor Resolution

There are two layers of contributor resolution:

**API-phase resolution** (during issue/PR/event collection): Platform user references (login, email, avatar, etc.) are resolved to a canonical `cntrb_id` UUID via a three-tier strategy:

1. **In-memory cache**: Platform ID -> UUID lookup (avoids DB round-trips for repeated contributors within a batch)
2. **Database lookup**: `contributor_identities` table (platform_id + platform_user_id unique key)
3. **Create new**: Insert into `contributors` + `contributor_identities` if no match found

**Git-phase resolution** (after facade commits are inserted): Commit author emails are resolved to GitHub user accounts. This is the equivalent of the [augur-contributor-resolver](https://github.com/aveloxis/augur-contributor-resolver) scripts, implemented natively in Go:

1. **Noreply parse** (free) — extract login + user ID from GitHub noreply email format
2. **DB lookup** — check contributors and aliases tables by email
3. **GitHub Commits API** — `GET /repos/{owner}/{repo}/commits/{sha}` for the GitHub account linked to the commit's author. The committer's account is never taken for the author (since 0.30.5)
4. **GitHub Search API** — `GET /search/users?q=email`, then the commit search by author address, for remaining emails. An address GitHub has no account for is held for 30 days (since 0.30.5): the commit lookup and the searches are skipped for it, with the exceptions the [contributor resolution page](docs/architecture/contributor-resolution.md#the-unresolved-address-hold-0305) lists
5. **Backfill** — bulk SQL join to set `cmt_ght_author_id` from resolved logins

### Deterministic Contributor IDs (GithubUUID)

Aveloxis generates `cntrb_id` UUIDs using Augur's deterministic scheme: the UUID encodes `platform_id` (byte 0) and `gh_user_id` (bytes 1-4, big-endian). This means:
- The same GitHub user always gets the same `cntrb_id` regardless of which system created it
- Aveloxis contributor IDs are byte-compatible with existing Augur data
- GitLab uses the same scheme with platform byte = 2

### Contributor Affiliation Resolution

During the facade phase, commit author/committer emails are matched against the `contributor_affiliations` table to resolve organizational affiliations. The resolver:

- Loads all active affiliation rules on first use (lazy, cached in memory)
- Matches exact domain first (e.g., `user@redhat.com` -> `Red Hat`)
- Falls back to parent domains (e.g., `user@mail.google.com` -> `Google` via `google.com`)
- Populates `cmt_author_affiliation` and `cmt_committer_affiliation` on every commit row

### Text Sanitization

All text fields (issue titles/bodies, PR titles/bodies, message text, release descriptions, review bodies, commit messages) are sanitized before database insertion. This mirrors Augur's `remove_null_characters_from_string()` and UTF-8 encoding cleanup:

- **Null bytes** (`\x00`) — removed (PostgreSQL TEXT cannot store them; these appear in bot-generated content and copy-pasted binary data)
- **Invalid UTF-8 sequences** — replaced with U+FFFD (Unicode replacement character)
- **Control characters** (C0: 0x01-0x1F except tab/newline/CR; C1: 0x7F-0x9F) — stripped
- Clean strings pass through without allocation (fast path)

### Dead Repo Sidelining

When the prelim phase detects a repo that returns 404 or 410 (deleted or made private) or 451 (blocked for legal reasons — a DMCA takedown):

- **Data is preserved** — all previously collected issues, PRs, commits, messages, etc. remain in the database
- **Collection stops** — the repo is marked `repo_archived = TRUE`, stamped with the distinct `repo_gone_at` marker (v0.28.1 — "no longer reachable" is a different fact from "forge says archived"), and removed from the queue
- **No wasted API calls** — unlike Augur, which keeps retrying dead repos every cycle, Aveloxis sidelines them and re-checks each one only every `collection.gone_repo_recheck_days` (default 28) with one unauthenticated `HEAD` request (a GitHub repository that answers 451 costs one further API request for the notice)
- **Resurrection is automatic**: the scheduler's periodic re-check, and `aveloxis mark-gone-repos` run by hand, re-probe the gone cohort — a definitive 200 (org re-publicized) atomically clears the stamp and re-enqueues; prelim's healthy path does the same on its next probe

### Error Handling

- **Gateway error retry**: 502/503/504 responses trigger exponential backoff with jitter (1s, 2s, 4s, 8s... up to 64s base + random jitter), context-aware, up to 10 retries. This handles GitHub/GitLab service degradation gracefully.
- **Timestamp cleanup**: `aveloxis migrate` automatically detects and nullifies garbage timestamps (year < 1970) across all tables, preventing BC-era dates from poisoning queries
- **Deadlock retry**: All database upserts use exponential backoff retry on PostgreSQL deadlock errors (error code `40P01`), up to 10 attempts
- **Stale lock recovery**: The scheduler checks every 5 minutes for jobs that have been locked for more than 1 hour and re-queues them
- **Per-entity error isolation**: A failed upsert for one issue/PR/message logs a warning but does not abort collection for the entire repo
- **Facade resilience**: If `git fetch` fails on an existing clone, the facade re-clones from scratch before giving up

### Materialized Views (8Knot Compatibility)

When `collection.materialized_views` is enabled (the default), Aveloxis creates 20 materialized views compatible with [8Knot](https://github.com/oss-aspen/8Knot) and other Augur analytics tools:

| View | Purpose |
|---|---|
| `api_get_all_repo_prs` | Total PR count per repo |
| `api_get_all_repos_commits` | Total distinct commit count per repo |
| `api_get_all_repos_issues` | Total issue count per repo (excluding PRs) |
| `explorer_entry_list` | Repo list with group names |
| `explorer_commits_and_committers_daily_count` | Daily commit/committer counts |
| `explorer_contributor_actions` | All contributor actions (commits, issues, PRs, reviews, comments) with ranking |
| `explorer_new_contributors` | First-time contributor tracking |
| `augur_new_contributors` | 8Knot compat — a plain VIEW alias of `explorer_contributor_actions` (zero refresh cost, v0.25.6) |
| `explorer_pr_assignments` | PR assignment/unassignment events |
| `explorer_pr_response` | PR message response tracking |
| `explorer_pr_response_times` | Comprehensive PR metrics (time to close, response times, line/file/commit counts) |
| `explorer_issue_assignments` | Issue assignment events |
| `explorer_user_repos` | User-to-repo mapping |
| `explorer_repo_languages` | Language breakdown from repo_labor |
| `explorer_libyear_summary` / `_detail` | Dependency age (libyear) metrics (`explorer_libyear_all` is a plain VIEW alias of `_summary`) |
| `explorer_contributor_recent_actions` | Same as `explorer_contributor_actions` but limited to last 13 months |
| `explorer_pr_files` | PR file paths with pull_request_id and repo_id |
| `explorer_cntrb_per_file` | Contributors and reviewers aggregated per file path |
| `explorer_repo_files` | Latest SCC file listing per repo (most recent analysis date) |
| `issue_reporter_created_at` | Legacy issue reporter view |

Beside them are the three supply-chain views, `explorer_package_exposure`, `explorer_package_advisory` and `explorer_package_usage`: materialized views too, but **Aveloxis-owned** (v0.29.61). The GUI's dependencies page reads them through the API, nothing in 8Knot does, and they have their own lifecycle — every `aveloxis migrate` re-creates them from their Go definition (seconds), `aveloxis serve` builds them when missing regardless of `collection.materialized_views`, and refreshes them every `collection.supply_chain_refresh_hours` (default 24), never inside the weekly 8Knot rebuild. See [Materialized views → Supply-chain package views](docs/architecture/materialized-views.md).

**Optional:** `collection.materialized_views` (default `true`) says whether this deployment has the views at all. With it `false`, neither `aveloxis serve` nor `aveloxis migrate` creates or rebuilds them. Views that already exist are kept, and `aveloxis refresh-views` and the weekly rebuild still refresh whatever exists — they ask the database catalog which views are present, not this setting — so the option prevents creation and rebuild by migration, not refreshes of views already there. Everything that follows assumes they are enabled.

**Rebuild schedule:** Configurable via `collection.matview_rebuild_day` in `aveloxis.json` (default: `"saturday"`). Set to `"disabled"` to turn off automatic rebuilds. Views are NOT refreshed on every startup (was causing slow starts on large databases). On first run, views are created; a later startup skips a complete set and, if any managed view is missing (dropped by hand, or added by a release), logs an ERROR naming it rather than rebuilding all of them (matviews.sql runs as one batch). Manual refresh: `aveloxis refresh-views` (data only; each view keeps its definition). The explicit `aveloxis migrate` command, without `--skip-views`, drops and re-creates every view from its definition — the only step that applies a changed definition.

### Database Schema

Four schemas in PostgreSQL: two with full parity to Augur's `augur_data` and `augur_operations`, a dedicated schema for ScanCode results, and one carrying the Augur-compatibility views:

- **`aveloxis_data`** (121 tables + 23 materialized views) — All collected data: repos, issues, PRs, commits (per-file), commit parents, commit messages, messages, events, releases, contributors, contributor identities/aliases/affiliations, dependencies/SBOM, sentiment/NLP analysis, LSTM anomaly detection, topic modeling, Facade aggregates (dm_repo_annual/monthly/weekly, dm_repo_group_annual/monthly/weekly), repo labor/complexity, DEI badging, CHAOSS metrics, network analysis, repo insights, and more. Plus 20 materialized views for 8Knot compatibility and the three supply-chain views.
- **`aveloxis_ops`** (62 tables) — Operational tables: collection queue, JSONB staging store, collection status (tracks core/secondary/facade/ML phases independently), API credentials, users/auth/sessions, config, worker history/jobs, network weighted tables.
- **`aveloxis_scan`** (4 tables) — ScanCode per-file license and copyright detection: `scancode_scans` (scan metadata), `scancode_file_results` (per-file SPDX license, copyrights, holders, packages as JSONB), plus `_history` tables for both.
- **`aveloxis_augur_data`** (views only, no tables) — Augur-compatibility views for 8Knot: `repo`, `repo_info`, `issues`, `pull_requests`, `releases`, `message`. Only the entities whose column names differ from Augur's need a view; 8Knot reads with `search_path = aveloxis_augur_data,aveloxis_data` so everything else resolves straight through to the real tables.

Tables omitted from Augur (junk): `_transfer_testing`, `_transfer_training`, `akl;fjlk;a` (renamed to `dei_badging`), `analysis_log`, `all`, `github_users_2`, `worker_oauth_copy1`.

### Column Name Mapping (Augur to Aveloxis)

Aveloxis uses cleaner column names internally but exposes Augur-compatible names in all materialized views for seamless 8Knot integration. The internal schema avoids Augur's `pr_src_*` and `gh_*` prefixes in favor of descriptive names, but view output columns are aliased to match Augur exactly.

**Pull Requests:**

| Augur column | Aveloxis table column | Matview output alias |
|---|---|---|
| `pr_src_id` | `platform_pr_id` | `pr_src_id` |
| `pr_src_number` | `pr_number` | — |
| `pr_src_state` | `pr_state` | `pr_src_state` |
| `pr_src_title` | `pr_title` | — |
| `pr_created_at` | `created_at` | `pr_created_at` |
| `pr_merged_at` | `merged_at` | `pr_merged_at` |
| `pr_closed_at` | `closed_at` | `pr_closed_at` |
| `pr_augur_contributor_id` | `author_id` | `cntrb_id` |
| `pr_src_author_association` | `author_association` | `pr_src_author_association` |
| `pr_merge_commit_sha` | `merge_commit_sha` | — |

**Pull Request Meta:**

| Augur column | Aveloxis table column | Matview output alias |
|---|---|---|
| `pr_repo_meta_id` | `pr_meta_id` | — |
| `pr_head_or_base` | `head_or_base` | `pr_head_or_base` |
| `pr_src_meta_label` | `meta_label` | `pr_src_meta_label` |
| `pr_src_meta_ref` | `meta_ref` | — |
| `pr_sha` | `meta_sha` | — |

**Pull Request Reviews:**

| Augur column | Aveloxis table column |
|---|---|
| `pr_review_state` | `review_state` |
| `pr_review_body` | `review_body` |
| `pr_review_submitted_at` | `submitted_at` |
| `pr_review_src_id` | `platform_review_id` |

**Issues:**

| Augur column | Aveloxis table column |
|---|---|
| `gh_issue_id` | `platform_issue_id` |
| `gh_issue_number` | `issue_number` |

**Repo Info:**

| Augur column | Aveloxis table column |
|---|---|
| `stars_count` | `star_count` |
| `watchers_count` | `watcher_count` |
| `pull_request_count` | `pr_count` |
| `pull_requests_open` | `prs_open` |
| `pull_requests_closed` | `prs_closed` |
| `pull_requests_merged` | `prs_merged` |
| `committers_count` | `committer_count` |

**Table Names:**

| Augur table | Aveloxis table |
|---|---|
| `augur_data.repo` | `aveloxis_data.repos` |
| `augur_data.message` | `aveloxis_data.messages` |
| `augur_data.platform` | `aveloxis_data.platforms` |
| `augur_data.*` (all others) | `aveloxis_data.*` (same name) |
| `augur_operations.*` | `aveloxis_ops.*` |

**Libyear compatibility note:** Augur's `repo_deps_libyear` table has a typo: `current_verion` (missing 's'). Aveloxis fixes this to `current_version` in the table, but the `explorer_libyear_detail` materialized view aliases it back to `current_verion` for 8Knot compatibility.

## What's Collected

Both platforms collect the same data types. Most fields have full parity; known gaps are documented below the table:

| Entity | GitHub Source | GitLab Source | Storage |
|---|---|---|---|
| Issues | `/repos/{o}/{r}/issues` | `/projects/{id}/issues` | `issues` |
| Issue Labels | Embedded in issues | Embedded in issues | `issue_labels` |
| Issue Assignees | Embedded in issues | Embedded in issues | `issue_assignees` |
| Pull Requests / MRs | `/repos/{o}/{r}/pulls` | `/projects/{id}/merge_requests` | `pull_requests` |
| PR/MR Labels | Embedded in PRs | Embedded in MRs | `pull_request_labels` |
| PR/MR Assignees | Embedded in PRs | Embedded in MRs | `pull_request_assignees` |
| PR/MR Reviewers | `/pulls/{n}/requested_reviewers` | Embedded in MRs | `pull_request_reviewers` |
| PR/MR Reviews | `/pulls/{n}/reviews` | None: GitLab has no review object | `pull_request_reviews` + `messages` + `pull_request_review_message_ref` (review body stored as message via bridge table) |
| MR Approvals | Not applicable: a GitHub approval is a review | `/merge_requests/{n}/approvals` | `pull_request_approvals` (one row per approver, with the time; since 0.29.337) |
| PR/MR Commits | `/pulls/{n}/commits` | `/merge_requests/{n}/commits` | `pull_request_commits` |
| PR/MR Files | `/pulls/{n}/files` | `/merge_requests/{n}/diffs` | `pull_request_files` |
| PR/MR Head/Base Meta | Embedded in PR response | Source/target branch from MR | `pull_request_meta` |
| Issue Comments | `/issues/comments` | `/issues/{n}/notes` | `messages` + `issue_message_ref` |
| PR/MR Comments | `/issues/comments` (shared endpoint) | `/merge_requests/{n}/notes` | `messages` + `pull_request_message_ref` |
| Review Comments | `/pulls/comments` | `/merge_requests/{n}/discussions` (diff-positioned) | `messages` + `review_comments` |
| Issue Events | `/issues/events` | `/projects/{id}/events` (the project's activity feed) | `issue_events` |
| PR/MR Events | `/issues/events` (shared endpoint) | `/projects/{id}/events` (the project's activity feed) | `pull_request_events` |
| Releases | `/repos/{o}/{r}/releases` | `/projects/{id}/releases` | `releases` |
| Repo Info (metadata) | GraphQL API (counts, community profile, license, status) | `/projects/{id}?statistics=true` + `/issues_statistics` + MR counts via `X-Total` | `repo_info` (latest) + `repo_info_history` |
| Contributors | `/repos/{o}/{r}/contributors` | `/projects/{id}/members/all` + `/repository/contributors` (git authors: a name and an address, no username; stored by the address with an empty `cntrb_login`, none stored without a usable address) | `contributors` + `contributor_identities` |
| Clone Stats | `/traffic/clones` | `/projects/{id}/statistics` (daily HTTP clone and pull counts for the last 30 days, at least the Reporter role, no unique counts) | `repo_clones` |
| Traffic: views, top paths and referrers, 14-day and weekly unique visitors and cloners (v0.29.118) | `/traffic/views` (daily and weekly), `/traffic/clones?per=week`, `/traffic/popular/paths`, `/traffic/popular/referrers` | Not available via API | `repo_views` + `repo_traffic_paths` + `repo_traffic_referrers` + `repo_traffic_windows` + `repo_traffic_weeks` |
| Commits (git) | `git clone --bare` + `git log --numstat` (default branch) | Same | `commits` + `commit_parents` + `commit_messages` |
| Facade Aggregates | Computed from commits table | Same | `dm_repo_annual/monthly/weekly` |
| Commit Author Resolution | Noreply parse + DB lookup + Commits API (the author's linked account only) + Search API (GitHub only) | N/A (GitLab identity from API) | `contributors` + `contributors_aliases` + `unresolved_commit_emails` |
| Dependencies | File scan: 14 ecosystems (package.json, go.mod, pom.xml, Cargo.toml, etc.) | Same | `repo_dependencies` |
| Libyear | 13 registries (npm, PyPI, Go, Cargo, RubyGems, Maven, Packagist, Hex, NuGet, pub.dev, Hackage, SwiftPM, CRAN) | Same | `repo_deps_libyear` |
| Code Complexity | `scc --by-file` (if installed) | Same | `repo_labor` |
| OpenSSF Scorecard | remote-first `--repo` (18 checks), `--local` fallback | local mode (11 checks) | `repo_deps_scorecard` (latest) + `repo_deps_scorecard_history` |
| ScanCode License/Copyright | `scancode -clpi` per file (decoupled worker, every 180 days) | Same | `aveloxis_scan.scancode_scans` + `scancode_file_results` + history |
| SBOMs | Generated from libyear data | Same | `repo_sbom_scans` (CycloneDX 1.7 + SPDX 2.3) |
| Vulnerability Scan | OSV.dev batch API (purls; direct + transitive) | Same | `repo_deps_vulnerabilities` (CVE ID, severity, CVSS, fixed version, kind/scope/resolution labels, lifecycle stamps) |
| Lockfiles / Transitive Closure | 19 lockfile formats + `go mod graph` | Same | `repo_lockfiles` + `repo_lockfile_packages` + `repo_lockfile_edges` (dependency graph for SBOMs + `introduced_by` chains) |
| Package Distribution | deps.dev + ecosyste.ms + release assets + GitHub Packages + manifests | ecosyste.ms + manifests | `repo_distribution` (+ manifest + history tables) — "where is this repo published?" |
| PR/MR Fork Repos | `head.repo` / `base.repo` in PR response | `/projects/{id}` per source/target | `pull_request_repo` |
| Contributor Affiliations | Auto-populated from email domains + `cntrb_company` | Same | `contributor_affiliations` |
| Contributor Breadth | `GET /users/{login}/events` (15-min cycles, 7-day cooldown) | — | `contributor_repo` |
| Canonical Email Enrichment | `GET /users/{login}` for profile email | Not run for GitLab (planned) | `contributors.cntrb_canonical` |

### GitHub vs GitLab — Known Data Gaps

The following fields differ between the two forges — most are available from GitHub but not from GitLab, due to platform API limitations; a row marked "parity by design" records a choice made the same way on both:

| Field | GitHub | GitLab | Notes |
|---|---|---|---|
| Issue and pull request events (`issue_events`, `pull_request_events`) | The issue events API: every timeline event, including labeled, assigned and milestoned | The project events feed: opened, closed, merged and approved (since 0.29.337; before, none was stored) | GitLab keeps label, assignee and milestone changes in per-item resource events, which are not collected yet. The feed names a merge `accepted`; it is stored as `merged`, GitHub's name. A reopen is named `opened` by the feed and is stored as that: it cannot be told from a first open. Comments are collected as messages, not as events. gitlab.com serves about 10,000 entries of the feed in one listing (comments and pushes count against that): a collection that reaches the limit stops there and logs a WARN with the oldest entry it reached, so a first collection of a very active project stores only its most recent events, and the older ones are not asked for again. |
| Reviews and approvals | Reviews, with their state, body and time, in `pull_request_reviews` | Approvals, one row per approver with the time, in `pull_request_approvals` (since 0.29.337) | GitLab has no review object: a merge request is approved, not reviewed. An approval counts as an approving review in the contribution and retention queries and in the 8Knot views. Changes-requested and comment-only reviews have no GitLab equivalent. |
| Contributor profile enrichment (`cntrb_company`, `cntrb_location`, the profile's address in `cntrb_canonical`) | Periodic `GET /users/{login}` for thin contributors | Not run | Not an API limitation: GitLab's `/users` has the data and nothing asks for it yet (planned) |
| Community profile files (CHANGELOG, CONTRIBUTING, CODE_OF_CONDUCT, SECURITY) | GraphQL file detection | `/repository/tree` file detection (v0.12.2) | Full parity |
| `repo_info.commit_count` | REST `/repos/{o}/{r}` — accurate | `GET /projects/:id?statistics=true` → often 0 for mirrored or private-low-scope projects | v0.16.9+ backfills from facade's `git log` count after a successful clone so the monitor/web "Metadata commits" column matches reality |
| Contributor login rename (`contributors.gh_login` / `gl_username`) | A rename updates `gh_login` and records the new login in `contributor_login_history`; the replaced login is there only if it was observed earlier (recording it at replacement is planned work) | `gl_username` is filled once and is not updated when a GitLab user renames | Planned work, not a GitLab API limitation. `contributor_identities.login` and the login history follow a rename on both forges |
| Watcher count (`repo_info`) | GraphQL `watchers.totalCount` | Not available | GitLab has no public "watchers" API; `star_count` is the closest analog |
| Clone statistics (`repo_clones`) | `/traffic/clones` (requires push access) | `/projects/{id}/statistics` (at least the Reporter role) | GitLab counts HTTP clones and pulls together for the last 30 days, not SSH, and no unique cloners, so `unique_clones` is NULL for GitLab rows |
| Traffic (`repo_views`, `repo_traffic_paths`, `repo_traffic_referrers`, `repo_traffic_windows`, `repo_traffic_weeks`) | `/traffic/views` (daily and weekly), `/traffic/clones?per=week`, `/traffic/popular/paths`, `/traffic/popular/referrers` (push access with a classic token, or the "Administration" repository permission set to read with a fine-grained token) | Not available | GitLab has no API for page views, popular paths, referrers or unique visitors and cloners, so GitLab repositories have no rows in these tables |
| GraphQL node IDs (`pr_src_node_id`) | Available on all entities | Not applicable | GitLab uses numeric IDs, not GraphQL node IDs — architectural difference |
| Contributor URL fields (`gh_followers_url`, etc.) | 10+ URL fields per contributor | Not available | GitLab API doesn't expose follower/following/gist/etc. URLs |
| Contributor type (User/Bot/Organization) | `type` field on user objects | Not available | GitLab doesn't distinguish user types the same way |
| Organization / group scans (**Add Organization**) | `/orgs/{org}/repos`: the organization's own repositories | `/groups/:id/projects` with `include_subgroups=true` and `with_shared=false`: the group's and its subgroups' own projects | Parity by design (0.29.106): a GitLab project *shared into* a group from another namespace is that namespace's and is not added; add it by its own URL |
| Label numeric IDs (`issue_labels.platform_label_id`, `pull_request_labels.platform_label_id`) | REST `id` — populated on the REST child paths only | Populated (REST) | On GitHub's GraphQL child paths these columns stay `0`: GraphQL's `Label` type exposes no `databaseId`. No SELECT/JOIN consumers exist; the trade-off is that label renames within a project cannot be distinguished from delete+create |

### Unified Message Architecture

All text content from conversations — regardless of where it originates — is stored in a single `messages` table. This design enables cross-cutting text analysis (sentiment, response times, contributor communication patterns) without needing to query four separate tables. The semantic origin of each message is preserved via bridge tables:

| Message type | Purpose | Bridge table | Metadata table |
|---|---|---|---|
| Issue comments | Discussion on issues | `issue_message_ref` | — |
| PR/MR comments | Discussion on pull requests | `pull_request_message_ref` | — |
| Inline review comments | Code-level feedback on specific diff lines | `review_comments` (has `msg_id` FK) | `review_comments` (diff_hunk, file_path, line, position) |
| Review bodies | Top-level review text (e.g., "LGTM", "Changes requested because...") | `pull_request_review_message_ref` | `pull_request_reviews` (review_state, submitted_at) |

**Why this matters for analysis:** A query like "all messages by contributor X" joins `messages` once. A query like "all inline code review feedback on file Y" joins through `review_comments`. A query like "average time from PR open to first review body" joins through `pull_request_review_message_ref`. The bridge tables give you the semantic context; the `messages` table gives you the text.

Review bodies are stored in both `pull_request_reviews.review_body` (for quick access with the review metadata) and in `messages` (for unified text analysis). This intentional duplication keeps the review table self-contained while enabling cross-message-type analytics.

## Comparison with Augur

| Aspect | Augur | Aveloxis |
|---|---|---|
| Language | Python | Go |
| Processes | Celery workers + Flask API + Flower + Redis + RabbitMQ | 3 processes: `serve` (scheduler), `web` (GUI+monitor), `api` (REST) |
| Queue | Celery + RabbitMQ + Redis | Postgres `SKIP LOCKED` (no extra infrastructure) |
| Monitoring | Flower (separate service) | Built-in dashboard with gathered vs metadata count columns |
| Testing | Lags development due to long history. | Test first programming from birth. | 
| REST API | Flask/Gunicorn with Beaker cache | Separate `aveloxis api` with repo stats, batch stats, SBOM download |
| GitLab support | Partial (missing releases, repo info, review comments, contributor enrichment) | Near parity with GitHub; the known gaps (contributor profile enrichment among them) are listed under "GitHub vs GitLab — Known Data Gaps" above |
| Repo info | GitHub Only | GitHub: GraphQL for all counts + community profile files. GitLab: REST + `/issues_statistics` + MR counts via `X-Total`. Historical snapshots in `repo_info_history`. |
| Contributor model | `gh_*`/`gl_*` columns mixed on one table | Separate `contributor_identities` table |
| DB write pattern | Individual upserts during collection | JSONB staging → bulk batch processing (`pgx.Batch` for deps, libyear, labor, breadth). Significantly lower database contention for the contributors table. |
| Repo redirect handling | Not proactively handled | Prelim phase detects renames/transfers, deduplicates, updates URLs + bulk-fixes all stored URLs regularly |
| Dependency scanning | Custom Python parsers for 12 languages | Go parsers for 14 ecosystems + 19 lockfile formats (transitive closure + dependency edges), on-demand full clone |
| Libyear | npm + PyPI only | 13 registries: npm, PyPI, Go, Cargo, RubyGems, Maven, Packagist, Hex, NuGet, pub.dev, Hackage, SwiftPM, CRAN |
| Code complexity (scc) | Requires manual scc install + separate worker | `aveloxis install-tools` + automatic per-repo analysis |
| OpenSSF Scorecard | Runs `scorecard` binary against GitHub repos. | Runs `scorecard` binary against GitHub AND GitLab repos. Results in `repo_deps_scorecard` with history. |
| SBOM generation | Not supported | CycloneDX 1.7 + SPDX 2.3 with license capture from 13 registries. Download via web GUI or REST API. |
| Review messages | Review bodies live only on the review row — no unified text store | Review body stored in `messages` with the `pull_request_review_message_ref` bridge (same pattern as issue/PR comments) — one table for ALL conversation text |
| History tracking | Fills repo_info on each run, grows infinitely. | `repo_info_history` and `repo_deps_scorecard_history` preserve all previous snapshots |
| Scheduling | Celery Beat + collection_status table (opaque) | Priority queue — fills ALL worker slots per tick (not one per tick) |
| Priority override | Not supported | `aveloxis prioritize` / POST API / dashboard button |
| Scaling | Single Celery worker per queue | Multiple instances via `SKIP LOCKED`; 40+ workers on one host doing all collection for each repo before moving on. |
| API key rotation | Sequential drain, single key at a time | Round-robin across all keys, 15-request buffer, full utilization |
| API key source | Keyman service + Redis | Config file and/or Augur's `worker_oauth` table |
| API efficiency | No conditional requests | ETag caching (304 = free), HTTP/2 multiplexing, 20 idle connections per host |
| Commit author resolution | Separate Python scripts, long process with contention. | Built-in post-facade phase: noreply parse, DB lookup, Commits API, Search API |
| Materialized views | 18 views, manual refresh or Celery task | 20 8Knot materialized views + 2 alias views on a weekly schedule (default Saturday), plus three Aveloxis-owned supply-chain views on their own cadence (default daily, plus once at startup); the 8Knot set is not refreshed on startup |
| Contributor breadth | Separate Celery worker, manual scheduling | Built-in 15-minute cycles with cooldown + circuit breaker; plus per-day contributor activity history and activity classification |
| Contributor IDs | Deterministic GithubUUID from gh_user_id | Deterministic GithubUUID from gh_user_id (Augur byte-compatible) |
| Facade aggregates | Post-processing in Python | SQL-based aggregate refresh per repo after git log |
| Affiliation resolution | Python domain matching | In-memory cached resolver with parent domain fallback |
| Text sanitization | Python encode/decode with backslashreplace + null byte removal | Go sanitizer: null bytes, invalid UTF-8, control characters stripped at DB boundary |
| Dead repo handling | Keeps retrying dead repos every cycle | Sidelines them (archived flag + dequeued), data preserved; re-checks each every 28 days by default and resumes collection if the repository is reachable again |
| Gateway error retry | Basic retry | Exponential backoff with jitter (1s-64s) for 502/503/504 |
| User interface | CLI only, except for Admin. | Web GUI with OAuth, interactive Chart.js visualizations, cross-project comparison (raw or Z-Score), dependency license analysis, SBOM download |
| Visualizations | Requires external tool (8Knot/Dash) | Still 8Knot compatible, 100%! And, built-in weekly time-series charts, comparison page for up to 5 repos with Z-score normalization |
| Vulnerability scanning | Not supported | OSV.dev batch API: direct + transitive findings by purl with `introduced_by` chains, lifecycle (first-detected/resolved) stamps, and honest version-resolution labels |
| SBOM dependency graphs | Not supported | CycloneDX + SPDX carry the REAL parent→child graph from lockfile edges |
| Distribution tracking | Not supported | "Where is this repo published?" — deps.dev, ecosyste.ms, release assets, GitHub Packages, in-repo manifests |
| Public showcase | Not supported | Static, SEO-indexable collection + repo snapshot pages with charts, SBOM downloads, and redacted contributor previews (`aveloxis generate-showcase`) |
| Fuzzing | Not supported | 7 native Go fuzz targets under ClusterFuzzLite |
| Non-GitHub/GitLab repos | Not supported | Git-only mode: facade, analysis, scorecard, SBOM. Commit authors are not resolved to forge accounts (GitHub repositories only) |
| User org tracking | Static — orgs added once, never rescanned | Dynamic — `user_org_requests` tracked, new repos auto-discovered every 4h |
| Error recovery | Manual restart | Automatic stale lock recovery + deadlock retry |
| Mailing-list ingestion | Separate insight worker, GitHub-archive only | Decoupled `MailingListWorker`: Apache Pony Mail + lore.kernel.org public-inbox, email as a first-class `email_message` entity routed onto issues/PRs/reviews/`mailing_list_only`, Jira/Bugzilla `external_key` correlation. Platform `6` = Mailing List. Off by default; see [docs](docs/architecture/mailing-list.md) |

## Project Structure

The tree is organized as one CLI binary plus focused internal packages (file-level layout shifts too fast to catalog here — the package boundaries are the stable map):

```
aveloxis/
  cmd/aveloxis/       # CLI entry point — ~35 cobra commands (serve, web, api, collect,
                      # migrate, add-repo/-key, data-test, heal-*, rewalk-whitespace,
                      # mark-gone-repos, generate-showcase, load-* importers, ...)
  internal/           # All implementation packages (see table)
  scripts/            # Repo-wide tripwire tests + standing-rules registry + operator SQL
  aveloxis-story/     # Reference: Augur's schemas + artifacts from the road to Aveloxis
  docs/               # Sphinx/ReadTheDocs sources (getting-started, guide, architecture,
                      # contributing)
  Dockerfile, docker-compose.yml, .readthedocs.yaml
  aveloxis.example.json / aveloxis.docker.example.json
```

| Package | Purpose |
|---|---|
| `internal/collector` | Collection orchestration: staged pipeline, facade (git), analysis (deps/libyear/scc), lockfile + `go mod graph` transitive closure, SBOM generation, scorecard, vulnerability scanning, scancode + distribution + mailing-list worker pools, commit resolution, gap fill, prelim redirect/dead detection, whitespace walker, tools management |
| `internal/db` | PostgreSQL store: schema DDL (`schema.sql`), migrations + the completed-backfill ledger, all upserts (idempotent by contract), staging writer/processor, matviews, sanitization + the UTF-8 boundary tracer, history rotation, queue, stats/timeseries/metrics readers, repo dedup |
| `internal/platform` | HTTP client (rate limiting, key rotation, ETag caching, retries, error taxonomy) + `github/` (REST + GraphQL) and `gitlab/` (REST) implementations of the shared `platform.Client` interface |
| `internal/scheduler` | Queue polling, worker slots, heartbeats, stale-lock recovery, periodic tickers (enrichment, breadth, activity classification + history, affiliations, org scans, matview rebuilds), long-jobs watchdog |
| `internal/api` | REST API on :8383 — auth middleware, per-IP rate limiting, analytics/compare, portal + admin endpoints |
| `internal/web` | Server-rendered web GUI on :8082 — OAuth login, groups, visualizations, monitor page, admin approvals |
| `internal/model` | Platform-agnostic data types shared by every layer |
| `internal/config` | `aveloxis.json` loading — every knob's single default layer |
| `internal/showcase` | Static public showcase generator (collection + repo snapshot pages, SVG charts, sitemap) |
| `internal/mailinglist` | Apache Pony Mail + lore public-inbox archive backends, mbox parsing, message classification |
| `internal/monitor` | Standalone monitor dashboard on :5555 |
| `internal/mailer` | Gmail-SMTP transactional mail (welcome, approvals, operator vulnerability digest) |
| `internal/importers` | Curated foundation catalogs (NumFocus, Apache, ...) |
| `internal/safego` / `internal/pidfile` / `internal/srctest` | Panic-safe goroutine helpers; PID-file liveness; the shared source-contract test engine (test-only) |

## Testing

```bash
# Run all unit tests, no database required
go test ./...

# Run with verbose output
go test -v ./...

# Run a specific package
go test ./internal/platform/...

# Run integration tests, requires live PostgreSQL
# Set the connection string, then tests with t.Skip guards will run:
AVELOXIS_TEST_DB="postgres://user:pass@localhost:5432/aveloxis_test" go test ./internal/db/...
```

The suite currently stands at **~2,960 test functions across ~670 test files** (plus 7 native Go fuzz targets), organized in tiers:

- **Unit + source-contract tier** — runs on plain `go test ./...` with no database. Includes behavioral tests (parsers for 14 manifest ecosystems + 19 lockfile formats, SBOM generation, OSV response handling, GraphQL batch subdivision, git-log/whitespace walkers) and the repo's signature *source-contract tripwires*: tests that pin load-bearing code shapes so regressions fail the build before review — every INSERT has a real ON CONFLICT arbiter, every schema column has a writer or a documented reason, docs counts match the schema, every registered command is documented, every config key is in the docs and example config, every API route has a smoke recipe, and the standing-rules registry (`scripts/standing_rules.go`) keeps each hard-won rule attached to the tests that enforce it.
- **Integration tier** — gated on `AVELOXIS_TEST_DB`; runs migrations end-to-end against a real PostgreSQL (fresh AND populated), then exercises store methods, the staged processor, queue lifecycle, and end-to-end flows (gap healing to convergence, vulnerability lifecycle, rename dedup, add-request approvals). CI provisions a Postgres service container for this tier on every push.
- **Network canaries** — gated on `AVELOXIS_TEST_NETWORK`; a weekly CI job hits the real deps.dev, OSV.dev, crates.io, GitHub search, and Pony Mail APIs to catch contract drift that mocks structurally cannot see.
- **Fuzzing** — ClusterFuzzLite builds 7 native `func Fuzz*` targets (mbox parsing, lockfile/manifest parsers, purl helpers, repo-URL parsers); their seed corpora also run under ordinary `go test`.
- **Lint gates** — `staticcheck`, `golangci-lint` (the CI version), `gofmt`, and CodeQL all block merges.

# Build docs

`docs/requirements.txt` pins the docs toolchain to the versions the tracked `docs/_build` was built with, so install from it, in a virtualenv, with Python 3.12 or later (what CI and Read the Docs use; the pinned Sphinx needs it). `scripts/build-docs.sh` looks for `sphinx-build` in `$AVELOXIS_DOCS_VENV/bin` (by default `~/.cache/aveloxis/docsvenv/bin`), then on `PATH`, and does three things, stopping at the first that fails:

1. It checks the toolchain: the `sphinx-build` version and every package `docs/requirements.txt` pins must be installed at the pinned version, in the Python that runs `sphinx-build`: the one its first line names, after following a link to it, with that line's own flags (`-E`, `-s`, `-I`); for `#!/usr/bin/env python3`, the `python3` env finds on `PATH` (more than one word after env is followed only as `#!/usr/bin/env -S …`, the one form macOS and Linux read alike, and in it env's `-u NAME`, `-i`, `-v`, `--` and `NAME=value` settings, as env follows them; any other such line, env's `-P` (GNU env has none), any other option, a word with quotes, `$`, `\` or a control character, or a cleared `PATH` with no `PATH=` setting, is refused, naming `AVELOXIS_DOCS_VENV`); only for a first line that names no Python (a `#!/bin/sh` launcher), the `python3` beside it. If one is missing or at another version, it refuses, says which, and changes nothing. A first line that names another program (`#!/usr/bin/env bash`) with no `python3` beside it, or a Python older than 3.11, is refused too. `PYTHONPATH`, `PYTHONHOME` and the user site are ignored for the check and the build alike, so both see the toolchain's own packages (a first line with `-E` puts the user site back, for both).
2. It builds every page (`-E`) into a new directory beside `docs/_build/html`, with its own doctree cache, so nothing of an earlier build (the search index included) survives into the result, under the same warnings-as-errors gate as CI and Read the Docs (`-W --keep-going`).
3. Only after a clean build, it replaces `docs/_build/html` with the result by two renames. A build that fails or warns leaves the tracked site as it was. If the second rename fails, or the script is stopped between the two, the previous site is put back; if it cannot be, the script says where it is (`docs/_build/.html-build.*/previous`).

One run at a time: a run holds `docs/_build/.build-docs.lock` (a directory, with the run's process id and start time in `owner`) until it ends, and a second run refuses while it is there, naming that process. A run killed with `SIGKILL`, or one on a host that crashed, leaves the lock: when `ps -p <pid>` shows no such process (`kill -0 <pid>` fails then, and also for another user's process), remove it with `rm -rf docs/_build/.build-docs.lock`. A run removes only its own lock: one replaced by hand while it ran is left, and the run says so. If that run was stopped between its two renames, `docs/_build/html` may be missing and the previous site is in `docs/_build/.html-build.*/previous`; the refusal names it, so move it back before you remove the lock.

Sphinx's cache (`.doctrees/`) and Python's `__pycache__` are not tracked: the first holds Python pickles, which a build without `-E` loads, the second bytecode, which every build reads when it imports `docs/_ext`; both run code when loaded, so a tracked one could carry code into the next build. The script builds the cache outside the tracked tree and neither writes nor reads bytecode in the checkout.

```bash
python3 -m venv ~/.cache/aveloxis/docsvenv
~/.cache/aveloxis/docsvenv/bin/pip install -r docs/requirements.txt
bash scripts/build-docs.sh
open docs/_build/html/index.html
```

With the toolchain installed, from the repo root:

```bash
bash scripts/build-docs.sh && open docs/_build/html/index.html
```

# Turning on Apache Mailing List Collection
Starting Apache mailing-list collection

###### 1. Schema must be at v0.25.9+ (the mailing-list tables + platform 6):
Run the pending deploy steps: `aveloxis deploy-checklist --pending` prints them and the migrate to run. With none pending, it is only:
```bash
aveloxis stop all && aveloxis migrate --skip-views && aveloxis start all
```

###### 2. Make sure the repos exist (lists attach to a repo's group):
```bash
# one primary repo per Apache project
aveloxis load-foundation-core-repos
# optional: track the whole apache org so sibling repos resolve
aveloxis load-foundation-orgs --yes
```

###### 3. Register the per-PMC dev@/users@ lists:
```bash
# --dry-run first to preview
aveloxis load-apache-lists
```

###### 4. Turn the worker on in aveloxis.json, then restart serve:
```jsonc
{
  // ... the rest of aveloxis.json, unchanged
  "collection": {
    // ... the other collection settings, unchanged
    "mailing_list_enabled": true,
    "mailing_list_polite_email": "you@example.org"   // sets the contact header
  }
}
```

```bash
# the MailingListWorker spawns inside serve
aveloxis stop serve && aveloxis start serve
```

###### 5. Watch it:
```bash
# coverage rollup
aveloxis mailing-list-stats
# PASS/EMPTY/DEFER branch table
aveloxis verify-mailing-list
```

The single thing that actually turns it on is mailing_list_enabled: true + a serve restart — the worker is a decoupled pool inside serve and claims its own list queue. It's off by default.
Full reference: docs/architecture/mailing-list.md.

One reminder from this run: the cross-subsystem branches (bridge-to-issue, sender resolution, external_key) fill in best when a list's linked repo has its GitHub data collected first — otherwise they backfill over time rather than resolving inline.

# Detailed LCF
Aveloxis is free software: you can redistribute it and/or modify it under the terms of the MIT License as published by the Open Source Initiative. See the [LICENSE](LICENSE) file for more details. This work has been funded almost entirely through the Alfred P. Sloan Foundation. Mozilla, The Reynolds Journalism Institute, VMWare, Red Hat Software, Grace Hopper's Open Source Day, GitHub, Microsoft, Twitter, Adobe, the Gluster Project, Open Source Summit (NA/Europe), and the Linux Foundation Compliance Summit have made contributions to the code and in some cases financially supported the development of Aveloxis's predecessoar, Augur, from 2017 to 2026.  Aveloxis collects open source community health data from GitHub and GitLab, with parity wherever the forge APIs allow (see [Known Data Gaps](#github-vs-gitlab--known-data-gaps)), storing it in a shared PostgreSQL schema for cross-platform analysis. It is designed as an upgrade to the [Augur](https://github.com/chaoss/augur) collection pipeline. A feature and robustness comparison is available in the [Comparison with Augur section of this readme.](#comparison-with-augur)
