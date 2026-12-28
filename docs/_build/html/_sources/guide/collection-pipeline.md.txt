# Collection Pipeline

Aveloxis has one collection pipeline, the **staged pipeline**. `aveloxis serve` runs it from the queue for production workloads, and `aveloxis collect` runs it once for the repositories named on the command line. Both stage API data as JSONB and then process it into the relational tables.

---

## Overview

```
                        Staged Pipeline (serve AND collect — one pipeline since v0.26.2)
                        ──────────────────────
  Prelim ────────────>  Phase 1: Stage to JSONB
                        Phase 2: Process to tables
                              │
                              v
                        Phase 3: Facade (bare clone + git log)
                        Phase 4: Analysis (deps, libyear, scc)
                        Phase 4c: ScanCode (decoupled worker pool, every 180d)
                        Phase 4b: Scorecard (remote-first, local fallback)
                              │
                              v
                        Phase 5: Commit Author Resolution
                        Phase 6: Canonical Email Enrichment
```

The staged pipeline is designed for 400K+ repos. It eliminates database contention on the `contributors` table by decoupling API collection from relational persistence.

### Collection order

Repo info and metadata are collected **first** (Phase 0) to provide commit count before the heavy phases. For repos with more than 10,000 commits, issues, PRs, and events are collected in **parallel** across 3 goroutines, each with its own staging writer. Messages are collected after the parallel phase completes. Repos under the threshold use sequential collection.

### Parallel collection

When `CommitCount >= 10,000` (from repo_info metadata):

```
Phase 0: Repo info, releases, clone stats and traffic (sequential)
Phase 1: Contributors (sequential)
Phase 2: Issues | PRs | Events (3 parallel goroutines)
         ─── wait ───
Phase 3: Messages (sequential, after parallel phase)
```

A 404 from `/releases` (on its first page) is treated as *zero releases* (non-fatal); since 0.30.3 a 404 on a later page of it is an incomplete listing and fails the job, which lists releases again at the next cycle. Not every repo has cut a release, and legacy rows with a stray `.git` in their slug — though now prevented at write time by `model.NormalizeRepoName()` in `db.UpsertRepo` — used to cause this 404. The staged collector logs `skipping releases endpoint` at INFO and continues. See the troubleshooting guide for the underlying fix.

GitHub traffic (v0.29.118) is read after the releases. The daily clones read (`/traffic/clones`) comes first; unless it was skipped, five more reads follow: `/traffic/views?per=day`, `/traffic/views?per=week`, `/traffic/clones?per=week`, `/traffic/popular/paths` and `/traffic/popular/referrers`. GitHub serves traffic only to a key with push access to the repository (classic token) or with the "Administration" repository permission set to read (fine-grained token):

- A `403` from a key without access, or any other routine skip such as a `404`, is skipped as for releases: one Info line `skipping traffic endpoints` with the owner, repository and reason, nothing recorded and no further traffic request, so a key without access spends one request per collection.
- Any other error is recorded as an error of the repository's collection, as a releases error is (`clone stats: <cause>`, or `traffic <endpoint>: <cause>` naming the failed read), and the later phases still run. The first failing read of the five stops the rest, and nothing of that read is stored. A failed daily clones read does not stop the five: their read is stored with the views window only. An error caused by a shutdown is neither recorded nor logged.
- On GitLab only the daily clones read exists, `GET /projects/:id/statistics`: the 30 UTC days ending on the day GitLab's own `Date` response header names (the host clock only when a proxy strips it), days it omits stored as 0, with no unique counts. A key below the Reporter role (GitLab's [permissions table](https://docs.gitlab.com/user/permissions/) lists "View project traffic statistics" from Reporter up; see also the [Project statistics API](https://docs.gitlab.com/api/project_statistics/)) gets a `403` (a project it cannot read, a `404`), skipped as above with the same Info line; any other error is recorded as `clone stats: <cause>`. Views, paths, referrers, windows and weeks are never read or stored for GitLab. An answer that is not the entity's shape — no `fetches` member, no `days` array, a day without a `count`, or an unreadable date — is an error, never a period of zeros: stored zeros for a malformed answer would overwrite counts already collected.

A successful read is staged as one row (beside the daily clones rows) and written in one transaction: the daily views (`repo_views`), one 14-day window per kind with GitHub's unique visitors or cloners (`repo_traffic_windows`), the complete Monday-to-Sunday weeks inside that window (`repo_traffic_weeks`), and the top paths and referrers (`repo_traffic_paths`, `repo_traffic_referrers`) as the snapshot of the UTC collection date, which replaces any earlier snapshot of that date. A week is stored only when its seven days lie inside the window and it has ended by the snapshot date: a zero-traffic read includes the collection day, so on a Sunday the current Monday-to-Sunday bucket is still counting and is not stored as a complete week. Days, windows and weeks take the latest read's figures. Zeros are stored, never skipped, so a stored day was read even when nobody visited; no totals are stored, a period's views or clones being the sum of its daily rows. The writer refuses a read without a snapshot date. See [the schema](../schema.md#repo_views) and [the API](api.md#traffic-v029118).

The 3 extra goroutines claim parallel slots tracked by an atomic counter. The scheduler's `fillWorkerSlots` pauses new job starts while the total active count (semaphore + parallel slots) exceeds the configured worker limit.

`aveloxis collect` uses the same staged path for one repository at a time, outside the queue. It is best for testing or collecting a small number of repos. See [the comparison](../architecture/staged-pipeline.md#scheduled-and-one-shot-collection).

---

## Prelim phase

Before any data collection, each repo's URL is checked with an HTTP HEAD request to detect renames, transfers, and dead repos.

### Redirect detection

If the URL redirects (repo was renamed or transferred):

- **New URL already in database:** The old repo is marked as a duplicate and dequeued. This prevents collecting the same repo twice under different URLs.
- **New URL is new:** The old repo's URL is updated to the canonical URL, and all stored URLs in issues, PRs, reviews, and releases are bulk-updated via SQL `REPLACE()` to reflect the new org/repo path.

### Dead repo sidelining

If the URL returns 404 or 410 (deleted or made private) or, since v0.29.58,
451 (blocked for legal reasons — a DMCA takedown; GitHub answers 451 on the
repository page and on every API endpoint, and the clone fails with
"Repository unavailable due to DMCA takedown"):

- The repo is marked `repo_archived = TRUE` and removed from the queue
- All previously collected data is preserved in the database
- No further API calls are wasted on this repo (before v0.29.58 a 451 was
  not recognised: every endpoint of a blocked repository burned ten retries,
  eleven minutes per job, every cycle)
- The gone-repo recheck re-probes it on its cadence, so a lifted block or a
  restored repository is re-enqueued on its own

### Duplicate checking

If a redirect resolves to a URL that already exists in `aveloxis_data.repos`, the duplicate entry is dequeued. Only one copy of each repo is collected.

### A GitLab repository off the configured instance

A forge numbers its users per server, so a GitLab repository is collected over the API only from the configured GitLab instance (`gitlab.base_url`; gitlab.com by default). A GitLab URL on another host is stored as a generic git repository when it is added ([add-repo's platform detection](commands.md#platform-detection)). An organization scan stores each project under the `web_url` GitLab reports for it, so `gitlab.base_url` must be on the host GitLab gives as its external URL (its `external_url`), or the scanned projects are stored as generic git. A repository an earlier release stored as GitLab on such a host is guarded at each collection, before prelim:

- Prelim (whose 404 or 410 would mark the repository gone) and the API phases do not run, and the GitLab API client is never called for it. The facade, analysis, scorecard, SBOM and vulnerability phases run, as for any git-only repository.
- The same check runs again after prelim: a repository whose prelim follows a redirect to another host in that job is treated the same way from there on (its API phases are skipped).
- The job is recorded **not successful**: `last_error` begins `repository is on a GitLab host that is not the configured GitLab instance`, names the repository's host, the configured instance and the fix, and then says what the job did. `force_full_collect` is set, so its API history is collected in full once that server is the configured one. The job is logged at ERROR.
- The repository is never marked gone, and its stored platform is not changed.

The periodic metadata backfill, `aveloxis collect`, `aveloxis backfill-repo-metadata` and `aveloxis heal-collection-gaps` refuse such a repository the same way, with the same reason, each saying what it does: `collect` stores and collects nothing for it, the backfills skip it, and `heal-collection-gaps` skips it with one ERROR line per run, counts it as `skipped_off_instance` (not as a failure, so a run that heals everything else exits 0), and says in `--dry-run` that a real run would skip it. Every process that adds or collects repositories logs, at start, the GitLab instance the guard compares against (`GitLab host guard … gitlab_instance=…`).

To collect it over the API, point `gitlab.base_url` at that server's API URL (one GitLab server per deployment until a later release adds `gitlab.instances`), or remove the repository.

---

## Phase 1: Staging

Raw API responses are written to a JSONB staging table (`aveloxis_ops.staging`). No FK lookups, no contributor resolution. Multiple workers can write concurrently with zero contention on any relational table.

### Staging order

Data is collected and staged in this order:

1. **Contributors** -- seeded from member/contributor lists
2. **Issues** -- with labels and assignees bundled per issue
3. **Pull requests** -- with all children bundled per PR
4. **Events** -- issue events and PR events
5. **Messages** -- issue comments, PR comments, inline review comments
6. **Metadata** -- repo info, releases, clone/traffic stats

### Envelope types

Issues and PRs are staged as **envelope types** that bundle the parent entity with all its children in a single JSONB row:

- **`stagedIssue`** -- contains the issue plus its labels and assignees
- **`stagedPR`** -- contains the pull request plus labels, assignees, reviewers, reviews, commits, files, and head/base metadata

This bundling means that when a PR is processed, all its children can be inserted atomically using the parent's database ID, without needing a second pass.

### Batch flushing

Data is flushed to the staging table in batches (500 rows per batch, a fixed value). Each batch is sent in one round trip.

---

## Phase 2: Processing

Staged data is drained in 500-row batches by entity type, in dependency order.

### Processing order

Entities are processed in this order to satisfy foreign key constraints:

1. **Contributors** -- resolved first so all other entities can reference `cntrb_id`
2. **Issues** -- upserted with resolved `reporter_id` and `closed_by_id`
3. **Pull requests** -- upserted with resolved `author_id`
4. **Events** -- issue and PR events with resolved `cntrb_id`
5. **Messages** -- issue comments, PR comments, review comments with resolved `cntrb_id`
6. **Metadata** -- repo info, clone stats, traffic, releases

### Contributor resolution

Contributors are resolved in bulk with an in-memory write-through cache:

1. **Cache lookup** -- platform user ID to `cntrb_id` (avoids DB round-trips)
2. **Database lookup** -- `contributor_identities` table
3. **Create new** -- insert into `contributors` + `contributor_identities`

### Envelope processing

When an envelope (bundled issue or PR) is processed:

1. The parent entity is upserted first to obtain its database ID
2. All bundled children are upserted using that ID
3. Each child upsert failure logs a warning but does not abort the parent

### Error isolation

A failed upsert for one issue, PR, or message logs a warning but does not abort collection for the entire repo. This per-entity error isolation ensures that a single malformed record does not prevent thousands of good records from being stored.

---

## Phase 3: Facade (git)

After API data is processed, the facade phase handles git-level data. Analysis, scorecard, SBOM and vulnerability scanning all need the clone this phase makes, so a facade failure is recorded: `last_error` begins `facade collection failed:` and the job-complete line carries it, while an API repository's job still completes so its incremental anchor advances (a git-only repository's job fails, the clone being its whole collection). A default branch proved empty and, on GitHub and GitLab, a clone the forge refused with its own notice record nothing; the notice is stored and shown instead (see [troubleshooting](troubleshooting.md#git-clone-exit-status-128)). The walk also folds the commits it writes into daily per-author counts (`repo_commit_daily`), which the repository page's commit answers read instead of the file-level commits table (see [facade](../architecture/facade-commits.md#daily-commit-counts)).

### Bare clone

The repo is cloned as a bare repo (or fetched if a clone already exists):

```bash
REPO_URL=https://github.com/augurlabs/augur
CLONE_PATH=/data/aveloxis-repos/augurlabs-augur.git
# first time
git clone --bare "$REPO_URL" "$CLONE_PATH"
# subsequent runs — an explicit refspec, because git clone --bare
# writes no fetch refspec: a bare git fetch --all downloads objects
# but never advances refs/heads/*, leaving the clone permanently stale
git -C "$CLONE_PATH" fetch origin '+refs/heads/*:refs/heads/*' '+refs/tags/*:refs/tags/*' --prune
```

Bare clones are permanent and stored in the `repo_clone_dir` directory.

### Git log parsing

`git log --numstat` is run on the default branch only (via `git symbolic-ref HEAD` — matching the forge's metadata commit count) with a custom format string using field separators and record separators to reliably parse multi-line output. For each commit:

- **Per-file rows** are inserted into `commits` (one row per file touched per commit, matching Augur's data model)
- **Parent-child relationships** are inserted into `commit_parents`
- **Commit messages** are inserted into `commit_messages` (deduplicated per repo + hash)

### Affiliation resolution

Email domains from commit authors and committers are matched against the `contributor_affiliations` table:

- Exact domain match first (e.g., `user@redhat.com` matches `redhat.com`)
- Parent domain fallback (e.g., `user@mail.google.com` matches `google.com`)
- Populates `cmt_author_affiliation` and `cmt_committer_affiliation` on every commit row

### Facade aggregates

Aggregate tables are refreshed by SQL aggregation over the `commits` table:

- `dm_repo_annual` -- annual commit stats per contributor per repo
- `dm_repo_monthly` -- monthly stats
- `dm_repo_weekly` -- weekly stats
- `dm_repo_group_annual`, `dm_repo_group_monthly`, `dm_repo_group_weekly` -- group-level aggregates

**Cadence (v0.16.5+):** aggregates are refreshed **in bulk on the configured matview rebuild day** (`collection.matview_rebuild_day`, default Saturday). The scheduler calls `store.RefreshAllRepoAggregates` while collection workers are paused, alongside the materialized view refresh. Previously the facade recomputed these tables *after every single repo collection*, which on a fleet of thousands of repos amounted to tens of thousands of redundant single-repo aggregations per cycle — the matview-day bulk pass supersedes that work.

The per-repo helpers `RefreshRepoAggregates(repoID)` and `RefreshRepoGroupAggregates(repoID)` remain in `internal/db/aggregates.go` for manual/ops usage (e.g., recalculating a single repo after a correction). They are simply no longer invoked automatically from the facade.

---

## Phase 5: Commit author resolution

After facade completes, git commit author emails are resolved to GitHub user accounts. This is the Go implementation of the [augur-contributor-resolver](https://github.com/aveloxis/augur-contributor-resolver) scripts. The phase runs for GitHub repositories only. Commits of GitLab repositories and of other git hosts keep the author name and email from the git log.

### Resolution strategy (cheapest first)

1. **Noreply email parse** (free, no API call) -- `12345+user@users.noreply.github.com` extracts the login and `gh_user_id` directly from the email format
2. **Database lookup** -- checks `contributors` (by `cntrb_email`, `cntrb_canonical`) and `contributors_aliases` (by `alias_email`)
3. **GitHub Commits API** -- `GET /repos/{owner}/{repo}/commits/{sha}` names the GitHub account linked to the commit's **author**. Only that account is taken, and only its login and user id are kept from the answer
4. **GitHub Search API** -- `GET /search/users?q=email+in:email`, then, when that finds no one, the commit search `GET /search/commits?q=author-email:email`

A commit that no step resolves stays unresolved: its `cmt_author_platform_username` stays empty, and it is read again at the next collection.

### A commit is credited only to its author's account (0.30.5)

The answer of step 3 can name the account that **committed** the commit as well as the account of its author. Until 0.30.5, when it named no author account, the resolver took the committer's, if it named one. That credited a contributor's commit to the account that applied it: the account GitHub commits web edits and merges with, a mirror bot, a maintainer who applied a patch. The author's address was also attached to that account.

Since 0.30.5 the committer's account is not read. A commit whose author has no linked account goes on to step 4, and stays unresolved when the searches find no one. Those searches are requests the fallback used to save, so `search_attempts` and `search_time` on the `commit resolution complete` line rise for such commits. Attributions stored before 0.30.5 are not changed by it, and an address that was attached to an account before the upgrade still resolves to that account through step 2.

### An address GitHub has no account for is held for 30 days (0.30.5)

Steps 3 and 4 cost API requests, and an unresolved commit is tried again at every collection. To stop asking the same question each time, the resolver records the addresses it could not resolve in `aveloxis_data.unresolved_commit_emails`.

- **What starts a hold.** Step 3 answers for the commit that was asked about, with no account linked to its author, **and** step 4 ends with an answer about the address: both searches find no one, or GitHub answers that the address cannot be searched (a 422). The address's row then gets the time in `last_tried_at`.
- **What a hold does.** While `last_tried_at` is less than 30 days old, steps 3 and 4 are skipped for the address. Steps 1 and 2 still run first at every collection, so an address that step 2 can answer resolves there whether it is held or not. Step 2 answers when one live contributor row that has a GitHub login holds the address, itself or through an alias, in the spelling the commit has. It compares the address exactly, letter case included; the hold ignores letter case.
- **What does not start a hold.** A 404 for the commit, a commit that is no longer on the default branch, a search that was refused or failed for any reason other than that 422, running out of API keys, a shutdown, and an automated sender's address. Each of these is tried again at the next collection, except an automated sender's address, which is never asked about.
- **What a hold costs.** An author who links the address to a GitHub account during a hold is credited through steps 3 and 4 only after the hold ends, at the next collection of a repository that still has an unresolved commit of the address.
- **What a hold is not.** It is not a promise that an address is asked about once in 30 days. [Contributor resolution](../architecture/contributor-resolution.md#the-unresolved-address-hold-0305) lists the cases in which it is asked about sooner, and the addresses that are never held.

The 30 days have no configuration key. The answer recorded is that of the GitHub API the deployment collects from: github.com unless `github.base_url` names another server. After `github.base_url` is changed, holds started from the old server's answers stay in force until each is 30 days old.

[Contributor resolution, R12](../architecture/contributor-resolution.md#r12-commit-author-resolution-chain-order) has the exact rules and the log fields, and [troubleshooting](troubleshooting.md#a-commit-author-with-a-github-account-stays-unresolved) what to check when a known author stays unresolved. A commit lookup that GitHub answers with a 422 is an error, and 50 of them in a row stop the run: see [Commit resolution stops after fifty 422 answers](troubleshooting.md#commit-resolution-stops-after-fifty-422-answers).

### For each resolved author

- `cmt_author_platform_username` is set on all commit rows with that hash
- The contributor row is created or updated with a deterministic **GithubUUID**
- The row gets the account's login and user id. Five profile columns (`gh_node_id`, `gh_avatar_url`, `gh_url`, `gh_html_url`, `gh_type`) are filled where they are empty, from the account's identity row when it has one. The profile fields of the commit lookup's own answer are not stored
- Login renames are detected (same `gh_user_id`, different login) and updated
- An alias is created in `contributors_aliases` linking the commit email to the contributor
- After all commits are resolved, a bulk SQL backfill sets `cmt_ght_author_id` by joining `cmt_author_platform_username` to `contributors.gh_login`

---

## Periodic: Contributor enrichment and canonical emails

On a periodic scheduler ticker (default 30 minutes, `enrich_interval_minutes` — moved out of the per-job path in v0.18.29), `EnrichThinContributors` calls `GET /users/{login}` for contributors with missing profile data (empty company and location). This sets company, location and name from the profile when the profile has them, fills `cntrb_email` with the public email only when the column is empty (the first address observed stays, 0.29.216), fills an empty created_at, and sets `cntrb_canonical` from the public email (filtering noreply addresses; the profile's address replaces a stored canonical, an empty one clears nothing). That is the GitHub half, and it asks only for a login the row carries GitHub evidence for (0.29.283). The same tick then looks up GitLab members by their numeric GitLab user id (`GET /users/:id`, up to 100 a tick) and fills an empty company and location, nothing else.

**Token efficiency (v0.14.4+)**: Contributors are tracked via `cntrb_last_enriched_at` to prevent re-enriching users with genuinely empty GitHub profiles on every collection pass. They are retried after 30 days. (The separate `ResolveEmailsToCanonical` pass that older docs describe had not run since v0.19.7 and was removed in v0.29.68.)

---

## Phase 4: Analysis

After facade, a temporary full checkout is created from the bare clone (local copy, no network request). The analysis passes (dependency + lockfile scanning, libyear, scc) run against it; scorecard uses the same checkout before it is deleted. SBOM generation and vulnerability scanning follow as phases 6 and 7 (see the architecture docs for [vulnerabilities + SBOMs](../architecture/vulnerability-and-sbom.md)).

### Dependency scanning

Walks the checkout for manifest files across 14 ecosystems (the table below shows the core set; Elixir `mix.exs`, Dart `pubspec.yaml`, and C/C++ `Makefile`/`CMakeLists.txt` are also covered). Additionally, 19 lockfile formats are parsed for locked versions, the transitive dependency closure, and dependency edges (`vuln_scan_transitive`, default on):

| Manifest | Ecosystem |
|---|---|
| `package.json` | npm |
| `requirements.txt` | Python (pip) |
| `go.mod` | Go |
| `Cargo.toml` | Rust (Cargo) |
| `Gemfile` | Ruby (Bundler) |
| `pom.xml` | Java (Maven) |
| `pyproject.toml` | Python (PEP 621) |
| `setup.py` | Python (setuptools) |
| `build.gradle` | Java (Gradle) |
| `composer.json` | PHP (Composer) |
| `Package.swift` | Swift (SPM) |
| `*.csproj`, `*.fsproj`, `*.vbproj` | .NET (NuGet) |

Results are stored in `repo_dependencies`.

### Libyear calculation

For each versioned dependency, queries its package registry to compare the current version against the latest — 13 registries: npm, PyPI, Go proxy, crates.io, RubyGems, Maven Central, Packagist, Hex.pm, NuGet, pub.dev, Hackage, SwiftPM (via GitHub releases), CRAN (via crandb). Examples:

| Registry | URL |
|---|---|
| npm | `https://registry.npmjs.org/{pkg}` |
| PyPI | `https://pypi.org/pypi/{pkg}/json` |
| Go proxy | `https://proxy.golang.org/{mod}/@latest` |
| crates.io | `https://crates.io/api/v1/crates/{crate}` |
| RubyGems | `https://rubygems.org/api/v1/versions/{gem}.json` |

Libyear is calculated as:

```
libyear = (latest_release_date - current_release_date) / 365
```

Results are stored in `repo_deps_libyear`.

### Code complexity (scc)

If `scc` is installed, runs `scc -f json --by-file` against the checkout. Per-file metrics are stored in `repo_labor`:

- Programming language
- Total lines, code lines, comment lines, blank lines
- Cyclomatic complexity

Since v0.27.7, `repo_labor` holds only the **latest** snapshot per repo: each analysis run atomically rotates the previous per-file snapshot into `repo_labor_history` and inserts the fresh one in a single transaction. See `docs/architecture/analysis.md` ("Snapshot rotation and history") for the rotation semantics and the disk-reclaim operator note.

If `scc` is not installed, this phase is silently skipped.

### ScanCode Toolkit (license and copyright detection)

After SCC, [ScanCode Toolkit](https://github.com/aboutcode-org/scancode-toolkit) runs against the temporary checkout to detect per-file licenses, copyrights, and packages. ScanCode is a Python tool that provides precise, line-level attribution of licenses and copyright holders.

**Invocation:**

```bash
# The JSON the worker ingests
OUTPUT=/tmp/aveloxis-scancode/repo_123.json
# The temporary clone
CHECKOUT=/tmp/aveloxis-scancode/repo_123
scancode -clpi --only-findings --json "$OUTPUT" --quiet --timeout 300 "$CHECKOUT"
```

| Flag | Purpose |
|---|---|
| `-c` | Detect copyrights and holders |
| `-l` | Detect license expressions (SPDX) |
| `-p` | Detect package manifests |
| `-i` | Collect file info (type, language, hashes) |
| `--only-findings` | Omit files with no detections (reduces output) |
| `--quiet` | Suppress progress output |
| `--timeout 300` | 5-minute per-file timeout for pathological files |

**Decoupled worker pool (v0.21.0)**: ScanCode no longer runs inside the per-repo collection pipeline at all — a dedicated pool (`scancode_workers`) claims repos on its own 180-day cadence (`scancode_cadence_days`), makes its own shallow clone, and carries crash recovery, adaptive timeouts, and failure backoff. See [the scancode architecture doc](../architecture/scancode.md).

**Results** are stored in the `aveloxis_scan` schema (separate from `aveloxis_data`):

| Table | Contents |
|---|---|
| `scancode_scans` | Scan metadata: scancode version, duration, files scanned, files with findings |
| `scancode_file_results` | Per-file: SPDX license expression, copyrights, holders, license detections, package data (all as JSONB) |
| `*_history` | Previous scan results rotated before each new scan |

ScanCode data enriches other features:
- **SBOMs**: CycloneDX includes `evidence.licenses` and `evidence.copyright` on the root component. SPDX uses the aggregated SPDX expression for `licenseConcluded` (vs. `licenseDeclared` from the registry) and includes `copyrightText`.
- **Web dashboard**: The repo detail page shows a "Source Code Licenses" section with per-license file counts, OSI compliance, and a copyright holders list.

If ScanCode is not installed, this phase is silently skipped. Install it with `aveloxis install-tools`.

### OpenSSF Scorecard (remote-first, local fallback)

After dependency scanning, libyear, and SCC complete, the [OpenSSF Scorecard](https://github.com/ossf/scorecard) tool runs. Since v0.27.5 GitHub repos run **remote-first** (`--repo`, 18 checks, round-robining the key pool's tokens) and fall back to `--local` against the temporary checkout on error or timeout; GitLab and generic-git repos run local-only (11 checks). If no GitHub token can be lent — no GitHub keys configured, or every key quarantined, cooling down on a secondary rate limit, or refused by GitHub until its reset (v0.29.55) — a GitHub repo skips remote mode entirely (v0.29.10): scorecard without a token waits up to an hour for GitHub's rate limit, longer than the default 15-minute timeout. It runs `--local` at once instead, unless a remote result is already stored (next paragraph), or, with no checkout, is skipped with a WARN (`skip_reason=no_usable_token`) and retried next cycle.

A local result never replaces a stored remote result: the remote set has 18 checks and the local one 11, so a stored remote set is kept. Since 0.30.4 no local run is made over a stored remote set, because its result could not be written. This holds wherever local mode would run: after a failed remote attempt, when no GitHub token can be lent, when `github.base_url` is not public GitHub, and on a platform that only runs local mode. One WARN says so (after a failed remote attempt it is `scorecard remote attempt failed — local fallback not run`; the others name their own cause and say `a complete remote set is stored`), the phase line carries `skip_reason=remote_set_kept` with `ok=false` and `mode=none`, and the repository is tried again on its next cycle. With a local set or no set stored, local mode runs as before. If the stored result cannot be read, the local run is made and the write is decided when it is stored.

Local mode's advantages when it applies:

- **No second fetch**: scorecard reads the existing checkout. In remote mode it fetches the repository's files itself (as an archive, the default of its `--file-mode` flag).
- **No GitHub API calls**: the local check set (11 checks: Binary-Artifacts, Pinned-Dependencies, Dangerous-Workflow, Token-Permissions and the other file-based checks) evaluates the checkout without a token. Two local checks still use the network: Fuzzing reads OSS-Fuzz's public build status file and Vulnerabilities queries api.osv.dev, so a host with no outbound access fails those two. The GitHub-API checks (Code-Review, Maintained, Branch-Protection, CI-Tests, CII-Best-Practices, Contributors, Signed-Releases) exist only in remote mode.

Before running scorecard, the checkout's git remote origin is updated from the bare repo path to the actual GitHub/GitLab URL, so scorecard can resolve the remote for API-dependent checks.

Results are stored in `repo_deps_scorecard` with one row per check, including the check name, score (0-10), reason, and full details as JSONB. Previous results are rotated to `repo_deps_scorecard_history`.

The temporary checkout is deleted after scorecard completes. If scorecard is not installed, this phase is silently skipped. Install it with `aveloxis install-tools`.

**Token management**: scorecard borrows its tokens from the key pool (`KeyPool.LendTokens`): only usable keys are lent, each key's loan count is tracked, and the loan is returned when the subprocess exits. Concurrent scorecard subprocesses are capped by `collection.scorecard_max_concurrent` (v0.29.6).

#### When scorecard keeps running into its time limit

For some repositories scorecard runs until `collection.scorecard_timeout_minutes` ends the attempt, in remote mode and then again in local mode, at every collection cycle. Since 0.30.4 such a run is counted, and the attempts that follow are spaced out.

What you see:

- **When a run is counted:** one WARN, `scorecard ran into its time limit and stored nothing — counted; the collection job waits before it runs scorecard for this repository again`, with `failed_attempts` (how many such runs in a row), `timed_out_modes` (`remote`, `local` or `remote,local`) and `next_attempt_at`.
- **While the repository waits:** no WARN. The collection job skips its scorecard phase for the repository and runs everything else. The INFO line `scorecard phase complete` carries `skip_reason=backoff` with `ok=false` and `mode=none`, and the same `failed_attempts` and `next_attempt_at`.
- **After the wait:** the first collection cycle that reaches the phase at or after `next_attempt_at` runs scorecard again. A repository is never given up on.

The rules:

- The wait is the square of `failed_attempts` times `collection.days_until_recollect`, counted from the end of the last counted run, and never more than 30 days (the interval at which the installed tools are checked for updates). With the default of one day the waits are 1, 4, 9, 16 and 25 days and then 30; with seven days they are 7 and 28 days and then 30.
- A stored result puts the count back to 0.
- What is counted is an attempt that ended at the time limit, in a run that stored nothing. A failure that ends sooner is not counted and changes nothing. An attempt in which scorecard itself announced a rate-limit wait (below) is not counted: a key was refused, which says nothing about the repository. A stop of the collector is never counted.
- A GitHub repository whose remote attempt ends at the limit and whose local run then stores a result is not counted: it gets a result at every cycle. Its remote attempt still takes its full time at every cycle.
- The rule is the same for GitHub, GitLab and generic git repositories.
- `aveloxis run-scorecard` does not look at the wait: it runs every repository it lists. Its runs are counted and its stored results clear the count like any other; its WARN carries `next_attempt_at` too, the time from which the collection job runs scorecard for the repository again.
- If the count cannot be read, a WARN says `the failure count could not be read`, and scorecard runs.

One cause of such runs was traced to a check inside scorecard that waits on a package repository the repository's `pom.xml` declares; see [troubleshooting](troubleshooting.md#scorecard-phase-complete-with-skip_reasonbackoff-0304).

To list the repositories that are counted, and when each last ran into the limit:

```sql
SELECT repo_id, repo_git, scorecard_failed_attempts, scorecard_last_failed_at
FROM aveloxis_data.repos
WHERE scorecard_failed_attempts > 0
ORDER BY scorecard_failed_attempts DESC;
```

To have a repository tried again at its next collection cycle, clear its count (replace 12345 with its `repo_id`):

```sql
UPDATE aveloxis_data.repos
SET scorecard_failed_attempts = 0, scorecard_last_failed_at = NULL
WHERE repo_id = 12345;
```

#### Rate-limit waits inside scorecard

Each `scorecard attempt` line carries `rate_limit_waits` (0.30.4): how many times scorecard itself wrote that it was waiting on a GitHub rate limit during that attempt. It writes `Rate limit exceeded. Waiting ... to retry...` when a lent key has no requests left until its reset, and `Retry-After header set. Waiting ... to retry...` when GitHub asks it to pause. The field is on successful and failed attempts alike. A remote attempt with `timed_out=true` and `rate_limit_waits` above 0 slept out a limit on a lent key. Aveloxis counts the lines, and leaves an attempt that announced a wait out of the time-limit count described above. It does nothing else with them: it does not end the attempt early, retry it or skip it.

---

## Periodic tasks

In addition to per-repo collection, `aveloxis serve` runs these periodic tasks:

| Task | Interval | Description |
|---|---|---|
| **Org refresh** | Every 4 hours | Re-fetches organization membership lists to discover new repos |
| **Contributor breadth** | Every 15 minutes | Calls `GET /users/{login}/events` for up to 2,000 contributors per cycle (7-day jittered cooldown) to discover cross-repo activity. Results stored in `contributor_repo`. |
| **Materialized view rebuild** | Weekly (Saturday) | Pauses all collection workers, refreshes the 20 8Knot matviews, resumes collection |
| **Supply-chain view refresh** | Every `collection.supply_chain_refresh_hours` (default 24) | Refreshes the three Aveloxis-owned supply-chain views CONCURRENTLY (seconds); collection never pauses |
| **Gone-repo recheck** | Hourly tick, each repo every `gone_repo_recheck_days` (28) | v0.29.7: re-probes up to 500 "gone" (404/410/451-sidelined, dequeued) repositories per tick with an unauthenticated `HEAD`; a definitive 2xx clears the gone state and re-enqueues the repo. `gone_repo_recheck_disabled: true` switches it off. |

---

## Next steps

- [Monitoring](monitoring.md) -- track collection progress
- [Staged Pipeline Architecture](../architecture/staged-pipeline.md) -- deeper technical details
- [Contributor Resolution Architecture](../architecture/contributor-resolution.md) -- how identities are resolved
