# Distribution Worker (v0.24.0+)

Per-repo packaging-evidence collection — "where is each repo published, and how does it declare itself?" — is performed by the DistributionWorker, a dedicated decoupled worker pool inside `aveloxis serve`. Off by default; opt in via `collection.distribution_tracking_enabled = true`.

This document covers the design and operation of that worker. Operator-facing tuning lives in [`docs/getting-started/configuration.md`](../getting-started/configuration.md#distributionworker-v0240); this file explains *why* the system looks the way it does, what the data is good for, and how to interpret it.

## 1. The question this subsystem answers

For every repo Aveloxis tracks, the DistributionWorker answers two related questions:

1. **Is this repo published to any package registry, and if so, where?**
   Evidence sourced from external registries (deps.dev, ecosyste.ms), from GitHub itself (GitHub Packages, release-asset filename heuristics), or from in-repo manifest files (`package.json`, `Cargo.toml`, `setup.py`, `Project.toml`, `DESCRIPTION`, `meta.yaml`, and 12 other formats).

2. **Does this repo declare *intent* to publish — even if no registry record exists?**
   A `setup.py` with a real package name but no PyPI record means "someone wrote packaging metadata and never shipped it" — a useful signal for OSS health analysis and for distinguishing experimental code from public-facing libraries.

This is **distinct** from the existing dependency-tracking subsystem (`aveloxis_data.repo_deps_*`). That subsystem records what a repo *consumes*; the DistributionWorker records what a repo *publishes*.

## 2. Why a dedicated worker (the v0.24.0 design call)

The work is independent of every other per-repo phase:

- Doesn't need API tokens for the main scope. deps.dev is unauthenticated; ecosyste.ms supports an optional polite-pool email; GitHub Packages reuses the existing GitHub keys but the per-scan call count is small.
- Doesn't need a git clone. The Contents API delivers manifest files inline.
- Doesn't need facade. Repo statistics don't influence the result.
- Has its own cadence (180 days default) that's much longer than main collection's. Package-distribution mappings change rarely: a repo published as `pypi/foo` today is overwhelmingly likely still published as `pypi/foo` in six months.

Coupling this work into the main per-repo pipeline would extend per-cycle wall-clock for zero benefit; running it as a separate decoupled pool with its own concurrency cap and cadence is the same pattern v0.21.0 applied to scancode and v0.18.29 applied to enrichment.

## 3. The five evidence sources

The CompositeScanner consults up to five sources per scan, in this order:

| # | Source | Calls per scan | Auth |
|---|---|---|---|
| 1 | **deps.dev** reverse-lookup | 1 + N package-detail | none |
| 2 | **ecosyste.ms** repo lookup | 1 | optional `polite_email` header |
| 3 | **GitHub Release assets** | 1 (last 100 releases) | existing GitHub keys |
| 4 | **GitHub Packages** | 1–2 (user + org fallback) | existing GitHub keys |
| 5 | **GitHub Contents manifest walk** | 1 root listing + 1–N per detected manifest | existing GitHub keys |

### 3.1 deps.dev (`GET /v3/projects/github.com%2F{owner}%2F{repo}:packageversions`)

Google's open-source dependency database. Reverse-lookup across seven major registries (NPM, PyPI, Maven, Cargo, Go, RubyGems, NuGet). Aggregated by `(system, name)` into one `repo_distribution` row per package; version count plus first/latest publish timestamps.

Two API quirks that matter (both learned the hard way; see the v0.24.1 release notes):

- **Project ID is a single path segment.** Internal slashes must be percent-encoded as `%2F`. `url.PathEscape` over the whole `github.com/owner/repo` string handles this correctly; per-segment escape (the v0.24.0 bug) produces a 404 that's indistinguishable from "deps.dev doesn't know this repo".
- **`:packageversions` does NOT carry `publishedAt`.** The reverse-lookup endpoint returns versions without timestamps. To populate `first_published_at` / `latest_published_at`, the client chains one call per distinct `(system, name)` to `/v3/systems/{SYSTEM}/packages/{name}` and merges. Best-effort: a failed package-detail call silently leaves that package's timestamps at zero.

### 3.2 ecosyste.ms (`GET /api/v1/packages/lookup?repository_url=...`)

The long-tail ecosystem catalog. Conda, Homebrew, CRAN, Bioconductor, Packagist, Hex, pub.dev, Hackage, SwiftPM, plus ~50 others deps.dev doesn't index. Operator-supplied `distribution_tracking_polite_email` is sent as the HTTP `From:` header — ecosyste.ms uses this to route traffic into its polite-pool priority queue.

### 3.3 GitHub release-asset extension heuristic (`GET /repos/{o}/{r}/releases`)

For repos that ship release artifacts but don't appear on a public registry, the scanner catalogs the filename extensions of release assets across the most recent 100 releases. Recognized:

| Extension | Ecosystem stamped |
|---|---|
| `.whl` | pypi |
| `.gem` | rubygems |
| `.jar`, `.war`, `.ear` | maven |
| `.nupkg` | nuget |
| `.crate` | cargo |
| `.deb` | deb |
| `.rpm` | rpm |
| `.apk` | apk |

A repo with `.whl` and `.deb` in its assets gets two `repo_distribution` rows with `source = 'github_release_asset'` and ecosystems `pypi` and `deb` respectively. This catches privately-distributed packages and internal release workflows the public-registry sources can't see.

### 3.4 GitHub Packages (`GET /users/{o}/packages` → fallback `/orgs/{o}/packages`)

GitHub's own package registry. Best-effort: requires `read:packages` OAuth scope on the token; 403/404 → empty result rather than failure. The endpoint lists the OWNER's packages and we client-side filter by `repository.name == repo_name`; one page of 100 per package type is read (the same bound as releases, §3.3), so an owner with more than 100 packages of one type may hide this repository's packages past the first page — since v0.29.68 a full page logs a WARN naming the owner and type (by decision, the bound with the warning, not a per-repository walk of a large organisation's whole registry). The six supported `package_type` values (container, docker, maven, npm, nuget, rubygems) get iterated separately because GitHub doesn't support a combined query.

### 3.5 In-repo manifest walk (`GET /repos/{o}/{r}/contents/`)

Walks the repo root plus every first-level directory (bounded to 50 dirs for pathological monorepos) looking for well-known manifest files. The Phase D parsers extract the **declared package name** when one is present.

The Contents API returns at most 1,000 entries for one directory and says nothing when it stopped (live: `DefinitelyTyped/types`), and through v0.29.67 the partial listing was stored as a complete scan. Since v0.29.68 a root listing of 1,000 entries is re-read through the Git Trees API (`GET /repos/{o}/{r}/git/trees/HEAD`, non-recursive, which has no such cap); a tree GitHub truncates (100,000 entries) is a non-answer — the scan fails and keeps its snapshot. The first-level directory reads keep the Contents API by decision (the root tree carries each subtree's SHA, so a capped first-level directory could be re-read the same way; it is not): a first-level directory of 1,000 entries loses at most that directory's manifests.

GitHub's Git Database and Commits endpoints answer **409** ("Git Repository is empty") for a repository that is empty or unavailable (an empty repository is observed to answer 404 on the Contents API; that status table lists the status, not the cause). Since v0.29.68 a 409 on a read is `platform.ErrConflict`, a definitive answer (ClassSkip) taken in one request, where before it spent about 110 s of retries and then struck toward the sideline as a non-answer. The one reader that must NOT take it as "no files" is the trees fallback above: it runs after a Contents listing proved the repository populated, so every error of the tree read — 404, 409, 410 included — is a non-answer there (the scan fails and keeps its snapshot). (A 451, blocked for legal reasons, took the same retries until v0.29.58 and has since been a definitive gone answer.)

Recognized manifest files (v0.25.0 adds Julia, R/CRAN/Bioconductor, conda):

| File | manifest_type | Parser extracts |
|---|---|---|
| `package.json` | npm | `name` field |
| `Cargo.toml` | cargo | `[package].name` |
| `setup.py` | pypi | `setup(name=...)` arg (regex-based) |
| `setup.cfg` | pypi | `[metadata] name` |
| `pyproject.toml` | pypi | PEP 621 `[project].name` OR Poetry `[tool.poetry].name` |
| `pom.xml` | maven | the project's own `groupId:artifactId` (see below) |
| `go.mod` | go | the `module` path |
| `build.gradle` / `.kts` | maven | not read: the declared name is empty |
| `Gemfile` | rubygems | n/a — no name in Gemfile |
| `*.gemspec` | rubygems | `Gem::Specification.new` block `name` |
| `composer.json` | composer | `name` field |
| `mix.exs` | elixir | not read: the declared name is empty |
| `Package.swift` | swift | not read: the declared name is empty |
| `pubspec.yaml` | dart | not read: the declared name is empty |
| `*.csproj`/`.fsproj`/`.vbproj` | nuget | not read: the declared name is empty |
| `*.cabal` | haskell | not read: the declared name is empty |
| `conanfile.{py,txt}` | cpp | not read: the declared name is empty |
| `*.podspec` | swift | not read: the declared name is empty |
| `Project.toml` / `JuliaProject.toml` | julia | top-level `name = "..."` (v0.25.0) |
| `DESCRIPTION` | cran | `Package:` line (v0.25.0) |
| `meta.yaml` | conda | `package.name` (v0.25.0) |
| `recipe.yaml` | conda | `package.name` (v0.25.0) |

#### A declared name that cannot be stored unchanged (0.30.4)

A declared name that holds a zero byte, another control character or bytes
that are not UTF-8 is not a package name. It is never repaired: the manifest
row is kept and the name is left empty, so the repository's own-package list
and the names left out of its scan gain no name that nobody declared. A
registry row whose ecosystem or package name is such a value is not stored. A
manifest path is stored with those characters removed. The scan logs one WARN,
`distribution: values that cannot be stored unchanged were withheld`, with
`declared_names_withheld`, `registry_rows_withheld`, `paths_cleaned` and
`sample_manifest`. Before 0.30.4 PostgreSQL refused the whole completion for a
zero byte and the repository's scan failed every time; a name with bytes that
are not UTF-8 was stored with the replacement character, and one with another
control character as it was.

#### The declared name of a `pom.xml` (0.30.4)

The name is the `groupId:artifactId` of the project the pom describes, as Maven names it:

- The group is the project's own `<groupId>`. A project that writes none has its parent's, `<parent><groupId>`. That is how a module of a multi-module build gets its group.
- The artifact is the project's own `<artifactId>`. It is never inherited.

Only the elements written directly under `<project>` are read. A `groupId` or an `artifactId` of a dependency, a managed dependency, a plugin, a profile, an exclusion or a relocation belongs to another package, and the parent's `artifactId` is the parent's.

**Which poms are read.** Only poms at the repository's root or one directory below it are read (at most 50 directories). A module deeper in the tree has no manifest row and no declared name.

A pom in UTF-16 is read when the file starts with a byte-order mark.

**When the name is empty.** The manifest row is kept and the name is left empty in the cases below. The word in brackets is the reason the scan logs.

- The pom has no `artifactId`, or it has no group of its own and no parent's group. A `<groupId>` written empty is not inherited. (`no_coordinates`)
- The group or the artifact is written with a property (`${project.groupId}`, `${revision}`). Maven works such a value out from the whole build. The worker reads one file at a time, so it does not. (`property`)
- The two parts are not a Maven package name by the rules the dependency inventory uses: a template placeholder such as `@project.groupId@`, a space, a slash, a colon, a letter that is not ASCII, or an element inside the value. Maven refuses each of them. (`not_a_package_name`)
- The root element is not `<project>`. A namespace prefix on the root makes it another name. (`not_a_project_pom`)
- The file is not one well-formed XML document (`not_well_formed`):
  - text stands before the root element;
  - a tag, a comment, an instruction or a CDATA section does not end;
  - an instruction has no name, as in `<?>`;
  - an end tag does not close the element that is open, or the root never closes, as in a file cut short;
  - something other than white space, comments and instructions follows the root: a second root element, words or a CDATA section.
- An element the name is read from is written twice: a second `groupId` or `artifactId` of the project, a second `<parent>`, or a second `groupId` inside `<parent>`. Maven refuses such a pom, and which of the two is meant would be a guess. (`element_written_twice`)
- The file is in an encoding the reader cannot decide: UTF-16 without a byte-order mark, or UTF-32. (`not_decodable`)
- GitHub gave no content for the file: the file is larger than 1 MB, the file is empty, or the request for its content was answered 404 or 403, or was rejected. (`no_content`)

`aveloxis distribution-stats` shows an empty name as `(unparsed)`.

**The log line.** A scan that leaves a `pom.xml` without a name logs one line at INFO. It gives the number of `pom.xml` files, the number left without a name, and a count for each reason that occurred:

```text
level=INFO msg="distribution: pom.xml files left without a declared name" repo_id=7 owner=x repo=y poms=8 unnamed=6 not_well_formed=1 not_a_project_pom=1 element_written_twice=1 property=1 no_content=2
```

A scan that names every pom logs no such line. A scan that fails logs none either, because it stores nothing. The reason is not stored in any column.

**Known differences from Maven.** Maven 3.10.3 was asked about each of these.

Maven names the project, and the name is left empty here:

- A part of the name starts with a dot or a dash, or the name is longer than the dependency inventory accepts (`not_a_package_name`).
- A part is written with a property that the pom itself sets, or as `${project.parent.groupId}` (`property`).
- The document type has an internal subset that holds a `>`, as in `<!DOCTYPE project [ <!ENTITY e "x"> ]>`. The reader takes a document type to end at its first `>` and does not read a subset (`not_well_formed`).
- A UTF-8 file starts with two byte-order marks (`not_well_formed`).
- The file is UTF-16 without a byte-order mark (`not_decodable`).

Maven refuses the pom, and a name is still given here. It is made only of what the project's own elements say:

- The pom has an element Maven does not know, such as `<GroupId>`.
- The pom declares XML 1.1, or has empty lines before the XML declaration.
- Another element holds an entity Maven does not define.
- A comment holds two dashes. It is passed over to its own end.
- An element the name is not read from is written twice, such as `<version>`.

Until 0.30.4 the name was the first `groupId` and the first `artifactId` anywhere in the file outside `<parent>`. A module that writes no group was named with the group of its first dependency or plugin: `org.slf4j:service` for the module `service` of the parent `com.example:parent`, whose first dependency is `org.slf4j:slf4j-api`. A pom whose own `artifactId` comes after its plugins took the first plugin's. A group or an artifact written with a property was stored as the property's text.

The stored names change when a repository is scanned again, because a scan replaces the repository's manifest rows (§5.3). The names stored before stay in `repo_distribution_manifest_history`, as every earlier snapshot does.

A repository is scanned again when its last scan is older than `collection.distribution_tracking_interval_days` (180 by default). A scan that was left partial is repeated sooner (§5.4). Until its next scan a repository keeps the names it has. In three cases that takes longer, or does not happen:

- While the worker is off (`collection.distribution_tracking_enabled`, off by default), no repository is scanned.
- An archived repository is not scanned again (§10).
- After ten failed scans in a row a repository waits another full interval before it is tried again (§6.4).

The vulnerability scan takes the repository's own packages from these names. What the change means for findings is described under [The repository's own packages](vulnerability-and-sbom.md#the-repositorys-own-packages).

#### The stored names compared with the analysis's reading (0.30.5)

The analysis has a clone of the whole repository. Since 0.30.5 it can read the declared names from that clone and count how they differ from the rows this worker stored. The setting is `collection.own_package_names_compare`, and it is off by default. It is a measurement: one INFO line of counts for each analysed repository, and nothing stored. [Declared package names compared with the distribution worker](analysis.md#declared-package-names-compared-with-the-distribution-worker-0305) has the line, the meaning of each count and the way to run it.

What that means on the worker's side:

- **Nothing about the worker changes.** It lists, reads and stores as before, with the setting on or off. The comparison is one read-only statement per analysis, over `repo_distribution_manifest` and the repository's own row.
- **The analysis reads names with this worker's name readers** and types files by the table above. What the readers are handed is not the same. The worker gets the root and first-level listing from GitHub at the time of its scan, and hands a reader each file's bytes as GitHub serves them. The analysis gets today's clone, at any depth, and reads a file with a byte-order mark dropped and UTF-16 turned into UTF-8 before the reader runs. So the two sides can differ in three ways: in which files they see, in when they saw them, and, for a file with a byte-order mark or in UTF-16, in the answer the same bytes give (the analysis page has the cases).
- **The rows are read as they stand when the analysis runs.** They can be as old as the cadence, and older for an archived or sidelined repository.
- **The line prints two columns of the repository's row as they are stored, and no verdict.** `worker_last_run_recorded` says whether `distribution_last_run` holds a time, and `worker_failed_attempts` is `distribution_failed_attempts`. A scan that ends without an error sets the time and puts the count back to 0. The tenth failed scan in a row sets the time too (§6.4). The reset of §6.4 clears the time and leaves the rows of the earlier scan. Failed scans leave the rows of the last scan that ended without an error. So a recorded time with no rows does not by itself mean that this worker looked and found no manifest.
- **A repository that is not on github.com has no rows** (§7). The worker still claims it, asks the forge nothing, and records the pass as it records a scan that found no manifest: a last-run time and a failure count of 0. The comparison then shows `worker_last_run_recorded=true` with `worker_rows=0` for a repository the worker never looked into. The line does not say whether the worker lists a repository; its `platform` field is where to start.
- **The two limits of the listing are on the line.** The worker descends into at most 50 first-level directories and gets at most 1,000 entries of each. The line gives the clone's own two counts beside those limits, so a reader can tell when the analysis counted manifests the worker cannot have listed.
- **With this worker off, the comparison has one side.** The worker is off by default. Where it has never run there is no recorded time and no row for any repository, and the line counts only what the analysis read.

## 4. The headline analysis query

The point of capturing *both* registry evidence AND in-repo manifest intent is to surface the gap between them:

```sql
SELECT r.repo_owner||'/'||r.repo_name,
       m.manifest_type, m.package_name_declared
FROM aveloxis_data.repos r
JOIN aveloxis_data.repo_distribution_manifest m USING (repo_id)
LEFT JOIN aveloxis_data.repo_distribution d
  ON d.repo_id = m.repo_id AND d.ecosystem = m.manifest_type
WHERE d.distribution_id IS NULL;
```

The join compares two vocabularies: `manifest_type` is the word in the table
above, and `ecosystem` is the registry's name as its source gave it. A
manifest row matches only where the two words are the same. Where they
differ, the manifest appears in this result whether or not its package is
published. Examples, not a full list: `composer` against the registry's
`packagist`, `swift` against `swiftpm`, `haskell` against `hackage`, and
`cran` against `bioconductor` for a Bioconductor package.

"Which repos declare packaging intent in a manifest but were never observed on a public registry?" Operator-side surfacing is `aveloxis distribution-stats --orphans`. It compares the two words in the same way as the query above, so a manifest whose type is not the registry's word for its ecosystem (`composer`, `swift` and `haskell` among them) is listed as an orphan even when its package is published.

Use cases for this query:

- **Maintainer engagement**: a repo with `setup.py` declaring `name = "foo"` but no `pypi/foo` row is either (a) a private package, (b) abandoned packaging work, or (c) a name conflict that prevented release. All three are actionable signals for an OSS-health analyst.
- **Supply-chain inventory**: distinguishing libraries published for external use from libraries used internally by a single project.
- **Counter-intuitive case detection**: a repo with `pypi/foo` evidence but no manifest is also interesting — it usually means the build/release tooling lives elsewhere (a CI pipeline, a meta-repo) and the source repo doesn't carry its own packaging metadata. Worth investigating before relying on the source repo as a source of truth.

## 5. Schema

### 5.1 Repo-level columns

Three columns added to `aveloxis_data.repos`:

```sql
distribution_last_run         TIMESTAMPTZ  -- when last successful scan completed
distribution_failed_attempts  INTEGER DEFAULT 0  -- consecutive failure counter
distribution_last_failed_at   TIMESTAMPTZ        -- backoff gate input
distribution_scan_complete    BOOLEAN DEFAULT TRUE  -- v0.25.0: was the last scan full?
```

Plus partial index `idx_repos_distribution_due` ON `(distribution_last_run NULLS FIRST) WHERE COALESCE(repo_archived, FALSE) = FALSE` so the claim query's planner picks an index, not a sequential scan.

### 5.2 The four distribution tables

```
repo_distribution                    — current registry / Packages / asset evidence
repo_distribution_history            — prior snapshots, rotated on rescan
repo_distribution_manifest           — in-repo manifest evidence
repo_distribution_manifest_history   — prior manifest snapshots
```

Current tables carry a natural-key UNIQUE constraint:

- `repo_distribution` UNIQUE on `(repo_id, ecosystem, package_name, source)`. The `source` column distinguishes deps.dev rows from ecosyste.ms rows from github_release_asset rows — when multiple sources observe the same package, they coexist as multiple rows so each source's data quality stays auditable.
- `repo_distribution_manifest` UNIQUE on `(repo_id, manifest_path)`. A monorepo with two `setup.py` files in different subdirectories produces two rows.

History tables do NOT carry those UNIQUE constraints (v0.25.1 fix — see its release notes). They hold many snapshots over time per logical key.

### 5.3 Rotation semantics

`MarkDistributionComplete` runs in one transaction:

1. `INSERT INTO repo_distribution_history SELECT * FROM repo_distribution WHERE repo_id = $1` — copies current rows into history, preserving the `data_collection_date` they were observed at.
2. Same for `repo_distribution_manifest`.
3. `DELETE FROM repo_distribution WHERE repo_id = $1`.
4. `DELETE FROM repo_distribution_manifest WHERE repo_id = $1`.
5. Insert fresh observations.
6. Stamp `distribution_last_run = NOW()` and reset the failure counters.

History accumulates: an analyst querying "when did `pypi/seaborn` first appear in deps.dev's view of this repo?" can `SELECT MIN(data_collection_date)` against the union of `repo_distribution_history` and current. The rotation is what lets historical questions be answered.

### 5.4 The v0.25.0 `distribution_scan_complete` column

When a scan completes with a transient error in any external source — circuit breaker tripped, upstream 500-storm, deps.dev DNS hiccup — `scanComplete = FALSE` is stamped along with whatever rows DID arrive. The claim query then re-claims the row on the next dispatcher tick, ahead of any cadence-elapsed rows:

```sql
WHERE (r.distribution_last_run IS NULL
       OR (COALESCE(r.distribution_scan_complete, TRUE) = FALSE
           AND COALESCE(r.distribution_failed_attempts, 0) < 10)
       OR r.distribution_last_run < NOW() - $1::interval)
ORDER BY
    COALESCE(r.distribution_scan_complete, TRUE) ASC,   -- partials first
    r.distribution_last_run NULLS FIRST,
    r.repo_id
```

This was added because the pre-v0.25.0 behavior would stamp `last_run = NOW()` on a partial scan and then hide that repo behind the 180-day cadence gate. A repo affected by a short ecosyste.ms outage would have stripped-down distribution coverage for half a year. The `scan_complete` column lets the work be re-done as soon as the source recovers.

The partial-reclaim branch applies only below the strike limit (v0.29.68). The tenth failure stamps `last_run = NOW()` as the sideline's cadence gate (§6.4), and the branch bypassed that gate: a sidelined repository whose last scan was partial came back every time its 200-minute backoff elapsed, forever, instead of resting for the cadence.

## 6. Worker architecture

### 6.1 Components

```
                aveloxis_data.repos.distribution_*
                          ▲
                          │
              ┌───────────┼────────────┐
              │                        │
              ▼                        ▼
      ClaimNextDistributionRepo   MarkDistributionComplete /
      (FOR UPDATE SKIP LOCKED)    RecordDistributionFailure
              │                        ▲
              ▼                        │
        ┌───────────┐             ┌─────────┐
        │dispatcher │──jobs chan─▶│ runner  │
        │(30s pace) │             │  pool   │
        │           │             │ (N=4)   │
        │ Healthy() │             └─────────┘
        │  pause?   │                  │
        └───────────┘                  ▼
              ▲                  CompositeScanner
              │                        │
              │             ┌──────────┼─────────────┬──────────────┐
              │             ▼          ▼             ▼              ▼
              │        deps.dev  ecosyste.ms   GitHub releases  Contents walk
              │            │           │             │               │
              └────────────┴───────────┴─────────────┴───────────────┘
                                  Healthy() consulted on each tick
```

### 6.2 The lifecycle of a single scan

1. **Dispatcher pacing**: at least `distribution_tracking_start_interval_s` (default 30s) between successful scan starts — a deadline the one dispatcher stamps after each handoff, whatever the worker count — and before each start the dispatcher checks `scanner.Healthy()`. If unhealthy (the ecosyste.ms circuit breaker is open — v0.25.0) the dispatcher sleeps 60s and re-checks; otherwise it calls `ClaimNextDistributionRepo`.
2. **Claim**: SQL acquires the row lock with `FOR UPDATE SKIP LOCKED` and returns a `DistributionJob` carrying the open transaction. Worker death rolls back; row becomes immediately re-claimable.
3. **Scanner runs**: the CompositeScanner consults all five sources sequentially. Per-source errors are tracked (v0.25.0 per-source-class accounting); the scanner returns a partial result if any sources succeeded, with one exception (v0.29.55): a GitHub source that failed **without an answer** fails the whole scan.
4. **Mark complete or record failure**:
   - A GitHub source (release assets, packages, the manifest listing including its first-level directories, or a manifest's content) failed without an answer → the scan fails, and `RecordDistributionFailure` records it as below. Nothing is rotated or replaced. "Without an answer" means anything other than an answer about the repository (404, 410, 409 for an empty repository (v0.29.68), a 403 that is not a rate limit, 204, the pagination cap, a rejected request for one manifest's content): for example retries exhausted, a body that did not decode, an empty key pool, a truncated root tree, an unsolicited 304 (the readers never solicit one, so it says nothing about the repository; v0.29.68), or ANY answer to the tree read after a capped listing (§3.5). A rejected request (400/422) on a WHOLE source — the root listing, the releases or the packages — is a non-answer since v0.29.68: it is the forge's answer about the request, not about the repository's distributions, and as an answer it emptied those GitHub-sourced rows and stamped the scan complete. A rejected listing of ONE first-level directory stays an answer for that directory (it is skipped and the scan completes without it) — the same boundary as the Contents API's 1,000-entry cap above: a first-level directory loses at most its own manifests. Before v0.29.55 these errors were swallowed, so the stored manifest snapshot was replaced by whatever part was seen and the scan stamped complete for the 180-day cadence. Marking such a scan incomplete was rejected, because an incomplete row re-claims immediately with no backoff.
   - All sources succeeded OR at least one returned clean data → `MarkDistributionComplete` rotates rows to history, inserts the fresh observations, stamps `scan_complete = TRUE` (or `FALSE` if any source was incomplete), commits. If the completion write fails, what it had begun is undone and the scan is recorded as failed on the same claim (0.30.4); if that record cannot be written either, the claim is rolled back with nothing recorded. Before 0.30.4 a failed completion write rolled the claim back with nothing recorded, and the repository took every start of the worker for as long as the write kept failing.
   - Every enabled source errored AND zero data collected → `RecordDistributionFailure` increments the failure counter, stamps `last_failed_at = NOW()`, commits. On the 10th consecutive failure, also stamps `last_run = NOW()` so the cadence gate sidelines the row. Retries back off quadratically in the failure count.

### 6.3 Per-call vs source-level circuit breakers (v0.25.0)

The ecosyste.ms client carries a source-level circuit breaker:

- After `CircuitBreakerThreshold = 10` consecutive transient failures (5xx, transport errors), trips and stays open for `CircuitBreakerPause = 1 hour`.
- While open, `LookupPackages` short-circuits with `(nil, ErrCircuitOpen)`. The scanner treats this like a 404-class miss for that source — does NOT increment the all-sources-failed counter, just propagates as "ecosyste.ms had nothing to say".
- `IsCircuitOpen()` exposes the state read-only for the dispatcher's `Healthy()` check.

Per-call short-circuit alone wasn't enough. Under v0.24.x semantics, an outage would let ~120 repos/hour (the dispatcher's 30 s start gap, then as now) get stamped with permanent "complete scan" cadence locks for the full 180-day window, having seen no ecosyste.ms data. The v0.25.0 dispatcher pause + `distribution_scan_complete` column fix both halves of the problem:

- **Pause prevents NEW dispatches** during an outage. The fleet sits still.
- **`scan_complete = FALSE` makes the trip-cohort immediately re-eligible** once the breaker reopens. The ~10 repos that DID dispatch during the breaker-tripping threshold cohort don't stay broken for six months.

### 6.4 Failure backoff (v0.21.4 pattern)

`RecordDistributionFailure` uses the same quadratic backoff as the scancode worker. A scan that panics is recorded as a failed scan through the same call (0.30.4), and so is a scan whose completion write returns an error. A panic while the outcome is written releases the claim with nothing recorded:

```
backoff_window = 120s × max(failed_attempts, 1)²
```

Schedule: 2m → 8m → 18m → 32m → 50m → 72m → 98m → 128m → 162m → 200m → sideline at the 10th failure (`distribution_last_run = NOW()` stamped, cadence gate excludes for the full interval — a partial scan included, since v0.29.68).

Operator override to retry sooner:

```sql
UPDATE aveloxis_data.repos
SET distribution_failed_attempts = 0,
    distribution_last_failed_at = NULL,
    distribution_last_run = NULL
WHERE repo_id = X;
```

## 7. GitHub-only for v1

The CompositeScanner short-circuits when `repo_git` does not contain `github.com`. Reasons:

- deps.dev's reverse-lookup is github.com-specific (the URL path literally embeds `github.com`).
- GitHub Contents / Packages / Releases APIs obviously don't apply to GitLab.
- ecosyste.ms DOES support `gitlab.com` lookups — but a one-source scan would be misleading because operators reading the output would expect parity with the GitHub side.

A GitLab-aware variant is a future-release candidate if operator demand surfaces.

## 8. Operator CLI

```bash
# Fleet-wide rollup: total repos / scanned / with-registry / with-manifest / manifest-without-registry
aveloxis distribution-stats

# The headline analysis query as a CLI:
aveloxis distribution-stats --orphans

# Per-repo drill-down — current rows from both tables plus failure-counter state:
aveloxis distribution-stats --repo augurlabs/augur
```

Read-only. No locks. Safe to run alongside an active `aveloxis serve`.

## 9. Config knobs

All under `collection` in `aveloxis.json`:

```jsonc
{
  "collection": {
    "distribution_tracking_enabled": false,            // master switch
    "distribution_tracking_interval_days": 180,        // cadence
    "distribution_tracking_workers": 4,                // concurrent scans
    "distribution_tracking_start_interval_s": 30,      // min gap between starts
    "distribution_tracking_polite_email": "",          // optional ecosyste.ms From: header
    "distribution_tracking_user_agent": "",            // optional UA override
    "distribution_tracking_cross_check_sources": true  // v0.25.0: always-query-both
  }
}
```

Throughput math at defaults: the 30 s minimum start gap is enforced by the one dispatcher, whatever the worker count, so at most 120 starts/hour (2,880/day). A 3,300-repo fleet completes its first pass in ~27.5 hours; subsequent rescans are paced by the 180-day cadence gate (each repo scans roughly twice per year, ≈556 scans/day at 100K repos).

See [`docs/getting-started/configuration.md`](../getting-started/configuration.md) for the per-field operator reference table.

## 10. What the subsystem does NOT do

- Does NOT scan archived repos. Partial-index predicate + claim-query filter both exclude `repo_archived = TRUE`. Archived repos can't change their packaging anyway.
- Does NOT refresh materialized views over the distribution tables. The weekly matview rebuild doesn't include them; if matview-backed coverage queries become useful later, the work is a small addition to `internal/db/matviews.go`.
- Does NOT expose distribution data via the REST API. Operators write a follow-up endpoint that surfaces `repo_distribution` or the orphan query if their workflow demands it; `internal/api/` was deliberately left untouched in v0.24.0 to keep the release focused.
- Does NOT classify "package was removed from the registry between observations" automatically. The history tables make the data available — current row absent + history row present + later than the most recent rotation = removal — but no automatic surfacing exists yet.
- Does NOT understand monorepo subprojects. Each `setup.py` becomes its own `repo_distribution_manifest` row (correct), but the registry side has no concept of "this `pypi/foo` corresponds to the `subdir/setup.py` manifest, not the root one." If a monorepo publishes multiple packages, the manifest-to-registry pairing requires manual analyst interpretation.

## 11. Cross-references

- **Architectural cousin**: [`scancode.md`](scancode.md) covers the v0.21.0 ScancodeWorker, which uses the same decoupled-pool pattern for a different domain (per-file license + copyright scanning). Read both to understand the shape Aveloxis applies to "work that doesn't fit the per-job budget".
- **Schema rationale**: history-table UNIQUE constraint drop is documented in the v0.25.1 release notes — explains why `LIKE … INCLUDING ALL` was wrong for history tables and how the fix preserves the PK while dropping the natural-key constraints.
- **Source-of-truth files**:
  - `internal/collector/distribution/` — worker + scanner
  - `internal/manifest/declared_name.go` — the manifest type table and the declared-name readers (since 0.30.5; in `internal/collector/distribution/` and `internal/platform/github/` before)
  - `internal/platform/depsdev/`, `internal/platform/ecosystems/` — external API clients
  - `internal/platform/github/distribution.go` — release-asset / Packages / Contents handlers
  - `internal/db/distribution_store.go` — claim / mark-complete / record-failure
  - `internal/db/schema.sql` lines defining the four tables
  - `cmd/aveloxis/distribution_stats_cmd.go` — operator CLI

## 12. v0.25.x escape hatches (ephemeral)

The DistributionWorker subsystem accumulated several operator-facing controls during the v0.24.0 → v0.25.x evolution that exist specifically to manage the transition pain. They are documented here as a coherent group because they share the same lifecycle: useful now, scheduled for removal when v0.24.x support ends.

### What's in the group

**Two `aveloxis.json` keys** under `collection`:

- `distribution_tracking_cross_check_sources` (v0.25.0, default `true`) — operator-mandated lock-in that both deps.dev AND ecosyste.ms are queried for every repo. Trades ~2× external-registry API budget for cross-source verification.
- `distribution_tracking_immediate_partial_reclaim` (v0.25.3, default `true`) — controls whether the v0.25.0 partial-scan immediate-reclaim semantic is active. When `false`, partial scans wait for normal cadence; the ORDER BY tiebreaker still prioritizes them among cadence-elapsed rows.

**Three migration steps** that run on every `aveloxis migrate`. Each was written for one cohort, and each is held back only by its own predicate, so a step whose predicate keeps matching runs again at every migrate:

- **v0.24.1 reset** — fixes the silent-data-loss cohort from the v0.24.0 deps.dev URL-encoding bug. Predicate: `distribution_last_run IS NOT NULL AND NOT EXISTS (any deps.dev row in repo_distribution)`. On a database that never holds a deps.dev row, this clears every last-run time at every migrate. The v0.25.3 repair below then gives a last-run time back to each repository that holds rows, so the worker claims again only the repositories that hold none.
- **v0.25.0 reset** — clears failure-tracking columns for repos sidelined under the pre-v0.25.0 strict scanner contract. Predicate: `distribution_failed_attempts > 0`. This matches at every migrate: each upgrade sets the failure count of every repository the worker had set aside after failed scans to 0 and clears its last-run time. The v0.25.3 repair gives the time back to those that hold rows; the others are claimed again.
- **v0.25.3 repair** — stamps `distribution_last_run = MAX(data_collection_date)` for the v0.25.0/v0.25.1 transition cohort whose scans rolled back on the 23505 rotation bug. Predicate: `distribution_last_run IS NULL AND EXISTS (row in either distribution table)`.

### Why they exist

Each artifact corresponds to a specific incident from the v0.24.0–v0.25.3 evolution:

| Version | Incident | Lasting artifact |
|---|---|---|
| v0.24.0 ships | deps.dev URL-encoded each `/` separately, producing 404s. Silent data loss across the deps.dev source. | v0.24.1 reset migration |
| v0.24.0 ships | Strict scanner contract: any error + zero data = failure. Julia/R/conda repos (where the GitHub-side classifier didn't recognize their manifests) got sidelined after ecosyste.ms transient outages. | v0.25.0 reset migration; loosened contract; ecosyste.ms breaker; Julia/R/conda manifest recognition |
| v0.25.0 ships | Per-call breaker alone leaks data — the partial-scan cohort gets `last_run = NOW()` stamped during outages and disappears for 180 days. | `distribution_scan_complete` column; immediate-reclaim WHERE branch; dispatcher pause on `Healthy() = false`; `cross_check_sources` lock-in flag |
| v0.25.0 deploy | Immediate-reclaim exposes a latent v0.24.0 schema bug: history tables inherited UNIQUE constraints via `LIKE … INCLUDING ALL`. Every second rotation tripped 23505. Dispatcher loops every 30s. | v0.25.1 schema fix (selective UNIQUE drop, keep PK) |
| v0.25.0/v0.25.1 transition | ~1,700+ repos under v0.25.0 had their `MarkDistributionComplete` transactions rolled back by the rotation bug — work done, work discarded, `distribution_last_run` never stamped. | v0.25.3 repair migration; immediate-reclaim disable knob |

The knobs and migrations represent operator control over a **transitional problem**. Fleets that started on v0.25.1+ never experienced the underlying bugs and don't need the migrations to fire — the WHERE clauses make them no-ops automatically. Fleets that crossed the transition lean on this group to recover gracefully.

### Lifecycle and planned deprecation (target: 2027)

These settings are **explicitly ephemeral**, scheduled for removal as v0.24.x support ages out:

| Stage | Aveloxis version | Behavior |
|---|---|---|
| **Current (v0.25.3+)** | Knobs default to `true` (preserve v0.25.0 behavior). Migrations run idempotently. Documented as transitional. |
| **Mainstream v0.24.x EOL** | a future release (the original v0.26.x/v0.27.x milestone passed without the WARN being added — the knobs remain functional and default-on) | Both knobs emit a startup WARN if present in `aveloxis.json`. Defaults unchanged. Operators on fresh installs see no warning. |
| **Full removal** | Two minor versions after EOL warn | JSON fields removed from `CollectionConfig`. Operators with the keys still in their `aveloxis.json` get a fatal "unknown config key" startup error. Migrations stay (they're cheap idempotent no-ops on healthy data) but their docs get pruned. |

Target year for "v0.24.x support officially ends": **2027**. By then, no operator should still be running a fleet whose first collection was under v0.24.0–v0.25.0, and the only purpose the knobs and migrations served — managing the v0.25.x transition — will be historical.

The intent is operator clarity. When you read `aveloxis.json` and see these keys, you know they're not part of the stable long-term surface. When you stop seeing them in the example config (post-deprecation), they've fully aged out.

### What operators on fresh installs should do

Nothing. Leave both knobs absent from `aveloxis.json` and the defaults handle the rest. The migrations are no-ops on a fresh DB because there are no rows matching the WHERE clauses.

### What operators upgrading through v0.25.x should do

1. Deploy **v0.25.1** to fix the rotation bug.
2. Deploy **v0.25.3** — the v0.25.3 repair migration runs on next `aveloxis migrate`, stamping `distribution_last_run` for the lost-completion cohort.
3. Watch the worker for a cycle to confirm new partial scans are still re-claimable (the v0.25.0 immediate-reclaim is still on by default).
4. Once the fleet is steady-state and the urgent-re-collection cohort is empty, optionally set `"distribution_tracking_immediate_partial_reclaim": false` in `aveloxis.json` to switch to cadence-only operation. This is the stable steady-state mode.

This sequence — fix the bug, repair the residue, optionally tighten operational controls — is the v0.25.x recovery path in three steps.
