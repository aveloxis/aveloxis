# Aveloxis Schema Documentation

*Reference documentation for the Aveloxis database schema -- the Go-based open source community health metrics collection pipeline.*

---

## Overview

Aveloxis uses four PostgreSQL schemas. This reference documents the two that carry the bulk of the data model:

- **`aveloxis_data`** -- Collected open source community health data. Contains tables for repositories, contributors, issues, pull requests, commits, releases, messages, dependency information, and aggregated data mart views. These tables hold the output of collection workers that talk to GitHub, GitLab, and local git clones.

- **`aveloxis_ops`** -- Operational and orchestration tables. Contains the collection queue, staging area, API credentials, user accounts, worker state, and configuration. These tables drive the collection pipeline itself.

The other two are described elsewhere:

- **`aveloxis_scan`** -- ScanCode per-file license and copyright results, plus their history. See [ScanCode worker](architecture/scancode.md).

- **`aveloxis_augur_data`** -- The Augur-compatibility layer. It holds no base tables of its own: just views over `aveloxis_data` for the entities whose column names differ from Augur's (`repo`, `repo_info`, `issues`, `pull_requests`, `releases`, `message`). 8Knot reads through it with `search_path = aveloxis_augur_data,aveloxis_data`. See [Augur migration](getting-started/augur-migration.md).

The data and ops schemas maintain full parity with Augur's `augur_data` and `augur_operations` schemas. All `CREATE TABLE` statements use `IF NOT EXISTS` and inserts use `ON CONFLICT DO NOTHING` for idempotent migrations.

---

## Metadata Columns

Most tables in `aveloxis_data` include four provenance columns. They are documented once here and referenced as **"Standard metadata columns"** in the per-table documentation below.

| Column | Type | Default | Description |
|--------|------|---------|-------------|
| `tool_source` | TEXT | `'aveloxis'` | Identifies which component created the row. Values: `'aveloxis'` (API collection), `'aveloxis-facade'` (git log parsing), `'aveloxis-commit-resolver'` (commit author resolution). Used for data provenance and debugging. |
| `tool_version` | TEXT | `''` | Version of the tool that created the row. Currently empty; reserved for future use. |
| `data_source` | TEXT | `''` | Where the raw data came from. Values: `'GitHub API'`, `'GitLab API'`, `'git'`. Distinguishes API-sourced from git-sourced data. |
| `data_collection_date` | TIMESTAMPTZ | `NOW()` | Timestamp of when this row was inserted or last updated. Auto-set to `NOW()` on insert. Used to track data freshness and identify stale records. |

---

## aveloxis_data Schema

### Core Tables

#### platforms

Lookup table for supported forge platforms. Seeded on schema creation with GitHub (1), GitLab (2), and Mailing List (6 — the transport platform for mailing-list-sourced rows; see [Mailing-list ingestion](architecture/mailing-list.md)).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `platform_id` | SMALLINT (PK) | Seeded | Primary key. `1` = GitHub, `2` = GitLab, `6` = Mailing List. |
| `platform_name` | TEXT NOT NULL UNIQUE | Seeded | Human-readable platform name. |

---

#### repo_groups

Logical groupings of repositories, typically representing a project, organization, or research cohort.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_group_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `rg_name` | TEXT NOT NULL | User input | Name of the repo group (e.g., "CHAOSS", "Linux Foundation"). |
| `rg_description` | TEXT | User input | Free-text description of the group. |
| `rg_website` | TEXT | User input | URL for the group's website. |
| `rg_recache` | SMALLINT | User input | Flag indicating whether the group should be re-cached. `1` = yes. |
| `rg_last_modified` | TIMESTAMPTZ | Auto-generated | Timestamp of last modification. Defaults to `NOW()`. |
| `rg_type` | TEXT | User input | Classification of the group type. |
| | | | *Standard metadata columns* |

---

#### repos

Central repository table. Every collected repository has exactly one row here. All entity tables (issues, PRs, commits, etc.) reference `repo_id`.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGSERIAL (PK) | Auto-generated | Primary key, referenced by nearly every other table. |
| `repo_group_id` | BIGINT (FK -> repo_groups) | User input | The group this repo belongs to. |
| `platform_id` | SMALLINT NOT NULL (FK -> platforms) | User input | `1` for GitHub, `2` for GitLab. |
| `repo_git` | TEXT NOT NULL UNIQUE | User input | Git clone URL. Serves as the natural unique key. |
| `repo_name` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | Short repository name (e.g., `"augur"`). |
| `repo_owner` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | Owner or namespace (e.g., `"chaoss"`). |
| `repo_path` | TEXT | Computed | Local filesystem path to the cloned repo (used by facade). |
| `repo_description` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}?statistics=true` | Repository description from the forge. |
| `primary_language` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | Primary programming language. |
| `forked_from` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | URL of the parent repo if this is a fork. |
| `repo_archived` | BOOLEAN | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | Whether the repo is archived on the forge. |
| `platform_repo_id` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | The forge's numeric ID for this repo, stored as text for cross-platform compatibility. |
| `created_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | When the repo was created on the forge. |
| `updated_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | When the repo was last updated on the forge. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_git)`

---

**Operational lifecycle columns on `repos`** (added over the v0.21–v0.29 series, not itemized above): the scancode worker family (`scancode_last_run`, `scancode_version`, `scancode_locked_at/pid/boot_id/host`, `scancode_output_path`, `scancode_failed_attempts`, `scancode_timeout_attempts`, `scancode_skip_reason`), the distribution worker family (`distribution_last_run`, `distribution_scan_complete`, `distribution_failed_attempts`, `distribution_last_failed_at`), the scorecard phase's failure count (`scorecard_failed_attempts`, `scorecard_last_failed_at`; 0.30.4 — written by the scorecard run of the collection job and of `aveloxis run-scorecard`: the count of runs in a row that ended at `collection.scorecard_timeout_minutes` with nothing stored, and when the last of them ended; a stored result sets the count to 0 and the time to NULL; the collection job skips its scorecard phase until that time plus the square of the count times `collection.days_until_recollect`, at most 30 days), `whitespace_head_hash` (incremental whitespace-walk marker), `added_at` (stable fleet-entry stamp), `data_changed_at` (v0.29.73 — stamped in the same transaction as each write of data the repository's pages show that can happen outside a collection job: every scorecard write (the job's phase and `aveloxis run-scorecard`), every scancode snapshot, every vulnerability insert or resolution, the CVSS rescore of `heal-vulnerabilities --rescore-only` and `heal-libyear --apply` on the repositories whose rows they change, and `aveloxis collect` at the end of each repository's run — so the API replaces its cached answers for that repository; NULL = never stamped), `vuln_scan_last_run` (v0.28.1 — completed-OSV-scan stamp; NULL = never provably scanned), `repo_gone_at` (v0.28.1 — the distinct "no longer reachable on its forge" state, cleared on resurrection), `repo_gone_checked_at` (v0.29.7 — when that state was last re-verified; the scheduler's recheck ticker claims on it), and `metadata_backfill_attempted_at` (v0.29.69 — when the startup metadata backfill last got an answer from the forge for this repository: metadata written, or a definitive not-found; NULL = never answered; the repository is not asked again until one recollect interval has passed), and `repo_unavailable_reason` / `repo_unavailable_url` (v0.29.70 — the forge's own message for a blocked or disabled repository and its https notice link; shown on the repository page; cleared when a clone succeeds or the gone state is lifted), and `first_commit_at` / `last_commit_at` (v0.29.70 — the MIN and MAX of the repository's plausibly dated commit author timestamps (from 1970-01-02 to two UTC days from now; a bogus date never becomes a bound, and a stored one is repaired on the next walk — 2026-10-07), maintained by the facade so the repository page and chart floors never scan a large repository's commit rows; NULL until the repository's next collection, or for a gone repository its next gone recheck, fills them), and `commit_daily_complete_at` (v0.29.75 — when `repo_commit_daily` last became the repository's complete daily picture: a facade walk whose every commit was proven written, or `heal-commit-daily`'s fill; NULL = the daily rows, if any, are not authoritative, the readers take the commits table and the heal command lists the repository; the migrate that adds the column stamps, on that run only, every repository that already has rows). See `schema.sql` for the authoritative column list.

#### repo_gone_history

The gone HISTORY (0.29.140): one row per stretch during which a repository did not
resolve on its forge. `repos.repo_gone_at` is the current state only and is cleared
when the repository comes back; this table keeps every episode so the repository
page can say "not reachable from the 4th to the 5th" after the fact (the
2026-11-05 microsoft/bobsql case: re-created upstream, probed while still 404,
back a day later). Opened by `SidelineRepo` — the one gone marker (prelim, `mark-gone-repos`, `reconcile-repos`), which removes the queue row in the same transaction — in the same statement as the stamp,
closed by whichever clearer lifts it (`ClearRepoGone`, `ResurrectRepo`,
`ResurrectIfListed`, a forge-ID adoption), or by the dedup merge or the rename heal, which carry a merged duplicate's
episodes to the repository that stays. Its open episode ends at the first
evidence that the upstream was reachable after it began (a restoration a probe
or clearer observed in either row's history, or a metadata snapshot; a
merge's own closures are inferred and do not count), since a gone row is
rechecked only about every 28 days and can be stale. The same evidence splits
a gone winner's stale open episode: when a definitive gone observation came
after it (the duplicate's open episode, or the winner's latest gone mark), the
winner's old stretch is closed at the evidence and the current one starts at
the earlier of those observations; with neither, the episode is left for the
recheck (the winner stays marked gone either way). With
no such evidence the duplicate's open episode arrives
closed at the merge when the winner is reachable; when the winner is gone too,
the two open episodes are one outage and fold into the winner's, which starts
at the earlier observation (no stretch reads "back" for an outage that has not
ended);
at most one open episode per repository
(`uq_repo_gone_history_open`). Born empty on every fleet; the ledgered 0.29.140
migrate step opens an episode for each row already stamped (status `0`, source
`backfill-0.29.140`). Shown on the repository page as `gone_history` of `/stats`.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `episode_id` | BIGSERIAL PK | — | Row identity. |
| `repo_id` | BIGINT NOT NULL FK → repos | `SidelineRepo` | The repository. |
| `gone_at` | TIMESTAMPTZ NOT NULL | `SidelineRepo` (`repos.repo_gone_at` of the same statement; the backfill copies the stored stamp) | When the probe saw the repository gone. |
| `gone_status` | SMALLINT NOT NULL DEFAULT 0 | `SidelineRepo` from the probe's HTTP status (404, 410, 451) | `0` = unknown (backfilled rows, and a current stretch a merge restarted at the repository's latest gone mark, whose status the marker does not keep). |
| `gone_source` | TEXT NOT NULL DEFAULT '' | `SidelineRepo` | The writer that saw it gone: `prelim`, `gone-recheck`, `mark-gone-repos`, `reconcile-repos`, `backfill-0.29.140`; `''` for a current stretch a merge restarted at the latest gone mark (the writer is not kept). |
| `restored_at` | TIMESTAMPTZ | the clearer, in its statement | When the repository was seen again; NULL while the episode is open. |
| `restored_source` | TEXT NOT NULL DEFAULT '' | the clearer | The writer that saw it back: `prelim`, `gone-recheck`, `mark-gone-repos`, `reconcile-repos`, `forge-id-adoption`, `org-scan`; `collection` when a merge closed a stale episode at the first metadata snapshot after it (a restoration a merge found keeps its writer's name); `dedup-repos` and `rename-heal` when a merge closed a duplicate's open episode with no such evidence because the repository that stays is reachable (an inference, which later merges do not read as evidence). |
| `tool_source`, `tool_version`, `data_source`, `data_collection_date` | TEXT / TIMESTAMPTZ | schema defaults | Provenance. |


#### repo_forge_id_changes

A repository deleted and re-created upstream under the same URL (v0.29.62; intel/Enterprise-RAG,
GNOME/gimp-macos-build on 2026-09-16; microsoft/bobsql on 2026-10-29): the org scan sees a forge ID
other than the stored one and RECORDS it here — observation only (SR-7), `repos` untouched — until an
administrator adopts the change (the admin Approvals page or `aveloxis adopt-forge-id`), which moves
`repos.platform_repo_id` and stamps the row. The repository page shows adopted changes
(`forge_id_changes` of `/stats`) because the statistics cover two histories; the charts mark the
boundary. Read with a fallback when `observed_private` does not exist yet (an api started before
the 0.29.140 migrate): the visibility is then unknown.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `change_id` | BIGSERIAL PK | sequence | |
| `repo_id` | BIGINT NOT NULL FK → repos | the org scan (`recordForgeIDObservation`), or the adoption when the scan never saw the change | The repository. |
| `old_forge_id` | TEXT NOT NULL | the org scan: `repos.platform_repo_id` at observation; the adoption: the stored id it replaces | One row per (repo, old, new) pair. |
| `new_forge_id` | TEXT NOT NULL | the org scan: the listing's id; the CLI: the forge's answer | The re-created repository's id. |
| `first_observed_at` | TIMESTAMPTZ NOT NULL | default `NOW()` at the first observation | |
| `last_observed_at` | TIMESTAMPTZ NOT NULL | the org scan, every repeat observation | |
| `forge_created_at` | TIMESTAMPTZ | the org scan (the listing's `created_at`); the CLI (the forge's); kept when a later observation lacks it | When the forge created the new repository: the era boundary the charts mark (its first observation when absent). |
| `adopted_at` | TIMESTAMPTZ | `adoptForgeIDInTx` (the admin page's `AdoptPendingForgeIDChange`, the CLI's `AdoptForgeID`) | NULL = pending. |
| `adopted_by` | TEXT NOT NULL DEFAULT '' | the adoption: the administrator's login (`user <id>` when the lookup fails, `operator` for an operator actor); the CLI: the invoking OS user's login, else `operator` | |
| `note` | TEXT NOT NULL DEFAULT '' | the adoption: the administrator's note (≤ 1,000 characters) | |
| `observed_private` | BOOLEAN | the org scan (0.29.140: GitHub `private`, GitLab `visibility <> 'public'`), every observation — the last listing wins; the CLI's adoption records the forge's answer; the admin page's adoption keeps the recorded value | NULL = unknown (recorded before 0.29.140, or by a scan that carried no visibility). An adoption resurrects a gone-stamped repository only when this is FALSE (KNOWN public): prelim's probe is unauthenticated, unknown is not proof. |
| `tool_source` / `tool_version` / `data_source` / `data_collection_date` | TEXT / TEXT / TEXT / TIMESTAMPTZ | defaults; `tool_version` via `setToolVersionDefaults()` | Augur provenance columns. |

#### repo_groups_list_serve

Mailing list registry + per-list collection state. Each row is a list the MailingListWorker collects; the `mlls_*` columns (v0.25.7) carry the claim/checkpoint/lock state. See [Mailing-list ingestion](architecture/mailing-list.md).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `rgls_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_group_id` | BIGINT NOT NULL (FK -> repo_groups) | User input | The repo group this mailing list belongs to. |
| `rgls_name` | TEXT | User input | Mailing list name. |
| `rgls_description` | TEXT | User input | Description of the mailing list. |
| `rgls_sponsor` | TEXT | User input | Organization sponsoring the list. |
| `rgls_email` | TEXT | User input | List address (e.g. `dev@kafka.apache.org`). |
| `mlls_system` | TEXT | Registration | Archive system definition that applies (`apache_ponymail`, `lore_public_inbox`). Non-empty = collectable by the worker. |
| `mlls_last_month` | TEXT | Worker | `yyyy-mm` backfill checkpoint (resume point). |
| `mlls_scan_complete` | BOOLEAN | Worker | Partial-scan flag; FALSE → re-eligible immediately. |
| `mlls_failed_attempts` | INTEGER | Worker | Consecutive failure counter (quadratic backoff; sideline at 10). |
| `mlls_last_failed_at` | TIMESTAMPTZ | Worker | Backoff gate input. |
| `mlls_last_run` | TIMESTAMPTZ | Worker | Last successful tail-refresh. |
| `mlls_locked_at` / `mlls_locked_pid` / `mlls_locked_boot_id` | TIMESTAMPTZ / INTEGER / TEXT | Worker | `(pid, boot_id)` crash-recovery lock; a lock older than 2h is presumed dead. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_group_id, rgls_email)`

---

#### email_message

A mailing-list email as a first-class entity (v0.25.7) — peer to `issues` / `pull_requests` / `pull_request_reviews`. The body lives in `messages` (linked via `email_message_ref`); this table carries the classification (Axis A) and repo association (Axis B). Declared after `issues`/`pull_requests`/`messages` in `schema.sql` because it FK-references all three. See [Mailing-list ingestion](architecture/mailing-list.md).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `email_message_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` / `repo_group_id` / `rgls_id` | BIGINT (FKs) | Worker | The repo / group / list this message came from. |
| `platform_id` | SMALLINT NOT NULL (FK -> platforms) | Worker | Always `6` (Mailing List). |
| `ml_system` | TEXT | Worker | Archive system (`apache_ponymail`, `lore_public_inbox`). |
| `message_id_header` | TEXT NOT NULL UNIQUE | Email | RFC-822 Message-ID (idempotency key). |
| `list_address` / `list_id_header` | TEXT | Email | List the message came from. |
| `subject` / `sender_email` / `sent_at` | TEXT / TEXT / TIMESTAMPTZ | Email | Parsed header fields. |
| `in_reply_to` / `references_chain` / `thread_root_id` | TEXT | Email | Threading: In-Reply-To, References, resolved thread root. |
| `has_patch` | BOOLEAN | Classifier | Body contains a patch. |
| `msg_class` | TEXT | Classifier | Axis A: `issue_event`, `patch_submission`, `review`, `github_mirror`, `commit_notify`, `vote`, `announce`, `result`, `discuss`, `support`, `unclassified`. |
| `classification_source` | TEXT | Classifier | Which rule fired (subject_regex / body_url / sender / list_id / list_address). |
| `is_mirror` / `mirrors_url` | BOOLEAN / TEXT | Classifier | Mirror-list mail that echoes GitHub activity. |
| `signaled_repo_url` | TEXT | Classifier | Axis B: canonical repo URL the message signals (captured even if not in catalog). |
| `signaled_repo_id` | BIGINT (FK -> repos, ON DELETE SET NULL) | Resolver | Resolved repo FK (NULL until the URL matches a loaded repo). |
| `linked_issue_id` / `linked_pull_request_id` / `linked_pr_review_id` | BIGINT (FKs) | Router / mirror-link resolver | Routed target when the message is an issue/PR/review event. The GitBox-mirror half is keyed on the GraphQL node ID recovered from the Message-ID (v0.28.20). |
| `linked_external_key` / `linked_commit_hash` | TEXT | Router | Jira/Bugzilla key / commit the message references. 100% populated on `issue_event` rows — the state backfill's join key. |
| `projected_kind` | TEXT | Router | What this email became: `issue` / `pr` / `review` / `mailing_list_only` / empty = not yet projected. Derived from the post-COALESCE links so a failed resolver can never assert absence (v0.28.20). |
| `linked_msg_id` | BIGINT (FK -> messages) | Jira collector | v0.29.0: the NATIVE message row that supersedes this notification (a Jira API comment collected directly; pilot-validated ±2-minute match). NULL = the notification is the sole record and still counts. Analytics precedence `native > notification` keys off this stamp. |
| | | | *Standard metadata columns* (`tool_source` defaults to `Aveloxis Mailing List Collector`) |

---

#### email_message_ref

Bridge from `email_message` to the shared `messages` table (the body), mirroring `issue_message_ref` / `pull_request_message_ref`.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `email_msg_ref_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `email_message_id` | BIGINT NOT NULL (FK -> email_message) | Worker | The email entity. |
| `msg_id` | BIGINT NOT NULL (FK -> messages) | Worker | The body row in `messages`. |
| `repo_group_id` | BIGINT (FK -> repo_groups) | Worker | Group context. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(email_message_id, msg_id)`

---

### Contributors

#### contributors

Platform-agnostic contributor identity. Each unique person across GitHub and GitLab maps to one row. Contains both canonical fields and platform-specific profile data.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `cntrb_id` | UUID (PK) | Auto-generated (`gen_random_uuid()`) | Primary key. Referenced by issues, PRs, commits, etc. |
| `cntrb_login` | TEXT NOT NULL | GitHub REST: `/users/{login}`, GitLab: `/projects/{id}/members/all` | Platform login/username as first observed. Never a person's name: empty for a contributor known only by an address (a mailing-list sender, a GitLab git author). Rows written before that rule may hold a git author's name. |
| `cntrb_email` | TEXT | GitHub REST: `/users/{login}`, GitLab: `/projects/{id}/members/all` | Email address (may be empty if private). |
| `cntrb_full_name` | TEXT | GitHub REST: `/users/{login}`, GitLab: `/projects/{id}/members/all`; for an email-only row made for a GitLab git author, the git author name from `/projects/{id}/repository/contributors` (written when the row is made, never onto an existing row; left empty above 1,344 bytes) | Full display name. |
| `cntrb_company` | TEXT | GitHub REST: `/users/{login}` | Company affiliation from profile. |
| `cntrb_location` | TEXT | GitHub REST: `/users/{login}` | Location string from profile. |
| `cntrb_canonical` | TEXT | Computed / `aveloxis-commit-resolver` | Canonical email used for identity merging. |
| `cntrb_type` | TEXT | GitHub REST: `/users/{login}` | Account type (e.g., `"User"`, `"Bot"`, `"Organization"`). |
| `cntrb_fake` | SMALLINT | Computed | Flag for synthetic/placeholder contributors. `1` = fake. |
| `cntrb_deleted` | SMALLINT | Computed | Soft-delete flag. `1` = deleted. |
| `cntrb_long` | NUMERIC(11,8) | Computed | Longitude from geocoded location. |
| `cntrb_lat` | NUMERIC(10,8) | Computed | Latitude from geocoded location. |
| `cntrb_country_code` | CHAR(3) | Computed | ISO 3166 country code from geocoded location. |
| `cntrb_state` | TEXT | Computed | State/province from geocoded location. |
| `cntrb_city` | TEXT | Computed | City from geocoded location. |
| `cntrb_last_used` | TIMESTAMPTZ | Computed | Timestamp of most recent activity by this contributor. |
| `gh_user_id` | BIGINT | GitHub REST: `/users/{login}` | GitHub's numeric user ID. |
| `gh_login` | TEXT | GitHub REST: `/users/{login}` | GitHub login name. |
| `gh_url` | TEXT | GitHub REST: `/users/{login}` | GitHub API URL for this user. |
| `gh_html_url` | TEXT | GitHub REST: `/users/{login}` | GitHub profile URL. |
| `gh_node_id` | TEXT | GitHub REST: `/users/{login}` | GitHub GraphQL node ID. |
| `gh_avatar_url` | TEXT | GitHub REST: `/users/{login}` | GitHub avatar image URL. |
| `gh_gravatar_id` | TEXT | GitHub REST: `/users/{login}` | Gravatar ID (legacy). |
| `gh_followers_url` | TEXT | GitHub REST: `/users/{login}` | API URL for followers list. |
| `gh_following_url` | TEXT | GitHub REST: `/users/{login}` | API URL for following list. |
| `gh_gists_url` | TEXT | GitHub REST: `/users/{login}` | API URL for gists. |
| `gh_starred_url` | TEXT | GitHub REST: `/users/{login}` | API URL for starred repos. |
| `gh_subscriptions_url` | TEXT | GitHub REST: `/users/{login}` | API URL for subscriptions. |
| `gh_organizations_url` | TEXT | GitHub REST: `/users/{login}` | API URL for orgs membership. |
| `gh_repos_url` | TEXT | GitHub REST: `/users/{login}` | API URL for user's repos. |
| `gh_events_url` | TEXT | GitHub REST: `/users/{login}` | API URL for user's events. |
| `gh_received_events_url` | TEXT | GitHub REST: `/users/{login}` | API URL for received events. |
| `gh_type` | TEXT | GitHub REST: `/users/{login}` | GitHub account type string. |
| `gh_site_admin` | TEXT | GitHub REST: `/users/{login}` | Whether user is a GitHub site admin. |
| `gl_web_url` | TEXT | GitLab API v4: `/projects/{id}/members/all` | GitLab profile web URL. |
| `gl_avatar_url` | TEXT | GitLab API v4: `/projects/{id}/members/all` | GitLab avatar URL. |
| `gl_state` | TEXT | GitLab API v4: `/projects/{id}/members/all` | GitLab account state (e.g., `"active"`). |
| `gl_username` | TEXT | GitLab API v4: `/projects/{id}/members/all` | GitLab username. |
| `gl_full_name` | TEXT | GitLab API v4: `/projects/{id}/members/all` | GitLab display name. |
| `gl_id` | BIGINT | GitLab API v4: `/projects/{id}/members/all` | GitLab numeric user ID. |
| `cntrb_created_at` | TIMESTAMPTZ | GitHub REST: `/users/{login}`, GitLab API v4 | When the account was created on the forge. |
| `cntrb_last_search_attempted_at` | TIMESTAMPTZ | search-resolve ticker (v0.19.2) | Cooldown stamp: when email→user search was last attempted (success or miss). |
| `cntrb_last_enriched_at` | TIMESTAMPTZ | enrichment ticker (v0.18.29) | Cooldown stamp: last `/users/{login}` profile enrichment. |
| `cntrb_last_breadth_at` | TIMESTAMPTZ | breadth worker (v0.20.17) | Cooldown stamp: last `/users/{login}/events` breadth attempt — stamped once the contributor's events are stored, or after a fetch error for that user, so the claim queue drains; a circuit trip, an insert failure or a shutdown leaves it unstamped for the next cycle. |
| `gh_state` | TEXT | placeholder backfill (v0.20.12) | `'unresolved'` = a login observed in commit data that never resolved via the API; empty = normal. NOT a claim the account was deleted. |
| `gh_activity_class` | TEXT | activity classifier (v0.27.57) | `public-active` / `private-active` / `dormant` / `no-observable-activity`; empty = never checked OR unresolvable at any batch size (v0.27.81). |
| `gh_public_contribs_year` / `gh_restricted_contribs_year` | INTEGER | activity classifier | Calendar-year public / private-disclosed contribution counts from contributionsCollection. |
| `gh_last_contribution_year` | INTEGER | activity classifier | Max contribution year observed. |
| `gh_activity_checked_at` | TIMESTAMPTZ | activity classifier | Cooldown stamp for the classifier. |
| `gh_history_backfilled_at` | TIMESTAMPTZ | history backfill (v0.27.58) | NULL = daily-history backfill pending — consumers must render "history pending", never "active nowhere else". |
| `gh_history_failed_at` | TIMESTAMPTZ | history backfill | When the contributor's last history fetch failed. The history sweep does not claim the contributor again for 24 hours after it. NULL when no fetch has failed since the last stored history or done mark. |
| `gh_history_failures` | INTEGER NOT NULL DEFAULT 0 | history backfill (0.30.4) | How many history fetches in a row have failed for this contributor. The statement that stamps a failed fetch (`gh_history_failed_at`) adds one; a stored history, or an answer that marks the contributor done without one, sets it to 0. For observation only: no claim reads it and no index holds it. Counting starts when the column is added. See [Monitoring](guide/monitoring.md#contributors-whose-history-keeps-failing-0304). |
| | | | *Standard metadata columns* (`tool_source` — note: `'Aveloxis Jira Collector'` marks a contributor MINTED for a Jira-only identity, v0.29.0; `'Aveloxis Mailing List Collector'` marks an email-only mint) |

**Unique index:** `(cntrb_login) WHERE cntrb_login != ''`

**Expression statistics (created by `aveloxis migrate`, 0.29.329):** `contributors_deleted_expr` on `COALESCE(cntrb_deleted, 0)` and `contributors_gh_login_lower_expr` on `lower(gh_login)`. Without them the planner prices the "not deleted" filter and a login lookup at 0.5% of the table whatever the data says (an expression has no statistics of its own, and the partial index on `LOWER(gh_login)` gives the planner none for the whole table). The migrate analyzes the table only while one of them has no statistics yet, and keeps an object made by hand under the same name.

---

#### contributor_identities

Maps a contributor to per-platform identities. One `cntrb_id` may have identities on both GitHub and GitLab.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `identity_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `cntrb_id` | UUID NOT NULL (FK -> contributors) | Computed | The canonical contributor this identity belongs to. |
| `platform_id` | SMALLINT NOT NULL (FK -> platforms) | Computed | Which platform this identity is on. |
| `platform_user_id` | BIGINT NOT NULL | GitHub REST: `/users/{login}`, GitLab API v4: `/projects/{id}/members/all` | Numeric user ID on the platform. |
| `login` | TEXT NOT NULL | GitHub REST: `/users/{login}`, GitLab API v4 | Username on the platform. |
| `name` | TEXT | GitHub REST: `/users/{login}`, GitLab API v4 | Display name. |
| `email` | TEXT | GitHub REST: `/users/{login}`, GitLab API v4 | Email address. |
| `avatar_url` | TEXT | GitHub REST: `/users/{login}`, GitLab API v4 | Avatar image URL. |
| `profile_url` | TEXT | GitHub REST: `/users/{login}`, GitLab API v4 | Profile page URL. |
| `node_id` | TEXT | GitHub REST: `/users/{login}` | GitHub GraphQL node ID (empty for GitLab). |
| `user_type` | TEXT | GitHub REST: `/users/{login}`, GitLab API v4 | Account type. Default `'User'`. |
| `is_admin` | BOOLEAN | GitHub REST: `/users/{login}`, GitLab API v4 | Whether the user is a site/instance admin. |

**Unique constraint:** `(platform_id, platform_user_id)`

---

#### contributors_aliases

Maps alternate email addresses to a contributor. The identity bridge for everything that only knows an email: the commit resolver's git-email→API unification AND the mailing-list sender-attribution chain (on one large deployment, 163,236 email bodies were attributable ONLY through this table). FOUR writer families, each stamping its own provenance (v0.29.0 — `tool_source` was previously hardcoded to the commit resolver on every path, which misled provenance audits): the commit resolver's two alias paths, the mailing-list sender-resolve linker, and the v0.20.2 rename-merge loser-alias insert.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `cntrb_alias_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `cntrb_id` | UUID NOT NULL (FK -> contributors) | commit resolver / mailing-list resolve / rename merge | The contributor this alias belongs to. |
| `canonical_email` | TEXT NOT NULL | writer (COALESCEd from the contributor's canonical) | The contributor's canonical email. |
| `alias_email` | TEXT NOT NULL UNIQUE | writer | An alternate email that maps to this contributor. The UNIQUE is what bounds attribution fan-out to one contributor per address. |
| `cntrb_active` | SMALLINT NOT NULL | writer | Whether this alias is active. `1` = active. |
| `cntrb_last_modified` | TIMESTAMPTZ | Auto-generated (insert only) | Alias rows are insert-only — no refresh writer exists by design. |
| | | | *Standard metadata columns* |

---

#### jira_identities

Every Jira identity observed via the REST API, raw and permanent
(v0.29.0). `jira_name` is the Server-era stable username — the field
Atlassian Cloud's API no longer exposes, which is why these rows are
banked early. `cntrb_id` links to a contributor ONLY on an unambiguous
match or a deliberate mint; ambiguous stays NULL with the raw identity
preserved (SR-6). See the identity chapter in
[Human provenance](architecture/human-provenance.md).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `jira_identity_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `jira_name` | TEXT NOT NULL UNIQUE | Jira API | The stable Server-era username (the matching key). |
| `jira_user_key` | TEXT | Jira API | The internal `JIRAUSERnnnn` key. |
| `display_name` | TEXT | Jira API | Display name (the secondary matching arm). |
| `cntrb_id` | UUID (FK -> contributors) | `ResolveJiraIdentity` / `MintJiraContributor` | NULL = unmatched or ambiguous — never a guess. |
| `match_method` | TEXT NOT NULL | Resolver | `login` / `display` / `minted` / empty (unmatched). |
| `first_seen` / `last_seen` | TIMESTAMPTZ | Auto / resolver | First observation (immutable) / refreshed per sighting. |
| | | | *Standard metadata columns* |

---

#### contributor_affiliations

Maps email domains to organizational affiliations. Used to attribute commits and activity to companies/organizations.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `ca_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `ca_domain` | TEXT NOT NULL UNIQUE | User input / Augur import | Email domain (e.g., `"redhat.com"`). |
| `ca_start_date` | DATE | User input | Date the affiliation began. Default `'1970-01-01'`. |
| `ca_last_used` | TIMESTAMPTZ | Computed | When this affiliation was last matched. |
| `ca_affiliation` | TEXT | User input | Organization name (e.g., `"Red Hat"`). |
| `ca_active` | SMALLINT | User input | Whether this mapping is active. `1` = active. |
| | | | *Standard metadata columns* |

---

#### contributor_repo

Records contributor activity events tied to specific repositories. Tracks which contributors interact with which repos and how.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `cntrb_repo_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `cntrb_id` | UUID NOT NULL (FK -> contributors) | GitHub REST: `/issues/events`, `/repos/{o}/{r}/contributors` | The contributor involved. |
| `repo_git` | TEXT NOT NULL | GitHub REST: `/repos/{o}/{r}` | Git URL of the repo. |
| `repo_name` | TEXT NOT NULL | GitHub REST: `/repos/{o}/{r}` | Repository name. |
| `gh_repo_id` | BIGINT NOT NULL | GitHub REST: `/repos/{o}/{r}` | GitHub's numeric repository ID. |
| `cntrb_category` | TEXT | Computed | Category of the contribution (e.g., event type). |
| `event_id` | BIGINT | GitHub REST: `/issues/events` | Platform event ID that triggered this record. |
| `created_at` | TIMESTAMPTZ | GitHub REST: `/issues/events` | Timestamp of the event. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(event_id, tool_version)`

---

#### unresolved_commit_emails

The commit resolver's record of commit author addresses that it could not match to a GitHub account. One row per address, compared without letter case. Only commits of GitHub repositories reach it, because the commit resolver runs for GitHub repositories only.

The resolver writes a row the first time a collection ends with a commit of the address unresolved. It reads the table at the start of each run, to find the addresses it does not ask GitHub about again yet: an address whose `last_tried_at` is less than 30 days old is held, and the commit lookup and the e-mail searches are skipped for it ([Contributor resolution, R12](architecture/contributor-resolution.md#r12-commit-author-resolution-chain-order)). Apart from the migrate's removal of duplicate rows, nothing else reads the table, and nothing works through its rows to match them later.

A row does not say that the address is unresolved today. No row is removed or changed when its address later resolves; the resolver asks the contributor tables first, and then does not act on the row. The table holds no identity.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `email_unresolved_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `email` | TEXT NOT NULL | `aveloxis-commit-resolver`, from the commit's author address (`commits.cmt_author_raw_email`) | The address, with its letter case kept as first seen. A row written since 0.30.5 holds it with surrounding whitespace removed; an older row holds it as the commit gave it, and the migrate does not change stored addresses. |
| `name` | TEXT | Not written | Aveloxis writes nothing to it: it records the address alone. The column is kept for Augur schema parity. |
| `last_tried_at` | TIMESTAMPTZ | `aveloxis-commit-resolver` (0.30.5) | When GitHub last answered "no account" for the address: the commit lookup answered that no account is linked to the commit's author, and the e-mail searches found no one or GitHub answered that the address cannot be searched. NULL: never asked, or never answered so. It is the answer of the one GitHub API the deployment collects from (github.com, or the server `github.base_url` names); the table has no column for which server answered. It only moves forward. |
| | | | *Standard metadata columns* |

For this table `tool_source` is `aveloxis-commit-resolver`, `data_source` is `git`, and `data_collection_date` is when the address was first recorded. A later `last_tried_at` does not change it.

**Unique index:** `uq_unresolved_commit_emails_email_lower` on `lower(email)` (0.30.5). The migrate builds it with `CREATE UNIQUE INDEX CONCURRENTLY`, after it removes duplicate rows: of the rows that are one address it keeps the earliest and gives it the newest `last_tried_at` among them. The index is not in `schema.sql`. The migrate skips it with a WARN, and still succeeds, while duplicate rows remain or while an address is too long to be an index entry; the commit resolver works without it. See [The migrate skipped the unresolved-address index](guide/troubleshooting.md#the-migrate-skipped-the-unresolved-address-index).

---

### Issues

#### issues

Issue tracker records from GitHub Issues or GitLab Issues. Each row represents one issue in one repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `issue_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository this issue belongs to. |
| `platform_issue_id` | BIGINT NOT NULL | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | The platform's numeric ID for this issue. |
| `issue_number` | INT NOT NULL | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Human-readable issue number (e.g., `#42`). |
| `node_id` | TEXT | GitHub REST: `/repos/{o}/{r}/issues` | GitHub GraphQL node ID (empty for GitLab). |
| `issue_title` | TEXT | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Issue title. |
| `issue_body` | TEXT | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Issue body/description text. |
| `issue_state` | TEXT | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Current state: `'open'`, `'closed'`. |
| `issue_url` | TEXT | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | API URL for the issue. |
| `html_url` | TEXT | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Web URL for the issue. |
| `reporter_id` | UUID (FK -> contributors) | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Contributor who opened the issue. |
| `closed_by_id` | UUID (FK -> contributors) | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Contributor who closed the issue (null if open). |
| `pull_request` | BIGINT | GitHub REST: `/repos/{o}/{r}/issues` | Non-null if this issue is actually a PR (GitHub conflates the two). |
| `pull_request_id` | BIGINT | Computed | Foreign key to `pull_requests` if linked. |
| `created_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | When the issue was created. |
| `updated_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | When the issue was last updated. |
| `closed_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | When the issue was closed (null if open). |
| `due_on` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Due date from milestone. |
| `comment_count` | INT | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Number of comments on the issue. |
| `external_key` | TEXT | `backfill-issue-external-keys` | Bracketed `[KEY-N]` Jira/Bugzilla key from the title (Apache Jira → GitHub imports). Lets mailing-list `issue_event` mail bridge to the imported issue. Partial unique `(repo_id, external_key) WHERE external_key <> ''`. v0.25.7. |
| `last_mail_event_id` | BIGINT | Computed (`ApplyTrackerAction` / `BackfillSyntheticJiraState`) | v0.29.0: the `email_message_id` of the last mail tracker action applied to a synthetic row — the same-minute tie-breaker in `trackerActionEventGuardSQL` (Pony Mail rounds `sent_at` to the minute; a deferred older action replaying at an equal timestamp must not regress the newer one). NULL on native rows and untouched synthetics. |
| `jira_api_updated_at` | TIMESTAMPTZ | Jira API (v0.29.1) | The last-APPLIED Jira-API `updated` timestamp — the reliable clock `jiraAPISnapshotFreshSQL` compares against, written ONLY by an applying API snapshot. A mail event clobbers `updated_at` with a relay stamp and re-marks the row mail-authored, so freshness must NOT read `updated_at`; keying on this column blocks a stale API replay from regressing an API-owned row. NULL until the first API write. |
| `jira_issue_id` | BIGINT | Jira API (v0.29.0) | The REAL Jira internal id, in its own column. Synthetic rows keep their deterministic NEGATIVE `platform_issue_id` forever — one logical ticket is one row keyed `(repo_id, external_key)` across all three providers (forge > Jira API > mail); see [Human provenance](architecture/human-provenance.md). |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_id, platform_issue_id)`

---

#### issue_labels

Labels attached to issues.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `issue_label_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `issue_id` | BIGINT NOT NULL (FK -> issues) | Computed | The issue this label is on. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository for denormalized querying. |
| `platform_label_id` | BIGINT | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | The platform's numeric ID for this label. |
| `node_id` | TEXT | GitHub REST: `/repos/{o}/{r}/issues` | GitHub GraphQL node ID. |
| `label_text` | TEXT NOT NULL | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Label name text (e.g., `"bug"`, `"enhancement"`). |
| `label_description` | TEXT | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Label description. |
| `label_color` | TEXT | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Hex color code (e.g., `"fc2929"`). |
| | | | *Standard metadata columns* |

**Unique constraint:** `(issue_id, label_text)`

---

#### issue_assignees

Users assigned to an issue.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `issue_assignee_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `issue_id` | BIGINT NOT NULL (FK -> issues) | Computed | The issue. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository for denormalized querying. |
| `cntrb_id` | UUID (FK -> contributors) | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | The assigned contributor. |
| `platform_assignee_id` | BIGINT | GitHub REST: `/repos/{o}/{r}/issues`, GitLab: `/projects/{id}/issues` | Platform's numeric ID for the assignee. |
| `platform_node_id` | TEXT | GitHub REST: `/repos/{o}/{r}/issues` | GitHub GraphQL node ID. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(issue_id, platform_assignee_id)`

---

#### issue_events

Timeline events on issues (labeled, closed, assigned, referenced, etc.).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `issue_event_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `issue_id` | BIGINT NOT NULL (FK -> issues) | Computed | The issue this event occurred on. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository for denormalized querying. |
| `cntrb_id` | UUID (FK -> contributors) | GitHub REST: `/issues/events`, GitLab: `/projects/{id}/events` | The contributor who triggered the event. |
| `platform_id` | SMALLINT NOT NULL (FK -> platforms) | Computed | Platform where the event occurred. |
| `platform_event_id` | BIGINT NOT NULL | GitHub REST: `/issues/events`, GitLab: `/projects/{id}/events` | Platform's numeric event ID. |
| `node_id` | TEXT | GitHub REST: `/issues/events` | GitHub GraphQL node ID. |
| `action` | TEXT NOT NULL | GitHub REST: `/issues/events`, GitLab: `/projects/{id}/events` | Event type (e.g., `"closed"`, `"labeled"`, `"assigned"`). |
| `action_commit_hash` | TEXT | GitHub REST: `/issues/events` | Commit SHA if the event references a commit. |
| `created_at` | TIMESTAMPTZ | GitHub REST: `/issues/events`, GitLab: `/projects/{id}/events` | When the event occurred. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_id, platform_event_id)`

---

#### issue_message_ref

Join table linking issues to messages (comments). Each row maps one comment to one issue.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `issue_msg_ref_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `issue_id` | BIGINT NOT NULL (FK -> issues) | Computed | The issue. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository for denormalized querying. |
| `msg_id` | BIGINT NOT NULL (FK -> messages) | Computed | The message/comment. |
| `platform_src_id` | BIGINT | GitHub (REST `/issues/comments` in rest mode; inline via GraphQL `Issue.comments` in graphql mode — see `messages` table for the per-mode source breakdown) ; GitLab `/projects/{id}/issues/{iid}/notes` | Platform's comment ID. |
| `platform_node_id` | TEXT | GitHub (REST `/issues/comments` or GraphQL inline) | GitHub GraphQL node ID. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(issue_id, msg_id)`

---

### Pull Requests

#### pull_requests

Pull requests (GitHub) or merge requests (GitLab). Each row represents one PR/MR in one repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pull_request_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository this PR belongs to. |
| `platform_pr_id` | BIGINT NOT NULL | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Platform's numeric PR/MR ID. |
| `node_id` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | GitHub GraphQL node ID. |
| `pr_number` | INT NOT NULL | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Human-readable PR number. |
| `pr_url` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | API URL. |
| `pr_html_url` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Web URL. |
| `pr_diff_url` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | URL to the diff. |
| `pr_title` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | PR title. |
| `pr_body` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | PR body/description. |
| `pr_state` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | State: `'open'`, `'closed'`, `'merged'`. |
| `pr_locked` | BOOLEAN | GitHub REST: `/repos/{o}/{r}/pulls` | Whether the PR conversation is locked. |
| `created_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Creation timestamp. |
| `updated_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Last update timestamp. |
| `closed_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Close timestamp (null if open). |
| `merged_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Merge timestamp (null if not merged). |
| `merge_commit_sha` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | SHA of the merge commit. |
| `author_id` | UUID (FK -> contributors) | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | PR author. |
| `author_association` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | Author's association to the repo (e.g., `"MEMBER"`, `"CONTRIBUTOR"`). |
| `meta_head_id` | BIGINT | Computed | FK to `pull_request_meta` for the head branch. |
| `meta_base_id` | BIGINT | Computed | FK to `pull_request_meta` for the base branch. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_id, platform_pr_id)`

---

#### pull_request_labels

Labels attached to pull requests.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_label_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT NOT NULL (FK -> pull_requests) | Computed | The PR this label is on. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository for denormalized querying. |
| `platform_label_id` | BIGINT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Platform's label ID. |
| `node_id` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | GitHub GraphQL node ID. |
| `label_name` | TEXT NOT NULL | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Label name text. |
| `label_description` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Label description. |
| `label_color` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Hex color code. |
| `is_default` | BOOLEAN | GitHub REST: `/repos/{o}/{r}/pulls` | Whether this is a default label. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(pull_request_id, label_name)`

---

#### pull_request_assignees

Users assigned to a pull request.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_assignee_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT NOT NULL (FK -> pull_requests) | Computed | The PR. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `cntrb_id` | UUID (FK -> contributors) | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | The assigned contributor. |
| `platform_assignee_id` | BIGINT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Platform's assignee ID. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(pull_request_id, platform_assignee_id)`

---

#### pull_request_approvals

Approvals of a merge request, on a forge where approving is its own act and not a review (since 0.29.337). GitLab's approvals are stored here; GitHub's approvals are reviews and stay in `pull_request_reviews`. A current approval has `revoked_at` NULL. Each collection replaces a merge request's current approvals with the forge's answer, and only when that answer was read in full.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_approval_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT NOT NULL (FK -> pull_requests) | Computed | The merge request. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `cntrb_id` | UUID (FK -> contributors) | Computed from the approver's forge user id | The approver. Set as the row is written: the contributor the collection resolved, else the one the forge identity of that user id names (`contributor_identities`), else the one the row already had for that approver. NULL while none of the three knows the approver; `aveloxis backfill-identities` fills it once an identity exists. |
| `platform_id` | SMALLINT NOT NULL (FK -> platforms) | Computed | The forge. |
| `approver_platform_user_id` | BIGINT NOT NULL | GitLab: `/merge_requests/{n}/approvals` (`approved_by[].user.id`) | The approver's numeric user id on the forge. |
| `approved_at` | TIMESTAMPTZ | GitLab: `/merge_requests/{n}/approvals` (`approved_by[].approved_at`) | When the approval was given; NULL when the forge gives no time. |
| `revoked_at` | TIMESTAMPTZ | Not written yet | NULL for a current approval. Reserved for keeping withdrawn approvals as history. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(pull_request_id, approver_platform_user_id, approved_at)`

---

#### pull_request_reviewers

Requested reviewers on a pull request.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_reviewer_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT NOT NULL (FK -> pull_requests) | Computed | The PR. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `cntrb_id` | UUID (FK -> contributors) | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: the merge request's own `reviewers` | The reviewer. |
| `platform_reviewer_id` | BIGINT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: the merge request's own `reviewers` | Platform's reviewer ID. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(pull_request_id, platform_reviewer_id)`

---

#### pull_request_reviews

Submitted reviews on a pull request (approved, changes requested, commented). GitHub only: GitLab has no review object, and its approvals are stored in `pull_request_approvals` (since 0.29.337).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_review_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT NOT NULL (FK -> pull_requests) | Computed | The PR being reviewed. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `cntrb_id` | UUID (FK -> contributors) | GitHub REST: `/pulls/{n}/reviews` | The reviewer. |
| `platform_id` | SMALLINT NOT NULL (FK -> platforms) | Computed | Platform. |
| `platform_review_id` | BIGINT NOT NULL | GitHub REST: `/pulls/{n}/reviews` | Platform's review ID. |
| `node_id` | TEXT | GitHub REST: `/pulls/{n}/reviews` | GitHub GraphQL node ID. |
| `review_state` | TEXT | GitHub REST: `/pulls/{n}/reviews` | State: `"APPROVED"`, `"CHANGES_REQUESTED"`, `"COMMENTED"`, `"DISMISSED"`. |
| `review_body` | TEXT | GitHub REST: `/pulls/{n}/reviews` | Review body text. |
| `submitted_at` | TIMESTAMPTZ | GitHub REST: `/pulls/{n}/reviews` | When the review was submitted. |
| `author_association` | TEXT | GitHub REST: `/pulls/{n}/reviews` | Reviewer's association to the repo. |
| `commit_id` | TEXT | GitHub REST: `/pulls/{n}/reviews` | SHA of the commit the review was made against. |
| `html_url` | TEXT | GitHub REST: `/pulls/{n}/reviews` | Web URL of the review. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(pull_request_id, platform_review_id)`

---

#### pull_request_meta

Branch metadata for the head and base of a pull request.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_meta_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT NOT NULL (FK -> pull_requests) | Computed | The PR. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `cntrb_id` | UUID (FK -> contributors) | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Owner of the head/base repo. |
| `head_or_base` | TEXT NOT NULL | Computed | `'head'` or `'base'`. |
| `meta_label` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Label string (e.g., `"owner:branch"`). |
| `meta_ref` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Branch name. |
| `meta_sha` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls`, GitLab: `/projects/{id}/merge_requests` | Commit SHA at the tip of the branch. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(pull_request_id, head_or_base)`

---

#### pull_request_commits

Commits included in a pull request.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_commit_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT NOT NULL (FK -> pull_requests) | Computed | The PR. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `author_cntrb_id` | UUID (FK -> contributors) | GitHub REST: `/pulls/{n}/commits`, GitLab: `/merge_requests/{n}/commits` | Commit author. |
| `pr_cmt_sha` | TEXT NOT NULL | GitHub REST: `/pulls/{n}/commits`, GitLab: `/merge_requests/{n}/commits` | Commit SHA. |
| `pr_cmt_node_id` | TEXT | GitHub REST: `/pulls/{n}/commits` | GitHub GraphQL node ID. |
| `pr_cmt_message` | TEXT | GitHub REST: `/pulls/{n}/commits`, GitLab: `/merge_requests/{n}/commits` | Commit message. |
| `pr_cmt_author_email` | TEXT | GitHub REST: `/pulls/{n}/commits`, GitLab: `/merge_requests/{n}/commits` | Author email from the commit. |
| `pr_cmt_timestamp` | TIMESTAMPTZ | GitHub REST: `/pulls/{n}/commits`, GitLab: `/merge_requests/{n}/commits` | Commit timestamp. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(pull_request_id, pr_cmt_sha)`

---

#### pull_request_files

Files changed in a pull request.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_file_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT NOT NULL (FK -> pull_requests) | Computed | The PR. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `pr_file_path` | TEXT NOT NULL | GitHub REST: `/pulls/{n}/files`, GitLab: `/merge_requests/{n}/diffs` | Path of the changed file. |
| `pr_file_additions` | INT | GitHub REST: `/pulls/{n}/files`, GitLab: `/merge_requests/{n}/diffs` | Lines added. |
| `pr_file_deletions` | INT | GitHub REST: `/pulls/{n}/files`, GitLab: `/merge_requests/{n}/diffs` | Lines removed. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(pull_request_id, pr_file_path)`

---

#### pull_request_events

Timeline events on pull requests (labeled, closed, merged, review_requested, etc.).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_event_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT NOT NULL (FK -> pull_requests) | Computed | The PR. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `cntrb_id` | UUID (FK -> contributors) | GitHub REST: `/issues/events`, GitLab: `/projects/{id}/events` | Contributor who triggered the event. |
| `platform_id` | SMALLINT NOT NULL (FK -> platforms) | Computed | Platform. |
| `platform_event_id` | BIGINT NOT NULL | GitHub REST: `/issues/events`, GitLab: `/projects/{id}/events` | Platform's event ID. |
| `node_id` | TEXT | GitHub REST: `/issues/events` | GitHub GraphQL node ID. |
| `action` | TEXT NOT NULL | GitHub REST: `/issues/events`, GitLab: `/projects/{id}/events` | Event type (e.g., `"merged"`, `"closed"`, `"review_requested"`). |
| `action_commit_hash` | TEXT | GitHub REST: `/issues/events` | Commit SHA if the event references a commit. |
| `created_at` | TIMESTAMPTZ | GitHub REST: `/issues/events`, GitLab: `/projects/{id}/events` | When the event occurred. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_id, platform_event_id)`

---

#### pull_request_repo

Fork repository metadata referenced in pull requests. Records source repos for PR head/base branches that point to forks.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_repo_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pr_repo_meta_id` | BIGINT | Computed | FK to `pull_request_meta`. |
| `pr_repo_head_or_base` | TEXT | Computed | `'head'` or `'base'`. |
| `pr_src_repo_id` | BIGINT | GitHub REST: `/repos/{o}/{r}/pulls` | Platform's numeric ID for the source repo. |
| `pr_src_node_id` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | GitHub GraphQL node ID of the source repo. |
| `pr_repo_name` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | Short name of the fork repo. |
| `pr_repo_full_name` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | Full name (e.g., `"user/repo"`). |
| `pr_repo_private_bool` | BOOLEAN | GitHub REST: `/repos/{o}/{r}/pulls` | Whether the fork is private. |
| `pr_cntrb_id` | UUID (FK -> contributors) | GitHub REST: `/repos/{o}/{r}/pulls` | Owner of the fork repo. |
| | | | *Standard metadata columns* |

---

#### pull_request_review_message_ref

Bridge table linking a pull request **review** to its review-body message in the `messages` table. One row per review whose author submitted body text alongside their Approve / Request Changes / Comment action. Reviews submitted without body text (the common "Approved" with no comment case) do NOT create a row here.

This is NOT the inline-diff-comment table — those live in `review_comments` (below) and have their own messages-table row each. The schema retains a number of diff-position columns (`pr_review_msg_diff_hunk`, `pr_review_msg_path`, `pr_review_msg_position`, etc.) from the Augur-era schema, but Aveloxis writes ONLY `pr_review_id`, `repo_id`, `msg_id`, `pr_review_src_id`, and `pr_review_msg_node_id`. The diff-position columns are kept for schema parity / 8Knot compatibility but are not populated.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_review_msg_ref_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pr_review_id` | BIGINT NOT NULL (FK -> pull_request_reviews) | Computed | The review whose body is linked. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `msg_id` | BIGINT NOT NULL | Computed | FK to messages table; carries the review body text. |
| `pr_review_src_id` | BIGINT | GitHub REST: `/pulls/{n}/reviews` (or GraphQL `reviews` connection on PullRequest in graphql mode) | Platform's review ID. |
| `pr_review_msg_node_id` | TEXT | GitHub REST: `/pulls/{n}/reviews` | GitHub GraphQL node ID for the review. |
| `pr_review_msg_url`, `pr_review_msg_src_id`, `pr_review_msg_diff_hunk`, `pr_review_msg_path`, `pr_review_msg_position`, `pr_review_msg_original_position`, `pr_review_msg_commit_id`, `pr_review_msg_original_commit_id`, `pr_review_msg_updated_at`, `pr_review_msg_html_url`, `pr_url`, `pr_review_msg_author_association`, `pr_review_msg_start_line`, `pr_review_msg_original_start_line`, `pr_review_msg_start_side`, `pr_review_msg_line`, `pr_review_msg_original_line`, `pr_review_msg_side` | (various) | Not populated by Aveloxis | Vestigial Augur-era columns. Use `review_comments` (below) for inline-diff comment data. |
| | | | *Standard metadata columns* |

---

#### pull_request_teams

Teams requested to review a pull request.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_team_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT (FK -> pull_requests) | Computed | The PR. |
| `pr_src_team_id` | BIGINT | GitHub REST: `/repos/{o}/{r}/pulls` | Platform's team ID. |
| `pr_src_team_node` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | GitHub GraphQL node ID. |
| `pr_src_team_url` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | API URL for the team. |
| `pr_team_name` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | Team name. |
| `pr_team_slug` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | Team slug (URL-safe name). |
| `pr_team_description` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | Team description. |
| `pr_team_privacy` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | Privacy level (e.g., `"closed"`, `"secret"`). |
| `pr_team_permission` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | Permission level (e.g., `"push"`, `"admin"`). |
| `pr_team_src_members_url` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | API URL for team members. |
| `pr_team_src_repositories_url` | TEXT | GitHub REST: `/repos/{o}/{r}/pulls` | API URL for team repos. |
| `pr_team_parent_id` | BIGINT | GitHub REST: `/repos/{o}/{r}/pulls` | Parent team ID (for nested teams). |
| | | | *Standard metadata columns* |

---

#### pull_request_analysis

ML-based merge prediction results for pull requests. Schema parity table; not yet populated by Aveloxis workers.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pull_request_analysis_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT (FK -> pull_requests) | Not yet populated | The PR analyzed. |
| `merge_probability` | NUMERIC(256,250) | Not yet populated | Predicted probability of merge. |
| `mechanism` | TEXT | Not yet populated | ML model or heuristic used. |
| | | | *Standard metadata columns* |

---

### Messages and Comments

#### messages

Unified comment/message table shared by issues and pull requests. Each row is one piece of text. The four bridge tables (`issue_message_ref`, `pull_request_message_ref`, `pull_request_review_message_ref`, `review_comments`) link messages to their semantic origin, enabling cross-type text analysis. The four kinds of text stored here:

- **Issue conversation comments** — comments under an issue. Linked via `issue_message_ref`.
- **PR conversation comments** — comments under a PR (the IssueComment-shaped nodes GitHub serves under `/issues/{n}/comments` on REST, even for PRs). Linked via `pull_request_message_ref`.
- **PR review bodies** — text submitted alongside an Approve / Request Changes / Comment review action, when non-empty. Linked via `pull_request_review_message_ref`.
- **Inline PR review comments** — diff-anchored comments attached to a specific file/line. Linked via `review_comments` (carries the diff position metadata).

**Source endpoints by mode (GitHub):**
- `pr_child_mode=rest` AND `listing_mode=rest`: comments fetched via `/issues/comments` (covers both issue and PR conversation comments), `/pulls/comments` (inline review comments), `/pulls/{n}/reviews` (review bodies).
- `pr_child_mode=graphql` AND `listing_mode=graphql` (v0.18.5+ Phase 4): issue and PR conversation comments arrive **inline** via the GraphQL listing + PR-batch queries. `/issues/comments` is skipped entirely by the staged collector's `fullGraphQLMode()` gate. Review bodies are inline via `reviews` connection on PullRequest. The `/pulls/comments` REST iterator continues to run regardless of mode because GraphQL's PullRequestReviewComment type does not expose `side` / `startSide`.

GitLab: all four kinds come from `/projects/{id}/merge_requests/{n}/notes` and `/projects/{id}/merge_requests/{n}/discussions` (REST composition; no GraphQL path on GitLab).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `msg_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `rgls_id` | BIGINT | *(no writer)* | Declared for mailing-list messages but written by NOTHING — list identity actually travels through `email_message.rgls_id`. Kept as schema-parity ballast (documentedEmpty in the column-writer tripwire). |
| `platform_msg_id` | BIGINT NOT NULL | GitHub (REST or GraphQL inline, see modes above) ; GitLab `/merge_requests/{n}/notes`, `/merge_requests/{n}/discussions` | Platform's comment / review ID. For review bodies this is the platform review ID. |
| `platform_id` | SMALLINT NOT NULL (FK -> platforms) | Computed | Platform of the message's SOURCE system: 1/2 = forge comment, 4 = native Jira comment, 6 = mailing-list body. |
| `msg_kind` | SMALLINT NOT NULL | Computed | v0.27.38 entity-kind discriminator: 0 legacy, 1 conversation comment, 2 inline review comment, 3 review body, 4 email projection. Part of the unique arbiter — without it, GitHub's three independent id sequences collided cross-kind. |
| `node_id` | TEXT | GitHub (REST or GraphQL inline) ; mailing-list worker | GitHub GraphQL node ID — EXCEPT on email rows (platform 6), where it holds the raw RFC-822 Message-ID header: the join key back to `email_message.message_id_header` and the sender-attribution backfill's pivot. |
| `msg_text` | TEXT | GitHub (REST or GraphQL inline) ; GitLab `/merge_requests/{n}/notes` ; mailing-list worker ; Jira API | Comment / review / email body text — RAW, never mutated (provenance). |
| `msg_text_clean` | TEXT | Computed (`mailinglist.StripQuotedHistory`) | v0.29.0: the quote-stripped body, email rows only (82.5% of list mail embeds the thread it replies to; median 4,774 → ~300 chars). NULL = no clean variant — read `COALESCE(msg_text_clean, msg_text)`. Deliberately NO empty-string default: a defaulted empty value would blank every forge row through the COALESCE. |
| `msg_text_clean_rule` | TEXT | Computed | The pattern-library version (`qs-vN`) that produced `msg_text_clean`; drives `strip-quoted-history --rule-rerun`. |
| `msg_updated` | TIMESTAMPTZ | Jira API comment `updated` | v0.29.0: the provider-side edit timestamp, Jira comments only (forge/mail rows stay NULL). Comparator for the comment upsert's stale-replay freshness guard: text advances only on equal-or-newer snapshots. |
| `msg_timestamp` | TIMESTAMPTZ | GitHub (REST or GraphQL inline) ; GitLab `/merge_requests/{n}/notes` | When the message was posted (or review submitted). |
| `msg_sender_email` | TEXT | Mailing-list worker | The RAW sender email of a mailing-list body (written verbatim from the parsed From header; empty on forge rows). NOT resolved from the contributor — `cntrb_id` is the resolved identity. |
| `msg_header` | TEXT | Not yet populated | Message header (for mailing list messages). |
| `cntrb_id` | UUID (FK -> contributors) | Computed (resolved from platform user data; email rows: the sender-attribution chain — email/canonical/alias) | Comment / review / email author. NULL on an email row = sender not yet resolvable (the backfill re-tries as identities accrue). |
| | | | *Standard metadata columns — NOTE: on email rows `data_source` holds the LIST ADDRESS (e.g. dev@kafka.apache.org); on Jira-native comments it is `JIRA API`.* |

**Unique constraint:** `(platform_msg_id, platform_id, msg_kind)` — the v0.27.38 three-column arbiter (kind included because the per-kind id sequences are independent).

---

#### pull_request_message_ref

Join table linking pull requests to their **conversation** comments in the messages table. These are the IssueComment-shaped nodes GitHub serves under `/issues/{n}/comments` on REST (even for PRs); they are NOT diff-anchored inline review comments — those live in `review_comments`.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `pr_msg_ref_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pull_request_id` | BIGINT NOT NULL (FK -> pull_requests) | Computed | The PR. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `msg_id` | BIGINT NOT NULL (FK -> messages) | Computed | The message/comment. |
| `platform_src_id` | BIGINT | GitHub (REST `/issues/comments` in rest mode; inline via GraphQL `PullRequest.comments` in graphql mode) ; GitLab `/merge_requests/{n}/notes` | Platform's comment ID. |
| `platform_node_id` | TEXT | GitHub (REST or GraphQL inline) | GitHub GraphQL node ID. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(pull_request_id, msg_id)`

---

#### review_comments

Inline code review comments with full diff positioning. One row per diff-anchored review comment. Each row links to both a `pull_request_reviews` row (the parent review) and a `messages` row (the comment body text).

**Always populated via REST `/repos/{o}/{r}/pulls/comments` regardless of `pr_child_mode` / `listing_mode` configuration.** GitHub's GraphQL `PullRequestReviewComment` type does not expose the `side` / `startSide` fields aveloxis requires for diff-side fidelity, so the v0.18.5 Phase 4 GraphQL-inline-comments work explicitly carved this endpoint out and kept the REST iterator running. The v0.18.5 release notes carry the schema-validation history.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `review_comment_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `pr_review_id` | BIGINT (FK -> pull_request_reviews) | Computed | The parent review. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `msg_id` | BIGINT NOT NULL (FK -> messages) | Computed | The message body. |
| `platform_src_id` | BIGINT | GitHub REST: `/pulls/comments` | Platform's comment ID. |
| `node_id` | TEXT | GitHub REST: `/pulls/comments` | GitHub GraphQL node ID. |
| `diff_hunk` | TEXT | GitHub REST: `/pulls/comments` | Diff hunk context. |
| `file_path` | TEXT | GitHub REST: `/pulls/comments` | File path the comment is on. |
| `position` | INT | GitHub REST: `/pulls/comments` | Line position in the diff. |
| `original_position` | INT | GitHub REST: `/pulls/comments` | Original line position. |
| `commit_id` | TEXT | GitHub REST: `/pulls/comments` | Commit SHA the comment is on. |
| `original_commit_id` | TEXT | GitHub REST: `/pulls/comments` | Original commit SHA. |
| `line` | INT | GitHub REST: `/pulls/comments` | End line. |
| `original_line` | INT | GitHub REST: `/pulls/comments` | Original end line. |
| `side` | TEXT | GitHub REST: `/pulls/comments` | Diff side (`"LEFT"` or `"RIGHT"`). |
| `start_line` | INT | GitHub REST: `/pulls/comments` | Multi-line start. |
| `original_start_line` | INT | GitHub REST: `/pulls/comments` | Original multi-line start. |
| `start_side` | TEXT | GitHub REST: `/pulls/comments` | Diff side for start line. |
| `author_association` | TEXT | GitHub REST: `/pulls/comments` | Author's association to the repo. |
| `html_url` | TEXT | GitHub REST: `/pulls/comments` | Web URL. |
| `updated_at` | TIMESTAMPTZ | GitHub REST: `/pulls/comments` | Last update timestamp. |

**Unique constraint:** `(repo_id, platform_src_id)`

---

### Commits (Git/Facade)

#### commits

Commit data from `git log --numstat` on the repo's **default branch only** (resolved via `git symbolic-ref HEAD`). One row per file per commit (the same commit hash appears multiple times, once for each file touched). Populated by the facade worker.

> **Note (v0.16.4+):** earlier versions of aveloxis walked `git log --all --numstat` across every ref. That over-counted commits relative to GitHub's metadata `commit_count`, which reflects only the default branch. The facade was changed in v0.16.4 to use the default branch exclusively so the gathered count matches the metadata. Commits on side branches that never merged to default are NOT in this table by design.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `cmt_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `cmt_commit_hash` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Full SHA-1 hash. |
| `cmt_author_name` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Author name from the commit. |
| `cmt_author_raw_email` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Author email exactly as it appears in the commit. |
| `cmt_author_email` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Author email. Stored with the same value as `cmt_author_raw_email`; no later step rewrites it. |
| `cmt_author_date` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Author date string. |
| `cmt_author_affiliation` | TEXT | Facade: the email domain matched against `contributor_affiliations` | Organizational affiliation of the author, set when the commit is stored. |
| `cmt_committer_name` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Committer name. |
| `cmt_committer_raw_email` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Committer email exactly as in the commit. |
| `cmt_committer_email` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Committer email. Stored with the same value as `cmt_committer_raw_email`; no later step rewrites it. |
| `cmt_committer_date` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Committer date string. |
| `cmt_committer_affiliation` | TEXT | Facade: the email domain matched against `contributor_affiliations` | Organizational affiliation of the committer, set when the commit is stored. |
| `cmt_added` | INT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Lines added in this file. |
| `cmt_removed` | INT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Lines removed in this file. |
| `cmt_whitespace` | INT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Whitespace-only changes in this file. |
| `cmt_filename` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Path of the file changed. |
| `cmt_date_attempted` | TIMESTAMPTZ NOT NULL | Auto-generated | When this row was first processed. |
| `cmt_ght_committer_id` | INT | Augur import | Legacy GHTorrent committer ID. |
| `cmt_ght_committed_at` | TIMESTAMPTZ | Augur import | Legacy GHTorrent commit timestamp. |
| `cmt_committer_timestamp` | TIMESTAMPTZ | Git: `git log --numstat` (default branch only, per v0.16.4) | Parsed committer timestamp. |
| `cmt_author_timestamp` | TIMESTAMPTZ | Git: `git log --numstat` (default branch only, per v0.16.4) | Parsed author timestamp. |
| `cmt_author_platform_username` | TEXT | `aveloxis-commit-resolver` | Platform username resolved from the commit email. |
| `cmt_ght_author_id` | UUID | `aveloxis-commit-resolver` | FK to contributors (resolved author). |
| | | | *Standard metadata columns* |

**Indexes:** `(repo_id, cmt_commit_hash)`, `(cmt_author_email)`, `(cmt_author_raw_email)`, `(cmt_committer_raw_email)`, `(cmt_author_affiliation)`

---

#### commit_parents

Parent-child relationships between commits. Used to reconstruct commit DAGs and identify merge commits.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `cmt_id` | BIGINT NOT NULL (PK part 1) | Git: `git log --numstat` (default branch only, per v0.16.4) | The child commit ID. |
| `parent_id` | BIGSERIAL NOT NULL (PK part 2) | Git: `git log --numstat` (default branch only, per v0.16.4) | Auto-incrementing parent ordinal. |
| | | | *Standard metadata columns* |

**Primary key:** `(cmt_id, parent_id)`

---

#### commit_messages

Stores the full commit message text, deduplicated per repo and commit hash.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `cmt_msg_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `cmt_msg` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Full commit message text. |
| `cmt_hash` | TEXT NOT NULL | Git: `git log --numstat` (default branch only, per v0.16.4) | Commit SHA. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_id, cmt_hash)`

---

#### commit_comment_ref

Comments made on specific commits (not PR review comments, but commit-level comments from the forge).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `cmt_comment_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `cmt_id` | BIGINT NOT NULL | Computed | The commit this comment is on. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `msg_id` | BIGINT NOT NULL | Computed | FK to messages table. |
| `user_id` | BIGINT NOT NULL | GitHub REST: `/repos/{o}/{r}/commits/{sha}` | Platform user ID of the commenter. |
| `body` | TEXT | GitHub REST: `/repos/{o}/{r}/commits/{sha}` | Comment body text. |
| `line` | BIGINT | GitHub REST: `/repos/{o}/{r}/commits/{sha}` | Line number in the file. |
| `position` | BIGINT | GitHub REST: `/repos/{o}/{r}/commits/{sha}` | Position in the diff. |
| `commit_comment_src_node_id` | TEXT | GitHub REST: `/repos/{o}/{r}/commits/{sha}` | GitHub GraphQL node ID. |
| `cmt_comment_src_id` | BIGINT NOT NULL UNIQUE | GitHub REST: `/repos/{o}/{r}/commits/{sha}` | Platform's comment ID. |
| `created_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/commits/{sha}` | When the comment was created. |
| | | | *Standard metadata columns* |

---

### Releases

#### releases

Software releases and tags from the forge.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `release_id` | TEXT NOT NULL (PK part 1) | GitHub REST: `/repos/{o}/{r}/releases`, GitLab: `/projects/{id}/releases` | Platform's release identifier. |
| `repo_id` | BIGINT NOT NULL (PK part 2, FK -> repos) | Computed | Repository. |
| `release_name` | TEXT | GitHub REST: `/repos/{o}/{r}/releases`, GitLab: `/projects/{id}/releases` | Release title. |
| `release_description` | TEXT | GitHub REST: `/repos/{o}/{r}/releases`, GitLab: `/projects/{id}/releases` | Release notes/body. |
| `release_author` | TEXT | GitHub REST: `/repos/{o}/{r}/releases`, GitLab: `/projects/{id}/releases` | Author login. |
| `release_tag_name` | TEXT | GitHub REST: `/repos/{o}/{r}/releases`, GitLab: `/projects/{id}/releases` | Git tag name (e.g., `"v1.0.0"`). |
| `release_url` | TEXT | GitHub REST: `/repos/{o}/{r}/releases`, GitLab: `/projects/{id}/releases` | Web URL. |
| `created_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/releases`, GitLab: `/projects/{id}/releases` | Creation timestamp. |
| `published_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/releases`, GitLab: `/projects/{id}/releases` | Publication timestamp. |
| `updated_at` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}/releases`, GitLab: `/projects/{id}/releases` | Last update timestamp. |
| `is_draft` | BOOLEAN | GitHub REST: `/repos/{o}/{r}/releases`, GitLab: `/projects/{id}/releases` | Whether the release is a draft. |
| `is_prerelease` | BOOLEAN | GitHub REST: `/repos/{o}/{r}/releases`, GitLab: `/projects/{id}/releases` | Whether the release is a pre-release. |
| `tag_only` | BOOLEAN | Computed | `TRUE` if this is a lightweight tag with no release body. |
| | | | *Standard metadata columns* |

**Primary key:** `(repo_id, release_id)`

---

### Repository Metadata

#### repo_info

Point-in-time snapshots of repository metadata and statistics. A new row is inserted on each collection run, creating a time series.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_info_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `last_updated` | TIMESTAMPTZ | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}?statistics=true` | When the repo was last pushed to. |
| `issues_enabled` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | Whether issues are enabled. |
| `prs_enabled` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | Whether PRs/MRs are enabled. |
| `wiki_enabled` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | Whether the wiki is enabled. |
| `pages_enabled` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` (`pages_access_level`) | Whether GitHub Pages / GitLab Pages is enabled. On GitLab every feature flag derives from its `*_access_level` (v0.28.18): the legacy `*_enabled` booleans read false for a members-only feature the token cannot see. |
| `fork_count` | INT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}?statistics=true` | Number of forks. |
| `star_count` | INT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}?statistics=true` | Number of stars. |
| `watcher_count` | INT | GitHub GraphQL `watchers.totalCount`; on the REST fallback `subscribers_count` of `/repos/{o}/{r}` (REST's `watchers_count` is the star count). GitLab: none (always 0; GitLab has no watchers API). NULL: unknown — the 0.29.145 migrate cleared the star count the REST fallback stored here before 0.29.143 | Number of watchers. |
| `open_issues` | INT | GitHub REST: `/repos/{o}/{r}` | Number of open issues (GitHub includes PRs). |
| `committer_count` | INT | Computed | Distinct committers. |
| `commit_count` | BIGINT | GitLab: `/projects/{id}?statistics=true` / Computed | Total commits. |
| `issues_count` | BIGINT | Computed | Total issues. |
| `issues_closed` | BIGINT | Computed | Closed issues. |
| `pr_count` | BIGINT | Computed | Total PRs. |
| `prs_open` | BIGINT | Computed | Open PRs. |
| `prs_closed` | BIGINT | Computed | Closed (not merged) PRs. |
| `prs_merged` | BIGINT | Computed | Merged PRs. |
| `default_branch` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | Default branch name (e.g., `"main"`). |
| `license` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | SPDX license identifier. |
| `issue_contributors_count` | TEXT | Computed | Distinct issue contributors. |
| `changelog_file` | TEXT | Computed | Whether a CHANGELOG file exists. |
| `contributing_file` | TEXT | Computed | Whether a CONTRIBUTING file exists. |
| `license_file` | TEXT | Computed | Whether a LICENSE file exists. |
| `code_of_conduct_file` | TEXT | Computed | Whether a CODE_OF_CONDUCT file exists. |
| `security_issue_file` | TEXT | Computed | Whether a SECURITY file exists. |
| `security_audit_file` | TEXT | Computed | Whether a security audit file exists. |
| `status` | TEXT | Computed | Repository health status. |
| `keywords` | TEXT | GitHub REST: `/repos/{o}/{r}`, GitLab: `/projects/{id}` | Repository topics/tags. |
| | | | *Standard metadata columns* |

---

#### repo_clones

Daily clone counts. GitHub serves them to a key with push access. GitLab serves HTTP clones and pulls together, never SSH, for the 30 UTC days ending on the day its `Date` response header names (the host clock only when a proxy strips it) to a key with at least the Reporter role and `read_api` (GitLab's [permissions table](https://docs.gitlab.com/user/permissions/) lists "View project traffic statistics" from Reporter up, and the [Project statistics API](https://docs.gitlab.com/api/project_statistics/) asks for the `read_api` scope); days it omits are stored as 0. A key without access gets `403` and nothing is stored.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_clone_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `clone_timestamp` | TIMESTAMPTZ NOT NULL | GitHub REST: `/repos/{o}/{r}/traffic/clones`, GitLab API v4: `/projects/{id}/statistics` | Date of the clone data point. |
| `total_clones` | INT | GitHub REST: `/repos/{o}/{r}/traffic/clones`, GitLab API v4: `/projects/{id}/statistics` | Total clones (GitLab: HTTP clones and pulls). |
| `unique_clones` | INT | GitHub REST: `/repos/{o}/{r}/traffic/clones` | Unique cloners. NULL for GitLab, which does not count them. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_id, clone_timestamp)`

---

#### repo_views

Daily page views on GitHub (v0.29.118), shaped like `repo_clones`: zeros are stored, so a day without a row was not read. A later read of a day replaces its counts. Same GitHub key access as `repo_clones`.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_view_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `view_timestamp` | TIMESTAMPTZ NOT NULL | GitHub REST: `/repos/{o}/{r}/traffic/views?per=day` (`views[].timestamp`) | Start of the UTC day of the bucket. |
| `total_views` | INT | GitHub REST: `/repos/{o}/{r}/traffic/views?per=day` (`views[].count`) | Views that day. |
| `unique_views` | INT | GitHub REST: `/repos/{o}/{r}/traffic/views?per=day` (`views[].uniques`) | Distinct visitors that day. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_id, view_timestamp)`

---

#### repo_traffic_paths

The repository's top 10 viewed paths over GitHub's 14-day period (v0.29.118), kept as a daily snapshot keyed by the UTC collection date and replaced as a whole when that date is collected again. Same GitHub key access as `repo_clones`.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_traffic_path_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `snapshot_date` | DATE NOT NULL | Computed | UTC date of the collection that read the list. |
| `path` | TEXT NOT NULL | GitHub REST: `/repos/{o}/{r}/traffic/popular/paths` (`path`) | The viewed path (e.g., `"/acme/widget/blob/main/README.md"`). |
| `title` | TEXT | GitHub REST: `/repos/{o}/{r}/traffic/popular/paths` (`title`) | The page title GitHub reports for the path. |
| `total_views` | INT | GitHub REST: `/repos/{o}/{r}/traffic/popular/paths` (`count`) | Views of the path over GitHub's 14-day period. |
| `unique_views` | INT | GitHub REST: `/repos/{o}/{r}/traffic/popular/paths` (`uniques`) | Distinct visitors of the path over that period. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_id, snapshot_date, path)`

---

#### repo_traffic_referrers

The repository's top 10 referring sites over GitHub's 14-day period (v0.29.118), kept as a daily snapshot and replaced as a whole like `repo_traffic_paths`. Same GitHub key access as `repo_clones`.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_traffic_referrer_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `snapshot_date` | DATE NOT NULL | Computed | UTC date of the collection that read the list. |
| `referrer` | TEXT NOT NULL | GitHub REST: `/repos/{o}/{r}/traffic/popular/referrers` (`referrer`) | The referring site (e.g., `"github.com"`, `"Google"`). |
| `total_views` | INT | GitHub REST: `/repos/{o}/{r}/traffic/popular/referrers` (`count`) | Views from that site over GitHub's 14-day period. |
| `unique_views` | INT | GitHub REST: `/repos/{o}/{r}/traffic/popular/referrers` (`uniques`) | Distinct visitors from that site over that period. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_id, snapshot_date, referrer)`

---

#### repo_traffic_windows

Distinct visitors (views) or cloners (clones) over one 14-day window, as GitHub computes them (v0.29.118). Every successful read writes one row per kind (only the views window when the daily clones read failed), even when `uniques` is 0, so the rows record which windows were read. Distinct counts cannot be summed from the daily rows. Same GitHub key access as `repo_clones`.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_traffic_window_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `traffic_kind` | TEXT NOT NULL CHECK | Computed | `'views'` or `'clones'` (a CHECK constraint refuses any other value). |
| `window_start` | DATE NOT NULL | Computed from GitHub REST: `/repos/{o}/{r}/traffic/views?per=day` (views) or `/repos/{o}/{r}/traffic/clones` (clones) | UTC day of the read's first daily bucket. |
| `window_end` | DATE NOT NULL | Computed from GitHub REST: `/repos/{o}/{r}/traffic/views?per=day` (views) or `/repos/{o}/{r}/traffic/clones` (clones) | UTC day of the read's last daily bucket, included. A repository with traffic gets the 14 days before the collection day; one without any traffic gets the 14 days ending on it. |
| `uniques` | INT | GitHub REST: `/repos/{o}/{r}/traffic/views?per=day` (top-level `uniques`, views) or `/repos/{o}/{r}/traffic/clones?per=week` (top-level `uniques`, clones) | Distinct visitors or cloners over the window. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_id, traffic_kind, window_start, window_end)`

---

#### repo_traffic_weeks

Distinct visitors (views) or cloners (clones) of one complete Monday-to-Sunday week, as GitHub computes them (v0.29.118). Partial first and last weeks are not stored. A week's total is the sum of its seven daily rows. Same GitHub key access as `repo_clones`.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_traffic_week_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `traffic_kind` | TEXT NOT NULL CHECK | Computed | `'views'` or `'clones'` (a CHECK constraint refuses any other value). |
| `week_start` | DATE NOT NULL | GitHub REST: `/repos/{o}/{r}/traffic/views?per=week` or `/repos/{o}/{r}/traffic/clones?per=week` (bucket `timestamp`) | The week's Monday (UTC). |
| `uniques` | INT | GitHub REST: `/repos/{o}/{r}/traffic/views?per=week` or `/repos/{o}/{r}/traffic/clones?per=week` (bucket `uniques`) | Distinct visitors or cloners that week. |
| | | | *Standard metadata columns* |

**Unique constraint:** `(repo_id, traffic_kind, week_start)`

---

#### repo_badging

CII Best Practices badge data stored as raw JSON. Each row is a snapshot from the CII badge API.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `badge_collection_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `created_at` | TIMESTAMPTZ | Auto-generated | When this snapshot was taken. |
| `data` | JSONB | Not yet populated | Raw badge data JSON. |
| | | | *Standard metadata columns* |

---

#### dei_badging

DEI (Diversity, Equity, and Inclusion) badging levels for repositories.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `id` | SERIAL NOT NULL (PK part 1) | Auto-generated | Primary key part 1. |
| `badging_id` | INT NOT NULL | Not yet populated | External badging system ID. |
| `level` | TEXT NOT NULL | Not yet populated | Badge level achieved. |
| `repo_id` | BIGINT NOT NULL (PK part 2, FK -> repos) | Computed | Repository. |

**Primary key:** `(id, repo_id)`

---

#### repo_insights

Computed insight records for repositories. Each row is one metric observation at one point in time.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `ri_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `ri_metric` | TEXT | Computed | Metric name (e.g., `"commit-count"`). |
| `ri_value` | TEXT | Computed | Metric value. |
| `ri_date` | TIMESTAMPTZ | Computed | Date of the observation. |
| `ri_fresh` | BOOLEAN | Computed | Whether this insight is current. |
| `ri_score` | NUMERIC | Computed | Numeric score for ranking. |
| `ri_field` | TEXT | Computed | Field name within the metric. |
| `ri_detection_method` | TEXT | Computed | How the insight was detected (e.g., anomaly detection). |
| | | | *Standard metadata columns* |

---

#### repo_insights_records

Archived insight records. Same structure as `repo_insights` but for historical data.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `ri_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `ri_metric` | TEXT | Computed | Metric name. |
| `ri_field` | TEXT | Computed | Field name. |
| `ri_value` | TEXT | Computed | Metric value. |
| `ri_date` | TIMESTAMPTZ | Computed | Observation date. |
| `ri_score` | FLOAT | Computed | Numeric score. |
| `ri_detection_method` | TEXT | Computed | Detection method. |
| | | | *Standard metadata columns* |

---

#### repo_group_insights

Aggregated insights at the repo-group level.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `rgi_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_group_id` | BIGINT (FK -> repo_groups) | Computed | Repo group. |
| `rgi_metric` | TEXT | Computed | Metric name. |
| `rgi_value` | TEXT | Computed | Metric value. |
| `cms_id` | BIGINT | Computed | FK to `chaoss_metric_status`. |
| `rgi_fresh` | BOOLEAN | Computed | Whether this insight is current. |
| | | | *Standard metadata columns* |

---

### Dependencies and SBOM

#### repo_dependencies

(Written by the analysis phase since v0.14 — as are `repo_deps_libyear`, `repo_deps_scorecard`, and `repo_sbom_scans` below.)

High-level dependency counts per language for a repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_dependencies_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `dep_name` | TEXT | Analysis phase | Dependency name. |
| `dep_count` | INT | Analysis phase | Number of times this dependency appears. |
| `dep_language` | TEXT | Analysis phase | Language of the dependency. |
| | | | *Standard metadata columns* |

---

#### repo_deps_libyear

Libyear analysis results. Measures how out-of-date each dependency is by comparing current vs. latest versions.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_deps_libyear_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `name` | TEXT | Analysis phase | Dependency name. |
| `requirement` | TEXT | Analysis phase | Version requirement string. |
| `type` | TEXT | Analysis phase | The dependency's scope as the manifest reader recorded it (for example `runtime`, `dev`, `test`, `build`). For a Maven dependency: `test` for Maven's `test`, `build` for `provided`, for `compile-only` (since 0.30.4) and for a plugin's dependency, `runtime` for every other scope; since 0.30.4 a dependency that writes no `<scope>` takes the scope of the `dependencyManagement` entry that manages it, where that entry is in a pom of the repository itself ("A managed scope" in [the analysis page](architecture/analysis.md)). |
| `package_manager` | TEXT | Analysis phase | Package manager (e.g., `"npm"`, `"pypi"`). |
| `current_version` | TEXT | Analysis phase | Currently used version. |
| `latest_version` | TEXT | Analysis phase | Latest available version. |
| `current_release_date` | TEXT | Analysis phase | Release date of current version. |
| `latest_release_date` | TEXT | Analysis phase | Release date of latest version. |
| `libyear` | FLOAT | Analysis phase | Libyear score (years between current and latest). |
| `manifest_path` | TEXT | Analysis phase | The manifest that declared the dependency, relative to the clone's root with forward slashes (`svc/package.json`). Empty on a row written before 0.29.160. When that manifest later cannot be read or parsed, its rows are carried into the next inventory by this path. |
| `libyear_status` | TEXT | Analysis phase | Why the row has a libyear or lacks one (0.29.162): `resolved` (the registry answered with both dates the libyear needs, and libyear was computed), `no_version` (no version could be worked out), `no_release_date` (the package is known; a date the libyear needs is missing, this version's, also when the registry does not have this version, or the latest release's), `not_on_registry` (the registry says there is no such package), `cannot_be_asked` (an invalid coordinate, an unsupported host, or for Maven no repository to ask: none configured, or every configured one distrusted), `lookup_failed` (no answer this cycle; asked again at the next analysis), `no_timeline` (the ecosystem has no registry timeline: GitHub Actions), `built_in_repository` (0.30.4: a module of the repository's own Maven build, asked for as its plain jar (a module packaged as a jar) or as its pom (any module; a BOM import included, which is a row only in a Maven tree not read whole), at the version that build gives it, that every registry asked answered it does not have; `not_on_registry` until 0.30.4; the rule is under "A module of the repository's own Maven build" in [the analysis page](architecture/analysis.md)). NULL on a row written before 0.29.162. A dependency whose lookup fails keeps its row since that release, with `libyear` NULL. |
| `package_key` | TEXT | Analysis phase | The package's key (0.29.172): the ecosystem folded to one spelling (`rubygems` and `gem` are `gem`, `swiftpm` is `swift`, `packagist` is `composer`), `|`, and the name lower-cased, with PyPI's `_` and `.` folded to `-`. Two rows with the same key name the same package, whatever their manifests spelled. Indexed (`idx_repo_deps_libyear_package_key`). `repo_lockfile_packages` has the same column and index. NULL on a row written before 0.29.172 until the repository is analysed again, and on a row with no ecosystem or no name. |
| `version_source` | TEXT | Analysis phase | Where `current_version` came from when it is not the declaration's own (0.29.177). `locked`: the nearest lockfile in the manifest's own directory, or the closest directory above it, resolves the dependency to exactly this version, and the row reports it (with `purl` at it, and `libyear` measured from it). `locked-several`: the nearest lockfiles resolve it to more than one version, or two lockfiles sit equally near and both hold it; `current_version` is still the declared one, and the vulnerability scan checks every locked version. `managed` (0.29.178): a Maven dependency declared with no version, whose version comes from `dependencyManagement` in its own pom, a parent pom in the repository, or a BOM those import that is in the repository. NULL: the version is the lowest the declaration allows, as before. `requirement` is always the declaration as written. Go modules and GitHub Actions are never `locked`: a Go module's version is the one `go.mod` states and an action is known by its ref. |
| `version_reason` | TEXT | Analysis phase | Why a Maven dependency has no version, when its pom gives it none and a parent pom or BOM that might manage it could not be obtained (0.29.181): `inherited_not_found` (the parent or BOM is on no repository that is read, or was never asked for because it is a snapshot, a version range, or a coordinate a request cannot be built from), `inherited_lookup_failed` (it is not known whether a repository has it: one did not answer and nothing is stored, or declared repositories were left unconsulted because the analysis had waited on them as long as it may or because the build declares more than one lookup consults; the first two are retried at the next analysis, the last is the same each time), `inherited_repository_refused` (the repository that holds it may not be fetched from). Since 0.29.286 also `profile_not_determined`: the version depends on a Maven profile whose activation cannot be decided from the repository (JDK, operating system, a property of the building machine, a file path that cannot be followed inside the clone, or, since 0.30.4, a file activator in a profile of an imported BOM that is a file of the repository). NULL when the dependency has a version, or declares none and nothing that could manage it is missing. Since 0.29.213 `inherited_lookup_failed` and `inherited_repository_refused` are also given when the parent or BOM that would be consulted FIRST could not be obtained and a later one would have managed the dependency: the later one's version is withheld. Since 0.29.214 `inherited_not_found` withholds in the same way when that earlier parent or BOM was never asked for (the cases above, and also: no repository is configured, or two poms of the clone carry the same coordinates), and a parent or BOM that manages the dependency at a version it cannot itself give leaves the dependency with no version. Since 0.29.215: `inherited_lookup_failed` also means a pom of the repository itself that exists and could not be read; `inherited_not_found` also means the parent or BOM lies beyond a chain of 32 parents or 32 nested imports, or in a cycle, or is at `LATEST`/`RELEASE`, or might be on a repository the build declares that was not asked; and three values are new: `profile_managed` (Maven: a profile that is active by default in the pom itself declares the dependency with a version, so the pom's own declaration with no version is not given a managed version; 0.29.215 gave it behind any profile that managed the dependency, since 0.29.216 only a default-active profile's own declaration does, and since 0.29.217 only in the pom that holds the profile), `platforms_disagree` (Gradle: two platforms, or a platform and the Spring dependency-management plugin, give versions that differ and cannot be ordered) and `value_not_read` (Gradle: the version is written with, or managed through, a value that is not read: an expression too long to be read whole; or, since 0.29.217, a variable or property the build sets in a way that is not read (a computed value, under a condition, more than once), including a property through which a BOM imported by the Spring dependency-management plugin manages the dependency, and since 0.29.218 a property that is the version of a BOM that BOM imports. The same reason is given to what a BOM imported after that one would manage, and to a dependency that nothing manages, because which BOM answers for a dependency is not known while one of them is not read.) Since 0.29.295 `not_a_project` (Gradle: the build file is no project's, because the settings file of its build includes no project in its directory, the project was moved with `projectDir`, or `buildFileName` names another file; Gradle never evaluates it, and its declarations are kept with no version). |
| `version_hosts` | TEXT[] | Analysis phase | The package repository hosts whose fetched poms this version was worked out through (0.29.185): the hosts of the parent poms in the dependency's chain that were fetched, and of the BOM that supplied the version and its chain. A parent from one host and a BOM from another gives two. NULL when the version came from the repository's own files. It is what says which dependencies a repository host's answers touch. |
| | | | *Standard metadata columns* |

---

#### repo_declared_repositories

The package repositories a repository's own build files name (0.29.184): a pom's
`<repositories>` and `<pluginRepositories>`, and from 0.29.195 the entries of a Gradle
`repositories { }` block (a build file's, a `buildscript`'s, and a settings file's
`pluginManagement` and `dependencyResolutionManagement`). Replaced whole at each analysis; one row per
manifest, address and use. Every declared repository is recorded, whether or not it is
ever asked for anything.

A repository with no `not_fetched_reason` may be asked for a parent pom or BOM that the
configured repositories do not have, when `collection.declared_repository_fetch` is on
(the default).

| Column | Type | Populated by | Description |
|---|---|---|---|
| `declared_repository_id` | BIGSERIAL (PK) | Database | Row id. |
| `repo_id` | BIGINT | Analysis phase | The repository whose build file declares it. |
| `manifest_path` | TEXT | Analysis phase | The build file, relative to the clone. |
| `repository_url` | TEXT | Analysis phase | The address, with no trailing slash and never with credentials: an address that carried a user name or password is recorded without them. For an address that could not be read (built from a variable), the text as written. |
| `host` | TEXT | Analysis phase | The address's host, lower case; empty when the address could not be read. Indexed. |
| `used_for` | TEXT | Analysis phase | `dependencies` or `plugins`. |
| `not_fetched_reason` | TEXT | Analysis phase | Why it is never fetched from: `not_https`, `credentials_in_url`, `unreadable`, `plugins_only`, or for a Gradle entry `local` (`mavenLocal()`), `flat_dir`, `ivy`, `shut_down` (`jcenter()`). NULL: it may be. |
| `data_collection_date` | TIMESTAMPTZ | Database | When the row was written. |

#### maven_pom_results

What a Maven repository said about one pom (0.29.182). A Maven dependency declared with no
version takes it from `dependencyManagement` in a parent pom or an imported BOM; when that
pom is not in the repository being analysed it is fetched from the repositories in
`collection.maven_repositories`, in order, and the answer is kept here. One row per
serving repository and coordinate; the rows are not per analysed repository, and one row
serves every repository that inherits from the same pom.

Stored answers are used before any request is made. A pom that was obtained is never
fetched again. A repository's "I have none" is asked again after a day. A lookup that got
no answer is not stored, and when asking again fails, the stored answer stands: a
repository's bad hour does not change a dependency's version.

| Column | Type | Populated by | Description |
|---|---|---|---|
| `repository_url` | TEXT (PK) | Analysis phase | The repository that answered, as configured. |
| `group_id` | TEXT (PK) | Analysis phase | The pom's group. |
| `artifact_id` | TEXT (PK) | Analysis phase | The pom's artifact. |
| `version` | TEXT (PK) | Analysis phase | The pom's version. |
| `found` | BOOLEAN | Analysis phase | TRUE: the pom was obtained. FALSE: the repository answered that it has none. |
| `extract` | JSONB | Analysis phase | For a pom that was obtained: its coordinates, its parent, its properties and its `dependencyManagement` entries. The pom document itself is not kept. NULL for a miss. |
| `fetched_at` | TIMESTAMPTZ | Analysis phase | When the repository gave this answer. |
| `expires_at` | TIMESTAMPTZ | Analysis phase | When the answer is due to be asked again. NULL for a pom that was obtained. |

#### repo_inventory_notes

A declared dependency that was given no row in `repo_deps_libyear`, and why (0.29.164). The table is replaced per repository at each analysis, in the same transaction as the inventory, so it always describes the inventory stored beside it. When a manifest cannot be read or parsed, its notes are carried forward with its rows.

A note is a record. By itself it closes no vulnerability finding and keeps none open.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `note_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `kind` | TEXT | Analysis phase | Why the dependency has no row: `non_registry` (it comes from a local path, a workspace, git or a URL, so it is not the registry package of the same name), `name_rejected` (the declared name is not a package name: it fails its ecosystem's name grammar, holds a byte that cannot be stored, or is too long; the registry is not asked about it), `no_namespace` (no purl can be built: a Maven or Gradle coordinate with no group, for example). |
| `package_manager` | TEXT | Analysis phase | Package manager of the manifest that declared it. |
| `name` | TEXT | Analysis phase | The declared name, cleaned of bytes that cannot be stored and cut to 2,704 bytes. |
| `package_key` | TEXT | Computed | The package key of the stored name (`ecosystem|name`, folded as dependency keys are). |
| `purl` | TEXT | Computed | The purl the dependency would have had, when one can be built and stored unchanged. Empty otherwise, and always for `non_registry`. |
| `manifest_path` | TEXT | Analysis phase | The manifest that declared it, relative to the clone's root. |
| `tool_source` | TEXT | Computed | `"aveloxis-analysis"`. |
| `tool_version` | TEXT | Computed | Aveloxis version that wrote the row. |
| `data_source` | TEXT | Computed | `"manifest"`. |
| `data_collection_date` | TIMESTAMPTZ | Computed | When the note was written. |

#### repo_dependency_coverage

What Aveloxis knows about how completely it has read one repository's dependencies (0.29.159). One row per repository. A repository with no row, or with `analysed_at` NULL, has not been analysed since 0.29.159, and its stored `repo_deps_libyear` rows are taken as its inventory, as before.

The analysis columns are written in the same transaction that replaces the repository's `repo_deps_libyear` rows, so they always describe the inventory stored beside them. The two attempt columns are written by their own statement, when an analysis did not replace the inventory. The scan columns are written by the vulnerability scan, in one statement of its own, on every scan attempt that is not interrupted by a shutdown.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT (PK, FK -> repos) | Computed | Repository. |
| `analysed_at` | TIMESTAMPTZ | Analysis phase | When the dependency inventory was last replaced whole. NULL: not since 0.29.159. |
| `manifests_found` | INTEGER | Analysis phase | Manifest files found in the clone (files a manifest kind reads declarations from). |
| `manifests_parsed` | INTEGER | Analysis phase | How many of those were read and parsed. |
| `manifests_failed` | JSONB | Analysis phase | The manifests that could not be read or parsed: `[{"path", "kind", "reason", "rows_carried"}]`, the path relative to the clone's root, the reason `read` or `parse`, and how many of the manifest's previous inventory rows were carried into this inventory because it failed (0.29.160). `[]` when none. |
| `lockfiles_failed` | JSONB | Analysis phase (lockfiles) | The lockfiles that exist and could not be read or parsed at the last lockfile phase (0.29.176), as `manifests_failed`: `path`, `kind`, `reason` and `rows_carried`, the number of that lockfile's previous package rows that were kept. A lockfile that fails keeps its previous rows for as long as it exists and fails, so its dependencies' locked versions and its transitive packages do not vanish. A lockfile not read for its size has `too_large` (0.29.306): `size_bytes`, its length (null when the reader did not know it), and `limit_bytes`, the largest lockfile of its format the reader's memory then allowed; entries written before 0.29.306 have no `too_large`, which a reader takes as not known. Written whole by each lockfile reading whose snapshot is stored (`ReplaceRepoLockfileSnapshotFrom`, the one writer); a reading that is stopped, or whose snapshot is refused for its rows, leaves it as it was. NULL when none failed. |
| `maven_trees_not_whole` | JSONB | Analysis phase | The Maven trees that hold `dependencyManagement` entries and were not read whole at the last analysis (0.29.183): `root` (the tree's root-most pom) and `reason`, one of `a pom could not be read or parsed`, `a parent pom could not be obtained`, `a module could not be read`, `a profile holds dependencyManagement entries`, `the build's command line (.mvn) could not be read`, `a profile's activation depends on the machine that builds`, `an imported BOM could not be obtained`, `a BOM import matches more than one pom of the repository`, `an imported BOM could not be read whole`. Until 0.30.4 the fourth of these read `dependencyManagement inside a profile is not applied`: a row written by an earlier release keeps that text until a later analysis of the repository writes the column again, and no migration rewrites it. A tree with more than one reason reports one of them; each is explained under "Maven: read as a tree" in [the analysis page](architecture/analysis.md). Such a tree's managed entries are still inventoried as dependencies. NULL when every such tree was read whole. |
| `maven_tree_hosts` | JSONB | Analysis phase | The Maven trees whose parent and BOM chains used fetched poms, with the hosts they came from (0.29.185): `root` and `hosts`. A tree can depend on a host with no dependency row saying so (its parent was fetched and every version in it is explicit), so the tree's hosts are recorded for the tree. NULL when no tree used a fetched pom. |
| `dependencies_declared` | INTEGER | Analysis phase | Dependencies the parsed manifests declared. |
| `dependencies_without_row` | JSONB | Analysis phase | How many declared dependencies were given no `repo_deps_libyear` row, by reason: `non_registry`, `name_rejected`, `no_namespace` (the kinds of `repo_inventory_notes`, which names each one). `{}` when every one has a row. |
| `last_attempt_at` | TIMESTAMPTZ | Analysis phase | When an analysis last did NOT replace the inventory. Later than `analysed_at` means the inventory is older than the last attempt to refresh it. |
| `last_attempt_result` | TEXT | Analysis phase | Why: `clone_unavailable`, `root_unreadable`, `replace_failed`, or (0.29.213) one of the four ways the process that reads the manifests can end without a result: `manifest_read_cpu_limit` and `manifest_read_memory_limit` (it passed `collection.manifest_read_cpu_seconds` or `collection.manifest_read_memory_mb`), `manifest_read_timed_out` (stopped by the clock) and `manifest_read_failed` (it could not be started, crashed, or sent something that was refused). |
| `lockfiles_read_at` | TIMESTAMPTZ | Analysis phase (lockfiles) | When a reading of the repository's lockfiles last finished and found some (0.29.214). NULL when none has since the column existed, and when the last reading found the repository has no lockfile. Not backfilled, and not by itself the date of the stored lockfile rows: those are dated by this column when it is set, else by their own snapshot (`aveloxis_data.repo_lockfiles.data_collection_date`: rows stored before the column existed), and when no lockfile row is stored there is nothing for it to date. A reader takes the date the store gives it (0.29.215), never this column alone. |
| `lockfiles_unread_reason` | TEXT | Analysis phase (lockfiles) | Why the LATEST reading of the lockfiles did not finish (0.29.214): `manifest_read_cpu_limit`, `manifest_read_memory_limit`, `manifest_read_timed_out`, `manifest_read_failed`, `root_unreadable`, (0.29.215) `lockfiles_not_reached`, when the reader was stopped while it read the manifests and never began on the lockfiles, (0.29.216) `lockfiles_too_large`, when the reading replaced the stored rows and left one or more lockfiles unread because reading them would take more memory than allowed (those keep the rows of their last reading, and `lockfiles_failed` names them with their sizes; 0.29.215 recorded this as `manifest_read_memory_limit`), or (0.29.306) `lockfile_rows_over_limit`, when the snapshot was refused whole because the lockfiles would store more than 4,000,000 rows (every stored row is the previous reading's; from 0.29.216 to 0.29.305 recorded as `lockfiles_too_large`). NULL when it finished. While it is set, exact versions and transitive dependencies are out of date or not checked, and the repository's pages say so: with lockfile rows stored for the repository (in `aveloxis_data.repo_lockfiles`) they are as old as the date above gives; with none stored, no lockfile was read and transitive dependencies are not checked. It is written when the clone is known to hold a lockfile, lockfile rows are stored, an earlier reading read some, or an earlier reading already left a reason; so a repository that has never had a lockfile never carries one. One that had lockfiles and has deleted them can carry one, from a reading that was stopped before it learned what the clone holds, until the next reading that completes clears it. While it is set, `coverage.clean_result` is false on every surface (0.29.216). One statement writes both columns (`recordLockfileReadingOn` in `internal/db/history.go`). |
| `last_scan_attempt_at` | TIMESTAMPTZ | Vulnerability scan | When a vulnerability scan was last ATTEMPTED, whatever came of it (0.29.161). Not `repos.vuln_scan_last_run`, which is the last completed scan. |
| `scan_outcome` | TEXT | Vulnerability scan | What came of that scan: `sent` (targets were sent and answered), `nothing_to_send` (the repository declares nothing to check), `unsendable` (nothing could be sent), `unanswered` (0.29.208: targets were sent and OSV gave no complete answer for any of them), `inventory_incomplete` (nothing has ever said what the repository depends on, so nothing was closed or claimed) or `failed`. |
| `scan_partial` | BOOLEAN | Vulnerability scan | TRUE when the outcome is `sent` and the scan's picture is not whole: the step that closes findings no longer reported failed, or (0.29.168) OSV refused to answer a dependency's query, or a finding was left open because an answer for its package was not complete. |
| `scan_targets_sent` | INTEGER | Vulnerability scan | Targets sent to OSV. NULL when the scan failed before its targets were built. |
| `scan_targets_dropped` | INTEGER | Vulnerability scan | Targets dropped before sending because OSV would have refused them. NULL as above. |
| `scan_targets_rejected` | INTEGER | Vulnerability scan | Sent targets whose query OSV refused (0.29.168). Such a target has no answer: its findings are neither refreshed nor closed. NULL when the scan stopped before its answers were in, and on rows written before 0.29.168. |
| `scan_targets_truncated` | INTEGER | Vulnerability scan | Sent targets whose answer from OSV was not read to its end (0.29.169): longer than a page cap set in `collection.osv_pages_per_query`, or, from 0.29.201, ended because OSV repeated a page token. The advisories that were read are recorded; nothing is closed for such a target. NULL when the scan stopped before its answers were in, and on rows written before 0.29.169. |
| `scan_closures_held` | INTEGER | Vulnerability scan | Open findings the scan neither reported nor closed, because an answer for their package was not complete (0.29.168). NULL as above. |
| `dependencies_unknown` | BOOLEAN | Vulnerability scan | TRUE when the scan found no stored inventory rows, no lockfile rows and no completed analysis: nothing is known about the repository's dependencies, and no dependency finding is closed. |
| `first_scan_at` | TIMESTAMPTZ | Vulnerability scan | When the repository was first scanned. Written once, and only for a repository first scanned by 0.29.161 or later; NULL for good on every other. |
| `tool_source` | TEXT | Computed | `"aveloxis-analysis"`. |
| `tool_version` | TEXT | Computed | Aveloxis version that wrote the row. |
| `data_source` | TEXT | Computed | `"analysis"`. |
| `data_collection_date` | TIMESTAMPTZ | Computed | When the analysis columns were last written. |

#### repo_deps_scorecard

OpenSSF Scorecard check results for a repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_deps_scorecard_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `name` | TEXT | Analysis phase | Scorecard check name (e.g., `"Code-Review"`, `"Branch-Protection"`). |
| `score` | TEXT | Analysis phase | Check score. |
| `scorecard_check_details` | JSONB | Analysis phase | Detailed check results as JSON. |
| | | | *Standard metadata columns* |

---

#### repo_sbom_scans

Raw SBOM (Software Bill of Materials) scan results.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `rsb_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `sbom_scan` | JSON | Analysis phase | Raw SBOM scan output as JSON. |

---

### Advisories (0.29.237)

An advisory is stored once, whatever number of repositories hold a finding for it. A finding in `repo_deps_vulnerabilities` names its advisory by `vuln_id`. These tables are not per repository.

#### advisories

One row per advisory identifier.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `vuln_id` | TEXT (PK) | OSV | The advisory's identifier at its source of record (`GHSA-...`, `PYSEC-...`, `MAL-...`, `CVE-...`). |
| `fill_state` | TEXT | Computed | Where the row's content came from: `seeded` (copied by the migrate from the values once kept on every finding), `stub` (the identifier alone: the detail could not be fetched), `full` (a fetched record), `upstream_gone` (the source answered not-found on separate days). A fetched record always replaces a `seeded` or `stub` row. A stub never replaces anything. A fetched record replaces a `full` row only when its `modified_at` is newer, or when the stored row was read by an older decoder. |
| `gone_from_state` | TEXT | Computed | For an `upstream_gone` row, the state it was entered from, and returns to when a query answer names the identifier again. NULL otherwise. |
| `not_found_at` | TIMESTAMPTZ | Computed | When the source first answered not-found for the identifier, while that is not yet confirmed. Cleared when a query answer names the identifier. |
| `decoder_format` | INTEGER | Computed | Version of the decoder that read the fetched record. 0 for a row that is not `full`. |
| `source` | TEXT | Computed | The advisory's source of record: `osv.dev`. |
| `cve_id` | TEXT | OSV | The first CVE among the aliases, in the record's order. Empty when there is none. |
| `severity` | TEXT | OSV | `CRITICAL`, `HIGH`, `MEDIUM`, `LOW` or `UNKNOWN`. The advisory database's own label when it gives one, otherwise derived from the score. |
| `cvss_score` | DOUBLE PRECISION | Computed | CVSS base score computed from `cvss_vector` (v3.0, v3.1 and v2). 0 means no score: a v4-only vector is kept and not scored. |
| `cvss_vector` | TEXT | OSV | The CVSS vector. |
| `summary` | TEXT | OSV | One-line description. |
| `details` | TEXT | OSV | The full description. A `seeded` row holds the excerpt that was copied: details of up to 2,000 bytes whole; longer ones cut at or just before byte 2,000, never inside a character (details that are not valid UTF-8 there are cut at byte 2,000), with "..." appended, so at most 2,003 bytes. A copy written before 0.29.329 can end in a replacement character where the cut split one. |
| `vuln_references` | JSONB | OSV | The record's links, each with a type and a URL. |
| `published_at` | TIMESTAMPTZ | OSV | When the source first published the record. |
| `modified_at` | TIMESTAMPTZ | OSV | When the source last changed the record. NULL for a row that is not `full`. |
| `withdrawn_at` | TIMESTAMPTZ | OSV | When the source withdrew the record. NULL for an advisory that is not withdrawn. |
| `malicious` | BOOLEAN | Computed | The identifier or an alias is a malicious-package record (`MAL-`). |
| `exploited` | BOOLEAN | Computed | An exploitation catalogue lists the advisory's identifier or one of its aliases (`advisory_assertions`). |
| `exploited_sources` | TEXT[] | Computed | The catalogues that list it, sorted. Empty when `exploited` is false. |
| `likely` | BOOLEAN | Computed | The highest exploit-probability score among the advisory's identifiers is inside the configured band (`advisory_scores`, `advisory_settings`): set at the upper value, cleared below the lower one. |
| `cve_rejected` | BOOLEAN | Computed | A CVE record of the advisory's identifier or of one of its aliases is rejected (`cve_records`). It is that source's statement; the advisory is not withdrawn by it. |
| `assertions_digest` | TEXT | Computed | SHA-256 (hex) of what the sources say of the advisory's identifier and aliases: each exploitation catalogue entry and each rejected CVE record, with its source, identifier and the time it began, sorted; what the vulnerability rows send as `source_values`. When it changes the advisory's holders owe a cache stamp, as when one of the facts above changes, so a catalogue that lists a second identifier of an advisory it already flags refreshes the pages. Exploit-probability scores are not in it. The migrate gives every row that has none its first digest without owing a stamp. After that a row has none when it was created by a write that does not derive its facts: a release before this one, or a finding batch that stores an advisory it found missing only after it read which ones it must derive (one deleted in between). Its first derivation owes the stamp, once. |
| `affected_digest` | TEXT | Computed | SHA-256 of the affected entries in a canonical form: only entries with a `package_key`, each with its ranges, events and enumerated versions; entries, ranges and versions sorted, each range's events in the record's order (the GitHub Actions matcher and the fixed and introduced versions a finding records read events in order). Two records with one digest match the same repositories at the same versions. Empty when no entry has a key. |
| `fetched_at` | TIMESTAMPTZ | Computed | When the fetched record was stored. |
| `fetch_failures` | INTEGER | Computed | 0.29.238. How many fetches by the advisory drain have failed in a row. Reset when a record is stored. |
| `fetch_retry_at` | TIMESTAMPTZ | Computed | 0.29.238. When the drain may ask for the advisory again: after *n* failures in a row, *n* squared hours later, at most a week; a day after a not-found. NULL when nothing is pending. |
| `created_at` | TIMESTAMPTZ | Computed | When the row was first written. |
| `updated_at` | TIMESTAMPTZ | Computed | When the row was last written. |

#### advisory_aliases

The other identifiers an advisory is known by, as its source of record lists them. Replaced whole when a fetched record is stored.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `vuln_id` | TEXT (PK, FK -> advisories) | OSV | The advisory. |
| `alias` | TEXT (PK) | OSV | Another identifier for it, a CVE for example. |
| `ordinal` | INTEGER | Computed | Position of the alias in the record, from 1. |

#### advisory_affected

Each affected entry of a fetched record, whole. Filled only from fetched records. A writer replaces only the rows of its own `source`.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `vuln_id` | TEXT (PK, FK -> advisories) | OSV | The advisory. |
| `source` | TEXT (PK) | Computed | The source that listed the entry: `osv.dev`. |
| `ordinal` | INTEGER (PK) | Computed | Position of the entry in the record, from 1. |
| `ecosystem` | TEXT | OSV | The ecosystem as the source names it (`PyPI`, `crates.io`, `Debian:12`). |
| `package_name` | TEXT | OSV | The package as the source names it. |
| `package_purl` | TEXT | OSV | The entry's purl, when the source gives one. |
| `package_key` | TEXT | Computed | The package key the inventory, the lockfile rows and the findings carry for the same package (`ecosystem|name`, folded). Empty when no repository can hold the package by key: a Linux distribution's package or a git range, for example. |
| `ranges` | JSONB | OSV | Every range of the entry: its `type` (`SEMVER`, `ECOSYSTEM` or `GIT`), its `repo` for a git range, and its `events` (`introduced`, `fixed`, `last_affected`, `limit`). |
| `versions` | JSONB | OSV | The versions the entry enumerates as affected. |

#### advisory_history

Every earlier form of an advisory's displayed values. A row is written when a fetched record replaces a stored row that had content.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `history_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `vuln_id` | TEXT (FK -> advisories) | Computed | The advisory. |
| `variant` | JSONB | Computed | The earlier form: `source`, `cve_id`, `severity`, `cvss_score`, `cvss_vector`, `summary`, `details`, `references` and `aliases` (in the record's order). |
| `variant_digest` | TEXT | Computed | MD5 of the variant's text. Unique with `vuln_id`, so one form is recorded once. |
| `modified_at` | TIMESTAMPTZ | Computed | The `modified_at` the advisory had in that form. NULL for a form that was not a fetched record. |
| `recorded_at` | TIMESTAMPTZ | Computed | When the form was replaced. |

### What the enrichment sources say (0.29.240)

A source speaks about its own identifier, a CVE, never about an advisory. What it says is kept here per identifier, and an advisory's stored facts (`exploited`, `exploited_sources`, `likely`, `cve_rejected` on `advisories`) are derived from these rows through the advisory's own identifier and its aliases. An advisory stored later therefore has the facts at once.

#### advisory_assertions

One row per exploitation catalogue and identifier that catalogue lists as exploited.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `source` | TEXT (PK) | The catalogue's loader | The catalogue's name. |
| `source_id` | TEXT (PK) | The catalogue | The identifier the catalogue lists (a CVE). |
| `changed_at` | TIMESTAMPTZ | Computed | When the catalogue began to list it. Kept across a load that changes nothing. |
| `read_at` | TIMESTAMPTZ | Computed | When the catalogue was last read with this entry in it. |

#### advisory_scores

The exploit-probability score of a CVE. Kept only for identifiers some stored advisory carries. API answers that are cached do not carry the score; they carry the `likely` fact.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `source_id` | TEXT (PK) | The score file | The CVE. |
| `score` | DOUBLE PRECISION | The score file | The probability, from 0 to 1. |
| `percentile` | DOUBLE PRECISION | The score file | The score's percentile, from 0 to 1. |
| `score_date` | DATE | The score file | The date of the file the values came from. |
| `changed_at` | TIMESTAMPTZ | Computed | When the score or percentile last changed. |
| `read_at` | TIMESTAMPTZ | Computed | When a file was last read with this CVE in it. |

#### cve_records

The state of a CVE record. Kept only for identifiers some stored advisory carries.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `cve_id` | TEXT (PK) | The CVE record | The CVE. |
| `state` | TEXT | The CVE record | `PUBLISHED` or `REJECTED`. A rejected record sets `cve_rejected` on the advisories that carry the CVE; it does not withdraw them. |
| `changed_at` | TIMESTAMPTZ | Computed | When the state last changed. |
| `read_at` | TIMESTAMPTZ | Computed | When the record was last read. |

### Libraries

#### libraries

Metadata about software libraries/packages associated with a repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `library_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `platform` | TEXT | Not yet populated | Package registry platform (e.g., `"npm"`, `"pypi"`). |
| `name` | TEXT | Not yet populated | Package name. |
| `created_timestamp` | TIMESTAMPTZ | Not yet populated | When the package was first published. |
| `updated_timestamp` | TIMESTAMPTZ | Not yet populated | Last update timestamp. |
| `library_description` | TEXT | Not yet populated | Package description. |
| `keywords` | TEXT | Not yet populated | Package keywords. |
| `library_homepage` | TEXT | Not yet populated | Homepage URL. |
| `license` | TEXT | Not yet populated | License identifier. |
| `version_count` | INT | Not yet populated | Total number of versions published. |
| `latest_release_timestamp` | TEXT | Not yet populated | When the latest version was released. |
| `latest_release_number` | TEXT | Not yet populated | Latest version number. |
| `package_manager_id` | TEXT | Not yet populated | ID on the package manager. |
| `dependency_count` | INT | Not yet populated | Number of dependencies this library has. |
| `dependent_library_count` | INT | Not yet populated | Number of libraries that depend on this one. |
| `primary_language` | TEXT | Not yet populated | Primary language. |
| | | | *Standard metadata columns* |

---

#### library_dependencies

Manifest-level dependency declarations for libraries.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `lib_dependency_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `library_id` | BIGINT (FK -> libraries) | Computed | The library. |
| `manifest_platform` | TEXT | Not yet populated | Platform of the manifest. |
| `manifest_filepath` | TEXT | Not yet populated | Path to the manifest file. |
| `manifest_kind` | TEXT | Not yet populated | Kind of manifest (e.g., `"lockfile"`, `"manifest"`). |
| `repo_id_branch` | TEXT NOT NULL | Not yet populated | Repository ID and branch identifier. |
| | | | *Standard metadata columns* |

---

#### library_version

Published versions of a library.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `library_version_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `library_id` | BIGINT (FK -> libraries) | Computed | The library. |
| `library_platform` | TEXT | Not yet populated | Package registry platform. |
| `version_number` | TEXT | Not yet populated | Version string (e.g., `"2.1.0"`). |
| `version_release_date` | TIMESTAMPTZ | Not yet populated | When this version was published. |
| | | | *Standard metadata columns* |

---

### Facade Aggregates (Data Mart)

These tables contain pre-aggregated commit statistics computed from the `commits` table. They exist at annual, monthly, and weekly granularity for both per-repo and per-repo-group levels. All are populated by SQL aggregation over the `commits` table.

#### dm_repo_annual

Annual commit statistics per contributor per repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT NOT NULL | Computed: SQL aggregation | Repository. |
| `email` | TEXT NOT NULL | Computed: SQL aggregation | Contributor email. |
| `affiliation` | TEXT | Computed: SQL aggregation | Organizational affiliation. |
| `year` | SMALLINT NOT NULL | Computed: SQL aggregation | Calendar year. |
| `added` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines added. |
| `removed` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines removed. |
| `whitespace` | BIGINT NOT NULL | Computed: SQL aggregation | Total whitespace changes. |
| `files` | BIGINT NOT NULL | Computed: SQL aggregation | Distinct files changed. |
| `patches` | BIGINT NOT NULL | Computed: SQL aggregation | Number of commits/patches. |
| | | | *Standard metadata columns* |

**Index:** `(repo_id, affiliation)`

---

#### dm_repo_monthly

Monthly commit statistics per contributor per repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT NOT NULL | Computed: SQL aggregation | Repository. |
| `email` | TEXT NOT NULL | Computed: SQL aggregation | Contributor email. |
| `affiliation` | TEXT | Computed: SQL aggregation | Organizational affiliation. |
| `month` | SMALLINT NOT NULL | Computed: SQL aggregation | Calendar month (1-12). |
| `year` | SMALLINT NOT NULL | Computed: SQL aggregation | Calendar year. |
| `added` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines added. |
| `removed` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines removed. |
| `whitespace` | BIGINT NOT NULL | Computed: SQL aggregation | Total whitespace changes. |
| `files` | BIGINT NOT NULL | Computed: SQL aggregation | Distinct files changed. |
| `patches` | BIGINT NOT NULL | Computed: SQL aggregation | Number of commits/patches. |
| | | | *Standard metadata columns* |

---

#### repo_commit_daily

Distinct commits per repository, UTC day of the author timestamp and author
email (0.29.73). The facade folds it from the walk it makes of the whole
default branch and replaces the repository's rows after every completed
walk; `aveloxis heal-commit-daily` fills repositories collected before. The
repository page's weekly commit series and the commits arm of its top
contributors read it when the repository's picture is complete
(`repos.commit_daily_complete_at`, set by a facade walk whose every commit
was proven written and by the heal command — never by a walk that
swallowed writes) and the window is UTC-day aligned, and the `commits`
table otherwise (one row per file per commit, scattered —
minutes for a kernel fork). Author identity at read time: the columns below, in order.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT NOT NULL | Facade fold | Repository (FK). |
| `day` | DATE NOT NULL | Facade fold | UTC day of the author timestamp. |
| `author_email` | TEXT NOT NULL | Facade fold | The commit's author email, as in `commits.cmt_author_email`. |
| `commits` | INTEGER NOT NULL | Facade fold | Distinct commits by that author on that day. |
| `author_login` | TEXT NOT NULL | Facade fold | The login a GitHub noreply address names (`''` otherwise); the reader maps it to the contributor through the author-id backfill's own rule, `LOWER(gh_login)`. |
| `author_gh_user_id` | BIGINT NOT NULL | Facade fold | GitHub's numeric user id when the noreply address carries one (`0` otherwise); matched to `contributors.gh_user_id` before the login, because the id survives an account rename and the login does not. |
| `cntrb_id` | UUID | Backfill | The `commits` table's `cmt_ght_author_id` carried by `heal-commit-daily` when the bucket's resolved commits agree on one (ambiguous: NULL); kept across the facade's replaces while the bucket's count is unchanged (0.29.137: a changed count drops it). The facade never stores an id (the deterministic one is the id the resolver wants, not the one it keeps for a legacy row). NULL: resolved at read time — the numeric id, the login, then the house email rule (the contributor's own emails, then `contributors_aliases`), each only when unambiguous. |
| `computed_at` | TIMESTAMPTZ NOT NULL | Default NOW() | When the row was written. |

Primary key `(repo_id, day, author_email)`. The two writers (the facade's replace, the backfill) serialise per repository with an advisory transaction lock.

#### dm_repo_weekly

Weekly commit statistics per contributor per repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT NOT NULL | Computed: SQL aggregation | Repository. |
| `email` | TEXT NOT NULL | Computed: SQL aggregation | Contributor email. |
| `affiliation` | TEXT | Computed: SQL aggregation | Organizational affiliation. |
| `week` | SMALLINT NOT NULL | Computed: SQL aggregation | ISO week number (1-53). |
| `year` | SMALLINT NOT NULL | Computed: SQL aggregation | Calendar year. |
| `added` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines added. |
| `removed` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines removed. |
| `whitespace` | BIGINT NOT NULL | Computed: SQL aggregation | Total whitespace changes. |
| `files` | BIGINT NOT NULL | Computed: SQL aggregation | Distinct files changed. |
| `patches` | BIGINT NOT NULL | Computed: SQL aggregation | Number of commits/patches. |
| | | | *Standard metadata columns* |

---

#### dm_repo_group_annual

Annual commit statistics per contributor per repo group.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_group_id` | BIGINT NOT NULL | Computed: SQL aggregation | Repo group. |
| `email` | TEXT NOT NULL | Computed: SQL aggregation | Contributor email. |
| `affiliation` | TEXT | Computed: SQL aggregation | Organizational affiliation. |
| `year` | SMALLINT NOT NULL | Computed: SQL aggregation | Calendar year. |
| `added` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines added. |
| `removed` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines removed. |
| `whitespace` | BIGINT NOT NULL | Computed: SQL aggregation | Total whitespace changes. |
| `files` | BIGINT NOT NULL | Computed: SQL aggregation | Distinct files changed. |
| `patches` | BIGINT NOT NULL | Computed: SQL aggregation | Number of commits/patches. |
| | | | *Standard metadata columns* |

---

#### dm_repo_group_monthly

Monthly commit statistics per contributor per repo group.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_group_id` | BIGINT NOT NULL | Computed: SQL aggregation | Repo group. |
| `email` | TEXT NOT NULL | Computed: SQL aggregation | Contributor email. |
| `affiliation` | TEXT | Computed: SQL aggregation | Organizational affiliation. |
| `month` | SMALLINT NOT NULL | Computed: SQL aggregation | Calendar month (1-12). |
| `year` | SMALLINT NOT NULL | Computed: SQL aggregation | Calendar year. |
| `added` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines added. |
| `removed` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines removed. |
| `whitespace` | BIGINT NOT NULL | Computed: SQL aggregation | Total whitespace changes. |
| `files` | BIGINT NOT NULL | Computed: SQL aggregation | Distinct files changed. |
| `patches` | BIGINT NOT NULL | Computed: SQL aggregation | Number of commits/patches. |
| | | | *Standard metadata columns* |

---

#### dm_repo_group_weekly

Weekly commit statistics per contributor per repo group.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_group_id` | BIGINT NOT NULL | Computed: SQL aggregation | Repo group. |
| `email` | TEXT NOT NULL | Computed: SQL aggregation | Contributor email. |
| `affiliation` | TEXT | Computed: SQL aggregation | Organizational affiliation. |
| `week` | SMALLINT NOT NULL | Computed: SQL aggregation | ISO week number (1-53). |
| `year` | SMALLINT NOT NULL | Computed: SQL aggregation | Calendar year. |
| `added` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines added. |
| `removed` | BIGINT NOT NULL | Computed: SQL aggregation | Total lines removed. |
| `whitespace` | BIGINT NOT NULL | Computed: SQL aggregation | Total whitespace changes. |
| `files` | BIGINT NOT NULL | Computed: SQL aggregation | Distinct files changed. |
| `patches` | BIGINT NOT NULL | Computed: SQL aggregation | Number of commits/patches. |
| | | | *Standard metadata columns* |

---

### Code Complexity

#### repo_labor

Per-file code complexity and line count metrics, typically from `scc` (Sloc Cloc and Code) analysis of cloned repositories.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_labor_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Computed | Repository. |
| `repo_clone_date` | TIMESTAMPTZ | Computed | When the repo was cloned for analysis. |
| `rl_analysis_date` | TIMESTAMPTZ | Computed | When the analysis was run. |
| `programming_language` | TEXT | Computed | Language of the file. |
| `file_path` | TEXT | Computed | Path within the repo. |
| `file_name` | TEXT | Computed | File name. |
| `total_lines` | INT | Computed | Total lines in the file. |
| `code_lines` | INT | Computed | Lines of code (excluding comments and blanks). |
| `comment_lines` | INT | Computed | Lines of comments. |
| `blank_lines` | INT | Computed | Blank lines. |
| `code_complexity` | INT | Computed | Cyclomatic complexity score. |
| `repo_url` | TEXT | Computed | Git URL of the repo. |
| | | | *Standard metadata columns* |

Since v0.27.7, `repo_labor` holds only the **latest** snapshot per repo. Each analysis run atomically rotates the previous snapshot into `repo_labor_history` and inserts the fresh per-file rows in one transaction (see `docs/architecture/analysis.md`, "Snapshot rotation and history").

Since 0.29.144 the standard `data_source` column names the scc that counted the row, `scc <version>` (for example `scc 4.2.0 (beta)`); rows written earlier say `scc`. scc 4.x counts code, comment and blank lines differently from 3.x (see `docs/architecture/analysis.md`, "Which scc counted a row").

#### repo_labor_history

Prior `repo_labor` snapshots, rotated on each analysis run. Declared `LIKE repo_labor INCLUDING ALL` — identical columns, PK on `repo_labor_id` preserved, no natural-key UNIQUEs (history holds many snapshots per repo/file over time). Query it for time-series questions about a repo's code size and complexity.

---

#### repo_meta

Key-value metadata store for arbitrary repository attributes.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `rmeta_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `rmeta_name` | TEXT | Computed | Metadata key name. |
| `rmeta_value` | TEXT | Computed | Metadata value. Default `'0'`. |
| | | | *Standard metadata columns* |

---

#### repo_stats

Numeric statistics for repositories, stored as key-value pairs.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `rstat_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository. |
| `rstat_name` | TEXT | Computed | Statistic name. |
| `rstat_value` | BIGINT | Computed | Statistic value. |
| | | | *Standard metadata columns* |

---

#### repo_test_coverage

Per-file test coverage data.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGSERIAL (PK) | Auto-generated | Primary key (also serves as repo reference). |
| `repo_clone_date` | TIMESTAMPTZ | Not yet populated | When the repo was cloned. |
| `rtc_analysis_date` | TIMESTAMPTZ | Not yet populated | When coverage analysis was run. |
| `programming_language` | TEXT | Not yet populated | Language of the file. |
| `file_path` | TEXT | Not yet populated | File path. |
| `file_name` | TEXT | Not yet populated | File name. |
| `testing_tool` | TEXT | Not yet populated | Test framework used. |
| `file_statement_count` | BIGINT | Not yet populated | Total statements in the file. |
| `file_subroutine_count` | BIGINT | Not yet populated | Total subroutines. |
| `file_statements_tested` | BIGINT | Not yet populated | Statements covered by tests. |
| `file_subroutines_tested` | BIGINT | Not yet populated | Subroutines covered by tests. |
| | | | *Standard metadata columns* |

---

### CHAOSS Metrics

#### chaoss_metric_status

Registry of CHAOSS metrics and their implementation status in Aveloxis.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `cms_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `cm_group` | TEXT | User input / Augur import | Metric group. |
| `cm_source` | TEXT | User input / Augur import | Data source for the metric. |
| `cm_type` | TEXT | User input / Augur import | Metric type. |
| `cm_backend_status` | TEXT | User input / Augur import | Backend implementation status. |
| `cm_frontend_status` | TEXT | User input / Augur import | Frontend implementation status. |
| `cm_defined` | BOOLEAN | User input / Augur import | Whether the metric is formally defined by CHAOSS. |
| `cm_api_endpoint_repo` | TEXT | User input / Augur import | API endpoint for per-repo queries. |
| `cm_api_endpoint_rg` | TEXT | User input / Augur import | API endpoint for per-repo-group queries. |
| `cm_name` | TEXT | User input / Augur import | Metric name. |
| `cm_working_group` | TEXT | User input / Augur import | CHAOSS working group. |
| `cm_info` | JSON | User input / Augur import | Additional metric information as JSON. |
| `cm_working_group_focus_area` | TEXT | User input / Augur import | Focus area within the working group. |
| | | | *Standard metadata columns* |

---

#### chaoss_user

User accounts for the CHAOSS metrics interface.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `chaoss_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `chaoss_login_name` | TEXT | User input | Login name. |
| `chaoss_login_hashword` | TEXT | User input | Hashed password. |
| `chaoss_email` | TEXT UNIQUE | User input | Email address. |
| `chaoss_text_phone` | TEXT | User input | Phone number for text notifications. |
| `chaoss_first_name` | TEXT | User input | First name. |
| `chaoss_last_name` | TEXT | User input | Last name. |
| | | | *Standard metadata columns* |

---

### Analysis and ML (schema parity, not yet populated)

#### message_analysis

Per-message sentiment analysis results from ML workers.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `msg_analysis_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `msg_id` | BIGINT | Not yet populated | FK to messages table. |
| `worker_run_id` | BIGINT | Not yet populated | ID of the worker run that produced this result. |
| `sentiment_score` | FLOAT | Not yet populated | Sentiment score (-1.0 to 1.0). |
| `reconstruction_error` | FLOAT | Not yet populated | Autoencoder reconstruction error (anomaly score). |
| `novelty_flag` | BOOLEAN | Not yet populated | Whether the message was flagged as novel. |
| `feedback_flag` | BOOLEAN | Not yet populated | Whether the message was flagged as feedback. |
| | | | *Standard metadata columns* |

---

#### message_analysis_summary

Aggregated sentiment analysis summaries per repository per time period.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `msg_summary_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Not yet populated | Repository. |
| `worker_run_id` | BIGINT | Not yet populated | Worker run ID. |
| `positive_ratio` | FLOAT | Not yet populated | Ratio of positive messages. |
| `negative_ratio` | FLOAT | Not yet populated | Ratio of negative messages. |
| `novel_count` | BIGINT | Not yet populated | Count of novel messages. |
| `period` | TIMESTAMPTZ | Not yet populated | Time period for the summary. |
| | | | *Standard metadata columns* |

---

#### message_sentiment

Duplicate of `message_analysis` for schema parity with Augur. Not yet populated.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `msg_analysis_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `msg_id` | BIGINT | Not yet populated | FK to messages. |
| `worker_run_id` | BIGINT | Not yet populated | Worker run ID. |
| `sentiment_score` | FLOAT | Not yet populated | Sentiment score. |
| `reconstruction_error` | FLOAT | Not yet populated | Autoencoder reconstruction error. |
| `novelty_flag` | BOOLEAN | Not yet populated | Novelty flag. |
| `feedback_flag` | BOOLEAN | Not yet populated | Feedback flag. |
| | | | *Standard metadata columns* |

---

#### message_sentiment_summary

Aggregated sentiment summaries. Duplicate of `message_analysis_summary` for schema parity.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `msg_summary_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Not yet populated | Repository. |
| `worker_run_id` | BIGINT | Not yet populated | Worker run ID. |
| `positive_ratio` | FLOAT | Not yet populated | Positive message ratio. |
| `negative_ratio` | FLOAT | Not yet populated | Negative message ratio. |
| `novel_count` | BIGINT | Not yet populated | Novel message count. |
| `period` | TIMESTAMPTZ | Not yet populated | Summary time period. |
| | | | *Standard metadata columns* |

---

#### discourse_insights

Discourse act classification for messages. Categorizes messages by their communicative function.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `msg_discourse_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `msg_id` | BIGINT | Not yet populated | FK to messages. |
| `discourse_act` | TEXT | Not yet populated | Discourse act label (e.g., `"question"`, `"answer"`, `"agreement"`). |
| | | | *Standard metadata columns* |

---

#### lstm_anomaly_models

LSTM neural network model definitions for anomaly detection.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `model_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `model_name` | TEXT | Not yet populated | Model name. |
| `model_description` | TEXT | Not yet populated | Model description. |
| `look_back_days` | BIGINT | Not yet populated | Number of days of history the model considers. |
| `training_days` | BIGINT | Not yet populated | Number of days of data used for training. |
| `batch_size` | BIGINT | Not yet populated | Training batch size. |
| `metric` | TEXT | Not yet populated | Which metric this model targets. |
| | | | *Standard metadata columns* |

---

#### lstm_anomaly_results

Results from LSTM anomaly detection runs.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `result_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Not yet populated | Repository. |
| `repo_category` | TEXT | Not yet populated | Category of the repository. |
| `model_id` | BIGINT (FK -> lstm_anomaly_models) | Not yet populated | Model used. |
| `metric` | TEXT | Not yet populated | Metric analyzed. |
| `contamination_factor` | FLOAT | Not yet populated | Anomaly detection contamination factor. |
| `mean_absolute_error` | FLOAT | Not yet populated | MAE of the model predictions. |
| `remarks` | TEXT | Not yet populated | Human-readable remarks. |
| `metric_field` | TEXT | Not yet populated | Specific field within the metric. |
| `mean_absolute_actual_value` | FLOAT | Not yet populated | Mean of actual values. |
| `mean_absolute_prediction_value` | FLOAT | Not yet populated | Mean of predicted values. |
| | | | *Standard metadata columns* |

---

### Topic Modeling (schema parity, not yet populated)

#### topic_model_meta

Metadata for trained topic models. Stores model configuration, quality metrics, and file paths.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `model_id` | UUID (PK) | Auto-generated (`gen_random_uuid()`) | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Not yet populated | Repository the model was trained on. |
| `model_method` | TEXT NOT NULL | Not yet populated | Topic modeling method (e.g., `"LDA"`, `"NMF"`). |
| `num_topics` | INT NOT NULL | Not yet populated | Number of topics. |
| `num_words_per_topic` | INT NOT NULL | Not yet populated | Words per topic. |
| `training_parameters` | JSON NOT NULL | Not yet populated | Full training parameters as JSON. |
| `model_file_paths` | JSON NOT NULL | Not yet populated | Paths to saved model files. |
| `parameters_hash` | TEXT NOT NULL | Not yet populated | Hash of parameters for deduplication. |
| `coherence_score` | FLOAT NOT NULL | Not yet populated | Topic coherence score. |
| `perplexity_score` | FLOAT NOT NULL | Not yet populated | Perplexity score. |
| `topic_diversity` | FLOAT NOT NULL | Not yet populated | Topic diversity score. |
| `quality` | JSON NOT NULL | Not yet populated | Quality metrics as JSON. |
| `training_message_count` | BIGINT NOT NULL | Not yet populated | Number of messages used for training. |
| `data_fingerprint` | JSON NOT NULL | Not yet populated | Fingerprint of the training data. |
| `visualization_data` | JSON | Not yet populated | Pre-computed visualization data. |
| `training_start_time` | TIMESTAMPTZ NOT NULL | Not yet populated | When training started. |
| `training_end_time` | TIMESTAMPTZ NOT NULL | Not yet populated | When training finished. |
| | | | *Standard metadata columns* |

---

#### topic_model_event

Event log for topic model training and inference runs.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `event_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `ts` | TIMESTAMPTZ NOT NULL | Auto-generated | Event timestamp. Default `NOW()`. |
| `repo_id` | INT | Not yet populated | Repository. |
| `model_id` | UUID | Not yet populated | FK to topic_model_meta. |
| `event` | TEXT NOT NULL | Not yet populated | Event description. |
| `level` | TEXT NOT NULL | Not yet populated | Log level (e.g., `'INFO'`, `'ERROR'`). |
| `payload` | JSONB NOT NULL | Not yet populated | Event payload as JSON. |

---

#### topic_words

Words and their probabilities within discovered topics.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `topic_words_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `topic_id` | BIGINT | Not yet populated | Topic number. |
| `word` | TEXT | Not yet populated | Word. |
| `word_prob` | FLOAT | Not yet populated | Probability of this word in the topic. |
| | | | *Standard metadata columns* |

---

#### repo_cluster_messages

Cluster assignments for repository messages (content and mechanism clusters).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `msg_cluster_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Not yet populated | Repository. |
| `cluster_content` | INT | Not yet populated | Content-based cluster assignment. |
| `cluster_mechanism` | INT | Not yet populated | Mechanism-based cluster assignment. |
| | | | *Standard metadata columns* |

---

#### repo_topic

Topic distribution for repositories (which topics are associated with a repo).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_topic_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT (FK -> repos) | Not yet populated | Repository. |
| `topic_id` | INT | Not yet populated | Topic number. |
| `topic_prob` | FLOAT | Not yet populated | Probability of this topic for the repo. |
| | | | *Standard metadata columns* |

---

### Network Analysis (schema parity, not yet populated)

#### network_beyond_augur

Cross-repository contributor activity network data. Records how contributors act across multiple repos.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `cntrb_id` | UUID | Not yet populated | Contributor. |
| `repo_git` | TEXT | Not yet populated | Git URL of the repo. |
| `repo_name` | TEXT | Not yet populated | Repository name. |
| `action` | TEXT | Not yet populated | Action type (e.g., `"commit"`, `"issue"`, `"pr"`). |
| `action_year` | FLOAT | Not yet populated | Year of the action. |
| `action_quarter` | NUMERIC | Not yet populated | Quarter of the action (1-4). |
| `counter` | BIGINT | Not yet populated | Count of actions. |

*No primary key defined.*

---

#### network_beyond_augur_dependencies

Cross-repository dependency network data. Tracks how repos depend on each other via contributor overlap.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `cntrb_id` | UUID | Not yet populated | Contributor. |
| `repo_git` | TEXT | Not yet populated | Git URL. |
| `repo_name` | TEXT | Not yet populated | Repository name. |
| `action` | TEXT | Not yet populated | Action type. |
| `action_year` | FLOAT | Not yet populated | Year. |
| `action_quarter` | NUMERIC | Not yet populated | Quarter (1-4). |
| `counter` | BIGINT | Not yet populated | Count. |

*No primary key defined.*

---

### Miscellaneous

#### exclude

Exclusion rules for filtering out certain email addresses or domains from analysis.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `id` | INT (PK) | User input | Primary key. |
| `projects_id` | INT NOT NULL | User input | Project/repo group to apply the exclusion to. |
| `email` | TEXT | User input | Email address to exclude. |
| `domain` | TEXT | User input | Email domain to exclude. |

---

#### historical_repo_urls

Tracks URL changes for repositories over time (e.g., when a repo is renamed or transferred).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT NOT NULL (PK part 1) | Computed | Repository. |
| `git_url` | TEXT NOT NULL (PK part 2) | Computed | A historical git URL for this repo. |
| `date_collected` | TIMESTAMPTZ | Auto-generated | When this URL was recorded. |

**Primary key:** `(repo_id, git_url)`

---

#### repos_fetch_log

Log of repository fetch attempts and their outcomes.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repos_id` | INT NOT NULL | Computed | Repository ID. |
| `status` | TEXT NOT NULL | Computed | Fetch status (e.g., `"success"`, `"error"`). |
| `date` | TIMESTAMPTZ NOT NULL | Auto-generated | When the fetch was attempted. |

*No primary key defined.*

---

#### settings

Application settings for the data schema (separate from ops config).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `id` | INT (PK) | User input | Primary key. |
| `setting` | TEXT NOT NULL | User input | Setting name. |
| `value` | TEXT NOT NULL | User input | Setting value. |
| `last_modified` | TIMESTAMPTZ NOT NULL | Auto-generated | Last modification timestamp. |

---

#### unknown_cache

Cache for contributor emails that could not be resolved to an affiliation. Prevents repeated lookups.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `type` | TEXT NOT NULL | Computed | Type of unknown entry. |
| `repo_group_id` | INT NOT NULL | Computed | Repo group context. |
| `email` | TEXT NOT NULL | Computed | Unresolved email. |
| `domain` | TEXT | Computed | Email domain. |
| `added` | BIGINT NOT NULL | Computed | Lines added by this email. |
| | | | *Standard metadata columns* |

*No primary key defined.*

---

#### utility_log

General-purpose utility log for miscellaneous operations.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `level` | TEXT NOT NULL | Computed | Log level. |
| `status` | TEXT NOT NULL | Computed | Status message. |
| `attempted` | TIMESTAMPTZ NOT NULL | Auto-generated | When the operation was attempted. |

---

#### working_commits

Tracks the current working commit for facade processing per repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repos_id` | INT NOT NULL | Computed | Repository ID. |
| `working_commit` | TEXT | Git: `git log --numstat` (default branch only, per v0.16.4) | The commit hash currently being processed. |

*No primary key defined.*

---

## aveloxis_ops Schema

### Package repository hosts (v0.29.185)

#### package_repository_hosts

Every package repository host a pom was asked of and that answered: the configured
Maven repositories, and the ones collected repositories' build files declare. One row per
host. It is the list a later release watches for signs that a host has been abandoned.

| Column | Type | Populated by | Description |
|---|---|---|---|
| `host` | TEXT (PK) | Analysis phase | The host, lower case, with its port when it has one. |
| `first_fetched_at` | TIMESTAMPTZ | Analysis phase | When the host first answered a request for a pom. Set once. |
| `last_answered_at` | TIMESTAMPTZ | Analysis phase | When it last answered (with a pom, or that it has none). Moves at most once per analysis that asks it. An analysis served from stored answers asks nothing and moves nothing. |

#### repository_host_signals

What the periodic repository host check last saw of each package repository host
(0.29.189), one row per host and kind of check. The check is observation only: nothing
reads this table to act, and a host is distrusted only by an administrator. `kind` is
`unresolvable` (the name no longer resolves), `refused_address` (it resolves to an address
the outbound-address rule refuses), `certificate` (its certificate is not valid for it)
or, from 0.29.190, `registered_later` (its domain was registered after the first fetch
from it), or, from 0.29.191, `threat_list` (it, or a domain above it, is on the configured
threat list: a hint, never a verdict). A look that could not tell never replaces a definitive answer.

| Column | Type | Populated by | Description |
|---|---|---|---|
| `host` | TEXT (PK) | Repository host check | The host, lower case, with its port when it has one. |
| `kind` | TEXT (PK) | Repository host check | What was looked for. |
| `state` | TEXT | Repository host check | The last definitive answer: `signal` or `clear`; `unknown` when no look has yet been able to tell. |
| `detail` | TEXT | Repository host check | Why, for a signal (at most 300 characters). |
| `since` | TIMESTAMPTZ | Repository host check | When the current `state` began. It does not move while the same answer repeats. |
| `checked_at` | TIMESTAMPTZ | Repository host check | The last look. |
| `unknown_since` | TIMESTAMPTZ | Repository host check | Set while the most recent look could not tell (a timeout, a refused connection); NULL after a definitive answer. |
| `unknown_detail` | TEXT | Repository host check | Why that look could not tell. |
| `dismissed_at` | TIMESTAMPTZ | Administrator | When an administrator marked the signal as seen. A signal is on the attention list while `since` is later than this. |
| `dismissed_by` | TEXT | Administrator | Who. |

#### distrusted_repository_hosts

The package repository hosts an operator has decided not to use (0.29.186). Nothing is
fetched from a host listed here, and nothing it served earlier is used: a dependency
whose version came through it has no version at its repository's next analysis, with
`version_reason` `inherited_repository_refused`. The writer of `maven_pom_results` refuses
a row for a listed host in its own statement. Only an administrator adds or removes a
row; nothing distrusts a host by itself.

| Column | Type | Populated by | Description |
|---|---|---|---|
| `host` | TEXT (PK) | Administrator | The host, lower case, with its port when it has one. |
| `distrusted_at` | TIMESTAMPTZ | Administrator | When. |
| `distrusted_by` | TEXT | Administrator | Who. |
| `note` | TEXT | Administrator | Why, in their words. |

### Owed advisory work (0.29.239)

#### advisory_owed

Work an advisory write leaves for a loop in `serve`. A repository's cached pages show what its advisories say, and an advisory is not one repository's row: a write that changes a displayed value of an advisory adds a row here, and the settler replaces the cached pages of every repository holding that advisory, then deletes the rows it took. One row per change; rows are never merged when written.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `owed_id` | BIGSERIAL (PK) | Auto-generated | Primary key. The settler deletes by this key, exactly the rows it took. |
| `kind` | TEXT | The advisory write | `stamp`: the cached pages of the advisory's holders must be replaced. `relink` (0.29.244): what the advisory affects became known or changed, so the repositories holding its packages must be matched against it again; written only while `advisory_settings.relink_on` is true. |
| `vuln_id` | TEXT | The advisory write | The advisory that changed. |
| `held_cause` | TEXT | The advisory write | Empty, or the hold the row waits for: `advisory_hold_initial_fill` on a row owed by an advisory's first fetched record while the first-fill hold lasts, or `advisory_hold_<source>` on a row owed by an enrichment source's first load. The hold is a row of `program_markers` with that name; it has ended when its `completed_at` is set. |
| `created_at` | TIMESTAMPTZ | Computed | When the change was written. |

#### advisory_relink_pending

Re-links that failed, kept for the same loop to retry (0.29.245). One row per repository and package.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT (PK) | The re-link consumer | The repository whose re-link failed. |
| `package_key` | TEXT (PK) | The re-link consumer | The package that was being matched again. |
| `failures` | INTEGER | Computed | How many times the re-link has failed. |
| `retry_at` | TIMESTAMPTZ | Computed | When it is tried again: the square of the failures in hours after the last one, at most a week. |
| `created_at` | TIMESTAMPTZ | Computed | When it first failed. The settler deletes a row older than the re-link age-out; the repository's own scan has carried the change by then. |

### The operator digest (0.29.248)

#### vuln_digest_state

The digest's one row.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `singleton` | BOOLEAN (PK) | Computed | Always true. |
| `last_sent_at` | TIMESTAMPTZ | The digest run | The end of the last window: the start of the oldest transaction of Aveloxis's role that was open when that run read (0.29.301), or the run's clock less one second when none was (the second since 0.29.302; 0.29.301 used the run's clock). The next window opens here. NULL until a window was evaluated: the first window then opens one interval back. Releases before 0.29.301 stored the run's clock here. Seeded at the first `serve` start on 0.29.248 from `~/.aveloxis/vuln-digest-last` when that file is readable. |
| `last_run_at` | TIMESTAMPTZ | The digest run | 0.29.302; the read clock and the half check since 0.29.303 (0.29.302 stored the clock of the run's commit, and due at exactly one interval). The clock at which the last run that evaluated its window without a failed send read that window (a quiet run, with nothing to mail, counts), which decides when the next digest is due: one interval after it, less half of the hourly check. Apart from `last_sent_at` because a transaction left open holds the window's end back for as long as it lasts. NULL until a run of 0.29.302 or later evaluates a window; `last_sent_at` decides then. |
| `baseline_at` | TIMESTAMPTZ | The digest run | When the run that recorded, without mailing, every finding already flagged as malicious or known exploited took place. NULL until then. |
| `source_marks` | TEXT[] | The digest run | The enrichment sources whose first load a digest run has seen complete. What only an unmarked source flags is recorded, not mailed. |

#### vuln_digest_sent

What the digest's top section (malicious packages and known-exploited advisories) has mailed or recorded. One row per repository, advisory and package. A finding with a row is not mailed again; the row is deleted when no flagged finding remains for it, so a finding flagged again is mailed again.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT (PK) | The digest run | The repository. |
| `vuln_id` | TEXT (PK) | The digest run | The advisory. |
| `package_key` | TEXT (PK) | Computed | The package's key, computed from the finding's purl when the digest runs. Two locked versions of one package are one row; a version bump keeps the row. |
| `mailed` | BOOLEAN | The digest run | True: mailed. False: recorded without mailing (the backlog at the first run, a repository that was gone, a source still in its first load). |
| `recorded_at` | TIMESTAMPTZ | Computed | When the row was written. |

### Advisory settings (0.29.240)

#### advisory_settings

The band of the `likely` fact as the store last applied it. One row. `serve` writes it at start from the configuration; when the values differ from the stored ones, every `likely` fact is set again from the upper value alone.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `singleton` | BOOLEAN (PK) | Computed | Always true: the table holds one row. |
| `likely_upper` | DOUBLE PRECISION | Configuration | An advisory becomes `likely` when the highest exploit-probability score among its CVEs reaches this value. |
| `likely_lower` | DOUBLE PRECISION | Configuration | A `likely` advisory stops being so only when that score falls below this value. |
| `relink_on` | BOOLEAN | `serve`, at start | Whether an advisory write records owed re-links (`advisory_owed.kind = 'relink'`). False until the ticker is on and every package-key fill is complete. |
| `updated_at` | TIMESTAMPTZ | Computed | When the band last changed. |

#### advisory_source_state

One row per enrichment source that has been loaded or tried: what its last applied file was, and whether removals are held.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `source` | TEXT (PK) | The loader | `kev`, `epss`, `cve` or `euvd`. |
| `stamp` | TEXT | The source's file | What the last applied file calls itself: the catalogue's version, the score file's date, the CVE list's release file name, the size of EUVD's list. A file with the same stamp is not applied again. |
| `file_rows` | INTEGER | The source's file | How many rows the last applied file held. The next score file is refused when it has lost more than the guard's share of them. |
| `loaded_at` | TIMESTAMPTZ | Computed | When a file was last applied, or found to be the one already applied. |
| `held_clears` | INTEGER | Computed | How many advisory facts the last load would have cleared and did not, because that was more than `collection.source_clear_share_percent`. 0: none held. While it is above 0 those facts stay set and may be stale; `aveloxis advisory-sources confirm` applies the removals. |
| `held_at` | TIMESTAMPTZ | Computed | When removals were first held. NULL when none are. |
| `attempted_at` | TIMESTAMPTZ | Computed | When the source was last tried. |
| `failures` | INTEGER | Computed | Tries that failed in a row since the last applied load. The next try waits the square of this in hours, at most one interval. |
| `load_generation` | BIGINT | The loader | Moves on by one each time a load or a confirmation takes the source's lock. Every write of that load checks, in its own transaction, that the value is still the one it moved it to, so a load that lost its lock to a newer one writes nothing more and records nothing. |

### Background walks (v0.29.173)

#### program_markers

One row per background walk that runs to an end and must not start over. The
first is the package-key fill, with one row per table it walks
(`package-key-fill:repo_deps_libyear`, `package-key-fill:repo_lockfile_packages`):
it gives a package key to dependency rows written before 0.29.172, in
`aveloxis serve`, a step at a time. A stopped `serve` resumes at `cursor_id`; a
row with `completed_at` set is finished and is never walked again.

| Column | Type | Populated by | Description |
|---|---|---|---|
| `marker` | TEXT (PK) | The walk | Which walk, and over what. |
| `cursor_id` | BIGINT | The walk | The largest surrogate key visited so far. |
| `cursor_text` | TEXT | The walk | 0.29.238. The position of a walk over a text key: the advisory drain's, the last advisory identifier attempted in the pass in progress. Empty for a walk over a surrogate key. |
| `bound_id` | BIGINT | The walk, at its first step | The largest surrogate key the table had when the walk began. Rows above it were written after the walk began and need nothing from it. |
| `rows_done` | BIGINT | The walk | Rows visited that could be handled (for the fill: keyed, or already keyed). |
| `rows_skipped` | BIGINT | The walk | Rows visited that could not (for the fill: no ecosystem or no name, left with no key). |
| `started_at` | TIMESTAMPTZ | The walk | When it began. |
| `updated_at` | TIMESTAMPTZ | The walk | When it last advanced. |
| `completed_at` | TIMESTAMPTZ | The walk | When the cursor reached the bound. NULL while it is running or stopped. |

### Jira collection state (v0.29.0)

#### jira_project_serve

The Jira collector's registration/checkpoint row — the
`repo_groups_list_serve` pattern applied to a tracker: per-project
claim lock, quadratic failure backoff, and `jps_last_updated` as the
incremental-sync cursor (`updated >= <checkpoint>` JQL). `repo_id` is
nullable and un-FK'd: a project can register before its repo mapping
exists. Seeded by `aveloxis register-jira-projects`; dead upstream
keys are disabled by the worker on their first 400.
(v0.29.1: `jps_heartbeat_at`, renewed ownership-qualified on every checkpoint, makes the 2-hour stale window measure INACTIVITY rather than total scan duration — `jps_locked_at` stays the immutable ownership key, so a long-but-active sync is never reclaimed mid-scan.)

#### jira_staging

The Jira fetch/classify → resolve/write boundary, cloned from
`mailing_list_staging`: `UNIQUE (project_key, issue_key,
issue_updated)` makes a replayed sync window a true no-op; `repo_id`
is nullable and un-FK'd; `envelope` is the raw API issue JSON. Shares
`staging_retention_hours` with the other staging tables.

### Subsystem health

#### aveloxis_status

One row per Aveloxis subsystem, recording whether it is healthy. Upserted by **startup preflights** so a *system-level* failure — one where the subsystem will never produce useful output until an operator intervenes — is recorded and surfaced instead of silently degrading. The first (and currently only) subsystem is **scancode**: a corrupt host `libmagic` makes every scan spam gigabytes of warnings and wedge workers (a production incident of 2026-06-09), which the scancode preflight now detects on start. See [ScanCode Worker §13](architecture/scancode.md) and [Troubleshooting](guide/troubleshooting.md).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `status_name` | TEXT (PK) | Computed | Subsystem identifier, e.g. `'scancode'`. One row per subsystem. |
| `status` | TEXT NOT NULL | Computed | `'ok'` \| `'broken'` \| `'not_installed'`. |
| `status_detail` | TEXT | Computed | Human-readable reason + remediation hint (e.g. "system libmagic database appears corrupt … run `aveloxis upgrade-tools`"). For operator visibility. |
| `tool_source` | TEXT | `'aveloxis'` | Provenance. |
| `tool_version` | TEXT | Computed | Aveloxis version that recorded the status (`db.ToolVersion`). |
| `data_source` | TEXT | Computed | What produced the status, e.g. `'scancode preflight'`. |
| `data_collection_date` | TIMESTAMPTZ | Auto-generated | When the status was last written/refreshed. |

Inspect with:

```sql
SELECT status_name, status, status_detail, data_collection_date
FROM aveloxis_ops.aveloxis_status;
```

A row with `status = 'broken'` means that subsystem needs operator attention — read `status_detail` for what to do.

---

### Collection Pipeline

#### staging

Raw API responses land here before being parsed and inserted into `aveloxis_data` tables. Acts as a durable inbox for the ETL pipeline.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `staging_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT NOT NULL (FK -> repos) | Computed | Repository this payload is for. |
| `platform_id` | SMALLINT NOT NULL (FK -> platforms) | Computed | Platform the data came from. |
| `entity_type` | TEXT NOT NULL | Computed | Type of entity (e.g., `"issues"`, `"pull_requests"`, `"releases"`). |
| `payload` | JSONB NOT NULL | GitHub REST API / GitLab API v4 | Raw API response body. |
| `created_at` | TIMESTAMPTZ | Auto-generated | When the payload was staged. |
| `processed` | BOOLEAN | Computed | Whether the payload has been parsed into data tables. Default `FALSE`. |

**Index:** `(repo_id, entity_type) WHERE NOT processed`

---

#### collection_queue

Postgres-backed priority queue that drives the collection pipeline. Each repo has at most one row. Workers claim repos by locking rows.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT (PK, FK -> repos) | Computed | Repository. |
| `priority` | INT NOT NULL | Computed | Priority (lower = higher priority). Default `100`. |
| `status` | TEXT NOT NULL | Computed | Queue status: `'queued'`, `'running'`, `'done'`, `'error'`. |
| `due_at` | TIMESTAMPTZ NOT NULL | Computed | When this repo is next due for collection. |
| `locked_by` | TEXT | Computed | Worker instance ID that holds the lock. |
| `locked_at` | TIMESTAMPTZ | Computed | When the lock was acquired. |
| `last_collected` | TIMESTAMPTZ | Computed | When collection last completed. |
| `last_error` | TEXT | Computed | The message the last run recorded: a failed run's error, or (0.29.73) a successful run's recorded facade failure or skip reason. NULL after a clean success. |
| `last_issues` | INT | Computed | Issues collected in the last run. |
| `last_prs` | INT | Computed | PRs collected in the last run. |
| `last_messages` | INT | Computed | Messages collected in the last run. |
| `last_events` | INT | Computed | Events collected in the last run. |
| `last_releases` | INT | Computed | Releases collected in the last run. |
| `last_contributors` | INT | Computed | Contributors collected in the last run. |
| `last_duration_ms` | BIGINT | Computed | Duration of the last collection run in milliseconds. |
| `updated_at` | TIMESTAMPTZ | Auto-generated | Last update timestamp. |

**Index:** `(priority, due_at) WHERE status = 'queued'`

---

#### collection_status

Tracks the overall collection status for each repo across multiple pipeline stages (core, secondary, facade, ML).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT (PK, FK -> repos) | Computed | Repository. |
| `core_status` | TEXT | Computed | Status of core data collection (issues, PRs). Default `'Pending'`. |
| `core_task_id` | TEXT | Computed | Task ID for the core collection worker. |
| `core_data_last_collected` | TIMESTAMPTZ | Computed | When core data was last collected. |
| `core_weight` | BIGINT | Computed | Weight/size of core data workload. |
| `secondary_status` | TEXT | Computed | Status of secondary data collection (reviews, files). Default `'Pending'`. |
| `secondary_task_id` | TEXT | Computed | Task ID for the secondary worker. |
| `secondary_data_last_collected` | TIMESTAMPTZ | Computed | When secondary data was last collected. |
| `secondary_weight` | BIGINT | Computed | Weight of secondary data workload. |
| `facade_status` | TEXT | Computed | Status of facade/git log collection. Default `'Pending'`. |
| `facade_task_id` | TEXT | Computed | Task ID for the facade worker. |
| `facade_data_last_collected` | TIMESTAMPTZ | Computed | When facade data was last collected. |
| `facade_weight` | BIGINT | Computed | Weight of facade workload. |
| `event_last_collected` | TIMESTAMPTZ | Computed | When events were last collected. |
| `issue_pr_sum` | BIGINT | Computed | Total issues + PRs (used for workload estimation). |
| `commit_sum` | BIGINT | Computed | Total commits (used for workload estimation). |
| `ml_status` | TEXT | Computed | Status of ML pipeline. Default `'Pending'`. |
| `ml_task_id` | TEXT | Computed | Task ID for the ML worker. |
| `ml_data_last_collected` | TIMESTAMPTZ | Computed | When ML data was last produced. |
| `ml_weight` | BIGINT | Computed | Weight of ML workload. |
| `updated_at` | TIMESTAMPTZ | Auto-generated | Last update timestamp. |

---

### API Credentials

#### worker_oauth

OAuth tokens and API keys used by collection workers to authenticate with GitHub and GitLab APIs.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `oauth_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `name` | TEXT NOT NULL | User input | Descriptive name for this credential. |
| `consumer_key` | TEXT NOT NULL | User input | OAuth consumer key (for OAuth 1.0 flows). |
| `consumer_secret` | TEXT NOT NULL | User input | OAuth consumer secret. |
| `access_token` | TEXT NOT NULL | User input | Access token (PAT or OAuth token). |
| `access_token_secret` | TEXT NOT NULL | User input | OAuth access token secret. |
| `repo_directory` | TEXT | User input | Local directory for git operations using this credential. |
| `platform` | TEXT NOT NULL | User input | Platform name: `'github'` or `'gitlab'`. Default `'github'`. |
| `rate_limit` | INT | User input | Rate limit for this token. Default `5000`. |
| `created_at` | TIMESTAMPTZ | Auto-generated | When this credential was added. |

**Unique constraint:** `(access_token, platform)`

---

### Users and Auth

#### users

User accounts for the Aveloxis web interface and API.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `user_id` | SERIAL (PK) | Auto-generated | Primary key. |
| `login_name` | TEXT NOT NULL UNIQUE | OAuth | The user name shown in the interface. A label, not the identity: sign-in finds the account by the forge's user ID, and the name follows a rename on the forge unless another account holds it (v0.29.69). |
| `login_hashword` | TEXT NOT NULL | User input | Hashed password. |
| `email` | TEXT NOT NULL UNIQUE | User input | Email address. |
| `text_phone` | TEXT UNIQUE | User input | Phone number for notifications. |
| `first_name` | TEXT NOT NULL | User input | First name. |
| `last_name` | TEXT NOT NULL | User input | Last name. |
| `admin` | BOOLEAN NOT NULL | User input | Whether this user is an admin. Default `FALSE`. |
| `email_verified` | BOOLEAN NOT NULL | Computed | Whether the email has been verified. Default `FALSE`. |
| `gh_user_id` | BIGINT | GitHub OAuth | The GitHub user's numeric ID: the account's identity for a GitHub sign-in (v0.29.69). NULL when the account has none. |
| `gh_login` | TEXT | GitHub OAuth | The GitHub user name at the last sign-in. |
| `gl_user_id` | BIGINT | GitLab OAuth | The GitLab user's numeric ID, an identity only together with `gl_oauth_host`. |
| `gl_username` | TEXT | GitLab OAuth | The GitLab user name at the last sign-in. |
| `gl_oauth_host` | TEXT | GitLab OAuth | v0.29.69: the GitLab instance `gl_user_id` belongs to (`web.gitlab_base_url`, lowercased, no trailing slash; an unset `web.gitlab_base_url` is stored as `https://gitlab.com`). Two instances number their users independently. NULL on accounts from before it was recorded: such an account matches no instance at sign-in, and `aveloxis web` records its configured instance on them at start when GitLab sign-in is configured. |
| `oauth_provider` | TEXT | OAuth | The provider of the last sign-in (`github` or `gitlab`). |
| | | | *Standard metadata columns* |

---

#### user_groups

Named groups of repositories curated by users. Users can organize repos into groups for easier management.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `group_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `user_id` | INT NOT NULL (FK -> users) | Computed | Owning user. |
| `name` | TEXT NOT NULL | User input | Group name. |
| `favorited` | BOOLEAN NOT NULL | User input | Whether this group is favorited. Default `FALSE`. |

**Unique constraint:** `(user_id, name)`

---

#### user_repos

Join table linking repos to user groups.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT NOT NULL (PK part 1) | User input | Repository. |
| `group_id` | BIGINT NOT NULL (PK part 2, FK -> user_groups) | User input | User group. |

**Primary key:** `(group_id, repo_id)`

---

#### client_applications

Registered API client applications (for OAuth flows).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `id` | TEXT (PK) | Auto-generated | Application ID. |
| `api_key` | TEXT NOT NULL | Auto-generated | API key for the application. |
| `user_id` | INT NOT NULL (FK -> users) | Computed | User who owns this application. |
| `name` | TEXT NOT NULL | User input | Application name. |
| `redirect_url` | TEXT NOT NULL | User input | OAuth redirect URL. |

---

#### user_session_tokens

Active session tokens for authenticated users.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `token` | TEXT (PK) | Auto-generated | Session token string. |
| `user_id` | INT NOT NULL (FK -> users) | Computed | User this session belongs to. |
| `created_at` | BIGINT | Auto-generated | Creation timestamp (Unix epoch). |
| `expiration` | BIGINT | Computed | Expiration timestamp (Unix epoch). |
| `application_id` | TEXT (FK -> client_applications) | Computed | Client application that initiated this session. |

---

#### refresh_tokens

Refresh tokens for renewing expired session tokens.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `id` | TEXT (PK) | Auto-generated | Refresh token string. |
| `user_session_token` | TEXT NOT NULL UNIQUE (FK -> user_session_tokens) | Computed | The session token this refresh token can renew. |

---

#### subscription_types

Types of event subscriptions available (for webhook/notification systems).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `name` | TEXT NOT NULL UNIQUE | User input | Subscription type name. |

---

#### subscriptions

Links client applications to the event types they are subscribed to.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `application_id` | TEXT NOT NULL (PK part 1, FK -> client_applications) | Computed | Client application. |
| `type_id` | BIGINT NOT NULL (PK part 2, FK -> subscription_types) | Computed | Subscription type. |

**Primary key:** `(application_id, type_id)`

---

### Configuration

#### augur_settings

Legacy settings store, maintained for compatibility with Augur tooling.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `setting` | TEXT | User input / Augur import | Setting name. |
| `value` | TEXT | User input / Augur import | Setting value. |
| `last_modified` | TIMESTAMPTZ | Auto-generated | Last modification timestamp. |

---

#### config

Structured configuration store with section/setting hierarchy.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `id` | SMALLSERIAL (PK) | Auto-generated | Primary key. |
| `section_name` | TEXT NOT NULL | User input | Configuration section (e.g., `"Database"`, `"Server"`). |
| `setting_name` | TEXT NOT NULL | User input | Setting name within the section. |
| `value` | TEXT | User input | Setting value. |
| `type` | TEXT | User input | Value type hint (e.g., `"str"`, `"int"`, `"bool"`). |

**Unique constraint:** `(section_name, setting_name)`

---

### GitHub Users (Affiliation Data)

#### github_users

Cached GitHub user data used for affiliation resolution. Populated by scanning commit authors and looking up their GitHub profiles.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `login` | TEXT | GitHub REST: `/search/users`, `/users/{login}` | GitHub login. |
| `email` | TEXT | GitHub REST: `/users/{login}` | Email address. |
| `affiliation` | TEXT | `aveloxis-commit-resolver` | Resolved organizational affiliation. |
| `source` | TEXT | `aveloxis-commit-resolver` | How the affiliation was determined. |
| `commits` | TEXT | Computed | Commit count. |
| `location` | TEXT | GitHub REST: `/users/{login}` | Profile location. |
| `country_id` | TEXT | Computed | Resolved country code. |

*No primary key defined.*

---

### Network Weighted Tables

Pre-computed weighted contributor-action matrices used for network analysis.

#### network_weighted_commits

Weighted commit activity per contributor per repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT | Computed | Repository. |
| `cntrb_id` | UUID | Computed | Contributor. |
| `weight` | FLOAT | Computed | Weight/score of the activity. |
| `action_type` | TEXT | Computed | Type of commit action. |
| `user_collection` | TEXT | Computed | Collection method used. |
| `data_collection_date` | TIMESTAMPTZ | Auto-generated | When this record was computed. |

*No primary key defined.*

---

#### network_weighted_issues

Weighted issue activity per contributor per repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT | Computed | Repository. |
| `cntrb_id` | UUID | Computed | Contributor. |
| `weight` | FLOAT | Computed | Weight/score of the activity. |
| `action_type` | TEXT | Computed | Type of issue action. |
| `user_collection` | TEXT | Computed | Collection method used. |
| `data_collection_date` | TIMESTAMPTZ | Auto-generated | When this record was computed. |

*No primary key defined.*

---

#### network_weighted_pr_reviews

Weighted PR review activity per contributor per repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT | Computed | Repository. |
| `cntrb_id` | UUID | Computed | Contributor. |
| `weight` | FLOAT | Computed | Weight/score of the activity. |
| `action_type` | TEXT | Computed | Type of review action. |
| `user_collection` | TEXT | Computed | Collection method used. |
| `data_collection_date` | TIMESTAMPTZ | Auto-generated | When this record was computed. |

*No primary key defined.*

---

#### network_weighted_prs

Weighted pull request activity per contributor per repository.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT | Computed | Repository. |
| `cntrb_id` | UUID | Computed | Contributor. |
| `weight` | FLOAT | Computed | Weight/score of the activity. |
| `action_type` | TEXT | Computed | Type of PR action. |
| `user_collection` | TEXT | Computed | Collection method used. |
| `data_collection_date` | TIMESTAMPTZ | Auto-generated | When this record was computed. |

*No primary key defined.*

---

### Worker Management

#### worker_history

Audit log of worker task executions. One row per worker run.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `history_id` | BIGSERIAL (PK) | Auto-generated | Primary key. |
| `repo_id` | BIGINT | Computed | Repository that was processed. |
| `worker` | TEXT NOT NULL | Computed | Worker name/identifier. |
| `job_model` | TEXT NOT NULL | Computed | Job model name. |
| `oauth_id` | INT | Computed | OAuth credential used. |
| `timestamp` | TIMESTAMPTZ NOT NULL | Auto-generated | When the worker ran. |
| `status` | TEXT NOT NULL | Computed | Outcome status (e.g., `"Success"`, `"Error"`). |
| `total_results` | INT | Computed | Number of records processed. |

---

#### worker_job

Persistent state for each worker job model. Tracks progress across restarts.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `job_model` | TEXT (PK) | Computed | Job model name (e.g., `"issues"`, `"pull_requests"`). |
| `state` | INT NOT NULL | Computed | Current state code. Default `0`. |
| `zombie_head` | INT | Computed | For zombie detection: expected head position. |
| `since_id_str` | TEXT NOT NULL | Computed | Cursor/since-ID for incremental collection. Default `'0'`. |
| `description` | TEXT | Computed | Human-readable description. |
| `last_count` | INT | Computed | Records processed in the last run. |
| `last_run` | TIMESTAMPTZ | Computed | When the job last ran. |
| `analysis_state` | INT | Computed | State of any post-collection analysis. |
| `oauth_id` | INT NOT NULL | Computed | Default OAuth credential for this job. |

---

#### worker_settings_facade

Configuration settings specific to the facade (git log) worker.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `id` | INT (PK) | User input | Primary key. |
| `setting` | TEXT NOT NULL | User input | Setting name. |
| `value` | TEXT NOT NULL | User input | Setting value. |
| `last_modified` | TIMESTAMPTZ NOT NULL | Auto-generated | Last modification timestamp. |

---

### Fetch Log and Working Commits (ops)

#### repos_fetch_log (aveloxis_ops)

Operational fetch log (mirrors `aveloxis_data.repos_fetch_log` for the ops schema).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repos_id` | INT NOT NULL | Computed | Repository ID. |
| `status` | TEXT NOT NULL | Computed | Fetch status. |
| `date` | TIMESTAMPTZ NOT NULL | Auto-generated | Fetch attempt timestamp. |

*No primary key defined.*

---

#### working_commits (aveloxis_ops)

Operational working commit tracker (mirrors `aveloxis_data.working_commits` for the ops schema).

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repos_id` | INT NOT NULL | Computed | Repository ID. |
| `working_commit` | TEXT | Git: `git log --numstat` (default branch only, per v0.16.4) | Current working commit hash. |

*No primary key defined.*

---

### API Response Cache (ops)

#### page_cache_replay (aveloxis_ops)

The REST API's saved re-warm list (0.29.122): one row per cached
answer visitors asked for again, or a row loaded at start and not yet replayed,
so an `aveloxis api` restart rebuilds the answers visitors use. A hint, not
data: the re-warm drops a row whose repository or route is gone, and the
table is born empty on every fleet. Written only by `aveloxis api`
(`SavePageCacheReplay`, the difference per re-warm pass and at stop, under one
advisory lock per database since 0.29.124); nothing else reads or writes it.

| Column | Type | Source | Description |
|--------|------|--------|-------------|
| `repo_id` | BIGINT NOT NULL | API: `repoPageCache` replay-list writer (`SavePageCacheReplay`), from the cached answer's repository | Repository the cached answer belongs to. |
| `uri` | TEXT NOT NULL | API: the request's canonical URI (`pageRequestURI`), at most `MaxPageCacheReplayURIBytes` (2,684) bytes so the key fits a B-tree entry; a longer request is answered live and never saved | The cached route and its parameter values, as the API keys the answer. |
| `cost_ms` | BIGINT NOT NULL DEFAULT 0, CHECK `>= 0` | API: the answer's last computation time; `GREATEST(cost_ms, 0)` on write, refreshed on conflict | Orders the replays (the costliest answers first). |
| `recorded_at` | TIMESTAMPTZ NOT NULL DEFAULT NOW() | Auto-generated: `NOW()` on insert, and set to `NOW()` again by the upsert's `DO UPDATE` on every save that carries the row | When the row was last saved. |

Primary key: `(repo_id, uri)`.

---

## Indexes

The tables below list the main additional indexes, not every index. The complete set is in `internal/db/schema.sql` and in the migrate (`internal/db/migrate.go`), which builds the indexes on large tables with `CREATE INDEX CONCURRENTLY`.

### aveloxis_data indexes

| Index | Table | Columns | Condition |
|-------|-------|---------|-----------|
| `idx_contributors_login` | contributors | `(cntrb_login)` | `WHERE cntrb_login != ''` |
| `idx_commits_repo_hash` | commits | `(repo_id, cmt_commit_hash)` | |
| `idx_commits_author_email` | commits | `(cmt_author_email)` | |
| `idx_commits_author_raw_email` | commits | `(cmt_author_raw_email)` | |
| `idx_commits_committer_raw_email` | commits | `(cmt_committer_raw_email)` | |
| `idx_commits_author_affiliation` | commits | `(cmt_author_affiliation)` | |
| `idx_dm_repo_annual_repo_aff` | dm_repo_annual | `(repo_id, affiliation)` | |
| `idx_issues_repo_id` | issues | `(repo_id)` | |
| `idx_issues_updated_at` | issues | `(updated_at)` | |
| `idx_pull_requests_repo_id` | pull_requests | `(repo_id)` | |
| `idx_pull_requests_updated_at` | pull_requests | `(updated_at)` | |
| `idx_pull_requests_open` | pull_requests | `(repo_id, pr_number)` | `WHERE pr_state = 'open'` |
| `idx_issues_open` | issues | `(repo_id, issue_number)` | `WHERE issue_state = 'open' AND platform_issue_id >= 0` |
| `idx_contributors_thin_enrich_due` | contributors | `(cntrb_last_enriched_at ASC NULLS FIRST)` | `WHERE COALESCE(cntrb_deleted, 0) = 0 AND (cntrb_company = '' OR cntrb_company IS NULL) AND (cntrb_location = '' OR cntrb_location IS NULL)` |
| `idx_contributors_history_active_due` | contributors | `(gh_history_backfilled_at ASC NULLS FIRST)` | `WHERE gh_activity_class IN ('public-active', 'private-active')` |
| `idx_messages_repo_id` | messages | `(repo_id)` | |
| `idx_issue_events_repo_id` | issue_events | `(repo_id)` | |
| `idx_pr_events_repo_id` | pull_request_events | `(repo_id)` | |
| `idx_releases_repo_id` | releases | `(repo_id)` | |
| `idx_repo_info_repo_id` | repo_info | `(repo_id)` | |
| `idx_contributor_identities_cntrb` | contributor_identities | `(cntrb_id)` | |
| `idx_contributors_email_lower` | contributors | `(lower(cntrb_email))` | |
| `idx_contributors_aliases_email_lower` | contributors_aliases | `(lower(alias_email))` | |
| `idx_contributor_identities_email_lower` | contributor_identities | `(lower(email))` | |
| `uq_unresolved_commit_emails_email_lower` | unresolved_commit_emails | `(lower(email))`, unique | |
| `idx_commit_parents_cmt` | commit_parents | `(cmt_id)` | |
| `idx_repo_labor_repo_id` | repo_labor | `(repo_id)` | |
| `idx_repo_deps_libyear_repo_id` | repo_deps_libyear | `(repo_id)` | |
| `idx_repo_deps_scorecard_repo_id` | repo_deps_scorecard | `(repo_id)` | |
| `idx_repo_dependencies_repo_id` | repo_dependencies | `(repo_id)` | |

The three `lower()` e-mail indexes (0.29.141) are built by the migrate with `CREATE INDEX CONCURRENTLY`, not by schema.sql, so they serve case-insensitive e-mail lookups such as aveloxis-cve's author resolution. The two open-item indexes and the contributor enrichment index (0.30.4) are built the same way: the first two serve the open-item refresh's listings of open pull requests and issues, the third the enrichment's claims. The unique index of `unresolved_commit_emails` (0.30.5) is the migrate's too, built after it removes duplicate rows and skipped with a WARN when it cannot be built. It is not one of the three `lower()` e-mail indexes above.

### aveloxis_ops indexes

| Index | Table | Columns | Condition |
|-------|-------|---------|-----------|
| `idx_staging_unprocessed` | staging | `(repo_id, entity_type)` | `WHERE NOT processed` |
| `idx_queue_due` | collection_queue | `(priority, due_at)` | `WHERE status = 'queued'` |
