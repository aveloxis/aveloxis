-- Aveloxis schema: platform-agnostic data model for GitHub and GitLab.
-- Full parity with Augur's augur_data and augur_operations schemas.
-- All tables use IF NOT EXISTS / ON CONFLICT DO NOTHING for idempotency.

CREATE SCHEMA IF NOT EXISTS aveloxis_data;
CREATE SCHEMA IF NOT EXISTS aveloxis_ops;
CREATE SCHEMA IF NOT EXISTS aveloxis_scan;

SET search_path TO aveloxis_data, aveloxis_ops, aveloxis_scan, public;

-- ============================================================
-- Platforms
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.platforms (
    platform_id   SMALLINT PRIMARY KEY,
    platform_name TEXT NOT NULL UNIQUE
);
INSERT INTO aveloxis_data.platforms (platform_id, platform_name)
VALUES (1, 'GitHub'), (2, 'GitLab'), (3, 'Git'), (4, 'Jira'), (6, 'Mailing List')
ON CONFLICT DO NOTHING;

-- ============================================================
-- Repo groups & repos
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_groups (
    repo_group_id  BIGSERIAL PRIMARY KEY,
    rg_name        TEXT NOT NULL,
    rg_description TEXT DEFAULT '',
    rg_website     TEXT DEFAULT '',
    rg_recache     SMALLINT DEFAULT 1,
    rg_last_modified TIMESTAMPTZ DEFAULT NOW(),
    rg_type        TEXT DEFAULT '',
    tool_source    TEXT DEFAULT 'aveloxis',
    tool_version   TEXT DEFAULT '',
    data_source    TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.repos (
    repo_id          BIGSERIAL PRIMARY KEY,
    repo_group_id    BIGINT REFERENCES aveloxis_data.repo_groups(repo_group_id) DEFERRABLE INITIALLY DEFERRED,
    platform_id      SMALLINT NOT NULL REFERENCES aveloxis_data.platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
    repo_git         TEXT NOT NULL UNIQUE,
    repo_name        TEXT NOT NULL DEFAULT '',
    repo_owner       TEXT NOT NULL DEFAULT '',
    repo_path        TEXT DEFAULT '',
    repo_description TEXT DEFAULT '',
    primary_language TEXT DEFAULT '',
    -- v0.23.0: full language breakdown (language name → bytes for
    -- GitHub, normalized weight for GitLab). Top entry by value is
    -- mirrored in primary_language.
    languages        JSONB DEFAULT '{}'::jsonb,
    forked_from      TEXT DEFAULT '',
    repo_archived    BOOLEAN DEFAULT FALSE,
    platform_repo_id TEXT DEFAULT '',
    created_at       TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ,
    -- v0.27.60: STABLE fleet-entry timestamp (insert-only — NOT in
    -- UpsertRepo's DO UPDATE SET). Feeds the new-repositories feeds.
    -- Legacy rows are backfilled from data_collection_date (an honest
    -- last-touch approximation) by the migrate step.
    added_at         TIMESTAMPTZ DEFAULT NOW(),
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    -- v0.21.0: ScancodeWorker state (decoupled from main pipeline).
    -- scancode_last_run is the wall-clock time of the most recent
    -- successful per-file scan; the worker's cadence gate compares
    -- (NOW() - scancode_last_run) against collection.scancode_cadence_days
    -- (default 180). When NULL the repo has never been scanned and
    -- sorts to the front of the worker's claim queue.
    scancode_last_run       TIMESTAMPTZ,
    scancode_version        TEXT,
    -- v0.28.1 (A4): wall-clock time of the most recent COMPLETED
    -- vulnerability scan. Stamped ONLY where OSV was actually
    -- consulted or the dependency universe was genuinely empty
    -- (v0.28.5): the full-success exit, and the dep-less exit when
    -- zero deps were skipped for blank purls. NEVER stamped on scan
    -- errors, on the all-malformed exit, or when unscannable
    -- (purl-less) deps were skipped — a date + zero findings must
    -- genuinely mean "checked and clean", never "nothing was
    -- queryable". Distinguishes that from "never scanned" —
    -- per-finding last_seen_at cannot, since a clean scan touches
    -- zero vuln rows.
    vuln_scan_last_run      TIMESTAMPTZ,
    -- v0.29.73: stamped, in the same transaction as their data, by writers
    -- that change what the repository's pages show outside a collection job
    -- (the full list: pageCacheWriters in page_cache_writers_test.go), so
    -- the API's cached answers are replaced. On repos, which every
    -- repository has: a gone repository keeps its data but has no queue row.
    data_changed_at         TIMESTAMPTZ,
    -- v0.28.1 (A6): the repo no longer resolves on its forge —
    -- prelim's probe got a DEFINITIVE 404/410 (privatized or deleted
    -- upstream; the department-of-veterans-affairs class). Distinct
    -- from repo_archived, which also covers "GitHub says archived"
    -- (still public). Set by SidelineRepo (with the dequeue, one
    -- transaction; repo_archived goes TRUE with it and back to the latest
    -- repo_info status when the stamp is cleared), cleared by ClearRepoGone
    -- (prelim) or ResurrectRepo (mark-gone-repos, the recheck ticker)
    -- when the same probe later sees the repo alive again.
    repo_gone_at            TIMESTAMPTZ,
    -- v0.29.7: when the gone state was last VERIFIED against the forge.
    -- A gone repo has no queue row, so nothing revisits it; the
    -- scheduler's recheck ticker claims gone-stamped rows whose check
    -- is older than collection.gone_repo_recheck_days (default 28) and
    -- re-probes them, resurrecting on a definitive 2xx. Stamped by
    -- MarkRepoGone (the sideline probe IS a check), MarkRepoGoneChecked
    -- and mark-gone-repos; only ever set on a gone-stamped row.
    repo_gone_checked_at    TIMESTAMPTZ,
    -- v0.29.70 (worklist 82): the forge's own message for a blocked or
    -- disabled repository — GitHub's block object on a 451/403
    -- ("Repository access blocked (dmca)") or a refused clone's
    -- `remote:` text ("Access to this repository has been disabled by
    -- GitHub staff."), capped at 500 characters, and the notice link
    -- (https only). The repository page repeats it. Written by
    -- SetRepoUnavailable; cleared by ClearRepoUnavailable (a clone or
    -- fetch succeeded) and by both gone clearers.
    repo_unavailable_reason TEXT,
    repo_unavailable_url    TEXT,
    -- v0.29.70 (O11 option 2): MIN and MAX of the repository's
    -- commits.cmt_author_timestamp, maintained by the facade and, for a
    -- gone repository, by the gone recheck (RecordCommitBounds). There is
    -- no (repo_id, cmt_author_timestamp) index, so computing either live
    -- reads every per-file commit row of the repository — what ran /stats
    -- past nginx's 60 s on the giant repositories. NULL = not filled yet:
    -- the next facade run (or gone recheck) computes it from the table
    -- once; the readers fall back to the live scan meanwhile.
    first_commit_at         TIMESTAMPTZ,
    last_commit_at          TIMESTAMPTZ,
    -- v0.29.75: when repo_commit_daily last became this repository's
    -- COMPLETE daily picture — a facade walk whose every commit was
    -- proven written (it trims), or the heal command's fill from the
    -- commits table. NULL = whatever daily rows exist are not
    -- authoritative: the readers take the commits table and
    -- heal-commit-daily lists the repository. A walk that swallowed
    -- writes records what it saw but never sets this (PR #226 review
    -- 5448678338: rows existing is not the aggregate being complete).
    commit_daily_complete_at TIMESTAMPTZ,
    -- v0.29.69 (worklist 69): when the startup metadata backfill last
    -- got an ANSWER from the forge about this repo: metadata written
    -- (an honestly empty description and language included) or an
    -- error platform.IsDefinitiveAnswer accepts (404/gone, not
    -- visible, a rejected request). A non-answer (transient, rate limit, empty
    -- key pool) or a failed write is not stamped (SR-5/SR-3). The
    -- candidate query skips rows stamped within one recollect interval;
    -- before this, a repo whose forge answer really is empty stayed a
    -- candidate forever and ~5,600 were re-fetched at every serve start.
    -- NULL = never answered. Written only by MarkMetadataBackfillAttempted.
    metadata_backfill_attempted_at TIMESTAMPTZ,
    -- scancode_locked_at + locked_pid + locked_boot_id form the
    -- in-flight scan state. Cleared on success and on failure.
    -- (locked_boot_id, locked_pid) tuple makes the recovery liveness
    -- check unambiguous across kernel reboots — see
    -- docs/architecture/scancode.md for the four-state recovery table.
    scancode_locked_at      TIMESTAMPTZ,
    scancode_locked_pid     INTEGER,
    scancode_locked_boot_id TEXT,
    scancode_output_path    TEXT,
    -- v0.27.6: hostname of the machine whose worker holds the lock.
    -- With a dedicated scancode host (aveloxis scancode-worker) two
    -- machines share this table; a (pid, boot_id) liveness check is
    -- only meaningful on the machine that recorded it — a PID from
    -- host A trivially collides with an unrelated process on host B.
    -- recoverOrphans adjudicates liveness ONLY for own-host locks;
    -- cross-host locks fall to the claim query's stale-lock age
    -- window. NULL on rows locked by pre-v0.27.6 binaries (treated
    -- as own-host for backward compatibility on single-host fleets).
    scancode_locked_host    TEXT,
    -- v0.21.4: per-repo failure tracking for the ScancodeWorker
    -- backoff schedule. scancode_failed_attempts counts consecutive
    -- failures (reset to 0 on success). scancode_last_failed_at is
    -- the most recent failure time. The claim query consults both
    -- to compute a per-row backoff window (quadratic, capped at
    -- 7 days). After ScancodeMaxFailures consecutive failures the
    -- failure-recording helper also stamps scancode_last_run = NOW()
    -- so the cadence gate pushes the unrecoverable row out of the
    -- queue for the full cadence window. See
    -- internal/db/scancode_worker_store.go for the policy.
    scancode_failed_attempts INTEGER DEFAULT 0,
    scancode_last_failed_at  TIMESTAMPTZ,
    -- v0.23.8: SEPARATE counter for timeout-class failures
    -- (subprocess exited with `signal: killed` = wall-clock
    -- timeout fired). Used to compute per-repo adaptive
    -- timeout `min(base * 2^attempts, cap)`. Distinct from
    -- scancode_failed_attempts so timeout-class failures on
    -- kernel-class repos don't trigger the v0.21.4 10-strike
    -- sideline — a repo that takes 16h to scan isn't broken.
    -- Reset to 0 on successful scan (alongside the failure
    -- counter).
    scancode_timeout_attempts INTEGER DEFAULT 0,
    -- v0.27.6: why the last scancode "run" was skipped without a scan.
    -- the empty string = not skipped (a real scan ran, or never attempted).
    -- 'generated-content' = the repo is overwhelmingly generated web
    -- artifacts (HTML+CSS+JS >= 90% of language bytes AND > 5 GiB
    -- total) — scanning it burns a multi-hour worker slot on
    -- documentation output with no license signal (the pytorch/docs
    -- / WHO/smart-html June 2026 spin loop). The skip stamps
    -- scancode_last_run so the cadence gate applies normally; a
    -- later successful REAL scan clears the reason back to the empty string.
    scancode_skip_reason      TEXT DEFAULT '',
    -- v0.24.0: DistributionWorker state. Separate from scancode
    -- columns because the two subsystems run independently with
    -- different cadences and failure profiles. The DistributionWorker
    -- claim query consults distribution_last_run for cadence,
    -- distribution_failed_attempts for per-row backoff (v0.21.4
    -- quadratic, base 2 minutes, 10-strike sideline), and
    -- distribution_last_failed_at for the backoff window math.
    distribution_last_run        TIMESTAMPTZ,
    distribution_failed_attempts INTEGER DEFAULT 0,
    distribution_last_failed_at  TIMESTAMPTZ,
    -- v0.25.0: distribution_scan_complete tracks whether the most-
    -- recent scan saw any transient external-source errors or had
    -- ecosyste.ms skipped due to an open circuit breaker. The claim
    -- query treats FALSE as immediately re-eligible (bypassing the
    -- cadence gate) so partial-scan repos get re-collected as soon
    -- as the source recovers — rotating partial rows to history.
    -- Default TRUE so pre-v0.25.0 scans aren't retroactively marked
    -- incomplete.
    distribution_scan_complete   BOOLEAN DEFAULT TRUE,
    -- 0.30.4: the scorecard phase's failure count, as the scancode and
    -- distribution workers keep theirs. scorecard_failed_attempts is how
    -- many scorecard runs in a row ended at the per-attempt time limit
    -- (collection.scorecard_timeout_minutes) with nothing stored; a stored
    -- result puts it back to 0. scorecard_last_failed_at is when the last
    -- of those runs ended. The collection job skips its scorecard phase for
    -- a repository until that time plus the square of the count times
    -- collection.days_until_recollect has passed, at most 30 days; then it
    -- tries again. A repository is never given up on. See
    -- internal/db/scorecard_backoff_store.go.
    scorecard_failed_attempts INTEGER DEFAULT 0,
    scorecard_last_failed_at  TIMESTAMPTZ
);

-- v0.27.60 EXISTING-FLEET GUARD (the v0.27.58 lesson): on a database
-- where repos already exists the CREATE TABLE above no-ops, so
-- added_at must be guarded here before its index references it. Bare
-- type on purpose — the migrate step backfills legacy rows from
-- data_collection_date and only then sets the NOW() default (the
-- STABLE-default-at-add trap would stamp every legacy row with the
-- migration timestamp).
ALTER TABLE aveloxis_data.repos ADD COLUMN IF NOT EXISTS added_at TIMESTAMPTZ;

-- v0.27.147 (round 26): idx_repos_added_at is MIGRATION-ONLY — built by
-- the v0.27.60 execCreateIndexConcurrently step, never declared here.
-- A plain declaration executes in the base schema DDL, which on an
-- upgraded fleet (a) takes a blocking lock on repos and (b) builds
-- BEFORE the v0.27.60 legacy-row backfill, after which the CONCURRENTLY
-- step no-ops — the SR-2 shape the idx_repos_platform_repo_id note
-- below describes.

-- v0.27.105: whitespace-walk marker — the default-branch head at the
-- last completed whitespace walk (see internal/collector/whitespace.go).
-- the empty string / NULL = never walked; the facade's per-cycle phase is incremental
-- past this hash, and `aveloxis rewalk-whitespace` is the bulk bootstrap.
ALTER TABLE aveloxis_data.repos ADD COLUMN IF NOT EXISTS whitespace_head_hash TEXT DEFAULT '';

-- v0.27.102/v0.27.116: the forge-numeric-ID lookup index
-- (idx_repos_platform_repo_id) is MIGRATION-ONLY — built by
-- ensureForgeIDIndex via CONCURRENTLY for fresh installs AND upgrades.
-- Deliberately NOT declared here (the v0.27.98 rule): a plain
-- declaration executes in the base schema DDL BEFORE the CONCURRENTLY
-- helper, so a live fleet's introducing upgrade would block-build it
-- and the helper would no-op.

-- ============================================================
-- Repo groups list serve (mailing lists)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_groups_list_serve (
    rgls_id          BIGSERIAL PRIMARY KEY,
    repo_group_id    BIGINT NOT NULL REFERENCES aveloxis_data.repo_groups(repo_group_id) DEFERRABLE INITIALLY DEFERRED,
    rgls_name        TEXT,
    rgls_description TEXT,
    rgls_sponsor     TEXT,
    rgls_email       TEXT,
    -- v0.25.7 MailingListWorker claim/checkpoint state (the claim unit is a list).
    mlls_system          TEXT DEFAULT '',          -- which system definition applies (apache_ponymail, lore_public_inbox, ...)
    mlls_last_month      TEXT DEFAULT '',          -- yyyy-mm backfill checkpoint (resume point)
    mlls_scan_complete   BOOLEAN DEFAULT FALSE,    -- partial-scan flag; FALSE → re-eligible immediately when source recovers
    mlls_failed_attempts INTEGER DEFAULT 0,        -- consecutive failure counter (quadratic backoff)
    mlls_last_failed_at  TIMESTAMPTZ,
    mlls_last_run        TIMESTAMPTZ,              -- last successful tail-refresh
    mlls_locked_at       TIMESTAMPTZ,              -- (pid, boot_id) crash-recovery lock
    mlls_locked_pid      INTEGER,
    mlls_locked_boot_id  TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Contributors (platform-agnostic core + identity table)
--
-- Relationship hierarchy:
--   contributors (parent)
--     ├── contributor_identities (child) — platform-specific user profiles (GitHub, GitLab)
--     ├── contributors_aliases (child) — email deduplication mapping
--     └── contributor_affiliations — email domain → org mapping (NOT an FK child;
--         independent lookup table used during commit affiliation resolution)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.contributors (
    cntrb_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    cntrb_login    TEXT NOT NULL DEFAULT '',
    cntrb_email    TEXT DEFAULT '',
    cntrb_full_name TEXT DEFAULT '',
    cntrb_company  TEXT DEFAULT '',
    cntrb_location TEXT DEFAULT '',
    cntrb_canonical TEXT DEFAULT '',
    cntrb_type     TEXT DEFAULT '',
    cntrb_fake     SMALLINT DEFAULT 0,
    cntrb_deleted  SMALLINT DEFAULT 0,
    cntrb_long     NUMERIC(11,8),
    cntrb_lat      NUMERIC(10,8),
    cntrb_country_code CHAR(3),
    cntrb_state    TEXT DEFAULT '',
    cntrb_city     TEXT DEFAULT '',
    cntrb_last_used TIMESTAMPTZ,
    gh_user_id     BIGINT,
    gh_login       TEXT DEFAULT '',
    gh_url         TEXT DEFAULT '',
    gh_html_url    TEXT DEFAULT '',
    gh_node_id     TEXT DEFAULT '',
    gh_avatar_url  TEXT DEFAULT '',
    gh_gravatar_id TEXT DEFAULT '',
    gh_followers_url TEXT DEFAULT '',
    gh_following_url TEXT DEFAULT '',
    gh_gists_url   TEXT DEFAULT '',
    gh_starred_url TEXT DEFAULT '',
    gh_subscriptions_url TEXT DEFAULT '',
    gh_organizations_url TEXT DEFAULT '',
    gh_repos_url   TEXT DEFAULT '',
    gh_events_url  TEXT DEFAULT '',
    gh_received_events_url TEXT DEFAULT '',
    gh_type        TEXT DEFAULT '',
    gh_site_admin  TEXT DEFAULT '',
    gh_state       TEXT DEFAULT '',
    gl_web_url     TEXT DEFAULT '',
    gl_avatar_url  TEXT DEFAULT '',
    gl_state       TEXT DEFAULT '',
    gl_username    TEXT DEFAULT '',
    gl_full_name   TEXT DEFAULT '',
    gl_id          BIGINT,
    cntrb_created_at TIMESTAMPTZ,
    cntrb_last_enriched_at TIMESTAMPTZ,
    cntrb_last_breadth_at  TIMESTAMPTZ,
    -- v0.27.57 GitHub contribution-activity classification (see the
    -- idx_contributors_activity_checked comment below).
    gh_public_contribs_year     INTEGER,
    gh_restricted_contribs_year INTEGER,
    gh_last_contribution_year   INTEGER,
    gh_activity_class           TEXT DEFAULT '',
    gh_activity_checked_at      TIMESTAMPTZ,
    gh_history_backfilled_at    TIMESTAMPTZ,
    gh_history_failed_at        TIMESTAMPTZ,
    -- How many history fetches in a row have failed for this contributor.
    -- Counted by the statement that stamps gh_history_failed_at and set to 0
    -- by the statement that clears it. For observation only: no claim reads
    -- it and no index holds it.
    gh_history_failures         INTEGER NOT NULL DEFAULT 0,
    tool_source    TEXT DEFAULT 'aveloxis',
    tool_version   TEXT DEFAULT '',
    data_source    TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_contributors_login
    ON aveloxis_data.contributors (cntrb_login) WHERE cntrb_login != '';

-- v0.27.8 — serves GetContributorsForBreadth's
-- `ORDER BY cntrb_last_breadth_at ASC NULLS FIRST LIMIT N` claim query.
-- Declared ASC NULLS FIRST explicitly: Postgres's ASC default is NULLS
-- LAST, and neither a forward nor a backward scan of a default-order
-- index matches this ORDER BY — without the explicit ordering the
-- planner full-sorts the contributors table (2.3M rows on the
-- production fleet) every breadth cycle. Existing fleets get the
-- CONCURRENTLY build from migrate.go; this plain form covers fresh
-- installs (schema exec runs in a transaction, where CONCURRENTLY is
-- not allowed).
CREATE INDEX IF NOT EXISTS idx_contributors_last_breadth
    ON aveloxis_data.contributors (cntrb_last_breadth_at ASC NULLS FIRST);

-- v0.27.25 — serves BackfillCommitAuthorIDs' case-insensitive join
-- (LOWER(username) = LOWER(gh_login)). The v0.19.9 gh_login index
-- cannot serve the LOWER() form, and without expression statistics
-- the planner misestimated the join by ~4 orders of magnitude — a
-- live backfill ran 2+ days orphaned on a production database. Partial:
-- the email-only cohort (gh_login = '') is excluded, matching the
-- query's `!= ''` guards. Existing fleets get the CONCURRENTLY build
-- from migrate.go; this plain form covers fresh installs.
CREATE INDEX IF NOT EXISTS idx_contributors_gh_login_lower
    ON aveloxis_data.contributors (LOWER(gh_login)) WHERE gh_login != '';

-- v0.27.54 — serve the mailing-list identity chain's email-equality
-- probes: GetMailingListSenderResolveCandidates' NOT EXISTS,
-- ResolveContributorIDByEmail's join, CreateEmailOnlyContributor's
-- lookup. Without these the OR-equality anti-join planned as a full
-- contributors seq scan (9.4 GB on a production database) PER OUTER ROW —
-- observed 30-50 min hourly on 5 backends (2026-07-29). History:
-- cntrb_email never had an index; cntrb_canonical's was dropped in
-- v0.25.6 as "no reader", then v0.25.7+ shipped these readers. NEW
-- names on purpose: the v0.25.6 DROP steps still run every migrate,
-- so reusing the old names would rebuild the index each run.
-- Deliberately NON-partial: the hot probes compare against a JOIN
-- column (em.sender_email), and a partial predicate cannot be proven
-- from a join variable at plan time — a partial index would be
-- ignored for exactly the anti-join this fixes. Existing fleets get
-- the CONCURRENTLY build from migrate.go; this plain form covers
-- fresh installs.
CREATE INDEX IF NOT EXISTS idx_contributors_email_lookup
    ON aveloxis_data.contributors (cntrb_email);

CREATE INDEX IF NOT EXISTS idx_contributors_canonical_lookup
    ON aveloxis_data.contributors (cntrb_canonical);

-- v0.27.57/58 EXISTING-FLEET GUARDS (the 2026-07-30 production migrate
-- failure): on a database where contributors already exists, the
-- CREATE TABLE above no-ops and its new columns never materialize —
-- and the CREATE INDEX statements below would then fail with 42703
-- BEFORE migrate.go's addColumnIfMissing steps run (base DDL executes
-- first). Any same-release (new column, schema.sql index) pair MUST
-- carry one of these guards ahead of its index. Fresh installs no-op
-- here (the CREATE TABLE already declared the columns).
ALTER TABLE aveloxis_data.contributors ADD COLUMN IF NOT EXISTS gh_public_contribs_year INTEGER;
ALTER TABLE aveloxis_data.contributors ADD COLUMN IF NOT EXISTS gh_restricted_contribs_year INTEGER;
ALTER TABLE aveloxis_data.contributors ADD COLUMN IF NOT EXISTS gh_last_contribution_year INTEGER;
ALTER TABLE aveloxis_data.contributors ADD COLUMN IF NOT EXISTS gh_activity_class TEXT DEFAULT '';
ALTER TABLE aveloxis_data.contributors ADD COLUMN IF NOT EXISTS gh_activity_checked_at TIMESTAMPTZ;
ALTER TABLE aveloxis_data.contributors ADD COLUMN IF NOT EXISTS gh_history_backfilled_at TIMESTAMPTZ;
ALTER TABLE aveloxis_data.contributors ADD COLUMN IF NOT EXISTS gh_history_failed_at TIMESTAMPTZ;
-- No index reads this one: the guard is how an existing database gets the
-- column. Its default is a constant, so PostgreSQL adds it without rewriting
-- the table.
ALTER TABLE aveloxis_data.contributors ADD COLUMN IF NOT EXISTS gh_history_failures INTEGER NOT NULL DEFAULT 0;

-- v0.27.57 — GitHub contribution-activity classification (GraphQL
-- contributionsCollection). Distinguishes publicly-active /
-- privately-active-disclosed / dormant / no-observable-activity for
-- the ~1.4M contributors whose REST events feed is empty. GITHUB-ONLY
-- (gh_ prefix): GitLab has no restrictedContributionsCount
-- equivalent — private profiles are simply invisible (documented
-- parity gap). Empty gh_activity_class = never checked, or the user
-- was absent from the API response (deleted/renamed).
-- The index serves GetContributorsForActivityCheck's
-- `ORDER BY gh_activity_checked_at ASC NULLS FIRST` claim — explicit
-- ASC NULLS FIRST per the v0.27.8 breadth lesson (Postgres's ASC
-- default is NULLS LAST; neither scan direction serves the ORDER BY
-- without it). Existing fleets get the CONCURRENTLY build from
-- migrate.go; this plain form covers fresh installs.
CREATE INDEX IF NOT EXISTS idx_contributors_activity_checked
    ON aveloxis_data.contributors (gh_activity_checked_at ASC NULLS FIRST);

-- v0.27.58 — daily contributor activity history (GitHub GraphQL
-- contributionsCollection, operator decision 2026-07-30: store by
-- day). contributor_activity_days holds per-(contributor, day,
-- repository) PUBLIC activity binned from the four by-repository
-- connections; repo_full_name is deliberately TEXT with NO repos FK —
-- these are mostly repositories Aveloxis does not track (the
-- ecosystem outside the fleet is the point of the data).
-- contributor_activity_day_totals holds the contribution calendar's
-- per-day TOTAL, which INCLUDES disclosed private contributions — the
-- only daily private signal (untyped and repo-less by GitHub's
-- design). Both upsert on their natural keys (the quarterly re-audit
-- overwrites in place); the claim column
-- contributors.gh_history_backfilled_at drives bootstrap (NULL-first)
-- and the quarterly healing in one mechanism.
CREATE TABLE IF NOT EXISTS aveloxis_data.contributor_activity_days (
    activity_day_id BIGSERIAL PRIMARY KEY,
    cntrb_id        UUID NOT NULL REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    day             DATE NOT NULL,
    repo_full_name  TEXT NOT NULL,
    commit_count    INTEGER NOT NULL DEFAULT 0,
    issue_count     INTEGER NOT NULL DEFAULT 0,
    pr_count        INTEGER NOT NULL DEFAULT 0,
    review_count    INTEGER NOT NULL DEFAULT 0,
    fetched_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (cntrb_id, day, repo_full_name)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.contributor_activity_day_totals (
    activity_total_id   BIGSERIAL PRIMARY KEY,
    cntrb_id            UUID NOT NULL REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    day                 DATE NOT NULL,
    total_contributions INTEGER NOT NULL DEFAULT 0,
    fetched_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (cntrb_id, day)
);

CREATE INDEX IF NOT EXISTS idx_contributors_history_backfilled
    ON aveloxis_data.contributors (gh_history_backfilled_at ASC NULLS FIRST);

CREATE TABLE IF NOT EXISTS aveloxis_data.contributor_identities (
    identity_id    BIGSERIAL PRIMARY KEY,
    cntrb_id       UUID NOT NULL REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_id    SMALLINT NOT NULL REFERENCES aveloxis_data.platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
    platform_user_id BIGINT NOT NULL,
    login          TEXT NOT NULL DEFAULT '',
    name           TEXT DEFAULT '',
    email          TEXT DEFAULT '',
    avatar_url     TEXT DEFAULT '',
    profile_url    TEXT DEFAULT '',
    node_id        TEXT DEFAULT '',
    user_type      TEXT DEFAULT 'User',
    is_admin       BOOLEAN DEFAULT FALSE,
    UNIQUE (platform_id, platform_user_id)
);

-- ============================================================
-- Contributor login history (v0.23.0)
--
-- One row per (cntrb_id, platform_id, login) triple ever observed.
-- Closes the rename-audit gap from v0.22.13's documented limitation
-- ("Intermediate login history is NOT stored").
--
--   - first_seen: when the (cntrb_id, login) pair was first written
--   - last_seen:  most recent observation of the same pair
--   - source:     why the row exists. Values:
--       'observation'     — steady-state UpsertContributorBatch /
--                           ContributorResolver.Resolve write
--       'rename_recovery' — v0.22.13 batch-upsert pkey-collision
--                           recovery branch
--       'rename_breadth'  — v0.22.12 breadth-worker 404 fallback
--       'backfill'        — v0.23.0 initial migration from
--                           contributor_identities + contributors
--
-- The UNIQUE on (cntrb_id, platform_id, login) is the natural
-- identity-key of a login observation and the ON CONFLICT target
-- for recordLoginObservation. first_seen is preserved on conflict;
-- last_seen advances.
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.contributor_login_history (
    history_id   BIGSERIAL PRIMARY KEY,
    cntrb_id     UUID NOT NULL REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_id  SMALLINT NOT NULL REFERENCES aveloxis_data.platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
    login        TEXT NOT NULL,
    first_seen   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source       TEXT NOT NULL DEFAULT 'observation',
    tool_source  TEXT NOT NULL DEFAULT 'aveloxis',
    tool_version TEXT NOT NULL DEFAULT '',
    UNIQUE (cntrb_id, platform_id, login)
);


-- ============================================================
-- Contributor aliases
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.contributors_aliases (
    cntrb_alias_id BIGSERIAL PRIMARY KEY,
    cntrb_id       UUID NOT NULL REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    canonical_email TEXT NOT NULL,
    alias_email    TEXT NOT NULL UNIQUE,
    cntrb_active   SMALLINT NOT NULL DEFAULT 1,
    cntrb_last_modified TIMESTAMPTZ DEFAULT NOW(),
    tool_source    TEXT DEFAULT 'aveloxis',
    tool_version   TEXT DEFAULT '',
    data_source    TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- jira_identities — C2: every Jira identity observed via the REST API,
-- raw and permanent. jira_name is the STABLE Server-era username (the
-- field Atlassian Cloud's API no longer exposes — the collection-window
-- risk that motivates banking these rows early); jira_user_key is the
-- internal JIRAUSERnnnn key. cntrb_id links to a contributor ONLY on an
-- unambiguous match or a deliberate mint (match_method records which:
-- 'login' | 'display' | 'minted'); ambiguous / unmatched stays NULL
-- with the raw identity preserved (SR-6 — never fabricate identity).
-- Pilot-measured ceiling (2026-08-31, 6,000 issues): 49.2% of issues
-- match by login, +17.6% by display name, 32.3% are Jira-only people.
CREATE TABLE IF NOT EXISTS aveloxis_data.jira_identities (
    jira_identity_id BIGSERIAL PRIMARY KEY,
    jira_name        TEXT NOT NULL UNIQUE,
    jira_user_key    TEXT DEFAULT '',
    display_name     TEXT DEFAULT '',
    cntrb_id         UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    match_method     TEXT NOT NULL DEFAULT '',
    first_seen       TIMESTAMPTZ DEFAULT NOW(),
    last_seen        TIMESTAMPTZ DEFAULT NOW(),
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT 'JIRA API',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);
-- Born-empty table on every fleet → plain declaration is safe (the
-- repo_lockfile_edges precedent); the cntrb_id child FK is indexed at
-- birth per the v0.22.6 lesson.
CREATE INDEX IF NOT EXISTS idx_jira_identities_cntrb_id ON aveloxis_data.jira_identities (cntrb_id);


-- ============================================================
-- Contributor affiliations (email domain -> org mapping)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.contributor_affiliations (
    ca_id          BIGSERIAL PRIMARY KEY,
    ca_domain      TEXT NOT NULL UNIQUE,
    ca_start_date  DATE DEFAULT '1970-01-01',
    ca_last_used   TIMESTAMPTZ DEFAULT NOW(),
    ca_affiliation TEXT DEFAULT '',
    ca_active      SMALLINT DEFAULT 1,
    tool_source    TEXT DEFAULT 'aveloxis',
    tool_version   TEXT DEFAULT '',
    data_source    TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Contributor repo (contributor-event-repo mapping)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.contributor_repo (
    cntrb_repo_id  BIGSERIAL PRIMARY KEY,
    cntrb_id       UUID NOT NULL REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_git       TEXT NOT NULL,
    repo_name      TEXT NOT NULL,
    gh_repo_id     BIGINT NOT NULL,
    cntrb_category TEXT DEFAULT '',
    event_id       BIGINT,
    created_at     TIMESTAMPTZ,
    tool_source    TEXT DEFAULT 'aveloxis',
    tool_version   TEXT DEFAULT '',
    data_source    TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (event_id, tool_version)
);

-- ============================================================
-- Unresolved commit emails
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.unresolved_commit_emails (
    email_unresolved_id BIGSERIAL PRIMARY KEY,
    email          TEXT NOT NULL,
    name           TEXT DEFAULT '',
    tool_source    TEXT DEFAULT 'aveloxis',
    tool_version   TEXT DEFAULT '',
    data_source    TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    -- When the deployment's one GitHub API (platform 1: github.com, or the
    -- GitHub Enterprise server github.base_url names) last answered "no
    -- account is linked to the author" for a commit of this address, with
    -- the e-mail searches finding no one or GitHub answering that the
    -- address cannot be searched (0.30.5). That one server's answer and no
    -- other's: the table has no platform or server column. NULL: never
    -- asked, or never answered so. Last, where the migrate's ADD COLUMN
    -- puts it on a database that had the table. The unique index on
    -- lower(email) is the migrate's, after its dedup.
    last_tried_at  TIMESTAMPTZ
);

-- ============================================================
-- Commits (Facade / git log data)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.commits (
    cmt_id               BIGSERIAL PRIMARY KEY,
    repo_id              BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    cmt_commit_hash      TEXT NOT NULL,
    cmt_author_name      TEXT NOT NULL DEFAULT '',
    cmt_author_raw_email TEXT NOT NULL DEFAULT '',
    cmt_author_email     TEXT NOT NULL DEFAULT '',
    cmt_author_date      TEXT NOT NULL DEFAULT '',
    cmt_author_affiliation TEXT DEFAULT '',
    cmt_committer_name   TEXT NOT NULL DEFAULT '',
    cmt_committer_raw_email TEXT NOT NULL DEFAULT '',
    cmt_committer_email  TEXT NOT NULL DEFAULT '',
    cmt_committer_date   TEXT NOT NULL DEFAULT '',
    cmt_committer_affiliation TEXT DEFAULT '',
    cmt_added            INT NOT NULL DEFAULT 0,
    cmt_removed          INT NOT NULL DEFAULT 0,
    cmt_whitespace       INT NOT NULL DEFAULT 0,
    cmt_filename         TEXT NOT NULL DEFAULT '',
    cmt_date_attempted   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    cmt_ght_committer_id INT,
    cmt_ght_committed_at TIMESTAMPTZ,
    cmt_committer_timestamp TIMESTAMPTZ,
    cmt_author_timestamp TIMESTAMPTZ,
    cmt_author_platform_username TEXT DEFAULT '',
    cmt_ght_author_id    UUID,
    tool_source          TEXT DEFAULT 'aveloxis',
    tool_version         TEXT DEFAULT '',
    data_source          TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- NOTE: The unique index idx_commits_repo_hash_file is created by the migration
-- (deduplicateCommits) AFTER cleaning up duplicate rows. It cannot be in the DDL
-- because schema.sql runs before the dedup migration, and the index creation would
-- fail if duplicates exist from previous versions.

CREATE INDEX IF NOT EXISTS idx_commits_repo_hash
    ON aveloxis_data.commits (repo_id, cmt_commit_hash);
CREATE INDEX IF NOT EXISTS idx_commits_author_email
    ON aveloxis_data.commits (cmt_author_email);
CREATE INDEX IF NOT EXISTS idx_commits_author_raw_email
    ON aveloxis_data.commits (cmt_author_raw_email);
CREATE INDEX IF NOT EXISTS idx_commits_committer_raw_email
    ON aveloxis_data.commits (cmt_committer_raw_email);
CREATE INDEX IF NOT EXISTS idx_commits_author_affiliation
    ON aveloxis_data.commits (cmt_author_affiliation);
CREATE INDEX IF NOT EXISTS idx_commits_cmt_ght_author_id
    ON aveloxis_data.commits (cmt_ght_author_id)
    WHERE cmt_ght_author_id IS NOT NULL;

-- ============================================================
-- Commit parents
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.commit_parents (
    cmt_id         BIGINT NOT NULL,
    parent_id      BIGSERIAL NOT NULL,
    tool_source    TEXT DEFAULT 'aveloxis',
    tool_version   TEXT DEFAULT '',
    data_source    TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (cmt_id, parent_id)
);

-- ============================================================
-- Commit messages
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.commit_messages (
    cmt_msg_id     BIGSERIAL PRIMARY KEY,
    repo_id        BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    cmt_msg        TEXT NOT NULL DEFAULT '',
    cmt_hash       TEXT NOT NULL DEFAULT '',
    tool_source    TEXT DEFAULT 'aveloxis',
    tool_version   TEXT DEFAULT '',
    data_source    TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, cmt_hash)
);

-- ============================================================
-- Commit comment ref
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.commit_comment_ref (
    cmt_comment_id BIGSERIAL PRIMARY KEY,
    cmt_id         BIGINT NOT NULL,
    repo_id        BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    msg_id         BIGINT NOT NULL,
    user_id        BIGINT NOT NULL,
    body           TEXT DEFAULT '',
    line           BIGINT,
    position       BIGINT,
    commit_comment_src_node_id TEXT DEFAULT '',
    cmt_comment_src_id BIGINT NOT NULL UNIQUE,
    created_at     TIMESTAMPTZ DEFAULT NOW(),
    tool_source    TEXT DEFAULT 'aveloxis',
    tool_version   TEXT DEFAULT '',
    data_source    TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Issues
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.issues (
    issue_id         BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    platform_issue_id BIGINT NOT NULL,
    issue_number     INT NOT NULL,
    node_id          TEXT DEFAULT '',
    issue_title      TEXT DEFAULT '',
    issue_body       TEXT DEFAULT '',
    issue_state      TEXT DEFAULT 'open',
    issue_url        TEXT DEFAULT '',
    html_url         TEXT DEFAULT '',
    reporter_id      UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    closed_by_id     UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    pull_request     BIGINT,
    pull_request_id  BIGINT,
    created_at       TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ,
    closed_at        TIMESTAMPTZ,
    due_on           TIMESTAMPTZ,
    comment_count    INT DEFAULT 0,
    -- v0.29.0 C3a: the REAL Jira internal id (~13M range), in its OWN
    -- column. Synthetics keep their deterministic NEGATIVE
    -- platform_issue_id forever — a real Jira id can collide with an
    -- early GitHub databaseId under UNIQUE (repo_id, platform_issue_id),
    -- and the projection-duplicate detector + shadow-diff key on the
    -- sign. Enrichment fills this without changing row identity.
    jira_issue_id    BIGINT,
    external_key     TEXT DEFAULT '',
    -- v0.29.0 round 15: the email_message_id of the LAST mail tracker
    -- action applied to a synthetic row — the deterministic
    -- tie-breaker for Pony Mail's minute-rounded sent_at (a deferred
    -- older action replaying at the same timestamp must not regress
    -- the newer one). NULL = no mail action applied yet.
    last_mail_event_id BIGINT,
    jira_api_updated_at TIMESTAMPTZ,  -- v0.29.1: the last-applied Jira-API update timestamp; the reliable API clock the freshness guard compares (immune to mail events clobbering updated_at).
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, platform_issue_id)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.issue_labels (
    issue_label_id   BIGSERIAL PRIMARY KEY,
    issue_id         BIGINT NOT NULL REFERENCES aveloxis_data.issues(issue_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_label_id BIGINT DEFAULT 0,
    node_id          TEXT DEFAULT '',
    label_text       TEXT NOT NULL DEFAULT '',
    label_description TEXT DEFAULT '',
    label_color      TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (issue_id, label_text)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.issue_assignees (
    issue_assignee_id  BIGSERIAL PRIMARY KEY,
    issue_id           BIGINT NOT NULL REFERENCES aveloxis_data.issues(issue_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id            BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    cntrb_id           UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_assignee_id BIGINT DEFAULT 0,
    platform_node_id   TEXT DEFAULT '',
    tool_source        TEXT DEFAULT 'aveloxis',
    tool_version       TEXT DEFAULT '',
    data_source        TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (issue_id, platform_assignee_id)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.issue_events (
    issue_event_id     BIGSERIAL PRIMARY KEY,
    issue_id           BIGINT NOT NULL REFERENCES aveloxis_data.issues(issue_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id            BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    cntrb_id           UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_id        SMALLINT NOT NULL REFERENCES aveloxis_data.platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
    platform_event_id  BIGINT NOT NULL,
    node_id            TEXT DEFAULT '',
    action             TEXT NOT NULL DEFAULT '',
    action_commit_hash TEXT DEFAULT '',
    created_at         TIMESTAMPTZ,
    tool_source        TEXT DEFAULT 'aveloxis',
    tool_version       TEXT DEFAULT '',
    data_source        TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, platform_event_id)
);

-- ============================================================
-- Pull Requests / Merge Requests
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.pull_requests (
    pull_request_id  BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    platform_pr_id   BIGINT NOT NULL,
    node_id          TEXT DEFAULT '',
    pr_number        INT NOT NULL,
    pr_url           TEXT DEFAULT '',
    pr_html_url      TEXT DEFAULT '',
    pr_diff_url      TEXT DEFAULT '',
    pr_title         TEXT DEFAULT '',
    pr_body          TEXT DEFAULT '',
    pr_state         TEXT DEFAULT 'open',
    pr_locked        BOOLEAN DEFAULT FALSE,
    created_at       TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ,
    closed_at        TIMESTAMPTZ,
    merged_at        TIMESTAMPTZ,
    merge_commit_sha TEXT DEFAULT '',
    author_id        UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    author_association TEXT DEFAULT '',
    meta_head_id     BIGINT,
    meta_base_id     BIGINT,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, platform_pr_id)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_labels (
    pr_label_id      BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT NOT NULL REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_label_id BIGINT DEFAULT 0,
    node_id          TEXT DEFAULT '',
    label_name       TEXT NOT NULL DEFAULT '',
    label_description TEXT DEFAULT '',
    label_color      TEXT DEFAULT '',
    is_default       BOOLEAN DEFAULT FALSE,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (pull_request_id, label_name)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_assignees (
    pr_assignee_id   BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT NOT NULL REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    cntrb_id         UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_assignee_id BIGINT DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (pull_request_id, platform_assignee_id)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_reviewers (
    pr_reviewer_id   BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT NOT NULL REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    cntrb_id         UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_reviewer_id BIGINT DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (pull_request_id, platform_reviewer_id)
);

-- An approval of a merge request, where the forge has approving as its own
-- act (GitLab). 0.29.337: GitLab's approvals were stored as reviews with a
-- platform id of 0 (an approval has none), so the reviews table's unique key
-- kept one per merge request. One row per approval; current approvals have
-- revoked_at NULL, and a later release can keep withdrawn ones as history
-- without changing a column or the key.
CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_approvals (
    pr_approval_id   BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT NOT NULL REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    cntrb_id         UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_id      SMALLINT NOT NULL REFERENCES aveloxis_data.platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
    approver_platform_user_id BIGINT NOT NULL,
    approved_at      TIMESTAMPTZ,
    revoked_at       TIMESTAMPTZ,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (pull_request_id, approver_platform_user_id, approved_at)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_reviews (
    pr_review_id     BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT NOT NULL REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    cntrb_id         UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_id      SMALLINT NOT NULL REFERENCES aveloxis_data.platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
    platform_review_id BIGINT NOT NULL,
    node_id          TEXT DEFAULT '',
    review_state     TEXT DEFAULT '',
    review_body      TEXT DEFAULT '',
    submitted_at     TIMESTAMPTZ,
    author_association TEXT DEFAULT '',
    commit_id        TEXT DEFAULT '',
    html_url         TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (pull_request_id, platform_review_id)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_meta (
    pr_meta_id       BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT NOT NULL REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    cntrb_id         UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    head_or_base     TEXT NOT NULL,
    meta_label       TEXT DEFAULT '',
    meta_ref         TEXT DEFAULT '',
    meta_sha         TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (pull_request_id, head_or_base)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_commits (
    pr_commit_id     BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT NOT NULL REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    author_cntrb_id  UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    pr_cmt_sha       TEXT NOT NULL,
    pr_cmt_node_id   TEXT DEFAULT '',
    pr_cmt_message   TEXT DEFAULT '',
    pr_cmt_author_email TEXT DEFAULT '',
    pr_cmt_timestamp TIMESTAMPTZ,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (pull_request_id, pr_cmt_sha)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_files (
    pr_file_id       BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT NOT NULL REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    pr_file_path     TEXT NOT NULL DEFAULT '',
    pr_file_additions INT DEFAULT 0,
    pr_file_deletions INT DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (pull_request_id, pr_file_path)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_events (
    pr_event_id      BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT NOT NULL REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    cntrb_id         UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_id      SMALLINT NOT NULL REFERENCES aveloxis_data.platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
    platform_event_id BIGINT NOT NULL,
    node_id          TEXT DEFAULT '',
    action           TEXT NOT NULL DEFAULT '',
    action_commit_hash TEXT DEFAULT '',
    created_at       TIMESTAMPTZ,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, platform_event_id)
);

-- ============================================================
-- Pull request repo (fork repos referenced in PRs)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_repo (
    pr_repo_id       BIGSERIAL PRIMARY KEY,
    pr_repo_meta_id  BIGINT,
    pr_repo_head_or_base TEXT DEFAULT '',
    pr_src_repo_id   BIGINT,
    pr_src_node_id   TEXT DEFAULT '',
    pr_repo_name     TEXT DEFAULT '',
    pr_repo_full_name TEXT DEFAULT '',
    pr_repo_private_bool BOOLEAN DEFAULT FALSE,
    pr_cntrb_id      UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (pr_repo_meta_id, pr_repo_head_or_base)
);

-- ============================================================
-- Pull request review message ref (inline review comments)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_review_message_ref (
    pr_review_msg_ref_id BIGSERIAL PRIMARY KEY,
    pr_review_id     BIGINT NOT NULL REFERENCES aveloxis_data.pull_request_reviews(pr_review_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    msg_id           BIGINT NOT NULL,
    pr_review_msg_url TEXT DEFAULT '',
    pr_review_src_id BIGINT,
    pr_review_msg_src_id BIGINT,
    pr_review_msg_node_id TEXT DEFAULT '',
    pr_review_msg_diff_hunk TEXT DEFAULT '',
    pr_review_msg_path TEXT DEFAULT '',
    pr_review_msg_position BIGINT,
    pr_review_msg_original_position BIGINT,
    pr_review_msg_commit_id TEXT DEFAULT '',
    pr_review_msg_original_commit_id TEXT DEFAULT '',
    pr_review_msg_updated_at TIMESTAMPTZ,
    pr_review_msg_html_url TEXT DEFAULT '',
    pr_url           TEXT DEFAULT '',
    pr_review_msg_author_association TEXT DEFAULT '',
    pr_review_msg_start_line BIGINT,
    pr_review_msg_original_start_line BIGINT,
    pr_review_msg_start_side TEXT DEFAULT '',
    pr_review_msg_line BIGINT,
    pr_review_msg_original_line BIGINT,
    pr_review_msg_side TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Pull request teams
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_teams (
    pr_team_id       BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    pr_src_team_id   BIGINT,
    pr_src_team_node TEXT DEFAULT '',
    pr_src_team_url  TEXT DEFAULT '',
    pr_team_name     TEXT DEFAULT '',
    pr_team_slug     TEXT DEFAULT '',
    pr_team_description TEXT DEFAULT '',
    pr_team_privacy  TEXT DEFAULT '',
    pr_team_permission TEXT DEFAULT '',
    pr_team_src_members_url TEXT DEFAULT '',
    pr_team_src_repositories_url TEXT DEFAULT '',
    pr_team_parent_id BIGINT,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Pull request analysis (ML merge prediction)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_analysis (
    pull_request_analysis_id BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    merge_probability NUMERIC(256,250),
    mechanism        TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Messages (shared by issues and PRs)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.messages (
    msg_id           BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    rgls_id          BIGINT,
    platform_msg_id  BIGINT NOT NULL,
    platform_id      SMALLINT NOT NULL REFERENCES aveloxis_data.platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
    -- v0.27.38: entity-kind discriminator (see internal/db/message_kinds.go).
    -- GitHub's IssueComment / PullRequestReviewComment / PullRequestReview
    -- ids are three independent sequences; without the kind in the key,
    -- collisions silently overwrote text cross-kind (198,237 rows on
    -- production). 0=legacy-unclassified 1=conversation 2=inline review
    -- 3=review body 4=email projection.
    msg_kind         SMALLINT NOT NULL DEFAULT 0,
    node_id          TEXT DEFAULT '',
    msg_text         TEXT DEFAULT '',
    -- v0.29.0 Part B: the quote-stripped body (email rows only — GitHub/
    -- GitLab comments measured 2% quoted and stay NULL) + the pattern-
    -- library version that produced it. msg_text_clean deliberately has
    -- NO DEFAULT: NULL means "no clean variant, read the raw text", and
    -- an empty-string DEFAULT would empty every forge row through the
    -- COALESCE(msg_text_clean, msg_text) read path.
    msg_text_clean   TEXT,
    msg_text_clean_rule TEXT DEFAULT '',
    -- v0.29.0 round 14: the provider-side edit timestamp for message
    -- kinds whose upstream serves one (Jira comment `updated`).
    -- Nullable, NO default: NULL = "no provider edit time known"
    -- (forge/mail rows) and the Jira comment upsert's freshness guard
    -- treats a NULL stored value as always-upgradable.
    msg_updated      TIMESTAMPTZ,
    msg_timestamp    TIMESTAMPTZ,
    msg_sender_email TEXT DEFAULT '',
    msg_header       TEXT DEFAULT '',
    cntrb_id         UUID REFERENCES aveloxis_data.contributors(cntrb_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (platform_msg_id, platform_id, msg_kind)
);

-- ============================================================
-- Mailing-list messages (v0.25.7). email_message is a first-class
-- entity (peer to issues / pull_requests / pull_request_reviews); the
-- body lives in aveloxis_data.messages, linked by email_message_ref.
-- platform_id = 6 (Mailing List); data_source = the specific list
-- address (e.g. dev@kafka.apache.org).
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.email_message (
    email_message_id  BIGSERIAL PRIMARY KEY,
    repo_id           BIGINT REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    repo_group_id     BIGINT REFERENCES aveloxis_data.repo_groups(repo_group_id) DEFERRABLE INITIALLY DEFERRED,
    rgls_id           BIGINT REFERENCES aveloxis_data.repo_groups_list_serve(rgls_id) DEFERRABLE INITIALLY DEFERRED,
    platform_id       SMALLINT NOT NULL REFERENCES aveloxis_data.platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
    ml_system         TEXT NOT NULL DEFAULT '',
    message_id_header TEXT NOT NULL,
    list_address      TEXT NOT NULL DEFAULT '',
    list_id_header    TEXT DEFAULT '',
    subject           TEXT DEFAULT '',
    sender_email      TEXT DEFAULT '',
    sent_at           TIMESTAMPTZ,
    in_reply_to       TEXT DEFAULT '',
    references_chain  TEXT DEFAULT '',
    thread_root_id    TEXT DEFAULT '',
    has_patch         BOOLEAN DEFAULT FALSE,
    msg_class         TEXT NOT NULL DEFAULT '',
    classification_source TEXT DEFAULT '',
    is_mirror         BOOLEAN DEFAULT FALSE,
    mirrors_url       TEXT DEFAULT '',
    signaled_repo_url TEXT DEFAULT '',
    signaled_repo_id  BIGINT REFERENCES aveloxis_data.repos(repo_id) ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED,
    linked_issue_id        BIGINT REFERENCES aveloxis_data.issues(issue_id) DEFERRABLE INITIALLY DEFERRED,
    linked_pull_request_id BIGINT REFERENCES aveloxis_data.pull_requests(pull_request_id) DEFERRABLE INITIALLY DEFERRED,
    linked_pr_review_id    BIGINT REFERENCES aveloxis_data.pull_request_reviews(pr_review_id) DEFERRABLE INITIALLY DEFERRED,
    linked_external_key    TEXT DEFAULT '',
    linked_commit_hash     TEXT DEFAULT '',
    -- Phase 3 (summary/12 §10a): what this email was projected onto, so
    -- "what did this become" is queryable without joins: issue|pr|review|mailing_list_only.
    projected_kind         TEXT DEFAULT '',
    -- v0.29.0 C3a: collection-time link to the NATIVE message row that
    -- supersedes this notification (a Jira API comment collected
    -- directly). NULL = no native copy known — the notification is the
    -- sole record and still counts. Read-time precedence
    -- (native > notification) keys off this stamp, never off fuzzy
    -- matching at query time (the v0.28.20 mirror-link pattern).
    linked_msg_id          BIGINT REFERENCES aveloxis_data.messages(msg_id) DEFERRABLE INITIALLY DEFERRED,
    tool_source       TEXT DEFAULT 'Aveloxis Mailing List Collector',
    tool_version      TEXT DEFAULT '',
    data_source       TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (message_id_header)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.email_message_ref (
    email_msg_ref_id  BIGSERIAL PRIMARY KEY,
    email_message_id  BIGINT NOT NULL REFERENCES aveloxis_data.email_message(email_message_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    msg_id            BIGINT NOT NULL REFERENCES aveloxis_data.messages(msg_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_group_id     BIGINT REFERENCES aveloxis_data.repo_groups(repo_group_id) DEFERRABLE INITIALLY DEFERRED,
    tool_source       TEXT DEFAULT 'Aveloxis Mailing List Collector',
    tool_version      TEXT DEFAULT '',
    data_source       TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (email_message_id, msg_id)
);


CREATE TABLE IF NOT EXISTS aveloxis_data.issue_message_ref (
    issue_msg_ref_id BIGSERIAL PRIMARY KEY,
    issue_id         BIGINT NOT NULL REFERENCES aveloxis_data.issues(issue_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    msg_id           BIGINT NOT NULL REFERENCES aveloxis_data.messages(msg_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_src_id  BIGINT DEFAULT 0,
    platform_node_id TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (issue_id, msg_id)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.pull_request_message_ref (
    pr_msg_ref_id    BIGSERIAL PRIMARY KEY,
    pull_request_id  BIGINT NOT NULL REFERENCES aveloxis_data.pull_requests(pull_request_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    msg_id           BIGINT NOT NULL REFERENCES aveloxis_data.messages(msg_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_src_id  BIGINT DEFAULT 0,
    platform_node_id TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (pull_request_id, msg_id)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.review_comments (
    review_comment_id BIGSERIAL PRIMARY KEY,
    pr_review_id     BIGINT REFERENCES aveloxis_data.pull_request_reviews(pr_review_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    msg_id           BIGINT NOT NULL REFERENCES aveloxis_data.messages(msg_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_src_id  BIGINT DEFAULT 0,
    node_id          TEXT DEFAULT '',
    diff_hunk        TEXT DEFAULT '',
    file_path        TEXT DEFAULT '',
    position         INT,
    original_position INT,
    commit_id        TEXT DEFAULT '',
    original_commit_id TEXT DEFAULT '',
    line             INT,
    original_line    INT,
    side             TEXT DEFAULT '',
    start_line       INT,
    original_start_line INT,
    start_side       TEXT DEFAULT '',
    author_association TEXT DEFAULT '',
    html_url         TEXT DEFAULT '',
    updated_at       TIMESTAMPTZ,
    UNIQUE (repo_id, platform_src_id)
);

-- ============================================================
-- Message analysis & sentiment
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.message_analysis (
    msg_analysis_id  BIGSERIAL PRIMARY KEY,
    msg_id           BIGINT,
    worker_run_id    BIGINT,
    sentiment_score  FLOAT,
    reconstruction_error FLOAT,
    novelty_flag     BOOLEAN,
    feedback_flag    BOOLEAN,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.message_analysis_summary (
    msg_summary_id   BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    worker_run_id    BIGINT,
    positive_ratio   FLOAT,
    negative_ratio   FLOAT,
    novel_count      BIGINT,
    period           TIMESTAMPTZ,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.message_sentiment (
    msg_analysis_id  BIGSERIAL PRIMARY KEY,
    msg_id           BIGINT,
    worker_run_id    BIGINT,
    sentiment_score  FLOAT,
    reconstruction_error FLOAT,
    novelty_flag     BOOLEAN,
    feedback_flag    BOOLEAN,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.message_sentiment_summary (
    msg_summary_id   BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    worker_run_id    BIGINT,
    positive_ratio   FLOAT,
    negative_ratio   FLOAT,
    novel_count      BIGINT,
    period           TIMESTAMPTZ,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Discourse insights
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.discourse_insights (
    msg_discourse_id BIGSERIAL PRIMARY KEY,
    msg_id           BIGINT,
    discourse_act    TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Releases
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.releases (
    release_id       TEXT NOT NULL,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    release_name     TEXT DEFAULT '',
    release_description TEXT DEFAULT '',
    release_author   TEXT DEFAULT '',
    release_tag_name TEXT DEFAULT '',
    release_url      TEXT DEFAULT '',
    created_at       TIMESTAMPTZ,
    published_at     TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ,
    is_draft         BOOLEAN DEFAULT FALSE,
    is_prerelease    BOOLEAN DEFAULT FALSE,
    tag_only         BOOLEAN DEFAULT FALSE,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (repo_id, release_id)
);

-- ============================================================
-- Repo info snapshots
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_info (
    repo_info_id     BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    last_updated     TIMESTAMPTZ,
    issues_enabled   TEXT DEFAULT 'true',
    prs_enabled      TEXT DEFAULT 'true',
    wiki_enabled     TEXT DEFAULT 'false',
    pages_enabled    TEXT DEFAULT 'false',
    fork_count       INT DEFAULT 0,
    star_count       INT DEFAULT 0,
    watcher_count    INT DEFAULT 0,
    open_issues      INT DEFAULT 0,
    committer_count  INT DEFAULT 0,
    commit_count     BIGINT DEFAULT 0,
    issues_count     BIGINT DEFAULT 0,
    issues_closed    BIGINT DEFAULT 0,
    pr_count         BIGINT DEFAULT 0,
    prs_open         BIGINT DEFAULT 0,
    prs_closed       BIGINT DEFAULT 0,
    prs_merged       BIGINT DEFAULT 0,
    default_branch   TEXT DEFAULT '',
    license          TEXT DEFAULT '',
    issue_contributors_count TEXT DEFAULT '',
    changelog_file   TEXT DEFAULT '',
    contributing_file TEXT DEFAULT '',
    license_file     TEXT DEFAULT '',
    code_of_conduct_file TEXT DEFAULT '',
    security_issue_file TEXT DEFAULT '',
    security_audit_file TEXT DEFAULT '',
    status           TEXT DEFAULT '',
    keywords         TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Repo info history (all previous snapshots, rotated on each collection)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_info_history (
    LIKE aveloxis_data.repo_info INCLUDING ALL
);

-- ============================================================
-- Repo clones data
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_clones (
    repo_clone_id    BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    clone_timestamp  TIMESTAMPTZ NOT NULL,
    total_clones     INT DEFAULT 0,
    unique_clones    INT DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, clone_timestamp)
);

-- ============================================================
-- Repo traffic (GitHub traffic API, read next to repo_clones)
-- ============================================================
-- GitHub keeps traffic for 14 days only; these tables keep its history
-- (aveloxis/aveloxis#234). No total is stored for a window, a week or any
-- other period: a period's views or clones are the sum of its daily rows
-- (repo_views, repo_clones). Distinct visitors and cloners cannot be summed,
-- so the windows and weeks keep the distinct counts GitHub computes for
-- them. Every bucket GitHub returns is stored, zeros included, so a stored
-- day was observed and a missing day was not read. Each writer upserts on
-- the table's UNIQUE key: the latest read of a day, window or week wins.
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_views (
    repo_view_id     BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    view_timestamp   TIMESTAMPTZ NOT NULL,
    total_views      INT DEFAULT 0,
    unique_views     INT DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, view_timestamp)
);

-- The top paths and referrers GitHub reports for its 14-day period, as a
-- snapshot keyed by the UTC collection date: a later read on the same date
-- replaces that date's rows, other dates are kept.
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_traffic_paths (
    repo_traffic_path_id BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    snapshot_date    DATE NOT NULL,
    path             TEXT NOT NULL,
    title            TEXT DEFAULT '',
    total_views      INT DEFAULT 0,
    unique_views     INT DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, snapshot_date, path)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_traffic_referrers (
    repo_traffic_referrer_id BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    snapshot_date    DATE NOT NULL,
    referrer         TEXT NOT NULL,
    total_views      INT DEFAULT 0,
    unique_views     INT DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, snapshot_date, referrer)
);

-- Distinct visitors (views) or cloners (clones) over one 14-day window,
-- from its first to its last daily bucket, both included. One row per
-- successful read and kind, even when uniques is 0.
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_traffic_windows (
    repo_traffic_window_id BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    traffic_kind     TEXT NOT NULL CHECK (traffic_kind IN ('views', 'clones')),
    window_start     DATE NOT NULL,
    window_end       DATE NOT NULL,
    uniques          INT DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, traffic_kind, window_start, window_end)
);

-- Distinct visitors or cloners of complete Monday-to-Sunday weeks inside
-- a read's window, keyed by the Monday.
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_traffic_weeks (
    repo_traffic_week_id BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    traffic_kind     TEXT NOT NULL CHECK (traffic_kind IN ('views', 'clones')),
    week_start       DATE NOT NULL,
    uniques          INT DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, traffic_kind, week_start)
);

-- ============================================================
-- Repo badging (DEI / CII badging)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_badging (
    badge_collection_id BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    created_at       TIMESTAMPTZ DEFAULT NOW(),
    data             JSONB,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- DEI badging (was misspelled as "akl;fjlk;a" in Augur)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.dei_badging (
    id               SERIAL NOT NULL,
    badging_id       INT NOT NULL,
    level            TEXT NOT NULL DEFAULT '',
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY (id, repo_id)
);

-- ============================================================
-- Repo insights
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_insights (
    ri_id            BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    ri_metric        TEXT DEFAULT '',
    ri_value         TEXT DEFAULT '',
    ri_date          TIMESTAMPTZ,
    ri_fresh         BOOLEAN,
    ri_score         NUMERIC,
    ri_field         TEXT DEFAULT '',
    ri_detection_method TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_insights_records (
    ri_id            BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    ri_metric        TEXT DEFAULT '',
    ri_field         TEXT DEFAULT '',
    ri_value         TEXT DEFAULT '',
    ri_date          TIMESTAMPTZ,
    ri_score         FLOAT,
    ri_detection_method TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_group_insights (
    rgi_id           BIGSERIAL PRIMARY KEY,
    repo_group_id    BIGINT REFERENCES aveloxis_data.repo_groups(repo_group_id) DEFERRABLE INITIALLY DEFERRED,
    rgi_metric       TEXT DEFAULT '',
    rgi_value        TEXT DEFAULT '',
    cms_id           BIGINT,
    rgi_fresh        BOOLEAN,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Repo dependencies & SBOM
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_dependencies (
    repo_dependencies_id BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    dep_name         TEXT DEFAULT '',
    dep_count        INT DEFAULT 0,
    dep_language     TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_deps_libyear (
    repo_deps_libyear_id BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    name             TEXT DEFAULT '',
    requirement      TEXT DEFAULT '',
    type             TEXT DEFAULT '',
    package_manager  TEXT DEFAULT '',
    current_version  TEXT DEFAULT '',
    latest_version   TEXT DEFAULT '',
    current_release_date TEXT DEFAULT '',
    latest_release_date TEXT DEFAULT '',
    libyear          FLOAT,
    license          TEXT DEFAULT '',
    purl             TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    -- v0.29.160: the manifest that declared the dependency, relative to the
    -- clone's root. '' on a row written before that release. Last, because
    -- an existing fleet gains it by ALTER (migrate.go), which appends.
    manifest_path    TEXT DEFAULT '',
    -- v0.29.162: why the row has a libyear or lacks one: resolved,
    -- no_version, no_release_date, not_on_registry, cannot_be_asked,
    -- lookup_failed, no_timeline or (0.30.4) built_in_repository. NULL on
    -- a row written before that release, which a reader shows as "not
    -- recorded".
    libyear_status   TEXT,
    -- v0.29.172: the package key (pkgid.Key of package_manager and name:
    -- the folded ecosystem, '|', the folded name), written on insert. Its
    -- lookup index is the migrate's (SR-2). NULL on a row written before
    -- that release until the fill reaches it, and on a row that cannot be
    -- keyed.
    package_key      TEXT,
    -- v0.29.177: where current_version came from when it is not the
    -- declaration's own. 'locked': the nearest lockfile in the manifest's
    -- ancestry resolves the dependency to exactly this version.
    -- 'locked-several': it resolves to several, and current_version is
    -- still the declared one. NULL: the declaration's version.
    version_source   TEXT,
    -- v0.29.181: why a Maven dependency has no version when its pom gives
    -- it none and a parent pom or BOM that might manage it could not be
    -- obtained: inherited_not_found, inherited_lookup_failed or
    -- inherited_repository_refused; 0.29.215 adds profile_managed,
    -- platforms_disagree and value_not_read; 0.29.286 adds
    -- profile_not_determined; 0.29.294 adds not_a_project (docs/schema.md).
    -- NULL otherwise.
    version_reason   TEXT,
    -- v0.29.185: the package repository hosts whose fetched poms this
    -- version was worked out through (a parent from one, a BOM from
    -- another). NULL when it came from the repository's own files.
    version_hosts    TEXT[]
);

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_deps_libyear_history (
    LIKE aveloxis_data.repo_deps_libyear INCLUDING ALL
);

-- repo_declared_repositories (v0.29.184; summary/70, 4.5): the package
-- repositories a repository's own build files name (a pom's <repositories>
-- and <pluginRepositories>), replaced whole at each analysis. One row per
-- manifest, address and use. repository_url has no trailing slash and NEVER
-- credentials (an address that carried them is recorded without them, with
-- the reason); for an address that could not be read it is the text as
-- written. not_fetched_reason is why the repository is never asked: not an
-- https address, credentials in the address, unreadable, or a plugin
-- repository. NULL: it may be asked (collection.declared_repository_fetch).
-- Born empty on every fleet, so its key and index are declared here.
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_declared_repositories (
    declared_repository_id BIGSERIAL PRIMARY KEY,
    repo_id            BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id)
                         ON UPDATE CASCADE ON DELETE CASCADE
                         DEFERRABLE INITIALLY DEFERRED,
    manifest_path      TEXT NOT NULL,
    repository_url     TEXT NOT NULL,
    host               TEXT NOT NULL DEFAULT '',
    used_for           TEXT NOT NULL,
    not_fetched_reason TEXT,
    data_collection_date TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (repo_id, manifest_path, repository_url, used_for)
);
CREATE INDEX IF NOT EXISTS idx_repo_declared_repositories_host
    ON aveloxis_data.repo_declared_repositories (host);

-- maven_pom_results (v0.29.182; summary/70, 4.5): what a Maven repository
-- said about one pom, kept so that a parent or BOM is fetched once and so
-- that a repository's bad hour does not change a dependency's version. One
-- row per (serving repository, group, artifact, version). found with an
-- extract (coordinates, parent, properties, dependencyManagement: not the
-- document) for a pom that was obtained, and no expiry for a configured
-- repository, since a released pom does not change; found FALSE with an
-- expiry for a repository's "I have none", since the artifact may be
-- published later. A lookup that got no answer is never stored. Not
-- per-repository data: one row serves every repository analysed. Born empty
-- on every fleet, so its key is declared here (SR-1 does not apply) and is
-- the ON CONFLICT arbiter of the one writer.
CREATE TABLE IF NOT EXISTS aveloxis_data.maven_pom_results (
    repository_url TEXT NOT NULL,
    group_id       TEXT NOT NULL,
    artifact_id    TEXT NOT NULL,
    version        TEXT NOT NULL,
    found          BOOLEAN NOT NULL,
    extract        JSONB,
    fetched_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at     TIMESTAMPTZ,
    PRIMARY KEY (repository_url, group_id, artifact_id, version)
);

-- v0.29.164 (summary/70, 4.2): a declared dependency that was given no
-- inventory row, and why. Snapshot-replaced per analysis, in the transaction
-- that replaces repo_deps_libyear; a failed manifest's notes are carried
-- with its rows. kind: name_rejected (the name fails its ecosystem's grammar,
-- cannot be stored unchanged, or is too long), non_registry (a path,
-- workspace, git or URL source), no_namespace (no group where the purl type
-- requires one). Born empty on every fleet; the index is declared here for
-- that reason.
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_inventory_notes (
    note_id          BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id)
                       ON UPDATE CASCADE ON DELETE CASCADE
                       DEFERRABLE INITIALLY DEFERRED,
    kind             TEXT NOT NULL,
    package_manager  TEXT NOT NULL DEFAULT '',
    -- The declared name, sanitized and cut to the name bound.
    name             TEXT NOT NULL DEFAULT '',
    -- The package key of the stored name (ecosystem|name, folded).
    package_key      TEXT NOT NULL DEFAULT '',
    -- The purl of the declared dependency, when one can be built and stored
    -- unchanged; '' otherwise and always for non_registry.
    purl             TEXT NOT NULL DEFAULT '',
    manifest_path    TEXT NOT NULL DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis-analysis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT 'manifest',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_repo_inventory_notes_repo
    ON aveloxis_data.repo_inventory_notes (repo_id);

-- v0.29.159 (summary/70, 4.7): what Aveloxis knows about how completely it
-- has read one repository's dependencies. One row per repository, and two
-- halves with separate writers.
--
-- The ANALYSIS half is written inside the transaction that replaces the
-- dependency inventory (ReplaceRepoLibyear), so it describes exactly the
-- inventory stored beside it: analysed_at is not NULL exactly when a whole
-- inventory has been written by 0.29.159 or later. A repository with no row,
-- or with analysed_at NULL, has not been analysed since that release, and its
-- stored rows are taken as its inventory, as before.
--
-- The ATTEMPT columns are outside the half and written by their own
-- statement (RecordInventoryAttempt): the last analysis that did NOT replace
-- the inventory, and why. last_attempt_at later than analysed_at reads
-- "the inventory is older than the last attempt to refresh it".
--
-- The table is born empty on every fleet; there is no seed and no backfill.
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_dependency_coverage (
    repo_id                  BIGINT PRIMARY KEY REFERENCES aveloxis_data.repos(repo_id)
                               ON UPDATE CASCADE ON DELETE CASCADE
                               DEFERRABLE INITIALLY DEFERRED,
    -- The analysis half.
    analysed_at              TIMESTAMPTZ,
    -- Manifest files a roster kind claimed, and how many of them were read
    -- and parsed. The difference is manifests_failed.
    manifests_found          INTEGER,
    manifests_parsed         INTEGER,
    -- [{"path": ..., "kind": ..., "reason": "read" | "parse"}], paths
    -- relative to the clone's root. '[]' when none failed.
    manifests_failed         JSONB,
    -- v0.29.176: the lockfiles that exist and could not be read or parsed
    -- at the last lockfile phase, as manifests_failed: path, kind, reason,
    -- and how many of each one's previous rows were kept. NULL when none.
    lockfiles_failed         JSONB,
    -- v0.29.183: the Maven trees that hold dependencyManagement entries and
    -- were not read whole at the last analysis ({root, reason}); their
    -- managed entries are still inventoried. NULL when every such tree was.
    maven_trees_not_whole    JSONB,
    -- v0.29.185: the Maven trees whose parent and BOM chains used fetched
    -- poms, with the repository hosts they came from ({root, hosts}). A
    -- tree can depend on a host with no dependency row saying so.
    maven_tree_hosts         JSONB,
    -- Dependencies the manifests declared, and how many of those were given
    -- no inventory row, by reason: {"non_registry": n, "name_rejected": n,
    -- "lookup_failed": n}. '{}' when every one has a row.
    dependencies_declared    INTEGER,
    dependencies_without_row JSONB,
    -- The attempt columns.
    last_attempt_at          TIMESTAMPTZ,
    last_attempt_result      TEXT,
    -- v0.29.214: the lockfiles (RecordLockfileReading, their one writer).
    -- lockfiles_read_at is when they were last read to the end; NULL when
    -- they never were, or the last reading found none. lockfiles_unread_reason
    -- is why the last reading did not finish, NULL when it did.
    lockfiles_read_at        TIMESTAMPTZ,
    lockfiles_unread_reason  TEXT,
    -- v0.29.161: the SCAN half, written by the vulnerability scan in one
    -- statement of its own (RecordScanCoverage). last_scan_attempt_at is the
    -- time of the last scan ATTEMPT, whatever came of it; it is not
    -- repos.vuln_scan_last_run, which stays the last COMPLETED scan.
    last_scan_attempt_at     TIMESTAMPTZ,
    -- sent | nothing_to_send | unsendable | unanswered | inventory_incomplete | failed
    scan_outcome             TEXT,
    -- TRUE when the outcome is 'sent' and something was held back or the
    -- closing statement failed.
    scan_partial             BOOLEAN,
    -- Targets sent to OSV, and targets the wire gate dropped. NULL when the
    -- scan failed before its targets were built.
    scan_targets_sent        INTEGER,
    scan_targets_dropped     INTEGER,
    -- v0.29.168: sent targets OSV refused to answer, and open findings the
    -- scan neither reported nor closed because an answer for their package
    -- was not complete. NULL when the scan stopped before its answers.
    scan_targets_rejected    INTEGER,
    scan_closures_held       INTEGER,
    -- v0.29.169: sent targets whose answer was longer than the page cap.
    scan_targets_truncated   INTEGER,
    -- TRUE when the scan found no stored inventory rows, no lockfile rows
    -- and no analysis half: nothing has ever said what the repository
    -- depends on. NULL when the scan's target reads did not complete.
    dependencies_unknown     BOOLEAN,
    -- When the repository was first scanned, written once and only for a
    -- repository that had no scan stamp and no finding before that scan
    -- began. NULL for good on every repository scanned before 0.29.161.
    first_scan_at            TIMESTAMPTZ,
    tool_source              TEXT DEFAULT 'aveloxis-analysis',
    tool_version             TEXT DEFAULT '',
    data_source              TEXT DEFAULT 'analysis',
    data_collection_date     TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_deps_scorecard (
    repo_deps_scorecard_id BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    name             TEXT DEFAULT '',
    score            TEXT DEFAULT '',
    scorecard_check_details JSONB,
    -- v0.27.5: which execution mode produced this row. 'remote'
    -- (--repo, ~18 checks) and 'local' (--local, ~11 checks) overall
    -- scores are NOT comparable — different check sets. the empty string = pre-v0.27.5
    -- scan (mode unrecorded; historically local-preferred).
    scorecard_mode   TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Repo deps scorecard history (all previous runs, rotated on each collection)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_deps_scorecard_history (
    LIKE aveloxis_data.repo_deps_scorecard INCLUDING ALL
);

-- ============================================================
-- Vulnerability scan results (from OSV.dev and GitHub Advisory Database)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_deps_vulnerabilities (
    vuln_id_seq      BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    vuln_id          TEXT NOT NULL,
    cve_id           TEXT DEFAULT '',
    package_name     TEXT NOT NULL,
    package_purl     TEXT DEFAULT '',
    ecosystem        TEXT DEFAULT '',
    severity         TEXT DEFAULT '',
    cvss_score       FLOAT DEFAULT 0,
    cvss_vector      TEXT DEFAULT '',
    summary          TEXT DEFAULT '',
    details          TEXT DEFAULT '',
    fixed_version    TEXT DEFAULT '',
    introduced_version TEXT DEFAULT '',
    source           TEXT DEFAULT '',
    aliases          TEXT[] DEFAULT '{}',
    vuln_references  JSONB DEFAULT '[]',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    -- v0.27.4 lifecycle: rows are never deleted; a complete scan that no
    -- longer reports a (vuln_id, purl) pair stamps resolved_at, keeping
    -- the historical record. NULL resolved_at = currently affected.
    first_detected_at TIMESTAMPTZ DEFAULT NOW(),
    last_seen_at      TIMESTAMPTZ DEFAULT NOW(),
    resolved_at       TIMESTAMPTZ,
    -- v0.29.165: why the finding closed, when the closure is NOT a fix:
    -- superseded, version_determined, version_lost, version_changed,
    -- never_applied, unsendable, and from 0.30.4 excluded_as_own or
    -- no_longer_own (the Go list is vulnclass.ClosedReasons). NULL on an
    -- open finding, on a closure with no reason (most often the dependency
    -- is gone or was moved past the advisory), and on every row that closed
    -- for a cause before the release that gave the cause its reason.
    closed_reason     TEXT,
    -- v0.29.166: when the finding entered exposure in this repository
    -- (its class became exposure: by insert, by reopening, or by a change
    -- in place). The digest's window reads it. NULL on a finding that has
    -- never been exposure, and on every row written before that release.
    entered_exposure_at TIMESTAMPTZ,
    -- v0.29.171, the decision guards: the asked-at time of the OSV answer
    -- that last decided this finding (wrote it, or closed it by omitting
    -- it), and the target-set read time of the scan that last wrote or
    -- closed it. A write or a close acts only if its own times are not
    -- older. NULL on a row not yet decided under the rule: anything acts.
    decided_asked_at    TIMESTAMPTZ,
    decided_targets_at  TIMESTAMPTZ,
    -- 0.29.244: the package key of the finding's package (pkgid), from its
    -- purl, or from its ecosystem and name when it has no readable purl.
    -- It is how a changed advisory finds the repositories that hold a
    -- package. NULL: not keyable, or written before the column and not yet
    -- reached by the fill.
    package_key         TEXT,
    -- 0.29.256: the version the scan matched, read out of the purl by the
    -- same function as the key (pkgid.KeyOfPurl). '' when the purl has no
    -- version or cannot be read. NULL: written before the column and not
    -- yet reached by the fill; a reader then takes it from the purl.
    scanned_version     TEXT,
    -- v0.27.11 version-resolution accuracy: the raw requirement string
    -- from the manifest ("apache-airflow>=3.0.0") and how the scanned
    -- version was chosen: 'locked' (a lockfile resolved it, or go.mod
    -- exact-by-construction), 'exact' (==X or bare version),
    -- 'bounded-range' (~=, ^, ~, or a compound with an upper bound —
    -- floor scanned), 'range-floor' (lower bound only — floor scanned),
    -- 'unpinned' (no version). the empty string = pre-v0.27.11 row; heals on the
    -- repo's next scan. Always refreshed on upsert (NOT prefer-nonempty:
    -- the classification must track the current manifest).
    declared_requirement TEXT DEFAULT '',
    version_resolution   TEXT DEFAULT '',
    -- v0.27.21 C1: 'direct' | 'transitive' (the empty string = pre-C1 row) +
    -- 'dev'/'runtime'/'' scope from the lockfile.
    dependency_kind  TEXT NOT NULL DEFAULT '',
    dependency_scope TEXT NOT NULL DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, vuln_id, package_purl)
);

CREATE INDEX IF NOT EXISTS idx_repo_deps_vulns_repo_id
    ON aveloxis_data.repo_deps_vulnerabilities (repo_id);
-- v0.27.4: the home tab's 90-day activity counts as tight per-repo index
-- range probes (86,909-repo admin group sets) rode idx_issues_repo_created
-- / idx_pull_requests_repo_created (repo_id, created_at). v0.29.77: those
-- are superseded by idx_issues_repo_created_reporter and
-- idx_pull_requests_repo_created_author — the same keys INCLUDE the author
-- column, so the top-contributors issue and PR arms are index-only (production
-- 2026-10-07, repo 94609: 505K PR rows read one heap page each, 58K issue
-- rows likewise). Both are MIGRATION-ONLY (SR-2: this base DDL runs
-- before the CONCURRENTLY steps, so a plain form here would block-build
-- them on every upgraded fleet; a fresh install gets the CONCURRENTLY
-- build from migrate.go, an instant on an empty table). The v0.27.4 names
-- are dropped by migrate and never reused (SR-4).

-- v0.27.96/v0.27.98 perf-wave indexes (summary/21 F1/F5) are DELIBERATELY
-- NOT declared here. RunMigrations executes this base DDL BEFORE the
-- CONCURRENTLY helper, so a plain declaration would block-build on a live
-- fleet's 34 GB pull_requests table during the introducing release's first
-- migrate (PR #181 finding). ensurePerfWaveIndexes (perf_indexes.go) owns
-- their creation for fresh installs AND live fleets. RULE: newly-introduced
-- indexes on fleet-scale tables are migration-only until the fleet has them.

CREATE INDEX IF NOT EXISTS idx_repo_deps_vulns_cve_id
    ON aveloxis_data.repo_deps_vulnerabilities (cve_id)
    WHERE cve_id != '';

-- The advisory store (0.29.237; the second part of the vulnerability
-- program). An advisory is an entity of its own: one row per identifier,
-- whatever number of repositories hold a finding for it. Until this release
-- its text, severity and aliases existed only as copies on every finding.
--
-- fill_state says where the row's content came from: 'seeded' (from the
-- finding copies, by the migrate), 'stub' (the identifier alone: the detail
-- could not be fetched), 'full' (a fetched record) or 'upstream_gone' (the
-- source answered not-found on separate days; gone_from_state is the state
-- it was entered from and returns to). A full record always replaces a
-- seeded or stub row; a stub never replaces anything; full over full
-- applies only for a newer modified_at, or an older decoder_format.
-- not_found_at is a first not-found that has not yet been confirmed.
-- affected_digest is the digest of the affected entries in the canonical
-- form the matcher reads; it is compared before and after a write to tell
-- whether the holders must be matched again.
-- malicious is a stored fact the tier is computed from: the identifier or
-- an alias is a malicious-package record (MAL-).
CREATE TABLE IF NOT EXISTS aveloxis_data.advisories (
    vuln_id          TEXT PRIMARY KEY,
    fill_state       TEXT NOT NULL DEFAULT 'stub'
                     CHECK (fill_state IN ('seeded', 'stub', 'full', 'upstream_gone')),
    gone_from_state  TEXT CHECK (gone_from_state IS NULL OR gone_from_state IN ('seeded', 'stub', 'full')),
    not_found_at     TIMESTAMPTZ,
    decoder_format   INTEGER NOT NULL DEFAULT 0,
    source           TEXT NOT NULL DEFAULT '',
    cve_id           TEXT NOT NULL DEFAULT '',
    severity         TEXT NOT NULL DEFAULT 'UNKNOWN',
    cvss_score       DOUBLE PRECISION NOT NULL DEFAULT 0,
    cvss_vector      TEXT NOT NULL DEFAULT '',
    summary          TEXT NOT NULL DEFAULT '',
    details          TEXT NOT NULL DEFAULT '',
    vuln_references  JSONB NOT NULL DEFAULT '[]',
    published_at     TIMESTAMPTZ,
    modified_at      TIMESTAMPTZ,
    withdrawn_at     TIMESTAMPTZ,
    malicious        BOOLEAN NOT NULL DEFAULT FALSE,
    -- Stored facts derived from what the enrichment sources say of any
    -- identifier in the advisory's source-identifier set (its own
    -- identifier and its aliases): a catalogue lists it as exploited
    -- (exploited_sources names the catalogues, sorted), its exploit
    -- probability is inside the configured band (likely), a CVE record of
    -- the set is rejected (cve_rejected). One statement derives them
    -- (advisory_facts.go).
    exploited         BOOLEAN NOT NULL DEFAULT FALSE,
    exploited_sources TEXT[] NOT NULL DEFAULT '{}',
    likely            BOOLEAN NOT NULL DEFAULT FALSE,
    cve_rejected      BOOLEAN NOT NULL DEFAULT FALSE,
    -- The digest of what the sources say of the set (each catalogue entry,
    -- each rejected CVE record, with the time it began): what the API sends
    -- as source_values. A change to it owes the advisory's holders a stamp
    -- as a change to the facts does. NULL until first computed.
    assertions_digest TEXT,
    affected_digest  TEXT NOT NULL DEFAULT '',
    fetched_at       TIMESTAMPTZ,
    -- The drain's backoff for this identifier: how many fetches have failed
    -- in a row, and when it may be asked again. Reset by a stored record.
    fetch_failures   INTEGER NOT NULL DEFAULT 0,
    fetch_retry_at   TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- advisory_aliases: the other identifiers an advisory is known by, as its
-- source of record lists them (OSV's alone in this release), in the
-- record's order (ordinal). The index on alias is how a catalogue entry for
-- a CVE finds the advisories it means.
CREATE TABLE IF NOT EXISTS aveloxis_data.advisory_aliases (
    vuln_id TEXT NOT NULL REFERENCES aveloxis_data.advisories(vuln_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    alias   TEXT NOT NULL,
    ordinal INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (vuln_id, alias)
);
CREATE INDEX IF NOT EXISTS idx_advisory_aliases_alias
    ON aveloxis_data.advisory_aliases (alias);

-- advisory_affected: each affected entry of a fetched record, whole: the
-- package (the source's ecosystem name, its name and purl, and the package
-- key every inventory table carries), every range with its type, repository
-- and events, and the versions enumerated as affected. Filled only from
-- fetched records, never from the finding copies. A writer replaces only
-- the rows of its own source.
CREATE TABLE IF NOT EXISTS aveloxis_data.advisory_affected (
    vuln_id      TEXT NOT NULL REFERENCES aveloxis_data.advisories(vuln_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    source       TEXT NOT NULL,
    ordinal      INTEGER NOT NULL,
    ecosystem    TEXT NOT NULL DEFAULT '',
    package_name TEXT NOT NULL DEFAULT '',
    package_purl TEXT NOT NULL DEFAULT '',
    package_key  TEXT NOT NULL DEFAULT '',
    ranges       JSONB NOT NULL DEFAULT '[]',
    versions     JSONB NOT NULL DEFAULT '[]',
    PRIMARY KEY (vuln_id, source, ordinal)
);
CREATE INDEX IF NOT EXISTS idx_advisory_affected_package_key
    ON aveloxis_data.advisory_affected (package_key)
    WHERE package_key <> '';

-- advisory_history: every earlier form of an advisory's displayed values
-- (the columns once copied onto each finding). variant_digest is the
-- arbiter: a variant is too large for an index entry, and a seeded variant
-- has no modified time.
CREATE TABLE IF NOT EXISTS aveloxis_data.advisory_history (
    history_id     BIGSERIAL PRIMARY KEY,
    vuln_id        TEXT NOT NULL REFERENCES aveloxis_data.advisories(vuln_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    variant        JSONB NOT NULL,
    variant_digest TEXT NOT NULL,
    modified_at    TIMESTAMPTZ,
    recorded_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (vuln_id, variant_digest)
);

-- advisory_assertions (0.29.240): what an exploitation catalogue says, per
-- source and per the SOURCE's own identifier (a CVE), not per advisory: a
-- row means the source lists that identifier as exploited. An advisory's
-- exploited fact is derived from these through its source-identifier set,
-- so an advisory first seen later inherits what was asserted earlier.
-- changed_at is when the source began to assert it and is kept across a
-- load that changes nothing; read_at is when the source was last read and
-- is named by no cached reader.
CREATE TABLE IF NOT EXISTS aveloxis_data.advisory_assertions (
    source     TEXT NOT NULL,
    source_id  TEXT NOT NULL,
    changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    read_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, source_id)
);
CREATE INDEX IF NOT EXISTS idx_advisory_assertions_source_id
    ON aveloxis_data.advisory_assertions (source_id);

-- advisory_scores (0.29.240): the exploit-probability score of a CVE, kept
-- only for identifiers some stored advisory carries. score and percentile
-- are the source's own values (0 to 1); score_date is the date of the file
-- they came from. Served by an uncached route, never from a cached answer:
-- the likely fact on the advisory is what cached answers show.
CREATE TABLE IF NOT EXISTS aveloxis_data.advisory_scores (
    source_id  TEXT PRIMARY KEY,
    score      DOUBLE PRECISION NOT NULL,
    percentile DOUBLE PRECISION NOT NULL DEFAULT 0,
    score_date DATE,
    changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    read_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- cve_records (0.29.240): the state of a CVE record ('PUBLISHED',
-- 'REJECTED'), kept only for identifiers some stored advisory carries. A
-- rejected record is that source's statement, shown on the row; it never
-- withdraws an advisory.
CREATE TABLE IF NOT EXISTS aveloxis_data.cve_records (
    cve_id     TEXT PRIMARY KEY,
    state      TEXT NOT NULL,
    changed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    read_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_sbom_scans (
    rsb_id           BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    sbom_scan        JSON,
    sbom_format      TEXT DEFAULT '',
    sbom_version     TEXT DEFAULT '',
    created_at       TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Lockfile inventory + direct-dep resolutions (v0.27.11)
-- ============================================================
-- When a repo commits a lockfile, the resolved version of each direct
-- dependency is KNOWN — the vulnerability scan uses that version
-- instead of the manifest range's floor, and the API surfaces
-- repo-level "lockfile certainty". Both tables are snapshot-replaced
-- per analysis run (delete + insert in one transaction — no history
-- table by design: lockfile state is derivable from git history and
-- has no analytical time-series consumer).
--
-- requirements.txt is NEVER treated as a lockfile (operator ruling
-- 2026-07-15: "it usually includes all the same ambiguities and is
-- often their source") — its ==pins classify per-finding as 'exact'
-- but never contribute rows here.
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_lockfiles (
    lockfile_id      BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id)
                       ON UPDATE CASCADE ON DELETE RESTRICT
                       DEFERRABLE INITIALLY DEFERRED,
    ecosystem        TEXT NOT NULL,
    lockfile_path    TEXT NOT NULL,
    lockfile_kind    TEXT NOT NULL,
    -- Phase-C sizing data: entry_count is EVERY package the lockfile
    -- resolves (transitives included, even though only direct-matched
    -- entries are stored below); direct_count is the entries the
    -- format flags as direct when it distinguishes, else the count of
    -- entries matched to the repo's declared direct dependencies.
    entry_count      INTEGER DEFAULT 0,
    direct_count     INTEGER DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, lockfile_path)
);

CREATE INDEX IF NOT EXISTS idx_repo_lockfiles_repo_id
    ON aveloxis_data.repo_lockfiles (repo_id);

-- Only entries matching the repo's DIRECT declared dependencies (the
-- repo_deps_libyear rows) are stored — bounding storage; full
-- transitive storage is the deferred Phase C. A package resolving to
-- DIFFERENT versions in different lockfiles is legitimate (two apps in
-- one monorepo) — all distinct (package, version) pairs are kept.
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_lockfile_packages (
    lockfile_pkg_id  BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id)
                       ON UPDATE CASCADE ON DELETE RESTRICT
                       DEFERRABLE INITIALLY DEFERRED,
    ecosystem        TEXT NOT NULL,
    package_name     TEXT NOT NULL,
    resolved_version TEXT NOT NULL,
    lockfile_path    TEXT NOT NULL,
    -- v0.27.21 C1: TRUE = resolution of a declared direct dependency
    -- (the only rows written with vuln_scan_transitive off); FALSE =
    -- transitive entry. dependency_scope is 'dev'/'runtime'/''
    -- (unknown) where the lockfile format flags it.
    direct           BOOLEAN NOT NULL DEFAULT TRUE,
    dependency_scope TEXT NOT NULL DEFAULT '',
    -- v0.29.59 (worklist 46): the purl namespace the lockfile supplied —
    -- a SwiftPM pin's repository host/owner ("github.com/Alamofire") —
    -- so the transitive purl matches the direct writer's
    -- pkg:swift/github.com/Owner/Repo shape and OSV accepts it.
    purl_namespace   TEXT NOT NULL DEFAULT '',
    -- v0.29.172: the package key (pkgid.Key of ecosystem and package_name),
    -- written on insert; as on repo_deps_libyear.
    package_key      TEXT,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, lockfile_path, package_name, resolved_version)
);
-- v0.27.21: the incident-response query — "who has package X@V
-- ANYWHERE in their tree, right now" — in one indexed lookup.
CREATE INDEX IF NOT EXISTS idx_lockfile_packages_pkg
    ON aveloxis_data.repo_lockfile_packages (ecosystem, package_name, resolved_version);

CREATE INDEX IF NOT EXISTS idx_repo_lockfile_packages_repo_id
    ON aveloxis_data.repo_lockfile_packages (repo_id);

-- v0.27.133 (C2): parent→child dependency edges from lockfiles — the
-- substrate for "which DIRECT dependency pulls in this vulnerable
-- transitive". Child edges are NAME-level (lockfiles express
-- parent → name@range; exact child resolution joins the package set at
-- read time — format-uniform and honest). Snapshot-replaced with the
-- package rows in one transaction. Born empty on every fleet, so the
-- plain index is safe here (SR-2 covers indexes on EXISTING data).
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_lockfile_edges (
    lockfile_edge_id BIGSERIAL PRIMARY KEY,
    repo_id BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    ecosystem TEXT NOT NULL,
    lockfile_path TEXT NOT NULL,
    parent_name TEXT NOT NULL,
    parent_version TEXT NOT NULL DEFAULT '',
    child_name TEXT NOT NULL,
    child_constraint TEXT NOT NULL DEFAULT '',
    tool_source TEXT DEFAULT 'aveloxis',
    tool_version TEXT DEFAULT '',
    data_source TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, lockfile_path, parent_name, parent_version, child_name)
);

CREATE INDEX IF NOT EXISTS idx_repo_lockfile_edges_repo_id
    ON aveloxis_data.repo_lockfile_edges (repo_id);

-- ============================================================
-- Libraries
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.libraries (
    library_id       BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform         TEXT DEFAULT '',
    name             TEXT DEFAULT '',
    created_timestamp TIMESTAMPTZ,
    updated_timestamp TIMESTAMPTZ,
    library_description TEXT DEFAULT '',
    keywords         TEXT DEFAULT '',
    library_homepage TEXT DEFAULT '',
    license          TEXT DEFAULT '',
    version_count    INT,
    latest_release_timestamp TEXT DEFAULT '',
    latest_release_number TEXT DEFAULT '',
    package_manager_id TEXT DEFAULT '',
    dependency_count INT,
    dependent_library_count INT,
    primary_language TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.library_dependencies (
    lib_dependency_id BIGSERIAL PRIMARY KEY,
    library_id       BIGINT REFERENCES aveloxis_data.libraries(library_id) DEFERRABLE INITIALLY DEFERRED,
    manifest_platform TEXT DEFAULT '',
    manifest_filepath TEXT DEFAULT '',
    manifest_kind    TEXT DEFAULT '',
    repo_id_branch   TEXT NOT NULL DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.library_version (
    library_version_id BIGSERIAL PRIMARY KEY,
    library_id       BIGINT REFERENCES aveloxis_data.libraries(library_id) DEFERRABLE INITIALLY DEFERRED,
    library_platform TEXT DEFAULT '',
    version_number   TEXT DEFAULT '',
    version_release_date TIMESTAMPTZ,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- LSTM anomaly detection models & results
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.lstm_anomaly_models (
    model_id         BIGSERIAL PRIMARY KEY,
    model_name       TEXT DEFAULT '',
    model_description TEXT DEFAULT '',
    look_back_days   BIGINT,
    training_days    BIGINT,
    batch_size       BIGINT,
    metric           TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.lstm_anomaly_results (
    result_id        BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    repo_category    TEXT DEFAULT '',
    model_id         BIGINT REFERENCES aveloxis_data.lstm_anomaly_models(model_id) DEFERRABLE INITIALLY DEFERRED,
    metric           TEXT DEFAULT '',
    contamination_factor FLOAT,
    mean_absolute_error FLOAT,
    remarks          TEXT DEFAULT '',
    metric_field     TEXT DEFAULT '',
    mean_absolute_actual_value FLOAT,
    mean_absolute_prediction_value FLOAT,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Topic modeling
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.topic_model_meta (
    model_id         UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    model_method     TEXT NOT NULL DEFAULT '',
    num_topics       INT NOT NULL DEFAULT 0,
    num_words_per_topic INT NOT NULL DEFAULT 0,
    training_parameters JSON NOT NULL DEFAULT '{}'::json,
    model_file_paths JSON NOT NULL DEFAULT '{}'::json,
    parameters_hash  TEXT NOT NULL DEFAULT '',
    coherence_score  FLOAT NOT NULL DEFAULT 0.0,
    perplexity_score FLOAT NOT NULL DEFAULT 0.0,
    topic_diversity  FLOAT NOT NULL DEFAULT 0.0,
    quality          JSON NOT NULL DEFAULT '{}'::json,
    training_message_count BIGINT NOT NULL DEFAULT 0,
    data_fingerprint JSON NOT NULL DEFAULT '{}'::json,
    visualization_data JSON,
    training_start_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    training_end_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.topic_model_event (
    event_id         BIGSERIAL PRIMARY KEY,
    ts               TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    repo_id          INT,
    model_id         UUID,
    event            TEXT NOT NULL DEFAULT '',
    level            TEXT NOT NULL DEFAULT 'INFO',
    payload          JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE TABLE IF NOT EXISTS aveloxis_data.topic_words (
    topic_words_id   BIGSERIAL PRIMARY KEY,
    topic_id         BIGINT,
    word             TEXT DEFAULT '',
    word_prob        FLOAT,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_cluster_messages (
    msg_cluster_id   BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    cluster_content  INT,
    cluster_mechanism INT,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_topic (
    repo_topic_id    BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    topic_id         INT,
    topic_prob       FLOAT,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Network analysis (beyond augur)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.network_beyond_augur (
    cntrb_id         UUID,
    repo_git         TEXT DEFAULT '',
    repo_name        TEXT DEFAULT '',
    action           TEXT DEFAULT '',
    action_year      FLOAT,
    action_quarter   NUMERIC,
    counter          BIGINT
);

CREATE TABLE IF NOT EXISTS aveloxis_data.network_beyond_augur_dependencies (
    cntrb_id         UUID,
    repo_git         TEXT DEFAULT '',
    repo_name        TEXT DEFAULT '',
    action           TEXT DEFAULT '',
    action_year      FLOAT,
    action_quarter   NUMERIC,
    counter          BIGINT
);

-- ============================================================
-- Facade aggregates (dm = data mart)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.dm_repo_annual (
    repo_id          BIGINT NOT NULL,
    email            TEXT NOT NULL DEFAULT '',
    affiliation      TEXT DEFAULT '',
    year             SMALLINT NOT NULL,
    added            BIGINT NOT NULL DEFAULT 0,
    removed          BIGINT NOT NULL DEFAULT 0,
    whitespace       BIGINT NOT NULL DEFAULT 0,
    files            BIGINT NOT NULL DEFAULT 0,
    patches          BIGINT NOT NULL DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dm_repo_annual_repo_aff
    ON aveloxis_data.dm_repo_annual (repo_id, affiliation);

CREATE TABLE IF NOT EXISTS aveloxis_data.dm_repo_monthly (
    repo_id          BIGINT NOT NULL,
    email            TEXT NOT NULL DEFAULT '',
    affiliation      TEXT DEFAULT '',
    month            SMALLINT NOT NULL,
    year             SMALLINT NOT NULL,
    added            BIGINT NOT NULL DEFAULT 0,
    removed          BIGINT NOT NULL DEFAULT 0,
    whitespace       BIGINT NOT NULL DEFAULT 0,
    files            BIGINT NOT NULL DEFAULT 0,
    patches          BIGINT NOT NULL DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- repo_commit_daily (summary/49, 0.29.73): distinct commits per repository,
-- UTC day of the author timestamp and author email, folded by the facade
-- from the walk it makes of the whole default branch and replaced after a
-- completed walk (aveloxis heal-commit-daily fills repositories collected
-- before). The repository page's weekly commit series and the commits arm
-- of top contributors read it when the repository's picture is complete
-- (repos.commit_daily_complete_at, v0.29.75) and the window is UTC-day
-- aligned; the commits table (one row per file per commit, one repository's
-- rows scattered about one per page) is read otherwise. Author identity at
-- read time: see the column comment below.
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_commit_daily (
    repo_id      BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    day          DATE NOT NULL,
    author_email TEXT NOT NULL,
    commits      INTEGER NOT NULL,
    author_login TEXT NOT NULL DEFAULT '',
    author_gh_user_id BIGINT NOT NULL DEFAULT 0,
    cntrb_id     UUID,
    computed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (repo_id, day, author_email)
);
-- author_login / author_gh_user_id: the login and GitHub's numeric user id
-- a noreply address names (the facade's writer; the id survives a rename,
-- the login does not); cntrb_id: the commits table's stored
-- cmt_ght_author_id when the bucket's resolved commits agree on one (the
-- backfill's writer), kept across replaces while the bucket's count is
-- unchanged (0.29.137; a changed count drops it). The reader resolves the rest, in
-- that order, each only when unambiguous: the stored id, the numeric id
-- (contributors.gh_user_id, its partial index built by the migrate), the
-- login through LOWER(gh_login), the email through the house rule (the
-- contributor's own emails, then contributors_aliases).
ALTER TABLE aveloxis_data.repo_commit_daily ADD COLUMN IF NOT EXISTS author_login TEXT NOT NULL DEFAULT '';
ALTER TABLE aveloxis_data.repo_commit_daily ADD COLUMN IF NOT EXISTS author_gh_user_id BIGINT NOT NULL DEFAULT 0;
ALTER TABLE aveloxis_data.repo_commit_daily ADD COLUMN IF NOT EXISTS cntrb_id UUID;

CREATE TABLE IF NOT EXISTS aveloxis_data.dm_repo_weekly (
    repo_id          BIGINT NOT NULL,
    email            TEXT NOT NULL DEFAULT '',
    affiliation      TEXT DEFAULT '',
    week             SMALLINT NOT NULL,
    year             SMALLINT NOT NULL,
    added            BIGINT NOT NULL DEFAULT 0,
    removed          BIGINT NOT NULL DEFAULT 0,
    whitespace       BIGINT NOT NULL DEFAULT 0,
    files            BIGINT NOT NULL DEFAULT 0,
    patches          BIGINT NOT NULL DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.dm_repo_group_annual (
    repo_group_id    BIGINT NOT NULL,
    email            TEXT NOT NULL DEFAULT '',
    affiliation      TEXT DEFAULT '',
    year             SMALLINT NOT NULL,
    added            BIGINT NOT NULL DEFAULT 0,
    removed          BIGINT NOT NULL DEFAULT 0,
    whitespace       BIGINT NOT NULL DEFAULT 0,
    files            BIGINT NOT NULL DEFAULT 0,
    patches          BIGINT NOT NULL DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.dm_repo_group_monthly (
    repo_group_id    BIGINT NOT NULL,
    email            TEXT NOT NULL DEFAULT '',
    affiliation      TEXT DEFAULT '',
    month            SMALLINT NOT NULL,
    year             SMALLINT NOT NULL,
    added            BIGINT NOT NULL DEFAULT 0,
    removed          BIGINT NOT NULL DEFAULT 0,
    whitespace       BIGINT NOT NULL DEFAULT 0,
    files            BIGINT NOT NULL DEFAULT 0,
    patches          BIGINT NOT NULL DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.dm_repo_group_weekly (
    repo_group_id    BIGINT NOT NULL,
    email            TEXT NOT NULL DEFAULT '',
    affiliation      TEXT DEFAULT '',
    week             SMALLINT NOT NULL,
    year             SMALLINT NOT NULL,
    added            BIGINT NOT NULL DEFAULT 0,
    removed          BIGINT NOT NULL DEFAULT 0,
    whitespace       BIGINT NOT NULL DEFAULT 0,
    files            BIGINT NOT NULL DEFAULT 0,
    patches          BIGINT NOT NULL DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Repo labor (code complexity / scc output)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_labor (
    repo_labor_id    BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    repo_clone_date  TIMESTAMPTZ,
    rl_analysis_date TIMESTAMPTZ,
    programming_language TEXT DEFAULT '',
    file_path        TEXT DEFAULT '',
    file_name        TEXT DEFAULT '',
    total_lines      INT DEFAULT 0,
    code_lines       INT DEFAULT 0,
    comment_lines    INT DEFAULT 0,
    blank_lines      INT DEFAULT 0,
    code_complexity  INT DEFAULT 0,
    repo_url         TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- v0.29.62: forge-ID changes on a repository (2026-09-23 operator decision).
-- A repository deleted and re-created upstream under the same URL gets a
-- NEW forge ID. The org scan RECORDS what it observed (observation-only:
-- repos.platform_repo_id is untouched); `aveloxis adopt-forge-id` is the
-- operator's approval — it moves the stored ID and stamps adopted_at.
-- Adopted rows are shown on the repository page: the row now carries data
-- from two upstream repositories, which may affect statistics. Born empty
-- on every fleet, so its unique index lives here (the SR-2 exception).
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_forge_id_changes (
    change_id         BIGSERIAL PRIMARY KEY,
    repo_id           BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    old_forge_id      TEXT NOT NULL,
    new_forge_id      TEXT NOT NULL,
    first_observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_observed_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    forge_created_at  TIMESTAMPTZ,
    adopted_at        TIMESTAMPTZ,
    adopted_by        TEXT NOT NULL DEFAULT '',
    note              TEXT NOT NULL DEFAULT '',
    -- 0.29.140: whether the listing that last observed the change was not
    -- public (GitHub private; a GitLab visibility other than public); NULL =
    -- unknown (a change recorded before the column, by a scan that did not
    -- carry visibility). An adoption resurrects a gone-stamped repository
    -- only when the re-created one is KNOWN public (FALSE) — prelim's probe
    -- is unauthenticated, and unknown is not proof.
    observed_private  BOOLEAN,
    tool_source       TEXT DEFAULT 'aveloxis',
    tool_version      TEXT,
    data_source       TEXT DEFAULT 'forge',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);
CREATE UNIQUE INDEX IF NOT EXISTS uq_repo_forge_id_changes
    ON aveloxis_data.repo_forge_id_changes (repo_id, old_forge_id, new_forge_id);

-- 0.29.140: the gone HISTORY (operator decision 2026-11-05, microsoft/bobsql).
-- repos.repo_gone_at is the current state only and is cleared when the
-- repository comes back; one row here per EPISODE keeps every stretch the
-- repository did not resolve on its forge: opened by SidelineRepo in the same
-- statement as the stamp (the probe's HTTP status, the writer), closed by the
-- clearer that lifted the stamp (its source), at most one open episode per
-- repository. Shown on the repository page. Born empty on every fleet (the
-- ledgered 0.29.140 step opens an episode for each row already stamped), so
-- its indexes live here (the SR-2 exception).
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_gone_history (
    episode_id        BIGSERIAL PRIMARY KEY,
    repo_id           BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    gone_at           TIMESTAMPTZ NOT NULL,
    gone_status       SMALLINT NOT NULL DEFAULT 0,
    gone_source       TEXT NOT NULL DEFAULT '',
    restored_at       TIMESTAMPTZ,
    restored_source   TEXT NOT NULL DEFAULT '',
    tool_source       TEXT DEFAULT 'aveloxis',
    tool_version      TEXT,
    data_source       TEXT DEFAULT 'forge',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_repo_gone_history_repo_id
    ON aveloxis_data.repo_gone_history (repo_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_repo_gone_history_open
    ON aveloxis_data.repo_gone_history (repo_id) WHERE restored_at IS NULL;

-- ============================================================
-- Repo labor history (all previous scc snapshots, rotated on each
-- analysis run)
-- ============================================================
-- v0.27.7: repo_labor becomes latest-snapshot-only, matching the house
-- pattern (repo_info, repo_deps_scorecard, repo_distribution). Every
-- scc analysis run replaces the current per-file snapshot via
-- ReplaceRepoLaborSnapshot; prior rows rotate here. Pre-v0.27.7 the
-- table grew unboundedly (production: 2.0M live rows / 29 GB) because
-- every run INSERTed a fresh full snapshot and nothing was ever
-- rotated or deleted.
--
-- The LIKE-INCLUDING-ALL clause keeps the PRIMARY KEY on repo_labor_id
-- (and shares the parent's BIGSERIAL sequence, so rotated ids never
-- collide in history). Per the v0.25.1 lesson, a parent's natural-key UNIQUE
-- constraints must NOT survive into a history table (history holds
-- many snapshots per logical key) — repo_labor was audited at v0.27.7
-- and has NO unique constraints or unique indexes besides the PK, so
-- unlike the distribution history tables there is no DROP CONSTRAINT
-- companion here. If a UNIQUE is ever added to repo_labor, it must be
-- dropped from this table by its auto-generated (63-char-truncated)
-- name immediately below this CREATE; the integration tripwire
-- TestRepoLaborHistoryHasNoNaturalKeyUniques fails if one leaks in.
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_labor_history (
    LIKE aveloxis_data.repo_labor INCLUDING ALL
);
-- v0.27.115/v0.27.123: the ONE deliberate index on the history table
-- (the plain repo_id copy — dedup-repos' hygiene delete, 188 measured
-- scans on production) is MIGRATION-ONLY per the v0.27.98 rule: base
-- DDL runs before any migration step, so declaring it here would
-- block-build it with a plain CREATE INDEX on upgraded fleets that
-- lack the accidental LIKE copy. ensureRepoLaborHistoryIndex in
-- migrate.go owns it (CONCURRENTLY; instant on fresh empty tables).
-- The parent's composite (repo_id, rl_analysis_date DESC) copy is
-- deliberately absent — 0 scans ever, 1.2 GB of pure rotation write
-- amplification; the migration drops it and the name is banned.

-- ============================================================
-- Repo meta (key-value metadata)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_meta (
    rmeta_id         BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    rmeta_name       TEXT DEFAULT '',
    rmeta_value      TEXT DEFAULT '0',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Repo stats
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_stats (
    rstat_id         BIGSERIAL PRIMARY KEY,
    repo_id          BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    rstat_name       TEXT DEFAULT '',
    rstat_value      BIGINT DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Repo test coverage
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.repo_test_coverage (
    repo_id          BIGSERIAL PRIMARY KEY,
    repo_clone_date  TIMESTAMPTZ,
    rtc_analysis_date TIMESTAMPTZ,
    programming_language TEXT DEFAULT '',
    file_path        TEXT DEFAULT '',
    file_name        TEXT DEFAULT '',
    testing_tool     TEXT DEFAULT '',
    file_statement_count BIGINT DEFAULT 0,
    file_subroutine_count BIGINT DEFAULT 0,
    file_statements_tested BIGINT DEFAULT 0,
    file_subroutines_tested BIGINT DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- CHAOSS metric status & users
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.chaoss_metric_status (
    cms_id           BIGSERIAL PRIMARY KEY,
    cm_group         TEXT DEFAULT '',
    cm_source        TEXT DEFAULT '',
    cm_type          TEXT DEFAULT '',
    cm_backend_status TEXT DEFAULT '',
    cm_frontend_status TEXT DEFAULT '',
    cm_defined       BOOLEAN,
    cm_api_endpoint_repo TEXT DEFAULT '',
    cm_api_endpoint_rg TEXT DEFAULT '',
    cm_name          TEXT DEFAULT '',
    cm_working_group TEXT DEFAULT '',
    cm_info          JSON,
    cm_working_group_focus_area TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.chaoss_user (
    chaoss_id        BIGSERIAL PRIMARY KEY,
    chaoss_login_name TEXT DEFAULT '',
    chaoss_login_hashword TEXT DEFAULT '',
    chaoss_email     TEXT UNIQUE,
    chaoss_text_phone TEXT DEFAULT '',
    chaoss_first_name TEXT DEFAULT '',
    chaoss_last_name TEXT DEFAULT '',
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Misc data tables
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_data.exclude (
    id               INT PRIMARY KEY,
    projects_id      INT NOT NULL,
    email            TEXT DEFAULT '',
    domain           TEXT DEFAULT ''
);

CREATE TABLE IF NOT EXISTS aveloxis_data.historical_repo_urls (
    repo_id          BIGINT NOT NULL,
    git_url          TEXT NOT NULL,
    date_collected   TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (repo_id, git_url)
);

CREATE TABLE IF NOT EXISTS aveloxis_data.repos_fetch_log (
    repos_id         INT NOT NULL,
    status           TEXT NOT NULL DEFAULT '',
    date             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.settings (
    id               INT PRIMARY KEY,
    setting          TEXT NOT NULL DEFAULT '',
    value            TEXT NOT NULL DEFAULT '',
    last_modified    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.unknown_cache (
    type             TEXT NOT NULL,
    repo_group_id    INT NOT NULL,
    email            TEXT NOT NULL,
    domain           TEXT DEFAULT '',
    added            BIGINT NOT NULL DEFAULT 0,
    tool_source      TEXT DEFAULT 'aveloxis',
    tool_version     TEXT DEFAULT '',
    data_source      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.utility_log (
    id               BIGSERIAL PRIMARY KEY,
    level            TEXT NOT NULL DEFAULT '',
    status           TEXT NOT NULL DEFAULT '',
    attempted        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_data.working_commits (
    repos_id         INT NOT NULL,
    working_commit   TEXT DEFAULT ''
);

-- ============================================================
-- ============================================================
-- AVELOXIS_OPS SCHEMA (operational / orchestration tables)
-- ============================================================
-- ============================================================

-- ============================================================
-- Schema version tracking: single-row table stamped by Migrate().
-- Non-migrating commands (web, api) check this on startup and
-- warn if the schema is behind the binary version.
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.schema_meta (
    id                 BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (id), -- ensures single row
    schema_version     TEXT NOT NULL DEFAULT '',
    migrated_at        TIMESTAMPTZ DEFAULT NOW()
);

-- Seed the single row if it doesn't exist yet.
INSERT INTO aveloxis_ops.schema_meta (id) VALUES (TRUE) ON CONFLICT DO NOTHING;

-- ============================================================
-- v0.28.4 — the F13 completed-backfill ledger. One row per completed
-- one-shot DATA migration step (keyset backfills, rotations, dedups,
-- timestamp cleanup — the expensive walkers). RunMigrations' runOnce
-- wrapper skips recorded labels, so a version-bump migrate stops
-- re-walking every historical backfill (~1.5-2.5h of no-op scans
-- measured on the 2026-08-23 production migrate). DDL steps are
-- deliberately NOT ledgered — the explicit `aveloxis migrate` must
-- keep healing hand-dropped objects. Operator replay: DELETE the
-- step's row, then run `aveloxis migrate` (see migration_ledger.go).
-- ============================================================
-- deploy_ack: per binary version, records that an operator confirmed
-- the release's manual deploy/heal steps ran (the `aveloxis start
-- serve`/`start all` deploy gate consults it — v0.29.0).
CREATE TABLE IF NOT EXISTS aveloxis_ops.deploy_ack (
    tool_version    TEXT PRIMARY KEY,
    acknowledged_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    note            TEXT NOT NULL DEFAULT ''
);

-- program_markers (v0.29.173): one row per background walk that runs to an
-- end and must not start over: where it is (cursor_id), where it stops
-- (bound_id, fixed when it begins), what it did, and when it finished. The
-- first is the package-key fill, one row per table it walks. cursor_text
-- (0.29.238) is the position of a walk over a text key (the advisory
-- drain's, over the advisory identifier).
CREATE TABLE IF NOT EXISTS aveloxis_ops.program_markers (
    marker       TEXT PRIMARY KEY,
    cursor_id    BIGINT NOT NULL DEFAULT 0,
    cursor_text  TEXT NOT NULL DEFAULT '',
    bound_id     BIGINT NOT NULL DEFAULT 0,
    rows_done    BIGINT NOT NULL DEFAULT 0,
    rows_skipped BIGINT NOT NULL DEFAULT 0,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

-- advisory_owed (0.29.239): work an advisory write leaves for a loop. One
-- row per change, never merged at write time (a uniqueness rule would let a
-- writer's change ride on a row the consumer is about to delete, and lose
-- it). kind 'stamp': the cached pages of every repository holding the
-- advisory must be replaced, because the write changed a value they show.
-- held_cause names the first-fill hold the row waits for ('' = none): while
-- that hold lasts the settler leaves the row. The consumer deletes exactly
-- the rows it took, by owed_id, never by a bound: writers commit out of
-- sequence order.
CREATE TABLE IF NOT EXISTS aveloxis_ops.advisory_owed (
    owed_id    BIGSERIAL PRIMARY KEY,
    kind       TEXT NOT NULL CHECK (kind IN ('stamp', 'relink')),
    vuln_id    TEXT NOT NULL,
    held_cause TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- vuln_digest_state (0.29.248): the operator digest's one row. last_sent_at
-- is the end of the last window (0.29.301: the start of the oldest
-- transaction open when that run read, or, when none was, the run's clock;
-- less a second since 0.29.302), where the next window opens; NULL until a
-- window was evaluated. Releases before 0.29.301 stored the run's clock
-- there (a file per host user until 0.29.248). last_run_at (0.29.302; the
-- read clock and the half check since 0.29.303) is the clock at which the
-- last run that evaluated its window without a failed send read it, which
-- decides when the next digest is due (an interval after it, less half of
-- the hourly check); NULL until a run of 0.29.302 or later did, and
-- last_sent_at serves then.
-- baseline_at is set by the run that recorded, without mailing, every
-- finding the top section then admitted; source_marks names the enrichment
-- sources whose first-load period a digest run has seen over.
CREATE TABLE IF NOT EXISTS aveloxis_ops.vuln_digest_state (
    singleton    BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    last_sent_at TIMESTAMPTZ,
    last_run_at  TIMESTAMPTZ,
    baseline_at  TIMESTAMPTZ,
    source_marks TEXT[] NOT NULL DEFAULT '{}'
);

-- vuln_digest_sent (0.29.248): what the digest's top section has mailed, or
-- recorded without mailing (mailed false: the backlog, a repository that
-- was gone, a source still in its first load). One row per repository,
-- advisory and package. A finding with a row is not mailed again; a row is
-- deleted when no admitted finding remains for it.
CREATE TABLE IF NOT EXISTS aveloxis_ops.vuln_digest_sent (
    repo_id     BIGINT NOT NULL,
    vuln_id     TEXT NOT NULL,
    package_key TEXT NOT NULL,
    mailed      BOOLEAN NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (repo_id, vuln_id, package_key)
);

-- advisory_relink_pending (0.29.245): the re-links that failed, one row per
-- repository and package, kept for the same loop to retry: failures counts
-- them, and retry_at is when the row is due again (the square of the
-- failures in hours, at most a week). The loop deletes a row when its
-- re-link succeeds; the settler deletes rows older than the re-link
-- age-out, by which time the repository's own scan has carried the change.
CREATE TABLE IF NOT EXISTS aveloxis_ops.advisory_relink_pending (
    repo_id     BIGINT NOT NULL,
    package_key TEXT NOT NULL,
    failures    INTEGER NOT NULL DEFAULT 1,
    retry_at    TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (repo_id, package_key)
);
CREATE INDEX IF NOT EXISTS idx_advisory_relink_pending_retry
    ON aveloxis_ops.advisory_relink_pending (retry_at);

-- advisory_settings (0.29.240): the band of the likely fact, as the store
-- last applied it (NULL until a serve has stored one), and whether
-- re-links are recorded. One row. likely is set at likely_upper and cleared only
-- below likely_lower, so a score near the cut-off does not move the fact
-- with every daily file; a start that finds other values in the
-- configuration resets every fact from the upper value alone.
CREATE TABLE IF NOT EXISTS aveloxis_ops.advisory_settings (
    singleton    BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    likely_upper DOUBLE PRECISION,
    likely_lower DOUBLE PRECISION,
    -- relink_on (0.29.244): whether an advisory write records owed
    -- re-links. serve sets it at start: on when the ticker is on and every
    -- package-key fill is complete. Off, no re-link row is written and
    -- scans carry every change, as before the ticker.
    relink_on    BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- advisory_source_state (0.29.242): what the last load of each enrichment
-- source was, and whether removals are held. stamp is what the applied file
-- called itself (the catalogue's version, the score file's date, the CVE
-- list's release); file_rows its number of rows, which the next load of a
-- source with no stated count is checked against. held_clears is how many
-- advisory facts the last load would have cleared and did not, because that
-- was more than the configured share (0 = none held): they stay set, and
-- may be stale, until the operator confirms the source. attempted_at and
-- failures are the loop's backoff: when it last tried, and how many tries
-- have failed in a row since the last load that was applied.
-- load_generation (0.29.329) moves on by one each time a load takes the
-- source's lock; every write of a load checks it still holds the value its
-- claim returned, so a load that lost its lock to a newer one stops writing.
-- Existing tables get it from the migrate's ALTER guard (SR-8).
CREATE TABLE IF NOT EXISTS aveloxis_ops.advisory_source_state (
    source          TEXT PRIMARY KEY,
    stamp           TEXT NOT NULL DEFAULT '',
    file_rows       INTEGER NOT NULL DEFAULT 0,
    loaded_at       TIMESTAMPTZ,
    held_clears     INTEGER NOT NULL DEFAULT 0,
    held_at         TIMESTAMPTZ,
    attempted_at    TIMESTAMPTZ,
    failures        INTEGER NOT NULL DEFAULT 0,
    load_generation BIGINT NOT NULL DEFAULT 0
);

-- package_repository_hosts (v0.29.185; summary/70, 4.5, D14): every package
-- repository host a pom was ever asked of and that answered. first_fetched_at
-- is set once; last_answered_at moves with each analysis that gets an answer
-- (a pom, or "I have none"). Later releases of the vulnerability program
-- watch these hosts for signs of abandonment and let an operator distrust
-- one.
CREATE TABLE IF NOT EXISTS aveloxis_ops.package_repository_hosts (
    host             TEXT PRIMARY KEY,
    first_fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_answered_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- repository_host_signals (v0.29.189; summary/70, 4.5, D14): what the
-- periodic check last saw of each package repository host, one row per host
-- and kind of check. state is the last DEFINITIVE answer ('signal' or
-- 'clear'), or 'unknown' when the check has never been able to tell; since
-- is when that answer began. A check that cannot tell does not replace a
-- definitive answer: it sets unknown_since and unknown_detail, which the
-- next definitive check clears. dismissed_at is an administrator's "seen":
-- a signal is on the attention list while it began after its dismissal.
-- Nothing reads this table to act (SR-7).
CREATE TABLE IF NOT EXISTS aveloxis_ops.repository_host_signals (
    host           TEXT NOT NULL,
    kind           TEXT NOT NULL,
    state          TEXT NOT NULL CHECK (state IN ('signal', 'clear', 'unknown')),
    detail         TEXT NOT NULL DEFAULT '',
    since          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    checked_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    unknown_since  TIMESTAMPTZ,
    unknown_detail TEXT NOT NULL DEFAULT '',
    dismissed_at   TIMESTAMPTZ,
    dismissed_by   TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (host, kind)
);

-- distrusted_repository_hosts (v0.29.186; summary/70, 4.5, D14): the package
-- repository hosts an operator has decided not to use. Nothing is fetched
-- from a host listed here and nothing it served earlier is used; the writer
-- of maven_pom_results refuses a row for one in its own statement. A row is
-- written and removed by an administrator only (a later release adds the
-- console page); nothing distrusts a host by itself.
CREATE TABLE IF NOT EXISTS aveloxis_ops.distrusted_repository_hosts (
    host          TEXT PRIMARY KEY,
    distrusted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    distrusted_by TEXT NOT NULL DEFAULT '',
    note          TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.migration_ledger (
    step_label   TEXT PRIMARY KEY,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    tool_version TEXT NOT NULL DEFAULT ''
);

-- ============================================================
-- Subsystem health/status: one row per subsystem (status_name), upserted by
-- startup preflights so a system-level failure (e.g. a corrupt libmagic that
-- makes every scancode run spam GB of warnings and wedge workers) is recorded
-- and eventually surfaced to the operator instead of silently degrading.
-- First subsystem: scancode.
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.aveloxis_status (
    status_name          TEXT PRIMARY KEY,           -- e.g. 'scancode'
    status               TEXT NOT NULL DEFAULT '',   -- ok | broken | not_installed
    status_detail        TEXT DEFAULT '',            -- human-readable reason + remediation (operator visibility)
    tool_source          TEXT DEFAULT 'aveloxis',
    tool_version         TEXT DEFAULT '',
    data_source          TEXT DEFAULT '',            -- what produced the status (e.g. 'scancode preflight')
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Staging store: raw API responses land here before processing.
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.staging (
    staging_id   BIGSERIAL PRIMARY KEY,
    repo_id      BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    platform_id  SMALLINT NOT NULL REFERENCES aveloxis_data.platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
    entity_type  TEXT NOT NULL,
    payload      JSONB NOT NULL,
    created_at   TIMESTAMPTZ DEFAULT NOW(),
    processed    BOOLEAN DEFAULT FALSE
);

-- v0.29.71: no vacuum truncation on staging (production, 2026-09-26..30: 19
-- autovacuum runs on it and its TOAST cancelled "while truncating
-- relation"). Truncation takes an ACCESS EXCLUSIVE lock, so each attempt
-- stalled a staging writer until PostgreSQL cancelled it, and the file never
-- shrank anyway; staging churns, so freed space is reused by the next
-- inserts. Idempotent; takes only SHARE UPDATE EXCLUSIVE (inserts proceed).
ALTER TABLE aveloxis_ops.staging SET (vacuum_truncate = false, toast.vacuum_truncate = false);

CREATE INDEX IF NOT EXISTS idx_staging_unprocessed
    ON aveloxis_ops.staging (repo_id, entity_type)
    WHERE NOT processed;

-- v0.23.2: idx_staging_repo_id supports the v0.22.4 long-jobs
-- watchdog query `SELECT COUNT(*) FROM staging WHERE repo_id = $1`.
-- The existing idx_staging_unprocessed is partial (WHERE NOT processed)
-- so it doesn't apply to the watchdog's unfiltered query. Pre-v0.23.2
-- the planner fell back to a parallel sequential scan of the 112 GB /
-- ~9M-row production staging table — 4.5s wall time, 64 GB of buffer
-- reads, and 5 backends per poll. 4,754 of these scans were cancelled
-- in 5 days of production log (watchdog cleanup on each job
-- completion). The non-partial index turns the COUNT into an indexed
-- aggregate that completes in ~10ms.
CREATE INDEX IF NOT EXISTS idx_staging_repo_id
    ON aveloxis_ops.staging (repo_id);

-- The v0.27.96 staging purge index (summary/21 F7a) is migration-only for
-- the same reason as the perf-wave indexes above: a plain declaration here
-- would block-build on the 33 GB staging table before the CONCURRENTLY
-- helper runs (PR #181 finding). See ensurePerfWaveIndexes.

-- ============================================================
-- Mailing-list staging (v0.25.x). The mailing-list pipeline mirrors the
-- API staged pipeline above: the MailingListWorker fetches + classifies and
-- writes one JSONB envelope per message HERE (a cheap append, no hot-table
-- contention); a per-list single-threaded batch Processor then drains it
-- into email_message / messages / (later) issues / pull_requests with a
-- write-through contributor cache. This keeps the mailing-list pipeline off
-- the per-message direct-upsert path that reproduces Augur's lock contention
-- on contributors / issues / pull_requests. See summary/12 §11.
-- Keyed by rgls_id (the list) so draining is per-list.
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.mailing_list_staging (
    mls_id            BIGSERIAL PRIMARY KEY,
    rgls_id           BIGINT NOT NULL,
    repo_group_id     BIGINT,
    repo_id           BIGINT,
    message_id_header TEXT NOT NULL,
    envelope          JSONB NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed         BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE (rgls_id, message_id_header)
);

-- Drain claim + batch read: "unprocessed rows for a list".
CREATE INDEX IF NOT EXISTS idx_mls_unprocessed
    ON aveloxis_ops.mailing_list_staging (rgls_id)
    WHERE NOT processed;

-- jira_project_serve — C3: the Jira collector's registration/checkpoint
-- row, cloned from the repo_groups_list_serve pattern (per-source claim
-- lock + resume checkpoint, independent of repos). repo_id/repo_group_id
-- are nullable and deliberately un-FK'd — a project can register before
-- its repo mapping exists. jps_last_updated is the incremental-sync
-- cursor (max issue.updated staged); the worker's JQL is
-- "project = X AND updated >= <checkpoint> ORDER BY updated ASC".
CREATE TABLE IF NOT EXISTS aveloxis_ops.jira_project_serve (
    jps_id            BIGSERIAL PRIMARY KEY,
    project_key       TEXT NOT NULL UNIQUE,
    base_url          TEXT NOT NULL DEFAULT 'https://issues.apache.org/jira',
    repo_id           BIGINT,
    repo_group_id     BIGINT,
    jps_enabled       BOOLEAN NOT NULL DEFAULT TRUE,
    jps_last_updated  TIMESTAMPTZ,
    jps_failed_attempts INTEGER NOT NULL DEFAULT 0,
    jps_last_failed_at TIMESTAMPTZ,
    jps_last_run      TIMESTAMPTZ,
    jps_locked_at     TIMESTAMPTZ,
    jps_heartbeat_at  TIMESTAMPTZ,  -- v0.29.1: ownership-qualified heartbeat; the stale window measures INACTIVITY (time since last checkpoint), not total scan duration. jps_locked_at stays the immutable ownership key.
    tool_version      TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- jira_staging — C3: the fetch/classify → resolve/write boundary,
-- cloned from mailing_list_staging (a third producer must NEVER reuse
-- aveloxis_ops.staging: its repo_id NOT NULL FK and
-- PurgeStagedForRepo's entity-blind delete are both real blockers).
-- UNIQUE (project_key, issue_key, issue_updated) makes re-staging a
-- replayed sync window a true no-op; repo_id is nullable and un-FK'd.
CREATE TABLE IF NOT EXISTS aveloxis_ops.jira_staging (
    js_id         BIGSERIAL PRIMARY KEY,
    jps_id        BIGINT NOT NULL,
    project_key   TEXT NOT NULL,
    issue_key     TEXT NOT NULL,
    issue_updated TIMESTAMPTZ NOT NULL,
    repo_id       BIGINT,
    envelope      JSONB NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed     BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE (project_key, issue_key, issue_updated)
);
CREATE INDEX IF NOT EXISTS idx_js_unprocessed ON aveloxis_ops.jira_staging (jps_id) WHERE NOT processed;


-- Phase 2 (summary/12 §5): per-sender cooldown + outcome for the
-- runMailingListSenderResolve ticker. Senders with >= a message threshold that
-- the DB can't resolve are run through the shared email->identity chain
-- (Search + global commit-search); this table bounds re-attempts and records
-- the outcome. Keyed by the raw sender email.
CREATE TABLE IF NOT EXISTS aveloxis_ops.mailing_list_sender_resolve (
    sender_email     TEXT PRIMARY KEY,
    last_attempt_at  TIMESTAMPTZ,
    resolved         BOOLEAN NOT NULL DEFAULT FALSE,
    resolved_source  TEXT DEFAULT '',
    resolved_login   TEXT DEFAULT ''
);

-- ============================================================
-- Collection queue: Postgres-backed priority queue.
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.collection_queue (
    repo_id          BIGINT PRIMARY KEY REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    priority         INT NOT NULL DEFAULT 100,
    status           TEXT NOT NULL DEFAULT 'queued',
    due_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_by        TEXT,
    locked_at        TIMESTAMPTZ,
    last_collected   TIMESTAMPTZ,
    last_error       TEXT,
    last_issues      INT DEFAULT 0,
    last_prs         INT DEFAULT 0,
    last_messages    INT DEFAULT 0,
    last_events      INT DEFAULT 0,
    last_releases    INT DEFAULT 0,
    last_contributors INT DEFAULT 0,
    last_commits     INT DEFAULT 0,
    -- v0.29.0: cached trailing-90-day activity (issues + PRs opened),
    -- stamped by CompleteJob per completed job (success or failure) — the home page's
    -- ranking column. Freshness = last_collected, like every other
    -- cached count on this row (the v0.19.11/v0.21.2 pattern).
    last_activity_90d INT,
    last_duration_ms BIGINT DEFAULT 0,
    -- Force a full (since=zero) re-collection on the next scheduler
    -- cycle. Auto-set by the scheduler when a collection ends with a
    -- GraphQL-batch error that leaves PR child data incomplete (stream
    -- CANCEL, validation timeout, retry exhaustion — v0.18.24). Also
    -- settable manually via `aveloxis recollect <url>`. Cleared by
    -- CompleteJob on the next successful collection.
    force_full_collect BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at       TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_queue_due
    ON aveloxis_ops.collection_queue (priority, due_at)
    WHERE status = 'queued';

-- ============================================================
-- Collection status (operational tracking)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.collection_status (
    repo_id              BIGINT PRIMARY KEY REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    core_status          TEXT DEFAULT 'Pending',
    core_task_id         TEXT,
    core_data_last_collected TIMESTAMPTZ,
    core_weight          BIGINT,
    secondary_status     TEXT DEFAULT 'Pending',
    secondary_task_id    TEXT,
    secondary_data_last_collected TIMESTAMPTZ,
    secondary_weight     BIGINT,
    facade_status        TEXT DEFAULT 'Pending',
    facade_task_id       TEXT,
    facade_data_last_collected TIMESTAMPTZ,
    facade_weight        BIGINT,
    event_last_collected TIMESTAMPTZ,
    issue_pr_sum         BIGINT,
    commit_sum           BIGINT,
    ml_status            TEXT DEFAULT 'Pending',
    ml_task_id           TEXT,
    ml_data_last_collected TIMESTAMPTZ,
    ml_weight            BIGINT,
    updated_at           TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Foundation membership (CNCF / Apache project catalogues)
-- ============================================================
-- Populated by `aveloxis import-foundations`. Tracks which repos belong to
-- which foundation at what maturity level so operators can filter queries
-- and dashboards by foundation status independently of the collection queue.
CREATE TABLE IF NOT EXISTS aveloxis_ops.foundation_membership (
    foundation   TEXT NOT NULL,
    status       TEXT NOT NULL,
    project_name TEXT NOT NULL,
    homepage_url TEXT DEFAULT '',
    repo_url     TEXT NOT NULL,
    imported_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (foundation, project_name, repo_url)
);
CREATE INDEX IF NOT EXISTS idx_foundation_membership_repo
    ON aveloxis_ops.foundation_membership (repo_url);
CREATE INDEX IF NOT EXISTS idx_foundation_membership_status
    ON aveloxis_ops.foundation_membership (foundation, status);

-- ============================================================
-- API credentials
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.worker_oauth (
    oauth_id       BIGSERIAL PRIMARY KEY,
    name           TEXT NOT NULL DEFAULT '',
    consumer_key   TEXT NOT NULL DEFAULT '',
    consumer_secret TEXT NOT NULL DEFAULT '',
    access_token   TEXT NOT NULL,
    access_token_secret TEXT NOT NULL DEFAULT '',
    repo_directory TEXT DEFAULT '',
    platform       TEXT NOT NULL DEFAULT 'github',
    rate_limit     INT DEFAULT 5000,
    created_at     TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (access_token, platform)
);

-- ============================================================
-- Augur users & auth
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.users (
    user_id        SERIAL PRIMARY KEY,
    login_name     TEXT NOT NULL UNIQUE,
    login_hashword TEXT NOT NULL DEFAULT '',
    email          TEXT NOT NULL DEFAULT '',
    text_phone     TEXT,
    first_name     TEXT NOT NULL DEFAULT '',
    last_name      TEXT NOT NULL DEFAULT '',
    admin          BOOLEAN NOT NULL DEFAULT FALSE,
    email_verified BOOLEAN NOT NULL DEFAULT FALSE,
    avatar_url     TEXT DEFAULT '',
    gh_user_id     BIGINT,
    gh_login       TEXT DEFAULT '',
    gl_user_id     BIGINT,
    gl_username    TEXT DEFAULT '',
    oauth_provider TEXT DEFAULT '',     -- "github" or "gitlab"
    -- v0.29.69: the GitLab instance gl_user_id belongs to, as spelled by
    -- GitLabOAuthHost. A GitLab ID is an identity only on its own instance. NULL on rows
    -- from before it was recorded: such a row matches no instance at sign-in
    -- (fail-closed) until StampLegacyGitLabHost, run by `aveloxis web` at
    -- start, records the configured instance (PR #218 review B1).
    gl_oauth_host  TEXT,
    oauth_token    TEXT DEFAULT '',     -- encrypted or hashed access token
    tool_source    TEXT DEFAULT 'aveloxis',
    tool_version   TEXT DEFAULT '',
    data_source    TEXT DEFAULT '',
    -- v0.27.89: real join date, INSERT-only. data_collection_date is
    -- re-stamped on every login and serves as last-seen.
    created_at     TIMESTAMPTZ DEFAULT NOW(),
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.user_groups (
    group_id       BIGSERIAL PRIMARY KEY,
    user_id        INT NOT NULL REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED,
    name           TEXT NOT NULL,
    favorited      BOOLEAN NOT NULL DEFAULT FALSE,
    UNIQUE (user_id, name)
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.user_repos (
    repo_id        BIGINT NOT NULL,
    group_id       BIGINT NOT NULL REFERENCES aveloxis_ops.user_groups(group_id) DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY (group_id, repo_id)
);

-- v0.27.4: per-user starred repositories for the GUI home tab.
-- v0.27.9: moved here from the repo_deps_vulnerabilities section —
-- the block referenced aveloxis_ops.users ~700 lines before its
-- CREATE, so the whole base-schema exec rolled back on a truly
-- fresh database (populated scratch DBs masked it via IF NOT
-- EXISTS). schema.sql must create every referenced table before
-- any FK that points at it; TestSchemaCreatesTablesBeforeReferencingThem
-- now enforces this file-wide.
CREATE TABLE IF NOT EXISTS aveloxis_ops.user_repo_stars (
    user_id    INT NOT NULL REFERENCES aveloxis_ops.users(user_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    repo_id    BIGINT NOT NULL REFERENCES aveloxis_data.repos(repo_id) DEFERRABLE INITIALLY DEFERRED,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (user_id, repo_id)
);
CREATE INDEX IF NOT EXISTS idx_user_repo_stars_repo ON aveloxis_ops.user_repo_stars (repo_id);

-- User org requests: tracks which orgs/groups a user added to a group,
-- so the scheduler can periodically scan for new repos and add them.
CREATE TABLE IF NOT EXISTS aveloxis_ops.user_org_requests (
    org_request_id BIGSERIAL PRIMARY KEY,
    user_id        INT NOT NULL REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED,
    group_id       BIGINT NOT NULL REFERENCES aveloxis_ops.user_groups(group_id) DEFERRABLE INITIALLY DEFERRED,
    org_url        TEXT NOT NULL,         -- e.g., "https://github.com/chaoss"
    org_name       TEXT NOT NULL DEFAULT '',
    platform       TEXT NOT NULL DEFAULT 'github', -- "github" or "gitlab"
    last_scanned   TIMESTAMPTZ,
    created_at     TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (group_id, org_url)
);

-- v0.27.63: collections — admin-curated groups-of-groups for the GUI
-- home page ("Collections" box). Collections join to LIVE user_groups
-- (not frozen repo lists): admin org-groups auto-grow via org scans,
-- so collections stay fresh for free. Placed after users +
-- user_groups per the create-before-reference rule (v0.27.9).
CREATE TABLE IF NOT EXISTS aveloxis_ops.collections (
    collection_id BIGSERIAL PRIMARY KEY,
    name          TEXT NOT NULL UNIQUE,
    description   TEXT NOT NULL DEFAULT '',
    position      INT NOT NULL DEFAULT 0,
    created_by    INT REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED,
    created_at    TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.collection_groups (
    collection_id BIGINT NOT NULL REFERENCES aveloxis_ops.collections(collection_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    group_id      BIGINT NOT NULL REFERENCES aveloxis_ops.user_groups(group_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    position      INT NOT NULL DEFAULT 0,
    PRIMARY KEY (collection_id, group_id)
);

-- v0.27.70: per-user collection stars (the user_repo_stars pattern).
-- Collections are public; a star only affects the STARRER's sort
-- order (starred collections list first for them).
CREATE TABLE IF NOT EXISTS aveloxis_ops.user_collection_stars (
    user_id       INT NOT NULL REFERENCES aveloxis_ops.users(user_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    collection_id BIGINT NOT NULL REFERENCES aveloxis_ops.collections(collection_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    starred_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (user_id, collection_id)
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.client_applications (
    id             TEXT PRIMARY KEY,
    api_key        TEXT NOT NULL DEFAULT '',
    user_id        INT NOT NULL REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED,
    name           TEXT NOT NULL DEFAULT '',
    redirect_url   TEXT NOT NULL DEFAULT ''
);

-- v0.29.82: token holds the SHA-256 hex of the session token, never the
-- token itself (session_tokens.go); a migrate on an older fleet hashes the
-- existing rows once (addSessionTokenHashedColumn).
CREATE TABLE IF NOT EXISTS aveloxis_ops.user_session_tokens (
    token          TEXT PRIMARY KEY,
    user_id        INT NOT NULL REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED,
    created_at     BIGINT,
    expiration     BIGINT,
    application_id TEXT REFERENCES aveloxis_ops.client_applications(id) DEFERRABLE INITIALLY DEFERRED,
    -- 0.29.102 (stage 2c of the admin-console program): the browser
    -- session is a row of kind 'web' (the cookie carries the raw token;
    -- the hash is stored); a Bearer token /auth/token mints from it is kind
    -- 'api' with the session as its parent, and dies with it at sign-out.
    -- A session that merely expires leaves its tokens parentless.
    kind           TEXT NOT NULL DEFAULT 'api',
    -- The partial index on parent_token is migration-built (CONCURRENTLY,
    -- SR-2): idx_user_session_tokens_parent.
    parent_token   TEXT REFERENCES aveloxis_ops.user_session_tokens(token) ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED,
    -- 0.29.113 (ASVS V7.3.1): when a web session was last used (Unix
    -- seconds; NULL until its first use after sign-in), touched at most
    -- once per SessionTouchInterval; a session idle past
    -- web.session_idle_minutes is refused by LookupWebSession.
    last_used_at   BIGINT
);
-- v0.29.82: operator-issued API tokens (api_tokens.go), granted and revoked
-- on the admin page. Each authenticates as its owner (the owner's repository
-- scope) and is counted against its own hourly allowance instead of the
-- per-IP limit. Only the SHA-256 hex of the token is stored. A table born
-- empty on every fleet, so its unique and indexes live here.
CREATE TABLE IF NOT EXISTS aveloxis_ops.api_tokens (
    token_id            BIGSERIAL PRIMARY KEY,
    token_hash          TEXT NOT NULL UNIQUE,
    user_id             INT NOT NULL REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED,
    label               TEXT NOT NULL,
    created_by          INT REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at          TIMESTAMPTZ NOT NULL,
    rate_limit_per_hour INT NOT NULL CHECK (rate_limit_per_hour > 0),
    last_used_at        TIMESTAMPTZ,
    revoked_at          TIMESTAMPTZ,
    revoked_by          INT REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE INDEX IF NOT EXISTS idx_api_tokens_user ON aveloxis_ops.api_tokens (user_id);
CREATE INDEX IF NOT EXISTS idx_api_tokens_created_by ON aveloxis_ops.api_tokens (created_by);
CREATE INDEX IF NOT EXISTS idx_api_tokens_revoked_by ON aveloxis_ops.api_tokens (revoked_by);
-- v0.29.82: the defaults the admin page offers when it grants an API token
-- (one row; the migrate seeds it). Editable on the admin page.
CREATE TABLE IF NOT EXISTS aveloxis_ops.api_token_settings (
    id                          SMALLINT PRIMARY KEY CHECK (id = 1),
    -- v0.29.89: the value lives in capacity_quotas (token_requests_per_hour);
    -- this column is a mirror kept for a rollback to 0.29.82-0.29.88, whose
    -- migrate writes it (writeCapacityQuotasTx keeps it current). Drop it only in
    -- a release no host can roll back below 0.29.89 from.
    default_rate_limit_per_hour INT NOT NULL DEFAULT 1000 CHECK (default_rate_limit_per_hour > 0),
    default_lifetime_days       INT NOT NULL CHECK (default_lifetime_days > 0),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_by                  INT REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE INDEX IF NOT EXISTS idx_api_token_settings_updated_by ON aveloxis_ops.api_token_settings (updated_by);

-- v0.29.89 (summary/53): account capacity. One settings row (the defaults an
-- administrator edits on the GUI's Capacity page), per-account overrides,
-- per-day request counts shared by every api process and kept across
-- restarts, and sign-ups counted per address key (a keyed hash of the IPv4
-- address or IPv6 /64 under a secret that changes every UTC day) with an
-- allowlist of ranges; the address itself only sealed to the operator's
-- offline key, when one is configured.
CREATE TABLE IF NOT EXISTS aveloxis_ops.capacity_settings (
    id                 SMALLINT PRIMARY KEY CHECK (id = 1),
    contact_email      TEXT NOT NULL DEFAULT '',
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_by         INT REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE INDEX IF NOT EXISTS idx_capacity_settings_updated_by ON aveloxis_ops.capacity_settings (updated_by);

-- One row per quota (summary/53 §9): its value and mode, edited on the
-- Capacity page when aveloxis.json says WEB for it.
CREATE TABLE IF NOT EXISTS aveloxis_ops.capacity_quotas (
    name        TEXT PRIMARY KEY,
    allowed     INT NOT NULL CHECK (allowed > 0),
    mode        TEXT NOT NULL CHECK (mode IN ('enforce', 'shadow', 'off')),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_by  INT REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE INDEX IF NOT EXISTS idx_capacity_quotas_updated_by ON aveloxis_ops.capacity_quotas (updated_by);

CREATE TABLE IF NOT EXISTS aveloxis_ops.user_capacity (
    user_id           INT PRIMARY KEY REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED,
    repos_allowed     INT CHECK (repos_allowed > 0),
    requests_per_hour INT CHECK (requests_per_hour > 0),
    requests_per_day  INT CHECK (requests_per_day > 0),
    links_per_day     INT CHECK (links_per_day > 0), -- repo_links_per_day (v0.29.89)
    note              TEXT NOT NULL DEFAULT '',
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_by        INT REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE INDEX IF NOT EXISTS idx_user_capacity_updated_by ON aveloxis_ops.user_capacity (updated_by);

CREATE TABLE IF NOT EXISTS aveloxis_ops.request_counts (
    subject   TEXT NOT NULL,           -- capacity.CountKey: '<kind>:<id>|<quota>', e.g. 'account:12|requests_per_day'
    day       DATE NOT NULL,           -- UTC day
    requests  BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (subject, day)
);
CREATE INDEX IF NOT EXISTS idx_request_counts_day ON aveloxis_ops.request_counts (day);

-- The sign-up quota's daily secret (v0.29.89, operator 2026-10-10): one per
-- UTC day, deleted once its day has passed, so a past day's address keys can
-- no longer be matched to an address by anyone.
CREATE TABLE IF NOT EXISTS aveloxis_ops.signup_key_secrets (
    day    DATE PRIMARY KEY,
    secret BYTEA NOT NULL
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.account_signups (
    signup_id   BIGSERIAL PRIMARY KEY,
    -- HMAC of the IPv4 address or IPv6 /64 under that day's secret; cleared
    -- once its UTC day has passed.
    address_key TEXT,
    -- The full address sealed (age) to the operator's offline public key
    -- (web.signup_escrow_recipient), opened only offline; NULL when no key
    -- is configured; cleared after 365 days (the row with it).
    address_sealed BYTEA,
    user_id     INT REFERENCES aveloxis_ops.users(user_id) ON DELETE SET NULL DEFERRABLE INITIALLY DEFERRED,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_account_signups_key_time ON aveloxis_ops.account_signups (address_key, created_at);
CREATE INDEX IF NOT EXISTS idx_account_signups_user ON aveloxis_ops.account_signups (user_id);
CREATE INDEX IF NOT EXISTS idx_account_signups_time ON aveloxis_ops.account_signups (created_at);

CREATE TABLE IF NOT EXISTS aveloxis_ops.signup_allowlist (
    cidr      CIDR PRIMARY KEY,
    note      TEXT NOT NULL DEFAULT '',
    added_by  INT REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED,
    added_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_signup_allowlist_added_by ON aveloxis_ops.signup_allowlist (added_by);

-- v0.20.4 email-confirmation tokens for the manual-entry email flow.
-- Declared here since v0.27.12 — this table previously existed ONLY as
-- a migrate.go step, so schema.sql undercounted the real database by
-- one table (fresh installs got it from migrate; the declarative
-- schema was incomplete). The migrate.go step remains (idempotent).
CREATE TABLE IF NOT EXISTS aveloxis_ops.email_confirmations (
    token      TEXT PRIMARY KEY,
    user_id    INT NOT NULL REFERENCES aveloxis_ops.users(user_id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    email      TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_email_confirmations_user
    ON aveloxis_ops.email_confirmations (user_id);

-- v0.27.20 per-add approval (summary/15, Option A). The approval unit
-- is the ADDITION of not-yet-tracked content, not the group: known
-- (tracked) repos link into any group instantly; unknown repo URLs and
-- org registrations by non-admins create a pending request an admin
-- decides. URLs are stored as text — UpsertRepo runs at APPROVAL, so a
-- rejected request leaves zero catalog residue. items.repo_id doubles
-- as the processed marker, making an interrupted approval pass
-- resumable (idempotent re-run processes only unstamped items).
-- Placed after users + user_groups (create-before-reference rule).
CREATE TABLE IF NOT EXISTS aveloxis_ops.collection_add_requests (
    request_id    BIGSERIAL PRIMARY KEY,
    user_id       INT NOT NULL REFERENCES aveloxis_ops.users(user_id) DEFERRABLE INITIALLY DEFERRED,
    group_id      BIGINT NOT NULL REFERENCES aveloxis_ops.user_groups(group_id) DEFERRABLE INITIALLY DEFERRED,
    kind          TEXT NOT NULL DEFAULT 'repos',      -- 'repos' | 'org'
    org_url       TEXT NOT NULL DEFAULT '',           -- kind='org' only
    status        TEXT NOT NULL DEFAULT 'pending',    -- pending | approved | rejected
    item_count    INT  NOT NULL DEFAULT 0,            -- denormalized for the admin list
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    decided_by    INT,                                 -- admin user_id; 0 = auto-approved
    decided_at    TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_add_requests_pending
    ON aveloxis_ops.collection_add_requests (status) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS idx_add_requests_group
    ON aveloxis_ops.collection_add_requests (group_id);

CREATE TABLE IF NOT EXISTS aveloxis_ops.collection_add_request_items (
    item_id     BIGSERIAL PRIMARY KEY,
    request_id  BIGINT NOT NULL REFERENCES aveloxis_ops.collection_add_requests(request_id) DEFERRABLE INITIALLY DEFERRED,
    repo_url    TEXT NOT NULL,
    repo_id     BIGINT,          -- stamped when the approval pass processes the item (-1 = unprocessable URL)
    UNIQUE (request_id, repo_url)
);


-- v0.27.38 (summary/18 Phase 1a): worklist of messages rows that were
-- claimed by MORE THAN ONE kind-class under the old two-column arbiter
-- (cross-kind ID collisions — the later writer overwrote the earlier
-- kind's text). `aveloxis heal-messages` refetches both parents per
-- row, deletes the stale cross-kind bridge links, and stamps healed_at.
-- No FK on msg_id on purpose: the worklist is bookkeeping, not data.
CREATE TABLE IF NOT EXISTS aveloxis_ops.message_heal_worklist (
    msg_id      BIGINT PRIMARY KEY,
    captured_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    healed_at   TIMESTAMPTZ
);CREATE INDEX IF NOT EXISTS idx_add_request_items_request
    ON aveloxis_ops.collection_add_request_items (request_id);

CREATE TABLE IF NOT EXISTS aveloxis_ops.refresh_tokens (
    id                   TEXT PRIMARY KEY,
    user_session_token   TEXT NOT NULL UNIQUE REFERENCES aveloxis_ops.user_session_tokens(token) DEFERRABLE INITIALLY DEFERRED
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.subscription_types (
    id             BIGSERIAL PRIMARY KEY,
    name           TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.subscriptions (
    application_id TEXT NOT NULL REFERENCES aveloxis_ops.client_applications(id) DEFERRABLE INITIALLY DEFERRED,
    type_id        BIGINT NOT NULL REFERENCES aveloxis_ops.subscription_types(id) DEFERRABLE INITIALLY DEFERRED,
    PRIMARY KEY (application_id, type_id)
);

-- ============================================================
-- Ops: settings & config
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.augur_settings (
    id             BIGSERIAL PRIMARY KEY,
    setting        TEXT DEFAULT '',
    value          TEXT DEFAULT '',
    last_modified  TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.config (
    id             SMALLSERIAL PRIMARY KEY,
    section_name   TEXT NOT NULL,
    setting_name   TEXT NOT NULL,
    value          TEXT DEFAULT '',
    type           TEXT DEFAULT '',
    UNIQUE (section_name, setting_name)
);

-- ============================================================
-- Ops: GitHub users (affiliation data)
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.github_users (
    login          TEXT DEFAULT '',
    email          TEXT DEFAULT '',
    affiliation    TEXT DEFAULT '',
    source         TEXT DEFAULT '',
    commits        TEXT DEFAULT '',
    location       TEXT DEFAULT '',
    country_id     TEXT DEFAULT ''
);

-- ============================================================
-- Ops: Network weighted tables
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.network_weighted_commits (
    repo_id        BIGINT,
    cntrb_id       UUID,
    weight         FLOAT,
    action_type    TEXT DEFAULT '',
    user_collection TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.network_weighted_issues (
    repo_id        BIGINT,
    cntrb_id       UUID,
    weight         FLOAT,
    action_type    TEXT DEFAULT '',
    user_collection TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.network_weighted_pr_reviews (
    repo_id        BIGINT,
    cntrb_id       UUID,
    weight         FLOAT,
    action_type    TEXT DEFAULT '',
    user_collection TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.network_weighted_prs (
    repo_id        BIGINT,
    cntrb_id       UUID,
    weight         FLOAT,
    action_type    TEXT DEFAULT '',
    user_collection TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

-- ============================================================
-- Ops: Worker history & jobs
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.worker_history (
    history_id     BIGSERIAL PRIMARY KEY,
    repo_id        BIGINT,
    worker         TEXT NOT NULL DEFAULT '',
    job_model      TEXT NOT NULL DEFAULT '',
    oauth_id       INT,
    timestamp      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status         TEXT NOT NULL DEFAULT '',
    total_results  INT
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.worker_job (
    job_model      TEXT PRIMARY KEY,
    state          INT NOT NULL DEFAULT 0,
    zombie_head    INT,
    since_id_str   TEXT NOT NULL DEFAULT '0',
    description    TEXT DEFAULT '',
    last_count     INT,
    last_run       TIMESTAMPTZ,
    analysis_state INT DEFAULT 0,
    oauth_id       INT NOT NULL
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.worker_settings_facade (
    id             INT PRIMARY KEY,
    setting        TEXT NOT NULL DEFAULT '',
    value          TEXT NOT NULL DEFAULT '',
    last_modified  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ============================================================
-- Ops: Fetch log & working commits
-- ============================================================
CREATE TABLE IF NOT EXISTS aveloxis_ops.repos_fetch_log (
    repos_id       INT NOT NULL,
    status         TEXT NOT NULL DEFAULT '',
    date           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_ops.working_commits (
    repos_id       INT NOT NULL,
    working_commit TEXT DEFAULT ''
);

-- ============================================================
-- Useful indexes (aveloxis_data)
-- ============================================================
CREATE INDEX IF NOT EXISTS idx_issues_repo_id ON aveloxis_data.issues (repo_id);
CREATE INDEX IF NOT EXISTS idx_issues_updated_at ON aveloxis_data.issues (updated_at);
CREATE INDEX IF NOT EXISTS idx_pull_requests_repo_id ON aveloxis_data.pull_requests (repo_id);
CREATE INDEX IF NOT EXISTS idx_pull_requests_updated_at ON aveloxis_data.pull_requests (updated_at);
CREATE INDEX IF NOT EXISTS idx_messages_repo_id ON aveloxis_data.messages (repo_id);
-- v0.25.20: the mailing-list projection backfill looks up a body by node_id
-- (= RFC-822 Message-ID); thread-inheritance looks up by thread_root_id.
-- Without these the backfill sequential-scans messages / email_message per row.
CREATE INDEX IF NOT EXISTS idx_messages_node_id ON aveloxis_data.messages (node_id) WHERE node_id <> '';
CREATE INDEX IF NOT EXISTS idx_email_message_thread_root ON aveloxis_data.email_message (thread_root_id) WHERE thread_root_id <> '';
-- v0.25.22: partial indexes so each projection-backfill candidate batch is an
-- index scan over only the still-unprojected rows (email_message_id order)
-- instead of a full seq scan + sort. They shrink as rows are projected.
CREATE INDEX IF NOT EXISTS idx_em_proj_pending_keyed ON aveloxis_data.email_message (email_message_id)
    WHERE msg_class = 'issue_event' AND COALESCE(projected_kind, '') = '' AND linked_external_key <> '';
CREATE INDEX IF NOT EXISTS idx_em_proj_pending_threaded ON aveloxis_data.email_message (email_message_id)
    WHERE thread_root_id <> '' AND COALESCE(projected_kind, '') = '';
-- v0.25.34: FK-side indexes for email_message's projection links. These
-- columns arrived in v0.25.7 (after the v0.22.6/v0.22.7 FK-index audits)
-- and shipped unindexed. Their FKs are NO-ACTION DEFERRABLE, so bulk
-- deletes of issues/PRs/reviews (e.g. `aveloxis dedup-repos`) queue one
-- deferred check per deleted parent row and run them AT COMMIT — each an
-- unindexed sequential scan of email_message. Observed 2026-07-08: an
-- Azure-sized pair spent 18+ minutes inside the `commit` statement.
-- Partial (IS NOT NULL) because most emails carry no projection link;
-- the RI check predicate (col = $1) implies IS NOT NULL, so the partial
-- index serves it.
CREATE INDEX IF NOT EXISTS idx_email_message_linked_issue
    ON aveloxis_data.email_message (linked_issue_id) WHERE linked_issue_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_email_message_linked_pr
    ON aveloxis_data.email_message (linked_pull_request_id) WHERE linked_pull_request_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_email_message_linked_review
    ON aveloxis_data.email_message (linked_pr_review_id) WHERE linked_pr_review_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_issue_events_repo_id ON aveloxis_data.issue_events (repo_id);
CREATE INDEX IF NOT EXISTS idx_pr_events_repo_id ON aveloxis_data.pull_request_events (repo_id);
CREATE INDEX IF NOT EXISTS idx_releases_repo_id ON aveloxis_data.releases (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_info_repo_id ON aveloxis_data.repo_info (repo_id);
CREATE INDEX IF NOT EXISTS idx_contributor_identities_cntrb ON aveloxis_data.contributor_identities (cntrb_id);
-- v0.23.0: contributor_login_history lookups
CREATE INDEX IF NOT EXISTS idx_clh_cntrb ON aveloxis_data.contributor_login_history (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_clh_login ON aveloxis_data.contributor_login_history (login);
CREATE INDEX IF NOT EXISTS idx_commit_parents_cmt ON aveloxis_data.commit_parents (cmt_id);
CREATE INDEX IF NOT EXISTS idx_repo_labor_repo_id ON aveloxis_data.repo_labor (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_deps_libyear_repo_id ON aveloxis_data.repo_deps_libyear (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_deps_scorecard_repo_id ON aveloxis_data.repo_deps_scorecard (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_dependencies_repo_id ON aveloxis_data.repo_dependencies (repo_id);

-- v0.22.6: btree indexes on every FK column pointing at
-- aveloxis_data.contributors(cntrb_id). Cascade (v0.22.1) added
-- the BEHAVIOR — ON UPDATE CASCADE; these indexes make the
-- behavior tractable. Without them, an UPDATE on
-- contributors.cntrb_id (run by `aveloxis migrate-cntrb-ids`)
-- seq-scans every child table for every row in the batch. A
-- large production DB observed a 17-hour stall on batch 1
-- of that migration on 2026-05-17 because 15 of 16 child FKs were
-- unindexed. idx_contributor_identities_cntrb (declared above)
-- covers the 16th column; the 15 indexes below close the gap.
CREATE INDEX IF NOT EXISTS idx_contributor_repo_cntrb_id ON aveloxis_data.contributor_repo (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_contributors_aliases_cntrb_id ON aveloxis_data.contributors_aliases (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_issue_assignees_cntrb_id ON aveloxis_data.issue_assignees (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_issue_events_cntrb_id ON aveloxis_data.issue_events (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_issues_closed_by_id ON aveloxis_data.issues (closed_by_id);
CREATE INDEX IF NOT EXISTS idx_issues_reporter_id ON aveloxis_data.issues (reporter_id);
CREATE INDEX IF NOT EXISTS idx_messages_cntrb_id ON aveloxis_data.messages (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_assignees_cntrb_id ON aveloxis_data.pull_request_assignees (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_commits_author_cntrb_id ON aveloxis_data.pull_request_commits (author_cntrb_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_events_cntrb_id ON aveloxis_data.pull_request_events (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_meta_cntrb_id ON aveloxis_data.pull_request_meta (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_repo_pr_cntrb_id ON aveloxis_data.pull_request_repo (pr_cntrb_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_reviewers_cntrb_id ON aveloxis_data.pull_request_reviewers (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_reviews_cntrb_id ON aveloxis_data.pull_request_reviews (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_pull_requests_author_id ON aveloxis_data.pull_requests (author_id);

-- v0.22.7: btree indexes on the 50 child FK columns identified by
-- the 2026-05-17 audit. Companion to v0.22.7's CASCADE/RESTRICT/
-- DEFERRABLE INITIALLY DEFERRED constraint changes on the same FKs.
-- Indexes must exist before the constraint flip so the new
-- RESTRICT/CASCADE behavior runs against indexed lookups.
-- Grouped by parent table for readability.
--
-- pull_requests(pull_request_id) ← 11 children
CREATE INDEX IF NOT EXISTS idx_pull_request_analysis_pull_request_id ON aveloxis_data.pull_request_analysis (pull_request_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_assignees_pull_request_id ON aveloxis_data.pull_request_assignees (pull_request_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_commits_pull_request_id ON aveloxis_data.pull_request_commits (pull_request_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_events_pull_request_id ON aveloxis_data.pull_request_events (pull_request_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_files_pull_request_id ON aveloxis_data.pull_request_files (pull_request_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_labels_pull_request_id ON aveloxis_data.pull_request_labels (pull_request_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_message_ref_pull_request_id ON aveloxis_data.pull_request_message_ref (pull_request_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_meta_pull_request_id ON aveloxis_data.pull_request_meta (pull_request_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_reviewers_pull_request_id ON aveloxis_data.pull_request_reviewers (pull_request_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_reviews_pull_request_id ON aveloxis_data.pull_request_reviews (pull_request_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_teams_pull_request_id ON aveloxis_data.pull_request_teams (pull_request_id);
-- issues(issue_id) ← 4 children
CREATE INDEX IF NOT EXISTS idx_issue_assignees_issue_id ON aveloxis_data.issue_assignees (issue_id);
CREATE INDEX IF NOT EXISTS idx_issue_events_issue_id ON aveloxis_data.issue_events (issue_id);
CREATE INDEX IF NOT EXISTS idx_issue_labels_issue_id ON aveloxis_data.issue_labels (issue_id);
CREATE INDEX IF NOT EXISTS idx_issue_message_ref_issue_id ON aveloxis_data.issue_message_ref (issue_id);
-- messages(msg_id) ← 3 children
CREATE INDEX IF NOT EXISTS idx_issue_message_ref_msg_id ON aveloxis_data.issue_message_ref (msg_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_message_ref_msg_id ON aveloxis_data.pull_request_message_ref (msg_id);
CREATE INDEX IF NOT EXISTS idx_review_comments_msg_id ON aveloxis_data.review_comments (msg_id);
-- pull_request_reviews(pr_review_id) ← 2 children
CREATE INDEX IF NOT EXISTS idx_pull_request_review_message_ref_pr_review_id ON aveloxis_data.pull_request_review_message_ref (pr_review_id);
-- v0.27.67: msg_id probe for GetMessageHealBatch's review-side
-- LATERAL (and any future msg→review resolution). uq_pr_review_msg_ref
-- leads with pr_review_id, so it cannot serve a bare msg_id seek —
-- without this index the heal-messages batch SELECT filter-scanned
-- 30.5M index entries PER worklist row (measured 1.67s/probe ≈ 10.5
-- days for the 546K-row worklist on a production database, 2026-08-01).
-- NON-partial on purpose: the probe value is a join variable
-- (v0.27.54 lesson — partial predicates can't be proven at plan time
-- for join-variable probes).
CREATE INDEX IF NOT EXISTS idx_pull_request_review_message_ref_msg_id ON aveloxis_data.pull_request_review_message_ref (msg_id);
CREATE INDEX IF NOT EXISTS idx_review_comments_pr_review_id ON aveloxis_data.review_comments (pr_review_id);
-- repos(repo_id) ← 30 children (includes issue_assignees.repo_id)
CREATE INDEX IF NOT EXISTS idx_commit_comment_ref_repo_id ON aveloxis_data.commit_comment_ref (repo_id);
CREATE INDEX IF NOT EXISTS idx_commit_messages_repo_id ON aveloxis_data.commit_messages (repo_id);
CREATE INDEX IF NOT EXISTS idx_dei_badging_repo_id ON aveloxis_data.dei_badging (repo_id);
CREATE INDEX IF NOT EXISTS idx_issue_assignees_repo_id ON aveloxis_data.issue_assignees (repo_id);
CREATE INDEX IF NOT EXISTS idx_issue_labels_repo_id ON aveloxis_data.issue_labels (repo_id);
CREATE INDEX IF NOT EXISTS idx_issue_message_ref_repo_id ON aveloxis_data.issue_message_ref (repo_id);
CREATE INDEX IF NOT EXISTS idx_libraries_repo_id ON aveloxis_data.libraries (repo_id);
CREATE INDEX IF NOT EXISTS idx_lstm_anomaly_results_repo_id ON aveloxis_data.lstm_anomaly_results (repo_id);
CREATE INDEX IF NOT EXISTS idx_message_analysis_summary_repo_id ON aveloxis_data.message_analysis_summary (repo_id);
CREATE INDEX IF NOT EXISTS idx_message_sentiment_summary_repo_id ON aveloxis_data.message_sentiment_summary (repo_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_assignees_repo_id ON aveloxis_data.pull_request_assignees (repo_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_commits_repo_id ON aveloxis_data.pull_request_commits (repo_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_files_repo_id ON aveloxis_data.pull_request_files (repo_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_labels_repo_id ON aveloxis_data.pull_request_labels (repo_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_message_ref_repo_id ON aveloxis_data.pull_request_message_ref (repo_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_meta_repo_id ON aveloxis_data.pull_request_meta (repo_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_review_message_ref_repo_id ON aveloxis_data.pull_request_review_message_ref (repo_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_reviewers_repo_id ON aveloxis_data.pull_request_reviewers (repo_id);
-- 0.29.337: a table born in this release, so its FK indexes are built here on an empty table (SR-2's CONCURRENTLY rule is for tables that already hold a fleet's rows).
CREATE INDEX IF NOT EXISTS idx_pull_request_approvals_repo_id ON aveloxis_data.pull_request_approvals (repo_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_approvals_cntrb_id ON aveloxis_data.pull_request_approvals (cntrb_id);
CREATE INDEX IF NOT EXISTS idx_pull_request_reviews_repo_id ON aveloxis_data.pull_request_reviews (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_badging_repo_id ON aveloxis_data.repo_badging (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_clones_repo_id ON aveloxis_data.repo_clones (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_views_repo_id ON aveloxis_data.repo_views (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_traffic_paths_repo_id ON aveloxis_data.repo_traffic_paths (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_traffic_referrers_repo_id ON aveloxis_data.repo_traffic_referrers (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_traffic_windows_repo_id ON aveloxis_data.repo_traffic_windows (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_traffic_weeks_repo_id ON aveloxis_data.repo_traffic_weeks (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_cluster_messages_repo_id ON aveloxis_data.repo_cluster_messages (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_insights_repo_id ON aveloxis_data.repo_insights (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_insights_records_repo_id ON aveloxis_data.repo_insights_records (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_meta_repo_id ON aveloxis_data.repo_meta (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_sbom_scans_repo_id ON aveloxis_data.repo_sbom_scans (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_stats_repo_id ON aveloxis_data.repo_stats (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_topic_repo_id ON aveloxis_data.repo_topic (repo_id);
CREATE INDEX IF NOT EXISTS idx_review_comments_repo_id ON aveloxis_data.review_comments (repo_id);
CREATE INDEX IF NOT EXISTS idx_topic_model_meta_repo_id ON aveloxis_data.topic_model_meta (repo_id);

-- ============================================================
-- ScanCode Toolkit tables (aveloxis_scan schema)
-- Per-file license, copyright, and package detection results.
-- ScanCode runs every 30 days per repo; previous results are
-- rotated to history tables before each new scan.
-- ============================================================

CREATE TABLE IF NOT EXISTS aveloxis_scan.scancode_scans (
    scan_id              BIGSERIAL PRIMARY KEY,
    repo_id              BIGINT NOT NULL,
    scancode_version     TEXT DEFAULT '',
    files_scanned        INT DEFAULT 0,
    files_with_findings  INT DEFAULT 0,
    scan_duration_secs   FLOAT DEFAULT 0,
    scan_errors          JSONB,
    tool_source          TEXT DEFAULT 'aveloxis',
    tool_version         TEXT DEFAULT '',
    data_source          TEXT DEFAULT 'scancode-toolkit',
    data_collection_date TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS aveloxis_scan.scancode_file_results (
    result_id                        BIGSERIAL PRIMARY KEY,
    repo_id                          BIGINT NOT NULL,
    path                             TEXT NOT NULL DEFAULT '',
    file_type                        TEXT DEFAULT '',
    programming_language             TEXT DEFAULT '',
    detected_license_expression      TEXT DEFAULT '',
    detected_license_expression_spdx TEXT DEFAULT '',
    percentage_of_license_text       FLOAT DEFAULT 0,
    copyrights                       JSONB,
    holders                          JSONB,
    license_detections               JSONB,
    package_data                     JSONB,
    scan_errors                      JSONB,
    tool_source                      TEXT DEFAULT 'aveloxis',
    tool_version                     TEXT DEFAULT '',
    data_source                      TEXT DEFAULT 'scancode-toolkit',
    data_collection_date             TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_scancode_scans_repo_id ON aveloxis_scan.scancode_scans (repo_id);
CREATE INDEX IF NOT EXISTS idx_scancode_file_results_repo_id ON aveloxis_scan.scancode_file_results (repo_id);

-- History tables (must come after their main tables).
CREATE TABLE IF NOT EXISTS aveloxis_scan.scancode_scans_history (
    LIKE aveloxis_scan.scancode_scans INCLUDING ALL
);

CREATE TABLE IF NOT EXISTS aveloxis_scan.scancode_file_results_history (
    LIKE aveloxis_scan.scancode_file_results INCLUDING ALL
);


-- ============================================================
-- Distribution tracking (v0.24.0): evidence that a repo is
-- published via package managers. Two complementary tables:
--
--   repo_distribution           — facts from registries:
--                                 deps.dev, ecosyste.ms,
--                                 GitHub Packages, GitHub
--                                 release assets.
--   repo_distribution_manifest  — intent from the repo:
--                                 well-known manifest files
--                                 (package.json, setup.py, ...)
--                                 with declared package name
--                                 parsed out when possible.
--
-- Both tables are replace-on-rescan with prior snapshots
-- rotated into _history. The headline analysis query is
-- "manifest without registry evidence":
--
--   SELECT r.repo_owner||'/'||r.repo_name,
--          m.manifest_type, m.package_name_declared
--   FROM repos r
--   JOIN repo_distribution_manifest m USING (repo_id)
--   LEFT JOIN repo_distribution d
--     ON d.repo_id = r.repo_id AND d.ecosystem = m.manifest_type
--   WHERE d.distribution_id IS NULL;
-- ============================================================

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_distribution (
    distribution_id     BIGSERIAL PRIMARY KEY,
    repo_id             INTEGER NOT NULL REFERENCES aveloxis_data.repos(repo_id)
                          ON UPDATE CASCADE ON DELETE RESTRICT
                          DEFERRABLE INITIALLY DEFERRED,
    ecosystem           TEXT NOT NULL,
    package_name        TEXT NOT NULL,
    version_count       INTEGER DEFAULT 0,
    first_published_at  TIMESTAMPTZ,
    latest_published_at TIMESTAMPTZ,
    source              TEXT NOT NULL,
    extra               JSONB DEFAULT '{}'::jsonb,
    tool_source         TEXT DEFAULT 'aveloxis',
    tool_version        TEXT DEFAULT '',
    data_collection_date TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, ecosystem, package_name, source)
);

CREATE INDEX IF NOT EXISTS idx_repo_distribution_repo_id
    ON aveloxis_data.repo_distribution (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_distribution_ecosystem
    ON aveloxis_data.repo_distribution (ecosystem);

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_distribution_history (
    LIKE aveloxis_data.repo_distribution INCLUDING ALL
);
-- v0.25.1: the parent's UNIQUE (repo_id, ecosystem, package_name,
-- source) constraint is inherited into the history table by the
-- preceding LIKE clause, which is wrong: history holds many
-- snapshots over time per logical key. The PRIMARY KEY on
-- distribution_id is kept; only the natural-key UNIQUE is dropped.
-- IF EXISTS makes both fresh installs and v0.24.x→v0.25.1 upgrades
-- idempotent.
ALTER TABLE aveloxis_data.repo_distribution_history
    DROP CONSTRAINT IF EXISTS repo_distribution_history_repo_id_ecosystem_package_name_so_key;

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_distribution_manifest (
    manifest_id           BIGSERIAL PRIMARY KEY,
    repo_id               INTEGER NOT NULL REFERENCES aveloxis_data.repos(repo_id)
                            ON UPDATE CASCADE ON DELETE RESTRICT
                            DEFERRABLE INITIALLY DEFERRED,
    manifest_path         TEXT NOT NULL,
    manifest_type         TEXT NOT NULL,
    package_name_declared TEXT DEFAULT '',
    tool_source           TEXT DEFAULT 'aveloxis',
    tool_version          TEXT DEFAULT '',
    data_collection_date  TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (repo_id, manifest_path)
);

CREATE INDEX IF NOT EXISTS idx_repo_distribution_manifest_repo_id
    ON aveloxis_data.repo_distribution_manifest (repo_id);
CREATE INDEX IF NOT EXISTS idx_repo_distribution_manifest_type
    ON aveloxis_data.repo_distribution_manifest (manifest_type);

CREATE TABLE IF NOT EXISTS aveloxis_data.repo_distribution_manifest_history (
    LIKE aveloxis_data.repo_distribution_manifest INCLUDING ALL
);
-- v0.25.1: same rationale as repo_distribution_history above — drop
-- the inherited UNIQUE (repo_id, manifest_path) so a re-scan can
-- rotate the same manifest path into history multiple times without
-- tripping 23505. The PRIMARY KEY on manifest_id survives.
ALTER TABLE aveloxis_data.repo_distribution_manifest_history
    DROP CONSTRAINT IF EXISTS repo_distribution_manifest_history_repo_id_manifest_path_key;


-- ============================================================
-- is_automation_email — the SQL twin of collector.IsAutomationEmail
-- (SR-17: one vocabulary, two enforced spellings, pinned together by
-- TestAutomationEmailSQLParity). TRUE for automated senders: bots
-- ([bot] / noreply / @github.com service addresses), the Apache
-- notification relays (jira@ / jira+<project>@ / git@ / gitbox@
-- apache.org), and any address that IS a registered mailing list
-- (the dev@myfaces.apache.org phantom class — DB-side knowledge the
-- Go predicate cannot carry). Used to gate identity attribution:
-- automation senders must never acquire or match contributor rows
-- (2026-08-31: ungated minting had attributed 83,746 messages to a
-- jira@apache.org phantom contributor). Declared AFTER
-- repo_groups_list_serve; CREATE OR REPLACE keeps every migrate
-- idempotent (and re-applies the attributes below on existing fleets).
--
-- PARALLEL SAFE (v0.29.8): without a marker Postgres defaults a function
-- to PARALLEL UNSAFE, which forced EVERY query calling this one to a
-- serial plan (proparallel = 'u' on both production databases,
-- 2026-09-12; an aveloxis-analytics feature query ran 2.4 h serial).
-- The body only reads its argument and one table, which is exactly
-- what SAFE permits. STABLE, not IMMUTABLE: the list lookup can change
-- between statements. The list clause's lower(rgls_email) is served by
-- idx_rgls_email_lower (migrate.go) — keep the two spellings identical
-- or every call scans the whole list table again.
-- TestSQLFunctionsDeclareParallelMarker / TestAutomationEmailListLookupIsIndexed.
CREATE OR REPLACE FUNCTION aveloxis_data.is_automation_email(addr TEXT)
RETURNS BOOLEAN
LANGUAGE sql STABLE PARALLEL SAFE
AS $$
    SELECT CASE
        WHEN addr IS NULL OR addr = '' THEN FALSE
        WHEN lower(addr) LIKE '%[bot]%' THEN TRUE
        WHEN lower(addr) LIKE '%noreply%' AND lower(addr) NOT LIKE '%users.noreply.github.com%' THEN TRUE
        WHEN lower(addr) LIKE '%@github.com' AND lower(addr) NOT LIKE '%users.noreply%' THEN TRUE
        WHEN lower(addr) IN ('jira@apache.org', 'git@apache.org', 'gitbox@apache.org') THEN TRUE
        WHEN lower(addr) LIKE 'jira+%@apache.org' THEN TRUE
        -- Bugzilla relays (v0.29.0 pre-release, summary/27 B0): the
        -- Go twin is model.IsAutomationEmail; the ledgered phantom
        -- heal reads THIS function, so adding them here catches the
        -- ~4 live bugzilla@ phantoms on the first v0.29.0 migrate.
        WHEN lower(addr) = 'bugzilla@apache.org' THEN TRUE
        WHEN lower(addr) LIKE 'bugzilla-%@apache.org' THEN TRUE
        WHEN lower(addr) LIKE 'bugzilla+%@apache.org' THEN TRUE
        WHEN EXISTS (
            SELECT 1 FROM aveloxis_data.repo_groups_list_serve
            WHERE lower(rgls_email) = lower(addr)
        ) THEN TRUE
        ELSE FALSE
    END
$$;

-- Augur compatibility schema: aveloxis_augur_data
-- ============================================================
-- MUST be at the END of schema.sql — these views reference tables defined above.
--
-- 8Knot and other Augur-era tools use Augur table/column names that differ
-- from Aveloxis conventions. This schema contains ONLY views for tables
-- where column names differ. Tables with identical columns (commits,
-- contributors, repo_groups, etc.) are NOT duplicated here — they resolve
-- via the search_path fallback to aveloxis_data.
--
-- Usage: SET search_path TO aveloxis_augur_data, aveloxis_data;
-- In 8Knot .env (no spaces after comma): AUGUR_SCHEMA=aveloxis_augur_data,aveloxis_data
--
-- This does NOT conflict with existing Augur databases: if someone runs
-- Aveloxis on an existing Augur DB that already has augur_data, they set
-- AUGUR_SCHEMA=augur_data and this schema is never consulted.

CREATE SCHEMA IF NOT EXISTS aveloxis_augur_data;

-- Drop all compatibility views first so column changes don't conflict.
DROP VIEW IF EXISTS aveloxis_augur_data.repo CASCADE;
DROP VIEW IF EXISTS aveloxis_augur_data.repo_info CASCADE;
DROP VIEW IF EXISTS aveloxis_augur_data.issues CASCADE;
DROP VIEW IF EXISTS aveloxis_augur_data.pull_requests CASCADE;
DROP VIEW IF EXISTS aveloxis_augur_data.releases CASCADE;
DROP VIEW IF EXISTS aveloxis_augur_data.message CASCADE;

-- repo (singular table name + repo_language column alias)
CREATE OR REPLACE VIEW aveloxis_augur_data.repo AS
SELECT *, primary_language AS repo_language FROM aveloxis_data.repos;

-- repo_info (star_count → stars_count, watcher_count → watchers_count)
CREATE OR REPLACE VIEW aveloxis_augur_data.repo_info AS
SELECT *,
    star_count AS stars_count,
    watcher_count AS watchers_count
FROM aveloxis_data.repo_info;

-- issues: column renames + timestamps cast to TIMESTAMP (no tz).
CREATE OR REPLACE VIEW aveloxis_augur_data.issues AS
SELECT
    issue_id, repo_id, platform_issue_id,
    issue_number,
    issue_number AS gh_issue_number,
    platform_issue_id AS gh_issue_id,
    node_id, issue_title, issue_body, issue_state, issue_url, html_url,
    reporter_id,
    closed_by_id,
    closed_by_id AS cntrb_id,
    pull_request, pull_request_id,
    created_at::timestamp AS created_at,
    updated_at::timestamp AS updated_at,
    closed_at::timestamp AS closed_at,
    due_on::timestamp AS due_on,
    comment_count,
    tool_source, tool_version, data_source,
    data_collection_date::timestamp AS data_collection_date
FROM aveloxis_data.issues;

-- pull_requests: column renames + timestamps cast to TIMESTAMP (no tz).
CREATE OR REPLACE VIEW aveloxis_augur_data.pull_requests AS
SELECT
    pull_request_id, repo_id, platform_pr_id,
    platform_pr_id AS pr_src_id,
    node_id,
    pr_number,
    pr_number AS pr_src_number,
    pr_url, pr_html_url, pr_diff_url, pr_title, pr_body, pr_state, pr_locked,
    author_id,
    author_id AS pr_augur_contributor_id,
    author_association, meta_head_id, meta_base_id, merge_commit_sha,
    created_at::timestamp AS created_at,
    created_at::timestamp AS pr_created_at,
    updated_at::timestamp AS updated_at,
    closed_at::timestamp AS closed_at,
    closed_at::timestamp AS pr_closed_at,
    merged_at::timestamp AS merged_at,
    merged_at::timestamp AS pr_merged_at,
    tool_source, tool_version, data_source,
    data_collection_date::timestamp AS data_collection_date
FROM aveloxis_data.pull_requests;

-- releases: column renames + timestamps cast to TIMESTAMP (no tz).
CREATE OR REPLACE VIEW aveloxis_augur_data.releases AS
SELECT
    release_id, repo_id, release_name, release_description, release_author,
    release_tag_name, release_url,
    created_at::timestamp AS created_at,
    created_at::timestamp AS release_created_at,
    published_at::timestamp AS published_at,
    published_at::timestamp AS release_published_at,
    updated_at::timestamp AS updated_at,
    updated_at::timestamp AS release_updated_at,
    is_draft, is_prerelease, tag_only,
    tool_source, tool_version, data_source,
    data_collection_date::timestamp AS data_collection_date
FROM aveloxis_data.releases;

-- message (Augur uses singular "message", Aveloxis uses plural "messages")
CREATE OR REPLACE VIEW aveloxis_augur_data.message AS
SELECT * FROM aveloxis_data.messages;

-- ============================================================
-- 0.29.122 (summary/63 §8): the API's re-warm list, so a restart forgets
-- nothing. One row per cached answer visitors asked for again (or a request
-- loaded at start and not yet replayed): the request URI of a cached route of
-- that repository and its last computation cost, which orders the replays.
-- Written only by `aveloxis api` (SavePageCacheReplay, a difference per
-- re-warm pass); a hint, not data — the re-warm drops a row whose repository
-- or route is gone. Born empty on every fleet, so its key is here.
CREATE TABLE IF NOT EXISTS aveloxis_ops.page_cache_replay (
    repo_id     BIGINT NOT NULL,
    uri         TEXT NOT NULL,
    cost_ms     BIGINT NOT NULL DEFAULT 0 CHECK (cost_ms >= 0),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (repo_id, uri)
);
