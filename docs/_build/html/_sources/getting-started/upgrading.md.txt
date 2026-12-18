# Upgrading

How to move an existing deployment from any earlier release to the
current one — and, just as important, which repairs `aveloxis migrate`
does **not** do for you.

## The four steps

Every upgrade is these four steps, in this order, on the primary host:

```bash
# The git checkout of this repository
AVELOXIS_SRC=/path/to/aveloxis
# 1. The new binary. Running processes keep the old one until restarted.
cd "$AVELOXIS_SRC" && go install ./cmd/aveloxis && aveloxis version
# Every step this database still needs, oldest first, and the migrate for step 3.
# Read it now, before step 3 moves the stamp. Then run the checks each block lists
# before its stop step, oldest first: they read the database of the running release.
aveloxis deploy-checklist --pending
# 2. Nothing runs against the schema while it changes.
aveloxis stop all
# 3. The schema. Run a plain aveloxis migrate instead when the checklist asks for one,
# which it does for a release that changed a view definition.
aveloxis migrate --skip-views
# Then the checks, heals and audits of every block in the checklist, oldest first.
# Then record that they ran.
aveloxis ack-deploy
# 4. Serve, web and api. Then any step the checklist says needs the running release.
aveloxis start all
```

`deploy-checklist --pending` reads this database's last **acknowledged**
deploy and its schema stamp and prints the range `aveloxis start serve`
enforces — the same computation, not a copy of it: every release after the
acknowledged one; from the stamp, its own block included, when no deploy
was ever acknowledged (the stamp release's steps were never acknowledged
either) or when the stamp is *behind* the acknowledgement (one recorded
after a migrate that did not complete — the stamp is the evidence); and the
new binary's own steps when there is neither, or when the acknowledgements
cannot be read, which it says. A database from before v0.29.0 has no
`deploy_ack` table and counts as never acknowledged: its range starts at
the stamp. When the stamp is current and this release's steps are
acknowledged (or it has none), it prints `nothing pending` — only then: a
missing, unreadable or malformed stamp prints the steps, saying why first,
and so does a fresh install with no collected data yet.
Otherwise it ends by naming the migrate step 3 runs. It reads the database in
`aveloxis.json` (`--config` for another) and changes nothing. Versions
compare as numbers (0.29.9 is before 0.29.10).

When more than one release in the range has deploy steps, `deploy-checklist
--pending` (and `--since`) prints a header before the blocks: stop, migrate and start **once**,
not once per block, with the strongest migrate any block asks for (a plain
`aveloxis migrate` if any block needs it and no later release in the range
lifts it — 0.29.61 lifts 0.29.60's, for example, because it moved the
supply-chain views out of the 8Knot batch — otherwise `--skip-views`) —
that is the migrate step 3 runs, and the one the start gate's refusal names.
When the header names `--skip-views` although an older block in the range
asks for a plain migrate, a line under it says which later release lifts
that block's instruction.
The header's sequence ends with `aveloxis ack-deploy`, then `aveloxis start
all`, as the steps above do. Consecutive releases print as one block labelled
with the range they cover when each later release says everything the one
before it does: it only prepends notes, adds steps, turns its migrate into a
plain one, or replaces a step it supersedes. A plain migrate an earlier
release in the block needs is carried onto the later block with the check
after it, unless a later release in the range lifts it. Each block's own stop,
migrate and start lines are covered by the four steps; its checks, heals and
audits are not. A block lists first the checks to run before its stop step:
they read the running release's database, so run them before step 2, every
block's, oldest first. The rest run in step 3, after the migrate, oldest
first; a step that needs the running release (such as `adopt-forge-id` or the
approvals page) runs after step 4.
A `--since` value that is not a version (dotted numbers such as `0.29.64`)
is an error and exits non-zero, rather than printing an empty list.

`aveloxis ack-deploy` belongs to step 3. When the new binary's release has
deploy steps, `aveloxis start serve` (and `start all`) asks at a terminal
whether they were completed and, without a terminal — a script, systemd,
an SSH command — **refuses to start** until they are acknowledged. Run it
after the heals, not before: it records that the steps ran. The gate is
`aveloxis start`'s: a systemd unit runs `aveloxis serve` directly, which
migrates at its own start with no gate, so under systemd run the ladder
by hand and start the target last ([Production Deployment](deployment.md#11-upgrading)). If the schema
stamp cannot be read, `--pending` says so and starts the range from the
acknowledgements (the new binary's own steps if there are none); the
section below says how to find the version you are
coming from, and `aveloxis deploy-checklist --since <version>` prints the
steps after it.

`--skip-views` skips only the 8Knot materialized-view batch (hours at
fleet scale); everything else — the schema, the ledgered backfills,
the three supply-chain views (since 0.29.253) — runs either way (v0.29.61). `aveloxis
refresh-views` is not one of the four steps: a release whose heals fed a
materialized view lists it in its own checklist (the "standard ladder"
below shows where it sits when a release asks for it). Since v0.29.68 `web`,
`api` and the scancode worker **refuse to start** while the schema stamp
is behind their binary, naming the migrate, instead of serving queries
against columns the schema does not have yet; and `aveloxis start serve`
prints the deploy steps of every release since the last acknowledged one,
oldest first, under the same once-only header and with the same collapsing
of blocks as `deploy-checklist --pending`, not only the current
version's. Neither web nor api ever migrates. The
sections below are the detail behind step 3.

## The two halves of an upgrade

1. **`aveloxis migrate`** applies every schema change and every one-shot
   SQL backfill between your old version and the new one. It is
   idempotent and safe to re-run. Since v0.28.4 the expensive one-shot
   data steps record their completion in
   `aveloxis_ops.migration_ledger`, so a later migrate is seconds — only
   the first migrate across a large version gap pays the full walk.
2. **Operator-run heal commands** repair data the migrate cannot: they
   call the GitHub/GitLab APIs, run for hours at fleet scale, or need a
   judgment call (merging duplicate repositories, for example). They are
   deliberately *not* migrations. The table further down lists every one
   with the release that introduced it, so you can skip the ones that
   predate the version you are coming from.

Find the version you are coming from before you start — it decides
which rows of that table apply:

```sql
SELECT schema_version FROM aveloxis_ops.schema_meta;
```

If that fails with `relation "aveloxis_ops.schema_meta" does not exist`,
the database predates v0.14.5 (the release that introduced the stamp).
Every row of the table below applies to it — the earliest entry is
v0.23.6 — so you do not strictly need the exact version, but the binary
that last wrote data tells you where you were: `aveloxis serve` migrates
at startup, so the newest `tool_version` on collected rows is the last
binary that migrated the schema:

```sql
SELECT tool_version
FROM aveloxis_data.repo_info
ORDER BY data_collection_date DESC NULLS LAST, repo_info_id DESC
LIMIT 1;
```

## The standard ladder

```bash
# The git checkout of this repository
AVELOXIS_SRC=/path/to/aveloxis
cd "$AVELOXIS_SRC" && go install ./cmd/aveloxis
# Confirm the new binary.
aveloxis version
# The exact steps this database needs: follow them where they differ from these.
aveloxis deploy-checklist --pending
# Stops serve, web and api, and cleans stale pidfiles.
aveloxis stop all
# Schema and ledgered backfills. Skips the materialized views.
aveloxis migrate --skip-views
# ... operator-run heals from the table below, in order ...
# Refresh the data of the materialized views. Slow. Use --set 8knot or --set supply-chain
# for one set, and add --aggregates for the dm_ tables.
aveloxis refresh-views
# Record that the steps ran. A non-interactive start serve refuses without it.
aveloxis ack-deploy
aveloxis start all
```

`refresh-views` refreshes each view's **data**; it does not change a view's
**definition**. A release that changes a view definition needs one plain
`aveloxis migrate` (without `--skip-views`), which drops and re-creates the
views from the new definitions; `serve` never does it at startup. v0.29.57 is
such a release (`explorer_libyear_summary`'s definition now orders unknown
repositories last): its deploy checklist (in the range `aveloxis deploy-checklist --pending` prints) uses a
plain `aveloxis migrate` in place of the `--skip-views` step above, then
checks that the new definition is in place. That check matters because the
migrate only logs a WARN (`materialized view creation had errors`) when the
views fail to re-create, and still exits 0 with the old definitions in place.
Since v0.29.68 the build enforces the rule: `matviews.sql` is pinned by
digest, and a change to it fails the test suite until the release shipping
it is named and that release's checklist carries the plain migrate.

Run `aveloxis migrate` explicitly rather than letting `aveloxis serve`
migrate at startup: `web` and `api` never migrate and (since v0.29.68)
refuse to start while the schema stamp is behind their binary, and (since v0.27.131) `serve` trusts the
schema-version stamp and skips the migration walk entirely once it
matches — so after any *hand* edit to the schema, run `aveloxis migrate`
once. Verify the stamp matches the binary afterwards:

```sql
SELECT schema_version FROM aveloxis_ops.schema_meta;   -- equals `aveloxis version`
```

## What to watch for in the migrate output

**0.30.2: a GraphQL answer with no data is an error, not an empty result. No schema change, no configuration change; `aveloxis migrate --skip-views`.**

- **What changed.** A GitHub GraphQL answer that carries no data at all (`data` null or absent), an empty `data` object, or a null `repository` or `user` that another key comes before, is now one failed request (the log says `graphql data is null or absent`, `graphql data is an empty object`, `graphql data.repository is null` or `graphql data.user is null`), as a null `repository` first in the answer already was since 0.29.334. Before, such an answer was read as an empty result: a listing read it as complete, and the contributor activity sweep read every account of the chunk as having no activity. The parser now reads the top-level keys of the answer up to the first `repository` or `user` that answered, instead of only the first key.
- **How often.** One case is ordinary: GitHub answers with errors and no data when it rejects a query before running it, for example one that names a field GitHub has since removed. The `graphql per-path errors` warning just before carries GitHub's message. The other shapes break the GraphQL specification and have not been seen.
- **GitLab's events feed is unchanged.** It still stops at its offset limit and warns, by decision: failing the job there would fail every full collection of a large project on every cycle.
- **Nothing to run by hand** beyond the usual four steps.

**0.30.1: built with Go 1.27.5. No schema change, no configuration change; `aveloxis migrate --skip-views`.**

- The binary is built with Go 1.27.5 (`go.mod`'s `toolchain` line). Go 1.27.0 to 1.27.4 carry six published vulnerabilities in the standard library that Aveloxis reaches (`net/http` and HTTP/2, `mime/multipart`, `encoding/json`: GO-2026-7037, GO-2026-7038, GO-2026-7039, GO-2026-7049, GO-2026-7051, GO-2026-7052), all fixed in 1.27.5. The Go 1.26.12 that 0.30.0 was built with is not affected; the move puts CI, the container build and developer machines on one fixed release.
- The minimum Go is unchanged (1.26, `go.mod`'s `go` line). `go install ./cmd/aveloxis` with an older Go downloads the 1.27.5 toolchain by itself. With `GOTOOLCHAIN=local` the local Go builds the binary: on a host that builds this way with Go 1.27, install 1.27.5 or later first (`go version`).
- `govulncheck ./...` reports nothing for a build with Go 1.26.12, and nothing for a build with Go 1.27.5.
- Nothing to run by hand beyond the usual four steps.

**0.30.0: collection integrity. The user release of 0.29.334 to 0.29.339; no step of its own beyond theirs.**

- **What this release is.** Six parts were built and are released together as 0.30.0. Their entries below, 0.29.334 to 0.29.339, hold the detail and the steps; `aveloxis deploy-checklist --pending` prints the steps your database still needs, oldest first.
- **A collection that did not finish says so.** A listing that stops part-way fails its job and the same window is listed again, where it used to succeed on what it had (0.29.334). Rows that were collected and could not be written are counted and recorded on the job (0.29.335). `aveloxis collect` exits non-zero when a target failed (0.29.336).
- **GitLab.** Merge request approvals are stored per approver in their own table, and project events are stored for issues and merge requests (0.29.337). gitlab.com's limits of 100 requests a minute and 5,000 an hour are paced (0.29.338; one optional key, `collection.gitlab_max_requests_per_hour`).
- **Less wasted work, fewer silent gaps.** One failed pull request batch no longer triggers a walk of the whole history, and a null answer from GitHub is no longer stored as "no contributor activity" (0.29.339).
- **New in 0.30.0 itself.** The hourly GitLab count applies by default only on gitlab.com: a self-hosted GitLab server gets none unless `collection.gitlab_max_requests_per_hour` is set to its limit. The contributor-history log line for a halved window (`subdividing window`) carries `reason` (`too_expensive`, `unanswered` or `transient`) and the error.
- **Upgrading.** Always the four steps at the top of this page: the start refuses a binary that is ahead of the database's version stamp, so even a release with no schema change needs its migrate. From 0.29.337 or later that migrate is `aveloxis migrate --skip-views`; the checklist still prints its usual checks, and `aveloxis ack-deploy` is still needed. From an earlier release the checklist names a plain `aveloxis migrate` where 0.29.337 needs one.

**0.29.339: one failed pull request batch no longer triggers a walk of the whole history, and a null answer to a contributor history query is no longer read as "no contributor activity". No schema change, no configuration change; `aveloxis migrate --skip-views`.**

- **Automatic full recollection is narrower.** Since v0.18.24 a GraphQL pull request batch error made the next cycle collect the repository from the beginning. For an incremental collection that walk fetched nothing extra: the job fails, `last_collected` does not advance, and the next cycle lists the same window and fetches the same pull requests and their children again. The flag is now set only where the next ordinary cycle would not return to the failed work: a full collection, gap fill, and a GitLab repository on a host that is not the configured instance. A repository whose flag is already set keeps it until its next successful collection.
- **Contributor history.** GitHub can answer a history query with a null where the account or its contributions should be. That was read as "no activity" and the contributor was marked as done until the next re-audit (about 90 days by default, `collection.activity_history_cooldown_days`). Now only an answer GitHub gives about the account itself marks the contributor as done: `NOT_FOUND` for a deleted or renamed account, or `FORBIDDEN`. A wide window that comes back null with no error on the account itself is fetched again in halves, as a window that is too expensive already was. Any other null answer is a failed fetch: nothing is stored, and the contributor is tried again after the failure cooldown (24 hours). Contributors already marked this way are fetched again at their next re-audit.
- **Mailing lists (lore public-inbox).** The archive clone refuses an inbox name that is not one plain path segment, cannot read its URL as an option, and fails instead of waiting at a credential prompt.
- **Welcome e-mail.** With no `mail.site_url` the e-mail no longer prints "Sign in: (your Aveloxis site URL)"; the line is left out.
- **Documentation.** Corrected: the staging flush size and table columns, what one-shot `collect` does, which commits get an author resolved (GitHub only), the restart procedure (it no longer suggests truncating staging, which discards fetched data), the breadth and dashboard intervals, the `--workers` default, and the wording on GitHub and GitLab parity and on repositories that are gone. New for contributors: a walkthrough of one issue from the forge to its rows, and a review lens on partial reads.
- **Nothing to run by hand** beyond the usual four steps.

**0.29.338: GitLab's limits of 100 requests a minute and 5,000 an hour are paced. No schema change; `aveloxis migrate --skip-views`. One new, optional configuration key.**

- GitLab: gitlab.com allows each user 100 requests a minute and 5,000 an hour (in force since 2026-10-19). Aveloxis already stopped a key at 15 requests remaining in the minute and waited for the reset, but it could lose count and run into the limit: one small project was refused 68 times in a 100-minute collection. gitlab.com's counter lasts 60 seconds from the first request of its window, and its servers name two different reset times for it: most name the next clock minute, a few name the real end. The key pool treated a different reset as a different window and ignored or misread those answers.
- GitLab, the minute: while the reset a key is waiting for has not passed, every answer may lower the key's balance and none may raise it, and the key waits for the latest reset named. When that reset has passed, one request is sent on the key and the others wait for its answer, which says what the key holds.
- GitLab, requests at once: no more requests than the pool's buffer (15) are in flight on one GitLab key. Before, there was no per-key ceiling, so many workers could take the same key while its last few requests were unanswered. This applies to any GitLab instance, including a self-hosted one with higher limits: one key there carried up to `collection.github_max_inflight` (40) requests at once and now carries 15. The start-up line `API key pool admission` shows the value as `gitlab_max_inflight_per_key`.
- GitLab, the hour: new key `collection.gitlab_max_requests_per_hour`. When `gitlab.base_url` is gitlab.com the default is `5000`, its limit. For any other GitLab server there is no hourly count unless you set the key to that server's limit. No response header carries the hourly limit, so the pool counts the requests it sends on each key over the last 60 minutes and stops the key at the limit less the buffer (4,985) until its oldest counted requests are an hour old. Set it to your instance's or plan's limit if that differs; a negative value turns the hourly count off. The count is this process's own and is kept for each key: it starts empty at each start, it does not see other programs using the same token, and two tokens of one GitLab user are counted apart although gitlab.com counts them together. A value of 16 or less leaves one request an hour for each key and is warned about at start. The start-up line shows the value as `gitlab_max_requests_per_hour`; while a request waits for the hourly count, the log says `API keys are held by the hourly request cap` with the time it waits until, and says it again each time that wait has moved by a minute or more.
- Refusals are now rare, not impossible, and a 429 is obeyed as before: the key rests for the `Retry-After` and the request is sent again after it. Known cases in which gitlab.com can still refuse a few requests: just after a restart (the new process does not know what the old one sent), when requests fail in transport after gitlab.com counted them, when an answer arrives long after it was counted or carries no rate-limit headers, and when something else uses the same token or the same GitLab user.
- Both forges: the log line of a 429 that carries `Retry-After` (`rate limited`, `graphql 429 rate limited`) has `limiter`, `limit`, `remaining`, `observed`, `reset` and `retry_after`, as the forge sent them. On gitlab.com the limiter of the per-minute limit is `burst_traffic_per_user_free_plan`.
- Expect 85 to 99 GitLab requests for each key in each window, and no more than 4,985 in any 60 minutes with the default. A window is a little over a minute when its requests go out in a few seconds (many workers). A key that reaches its 15 remaining after its window has crossed a clock minute waits for the following clock minute, so a collector that takes about a minute to send a window's requests gets a window about every two minutes, and one that takes 30 to 50 seconds gets a long wait of that kind every few windows (at 50 seconds: about 62, 62, 62 and then 110 seconds). A key that never pauses otherwise is therefore held by the hourly count for up to about ten minutes in each hour (4,985 requests take about 50 minutes at 99 a minute and about 59 at 85).

**0.29.337: GitLab events and approvals. One new table, two data steps that run once; no configuration change. A plain `aveloxis migrate` where the 8Knot views are read, `--skip-views` otherwise.**

- GitLab: issue and merge request events are collected. Before, none was ever stored: the decoder read `action`, `state` and `user`, and GitLab's project events carry `action_name`, `author` and `target_iid`. Stored are opened, closed, merged and approved. The feed names a merge `accepted`, which is stored as `merged` so that one name counts merges on both forges; it names a reopen `opened`, which is stored as that. An issue changed through GitLab's work-item path is included (the feed is read unfiltered, once, because its `target_type=issue` filter leaves those out). gitlab.com offers no next page on this feed past about 10,000 entries, and comments and pushes are in the feed too and count against that. The collection stops there and says so in one WARN that names the repository and the oldest entry it reached (`GitLab's events feed serves no more than its offset limit in one listing, and this walk ended at it`). So a first collection of a project with a longer feed stores only its most recent events, and the older ones are not asked for again by later collections; an incremental collection loses events only when more than about 10,000 feed entries arrived since two days before the last one. Label, assignee and milestone changes are not in the feed and are not collected yet.
- GitLab: an incremental collection asks the events feed from two days before its last collection and keeps what is at or after that time. GitLab's `after` filter excludes the day it names, judged in the server's time zone, so the rest of that day was skipped.
- GitLab: approvals are stored in the new table `aveloxis_data.pull_request_approvals`, one row per approver with the approval time. Before, they were stored as reviews with a platform id of 0, and the unique key on that id kept one per merge request, the last approver collected.
- API clients: for a GitLab repository, the contributor lists, the `reviews` count of the top contributors and the retention series now include approvals, and they show no reviews between the migrate and the repository's next full collection. Answers that read issue and merge request events (the contributors of a window with its affiliation and coverage counts, the `contributors` metric series, and the `issues-active` route, whose series was empty) change for GitLab repositories as their events are stored for the first time. The 8Knot views that list actions gain GitLab rows from those events at their next refresh, with or without the plain migrate.
- Reports: a GitLab approval counts as an approving review in the contribution and retention queries and in three of the 20 8Knot materialized views (`explorer_contributor_actions`, `explorer_contributor_recent_actions`, `explorer_cntrb_per_file`). The view definitions change, which only a plain `aveloxis migrate` applies; it re-creates the whole 8Knot view set, the same work as the weekly rebuild. A deployment where nothing reads those views can migrate with `--skip-views`: the views then keep their old definitions until a later plain migrate, and nothing else is affected.
- Data step, once: the migrate removes the GitLab review rows stored with platform id 0 (they cannot be converted: each holds the last approver seen and no time) and the all-empty review rows a null node left before 0.29.334. A review comment linked to such a row keeps its text and loses the link.
- The migrate flags every GitLab repository that has been collected for one full collection, once, so its approvals and events are read: nothing to run, provided the migrate runs with every process stopped, as the deployment steps have it (a `serve` left running clears the flag of each repository it was collecting when it finishes it, and an older `serve` would collect the rest with the old code). A full collection reads every issue, merge request, comment and per-merge-request child again through the API; the other phases of a collection (the clone update, the analysis, the SBOM and the vulnerability scan) run as on any collection, and the flag adds nothing to them. Each repository takes it at its next scheduled collection: within one recollection interval, or that interval times `collection.archived_recollect_multiplier` for an archived repository; `aveloxis prioritize` with a URL brings one forward. These full collections share each GitLab key's limits (on gitlab.com 100 requests a minute and 5,000 an hour), and a GitLab collection that is waiting for its key holds its worker: on a deployment with many GitLab repositories and few GitLab keys, expect collection of every forge to be slower until they are through; more GitLab keys shorten it. Until a repository has been collected again it shows no reviews. A repository that is no longer collected (gone and sidelined) is not flagged and keeps none. To repeat a full collection later, use `aveloxis recollect` with the URL while that repository is not being collected: a flag set during a collection is cleared when the collection completes.
- An approval is attributed to its contributor as it is written: by the contributor the collection resolved, else by the forge identity of the approver's numeric user id (`contributor_identities`, on the repository's platform), else by the contributor the row already had for that approver. `aveloxis backfill-identities` covers the approvals table too, for an approval whose identity arrived only afterwards.
- A staged review that carries no platform id is not stored and is counted in the collection's completion line (`reviews_without_id`): rows staged by the earlier release can still be waiting when this one starts.

**0.29.336: `collect` reports failure in its exit code; unreadable manifests are said. No schema change, no configuration change; `aveloxis migrate --skip-views`.**

- CLI: `aveloxis collect` exits with status 3 when any repository it was given failed: it could not be stored, its collection returned an error, or its collection recorded errors. It works through every URL first, and the error names each failed URL with its reason. Before, it exited 0 for these. A script that reads the exit code will now see those failures. Status 1 is unchanged: `collect` could not run at all (no API keys, an unreachable database, a schema behind the binary).
- Data test: so that the new exit code does not end a run before its diff, a side whose `collect` reports a failed repository (status 3) is logged, recorded in `<work-dir>/collect-exits.json` and named in the report, and the diff is still written. Any other failure of `collect` stops the run, as before. No run was lost this way before: `collect` exited 0 until this release. A failed migrate or add-repo, and a collect that could not be started, still stop the run.
- Analysis: when manifest files of a repository could not be read or parsed, the dependency name inventory logs one warning per repository and run, with how many and one example. Such files contribute nothing to its counts; the pass that reads versions already warned for each unparsable file, and this is the inventory's summary, plus the only report of an entry that could not be read. What is stored does not change.
- Troubleshooting has a section for the new warning.

**0.29.335: what was collected and not written is recorded; prioritize leaves a running collection alone. No schema change, no configuration change; `aveloxis migrate --skip-views`.**

- Collection: when the lookup of an event's or a comment's parent issue or pull request fails (a lost connection, a timeout), the row is a failed row: logged, counted, and recorded on the job. Before, the lookup's failure was read as "the parent is not stored" and the row was dropped with no log line and no count. A review comment whose review cannot be looked up is still stored without its review link, as before, and that is now logged and counted as a child write.
- Collection: a successful job's `last_error` now records what it fetched and could not store, as `collected but not written` with counts of staged rows, child writes (labels, assignees, reviewers, reviews, commits, files, branch data) and commit rows. The job still succeeds. Before, these were counted in the log only. Both monitors mark any row that has a `last_error`, so such a row shows the error mark although its job succeeded.
- Collection: a pull request batch error anywhere among a job's errors arms the full recollect of the next cycle (narrowed in 0.29.339, above: a full collection or gap fill only). Before, only the first recorded error was read.
- Collection: the per-item REST fetch that rescues a single pull request no longer stores a partial list of labels, assignees or reviewers when their listing errors part-way; the stored rows are left as they are and one warning names the pull request and what could not be read.
- Queue: `aveloxis prioritize`, the monitor's `POST /api/prioritize/{repoID}`, the API's prioritize route and the web monitor's Boost button no longer take a repository away from the worker that holds its queue row. Nothing is changed on such a row: the command prints `boost failed. repository already collecting data` and exits 0, the two JSON endpoints answer `409` with `repository already collecting data`, and the web page returns to the monitor. Boost it again when that collection has finished. Before, a second worker could start on the same repository. A row held by a worker that has died is released by the scheduler's stale-lock recovery, not by prioritize.
- Logging: the `processing complete` line carries `failed_child_writes` and `absent_parents`; a failed read of the host name, of a caller's stars in repository search, and of a leftover-staging row are logged or returned where they were dropped.
- Troubleshooting has a section for the new `last_error` line.

**0.29.334: a listing that stops part-way fails its job. No schema change, no configuration change; `aveloxis migrate --skip-views`.**

- Collection: a job whose listing stops part-way now fails, keeps the rows it read, and lists the same window again on its next cycle. Before, it succeeded and an incremental collection never listed the rest. This covers GitHub's combined issue and pull request listing erroring after some issues, a cursor that does not advance, a GitLab `X-Next-Page` that is not a page number, and a next-page link that names the page just read. Expect a small number of jobs that used to succeed to fail once and recover.
- Collection: a GitHub GraphQL answer with no repository under it was read as an empty result. It is an error now: on the first page of the issue listing, and on any page of the pull request listing, the collector lists through REST instead; on a later page of the issue listing, or in a pull request batch, the job fails. The batch is not split and its items are not fetched one by one.
- Collection: when the combined listing fails in its pull request half only, the issues are kept and the pull requests are listed through REST, as before. When it delivers no issues at all, the repo-wide comment listing now runs; before, it was skipped by configuration and that window's issue comments were not collected.
- Collection: a connection node GitHub answers as `null` is dropped when the response is read. Before, it was stored as a row with a platform id of 0 and nothing else (seen on pull request reviews). Rows of that shape stored by earlier releases are left in place by this part (0.29.337, above, removes them).
- Collection: on a large repository, a programming error in one of the parallel listing workers now fails the job; it used to be logged and the job succeeded without that worker's share.
- Collection: a per-item listing of labels, assignees or reviewers that errors part-way leaves the stored rows of that item alone. Before, the partial list replaced them. One warning per repository reports the count. These per-item listings run in the `"rest"` modes, for every GitLab issue, and in the open-item refresh and the gap fill of issues.
- Both forges: the `since` time of every incremental request is sent in UTC. A collector whose process runs in a zone east of UTC sent an offset the forge misread, and GitLab's two date-only filters used the local day.
- Rate limits: a `Retry-After` is still obeyed in full and is not bounded. The largest wait each host has asked for is logged (`Retry-After high-water mark`), once at INFO and then at WARN each time a host exceeds it.
- Troubleshooting has a section for the new failure lines.

**0.29.333: a test cleanup and a testing rule. No schema change, no configuration change; `aveloxis migrate --skip-views`.**

- Tests: `TestSenderResolvePassCoolsDownANoIdentitySender` deletes the linked contributor's identity row before the contributor (`ON DELETE RESTRICT`) and reports a refused delete, so the Nightly race-stress run no longer fails it on every `-count` repeat after the first. `docs/contributing/testing.md` states the rule.
- No behaviour change.

**0.29.332: an advisory whose range events are reordered owes a re-link. No schema change, no configuration change; `aveloxis migrate --skip-views`.**

- **Advisory re-links.** A fetched advisory stored again with a range's events in another order now owes a re-link of the repositories that hold its package. Before, the digest that decides this sorted each range's events, so such a rewrite owed nothing. But Aveloxis matches GitHub Actions advisories itself and reads a range's events in order, so a reorder can change whether a pinned action is affected. Reordering whole entries, ranges or enumerated versions changes no match and still owes nothing; the fixed and introduced versions a finding records are read in record order, entries and ranges included, and the repository's next scan rewrites them.
- A database upgraded from 0.29.235 or earlier holds no advisory digests, so nothing changes at deploy. A database that ran a build from 0.29.236 to 0.29.331 holds digests computed the old way: the next stored rewrite of practically every fetched advisory with an introduced-and-fixed range owes one re-link, once (the old digest stored such a range's events fixed first).
- CI: seven Gradle and Maven reader tests judge their time limits (one a hang deadline) only without the race detector, and the non-race steps run them, so a slow shared runner no longer fails the race-detector job.

**0.29.331: the commit resolver fills the GitHub profile on a database hit. No schema change, no configuration change; `aveloxis migrate --skip-views`.**

- When the commit resolver finds a commit's author in the database by e-mail, it now copies the GitHub avatar, profile URLs, node id and type from the identity row of the same GitHub account into the row's empty columns, once per row per run, when the row's avatar or node id is empty. Before, only an author whose row the resolver wrote got them, and since 0.29.236 more authors are found in the database (a `data-test` collection of sunpy lost two avatars of 266).
- The copy never writes a soft-deleted contributor row, and never changes a value already stored.
- Existing rows are filled when the commit resolver next meets an unresolved commit of that author; there is no backfill step. A row whose commits are all resolved already is not filled by this release; a later write of the same account by the issue and pull-request collection can still fill it.

**0.29.330: text and one test. No schema change, no configuration change; `aveloxis migrate --skip-views`.**

- Every read-only `psql` check the deploy ladder prints from 0.29.236 on carries `PGOPTIONS='-c statement_timeout=15min'`, including the checks carried from earlier releases. The VACUUM step does not.
- The ladder's notes on the steps after the start name the migrate step instead of calling it "step 2".
- The upgrade and command guides describe which consecutive releases print as one block and the checks to run before the stop. The API and schema references state the details excerpt's limit exactly.
- CI: the Gemfile line-speed test measures again before failing.

**0.29.329: rounds 10 and 11 of that review, Copilot's review of PR #264, contributor expression statistics, and a complete deploy ladder. One new column; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Expression statistics on the contributors table.** The migrate creates `contributors_deleted_expr` (on `COALESCE(cntrb_deleted, 0)`) and `contributors_gh_login_lower_expr` (on `lower(gh_login)`) and analyzes `aveloxis_data.contributors` once. The planner then estimates the not-deleted filter and login lookups from the data instead of 0.5% of the table, so contributor queries that planned a loop over the whole table (such as the contributor-retention series) plan by key. A statistic already made by hand under either name is kept; the log line "contributor expression statistics" lists what it created and what was already present.
- **Enrichment loads are fenced.** Taking a catalogue's lock moves `advisory_source_state.load_generation` on, and every write of the load checks it in its own transaction. Before, a load whose lock was lost during its apply could keep writing while a second load applied and recorded a newer file, leaving a mix that later loads skipped as already applied. The older load now fails with "another load has claimed the source" and records nothing. Stop every serve before the migrate: an older serve neither claims nor checks.
- **Advisory data.** A finding list's details excerpt no longer ends in a split character (cut at a character boundary). A CVSS vector that repeats a metric with different values is not scored; one that repeats a metric with the same value is; an advisory whose preferred vector cannot be scored takes its score from its next scorable vector (for example its CVSS v2 vector). Stored advisories change when they are next rewritten, SBOMs at their next generation. Do not run `heal-vulnerabilities --rescore-only` for these advisories: it cannot take the next scorable vector, and on an advisory whose vector repeats a metric with different values it would set the score to 0 but keep the old severity label. A re-link pass asks OSV again for answers asked before it began.
- **Gradle** (checked against Gradle 9.9.3, offline).
  - Each Gradle file is lexed in its own language: in Kotlin scripts and `buildSrc` Kotlin sources block comments nest, as Kotlin's do; in Groovy they end at the first `*/`. A declaration commented out inside a nested comment no longer gives a row, and one after it is read.
  - A `plugins {}` line that begins inside an earlier entry's brackets is part of that entry, so a crafted file of nested entries is read in linear time (before, it was refused at the work bound and its rows lost). An entry left unclosed marks its project, so a child's versionless plugin is withheld.
  - Inside an included build, a link to a file is followed and judged by its own path, charged for every step through its target; a link to a directory is not followed, and the build is taken to possibly define a script plugin (a crafted build of directory links could otherwise exceed the analysis step's CPU limit).
  - In settings the reader does not trust, a project whose build-file name is assigned a value the reader cannot work out, with no literal name, has its default build file's rows reported as not read instead of stored with versions.
- **The deploy ladder from 0.29.235 prints as one block** with one plain `aveloxis migrate` (0.29.291's view check right after it), the pre-deploy checks of 0.29.284, 0.29.289, 0.29.296 and 0.29.310 as numbered steps, the supply-chain check counting three views, validity checks for the two new vulnerability indexes, and the 0.29.284–0.29.294 hold marked as lifted at 0.29.295.
- **CI:** the manifest readers' scaling guard gained walk families that grow a link target's depth and a time-per-charge check; the retained-memory check of the build-file scaling test measures again before failing.

**0.29.328: the ninth round of that review, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.3, offline).
  - A build with a large included build (for example an `includeBuild('..')` of the whole repository) is read again instead of failing at the work bound: the walk that looks for precompiled script plugins nested two or more levels down has its own budget, and past it, at a symbolic link, or at a directory it cannot list, the reader assumes such a plugin may exist and withholds the `pluginManagement` versions of versionless plugin entries. A few versionless plugin rows may be withheld instead of stored.
  - A `plugins {}` entry the tokenizer reads as unclosed (a Kotlin nested block comment, for example) keeps its row with the version withheld; only an entry whose plugin id cannot be read withholds its descendants' versions. A plugin request through a function reference (`map(this::id)`, `(this::id)("x")`) withholds a child's versionless plugin version instead of storing the `pluginManagement` version.
  - Settings that pass a held list's read call a closure or an argument over a line break, or that run a command after a braceless `if`, `else`, `for`, `while` or `case` inside its closure, now get 0.29.316's answer for custom build-file names. A short settings list built from `$rootDir` or `gradle.properties` values is read as in 0.29.316 whatever the clone's path. The trust of the real settings files measured is unchanged.
- **No operator action for CI:** the test job runs one more step, the manifest readers' scaling guard without the race detector.

**0.29.327: the eighth round of that review, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.3, offline).
  - Build files with many unclosed annotations are read in linear time; before, a crafted file could exhaust the analysis step's CPU limit and lose the repository's whole manifest pass. `plugins {}` entries whose statement leaves a bracket open are read in linear time too (before, such a file was refused at the work bound); such an entry is not read, and its project is taken to apply a plugin of the build's own logic. Settings shapes whose project mentions, loops or nested values cost super-linear time are now charged against the work bound, so a crafted settings file stops at it; a settings list or interpolation past its cap is not known.
  - A child's versionless plugin entry takes `pluginManagement`'s version where the root passes a property named like a request function as its version (`id("y") version libs.versions.kotlin`), and where an included library build nests projects but holds no script plugin. An included build's script plugin two or more levels down withholds the version however its settings include that project.
  - Settings that give a held list or map to a read call through a safe or continued chain (`cfg?.each(f)`), parentheses, a ternary or a command expression read custom build-file names as 0.29.316 did, and a `buildFileName` assignment written over a line break is taken for a write. The trust of the real settings files measured is unchanged.

**0.29.326: the seventh round of that review, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.3, offline).
  - A crafted settings file with a long call name and many arguments is read in linear time; before, it could exhaust the analysis step's CPU limit and lose the repository's whole manifest pass.
  - An annotation on the same line as a project's `plugins {}` block (`@Suppress("DSL_SCOPE_VIOLATION") plugins {`) no longer hides the block. A plugin request word (`id`, `alias`, `kotlin`, `embeddedKotlin`) anywhere in a plugins entry past its head, in parentheses or inside a string template's `${..}`, withholds a child's versionless plugin version instead of storing the `pluginManagement` version. A `plugins {}` entry nested in another block (the protobuf plugin's `plugins { id("grpc") {} }`) no longer withholds children's versions.
  - In the settings' `plugins {}`, `this.id(..)` is read as `id(..)`, and `alias`, `kotlin` or `embeddedKotlin` requests withhold a subproject's versionless entry. Where an included build's settings include a nested project path, an include the reader cannot read, a moved `projectDir` or another `includeBuild`, a versionless entry's `pluginManagement` version is withheld.
  - `new File(rootDir, './x/y').parentFile` is read as `x`, as Java reads it; only a `.parentFile` that strips a `.` or `..` segment leaves the include unread.
  - Settings that may change a value the reader holds fall back to 0.29.316's reading of custom build-file names for any write, setter, `++`/`--` or name passed to a call inside a read call's closure over that value (as 0.29.324 did, and wider; 0.29.325's narrower rule missed a closure parameter passed under another name). A later `buildFileName -= ..`, `invokeMethod('setBuildFileName', ..)` or `metaClass.setProperty(..)` may override a decided name. The trust of the real settings files measured is unchanged.

**0.29.325: the sixth round of that review, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.3, offline).
  - An `includeBuild` argument with a long `.parentFile` chain is read in linear time (before, a hostile settings file could exhaust the analysis step's CPU limit). A `java.io.File` form (`new File(rootDir, 'x/.')`, Kotlin `File(rootDir, ..)`, `rootDir.resolve(..)`) whose literal holds a `.` or `..` segment and is followed by `.parentFile` is not read, instead of being read as the wrong directory.
  - Plugin builds (`gradlePlugin { plugins { … } }`, `configure<…> { plugins { … } }`) no longer withhold their child projects' versionless plugin versions: only the script's own top-level `plugins {}` counts. A plugins entry whose lambda requests another plugin (`id("y") version "1.0".also { id("x") version "1.0" }`) now withholds a child's versionless plugin instead of storing the `pluginManagement` version.
  - When the settings are untrusted, a decided `project(':x').buildFileName` file stays reported as failed (its earlier rows kept) unless a later statement can name that project's file: a later root name, or a write on another literal project, no longer drops it. In one real repository, 8 such files are reported again.
  - More settings fall back to 0.29.316's reading of custom build-file names: keyed writes or `invokeMethod` inside `${..}` or on a call's result, the settings getters (`getBinding()`, `getExtensions()`, …), a `for (.. in ..)` over a held list or map, an iteration call given a closure by name. A dotted write inside a read closure counts only through the closure's parameters. The trust of the real settings files measured is unchanged.

**0.29.324: the fifth round of that review, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.3, offline).
  - An `includeBuild` argument followed by more than its form (`file('x').toPath().resolve('y').toFile()`, `rootDir.resolve("x").resolve("y")`, `'x' + '/y'`) is no longer read as `x`: the build's written plugin versions are withheld instead of a phantom root row or a dropped published one. `.canonicalPath`, `.canonicalFile`, `.absolutePath`, `.absoluteFile`, `.path` and `.parentFile` after `file(..)` are followed.
  - A subproject's versionless `plugins {}` entry is withheld, not stored at the `pluginManagement` version, when its parent's Kotlin `plugins {}` block holds a statement the reader does not parse (a condition such as `if (c) id("x")`, or a call with a lambda such as `run { id("x") }`). A Kotlin accessor written alone (`java`, `idea`) changes nothing.
  - A `plugins {}` entry continued past its line stops at a line that begins another entry, so a block of many lines that each end in `.` or an infix `version` is read in linear time again.
  - More settings fall back to 0.29.316's reading of custom build-file names: a keyed `ext`, `extra` or `binding` write or subscript whose key is not a plain string literal, any call on the `binding` other than a read, `evaluate(..)`, the settings object passed on or given to `with`, entry writes in a loop over a held map (`cfg.each { it.value = .. }`), an interpolation nested inside `${..}`. Fewer do on reads: `"${mods.join(', ')}"`, `"${mods[0]}"`, `'a' in mods`, and a read continued on the next line. The trust of the real settings files measured is unchanged.
  - When the settings are untrusted, a decided `project(':x').buildFileName` file that a later statement may override (a later loop, a root name) is no longer reported as failed; its earlier rows are deleted, not carried.

**0.29.323: the fourth round of that review, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.3, offline).
  - More settings fall back to 0.29.316's reading of custom build-file names: a list or map that reaches another value (`[mods]`, `(mods)`, a cast, a ternary, `def m = mods`, `mods.&remove`, a closure's value), a write through the script's `binding`, an assignment inside `${..}`. Fewer do on reads: a named argument's key (`version: libv`), a Kotlin `by settings` or `by extra` declaration, and a call on a string no longer count as writes. Two real settings files measured regain the custom-name reading.
  - When the settings are untrusted, only a file a decided `project(':x').buildFileName` named is reported as a failed manifest (its earlier rows kept); a file named only by a loop or as the root's is not, since such a name may be stale or name a project Gradle never includes.
  - `includeBuild(file('x'))`, `includeBuild("$rootDir/x")`, `rootDir.resolve("x")` and `new File(rootDir, 'x')` are read as the directory `x` when the clone holds it, so a build Gradle always includes no longer withholds the build's written plugin versions. An absolute path is not read.
  - An alias of a catalogue the reader cannot read, or a `plugins {}` entry whose id it cannot read (`id("com.example." + "x")`, or a Kotlin DSL accessor whose argument it does not read, such as `kotlin("j" + "vm")`), withholds the versions of its descendants' versionless entries: the alias or the entry may be any plugin (before, a child could take `pluginManagement`'s version where Gradle declares none).
  - A `plugins {}` entry continued by a safe call (`?.version("1.0")`, on its line or the next; read as `.`), after a line ending in `.`, or in Kotlin after a line ending in the infix `version`, is read with its continuation (before, it gave no row). One continued on its own line by a call the reader does not parse (`.also { }`) has its version withheld and its plugin taken to be on the project's classpath, so a child's entry for the same plugin gives no row, as in Gradle (before, it gave no row and the child took `pluginManagement`'s version).
  - Under an `includeBuild` the reader cannot read, a Kotlin DSL accessor whose argument it reads (`` `kotlin-dsl` ``, `kotlin("jvm")`, `embeddedKotlin("x")`) still has its version withheld but no longer withholds its descendants' versions: it names a plugin of the Gradle distribution or the Kotlin project, never an included build's.
  - A catalogue's plain plugin string with an empty version (`xp = "com.example.x:"`) is refused, as Gradle refuses it.

**0.29.322: the third round of that review, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.3, offline).
  - Settings that write a value the custom build-file reading depends on, in any form the reader does not apply, are read as 0.29.316 read them. That covers an `ext` write in a closure, a method or `try`, a write through `set`, `setProperty` or a subscript, a list changed by any call that is not a read or passed to another call, and a typed declaration. Before, these settings were trusted, and a file Gradle does not read could be read as a project's build file, with versions.
  - In every build whose custom file names the reader does not trust (the writes above, the reassignments of 0.29.321, an `apply` or a `return` in the settings, a setter, a `findProject`, a hook), each file the settings named in a form the reader evaluates is now reported as a failed manifest, so its earlier rows are kept and `manifests_failed` rises for that repository. Before, such a file went unreported and its rows were deleted.
  - A settings `hasProperty` is known only for a `gradle.properties` name. Of a local, it is undecided (before, it was taken as present).
  - A `plugins {}` entry continued on the next line (`id("x")` then `.version("1.0")`, `.apply(false)`) is read with its continuation. One continued on the next line by a call the reader does not parse (`.also { }`) has its version withheld; before, it took `pluginManagement`'s or the catalogue's version.
  - Under an `includeBuild` the reader cannot read (an argument that is not a plain string it resolves, such as `"$rootDir/x"`, `rootDir.resolve("x")` or a variable, or a directory the clone does not hold), a written plugin entry's version is withheld and its descendants' entries with no version give no row: that build may define the plugin. A condition around the include plays no part: this withholds 17 plugin versions in one measured real build, whose include of such an argument sits under a condition Gradle does not meet.
  - An included build's own `buildSrc` is not taken for that build's plugins, and a script plugin's origin (`buildSrc` or an included build) is recorded when it is listed, not guessed from its path.
  - A version catalogue holding a TOML escape (`\u..`), a multi-line string, or a quoted or subtable header (`["libraries"]`, `[libraries.foo]`), or a settings catalogue block under an undecided condition, is unread (Gradle reads each of these). Before, such a catalogue could give a fabricated id or a wrong version.
  - A catalogue Gradle refuses is refused: a plain plugin string without exactly one `:`, a library string that is not `group:name:version`, a value that is not a string, a bundle that is not a list, `[[plugins]]`, or an unknown table.

**0.29.321: the second round of that review, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.3, offline).
  - Settings that reassign or change a value the custom build-file reading depends on (a plain `n = 'z.gradle'`, `mods -= 'c'`, `mods.remove(..)`, `<<`, a write inside a loop or an `ext {}` block) are read as 0.29.316 read them. Before, the first value was used, so a file Gradle does not read (`a/a.gradle`, or `c/c.gradle` of a project the build never includes) could be read as a project's build file, with versions.
  - An entry naming a precompiled script plugin of `buildSrc` or of an included build gives no row, with a version written or not (Gradle declares none for it), and one of an included build withholds the versions of its descendants' versionless entries, as 0.29.320 did for one without a version.
  - A script plugin under `buildSrc` no longer withholds descendants' versions: whether `buildSrc` adds runtime to the classpath is decided as before.
  - `alias(libs.plugins.x) version "2.0"` keeps the version withheld when the catalogue entry is withheld (a missing or ranged `version.ref`).

**0.29.320: the review of 0.29.315 to 0.29.319, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.3, offline).
  - A build file the reader reads on its own, because its project is not known (a `projectDir` it cannot follow, an `include` it cannot evaluate) or because it is no project's (a stray file, one given `not_a_project`), is left unread when it holds any declaration the reader holds (a loop, a list, a variable or an expression it cannot read), as a project's build file already is. Its earlier rows are carried. Before, its other rows were kept with no version, the held declaration was dropped, and the file looked fully read.
  - A Kotlin loop variable named `it` (`for (it in listOf(..)) { implementation(it) }`) leaves the build file unread, as a loop variable with any other name does. Before, its rows were dropped silently.
  - `alias(libs.plugins.x) version "2.0"` (also `.version("2.0")`) stores the version written, as Gradle declares it, not the catalogue's. A catalogue entry whose version the reader withholds stays withheld (a `version.ref` to no version, which Gradle refuses, or to a range).
  - A `plugins {}` entry naming a precompiled script plugin of `buildSrc` or of an included build gives no row, a version written or not (`id 'my-conv' version '1.0'` gave a `my-conv` marker Gradle does not declare).
  - A versionless `plugins {}` entry below a project that applies a plugin of the build's own logic (a plugin of an included build, or any entry with no version that `pluginManagement` does not list) has its `pluginManagement` version withheld: that build's dependencies are then on the project's classpath, and Gradle may declare no marker. A precompiled script plugin of `buildSrc` does not count: whether `buildSrc` adds to every project's classpath is judged from `buildSrc` itself.
  - In a build whose settings cannot be evaluated (a malformed `gradle.properties`, the work bound, a settings file past the read bound), every `.gradle` or `.gradle.kts` file under the build other than a settings file is reported as failed, because which files the settings name is not known: a file they name (`a/a.gradle`), and also a script applied with `apply from`, an init script or a test resource. A failed file's earlier rows are carried; one that had none (a script, an init script, a test resource) gets none, and only its report as a failed manifest is new. Before, a named file was neither read nor reported, and its rows were deleted. Settings that evaluate but name files in a way the reader does not trust leave those files unread and unreported, as before.
  - An `alias(..)` of a catalogue bundle in a `plugins {}` block is charged against the work bound (a crafted build took 42 s).

**0.29.319: Go 1.26.12 and golang.org/x/net 0.64.0, for five published vulnerabilities. No new table or column, no configuration change; `aveloxis migrate --skip-views`.**

- The binary is built with Go 1.26.12 (`go.mod`'s toolchain) and golang.org/x/net 0.64.0 (crypto, sync, sys and text follow), which fix GO-2026-7037, GO-2026-7039, GO-2026-7049, GO-2026-7051 and GO-2026-7052: vulnerabilities in net/http, its HTTP/2 code, mime/multipart and the IDNA host-name conversion, reached from the HTTP servers serve, web and api run and from every outbound request. A host whose own Go is 1.27.0 to 1.27.4 builds with that instead (`GOTOOLCHAIN=auto` takes the newer), so update it to 1.27.5 or later before the build (`go version`).

**0.29.318: one Gradle plugin row Gradle does not declare, removed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle plugin rows go at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.3, offline).
  - A `plugins {}` entry with no version, whose version the reader withholds too (`pluginManagement` holds what it does not read, a resolution strategy, refreshVersions' `_`, or a build-script classpath or `buildSrc` that may hold the plugin), gives no row where the settings include a build (`includeBuild`, at the top or in `pluginManagement`) whose directory the reader cannot work out or the clone does not hold: that build may define the plugin, and Gradle declares no marker for a plugin an included build defines. Flutter 3.16's app template lists `dev.flutter.flutter-gradle-plugin` in `pluginManagement` and supplies it from the SDK's `flutter_tools/gradle`, which no clone holds; its app no longer gets that marker's row. An included build the reader lists keeps a listed entry's row, and an entry `pluginManagement` gives a version the reader stores keeps it under any `includeBuild` (`includeBuild(file('build-logic'))`, `"$rootDir/build-logic"`).
  - What it costs: a version-withheld marker of a plugin Gradle does declare is no longer stored where such an `includeBuild` sits under a condition Gradle does not meet (Apache Calcite's `property("…")?.let { includeBuild(it) }`; 2 rows over the 64 real builds and lab repositories measured), or where Gradle includes the build but the version is withheld for another reason. 0.29.316 stored none of these rows, and no stored version changes.

**0.29.317: Gradle rows an oracle run of Gradle 9.9.3 on real builds found missing. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Gradle rows are added at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.3, offline, on fixtures of each shape).
  - Kotlin's positional dependency arguments, `implementation("g", "n", "1.0")` (the Kotlin DSL's `group, name, version, configuration, classifier, ext`), are read as the named ones (`group = "g", name = "n"`), under a configuration's own name. A group or name the reader cannot read is read as in the string form, in the named form too: a catalogue's entry, a variable or a loop's variable leaves the build file unread; any other (a call) gives no row (the named form gave a row with no group). In a Groovy file the same text is several notations, which Gradle refuses: no row, as before.
  - A project's build file whose name the settings give it is read as its build file where the reader can trust the settings (otherwise as 0.29.316): `project(':a').buildFileName = 'a.gradle'`, `rootProject.buildFileName = 'main.gradle'`, and the documented loop `rootProject.children.each { p -> p.buildFileName = "${p.name}.gradle" }` (Kotlin: `forEach { it.buildFileName = "${it.name}.gradle.kts" }`), which names the root's direct children included so far. Before, such files were never read. Settings that name build files in a way the reader does not evaluate leave them unread, as before.
  - An entry of a project's `plugins {}` block is a row where Gradle declares one: the plugin's marker, `<id>:<id>.gradle.plugin`, in build scope, at the version written, the settings' `pluginManagement` version, or the catalogue's (`alias(libs.plugins.x)`). Gradle's own plugins, and an id an ancestor project already asks for, give no row. A version the reader cannot read (the Kotlin DSL's own `` `kotlin-dsl` ``, an id the `pluginManagement` `plugins` list names with a version the reader cannot read) is withheld. An entry with no version whose version only a `pluginManagement` statement the reader cannot read could give (a helper, a `resolutionStrategy`) gives no row, so plugins of the build's own `buildSrc` and included builds are not listed on that account (one the `pluginManagement` `plugins` list names, or one written with a version, still is: see the known differences in the analysis guide).

**0.29.316: the review of 0.29.315, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.1).
  - An entry of a local map is that map's own. Where the map is visible and the reader cannot answer its entry, the build file is not read. The cases: a computed or variable key (`[('k' + 'x'): ..]`, `[(k): ..]`); Kotlin's inner `val v` shadowing an outer one; an entry written by index (`v['kx'] = ..`); a nested entry (`v.a.b`); an entry written inside a configuring block (`java { }`, `configurations { }`, `ext { }`). 0.29.315 took the project's `ext` value of the same name (a wrong version), gave no row, or, for an entry written inside `ext { }`, gave the right value by accident (that row is now withheld). Where such an entry is only the version part (`"g:q:${v.ver}"`), the row is kept with its version withheld.
  - A loop whose body prints anything (`println c.name`, Kotlin's `println(it)`) leaves the build file unread. A `println` can declare in ways a static reader cannot rule out: a template, a command expression in parentheses (`println(implementation 'g:a:1.0')`), a getter or a Kotlin `by lazy` behind a name, a local closure named `println`. 0.29.315 read a bare `println` of plain values; those rows are now withheld. So is a loop whose body returns or asserts the repository's own project or files, and one whose body holds `if`, `while`, `switch` or `when` over them (`if (project(':core')) { implementation .. }` declares, and 0.29.315 dropped it in silence).
- **Documentation.** The analysis page lists the reader's known gaps and known wrong values for Gradle loops, lists and map entries.

**0.29.315: Gradle's loop and list reading taken out. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle rows change at each repository's next analysis.**

- **Gradle** (checked against Gradle 9.9.1).
  - A loop in `dependencies { }` whose body can declare an external dependency (`['a', 'b'].each { implementation "g:$it:1.0" }`, Kotlin's `listOf(..).forEach { }`), and a Groovy list given to a configuration (`def deps = ['g:a:1.0']; implementation deps`), leave the build file unread. A braced `for` loop is entered once with its variable unknown: a group or name through the variable leaves the build file unread, and a version through it is withheld. 0.29.313 held such loops too, and gave no row for such a list, in silence. 0.29.314 read them once per element and gave wrong or dropped rows for elements holding a `:`, elements differing only in version, expressions over the element, `return` or `break` in the body, and lists changed through another name; a large list given many times could take gigabytes.
  - A loop whose body gives only the repository's own projects or files, prints a value, or is empty is still read. An `apply from:` in such a body leaves the file unread (the applied script can declare anything), and so do a statement led by `def`, `val`, `var`, `return` or `assert` (its value can be a declaration: `def d = implementation "g:a:1.0"`) and a `println` of anything but plain values (`println "${implementation(..)}"`), which 0.29.314 dropped in silence.
  - A build file of many nested blocks no longer looks a name no block declares up through every one of them (1.6 MB of unclosed `mapOf(` blocks: 1.6 s, now 0.2 s).
- **Documentation.** The analysis page says what a stored Gradle version is: the version the build declares, which Gradle treats as a minimum (conflict resolution, a platform or a BOM can resolve a higher one).

**0.29.314: the whole-branch review's sixth round, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle and Maven rows change at each repository's next analysis. Deploy the backend before the web GUI.**

- **Gradle** (checked against Gradle 9.9.1).
  - Two settings blocks of one catalogue name (`tools { }` twice, or `create('tools') { }` then `tools { }`) are read as the one catalogue Gradle builds: a version declared twice keeps the first, a library, bundle or plugin the last (0.29.313 kept only the last block).
  - A catalogue Gradle refuses is not read: a second `create` of one name, an entry replaced before its `versionRef` is declared, or a block entry the default file replaces whose `versionRef` names only the file's version. A `from()` beside other statements leaves the catalogue unread, and so does a catalogue `.toml` file that declares a key or table twice (Gradle's TOML parser refuses it).
  - A `gradle/<name>.versions.toml` no longer answers for a catalogue the settings create under that name (Gradle does not import it).
  - Loops in `dependencies { }` over literal string lists are read once per element. A Groovy list held by a local or ext and given to a configuration declares each element; a list the build changes, or a Kotlin list, leaves the file unread.
  - Loops and values that can give no external coordinate (`project(..)`, `files(..)`, `fileTree(..)`, `println`, an empty body) no longer leave the file unread. A `for` loop over values the reader does not iterate leaves the file unread instead of dropping its row in silence.
  - `afterEvaluate { p -> it.dependencies { } }` leaves the file unread (Gradle fails there). An unknown default-catalogue name reports its own reason.
  - The catalogue scans that took 79 s and 44 s on crafted settings files take under 0.2 s, and their work is charged against the bound.
- **Maven** (checked against Maven 3.10.0).
  - When `jvm.config`'s JVM properties are not all read (an options file outside the clone, a pattern in a `-D` name), a `maven.config` `-D` that refers to a name withholds the build only when an unread source may set that name. A name `jvm.config` sets after every such source (the JVM takes the last `-D` of a name), or a name no pattern's literal start begins (`-Dz*` makes only `z…` names), is read. A cycle through what `jvm.config` sets after them is still refused.
  - A `-XX:Flags` file sets no property. One in the clone is read as the JVM reads it. The build is not read when the file is missing, holds a word other than `+` or `-` and one of nine flags every JDK from 8 on takes, or leaves not exactly one collector on. One outside the clone, a directory, or a name with a pattern withholds the build, because what it holds decides whether Maven starts.
  - `-Djava.ext.dirs=""` and `-Djava.endorsed.dirs=""` (two double quotes, which the JVM takes as empty) no longer withhold the build. A version made of the property is withheld.
  - `maven.conf` is set on every machine: a profile activated by its presence is on, and one activated by its absence is off.
- **Web GUI.** On the Dependencies page, the severity cell keeps the space between the pill and the CVSS ("CRITICAL 10.0"). The drawn gap is back to 6 px above 640 px, and the layout is identical to 0.29.312's at every width from 320 to 1440 px. The layout harness's breakpoint control now shows its overflow at 1161 and 1162 px, so a run proves both the max-width and the min-width sampling.
- **Documentation.** The unreleased 0.29.313 entry and start note were corrected:
  - the start note names the rows 0.29.312 gave that 0.29.313 withholds;
  - the entry now says a value-held Gradle dependency leaves the whole build file unread;
  - with an unknown default-catalogue name, a created catalogue that refers to an alias it does not declare, or a build file that names through it an entry only the default file has, is not read;
  - a dependency in a `plugins.withId`-style closure has no version;
  - the `jvm.config` refusals and the opaque-reference rule withhold the build's command-line rows (a version the pom writes out is still given).
- **Tests only:** the advisory lock census also refuses:
  - a write in another package that names the table with a quoted schema or after a comma;
  - a lock that skips or limits rows, unless the write is handed the rows it returned;
  - a lock handed only its context, unless the write is handed the rows it returned.

  A call of a function whose callers lock is now paired on the transaction and the identifiers it is handed. The store's reading for the census and the write-policy tests is made once per test process.

**0.29.313: the whole-branch review's fifth round, fixed (the readers' conservative rules narrowed to what is truly ambiguous). No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle and Maven rows change at each repository's next analysis. Deploy the backend before the web GUI.**

- **Gradle** (checked against Gradle 9.9.1). A catalogue the settings create under the default catalogue's name is read as Gradle builds it with `gradle/libs.versions.toml`: a version both declare is the block's, a library or bundle both declare is the file's, and bundles and plugin `versionRef` may refer to the file (0.29.312 left such build files unread). With a default-catalogue name the reader cannot read, a created catalogue is read unless it shares a library or bundle alias with the file, or one of its bundles or plugin `versionRef` refers to an alias it does not declare itself (one only the file has); a build file that names through it an entry or version only the file has (`coords.w`, where the block has no `w` and the file has one) is not read, and `coords.w` is read where the default file has no `w`. A catalogue named in a `plugins.withId`-style closure in the project's own script, or in an `afterEvaluate`, is read; a dependency declared in a `plugins.withId`-style closure has no version, as every declaration there has none (one in an `afterEvaluate` has its version). Withholding remains for a block one project runs on another not yet evaluated, and for task-configuration closures. `afterEvaluate { p -> p.dependencies { … } }`, `settings.dependencyResolutionManagement`, `defaultLibrariesExtensionName.value(…)`/`.convention(…)`, the name set inside `versionCatalogs { }` and map entries such as `coords['w']` are read. A dependency held by a value the reader does not read (a local or ext property holding a catalogue entry, a loop, a closure parameter, an expression or string over a catalogue entry) now leaves the build file unread, its other rows with it (0.29.312 gave those rows, and no row for that dependency, in silence); so do catalogues made by `maybeCreate` or `create(name, closure)`.
- **Maven** (checked against Maven 3.10.0). A pom that many builds list (up to the 1,024-context bound) is read one build at a time: memory no longer grows with builds × dependencies (1,024 builds over 32,000 dependencies: 14.3 GB before, 118 MB now); the rows are unchanged. A `jvm.config` `-Dmaven.version` or `-Dmaven.build.version` no longer gives a version or decides a profile (Maven sets its own before reading the poms); rows resting on it are withheld. A build whose `jvm.config` sets `java.home`, `java.system.class.loader`, `java.nio.file.spi.DefaultFileSystemProvider` or `jdk.module.main` (Maven does not start with it), or sets `java.security.manager`, or `java.ext.dirs`/`java.endorsed.dirs` to a value (whether the JVM starts depends on the JDK), has its command-line rows withheld (a version the pom writes out is still given). A property activation by `stdin.encoding` is the building machine's and is withheld. When `jvm.config`'s JVM properties are not read (an options file outside the clone, `-XX:Flags`, a pattern in a `-D` name), a `maven.config` `-D` that refers to a name `maven.config` does not set (other than `session.topDirectory`, `session.rootDirectory` and a property the machine sets after `jvm.config`, such as `maven.home` or `java.version`) has the build's command-line rows withheld, since Maven may refuse it as a cycle.
- **Web GUI.** The Dependencies page writes an EPSS score that rounds to 0.0% but is above 0 as "<0.1%", and one that rounds to 100.0% but is below 1 as ">99.9%"; the severity cell's text separates the pill from the CVSS. The layout harness fails when the frames it measured are not exactly the widths it meant to measure.
- **Documentation.** The upgrading guide's `--skip-views` paragraph says "the three supply-chain views (since 0.29.253)", which the count test checks; the census fails on an entry of its unread list whose phrase it reads. The unreleased 0.29.312 entry and start note were corrected (some rows 0.29.311 gave rightly are withheld there; plugin and `listOf` settings catalogues are "now read"; the configured-closure rule holds as far as the reader has read the project).
- **Tests only:** the advisory lock census judges the statements the store's registered SQL builders produce, and requires each multi-row advisory write to follow a byte-order lock of the same rows on the same transaction.

**0.29.312: the whole-branch review's fourth round, fixed (the readers' memory bounded again; honest withholding over a wrong value). No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle and Maven rows change at each repository's next analysis. Deploy the backend before the web GUI.**

- **Gradle** (checked against Gradle 9.9.1). An `afterEvaluate` closure no longer copies every scope in reach: a crafted build took 10 GB in 0.29.311 and takes 54 MB now. In a closure Gradle runs after configuration (`gradle.projectsEvaluated` and the like), the project's own property, as far as the reader has read it, comes first, then the catalogue; a property the project's own script sets later is not seen. In `plugins.withId`, `pluginManager.withPlugin`, `plugins.withType`, `gradle.afterProject` and the like, a parent project's property of the catalogue's name leaves the build file unread, where 0.29.311 gave that property or no row. A `defaultLibrariesExtensionName` that is not a literal leaves unread every build file that names `libs`, any catalogue or an unresolved name of a catalogue's form (0.29.311 took `libs` as no catalogue). A settings catalogue that declares a plugin (`.version`, `.versionRef`), or a bundle written with Kotlin's `listOf`, is now read (0.29.310 dropped its entries silently; 0.29.311 left the build file unread). A typed declaration (`Map libs = …`) is a local, as `def`'s is. A catalogue entry reached through an unresolved receiver, or whose name a local of unknown value holds, leaves the build file unread instead of dropping the row in silence.
- **Maven** (checked against Maven 3.10.0). The context bound of 0.29.310 is back: a pom listed by more than 1,024 builds with no `.mvn` of their own is withheld (`value_not_read`), and reading it no longer grows memory with the number of builds (a crafted tree took 6.4 GB in 0.29.311). A `.mvn/jvm.config` `-D` of a property that the `mvn` script or the JVM sets again after it (`maven.home`, `classworlds.conf`, `library.jline.path`, `maven.multiModuleProjectDirectory`, `java.version`, `java.class.path`, `sun.java.command`, …) no longer refuses the build as a cycle, and its value is never used as a version; a property the JDK may set again (`java.vm.*`, `java.runtime.*`, `java.vendor*`, …) is never the version either.
- **Advisories.** Clearing a pending not-found, clearing failed refreshes, and the finding writer's derivation of the advisories it creates now lock their rows first, in the same byte order (`COLLATE "C"`) as every other advisory locker; under an en_US collation each could deadlock on a pair such as `openSUSE-*`/`OSV-*` (the data was always right after the retry).
- **Web GUI.** On the Dependencies page a package's EPSS probability is its own line under the severity pill: with the widest legal value the package table was cut off by its card just above the 640, 720 and 1124 px column tiers. The layout harness measures each page at both sides of every width breakpoint it names.
- **Documentation.** The overview's and the Augur migration guide's view counts name the 8Knot set, and the README names the three supply-chain views, so the count tests check them; the `aveloxis_augur_data` view counts are checked against the schema.

**0.29.311: the whole-branch review's third round, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Gradle and Maven rows change at each repository's next analysis. Deploy the backend before the web GUI.**

- **Gradle** (checked against Gradle 9.9.1). `defaultLibrariesExtensionName` written as a literal is honoured: `libs` is no longer taken as imported, and the renamed catalogue is `libs.versions.toml`'s. `project.libs.x`, `it.libs.x` and a block parameter's `p.libs.x` resolve a catalogue as a plain name does; a catalogue becomes a project's extension only once that project is evaluated, so in a block the root runs on a child the root's own extra property answers first. A `def`/`val`/`var` inside `dependencies {}`, `repositories {}` or a management block is a local of that block. A loop's variable and a closure's parameter are locals of their block (a dependency named through one had no row; from 0.29.312 its build file is reported not read), and `afterEvaluate` no longer sees locals declared after it. The settings forms `versionCatalogs.create(...)`, `dependencyResolutionManagement.versionCatalogs…` and calls without parentheses (`from files(...)`) are read, and a build file naming a settings catalogue the reader cannot read is reported not read instead of taking an ancestor's property or dropping the row. A duplicate catalogue alias with a `version.ref` stays without a version: Gradle refuses that catalogue only when the alias it drops has the ref, by an internal order the reader does not model.
- **Maven** (checked against Maven 3.10.0). A `.mvn/jvm.config` `-D` whose value holds a pattern the shell may expand, or the build's directory, is still followed for a `maven.config` cycle through its references, and such a build is withheld (`value_not_read`), as Maven does not start.
- **Advisory locks.** Every statement that locks several advisories locks them in byte order (`ORDER BY vuln_id COLLATE "C"`), the order the advisory writer writes in: the CVSS rescore, a catalogue load's fact derivation, the digest fill and the likely-band reset. Under a non-C database collation (en_US) a writer and a locker meeting on a mixed-case pair such as `OSV-*` / `openSUSE-*` deadlocked (one side stalled for `deadlock_timeout`, then retried; the end state was correct). The likely-band reset reads each window in the database's order and locks it in byte order in the same transaction; its walk and recorded place are unchanged.
- **Logs.** The contributor batch's "observations skipped" line counts an identity of a platform that is not a forge under its own label, `identities_not_of_a_forge` (0.29.310 counted it under `second_accounts_inside_one_entry`). The GitLab git-contributors WARN's error now reads "git contributors: optional listing failed: <cause>".
- **Documentation.** The [Vulnerability Scanning and SBOM Generation](../architecture/vulnerability-and-sbom.md) page ("The package-centred views") says `explorer_package_usage` is built from the dependency inventory. `merge-cntrb-collisions`' WARN is described as naming the first 20 skipped pairs and counting them all. The Gradle known differences describe `defaultLibrariesExtensionName` and the settings forms as now read.

**0.29.310: the whole-branch review's second round, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Some Maven and Gradle rows change at each repository's next analysis. Deploy the backend before the web GUI.**

- **Before deploying**, on each database: `SELECT platform_id, count(*) FROM aveloxis_data.contributor_identities WHERE platform_user_id > 0 GROUP BY 1` should list only 1, 2 and 100–199 (see the identity bullet). In the old `aveloxis.log`, `grep "failed to fetch git contributors"` shows how often the GitLab listing in the GitLab bullet fails today.
- **Gradle** (checked against Gradle 9.9.1). An ancestor project's extra property named like an imported version catalogue (`libs`, or one the settings file creates) no longer hides it; 0.29.309 let it. In a Kotlin build script only a Kotlin local hides a catalogue, and a local declared inside an earlier block (an `if`, a closure) no longer does. Two library aliases that normalize alike keep their row only when they name one coordinate, and then without a version when they disagree or when one has a `version.ref` (Gradle refuses that catalogue when the alias it drops has the `version.ref`, and otherwise builds it with one of the two, chosen by its own internal order and not by their order in the file); two aliases of different coordinates give no row. Two bundles with the same members in another order keep theirs. A build file of no project whose status cannot be read (a descriptor limit, a permission) is reported as not read.
- **Maven** (checked against Maven 3.10.0). Two builds started in different directories that list one pom and differ only in the directory `${project.rootDirectory}` falls back to are read as two builds; a version they disagree on is withheld (`profile_not_determined`). A `maven.config` `-D` that reaches a cycle through `.mvn/jvm.config`'s properties is a build Maven does not start, and is withheld (`value_not_read`); the log names the first 32 names of a cycle. A `>` inside a quoted attribute value no longer ends a tag. Stored parent and BOM pom extracts that may have lost a BOM import's scope are fetched again once (development databases only).
- **Contributor identities of a platform that is not a forge.** An identity on anything but github.com (1), GitLab (2) or a GitLab server (100–199), or on a platform value past the database's range, is no longer a contributor's key and gets no identity row; the forge identity after it is used. `migrate-cntrb-ids` and `merge-cntrb-collisions` never take such an identity row, and the migration leaves out any row that carries one. No collector produces one.
- **`aveloxis merge-cntrb-collisions` ends at the first batch that merges nothing.** A WARN names the first 20 pairs that batch skipped and counts them all, and the final line counts them too (`left_skipped_by_the_last_batch`); run the command again to retry them.
- **GitLab: a failed git-contributors listing no longer fails the collection.** 0.29.309 made it fail, which would stall `last_collected` on projects whose listing times out. It is a WARN with the error's kind, counted on the job's closing line (`optional_listings_failed`). The project members were listed before it, and the authors come from the commits as well.
- **A rescore** locks the advisories it will change before it reads them: one that a fetch rewrites while the rescore waits is rescored from the rewritten record, and that record is the form its history keeps.
- **Logs:** `refresh-views` and serve's scheduled refresh name a supply-chain view that is not built (a warning) while the others are refreshed; before, it was skipped silently.
- **Web GUI:** on the Dependencies page a newer sort falls back to the default only when the server's 400 refuses that sort ("invalid sort"); a 400 for an invalid group is shown as an error. At 320 px the version rows no longer run past the profile card.
- **Documentation:** the supply-chain views are no longer called "two" or "the pair". The package profile's cost reads eight queries (seven when no repository is exposed) plus one or two reads of the key-fill markers. `not_a_project` is dated 0.29.295. More references to internal review material are removed.

**0.29.309: the whole-branch review's first round, fixed. No new table or column, no configuration change; `aveloxis migrate --skip-views` (one new idempotent step). Some Maven and Gradle rows change at each repository's next analysis. Deploy the backend before the web GUI.**

- **Maven** (checked against Maven 3.10.0). A dependency's coordinates are its own elements, whatever order they and its `<exclusions>` are written in. Before, exclusions written first made a row of the excluded package, in the staged reader and in the reader of a pom that is not well-formed XML. A tag written `<groupId >` is read. Whether a `dependencyManagement` entry is a BOM import is decided on its type and scope as interpolated: a `${…}` that is `pom`/`import` is followed, and one that cannot be known withholds what comes after it. `${project.rootDirectory}` in a `<file>` activation is resolved as Maven 3.10 does. A `maven.config` `-D` naming `${session.rootDirectory}` or `${session.topDirectory}` is treated as set to a value of the building machine. A build whose `maven.config` `-D` values refer back to themselves is refused, as Maven refuses it.
- **Gradle** (checked against Gradle 9.9.1). In a Groovy build script, a local in scope or the project's own extra property or `gradle.properties` entry named like a version catalogue answers before the catalogue, as in Gradle; in a Kotlin script only a local does. `${libs.versions.x}` without `.get()` is not a version. Catalogue references and bundle members spelled with another separator (`foo_ver` for `foo-ver`) resolve. Which of two aliases that normalize alike Gradle kept is left unknown instead of chosen by map order. A build file that belongs to no project and is over 8 MiB is again reported as not read, as before 0.29.294. A `buildSrc` directory that cannot be listed marks the build unread.
- **`aveloxis migrate-cntrb-ids` finishes.** A contributor row already at the id derived from one of its own identities (a GitLab account's own row) is no longer a candidate; before, every batch rewrote it onto itself, so a run without `--limit` never ended. Such a row is left out with all its identities, so one that also carries a GitHub identity stays where it is. No other row's candidates change.
- **Contributor ids** are derived only for a forge platform (github.com 1, GitLab 2, another GitLab server 100–199), and the commit resolver's write refuses an id that is not the GitHub account's own when a number is given. No collector produces anything else today.
- **A rescore** (`heal-vulnerabilities --rescore-only`) that waits on an advisory being rewritten no longer writes the old vector's score over the new record, and records history and owes a stamp only for an advisory it changed.
- **The migrate** makes `advisory_settings.likely_upper`/`likely_lower` nullable where they are not (databases created by 0.29.240–0.29.243, which were development builds only); on such a database the re-link switch failed on every start.
- **GitLab:** profile enrichment reads past contributors that are resting after an unanswered lookup, so a batch of them no longer blocks everyone behind it. A repository-contributors listing that fails after the client's retries is logged as a WARN with its kind and counted, instead of being dropped silently; from 0.29.310 it does not fail the collection.
- **Advisories:** an EUVD load whose walk fails adds what it read only while it still holds its source lock. serve's warning for a failed enrichment load says how far the load got ("nothing was cleared" only before the apply). The package-key fill stamps the repositories whose inventory rows it keys, so their cached vulnerability pages show `libyear_status`.
- **REST API:** `/repos/{id}/vulnerabilities` no longer sends `introduced_by` on an open finding whose advisory was withdrawn. `/advisories/{id}`'s `text_complete` is true for an advisory the source stopped serving if it had been fetched before. The reference names `UNKNOWN` as a finding's severity when the advisory has none, and gives the package profile's cost as eight queries (seven when no repository is exposed) plus one or two reads of the key-fill markers.
- **Web GUI:** an answer with no coverage object reads "coverage not known" everywhere a count or a scan state is shown, and a zero is blank, never 0 and never "not yet scanned". The Dependencies page falls back from a newer sort only when the server refuses it (400). A long package name in the repository page's vulnerability preview wraps.
- **Documentation:** the supply-chain views are described as three, with their real sources. The overview counts 23 materialized views. The diagnostic contributor queries treat a user id of 0 as none. References to internal planning material are removed.

**0.29.308: the docs script's env rule made portable, and the row cap's date wording corrected. No new table or column, no configuration change; `aveloxis migrate --skip-views`.**

- **`scripts/build-docs.sh` reads an env first line the same way on macOS and Linux.** Linux passes everything after the interpreter to env as one argument, and macOS passes each word separately. A `sphinx-build` whose first line has more than one word after env is therefore followed only in the `#!/usr/bin/env -S …` form, which both read alike (inside it: `-u NAME`, `-i`/`-`, `-v`, `--`, `NAME=value`). Any other such line is refused before anything runs, suggesting `-S` and naming `AVELOXIS_DOCS_VENV`. env's `-P` is refused (GNU env has none), as are any other option, a second `-S`, a word with quotes, `$`, `\` or a control character (a CRLF first line), and a cleared `PATH` with no `PATH=` setting. A one-word line (`#!/usr/bin/env python3`) is read as before.
- **It reads the Python's version past what that Python says as it starts**: only standard output, and in it the `pyversion=` line, so an unparsable `PYTHONWARNINGS`, `-X importtime` or `-v` no longer refuses a working Python.
- **Ctrl-C stops a cleanup command that hangs.** The cleanup still survives the signal, says what it could not remove, and removes its lock last.
- **A run removes only its own lock**; one replaced by hand while it ran is left, and the run says so. The refusal says when the lock's owner file cannot be read, notes that `kill -0` also fails for another user's process, and its `ps` hint no longer matches its own `grep`.
- **The date on `lockfile_rows_over_limit`'s caution**, corrected in the REST API reference and the docs: it is the date of the last reading that completed (or, when none is recorded, of when the stored rows were written), not of the latest stored row. After a `lockfiles_too_large` reading, some stored rows are newer than that date. The sentence for `last_read_at` itself is corrected the same way.

**0.29.307: the docs script's cleanup and interpreter rule, and corrections to 0.29.306's notes. No new table or column, no configuration change; `aveloxis migrate --skip-views`.**

- **`scripts/build-docs.sh` always finishes its cleanup.** A second signal, or a build directory that cannot be removed, no longer leaves `docs/_build/.build-docs.lock` behind; the run says what it could not remove and how, and removes the lock last.
- **It checks the pins in the Python that really runs Sphinx.** For `#!/usr/bin/env python3` that is the `python3` env finds (env's own settings applied to the check), and the check runs with the first line's own flags (`-E`, `-s`, `-I`) before `-P -B`. A first line that names another program (`#!/usr/bin/env bash`) with no `python3` beside it is refused, naming `AVELOXIS_DOCS_VENV`. A Python older than 3.11 is refused by its version.
- **The lock records its owner** (pid and start time). A refused run names them, says how to tell a stale lock (`kill -0 <pid>`), gives `rm -rf docs/_build/.build-docs.lock`, and names any `.html-build.*/previous` a stopped run left. A lock left by 0.29.306 is an empty directory: `rm -rf` or `rmdir` removes it.
- **Corrections to 0.29.306's notes on `lockfile_rows_over_limit`.** Not every lockfile need have been read in that reading: lockfiles too large for memory may also have been skipped, and they are not listed. Its caution is dated as for any other reason: by the last reading that completed (or, when none is recorded, by when the stored rows were written); after a `lockfiles_too_large` reading some stored rows are newer than that date. The REST API reference now says `coverage.lockfiles_unread.lockfiles` is absent on a server older than 0.29.306.

**0.29.306: the per-lockfile detail, the row cap's own reason, and the docs script's fixes. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Deploy the backend before the web GUI, with the GUI's new wording.**

- **A lockfile too large to read is recorded with its size.** `repo_dependency_coverage.lockfiles_failed` gains `too_large`, with `size_bytes` (null when not known) and `limit_bytes` (the largest lockfile of that format the reader's memory then allowed). The REST API sends them as `coverage.lockfiles_unread.lockfiles` for the reason `lockfiles_too_large`; the key is null under every other reason and until a repository's next analysis.
- **A repository whose lockfiles would store more than 4,000,000 rows has its own reason, `lockfile_rows_over_limit`.** From 0.29.216 to 0.29.305 that case was recorded as `lockfiles_too_large`, which now means only that some lockfiles would take more memory to read than allowed. Its caution is the dated one ("Lockfiles last read <date>; the latest read did not finish (they hold more rows than are kept for one repository)…"), because every stored row is the previous reading's; the same date now appears in the SBOM marker. Repositories recorded with the old reason for this case keep it until their next analysis. No repository is known to be near the cap (the largest snapshot measured is 920,550 rows).
- **`scripts/build-docs.sh` runs one build at a time.** A run holds `docs/_build/.build-docs.lock` until it ends, and a second run refuses while it is there (before, two runs at once could nest the site inside itself and both report success). A run killed with SIGKILL leaves the lock: remove it with `rmdir` once no run is going.
- **The script checks the pins in the Python that runs `sphinx-build`** (the interpreter on the first line of the script a link resolves to; a `python3` beside it only when that line names none), and the check and the build see one environment (`PYTHONPATH`, `PYTHONHOME` and `PYTHONUSERBASE` removed, the user site off). Before, Homebrew's layout could get a correct toolchain refused, and a `PYTHONPATH` holding another version of a pinned package passed the check and rewrote the site.
- **When the previous site cannot be put back**, the script keeps it in `docs/_build/.html-build.*/previous` and prints the path and the command to restore it, instead of "nothing was changed".
- **Advisory locks:** a deadline that expires between taking a lock and turning its idle timeout off is treated as a shutdown, not as a server refusal.
- **Docs:** the REST API reference names aveloxis-gui (not the built-in GUI) as showing an unknown `version_reason` as "version not determined"; the troubleshooting guide says exactly what runs on a lock's own session (a link's close; a load is confirmed before its apply and before its record, but the apply itself uses other connections).

**0.29.305: the narrow check's items for 0.29.304, and a safe docs build. No new table or column, no configuration change; `aveloxis migrate --skip-views`.**

- **Lost-lock WARNs after a stop.** The WARN "the repository's link lock was not held when the link ended" is logged at DEBUG only when stopping `serve` itself ended the lock's session (by cutting off a statement on it). A lock lost first (terminated, timed out, its connection broken) is a WARN even if `serve` is stopped afterwards; 0.29.304 logged that at DEBUG. An enrichment source's lock follows the same rule, so a stop during a catalogue load no longer logs "the source's lock was not held when its load ended".
- **`idle_session_timeout` refusals.** Every role may set `idle_session_timeout`, so 0.29.304's "a role that may not change it" was wrong. The WARN now says what a refusal means: a server before PostgreSQL 14, which has no such setting, or a proxy that refuses `SET`. It is logged once per database connection pool, later locks at DEBUG (before, once per lock: once per repository scan on such a server).
- **Crashed hosts.** Lock sessions ignore a server `idle_session_timeout`, so a crashed host's lock sessions are reaped only by the server's TCP keepalive. Set `tcp_keepalives_idle` (with `tcp_keepalives_interval` and `tcp_keepalives_count`) on the server to reap them sooner than the operating system's default (2 hours on Linux). See troubleshooting, "Advisory lock sessions and `idle_session_timeout`".
- **Docs build.** README's "Build docs" recipe is `bash scripts/build-docs.sh`: it checks the installed toolchain against `docs/requirements.txt` and refuses, changing nothing, when anything is missing or at another version, builds beside the tracked site, and replaces `docs/_build/html` only after a clean `-E -W --keep-going` build.
- **API docs.** `version_reason`: a value a client does not know is best shown as a neutral "version not determined" (as the built-in GUI does), not as the raw code.

**0.29.304: the closing items of the review loop of 0.29.301–0.29.303. No new table or column, no configuration change; `aveloxis migrate --skip-views`.**

- **Lock sessions and `idle_session_timeout`.** A session that holds one of Aveloxis's advisory locks (a repository's link lock, an enrichment source's lock, the aggregate rebuild's lock, the API's re-warm list) turns `idle_session_timeout` off for as long as it holds the lock, and back on before its connection returns to the pool. Before, a server, role or database `idle_session_timeout` shorter than a catalogue fetch (minutes for the CVE list) or a long link ended the session: every load of that catalogue failed with SQLSTATE 57P05 and applied nothing, and long links had their close refused at every try (0.29.302 and 0.29.303). If a role cannot change the setting, `serve` logs a WARN naming the lock and keeps the lock.
- **Stopping `serve` during a link** no longer logs the WARN "the repository's link lock was not held when the link ended"; that case is logged at DEBUG. A lock lost while the link is still running is still a WARN.
- **Connection demand.** The enrichment-source loader is counted as two pool connections (it holds its source's lock session for the whole load), so a derived pool (`database.pool_max_conns: 0`) is one connection larger.

**0.29.303: the second review round's fixes for 0.29.301 and 0.29.302. No new table or column, no configuration change; `aveloxis migrate --skip-views`.**

- **The digest's clock.** `last_run_at` keeps the clock at which a run read its window, not its commit's (later by the run's length, which made each digest one hourly check late in 0.29.302). A digest is due half an hour (half the hourly check) before a whole interval has passed, so a check that falls on the interval is not missed by a moment; after a `serve` restart moves the hourly checks, one digest can come up to half an hour early. After a rollback to 0.29.301, or an upgrade straight from a deployed 0.29.301, one digest can come early: 0.29.301 writes only a window end, not `last_run_at`.
- **The link lock's slots.** A link waiting for one of the process's lock slots (all held) is bounded and logged like a link waiting for the lock: one WARN after 60 s with the slots held and their number, and the advisory re-linker skips that repository for the pass.
- **The close on the lock's session.** The close of findings runs on the link lock's own database session, right after confirming it there; a session lost in between fails only the close, which the next scan makes.
- **The enrichment sources' lock.** A catalogue load (KEV, EPSS, CVE, EUVD) confirms its source's lock held before it applies its file and again before it records the file as applied; a load whose lock was lost applies or records nothing, fails, and is tried again, and the release logs a WARN naming the source.

**0.29.302: the first review round's fixes for 0.29.301. One new column; no configuration change; `aveloxis migrate --skip-views`.**

- **The digest's cadence.** Whether a vulnerability digest is due is decided by the clock of the last digest that was sent, kept in the new column `vuln_digest_state.last_run_at`, not by the window's end. In 0.29.301 a transaction left open for hours (the weekly materialized-view rebuild is one) made every hourly check send a digest. The window now ends at the oldest open transaction's start or the run's clock less one second (PostgreSQL publishes a transaction's start a moment after it fixes it). With `track_activities` off on the server no open transaction can be seen, so a window ends at its run's clock; `serve` says so at WARN once. The first digest after upgrading from a release before 0.29.301 can list a few findings a second time.
- **The link lock.** A process holds at most one repository link lock per five connections of its pool (at least one), so lock sessions cannot take a throttled pool. A wait longer than 60 s is logged at WARN with the holding session's pid; a scan keeps waiting, and the advisory re-linker skips that repository for the pass and retries it after its backoff. The lock is confirmed held before findings are closed: if its database session was lost (terminated, timed out, a broken connection), nothing is closed, the scan fails and is retried, and the release logs a WARN naming the repository.
- **Rolling deploys.** A process still on 0.29.300 links without the lock, so a scan there and a link here can still interleave until every process runs 0.29.301 or later. A second catalogue entry loaded by a 0.29.300 process while an advisory has no digest yet is taken as the baseline by the next fill, so that advisory's pages are not refreshed for it until it next changes.
- **Exposure time.** A finding whose stored decision moves it into exposure through the refused-answer path now gets its `entered_exposure_at`, as a written finding does; before, it had none and never reached the digest's ordinary section.

**0.29.301: one linker per repository, the digest window, the assertions digest. One new column; no configuration change; `aveloxis migrate --skip-views`.**

- **One linker per repository.** Every link of a repository's vulnerability findings (a scan's, a re-link's, `heal-vulnerabilities`') holds a per-repository advisory lock from its first read of the open findings to its last write. Before, a scan could close a finding a re-link had written moments earlier. A link waits for another link of the same repository by retrying once a second; it holds one extra database connection while it links.
- **The digest window.** The weekly vulnerability digest covers `[the previous run's end, end)`, where `end` is the start of the oldest transaction still open in the database (Aveloxis's own role), or now. A finding written by a transaction that was open while a digest ran is in the next digest; before, it was in none. The first digest after the upgrade starts where the last one before it ended.
- **`advisories.assertions_digest`.** A digest of the catalogue entries and rejected-CVE records behind each advisory (what the REST API sends as `source_values`). A second catalogue's entry about an advisory that is already flagged now refreshes the cached answers of its repositories. The migrate fills the column for every advisory with today's assertions, so the upgrade itself owes no refresh; it runs at every migrate and touches only rows without a digest.
- **CI** installs zsh, so the docs' shell-example rule is compared with a real zsh on every push.

**0.29.300: the third review round's Low items. No new table or column, no configuration change; `aveloxis migrate --skip-views`.**

- **Case variants off the configured GitLab instance, added at once.** Two case spellings of a GitLab URL on another host (stored as generic git) added at the same moment are now one repository too: such an add waits for any other add of the same URL in any letter case. During a rolling deploy a process still on 0.29.299 adds without that wait, so such adds at the same moment can still become two rows until every process runs 0.29.300. A failed lookup of the stored spelling now fails the add instead of writing a row. Duplicates can come from 0.29.296–0.29.299 (one after the other on 0.29.296–0.29.298, at the same moment on 0.29.299). `dedup-repos` does not merge them (they are generic git to it); if you ran those builds, find them with `SELECT lower(repo_git), array_agg(repo_id ORDER BY repo_id) FROM aveloxis_data.repos WHERE platform_id = 3 GROUP BY 1 HAVING count(*) > 1` and remove the extra one by hand (a generic-git host can be case-sensitive, so check each pair is a GitLab host first).
- **The host-guard line** now also appears for `register-mailing-list`, `load-apache-lists` and `mark-gone-repos`, which look repositories up by URL; their lookups now answer as `serve`, the web and the API do for a GitLab URL off the configured instance.

**0.29.299: the second review round's Low items. No new table or column, no configuration change; `aveloxis migrate --skip-views`.**

- **Case variants off the configured GitLab instance.** A GitLab URL on another host is stored as generic git (0.29.296); two spellings of it that differ only in letter case, added one after the other, are now one repository, as on the configured instance. Two spellings added at the same moment could still become two rows on this release (0.29.300 closes that).
- **`backfill-repo-metadata`** skips a GitLab repository off the configured instance (`skipped_gitlab_off_instance`, one ERROR line per run) instead of counting it as failed.
- **The host-guard line** now also appears for `start`, `deploy-checklist --pending` and the advisory-source commands, which open the database through a helper.
- **`heal-collection-gaps --dry-run`** names the off-instance candidates apart in its last line.

**0.29.298: the review round's fixes for 0.29.296 and 0.29.297. No new table or column, no configuration change; `aveloxis migrate --skip-views`.**

- **One start line.** Every process that adds or collects repositories logs `GitLab host guard: …` with `gitlab_instance`, the instance the guard compares against (or `none` when `gitlab.base_url` is empty).
- **A redirect to another host.** When prelim follows a redirect of a GitLab repository to a host that is not the configured instance, the same job collects it git-only (as for a stored row on such a host); before, that one job still called the configured server's API.
- **`heal-collection-gaps`.** A GitLab repository off the configured instance is skipped with one ERROR line per run and counted as `skipped_off_instance`, not as a failure, so a run that is otherwise clean exits 0. `--dry-run` says it would be skipped.
- **A case variant** of a GitLab repository an earlier release stored on another host is now that row, not a second one.
- **The `gl_*` columns.** An account on a GitLab server other than the configured one never changes the `gl_*` columns of a row that holds an account on the configured server (no such server is collected yet; this is for a later release).
- **CI.** One database-backed lockfile test moves to the integration workflow, where the database is; the comment-strip ratchet tracks values (its baseline is regenerated: 1,082 sites).

**0.29.297: tests and CI, and one log line. No new table or column, no configuration change; `aveloxis migrate --skip-views`.**

- **The re-linker's wait line.** `advisory re-linker: waiting for the package-key fills` is logged once each time the re-linker starts waiting, not on every pass. When `collection.package_key_fill_rows` is `0` the fills never complete on their own, and the line is a WARN that names the setting.
- **Nothing else changes at run time.** The rest is tests (tests still owed for earlier releases and for mutants that had survived, the neighbour-row sweep, the listing fixtures, migrate over duplicate list rows), two CI steps (the collector's race-reduced tests without the race detector; an allowed-to-fail scancode install without the pluggy bound) and shell examples in the docs reworded so zsh accepts them.

**0.29.296: contributors from several servers, the storage step. No new table or column, no configuration change; `aveloxis migrate --skip-views`.**

- **GitLab on another host is git-only.** A GitLab repository URL whose host is not the configured GitLab instance (`gitlab.base_url`; gitlab.com by default) is stored as a generic git repository on every add path, with a warning. A repository an earlier release stored as GitLab on such a host is collected git-only: prelim and the API phases are skipped, its job is recorded not successful with the reason in `last_error`, `force_full_collect` is set, and it is never marked gone. Find such rows before upgrading: `SELECT repo_id, repo_git FROM aveloxis_data.repos WHERE platform_id = 2 AND repo_git NOT ILIKE 'https://gitlab.com/%'` (adjust the host for a self-hosted instance). Detail: [collection pipeline](../guide/collection-pipeline.md#a-gitlab-repository-off-the-configured-instance).
- **Contributor ids above 2³².** A user number above 2³²−1 derives an id whose last byte is `0x01` (layout B′). No stored id changes: every id for a number below 2³² is byte for byte what it was, and no row of the measured databases was in the earlier eight-byte layout.
- **Mirror columns.** Each `gh_*` and `gl_*` mirror column of `contributors` has a registered write policy; what the writers do is unchanged for github.com and the configured GitLab server.

**0.29.295: the Gradle reader follows Gradle's own order. No new table or column, no configuration change; `aveloxis migrate --skip-views`. This release completes the Maven and Gradle corrections to 0.29.286.**

- **Deployment.** The hold of 0.29.284 to 0.29.294 is lifted: their "do not deploy" and "still not for deployment" notes do not apply to this release or any later one.

- **What changes.** Each Gradle build is evaluated the way Gradle evaluates it: the settings file first (which directories are projects), `gradle.properties` as Java reads them, then each project, root first, in one pass from top to bottom. `allprojects`, `subprojects`, `project(':x')` and `apply from:` take effect where they are written; `afterEvaluate` runs last. A statement the reader cannot evaluate makes only the names it could set unknown. Detail and the known differences: the Gradle section of [Analysis](../architecture/analysis.md).
- **Lockfiles.** Where dependency locking is on, the lock state decides the version; the static reading is not used for that dependency.
- **`not_a_project`.** A build file that no build evaluates (not included by any settings file) keeps its rows without a version, with the new `version_reason` `not_a_project`. The REST API lists it with the other reasons.
- **Files and links.** Every file the reader opens goes through `os.Root` on the clone: nothing outside the clone is read, and links are followed as the kernel follows them, within bounds (refused: links that leave the clone, absolute links, more than 16 links on one path).
- **What you will see.** At each Gradle repository's next analysis its dependency versions move toward what Gradle builds; some versions stored before are now withheld, with their reason.
- **Tests.** The per-package test timeout is 120 minutes.

**0.29.294: tests and CI only. No schema or configuration change; `aveloxis migrate --skip-views`. Still not for deployment: the Gradle corrections to 0.29.286 follow.**

- Nothing changes in what Aveloxis collects or stores. The contributor tests draw their GitLab account numbers from one allocator that never hands out a number already in the database, and the test suite's per-package timeout is 60 minutes.

**0.29.293: the Maven reader follows Maven's own order. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Still not for deployment: the Gradle corrections to 0.29.286 follow.**

- **What changes.** Each Maven build is read the way Maven builds it: the build's command line (`.mvn/maven.config`, `.mvn/jvm.config`) first, then profile activation, inheritance, one interpolation, then imports, started at the root pom of each build. A pom that two builds reach is read with each; a value they do not give alike is withheld (`value_not_read`). Detail and the full rules: the "Maven: read as a tree" section of [Analysis](../architecture/analysis.md).
- **Settings files.** A build whose `maven.config` names a settings file (`-s`, `--settings`, `-gs`, `--global-settings`), or moves where Maven looks for its own (`-Duser.home`, `-Dmaven.conf`), is not read: its rows are withheld and the log names the option. The building machine's own settings are never read.
- **Stored extracts.** A fetched parent or BOM stored in the old shape is fetched again at the next analysis.
- **What you will see.** At each Maven repository's next analysis its dependency versions move toward what Maven builds; some versions that were stored before are now withheld, with their reason. The known differences from Maven are listed in the same section.
- **Gradle** is unchanged in this release.

**0.29.292: login is not identity. No new table or column, no configuration change; `aveloxis migrate --skip-views`. Still not for deployment: the corrections to 0.29.286 follow.**

- **What changes.** Every contributor write that has a forge user number decides by the number. A login decides only where there is no number. A numbered account whose login another row holds (a login GitHub handed on, or a GitHub and a GitLab account with the same username) now gets its own row at its derived id, with an empty `cntrb_login`, instead of being attached to that row. The REST API and 8Knot show such a row's `gh_login` or `gl_username` (0.29.291). Detail: [Login is not identity](../architecture/contributor-resolution.md#login-is-not-identity).
- **Existing rows are not rewritten.** A row that already carries a second account keeps it; see [What is not closed](../architecture/contributor-resolution.md#what-is-not-closed).
- **`aveloxis merge-cntrb-collisions`** never merges a pair whose loser is another account's row (another user number in its mirror, its identity rows or its derived id). It counts those pairs in its plan line, on a dry run too, and in its final line (`left_loser_carries_another_account`). Each pair is merged in its own transaction and checked again under its locks; a pair that changed since it was sampled is skipped and counted (`batch_skipped_changed_since_sampled`).
- **New counters** in the commit resolver's line (`aliases_not_written_row_merged`, `canonicals_not_written_row_merged`) and in the mailing-list sender pass's line (`row_merged_away_retried_next_tick`). Each counts a write refused because a merge soft-deleted its row; nothing is written to a soft-deleted row by these paths.
- **`aveloxis migrate-cntrb-ids`**: run it with collection stopped. Processes running meanwhile can keep a moved contributor id in their caches until they are dropped.

**0.29.291: one rule for the login shown for a contributor. This release changes three 8Knot view definitions, so it needs a PLAIN `aveloxis migrate` (not `--skip-views`). Still not for deployment: the corrections to 0.29.286 follow.**

- **What changes.** The login shown for a contributor is the first non-empty of `cntrb_login`, `gh_login` and `gl_username`. Before, a contributor whose `cntrb_login` was empty and who had a GitLab username showed an empty login in the REST API, and showed an empty `login` in 8Knot whatever other login it had. Nothing changes for a contributor with a `cntrb_login`.
- **Where.** The REST API (the contributor list, top contributors, contributors elsewhere, contributor activity) and the `login` column of `explorer_contributor_actions` (and its alias `augur_new_contributors`), `explorer_new_contributors` and `explorer_contributor_recent_actions`. Column names, types and order are unchanged; row counts are unchanged; an action with no contributor row keeps a NULL `login`.
- **The migrate.** Run `aveloxis migrate` with no `--skip-views`, on every database, with the processes stopped. It drops and re-creates the whole 8Knot view set, the same work as the weekly rebuild: allow that time. With `--skip-views`, and with `refresh-views`, nothing fails and the three views keep the old definition. The checklist carries a check that prints 3 when the new definitions are in place.
- **Hide automation accounts** (top contributors) tests the login that is shown, so a machine account known only by its GitLab username is hidden by the same rules as any other.
- **The automation-phantom heal** (a once-only step) no longer takes a row that carries a forge user number, on the row or on an identity row. It could soft-delete a real account whose three login columns were empty and whose address looked automated. On a database that has already run the heal this changes nothing: the step does not run again, and nothing detects a row it took earlier.
- **Why now.** A later release in this series gives a forge account its own contributor row when its login is already held by another account's row; that row has an empty `cntrb_login`. This release makes every reader show such a row correctly first.

**Known and unchanged.** A program that reads `aveloxis_data.contributors.cntrb_login` itself, and not through these views, still sees the empty value. In the issue-comment action of two of the views the `login` is the commenter's while `cntrb_id` is the issue reporter's; that is older than this release.

**0.29.290: tests only. Nothing changes for a running installation; still not for deployment (the corrections to 0.29.286 follow).**

- The test of the lock bound of the contributor steps needs a database role that may change `deadlock_timeout` inside a transaction. Where the role may not, the test now fails and says what to ask for (`GRANT SET ON PARAMETER deadlock_timeout TO <role>`, PostgreSQL 15 or later, run by a superuser); it used to skip. This concerns the role the tests run as. The collection code only reads the setting and needs no new privilege.

**0.29.289: the correction to 0.29.284. No new table or column; nothing to run by hand. Still not for deployment: the corrections to 0.29.286 follow.**

- **What 0.29.284 got wrong.** It kept a later address as a contributor's alias when the forge's user id was linked to that contributor. But that link is itself made by a matching login: when a different person is observed under a login an existing row holds (a recycled GitHub login, or the same username on GitLab), the first observation links their account to the row, and the second wrote their address as that row's alias. A review proved it with a test.
- **The rule now.** An address or a replaced login is kept only for the contributor row that was created for that forge user id. A row reached by a matching login keeps neither. The 0.29.284 entry below is rewritten to say this and what it excludes, and its two measurement queries apply the rule.
- **Do not run `aveloxis migrate-cntrb-ids` to widen this.** That command moves a row to the id of any forge account linked to it and does not test how the link was made, so it can move a row onto another person's id; from then on that person's addresses are kept for the row. If the command has been run on a database, check that database before deploying.
- A deleted merge-loser's alias in another letter case no longer costs seven statements and a warning at every observation; it is left alone, silently.
- The lock bound of these steps no longer lengthens a shorter `lock_timeout` already in force.
- A replaced login is counted as kept only once its step has succeeded.

**Not closed, and known.** When a different person is observed under an existing row's login, two older writes still happen: the login is recorded in that row's login history as an observation, and the row's empty GitHub or GitLab user id is filled with the other person's. An email-only contributor linked to a GitHub account by address search, and then observed in a listing, ends as two rows. Both predate these releases and belong to the work on login matching.

**0.29.288: a GitLab git author is no longer stored under a human name. No new table or column; nothing to run by hand. Not for deployment yet: the corrections to 0.29.284 and 0.29.286 are still to come.**

- **What was wrong.** GitLab lists the people who committed to a project by git author name and address only: no username, no user id. Aveloxis stored the NAME in `cntrb_login`, the column that means "forge username". Such a row was looked up on GitHub as if the name were a login, and a later GitHub user whose login equalled the name was merged into it.
- **What happens now.** A git author is stored by its address: `cntrb_login` empty, the name in `cntrb_full_name`, the address in `cntrb_email`. It is found again by that address, in any letter case, never by its name. Two people who share a name are two rows. A GitHub user whose login equals an author's name gets a row of its own.
- **No address, no row.** An entry whose address is blank, a noreply address or an automation address makes no contributor row; before, it made one under the name. A name longer than 1,344 bytes is not stored (the row is made without it): the full-name column is indexed, and an index entry has a size limit.
- **Existing rows are not written.** A row that already holds the address is found and left exactly as it is, name-as-login included. Rows that hold a name in `cntrb_login`, and rows already merged with a GitHub account that way, are not corrected by this release.
- **Counts can rise for GitLab repositories.** Commits are attributed to people by address when a page is read. An address that had no contributor row before, such as a person's second address, or the second of two people who shared one name row, now has one, so its commits count for a person. Addresses that already had a row are unchanged.
- **Cost.** One statement per batch of 500 authors when all are known. A new author costs five statements, 32 authors to a transaction.
- The mailing-list path, which also makes email-only contributors, sends the statements it sent before.

**Known and not fixed.** Two writers that record one address in two letter cases at the same moment can leave two rows for it. An address that is a registered mailing list still gets a contributor row, as before.

**0.29.287: fixes from the review of 0.29.285, and tests. No new table or column; nothing to run by hand. Not for deployment: see the first point.**

- **Do not deploy 0.29.284 to 0.29.287.** A review found that 0.29.284 can keep one person's address as another contributor's alias when the two share a login, and that 0.29.286 made some Gradle and Maven answers worse than before it. The releases after this one correct both. Nothing below changes that.
- **A GitLab user whose lookup gets no answer is not asked again at every tick.** Such a lookup is not recorded in the database, so that a rate limit is never mistaken for "this user has no profile", and it was therefore repeated at every tick, each time through ten retries. That user now rests for one hour, then four, then nine, up to a week, for as long as `serve` runs; an answer forgets the count. Two lookups in a row with no answer end the tick's pass, since that is the instance not answering. (0.29.285 ended the pass at the first, which let one such user block everyone behind it.)
- **The GitLab instance guard of 0.29.285 could lock itself out.** With `gitlab.base_url` set to an empty value and GitLab keys loaded, its first tick recorded a blank instance, and every real one was then refused. No blank instance is recorded now. The instance is compared without `http://` or `https://`, so the same host under the other scheme is the same instance. The contributor page says how to record a new address for the same instance, and that the same row switches the GitLab lookup off.
- **`collect --analysis` log lines.** A phase cancelled by something of its own while the run was alive was logged nowhere; it is logged as failed. A missing clone is a warning whether or not a stop followed, and the line says the SBOMs and the scan ran only when the scan returned.
- **Tests.** Every block the Maven reader gained in 0.29.286 is now executed by a test that reads a pom tree and checks the answer.

**0.29.286: the Maven and Gradle readers are corrected against Maven and Gradle themselves. No new table or column; nothing to run by hand. Dependency versions of Maven and Gradle repositories change at their next collection.**

Aveloxis reads Maven and Gradle builds from rules, without running the tools. 0.29.280 added a harness that runs the real tools over generated builds and compares. This release corrects what it found.

**Maven**

- **A default profile is switched off when another profile of the same pom is active.** The reader kept it on, and so used the default profile's property or managed version where Maven uses the pom's own.
- **Profiles activated by a property or a file are now evaluated.** A profile activated by `!name` (active when the property is not set) was ignored; its properties, managed versions, imports and modules now apply. A file activation is decided from the clone, in the directory of the pom being built, and never follows a path or a link out of the clone. The reader assumes no `-D` property is given.
- **A profile that depends on the machine is not guessed (new reason `profile_not_determined`).** A profile activated by the JDK, the operating system or a property of the building machine cannot be decided from a repository. What such a profile would change, and what a default profile beside it sets, now has **no version** and the reason `profile_not_determined`. Before, the reader gave a version as if the profile were off and the default on. **This layout is common** (a default profile beside JDK or operating-system profiles), so expect versions to fall there, and with them the findings that rested on those versions.
- **A dependency with a `<type>` or `<classifier>`** takes a managed version only from an entry of the same type and classifier. It took the plain jar's.
- A pom and an active profile that both declare a dependency with versions give one row, the profile's, as Maven builds one dependency. A BOM in a default profile's `<modules>`, or in a module pom with another file name, is now found.

**Gradle**

- **`gradle.properties` against `ext`.** A name looked up in a project is taken, nearest first, from the project's own script; from assignments made on it by a parent's `allprojects` or `subprojects` block; from its own `gradle.properties`; from the root's `gradle.properties`, which Gradle sets on every project; and then from its parent project. The reader let a root `ext` value beat the root's `gradle.properties` in a subproject, and let a `subprojects {}` assignment reach the root project.
- A version written with a name the build assigns twice has no version and the reason `value_not_read`. It had neither.

**Still different from the tools, and listed in the harness:** a dependency that only a switched-off profile declares is still a row (the inventory is of what the files declare); a module pom not named `pom.xml` is not read for its own dependencies; a version catalogue written inside `settings.gradle` is not read; a clone's `.mvn/maven.config` can carry `-D` and `-P` and is not read; a parent pom fetched from a repository keeps the earlier rule for its profiles.

The API reference, the schema page and the analysis page describe `profile_not_determined`.

**0.29.285: fixes from the review of 0.29.283. No new table or column; nothing to run by hand.**

- **The GitLab profile lookup asks one GitLab instance only.** A GitLab user id is a number of one GitLab instance, and nothing on a contributor row says which instance it came from. The lookup added in 0.29.283 asked whatever `gitlab.base_url` named. After that setting is pointed at another instance the same numbers are other people there, and their company and location would have been written. The lookup now records the instance it first asks and asks no other; with another instance configured it stays off, with one warning in the `serve` log, and collection is not affected. **If you changed `gitlab.base_url` on a database before this release**, its contributors already carry GitLab ids of two instances and this release cannot tell them apart: the lookup will ask the instance configured at its first tick, for all of them. On such a database the lookup can write another person's company and location onto a GitLab member, and this release has no switch for the GitLab lookup alone: do not run it there until the ids of the instance no longer configured have been dealt with.
- **An unreachable GitLab no longer holds the GitHub lookup back.** The GitLab half runs after the GitHub half, and ends its pass at the first lookup that gets no answer.
- **Digest.** The sentence added in 0.29.283 under the top section, that waiting findings new since the last digest are "listed first below", was false for a finding below the severity floor, for one past the ordinary section's 50 lines, and when there is no ordinary section. It is removed; the configuration page has the conditions.
- **`collect --analysis`**: when a repository has no clone and a stop comes before the SBOMs and the scan, the log no longer says they ran.
- A stored empty company or location stays an empty string when the GitLab lookup finds nothing (0.29.283 turned it into NULL).

**Not closed, and known.** "Requires GitHub evidence" does not stop evidence being attached by a login collision. A GitLab git author stored under the name `alex` has no forge evidence; when a GitHub commit later resolves to the GitHub login `alex`, the commit resolver finds that row by its login and writes GitHub's `alex` onto it, and from then on the row has GitHub evidence. The row is found by login because a contributor row is a person and logins are one namespace across forges; that predates these releases. The cure is to stop storing a git author's name as a login.

**Capacity.** The GitLab lookup takes 100 contributors a tick, newest first. At the default 30-minute tick that is 144,000 lookups in the 30-day cooldown; a database with more GitLab members without a company and a location than that never reaches the oldest.

**Corrections.** Four places still described the enrichment as GitHub-only or `collect --analysis` as running after a "successful" collection (the collection pipeline page, three passages of the contributor page, the `enrich_interval_minutes` row, the command reference and the start-up log line). The API guide's "stuck ticker" rule now says that a contributor that is never looked up stays pending for good.

**0.29.284: later addresses and replaced logins of a contributor are kept. No new table or column. Run the two measurement queries below before deploying.**

- **What changes.** A contributor's `cntrb_email` is the first address observed and is never replaced. Until now a later, different address a forge reported for the same contributor was dropped. It is now kept as a row of `contributors_aliases`. A login that an observation replaces (a rename on the forge) is kept in `contributor_login_history` with the source `replaced`.
- **Only for the row at that forge user's deterministic id.** The alias and the history row are written only when `contributor_identities` already holds the forge's numeric user id for that contributor and the contributor's `cntrb_id` is the deterministic id of that platform and user id, which is the id a row gets when it is created for a forge user. The identity row alone is not enough: one is also made for whichever contributor an observed login reached, so another person under a recycled GitHub login, or under the same username on the other forge, would have had their address kept as the stored contributor's alias.
- **What that excludes.** A contributor matched by a name alone, such as a GitLab git author, gets neither. Neither does a contributor whose row is not at the deterministic id of the observed forge user, although it may be the same person: a row with a random id (written before deterministic ids, or made from a name or a commit author) that a login match linked to a forge user; a row linked to a second forge account by its login, for that account; and an email-only row the commit resolver's address search linked to a GitHub user, together with the second row the batch upsert then creates for that user. A row the commit resolver creates for a GitHub user is at the deterministic id and keeps a new address from the second batch observation on. A contributor created by an observation takes that observation's address as its `cntrb_email`; a later, different one is kept from the next observation on.
- **Do not run `aveloxis migrate-cntrb-ids` to widen this.** A row at a deterministic id is not certainly that forge user's. That command moves a row to the deterministic id of an identity row that points at it and does not test how the identity was linked. It therefore also moves a row that a login match linked to another person's forge account onto that account's id, and from then on that person's addresses and replaced logins are kept for the row. This is a known residual; a database on which the command has already been run can hold such rows.
- **An address somebody else holds is left.** If another live contributor holds the address, as an alias or as their own `cntrb_email`, nothing is written and the batch logs one warning with a count and the first pair of ids. One exception, as before this release: an alias whose owner is a merge's deleted loser moves to the live contributor the address is observed for, when the alias row is for exactly that address. A deleted loser's alias in another letter case is left as it is; nothing is sent or logged for it.
- **Never kept:** a blank address, a noreply address, an automation address.
- **These steps cannot fail a collection.** Each runs in its own savepoint and waits for a lock no longer than the server's `deadlock_timeout`. One that cannot have its lock, or fails, is skipped, counted and reported in one warning per batch.
- **Cost.** An observation with nothing new sends the statements 0.29.283 sent. The contributor upsert returns two more columns. For a contributor observed with a forge user id they cost it one probe of the identity table and one of the contributors primary key, and a second probe of the identity table when the observed address is not the stored one and the row is the one at that user id's deterministic id. An address or a replaced login that is new and can be written costs five more statements in a batch and four in the resolver, once. When the alias insert finds the address taken (a deleted loser's row to move, or a concurrent writer), one or two more statements follow it.
- **What follows from the new alias rows.** A commit authored with an address a forge reported for a contributor now resolves to that contributor through the alias, and the affiliation map gains those addresses' domains. That is the purpose, and it moves attribution. The first collection cycle after the deploy writes the backlog.
- **Not changed:** `cntrb_email` and `cntrb_canonical`, the affiliation rule, merges, the mailing-list path, and every alias a contributor already has.

**Before deploying, on each database (read-only; they need the two `lower()` address indexes of 0.29.141):**

How many contributors would gain an alias when next observed, as far as stored data shows. It cannot show addresses that were never stored. The third condition is the rule above: the contributor is the row at the deterministic id of the identity row's forge user, written as the store derives it. That id is empty for an identity on a host that is not a forge (a git-only host), so such a row counts in neither query, as no address is kept for one. Both queries still count a row that `migrate-cntrb-ids` moved onto another user's id.

```sql
SET statement_timeout = '15min';
SELECT count(DISTINCT c.cntrb_id) AS contributors_that_would_gain_an_alias,
       count(*) AS identity_rows_with_such_an_address,
       count(DISTINCT c.cntrb_id) FILTER (WHERE btrim(COALESCE(c.cntrb_email, '')) = '') AS of_them_with_no_stored_address,
       count(DISTINCT c.cntrb_id) FILTER (WHERE ci.platform_id = 1) AS of_them_github,
       count(DISTINCT c.cntrb_id) FILTER (WHERE ci.platform_id = 2) AS of_them_gitlab
FROM aveloxis_data.contributor_identities ci
JOIN aveloxis_data.contributors c ON c.cntrb_id = ci.cntrb_id
WHERE ci.platform_user_id > 0
  AND COALESCE(c.cntrb_deleted, 0) = 0
  AND c.cntrb_id = (CASE WHEN (ci.platform_id IN (1, 2) OR ci.platform_id BETWEEN 100 AND 199) THEN
        (lpad(to_hex(ci.platform_id::int & 255), 2, '0') ||
         CASE WHEN ci.platform_user_id::bigint BETWEEN 0 AND 4294967295
              THEN lpad(to_hex(ci.platform_user_id::bigint), 8, '0') || '0000000000000000000000'
              ELSE lpad(to_hex(ci.platform_user_id::bigint), 16, '0') || '00000000000001' END)::uuid END)
  AND btrim(COALESCE(ci.email, '')) <> ''
  AND lower(btrim(ci.email)) <> lower(btrim(COALESCE(c.cntrb_email, '')))
  AND lower(btrim(ci.email)) NOT LIKE '%@users.noreply.github.com'
  AND NOT aveloxis_data.is_automation_email(btrim(ci.email))
  AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributors_aliases a
                  WHERE lower(a.alias_email) = lower(btrim(ci.email)))
  AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributors e
                  WHERE lower(e.cntrb_email) = lower(btrim(ci.email))
                    AND e.cntrb_id <> c.cntrb_id AND COALESCE(e.cntrb_deleted, 0) = 0);
```

How many observations would be logged and left because another live contributor holds the address, and the two standing populations behind that. The first figure is roughly the number of warnings' worth of pairs every collection cycle will count.

```sql
SET statement_timeout = '15min';
SELECT
  (SELECT count(*)
   FROM aveloxis_data.contributor_identities ci
   JOIN aveloxis_data.contributors c ON c.cntrb_id = ci.cntrb_id
   WHERE ci.platform_user_id > 0
     AND COALESCE(c.cntrb_deleted, 0) = 0
     AND c.cntrb_id = (CASE WHEN (ci.platform_id IN (1, 2) OR ci.platform_id BETWEEN 100 AND 199) THEN
           (lpad(to_hex(ci.platform_id::int & 255), 2, '0') ||
            CASE WHEN ci.platform_user_id::bigint BETWEEN 0 AND 4294967295
                 THEN lpad(to_hex(ci.platform_user_id::bigint), 8, '0') || '0000000000000000000000'
                 ELSE lpad(to_hex(ci.platform_user_id::bigint), 16, '0') || '00000000000001' END)::uuid END)
     AND btrim(COALESCE(ci.email, '')) <> ''
     AND lower(btrim(ci.email)) <> lower(btrim(COALESCE(c.cntrb_email, '')))
     AND lower(btrim(ci.email)) NOT LIKE '%@users.noreply.github.com'
     AND NOT aveloxis_data.is_automation_email(btrim(ci.email))
     AND (EXISTS (SELECT 1 FROM aveloxis_data.contributors_aliases a
                  JOIN aveloxis_data.contributors o ON o.cntrb_id = a.cntrb_id
                  WHERE lower(a.alias_email) = lower(btrim(ci.email))
                    AND a.cntrb_id <> c.cntrb_id AND COALESCE(o.cntrb_deleted, 0) = 0)
          OR EXISTS (SELECT 1 FROM aveloxis_data.contributors e
                     WHERE lower(e.cntrb_email) = lower(btrim(ci.email))
                       AND e.cntrb_id <> c.cntrb_id AND COALESCE(e.cntrb_deleted, 0) = 0))
     AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributors_aliases mine
                     WHERE mine.cntrb_id = c.cntrb_id AND lower(mine.alias_email) = lower(btrim(ci.email)))
  ) AS observations_that_would_be_logged_and_left,
  (SELECT count(*)
   FROM aveloxis_data.contributors_aliases a
   JOIN aveloxis_data.contributors o ON o.cntrb_id = a.cntrb_id AND COALESCE(o.cntrb_deleted, 0) = 0
   JOIN aveloxis_data.contributors e ON lower(e.cntrb_email) = lower(a.alias_email)
                                     AND e.cntrb_id <> a.cntrb_id AND COALESCE(e.cntrb_deleted, 0) = 0
   WHERE a.alias_email <> ''
  ) AS aliases_that_are_another_live_contributors_own_address,
  (SELECT count(*) FROM (
     SELECT lower(cntrb_email)
     FROM aveloxis_data.contributors
     WHERE COALESCE(cntrb_deleted, 0) = 0 AND btrim(COALESCE(cntrb_email, '')) <> ''
     GROUP BY 1 HAVING count(*) > 1) d
  ) AS addresses_that_are_the_own_address_of_two_or_more_live_contributors;
```

**Known and not fixed.** Two sessions that write the same address in different letter cases at the same moment can both succeed (the unique index compares bytes). A reader that matches an alias by exact text does not find one kept in another letter case. A collection cycle logs the "left" warning again for the same pairs every time; nothing remembers a pair was reported. The larger contributor upsert was not timed against a production-sized database.

**0.29.283: fixes from a fresh review of 0.29.277 to 0.29.282. No new table or column; nothing to run by hand.**

- **The GitHub profile lookup now requires GitHub evidence.** 0.29.278 said it had stopped GitLab contributors being looked up on GitHub. It had not, for the largest group: a GitLab project's git contributors, which GitLab lists by git author name and address only. Aveloxis stores that name in the login column, the row carries no forge evidence, and 0.29.278 still offered such rows. A commit author named `alex` was looked up as GitHub's `alex`, and that account's profile and GitHub identity were written onto the row. A contributor is now offered for the GitHub lookup only when its row carries a GitHub login or a GitHub identity for that login. A contributor with no forge evidence is no longer looked up; it still gets its identity from the commit resolver and the address search.
- **Rows already written with another person's GitHub profile are not corrected, and they still count as having GitHub evidence**, so they go on being looked up under that login. This release does not find or count them.
- **GitLab members are looked up on GitLab.** A contributor with a GitLab user id, no GitHub evidence, no company and no location is looked up on the configured GitLab instance by that numeric id. Only the company and the location are written, only where they are empty, and only onto the row that carries that id. **This is new traffic**: up to 100 requests per enrichment tick, with a GitLab key, against the budget collection uses. The figure of 100 is provisional.
- **The enrichment work directory is one `serve` made itself.** If a directory of this process's name already existed and could not be removed, `serve` logged it and used the directory anyway. On a temporary directory other users can write to, someone else could have made it first and replaced a downloaded file before it was read. `serve` now removes the name, makes the directory anew, and on any failure uses the system's temporary files. A link named like a work directory is no longer treated as one.
- **`collect --analysis` runs after every collection, as `serve`'s job does.** The 0.29.281 note, the flag's help and the command reference said "after a collection that succeeded". `collect` has no such notion: it counts its phases' failures and goes on. The words are corrected; what runs is unchanged, except that a phase that had failed before a stop is now logged.
- **Digest wording.** When flagged findings wait, the top section said they "are not named here", which was false for those listed first in the ordinary section; it now says they are not named in that section. The configuration page says what the ordinary section's 50 lines go to first, and that a waiting finding listed below is counted twice in the subject.

**Corrections.** The 0.29.278 note said identity rows with user id 0 "are read by nothing"; two readers take them. The digest paragraph of the configuration page still said a mail itemizes up to 50 findings (it is 50 per section), that findings enter by first detection (it is the time they entered exposure), and that a failed first run pins its window in the stamp file (it is the database).

**0.29.282: a failed analysis clone is cleaned up. No new table or column; nothing to run by hand.**

- For each job `serve` makes a temporary full clone for the dependency analysis and keeps it for the scorecard phase, which removes it. When that clone failed, the scorecard phase never received it, and whatever git had written stayed in the temporary directory. git removes its own target when it fails by itself, so in practice this was a clone cut short by a stop of `serve`. The analysis now removes any clone it does not hand on.
- Directories left by earlier releases are named `repo_<id>_<number>` in `aveloxis-analysis` under the system's temporary directory. Deleting them is optional; with `serve` and every `aveloxis collect` stopped, as the user `serve` runs as:

  ```bash
  rm -rf -- "${TMPDIR:-/tmp}"/aveloxis-analysis/repo_*_*
  ```

**0.29.281: `aveloxis collect --analysis`. No new table or column; nothing to run by hand.**

- **New flag, off by default.** `aveloxis collect <url> --analysis` also runs, after each repository's collection, the three analysis-side phases `serve` runs for every job, in its order: dependency analysis, SBOM generation and the vulnerability scan, with the same collection settings. Without the flag `collect` does what it did.
- **It contacts the package registries and OSV.dev** from the host it runs on. OpenSSF Scorecard is not run by `collect`.
- A repository whose clone could not be made is not analysed; the coverage record says so, and the SBOMs and the scan still run on what is stored.
- **`aveloxis data-test`** now passes the flag to each side whose binary has it (it asks the binary's own `collect --help`), so its collecting runs fill the dependency, SBOM and vulnerability tables. When one side is a release without the flag, the report says that those tables are not compared like for like. A comparison made minutes apart can still differ where a registry or OSV changed its answer between the two runs.
- `serve` is unchanged in what it does: its three phases now read their settings from the one place `collect --analysis` reads them.

**0.29.280: test tooling only. Nothing changes for a deployment.** A harness for contributors runs the real Maven and Gradle over generated build trees and compares their answers with Aveloxis's readers (`docs/contributing/testing.md`). It found layouts where the reader stores a version the tool does not give; they are listed in the harness and are corrected in a later release.

**0.29.279: EUVD's whole list is read from its one file as well as its pages. No new table or column; nothing to run by hand. Only for a deployment that lists `euvd` in `collection.exploited_catalogues`.**

- **One more request per load, to the same host.** EUVD publishes its whole exploited list as one file (about 270 KB). Each load now reads it first and then walks the pages as before. The file gives every entry by its CVE and its EUVD identifier. The pages are still what give an entry's other identifiers, its GHSA identifier above all.
- **A walk that fails part-way no longer loses entries.** Before, a failed walk added only what its pages had shown. Now the whole file is added as well, so every entry is at least matched by its CVE; only the other identifiers of the unread pages are missing until a walk completes. Nothing is cleared by a failed walk, and the load is still reported as failed.
- **A file that cannot be read does not fail the load.** The walk alone decides it, as before this release; the log has one warning and the "enrichment source loaded" line carries a note.
- A page followed by more data is now refused, as the catalogue and the file are.
- What `euvd` means is unchanged: every entry of the list is shown as known exploited under that name, whichever list EUVD took it from.

**0.29.278: two contributor corrections and three lint findings. No new table or column; nothing to run by hand.**

- **The GitHub profile lookup leaves out contributors with GitLab evidence.** The periodic enrichment looks a contributor's stored login up on GitHub. A contributor whose row carried a GitLab id, a GitLab username or a GitLab identity, and no GitHub evidence, was looked up too, and when a GitHub account had the same login, that other person's company, location, address and GitHub identity were written onto the row. Such a contributor is no longer offered. **This did not close the whole class: see 0.29.283**, which requires GitHub evidence. Rows already written that way are not corrected by this release, and this release does not count them.
- **A contributor identity with no forge user id gets no identity row.** The batch upsert wrote one with user id 0, so every such identity of a platform shared a single row. `migrate` deleted those rows once, at v0.27.108, and the batch went on writing them, so a database can hold some again. This release stops writing them and does not delete them. (Corrected in 0.29.283: an earlier wording said nothing reads them; the commit resolver's mirror of GitHub columns and the login-history fill do.)
- `aveloxis heal-messages` makes one request fewer for each pull request it heals on the review side: a review listing was started and abandoned at its first item, its answer and its error unread.
- The linter reports nothing (three findings had been carried from earlier releases).

**0.29.277: the digest's sections, the enrichment's work directories and EUVD's terms. No new table or column; nothing to run by hand.**

- **Each section of the digest has its own 50 lines.** A digest named at most 50 findings in all, and the malicious and known-exploited section took them first, so a full top section left the ordinary section no line. Each section now names up to 50; one mail names at most 100.
- **A flagged finding that waits is named in the ordinary section too.** When more than 50 malicious or known-exploited findings are new, the rest wait for the next digests. One that is also new in the digest's window, at or above the severity floor and inside the two include settings is now listed first in the ordinary section, with a line saying what it is flagged as. Before, it was only counted there, and if its flag cleared before its turn no mail ever named it. One that is outside the window or below the floor is still named only at its turn.
- **`serve` removes the enrichment work directories of dead processes.** A `serve` that was killed during the weekly CVE load left `aveloxis-enrich-<pid>` in the system's temporary directory, up to about 1.5 GB; it was reported and left. At its start `serve` now removes each such directory whose process id no process has, and logs what it removed, what it left and what it could not remove. A directory whose id belongs to a running process is left: that may be another `serve`, or an unrelated process the system gave the same id, in which case the directory stays until that process ends and a later start finds it. **If two containers share one temporary directory**, each sees the other's `serve` as dead and removes its directory, which fails that `serve`'s running load until its next interval: give each container its own `TMPDIR`.
- **EUVD's terms are recorded** in the configuration page (`collection.exploited_catalogues`). The catalogue stays off by default.

**0.29.276: fixes from a review of 0.29.271 to 0.29.275. No new table or column; nothing to run by hand.**

- A refresh of the package views that succeeds, on its schedule or on request, now ends the rest that a failed requested refresh was taking. In 0.29.273 only a requested success ended it, so after a fault had passed the views could still lag re-linked findings for hours.
- When re-linking was interrupted in a batch taken at its full size, an advisory change that joined the batch late went unseen. It is seen now, and the batch is walked again.

**0.29.275: a test only. Nothing changes for an operator.**

It adds the end-to-end test that a digest run names no more malicious or known-exploited findings than one mail holds, records only those, and names the rest in the next run.

**0.29.274: the data test of the migration from 0.29.235, and the one thing it found. No new table or column; nothing to run by hand.**

- **A second migrate is a no-op again.** Each `aveloxis migrate` rewrote the time on the row of `aveloxis_ops.program_markers` that says whether the package views are keyed, although nothing had changed. Nothing read that time; the row is now written only when its state changes.
- **What the data test compared.** A database of three real, analysed repositories (2,508 dependency rows, 168 findings) was migrated by the release on `main` (0.29.235) and by this build, and the two results compared row by row and object by object. No existing row of any table differs. The new build adds thirteen new tables (the advisory store and the digest's and the sources' state), two empty columns on the findings, a foreign key from each finding to its advisory, four indexes and two marker rows, and seeds 114 advisories from the findings' own copies. The upgrade migrate took under half a second on that database; that says nothing about a fleet-sized one.
- **What it did not cover.** A scan, the feed, re-linking, the digest and the enrichment loads: the data test runs migrations only.

**0.29.273: the remaining open findings of the review rounds. No new table or column; nothing to run by hand.**

- **The advisory feed tolerates a line out of place.** `serve` read OSV's lists of modified advisories from the top and stopped at the first line older than what it had seen. One old line among newer ones hid every line below it. It now reads every line of the part it has downloaded and stops after a part whose last line is older.
- **A line dated in the future no longer stalls the feed.** The feed's place only moves forward. A line dated in the future used to move it past every real line, for good. The place is never set past the present now. A database whose place is already in the future is not repaired by this; none is known.
- **A failed refresh of the package views rests before it is tried again.** A refresh asked for after advisory changes, and failing, was tried again every five minutes for as long as the fault lasted. It now rests 1, 4, 9 hours and so on, and never longer than the scheduled refresh's interval. The log says so at WARN each time.
- When re-linking was interrupted and an advisory change that had not finished being written joined the unfinished batch, the repositories already passed were not looked at for it. The batch is now walked again from its first repository.

**For an operator with `collection.advisory_drain` off**: an advisory the feed tried to fetch and could not is kept as an empty row, and with the drain off nothing asks for it again once it is more than 24 hours old in OSV's list; a scan of a repository that holds it does. The configuration reference says so now.

**0.29.272: two open findings of the first review round, closed. No new table or column; nothing to run by hand.**

- **A scan no longer hangs or closes a finding on a crash inside an advisory read.** Before a scan closes a finding that OSV's answer left out, it reads the advisory to see whether it was withdrawn. If that read crashed (a record this build cannot decode), the crash was caught, but the advisory was treated as read, so its finding closed with no answer behind it. After six such crashes in one scan the check never returned and the scan hung. Each read is now caught on its own: the advisory counts as not read, its finding stays open for this cycle, and the log has the crash with its stack.
- **The EPSS score file is bounded by what it unpacks to.** Only the compressed download was bounded. A file that unpacks to more than 256 MB is refused; the real file is about 13 MB. A file with anything after its gzip stream is refused too. A refused file is logged and tried again after the source's backoff (1, 4, 9 hours and so on), and the scores of the last load stay.
- When the CVE record file holds two record files for one identifier, the first in the file's order is used and the log says how many were passed over. Which of the two was stored used to depend on the order of a batch.

**0.29.271: fixes from the seventh review round, the fourth in a row with nothing above Low. No new table or column; nothing to run by hand.**

- **`aveloxis advisory-sources confirm SOURCE` exits non-zero when the source is busy.** If `serve` is loading the same source at that moment, nothing is applied. The command said so and exited 0, which a script using `--yes` read as success. It now exits non-zero; run it again when the load has ended. Declining at the prompt still exits 0.
- With two `serve` processes on one database, the digest's last-sent time can no longer move backwards when the two commit out of order. It used to mail the window between them again.
- With two `serve` processes on one database and the "likely" band changed twice in quick succession, the first reset could mark the second as done. Each reset now writes only to its own record.
- `GET /api/v1/advisories/{id}` answers 404 for an identifier that is not valid text, where it answered 500 and logged an error.

**Correction to the 0.29.270 note.** To redo an interrupted reset of the "likely" band from an earlier release, change `collection.likely_lower_percent` and back, not the upper value. Both end in the right state, but the upper value flips every advisory's "likely" twice across the fleet and shows wrong values between the two starts.

**Known, as old as the digest, and now stated.** A finding whose scan was still writing while a digest ran is in no digest's ordinary section: that digest did not see it, and the next one starts after it. The top section and the vulnerabilities pages are not affected. See the digest section of the configuration reference.

**0.29.270: fixes from the sixth review round, the third with nothing above Low. No new table or column; nothing to run by hand.**

- **A change of the "likely" band that is interrupted is finished at the next start.** Changing `collection.likely_upper_percent` or `collection.likely_lower_percent` makes `serve` set every advisory's "likely" value again. If that start was stopped or failed part-way, the new band was already stored and later starts saw nothing to do: an advisory whose score lies inside the new band kept the old band's value for as long as its score stayed there. `serve` now records the reset as begun and a later start goes on from where it stopped. The error it logs says so; it used to say the old band was kept, which was wrong.
- **If that happened to you on an earlier release**, this release cannot tell: nothing recorded the unfinished reset. To redo it, change `collection.likely_lower_percent` and start `serve`, then change it back and start again. Each start logs `the facts of the likely band were set again`. Use the lower value, not the upper one: the reset reads only the upper value, so a change of the lower one corrects the stale facts and moves no other, while a change of the upper one and back flips every fact twice across the fleet and shows wrong values between the two starts.
- **A stop during the weekly CVE record read ends the read.** `aveloxis stop serve` during that read used to exit before the downloaded and unpacked files were removed, leaving about 1.4 GB in the work directory, as a kill does. The read now stops within the shutdown's wait and removes them.
- The start-up warning about leftover enrichment work directories lists directories only.

**In the web GUI** (deploy after the backend): the package list's count no longer says "packages with findings" (it has also listed flagged-only and declared-only packages since 0.29.252); a sort that an older server refuses falls back to the default order and says so, where the page used to fail and keep failing on reload; and a long advisory identifier in the package profile's figures wraps on a narrow screen.

**0.29.269: fixes from the fifth review round, the second with nothing above Low. No new table; nothing to run by hand.**

- **A rollback past 0.29.252 needs the older release's migrate.** Since 0.29.252 the package view can hold rows with no percentage and no severity (a package that is only flagged). A release before 0.29.252 cannot read such a row, and its `api` answers 500 on every fleet package page that contains one. If you roll back that far, run the older release's `aveloxis migrate` before starting it: it rebuilds the view in the older form.
- **Leftover enrichment work directories are reported.** `serve` keeps its bulk downloads in `aveloxis-enrich-<pid>` under the system's temporary directory and removes it on a graceful stop. A `serve` that is killed, or a host that goes down, during the weekly CVE load leaves it, with up to about 1.5 GB in it. At start `serve` now logs a WARN that lists such directories of other processes. It does not remove them, because one may belong to another running `serve`: delete those that belong to none.
- A package locked at two versions is no longer listed in both sections of one digest.
- A database that ran a build between 0.29.240 and 0.29.243 gets a column it lacked (`advisory_settings.relink_on`). No released or committed version is affected.

**Corrections.**

- A flagged finding that waits for a later digest is counted in that digest's ordinary section only when it is also new in the digest's window. The 0.29.268 note left that condition out.
- `withdrawn_at` on a package's advisory row: the API reference still said "always null"; it is set when the advisory was withdrawn after its findings had closed.
- The architecture page still said unconsumed re-link work is deleted "after two recollection cycles"; it is 12 intervals by default.

**Not verified.** The EPSS file's address answers with a redirect to the day's file. Whether that redirect goes to another host was not checked for these notes; on a filtering network, a failing EPSS load with the listed host allowed means it does.

**0.29.268: fixes from the fourth review round, the first with nothing above Low. No new table or column; nothing to run by hand.**

- **One more host to allow for the CVE records.** The weekly CVE file is a GitHub release download, and GitHub redirects that to its file host. The 0.29.242 host table did not list it. The host's name is GitHub's to choose and was not captured for this note (it has been a name under `githubusercontent.com`): find it in your proxy's or firewall's log of the refused request. On a network that allows only the listed hosts the CVE load fails each week (logged, retried, nothing lost; no new rejected CVE is learned).
- An error about a failed download whose text is withheld now says which network operation failed (a TLS alert reads `"remote error"`, a proxy's refusal `"proxyconnect"`).
- A flagged finding that waits for a later digest waits by its oldest detection; a newly locked version of the same package no longer sends it to the back.

**Corrections to the 0.29.267 note.**

- A flagged finding that waits is **counted** in that digest's ordinary section, not named there (the top section has taken all 50 lines), and only when it is also new in that digest's window and above the severity floor. One that is not, which is the usual case for an old finding a catalogue has just listed, shows only in the count of findings to follow. If its flag clears before its turn, no mail names it. The note said it could be named twice.
- The log line about a catalogue with no completed load is written at the run that first records a finding, once, not at every run.
- With a source switched off, scores and CVE record states are kept only for the CVEs the store already held; an advisory for a CVE first seen later gets none.

**0.29.267: fixes from the third review round. No new table or column; nothing to run by hand.**

- **The digest says when flagged findings are waiting.** A digest names at most 50 malicious or known-exploited findings. When more are new, the subject and the body now say how many wait (0.29.266 said so only in the `serve` log), and the next digests name them, longest detected first. A finding that waits and is above the severity floor is named in the top section when its turn comes. In the digest it waits through, it is counted (not named: the top section has taken all 50 lines) in the ordinary section only if it is also new in that digest's window and passes `mail.vuln_digest_include_transitive` and `mail.vuln_digest_include_dev`; otherwise its only sign there is the count of findings to follow. If its flag clears before its turn, no mail names it.
- **A catalogue that keeps failing part-way is reported.** A catalogue that adds entries and never completes a load (an EUVD walk that fails part-way each time) has its findings recorded and not mailed, run after run. At a digest run that records such findings for the first time, `serve` logs how many (at INFO, after the run is recorded); later runs say nothing more about them.
- **A stale mark from 0.29.248 to 0.29.265 is removed at start.** Those releases could mark a catalogue as loaded when it had only timed out, and its first real load would then be mailed as a backlog.
- An error about a failed download no longer carries another address through a nested cause.

**Corrections to earlier notes. Behaviour did not change; the text was wrong.**

- **Switching a source off removes nothing.** Removing a catalogue from `collection.exploited_catalogues`, or setting `collection.epss_scores` to `false` or `collection.cve_records_days` to `0`, stops the loads. What the last load recorded stays. A catalogue's entries are still applied to new advisories and, when the catalogue had completed a load, still mailed by the digest. Scores and CVE record states are kept only for the CVEs the store already held at that load, so an advisory for a CVE first seen later gets none. No command clears any of it.
- The advisory feed reads about 2 MB every 15 minutes, not "a few hundred kilobytes".
- Unconsumed re-link work is deleted after 12 recollection intervals by default (2 × `collection.archived_recollect_multiplier`), not two.
- With `collection.package_key_fill_rows: 0`, re-linking never starts.
- The limits of the digest stamp's owner file are now listed in the 0.29.266 note.

**0.29.266: fixes from the second review round, most of them in the vulnerability digest. No new table or column; nothing to run by hand.**

- **The digest's stamp file belongs to one database.** `~/.aveloxis/vuln-digest-last` now has a companion, `vuln-digest-last.owner`, that names the database the time belongs to (a digest of the cluster's identifier and the database's name; nothing about the host is readable in it). `serve` takes the stamp's time only when the owner file names its own database. A stamp with no owner file, which is what a release before this one leaves, only seeds a database that has no digest state yet. Do not delete either file. Three limits of this. The owner file says which database last wrote under 0.29.266 or later, not who wrote the stamp: while ANY database of the same host user runs a release that writes a bare stamp (any release before 0.29.248, and 0.29.264 or 0.29.265; 0.29.248 to 0.29.263 wrote none), a restart of another database's `serve` can take that release's time. The owner file is first written by the first digest run under this release, so a rollback and re-upgrade before that run mails again what the older release mailed. And a database restored into a new cluster, upgraded with `pg_upgrade`, or renamed has a new name for this purpose: the stamp is not used at its next start (the log says it was written for another database) and the next digest run writes the owner again; nothing is lost by that.
- **If you ran 0.29.264 or 0.29.265 with two databases under one host user**: those two releases read the stamp at every start, so each `serve` could take the other database's later time. Findings first detected between the two times were then never mailed in the ordinary section. Aveloxis has no command that lists them; each `vuln digest sent` log line carries its `window_since`, and a finding's first detection is stored, so the logs of both `serve` processes are enough to work out the gap. The vulnerabilities pages show every current finding.
- **A catalogue that loads late no longer floods the digest.** A catalogue whose first load took longer than `collection.advisory_first_fill_hold_hours` (a blocked address, say) had every long-standing finding it flags mailed when it loaded at last. The run that first sees a catalogue's facts records them without mailing, however late the load.
- **A digest names at most 50 malicious or known-exploited findings, and the rest follow.** Past 50, findings used to be counted in that digest ("and N more") and recorded as mailed, so no mail ever named them. They are now left for the next digests, 50 at a time, and the log says how many are waiting.
- **A stamp time in the future is taken as now.** It used to keep any digest from being due until that time.
- `aveloxis advisory-sources confirm epss` is refused when `collection.epss_scores` is off, as `confirm` already was for a catalogue that is not listed.
- A failed build of a supply-chain lookup index no longer fails `aveloxis migrate`: the views are built and answer without it, slower, and the log says so.
- The re-link of repositories after an advisory change could use an OSV answer older than the change, when the answer was stored while the pass was running its retries. The repositories concerned were corrected by a later scan.

**0.29.265: more fixes from the first review round. No new table; the migrate rebuilds the three supply-chain views.**

- A log line or error about a failed download names the address that was asked for. It used to carry the address the request was redirected to, which for a release file can include a signed query string.
- `aveloxis advisory-sources confirm SOURCE` refuses a catalogue that `collection.exploited_catalogues` does not list, before contacting it. EUVD is off by default, and confirming it used to contact it anyway.
- An EUVD answer that states no entry is refused; it used to clear every EUVD assertion.
- An SBOM rating that carries a vector carries that vector's own score, or none. It could carry a score from an earlier vector of the same advisory.
- A package's advisory rows carry `published_at`.
- The upgrade note for 0.29.256 now lists eight purl shapes whose stored version differs from the old one, not four. The most common is a GitHub Action pinned to a branch.
- Two `serve` processes on one database both mail a digest that is due. That was always so; the documentation said otherwise and is corrected.

Nothing to run by hand.

**0.29.264: fixes from the first review round of this series. No new table; the migrate rebuilds the three supply-chain views and adds one index.**

- **The digest's stamp file is written again.** `~/.aveloxis/vuln-digest-last` is written after every digest, as before 0.29.248. This release keeps the time in the database and does not need the file; a release before 0.29.248 reads only the file, and started after a rollback it would otherwise mail again everything since the upgrade. Do not delete the file. If an older release ran for a while and mailed, the next start of this release takes the file's newer time, so those findings are not mailed twice in the ordinary section; one whose advisory marks a malicious package or is known exploited is mailed once more, in the top section, which goes by its own record. Since 0.29.266 the file's time is taken only when the file is this database's own (see the 0.29.266 note).
- **The CVE list load fails when it cannot remove the file it unpacked**, and the error names the file to delete by hand. The 0.29.263 notes said this; that release did not do it.
- **Re-linking after an advisory change** continues where it stopped when `serve` is restarted in the middle, and asks OSV each question once per pass. Before, a restart began the whole pass again, and every repository that holds a package asked the same questions.
- **The package list and a package's profile are cheaper**: a profile is index lookups again, and a list filter reaches the stored views. The exposure view gains an index on the package key.
- A re-link no longer closes a finding of a package that is declared without a version in one place and locked in another.

Nothing to run by hand.

**0.29.263: the CVE list load reports a temporary file it could not remove. No schema change.**

The CVE list load unpacks an archive of several hundred megabytes into its work directory and removes it afterwards. A failure of that removal was discarded, so a file could be left behind at every load without a word. The load now fails in that case, and its error names the file to delete by hand.

Nothing to run by hand.

**0.29.262 adds a test. No schema change and no change in behaviour.**

The order in which `serve` claims queued repositories (lowest priority number first, then the job due longest, never a job not yet due) was not held by any test. It is now.

Nothing to run by hand.

**0.29.261 changes one optional script. No schema change and no change in what Aveloxis does.**

`scripts/enable_perf_telemetry.sql` used to accept a misspelt database name: it changed three server settings, reloaded them, and only then failed to connect, leaving the extension uncreated. It now checks the name against the server's databases first and changes nothing when there is no such database. Every refusal (no name, an empty name, an unknown name) ends `psql` with exit status 3; it used to end with 0.

Nothing to run by hand.

**0.29.260: the weekly live checks now include the enrichment sources. No schema change.**

Nothing changes in the running system. The weekly network-canary workflow gains a check that the KEV catalogue, the EPSS score file and the CVE list's release entry can still be fetched and read by the loaders. The test existed since 0.29.242 and was in no workflow; a new test fails the build when any network-gated test is not scheduled, or when a workflow line selects no test.

Nothing to run by hand.

**0.29.259: a finding's declared requirement no longer depends on the order the database returned rows. No schema change.**

When a repository declares one package in several manifests with different version ranges, a finding on that package shows the requirement of one of them. Which one was decided by the order the database happened to return the rows in, so two scans of the same inventory could disagree. The scan now reads the declarations in a fixed order (by name, package manager, the manifest's path, then the requirement), and the first one decides.

On the first scan of a repository after the upgrade, some findings on such packages may show a different `declared_requirement` than before. Nothing to run by hand.

**0.29.258: the package list's order is the same on every request. No schema change.**

Two ecosystems can hold a package of the same name. Where every other key of a sort was equal, their order in `GET /api/v1/supply-chain/packages` was left to the database and could differ between two requests, so one of them could appear on two pages or on none. Every sort now ends on the package's name and then its ecosystem.

Nothing to run by hand.

**0.29.257: the built-in repository page and the showcase alert on malicious packages and known-exploited advisories. No schema change.**

- The vulnerability tile of the built-in web GUI shows, in words and ahead of the critical count, how many current findings are on a malicious package and how many on a known-exploited advisory, whether at a known version or where no version is declared. Under it: the findings by tier, and a line when an advisory against the repository's own published package is flagged. The number turns red for the alert or for a critical finding, and the words always say which.
- The public showcase pages lead with the same alert, on the tile and in the security line. A malicious-package record carries no severity, so a page that led with critical counts read clean for a repository whose only finding was one.
- The repository statistics in the API carry these counts in a new `vulnerability_counts` object ("Changes for API clients in 0.29.257").

Nothing to run by hand. Regenerate the showcase as you normally do.

**0.29.256: a finding stores the version it was matched at. One new column; the package views are rebuilt by the migrate.**

`repo_deps_vulnerabilities` gains `scanned_version`, written with each finding and, for existing findings, by the background key fill. The package list and profile read it. The version shown is the same as before except for purls of the shapes below (four were listed here at first; a review found four more, the first of them common), where the stored value is the more exact one:

- a purl with a qualifier (`...@1.2.3?arch=x86`): the version is `1.2.3`; it used to include the qualifier;
- a purl with a subpath (`...@1.2.3#lib/x`): the version is `1.2.3`; none was read before;
- a purl of a type Aveloxis does not build, and a string that is not a purl: no version; the text after the last `@` was read before;
- a version that holds a `/`, such as a GitHub Action pinned to a branch (`actions/checkout@releases/v1`) or a git reference (`foo@github:a/b`): the version is that text; none was read before, so the package's version breakdown gains rows it did not show;
- an npm alias (`foo@npm:bar@1.0.0`): the version is `npm:bar@1.0.0`; `1.0.0` was read before;
- an escaped `@` in a version (`1.0.0%40beta`): the version is `1.0.0@beta`; the escaped text was read before.

A finding the fill has not reached yet reads its version from the purl as before. The version on a row of a repository's vulnerability list (`scanned_version` in the API) is still read from the purl by its own, older rule, so a closed finding never loses it; for the shapes above the API row and the package pages can therefore show different versions for one finding.

Nothing to run by hand.

**0.29.255: a finding says what the registry lookup of its package found. No schema change.**

A finding on a direct dependency now carries `libyear_status`, the dependency inventory's own field. On a malicious-package finding, `not_on_registry` means the package is not on the public registry now: either the registry removed it as malicious, or it is a private package that shares the name. It does not weaken the finding. Details: "Changes for API clients in 0.29.255" in the REST API guide.

Nothing to run by hand.

**0.29.254: the package profile shows which advisories are malicious or exploited, which repositories are flagged only where no version is declared, and time to close. No schema change.**

- Each advisory on a package's profile says whether it marks a malicious package or is listed as exploited. A flagged advisory that the scope holds only on dependencies with no declared version is listed too, after the others.
- The repository list leads with repositories flagged at a known version.
- A second list, "version not determined", names the repositories behind the package's two undetermined counts, with its own limit and total.
- The profile carries time to close, over the package's findings in scope.

Details: "Changes for API clients in 0.29.254" in the REST API guide. Nothing to run by hand.

**0.29.253: the package list shows how many repositories declare each package, and lists packages that are only declared. One new supply-chain view; the migrate builds it.**

- Each package shows "repositories declaring": repositories whose manifests name it, whether or not it has an advisory. It counts direct declarations, so a package that arrives only through lockfiles shows 0 beside its repositories with findings.
- Packages with no finding at all are now in the list, sorted last under every measured key. The list's total is therefore much larger.
- A new sort key, `declaring`.
- A third supply-chain view, `explorer_package_usage`, built by `aveloxis migrate` (with or without `--skip-views`) and refreshed with the other two. The deploy checklist's count of the supply-chain views now lists all three and must print 3; the count of earlier checklists named only the first two.

**For a while after the upgrade the count reads "not known" and no declared-only package is listed.** Matching a package to its declarations needs the package keys of the findings and of the inventory, which `serve` fills in the background after an upgrade (the log says `package-key fill complete` for each table). When the fill completes `serve` asks for a refresh of the views, and the fleet-wide list shows the counts after it. A group's or a user's list shows them as soon as the fill completes.

Three cases where it stays "not known" longer. With `collection.package_key_fill_rows: 0` the fill is off and the count is never known. A fill step that fails ends the fill until the next restart of `serve`. And the line `package-key fill complete` is written only by the start that did the last of the work: if the fill finished under an earlier start, it is not written again, so do not wait for it: a group's list showing the counts is the sign that the fills are complete.

If `collection.supply_chain_refresh_hours` is `0`, that refresh does not happen by itself: run `aveloxis refresh-views --set supply-chain` once after the fill completes.

**0.29.252: the package list shows packages flagged only where no version is declared, exposure by evidence, and the most urgent advisory. The supply-chain views are rebuilt by the migrate.**

- A package that is malicious or exploited only on dependencies with no declared version is now in the package list and has a profile. It has no figure at a known version, so its shares, median age, severity and score are shown as not applicable (`null` in the API: a type change for four fields, described in "Changes for API clients in 0.29.252").
- Each package shows how many repositories are exposed now by how sure the matched version is: the version in use, the lowest a range allows, a moving GitHub Actions ref, or not classified.
- Beside the existing lead advisory (the most widespread), each package has a second: the most urgent current advisory, by tier. Both carry the advisory's publication date and its earliest detection.

The views are rebuilt by `aveloxis migrate`, with or without `--skip-views`. Between the start of the new binary and that migrate, a fleet-wide package read is computed live and is slower.

Nothing to run by hand.

**0.29.251: a `data-verify` check for the finding copies; SBOM exports say what is malicious or exploited. No schema change.**

`aveloxis data-verify` gains the check `finding copies hold nothing the advisory store lacks`. Each finding still carries its own copy of nine things its advisory says, and a later release drops those copies. The check reads every finding and counts, per column, the copies that are empty, equal to the store, explained by an earlier form of the advisory, or none of these. A copy the store lacks is a WARN, never a FAIL; a failure to read the findings (a statement timeout, a dropped connection) is a FAIL, as for any other check. Run it after the advisory fill has completed its first pass; before that it says its counts are provisional. With `collection.advisory_drain` off that pass never completes. It reads the whole findings table, so the battery takes longer on a large database.

The SBOM exports with findings change: the CycloneDX `recommendation` reads `Fix published in 2.2.5`; a rating with no score has no `score` field (a `score` of 0 used to be written); malicious and exploited advisories are marked, by `aveloxis:` properties in CycloneDX and in the advisory reference's comment in SPDX. Details: "Changes for API clients in 0.29.251" in the REST API guide. Findings are added to an export when it is requested, so every export has the new form as soon as the new `api` runs.

Nothing to run by hand.

**0.29.250: time to close. No schema change.**

`GET /api/v1/repos/{id}/vulnerabilities` gains `time_to_close`: for each severity, the median and mean days from a finding's first detection in the repository to its close. It is "time to close", not "time to resolve": the measure covers findings that closed with no recorded reason and were exposure while open. Closures with a reason, closures made before reasons were recorded, and withdrawn findings are counted beside it and never inside it. Findings first detected at the repository's first scan are counted apart within each severity, because their true start is not known. Details: "Changes for API clients in 0.29.250" in the REST API guide.

Nothing to run by hand.

**0.29.249: the package list shows where a package is malicious or exploited, and its highest exploit probability. The two supply-chain views are rebuilt by the migrate.**

Each row of `GET /api/v1/supply-chain/packages`, and the package profile, gains:

- `malicious_repos` and `exploited_repos`: repositories with a current finding on the package, at a known version, whose advisory marks a malicious package or is listed as exploited; and `malicious_repos_undetermined` and `exploited_repos_undetermined`, the repositories whose only such finding is on a dependency with no declared version. These four are the only figures of the row that look at dependencies with no declared version. Every other figure is unchanged.
- `top_probability`, with its percentile, the date of the score and the CVE it belongs to: the highest EPSS score among the package's current advisories at a known version. `null` means no score, never 0.
- Two sort keys: `exploited` (malicious first, then exploited, then the usual order) and `probability`.

The views are rebuilt by `aveloxis migrate`, with or without `--skip-views`. Between the start of the new binary and that migrate, a fleet-wide package read is computed live and is slower; the `api` process logs that once per view (in `api.log`), and only for a view of an older definition, not for one that does not exist yet.

Not yet in this release: packages that are only declared, or flagged only on dependencies with no declared version, are not listed; they come with the next release of this series.

Nothing to run by hand.

**0.29.248: the operator digest leads with malicious packages and known-exploited advisories. Two new tables, made by the migrate.**

**A top section.** A finding whose advisory marks a malicious package, or is listed as known exploited, is mailed once, ahead of everything else in the digest, whatever its severity and whatever `mail.vuln_digest_include_transitive` and `mail.vuln_digest_include_dev` say. A malicious-package record carries no severity, so until now such a finding was under any severity floor. The subject line names the two counts.

**No flood at the upgrade.** The first digest run after this start records every finding already flagged and mails none of them; the log says how many. The first load of each exploitation catalogue is treated the same way (releases before 0.29.266 mailed that backlog when a catalogue's first load took longer than `collection.advisory_first_fill_hold_hours`). From then on each newly flagged finding is mailed once; a digest names at most 50 of them, and since 0.29.266 the rest are named by the next digests (before, they were counted in that digest and never named). Four things to know:

- A finding first flagged between this start and the first digest run after it is recorded with the backlog. It can still appear in the ordinary section.
- A long-standing finding whose advisory could not be flagged at a catalogue's first load, because its record had not been fetched yet, is mailed when it is.
- A finding flagged while its repository was marked gone is recorded and not mailed, also if the repository returns. It shows on the page and in the counts.
- A finding whose flag clears and is set again is mailed again, when a digest run falls between the two. With a weekly digest, a catalogue entry that is dropped one day and restored the next changes nothing.

**The digest's state is in the database.** The last-sent time was a file, `~/.aveloxis/vuln-digest-last`, one per host user, so two `serve` processes on a host advanced each other's window. It is a row now (0.29.264 and 0.29.265 read the file at every start and brought that back; 0.29.266 takes the file only when it is this database's own). `serve` reads the file once at its first start on this release: start `serve` as the same user as before, or the first window opens one interval back, as on a new installation. The file is still written after every digest (0.29.264; 0.29.248 to 0.29.263 had stopped writing it): this release keeps the time in the database, but a release before 0.29.248 reads only the file, and started after a rollback it would otherwise mail again everything since the upgrade. Do not delete it. A file newer than the stored time, which is what a spell on an older release leaves, advances the stored time at the next start, when the file is this database's own (0.29.266).

Nothing to run by hand.

**0.29.247: each source's statement on a finding, and three new API routes. No schema change.**

A vulnerability row now carries `source_values`: where its severity comes from, which catalogues list its advisory as exploited and since when, and which CVE record is rejected. Three routes are added, none cached: a repository's exploit-probability scores, the settings behind the "likely" label (with each source's held-removals state), and one advisory's full text. Details: "Changes for API clients in 0.29.247" in the REST API guide.

Nothing to run by hand.

**0.29.246: serve learns of new and changed advisories from OSV's own lists. No schema change.**

**One more outbound host.** Every 15 minutes `serve` reads the top of OSV's lists of modified advisories, one per ecosystem, from `osv-vulnerabilities.storage.googleapis.com`: anonymously, one ranged read of up to 256 KiB per list each time, and further reads of a list only until it reaches what it has already seen, less 24 hours of overlap. The first of those ranged reads is made on every tick whatever the list holds, so by the lists' sizes on 2026-11-28 that is about 2 MB every 15 minutes (earlier text here said "a few hundred kilobytes in all", which was wrong). It then asks `api.osv.dev` for each advisory that is new or changed. The lists carried about 350 entries a day on 2026-11-28. On a network that filters outbound traffic, allow that host or set `collection.advisory_ticker` to `false`.

**What it completes.** Since 0.29.245 a stored advisory that is new or changed is matched against the repositories that hold its package at once. Until this release the store only learned of a change when a scan or the drain happened to fetch the advisory. With the feed, a new advisory for a package is matched against the repositories that hold it soon after OSV publishes it, once the package-key fills are complete. Three conditions. Repositories are re-linked one at a time, so "soon" is minutes for a package few repositories hold and longer for one that many do. A repository is found by its dependency inventory, its lockfiles and its open findings; an advisory about a repository's OWN published package reaches it this way only where it already has a finding, and otherwise at its next scan. And with `collection.package_key_fill_rows: 0`, or after a fill step fails until `serve` is restarted, the fills never complete and re-linking never starts; the feed still fetches the advisories.

**At the first start.** The feed notes where each list stands and fetches nothing: the drain covers the advisories that already exist. A modification to an advisory the drain had not yet reached at that moment reaches each holder at its next scan, a one-time gap of at most one recollection cycle.

**Package views follow.** After re-linking changes findings, or an advisory change replaces pages, the two supply-chain views are refreshed without waiting for their schedule, no more often than `collection.advisory_settle_minutes`. With `collection.supply_chain_refresh_hours` at 0 they are not, and package views can then disagree with repository pages until `aveloxis refresh-views`.

Nothing to run by hand.

**0.29.245: a new or changed advisory reaches the repositories that hold its package without waiting for their next scan. One new table, made by the migrate; one new configuration key with a default.**

Until this release a new advisory for a package reached a repository when that repository was next scanned, up to a recollection interval later. From this release, when an advisory is new, or the packages and versions it affects change, `serve` finds the repositories that hold one of its packages and matches each against it at once. This is called re-linking.

**How it works.** The advisory write itself records that a re-link is owed. A loop in `serve` takes those records, finds the holders through the package key stored on the inventory, the lockfile packages and the findings, and runs the scan's own steps for those packages only: the same targets, the same questions to OSV, the same rules for writing and closing findings. A re-link is not a scan: it does not change "last scanned", and a finding it finds unchanged is left exactly as it is, so a repository's cached pages are replaced only when one of its findings really changed.

**When it starts.** Re-linking finds repositories by the package key and by nothing else, so it waits until the three background package-key fills are complete. Until then `serve` logs `advisory re-linker: waiting for the package-key fills` and every change reaches a repository at its next scan, as before.

**What to expect.** Additional requests to OSV from `serve`, in step with advisory changes and one repository at a time. A repository whose re-link fails is retried after 1, 4, 9 hours and so on; its own next scan carries the change in any case. Re-link work that was never consumed is deleted after two recollection cycles of an archived repository: 2 × `collection.archived_recollect_multiplier` × `collection.days_until_recollect`, which is 12 recollection intervals with the default multiplier.

**To keep the earlier behaviour**, set `collection.advisory_ticker` to `false`.

Not yet in this release: the feed that tells `serve` an advisory changed upstream when no scan has asked about it. Today a change is noticed when a scan or the drain fetches the advisory.

Nothing to run by hand.

**0.29.244: a package key on every finding. One new column and one new index, made by the migrate. Nothing changes on any page.**

Each finding now stores the key of its package, as the inventory and lockfile tables have since 0.29.172. New findings are written with it. For the findings already stored, the background package-key fill walks the findings table once after the start, at the pace of `collection.package_key_fill_rows`; watch for `package-key fill complete` with `table=repo_deps_vulnerabilities`.

The migrate builds one index on the new column, concurrently. On a large fleet that is one pass over the findings table; collection can run while it builds. After the migrate this query answers `t` (the index exists and is valid; for `f` or no row, see 0.29.237's index check):

```sql
SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'aveloxis_data' AND c.relname = 'idx_repo_deps_vulns_package_key';
```

This is groundwork for a later release of this series, in which a new or changed advisory reaches the repositories that hold its package without waiting for their next scan. Until then nothing reads the key.

Nothing to run by hand.

**0.29.243: requests to OSV are made under the outbound-address rule. No schema change.**

The vulnerability scan and the advisory drain ask `api.osv.dev`. Until this release that client followed any redirect to any address. It now uses the request path the registries use: the connection goes to an address the outbound-address rule accepted, and each redirect is judged before it is followed. A redirect to a private, loopback or link-local address, to a URL that carries credentials, or to a scheme other than http and https is refused, and the error names the address that was asked for, never the redirect's target.

**Who needs to act.** Only a deployment that reaches OSV through an internal mirror or a proxy that rewrites the address to a private one: add that host to `collection.private_network_hosts`. Everyone else: nothing.

Not changed: there is still no pacing of OSV requests and no limit on the size of an answer.

**0.29.242: serve loads the exploited catalogue, the exploit-probability scores and the CVE records. One new table, made by the migrate; eight new configuration keys, all with defaults.**

**New outbound requests.** From this release `serve` reads, anonymously:

| Host | What | How often |
|---|---|---|
| `www.cisa.gov` | CISA's catalogue of known exploited vulnerabilities, about 2 MB | daily |
| `epss.empiricalsecurity.com` | the EPSS exploit-probability scores, about 3 MB | daily |
| `api.github.com`, then a `github.com` release download, which GitHub redirects to its file host (allow that too; see the 0.29.268 note) | the bulk file of CVE records, about 700 MB | weekly |

On a network that filters outbound traffic, allow these hosts or switch the source off (`collection.exploited_catalogues`, `collection.epss_scores`, `collection.cve_records_days`). Switching a source off stops its loads and removes nothing it loaded: see the note under those keys in the configuration reference. The CVE file is unpacked in a per-process directory under the system's temporary directory; keep about 1.5 GB free there. ENISA's EUVD exploited list is built and off by default: read its terms of use, then add `"euvd"` to `collection.exploited_catalogues`.

**What changes on the pages.** After the first loads, a finding whose advisory is in the catalogue carries `exploited` with the catalogue's name, one whose exploit probability is in the band carries `likely`, and its tier follows. When a source's first load completes, the cached pages of every repository holding an affected advisory are replaced once.

**The band.** An advisory becomes "likely" at 10% exploit probability and stops being so below 5% (`collection.likely_upper_percent`, `collection.likely_lower_percent`). Measured on 2026-11-28 against the CVEs a 100,000-repository fleet's findings carry, 10% marks 3.7% of them, and on an ordinary day one of them or none crosses it.

**If serve logs that a source's removals are held.** A file that would clear more than 5% of the facts its source accounts for (and at least 20) has its additions applied and its removals held, because a catalogue that has lost part of itself must not un-flag the fleet silently. Run `aveloxis advisory-sources` to see the state, look at the source, and run `aveloxis advisory-sources confirm SOURCE` when the removals are right.

Nothing to run by hand.

**0.29.241: withdrawn advisories, the tier, and the advisory's facts on each finding. No schema change.**

**Withdrawn findings leave the counts.** When an advisory's source withdraws it, its findings are class `withdrawn`. They are no longer counted as current, resolved, own-package or version-not-determined, and they are left out of the digest, the package pages and both SBOM annotations. The resolved count can therefore go down, when a withdrawal is learned after a finding had closed. A finding that closed before its advisory was withdrawn stays a closure.

**Closing takes one more look.** OSV leaves a withdrawn advisory out of its answers, so an advisory missing from a complete answer may be withdrawn and not fixed. Before a finding closes for that reason the scan reads the advisory, unless the store already has a record of it fetched since the answer was asked. Expect some additional `GET /v1/vulns/{id}` requests in scans that close findings. When that read fails, the finding stays open for one more cycle and the scan's coverage record shows closures held; nothing is lost.

**The list's order.** Among current findings, a malicious package now comes first, then an advisory listed as exploited, then the severity order. A malicious-package record has no severity and used to sort last.

**The API** gains the class value `withdrawn`, a `tier` and the advisory's facts on each row, and new `counts` keys. See "Changes for API clients in 0.29.241" in the REST API guide. The exploited, likely and rejected facts stay false until a later release of this series loads their sources.

Nothing to run by hand.

**0.29.240: where the exploited, likely and rejected facts of an advisory will be kept. Four new tables and four new columns, made by the migrate. Nothing changes on any page yet.**

An exploitation catalogue, an exploit-probability file and a CVE record each speak about a CVE, not about an advisory. This release adds the tables that keep what each source says per CVE (`advisory_assertions`, `advisory_scores`, `cve_records`), the stored band of the `likely` fact (`aveloxis_ops.advisory_settings`), and four columns on `advisories` (`exploited`, `exploited_sources`, `likely`, `cve_rejected`) that are derived from those tables through the advisory's own identifier and its aliases.

No source is loaded in this release, so the tables are empty and the four columns are false or empty. The loaders, and the pages that show the facts, come in later releases of this series.

Nothing to run by hand.

**0.29.239: pages, counts, the digest and SBOM annotations show what the stored advisory says. One new table, made by the migrate; two new configuration keys, both with defaults.**

Until this release the severity, score, summary, details, CVE, aliases and references shown for a finding were a copy written on that finding by the scan that found it. From this release they are read from the advisory store (0.29.237) through the finding's reference to its advisory.

**What you will see change once, at the deploy.** Two findings for the same advisory always show the same values now. Before, a finding whose detail fetch had failed kept an empty copy (severity `UNKNOWN`, no summary) while another repository's finding for the same advisory was filled. Such findings now show the best value known for the advisory, so a repository's critical count can rise at the deploy with no new finding. As the drain (0.29.238) fetches each advisory's record, text that was cut at 2,000 bytes on the copy is stored whole; lists still show the 2,000-byte excerpt.

**How an advisory change reaches a cached page.** A repository's cached answers have no time limit, and an advisory is not one repository's row. A write that changes what a page shows of an advisory records that in `aveloxis_ops.advisory_owed`, and a loop in `serve`, the settler, replaces the cached pages of every repository that holds the advisory, in batches of 500 repositories. A page follows a change within the pass in progress, the settler's interval (`collection.advisory_settle_minutes`, 5) and the pass that settles it. The settler cannot be turned off.

**The first fill is held, then settled once.** After the 0.29.237 migrate nearly every advisory changes once, when the drain fetches its record. The page replacements owed by an advisory's first record wait until the drain's first pass is complete, or until `collection.advisory_first_fill_hold_hours` (24) after the migrate, whichever is first. Watch for `advisory first-fill hold ended` in the log, followed by `advisory settler: cached pages replaced for the holders of changed advisories`; at that moment the cached pages of every repository with findings are replaced once. Any other change during the hold, a withdrawal for example, settles at the usual interval.

**`heal-vulnerabilities --rescore-only`** rescores the advisory store. It no longer changes the copy on each finding and no longer replaces cached pages itself: a running `serve` settles its changes. Run with no `serve`, the changes wait for the next start.

Nothing to run by hand. The two supply-chain views change definition and are rebuilt by the migrate, with or without `--skip-views`.

**0.29.238 adds the advisory drain. Three new columns, made by the migrate; one new configuration key, `collection.advisory_drain`, on when unset.** After the 0.29.237 migrate the advisory store holds what the findings held: text cut at 2,000 bytes, no affected versions, no publication or withdrawal time. The drain is a loop in `serve` that fetches the record from OSV for every stored advisory that has none, one request at a time. It needs no action.

What to watch for: at start, `advisory drain` with `on=true`; when the first pass over the store ends, `advisory drain: pass complete` with `initial_pass=true` and its counts (`filled`, `not_found`, `failed`). On a fleet with tens of thousands of advisories the first pass takes hours. A stopped `serve` resumes the pass where it was. After the first pass the loop rests an hour between passes and picks up advisories stored since.

A fetch that fails is retried in a later pass, after 1, 4, 9 hours and so on, up to a week. An advisory OSV answers not-found for twice, a day or more apart, is marked `upstream_gone` and is not asked for again; nothing about its findings changes.

To turn the loop off, set `"advisory_drain": false` in the `collection` block. Advisories without a record then keep what they have until a scan of a repository that holds them fetches their detail.

**0.29.237 adds the advisory store: four tables, one index and one foreign key, all made by the migrate. No configuration change.** Until this release an advisory existed only as values copied onto every finding. It is now stored once, in `aveloxis_data.advisories` with its aliases (`advisory_aliases`), the packages and versions it names (`advisory_affected`) and the earlier forms of its text (`advisory_history`); each finding names its advisory through a foreign key, `fk_repo_deps_vulnerabilities_advisory`. Nothing a page or an API answer shows changes in this release.

What the migrate does, in order: it builds `idx_repo_deps_vulns_vuln_id` on the findings (`CONCURRENTLY`); it fills the store from the findings, 10,000 findings at a time (an interrupted migrate starts the fill again from the beginning, which is safe: it never overwrites a row); it adds the key and validates it. On a database with millions of findings each of the three takes minutes. The fill ends with the log line `advisory store seeded from the finding copies`.

Before the migrate, stop every process that writes findings: `aveloxis stop all`, and any `aveloxis heal-vulnerabilities` or `aveloxis collect` that is still running. A process from the previous release has its finding writes refused once the key exists.

After the migrate, this query answers `t`:

```sql
SELECT convalidated FROM pg_constraint WHERE conname = 'fk_repo_deps_vulnerabilities_advisory';
```

And so does this one: the index exists and is valid. No row means its build did not run, `f` that it was left invalid; with no `CREATE INDEX CONCURRENTLY` still running on the database, run `aveloxis migrate --skip-views` again, which drops the invalid index and builds it anew.

```sql
SELECT i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'aveloxis_data' AND c.relname = 'idx_repo_deps_vulns_vuln_id';
```

Rolling back: a binary older than 0.29.237 fails every finding batch that names an advisory the store does not hold. Either do not roll back, or drop the key first; the next migrate of this release adds it again:

```sql
ALTER TABLE aveloxis_data.repo_deps_vulnerabilities DROP CONSTRAINT fk_repo_deps_vulnerabilities_advisory;
```

**0.29.236 has no schema change and no configuration change.** One change in what the binary does: the git walk stores every parent link of a commit in `commit_parents`. Before this release, a link whose parent commit was written in a later batch (the walk writes 500 commits at a time, a child before its parent) was skipped without an error or a log line, so a repository's first collection stored about 98% of its links. Nothing was wrong with the commits themselves. There is nothing to run: every collection walks the whole default branch, so each repository's next collection writes the links that are missing. Expect `commit_parents` to gain rows for repositories that have been collected only once.

**0.29.235 changes documentation and one test file. No schema change, no configuration change, no change in what the binary does.** The shell examples in these pages are written for a shell that reads `#` as a comment, which bash does and an interactive zsh with default options (the macOS default shell) does not. Before pasting or typing any of them in zsh, run `setopt interactive_comments`. Without it zsh reads each comment as part of a command: pasted whole, an example is often refused with a parse error and nothing runs; typed line by line, the words after a `#` reach the command as arguments or stop the line, and a comment line with an unpaired apostrophe swallowed the lines under it. This release removes the two worst cases. Comment lines no longer hold an unpaired apostrophe or backticks (19 lines in ten pages): in the upgrade recipe of [Running as a service](../guide/running-as-a-service.md) such a line swallowed the assignments, the install, the stop and the migrate, and only `ack-deploy` (with an empty `-c`) and the start of the target ran. And the comment after `aveloxis migrate --skip-views` in the four steps above no longer holds a command in backticks, which the same shell ran: a plain `aveloxis migrate`, with the line's own command not run. The other comments stand as they were, so the `setopt` line is still needed. The commented systemd timer example in the troubleshooting guide no longer puts a comment after the `OnCalendar` value (systemd has no comments after a value).

**0.29.234 changes what a failed scancode install reports. No schema change and no configuration change.** When `aveloxis install-tools`, `aveloxis upgrade-tools` or the monthly tool update installs or upgrades scancode but cannot hold pluggy below 1.7, that is now a failure: the two commands exit non-zero with the retry command, and the monthly update logs a WARN (with the retry command, unless the step ran out of time). In 0.29.230 to 0.29.233 it was a printed warning and a success, so `aveloxis install-tools && aveloxis start all` went on with a scancode that might not start. A scancode environment built before pluggy 1.7.0 still starts after such a failure; `scancode --version` tells you which case you have. The retry command is:

```bash
pipx inject --force scancode-toolkit-mini 'pluggy<1.7'
```

`aveloxis upgrade-tools` retries it too. Running `aveloxis install-tools` again does not retry it, but it no longer passes over the problem: `install-tools` now runs `scancode --version` on a scancode it finds installed (and on one it has just installed) and exits non-zero, with the repair commands, for as long as scancode does not start. So `aveloxis install-tools && aveloxis start all` stops on every run until scancode works.

One addition to the 0.29.230 entry below: its repair, `aveloxis upgrade-tools`, needs a scancode that pipx installed. Where scancode was installed with pip (a host without pipx), repair it with:

```bash
pip3 install --user --upgrade scancode-toolkit-mini 'pluggy<1.7'
```

The messages the binary prints for a manual scancode install now include the same bound, and two documentation pages that gave a bare `pipx install` now send you to `aveloxis install-tools`.

**0.29.233 changes one test. No schema change, no configuration change and no change in the binary's behaviour.** The test that reads how a contributor's canonical e-mail is updated now requires the statement's whole expression, and its failure message names that expression. Before, it accepted any expression and its message named a different one. The statement is unchanged. Nothing to do on a host.

**0.29.232 changes tests only. No schema change, no configuration change and no change in the binary's behaviour.** Three sign-in tests now remove their test accounts' sessions before the accounts and fail when that clean-up is refused. Before, the refusal was only logged, so a second run against the same database met the first run's accounts and failed; the Nightly stress job, which repeats each test eight times, had failed on it since 2026-10-26. Nothing to do on a host.

**0.29.231 changes one CI workflow and its tests. No schema change, no configuration change and no change in the binary's behaviour.** The weekly Network Canaries `tools` job now installs scc, scorecard and scancode with `aveloxis install-tools` from a binary built from its checkout, the way a host is set up. Before, it carried its own install commands, a copy that could pass or fail apart from the binary's install. Nothing to do on a host.

**0.29.230 changes how scancode is installed. No schema change and no configuration change.** scancode-toolkit-mini 32.5.0 does not start with version 1.7.0 of one of its dependencies, pluggy: every command, `scancode --version` included, ends in `ValueError: did not find any 'pre_scan' hooks`. scancode's own requirement has no upper bound, so a scancode environment built since pluggy 1.7.0 was published gets it; one built earlier keeps its older pluggy and works. `aveloxis install-tools`, `aveloxis upgrade-tools` and the monthly tool update now hold pluggy below 1.7. On each host that runs the scancode worker, as the user `serve` runs as:

```bash
scancode --version
```

If it prints a version, nothing is needed now. If it prints that error, stop the processes, run `aveloxis upgrade-tools`, and check again. By hand the command is `pipx inject --force scancode-toolkit-mini 'pluggy<1.7'`.

**0.29.229 changes comments, tests and the ignore file. No schema change, no configuration change and no change in the binary's behaviour.** The last mentions of one deployment's host and database names are replaced with generic wording. Three of them were comments in the 8Knot view file; no view definition changed, so no view needs a rebuild and `aveloxis migrate --skip-views` is enough. If your checkout holds local configuration or log files, run `git status` once after the pull: the ignore file no longer lists `aveloxis.<host>.json` names one by one (every `*.json` outside the listed test data was already ignored) and now ignores any directory ending in `-logs/` and any `scancode-logs-*/`. Two test data files were renamed (`cmd/aveloxis/testdata/shape-fleet-20261108.json`, `settings-fleet-20261108.json`).

**0.29.228 changes one script, tests and documentation. No schema change, no configuration change and no change in the binary's behaviour.** `scripts/enable_perf_telemetry.sql` now refuses to run without a database name, and refuses an empty one, before it changes any setting. In 0.29.227 the documented command, run with `DBNAME` unset, applied the three settings and created `pg_stat_statements` in the role's default database without a message. If you ran the script from 0.29.227, check that the extension is in the database `serve` uses:

```sql
SELECT current_database(), extname FROM pg_extension WHERE extname = 'pg_stat_statements';
```

The command from before 0.29.227, which passes no `-v dbname`, now changes nothing and says so; psql still exits 0. The shell examples in these guides and in the script headers no longer put a comment after an assignment on the same line: an interactive zsh with default options does not make such an assignment.

**0.29.227 corrects wording. No schema change, no configuration change and no change in behaviour.** Review found a handful of sentences that 0.29.226's rewording had damaged, in comments and in one docs example (the `psql` example in the scaling guide now takes its port from a variable too). One test is tightened. `scripts/enable_perf_telemetry.sql` takes the database as `-v dbname="$DBNAME"` from this release; it had a fixed name.

**0.29.226 changes comments, documentation and one test. No schema change, no configuration change and no change in behaviour.** The documentation and the source comments no longer name the fleet a figure was measured on, or its databases, and the examples in the guides use placeholders (`aveloxis-serve@myhost`, `-d "$DBNAME"`). `schema.sql` changed in comments only. `matviews.sql` is untouched, so no view needs a rebuild.

**0.29.225 is the fixes from one more review. No schema change and no configuration change.** Nothing differs from 0.29.146 that an operator must act on.

- **The deploy checklist's wording changed in older steps.** Fourteen places in what `aveloxis deploy-checklist --pending` prints named the fleet a figure was measured on, or its databases. They are generic now. No command, count or instruction changed. A step that said to run something on two named databases says "on each database the deployment serves".
- **On Linux, `rss_peak_mb` is `0` when it is not known.** The figure on the DEBUG line `manifest reader finished` comes from `/proc/self/status`; where that file cannot be read, or has no `VmHWM` line, the line says `0`, never the figure of another process.

**0.29.224 keeps a failed go command's error text. No schema change and no configuration change.** Nothing differs from 0.29.146. In the unreleased builds 0.29.215 to 0.29.223, when the go command that lists a repository's Go modules failed, the WARN `go toolchain invocation failed` sometimes carried an empty `stderr`: the text was read before the command had been waited for. It carries the first 2,048 bytes of what the command wrote, as 0.29.146 did. The rest of the release is tests and one CI setting.

**0.29.223 corrects one logged number on Linux. No schema change and no configuration change.** Nothing differs from 0.29.146, which has no manifest-reading process. In the unreleased builds 0.29.213 to 0.29.222, on Linux, `rss_peak_mb` on the DEBUG line `manifest reader finished` was at least `serve`'s own resident memory: Linux carries that figure into a process started from another. It is now the reading process's own high-water mark, read from `/proc/self/status`, and `0` (not known) where that file cannot be read (0.29.225). The number was logged and never acted on, so no reading was stopped or allowed by it. macOS was not affected.

**0.29.222 schedules four live checks. No schema change, no configuration change and no change in behaviour.** Four tests against live services (nuget.org, two GitHub endpoints, and a real clone through the commit pipeline) existed and ran in no workflow; they are in the weekly network workflow now. One sentence of the vulnerability page is corrected: the API has sent `closed_reason` since 0.29.196.

**0.29.221 is the last corrections of the review. No schema change, no configuration change and no change in behaviour.** Tests, comments and documentation only. Deploy the backend before the web GUI. The README now lists contributor profile enrichment among the GitHub and GitLab differences, and the contributor-resolution page gives a fourth reason for an empty `cntrb_canonical`: a contributor known only from GitLab.

**0.29.220 is the fixes from the thirteenth review. No schema change, no configuration change and no change in behaviour.** Deploy the backend before the web GUI. The review found prose and test gaps only. Corrected in the documentation:

- **Contributors known only from GitLab.** Company and location are not filled from GitLab. A GitHub account with the same login can fill them, which is a known defect. The commit resolver does not run for GitLab repositories.
- **The 0.29.219 entry and note.** Releases to 0.29.215 voted the new domain in the affiliation map only when the profile showed a new address. The Gradle change also moved one more case: when the build file sets the property by a quoted key beside a dotted write into a map, the quoted key's value is stored.

Three live registry checks that existed and ran nowhere are now in the weekly network workflow.

**0.29.219 is the fixes from the twelfth review. No schema change and no configuration change.** Deploy the backend before the web GUI. What changes on a fleet:

- **Gradle: a write through a dotted name into a map is not a Spring property.** `ext.log4j2.version = '...'` after `ext.log4j2 = [version: ...]` puts a value into the map. 0.29.218 took it for the project property `log4j2.version` and stored that value for what the BOM manages through the property. Only the quoted forms set the property (`ext['log4j2.version'] = ...`, `set('log4j2.version', ...)`, `extra["log4j2.version"] = ...`), and the BOM's own version is stored again, as in 0.29.217. When such a dotted write is not a literal, the BOM's version is stored too; 0.29.217 and 0.29.218 gave no version and `value_not_read` there. And when the file also sets the property once, at the top level, by a quoted key with a literal value, that value is stored (0.29.217 stored the BOM's version there, or none; 0.29.218, when the two values differed, gave no version and `value_not_read`).
- **Contributors: no statement changes.** Two things are now said plainly. An address observed later is put on the identity row's `email` by the batch upsert when the observation names a forge user id; the resolver writes it only when it first writes the identity row (the 0.29.218 start note and the contributor-resolution page said "the identity row takes it" of both). And the affiliation map pairs the first address with the latest company, so a contributor whose profile is read again after a change of employer votes the old domain for the new company; releases to 0.29.215 voted the new domain when the profile showed a new address. The map takes the most common company per domain. The query is the released one; a correction is planned work. GitLab profiles are not enriched, so "the profile's address wins" has no GitLab path yet.
- **Documentation corrected:** the sizes in the 0.29.213 entry and note, two `version_reason` descriptions in the troubleshooting guide, and that `value_not_read` is also given to what a later-imported BOM would manage and to a dependency nothing manages.

The Gradle rule is from the tool's documentation and was not checked against a running Gradle.

**0.29.218 is the fixes from the eleventh review. No schema change and no configuration change.** Deploy the backend before the web GUI. What changes on a fleet:

- **Contributors: the profile's address wins for `cntrb_canonical` again.** The batch upsert takes a non-empty incoming canonical over the stored one, as every release to 0.29.215 did. So the profile enrichment's public address replaces the commit address the commit resolver filled first. 0.29.216 and 0.29.217 made it stored-first. That left a noreply or personal commit address as the canonical for good, and the affiliation lookups lost the organisation. No host ran either release. `cntrb_email` stays as 0.29.217 left it: the first address stays.
- **Memory, a correction to the 0.29.217 entry.** Its worst case counted the reading process only. The worker also holds the names and declarations the reader returns, up to the same setting. With 40 workers all at the limit there can be about 80 GiB more inside `serve`, about 200 GiB in all. This is arithmetic, not a measurement. Honest builds use about 30 MiB.
- **A configuration file copied from `aveloxis.example.json` between 0.29.213 and 0.29.216 holds `"manifest_read_memory_mb": 1024` and keeps it.** Remove the line or raise it. The start log line `manifest reader ok` shows the value in use.
- **The API reference says what each `version_reason` value means.** `value_not_read` is given when a version is written with, or managed through, a variable or property the build sets in a way that is not read. From this release that includes what a BOM manages when a Spring BOM imports that BOM at a version set that way (0.29.217 gave `inherited_not_found`). `profile_managed` means only that a profile active by default in the pom itself declares the dependency with a version. No value is added.
- **Maven.** A `<properties>` element in a plugin's configuration under a profile's `<build>` or `<reporting>` is not read. 0.29.217 took it for a property of the pom.
- **Gradle.** A property the build file sets surely is used even when a map of the same spelling stands beside it. The Spring override rule of 0.29.217 applies to the build file being read. A property that reaches a project from a build file above it, or from an applied script, is read by the earlier, looser rule.

The Maven and Gradle rules are from the tools' documentation and were not checked against a running Maven or Gradle.

**0.29.217 is the fixes from the tenth review. No schema change. One default changed: `collection.manifest_read_memory_mb` is 2048 (was 1024).** An operator who set the value keeps it. Deploy the backend before the web GUI. What changes on a fleet:

- **The largest file that is read doubles for every format.** The [configuration page](configuration.md) has the table. So does the most one reading can use: 2048 MiB of Go heap, about 3 GiB resident. With 40 workers all at the limit at once that is 80 GiB of heap and up to about 120 GiB resident. Honest builds measured use about 30 MiB. Two honest files measured in review that 0.29.216 refused at 1024 are read again: a 24.7 MiB `pnpm-lock.yaml` of 88,171 packages and a 74 MiB `package-lock.json`.
- **The read costs are unchanged, and the claim about them is narrower.** Each is the highest cost measured for the format over the shapes measured, plus a margin of one half. A file whose shape costs more is stopped by the limit. That ends the reading of that repository and of no other.
- **Contributors: the two steps the 0.29.216 entry announced were taken out before any host ran that release.** An observed address that differs from the stored `cntrb_email` is not kept as an alias row by the batch or the resolver. A replaced login is not recorded in `contributor_login_history`. Review found that the alias step attributed addresses to the wrong contributor when the match was by name alone. The contributor paths send the statements 0.29.215 sent, with three corrections: a stored `cntrb_email` is never replaced by an incoming one (this entry first said the same of `cntrb_canonical`; that was a mistake, corrected in 0.29.218 before any host ran this release); an unknown GitHub user id is stored as NULL, never 0; the rename and search-link writes refuse a non-positive id. Keeping every observed address and every replaced login is planned work.
- **The `lockfiles_too_large` caution, when no lockfile row is stored,** reads "Lockfiles could not be read (reading them would take more memory than allowed). Transitive dependencies are not checked." With rows stored the sentence is unchanged.
- **Maven.** A parent used through `relativePath` that is not a module again finds a BOM of the build its child is in. A parent's default profile no longer withholds a child's own versionless declaration. A profile's activation is read wherever it stands and in any letter case. A `<properties>` element in a plugin's configuration is no longer taken as the profile's.
- **Gradle.** A Spring property override is taken only from a top-level, single, literal assignment. Set in any other way, the dependencies managed through it have no version, with `value_not_read`. A map entry is not an override.

The Maven and Gradle rules are from the tools' documentation and were not checked against a running Maven or Gradle.

**0.29.216 is the fixes from the ninth review. No schema change and no configuration change.** Deploy the backend before the web GUI. What changes on a fleet:

- **While a lockfile caution is up, nothing says the repository has no vulnerabilities.** The API's `clean_result` is false and the pages read "Scanned." The counts are unchanged.
- **A new caution reason, `lockfiles_too_large`**, with a sentence that names no date: "Some lockfiles could not be read (reading them would take more memory than allowed). Their versions and transitive dependencies may be out of date." It is given when one lockfile is too large for the memory setting while the others were read, and when a repository's lockfiles would store more than 4,000,000 rows (four times the largest repository of the fleets the limit was sized on). In the second case the repository keeps its previous rows. Repositories that 0.29.215 recorded as `manifest_read_memory_limit` for the first case change reason at their next analysis.
- **The largest file that is read is smaller.** The cost of reading each format was measured again, on dense files too, and is taken with a margin of one half. At the default `collection.manifest_read_memory_mb` of 1024, a manifest over about 10 to 68 MiB (a Maven or Gradle build file is never read over 8 MiB, whatever the setting) and a lockfile over about 20 to 170 MiB (by format) is recorded as not read. The [configuration page](configuration.md) has the table. Raising the setting raises every size in proportion.
- **What a worker holds of a repository is not bounded everywhere.** The 0.29.215 entry said it was; that was wrong. The [analysis page](../architecture/analysis.md) lists what is bounded, with its number, and what is not, with a measurement. A large Go monorepo that 0.29.215 abandoned every cycle now completes.
- **Maven.** A parent or imported BOM is found by its coordinates only among the poms joined to the naming pom by `<modules>`. A pom elsewhere in the clone, such as a test fixture, is never taken. Profiles follow Maven's default build: an `activeByDefault` profile is applied and any other changes nothing, so versions that 0.29.215 withheld as `profile_managed` behind an inactive profile return.
- **Gradle.** A written version is stored as written again. The Spring dependency-management plugin's property overrides are read. A platform or `mavenBom` named by coordinates is read from the repositories only, never from a pom of the repository.
- **Contributors.** A stored `cntrb_email` is no longer replaced by a newly observed address. An unknown GitHub user id is stored as NULL, never 0. (This entry first said the observed address was kept as an alias row and that a replaced login was recorded in `contributor_login_history`. 0.29.217 took both steps out again before any host ran this release; see its entry.)
- **The manifest reader's self-test has 30 seconds.** `manifest reader ok` is logged at Info. At `log_level` warn or error, the check is that `manifest reader self-test FAILED` is absent.

The Maven and Gradle rules are from the tools' documentation and were not checked against a running Maven or Gradle.

**0.29.215 is the fixes from the eighth review. No schema change and no configuration change.** After the restart, check the log: `serve` now tests the manifest reader once at start and logs `manifest reader ok` with the program, its version and build, and the limits. If the log has `manifest reader self-test FAILED` instead, or neither line, manifests and lockfiles are not being read, and the line says why. What else changes on a fleet:

- **A file too large to read fails alone.** A manifest or lockfile is read only when its size times its format's cost fits in `collection.manifest_read_memory_mb`; [the configuration page](configuration.md) lists the costs and the largest file of each format the default reads. A larger one is one file that could not be read: the rest of the repository is read, a lockfile left unread keeps its previous rows, and the caution shows on the repository's page. Before this release such a file stopped the whole reading.
- **The lockfile caution is decided from what is stored.** A repository with stored lockfile rows reads "Lockfiles last read" with the date of those rows, also at its first analysis after an upgrade (0.29.214 said "could not be read" there). With none stored it reads "Lockfiles could not be read". The reason shown is the latest reading's; a reader stopped before it reached the lockfiles says so.
- **What a worker takes from a tool is bounded.** A Go module graph over 500,000 lines or 64 MiB leaves the stored closure as it was, logged as larger than is taken for one repository. (Since 0.29.216 the bounds are 2,000,000 lines, 128 MiB of text and 8 KiB a line, counted across all of a repository's modules.) A scancode report over 256 MiB or a scorecard report over 16 MiB fails that run. Lockfile rows are written to the database one lockfile at a time.
- **Maven: many dependencies gain a version, some lose one.** A parent or BOM is now also found by its coordinates among the repository's own poms. [0.29.216 narrows this: only among the poms joined to the naming pom by `<modules>`; a pom elsewhere in the repository is never taken.] A version is withheld behind a pom of the repository that cannot be read, anything a profile manages [0.29.216: profiles follow Maven's default build, and this withholding is gone], a parent or import cycle, more than 32 parents or nested imports, and a repository the build declares that is not asked (`collection.declared_repository_fetch` off, `http`, credentials). Poms declared ISO-8859-1, Windows-1252, US-ASCII or XML 1.1 are read. `version_reason` gains `profile_managed`, `platforms_disagree` and `value_not_read`.
- **Gradle.** The Spring dependency-management plugin's `mavenBom` imports follow that plugin's rule again: the last import that manages the artifact answers (0.29.214, which no fleet ran, took the highest). Platforms are ordered by Gradle's version ordering. A `dependency 'g:a:v'` entry inside `dependencyManagement` is no longer stored as a dependency row.
- **These Maven and Gradle rules are from the tools' documentation.** They were not checked against a running Maven or Gradle.
- **Fixed:** a contributor's forge user ID, once stored, is no longer replaceable by one write path that let an incoming value win (`gh_user_id`; the others already kept the stored value).
- **Composer:** a `composer.json` whose path repository's own `composer.json` exists and cannot be read is now a failed manifest, where it silently named nothing.
- **Other systems than Linux:** the reader also refuses a binary of the same version that is another build.

Queries for what changed in the data are in [troubleshooting](../guide/troubleshooting.md), "After upgrading to 0.29.214".

**0.29.214 is the fixes from the seventh review. A small schema change; one default changed.** The migrate adds two nullable columns to `aveloxis_data.repo_dependency_coverage` (`lockfiles_read_at`, `lockfiles_unread_reason`) at once, with no backfill and no index; `migrate --skip-views` suffices. `collection.manifest_read_cpu_seconds` now defaults to 180 (was 120; accepted values 1 to 86400). What changes on a fleet:

- **A caution when a repository's lockfiles could not be read.** When the reader is stopped at a limit while reading lockfiles, the repository's page says so: "Lockfiles last read 2026-11-02; the latest read did not finish (reading them took more memory than allowed). Versions and transitive dependencies may be out of date.", or, when none was ever read, "Lockfiles could not be read (...). Transitive dependencies are not checked." Nothing is shown otherwise. Both columns are empty until each repository's first analysis after the deploy. The API's `coverage` object gains `lockfiles_unread`, and the SBOM's coverage marker two properties.
- **On Linux, replacing the binary under a running `serve` no longer interrupts manifest reading.** The reader is started from the running program itself. (The manual check this entry first asked for could not fail. From 0.29.215 `serve` logs `manifest reader ok` at start, which is the check.) On other systems, stop `serve` before replacing the binary. (The 0.29.213 entry below said the ladder stops `serve` first. It does not: the documented steps install before they stop.)
- **A single file too large for the memory left** is recorded as one manifest or lockfile that could not be read; the rest of the repository is read.
- **Lockfile results are written to a temporary file while they are read** (at most sixteen times the lockfiles' size, in the system temp directory), so a worker no longer holds them in memory.
- **Memory.** The setting limits the reader's Go heap; its resident memory has been measured at up to about 1.3 times the setting. [The configuration page](configuration.md) lists the largest lockfile of each format the default reads.
- **More Maven and Gradle dependencies lose their version.** A parent or BOM that is never asked for (a snapshot, a version range, an unresolved coordinate) now withholds a version a later BOM would give, as a failed lookup already did; so does a BOM that manages the artifact at a version it cannot give. Gradle platforms are taken together: an enforced one stands, otherwise the highest plain release. How many dependencies this touches is not known in advance; count them after one collection cycle with the query in [troubleshooting](../guide/troubleshooting.md), "After upgrading to 0.29.214: what changed in the data".
- **When a repository's lockfiles go unread, stored rows of lockfiles no longer in the repository are removed.**
- **Nothing in a collection worker reads what a repository's files say.** Go's test-only import detection moved into the reader.
- **Fixed:** `migrate-cntrb-ids` and the contributor collision merge failed outright ("integer out of range") if any contributor identity had a platform user ID above 2,147,483,647. No GitHub or GitLab ID is that large yet.

**0.29.213 is the fixes from the sixth review. No schema change; two new settings, both with defaults.** What changes on a fleet:

- **A repository's manifests and lockfiles are read by a child process** (`aveloxis manifest-read`, the same binary; about 10 ms to start, one per analysis). It holds no database connection and no credentials, and ends itself past either of two limits: `collection.manifest_read_cpu_seconds` (default 120; 180 since 0.29.214) and `collection.manifest_read_memory_mb` (default 1024; 2048 since 0.29.217). `ps` shows these children under `serve`. How it works is in [the analysis architecture page](../architecture/analysis.md); what to do when a repository is stopped is in [troubleshooting](../guide/troubleshooting.md).
- **Stop `serve` before replacing the binary** (0.29.214: only on systems other than Linux, and the ladder does NOT do this for you; see above). The child is started from the file on disk and refuses a request from another version. Until `serve` is restarted no manifests or lockfiles are read, and the log says so once, at ERROR.
- **A reading stopped at a limit stores nothing partial.** Stopped while reading manifests: the previous inventory stands, and the coverage record's last attempt is `manifest_read_cpu_limit`, `manifest_read_memory_limit`, `manifest_read_timed_out` or `manifest_read_failed`. Stopped while reading lockfiles: the inventory is replaced, the previous lockfile rows stand (0.29.214: only those of lockfiles still in the repository; the rest are removed), and an ERROR in the log names the setting to raise.
- **Memory.** A `pnpm-lock.yaml` needs about fifteen times its size, so the default reads one of about 65 MB; a `package-lock.json` or `yarn.lock` of 200 MB fits. [0.29.216 measured the costs again: at the 2048 default of 0.29.217 a `pnpm-lock.yaml` of about 44 MiB and a `package-lock.json` or `yarn.lock` of about 146 MiB is the largest read; see the configuration page's table.] With `--workers N` the children together can hold N times the memory setting. (0.29.214: more than that. The setting limits the reader's Go heap, and its resident memory runs higher; the configuration page has the measured sizes.)
- **The bounds 0.29.212 counted inside the Maven and Gradle readers are removed** (memory, remote requests, time, the wall-clock backstop). They refused an honest build of 3,000 Gradle projects. The two limits above replace them.
- **Some Maven and Gradle dependencies lose their version.** When a parent or BOM that would be consulted first could not be obtained (the lookup failed, its repository is refused, or it was not asked), a version that a later BOM would give is withheld, with the reason. Expect some findings to move to "version not determined" at the first analysis after the deploy.
- **A lockfile written with a YAML alias or merge key is refused on purpose** (no package manager writes one); its previous rows are kept.
- **Lockfile entries** of `pnpm-lock.yaml`, `pubspec.lock`, `stack.yaml.lock` and `package-lock.json` version 1 are stored in the file's order. The rows are the same.

**0.29.212 is the fixes from the fifth review; no schema change and no configuration change.** (0.29.213 removes the bounds described in the first two points below.) What changes on a fleet:

- **Reading a Maven or Gradle build tree is bounded** in memory (16 times the bytes read), in requests for remote poms (one for every 64 bytes read) and in time. Work is counted per byte touched: about 1 to 3 minutes per 8 MiB of Gradle files, and seconds for Maven. A repository past a bound has the affected files reported unreadable, or its tree reported not whole, by name. Nothing is silently partial.
- **A wall-clock backstop should never fire.** It is one minute plus ten times the stated bound (about 28 minutes per 8 MiB read). If the log shows a WARN saying a build-tree path was NOT ACCOUNTED FOR, report it: that is a defect, and the files after it were reported unreadable.
- **More manifest forms are read:** in a Gemfile, a one-line `case ... when ... then gem`, `do;`, a brace block, a block closed by `end if ...`, and a gem written on the line that opens a block; a gem after such a block no longer inherits its group. In `mix.exs`, a dependency list written with leading commas; an interpolated version (`#{...}`) is no version. In `pubspec.yaml`, a `version:` whose value is on the next line.
- **The migrate** quotes the schema and name in one statement where it did not before: the `DROP INDEX` of an invalid index before its rebuild. It is the same statement for every index the migrate names.
- **Building from source:** `go.mod` gains a test-only dependency, PostgreSQL's parser compiled to WebAssembly (`github.com/wasilibs/go-pgquery`). The binaries do not link it.

**0.29.211 is the fixes from the fourth review; no schema change and no configuration change.** What changes on a fleet:

- **A Maven build whose imported BOM cannot be obtained stays "not whole"**, whatever else its poms hold and in whatever order they are read. (0.29.210, which no fleet ran, judged such a pom whole once it had two dependencies with no version, and dropped its managed entries as unused.)
- **Large honest builds are read.** A Maven reactor whose parent manages its own modules by reference, and a Gradle build whose modules share a large applied script, were refused by 0.29.210's bounds. The bound on a whole Gradle tree is ten times the bound on one file (in 0.29.211 that allowance did not yet bound the time such a tree takes: 0.29.212 does).
- **Memory while reading a build** no longer grows with modules times imports, or with directories times shared scripts.
- **The manifest readers can run on several workers at once.** (0.29.210 had two counters shared between them.)
- **More manifest forms are read:** one-line Gemfile blocks with several gems, an `else` arm, `gem(...)` or a modifier after `end`; a `pubspec.yaml` dependency written as a block with its version on its own line. A `mix.exs` comment after a dependency no longer ends up in its version.
- **The migrate** quotes the table names in its tool-version defaults and deferrable-constraint statements. The statements are otherwise the same.

**0.29.210 is the fixes from the third review; no schema change and no configuration change.** What changes on a fleet:

- **Memory while reading a large build.** Reading a Maven or Gradle build holds memory in proportion to the files read. (0.29.209, which no fleet ran, held a copy of the managed-version table per module.)
- **A build file that costs too much to read costs itself.** One pathological `pom.xml` no longer makes the repository's other poms unreadable. A whole tree whose Gradle files cost more than their size allows in total stops being read; each file not read is reported by name as a manifest that could not be read.
- **After an upper bound, only a real bound supplies a version.** A number in a trailing comment does not (`foo: '<2.0.0' # pinned until 3`), and an alternative (`||`, or hex's `or`) ends the range.
- **A gem declared on one line inside a block** (`if ... then gem ... end`, `group ... do gem ... end`) is read.
- **A Maven coordinate that cannot be asked for** is recorded as not found, as a version range is, and counted in the log line as `coordinates_not_askable`.
- **A repository host** written as an IPv4 address in its IPv6-mapped form is the same host as the IPv4 address.

**0.29.209 is the fixes from the second review; no schema change and no configuration change.** What changes on a fleet:

- **An upper bound or an exclusion alone gives no version.** A dependency declared only as `<X`, `<=X` or `!=X` (`rich = "<13.5.0"`, `tensorflow <=1.14`, `tokenizers = "!=0.12.0"`) was recorded as using `X`: the version the line excludes, or one it merely allows. Its row now has no version, and from the next analysis and scan its findings are "version not determined". A range with a floor or a pin anywhere in it (`<3,>=2.1`) uses that. This is every reader that takes a version from a requirement: Python, Ruby, Dart, Elixir, Composer, Cargo, npm.
- **A Go dependency** whose `go.mod` version is not a version (a templated `go.mod`) is "version not determined" too.
- **Declared Maven repositories:** one lookup consults at most 32 of them (with `declared_repository_fetch` off none is asked, and the same 32 are the ones looked up among stored answers), and a request to one is cut off when the analysis's five minutes for them end.
- **A repository host has one spelling** however its port or an IPv6 address is written. A distrust covers a host on one port.
- **Build files that cost too much to read.** A `pom.xml` or Gradle build that costs far more to read than its size allows, or that depends on a settings file, parent build, applied script or version catalogue that could not be read, shows as a manifest that could not be read. The log names the file.
- **Registry sources.** A Gemfile dependency whose source is rubygems.org, and a `pubspec.yaml` dependency hosted on pub.dev, are registry dependencies; so is a `mix.exs` dependency with a source option only in a comment. (0.29.208, which no fleet ran, marked all three as not from a registry.)
- **Fleet package pages** log one WARN per supply-chain view when a view lacks a column this release reads (it was built by an earlier release and not rebuilt) and they read live instead. Run `aveloxis migrate`.

**0.29.208 is the fixes from the first review of that program; no schema change and no configuration change.** What changes on a fleet:

- **A dependency with no version is always "version not determined".** Until now a dependency with no version whose requirement text held a digit (the package's own name: `jinja2`, `boto3`, `log4j-core`) or only an upper bound (`tensorflow<2.0`) was counted as exposure at a known version, with every advisory its package has ever had. At each repository's next scan those findings move to "version not determined". None is deleted. The exposure counts of the repositories that had them go down.
- **A declared Maven repository gets none of your trust.** The hosts and address ranges you trust (your forge instances, your configured repositories, `collection.private_network_hosts`) no longer apply to a repository that a collected build file declares. Before, a build file that named one of those hosts was fetched from. One analysis also waits on declared repositories for five minutes in all; past that it uses what is stored and records the rest as not known.
- **A repository host is spelled with its port.** If `collection.maven_repositories` holds a URL with a port other than 443, the Repository hosts page lists that host with its port. A distrust recorded for the name without the port never took effect and does not cover it: distrust the host again on that page if you meant to.
- **Restoring a distrusted host deletes anything stored from it first.**
- **A new coverage state**, "sent for checking; no complete answer came back" (`no_answer`), for a scan whose every query OSV refused or cut short. It read "no dependency could be sent for checking". A repository for which nothing has recorded what it depends on now shows a dash for its count, not 0.
- **Dependencies from a path, a git repository, an SDK or another server** in `pubspec.yaml`, `mix.exs`, `Gemfile`, `go.mod` (a `replace` by a local path) and `composer.json` are no longer treated as the registry's package of that name. They leave the libyear table and are not sent to OSV; open findings on them close at the next scan.
- **Haskell `package.yaml`**: the entries of `default-extensions`, `exposed-modules` and `ghc-options` are no longer stored as dependencies.
- **A Maven or Gradle build file over 8 MiB**, or a Gradle file that costs far more to read than its size allows, shows as a manifest that could not be read.
- **Packagist publishers** whose package is named `owner/repo`, and **Hackage publishers**, are asked about their own package.
- **API clients**: `counts.resolved_unlabelled_other` (introduced in 0.29.196, which no release shipped) is `counts.resolved_other_reason`, always present.

**0.29.207 is the release of the vulnerability and dependency program's first part (0.29.147 to 0.29.207), deployed as one.** `aveloxis deploy-checklist --pending` prints one block for the whole range: a release whose steps and notes the next release contains is no longer printed on its own. The block's start step begins with a summary of the whole deploy; the entries below this one say what each version in the range changed.

**0.29.206 asks about Bioconductor packages and about a CRAN publisher's own package; no migrate step.** At its next scan, a repository whose `renv.lock` names Bioconductor packages has each asked of OSV by name and version (OSV holds no Bioconductor advisory yet, so nothing is found until one is filed), and a repository that publishes a package to CRAN, or a Swift package, is asked about that package, as publishers to other registries already are.

**0.29.205 reads `renv.lock`; no migrate step.** A repository with a `renv.lock` gets its R packages' exact versions at its next analysis: the packages the file says are from CRAN are checked against OSV's CRAN advisories at those versions; Bioconductor packages are recorded under their own ecosystem; packages from a forge, a URL or a private repository are left out and counted in the log.

**0.29.204 reads R packages; no migrate step; one new outbound host.** A repository with an R `DESCRIPTION` gets inventory rows for its dependencies at its next analysis (package manager `cran`, purl `pkg:cran/<name>@<version>`), with libyear and licence from `crandb.r-pkg.org`, and those dependencies are checked against OSV's CRAN advisories at its next scan. If outbound traffic is filtered, allow `crandb.r-pkg.org` over HTTPS; without it R dependencies keep their rows and read "lookup failed; it is asked again".

**0.29.201 reads every OSV answer to its end; no migrate step; the default of one setting changes.** `collection.osv_pages_per_query` now defaults to `0`, no cap (it was a provisional 10 from 0.29.169). A long answer, which is what a dependency with no declared version or a GitHub Action gets, is read whole, so no repository reads "scanned; some packages not fully checked" because of a page cap. A scan of such a repository makes more requests to OSV than before. Each scan's summary log line carries `osv_longest_answer_pages`; if you want a cap, choose it from that. A configuration that sets the value keeps it. A fleet already running 0.29.200 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.200 shows the coverage state on the web GUI's repository page and on the showcase; no migrate step, no setting.** The repository page's Vulns tile shows the coverage state under its count, a dash where a 0 would claim a check that did not happen, "version not determined" in place of "version unknown", and "unavailable" (not 0) on any tile whose statistics could not be read. The showcase's vulnerability tile and posture sentence use the same state and wording; "scan pending" is retired, and a repository whose only findings are closed or about its own package no longer reads as pending. Run `aveloxis generate-showcase` after the start if you publish the showcase. See [Web GUI](../guide/web-gui.md), "The repository page's vulnerability tile". A fleet already running 0.29.199 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.199 marks every SBOM with the coverage it was made under; no migrate step, no setting.** Both formats gain a coverage marker (CycloneDX `metadata.properties` named `aveloxis:coverage:*`; an SPDX document `comment`), and a CycloneDX finding whose version is not determined gains the property `aveloxis:version_not_determined`. Stored SBOMs gain the marker as each repository is next collected; exports generated on request have it at once. See [REST API](../guide/api.md), "Changes for API clients in 0.29.199". A fleet already running 0.29.198 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.198 stops reporting an unknown libyear as 0; no migrate step, no setting. API clients that do arithmetic on `libyear` must read this.** In `GET /api/v1/repos/{id}/deps` (and `/libyear`), `libyear` is now `null` when it is not known, with `libyear_status` saying why; until now it was 0, which reads as "up to date". Every row also carries `scope`. The licences answer gains `left_out`, and the dependency snapshot says how many unknowns it skipped. See [REST API](../guide/api.md), "Changes for API clients in 0.29.198". A fleet already running 0.29.197 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.197 sends the coverage state from the API; no migrate step, no setting.** The vulnerability list answer and both statistics answers carry a `coverage` object: whether the repository's dependencies were read and checked, in one of nine states, with whether a count should be shown blank and whether "no vulnerabilities" may be said. One function decides it for every answer. Nothing is removed. See [REST API](../guide/api.md), "Changes for API clients in 0.29.197". A fleet already running 0.29.196 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.196 sends each finding's class, evidence and closing reason from the API; no migrate step, no setting.** `GET /api/v1/repos/{id}/vulnerabilities` adds `class` and, where they apply, `evidence` and `closed_reason` to every finding, and splits `counts.resolved` into `resolved_unlabelled` and one key per closing reason. Nothing is removed and no existing key changes its meaning; `resolved` is still the total of closed findings. See [REST API](../guide/api.md), "Changes for API clients in 0.29.196". A fleet already running 0.29.195 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.195 records the repositories a Gradle build declares; no migrate step, no setting. With `declared_repository_fetch` on, `serve` may contact them.** The entries of Gradle `repositories { }` blocks are now recorded in `repo_declared_repositories` like a pom's, with `google()`, `mavenCentral()` and `gradlePluginPortal()` standing for their addresses. A platform's BOM that the configured repositories do not have is then asked of the build's own https repositories, under the same rules as a pom's declared repositories (on by default, never a distrusted host, results stored). `mavenLocal()`, `flatDir`, `ivy`, `jcenter()`, plain-http addresses and addresses with credentials are recorded with the reason and never fetched from. This is what lets an Android build's BOM, which lives on Google's repository, be read. A fleet already running 0.29.194 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.194 gives Gradle dependencies the versions their platforms manage; no migrate step, no setting. `serve` fetches BOMs for Gradle builds from the configured Maven repositories.** A Gradle dependency written with no version (`implementation 'g:a'`) under a `platform(...)`, a Spring `mavenBom` import, or the Spring Boot plugin with dependency management now takes the BOM's version, read as a pom's imported BOM is, with `version_source` `managed`. The BOM is fetched from `collection.maven_repositories` under the same rules as Maven's (stored, bounded, never from a distrusted host). A platform that was applied leaves the inventory with a note; its findings close as `never_applied`. A dependency whose platform could not be obtained says why. On the sample of 53 Gradle repositories, 234 of 759 version-less dependencies sit under a BOM with a known version; how many resolve depends on the BOMs. A fleet already running 0.29.193 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.193 reads the rest of a Gradle build; no migrate step, no setting. Gradle repositories' dependency lists change again at their next analysis.** Versions and name parts held in `gradle.properties`, `settings.gradle`, a build file above, a file applied with `apply from:`, a version catalogue (`gradle/*.versions.toml`, with accessors such as `libs.guava`) or `buildSrc` constants are now read, in the clone only. Expect more rows (dependencies written as catalogue accessors, and coordinates whose name held a variable) and more versions known. On the sample of 53 Gradle repositories, rows with a usable version rose from 43.8% to 54.9%. See [Analysis](../architecture/analysis.md), "Gradle build files". A fleet already running 0.29.192 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.192 reads Gradle build files properly; no migrate step, no setting. Gradle repositories' dependency lists change at their next analysis.** Until now a `build.gradle` was matched line by line: one notation, seven configurations. It is now read as tokens: every configuration, map and Kotlin notations, `platform(...)`, and versions held in a variable the file assigns. At each Gradle repository's next analysis expect: new rows (annotation processors, `kapt`, `classpath`, variant and custom configurations, map notation); versions that were stored as an expression (`$springVersion`) now either read or left unknown; dynamic versions (`1.+`) unknown; entries of `constraints { }` blocks gone. Findings follow the versions: some open (a version is now known), some close with a reason (`version_determined`, `version_lost`), none as a fix. See [Analysis](../architecture/analysis.md), "Gradle build files". A fleet already running 0.29.191 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.191 adds the threat-list signal to the repository host check; no migrate step; one new setting.** Once a pass `serve` downloads a public list of host names reported as malicious (`collection.repository_host_threat_list_url`; by default the Phishing.Database project's list of active domains, about 11 MB, from `raw.githubusercontent.com`) and matches the repository hosts against it locally; no repository host is sent anywhere. A match is listed on the Repository hosts page as a hint, never a verdict. Set the setting to an empty string to turn it off. A fleet already running 0.29.190 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.190 adds the registration-date signal to the repository host check; no migrate step; one new setting.** For each repository host that has answered, `serve` now also asks the domain's registry, through the public registration-data service (RDAP), when the domain was registered; a date later than the first fetch from the host is listed on the Repository hosts page. This contacts `data.iana.org` and the registration-data servers it names, over https under the outbound-address rule, and discloses each domain only to the registry that already holds it. `"repository_host_registration_check": false` turns it off. See [Security](../guide/security.md), "The repository host check". A fleet already running 0.29.189 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.189 starts a periodic check of the package repository hosts; the migrate adds one table; one new setting.** Once every `collection.repository_host_check_hours` (24 by default, `0` for off) `serve` resolves each repository host's name and completes one TLS handshake with it, and records whether the name still resolves, whether it resolves to an address Aveloxis reaches, and whether its certificate is valid. Hosts with a signal are listed first on the administrator's Repository hosts page, under "Needs a decision". The check never distrusts a host and changes no collected data. The first pass begins when `serve` starts. See [Security](../guide/security.md), "The repository host check". A fleet already running 0.29.188 needs only the stop, the migrate and the start.

**0.29.188 adds the Repository hosts page to the administrator console; no migrate step, no configuration change.** `/admin/repository-hosts` lists the hosts Maven poms are fetched from with what depends on each, and distrusts or restores one, each behind its own confirm page. See [Web GUI](../guide/web-gui.md), "Administration". Only `aveloxis web` changes behaviour; a fleet already running 0.29.187 needs only the stop, the migrate (which has nothing new to do) and the start.

**0.29.187 adds the operations behind the repository-hosts page; the migrate builds one index. Nothing you can see changes.** The administration layer can now list the package repository hosts with what depends on each, say what distrusting one would do, distrust it (which also deletes what is stored from it), and restore it. Each is administrator-only and logged with who did it. The console page that uses them is the next release. The migrate builds `idx_repo_deps_libyear_version_hosts` `CONCURRENTLY` (a small partial index: only rows whose version came through a fetched pom). A fleet already running 0.29.186 needs only the stop, the migrate and the start.

**0.29.186 adds the list of repository hosts you have decided not to use; the migrate adds one table. Nothing changes until a host is put on it.** `aveloxis_ops.distrusted_repository_hosts` is empty after the migrate, and nothing puts a host on it by itself. Once a host is listed, nothing is fetched from it and nothing it served earlier is used: at each affected repository's next analysis a dependency whose version came through that host has no version, with `version_reason` `inherited_repository_refused`, and a Maven dependency whose only repository is listed keeps its row and says the same (never "not on a registry"). The administrator page that lists, distrusts and restores hosts follows in a later release; until then the table can be written by hand. A fleet already running 0.29.185 needs only the stop, the migrate and the start.

**0.29.185 records which repository hosts each Maven version came through; the migrate adds one table and two columns. Nothing you can see changes.** A Maven version worked out from fetched poms depends on the hosts that served them: a parent from one, a BOM from another. Each dependency row now carries those hosts (`repo_deps_libyear.version_hosts`), each Maven tree's are in `repo_dependency_coverage.maven_tree_hosts`, and `aveloxis_ops.package_repository_hosts` lists every host that has answered, with when it first did. This is the record a later release uses to say what a host's answers touch when you decide to stop trusting it. Rows written before this release gain their hosts at their repository's next analysis. A fleet already running 0.29.184 needs only the stop, the migrate and the start.

**0.29.184 records the repositories Maven build files declare, and by default asks them for poms the configured repositories lack. The migrate adds one table. Read this one before deploying.** A pom can name the repositories its dependencies live on. They are now recorded in `repo_declared_repositories`, and, with the new setting `collection.declared_repository_fetch` on (its default), asked for a parent pom or BOM that the repositories in `collection.maven_repositories` do not have. **So `serve` contacts hosts chosen by the repositories you collect**, sending an identifying User-Agent and the coordinates asked for. Such a host is reached only at a public address, over `https` on every hop, never with credentials, and only after the configured repositories. To contact none of them set `"declared_repository_fetch": false` in the `collection` section; everything else in this release still applies, and the hosts are still recorded so you can see which they are. See [Security](../guide/security.md). A fleet already running 0.29.183 needs only the stop, the migrate and the start.

**0.29.183 stops counting Maven `dependencyManagement` entries as dependencies; findings on unused entries close. The migrate adds one column.** A `dependencyManagement` entry says which version a dependency would get; it is not a dependency. Each one, and each BOM import, was inventoried as one, so an entry no module uses carried findings nobody was exposed to. In a Maven tree read whole, an entry whose version a dependency took is now represented by that dependency alone, and an entry nothing uses (or a BOM import's own coordinate) becomes a note; its findings close with the reason `never_applied`, which is not a fix. Maven repositories' dependency counts go DOWN at their next analysis, by the number of managed entries. A tree that could not be read whole keeps its entries as before, and `repo_dependency_coverage.maven_trees_not_whole` says which and why. See [Analysis](../architecture/analysis.md). A fleet already running 0.29.182 needs only the stop, the migrate and the start.

**0.29.182 fetches Maven parent poms and BOMs that are not in the repository; more "version not determined" findings close. The migrate adds one table.** Most Maven projects inherit their dependency versions from a parent that is not in their own repository (a Spring Boot application's from `spring-boot-starter-parent`). Such a parent, and any BOM it or the project imports, is now fetched from the repositories in `collection.maven_repositories`, and the dependency is checked at the version it gives. At each Maven repository's next analysis and scan, findings on those dependencies close with the reason `version_determined`, or continue at the version as `superseded`; neither is a fix. Each answer is stored in the new table `maven_pom_results` and a pom is fetched once, ever, so after the first cycle this adds almost no requests; when a repository cannot be reached the stored answer is used and no version changes. A dependency whose parent could not be obtained says why in `repo_deps_libyear.version_reason`. No new host is contacted: the requests go to the repositories you already have configured. A fleet already running 0.29.181 needs only the stop, the migrate and the start.

**0.29.181 adds one column and changes nothing you can see; the migrate adds it.** `repo_deps_libyear.version_reason` will say why a Maven dependency has no version when the parent pom or BOM that manages it could not be obtained. Nothing writes it yet: the release that fetches such poms from the configured Maven repositories follows. A fleet already running 0.29.180 needs only the stop, the migrate and the start.

**0.29.180 asks more than one Maven repository; one new host is contacted by default. No schema change.** Maven Central is not the only public repository: Jenkins plugins and their parents are published on the Jenkins project's own, and a dependency found only there was recorded as not being on any registry, with no age. The new setting `collection.maven_repositories` lists the repositories asked, in order; its default is Maven Central and then `https://repo.jenkins-ci.org/public`, so **from this release `serve` contacts `repo.jenkins-ci.org`** for Maven artifacts Central does not have. To keep it to Central alone, set the list to `["https://repo1.maven.org/maven2"]`. A repository manager on your own network can be listed; its host is trusted under the outbound-address rule as the built-in registries are. A dependency is "not on a registry" only when every listed repository answered that it does not have it. See [Configuration](configuration.md). A fleet already running 0.29.179 needs only the stop, the migrate and the start.

**0.29.179 puts requests to package registries under the outbound-address rule; no schema change.** The analysis asks eleven package registries how old each dependency is. Those requests had no address check, followed any redirect, and read a response of any size. They are now made under the rule a repository clone is made under: the registries are trusted by name (any address except link-local, so a mirror on your network still works), a redirect is followed only to a host the rule permits, the connection goes to the address that was checked, a response is bounded, and a registry that fails ten times in a row is rested for a minute. See [Security](../guide/security.md). If you run a registry MIRROR by pointing a registry's name at your own network, nothing changes. If your registry requests go through an HTTP proxy, the registry's name is checked before each request, and the proxy's own resolution of it is outside the rule, as it is for clones. A fleet already running 0.29.178 needs only the stop, the migrate and the start.

**0.29.178 reads Maven poms as a tree; many "version not determined" findings on Maven repositories close. No schema change.** A Maven dependency is often declared with no version, the version coming from `dependencyManagement` in the same pom, a parent pom, or an imported BOM. Read one pom at a time, such a dependency had no version, and OSV was asked about the package with none and answered with its whole advisory history. A dependency with no version now takes it from `dependencyManagement` anywhere in the repository's own poms and is checked at that version (`version_resolution` is `managed`). At each Maven repository's next analysis and scan, findings on such dependencies close with the reason `version_determined`, or continue at the version as `superseded` with their first-detected date kept; neither is a fix. A dependency declared inside a Maven plugin is recorded with build scope. A parent or BOM that is not in the repository is not fetched yet. A fleet already running 0.29.177 needs only the stop, the migrate and the start.

**0.29.177 shows the installed version of a dependency, not the lowest its declaration allows; the migrate adds one column.** A dependency declared as `express ^4.0.0` was listed at 4.0.0 even when the lockfile beside the manifest said 4.18.2 is installed. Where the nearest lockfile resolves a dependency to exactly one version, the inventory row now reports it, and `repo_deps_libyear.version_source` is `locked` (see [the schema reference](../schema.md)). At each repository's next analysis the dependency list, the SBOM's component versions and the libyear figures change to the installed version, with no change in the repository; libyear usually goes down, because it had been measured from an older version than the one in use. Vulnerability findings do not change: the scan already checked every locked version, and this release changes no scan target. A fleet already running 0.29.176 needs only the stop, the migrate and the start.

**0.29.176 keeps a lockfile's packages when the lockfile stops parsing; the migrate adds one column.** Each analysis replaces all of a repository's lockfile rows. When one lockfile could not be parsed, its packages disappeared: their findings closed as if fixed and came back when the file was repaired. A lockfile that exists and fails now keeps its previous rows until it parses again or is deleted, and `repo_dependency_coverage.lockfiles_failed` lists it with the number of rows kept. When the clone's root cannot be read, the stored lockfile rows are left alone. A fleet already running 0.29.175 needs only the stop, the migrate and the start.

**0.29.175 stops scanning three kinds of lockfile entry as versions they are not; no schema change.** An npm alias (a package installed under an invented name, `npm:real-name@1.2.3`) is recorded under its real name and version, so the real package is checked; before, it never was. A dependency installed from git or a URL is no longer scanned as the registry package of the same name. A requirement string (`>= 2.3.0`) in a version field is not used as a version. At each repository's next analysis the findings at those malformed identifiers close and findings for the real packages behind npm aliases appear. A fleet already running 0.29.174 needs only the stop, the migrate and the start.

**0.29.174 stops calling a repository clean when none of its dependencies could be checked; no schema change.** A repository whose only dependencies have names Aveloxis refuses (not a name its registry could hold) has nothing to send to OSV. It used to be marked scanned with no findings, as if it declared no dependencies. It is no longer marked at its next scan, and its coverage record says `unsendable`; the scan date it already has is kept. Two reader fixes come with it: a template placeholder in a manifest (`{{ ... }}`, `{% ... %}`, as in a cookiecutter project) is not read as a dependency, and a project file's path in a .NET `PackageReference` is recorded as a dependency no registry holds instead of being looked up on NuGet. A fleet already running 0.29.173 needs only the stop, the migrate and the start.

**0.29.173 fills in the package key for older rows, in the background; the migrate adds one table.** Rows written before 0.29.172 in repositories that are not analysed again have no package key. After this start, `aveloxis serve` gives them one: it walks the dependency inventory and then the lockfile packages once, 1,000 rows a second, without claiming a collection job. Its place is kept in `aveloxis_ops.program_markers`, so a restart resumes and a finished fill never starts over. The serve log says `package-key fill` at start and `package-key fill complete` once per table, with the rows keyed and the rows that cannot be keyed. One optional setting, `collection.package_key_fill_rows` (default 1000, `0` off; see [Configuration](configuration.md)). A fleet already running 0.29.172 needs only the stop, the migrate and the start.

**0.29.172 stores a package key on the dependency inventory; the migrate adds two columns and builds two indexes.** `repo_deps_libyear` and `repo_lockfile_packages` gain `package_key`, the package's ecosystem and name folded to one spelling (see [the schema reference](../schema.md)), written on every insert, with an index on each. The indexes are built `CONCURRENTLY`: collection is not blocked, and the migrate takes as long as the two builds take on your database. Do not interrupt it; if it is interrupted, run it again. Rows written before this release have no key until their repository is analysed again. Nothing reads the key yet. A fleet already running 0.29.171 needs only the stop, the migrate and the start.

**0.29.171 stops an older OSV answer from overriding a newer one; the migrate adds two columns.** The scheduler and a `heal-vulnerabilities` run each cache OSV's answers for a day, so one could apply an answer asked before the other's decision, closing a finding a newer answer had opened or reopening one it had closed. Each finding now records when the answer that last decided it was asked and when the deciding scan read the repository's dependencies (`decided_asked_at`, `decided_targets_at`); a write or a close acts only if its own times are not older, and an overtaken cached answer is asked again, live, in the same scan. Findings written before this release are acted on as before. A fleet already running 0.29.170 needs only the stop, the migrate and the start.

**0.29.170 keeps a GitHub Actions finding open when its advisory could not be read; no schema change.** Aveloxis matches a GitHub Actions advisory against the pinned ref itself, which needs the advisory's detail from OSV. When the detail could not be fetched, an existing finding closed as if fixed and reopened at a later scan. It now stays open, and the scan is recorded as partial. An action pinned to a commit SHA is unaffected. A fleet already running 0.29.169 needs only the stop, the migrate and the start.

**0.29.169 reads OSV's long answers to their end; expect new findings. The migrate adds one column.** OSV cuts an answer at about 1,000 advisories and returns a token for the rest, which Aveloxis never asked for: advisories past the cut were not recorded, and ones recorded earlier looked fixed. The scan now follows the tokens. New findings appear on each repository's next scan, mostly on packages queried with no version (GitHub Actions, a repository's own published package, a dependency declared with no version), and findings that had closed for this reason reopen. One optional setting, `collection.osv_pages_per_query` (default 10; see [Configuration](configuration.md)): a longer answer is recorded as incomplete, closes nothing for its package, and is named in a WARN line on every scan; raise the setting if you see it. A fleet already running 0.29.168 needs only the stop, the migrate and the start.

**0.29.168 stops one refused query from failing a repository's vulnerability scan; the migrate adds two columns.** OSV refuses a query it cannot parse, and one such query used to fail the whole scan every time. It is now taken out and the rest is sent again. The dependency OSV would not answer for is not scanned: its findings stay as they are, nothing is closed for that package, and the scan is recorded as partial (`repo_dependency_coverage.scan_targets_rejected`, `scan_closures_held`). A repository whose every query is refused is not marked scanned. Repositories whose scans had been failing this way start to scan, so their findings on other dependencies appear or refresh. One optional setting, `collection.osv_rejected_queries_per_batch` (default 10; see [Configuration](configuration.md)); you do not need to set it. A fleet already running 0.29.167 needs only the stop, the migrate and the start.

**0.29.167 changes the package figures; the migrate rebuilds the two supply-chain views.** Run the migrate before the start, as always: this release's API reads a column the old view does not have. A finding that closed with a reason (0.29.165) is not a fix, and the package views and the API's package answers now leave such findings out of every figure (repositories ever exposed, the share still open, the totals, severity, the advisories and the lead advisory) and count them in one new field, `closed_with_reason`. A package or advisory whose only findings are such closures is no longer listed. Nothing moves on the day of the deploy, because no finding has a reason until a scan by 0.29.165 or later closes one. The repository page's own resolved count still includes these closures until a later release. A fleet already running 0.29.166 needs only the stop, the migrate and the start.

**0.29.166 changes what the vulnerability digest mails; the migrate adds one column.** `repo_deps_vulnerabilities.entered_exposure_at` records when a finding became dependency exposure in its repository, and the digest's window reads it (first detection where it is empty, which is every finding written before this release; nothing is backfilled). Three things change in the mail. A finding that was closed and is reported again is mailed again, once; before, it never was. A finding on a dependency with no declared version is mailed once when a version becomes known and the advisory affects it. A version bump to a version the same advisory still affects is not mailed as new. A finding whose kind changes from transitive to direct on the same row is not mailed by the default digest, as before. A fleet already running 0.29.165 needs only the stop, the migrate and the start.

**0.29.165 records why a finding closed when it was not fixed; the migrate adds one column.** `repo_deps_vulnerabilities.closed_reason` is set when a finding closes although its dependency is still there: its package's version became known (`superseded`, `version_determined`), was lost (`version_lost`) or changed to one the advisory still affects (`version_changed`), or its purl can no longer be sent (`unsendable`). See [Lifecycle](../architecture/vulnerability-and-sbom.md). A closed finding with no reason is one whose dependency is gone or was moved past the advisory. Which findings close does not change. Also, a finding that replaces another for the same advisory and package keeps the older first-detected date, so a version bump to a still-affected version is not a newly detected problem. The API and the GUIs do not show the reason yet, and existing counts of resolved findings still include these closures; both change in a later release. Findings closed before this release have no reason. A fleet already running 0.29.164 needs only the stop, the migrate and the start.

**0.29.164 adds one table and checks dependency names; the migrate creates the table.**

- **`repo_inventory_notes`** records each declared dependency that was given no inventory row, and why: it comes from a local path or git (`non_registry`), its name is not a package name (`name_rejected`), or no purl can be built for it (`no_namespace`). See [the schema reference](../schema.md). It is rewritten with the inventory at each analysis and starts empty.
- **A declared name is checked against its ecosystem's naming rules before the registry is asked about it.** A template placeholder or a line of prose that a manifest reader took for a name gets no row and no registry request. The rules accept every real package name found on a fleet of 185,000 repositories; the few names they refuse were not package names.
- **A workflow that labels an action with a YAML anchor** (`uses: &checkout actions/checkout@v4`) was recorded as an action called `&checkout actions/checkout`. It is now recorded as `actions/checkout`, and so is checked for advisories for the first time.
- **Composer platform requirements** (`php`, `ext-*`, `lib-*`, `composer-runtime-api`, `composer-plugin-api`) are no longer looked up as packages.

A fleet already running 0.29.163 needs only the stop, the migrate and the start.

**0.29.163 fixes three readers; nothing to run.**

- **`setup.py` on one line.** A `setup()` call that puts `install_requires` and `extras_require` (or `tests_require`) on one line stored the extras, and the *name* of each extras group (`dev`, `docs`), as runtime dependencies. Several of those names are real, unrelated PyPI packages, so a project could show a dependency, and its vulnerabilities, that it never declared. Each keyword's own list is now read and nothing after it.
- **`packages.config` on one line.** An element had to start its line, so a file written on one line declared nothing. Elements are now found wherever they are.
- **Packagist names with capitals.** A Composer dependency declared as `Monolog/Monolog` read as not found on every analysis. The lookup now folds the name, as Packagist does.

As repositories are re-analysed, some PyPI rows disappear (the invented ones, with their findings) and some NuGet and Composer rows appear. A fleet already running 0.29.162 needs only the stop, the migrate (a version stamp) and the start.

**0.29.162 keeps a dependency in the inventory when its registry lookup fails; the migrate adds one column.** Until now such a dependency got no row, so the vulnerability scan never checked it and the SBOM never listed it. It now keeps its row, with what the manifest declares, no libyear, and the reason in `repo_deps_libyear.libyear_status` (see [the schema reference](../schema.md)). As repositories are re-analysed, expect:

- more rows in `repo_deps_libyear`, and more components in SBOM exports;
- more scan targets, and so some new vulnerability findings on dependencies that were never checked before;
- no new "Unknown" entries in the licence breakdown: a row the registry did not answer for, with no licence, is left out of it;
- `data_source` reading `manifest` instead of `package registry` on rows the registry did not answer for, and on GitHub Actions rows.

There is no backfill. A fleet already running 0.29.161 needs only the stop, the migrate and the start.

**0.29.161 records every vulnerability scan's outcome, and stops closing findings when nothing is known; the migrate adds seven columns.** Two things:

- **Each scan attempt is recorded** in `repo_dependency_coverage`: when it ran, and whether it sent targets (`sent`), had nothing to check (`nothing_to_send`), could send nothing (`unsendable`), knew nothing about the repository (`inventory_incomplete`) or failed (0.29.208 adds `unanswered`: targets were sent and none got a complete answer). `repos.vuln_scan_last_run` is unchanged and still means the last *completed* scan.
- **A scan that knows nothing about a repository's dependencies closes nothing.** "Nothing known" means no stored dependency rows, no lockfile rows and no completed analysis. Before, such a scan closed every current finding and marked the repository scanned and clean. Now its findings stay open and it is not marked (an existing mark is kept). You may see this for a repository whose clone has been unavailable, or when `heal-vulnerabilities` runs before a repository's next analysis. A repository that has been analysed and declares no dependencies is closed and marked as before.

A fleet already running 0.29.160 needs only the stop, the migrate and the start.

**0.29.160 adds one column; the migrate adds it.** `repo_deps_libyear` and its history table gain `manifest_path`, the manifest that declared each dependency. With it, a manifest that cannot be read or parsed keeps its dependencies: its previous rows are carried into the new inventory for as long as the file exists and fails, and `repo_dependency_coverage.manifests_failed` says how many. Before, the inventory lost them and the next vulnerability scan closed their findings as if fixed. Two limits: rows written before this release name no manifest, so a manifest that first fails in a repository's first analysis after the upgrade still loses its rows once; and a file that never parsed has nothing to carry. The column fills in as each repository is next analysed. A fleet already running 0.29.159 needs only the stop, the migrate and the start.

**0.29.159 adds one table; the migrate creates it.** `aveloxis_data.repo_dependency_coverage` has one row per repository saying how completely its dependencies were read: manifests found and parsed, the ones that could not be read or parsed, dependencies declared, how many got no inventory row and why, and, when an analysis did not replace the inventory, when and why. See [the schema reference](../schema.md). The table starts empty; each repository's row is written at its next analysis, and a repository with no row is read as before. Nothing in the API or the GUIs reads it yet. A manifest that cannot be read is now recorded and logged (WARN: "failed to read manifest"); most kinds used to return nothing for it, silently. A fleet already running 0.29.158 needs only the stop, the migrate and the start.

**0.29.158 does the same for the dependency-name list; nothing to run.** `repo_dependencies` (the per-language list of declared dependency names) is walked first and replaced in one transaction. Before, the table was cleared and then the clone walked, so a clone whose root could not be read emptied it. A clone that cannot be read now fails the step and keeps the previous names (ERROR: "dependency manifest walk failed at the clone's root — the previous dependency names are kept"). The ERROR "failed to clear old dependencies" and the WARN "failed to insert dependency" no longer exist. For a clone that can be read, the rows and counts are unchanged.

**0.29.157 writes a repository's dependency inventory in one transaction; nothing to run.** The inventory (`repo_deps_libyear`) is replaced whole after every registry lookup has been made, so it is never partial. Before, a vulnerability scan that read it while an analysis was half-way through closed findings that then re-opened. What you may notice:

- An analysis interrupted during its lookups writes nothing and keeps the previous inventory. It keeps none of its progress; the next analysis starts again.
- A clone whose root cannot be read fails the libyear phase (ERROR: "libyear manifest walk failed at the clone's root — the previous dependency inventory is kept"). It used to be a WARN, and the repository was treated as having no dependencies.
- The ERROR "failed to rotate libyear to history" and the WARN "failed to insert libyear" no longer exist. A failed write is one ERROR: "failed to replace the dependency inventory — the previous inventory is kept".
- A dependency whose name holds a byte PostgreSQL cannot store gets no row, counted in one WARN per repository.

Each repository's inventory is written the new way at its next analysis; there is no backfill. A fleet already running 0.29.156 needs only the stop, the migrate (a version stamp) and the start.

**0.29.156 changes nothing to run.** Groundwork for recording why a dependency has no libyear. Nothing stored changes. At `log_level: debug` the line "libyear resolution failed" now carries a `reason`. A dependency the registry cannot be asked about at all (a Maven name with no group, a Go module path the proxy cannot encode, a SwiftPM package hosted somewhere other than GitHub) is remembered for a day instead of being refused again on every analysis; no request was ever sent for these. A fleet already running 0.29.155 needs only the stop, the migrate (a version stamp) and the start.

**0.29.155 changes nothing to run.** The part of the vulnerability scan that writes findings, closes the ones no longer reported and marks a repository scanned moved into a package of its own, unchanged. A fleet already running 0.29.154 needs only the stop, the migrate (a version stamp) and the start.

**0.29.154 changes nothing to run.** The part of the vulnerability scan that decides what to ask about moved into packages of its own, unchanged. One log line moves: "excluded self-dependencies from vulnerability scan" is written after all of a repository's rows are read, so a scan that fails while reading no longer writes it. A fleet already running 0.29.153 needs only the stop, the migrate (a version stamp) and the start.

**0.29.153 changes nothing to run.** The two dependency walks now read one shared list of manifest kinds instead of each keeping its own; what is collected is the same, checked file by file against both old lists. A fleet already running 0.29.152 needs only the stop, the migrate (a version stamp) and the start.

**0.29.152 changes nothing to run.** The readers for each manifest format moved into a package of their own, unchanged; what is collected is the same. A fleet already running 0.29.151 needs only the stop, the migrate (a version stamp) and the start.

**0.29.151 changes nothing to run.** The code that adds vulnerability findings to an SBOM export moved beside the SBOM generators, so the schema checks and both official validators now test an export with findings in it. Exports are unchanged. A fleet already running 0.29.150 needs only the stop, the migrate (a version stamp) and the start.

**0.29.150 changes nothing to run.** A third internal reorganisation: the rule that decides what kind of finding a stored vulnerability is has one owner, which the API's counts and both SBOM exports read. Counts and exports are unchanged. A fleet already running 0.29.149 needs only the stop, the migrate (a version stamp) and the start.

**0.29.149 changes nothing to run.** A second internal reorganisation: the code that builds a package's purl and its matching key now lives in one package, as does the text sanitizer. Every purl and key is byte-identical to before, checked over a sample of 2,342 real dependency names, so no finding changes identity and nothing is re-scanned. A fleet already running 0.29.148 needs only the stop, the migrate (a version stamp) and the start.

**0.29.148 changes nothing to run.** An internal reorganisation with no change in what is collected, stored or shown: the data types that the dependency and vulnerability code share moved into one package, and the per-host circuit breaker the mailing-list worker uses moved into a package of its own, keeping its threshold of 10 consecutive failures and its pause of one hour. A fleet already running 0.29.147 needs only the stop, the migrate (a version stamp) and the start.

**0.29.147 makes the dependency history copy by column name; nothing to configure.** At each analysis Aveloxis moves a repository's dependency rows from `repo_deps_libyear` into `repo_deps_libyear_history` before writing the new ones. That copy matched the two tables' columns by position, so it failed whenever they differed, and a failed copy stops that repository's dependency refresh for the cycle (`failed to rotate libyear to history`, at ERROR). The history table was created as a copy of the current table's shape and follows no later change: `license` and `purl` were added to the current table by an earlier migrate and never to the history table, so a deployment whose history table is older than those two columns lacks them. This migrate adds to the history table every column the copy names, when it is missing (`ADD COLUMN IF NOT EXISTS`, a constant default, no table rewrite; on a deployment that already has them it changes nothing), and the copy now names its columns. Nothing that is collected or shown changes. A fleet already running 0.29.146 needs only the stop, the migrate and the start.

**0.29.146 sidelines a dead API key and names keys in the log; nothing to configure, no schema change.** A key whose token is revoked or expired used to be rested and retried for as long as `aveloxis serve` ran: three 401s, a rest of up to 30 minutes, and again. Now a key is sidelined until the process restarts (`API key sidelined until restart`, at ERROR) when it has come back from 5 rests still answering 401, with no successful request of its own between them, and during each of those rests most of the pool's other keys worked cleanly: a successful request and no 401. For a key that was never quarantined before, those rests add up to 31 minutes, which is the soonest it can happen: a rest during which fewer than most of the other keys made a clean successful request (because they were resting on spent rate-limit budgets, or idle) does not count and does not undo the ones that did, so on a pool short of budget a dead key goes later, and while a pool has more dead keys than working ones none is sidelined. Other keys working cleanly is what separates a dead token from a forge that is rejecting valid tokens: in such an incident the other keys are refused too, so the rest does not count, nothing is sidelined however long it lasts, and a pool's only or last working key is never sidelined. One case looks the same as a dead token and is treated as one: a forge that refuses some valid tokens for more than half an hour while most of the pool works; a restart brings those keys back. A 401 that arrives while its key is already resting, the answer to a request that was in flight, no longer counts toward another quarantine. Every log line about a key now carries `key=` beside `token_hash=`, naming the table, `oauth_id` and name of its row, or its position in the config file's `api_keys` list: that is the row or entry to remove. The five-minute `key pool summary` line (the GitHub pool's) carries `keys_sidelined` and names them; a GitLab pool with a sidelined key logs `GitLab key pool: sidelined keys` at the same interval. A sidelined key is tried again after a restart, so remove a dead one ([troubleshooting](../guide/troubleshooting.md#http-401-bad-credentials) has the steps, and a query that finds the row from a `token_hash` logged by an older release).

The same release stops a URL that is not a repository's from being stored as one. Two paths did it. An add request saved by an older release could hold such a URL, and at its approval it was stored as a git-only repository with no owner and no name: an organization's page (`https://github.com/org/`) stored that way fails at the clone on every collection. Such an item is now marked failed, and the add form says an organization page is one: the group page shows its own notice for it, and the API names it in `invalid` or, when no line of the paste was usable, in the 400's message. And when a repository's page redirected to a URL that is not a repository's, the new URL was stored: its owner's page, which blanked the row's owner and name, or the forge's sign-in page (`https://gitlab.com/users/sign_in`, where gitlab.com sends a request for a project that went private), which was stored as if it were a repository named `sign_in`. Now the redirect is not followed (and a row an older release stored under such a URL is no longer taken for the new home of every repository that redirects there), the row keeps its URL, and the log says `redirect target is not a repository URL` at ERROR. A 200 from such a page is also no longer a sign of life: a repository marked gone stays gone when its probe ends there (in the collection's first step, the automatic gone recheck, which logs `redirected to a page that is not a repository's`, and `aveloxis mark-gone-repos`), and `mark-gone-repos` no longer lifts an archived row on it. The page is judged whatever its length: gitlab.com's sign-in redirect carries the address to return to, and a long one is still the sign-in page. A gone repository that someone adds again while its page redirects there therefore stays both gone and queued, with that ERROR at each collection; `aveloxis data-verify` counts those under `gone and queued`.

`aveloxis data-verify` reports the rows already stored, under two WARNs. `repositories at a forge account page` names GitHub and GitLab rows whose URL is under the forge's own pages (`https://gitlab.com/users/sign_in`): unless the first path segment is a real namespace of yours (GitLab allows `auth`, `sessions`, `signin` and `sign_in` as group names), the row was a repository whose redirect was stored, its original URL is lost, and each repository that redirected there later was taken for its duplicate: one that had never been collected was deleted and its group links moved onto this row, and one with collected data lost its queue row (`aveloxis reconcile-repos` finds those and queues them again). Deleting this row therefore also removes the group links that were moved onto it; find what it was from its collected data (`SELECT DISTINCT repo_id, cmt_author_email FROM aveloxis_data.commits WHERE repo_id = …` or its issues' URLs) before deciding. Two limits remain. The sign-in rule knows a forge by its host name (`github.com`, or a host with `gitlab` in it): on a GitLab instance configured under another host name the redirect is still stored, and this check is how to find it. And a GitLab project that went private answers with that redirect and a 200, so it is still collected against its old URL, failing, with the ERROR above at each collection, where a GitHub repository that went private is marked gone.

`repositories without owner or name` names rows stored without an owner or a name. Look at each one before acting:

```sql
SELECT r.repo_id, r.repo_git, r.platform_id,
       (SELECT COUNT(*) FROM aveloxis_data.commits c WHERE c.repo_id = r.repo_id) AS commit_rows,
       (SELECT COUNT(*) FROM aveloxis_data.issues i WHERE i.repo_id = r.repo_id) AS issues
FROM aveloxis_data.repos r
WHERE COALESCE(r.repo_owner, '') = '' OR COALESCE(r.repo_name, '') = '';
```

A row with collected data was a repository once, and a redirect changed its URL: keep it, and decide what its URL should be. A row with no data whose `repo_git` is an organization's page was never a repository. No command removes one; these statements do, in one transaction, with the id from the query (153226 stands for it here), and then add the organization if that was meant:

```sql
BEGIN;
DELETE FROM aveloxis_ops.collection_status WHERE repo_id = 153226;
DELETE FROM aveloxis_ops.staging WHERE repo_id = 153226;
DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = 153226;
DELETE FROM aveloxis_ops.user_repo_stars WHERE repo_id = 153226;
DELETE FROM aveloxis_ops.user_repos WHERE repo_id = 153226;
DELETE FROM aveloxis_data.repos WHERE repo_id = 153226;
COMMIT;
```

The foreign keys are checked at the `COMMIT`. If it fails, something else still refers to the row (the error names the table): nothing was deleted, so look at what that table holds for the repository before going further. A fleet already running 0.29.145 needs only the stop, the migrate (a version stamp) and the start.

**0.29.145 clears star counts stored as watcher counts, once; nothing to configure, no schema change.** Before 0.29.143 the GitHub REST fallback stored a repository's star count in `repo_info.watcher_count`; 0.29.143 fixed the fallback and left the rows it had already written. This migrate sets `watcher_count` to NULL on every `repo_info` and `repo_info_history` snapshot with `data_source = 'GitHub REST'` and a `tool_version` before 0.29.143, and logs the two counts (`cleared the star counts the GitHub REST fallback stored as watcher_count before 0.29.143`). NULL means the watcher count of that snapshot is unknown: the count of that day cannot be recovered, and no value is put in its place. Snapshots the fallback wrote on 0.29.143 or later hold the watcher count and are not touched, and neither is any other column. The step runs once per database and reads `repo_info` and its history in full (there is no index on `data_source`). To see what it cleared afterwards: `SELECT repo_id, data_collection_date FROM aveloxis_data.repo_info_history WHERE data_source = 'GitHub REST' AND watcher_count IS NULL`. The `/stars`, `/forks` and `/watchers` series leave out a snapshot whose count is NULL (they drew it as 0), so a cleared snapshot is a missing point in the watchers chart; a current snapshot that was cleared reads as 0 watchers on `/watchers-count` until the repository's next collection writes a new one. The Augur-compatible view `aveloxis_augur_data.repo_info` passes the NULL through as `watchers_count`, so a consumer of it (8Knot's repository overview) shows no watcher count for a repository whose current snapshot was cleared, until that collection. Two cases the step cannot see, because nothing on the row tells them apart: a fallback answer that was staged before 0.29.143 and written by a later release keeps its star count (a stop that fell between a job's fetch and its write, across that upgrade), and a fleet whose 0.29.143 migrate logged `tool_version default sweep: alter failed` for `repo_info` has later, correct fallback counts cleared with the wrong ones.

The same release makes the fetch into an existing bare clone wait for git's automatic maintenance. A fetch ends by starting `git maintenance run --auto`, which git detaches by default, so the fetch returned while a repack was still replacing pack files; the analysis phase copies the clone seconds later, and the copy failed when a pack disappeared under it. The log showed `analysis failed` with `local clone failed` and either `failed to copy file` or `trying to write ref … with nonexistent object`, and that collection kept the repository's previous dependency, libyear and scc rows. Aveloxis now runs the fetch with `gc.autoDetach=false` and `maintenance.autoDetach=false`. Nothing is skipped: the bare clones are repacked as often as before, and a fetch that starts a repack takes longer by the time of the repack, which used to run unseen after it. A stop ends the repack together with the fetch: git is asked to stop (SIGTERM), so it removes its lock and temporary files, and whatever has not stopped after 10 seconds is killed. A repack that fails does not fail the fetch; it is logged as `fetch succeeded but git reported errors`. Git skips a clone's automatic maintenance, silently, for as long as `objects/maintenance.lock` exists in it, and a maintenance that was killed without the chance to clean up (the host went down, the kernel killed it) leaves that file. Aveloxis logs `git maintenance lock present before the fetch` with the path when it finds one; if no git maintenance is running on that clone, remove the file (see [troubleshooting](../guide/troubleshooting.md#git-maintenance-lock-present-before-the-fetch)). A fleet already running 0.29.144 needs the stop, the migrate and the start.

**0.29.144 pins scc and records its version; nothing to configure, no schema change.** `aveloxis install-tools`, `aveloxis upgrade-tools` and the monthly tool update now install one pinned scc, `go install github.com/boyter/scc/v4@v4.1.1-0.20261108043418-62ac0b03d79a` (scc's master at commit 62ac0b03, which reports `scc version 4.2.0 (beta)`), the version Aveloxis validates. Before, they installed `scc/v3@latest`, which can never be newer than 3.7.0, so the monthly update would have replaced a newer scc in the Go bin directory with 3.7.0. Before the start, while the processes are stopped, run `aveloxis upgrade-tools` (install-tools leaves an installed scc alone), then check that `scc --version` prints `4.2.0 (beta)`. The upgrade now fails, naming the paths, when another `scc` comes first on `PATH` (a Homebrew copy, for example, which serve would keep running) or when the installed `scc` does not report `4.2.0 (beta)`. An scc scan that an upgrade overlaps records its rows as `scc` (version unknown). scc 4.x counts lines differently from 3.x (it fixed quote handling that made 3.x count comments and blank lines as code), so as each repository is re-analyzed its `repo_labor` code lines fall and its comment lines, blank lines and complexity rise, most in Python and JavaScript projects; estimates from code lines, such as the COCOMO labor investment, fall with them. Every `repo_labor` row now names the scc that counted it in `data_source` (`scc 4.2.0 (beta)`; rows written earlier say `scc`), so a history can be split where the counting changed ([Analysis](../architecture/analysis.md)). `aveloxis data-verify` no longer says `aveloxis migrate` rebuilds every INVALID index: the migrate rebuilds only the indexes it builds itself, and an index built by hand stays INVALID through any number of migrates. The check now says to confirm in `pg_stat_progress_create_index` that no build of the index is running and then to drop it with `DROP INDEX CONCURRENTLY`; a concurrent build that is still running is reported as `index builds in progress`, a WARN. The binary is built with Go 1.26.11 (`go.mod`'s toolchain), which fixes GO-2026-6859, a crash of the HTTP/1 server that serve, web and api run; a host whose own Go is 1.27.0 to 1.27.3 builds with that instead (`GOTOOLCHAIN=auto` takes the newer), so update it to 1.27.4 or later before the build (`go version`). A fleet already running 0.29.143 needs the stop, the migrate, `aveloxis upgrade-tools` while the processes are stopped, and the start.

**0.29.143 changes nothing to run.** When the GitHub GraphQL repository-info query fails and collection falls back to REST, `repo_info.watcher_count` now holds the number of watchers (`subscribers_count`); before, it held the star count, because REST's `watchers_count` is a legacy alias of `stargazers_count` ([#245](https://github.com/aveloxis/aveloxis/issues/245)). Rows already written by the fallback, and their `repo_info_history` entries, keep the star count; the next collection of the repository writes the watcher count. The fallback marks its rows `data_source = 'GitHub REST'`, so the affected snapshots can be found (`SELECT repo_id, data_collection_date FROM aveloxis_data.repo_info_history WHERE data_source = 'GitHub REST'`); the past watcher counts themselves cannot be recovered (0.29.145 sets them to NULL). A fleet already running 0.29.142 needs only the stop, the migrate (a version stamp) and the start.

**0.29.142 changes nothing to configure; the migrate may analyze three tables.** PostgreSQL gathers statistics on an index's expression only when the table is analyzed, never when the index is built, and until then the planner prices every lookup at 0.5% of the table and keeps its full scan. So the three `lower(email)` indexes of 0.29.141 serve no query until autovacuum happens to analyze their tables (after about a tenth of the rows change). The migrate now analyzes any table whose expression index has no statistics yet, logging `analyzed a table for its expression index` for each: on a fleet that ran 0.29.141, `contributors`, `contributors_aliases` and `contributor_identities` unless autovacuum analyzed them since. `ANALYZE` reads a fixed-size sample (seconds) and blocks neither reads nor writes; an empty table never gets statistics and is analyzed at every migrate, at no cost. `aveloxis data-verify` gains five checks worth running once after the start: one open gone episode per gone-stamped repository and none on a reachable one, gone-stamped repositories still queued, INVALID indexes, earlier-era daily buckets below their fold from the commits table, and the three `lower(email)` indexes. `aveloxis data-test` gains a snapshot mode that compares two releases' migrations on one prepared database ([data-test](../guide/data-test.md)); nothing runs it at a deploy. A fleet already running 0.29.141 needs the stop, the migrate and the start.

**0.29.141 adds three indexes; nothing to configure.** The migrate builds `idx_contributors_email_lower`, `idx_contributors_aliases_email_lower` and `idx_contributor_identities_email_lower` (each on `lower()` of the table's e-mail column) with `CREATE INDEX CONCURRENTLY`. Writers are not blocked, but each build reads its whole table, and `contributors` is the largest, so on a large fleet this migrate runs longer than a version stamp. A concurrent build also waits for every older open transaction in the database, which the ladder's stop all avoids. They serve case-insensitive e-mail lookups such as aveloxis-cve's author resolution, which read all three tables in full on every call. A build interrupted by a stop leaves an INVALID index; the next migrate drops and rebuilds it.

**0.29.140 adds one table, one nullable column and two one-shot steps; nothing to configure.** `aveloxis_data.repo_gone_history` (schema.sql creates it on the migrate) keeps every stretch during which a repository did not resolve on its forge — `repos.repo_gone_at` was the current state only and was cleared when the repository came back — and a ledgered step opens an episode for each repository already stamped gone (status unknown, source `backfill-0.29.140`). The repository page lists the episodes (`gone_history` of `/stats`), the current one marked, and keeps them after the repository is back. Three behaviours change with it. A gone-stamped repository is resurrected (stamp cleared, re-queued) by a definitive sign of life, not only by the 28-day recheck: an org scan that lists it publicly under the forge ID the row already stores (a private or GitLab-internal listing is no sign of life — the probe is unauthenticated; and once per gone stretch, so a listed-but-unreachable repository cannot flap), or the operator adopting its recorded forge-ID change (the adoption's own transaction, and only when the re-created repository is KNOWN to have been listed publicly — `repo_forge_id_changes.observed_private`, a new nullable column the migrate adds, carries the scan's answer, and a change recorded before this release stays unknown (the admin page marks it "visibility not recorded"; adopting it keeps it unknown) until a scan lists it again; the CLI asks the forge and records its answer; the admin page's adoption reads the record inside its own transaction, on the locked row, so a scan's later observation is never overwritten by an older one; an api or web process started before the migrate serves the forge-ID notice with the visibility unknown instead of failing the page); a listing under another ID stays a pending change. The gone marker (stamp, gone episode, dequeue) is one transaction with one writer — prelim's sideline, `mark-gone-repos` and `reconcile-repos` — so a resurrection can no longer land between the stamp and the dequeue, nor between a candidate read and a stamp alone; and the dataless rename heal carries a duplicate's gone episodes to the repository it heals onto instead of cascading them away. The migrate step that mirrors the forge's archived flag onto `repos.repo_archived` (v0.27.50, every migrate) now leaves gone-stamped rows alone — it un-archived every gone repository whose last metadata snapshot was not archived, which is where `serve`'s start gauge `non-archived repos with no collection_queue row` came from after each deploy (426 of 469 on one production fleet, 2026-11-05); `reconcile-repos`' dead arm stamps gone the way prelim does (it set the archived flag alone, so those rows never joined the recheck), and its lost-queue-row arm clears a stale stamp with the enqueue. And a repository re-created upstream under the same URL, once its forge-ID change is adopted, keeps its earlier history in the charts: the daily commit table's trim stops at the new repository's creation day (its first observation when the forge gave no date) — that day itself keeping the earlier repository's commits authored before the re-creation — the adoption restores the earlier era's daily buckets a walk had already trimmed from the commits table (which keeps every commit), the migrate does the same once for every repository adopted before this release (stamping each one's cache state, so a chart answer cached before the migrate is recomputed), the page says two histories share the name, and the charts mark the boundary ("new upstream"). The `contributor_retention` series reads the daily commit table for a single repository whose picture is complete (the last series on the per-file commit rows; its commits arm alone ran past the API's bound on the largest repositories), so a contributor the resolver never stamped on her commits now counts through her alias there as in the other series; a set of repositories (the compare page) keeps the per-file path, which counts a commit shared by a fork and its upstream once. The api and web processes and the one-shot commands do not migrate: until the migrate has run, the forge-ID adoption (the admin page answers 503, the API `503`), `aveloxis adopt-forge-id`, `collect` and the writing runs of `mark-gone-repos`, `reconcile-repos`, `dedup-repos` and `backfill-repo-metadata` refuse with a message naming the deploy steps and write nothing (the last four's `--dry-run` still previews); the gate is the schema stamp, so from 0.29.140 on it holds for every release. Once after the start, run `aveloxis reconcile-repos`, then `aveloxis mark-gone-repos`. The queueless repositories `reconcile-repos` archived without a gone stamp before this release split at the migrate: those whose latest metadata snapshot is not archived lose the flag (the v0.27.50 step) and are `reconcile-repos`' to probe — a 404 stamps them gone, a 2xx re-queues them; the rest keep it and are `mark-gone-repos`' — a 404 stamps them, a 2xx restores the flag from the forge and re-queues them, and one renamed onto a repository already tracked is a duplicate and is left as it is. Database side, for the `contributors/top` answers that ran past `http_timeout_seconds` on the largest repositories: their covering indexes on `messages` and `issues` fell back to the heap because a third of those tables' pages were not all-visible (autovacuum's default scale factor of 0.2 lets 30 M dead rows accumulate on a 148 M-row table) — `ALTER TABLE aveloxis_data.messages SET (autovacuum_vacuum_scale_factor = 0.01, autovacuum_vacuum_insert_scale_factor = 0.01)`, the same on `aveloxis_data.issues`, then one `VACUUM (VERBOSE) aveloxis_data.messages`; the factor is 1 % of the table, a bound derived from the visibility map, not a flat number. A fleet already running 0.29.139 needs the stop, the migrate and the start.

**0.29.139 changes nothing to run.** The api's page cache leader (the computation that finishes after its caller leaves, 0.29.137) runs under the request's own deadline, kept across the detachment from the caller, and never later than `http_timeout_seconds` from the moment it is claimed; before, its window started at the claim, so a computation could run past the request's deadline by the time authorization and the cache's setup had taken. A fleet already running 0.29.138 needs only the stop, the migrate (a version stamp) and the start.

**0.29.138 changes nothing to run.** The api's re-warm reports a replay that ran out of `http_timeout_seconds` by the clock, not by which of two timers of the same length fired first (since 0.29.137 the page cache's leader computes under its own bound, started after the replay's): the test that pins the case named a degraded answer where the bound had cut the request in one run of 400 under the race detector on two processors (how often a fleet's replays hit the tie is unmeasured). The replay was counted as failed either way; only the logged reason changes. A fleet already running 0.29.137 needs only the stop, the migrate (a version stamp) and the start.

**0.29.137 changes nothing to run.** Three changes behind the repository page's charts: the API's page cache finishes and stores an answer whose caller left mid-computation (a front end whose read timeout is shorter than `http_timeout_seconds` cut the warm script's contributors chart, and the cancelled work was discarded every pass) — bounded by `http_timeout_seconds` and ended by `aveloxis stop api` at once, with a WARN `repository page cache: a computation its caller left behind ran into http_timeout_seconds and was not stored` in `api.log` naming the request when the bound ends it; the `contributors`, `committers` and `code_change_commits` series read the daily commit table for a repository whose picture is complete (the same rule as the weekly series and top contributors — `aveloxis heal-commit-daily` fills a repository collected before the table existed; a repository not yet complete keeps the per-file path, slower and never wrong) and count a person once per bucket before the deleted-identity rule. A stored daily-table identity now survives a walk only while the day's commit count is unchanged (a changed count means the evidence changed, so the walk drops it and the readers resolve the author afresh); rows whose count changed under the earlier rule keep the identity it kept until their count next changes — an operator who wants a repository's rows re-decided clears its `commit_daily_complete_at` and runs `aveloxis heal-commit-daily --apply` for it. A fleet already running 0.29.136 needs only the stop, the migrate (a version stamp) and the start.

**0.29.136 changes nothing to run.** `aveloxis deploy-checklist --pending` (and `--since`) and the start gate wrap their notes at the terminal's column width — `COLUMNS` when it is set, otherwise 80 — with a blank line between steps; a step's command line is never split. A fleet already running 0.29.135 needs only the stop, the migrate (a version stamp) and the start.

**0.29.135 changes nothing to run.** Documentation: with `HTTP_PROXY`/`HTTPS_PROXY` set, the outbound-address rule's probe connects through the proxy, which resolves the target itself — the rule checks each hop by name; the proxy's resolution is yours (SECURITY.md names the residual). A fleet already running 0.29.134 needs only the stop, the migrate and the start.

**0.29.134 changes nothing to run.** A host the outbound-address rule trusts by name — a configured forge, a `collection.private_network_hosts` entry — is now resolved and refused when it resolves to a link-local address (the cloud metadata range); its private addresses remain your trust, and it must resolve from the serve host, a configured proxy notwithstanding. 0.29.132 did not resolve trusted names at all, so "never reached" did not hold for one. A fleet already running 0.29.133 needs only the stop, the migrate and the start.

**0.29.133 changes nothing to run.** The go-module closure of a cloned repository sets `GOPRIVATE` and `GONOPROXY` to a pattern no module path matches, where 0.29.132 emptied them — the go command treats an empty variable as "use the value saved with `go env -w`", so a saved private pattern stayed in force and a stranger's go.mod naming it reached that host directly — and reads the effective `GOPROXY` and `GONOSUMDB` through `go env`, so a proxy saved with `go env -w` is honoured (its `direct` entry removed) and the checksum exemption the go command derives from your `GOPRIVATE` is kept as it was. A fleet already running 0.29.132 needs only the stop, the migrate and the start.

**0.29.132 adds the outbound-address rule and one configuration key, not a schema change.** The collector refuses a repository host whose address is loopback, link-local, private (RFC 1918, ULA) or otherwise special-use — at the redirect probe, both git clones and the scorecard run — unless the operator trusts it. The hosts of `github.base_url`, `gitlab.base_url` and `web.gitlab_base_url` are trusted as configured, so a self-hosted GitLab or GitHub Enterprise on a private network needs nothing; any other private host (a standalone git server on the LAN) goes in `collection.private_network_hosts`, a host name or a CIDR range. Before starting 0.29.132, list such hosts: `SELECT DISTINCT lower(split_part(repo_git, '/', 3)) FROM aveloxis_data.repos WHERE repo_gone_at IS NULL` names every tracked host; resolve each from the serve host (`getent ahosts HOST`) and list the private ones, `github.com` included if your resolver maps it to a private egress. After the start, grep the serve log for `repository host is a private address`: such a repository is never marked gone — a GitHub or GitLab repository's job records the refused clone and completes its API collection (it returns at its normal due time), a git-only repository's job fails and retries on its backoff. Link-local addresses are never reached; numeric hosts that are not dotted-decimal addresses are refused as written. Before each clone or fetch the git endpoint's redirect chain is walked under the rule (a forge may redirect it where its web page does not: GitLab answers the spelling without `.git` with a 301), and git follows no redirect of its own. The go-module closure of a cloned repository keeps the serve host's effective `GOPROXY` list with its `direct` entry removed (the public proxy when none is set) and overrides `GOPRIVATE` and `GONOPROXY` with a pattern no module path matches (`GONOSUMDB` is passed as its effective value, `GOSUMDB` untouched; as corrected in 0.29.133 — the 0.29.132 binary itself emptied the two): a module no proxy serves is now the existing `go mod graph` WARN line instead of a fetch from this host. The serve process logs the effective trust at start.

**0.29.131 changes nothing to run.** A conversation link written to a message another repository owns — a comment a second case variant collected after the first, a cross-posted mailing-list email bridged by a second list's repository, a Jira comment of a project registered to a second repository — now moves that owner's cache state in the same statement (the insert side of 0.29.130's merge rule), so its cached contributor-retention series is not left stale until its next collection. A fleet already running 0.29.130 needs only the stop, the migrate and the start.

**0.29.130 changes nothing to run.** A merge of two case variants of one repository (`aveloxis dedup-repos`, `aveloxis reconcile-repos`) now moves the cache state of every repository whose message one of the loser's deleted conversation links named, with the winner's: a comment first collected under a third variant, or under a repository an issue was transferred from, counts in that repository's contributor-retention series once per link, and the merge's delete of the loser's links changed the series without moving the cache. A fleet already running 0.29.129 needs only the stop, the migrate and the start.

**0.29.129 closes a way around the sign-out-everywhere rule, not a schema change.** Ending every session of one's own account needs a sign-in within `web.session_idle_minutes` through every route now: the account page and `POST /api/v1/me/sessions/revoke` as before, and the administrator's Users page button and `POST /api/v1/admin/users/{userID}/sessions/revoke` when the id named is the caller's own (`403 reauthentication_required` at the API; the web GUI asks to sign in again). An administrator ends another account's sessions at any sign-in age, as before. `aveloxis heal-messages` stamps the cache state of the repositories it wrote only, not the whole planned batch. A fleet already running 0.29.128 needs only the stop, the migrate and the start.

**0.29.128 changes nothing to run.** A CI check is widened (a workflow's job-level `env:` may not name the `runner`, `env`, `steps`, `job` or `jobs` contexts anywhere in an expression, not only as its first token, and a container's or a service's `env:` not `steps` or `jobs`, the sets GitHub's context table gives those places; the file is decoded, so no indentation style, comment or alias hides a value); the binaries behave as 0.29.127's. Nothing beyond the ladder.

**0.29.127 widens the message heal's cache stamp, not a schema change.** `aveloxis heal-messages` stamps every repository a healed message's rows name — the message's own and each conversation link's — not only the one parent per bridge table it refetches, so a link to a repository no refetched parent named (duplicate repositories sharing a message after a rename) no longer leaves that repository's cached API answers stale until its next collection. A fleet already running 0.29.126 needs only the stop, the migrate and the start.

**0.29.126 makes a failed drain stamp owed, not a schema change.** A Jira or mailing-list drain whose cache-state stamp fails (a database error after the rows landed) stamps the repository again at the start of the next drain pass, so its committed rows reach the API's cached answers once the database is back; before, a retry that got no further never stamped, and a repository without a queue row kept them invisible for good. The deployment guide's API host recipe now obtains the certificate before the TLS block exists (certbot's nginx plugin tests the configuration first), and `docs/schema.md` documents `aveloxis_ops.page_cache_replay`. A fleet already running 0.29.125 needs only the stop, the migrate and the start.

**0.29.125 fixes what Copilot's review of PR #246, its CI and a full OWASP ASVS 5.0 review found, not a schema change.** On an existing installation, make the processes' directory and logs the owner's alone once — `chmod 700 ~/.aveloxis && chmod 600 ~/.aveloxis/*.log` (new installations are created so; the logs hold sign-ins and administrator actions) — and `chmod 600` the `aveloxis.json` if the start logs `config file is readable by other users`. A remote database configured with `sslmode` weaker than `require` now logs a warning at start. "Sign out everywhere" (the account page and `POST /api/v1/me/sessions/revoke`) needs a sign-in within `web.session_idle_minutes`, like the address change; an administrator demoted in the web console loses the privilege at the API on the next request. The monitor's prioritize action refuses cross-site requests. Go dependency closures now run the host's own Go toolchain only (no download of the toolchain a cloned go.mod names): a module whose `go` line is newer than the host's Go logs 'go toolchain invocation failed … GOTOOLCHAIN=local' and its transitive closure is skipped — keep the host's Go current. A Jira or mailing-list staged row that commits part of its writes and fails again now stamps its repository each time a retry gets further, and a stop between a mail row's issue creation and its message's upsert no longer leaves that issue unstamped. A request whose canonical URI is longer than 2,684 bytes is answered live and never cached (the saved re-warm list's primary key could not hold it). The Nightly workflow, refused by GitHub since 0.29.107 for naming the runner context in a job's env, is valid now and runs on its schedule once this reaches `main`. A fleet already running 0.29.124 needs only the stop, the migrate and the start.

**0.29.124 gives the API's saved re-warm list one owner, not a schema change.** The first `aveloxis api` process to start on a database claims `aveloxis_ops.page_cache_replay` (a Postgres advisory lock on its own database session, so the api needs a direct or session-mode connection, not a transaction pooler; after a database restart the list is claimed again at the next re-warm pass); a second api process on the same database logs `the saved re-warm list is held by another session` and re-warms from memory alone. The list is also saved when the api stops. A Jira or mailing-list drain pass that wrote nothing for a repository (a staged row that keeps failing) no longer moves that repository's cache state. A fleet already running 0.29.123 needs only the stop, the migrate and the start.

**0.29.123 adds a Cache page to the administrator console, not a schema change.** `/admin/cache` in the built-in web GUI (and three read-only administrator routes under `/api/v1/admin/cache` it reads) shows what the API's caches hold and whether each cached answer of a repository is current. A fleet already running 0.29.122 needs only the stop, the migrate and the start.

**0.29.122 adds one table so an API restart keeps its cache warm.** `aveloxis migrate --skip-views` creates `aveloxis_ops.page_cache_replay` (empty; nothing to backfill): the API's re-warm list, the cached answers visitors came back to, saved every re-warm pass and replayed when the API starts. The re-warm also recomputes such an answer when its window moves (once a week), not only after a collection. With `api.response_cache_mb` set and the re-warm on (`api.cache_rewarm_seconds`, 60 by default; the re-warm is off when the cache is), the first start of this release has an empty list, and after that an API restart rebuilds the answers visitors use without a warm-up run. A fleet already running 0.29.121 needs only the stop, the migrate and the start.

**0.29.121 shares the comparison page's repository series with the repository page, not a schema change.** `/compare` takes each repository entity's series from the repository-page cache (the answer of `/api/v1/repos/{repoID}/metric-series` for the same metric and window), so a repository compared and viewed is computed once until it is collected again; organization entities are computed as before. A fleet already running 0.29.120 needs only the stop, the migrate and the start.

**0.29.120 makes the API's cached answers durable until the repository is collected again, not a schema change.** No cached answer expires on a timer any more: `collection.enrich_interval_minutes` paces only the contributor enrichment sweep, and a name it fills in shows after the repository's next collection. Fleet-wide contributor operations — contributor merges (`merge-cntrb-collisions`, `migrate-cntrb-ids`), identity backfills (`backfill-identities`) and the enrichment, search, affiliation and breadth sweeps — show in a repository's cached answers at its next collection. The default window of `/timeseries`, `/contributors/top` and `/contributions/*` starts two years before the Monday (UTC) that starts the current week, so it moves once a week ([Changes for API clients](../guide/api.md#changes-for-api-clients-in-029120)). The runs outside a collection that write a repository's data — the leftover-staging drain, `heal-messages`, `heal-commit-daily`, `dedup-repos` and `reconcile-repos`, the gone-recheck sweep, the mailing-list and Jira drains, `backfill-mailing-list-projection` and `backfill-jira-identities` — now mark the repositories they write, so the cached answers follow them. A fleet already running 0.29.119 needs only the stop, the migrate and the start.

**0.29.119 adds one read-only API route, not a schema change.** `GET /api/v1/repos/{repoID}/metric-series` answers one temporal metric's series for one repository (the body `/compare` answers for that repository alone) from the repository-page cache, so a repository page's metric charts are computed once per collection (or when their window moves) instead of every `collection.enrich_interval_minutes` and at every reset of the comparison's shared series cache ([API guide](../guide/api.md#metric-series-v029119)). A front end that still draws them from `/compare` keeps working. A failed lookup of a compared entity's label is now logged. A fleet already running 0.29.118 needs only the stop, the migrate and the start.

**0.29.118 keeps GitHub repository traffic and collects GitLab's daily clone counts.** GitHub serves a repository's views, clones, popular paths and referrers for 14 days only; the migrate adds five empty tables to `aveloxis_data` (`repo_views`, `repo_traffic_paths`, `repo_traffic_referrers`, `repo_traffic_windows`, `repo_traffic_weeks`) and changes no existing table, and each repository's history starts at its first collection on this release (nothing older is backfilled). The stored history is served at `GET /api/v1/repos/{repoID}/traffic` ([API guide](../guide/api.md#traffic-v029118)). Reading traffic needs push access with a classic token, or the "Administration" repository permission set to read with a fine-grained token; a key without it gets 403 on the daily clones read, and the collection logs one Info line `skipping traffic endpoints` and records no error. Any other traffic error now fails the repository's job as a releases error does (`success=false`, the first error's message in `last_error`, which for a traffic error starts `clone stats:` or `traffic <endpoint>:`); before this release a failed daily clones read was dropped silently. A key that can read traffic makes five more GitHub requests per repository and collection. GitLab repositories get no views, paths, referrers, windows or weeks, but a key with at least the Reporter role (and `read_api` for a personal token) now gets the project's daily HTTP clone and pull counts for the 30 UTC days GitLab serves: `repo_clones` rows with `unique_clones` NULL, a day GitLab omits stored as 0 and data source `GitLab API`. That is one more request per GitLab project and collection; a 403 or 404 logs the same Info line and records no error, and any other error, such as a 5xx, is recorded as `clone stats: ...` and fails the job as above, which is new for GitLab. Nothing older than those 30 days is backfilled. A fleet already running 0.29.117 needs only the stop, the migrate and the start.

**0.29.117 changes nothing to run.** A CI check is corrected; the binaries behave as 0.29.116's. Nothing beyond the ladder.

**0.29.116 changes nothing to run.** The api's home-page cache no longer starts a redundant second background reload right after one finished. Nothing beyond the ladder.

**0.29.115 corrects the reverse-proxy recipe.** With `api.require_auth` true, the GUI host's `/api/` must reach the web process, which attaches the signed-in session's Bearer token. The earlier recipe in [Production Deployment](deployment.md) sent `/api/` straight to the api port, which answers `401` to every browser outside `exempt_cidrs`. If your nginx site has that `location ^~ /api/` block, remove it (the web's `location /` then takes `/api/`), and give scripts that call the API with their own token a host of their own, as the guide's second server block shows (aveloxis-gui's host forwards `/api/` to the API itself and needs no change). Nothing else to run beyond the ladder.

**0.29.114 changes two answers, not the schema.** Copilot's review of 0.29.113: "Sign out everywhere" (`POST /api/v1/me/sessions/revoke`) is never refused by a spent request quota and is not counted, like sign-out, and a long login in the web GUI's navigation bar wraps instead of widening the page. Nothing to run beyond the ladder.

**0.29.113 adds one column and changes session rules.** `aveloxis migrate --skip-views` adds `last_used_at` to `aveloxis_ops.user_session_tokens` (the standard ladder; nothing to run by hand). From this release a browser session of the web GUI is signed out after `web.session_idle_minutes` without a request (30 by default; set it in `aveloxis.json` to change it, up to 1440; the front end's `/auth/token` tokens are not subject to it), the cookies are `__Host-` prefixed outside `dev_mode` (every browser signs in again once after the deploy: the old cookie names are no longer read), a sign-in replaces the session the browser already carried, changing the account e-mail needs a sign-in within that bound (the API's `POST /api/v1/me/email` answers `403 reauthentication_required` otherwise), the account page lists and ends an account's sessions (`GET /api/v1/me/sessions`, `POST /api/v1/me/sessions/revoke`) and an administrator ends any account's (the Users page, `POST /api/v1/admin/users/{userID}/sessions/revoke`), both processes send `Strict-Transport-Security` (do not add a second one in nginx), and sign-ins and per-address `429`s are logged. The new [Security](../guide/security.md) page is the written record an assessment asks for.

**0.29.111 changes documentation only.** Stage 5 of the admin-console program: the Administration section of the web GUI guide, the serve monitor's loopback-only note, the GitLab-group parity statement, the API design convention on the `value` field, and the REST API guide trimmed to prose with pointers into the reference. Nothing to run beyond the ladder.

**0.29.110 changes how the built-in web GUI reaches the API, not the schema.** Stage 4 of the admin-console program: the web process attaches a Bearer token of the signed-in session to every `/api/` request it forwards (minted on the session's first such request, held in the web process, revoked by sign-out) and forwards no cookie, so `api.require_auth` can be `true` with this GUI and its pages are scoped to the account — and counted against the account's session request quotas (shadow by default). A web restart mints new tokens on the next request of each session. Nothing to change in `aveloxis.json`.

**0.29.109 adds the administrator console to the built-in web GUI, not to the schema.** Stage 3 of the admin-console program: Approvals (with forge-ID adoption), Users, Capacity, API tokens and Collections pages, linked from every page for administrators; the `/monitor` page sorts by column and shows cached counts; an administrator opens any group read-only; the compare page draws the API's `/compare` (the "100%" mode is gone). For API clients: `GET /api/v1/admin/monitor/queue` accepts `page_size` (at most 100), an over-long `q` or an absurd `page` answers an empty page instead of a 500, the envelope carries `warnings` when a batched read failed, collection names and descriptions and the adoption note are bounded in characters, and a `position` outside int4 is a `400`. The full list is "Changes for API clients" in the REST API guide. 0.29.108 before it changed nothing an operator runs (the deploy ladders are built by one helper and frozen by a digest).

**0.29.102 adds two columns, moves web sessions into the database, and must be deployed with aveloxis-gui's matching release.** Stage 2 of the admin-console program. Run `aveloxis migrate --skip-views` (two columns and one index on `aveloxis_ops.user_session_tokens`; an index built `CONCURRENTLY`). What changes for people: web sessions are database rows (24 hours from sign-in; a restart of `aveloxis web` no longer signs everyone out), administrator privilege is read from the account's row on every request (a demotion takes effect at once), and signing out of the web GUI ends the API tokens that sign-in minted. E-mail confirmation links outstanding at the deploy stop working (they are stored hashed from this release; the owner requests a new one from the account page). `POST /auth/token` and `POST /logout` are POST-only — deploy aveloxis-gui's matching release with this one (its login page and sign-out send POST; `check-setup.sh` requires 0.29.102). `web.session_secret` is removed from the configuration (nothing ever read it); a file that still carries the key loads, and from 0.29.106 logs a warning naming it at start. Every `POST` to the web process is checked for its origin: if aveloxis-gui runs on another origin, `web.spa_url` must name it (it already should, for the sign-in return), and a reverse proxy must forward the public `Host` (`$host`, or `$http_host` on a non-default port — the guard compares the browser's origin, port included). The pages now load their scripts and Chart.js from the web process itself (`/static/`; no CDN) and answer with a Content-Security-Policy and a framing refusal: a reverse proxy that sets its own CSP should let the web process's through or match it.

**0.29.101 tightens the two GitLab URL rules, not the schema.** `gitlab.base_url` must now end in `/api/v4` (the REST client appends paths to it as given; a bare `https://gitlab.example.org` loaded on 0.29.100 and sent every GitLab REST call to the wrong path) and `web.gitlab_base_url` must be the instance's web URL (`https://gitlab.example.org`, not its `/api/v4` URL; no query, fragment or user name): either refuses every process at start, naming the field. The defaults and any working value pass. Nothing else to run beyond the ladder.

**0.29.100 changes two configuration rules and several API answers, not the schema.** Stage 1 of the admin-console program. Before starting, check two blocks of `aveloxis.json`. The `mail` block: a half-filled one (`gmail_user` without `gmail_app_password` or the reverse, a user that is not an address, a password that is not a 16-letter App Password, a `site_url` that is not a URL) now refuses to start every process, naming the field — it used to run with mail off and a WARN. And `gitlab.base_url`: a value that is not an absolute http(s) URL of the instance's API (no scheme, a query, a user name) now refuses to start as well — the default and any working value are unaffected. The API: a group that is not the caller's answers `404` on every group route, as a group that does not exist does; a rejected group refuses an add with `409`; every refusal body on the group, decision, role and forge-ID routes is JSON `{"error": "…"}`; a paste's lines that are not repository URLs come back in `invalid` while the rest go through; a collection that does not exist is a `404` and a duplicate collection name a `409`; the legacy pending-group approval (`GET /admin/groups/pending` and the group decision route's `approve` arm) is gone — `POST /admin/groups/{id}/reject` remains, and the add-request decisions are unchanged. Administrator privilege is decided from the `users` row at every operation: an API token never administers, and an administrator's open session loses its power the moment the row is demoted. GitLab groups registered in user groups are now enumerated by `serve`, by full group path, on the configured `gitlab.base_url` instance when GitLab API keys exist; an organization URL on that instance is registered as a GitLab group, and a repository URL on it is collected as a GitLab repository, whatever its host name says; a GitLab group on another instance (or on any instance when `gitlab.base_url` is empty) is refused at the add, as a GitHub organization off `github.base_url` is. The web GUI and the CLI loaders list no organizations themselves any more (`aveloxis web` loads no API keys; `add-repo <org>` registers and `serve` lists). A new install seeds the capacity refusal contact from `mail.operator_email` (or leaves it empty); a deployment seeded earlier keeps its address. Each changed route carries the reason in the REST API guide, whose "Changes for API clients" sections cover 0.29.99, 0.29.100 (added with 0.29.111), 0.29.102, 0.29.109 and 0.29.110. aveloxis-gui's `check-setup.sh` requires 0.29.100 from this release on.

**0.29.99 changes API answers, not the schema.** Stage 1b of the admin-console program: an unknown repository id is a `404` on every repository route (it was a `403` for tokens and sessions) and an id of 0 or less a `400`; a date that does not parse is a `400` instead of a silent default; Augur's `end_date` includes its day and the Augur commit metrics count by the UTC day of the author timestamp; empty lists are `[]`; the Augur catalog routes are scoped for API tokens; `/watchers` carries the snapshot history; `/repos/stats?ids=` refuses an entry that is not an id and its rows carry `archived`, `forked_from` and `last_activity_at`; the searches match `%` and `_` literally. The full list, with the reason for each, is "Changes for API clients" in the REST API guide. Nothing to run beyond the ladder; the repository-page cache re-keys itself on the version. aveloxis-gui's `check-setup.sh` requires 0.29.99 from this release on.

**0.29.98 is a maintenance release.** Nothing changes for operators: the web GUI's handlers now live in files by concern and its page templates are embedded files (the pages render byte for byte as before), the serve monitor on `127.0.0.1:5555` no longer registers the `POST /api/repos` route that only answered with the CLI command to run, and unused store and collector functions were removed. No schema change; the migrate's step order is unchanged.

**0.29.97 fixes the migrate on databases born between 0.29.82 and 0.29.88.** On those, `aveloxis migrate` on 0.29.89 through 0.29.96 could log `schema migration error step="v0.29.82 seed api_token_settings" … null value in column "default_rate_limit_per_hour" … (SQLSTATE 23502)`: the table's rollback-mirror column is NOT NULL without a default on that schema generation, and the seed had stopped supplying it. The seed now supplies the shipped hourly allowance and the column gets the default the current schema declares. If your migrate logged that error, run `aveloxis migrate --skip-views` again on this version; no other step was affected and nothing is lost. No new schema object.

**0.29.96 names the quota in a refused addition's log line.** The line `organization repositories not linked`, written when the organization reconcile cannot link everything, used to say the account's repository quota was reached whatever refused; for an organization a user registered without an administrator's decision, the daily additions quota refuses through the same path. Every line that logs a refusal (that one, the four once-a-day `repository quota` / `daily additions quota` lines, the two `sign-up quota` lines and the API's two `request refused` lines, for a quota and for the auto-add cap) now carries the same fields: `quota=`, `used=`, `allowed=` and `wanted=`. The old names were `reach=`, `added_today=`, `adding=` and `signups_today=`; adjust any log filter on them. The API's per-request rate quotas (`requests_per_hour` and the token quotas) are the one exception: their refusal is the once-per-window `quota reached — refused until its window ends` line, unchanged, which carries `quota=`, `allowed=`, `used=` and `window_ends=` instead of `wanted=`. No schema change.

**0.29.95 keeps `aveloxis data-test` out of your clone folder.** Each side of a data-test run now clones its repositories under the run's work dir (`<work-dir>/clones-released` and `<work-dir>/clones-new`). Before, both sides inherited the deployment's `repo_clone_dir`, and because a clone is stored by the repository's row id in whichever database the binary talks to, a scratch run replaced the deployment's own `repo_1`, `repo_2`, … with other repositories' clones. Nothing to do by hand on a host where that happened: the collector checks a clone's origin URL before reusing it, logs `stale clone detected: origin URL mismatch, re-cloning`, and re-clones the right repository, so the cost was one re-clone per affected repository, not wrong history. No schema change.

**0.29.94 saves the API-token defaults whole.** On the admin page, the hourly and daily allowances and the lifetime a new token gets are now saved in one transaction: before, each allowance was committed on its own, so a failure part-way (a lost connection, a refused write) left a mix the administrator never submitted. No schema change; a fleet already running 0.29.93 needs only the stop, the migrate and the start.

**0.29.93 closes six smaller defects.** The migrate rebuilds the commits and repo_labor duplicate-guard indexes when an earlier interrupted build left them INVALID (it took them as present before). Check before the migrate with `SELECT c.relname, i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relname IN ('idx_commits_repo_hash_file', 'uq_repo_labor_natural_key');` — a `false` means this migrate rebuilds that index, which for commits is a full duplicate scan plus a concurrent build (hours on a large fleet), so plan the window; `dropping invalid index from prior interrupted CONCURRENT build` in the migrate log confirms it ran. The scancode worker refuses repository URLs git must not be handed. A dependency scan whose snapshot clear fails stops for that cycle instead of duplicating rows. `aveloxis prioritize` and `aveloxis recollect` refuse a URL that is not tracked instead of creating a repository row. The welcome email describes per-addition approval, and several dropped errors are now logged. No schema change: from 0.29.92 the upgrade is the stop, `aveloxis migrate --skip-views` and the start; from an older release, the 0.29.92 notes below apply in the same one migrate.

**0.29.92 fixes a cross-site scripting hole in the built-in web GUI.** The repository page, the compare page and the repository search on the dashboard and group pages wrote license names, ScanCode file paths and copyright lines, and repository names from the API into the page as markup, so text a package author or repository owner controls could run script in a signed-in viewer's browser. They now render it as text, and `/compare?repos=` keeps only repository ids, at most five. No schema change: from 0.29.91 the upgrade is the stop, `aveloxis migrate --skip-views` and the start; from an older release, the 0.29.91 notes below apply in the same one migrate.

**0.29.91 counts automatically approved organizations and never refuses sign-out.** Repositories an organization scan links now count toward `repo_links_per_day` unless an administrator approved that organization for that group. Signing out is never refused by a spent quota. The api logs a warning naming `api.trusted_proxy` when a request from a loopback or exempt address carries `X-Forwarded-For` and the key is empty. Removing a repository that is not in the group answers `404`. Automatically approved pastes count toward `repo_links_per_day`. The web's `/api` proxy now forwards only the client address it resolved under `web.trusted_proxy`, so set both `web.trusted_proxy` and `api.trusted_proxy` to `127.0.0.1` when nginx, web and api share a host. No schema change: from 0.29.89 or 0.29.90 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

**0.29.90 adds or refuses a paste of repositories whole.** A paste of repositories by an account that is not an administrator is now added whole or refused whole, even when the same account adds from two places at once: the repositories already tracked are linked and the new ones recorded for approval in one step. No schema change: from 0.29.89 the upgrade is the stop, `aveloxis migrate --skip-views` and the start; from an older release, the 0.29.89 notes below apply in the same one migrate.

**0.29.89 adds fair-use quotas.** Each signed-in account, API token, account's repositories and network address's new accounts has a quota (see the configuration guide, "Capacity", and the API guide, "Rate limits"). The migrate adds seven tables to `aveloxis_ops` and seeds one row per quota, adds `api_tokens.rate_limit_per_day`, and moves the API-token default allowance into the `token_requests_per_hour` quota (a value you saved is kept, except the old default 5,000, which becomes the new 1,000: if you chose 5,000 on purpose, set it again on the Capacity page; the old `api_token_settings` column stays, kept current, so an older release still reads its token default). Every new quota starts in shadow: counted and logged (`quota reached (shadow)` for requests, `repository quota (shadow)`, `daily additions quota (shadow)` and `sign-up quota (shadow)` for the others), never refused, until you turn it on in the GUI's Capacity page. The 0.29.88 session ceiling is replaced by them, so no signed-in session is refused until you do. A new API token's default is now 1,000 calls an hour. Each process logs `capacity quota in force` for every quota at start. Behind nginx, set `web.trusted_proxy`, or every sign-up counts as nginx's address (the web logs a warning naming it). Sign-up addresses are kept only as a hash that changes every UTC day; to keep each new account's address sealed for a year for a lawful request, see [Sign-up address escrow](../guide/signup-escrow.md). Rolling back to 0.29.82–0.29.88 needs one cleanup, because older releases never delete the sign-up quota's daily secret: the deploy checklist gives the command. From 0.29.88 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

The migrate seeds the contact address that every refusal names as `aveloxis.io@gmail.com`, the Aveloxis project's address, on every deployment. If you host Aveloxis yourself, set your own address on the Capacity page (or with `POST /api/v1/admin/capacity/contact` from an administrator's session; see the API guide, "Capacity (admin)") before you enforce any quota; otherwise heavy users of your host are told to write to the Aveloxis project.

**0.29.88 tags stored token hashes, scopes batch stats and bounds group writes.** Stored session and API-token hashes now carry their algorithm (`sha256$`); the migrate tags the existing ones. An API token can no longer change its owner's e-mail address; a group add carries at most 1,000 URLs and a group name at most 200 characters; batch stats (`/repos/stats?ids=`) are scoped for every non-administrator, sessions included; an API token is counted against its own allowance also from an exempt network (`api.exempt_cidrs`); and refusals are logged once a minute per user and kind. This release also added an hourly ceiling on signed-in sessions, which 0.29.89 replaced with `requests_per_hour` and `requests_per_day`. **One-time sign-out:** a database whose last migrate was by 0.29.82–0.29.86 signs every API session out once at this migrate (log line `signed every API session out once`, with the count), because a session an older binary wrote there could be stored raw but marked hashed, and no row says which; users sign in again. A database that never ran those releases signs nobody out. One case is not detected (a database that ran 0.29.82–0.29.86, then a release older than 0.29.82, then 0.29.87): if that can be true for yours, the deploy checklist gives the one statement that signs everyone out by hand. Stop every process before this migrate: an older web or api still running would write untagged rows the new api cannot read until the next migrate. **Rollback hazard:** after this migrate, going back to any of 0.29.82–0.29.87 makes every session and API token unusable while the older binary runs, because it looks for the untagged hash; upgrading again restores them, so do not re-grant API tokens. From 0.29.87 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

**0.29.87 removes session tokens an older binary wrote.** Every migrate from 0.29.87 on deletes a session token that an older binary wrote (after a rollback, or by a process still running the old version during the deploy) and logs `removed session tokens an older binary wrote` with the count; those users sign in again once. Below 0.29.82 such tokens were stored in plaintext, and they are no longer left behind. One case cannot be told apart: a session a pre-0.29.82 binary created during a rollback from 0.29.82–0.29.86, before this release first migrates, stays in plaintext and no longer signs in; it is deleted at the first sign-in of anyone after it expires (30 days after it was created). No schema change: from 0.29.86 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

**0.29.86 keeps every API token to its owner's groups.** An API token reads only the repositories in its owner's groups, also one granted to an administrator (before, such a token read every repository). A request for any other repository is refused with `403` and the way to add it (its URL, the owner's groups, and the calls to add it to a group or create one), where since 0.29.82 the repository was added to Shared with Me; a script that relied on that must add the repositories to a group first. The batch stats route (`/repos/stats?ids=`) likewise answers a token only for its owner's groups. Signed-in browser sessions are unchanged. No schema change: from 0.29.85 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

**0.29.85 logs heavy signed-in sessions.** An account whose session makes more requests in an hour than an API token is allowed is logged in `api.log` (`signed-in session made more requests this hour than an API token is allowed`), and again at each doubling; nothing is refused (0.29.89 replaced this line with the session quotas). Sign-out and the expired-session sweep also remove an old Augur `refresh_tokens` row that pointed at the session (before, such a session could not be signed out), and cross-origin browser clients can read the rate-limit headers. No schema change: from 0.29.84 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

**0.29.84 serves a known API token from a busy address.** An API token validated in the last minute is counted against its own hourly allowance even when its address has just sent a bad token and run out of its per-IP limit; before, it got the address's `429`. No schema change: from 0.29.83 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

**0.29.83 is built with Go 1.26.9 and `golang.org/x/net` v0.60.0** (security fixes in `net/http`, `crypto/tls` and HTTP/2). A star or comparison that links a repository already in your groups no longer counts against the per-user cap on repositories added by viewing them. No schema change: from 0.29.82 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

**0.29.82 limits only callers without a token, hashes session tokens, and adds API tokens.** A request with a valid session token is no longer counted by the per-IP rate limit; an API token granted on the GUI's API tokens page is counted against its own hourly allowance (see the API guide, "Rate limits"). The migrate adds `aveloxis_ops.api_tokens`, `aveloxis_ops.api_token_settings` and `user_session_tokens.token_hashed`, and on the run that adds that column replaces every stored session token with its SHA-256 hash: nobody is signed out. Rolling back to an older release afterwards signs every API session out once (the older release compares the raw token). Signing out of the GUI now also ends the API session token. An API token never works on admin routes, lives at most 365 days and stops at once when revoked; a signed-in user can add at most 100 repositories an hour to "Shared with Me" by viewing them. From 0.29.81 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

**0.29.81 credits a merged contributor's commits to the contributor it was merged into.** Top contributors read from the daily commit table used to drop the commits of a contributor that a merge had folded into another. No schema change: from 0.29.80 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

**0.29.80 keeps a quiet collection with a broken clone incremental.** An incremental GitHub or GitLab collection whose clone fails and whose API phase found nothing new now completes with the clone's error in `last_error`, instead of failing as "no data collected", so the next collection stays incremental while you fix the clone. A first or forced collection is still judged and still fails that way. No schema change: from 0.29.79 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

**0.29.79 marks a repository's daily commit counts incomplete when a collection adds commits it could not record completely.** The page then reads the commits table for that repository until its next clean collection, instead of leaving the new commits out. No schema change: from 0.29.78 the upgrade is the stop, `aveloxis migrate --skip-views` and the start.

**0.29.78 keeps two answers with the response cache off.** With `api.response_cache_mb` unset (the default), the API again keeps the weekly time series and the top contributors in memory, up to 1,000 answers, as it did before 0.29.73; every other answer stays uncached until the setting is turned on. No schema change: from 0.29.77 the upgrade is the stop, `aveloxis migrate --skip-views` and the start; from an earlier version, follow the checklist, which includes 0.29.77's steps.

**0.29.77 builds two indexes and sets a storage parameter.** The top-contributors issue and pull-request arms read a large repository's rows one heap page at a time (repository 94609 on the production fleet: 505K pull-request rows and 58K issue rows, 2.5M page reads with the review and message arms, past nginx's 120 s). The migrate builds `idx_issues_repo_created_reporter` and `idx_pull_requests_repo_created_author` CONCURRENTLY — the v0.27.4 `(repo_id, created_at)` indexes with the author column INCLUDED, so those arms are index-only; the plain forms are dropped — and sets `autovacuum_vacuum_insert_scale_factor = 0.01` on the five large tables, because an index-only scan is only as good as the visibility map and insert-mostly tables left half their pages unmarked under the default. The ladder then runs, after the start and once serve is up, one manual `VACUUM (ANALYZE)` on messages, pull_request_reviews, pull_requests and issues to catch the map up (online; its duration scales with the table sizes and is not measured; a migrate that runs DDL — `aveloxis migrate`, or a serve start whose stamp is behind the binary — waits behind it per table, while a serve start on a stamped fleet fast-paths past the DDL). Run the ladder as usual.

**0.29.76 changes nothing in the schema.** After the fleet-wide `heal-commit-daily`, the repository page's `/stats` still answered 503 on the largest repositories: its last-activity bound fell back to a live scan of the commits table whenever the stored bound could not be used — not yet filled (it fills at the repository's next collection), or bogus and so read as unfilled (every kernel fork carries one commit dated 2085 and some one dated at the epoch; the next walk repairs the stored value). The activity bounds now read the first and last plausible day of the complete daily picture before any live scan. Run the ladder as usual.

**0.29.75 adds one column** (`repos.commit_daily_complete_at`, nullable, an instant ALTER) and, on the run that adds it, stamps every repository that already has daily commit rows (one indexed probe per repository; seconds on a fleet). From here the repository page's commit readers use the daily table only for a stamped repository — a facade walk whose every commit was proven written stamps it, `heal-commit-daily` stamps what it fills, a walk that swallowed writes never does — and `heal-commit-daily` lists the unstamped ones; a repository whose only walk swallowed writes shows the fuller commits table until its next clean walk. Also: every answer that depends on who asks — the routes behind a signed-in session, a signed-in caller's search, compare or entity search, the one-time Shared-with-Me notice, and every `401`/`403` — carries `Cache-Control: private, no-store` (`/api/v1/me` was the one Copilot named). Run the ladder as usual.

**0.29.74 changes nothing in the schema.** It exists so that every cached repository answer is recomputed: the answers' validators carry the binary's version, and 0.29.73's late fixes — the daily commit table's readers and the plausible-date bounds — changed answers without changing it, so a restart on 0.29.73 kept serving an old time series as a 304. Run the ladder as usual; a fleet that skipped 0.29.73 gets its steps.

**0.29.73 adds a column and a table** (`repos.data_changed_at`, stamped
by every writer of a repository's data so the API's response cache can tell
a changed repository from an unchanged one; and `repo_commit_daily`, the
facade's daily commit counts that the repository page's commit answers
read): run `aveloxis migrate --skip-views` on the way to it; `api` and
`web` refuse to start until the stamp is current. Then `aveloxis
heal-commit-daily --apply` (row 20) fills the new table for repositories
collected before — a background job, not a gate.

Migration steps are fail-closed (v0.19.4): a failing step fails the
migrate — every remaining step still runs, the error lists **every**
failed step, and `serve` refuses to start until they are fixed. Three
steps are deliberately warn-only because they wait for operator action
(a few other best-effort steps — the commits dedup index, the `.git`
suffix cleanup, the `tool_version` default sweep — also warn rather than
fail, but need nothing from you and simply re-run on the next migrate):

| Log line | Since | What it means | Action |
|---|---|---|---|
| `case-variant duplicate repos present; skipping unique index uq_repos_repo_git_ci` | v0.25.32 | `Azure/x` and `azure/x` both exist as separate rows; the backstop unique index cannot be built over them | `aveloxis dedup-repos` until it reports 0 pairs, then `aveloxis migrate --skip-views` again |
| `repo_labor has duplicate natural-key groups — skipping uq_repo_labor_natural_key` | v0.27.18 | a writer bypassed the snapshot-replace path | investigate the duplicates, then re-run migrate |
| `pg_trgm operator class gin_trgm_ops not found; skipping idx_repos_owner_name_trgm` | v0.25.30 (the index itself is v0.18.30; it was fatal from v0.19.4 until the v0.25.30 skip) | the extension needs superuser to create | performance only (monitor search falls back to sequential scans); `CREATE EXTENSION pg_trgm;` as a superuser and re-run migrate |

One more gate is fail-closed rather than warn-only — it waits for
`serve` to be stopped:

| Log line | Since | What it means | Action |
|---|---|---|---|
| `repo_groups_list_serve carries duplicate (group, list) rows but another aveloxis-serve is connected to this database — consolidating nothing` | v0.28.18 | duplicate list registrations exist and a running `aveloxis serve` (any one connected to this database other than the migrating process) could be draining one of them — the drain holds no lock, so no row is provably idle; the list UNIQUE index and the `repo_groups` consolidation wait | stop `serve`, re-run `aveloxis migrate --skip-views`, start `serve` |

The first migrate across a large gap can take a while. The long poles
("ledgered" = recorded in `migration_ledger` after it completes and never
walked again; the others re-run on every migrate but converge to a cheap
no-op once their work is done):

| Step | Since | Ledgered? | Cost |
|---|---|---|---|
| `commits.cmt_author_platform_username` backfill from resolved author ids | v0.25.6 | yes | scales with the commits table (about an hour at ~470M rows) |
| `repo_labor` history rotation (latest snapshot only) | v0.27.7 | yes | keyset windows over `repo_labor_id`; minutes to tens of minutes |
| GitLab force-full flag (main-path comment-drop heal) | v0.27.37 | yes (v0.28.18) — seeded on upgrade from ≥ v0.27.37, so it does not re-run | instant; on a database last migrated BELOW v0.27.37 it flags every collected GitLab repo for one full pass on its next cycle |
| message-bridge `data_source` backfills + review-ref dedup | v0.27.15 | yes | 45–75 min on a fleet-scale `messages` table |
| `repo_groups` "Default" consolidation | v0.27.17 | no — runs every migrate, a no-op once consolidated | seconds to minutes once the FK-child indexes exist (v0.28.15); the first pass deletes one row per duplicate group with a deferred FK check per child table |
| `messages.msg_kind` backfill + `message_heal_worklist` capture | v0.27.38 | no — but fast-skips once its final step has run | keyset windows over `msg_id` (1h42m over 62M message ids, measured on a fleet-scale migrate); populates the worklist that `heal-messages` consumes |
| PR meta-link backfill (`meta_head_id` / `meta_base_id`) | v0.27.104 | yes | tens of minutes over tens of millions of PR ids |

## Configuration compatibility

An older `aveloxis.json` keeps working: unknown keys are ignored and
every new key takes its documented default (see
[Configuration](configuration.md)) — with one class of exception: a value
a release starts to **validate** is refused at load, by `aveloxis migrate`
and every process alike, so check the table before step 3. Defaults that
**changed**, and values now refused — check whether you relied on the old
behavior:

| Key | Old default | New default | Since |
|---|---|---|---|
| `collection.scancode_shutdown_grace_minutes` | 30 | 0 — scancode subprocesses are killed immediately on `aveloxis stop` | v0.23.7 |
| `collection.pr_child_mode`, `collection.listing_mode` | `rest` | `graphql` (REST stays available as an escape hatch) | v0.26.0 |
| `collection.matview_rebuild_day` = `"disable"` | silently fell back to Saturday | honored (alias of `disabled`) | v0.27.96 |
| `collection.vuln_scan_transitive` | off | on — lockfile closures + transitive findings + real SBOM graphs | v0.27.136 |
| `collection.archived_recollect_multiplier` | (every repo on the same cadence) | 6 — archived repos recollect six times less often | v0.28.1 |
| `api.trusted_proxy` | any text; a host name, a CIDR or a non-canonical spelling silently never matched | must be an IP address in canonical form (`127.0.0.1`, lowercase compressed IPv6); anything else is **refused at load**, naming the canonical spelling | v0.29.73 |
| `api.front_end_secret` | — | a value without `api.trusted_proxy`, or shorter than 32 characters, is **refused at load** | v0.29.73 |

Two behavior changes that need no configuration but are worth knowing:
since v0.27.139 incremental collection anchors `since` on the previous
round's `last_collected` (the pre-v0.27.139 `now − days_until_recollect`
window silently skipped items last-updated between rounds), so the first
post-upgrade cycle per repo is transitional and `heal-collection-gaps`
below covers the history; and path values in `aveloxis.json` are never
`$HOME`-expanded — use absolute paths.

## Operator-run heals, with the release that introduced each

Run every row whose **Since** cell names *any* release newer than the
version you are coming from, in table order. Several rows list later
extensions in parentheses — row 4 gained `pull_request_repo` owners in
v0.27.104 and row 6 gained `platform_repo_id` in v0.27.102, both long
after the row's first release — so comparing against the first version
alone would skip a repair that does apply to you. Every command is idempotent and resumable;
re-running is always safe. Rows marked *fleet-scale* take hours on a
100K-repo fleet and minutes on a small one.

| Order | Command | Since | Repairs | When |
|---|---|---|---|---|
| 1 | `aveloxis upgrade-tools` | v0.23.6 (scc pinned v0.29.144) | re-installs scc / scorecard / scancode and injects `typecode-libmagic` into the scancode venv (the monthly auto-update does the same); from v0.29.144 installs the one scc version Aveloxis validates and fails when another scc comes first on `PATH` | any install that predates v0.29.144; run it with the processes stopped |
| 2 | `aveloxis dedup-repos --dry-run`, then `aveloxis dedup-repos` until 0 pairs | v0.25.32 (index precondition v0.28.18) | case-variant duplicate repositories; the migrate skips the `uq_repos_repo_git_ci` backstop until they are drained | only when the migrate warns; needs the new binary's migrate to have built the `email_message` indexes first (it refuses otherwise); re-run `aveloxis migrate --skip-views` afterwards |
| 3 | event-cohort SQL ([below](#the-v0263-event-cohort-sql)) | v0.26.3 | PR events silently dropped on quiet repos by the two-pass ETag self-alias bug; flags each affected repo for one full recollect | any repo collected before v0.26.3 |
| 4 | `aveloxis backfill-identities --phase 1`, then `--phase 2`, then `--phase 3` | v0.26.5 (keyset batching v0.26.6; `pull_request_repo` owners v0.27.104) | assignee / reviewer / PR-meta / PR-repo `cntrb_id` and `issues.closed_by_id`, all previously unpopulated | yes; *fleet-scale* — use `--batch-size 1000000` on large tables; run phase 2 after row 3's recollects finish |
| 5 | `aveloxis heal-messages` until "nothing pending" | v0.27.38 (probe index v0.27.67; per-pass stamps v0.28.1; cursor walk v0.28.8) | message rows overwritten by the cross-kind platform-ID collision; the migrate captures the worklist, this consumes it | yes; it also drains each repo's leftover staging — run `aveloxis staging-stats` first to size it |
| 6 | `aveloxis backfill-repo-metadata` | v0.27.79 (`platform_repo_id` v0.27.102) | description / languages / archived / `forked_from`, plus the rename-proof forge repository id | yes; ~1.6 h per 94K repos |
| 7 | `aveloxis rewalk-whitespace --limit 5`, then `--workers 8` | v0.27.105 | `cmt_whitespace` and Augur-adjusted `cmt_added` / `cmt_removed` on historical commits (new collections compute them inline) | recommended; *fleet-scale*, marker-resumable, safe beside `serve` |
| 8 | `aveloxis heal-collection-gaps --dry-run`, then `--workers 4` until 0 candidates | v0.27.140 (safe beside `serve` from v0.27.150) | issues / PRs lost to the pre-v0.27.139 blind-window `since` bug; visits only repos whose metadata counts exceed stored counts | **required** for any repo collected before v0.27.139; must run on the new binary; *fleet-scale* (~65 h at `--workers 4` on a 140K-repo fleet) |
| 9 | `aveloxis refresh-views` | — | the materialized views over the healed data; add `--aggregates` (v0.28.18) to rebuild the `dm_` tables too — that pass runs for hours at fleet scale | after rows 3–8 settle (the weekly rebuild also covers the views, and the `dm_` tables unless `matview_rebuild_skip_dm_aggregates` is set) |
| 10 | `aveloxis reconcile-repos` | v0.27.39 (index precondition v0.28.18) | stranded repositories (a `repos` row with no queue row) left by upstream renames | periodic, until the residue drains; its consolidation arms skip with a warning (and the run exits nonzero) until the new binary's migrate has built the `email_message` indexes |
| 11 | `aveloxis mark-gone-repos` | v0.28.1 (automatic recheck v0.29.7) | the explicit "gone" state for deleted or privatized repositories that still hold data; until v0.29.7 it was also the ONLY path that noticed a gone repository had come back — `serve` now re-probes the gone cohort every `collection.gone_repo_recheck_days` (28) on its own | optional — one run after the upgrade verifies the historical cohort immediately instead of over the first cadence |
| 12 | `aveloxis heal-vulnerabilities` | v0.27.4 (scan-side version normalization v0.27.72) | empty OSV stub findings and malformed-purl false positives | optional — the scheduled scans self-heal on their normal cadence |
| 13 | `scripts/heal_mirror_links.sh --dry-run`, then without it (it reads the database from `aveloxis.json`; a database name as an argument overrides it) | v0.28.20 | `linked_pull_request_id` / `linked_issue_id` on GitHub-mirror mailing-list messages, NULL on every such row before v0.28.20 | only if you collect Apache mailing lists; needs the migrate to have built the `node_id` indexes first (it refuses otherwise) |
| 14 | `aveloxis load-apache-lists` | v0.25.7 (forge-resolved lookups v0.27.152) | registers Apache `dev@` / `users@` lists for PMCs whose primary repository is in your catalog | only if you enable mailing-list collection — see [below](#mailing-lists-on-an-existing-catalog) |
| 15 | `aveloxis resolve-email-identities` (`--dry-run` first) | v0.29.0 | mailing-list sender attribution in one fast pass (email + canonical + alias chains; the alias arm alone reaches ~163K bodies nothing else can) — the hourly ticker does the same walk continuously afterwards | only if you collect mailing lists; minutes-scale even on a 12.6M-body fleet |
| 16 | `aveloxis strip-quoted-history --limit 50000`, then full | v0.29.0 | `msg_text_clean` on historical mailing-list bodies (82.5% of list mail embeds the thread it replies to; new mail is stripped at ingest) | only if you collect mailing lists; ~30–45 min per 12.6M bodies, marker-resumable |
| 17 | `aveloxis register-jira-projects`, then `aveloxis backfill-jira-identities` | v0.29.0 | Jira reporter + assignee identity and authoritative issue state, from the Jira Server API (comment-author identity is NOT in this one-shot — the ongoing Jira worker banks it as it collects each project's comment blocks). **Time-sensitive**: the stable username this matches on does not exist in Jira Cloud's API — run it before the ASF instance migrates | only if you hold Jira-projected issues (Apache mailing lists); ~2–3 polite hours for the full ASF corpus |
| 18 | `aveloxis backfill-mailing-list-projection` | v0.29.0 | re-projects mailing-list messages a wrong-system drain pool processed without Layer-2 projection (the cross-system drain fix: 90%+ of Apache list mail was drained by the lore processor and never projected onto issues). The migrate itself restamps `ml_system` and resets the affected rows to pending; this command runs the keyed + thread passes over them | only if you collect mailing lists AND upgraded through an affected version; one clean run converges — rerun only after a mid-run error |
| 20 | `aveloxis heal-commit-daily`, then `--apply` | v0.29.73 | `repo_commit_daily` (distinct commits per repository, UTC day and author email, which the facade writes after every completed walk) for repositories collected before 0.29.73: until a repository's picture is complete (`repos.commit_daily_complete_at`, 0.29.75 — set by this command and by a walk whose every commit was proven written), its page's weekly commit series and top-contributors commit counts read the commits table — one row per file per commit, scattered, minutes for a kernel fork — and the largest run past a reverse proxy's 120 s timeout | any fleet upgrading to 0.29.73; one scan of each repository's commit rows, largest first, each its own transaction; safe beside `serve` (a repository's own next collection fills it anyway); interrupt and rerun freely; run under `nohup` on a large fleet |
| 19 | `aveloxis heal-libyear`, then `--apply` | v0.29.57 | libyear values stored as `0` for dependencies with no pinned version, whose libyear can never be computed; they become `NULL`, which averages and medians skip (before v0.29.57 an unknown libyear was stored as `0` and read as "up to date") | any fleet upgrading to v0.29.57; the dry run is the default and reports the count; walks the table in primary-key windows, safe beside `serve`. **Run `aveloxis refresh-views` (row 9) again afterwards**, or `explorer_libyear_summary` keeps the old values until the next weekly rebuild. The same release changed that view's definition, so a fleet crossing v0.29.57 also needs one plain `aveloxis migrate` (see above) if the checklist it followed used `--skip-views`. 8Knot's dependency-age chart reads this table itself and keeps only `libyear >= 0`, so these dependencies leave that chart (it had counted them as up to date) |

Skipped as instance-specific: the `load-foundation-*` importers (only if
you track a foundation's whole catalog) and `register-mailing-list`
(curated non-Apache lists).

### The v0.26.3 event-cohort SQL

Before v0.26.3 the issue-event and PR-event feeds paginated the same
GitHub endpoint twice; on any repository where nothing changed between
the two passes the second one got a 304 and the entire PR-event history
was silently dropped. "Has PRs but no PR events" can be legitimate for
small quiet repos, so this is deliberately *not* an automatic migration.
Flag the affected cohort for one full recollect (lower the `HAVING`
threshold to taste):

```sql
UPDATE aveloxis_ops.collection_queue q
SET force_full_collect = TRUE
FROM (
    SELECT pr.repo_id
    FROM aveloxis_data.pull_requests pr
    WHERE NOT EXISTS (SELECT 1 FROM aveloxis_data.pull_request_events e
                      WHERE e.repo_id = pr.repo_id)
    GROUP BY pr.repo_id
    HAVING COUNT(DISTINCT pr.pull_request_id) >= 50
) sub
WHERE q.repo_id = sub.repo_id
  AND q.force_full_collect = FALSE;
```

Each flagged repo re-walks its full event history on its next cycle.

### Mailing lists on an existing catalog

`aveloxis load-apache-lists` never inserts repositories. For each Apache
PMC it looks the PMC's primary repository up in your catalog (URL
variants first, then a github.com redirect probe for renamed projects)
and registers that PMC's lists only when the repository is found;
everything else is counted as skipped. On a catalog that already holds
some Apache repositories it therefore registers exactly those PMCs —
`load-foundation-core-repos` is only needed if you want every PMC's
flagship repository imported first. A PMC whose *sibling* repository you
track (say `apache/arrow-rs` without `apache/arrow`) is skipped, because
mailing-list bodies attach to the PMC's primary repository. The command
needs outbound network access (Apache's `projects.json` /
`podlings.json`, `lists.apache.org` for list enumeration, and github.com
for the redirect probe) and moves each linked repository into an
`Apache PMC: <slug>` repo group.

```bash
aveloxis load-apache-lists --dry-run   # [pmc] list → repo_id per PMC you hold; the rest are "skipped"
aveloxis load-apache-lists
```

Then enable the worker in `aveloxis.json` and restart `serve`:

```json
{
  "collection": {
    "mailing_list_enabled": true,
    "mailing_list_polite_email": "you@example.org",
    "mailing_list_backfill_months": 6
  }
}
```

`mailing_list_polite_email` is the contact address sent to the archive
admins in the `User-Agent`; `mailing_list_backfill_months` bounds the
first pass per list (`0` = full history from each list's first month).

`aveloxis mailing-list-stats` shows coverage as lists drain;
`aveloxis verify-mailing-list` reports which classification and routing
branches have produced rows. Run the mailing-list ingestion *after* the
issue / PR heals above have settled: messages are projected onto the
issues and pull requests already in the database, so a more complete
catalog links more mail. Full design in
[Mailing-List Ingestion](../architecture/mailing-list.md).

## Recurring maintenance (not tied to a release)

A few checks are worth a calendar entry rather than an upgrade step. All
but one run only when you run them; each exists because a fleet drifted
without anyone noticing.

| Cadence | What | Why |
|---|---|---|
| quarterly, and after any incident where someone raised a limit | run the `pg_settings` verification query in [Verifying what is actually live](../guide/scaling.md#verifying-what-is-actually-live) and diff it against your recorded baseline | the settings that OOM a host (`work_mem` × `max_connections` × parallel workers) are the ones most often raised "temporarily" — see [Drift is the failure mode](../guide/scaling.md#drift-is-the-failure-mode) |
| automatic since v0.29.7 (`collection.gone_repo_recheck_days`, 28) | `aveloxis serve` re-probes every "gone" repository once per cadence and re-enqueues the ones that answer 2xx; `aveloxis mark-gone-repos` is the on-demand form | a repository that returned 404/410/451 was **dequeued**, so no collection cycle ever looks at it again, and organizations do flip repositories private and back. On a release before v0.29.7 run the command quarterly by hand. The probe is an unauthenticated HEAD per candidate — it spends no API budget |
| quarterly | `aveloxis reconcile-repos` | stranded `repos` rows left by upstream renames (row 10 above) accumulate between upgrades too |
| yearly, or when disk is tight | index audit before dropping anything: `SELECT indexrelname, idx_scan, pg_size_pretty(pg_relation_size(indexrelid)) FROM pg_stat_user_indexes WHERE relname = 'commits' ORDER BY idx_scan;` | zero-scan indexes on `commits` can reach tens of GB, but the matview `UNIQUE` indexes read as zero-scan and are REQUIRED for `REFRESH ... CONCURRENTLY` — audit readers first, drop only email/affiliation indexes nothing queries |
| once, then whenever the network changes | confirm `pg_hba.conf` does not carry a `host all all 0.0.0.0/0` line for a port that is reachable from the internet; firewall the port or restrict it to known networks | the PostgreSQL log's `password authentication failed` lines from unknown addresses are the symptom |

If you run more than one host against the database, the second host's
role is a decision, not an accident — see
[Dedicated scancode host](../guide/dedicated-scancode-host.md).

## Where the per-release detail lives

Per-release notes are on the
[GitHub releases page](https://github.com/aveloxis/aveloxis/releases).
Every command above is documented in [Commands](../guide/commands.md);
recovery procedures for specific incidents are in
[Troubleshooting](../guide/troubleshooting.md); the transitional
v0.25.x distribution-tracking knobs and their deprecation horizon are in
[Configuration](configuration.md).
