# Troubleshooting

Common errors, their causes, and solutions.

---

## Commits not collected, but Issues and Pull Requests are collected

**Symptom** You notice that in the monitor page you have repositories without commits counted, and metadata indicating that there are commits to count. 

**Cause** We have observed this in one, specific cirucmstance, where repositories are being migrated from GitHub to GitHub enterprise. The `gh gei migrate-repo` function causes the clone to fail with : 
```bash
remote: Repository 'department-of-veterans-affairs/diffusion-marketplace' is disabled.
remote: Please ask the owner to check their account.
fatal: unable to access 'https://github.com/department-of-veterans-affairs/diffusion-marketplace.git/': The requested URL returned error: 403
```
For a repository. When you navigate to the repository's homepage, you see this: 

![alt text](repo-disabled.png)

This is a relatively new phenomena not experienced in our ten years building Augur and Aveloxis.  

**At this time there is not a known solution**

## Monitor dashboard renders slowly on a large fleet

**Symptom:** On a fleet approaching 100K repos, the monitor dashboard takes seconds to render each page, multiple browser tabs make it worse, and `aveloxis serve` collection workers become starved for DB connections.

**Cause (v0.18.29 and earlier):** Each dashboard render fired five separate aggregate queries against the heaviest tables in the schema — `COUNT(*) FROM pull_requests`, `COUNT(*) FROM issues`, `COUNT(DISTINCT cmt_commit_hash) FROM commits`, plus repo_info and vulnerability scans. With the dashboard's `<meta http-equiv="refresh" content="10">` triggering all of those every 10 seconds per browser tab, the cumulative scan load saturated the pgx pool.

**Solution (v0.18.30):**
- `GetRepoStatsBatch` now reads gathered counts directly from `collection_queue.last_issues / last_prs / last_commits` (already populated at `CompleteJob` time). Two queries replace the five aggregates.
- `QueueStats` GROUP BY scans are cached in-memory for 60 seconds. The dashboard header surfaces "Stats last refreshed Xs" and "Next refresh in Ys" so operators can see how stale the numbers are.
- The `<meta refresh>` cadence raised from 10s to 60s (`DefaultDashboardRefreshSeconds`). Combined with the cache, the per-tab load is dramatically lower.

**Confirm the fix is active:**

```bash
# 1. Header shows the freshness indicator, visible in the browser:
#    "Auto-refreshes every 60s. Stats last refreshed 12s. Next refresh in 48s."
#
# 2. Postgres pg_stat_statements: the COUNT queries on pull_requests, issues and commits
#    should drop dramatically after upgrade to v0.18.30.
psql -d aveloxis -c "
  SELECT query, calls
  FROM pg_stat_statements
  WHERE query ILIKE 'SELECT%COUNT(*)%pull_requests%'
     OR query ILIKE 'SELECT%COUNT(*)%issues%'
  ORDER BY calls DESC LIMIT 5"
```

The cache TTL (default 60 seconds) is set in `internal/monitor/monitor.go` as `DefaultQueueStatsCacheTTL`. Operators can rebuild with a longer TTL if their fleet tolerates more staleness.

---

## Search keystrokes freeze the dashboard at 100K repos

**Symptom:** Typing in the dashboard's search box (e.g. `?q=apache/`) makes each keystroke take seconds. The dashboard's "Matched X repos" counter takes its time updating.

**Cause:** Pre-v0.18.30, the search filter used `repo_owner ILIKE '%q%' OR repo_name ILIKE '%q%'`. The leading wildcard means no B-tree index can serve the lookup; every keystroke ran a full sequential scan over `aveloxis_data.repos` (100K+ rows on a busy fleet).

**Solution (v0.18.30):** A pg_trgm GIN index on the concatenated `(repo_owner || '/' || repo_name)` expression. `ListQueuePage` rewrites the filter to query the same expression. The trigram index serves leading-wildcard ILIKE patterns natively, turning the search into an O(log n + matches) lookup.

**Confirm the index exists:**

```bash
psql -d aveloxis -c "\\d aveloxis_data.repos" | grep -i trgm
```

Expected, a line like this one. The operator class is shown with its schema (`aveloxis_data.gin_trgm_ops` here) when the schema that holds the `pg_trgm` extension is not on your session's search path, and as plain `gin_trgm_ops` when it is:

```text
"idx_repos_owner_name_trgm" gin (((repo_owner || '/'::text) || repo_name) aveloxis_data.gin_trgm_ops)
```

If the index is missing, look for one of the three warnings below in the output of the process that ran the migration. After an upgrade that is `aveloxis migrate`, which writes them to its terminal: `aveloxis serve` skips the migration when the database is already at its version. Serve's log (`~/.aveloxis/aveloxis.log` under `aveloxis start`) holds them only when serve ran the migration itself (a new installation, or a database that was not at the binary's version). With `log_level` set to `error`, a warning is not written at all.

- `failed to create pg_trgm extension`. Read the `error=` part of that line, not the `hint=` part after it: the hint repeats the phrases of several cases, so a search of the whole line matches them whatever the error was. The log escapes the double quotes inside the error (`extension \"pg_trgm\"`), so none of the phrases below contains one:
  - `is not available` (PostgreSQL 15 and later) means the database server did not find the extension's files. If they are not installed, install your distribution's PostgreSQL contrib package on the database host. PostgreSQL 18 gives the same message when the files are installed and it cannot find them: its `extension_control_path` setting (a superuser reads it with `SHOW extension_control_path;`) leaves out their directory, or the server's user cannot search that directory.
  - `could not open extension control file` is followed by the file's name and then the reason it could not be opened. `No such file or directory` (how PostgreSQL 14 reports a missing extension) means the files are missing: install the contrib package as above. `Permission denied` means the server's user is not allowed to read the file: check the ownership and permissions of the file and of the directories above it on the database host. Any other reason is a problem on the database host that the reason names.
  - `permission denied to create extension` means Aveloxis's role cannot create it. `pg_trgm` is a trusted extension, so the `CREATE` privilege on the database is enough: grant it (`GRANT CREATE ON DATABASE aveloxis TO aveloxis;`, with your database and role names), or have a superuser run `CREATE EXTENSION pg_trgm;` in the database once. The extension then goes into the schema that superuser's session creates objects in, usually `public`. If Aveloxis's role may not use that schema, the next migrate fails with `permission denied for schema`, described below.
  - On a managed PostgreSQL service, the extension may also have to be allowed in the service's settings first.
  - These are not the only errors `CREATE EXTENSION` can give. For any other one, such as `no schema has been selected to create in` (the session's `search_path` names no schema that exists and that Aveloxis's role may use: on a database where `USAGE` on `public` was revoked, the message comes although `public` exists), go by the error's own text.
  - A database server whose `lc_messages` setting is not English can write these messages in its own language, and then the phrases above do not appear. The code at the end of the error is the same in every language: `is not available` carries `(SQLSTATE 0A000)`, and both permission cases carry `(SQLSTATE 42501)`, of which only the control file's message names a file (`pg_trgm.control`).
- `pg_trgm operator class gin_trgm_ops not found` (it carries a hint, not an error): `CREATE EXTENSION` reported success, and the read of the catalog found no `gin_trgm_ops` operator class in any schema. Check with `\dx` in psql that `pg_trgm` is installed in this database.
- `could not read whether the pg_trgm operator class gin_trgm_ops exists` (since 0.30.4; it carries the error): the read of the catalog failed, so the line says nothing about whether `pg_trgm` is installed, and an index that an earlier migrate built is untouched. Before 0.30.4 a failed read was reported as the warning above.

Then run `aveloxis migrate` again.

One more line about this index is an error, not a warning, and it fails the migrate:

- `schema migration error` with `step="create index idx_repos_owner_name_trgm"`, whose error says `permission denied for schema`, then the name of a schema, and ends in `(SQLSTATE 42501)`. The extension is installed, in a schema that Aveloxis's role may not use. The index is built with the operator class of that schema, and the role needs `USAGE` on the schema to name it. This is what happens on a database where `USAGE` on `public` was revoked, once a superuser has run `CREATE EXTENSION pg_trgm;` there as advised above. The three warnings above do not appear. Have a superuser grant it (`GRANT USAGE ON SCHEMA public TO aveloxis;`, with the schema the error names and your role name) and run `aveloxis migrate` again. Until then every `aveloxis migrate` fails at this step. A migrate that fails does not record the database as migrated, so after an upgrade `aveloxis serve` refuses to start.

`aveloxis data-verify` reports the index as well (since 0.30.4). Its check `repository search index` is a WARN when the index is missing or INVALID. A missing index does not fail the run: the index serves the search and nothing else. An INVALID one also fails the `invalid indexes` check, as any INVALID index does; the next migrate drops it and builds it again.

---

## /api/queue endpoint slow or returns huge JSON

**Symptom:** Calling `GET /api/queue` directly (curl, scripts, dashboard JavaScript polling) returns a multi-megabyte JSON payload and takes seconds. At 100K repos, the response size starves any client that polls it.

**Cause:** Pre-v0.18.30, `/api/queue` called `ListQueue(ctx)` which is unbounded — every row in the collection queue dumped to JSON on every request.

**Solution (v0.18.30):** `/api/queue` now mirrors the dashboard's pagination contract. Accepts `?page=N&page_size=M&q=search` with the same `parsePageParams` helper used by `handleDashboard`. Default page size is 100, capped at 500. Response envelope is now:

```jsonc
{
  "total": 100000,
  "page": 1,
  "page_size": 100,
  "jobs": [ /* paginated rows */ ]
}
```

Update any external tooling polling `/api/queue` to consume this envelope and to paginate with `?page=` instead of expecting all rows. The pre-v0.18.30 array-only response shape is gone.

---

## Token invalidation (401 vs 403)

### HTTP 401 Bad Credentials

**Symptom:** Log shows `API key 401 — treating as transient, key not quarantined`, then `API key quarantined after consecutive 401s (will auto-recover)`, then at ERROR `API key quarantined after repeated 401s — verify the token is valid`, and for a dead token `API key sidelined until restart`.

**Cause:** Either the token is invalid, expired or revoked, or the forge is rejecting valid tokens for a while (GitHub's authentication has done that for hours at a time). Aveloxis tells the two apart by what the other keys are doing:

- One 401 changes nothing. Three in a row with no success between them rest ("quarantine") the key: 1 minute the first time, then 2, 4, 8, 16 and 30 minutes for each further time in the life of the process. A successful request clears the run of three; it does not shorten the next rest. A 401 that arrives while the key is already resting (the answer to a request that was in flight) counts for nothing.
- Since 0.29.146, a key is **sidelined until the process restarts** when it has come back from 5 rests still refused, with no success of its own between them, and during each of those rests most of the pool's other keys worked cleanly: a successful request and no 401. For a key never quarantined before, those are the rests of 1, 2, 4, 8 and 16 minutes: 31 minutes at the soonest. Most other keys working cleanly is what shows the forge's authentication was sound and this token was refused anyway.
- When the other keys were refused too, or fewer than most of them made a successful request during the rest, that rest does not count (and does not undo the ones that did): keys failing together is an incident at the forge, and nothing is sidelined however long it lasts. For the same reason a pool's only key, or its last working one, is never sidelined, a dead key on a pool whose keys are mostly resting on spent rate-limit budgets is sidelined later than 31 minutes, and while a pool has more dead keys than working ones (a batch of tokens that expired together) none is sidelined: they are rested and retried as before, and the log names each.
- One case cannot be told from a dead token: a forge that refuses some valid tokens for more than half an hour while most of the pool works. Those keys are sidelined; a restart brings them back.
- A token listed more than once (in the config file, in `worker_oauth`, or in both) is one key: the pool keeps the first listing and logs `duplicate API keys ignored` at WARN with the number dropped and each such token's `token_hashes` entry. Before 0.29.146 each listing was a key of its own, with its own budget count for the forge's one.

Before 0.29.146 a dead token was rested and retried for as long as the process ran.

**Which key it is:** since 0.29.146 every log line about a key carries `key=` next to `token_hash=`: the table, `oauth_id` and name of its row (`key="aveloxis_ops.worker_oauth oauth_id=17 name=\"ops\""`), or its place in the config file (`key="config file github.api_keys[2]"`, counted from 0). On an older release, find the row from the eight hex digits after `#` in `token_hash`:

```sql
SELECT oauth_id, name, platform, created_at
FROM aveloxis_ops.worker_oauth
WHERE left(encode(sha256(convert_to(access_token, 'UTF8')), 'hex'), 8) = '51e017d7';
```

**Solution:**
- Check the token on GitHub or GitLab. If it is revoked or expired, remove its row (`DELETE FROM aveloxis_ops.worker_oauth WHERE oauth_id = 17;` with the id from the log line) or its entry in the config file, and add its replacement:

```bash
aveloxis add-key ghp_new_token --platform github
```

- Restart `aveloxis serve`: keys are read at startup. A sidelined key is tried again after a restart and, if it is still dead, sidelined again after its next five rests, so removing it is what ends the log lines. Until then the five-minute `key pool summary` line counts it in `keys_sidelined` and names it in `sidelined_keys` (for a GitLab key, the line `GitLab key pool: sidelined keys`).

### HTTP 403 Forbidden / Rate Limited

**Symptom:** Log shows `403 rate limit exceeded` or `403 forbidden`.

**Cause:** The token's rate limit is exhausted, or the token lacks required scopes.

**Solution:**
- Rate limit exhaustion is handled automatically. The key is skipped until its reset window.
- If you see persistent 403 errors, check the token's scopes. GitHub tokens need `repo` or `public_repo` scope. GitLab tokens need `read_api`.

### `rate limit exhausted` repeats for one key while other keys have budget

**Symptom:** Many `rate limit exhausted` lines carry the same `token_hash`
(`token_prefix` before 0.29.70),
often the same URL several times in a row. Collection steps fail with
`exhausted 10 retries … transient`.

**Cause (fixed in v0.29.55):** the key pool kept one tracked window per key
and ignored a refusal whose reset was earlier than that window, so it kept
leasing the refused key. Since v0.29.55 a refusal benches the key for every
collector until its reset second has passed (since 0.30.4; until the reset
itself before), and the collector immediately takes
another key (see [Key pool contract](../architecture/platform-layer.md#key-pool-contract)).
On the REST client, a refusal the pool benched for the request's own budget
(`core`, or `search` on a `/search/` request) logs `rotating_to_another_key=true`,
and the same key should not repeat for the same URL. A refusal on any other
resource, or on a budget that does not match the request, logs
`rotating_to_another_key=false` with a `wait` until its reset second has passed. GraphQL refusals log
`graphql rate limit exhausted` (no such field) and rotate the same way.

**What the pool believed (since 0.30.4):** each `rate limit exhausted` line
ends with `tracked_remaining` and `tracked_reset`, the balance and the reset
(epoch seconds, like `reset`; the three GraphQL lines write their `reset` as a time) the pool held for that key and that `resource`
just before the refusal, and `tracked_reset_delta_seconds`, the line's
`reset` minus `tracked_reset`. A negative difference next to a high
`tracked_remaining` is a key refused on one window while the pool tracked a
later one and counted the key as nearly full. `0` means the pool was
tracking the window that refused. `-1` after an earlier refusal of the same
window means the same: a refused key is held until one second after the
reset its refusal named, and that later second is what the pool then holds
as the window's end. What is not known is left out, never
written as 0: a `search` refusal, or one on a resource the pool keeps no
balance for, carries none of the three; a key with no tracked window carries
`tracked_remaining` alone; a refusal that names no reset carries no
difference. `graphql rate limit exhausted` and `graphql in-body rate limit`
carry the same three fields for the budget GraphQL requests are leased from
(`graphql` on GitHub, where `tracked_remaining` already has one point taken
off for the refused request; the one budget on GitLab). There they are left
out for a refusal that does not name that budget.

**Checking key budgets:** read the response headers, not `GET /rate_limit`.
GitHub recommends the headers. On 2026-09-17, for the same token,
`/rate_limit` reported an unused budget while its response headers showed
hundreds of calls used. `scripts/check-keys.sh` reads `/rate_limit`, so a
`5000 / 5000` row there does not prove a key is unused. Since 0.29.70 it
names each key by the same `token_hash` the logs use, so a row matches a
log line directly. The 5-minute
`key pool summary` line reports `refused_core_now`, `refused_graphql_now`,
`refused_search_now` and `refusals_lifetime` next to the tracked
`core_remaining_*` balances.

### Observation lines added in 0.29.70

These only report; nothing acts on them.

- **`collection slots`** (INFO, with every key pool summary): how many jobs
  are running (`active`), the oldest one's `oldest_repo_id`, `oldest_phase`
  and `oldest_age`, and a `per_phase` count. A job stuck in one phase for
  hours shows up here before its own completion line exists.
- **`key pool reset agreement`** (INFO, with every key pool summary): for
  each bucket (`core`, `graphql`), how many responses reported a rate-limit
  reset `earlier` than, `equal` to or `later` than the window the pool was
  tracking, or had no tracked window (`untracked`), plus the endpoints that
  disagreed. A response counted as `earlier` did not update the tracked
  balance. Since 0.30.4, `earlier` and `later` are each split by how far the
  reset was from the tracked one: `earlier_near` and `later_near` count the
  resets within `near_within` (2 seconds) of it, `earlier_far` and
  `later_far` the ones further away. A reset within two seconds of the
  tracked one is counted as the same window read twice (the header is a
  whole second); one further away is another window. Near or far, an
  `earlier` response did not update the tracked balance. `earlier` and
  `later` are still the totals, and each entry of `disagreeing_endpoints`
  lists its `earlier_far` and `later_far` after them. It is the data needed
  before the pool's window model changes.
- **`transaction-ID status`** (INFO, hourly): `frozen_xid_age` (the age
  of the database's `datfrozenxid`), `autovacuum_freeze_max_age`,
  `pct_of_freeze_max_age` and the current transaction ID. A percentage climbing toward
  100 means anti-wraparound vacuums are due.
- **Commit resolution's completion line** now carries `duration`,
  `backfill_duration` (the author-ID backfill, which ran for over an hour
  on large repositories), `search_attempts` and `search_time`. Since 0.30.5
  it also carries `unresolved_cached`, `addresses_stamped`, `lookup_no_link`,
  `lookup_not_found`, `lookup_unrecognised` and `unresolved_record_failed`:
  see [A commit author with a GitHub account stays unresolved](#a-commit-author-with-a-github-account-stays-unresolved).
- **`response size high-water mark`** (INFO, since 0.29.71): one line each
  time a data response is larger than any earlier one from the same source
  (`source`: `github-rest`, `gitlab-rest`, `github-graphql`,
  `gitlab-graphql`, `registry`, `osv-batch`, `osv-detail`, `ponymail`,
  `ponymail-mbox`, `depsdev`, `ecosystems`, `jira`, `oauth-github-user`,
  `oauth-gitlab-user`, the importers), with `bytes`, `previous_max` and the
  redacted `url`. Only successful (200) answers count. Data responses have no
  size limit; these lines are how the largest ones are measured. A line
  appears only when a new maximum is set: a handful per source in practice,
  one per request only if a source's sizes keep rising.
- **Scorecard's attempt line** carries `lent_tokens`: the `token_hash` of
  each key lent to that run. Since 0.30.4 it also carries `rate_limit_waits`:
  how many lines scorecard itself wrote announcing a wait on a GitHub rate
  limit during that attempt (`Rate limit exceeded. Waiting ... to retry...`
  or `Retry-After header set. Waiting ... to retry...`). `timed_out=true`
  with `rate_limit_waits` above 0 is an attempt that slept out a limit on a
  lent key. See [Rate-limit waits inside scorecard](collection-pipeline.md#rate-limit-waits-inside-scorecard).
- **Keys are named by `token_hash`** (0.29.70; it replaces `token_prefix`,
  which showed the first 8 characters of the token): the token's public
  type (`ghp_`, `github_pat_`, `glpat-`, …), `#`, and the first 8 hex
  digits of its SHA-256 — no character of the secret. To find which key a
  log line names, hash the token you hold:
  `printf '%s' "$TOKEN" | shasum -a 256 | cut -c1-8`.
- **`forge notice recorded`** (INFO): a forge's own message about a
  blocked or disabled repository was stored; the repository page shows it.

---

## FK constraint violations

**Symptom:** Log shows `violates foreign key constraint` warnings during processing.

**Cause:** Leftover staging data references entities that no longer exist, or processing order was interrupted.

**Solution:**

1. Stop the running instance:
   ```bash
   aveloxis stop
   ```

2. Check if there is leftover staging data:
   ```sql
   SELECT entity_type, COUNT(*)
   FROM aveloxis_ops.staging
   GROUP BY entity_type;
   ```

3. Restart. Leftover staging data is processed on startup, in the background, so nothing needs clearing:
   ```bash
   aveloxis serve --workers 4 --monitor 127.0.0.1:5555
   ```

```{warning}
Do not truncate `aveloxis_ops.staging` as a routine step. It holds data that was fetched from the API but not yet processed into the relational tables, and truncating it discards that data. As a last resort, when the same staged rows keep failing after a restart, `TRUNCATE aveloxis_ops.staging;` (with serve stopped) removes them. The next collection of each affected repository fetches the data again.
```

---

## "No API keys configured" / Startup failure

**Symptom:** `aveloxis serve` or `aveloxis collect` exits immediately with `"no API keys configured for any platform"`.

**Cause:** No API tokens were found in the database or config file. Aveloxis requires at least one GitHub or GitLab token to function.

**Solution:**

1. Add a token via the CLI:
   ```bash
   aveloxis add-key ghp_your_github_token --platform github
   aveloxis add-key glpat-your_gitlab_token --platform gitlab
   ```

2. Or add tokens directly to `aveloxis.json`:
   ```json
   {
     "github": { "api_keys": ["ghp_token1", "ghp_token2"] },
     "gitlab": { "api_keys": ["glpat-token1"] }
   }
   ```

3. Restart:
   ```bash
   aveloxis serve --workers 4
   ```

```{note}
If only GitHub tokens are configured, GitLab repos will not be collected (and vice versa). You will see a warning in the log: `"no GitLab API keys configured — GitLab repos will not be collected"`.
```

---

## "Commit resolution FAILED"

**Symptom:** Log shows `level=ERROR msg="commit resolution FAILED (no API keys available — most commits unresolved)"` with a large `key_exhausted` count.

**Cause:** The commit resolver needs GitHub API keys to resolve git commit emails to GitHub usernames. If the key pool is empty or all keys have been invalidated, the resolver cannot make API calls and aborts early.

**Solution:**

1. Check that you have valid API keys:
   ```bash
   # Look for key loading at startup
   grep "loaded.*keys" aveloxis.log
   ```

2. If no keys were loaded, see the "No API keys configured" section above.

3. If keys were loaded but all were invalidated, check for `"API key invalidated"` messages in the log. This usually means the tokens have been revoked or expired on GitHub.

4. The resolver uses noreply-email parsing and database lookups before making API calls, so it can still resolve many commits without API access. The `key_exhausted` count shows how many commits could not be resolved due to missing keys.

---

## A commit author with a GitHub account stays unresolved

**Symptom:** A commit's `cmt_author_platform_username` is empty although you know its author has a GitHub account. Or, after the upgrade to 0.30.5, the `commit resolution complete` line shows a lower `api`, a higher `unresolved`, and higher `search_attempts` and `search_time` than before.

**What the resolver does.** For each unresolved commit of a GitHub repository, the commit resolver first tries what costs no request: the GitHub noreply address format, then the contributor tables. Then it asks GitHub about the commit (the commit lookup), and then searches GitHub for the address. [Contributor resolution, R12](../architecture/contributor-resolution.md#r12-commit-author-resolution-chain-order) has the full order. Two rules of 0.30.5 explain most of what you see:

- **Only the account linked to the commit's author is taken.** Until 0.30.5, when GitHub named no account for the author, the resolver took the committer's account, if GitHub named one. The committer is the account that applied the commit: the account GitHub commits web edits and merges with, a mirror bot, a maintainer who applied a patch. Such a commit looked resolved and was credited to the wrong account. It now goes on to the searches, and stays unresolved when they find no one. Commits credited that way before the upgrade are not changed by it.
- **An address GitHub has no account for is held for 30 days.** When the commit lookup answers that no account is linked to the author, and the searches find no one for the address (or GitHub answers that the address cannot be searched), the resolver stores the time in `aveloxis_data.unresolved_commit_emails.last_tried_at`. While that time is less than 30 days old, a collection asks GitHub nothing about the address. The contributor tables are still read first at every collection. They are compared with the address exactly as the commit spells it, letter case included; the hold ignores letter case.

**Causes, and what to read for each:**

1. **GitHub does not link the address to the account.** The author has an account, but the address on the commit is not linked to it on GitHub. The commit lookup then names no author, and the run counts it under `lookup_no_link`. Linking an address to an account is done on GitHub, by the owner of the account. Aveloxis cannot do it.
2. **The address is held.** GitHub answered "no account" within the last 30 days, and the author linked the address after that. The commit is counted under `unresolved_cached`. It is asked about again at the first collection, after the hold ends, of a repository that still has an unresolved commit of the address. No command or setting ends a hold early. This query shows the row of one address. It only reads:

   ```sql
   SELECT email,
          data_collection_date AS first_seen,
          last_tried_at,
          last_tried_at > now() - interval '30 days' AS held
     FROM aveloxis_data.unresolved_commit_emails
    WHERE lower(email) = lower('ann@example.org');
   ```

   No row: no collection has recorded the address as unresolved. A row with an empty `last_tried_at`: the address is not held. A collection that meets an unresolved commit of it asks GitHub again, unless the address is an automated sender's, which is never asked about.
3. **GitHub would not serve the commit.** There are three shapes, and none says anything about the address, so none starts a hold:
   - the commit lookup answered 404: counted under `lookup_not_found`, and the searches still run;
   - the commit lookup answered 422: an error, counted under `errors` with a `failed to resolve commit` WARN, and no search is run. Fifty in a row stop the run: see [Commit resolution stops after fifty 422 answers](#commit-resolution-stops-after-fifty-422-answers);
   - the commit is no longer on the default branch: counted under `not_on_default_branch`. The run lists the branch only after one of its commits has answered 422. From then on such a commit costs no request; until then each one costs its lookup.
4. **A search was refused.** GitHub refused the search with a status that is an answer but is not about the address, for example a plain 403 or a 404. The resolver takes that as "no match" for the run. It logs no WARN and counts no error: the commit is counted under `unresolved`, and nothing is added to `addresses_stamped`. At `log_level` `debug` the line `commit author email search gave a definitive no-match` names the address and the error. The address is asked about again at the next collection.
5. **A request failed without an answer.** A rate limit, a transport failure or a server error is counted under `errors`, with a `failed to resolve commit` WARN. After a search fails that way, the address's further commits in the run are counted under `transient_skipped` and no search is sent for them. The commits are tried again at the next collection.
6. **The repository is not a GitHub repository.** The commit resolver runs for GitHub repositories only. Commits of GitLab repositories and of other git hosts keep the author name and address from the git log.

**The fields of `commit resolution complete` that 0.30.5 added:**

| Field | Meaning |
|---|---|
| `unresolved_cached` | Unresolved commits that were not asked about because their address is held. A part of `unresolved`, not a count beside it |
| `addresses_stamped` | Addresses this run started a hold for |
| `lookup_no_link` | Commit lookups that answered with no account linked to the author |
| `lookup_not_found` | Commit lookups that answered 404 |
| `lookup_unrecognised` | Commit lookups whose answer was not the commit asked about. GitHub does not answer in this shape; a proxy in front of it may. Such an answer never starts a hold |
| `unresolved_record_failed` | Addresses whose write to `unresolved_commit_emails` failed in this run |

`api` counts only answers that named the author's account, so it is lower after the upgrade than before. `search_attempts` and `search_time` are higher: a commit that used to end at the commit lookup, credited to its committer, now goes on to the searches, one or two requests the first time a run meets its address, until the address is held. The rise is largest at the first collection of a long history.

**The first collection after the upgrade.** No address is held yet, so unresolved addresses are asked about as they were before the upgrade. From then on the addresses a run stamped are counted under `unresolved_cached` and cost no request until their holds end. An address that was not stamped, because its commit answered 404 or its search was refused or failed, is asked about at every collection as before.

**The short line.** The caller logs a second line with the message `commit resolution complete`: `resolved_api`, `resolved_noreply`, `unresolved` and `unresolved_cached`, and under `serve` `repo_id`. It is logged at INFO with that message even after the long line said `commit resolution FAILED (...)`, and it is the only line, with every count 0, for a repository with no unresolved commit. The long line is the one that carries `total`.

**`commit resolution: unresolved addresses could not be recorded; each is asked about again at the next collection`** (WARN, at most one per run, with `failed` and `first_error`): a write to `unresolved_commit_emails` failed. The run goes on and the commits are handled as usual. The addresses whose write failed are not held, so they are asked about again at the next collection. Read `first_error` for the cause.

**`commit resolution failed`** (WARN, under `serve`) **with an error that starts `loading the unresolved-address state`:** the run could not read `unresolved_commit_emails`, and ended before it asked GitHub anything. The next collection tries again. Read the rest of the error for the database's reason. Under `aveloxis collect` there is no such WARN: the same failure is one of the repository's errors, and starts `commit resolution: loading the unresolved-address state`.

---

## Commit resolution stops after fifty 422 answers

**Symptom:** The log shows the ERROR `commit resolution aborted: commits do not belong to this repo`, with `repo_id`, `owner`, `repo`, `consecutive_422`, `remaining` and `hint`. Or it shows many `failed to resolve commit` WARNs for one repository at every collection, whose `error` is a 422, and the `commit resolution complete` line has a high `errors`.

**What it is.** GitHub answered 422 to the commit lookup: it refused the commit hash for this repository. For each such commit the resolver logs the WARN, counts the commit under `errors`, and runs no search. When 50 commits in a row answer 422, the resolver takes the clone's commits to be another repository's, logs the ERROR, counts the commits it did not reach under `errors`, and stops asking. The `hint` field says `the bare clone may be stale — delete the clone dir and re-collect`.

**Rewritten history is told apart.** After the first 422 of a run the resolver lists the default branch of the repository's bare clone, once. A commit that is not on it is counted under `not_on_default_branch`, with no WARN, and does not count toward the fifty. Its rows are kept. If the listing fails, the run logs `commit resolution: listing the default branch failed — commits not on it cannot be told apart this run`, and every 422 counts.

**Why the stop may not come.** The fifty must be in a row. Any commit the run handles without an error starts the count again: one that is resolved, one that ends unresolved, one answered from the run's cache, and one whose address is held. Any error that is not a 422 starts it again too. Two cases follow.

- **A clone that is only partly out of date.** Commits that answer 422 stand between commits that are handled. Unless fifty of them stand in a row, the run does not reach the stop, and each such commit costs one lookup and one WARN at every collection. 0.30.4 behaved the same.
- **A clone that is wholly out of date and has commits of held addresses.** This case is new in 0.30.5. A held commit makes no request and still starts the count again. 0.30.4 looked such a commit up, and its 422 counted. So a clone that 0.30.4 stopped at fifty can go on in 0.30.5 when commits of held addresses stand fewer than fifty apart in it: every commit that is not held costs one lookup and one WARN at every collection, and the ERROR is not logged.

**What to do.** Read `consecutive_422` and `errors` on the lines above, and the `error` of the WARNs. If the commits are not this repository's, follow the `hint`: delete the repository's clone directory and collect the repository again.

---

## The migrate skipped the unresolved-address index

**Symptom:** `aveloxis migrate` logs one of the three WARN lines below, or `aveloxis data-verify` reports a WARN for `unresolved-address index`.

Since 0.30.5 the migrate removes duplicate rows from `aveloxis_data.unresolved_commit_emails` and then builds the unique index `uq_unresolved_commit_emails_email_lower` on `lower(email)`. The index keeps the table at one row per address, compared without letter case. In three cases the migrate cannot build it. Each time it logs a WARN, leaves no index of that name, and still succeeds.

**What the missing index costs.** The commit resolver works without it, and so does the 30-day hold. Two things differ: the table can again receive two rows for one address (the next migrate removes the extra row), and reads of the table by address are not served by an index.

| WARN | Cause | What to do |
|---|---|---|
| `duplicate addresses remain in unresolved_commit_emails; skipping its unique index (the commit resolver works without it)`, with `duplicate_groups` | A row was written to the table between the migrate's removal of duplicates and its check | Stop every aveloxis process and migrate again |
| `a duplicate address appeared in unresolved_commit_emails while its unique index was being built; skipping the index (the commit resolver works without it)`, with PostgreSQL's `error` | The same, a moment later: the build itself met the duplicate | Stop every aveloxis process and migrate again |
| `an address in unresolved_commit_emails is too long to index; skipping its unique index (the commit resolver works without it)`, with PostgreSQL's `error` | A stored address is too long to be an index entry. Migrating again does not help while the row is there | Remove the row by hand, as below, then migrate again |

Each WARN carries a `hint` field with the advice for its case. To migrate again, stop every aveloxis process and follow the steps `aveloxis deploy-checklist --pending` prints. When it prints no migrate step, run `aveloxis migrate --skip-views`. With every process stopped, nothing writes a duplicate during the migrate.

**An address too long to index.** PostgreSQL decides what is too long, and it compresses an index entry before it measures it. So the row at fault is among the longest addresses, and is not always the longest one. There can be more than one. This query lists the longest. It only reads:

```sql
SELECT email_unresolved_id, octet_length(lower(email)) AS bytes
  FROM aveloxis_data.unresolved_commit_emails
 ORDER BY octet_length(lower(email)) DESC
 LIMIT 5;
```

Delete one such row by its `email_unresolved_id`, migrate, and repeat while the warning returns. Nothing else is lost with the row: it records one address that resolved to no account.

Once the index is built, the table cannot store an address that long. A collection that meets one counts it under `unresolved_record_failed`, logs the `unresolved addresses could not be recorded` WARN, and asks GitHub about the address again at every collection.

**What `aveloxis data-verify` says.** The check `unresolved-address index` is OK when the index is valid, and a WARN otherwise. A WARN does not fail the battery.

- **Missing.** This is what the three WARNs above leave. The text names both remedies, because the check cannot tell which case left the index out; the migrate's own WARN can.
- **INVALID.** This is not one of the three cases: each of them drops what its build left. An INVALID index of this name comes from a build that failed for another reason or was stopped, from a drop that failed, from a build run by hand, or from a build that is still running. The text says to stop every aveloxis process and migrate again; the next migrate drops the INVALID index and builds it. Two other checks say which it is. `invalid indexes`, a FAIL, lists an INVALID index that no running build is working on. `index builds in progress`, a WARN, lists one whose build is still running: wait for it and run `data-verify` again.

**Any other failure of this migrate step fails the migrate**, with an ERROR `schema migration error`. Its `step` field names the part that failed:

- `add column aveloxis_data.unresolved_commit_emails.last_tried_at (TIMESTAMPTZ)`: the column could not be added. Nothing after it was tried;
- a text that starts `unresolved_commit_emails: one row per address` and ends with the part (for example `: dedup`): the removal of duplicates, or a catalog read or a drop around it;
- `create index uq_unresolved_commit_emails_email_lower`: the build failed for a reason that is not one of the three above;
- `analyze for index uq_unresolved_commit_emails_email_lower`: the index is built. The migrate then analyzes the table when the index's expression has no statistics yet, and that `ANALYZE`, or the catalog read before it, failed.

Fix the cause the `error` field gives, and migrate again.

---

## "No data collected"

**Symptom:** A repo completes collection but shows zero issues, PRs, and commits.

**Causes:**
- No API keys loaded (see above) — the staged collection returns 0 items when the key pool is empty
- Authentication failure (token not valid for this repo)
- The repo has no issues, PRs or releases and its clone could not prove it empty (since v0.29.62 a repository whose default branch has no commits completes as collected, with zero data, instead of failing)
- The repo is private and the token does not have access

**Solution:**
1. First check if keys loaded successfully at startup:
   ```bash
   grep "loaded.*keys" aveloxis.log
   ```
2. Check logs at DEBUG level for the specific repo:
   ```bash
   # In aveloxis.json, set "log_level": "debug"
   ```
3. Verify the token has access:
   ```bash
   curl -H "Authorization: token ghp_your_token" \
     https://api.github.com/repos/owner/repo
   ```
4. If the repo is private, ensure the token has `repo` scope (not just `public_repo`).

---

## `unsupported Unicode escape sequence (SQLSTATE 22P05)`

**Symptom:** Logs show `flushing staging batch (500 rows): ERROR: unsupported Unicode escape sequence (SQLSTATE 22P05)` and an entire batch of staged rows fails to flush.

**Cause (pre-v0.16.8):** PostgreSQL JSONB columns reject `\u0000` escapes. GitHub and GitLab API responses occasionally include NUL bytes in text fields (bot-generated review comments, binary content echoed into diffs, malformed webhook payloads). A single poisoned row in a 500-row batch killed the whole flush.

**Fix (v0.16.8+):** `db.StagingWriter.Stage` now scrubs `\u0000` from marshaled JSON before queuing the insert (`db.sanitizeJSONForJSONB`). The scrubber is a no-op on clean payloads (zero overhead) and drops the escape when present — NUL has no semantic value in any field we stage.

No operator action needed; the fix is automatic after upgrading and restarting `aveloxis serve`.

---

## "Pull requests / contributors / events: not found" or "forbidden"

**Symptom:** Collection fails for certain repos with log lines like:

```
contributors: not found: https://api.github.com/repos/owner/name/contributors?per_page=100
pull requests: not found: https://api.github.com/repos/owner/name/pulls?state=all...
pull requests: forbidden: https://gitlab.com/api/v4/projects/group%2Fname/merge_requests?...
```

**Cause (pre-v0.16.8):** Any 404 or 403 on a per-phase endpoint appended an entry to `result.Errors`, which `buildOutcome` translated into `success=false`. Common triggers:

- Repo has issues or PRs disabled in its settings (`/issues` or `/pulls` return 404).
- Repo was deleted or transferred after it was queued.
- GitLab project is private and the token lacks access (`403 Forbidden` on `/merge_requests`).
- GitHub token doesn't have `repo` scope for a private repo (403 on `/contributors`).

**Fix (v0.16.8+):** `collector.isOptionalEndpointSkip(err)` checks `errors.Is(err, platform.ErrNotFound)` and `errors.Is(err, platform.ErrForbidden)`. Every phase in the staged collector now routes through it. A 404 or 403 on the FIRST page logs one info line (`skipping <phase> endpoint owner=... repo=... reason=...`) and breaks out of that phase cleanly — the rest of the collection proceeds. The job is only marked failed on *other* errors (rate-limit exhaustion, auth failure, network problems, DB errors). Since 0.30.3 a 404, 410, 409 or 451 on the second or a later page is one of those: the listing is incomplete (`listing truncated`), not an endpoint the repository lacks. A 403 on a later page still ends that listing as a first-page 403 does (the same `skipping <phase> endpoint` line, though that phase was partly listed), and also logs a WARN whose error names the key (`a later page of a listing answered 403`).

If you see these repos repeatedly skipping an endpoint, check:

```sql
-- Is the repo deleted/moved? Check recent prelim runs.
SELECT repo_id, repo_git, repo_archived, data_collection_date
FROM aveloxis_data.repos WHERE repo_git LIKE '%owner/name%';
```

To verify the token scope on GitHub:

```bash
curl -sI -H "Authorization: token $TOKEN" https://api.github.com/user | grep -i x-oauth-scopes
```

---

## Gap-filled historical issues/PRs have no comments

**Symptom:** A repo shows correct issue and PR counts (metadata and gathered match after v0.16.11), but `aveloxis_data.messages` has few or no rows for those items. Especially noticeable for repos whose first-ever collection happened after v0.16.11 landed — gap fill brought in the parent rows, but comments on items older than `days_until_recollect` never materialize.

**Cause (pre-v0.16.12):** Main-path `StagedCollector.collectMessages` calls repo-wide, since-filtered comment endpoints. On the first collection `since = zero` so everything comes through. On subsequent incremental cycles `since = now - days_until_recollect`, which only captures comments modified inside that window. Gap fill (`fillIssueGaps` / `fillPRGaps`) and open-item refresh (`refreshIssues` / `refreshPRs`) fetched the parent issue/PR and its labels/assignees/reviewers/reviews — but never called any per-item comment endpoint. The result: comments on backfilled historical items were permanently missing.

**Fix (v0.16.12+):** Three new methods on `platform.Client`:

- `ListCommentsForIssue(ctx, owner, repo, issueNumber)`
- `ListCommentsForPR(ctx, owner, repo, prNumber)`
- `ListReviewCommentsForPR(ctx, owner, repo, prNumber)`

Each of the four collector functions now calls the appropriate method(s) per item right after staging the parent, wraps errors in `isOptionalEndpointSkip`, and stages results as `EntityMessage` / `EntityReviewComment`. GitHub and GitLab both covered.

Diagnostic queries:

```sql
-- How many comments per issue / PR for a specific repo?
SELECT
  'issue' AS kind, i.issue_number AS num,
  (SELECT COUNT(*) FROM aveloxis_data.issue_message_ref imr WHERE imr.issue_id = i.issue_id) AS comments
FROM aveloxis_data.issues i
WHERE i.repo_id = <id>
ORDER BY num
LIMIT 50;

-- Which repos have issues/PRs but disproportionately few messages?
-- (Rough heuristic: fewer than 0.5 comments per issue+PR.)
SELECT r.repo_id, r.repo_owner || '/' || r.repo_name AS repo,
       (SELECT COUNT(*) FROM aveloxis_data.issues i WHERE i.repo_id = r.repo_id) AS issues,
       (SELECT COUNT(*) FROM aveloxis_data.pull_requests p WHERE p.repo_id = r.repo_id) AS prs,
       (SELECT COUNT(*) FROM aveloxis_data.messages m WHERE m.repo_id = r.repo_id) AS messages
FROM aveloxis_data.repos r
WHERE r.repo_archived = FALSE
  AND EXISTS (SELECT 1 FROM aveloxis_data.issues WHERE repo_id = r.repo_id)
HAVING ... ;  -- filter as needed
```

To backfill after upgrading: boost an affected repo with `aveloxis prioritize <url>`. The next cycle's gap fill and open-item refresh will run under the new code path and stage comments.

---

## Gap-fill failure on large repos persists across multiple cycles

**Symptom (pre-v0.20.5):** A repo with a non-trivial PR backlog
(e.g. `microsoft/WSL2-Linux-Kernel`, `Azure/azure-sdk-for-java`,
`SAP/project-foxhound`) shows a stable gap between gathered and
metadata PR counts that does not close even after many daily
cycles. Logs show repeated `gap fill aborting on non-skippable
PR batch error ... graphql PR batch: graphql: exhausted 10
retries for https://api.github.com/graphql` lines for the same
repo on consecutive days. `aveloxis_ops.collection_queue.last_error`
is NULL and `force_full_collect` is FALSE for the affected rows.

**Cause:** `Scheduler.runJob` captured the gap-fill error in a
block-local variable, logged a WARN, and dropped it. The
force-full auto-flag (which exists precisely for this error
class — since 0.29.71 it is typed: the error wraps the PR-batch
failure, which the gap-fill error does too) was unreachable
because `outcome.errMsg` stayed empty. The repo went back into
incremental cadence, where the next pass collected only PRs
updated in the last cooldown window — historical missing PRs
remained outside that window forever, and gap fill kept retrying
the same large batch with the same flaky network conditions.

**Fix (v0.20.5):** Two parts in one release.

1. `runJob` hoists `gapFillErr` to function scope and passes it
   into a new 5-argument `buildOutcome(..., gapFillErr)`.
   `buildOutcome` records it as `outcome.errMsg` when the main
   collection succeeded, which arms the force-full flag
   (`SetForceFullCollect(true)`). The next
   cycle for that repo runs `since=zero`, which collects all PRs
   via the main path instead of going through gap fill.
2. An idempotent migration step backfills `force_full_collect =
   TRUE` for all queue rows whose `last_prs` is below 95% of the
   latest `repo_info.pr_count`. Repos already stuck in the pre-fix
   state recover on the cycle after `aveloxis migrate` runs,
   without operator intervention.

Diagnostic queries:

```sql
-- Currently-affected repos: gap exceeds threshold, flag not yet set.
SELECT r.repo_owner || '/' || r.repo_name AS repo,
       q.last_prs,
       ri.pr_count AS metadata_prs,
       round((1.0 - q.last_prs::numeric / NULLIF(ri.pr_count, 0)) * 100, 1) AS gap_pct
FROM aveloxis_ops.collection_queue q
JOIN aveloxis_data.repos r ON r.repo_id = q.repo_id
JOIN LATERAL (
    SELECT pr_count FROM aveloxis_data.repo_info
    WHERE repo_id = q.repo_id
    ORDER BY data_collection_date DESC LIMIT 1
) ri ON true
WHERE ri.pr_count > 0
  AND q.last_prs::float / ri.pr_count::float < 0.95
  AND q.force_full_collect = FALSE
ORDER BY gap_pct DESC;

-- Repos the v0.20.5 backfill flagged (after running migrate).
SELECT r.repo_owner || '/' || r.repo_name AS repo,
       q.last_collected, q.due_at, q.last_error
FROM aveloxis_ops.collection_queue q
JOIN aveloxis_data.repos r ON r.repo_id = q.repo_id
WHERE q.force_full_collect = TRUE
ORDER BY q.due_at;
```

If you need a single repo to re-collect immediately rather than
waiting for its scheduled `due_at`:

```bash
aveloxis recollect https://github.com/owner/repo
aveloxis prioritize https://github.com/owner/repo
```

---

## Metadata shows issues/PRs but gathered count stays at 0

**Symptom:** On the monitor dashboard or web repo detail page, a repo shows non-zero metadata counts for issues and/or PRs (e.g. `Meta 40`) but gathered stays at `0` (or a tiny number like `1 / 46`) across many collection cycles. Commits are collected correctly. Logs show `"gap fill completed filled=N"` with N in the dozens or low hundreds, but `aveloxis_data.issues` and `aveloxis_data.pull_requests` have zero rows for the repo.

Examples from production: `aiidateam/kiwipy` (0/40 issues, 0/106 PRs), `coleygroup/pyscreener` (0/23, 0/27), `bandframework/taweret` (1/46, 4/114).

**Cause (pre-v0.16.11):** `StagingWriter.Stage` buffers inserts in an in-memory `pgx.Batch` and only auto-sends to Postgres when the buffer reaches `stagingFlushSize = 500`. Four callers — `collector.fillIssueGaps`, `collector.fillPRGaps`, `collector.refreshIssues`, `collector.refreshPRs` — built their own `StagingWriter`, staged fewer than 500 items, and invoked `Processor.ProcessRepo` **without calling `sw.Flush(ctx)` first**. The processor read an empty staging table, the buffered rows were dropped when the writer went out of scope, and the `filled` counter kept incrementing because it counted successful `Stage()` calls (which only buffer).

Normal-path staged collection was unaffected because `staged.go:224` flushes. Any repo with fewer than 500 combined gap-fill / refresh items was silently broken.

**Fix (v0.16.11+):** Added `sw.Flush(ctx)` before `ProcessRepo` in all four functions, with flush errors logged/returned. No manual re-collection is needed — the gap detector still fires on the next scheduled cycle, and items now persist correctly.

Diagnostic queries for affected repos:

```sql
-- Gathered vs metadata for a specific repo.
SELECT r.repo_owner || '/' || r.repo_name AS repo,
       (SELECT COUNT(*) FROM aveloxis_data.issues i WHERE i.repo_id = r.repo_id) AS gathered_issues,
       (SELECT COUNT(*) FROM aveloxis_data.pull_requests p WHERE p.repo_id = r.repo_id) AS gathered_prs,
       (SELECT issues_count FROM aveloxis_data.repo_info ri WHERE ri.repo_id = r.repo_id ORDER BY data_collection_date DESC LIMIT 1) AS meta_issues,
       (SELECT pr_count    FROM aveloxis_data.repo_info ri WHERE ri.repo_id = r.repo_id ORDER BY data_collection_date DESC LIMIT 1) AS meta_prs
FROM aveloxis_data.repos r
WHERE r.repo_owner || '/' || r.repo_name = 'aiidateam/kiwipy';

-- What IS in staging for a suspect repo? Expect to see contributor / release /
-- repo_info entries and, after v0.16.11, also issue / pull_request entries.
SELECT entity_type, processed, COUNT(*)
FROM aveloxis_ops.staging
WHERE repo_id = <id>
GROUP BY entity_type, processed
ORDER BY entity_type;
```

If after upgrading to v0.16.11 a specific repo still shows a gap, boost it manually: `aveloxis prioritize https://github.com/owner/repo` forces an immediate re-collection, which will exercise the now-flushing gap-fill path.

---

## Repeated "unexpected status 301" retries on moved/renamed repos

**Symptom (pre-v0.16.10):** Logs show the same URL hammered 10 times:

```
level=WARN msg="unexpected status" url=https://api.github.com/repos/devsim/devsim/issues/115 status=301 \
  body_snippet="{\"message\":\"Moved Permanently\",\"url\":\"\",...}" attempt=1
level=WARN msg="unexpected status" ... attempt=2
...
level=WARN msg="unexpected status" ... attempt=10
```

**Cause:** `platform.HTTPClient`'s response switch had no case for 3xx. They fell into the `default` branch which logged "unexpected status" and retried with exponential backoff — ~1 min wasted per redirected endpoint. Go's default redirect-follower gave up because the `Location` header was empty (the body's `"url":""` confirms GitHub couldn't determine the target) or the chain looped past 10 hops.

**Fix (v0.16.10+):** 301/302/307/308 are now first-class cases in the switch:

- Go's default follower is disabled (`CheckRedirect: http.ErrUseLastResponse`) so redirect handling lives in one code path.
- If `Location` is present, the request is re-issued against the new URL. Up to `maxRedirectHops = 5` follows per `Get` call. Each hop is logged:
  ```
  level=INFO msg="following redirect" from=... to=... status=301 hop=1
  ```
- If `Location` is empty, one `WARN` is logged and the error wraps `platform.ErrGone` — `isOptionalEndpointSkip` treats it the same as 404/403 so the single endpoint is skipped and the rest of the collection proceeds. On the second or a later page of a listing it is an incomplete listing instead (since 0.30.3, as a later-page 404 is): see `listing truncated` in the table of errors below.
- If the chain exceeds 5 hops (pathological loop), same `ErrGone` treatment.
- **Since v0.29.12 no request that carries an API key leaves the client's own API scheme and host** (`https://api.github.com`, or the scheme and host of `gitlab.base_url`). That covers a redirect's `Location`, a pagination `Link: <…>; rel="next"` continuation, and a GraphQL endpoint: a target on another host, a subdomain, plain `http`, or one carrying userinfo is refused rather than sent the key. Each refusal is logged at ERROR and the endpoint is skipped — the error wraps `platform.ErrOffHostRefused`, classified like 404/403 — with two exceptions since v0.29.55: a GitHub distribution scan that hits a refusal fails as a whole (a strike toward the distribution sideline; nothing stored is replaced), and a contributor-enrichment, search-resolution or mailing-list sender lookup that hits one is not stamped and is retried on the next tick, because a refusal is not the forge's answer about that item:
  ```
  level=ERROR msg="redirect refused — the Location leaves this client's API host or scheme, so neither the request nor its API key is sent there" url=... status=301 location=...
  level=ERROR msg="pagination stopped — the next-page link leaves this client's API host, scheme or base path, so no API key is sent there; the listing is incomplete" path=... error=...
  level=ERROR msg="off-host request refused — the URL leaves this client's API host or scheme, so no API key is sent" url=... error=...
  ```
  GitHub's and GitLab's own redirects and page links stay on their API host, so these lines should not appear. If one does, the forge, or something between you and it, pointed a request at another host. A refusal on the first request skips that endpoint (except in the two cases above). A refusal part-way through a listing ("pagination stopped", or a redirect refused on a later page) fails the endpoint with `platform.ErrListingTruncated` instead, so the repository's `last_collected` does not advance past pages that were never listed, and the next cycle lists them again. A request URL that simply does not parse is not reported as off-host: nothing can be sent, and it fails the way it always did. Relative targets are resolved against the requested URL, so a GitLab base ending in `/api/v4` no longer doubles the path.

Repo-level renames (the underlying cause when the *whole* repo moves) are still caught by `prelim.RunPrelim`'s HEAD check against `repo.GitURL` — it calls `store.UpdateRepoURLs` to rewrite `repo_git`, `repo_owner`, and `repo_name`. That path is unchanged. The v0.16.10 fix is specifically for per-endpoint 3xx noise that prelim doesn't see.

---

## HTTP 410 Gone on individual issues / PRs

**Symptom:** A specific issue or PR endpoint returns 410:

```
{"message":"This issue was deleted","documentation_url":"...","status":"410"}
```

**Cause:** GitHub uses 410 for resources that were deliberately removed (deleted issues, purged PRs). Before v0.16.10 this fell into the "unexpected status" retry path and cost 10 attempts before the collection job was marked failed.

**Fix (v0.16.10+):** 410 is now first-class in the HTTPClient switch. The response is wrapped in `platform.ErrGone` (distinct from `ErrNotFound`) and logged once at `WARN`. The staged collector's `isOptionalEndpointSkip` recognizes `ErrGone`, so a deleted issue skips cleanly without failing the rest of the job.

**Distinction from repo-level 410:** this is only for per-*resource* 410 (issue 115 of an otherwise-healthy repo). If the repo *itself* returns 410 (e.g., the whole GitHub repo was deleted), the `prelim.RunPrelim` phase sees it first via its HEAD check on `repo.GitURL`, and sidelines the repo automatically: `repo_archived = TRUE` plus `DequeueRepo`. That path is unchanged. See "Dead repo sidelining" below for how to inspect and reverse that.

---

## GitLab repo_info.commit_count is 0 but facade found commits

**Symptom:** The monitor dashboard and web repo page show `Metadata commits = 0` for GitLab repos even though `Gathered commits` is a real, non-zero number. Only some GitLab repos are affected, not all.

**Cause:** The metadata commit count is read from `aveloxis_data.repo_info.commit_count`, which for GitLab is populated from `GET /projects/:id?statistics=true`. GitLab returns `commit_count = 0` in two documented cases:

1. **Token lacks Reporter+ access on a private project** — GitLab omits the `statistics` object entirely from the response. Before v0.16.9 this was silent; v0.16.9 logs a WARN:
   ```
   GitLab returned no statistics object; commit_count will be 0 until facade backfill
     owner=... repo=... hint=token may lack Reporter+ access on private project
   ```
2. **Stale stats cache** — GitLab computes `statistics.commit_count` via an async background worker. Freshly-imported, mirrored, or recently-pushed projects report 0 until the worker catches up. Especially common for pull-mirror projects. v0.16.9 logs an INFO:
   ```
   GitLab reports commit_count=0; will backfill from facade if non-empty owner=... repo=...
   ```

**Fix (v0.16.9+):** After facade (`git log` walk on the default branch) finishes, the scheduler calls `store.BackfillGitLabCommitCount(repoID)` for GitLab repos only. It patches the latest `repo_info` row's `commit_count` with `COUNT(DISTINCT cmt_commit_hash)` from `aveloxis_data.commits` — but only when the existing value is 0 (never overwrites a real API count) and the gathered count is non-zero. The backfill is idempotent: subsequent runs are no-ops because `commit_count` is no longer 0.

Success is logged:
```
gitlab commit_count backfilled from facade repo_id=...
```

If you still see `Metadata commits = 0` after a successful collection, check:

```sql
-- Does the repo have any facade commits yet?
SELECT COUNT(DISTINCT cmt_commit_hash) FROM aveloxis_data.commits WHERE repo_id = <id>;

-- Latest repo_info snapshot — was it updated?
SELECT data_collection_date, commit_count
FROM aveloxis_data.repo_info
WHERE repo_id = <id>
ORDER BY data_collection_date DESC LIMIT 1;
```

If the facade count is 0, the bare clone may have failed (see "Git clone exit status 128" below) or the default branch has no reachable commits. If the facade count is non-zero and `commit_count` is still 0, re-run the repo — the backfill runs every time facade completes successfully.

The GitHub path is unaffected: GitHub's REST `commit_count` is computed on-demand and rarely reports stale zeros.

---

## Release collection "not found" errors

**Symptom:** Logs show `releases: not found: https://api.github.com/repos/owner/name.git/releases?per_page=100` and the repo is flagged as a failed collection.

**Cause (pre-v0.16.4):** Two issues compounded:

1. `repo_name` contained a trailing `.git` (from Augur import or an org-listing path that skipped URL parsing). Every API call using the slug (`/releases`, `/issues`, `/pulls`) returned 404.
2. The staged collector treated any error on `ListReleases` as a fatal collection error. `buildOutcome` flipped `success` to false on any `result.Errors` entry, so a single 404 killed the whole job.

**Fix (v0.16.4):**

- `model.NormalizeRepoName()` is now called in `db.UpsertRepo` and `db.UpdateRepoURL`, and a one-time `cleanupRepoNameGitSuffix` migration strips `.git` from existing rows. Clean slugs hit the database on every write path.
- `platform.ErrNotFound` wraps 404 responses. A 404 on the first page of `ListReleases` is a skip (`isOptionalEndpointSkip`): it logs `skipping releases endpoint` at INFO and the collection moves on with zero releases.

**Since 0.30.3** a 404 (or 410, 409, 451) on the second or a later page of `/releases` is an incomplete listing and does fail the job: the error reads `releases: listing truncated: its continuation could not be followed: a later page of the listing answered: not found: …/releases?per_page=30&page=N` on GitHub (on GitLab the URL carries `per_page=100`). That is not this section's `.git` cause (page 1 was read); it is a repository deleted or made private while it was being listed, and the next cycle lists it again or finds it gone.

**Verifying the fix on an existing database:**

```sql
-- Any repo_name still ending in ".git"? After running `aveloxis migrate`, zero rows.
SELECT repo_id, repo_owner, repo_name FROM aveloxis_data.repos WHERE repo_name LIKE '%.git';
```

If you see a repo still stuck in `Error` status for this reason, re-queue it:

```sql
UPDATE aveloxis_ops.collection_queue SET locked_at = NULL WHERE repo_id = ?;
```

---

## Analysis fails with `local clone failed`

**Symptom:** the log shows `analysis failed` for a repository with `local clone failed: exit status 128` and one of `fatal: failed to copy file to '…/objects/pack/…': No such file or directory` or `fatal: trying to write ref '…' with nonexistent object …`. The job still completes; the repository keeps its previous dependency, libyear and scc rows until its next collection.

**Cause (before 0.29.145):** the fetch into the bare clone returned while git's automatic maintenance was still repacking it in the background, and the analysis phase's copy of the clone lost a pack file to the repack. Since 0.29.145 the fetch waits for the maintenance, so the two cannot overlap.

**If it still appears on 0.29.145 or later:** something other than Aveloxis is changing the bare clone while a collection runs: a `git gc`, `git repack` or `git maintenance` started by hand or by a scheduled job (`git maintenance start` registers one), or a backup tool that moves files. Look for such git processes while a collection runs (`pgrep -fl 'git (gc|repack|maintenance)'`; Aveloxis's own maintenance runs only as a child of its `git fetch`) and for a maintenance schedule registered for the account (`git config --global --get-all maintenance.repo`). The next collection of the repository runs the analysis again; nothing needs repair.

## Git maintenance lock present before the fetch

**Symptom:** a WARN `git maintenance lock present before the fetch` naming a bare clone and its `objects/maintenance.lock`, repeated at each collection of that repository. The clone's `objects/pack` directory holds more pack files after every fetch.

**Cause:** git creates `objects/maintenance.lock` while a maintenance run is in progress and removes it when the run ends, including when the run is asked to stop. A run that was killed outright (the host lost power, the kernel's out-of-memory killer, a `kill -9`) leaves the file. Git never treats the file as stale: while it exists, every automatic maintenance of that clone is skipped, with exit status 0 and no message. Since 0.29.145 the maintenance runs inside the fetch, and Aveloxis reports the file before each fetch; it does not remove it, because the file may also belong to a maintenance someone started on the clone by hand.

**Solution:** read the WARN's `lock_modified` field. A time long before the WARN (hours or days) means a leftover: no maintenance of one clone runs that long without touching the file again. Delete the file named in the `lock` field; the next fetch of the repository repacks the clone. A time within the last minutes means a maintenance may be running on that clone now, and `pgrep -fl 'git (gc|repack|maintenance)'` will not say which clone a process is working on (Aveloxis's own maintenance runs carry no path in their arguments, and a busy fleet always has some): leave the file, and look again at the repository's next collection.

## Git clone exit status 128

**Symptom:** Log shows `exit status 128` during the facade phase.

**Cause:** `git clone --bare` or `git fetch` failed. Common reasons:
- `collection.repo_clone_dir` does not exist and the account cannot create it (the example configuration's `/data/aveloxis-repos` on a fresh host)
- The clone directory has an incomplete or corrupted bare clone from a previous crash
- Disk full
- Network issue during clone

**What the job records (0.29.73):** the queue row's `last_error` begins `facade collection failed:` and carries git's message, the job-complete log line carries the same `error=`, and the monitor shows the row's error badge. On a GitHub or GitLab repository the job itself still completes: the API phase did its work, so `last_collected` advances and the next collection is incremental (failing the job would re-walk the whole API history every cycle for as long as the clone kept failing). On a git-only repository the clone is the whole collection, so the job fails. Before 0.29.73 an API repository recorded nothing — one WARN in the log, and everything downstream of the clone (commits, dependencies, licenses, scorecard, SBOM, vulnerabilities) stayed empty. No path retries a repository sooner than its regular re-collection: fix the cause, then `aveloxis prioritize <url>`. Two cases record nothing: a default branch the facade proved empty, and — on GitHub and GitLab repositories, whose notices are stored — a clone the forge refused with its own notice (a blocked, disabled or taken-down repository), which is kept on the repository and shown on its page instead. The no-data check, which fails a job whose API phase returned nothing and whose facade found no commits, does not judge an incremental collection whose facade errored (0.29.80): that facade's commit count is unknown, not zero, and an incremental collection with nothing new routinely returns nothing from the API, so the job stays complete with the facade's error (or the forge's notice) as the record. A full collection (the first, or one forced) is still judged: returning nothing from the API there is what the check exists to catch.

**Solution:**

Aveloxis has built-in resilience: if `git fetch` fails on an existing clone, it deletes the clone and re-clones from scratch. If that also fails:

1. Check disk space:
   ```bash
   df -h /path/to/repo_clone_dir
   ```

2. Check if the bare clone directory exists but is corrupt:
   ```bash
   ls -la /path/to/repo_clone_dir/owner/repo.git/
   ```

3. Delete the corrupt clone and let Aveloxis re-clone:
   ```bash
   rm -rf /path/to/repo_clone_dir/owner/repo.git
   ```

4. Re-prioritize the repo:
   ```bash
   aveloxis prioritize https://github.com/owner/repo
   ```

---

## Garbage timestamps (year 0001 BC)

**Symptom:** Queries return dates like `0001-01-01 00:00:00 BC` or extremely old dates.

**Cause:** Some API responses contain uninitialized timestamp fields (e.g., zero-value Go `time.Time` is year 1 CE, which PostgreSQL stores as year 1).

**Solution:**

Run migrations to clean up:

```bash
aveloxis migrate
```

The `migrate` command includes a data cleanup pass that detects and nullifies garbage timestamps (year < 1970) across all tables. This is idempotent and safe to run on an existing database.

---

## Schema version mismatch: web, api and the scancode worker refuse to start

**Symptom:** `aveloxis web`, `aveloxis api` or `aveloxis scancode-worker`
logs an ERROR at startup (v0.20.15 raised it from WARN) and, since
v0.29.68, exits with `refusing to start …: the database schema is behind
this binary` instead of serving queries against columns the schema does
not have yet (`aveloxis start` reports the child as exited):

```
level=ERROR msg="schema version mismatch — `aveloxis migrate` is required before this process can function correctly. Run the steps `aveloxis deploy-checklist --pending` prints, with the migrate its last line names (`aveloxis migrate --skip-views` if it prints none), then restart. ..." db_schema_version=0.29.55 binary_version=0.29.57 action="the steps `aveloxis deploy-checklist --pending` prints, with the migrate its last line names (`aveloxis migrate --skip-views` if it prints none)"
```

If the ERROR instead reads `schema version could not be read`, the process
could not query `aveloxis_ops.schema_meta` (lost connection, timeout, or a
role without access to it). That is not evidence the schema is behind: check
the connection and grants first. (Before v0.29.57 a failed read was logged as
`schema version unknown — … has not run against this database`.)

**Cause:** The binary was updated but the database schema hasn't been migrated yet. This happens when you update the `aveloxis` binary and start `web` or `api` before running `migrate` (or before a foreground `aveloxis serve`, which migrates at startup, has finished).

**Solution:**

Run the upgrade ladder. `aveloxis deploy-checklist --pending` prints every
step this database still needs and the migrate to run; with none, it is only:

```bash
aveloxis stop all
# moves the schema stamp
aveloxis migrate --skip-views
aveloxis start all
```

Use the checklist when there is one: its migrate step can differ. v0.29.57's
is a plain `aveloxis migrate`, because only that applies its changed view
definition, and it carries heals a bare migrate does not run. (Before
v0.29.57 this ERROR, and its `action` attribute, always named
`aveloxis migrate --skip-views`.)

Since v0.29.4, `aveloxis start serve` on an existing fleet REFUSES while
the schema stamp is behind the binary (that is the evidence the release's
deploy step 2 has not completed) — a bare `stop serve && start serve` no
longer heals this warning. A foreground `aveloxis serve` (or
`--skip-deploy-check`) still migrates at startup, but never while another
`aveloxis-serve` is connected to the database.

---

## Null byte errors in text fields

**Symptom:** PostgreSQL error `invalid byte sequence for encoding "UTF8": 0x00`.

**Cause:** Some API responses (especially bot-generated content or binary data pasted into issues) contain null bytes, which PostgreSQL TEXT columns cannot store.

**Solution:**

This should not occur in normal operation -- Aveloxis sanitizes all text fields before insertion, removing:

- Null bytes (`\x00`)
- Invalid UTF-8 sequences
- Control characters (C0: 0x01-0x1F except tab/newline/CR; C1: 0x7F-0x9F)

If you see this error, it indicates a code path that bypasses sanitization. Report it as a bug.

---

## Scancode produces no results / scanned-repo count barely advances (corrupt libmagic)

**Symptoms**

- The number of scanned repos increments extremely slowly; long (multi-hour) stretches with no `running ScanCode` log lines.
- `aveloxis.log` shows `scancode runOne: scancode subprocess failed ... error="signal: killed"` with enormous `stderr_bytes` values (gigabytes), and `wall-clock timeout fired ... using stretched timeout`.
- The per-repo stderr files under your scancode clone dir (e.g. `/mnt/spinner/scancode/repo_*_stderr.log`) are **gigabytes** each (15+ GB observed) and consist almost entirely of:
  ```
  /usr/share/misc/magic.mgc, 3673: Warning: offset `' invalid
  ```
  Often the lines look garbled/char-interleaved — that's multiple `scancode --processes` worker subprocesses each loading the corrupt DB and writing to the shared stderr pipe at once.
- The failures cluster on **large** repositories (AWS/Azure SDKs, game engines, monorepos) while small repos succeed — this is the most confusing symptom, but it's **not** a per-repo or per-file problem. Every scan emits the spam; only the large repos emit *enough* of it (per file × per process) to blow past the wall-clock timeout. v0.25.28+ surfaces this directly: the failure log line carries a `likely_cause` field naming the corrupt host libmagic.
- Startup logs `scancode preflight: SYSTEM-LEVEL FAILURE — scancode will not work until fixed` (v0.25.x+), and:
  ```sql
  SELECT status, status_detail FROM aveloxis_ops.aveloxis_status WHERE status_name='scancode';
  -- status = 'broken'  (status_detail names the libmagic fix)
  ```

**Cause**

The host's system `libmagic` database is corrupt or incompatible. On Linux that's `/usr/share/misc/magic.mgc` (seen on Ubuntu 24.04 after `file`/`libmagic1`/`libmagic-mgc` updates — the warning "offsets" are often garbage strings from unrelated files, indicating the `.mgc` was overwritten or is version-mismatched); on macOS it's the Homebrew-installed magic file. scancode's type detector (`typecode` → `python-magic` → `libmagic`) re-emits an `offset invalid` warning per bad magic-DB entry, per process, per file — 15+ GB of stderr for a large repo. The scan bogs down so badly it never finishes within the wall-clock timeout, gets `SIGKILL`ed, and (v0.23.8 adaptive timeout) is retried with a **stretched** 4h→8h→16h→24h timeout — so a handful of doomed large repos wedge every worker slot. `--quiet` does **not** suppress these (they come from the C library's stderr, not scancode's Python logging).

> **Note on `magic.mgc` packaging (Linux).** On Debian/Ubuntu the file `/usr/share/misc/magic.mgc` is shipped by the **`libmagic-mgc`** package — *not* `libmagic1` or `file`. Reinstalling only the latter two leaves a corrupt `.mgc` in place. Always include `libmagic-mgc` in the reinstall.

**Fix**

```bash
# 1. Make scancode use its bundled libmagic instead of the broken system one.
#    This is the primary, OS-independent fix:
# injects typecode-libmagic into the scancode venv
aveloxis upgrade-tools

# Fallback — repair the OS library/package, depending on platform.
#   Linux:  sudo apt-get install --reinstall libmagic-mgc libmagic1 file
#   macOS:  brew reinstall libmagic

# 2. Reclaim disk from the warning-spam stderr files. v0.25.28+ caps each new
#    file at about 1.25 MB head+tail, but pre-fix files can be many GB each.
# adjust path to your scancode_clone_dir
rm /mnt/spinner/scancode/repo_*_stderr.log

# 3. Restart serve. The startup preflight should now log "scancode preflight: healthy"
#    and aveloxis_status.status flip to ok.
aveloxis stop all && aveloxis start all
```

> **v0.25.28** bounds the per-repo failure capture to a head+tail buffer (~1.25 MB), so even while the host libmagic is still broken a failing scan can no longer buffer 15 GB in RAM or write a 15 GB file. This is a safety net, not the fix — repair the host libmagic so the large repos actually scan.

The **startup preflight** (added v0.25.x) runs one scancode invocation against a tiny input on every `aveloxis serve` start, detects this exact condition, logs it prominently, and records it in `aveloxis_ops.aveloxis_status` — so you find out at startup instead of after the fleet has crawled for days. The detection is cross-OS: it matches the libmagic corruption fingerprint (`magic` … `Warning` … `offset` … `invalid`) regardless of platform, plus a generic "same line repeated ≥50×" spam catch, and the recorded `status_detail` names the right remediation for the host OS (`brew` on macOS, `apt-get` on Linux). See [ScanCode Worker §13](../architecture/scancode.md).

---

## PostgreSQL restarts nightly — `aveloxis.log` floods with "database system is shutting down"

**Symptoms**

- `aveloxis.log` contains huge bursts of:
  ```
  server error: FATAL: the database system is shutting down (SQLSTATE 57P03)
  ```
  and/or `failed to connect to ... server error: FATAL: the database system is starting up`, often hundreds of thousands of lines (the log balloons to hundreds of MB).
- Frequently followed by a burst of contributor **deadlocks** (`SQLSTATE 40P01`) as every worker reconnects at once and contends.
- In the PostgreSQL server log (`postgresql-17-main.log`), at roughly the same time each night:
  ```
  LOG:  received fast shutdown request
  ...
  LOG:  database system is ready to accept connections   (a minute or few later)
  LOG:  database system was shut down at ...              (clean — NOT crash recovery)
  ```

**Cause**

These are **clean, deliberate restarts of the PostgreSQL service by the host** — not a crash, not OOM, and (when the version line is unchanged, e.g. `starting PostgreSQL 17.10` on both sides) not a Postgres upgrade. PostgreSQL does not record *who* sent the shutdown signal, so identify the trigger on the box:

```bash
# What actually stopped/started postgresql, and when:
sudo journalctl -u postgresql@17-main --since "yesterday" | grep -iE "stop|start|restart"
# Scheduled jobs that could be doing it:
systemctl list-timers --all | grep -iE "apt|postgres|backup"
sudo crontab -l; ls -la /etc/cron.d /etc/cron.daily
# Ubuntu auto-updates + needrestart, a common culprit — needrestart restarts
# services whose shared libs, e.g. openssl/libc, were patched, WITHOUT changing
# the version of postgres itself:
cat /var/log/unattended-upgrades/unattended-upgrades.log
grep -i restart /etc/needrestart/needrestart.conf
```

Typical culprits on Ubuntu 24.04: `unattended-upgrades` + `needrestart` restarting the service after a security update (the confirmed cause on one production host — `apt-daily-upgrade.timer` fires ~06:1x UTC, upgrades `systemd` → a `daemon-reexec`, and `needrestart` then restarts every service linked to the patched libraries, including `postgresql@17-main`), or a custom backup/maintenance cron that does `systemctl restart postgresql`.

**Fix (on the host)**

Pick whichever matches your trigger:

```bash
# A. Stop needrestart from auto-restarting services, most common cause.
#    List-only mode: needrestart reports what *would* restart but never does it,
#    so a library update no longer bounces postgresql under a live fleet.
sudo sed -i "s/^#\?\$nrconf{restart}.*/\$nrconf{restart} = 'l';/" /etc/needrestart/needrestart.conf
#    Or, to keep auto-restart for everything EXCEPT postgresql, add the
#    blacklist entry shown after this block to the same file instead.

# B. Or move the unattended-upgrade window to a true idle time, default about 06:00 UTC,
#    and 09:00 below stands for whatever is genuinely low-traffic for your fleet:
sudo systemctl edit apt-daily-upgrade.timer
#    [Timer]
#    OnCalendar=
#    OnCalendar=*-*-* 09:00
#    RandomizedDelaySec=30m

# C. Or, if you do not want unattended security upgrades restarting anything at all:
# disable, and patch on your own schedule
sudo dpkg-reconfigure -plow unattended-upgrades

# Verify nothing restarts postgresql automatically afterward:
# -r l lists only, and the list should NOT show postgresql being restarted
sudo needrestart -r l
# confirm the apt-daily-upgrade window moved
systemctl list-timers --all
```

The blacklist entry for option A, a line of Perl in `/etc/needrestart/needrestart.conf` (not a shell command):

```perl
$nrconf{override_rc} = { qr(^postgresql) => 0 };
```

A custom backup cron doing `systemctl restart postgresql` (found via `crontab -l` / `/etc/cron.*`) should either use online backup (`pg_basebackup` / WAL archiving — no restart needed) or run in a maintenance window you've coordinated with collection.

**Mitigation on the Aveloxis side (v0.25.25+)**

`aveloxis serve` runs a **DB-health monitor** that probes the database every 5 s. When a probe fails it sets `dbHealthy = false`, and `fillWorkerSlots` stops claiming new work — so collection **pauses** for the duration of the restart instead of hammering the dying/recovering server. You'll see one line, not a storm:

```
level=WARN msg="database unavailable — pausing new collection until it returns"
level=WARN msg="collection still paused — database unavailable" unavailable_for=...   (once/min)
level=INFO  msg="database back — resuming collection" unavailable_for=...
```

Since v0.29.58 the probe names the cause itself. When every pooled connection
is acquired and none is idle, the ping never reached the server and the line
reads:

```
level=WARN msg="connection pool exhausted — every pooled connection is in use, so the probe could not get one; the database is NOT known to be down; pausing new collection until the pool drains (see the pool_demand line at startup)" cause="connection pool exhausted"
level=WARN msg="collection still paused — connection pool exhausted" ...
```

That is a throttle, not an outage: the pool is smaller than the scheduler's
demand (the `database connection pool sized` line at startup carries both
numbers and the server budget that capped it — see [Database connection
pool](scaling.md#database-connection-pool)). Either raise `max_connections`
so the derivation can size the pool to the demand, lower `--workers`, or set
`database.pool_max_conns` deliberately. On a disk-bound server the throttle
may be the right choice; what changes is only that the log now says which
one it is. The 2026-09-22 production log had thirteen of these misreported
as database outages while Postgres was up the whole time.

Since v0.29.56 both WARN lines also carry the connection pool's state. Read the
two halves differently:

- **A snapshot of right now** — `pool_max_conns`, `pool_total_conns`,
  `pool_acquired_conns`, `pool_idle_conns`. This is what separates the two
  causes: every connection acquired means the pool was too small for the work
  in flight, while idle connections mean the server stopped answering.
- **Cumulative counters since the process started** — `pool_empty_acquires`
  and `pool_acquire_wait_total`. These are pgxpool lifetime totals, NOT a count
  of callers waiting now, so a large value may be left over from a busy period
  hours earlier and says nothing about the current outage. Use them by
  COMPARING successive log lines: a jump between two WARNs means callers were
  queueing during that window; a flat value means they were not, however large
  the number is.

and the outage is recorded in `aveloxis_ops.aveloxis_status` (`status_name='database'`; `status='unavailable'` during the outage where writable, `status='ok'` with the recovery duration in `status_detail` afterward). In-flight jobs running at the instant of the restart still error and re-queue (that's expected), but no *new* work is dispatched into the dead window, which also avoids the reconnect deadlock pile-up.

Still fix the host trigger (above) — pausing is graceful degradation, not a substitute for not restarting Postgres under a live fleet. The pre-v0.25.25 behavior (no backoff → `57P03` storm) is what bloats the log; if you're on an older build, truncate on restart (`aveloxis stop all && : > ~/.aveloxis/aveloxis.log && aveloxis start all`).

---

## `process stalled` — the whole collector stops for seconds at a time

**Symptom (v0.29.56+)**

```
level=WARN msg="process stalled — the scheduler heartbeat was late; collection threads were not running"
  late=12.4s heartbeat_interval=1s goroutines=412 gc_pause_total=1m2s gc_cycles=8123
  heap_in_use_mb=1840 host_pressure="cpu=41.20 io=8.90 memory=0.00"
```

`aveloxis serve` runs a heartbeat that wakes every second. It reports only when
it was woken later than the database probe deadline (5 s) — a stall that long is
one that can also fail a probe and pause collection.

**What the line tells you**

- **A late heartbeat means the process itself was not running.** Nothing in the
  collector can delay it: it does no I/O and takes no locks. The causes are
  outside it — the host is short of CPU, the process is being swapped, or the Go
  runtime paused the world.
- `host_pressure` is Linux's pressure-stall information (the share of the last
  10 seconds during which work was stalled waiting for that resource). `cpu`
  high means the host is oversubscribed; `io` high means the disk is the
  bottleneck; `memory` above zero means reclaim, often the start of swapping.
  It is empty on macOS and on kernels without it.
- `gc_pause_total` is cumulative for the process, so compare consecutive lines:
  a jump of seconds between two stalls points at garbage collection, a flat
  figure rules it out.

**What it rules out.** If the log goes quiet but the heartbeat stays on time,
the process was running and the workers were blocked — on the database, on a
subprocess, or on the network. Check the pool state in the
`database unavailable` lines above, and `pg_stat_activity` for lock waits.

The detector only observes. It never cancels or kills anything.

---

## Brief "database unavailable" blips that aren't real outages (connect/SASL-auth timeouts)

**Symptoms**

- Short `database unavailable — pausing` → `database back — resuming` pairs with `unavailable_for=0s..19s`, several times a day, with **no** `FATAL: the database system is shutting down` (`57P03`) — i.e. Postgres never actually restarted.
- The error is in the **connection-establishment** phase, not a query:
  ```
  failed SASL auth: timeout: context deadline exceeded
  dial error:       timeout: context deadline exceeded
  ```
- Worker paths (`UpdateRepoMetadata`, `failed to insert libyear`, `failed to upsert commit`, `heartbeat failed`, mailing-list `claim next list`) all WARN together at the same instant.

**Cause**

This is **not** an outage and **not** connection-limit saturation (check: `SELECT count(*) FROM pg_stat_activity` vs `max_connections` — typically tiny, e.g. 48/500). It's transient **connection-establishment timeout under host CPU pressure**. With `ssl=on` and `password_encryption=scram-sha-256`, every *new* connection pays a TLS handshake + a SCRAM (PBKDF2) auth handshake + a backend fork — all CPU-bound. When the host CPU spikes (a scancode storm, a matview rebuild, another tenant), those handshakes briefly exceed pgx's 5 s connect deadline. Existing pooled connections are fine; only *cold opens* fail. A low pool `MinConns` makes it worse: after a quiet spell the pool holds few warm connections, so the next burst must cold-open many at once — exactly when the CPU is busy.

**What v0.25.29 does**

The DB-health monitor now **debounces**: it requires `dbHealthFailureThreshold` (3) *consecutive* failed probes — ~15 s of sustained unreachability — before pausing. A single CPU-pressure blip no longer flaps the fleet between "unavailable"/"back". A real restart (down for minutes) still trips it. Sub-threshold blips are logged at DEBUG (`database probe failed transiently — not pausing`), quiet at the default INFO level.

**Reducing the blips at the root**

The debounce silences the *false pause*; to cut the underlying connect-timeout WARNs:

1. **Reduce host CPU pressure.** A corrupt-libmagic scancode storm (see above) or a heavy matview rebuild competing with the postmaster are common triggers. Fixing those removes most blips.
2. **Keep more warm connections** so bursts don't cold-open under load: raise the pool `MinConns` (default 2). On a busy `serve` (tens of active connections is normal), a `MinConns` closer to your steady-state concurrency keeps the hot set established. With `max_connections=500` and a handful of aveloxis processes, there's ample headroom.
3. **Confirm it's CPU, not limits:** if `pg_stat_activity` is near `max_connections`, that's a *different* problem (raise the limit or reduce pool sizes); if it's well under (the usual case here), it's CPU/handshake latency.

---

## Restart procedure

The standard restart procedure for any issue:

```bash
# 1. Stop all running instances
aveloxis stop all

# 2. Restart all components in the background
aveloxis start all
```

Do not clear `aveloxis_ops.staging` as part of a restart. It holds data that was fetched but not yet processed, and serve processes it after it starts.

On startup, Aveloxis automatically:

- Reclaims the locks a previous serve left behind, whatever their age (except a running `heal-collection-gaps`' fresh `gap-heal:` rows), then any stale lock, then its own
- Resumes collection from the queue at once
- Drains any leftover staged data in the background while collecting

---

## Checking queue status

### Via the dashboard

Open `http://localhost:5555` to see the full queue state.

### Via psql

```sql
-- Summary
SELECT status, COUNT(*)
FROM aveloxis_ops.collection_queue
GROUP BY status;

-- Stale locks (locked more than 1 hour ago)
SELECT q.repo_id, r.repo_owner, r.repo_name, q.locked_at
FROM aveloxis_ops.collection_queue q
JOIN aveloxis_data.repos r ON r.repo_id = q.repo_id
WHERE q.status = 'collecting'
  AND q.locked_at < NOW() - INTERVAL '1 hour';
```

### Via the REST API

```bash
curl http://localhost:5555/api/stats
```

---

## Checking status of jobs when you think things are stuck

**Symptom:** Repos you expect to be collecting aren't visible at the top of the monitor — or are visible there but don't appear to be making progress. Common follow-up questions: "Why aren't all my queued repos actively collecting? Where did my priority-100 repos go?"

The monitor and the scheduler use different orderings, and the semantics of `priority` are not what most operators initially expect. Run through the checks below in order.

### Step 1 — count what's actually claimable right now

The scheduler's claim query (`internal/db/queue.go`) filters `WHERE status = 'queued' AND due_at <= NOW()`. A queued row with a future `due_at` is NOT eligible until that timestamp arrives. This is the single most common reason "queued" repos sit idle.

```sql
SELECT status, COUNT(*) AS n,
       COUNT(*) FILTER (WHERE due_at <= NOW()) AS due_now,
       COUNT(*) FILTER (WHERE due_at > NOW()) AS due_future
FROM aveloxis_ops.collection_queue
GROUP BY status ORDER BY n DESC;
```

If `due_now` is tiny relative to `n` (e.g., 3 due-now / 51,728 due-future), the scheduler has almost nothing to claim — workers will appear idle even when the queue is huge. That's working as designed; collection cadence is gated by `days_until_recollect` (default 1 day). Operators who want immediate recollection of specific repos should `UPDATE ... SET due_at = NOW()` on those rows.

### Step 2 — understand the priority direction

**`priority` is ASCending in this codebase. Lower number = higher priority.** Same convention as Unix `nice`:

- `priority = 0` → top of queue (highest priority).
- `priority = 100` → bottom of queue (lowest priority).

This is true in both the scheduler's claim query AND the monitor's display ORDER BY (`internal/db/queue.go`'s `ListQueuePage`). Operators who set `priority = 100` expecting "high priority" actually demote their repos. If you want a repo at the top, set `priority = 0`.

### Step 3 — understand the monitor's display order

The monitor's ORDER BY is:

```sql
CASE q.status WHEN 'collecting' THEN 0 WHEN 'queued' THEN 1 ELSE 2 END,
q.priority,    -- ASC: priority 0 comes before priority 100
q.due_at,      -- ASC: past due_at comes before future due_at
q.repo_id      -- tiebreaker
```

A repo with `priority = 100, due_at = 3-weeks-future` sorts to the *very bottom* of the queued section. If you can't find it on the first dashboard page, search by name or use `--page-size` to widen the view.

### Step 4 — find the rows you're worried about

If you have repos with NULL `last_collected` (never successfully collected) and want to know where they are:

```sql
SELECT q.repo_id, r.repo_owner||'/'||r.repo_name AS slug,
       q.status, q.priority, q.due_at,
       q.locked_by, q.last_error IS NOT NULL AS has_err,
       q.force_full_collect
FROM aveloxis_ops.collection_queue q
JOIN aveloxis_data.repos r USING (repo_id)
WHERE q.last_collected IS NULL
ORDER BY q.status, q.priority, q.due_at;
```

The output groups by `collecting` first, then `queued`. Within each group, the rows you see first are the ones that would be claimed (or displayed) first.

### Step 5 — check whether `locked_by` points at a dead worker

If rows are stuck in `status = 'collecting'` and not making progress, the worker that locked them may have died.

Worker IDs are generated at scheduler startup as `<hostname>-<HHMMSS>` (`internal/scheduler/scheduler.go`). So `myhost-200608` means a scheduler started at 20:06:08 on host `myhost`.

#### Compare to the currently-running scheduler

```bash
grep -a "worker_id\|scheduler started" ~/.aveloxis/aveloxis.log | tail -3
```

If the current `serve` process has a different worker ID than the one on the stuck row, that row's worker is dead.

One exception (v0.29.68): a row whose `locked_by` is `gap-heal:<host>-<pid>-<nanos>:drain` belongs to a `heal-collection-gaps` run, which parks the repositories it heals and refreshes `locked_at` every 30 seconds. Check `locked_at` first: fresh means the heal is alive and must be left alone (a serve start leaves it alone too); older than the stale-lock window (1 hour) means the heal died and stale-lock recovery returns the row. Never release a fresh `gap-heal:` row by hand.

#### Check `locked_at` freshness

Workers heartbeat every 30 seconds (`HeartbeatJob` in `queue.go`). Anything older than ~1 minute isn't heartbeating:

```sql
SELECT repo_id, locked_by, locked_at, NOW() - locked_at AS lock_age
FROM aveloxis_ops.collection_queue
WHERE status = 'collecting'
ORDER BY locked_at;
```

`lock_age > 1 minute` → worker isn't heartbeating, probably dead.

#### Check `pg_stat_activity` for live aveloxis backends

```sql
SELECT pid, application_name, state,
       NOW() - query_start AS query_age,
       LEFT(query, 80) AS query
FROM pg_stat_activity
WHERE application_name LIKE 'aveloxis-%'
ORDER BY application_name, query_start;
```

If you see zero `aveloxis-serve` rows, no scheduler is running and every `collecting`-status row is orphaned — except rows a running `heal-collection-gaps` (`aveloxis-heal-gaps` in the same listing) parked, whose `locked_by` starts with `gap-heal:` and whose `locked_at` is fresh (the exception described in Step 5). If you see one, that's your active scheduler — compare its PID against your `ps` output to confirm.

### Step 6 — recover stuck locks

If `locked_by` points at a dead worker:

**Option A — wait for `RecoverStaleLocks`** (runs on scheduler startup AND every 5 minutes). The stale threshold is `scheduler.Config.StaleLockTimeout` (default 1 hour):

```sql
-- Time until auto-recovery for each stuck row:
SELECT repo_id, locked_at,
       locked_at + INTERVAL '1 hour' AS will_recover_at,
       (locked_at + INTERVAL '1 hour') - NOW() AS time_until_recovery
FROM aveloxis_ops.collection_queue
WHERE status = 'collecting'
  AND locked_by = '<dead-worker-id>';
```

**Option B — manually release** (only after confirming the worker is actually dead via Step 5):

```sql
UPDATE aveloxis_ops.collection_queue
SET status = 'queued',
    locked_by = NULL,
    locked_at = NULL,
    due_at = NOW(),
    priority = 0,
    updated_at = NOW()
WHERE status = 'collecting'
  AND locked_by = '<dead-worker-id>';
```

**Caveat:** if the worker is actually still alive and writing, manually releasing its rows causes double-collection (the live worker writes after a new worker picks the row up). Always confirm with the Step 5 queries first.

### Step 7 — make specific repos top-of-queue

To force any set of queued repos to the front of the line for the next dequeue tick:

```sql
UPDATE aveloxis_ops.collection_queue
SET priority = 0,
    due_at = NOW(),
    last_error = NULL,
    force_full_collect = TRUE,        -- optional; forces since=0 next cycle
    updated_at = NOW()
WHERE repo_id IN (...);
```

This makes them claimable immediately and ranks them above any non-zero-priority rows.

---

## Changed `days_until_recollect` is being ignored

**Symptom:** You edited `collection.days_until_recollect` in `aveloxis.json` (e.g., `1` → `7`), restarted `aveloxis serve`, and repos are still being re-collected on the old schedule.

**Cause (pre-v0.16.6):** `CompleteJob` sets `collection_queue.due_at = NOW() + days_until_recollect` at the moment a collection finishes. That value is *frozen* in the row — changing the config later has no effect on queued rows until each repo next completes a collection under the new setting. With a fleet of thousands of repos that each completed yesterday under `days_until_recollect=1`, the stale `due_at` values are all already due when you restart, and the scheduler picks them right back up regardless of the new `7`.

**Fix (v0.16.6+):** The scheduler now calls `store.RealignDueDates(ctx, recollectAfter)` once on startup, which recomputes `due_at = last_collected + recollectAfter` for every queued row with a non-null `last_collected` whose last collection succeeded. Look for the log line:

```
realigned queue due_at from current days_until_recollect rows_updated=3079 recollect_after=168h0m0s
```

`'collecting'` rows (in-flight), never-collected rows (`last_collected IS NULL`) and rows with `last_error` set (v0.29.69) are skipped. A failure sets `due_at` to its retry time and leaves `last_collected` at the last success, so realigning it put the failed repository in the past and it re-ran at every restart; such a row picks up a changed interval at its next completion. Since 0.29.73 a successful job can also carry `last_error` (a recorded clone failure, see "Git clone exit status 128"); those rows are skipped the same way and follow the new interval from their next completion. The operation is idempotent — repeated restarts that don't change the config are no-ops.

**Verifying on a live database:**

```sql
SELECT repo_id,
       due_at,
       last_collected,
       (due_at - last_collected) AS cooldown
FROM aveloxis_ops.collection_queue
WHERE status = 'queued' AND last_collected IS NOT NULL AND last_error IS NULL
ORDER BY last_collected DESC
LIMIT 10;
```

The `cooldown` column should equal your configured `days_until_recollect` (as an interval) after a successful restart.

**If you want to force a one-shot re-queue *despite* the cooldown**, use `aveloxis prioritize <url>` or the "Prioritize" button in the web UI — that explicitly sets `due_at = NOW()` for a single repo.

**If the "Due" column on the monitor page still shows the old schedule after editing the config:** this is almost always because `aveloxis serve` was not restarted — or the wrong process was restarted. The realignment fires exactly once, inside `scheduler.Run()`'s startup prelude. Reloading the browser, restarting `aveloxis web`, or restarting `aveloxis api` will not re-read `aveloxis.json` and will not call `RealignDueDates`. Three-step diagnostic:

1. Confirm the new value is in the file: `jq .collection.days_until_recollect aveloxis.json`.
2. Confirm the serve process was restarted *after* you saved the file: `ps -o lstart= -p $(cat ~/.aveloxis/aveloxis-serve.pid)` — the start time must be later than the file's `mtime`.
3. Grep the log for the realign confirmation: `grep "realigned queue due_at" ~/.aveloxis/aveloxis.log | tail -1`. The `recollect_after` in the message reflects the value the process is actually running under. Under v0.18.26+ this line appears within seconds of scheduler startup (the realignment runs before the leftover-staging drain). If the line is absent, the scheduler never reached the realignment step — either it failed to start, or a pre-v0.16.6 binary is still on disk.

If step 3 shows the correct `recollect_after` but the monitor page still shows stale values, re-run the verifying SQL query above. `(due_at - last_collected)` should already reflect the new interval. If it does, the issue is in the monitor render path, not the store layer. The v0.18.25 integration tests (see `internal/db/queue_realign_integration_test.go`) prove the SQL is correct against a live Postgres across 8 scenarios, so store-layer regressions will fail CI.

---

## Checking collection status

To see what was collected for a specific repo:

```sql
-- Entity counts
SELECT
  r.repo_owner || '/' || r.repo_name AS repo,
  (SELECT COUNT(*) FROM aveloxis_data.issues i WHERE i.repo_id = r.repo_id) AS issues,
  (SELECT COUNT(*) FROM aveloxis_data.pull_requests p WHERE p.repo_id = r.repo_id) AS prs,
  (SELECT COUNT(DISTINCT cmt_commit_hash) FROM aveloxis_data.commits c WHERE c.repo_id = r.repo_id) AS commits,
  (SELECT COUNT(*) FROM aveloxis_data.messages m WHERE m.repo_id = r.repo_id) AS messages
FROM aveloxis_data.repos r
WHERE r.repo_git LIKE '%chaoss/augur%';
```

---

## Re-running a failed repo

If a repo's collection failed and you want to retry immediately:

```bash
aveloxis prioritize https://github.com/owner/repo
```

This sets priority to 0 and due time to now. The scheduler picks it up next.

For a full historical re-collection (ignoring the incremental window):

```bash
aveloxis collect --full https://github.com/owner/repo
```

---

## A job fails with an incomplete listing (0.29.334)

Since 0.29.334 a listing that stops part-way fails its job instead of
letting it succeed on what was read. The rows read before the stop are
kept. `last_collected` does not advance, so the next collection of the
repository lists the same window again. Nothing needs doing unless the same
repository fails the same way cycle after cycle.

| `last_error` or log line | What happened |
|---|---|
| `unified listing incomplete after N issues and M pull requests` | GitHub's combined issue and pull request listing returned an error after some pages. Before 0.29.334 the job succeeded and the items past the error were not listed again by an incremental collection. |
| `graphql … on [repository], which the query has no answer without`, `graphql data.repository is null`, `graphql data is null or absent` or `graphql data is an empty object` | GitHub answered a query with no repository under it, whatever reason it gave (not found, forbidden for this key, an internal error), or answered with no data at all. GitHub answers with no data when it rejects a query before running it, for example one that names a field GitHub no longer has; the `graphql per-path errors` warning just before carries GitHub's own message. Until 0.30.2 an answer with no data was read as an empty result. It is one failed request, not retried: on the first page of the issue listing, and on any page of the pull request listing, the collector lists through REST instead; on a later page of the issue listing, or in a pull request batch, the job fails. A repository that is really gone is sidelined when its next job starts. |
| `listing cursor did not advance` | A page said more pages follow and gave no cursor, or repeated the cursor it was asked with. |
| `listing truncated: its continuation could not be followed` | The next-page link could not be used: it left the API host, GitLab's `X-Next-Page` was not a page number, or it named the page just read. With `a later page of the listing answered: not found` (or `gone`, `conflict`), the second or a later page of a repository-wide listing answered 404, 410, 409 or 451 (since 0.30.3); with `off-host request refused`, the client refused a later page's link or redirect because it left the API host (since 0.29.12): the pages before it were read, the job fails, and the same window is listed again at the next cycle. A repository deleted or made private while it was being listed does this once; the next cycle finds it gone. |
| `collection worker panicked` | One of the parallel listing workers of a large repository hit a programming error. The panic and its stack are in the log at ERROR under `goroutine panic recovered`; please report it. |

Four lines do not fail the job. The first three are warnings; the last is
INFO for the first wait a host asks for and a warning for each longer one:

- `per-item child listings did not complete` (one line per repository, with
  a count): the labels, assignees or reviewers of some items could not be
  listed in full, so those items keep the rows already stored. These
  per-item listings run in the `"rest"` modes, for every GitLab issue, and
  in the open-item refresh and the gap fill of issues. A 404 or 403 on the
  first page of such a listing is the forge's answer and is not counted; a
  404 or 410 on a later page (the item went away between its pages, since
  0.30.3) is counted here and keeps the stored rows like any other.
- `unified listing: the pull request half failed after the issues were
  listed in full`: the pull requests are then listed on their own,
  and nothing is missing. `the unified listing did not deliver this
  window's issues` means the issue comments are fetched by the repo-wide
  comment listing for the same reason.
- `Retry-After high-water mark`: a host asked, in a `Retry-After` header,
  for a longer wait than any before it since the process started. The wait is obeyed in full and is
  not bounded; the line makes an unusual value visible. The first wait from
  each host is logged once at INFO as the baseline.

## `last_error` says "collected but not written" on a successful job (0.29.335)

A job whose `last_error` begins `collected but not written` succeeded: its
listings completed and `last_collected` advanced. The line counts what the
collection fetched and could not store:

- **staged rows**: rows the processor could not write. For most the log has
  one `failed to process staged row` line each, with the staging id and the
  error; a contributor or clone-statistics row that could not be decoded
  has a line of its own. An event or comment whose parent issue or pull
  request could not be looked up (`parent lookup failed`: a lost
  connection, a timeout) is one of these; before 0.29.335 it was dropped
  with no log line.
- **child writes**: a write under an issue or pull request that failed
  while the parent was written (`failed to upsert …` in the log). Labels,
  assignees and reviewers count once per set; reviews, commits, files,
  branch data and the head and base repositories once per row. A review
  comment stored without its review link, because the review could not be
  looked up, counts here too.
- **commit rows**: commit rows the git phase could not write. The git phase
  walks the whole default branch on every run, so they are written again on
  the next collection.

Before 0.29.335 these were counted in the log only and the job row showed
nothing. They are recorded and do not fail the job. Both monitors mark any
row that has a `last_error`, so such a row carries the error mark although
its job succeeded. If the same repository shows the line cycle after cycle,
the log lines name the row and the cause.

The `processing complete` line also carries `absent_parents`: events and
comments skipped because their issue or pull request is not stored.

## "some manifests could not be read or parsed" (0.29.336)

The WARN `dependency name inventory: some manifests could not be read or
parsed and contributed nothing` appears at most once per repository and
analysis run. `could_not_be_parsed` counts manifest files of a kind
Aveloxis reads (a `package.json`, a `pom.xml`, …) that it could not parse;
`unreadable_entries` counts entries of the clone the walk could not list or
inspect (a directory it could not enter, for example); a manifest file that
exists and cannot be opened is counted with the unparsable ones. `first_file` and `first_error` give one example.

The names those files declare are missing from the repository's dependency
name counts. A file that cannot be parsed already has its own warning from
the pass that reads versions (`failed to parse package.json versions`, for
example); this line is the name inventory's summary of the same files, and
the only place an entry the walk could not list is reported. It reports; it does not
change what is stored.

## GraphQL PR batch errors on large repos

**Symptoms:**

- `graphql PR batch: read graphql response: stream error: stream ID N; CANCEL; received from peer`
- `graphql PR batch: graphql errors: Timeout on validation of query`
- `graphql PR batch: graphql: exhausted 10 retries for https://api.github.com/graphql`

**Cause:** GitHub's GraphQL edge rejected or terminated the query because the response was too expensive to compute within their server-side time budget. Historically concentrated on repos with thousands of active PRs (e.g. apache/spark, grpc/grpc, apache/ozone) when the per-PR child connections produce large responses when multiplied across the batch.

**What was done (v0.18.21+):**

- **Fix A (v0.18.21).** Shrunk each child connection page inside the batched PR fragment from `first: 100` → `first: 50` (`prNodeFragment` in `internal/platform/github/graphql_pr_batch.go`). Halves the worst-case per-PR payload. Oversized children (over 50 items of any type) are still fetched completely via the existing cursor-based `paginateOversizedChildren` path — no data loss.
- **Fix B (v0.18.22).** Lowered `prBatchSize` from 25 → 10 PRs per GraphQL call. Proportionally smaller queries, lighter validation, shorter per-call wall clock. Roughly 2.5× more calls, still well under the 5,000 point/hour GraphQL budget per key.
- **Fix C (v0.18.23).** Retries mid-body stream-CANCEL and unexpected-EOF errors. Previously a RST_STREAM during body read was treated as terminal; now classified transient and retried with bounded attempts.
- **Auto force-recollect (v0.18.24+).** A full collection, or gap fill, that ends with a GraphQL-batch error class is automatically flagged for a full (since=zero) recollection on its next cycle. An incremental collection is not flagged (since 0.29.339): its job fails, `last_collected` does not advance, and the next cycle lists the same window and fetches the same pull requests again. See below for manual triggering.

**If you still see these errors:**

- Check the affected repo's PR and comment volume. An extreme outlier (tens of thousands of very active PRs) may still overrun the per-query budget; the batch fetcher subdivides transient-failing batches in half automatically (down to size 1, then a per-PR REST rescue) — but `pr_child_mode: "rest"` remains the escape hatch for a deployment where that still isn't enough.
- Inspect `pull_request_reviews`, `pull_request_commits`, `pull_request_files`, and `messages` row counts for the affected repos to confirm completeness. The next successful collection will backfill via the `refresh_open` and `gap_fill` paths.

---

## Force-recollect a single repository

When you want a specific repo to be re-collected from scratch (since=zero) without touching the rest of the fleet — for example, after a bugfix that changed how a field is parsed, or after seeing the "GraphQL PR batch errors" above — run:

```bash
aveloxis recollect https://github.com/owner/repo
```

This sets a `force_full_collect` flag on the repo's queue row. On the next scheduler pass the collector treats the repo as never-before-seen (ignores `last_collected`) and re-collects everything. The flag auto-clears on successful completion.

Batch form (multiple repos at once):

```bash
aveloxis recollect https://github.com/a/b https://github.com/c/d
```

The scheduler also sets this flag automatically in the cases listed under [Automatic triggering](commands.md#automatic-triggering-v01824).

---

## Dead repo sidelining and un-sidelining

### How sidelining works

When the prelim phase detects a 404/410/451 response, the repository is
sidelined in one transaction (`SidelineRepo`, 0.29.140):

- `repos.repo_gone_at` is stamped (the "not reachable on its forge" state)
  and `repo_archived` set, so every archived-filtered surface excludes it
- a gone episode opens in `repo_gone_history` (shown on the repository page)
- it is removed from the collection queue
- all previously collected data is preserved

### Un-sidelining a repo

A repository that comes back is un-sidelined by Aveloxis itself on a
definitive sign of life: the gone recheck (every
`collection.gone_repo_recheck_days`, default 28), an org scan that lists it
publicly under the forge ID the row stores, or an administrator adopting its
recorded forge-ID change whose listing was seen public (a change observed
before 0.29.140 carries no visibility, so adopting it keeps the repository
gone until a scan lists it). Each clears the stamp, closes the episode, puts
`repo_archived` back to the forge's latest recorded status and re-queues the
repository. To bring ONE repository back sooner, re-add it: the next cycle's
prelim probe clears the stamp on a 2xx.

```bash
aveloxis add-repo https://github.com/owner/repo
```

To probe the whole queueless cohort now (every row that is gone-stamped,
archived or has commits but no queue row — one unauthenticated request each,
`serve` may keep running):

```bash
aveloxis mark-gone-repos
```

A 2xx on a GONE-STAMPED row clears the stamp and re-queues it. A 2xx on a
row archived WITHOUT a stamp — what `reconcile-repos` left before 0.29.140,
when its dead arm set the archived flag alone on a 404 (a repository the
forge archived keeps its queue row) — puts the archived flag back to the
forge's latest recorded status and re-queues it (0.29.140), whether it
answers at its own URL or through a redirect to a URL no row tracks (prelim
then renames it in place). Redirected onto a repository that IS tracked, the
row is a duplicate prelim dequeued and is left as it is: the command logs
where it redirects, and no command consolidates an archived row today, so it
keeps its data and is not collected. A
definitive 404/410/451 leaves a row gone (and stamps a row that was archived
without the stamp); anything else changes nothing. A 2xx on a queueless row
that is neither stamped nor archived is counted as alive and left as it is:
`aveloxis reconcile-repos` is the command for those rows — one that answers
at its own URL is re-queued, one that redirects to a tracked repository is
consolidated into it. Do not edit `repo_archived` by
hand: the stamp, not the flag, is the sidelined state, and the flag is
rewritten from the forge on the next collection.

### List all sidelined repos

The sidelined state is the gone stamp. `repo_archived` alone also covers
repositories the forge archived and still serves (tens of thousands on a
large fleet), so it is not the filter.

```sql
SELECT repo_id, repo_owner, repo_name, repo_git, repo_gone_at
FROM aveloxis_data.repos
WHERE repo_gone_at IS NOT NULL
ORDER BY repo_owner, repo_name;
```

---

## Gateway errors (502/503/504)

**Symptom:** Log shows repeated 502, 503, or 504 errors.

**Cause:** GitHub or GitLab service degradation.

**Solution:** No action needed. Aveloxis automatically retries with exponential backoff and jitter:

- Base delays: 1s, 2s, 4s, 8s, 16s, 32s, 64s
- Random jitter added to each delay
- Up to 10 retries before giving up on that request (the review-comment
  listings step their page size down instead when the 502/504 came back
  only after GitHub's 10-second limit; see below)
- Context-aware (respects shutdown signals)

If the service outage is prolonged, the repo will fail after 10 retries and be re-queued for the next collection cycle.

### The same `pulls/comments` page fails every cycle on a large repository

**Symptom:** A large GitHub repository stays in `collecting` for hours and
never completes. Each run ends with `job complete … success=false
error="review comments: exhausted 10 retries for …/pulls/comments?…&page=N:
transient"`, at about the same page each time.

**Cause:** The page is over GitHub's ~10-second request budget, not a
GitHub outage. Old review comments are slow for GitHub to render, and 100
of them do not fit. A repository with `force_full_collect` set re-walks
the whole listing every cycle, and the flag clears only on success, so the
repository loops.

**Solution:** Since v0.29.72 the review-comment listings step the page size
down when a page's 502 or 504 came back only after GitHub's 10-second
limit, twice (see the platform layer's Pagination section); a fast 502 is
still an outage and is retried as above. Look
for `listing page exceeded the forge's time budget — stepping the page size
down` in the log, then `job complete … success=true`. The next run of that
repository is incremental. After a step the walk returns to larger pages
on its own (`listing walk is stepping the page size back up`). An ERROR
saying `listing page exceeded the forge's time budget at the smallest page
size` means a page failed even at one item per page and on the ordinary
retry budget; report it. If the WARN never appears for a repository that
keeps failing this way, compare the `elapsed` on its `server error,
retrying with backoff` lines with 10 s: the step-down counts only answers
that took at least that long.

---

## Charts or pages time out (504 / 502 in the browser)

**Symptom:** A repository or comparison page for a large repository shows
no charts, or the browser gets a 504 Gateway Timeout or a 502 Bad Gateway.

**Cause:** Some API queries on large repositories take tens of seconds
(on the reference fleet, statements from the api reached 60 s). Every hop
in front of the query has a timeout, and the shortest one answers:

1. **nginx** — `proxy_read_timeout` (and `proxy_send_timeout`,
   `send_timeout`, `client_header_timeout`, `client_body_timeout`) default
   to **60 s**. A cut here is a **504** logged in nginx's error log
   ("upstream timed out").
2. **The web GUI's `/api` proxy** (the built-in GUI's host sends `/api/` to
   the web, which attaches the session's token; see Production Deployment,
   "Reverse proxy") has no wait of its own: the web's
   request bound (item 3) governs it, so a slow chart behind the web is
   a **503** with the WARN in `web.log` (its path is the `/api/…` URL); the
   api's query is cancelled with it, and `api.log` has no line for it. A **502** "API
   backend unavailable" with an `api reverse proxy error` WARN in
   `web.log` means the api is not answering at all (not running, or
   `web.api_internal_url` points at the wrong port). Before 0.29.69 this
   proxy gave up after a hard-coded 15 s — the shortest bound in the chain.
3. **The monitor, api and web servers** bound each request by
   `http_timeout_seconds` (default **180 s**). Past it the request's
   database query is cancelled, the client gets a **503** "request exceeded
   http_timeout_seconds", and a WARN `request exceeded http_timeout_seconds`
   in `api.log`, `web.log` or `aveloxis.log` (the monitor) names the path
   and the time it took. A large response (an SBOM download) then gets its
   own `http_timeout_seconds` to be written; a client that reads it more
   slowly than that is cut, logged as a WARN `response write timed out`.

**A maintenance page can hide which hop answered.** An nginx line such as
`error_page 500 502 503 504 =503 @maintenance;` rewrites every gateway
error into a 503, so an nginx timeout (really a 504) reaches the browser
as "503 Service Temporarily Unavailable" and looks like item 3. Tell them
apart by the logs, not the status: nginx's error log has "upstream timed
out" for its own cut, while item 3 always leaves the WARN above in the
Aveloxis log. If neither log has a line, check which hop's timeout is
shortest before suspecting the database.

**The warm script's `503`s are the same rewrite.** A warm listener in
front of the api (the GUI's deployment ships one: a loopback server that
answers every gateway error with a bare `503` so a script sees a status)
sits behind the same `proxy_read_timeout` as the public site — 120 s in
the Production Deployment recipe against the api's 180 s bound — so a
chart the api needs longer than 120 s to compute prints as
`GET /v1/repos/N/metric-series?… → 503` with "upstream timed out" in
nginx's error log and nothing in `api.log`. Before 0.29.137 the api
cancelled the computation with the connection and stored nothing, so every
later pass failed the same request the same way; since 0.29.137 the
computation finishes, bounded by `http_timeout_seconds`, and is stored, so
the next pass (or the next visitor) gets the answer. A computation that
then runs into the bound itself is the one case `api.log` does report: a
WARN `repository page cache: a computation its caller left behind ran into
http_timeout_seconds and was not stored`, naming the path and the query.
That repository's chart needs `aveloxis heal-commit-daily` (its commit
arms then read the daily table) or a query report.

**Solution:** Keep Aveloxis's bound the **longest** and tune latency in
nginx, where a timeout is logged and easy to see: set nginx's timeouts
for the Aveloxis `location` blocks **below** `http_timeout_seconds` (for
example `proxy_read_timeout 120s;` against the 180 s default). Raise
`http_timeout_seconds` in `aveloxis.json` only when a legitimate request
needs longer than nginx allows, and restart `web`, `api` and `serve` (the
monitor) to apply it. A query that is regularly this slow is also worth a
report: the listing surfaces read cached counts, and a slow chart query
usually means a missing index.

---

## Deadlock errors

**Symptom:** Log shows `ERROR: deadlock detected (SQLSTATE 40P01)`.

**Cause:** Concurrent writes to the same rows (rare, usually during high-concurrency processing).

**Solution:** No action needed. All database upserts use exponential backoff retry on deadlock errors, up to 10 attempts. The operation is retried transparently.

---

## `prepared statement "stmtcache_..." does not exist (SQLSTATE 26000)`

**Symptom:** Log shows sporadic `ERROR: prepared statement "stmtcache_<hash>" does not exist (SQLSTATE 26000)` on staging flushes, followed a few lines later by `prepared statement cache miss on SendBatch — retrying once`.

**Cause:** pgx's per-connection prepared-statement cache diverged from the server backend. A TCP connection between the aveloxis host and the Postgres host was silently replaced under heavy client load (NIC buffer pressure, kernel scheduling jitter, etc.) faster than the configured keepalive / idle-cycle could detect.

**Solution:** No action needed on single occurrences -- v0.18.14 added a transparent single-shot retry on SQLSTATE 26000. The retry picks up a fresh connection from the pool, pgx re-prepares the statement, and the batch succeeds.

**If you see sustained 26000s surviving the retry**, something more systemic is wrong. Investigate in this order:

1. **Check your worker count.** On Mac-based deployments, `"workers": 80` can stress the kernel network stack hard enough to induce TCP instability. Try `"workers": 40` in `aveloxis.json` -- each worker does more DB throughput now that `CacheStatement` reuses plans, so 40 workers with `CacheStatement` is roughly equivalent to 80 workers with the older `CacheDescribe` from the DB's perspective, with dramatically less packet pressure on the client.
2. **Ping the DB host under load.** Run `ping -i 1 <db-host>` while `aveloxis serve` is active and look for packet loss. Any drops indicate the client is saturating something (NIC, switch port queue, ephemeral-port pool) and reducing `workers` is the right move.
3. **Check for pgbouncer.** If a pgbouncer in transaction or statement pooling mode has appeared in the path, `CacheStatement` cannot work -- pgbouncer shares backends across clients and prepared-statement names are connection-scoped. In `internal/db/postgres.go`, change `pgx.QueryExecModeCacheStatement` to `pgx.QueryExecModeCacheDescribe` (safe with all pgbouncer modes; gives up the plan-cache speedup but keeps client-side describe caching). The session-level advisory locks break the same way and have no such switch — the migrate lock, the dm_ aggregate rebuild's lock and the API's saved re-warm list's owner (0.29.124) each hold a lock on one server session, and a pooler hands that session to other clients, whose try of the same lock then succeeds (an advisory lock is reentrant within a session): keep Aveloxis on a direct or session-mode connection.
4. **Tighten keepalives further.** The `appendKeepaliveParams` defaults (idle 60s, interval 10s, count 6 = ~2 min detection) are conservative. On a very flaky link, drop them to `keepalives_idle=30 keepalives_interval=5 keepalives_count=4` (~50 sec detection) in `internal/db/prepared_stmt_retry.go`.

---

## Restart appears to take days before collection resumes

**Symptom:** After `aveloxis serve` restarts on a large fleet (10K+ repos), the monitor dashboard shows zero active workers for hours or days, even though the queue has thousands of due repos. New collection traffic doesn't begin until what looks like a multi-day "warm-up" finishes.

**Cause:** Before v0.18.29, `processLeftoverStaging` ran synchronously on the scheduler's main goroutine before `fillWorkerSlots` could claim any new jobs. Each repo with backlogged staging from a prior interrupted run could take 30+ hours to process; with 23 backlogged repos, the worker pool sat idle for ~3 days while staging drained.

**Solution (v0.18.29):** The drain now runs in a background goroutine. Repos with leftover staging are atomically lock-parked (`status='collecting'`, `locked_by='<workerID>:drain'`) before the goroutine launches, so `fillWorkerSlots` skips them naturally and immediately starts claiming the rest of the fleet's queued repos. Each drained repo rejoins the queue as draining completes.

Parked repos hold no worker slot. Since v0.29.64 the monitors count them apart from Collecting, and `aveloxis stop` releases them to `queued`. Before v0.29.64 the Collecting count could exceed the worker count (for example 200+ with 120 workers), and parked repos stayed `collecting` while serve was down until the next start reclaimed them. The count is labelled **Draining staging** in v0.29.64 and **Parked (drain / heal)** from v0.29.65. The next start re-parks whatever still has staging before any worker claims a job.

**Confirm the fix is active:**

```bash
grep "launching background leftover-staging drain" ~/.aveloxis/aveloxis.log
# v0.18.29: this line appears within seconds of restart with the count
# of repos being drained. Workers begin claiming queued repos in parallel.
```

If the log instead shows `processing leftover staging data from previous run (synchronous fallback)`, the drain-park UPDATE failed (e.g. transient DB error) and the scheduler fell back to the synchronous path to preserve data integrity. The fallback is rare; investigate the preceding `failed to lock-park leftover drain set` warning.

**The first-collection invariant is preserved:** for repos whose initial collection was interrupted (`last_collected = NULL` in `aveloxis_ops.collection_queue`), the drain processes pre-staged data into relational tables but does NOT set `last_collected`. The repo rejoins the queue with `last_collected = NULL`, so its next claim runs `since=zero` (a fresh full re-fetch) and only `CompleteJob` ever sets the timestamp after a successful end-to-end collection. This is enforced by source-contract test `TestLockReposForDrainSQLDoesNotTouchLastCollected` and integration test `TestLockReposForDrainPreservesNullLastCollected` (gated on `AVELOXIS_TEST_DB`).

---

## All API tokens exhausted within minutes of restart

**Symptom:** After `aveloxis serve` finishes startup, the log fills with `all API keys rate-limited, waiting for reset` within 10–15 minutes. All 73 (or however many) GitHub keys hit zero remaining requests almost simultaneously, and collection pauses for ~45 minutes until the GitHub rate window resets.

**Cause:** Before v0.18.29, `EnrichThinContributors(EnrichBatchSize=14000)` was called from inside `runJob` — i.e. **once per repo collection**. Every worker, after finishing its (often tiny) repo, would query up to 14,000 thin-profile logins and fire `GET /users/{login}` against REST for each one. With 120 workers all firing concurrently, the fleet attempted on the order of 1.7 million REST calls in parallel windows. The 73-key pool's hourly budget (~365K calls) was exhausted in ~11 minutes on production fleets.

**Solution (v0.18.29):** Enrichment moved to a periodic scheduler-level task (`Scheduler.runEnrichment`) driven by `cfg.EnrichInterval` (default 30 minutes). Single goroutine, single 14K batch per tick, ~28K REST calls per hour against the available budget — well within headroom and leaves the rest of the budget for actual collection traffic.

**Configure the cadence in `aveloxis.json`:**

```json
{
  "collection": {
    "enrich_interval_minutes": 30
  }
}
```

Faster (e.g. `15`) catches up enrichment sooner; slower (e.g. `60`) leaves more REST headroom. Default is 30 if unset.

**Confirm the fix is active:**

```bash
grep "enriching thin contributor profiles" ~/.aveloxis/aveloxis.log | head -5
# v0.18.29: should appear at most twice per hour, default 30-min interval,
# not 120 times within a few seconds after a restart.
```

---

## Repeated `duplicate key value violates unique constraint "contributors_pkey"` in Postgres logs

**Symptom:** PostgreSQL logs show thousands of `ERROR: duplicate key value violates unique constraint "contributors_pkey"` warnings per day, all from `INSERT INTO aveloxis_data.contributors`. The errors don't crash collection (the upsert is wrapped in a retry/skip), but they generate log noise and individual contributor rows may end up with stale `cntrb_login` values.

**Cause:** Before v0.18.29, `ContributorResolver.Resolve` (`internal/db/contributors.go`) passed the deterministic `cntrb_id = PlatformUUID(platform, userID)` as `$1` but used `ON CONFLICT (cntrb_login) WHERE cntrb_login != ''`. When two workers race to insert the same numeric platform user under different login strings (historical login drift across repos, GitHub renames, or just two workers seeing the same hot user — like `dependabot[bot]` appearing in hundreds of repos — concurrently), the login-targeted conflict check fails to match (the new login differs from the existing row's login), so the INSERT proceeds, then trips `contributors_pkey` because that `cntrb_id` already exists in the table.

**Solution (v0.18.29):** `Resolve` now branches on `userID > 0`. The deterministic-UUID path uses `ON CONFLICT (cntrb_id) DO UPDATE SET cntrb_login = COALESCE(NULLIF(EXCLUDED.cntrb_login,''), contributors.cntrb_login), …`. Concurrent inserts of the same numeric user route cleanly to DO UPDATE; renamed users' rows pick up the new login on next observation. The `userID == 0` branch (random UUID for email-only contributors, no platform user) keeps `ON CONFLICT (cntrb_login) WHERE cntrb_login != ''` because login is the natural unique key there.

**Confirm the fix is active:**

```bash
# Should show very few or zero contributors_pkey errors per day after v0.18.29.
grep "contributors_pkey" /var/log/postgresql/postgresql-*.log | wc -l
```

If you still see them after upgrading, ensure both `aveloxis migrate` AND `aveloxis serve` are running v0.18.29 (mismatched binaries can leave the old SQL active in some code paths).

---

## Case-variant duplicate repositories

**Symptom:** the same repository appears twice in the catalog and on
dashboards under different casings — e.g. `repo_id 6000
https://github.com/Azure/azure-rest-api-specs` AND `repo_id 94177
https://github.com/azure/azure-rest-api-specs` — with both rows fully
collected. Analytics double-count the repo, and every collection cycle
burns twice the API budget on it.

**Cause:** GitHub and GitLab treat owner/repo URL paths
case-insensitively (both casings serve HTTP 200 with **no redirect**, so
prelim's redirect-based dedup never fires), but before v0.25.32
`repos.repo_git` matching was byte-exact everywhere — `UpsertRepo`,
`FindRepoByURL`, and the web bulk-paste path all missed the existing row
when a URL arrived with different casing and created a second full repo.

**Diagnosis:**

```sql
SELECT LOWER(repo_git) AS repo, COUNT(*) AS variants
FROM aveloxis_data.repos
WHERE platform_id IN (1, 2)
GROUP BY LOWER(repo_git)
HAVING COUNT(*) > 1
ORDER BY repo;
```

Zero rows means you're clean. `aveloxis migrate` also reports this
state: while duplicates remain it logs

```
msg="case-variant duplicate repos present; skipping unique index uq_repos_repo_git_ci"
  duplicate_groups=N hint="run `aveloxis dedup-repos` to merge them, then re-run `aveloxis migrate`"
```

**Fix sequence (v0.25.32+):**

```bash
# first: the deploy steps not done yet, if any.
# The migrate creates the lower-case repo_git lookup index, and WARNs
# and skips the unique index while duplicates remain. With no checklist:
# stop all, migrate --skip-views, start all
aveloxis deploy-checklist --pending
# optional — dedup-repos skips mid-flight pairs,
# but a quiet window drains all in one run
aveloxis stop serve
# review the plan
aveloxis dedup-repos --dry-run
# canary, then:
aveloxis dedup-repos --limit 50
# full run — repeat until it reports 0 pairs
aveloxis dedup-repos
# after the deploy steps: builds uq_repos_repo_git_ci
aveloxis migrate --skip-views
# matviews stop double-counting immediately
aveloxis refresh-views
aveloxis start all
```

Prevention is active from v0.25.32 regardless of cleanup state:
`UpsertRepo`/`FindRepoByURL`/web paste resolve case variants to the
existing row, and the Phase 0 self-heal corrects any stored casing that
differs from the forge's canonical spelling. The unique index is the
final DB-level guarantee once the fleet is clean. Generic-git repos
(platform 3) deliberately stay byte-exact — unknown hosts may be
case-sensitive. The one exception is a GitLab URL on a host that is not
the configured GitLab instance: it is stored as generic git, but an add
that parsed it as GitLab (and `FindRepoByURL`) resolves its case variants
to the stored row, since GitLab paths are case-insensitive on any server.
The unique index and `dedup-repos` do not cover such rows; two adds of
such a URL at once wait for each other on an advisory lock instead
(0.29.300). Duplicates of such a URL can come only from 0.29.296–0.29.299;
remove the extra row by hand (the 0.29.300 entry of the upgrade guide has
the query that finds them).

---

## Orphaned postgres backend after `aveloxis stop serve`

> **Fixed at the root in v0.27.25.** The cause was that `aveloxis stop` sends
> SIGTERM but every process registered its shutdown handler for SIGINT only —
> so the graceful-shutdown path (statement cancellation, lock release, pool
> close) never ran on the stop command, and any in-flight statement became an
> orphan. From v0.27.25, stop cancels in-flight statements **server-side**
> within milliseconds and releases queue locks before exiting; orphans should
> no longer form. The same release added `!= ''` join guards and the
> `LOWER(gh_login)` expression index to `BackfillCommitAuthorIDs`, taking the
> worst observed case (a 2-day orphaned run on a mega-repo) down to minutes.
>
> This runbook remains for **pre-v0.27.25 binaries** and for termination
> paths no signal handler can help with (SIGKILL, OOM-kill, power loss).
>
> From 0.30.4 `aveloxis migrate` handles its first Ctrl-C or SIGTERM the same
> way: it cancels its statement on the server and exits. A migrate can still
> leave an orphan when the process is killed (a second Ctrl-C, SIGKILL) or
> when the cancel cannot reach the server.
>
> **Is it safe to terminate the backfill UPDATE specifically?** Yes —
> transactionally. It is a single atomic statement: `pg_terminate_backend`
> rolls it back completely, and its `cmt_ght_author_id IS NULL` predicate
> means the next collection cycle simply redoes the work. Two nuances worth
> knowing before you kill it: (1) if left alone, a finished orphan **commits
> its work** — the implicit transaction commits at statement completion even
> though the client is dead, so killing discards real progress; (2) every
> already-updated row becomes a dead tuple on rollback, so repeatedly killing
> the same repo's backfill bloats the commits table and can prevent a
> mega-repo's backfill from ever completing. On a post-v0.27.25 schema the
> re-run costs minutes, so killing is cheap; on older schemas, prefer letting
> a nearly-done orphan finish if nothing urgent is blocked behind it.

**Symptom:** After stopping serve and starting it again (or running `aveloxis migrate`), the new process appears to hang. Specifically:

- Migration never finishes — `aveloxis migrate` sits silent, no progress logs.
- Or, restarted serve never enters its main loop — `aveloxis monitor` shows no workers, queue stays at 100% queued.
- A pg_locks watch shows ONE long-held `RowExclusiveLock` on `aveloxis_data.commits`, held for 5+ minutes, with the holder PID running an aveloxis-flavored `UPDATE` (most commonly `BackfillCommitAuthorIDs` from commit resolution).
- The waiter is the new process's startup `CREATE TABLE IF NOT EXISTS` / `CREATE INDEX` from the embedded `schema.sql`.

**Cause:** When `aveloxis stop serve` (or any SIGTERM) fires while a postgres backend is mid-statement, the Go client process exits, but the postgres backend keeps executing the in-flight statement until it finishes (or until TCP keepalive notices the dead client — can be tens of minutes by default). The orphaned backend continues to hold its row/table locks for the duration. A fresh `aveloxis migrate` or restarted `aveloxis serve` blocks on those locks during its own startup DDL.

`BackfillCommitAuthorIDs` is the most common offender: at the end of every commit resolution (`internal/collector/commit_resolver.go`), it runs an UPDATE joining all the repo's commits against `contributors`. On large repos (kubernetes-scale, millions of commits) this UPDATE can run for many minutes. If serve is stopped while one of these is in flight, the orphan can persist for the full TCP-keepalive timeout.

**Diagnose:**

```sql
-- 1. Check for active backends older than 5 minutes
SELECT pid, state, application_name, client_addr,
       age(now(), backend_start) AS conn_age,
       age(now(), query_start) AS query_age, left(query, 100) AS query
FROM pg_stat_activity
WHERE datname = 'aveloxis'   -- substitute your DB name
  AND state = 'active'
  AND query_start < now() - interval '5 minutes'
ORDER BY query_start;
```

```bash
# 2. Cross-check OS-side: any aveloxis processes actually running?
ps -ef | grep -E "aveloxis serve|aveloxis collect" | grep -v grep
```

If the SQL shows a long-running aveloxis backend but `ps` shows no matching
aveloxis-side process, the backend is orphaned — **provided its
`client_addr` is this host's** (NULL for a unix socket or a loopback
address when serve runs on the database host; this host's LAN address
otherwise). Run this check on the host that runs the process. From any
other host, `ps` cannot see the owner: the primary's serve appears there
as long-running backends with no matching local process and is NOT
orphaned (the 2026-09-09 incident's shape — the same check from a
dedicated scancode host would have named every primary worker an
orphan). `aveloxis stop` and the migrate blocker watcher apply this
client-address rule since v0.29.4.

The rule needs a role that can SEE the backend's `client_addr`. For a
session of another role `pg_stat_activity` shows NULL there (NULL
`state` too, and `<insufficient privilege>` as the query — the SELECT
above will not even list it) unless the role running the check HOLDS
that session's role's privileges or `pg_read_all_stats`'s, and that
NULL is indistinguishable from a unix socket's.

Holding is the test, not membership. A role that inherits the
backend's role sees the address; a `NOINHERIT` member of
`pg_read_all_stats` — or any role granted it `WITH INHERIT FALSE` — is
a member with none of its privileges and still reads NULL. On
PostgreSQL 16 and later a grant's inherit option is fixed AT GRANT
TIME, so `ALTER ROLE … INHERIT` afterwards does not rescue a grant
that was already made:

```sql
-- Gives the privileges (the role has INHERIT, the default):
GRANT pg_read_all_stats TO <role>;
-- If the grant already exists but does not inherit, re-grant it:
GRANT pg_read_all_stats TO <role> WITH INHERIT TRUE;
-- Or, per session, without changing any grant:
SET ROLE pg_read_all_stats;
```

Confirm with `SELECT pg_has_role(current_user, 'pg_read_all_stats',
'USAGE')` — `'USAGE'` asks what the role HOLDS, which is the question
the server itself asks; `'MEMBER'` answers the weaker one and can read
true while the address stays NULL. Aveloxis's own readers say "not
visible" for such backends instead of guessing.

```{note}
**The client address places a backend; the host marker can only veto
it.** Since v0.29.4 each component tags its pool
`aveloxis-<component>@<hostname>`. A backend is this host's when its
client address is this host's **and** its marker does not contradict
that — a marker can separate two hosts that share an address, but it
can never merge two that do not. So the diagnostic above is best read
with the marker in view:

```sql
SELECT pid,
       split_part(application_name, '@', 1) AS component,
       NULLIF(split_part(application_name, '@', 2), '') AS host,
       client_addr, state,
       age(now(), query_start) AS query_age
FROM pg_stat_activity
WHERE datname = current_database()
  AND application_name LIKE 'aveloxis-%'
ORDER BY host NULLS LAST, component, query_start;
```

A row whose `host` is NULL was tagged by a binary older than v0.29.4, or by a
host whose kernel would not name itself; those fall back to the
client-address rule.
```

```{warning}
**A transaction pooler defeats the client-address rule entirely — but
not the host marker.** With pgbouncer in `transaction` or `statement`
mode (or pgcat, or Odyssey) between aveloxis and PostgreSQL, every
backend's `client_addr` is the *pooler's* address: this host's, the
primary's, and any other client's alike. The address rule alone reads
every backend as this host's, so a long-running backend with no matching
local `ps` entry looks like an orphan even when it belongs to a live
serve on another machine. The `@host` marker is immune — PostgreSQL
stores the `application_name` the client sent and never rewrites it.

**The residual is the upgrade window.** A backend with no marker (a
binary older than v0.29.4) still falls back to the address rule, and behind a
pooler that rule places it here. Until every host on the database runs a
build with the marker, confirm with `ps` on **every** host that runs the
component before running `pg_terminate_backend` on a "this host" entry
of a **pooled** deployment. Use the `host` column above to tell which
rows are still un-marked.

**The marker cannot rescue the opposite case, by design.** Because the
address decides and the marker only vetoes, a component reached over a
*different* address than the one `stop` dials — a LAN-address DSN on
one side and `localhost` on the other — reads as another host even
when its marker matches, and `stop` reports it under "other hosts"
without waiting out its drain. From inside the database that is
indistinguishable from two machines sharing a hostname (two container
hosts running one compose file do exactly that), and only one of the
two readings can print a terminate recipe for a machine you are not
on. Run `stop` with the same `-c` config the component was started
with.
```

**Show both sides of the contention** (helpful when you want to confirm the waiter is your migrate / new serve, not something else):

```sql
SELECT
  blocked_locks.pid                                AS waiter_pid,
  age(now(), blocked_activity.query_start)         AS waiter_age,
  blocked_locks.mode                               AS waiter_mode,
  left(blocked_activity.query, 200)                AS waiter_query,
  blocking_locks.pid                               AS holder_pid,
  blocking_locks.mode                              AS holder_mode,
  left(blocking_activity.query, 200)               AS holder_query
FROM pg_locks blocked_locks
JOIN pg_stat_activity blocked_activity ON blocked_activity.pid = blocked_locks.pid
JOIN pg_locks blocking_locks
  ON blocking_locks.locktype = blocked_locks.locktype
 AND blocking_locks.database IS NOT DISTINCT FROM blocked_locks.database
 AND blocking_locks.relation IS NOT DISTINCT FROM blocked_locks.relation
 AND blocking_locks.page IS NOT DISTINCT FROM blocked_locks.page
 AND blocking_locks.tuple IS NOT DISTINCT FROM blocked_locks.tuple
 AND blocking_locks.virtualxid IS NOT DISTINCT FROM blocked_locks.virtualxid
 AND blocking_locks.transactionid IS NOT DISTINCT FROM blocked_locks.transactionid
 AND blocking_locks.classid IS NOT DISTINCT FROM blocked_locks.classid
 AND blocking_locks.objid IS NOT DISTINCT FROM blocked_locks.objid
 AND blocking_locks.objsubid IS NOT DISTINCT FROM blocked_locks.objsubid
 AND blocking_locks.pid != blocked_locks.pid
JOIN pg_stat_activity blocking_activity ON blocking_activity.pid = blocking_locks.pid
WHERE NOT blocked_locks.granted;
```

**Fix:** terminate the orphan.

```sql
SELECT pg_terminate_backend(<pid>);
```

The in-flight statement rolls back (no committed work is lost — uncommitted UPDATEs are reverted). Locks release immediately. Whatever was waiting (your migrate or new serve startup) gets its lock and proceeds within seconds.

After terminating, sanity-check no other orphans linger:

```sql
SELECT pid, state, application_name,
       age(now(), query_start) AS query_age,
       left(query, 100) AS query
FROM pg_stat_activity
WHERE datname = 'aveloxis'   -- substitute your DB name
  AND state = 'active'
  AND query_start < now() - interval '5 minutes';
```

**Prevent:**

- Run `aveloxis migrate` (and any schema-changing operation) only when serve is fully stopped, not while it's processing repos. Use `aveloxis stop all` first; resume with `aveloxis start all` after migrate completes.
- For large-fleet operators, schedule serve restarts during quiet periods rather than mid-collection. Restarting while a 20+ minute commits UPDATE is in flight guarantees an orphan.
- History: the graceful pool close on stop, the shutdown grace, the post-stop backend verification (`aveloxis stop` reports backends that outlived the process) and the blocked-startup-DDL watcher naming the holder PID all shipped in v0.20.0; v0.27.25 made `SIGTERM` — what `aveloxis stop` and systemd send — reach that path (the callout above). The window this section describes is now the statement in flight when the grace expires.

---

## Advisory lock sessions and `idle_session_timeout`

A session that holds one of Aveloxis's advisory locks (a repository's link lock, an enrichment source's lock, the `dm_` aggregate rebuild's lock, the API's saved re-warm list) sits idle while its holder works on other connections, for minutes during a catalogue fetch. Since 0.29.304 the session turns `idle_session_timeout` off while it holds the lock and puts the session's own value back before its connection returns to the pool; a reset that fails closes the connection instead, so the setting never reaches a statement that holds no lock.

**`could not turn idle_session_timeout off on a lock's session: the server refused the SET`.** Every role may change this setting, so the server refused it for another reason: it is older than PostgreSQL 14 (which Aveloxis requires) and has no such setting (SQLSTATE 42704), or a proxy between Aveloxis and the server refuses `SET`. The lock is still held, but a server, role or database `idle_session_timeout` shorter than the time it is held idle ends its session and the lock with it. The line is said once for each database connection pool a process opens (since 0.29.305; before, once per lock, so once per repository scan); later locks say it at DEBUG. A proxy that hands one server session to several clients also breaks the locks themselves: see the pgbouncer step under `prepared statement "stmtcache_..." does not exist` above.

**`the repository's link lock was not held when the link ended`, or `the source's lock was not held when its load ended`.** The lock's session ended while the link or load went on: the server terminated it, it timed out, or its connection broke. What was written after that was written without the lock. Only a link's close runs on the lock's own session, so a close is refused once the lock is lost. A load's statements run on other connections: the load confirms the lock before its apply, so a load that lost it before then applies nothing, and confirms it again before it records the file as applied, so a lock lost during the apply leaves the file unrecorded and the next load applies it again whole. Since 0.29.329 the apply is fenced as well: taking the lock moves the source's `load_generation` on, and every write of the load (each batch of its apply, its record, its first-load hold) checks in its own transaction that the value is still its own. When a second loader takes a lost lock, the first load's next write is refused, so the two never apply at the same time and the first load records nothing; its error says that another load has claimed the source. A stop of `serve` that cuts off a statement on the lock's own session also ends that session; that case alone is said at DEBUG (since 0.29.304 for a link, 0.29.305 for an enrichment source). Since 0.29.305 a lock lost first and stopped after is still a WARN: DEBUG needs the session to have been closed by the stop itself.

**Sessions of a host that crashed.** Because a lock's session no longer honours a server `idle_session_timeout`, the server does not end the sessions of a host that crashed or lost its network on that timeout, and their locks stay held until the server's TCP keepalive notices the dead peer. To have them reaped sooner, set the server's `tcp_keepalives_idle` (with `tcp_keepalives_interval` and `tcp_keepalives_count`) in `postgresql.conf`; with the setting at 0 the operating system's default applies, which is 2 hours on Linux.

## serve crashed with `fatal error: out of memory allocating heap arena metadata`

**Symptom:** `aveloxis serve` dies with a full Go runtime crash dump whose header is
`fatal error: out of memory allocating heap arena metadata`, and the fatal
goroutine is inside `pgx.ConnectConfig` → `pgproto3.(*chunkReader).Next(N)` with
an absurd `N` in the gigabytes.

**What actually happened (diagnosed 2026-08-18 from the 2026-08-16 production
crash):** the HOST ran out of memory — the crash is the symptom, not the cause.
The chain:

1. Something exhausted the machine's memory (in the 2026-08-16 incident: the
   pre-v0.27.91 `PopulateAffiliations` hourly query joining the ~500M-row
   `commits` table with a parallel `SELECT DISTINCT` sort). Check the Postgres
   log for `ERROR: out of memory ... in memory context "Caller tuples"` from
   parallel workers, and `dmesg` for OOM-killer events.
2. The postmaster could no longer fork backends and logged
   `could not fork new process for connection: Cannot allocate memory`.
3. PostgreSQL's fork-failure path (`report_fork_failure_to_client`) sends that
   error to the connecting client as a **bare unframed string** —
   `E` + `"could not fork new process for connection: ..."` — NOT a
   protocol-framed ErrorResponse.
4. pgx, opening a replacement pool connection, read `E` as the message type and
   the next four ASCII bytes — `"coul"` (0x636F756C) — as the big-endian frame
   length, then tried to allocate `0x636F756C − 4 = 0x636F7568` bytes
   (~1.66 GB). On the memory-starved host the allocation's mmap failed inside
   the Go runtime, which aborts with the heap-arena fatal error.

The 1.66 GB / `0x636F7568` value is a recognizable fingerprint: it is literally
the string `"coul"` from `"could not fork..."` interpreted as a length. Any
similar crash where the `chunkReader.Next` argument decodes to ASCII text means
"the server answered with a bare-string error mid-handshake", which for
PostgreSQL means the postmaster could not fork — i.e., host-level memory (or
process-limit) exhaustion.

**Recovery:**

1. Find and fix the memory hog first (Postgres log + `dmesg` + `pg_stat_activity`
   for long-running `state='active'` queries; terminate orphaned backends per
   the "Orphaned postgres backend" runbook above).
2. Only then restart `aveloxis serve` — restarting into a memory-starved host
   reproduces the crash on the next pool reconnect.
3. Check the server's live memory settings against
   [PostgreSQL server tuning](scaling.md#postgresql-server-tuning) before
   treating the incident as closed. The most common cause on a host that was
   previously healthy is not a single greedy query but `work_mem` having drifted
   upward: it is a per-**operation** limit multiplied by every connection and
   parallel worker, so a value that looks modest beside the host's RAM can imply
   a worst case several times larger than the machine. Allocation failures for
   tiny sizes (tens of bytes) alongside larger ones are the signature of genuine
   exhaustion rather than one oversized request. The same section's
   `vm.overcommit_memory` guidance is what stops the kernel from promising
   memory it does not have and then killing the postmaster.

## A repository's daily commit counts need rebuilding

`aveloxis_data.repo_commit_daily` is replaced by the facade after every completed walk and filled by `aveloxis heal-commit-daily` for repositories whose picture is not complete (`repos.commit_daily_complete_at` unset). A complete picture is never rebuilt by the heal — a collection that finished first owns it (a rebuild from the commits table would bring back force-pushed commits) — so to rebuild one on purpose, clear its stamp and run the heal:

```sql
UPDATE aveloxis_data.repos SET commit_daily_complete_at = NULL WHERE repo_id = <id>;
```

```bash
aveloxis heal-commit-daily --apply
```

Between the `UPDATE` and the heal's re-stamp every reader gated on the stamp (the weekly commit series, the commits arm of the top contributors, the activity bounds in `/stats`) falls back to the commits table, which on a large repository is the slow path the daily table exists to avoid. Run the heal at once; `--limit 1` fills only the largest pending repository, which is the one you just cleared unless another is pending. The next facade walk of that repository replaces and re-stamps it anyway; this only brings it forward.

## A one-shot migration backfill needs to re-run

Since v0.28.4, expensive one-shot data steps (keyset backfills,
history rotations, dedups, the garbage-timestamp cleanup) record
their completion in `aveloxis_ops.migration_ledger` and are skipped
by every later `aveloxis migrate` — that's what keeps a version-bump
migrate at seconds instead of hours. If you hand-repaired data that
one of those steps targets (or suspect a recorded step ran against
bad data), replay it:

```sql
-- 1. Find the step's exact label:
SELECT step_label, completed_at, tool_version
FROM aveloxis_ops.migration_ledger ORDER BY completed_at;

-- 2. Delete its row:
DELETE FROM aveloxis_ops.migration_ledger WHERE step_label = '<label>';
```

then run `aveloxis migrate --skip-views`. The step re-runs (all
ledgered steps are idempotent, so this is always safe) and re-records
on success. A step that FAILS is never recorded in the first place —
it retries automatically on every migrate until it succeeds, per the
fail-closed contract.

Note the boundary: DDL (tables, columns, indexes, views) is never
ledgered. A hand-dropped index or view still heals on the next
explicit `aveloxis migrate` with no ledger surgery needed.

## A repository's dependency analysis is stopped at a limit (`manifest_read_cpu_limit`, `manifest_read_memory_limit`)

Since 0.29.213 a repository's manifests and lockfiles are read by a child process with a processor-time limit and a memory limit ([how it works](../architecture/analysis.md)). When the reading passes one, the analysis logs it with the repository and the limit's value, and what was stored before stays as it was. One case does store part of a reading (0.29.215): a lockfile too large for the memory limit is left unread on its own, and the other lockfiles are read and stored.

**What you see.** In `aveloxis.log`, a WARN or ERROR naming `repo_id`, the cause and the limit. On the repository's page, either the dependency coverage line says the last analysis attempt failed, with the reason in words ("reading the manifests took more memory than allowed"), or, when only the lockfiles could not be read, a caution: "Lockfiles last read 2026-11-02; the latest read did not finish (reading them took more memory than allowed). Versions and transitive dependencies may be out of date." (or "Lockfiles could not be read (...). Transitive dependencies are not checked." when no lockfile row is stored for the repository; or, since 0.29.216, "Some lockfiles could not be read (reading them would take more memory than allowed). Their versions and transitive dependencies may be out of date." when the others were read at that analysis). While a caution is up the page does not say that the repository has no vulnerabilities, although the count is still shown (0.29.216).

**Which repositories.**

```sql
SELECT c.repo_id, c.last_attempt_result, c.last_attempt_at, c.lockfiles_unread_reason,
       c.lockfiles_read_at AS last_reading_that_finished,
       (SELECT MAX(l.data_collection_date) FROM aveloxis_data.repo_lockfiles l
         WHERE l.repo_id = c.repo_id) AS stored_lockfile_rows_written
  FROM aveloxis_data.repo_dependency_coverage c
 WHERE c.last_attempt_result LIKE 'manifest_read_%'
    OR c.lockfiles_unread_reason IS NOT NULL
 ORDER BY c.last_attempt_at DESC NULLS LAST;
```

`lockfiles_read_at` alone does not say what the page says: it is empty for rows stored before 0.29.214, and it is kept when the lockfiles it dates are later removed. The page's date is `lockfiles_read_at` when lockfile rows are stored and it is set, else the date the stored rows were written, and there is no date when no row is stored. `lockfiles_unread_reason` is one of the four `manifest_read_*` values, `root_unreadable`, `lockfiles_not_reached` (0.29.215: the reader was stopped while it read the manifests, before it began on the lockfiles) or `lockfiles_too_large` (0.29.216: the case of the first item below), or `lockfile_rows_over_limit` (0.29.306: the case of the second item; from 0.29.216 to 0.29.305 that case was recorded as `lockfiles_too_large`).

**What to do.**

- *Memory, and the repository has a very large lockfile.* This is the ordinary case. A lockfile is read only when its size times its format's cost fits in `collection.manifest_read_memory_mb` ([the configuration page](../getting-started/configuration.md) lists the costs and the largest file of each format the default reads; since 0.29.216 `pubspec.lock`, `stack.yaml.lock` and `pnpm-lock.yaml` cost the most among lockfiles, 52, 51 and 46 times their size, so the default, 2048 since 0.29.217, reads one of about 40 MiB). A larger one is not read: the log says "lockfiles too large for the memory left to read them in were not read" with the repository, the other lockfiles are read, the previous rows of the unread one are kept, and the caution stays on the page (reason `lockfiles_too_large` since 0.29.216; 0.29.215 recorded `manifest_read_memory_limit`). Raise the setting and restart `serve`; every largest size rises in proportion.
- *The log says "the lockfile snapshot has more rows than are kept for one repository".* Since 0.29.216 a repository's lockfiles may store at most 4,000,000 rows in all (lockfiles, packages, edges, the Go module closure): four times the largest repository of the fleets the number was sized on. A reading over it is refused whole. The repository keeps its previous lockfile rows and `lockfiles_failed`, the reason recorded is `lockfile_rows_over_limit` (since 0.29.306; `lockfiles_too_large` before), and the caution stays on the page, dated as for any other reason: by the last reading that completed (or, when none is recorded, by when the stored rows were written); after a `lockfiles_too_large` reading some stored rows are newer than that date. Lockfiles too large for memory that the refused reading may also have skipped are not listed anywhere. There is no setting for this limit. Please report the repository's URL: the limit is provisional.
- *A manifest too large for the memory left.* That file alone is not read; the log names it, and it shows as one manifest that could not be read. The rest of the repository is read.
- *After an upgrade: is the reader working?* At start `serve` logs `manifest reader ok` with the program, its version and build, and the limits. That line is logged at INFO, so with `"log_level": "warn"` or `"error"` it is not written: at those levels the check is that the log does NOT have `manifest reader self-test FAILED`, which is logged at ERROR and says why and what to do. At `info` or `debug`, a log with neither line means the start did not reach the test. The `ok` line says the reader started and answered at this version; it is not proof that the file on disk was replaced by the upgrade (`aveloxis version` is). The self-test has 30 seconds; a reader that does not answer in that time fails it with "the reader did not answer about an empty directory within 30s", and `serve` goes on.
- *Processor time.* The largest honest builds measured use about two seconds of the 180 on an Apple M-series machine (a Gradle build of 3,000 projects; a Maven reactor of 2,000 modules uses under one second) and about twice that on a slower machine (3.6 seconds on a hosted CI runner), and the largest lockfiles tested about 34 seconds. A repository that reaches the limit has files built to be slow to read, or a shape the readers handle badly: please report it with the repository's URL. Raising `collection.manifest_read_cpu_seconds` is safe (the limit is per analysis) but is rarely the answer.
- *`manifest_read_failed`.* The child could not be started, crashed, or sent something the analysis refused. The log line carries the detail. On a system other than Linux, the commonest cause is an `aveloxis` file replaced on disk while `serve` was running: the child is started from the file on disk and refuses a request from another version. The log then says once, at ERROR: "the manifest reader is another version of aveloxis — no repository's manifests or lockfiles are read until serve is restarted". Restart `serve`. The same refusal follows a change of the file's time alone (a `touch`, or a copy of the same build over itself): on these systems the reader takes the file's length and time as its build, so restart `serve` after it. On Linux the child is started from the running program itself, and neither replacing the file nor a `touch` has any effect until the restart.

The reading is tried again at the repository's next collection. A repository that is stopped every time holds one worker for at most the clock allowance (one minute plus four times the processor limit: 13 minutes at the default, plus the time spent answering its requests for remote poms) once per collection.

## `scorecard phase complete` with `skip_reason=backoff` (0.30.4)

*What you see.* The INFO line `scorecard phase complete` of a repository carries `skip_reason=backoff`, with `ok=false`, `mode=none`, `failed_attempts` and `next_attempt_at`. No WARN is written at that cycle.

*What it means.* The repository's last scorecard runs each ended at the time limit (`collection.scorecard_timeout_minutes`) with nothing stored, and the wait before the next attempt has not passed. Nothing is wrong with the job: the collection job skipped only its scorecard phase and ran everything else. Each counted run wrote one WARN when it ended, `scorecard ran into its time limit and stored nothing — counted; the collection job waits before it runs scorecard for this repository again`.

*What happens next.* The first collection cycle that reaches the phase at or after `next_attempt_at` runs scorecard again, and a stored result puts the count back to 0. No repository is given up on. The rules, the query that lists the counted repositories and the way to have one tried at its next cycle are under [When scorecard keeps running into its time limit](collection-pipeline.md#when-scorecard-keeps-running-into-its-time-limit).

*One cause that was traced.* Scorecard 5.6.0 was run in local mode on one small Maven repository whose runs always ended at the limit. Run one at a time, every check ended within a second except `Vulnerabilities`, which did not end in the 25 seconds it was given; the whole run did not end in 150 seconds. The repository's `pom.xml` declared two package repositories (`<repositories>`) on a host that accepted no connection and did not refuse one either. With those two entries taken out of a copy of the `pom.xml`, the check ended in five seconds. So that check can wait, with no limit of its own, on a package repository the pom declares. Aveloxis cannot shorten that wait: the growing wait between attempts is what bounds its cost. Other causes are possible, and this one was traced on one repository only.

## `max_consecutive_failures` grows on the `activity history cycle complete` line (0.30.4)

A `max_consecutive_failures` that grows by one a day means that the same contributor's history fails every time the sweep tries it (a contributor whose fetch fails is tried again after 24 hours). Nothing is set aside automatically, and the sweep's claims are unchanged. [Contributors whose history keeps failing](monitoring.md#contributors-whose-history-keeps-failing-0304) has the query that lists them, and the WARN for each failure carries its error.

## Libyear: "not on the configured registries" and "built by the repository's own Maven build" (0.30.4)

Since 0.30.4 the WARN `libyear resolution failures for ecosystem` no longer counts a registry's "not found". It counts every other error: a 403, a 429, a server error, a timeout, an answer that is not one (a 200 that names no version of the package, such as an error body or a changed shape; a Maven repository's 200 that is not a metadata document, such as a sign-in page; a NuGet page that the package's own index lists and that is answered "not found"), a coordinate that cannot be asked about, a lookup that ended with no row and no error or that waited for a lookup that panicked, and, for Maven, every configured repository being distrusted (a distrusted repository among others is skipped, and the rest are asked). Investigate those; one ecosystem failing on every repository is an outage, not missing packages. When the replace of the inventory fails (`failed to replace the dependency inventory — the previous inventory is kept`), this WARN and the INFO lines below are still logged for that analysis: they count its lookups, not what was stored.

Two INFO lines carry the "not found" answers (a SwiftPM package, read through GitHub's API, keeps its not-found answers on the WARN):

- `libyear: dependencies not on the configured registries (every registry asked answered not found)`: every registry asked answered 404 or 410 (or, from a Maven repository, a metadata document that lists no versions; or, from npm, its document for a package whose every version was unpublished). Typical causes are private packages, typing mistakes, test fixtures, a proprietary driver, a package removed from its registry, or an artifact published only to a repository the build declares (Aveloxis never asks such a repository about a dependency's versions). The rows are kept with the status `not_on_registry`. Nothing to do, unless you trust that repository: then add it to `collection.maven_repositories`. `sample_error` is the answer about one of the dependencies; for Maven with several repositories configured it names each repository asked, with the address asked there and its answer. If this line names nearly every dependency of one ecosystem on every repository, check that registry's address in the configuration. The WARN below is raised too for a repository in which no dependency of that ecosystem was found and one of them had a registry's answer stored.
- `libyear: dependencies built by the repository's own Maven build that the configured registries do not have`: a Maven dependency on a module of the same build, asked for as its plain jar (a module packaged as a jar) or as its pom (any module; a BOM import included, which is a row only where the Maven tree is not read whole), at the version that build gives it, that every registry asked answered it does not have. Maven takes such a dependency from the build itself, so a registry not having it is expected. It was looked up as any other dependency; the row is kept with the status `built_in_repository` (it was `not_on_registry` before 0.30.4), its purl unchanged, and no libyear. A module that a registry has keeps the registry's answer.

### "dependencies a registry answered for before are answered not found now"

*What you see.* One WARN per repository and ecosystem:

`libyear: dependencies a registry answered for before are answered not found now, and no dependency of this ecosystem was found (check the registry, and for Maven collection.maven_repositories, before the dependencies; the rows are stored as not on the registry and are looked up again when the cached answers expire)`

with `manager`, `not_found_deps` (the dependencies of the ecosystem answered "not found" in this analysis: the INFO line's count), `answered_before` (how many of them are of a name a registry had answered for at the previous analysis), `sample_dep` (the first such name) and `sample_error` (the answer about it; for Maven with several repositories, each repository asked with its address and answer). Both counts take a dependency once per manifest that declares it, so `answered_before` equal to `not_found_deps` means all of them.

*What it means.* In this analysis no lookup of that ecosystem found a package, and at least one dependency that a registry had answered for at the previous analysis was answered "not found". Private packages alone do not cause it: no registry ever answered for them.

*What to check.* Start with the registry, not the dependencies. Many repositories at once: the registry answers "not found" for what it had. Check its address. For Maven, look for an entry of `collection.maven_repositories` that is wrong or was removed, or a host that was distrusted (the INFO line `maven repositories in use (a configured one is distrusted)`), and ask each address in `sample_error` for `sample_dep`. A registry that is down looks different: its timeouts and server errors are on `libyear resolution failures for ecosystem`. One repository alone: `sample_dep` may have been removed from the registry and be the only dependency of that ecosystem there.

*What happens to the data.* The rows are stored as `not_on_registry` with no libyear. "Not found" answers are reused for a day; after that each analysis asks again, and a row gets its answer back at the first analysis after the registry answers for it. No command has to be run for that.

*Its limits.*

- With several Maven repositories (the default list has two), it is raised only where no Maven dependency of the repository was found on any of them. One repository of several that stops answering raises nothing in a repository that still finds another artifact elsewhere; read the INFO line there.
- It is raised once, by a repository's first analysis after the answers change. Later analyses are silent whether or not the registry recovered, because the stored inventory then holds no registry answer to compare with. On a fleet the lines arrive over one recollection interval, one per repository, and then stop. Their absence later says nothing. To see recovery, watch the INFO line's `deps` fall, or count rows by status (the query is for Maven; name another ecosystem in `package_manager` for its rows):

  ```sql
  SELECT libyear_status, count(*)
  FROM aveloxis_data.repo_deps_libyear
  WHERE package_manager = 'maven'
  GROUP BY 1
  ORDER BY 1;
  ```

- At a repository's first analysis after an upgrade from 0.30.3 it can be raised once with no change at the registry: 0.30.3 stored a row from npm's answer for an unpublished package, and from 0.30.4 that answer is "not found". It needs a repository whose npm lookups find no package at all and that depends on an unpublished one.

- Answers are reused for a day. While a dependency of the ecosystem is still answered from that cache, the repository is not warned about; the dependencies whose answers have expired are already stored `not_on_registry`. The warning comes at the first analysis in which nothing of the ecosystem is found.
- It is not raised for a repository analysed for the first time, nor when every lookup of the ecosystem failed at the analysis before (that analysis stored no registry answer).
- It is raised again at every analysis while a manifest that cannot be parsed keeps a row a registry had answered for and another manifest declares the same name.
- When the replace of the inventory fails, the line is not written; the next analysis raises it.

`libyear: the stored inventory could not be read, so this analysis's not-found answers were not compared with it` (WARN, with `managers` and `error`): the read for that comparison failed. Nothing was claimed about the registry, and the analysis went on to replace the inventory; a failure of that has its own ERROR. Seen once, it needs nothing, though that repository's warning above is then not raised. Seen often, look at the database.

## The comparison of declared package names writes no line (0.30.5)

This entry applies only with `collection.own_package_names_compare` set to `true`. The default is `false`. The setting is a measurement: each analysis logs one INFO line of counts, `own package names: the analysis compared with the distribution worker`, and stores nothing ([what it is and what each count means](../architecture/analysis.md#declared-package-names-compared-with-the-distribution-worker-0305)).

Each message below means only that one repository has no comparison line at one analysis. No stored row, finding or coverage record is different because of it.

**No line for any repository.** Look for the start-up line. The scheduler writes it once at every start:

```bash
# Show the value the scheduler started with
grep 'msg="own package names compare"' ~/.aveloxis/aveloxis.log
```

- No such line since the last start: the likely cause is `log_level` at `warn` or `error`. The start-up line and the count line are both INFO. Set `log_level` to `info` and restart `serve`.
- The newest one says `on=false`: the key is not `true` under `collection` in the configuration file `serve` reads, or `serve` was not restarted after the change.
- It says `on=true` and there are still no lines: a line is written when a repository's analysis ends, so wait for analyses to run, and look for the messages below.

**Every line shows `worker_last_run_recorded=false` and `worker_rows=0`.** The usual reason is that the distribution worker has not run on this deployment: it is off by default (`collection.distribution_tracking_enabled`). The line then counts only what the analysis read, and the measurement compares nothing. There is a second reason, soon after a migrate: on a database that holds no row from deps.dev in `repo_distribution`, every migrate clears every last-run time, and only repositories that hold rows get one back. The worker then scans the others again in its own time. [What the worker's stored facts show](../architecture/analysis.md#what-the-workers-stored-facts-show) has the migrate's steps. A line for a repository on GitLab or another git host has `worker_rows=0` whatever the worker did, because the worker lists manifests on GitHub only.

**WARN `own package names: the manifests' declared names were not read — no comparison for this repository`**, with `repo_id`, `error`, `result` (when the reader ended in one of its named ways: `manifest_read_cpu_limit`, `manifest_read_memory_limit`, `manifest_read_timed_out`, `manifest_read_failed`), `manifest_read_cpu_seconds` and `manifest_read_memory_mb`.

*What it means.* The process that reads the clone did not hand over the declared names. `error` says why.

- `error` mentions the declared package names: the extra step of the comparison was stopped (at the processor limit, the memory limit or the clock), failed, or sent something the analysis refused. The readings the analysis needs were complete before the step began, and the analysis is the same as with the setting off.
- Otherwise look at the lines just before it for the same `repo_id`. When one of the analysis's own readings was stopped or failed, the analysis says so as it does with the setting off, and this WARN follows it. The entry *A repository's dependency analysis is stopped at a limit* above is the one to read then.

*What to do.* Nothing for the data. A repository whose readings already use most of `collection.manifest_read_cpu_seconds` gets this WARN at every collection. So does one on which the extra step itself is slow, and that one holds a collection worker, at each collection, for as long as the limits leave. Setting the key back to `false` and restarting `serve` ends that. Raising the limits for the sake of the measurement is not needed: the line is a count, and a repository without one is a repository not measured.

**WARN `own package names: the distribution worker's rows could not be read — no comparison for this repository`**, with `repo_id` and `error`.

*What it means.* The one read-only statement that fetches the repository's row and its `repo_distribution_manifest` rows failed. No line is written, because a line without the worker's side would count "the worker has none" where the truth is "not known".

*What to do.* Seen once, nothing. Seen for many repositories, look at the database: `error` carries its message.

**ERROR `goroutine panic recovered (safego)`** with `name=own-names-comparison` or `name=own-names-reading`, and `repo_id`, `panic` and `stack`.

*What it means.* A defect in the measurement itself. The analysis and its collection job went on. With `own-names-reading`, the first WARN above follows for the same repository.

*What to do.* Please report it with the line. Setting the key back to `false` stops it.

## After upgrading to 0.29.214, 0.29.215 or 0.29.216: what changed in the data

These releases changed what is stored for Maven, Gradle and lockfiles, and how much could not be estimated before a fleet ran them. Both queries are read-only; run them after one full collection cycle.

Counts can FALL after 0.29.215, and that is the release working: a Maven or Gradle dependency that had a version before can have none now, with one of three new reasons, and a finding that rested on the withheld version closes. `profile_managed`: in 0.29.215, a Maven profile of the build manages the dependency; since 0.29.216 only a profile that is active by default and declares the dependency itself with a version gives this reason (since 0.29.217 only in the pom that holds the profile), so most rows that had it get their version back. `platforms_disagree`: Gradle; more than one platform gives it a version and they do not agree in a way that can be settled. `value_not_read`: Gradle; the version is written with, or managed through, a value that is not read: an expression too long to be read whole, or (0.29.217) a variable or property the build sets in a way that is not read (a computed value, under a condition, more than once), including a property through which a Spring-imported BOM manages the dependency, and since 0.29.218 a property that is the version of a BOM that BOM imports. The same reason is given to what a BOM imported after that one would manage, and to a dependency that nothing manages, because which BOM answers for a dependency is not known while one of them is not read. The first query counts them with the older reasons (Gradle rows are stored under `maven` too). 0.29.216 moves counts both ways: versions withheld behind an inactive profile return; a parent or BOM that 0.29.215 took from a pom of the repository outside the build (a fixture, an example) is now the published pom or `inherited_not_found`; and a Gradle platform is never read from a pom of the repository.

**Maven and Gradle dependencies with no version, by the reason recorded.** 0.29.213 and 0.29.214 withhold a version when a parent or BOM that would be consulted first is not known: its lookup failed (`inherited_lookup_failed`), its repository is refused (`inherited_repository_refused`), or it was never asked for (`inherited_not_found`: a snapshot, a version range, a coordinate that cannot be resolved). The same reasons were recorded before for a dependency no pom managed at all, so compare the counts with the ones from before the upgrade if you have them.

```sql
SELECT COALESCE(NULLIF(version_reason, ''), '(no reason)') AS version_reason,
       COUNT(*) AS maven_rows_with_no_version,
       COUNT(DISTINCT repo_id) AS repositories
  FROM aveloxis_data.repo_deps_libyear
 WHERE package_manager = 'maven' AND COALESCE(current_version, '') = ''
 GROUP BY 1 ORDER BY 2 DESC;
```

**Repositories whose lockfiles could not be read at the last analysis,** by reason, and whether lockfile rows are stored for them (the page then says "Lockfiles last read ...", or "Some lockfiles could not be read ..." for `lockfiles_too_large`; for `lockfile_rows_over_limit` it says "Lockfiles last read ..."), or none is ("Lockfiles could not be read ...", for `lockfiles_too_large` too since 0.29.217). Since 0.29.306, `repo_dependency_coverage.lockfiles_failed` names each lockfile too large to read with `too_large`: its `size_bytes` and the `limit_bytes` the memory allowed. Since 0.29.216 none of these repositories is described as having no vulnerabilities while its reason is set.

```sql
SELECT c.lockfiles_unread_reason,
       EXISTS (SELECT 1 FROM aveloxis_data.repo_lockfiles l WHERE l.repo_id = c.repo_id) AS lockfile_rows_stored,
       COUNT(*) AS repositories
  FROM aveloxis_data.repo_dependency_coverage c
 WHERE c.lockfiles_unread_reason IS NOT NULL
 GROUP BY 1, 2 ORDER BY 3 DESC;
```

What to do about a repository in the second list is in the section above.

## Next steps

- [Monitoring](monitoring.md) -- use the dashboard for real-time status
- [Commands Reference](commands.md) -- CLI command details
- [Collection Pipeline](collection-pipeline.md) -- understand what each phase does

## Issues or PRs missing after a second collection round

Symptom: a repo's metadata counts (the "Meta" dashboard columns) exceed
the stored counts, and the missing items cluster in the days
immediately AFTER a completed collection round — dominated by
short-lived merged PRs and quickly-closed issues.

Cause (fixed in v0.27.139): the incremental `since` was computed as
`now − days_until_recollect` instead of the previous round's
`last_collected`, so whenever the gap between rounds exceeded the
recollect window (a backlogged queue), items whose FINAL update fell in
the head of the window were never listed by any round. Items updated
again later were rescued by later rounds, which is why the losses skew
quiet. Gap fill did not fire below its 5% threshold.

Recovery: upgrade to ≥ v0.27.139 (stops new gaps forming), then run
`aveloxis heal-collection-gaps` — it visits only the count-gap
candidates and fetches exactly the missing items. See the command's
section in commands.md.

## GitLab-only deployment: "GitHub key pool has no usable key — GitHub-only background tasks stay idle"

Since v0.29.68 a `serve` configured with GitLab keys only logs this WARN
once at startup. It is not an error: contributor breadth and enrichment,
the activity sweeps, search-resolve, the mailing-list sender resolver's API
tail, org scans and the repository-metadata backfill's GitHub candidates
(counted as `skipped_no_github_key` on its progress lines) need a GitHub
key and stay idle. The sender resolver
still runs the stages that need no forge (a noreply address parses to its
login; a sender the database already knows is attributed by the sender-ID
backfill) — and, with no forge to ask, a human sender it cannot resolve
becomes an email-only contributor without the API ever being asked (if a GitHub key is added later, search-resolve
converges those rows by email). The distribution scanner is GitHub-only, so
the distribution worker produces nothing: a GitHub repository's scan fails
and strikes toward the sideline with its stored snapshot kept (the v0.29.55
decision — a scan that never asked GitHub must not replace the
GitHub-sourced rows), and other repositories complete with no evidence, as
always. Before v0.29.68 the idle tasks ran against the empty
pool — breadth recorded whole batches as attempted and three tickers logged
an unanswered WARN each tick. Add a GitHub key (`aveloxis add-key <token>
--platform github`) and restart to enable them.

The GitHub-only deployment has the mirror case in one place: the
repository-metadata backfill's GitLab candidates need a usable GitLab key.
Without one they are skipped, logged once per run and counted as
`skipped_no_gitlab_key` on its progress lines, not as failures; they stay
candidates and are asked at the first restart with a GitLab key (v0.29.69).
