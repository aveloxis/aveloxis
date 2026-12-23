# Monitoring

Aveloxis includes a built-in web dashboard and REST API for monitoring collection progress.

---

## Dashboard

### URL and configuration

The monitoring dashboard is served by `aveloxis serve` at the address specified by the `--monitor` flag:

```bash
# Default: http://localhost:5555
aveloxis serve --monitor 127.0.0.1:5555

# Custom port
aveloxis serve --monitor 127.0.0.1:5556
```

Open your browser to `http://localhost:5555` (or your configured address).

**The monitor has no sign-in and must not be exposed.** It is a diagnostics
page for the host serve runs on: anyone who can reach the address reads the
whole queue, every repository's last error, and can re-prioritize a
repository. Keep it on the loopback address (the default) and reach it over
SSH port forwarding (`ssh -L 5555:127.0.0.1:5555 host`) when you are not on
the host. Binding it to another interface (`--monitor 0.0.0.0:5555`) publishes
it to that network. Administrators of the web GUI have the same queue, with
sign-in, at `/monitor` (see [Web GUI](web-gui.md), "Administration").

The dashboard auto-refreshes every `monitor.refresh_seconds` (default 60).

---

### Queue statistics

The top of the dashboard shows aggregate queue statistics:

| Metric | Description |
|---|---|
| **Total** | Total number of repos in the queue |
| **Queued** | Repos waiting to be collected |
| **Collecting** | Repos currently being collected by a worker (never more than the worker count) |
| **Parked (drain / heal)** | Repos parked while serve processes leftover staging data from the previous run, or while `aveloxis heal-collection-gaps` heals them (v0.29.64). They hold no worker slot, so they are counted here rather than as Collecting. Serve releases its parked set when it stops, and the heal command releases its own when it exits or is interrupted (v0.29.65) |

---

### Repo status table

Below the statistics, a paginated table shows the queue ordered by
`collecting` first, then `queued`, then priority and due date.

| Column | Description |
|---|---|
| **Repo** | Repository owner/name |
| **Status** | Current status: `queued`, `collecting`, `completed`, `failed` |
| **Priority** | Queue priority (lower = collected sooner) |
| **Due Time** | When the repo is next eligible for collection |
| **Last Run** | Results of the most recent collection (entity counts, errors) |
| **Actions** | Boost button to push the repo to the front |

### Search and pagination (v0.18.6)

The dashboard supports a search box and per-page selector above the table,
and Prev/Next controls below it. Query parameters:

| Parameter | Default | Notes |
|---|---|---|
| `page` | `1` | 1-based page number |
| `page_size` | `100` | Rows per page; capped at `500` |
| `q` | *(empty)* | Case-insensitive substring match on `repo_owner` or `repo_name` |

Example: `http://localhost:5555/?q=apache&page_size=200&page=2`.

Before v0.18.6 the dashboard rendered every row on a single page and
issued one `SELECT` per row to look up repo metadata (N+1). On large
fleets that combination (1) made the page slow to render during active
collection and (2) competed with collection workers for pgx pool
connections. The dashboard now issues three queries total per refresh
(`QueueStats`, `ListQueuePage`, and a batched `GetReposBatch` +
`GetRepoStatsBatch`), regardless of fleet size.

---

### Boost button

Each queued repo has a **Boost** button that pushes it to the top of the queue. Clicking Boost:

1. Sets the repo's priority to 0
2. Sets its due time to now
3. The scheduler will collect it next (after the current in-progress repos finish)

This is equivalent to running `aveloxis prioritize <url>` from the CLI.

---

## REST API endpoints

The monitoring server exposes a REST API for programmatic access.

### `GET /api/queue`

Returns the full queue state as JSON.

```bash
curl http://localhost:5555/api/queue
```

Response:

```jsonc
[
  {
    "repo_id": 42,
    "repo_git": "https://github.com/chaoss/augur",
    "status": "collecting",
    "priority": 100,
    "due_at": "2026-04-05T12:00:00Z",
    "last_collected_at": "2026-04-04T12:00:00Z"
  }
  // ...more rows
]
```

### `GET /api/stats`

Returns aggregate queue statistics.

```bash
curl http://localhost:5555/api/stats
```

Response:

```json
{
  "stats": {
    "queued": 150,
    "collecting": 4,
    "draining": 3,
    "total": 200
  },
  "last_refreshed": "2026-09-23T13:04:05Z",
  "next_refresh": "2026-09-23T13:05:05Z"
}
```

`draining` counts the parked repos shown as **Parked (drain / heal)**. The
stats are cached for 60 seconds, and the two timestamps say when they were
read and when they are read next.

### `POST /api/prioritize/{repoID}`

Pushes a repo to the top of the queue by its `repo_id`.

```bash
curl -X POST http://localhost:5555/api/prioritize/42
```

Returns 200 on success, `404` when the repository has no queue row, and `409` with the text `repository already collecting data` when a worker holds its queue row (status `collecting`): nothing is changed, and the request is to be made again when that collection has finished (since 0.29.335). A request from another site — an `Origin` or
`Referer` on a different host, or a browser's `Sec-Fetch-Site: cross-site`
— is refused with 403 and logged (0.29.125): the monitor has no sign-in,
so a page elsewhere must not be able to post this from an operator's
browser. The `curl` above sends neither header and passes.

---

## Log output

Aveloxis logs to standard output. The verbosity is controlled by the `log_level` setting in `aveloxis.json`.

### INFO level (default)

At the default INFO level, you see per-repo progress:

```
INFO  starting collection for chaoss/augur (repo_id=42)
INFO  prelim: URL OK, no redirect
INFO  phase1: staged 234 issues, 189 PRs, 1042 events, 523 messages
INFO  phase2: processed 234 issues, 189 PRs, 1042 events, 523 messages
INFO  phase3: facade: 15234 commits from git log
INFO  phase4: resolved 892/1204 commit authors
INFO  phase5: enriched 45 contributor emails
INFO  phase6: analysis: 312 dependencies, 287 libyear entries, 1523 repo_labor rows
INFO  completed chaoss/augur in 2m34s
```

### Per-phase times on the job-complete line (0.30.4)

Each `job complete` line carries the time the job spent in each phase it entered, under `phase.`, in the order the job entered them:

```
INFO job complete repo_id=42 owner=chaoss repo=augur success=true duration=2m34s issues=234 prs=189 phase.prelim=1.2s phase.api_collection=41.3s phase.facade_analysis=1m38s phase.commit_resolution=12.4s phase.sbom=400ms phase.vulnerability_scan=900ms
```

The keys are the phase names of the `collection slots` line with spaces and slashes turned into underscores: `prelim` (from the job's start until the API collection begins: the host check and the rename and gone check), `api_collection` (the staged collection, the open-item refresh and gap fill), `facade_analysis` (the clone or fetch, git log, dependency and libyear analysis, scc, and scorecard with its wait for a free scorecard slot), `commit_resolution`, `sbom` and `vulnerability_scan`. A phase entered twice is added up. The times end when the job's `duration` ends, before the completion is recorded. A repository with no API collection (generic git, or a GitLab repository on a host other than the configured instance) has no `api_collection` key. A job skipped or failed before its phases (a repository found gone, for example) writes no `job complete` line, so its prelim time is not shown. These are observations only: they change nothing, and they answer which jobs, rather than which phases in aggregate, hold the workers.

### Contributors whose history keeps failing (0.30.4)

The contributor history sweep writes a WARN for a contributor whose history it could not fetch or store, and does not try that contributor again for 24 hours. The WARN says how many times in a row this has happened, as `consecutive_failures`:

```
WARN activity history: fetch failed — will retry on next claim login=someone windows=21 error="..." consecutive_failures=3
```

The sweep's summary line says how many of the cycle's failures were repeats (`failed_repeat`, a count above 1) and the highest count it saw (`max_consecutive_failures`):

```
INFO activity history cycle complete claimed=150 stored=147 marked_no_data=1 failed=2 failed_repeat=1 max_consecutive_failures=3 window_days=180 concurrency=8 window_concurrency=4 duration=44m10s
```

A `max_consecutive_failures` that grows by one a day means the same contributor fails every time it is tried.

The count is kept in `contributors.gh_history_failures`. A stored history sets it back to 0. So does an answer that marks the contributor as done without a history: GitHub's own answer about the account (not found or forbidden, for example), or an account with no contribution years. A shutdown counts nothing. Counting starts when the column is added, so failures from before the upgrade to 0.30.4 are not in it.

These are observations only. The count changes nothing about which contributors the sweep claims, in what order, or how often.

To list the contributors with the most failures in a row:

```sql
SELECT gh_login, gh_history_failures, gh_history_failed_at
FROM aveloxis_data.contributors
WHERE gh_history_failures > 0
  AND COALESCE(cntrb_deleted, 0) = 0
ORDER BY gh_history_failures DESC, gh_history_failed_at DESC
LIMIT 50;
```

`gh_history_failed_at` is the time of the last failure. No index holds the count, so the query reads the whole contributors table.

### DEBUG level

At DEBUG level, you see individual API calls, staging writes, contributor resolution details, and SQL operations. Useful for troubleshooting but very verbose.

### Where logs go

Logs are written to standard output (`stdout`). To save logs to a file:

```bash
aveloxis serve --monitor 127.0.0.1:5555 2>&1 | tee aveloxis.log
```

Or redirect:

```bash
aveloxis serve --monitor 127.0.0.1:5555 > aveloxis.log 2>&1 &
```

For production deployments, run all three processes under systemd — units,
boot persistence, the graceful-shutdown prerequisite (v0.27.25+), and the
PATH gotcha for the external tools are covered in
[Running Aveloxis as a Service](running-as-a-service.md). Under systemd,
logs go to the journal:

```bash
journalctl -u aveloxis@serve -f
```

---

## Checking status via psql

You can also query the queue directly in PostgreSQL:

```sql
-- Queue summary
SELECT status, COUNT(*)
FROM aveloxis_ops.collection_queue
GROUP BY status;

-- Currently collecting
SELECT q.repo_id, r.repo_owner, r.repo_name, q.locked_at
FROM aveloxis_ops.collection_queue q
JOIN aveloxis_data.repos r ON r.repo_id = q.repo_id
WHERE q.status = 'collecting';

-- Repos whose last job left a message: a failure, a skipped job's reason,
-- or rows collected but not written. A job that succeeded can leave one,
-- and the status is queued either way, so read the message.
SELECT q.repo_id, r.repo_owner, r.repo_name, q.last_error
FROM aveloxis_ops.collection_queue q
JOIN aveloxis_data.repos r ON r.repo_id = q.repo_id
WHERE q.last_error IS NOT NULL AND q.last_error != '';

-- Staging table size (should be near 0 when not collecting)
SELECT COUNT(*) AS staged_rows
FROM aveloxis_ops.staging;
```

## Subsystem health (`aveloxis_status`)

`aveloxis_ops.aveloxis_status` records system-level health per subsystem — set by startup preflights so a failure that means a subsystem "will never work until fixed" is visible instead of silently degrading. The first subsystem is **scancode** (a corrupt host libmagic that wedges every scan):

```sql
SELECT status_name, status, status_detail, data_collection_date
FROM aveloxis_ops.aveloxis_status;
```

A `status = 'broken'` row needs operator attention — `status_detail` names the fix. For the scancode/libmagic case, see [Troubleshooting → Scancode produces no results](troubleshooting.md) and [ScanCode Worker §13](../architecture/scancode.md).

---

## Next steps

- [Scaling](scaling.md) -- worker count and throughput tuning
- [Troubleshooting](troubleshooting.md) -- diagnosing common issues
- [Commands Reference](commands.md) -- CLI command details
