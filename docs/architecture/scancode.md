# ScanCode Worker (v0.21.0+)

Per-file license + copyright + package detection is performed by ScanCode Toolkit ([aboutcode-org/scancode-toolkit](https://github.com/aboutcode-org/scancode-toolkit)) in a dedicated worker pool inside `aveloxis serve`, decoupled from the per-repo collection pipeline.

This document covers the design and operation of that worker. Operator-facing tuning lives in [`docs/getting-started/configuration.md`](../getting-started/configuration.md#scancode-worker-v0210); this file explains *why* the system looks the way it does.

## 1. What scancode does (and doesn't)

Scancode walks a working-tree checkout of a repository and emits per-file findings:

- License expression(s) detected — both raw and normalized SPDX.
- Copyright statements and the holder names extracted from them.
- Package manifests detected and their declared dependencies.
- Detection metadata (line numbers, match percentage, etc.).

Results land in `aveloxis_scan.scancode_scans` (one row per scan run) and `aveloxis_scan.scancode_file_results` (one row per file with at least one detection). Previous rows are rotated to `*_history` tables before each new scan.

**Scancode does NOT generate SBOMs.** SPDX and CycloneDX SBOMs are produced by Phase 6 of the per-repo collection pipeline (`internal/collector/sbom.go`) and refreshed on every collection cycle. SBOM generation uses scancode's license data as enrichment when available, but the SBOM artifact itself is regenerated independently.

## 2. Why the worker was decoupled (the 2026-05-14 incident)

Pre-v0.21.0 scancode ran inline in `AnalysisCollector.AnalyzeRepo` as Phase 4 of the per-repo collection pipeline, gated by a package-level 2-slot semaphore in `internal/collector/scancode.go`.

At fleet scale this shape doesn't work. On 2026-05-14, operator-side investigation of a 180-worker production fleet found 177 of 180 worker goroutines parked at `scancode.go:114` (the semaphore acquire) for 7+ hours. The two slot-holders were Linux-kernel-scale repos whose scans legitimately took hours; the other 177 worker goroutines were holding their `collection_queue` row locks the whole time, blocking other operations on those repos.

This is the same architectural anti-pattern v0.19.7 fixed for `PopulateAffiliations`: doing work-that-doesn't-fit-the-per-job-budget inside per-job code paths inevitably stalls the worker pool at scale. The fix follows the same pattern — move the work to a dedicated periodic ticker / worker pool.

The v0.21.0 worker:

- Runs in goroutines independent of the main collection pool. A slow scancode run can't park collection workers.
- Has its own concurrency cap (`collection.scancode_workers`, default 2) so operators can dial it independently of the collection worker count.
- Re-clones each repo (`git clone --depth 1`) instead of sharing the facade's bare clone, eliminating cross-worker filesystem-lock hazards.
- Defaults to a 6-month cadence (was 30 days inline) because per-file license headers in source code change rarely on that timescale.

## 3. Architecture

### 3.1 Components

```
                              aveloxis_data.repos
                              ├── scancode_last_run
                              ├── scancode_version
                              ├── scancode_locked_at
                              ├── scancode_locked_pid
                              ├── scancode_locked_boot_id
                              └── scancode_output_path
                                       ▲
                                       │
              ┌────────────────────────┼───────────────────────┐
              │                        │                       │
              ▼                        ▼                       ▼
       claim query              record lock state      mark complete /
   (FOR UPDATE SKIP LOCKED)     (after cmd.Start)        clear lock
              │                        │                       ▲
              │                        │                       │
              ▼                        ▼                       │
        ┌───────────┐             ┌─────────┐             ┌────────┐
        │dispatcher │──jobs chan─▶│ runner  │──exec──────▶│scancode│
        │ (90s tic) │             │  pool   │             │  proc  │
        └───────────┘             │ (N=2)   │             └────────┘
                                  └─────────┘
              ▲
              │
              │ on Run() startup
        ┌─────────────┐
        │ recover     │  reads ListLockedScancodeRows,
        │ Orphans     │  applies 4-state decision (§5)
        └─────────────┘
```

### 3.2 The lifecycle of a single scan

1. **Dispatcher claim** (paced by `scancode_start_interval_s`, default 90s, divided by the worker count: successful starts are at least `scancode_start_interval_s / scancode_workers` apart — see §3.3): the dispatcher calls `ClaimNextScancodeRepo(ctx, cadence)`. The SQL uses `FOR UPDATE SKIP LOCKED` against `aveloxis_data.repos` filtered by:
   - `collection_queue.last_collected IS NOT NULL` — the repo has been collected at least once. Newly-added repos collect basic metrics first; scancode runs against them only after the first collection completes.
   - `repo_archived = FALSE` (or NULL).
   - `scancode_last_run IS NULL OR < NOW() - cadence` — cadence gate.
   - `scancode_locked_at IS NULL OR < NOW() - staleLockWindow` — stale-lock fallback (the silent-corpse safety net; the explicit `recoverOrphans` pass is the primary recovery path). v0.27.6: the window is DERIVED by the worker as `scancode_run_timeout_cap_hours + 2h` (26h at defaults), floored at 12h. The pre-v0.27.6 bare 12h constant undercut the 24h adaptive-timeout cap — any scan past 12h had its lock treated as stale and a SECOND worker claimed the same repo (confirmed interleaving in the June 2026 logs).
2. **Lock acquired**: the same SQL statement sets `scancode_locked_at = NOW()` on the candidate row and returns the (repo_id, owner, name, git_url) tuple. The row is now claimed atomically.
3. **Job sent to runner channel**: dispatcher writes the job; if no runner slot is free the dispatcher blocks until one is — this is the documented concurrency cap.
4. **Runner picks up job**:
   - Creates a fresh shallow clone: `git clone --depth 1 <repo_git> <scancode_clone_dir>/repo_<id>_<unix_ts>`. The shallow clone is enough for scancode (it walks current file state, not history).
   - Spawns scancode via `exec.CommandContext(ctx, "scancode", "-clpi", "--json", outputPath, ...)`.
   - Calls `cmd.Start()` (NOT `cmd.Run()`) so the OS PID is available *immediately*. Calls `cmd.Wait()` next to actually wait for completion.
   - Between `Start` and `Wait`, calls `store.RecordScancodeLockState(repoID, pid, bootID, outputPath)`. **This is the critical step** that makes crash recovery work — if aveloxis is killed before `cmd.Wait()` returns, the next aveloxis startup has the (pid, boot_id, output_path) tuple in the DB and can recover (see §5).
5. **Scan completes**: runner parses the JSON output, calls `ingestScancodeOutput()` to write `scancode_scans` + `scancode_file_results` (with history rotation), and calls `store.MarkScancodeComplete(repoID, version)`. That UPDATE atomically:
   - Sets `scancode_last_run = NOW()` and `scancode_version = $version`.
   - Clears all four lock columns (`scancode_locked_at`, `scancode_locked_pid`, `scancode_locked_boot_id`, `scancode_output_path`).
6. **Cleanup**: the runner's deferred `os.RemoveAll(tempDir)` removes the clone directory.

On any failure path (clone error, scancode crash, JSON parse error, ingest error) the runner calls `store.RecordScancodeFailure(repoID)`: the lock is cleared, a strike is counted, and the claim leaves the repository alone until its backoff has passed; the tenth strike in a row sidelines it for the cadence. Since 0.30.4 the same holds when the write that ends a scan fails: the skip stamp, the completion stamp (the ingested rows stay) or the timeout record. A scan cut short by a stop is released with `store.ClearScancodeLock(repoID)` and no strike (§6).

### 3.3 Dispatcher pacing: a start gap per worker (v0.21.3, v0.29.70)

The pacing semantic for `scancode_start_interval_s` changed twice: v0.21.3 replaced a ticker with a minimum gap between starts, and v0.29.70 made that gap per worker. Both changes matter for first-pass throughput.

**Pre-v0.21.3 design (broken at scale)**: the dispatcher was driven by `time.NewTicker(startInterval)` — one claim attempt per tick, regardless of how many workers were idle. At 90 s/tick the claim rate capped at 40 claims/hour while 7 workers with ~3-minute scans had capacity for ~140.

**v0.21.3 design**: the dispatcher maintains a `nextStartAllowed time.Time` deadline that's stamped *after* each successful start. It then loops as fast as the runtime allows, gating each claim on `time.Now() >= nextStartAllowed`. The unbuffered jobs channel provides back-pressure — when all N workers are busy, the dispatcher's send blocks naturally and no over-claiming happens. It did not lift the 40/hour cap, though (below).

**v0.29.70: the gap is per worker.** The v0.21.3 gate still stamped ONE
global gap after every start, so starts per hour were at most
3600 / `scancode_start_interval_s` — 40 an hour at the 90-second default,
whether 2 workers or 7. The estimates this section used to give (~140 an
hour, a ~12-day first pass of 40K repositories) were therefore wrong: the
real first pass was ~42 days, dispatcher-bound. Since v0.29.70 the spacing
between starts is `scancode_start_interval_s` **divided by**
`scancode_workers` (the startup line logs it as `start_gap`).

Operational effect:
- **Starts per hour** are at most 3600 × workers / `scancode_start_interval_s`:
  80 at 2 workers, 280 at 7 (90 s default). With ~3-minute scans the
  workers are the limit — 40/hour at 2, ~140/hour at 7.
- **Restart**: starts stay evenly spaced, one per `start_gap` (45 s at 2
  workers, ~13 s at 7) until every worker is busy — no burst of clones.
- **Steady state**: when all workers are busy the dispatcher waits on the
  unbuffered send; a freed runner gets the next job after `start_gap`.

For a 40K-repo fleet with `workers=7` and ~3-min average scan time:
- Worker capacity: 7 × (60 / 3) = ~140 repos/hour (starts allow up to 280)
- 40,000 ÷ 140 = ~286 hours ≈ **~12 days first-pass**

At ~50 MB per clone, 7 workers average about 7 GB/hour (~16 Mbit/s) of
clone traffic, the facade's clones on top. To start more slowly, raise
`scancode_start_interval_s` (the gap per worker); to scan more, raise
`scancode_workers`.

## 4. Cadence rationale (180 days default)

Per-file license + copyright headers in source files are near-immutable on the timescale that matters. A 6-month cadence catches:

- New files added to the repo since the last scan.
- Wholesale license changes (rare — but they happen, e.g. a project changes from GPL to MIT).
- Scancode version improvements (newer scancode versions detect licenses older versions missed).

It does NOT catch dependency-license changes, but those don't flow through scancode anyway — they're handled by Phase 4 dependency scanning + Phase 6 SBOM generation, both per-cycle.

Pre-v0.21.0 the inline cadence was 30 days, which produced one full re-scan of the whole fleet every month. At fleet scale (100K+ repos), that's a large continuous load for almost no fresh data. 180 days is a reasonable default; operators can dial via `collection.scancode_cadence_days`.

## 5. Crash recovery — the four-state table

On `aveloxis serve` startup, `ScancodeWorker.Run()` calls `recoverOrphans(ctx)` *before* the dispatcher starts claiming new jobs. The recovery pass examines every row with `scancode_locked_at IS NOT NULL` and applies one of four decisions:

| State | Detection | Action |
|---|---|---|
| **Reboot survivor** | stored `boot_id` ≠ current `/proc/sys/kernel/random/boot_id` | Scancode subprocess is definitively dead (the kernel that hosted it no longer exists). Clear all lock columns. |
| **Live orphan** | boot_id matches AND `kill(-0, pid)` succeeds | Subprocess survived a previous aveloxis crash and is now an orphan of init. Spawn a monitor goroutine that polls every 30s; when the PID dies, attempt to ingest the output file if present. |
| **Recoverable corpse** | boot_id matches, PID is dead, output file exists and parses | Scan finished but aveloxis crashed before ingest. Ingest the orphaned output, then clear the lock. Since 0.30.4, if the database refuses the result's rows or cannot be reached, the lock and the result are left and the next start ingests it (WARN `scancode recover: the orphaned result could not be stored — lock and result left for the next start`); the same holds for the result of a live orphan that has ended (`scancode orphan monitor: the orphan's result could not be stored — lock and result left for the next start`). A result that does not decode is cleared. Nothing in a running worker tries the kept result again; only a start does. A worker that is running claims the repository and scans it afresh once the lock, which was set when the scan started, is older than the stale-lock window (26 hours by default). |
| **Lost run** | boot_id matches, PID dead, no usable output | Scan died mid-flight. Clear the lock; the row will re-run on the next cadence tick. |

The boot_id check is what makes the PID check reliable. Linux PIDs are reused — a stored PID of 12345 from before a reboot could legitimately match an unrelated process after the reboot. The boot_id (kernel-generated UUID, changes on every boot) lets the recovery pass decide unambiguously.

On non-Linux dev machines (e.g. macOS) the `/proc` path is absent and `readBootID()` returns an empty string. The recovery pass treats empty boot_id as "unknown" and falls through to the PID check; correctness is preserved (PID reuse is rare on a single boot).

A stop does not end a scan the worker found at start (0.30.4). The shutdown sweep leaves the clone directory of a live orphan that is still running and of a recovered result that was ingested but could not be stamped; the next start finds the first still running, or its result, and ingests the second again. A stop that lands in the ingest of such a result leaves its lock and the result. A worker that never read the lock rows (stopped during its start, or the read failed) removes no clone directory; the next start's sweep removes the ones no lock names. Before 0.30.4 the shutdown sweep removed every clone directory, and the next start reported such a scan as a lost run.

## 6. Graceful shutdown

When the scheduler's context is cancelled (`aveloxis stop serve`; on a dedicated host `aveloxis stop scancode-worker` — the worker's `Run` performs the same steps and the process closes its pool after it returns):

1. The dispatcher exits immediately on its `<-ctx.Done()` arm. No new claims happen.
2. The dispatcher closes the jobs channel.
3. Runners that were idle return immediately (their `range jobs` loop terminates).
4. Runners that were mid-scan see their subprocess killed: since v0.23.3 the scan runs in its own process group and `cmd.Cancel` SIGKILLs the whole group on ctx cancel (v0.23.7 also kills stragglers on function exit). The runner then classifies the kill as a **shutdown**, not a failure or a wall-clock timeout (v0.28.18): the lock is cleared, no strike or timeout attempt is recorded, no failure artifacts are written, and one INFO line (`scan interrupted by shutdown`) is logged. The same applies to a shutdown that lands during the clone or before the lock state is recorded. The repo re-claims on the next dispatch.
5. `Run()` waits for the runners' DB bookkeeping — the post-kill `cmd.Wait`, then the lock clear or the completion-stamp retry on a background context — for up to `collection.scancode_shutdown_grace_minutes` (default 0 since v0.23.7) plus a fixed allowance (`ScancodeShutdownBookkeepingGrace`, 70 s), and signals `BookkeepingDone`. The scheduler waits for that signal with the same bound before it closes the database pool, so the lock clear is never raced by the close; the clone-directory removal that follows needs no pool and is not waited for (the startup sweep covers what a process exit cuts). Note that the grace knob cannot let a scan FINISH — every scan dies at cancel (step 4); it only lengthens the bookkeeping wait, and the layers above (the `serve` process join, `aveloxis stop`'s backend poll, systemd's `TimeoutStopSec`) size their budgets from it.
6. Only if the process exits before a runner finishes that bookkeeping (a SIGKILL of aveloxis itself, or the allowance expiring under a stuck `cmd.Wait` — logged as `shutdown grace expired`) does a lock survive; it is tracked via the `(pid, boot_id, output_path)` triple recorded in step 4 of §3.2, and the next aveloxis startup's `recoverOrphans` pass adopts it (§5). A shutdown that lands in the ingest or the completion stamp is handled the same way (the stamp is retried once on a background context). A lock also survives when the stop arrives while a lock clear or a failure record is in flight on the worker's own context (0.30.4): that write is not made again and is not logged as a failure, and the next start's recovery clears the lock.

The grace knob is a leftover of the pre-v0.23.3 design in which the subprocess survived the cancel; since the kill on cancel it only stretches the bookkeeping wait. The default is 0 because a subprocess that outlives aveloxis cannot deliver its output back (v0.23.7).

## 7. Force-rerun cookbook

Cadence is enforced at claim time via the `scancode_last_run` column. To force a rescan, clear that column:

```sql
-- Single repo
UPDATE aveloxis_data.repos SET scancode_last_run = NULL
WHERE repo_owner = 'apache' AND repo_name = 'doris';

-- All repos that ran on a specific scancode version (e.g. after upgrade)
UPDATE aveloxis_data.repos SET scancode_last_run = NULL
WHERE scancode_version = '32.5.0';

-- Whole fleet
UPDATE aveloxis_data.repos SET scancode_last_run = NULL;
```

The claim query orders by `scancode_last_run NULLS FIRST`, so cleared repos move to the head of the queue and get claimed on subsequent dispatcher ticks. The order between cleared repos is `repo_id ASC` (stable).

## 8. Configuration reference

All five knobs live under the `collection` block in `aveloxis.json`:

| Key | Default | Purpose |
|---|---|---|
| `scancode_workers` | `2` | Max concurrent scancode subprocesses. Raise on machines with spare CPU cores. |
| `scancode_start_interval_s` | `90` | The start gap **per worker**: successful claim starts are spaced `scancode_start_interval_s / scancode_workers` apart (v0.29.70; logged as `start_gap`), so throughput scales with workers and starts stay evenly spaced after a restart. Through v0.29.69 the whole interval separated every start, capping starts at 3600/interval per hour whatever the worker count. See §3.3. |
| `scancode_cadence_days` | `180` | Minimum days between successive scans on the same repo. Per-file licenses change rarely. |
| `scancode_clone_dir` | `/tmp/aveloxis-scancode` | Parent directory for per-run shallow clones. Size for ~50 MB × workers peak. |
| `scancode_shutdown_grace_minutes` | `0` | Extra wait, on top of the fixed bookkeeping allowance, for the runners' post-kill DB bookkeeping on `aveloxis stop`. It canNOT let a scan finish — every scan dies at cancel (§6 steps 4–5); a lock survives only if the process exits before its bookkeeping does, and the next start's `recoverOrphans` (§5) adopts it. |

See [`docs/getting-started/configuration.md`](../getting-started/configuration.md#scancode-worker-v0210) for the tuning rationale per knob.

## 9. UX: the "last run" signal

The repo detail page in the web GUI shows:

> **Last run:** 2026-04-08 (scancode 32.5.0)

Or, for never-scanned repos:

> **Last run:** *not yet run — will run in the next scancode worker cycle*

The data flows from `aveloxis_data.repos.scancode_last_run` (written by `MarkScancodeComplete`) through the `/api/v1/repos/{id}/scancode-licenses` endpoint's `last_run` field to the rendered HTML.

## 10. Observability — what to grep in `aveloxis.log`

| Log line | When it fires | Meaning |
|---|---|---|
| `scancode worker started workers=N start_interval=... start_gap=...` | Once at startup | The pool is alive with N runners; `start_gap` is the effective spacing between starts (start_interval ÷ workers). If absent, scancode is disabled (binary not installed or `mkdir scancode_clone_dir` failed). |
| `scancode preflight: healthy` | Once at startup | The §13 health check passed — the toolchain works. |
| `scancode preflight: SYSTEM-LEVEL FAILURE — scancode will not work until fixed` | Once at startup (ERROR) | The §13 health check detected a systemic failure (corrupt libmagic, a repeated error, or no JSON). Read the `detail` field; `aveloxis_ops.aveloxis_status` is also set to `broken`. |
| `scancode binary not installed; ScancodeWorker disabled` | Startup | Install with `aveloxis install-tools`, then restart serve. |
| `scancode recoverOrphans: examining locked rows count=...` | Startup | Recovery pass found stale locks. Followed by per-row decisions. |
| `scancode recover: reboot survivor — clearing lock` | Startup | Case 1 of §5. |
| `scancode recover: live orphan detected — spawning monitor` | Startup | Case 2 of §5. Monitor goroutine will log on completion. |
| `scancode recover: ingested orphaned scancode result` | Startup or monitor | Case 3 of §5 — orphaned data recovered. |
| `running ScanCode repo_id=... owner=... pid=...` | Per scan | Scan started; PID is the subprocess we're tracking. |
| `scancode worker complete repo_id=... version=...` | Per scan | Scan succeeded and was ingested. |
| `scancode runOne: scancode subprocess failed ... pid=...` | Per scan failure | Failure recorded (strike + backoff); lock cleared. |
| `scancode runOne: scan interrupted by shutdown — lock cleared, no strike recorded` | On stop, per in-flight scan | The kill was the shutdown's; nothing recorded, the repo re-claims next dispatch. |
| `goroutine panic recovered (safego) unit=scan repo_id=... owner=... repo=... name=scancode-runner panic=...` | A scan that panicked (ERROR, since 0.30.4) | Recorded as a failed scan (strike + backoff), lock cleared; the runner takes the next repository. During a stop the lock is cleared with no strike. |
| `scancode worker ended: its dispatcher panicked outside a pass and cannot go on ...` | A dispatcher panic outside one pass (ERROR, since 0.30.4) | No repository is claimed for a scan until the process restarts; scans in flight run to their end. A panic inside one pass is logged and the dispatcher claims again after five seconds. |
| `scancode runOne: MarkScancodeSkipped failed — recorded as a failed scan`, `scancode runOne: MarkScancodeComplete failed — the scan is ingested; recorded as a failed scan`, `scancode runOne: RecordScancodeTimeout failed — recorded as a failed scan` | The write that ends a scan failed (WARN, since 0.30.4) | Lock cleared, strike recorded, backoff started; a completed scan's ingested rows stay. `RecordScancodeFailure failed` right after means the lock stays: a skip's is cleared by the lock check in 5 to 10 minutes, any other at the stale window or the next start. |
| `scancode runOne: timeout record interrupted by shutdown — lock cleared, the timeout is not counted` | On stop (INFO, since 0.30.4) | The stop arrived while a timeout was being recorded; nothing is counted. |
| `scancode shutdown sweep: left the clone directories of scans this worker did not start ...` | On stop (INFO, since 0.30.4) | `repo_ids` names the scans found at start that are still running, or whose result could not be stamped; their directories are kept for the next start. |
| `scancode shutdown sweep: the locks were not read at this start ...` | On stop (INFO, since 0.30.4) | The worker stopped before it read the lock rows, or the read failed: no clone directory is removed. |
| `scancode recover: the orphaned result could not be stored — lock and result left for the next start`, `scancode orphan monitor: the orphan's result could not be stored — lock and result left for the next start` | Startup or monitor (WARN, since 0.30.4) | The result was read and the database refused its rows or could not be reached. No strike: the scan did not fail. The lock and the result file stay, and the next start ingests the result. |
| `scancode recover: ingest of an orphaned result interrupted by shutdown — lock left for the next start`, `scancode orphan monitor: ingest interrupted by shutdown — lock left for the next start` | On stop (INFO, since 0.30.4) | A recovered result was being ingested; its lock and the result are left. |
| `scancode worker shutdown grace expired ...` | On stop | Runners still inside their post-kill bookkeeping past the grace + allowance; their locks are recovered on next startup. |

## 11. Code map

| File | Purpose |
|---|---|
| `internal/collector/scancode_worker.go` | The worker itself: `ScancodeWorker` struct, `Run`, `dispatcher`, `runner`, `runOne`, `recoverOrphans`, `monitorOrphan`. |
| `internal/collector/scancode.go` | JSON parsing + ingest (`ingestScancodeOutput`). Shared between the worker and any future direct caller. |
| `internal/db/scancode_worker_store.go` | Store methods: `ClaimNextScancodeRepo`, `RecordScancodeLockState`, `MarkScancodeComplete`, `ClearScancodeLock`, `ListLockedScancodeRows`. |
| `internal/db/scancode_store.go` | Pre-existing scancode data access (file results, freshness reads). `ScancodeFreshness` is new in v0.21.0. |
| `internal/db/migrate.go` | Six column additions + partial index + backfill from `aveloxis_scan.scancode_scans`. |
| `internal/scheduler/scheduler.go` | `Config.Scancode*` fields, default values, goroutine spawn in `Run()`. |
| `internal/config/config.go` | `CollectionConfig.Scancode*` fields and accessor methods. |
| `internal/api/server.go` | `handleScancodeLicenses` returns `last_run` + `scancode_version` in addition to licenses + copyrights. |
| `internal/web/templates.go` | Repo detail page renders the freshness signal above the source-code-licenses table. |

## 12. Regression guards

The v0.21.0 work added these tests as architectural pins. A future refactor that breaks any of them fails the build before it ships:

| Test | Pins |
|---|---|
| `TestAnalyzeRepoNoLongerInvokesScancode` | `AnalyzeRepo` does NOT call `scanScanCode`. |
| `TestScancodeSemaphoreNoLongerExists` | `scancode.go` does NOT declare `scancodeSem`. |
| `TestScancodeNoLongerHas30DaySkipCheck` | `scancode.go` does NOT contain the inline cadence check. |
| `TestRunOneSplitsStartFromWait` | `runOne` calls `cmd.Start()` + `cmd.Wait()`, NOT `cmd.Run()`. |
| `TestRunOnePersistsPidAndBootId` | `runOne` calls `RecordScancodeLockState` between Start and Wait. |
| `TestRunOneClearsLockOnSuccess` / `TestRunOneClearsLockOnFailure` | Lock-clear paths exist on both branches. |
| `TestClaimUsesForUpdateSkipLocked` | Claim SQL uses `FOR UPDATE SKIP LOCKED`. |
| `TestClaimGatesOnLastCollected` | Claim filters on `last_collected IS NOT NULL`. |
| `TestClaimGatesOnCadenceAndStaleLock` | Claim respects both the cadence config and the stale-lock fallback (v0.27.6: derived `cap + 2h`, floored at 12h). |
| `TestClaimExcludesArchivedRepos` | Claim WHERE clause matches the partial-index predicate. |
| `TestScancodeWorkerCallsRecoverBeforeDispatcher` | Recovery runs before any new claim. |
| `TestSchedulerRunStartsScancodeWorker` | Scheduler spawns the worker. |
| `TestMainWiresScancodeConfig` | `cmd/aveloxis/main.go` reads the config knobs. |
| `TestScancodeLicensesEndpointReturnsFreshness` | API surfaces the freshness signal. |

## 13. Startup health preflight + `aveloxis_ops.aveloxis_status`

A *system-level* scancode failure — one where every scan is doomed regardless of the repo — used to be invisible: the fleet just degraded. A production incident of 2026-06-09 was the motivating case. On that Ubuntu 24.04 host the system `libmagic` database (`/usr/share/misc/magic.mgc`) was corrupt, so scancode (via `typecode` → `python-magic` → `libmagic`) emitted `Warning: offset ... invalid` at enormous volume — **14+ GB of stderr per large repo** — bogging scans down until the wall-clock timeout killed them. With the adaptive timeout stretching doomed scans to 16–24 h, a handful of repos wedged all worker slots and the scanned-repo count crawled.

### The preflight

On startup (`ScancodeWorker.Run`, before the dispatcher claims any work), the worker runs **one** scancode invocation against a tiny synthetic input and classifies the result:

- **Bounded and safe.** 90-second wall-clock timeout, process-group kill, and a capped 1 MB stderr capture — the health check itself can never hang the worker or buffer gigabytes (the very failure it detects).
- **`classifyScancodeHealth`** maps the outcome to a status:
  - **`broken`** if stderr carries the libmagic corruption fingerprint **in volume** — either the compiled-DB name `magic.mgc`, or the OS-independent `magic` … `Warning` … `offset` … `invalid` shape that libmagic's C parser emits on Linux **and** macOS — repeated ≥ 50× (the wedging bug emits one warning per bad magic-DB entry at load time, saturating stderr; a repaired libmagic emitting a handful of benign warnings while scans complete is **not** flagged), **or** any single line repeats ≥ 50× (generic "the toolchain is spamming" signal), **or** no valid JSON was produced. Volume, not mere presence, is the signal — see the 2026-06-10 false-positive note below.
  - **`not_installed`** if the `scancode` binary isn't on `PATH`.
  - **`ok`** otherwise.
- On anything other than `ok` it logs **`ERROR "scancode preflight: SYSTEM-LEVEL FAILURE — scancode will not work until fixed"`** with a `detail` string that names the remediation.

**v0.27.6 revised the original "awareness-only" scope decision.** The June 2026 logs settled it: on 2026-06-11 the preflight logged SYSTEM-LEVEL FAILURE at startup and the dispatcher then ran **2,473 scans on the broken toolchain anyway** — producing stderr artifacts up to 9.5 GB and wedging every worker. Detection without gating just timestamps the damage. The preflight now:

1. **Pins the typecode-libmagic env pairing** on every scancode subprocess. The July 2026 root cause (verified on the production host) was NOT a corrupt system magic DB — the system libmagic was healthy and the wheel was injected, yet typecode's plugin resolution failed at runtime inside scancode-toolkit-mini's venv and fell back to "typical system locations", cross-loading a 5.39-vintage wheel `.so` against the 5.45-compiled system `magic.mgc` (format mismatch → thousands of "offset invalid" warnings per load). The fix that wins unconditionally: `typecode/magic2.py` checks `TYPECODE_LIBMAGIC_PATH` + `TYPECODE_LIBMAGIC_DB_PATH` FIRST, before plugin resolution and the system fallback. At startup the worker discovers the wheel's matched pair inside the venv (following the scancode binary, with the pipx default venv path as fallback), injects the wheel if absent, and sets both env vars on EVERY scancode subprocess (preflight probe and real scans alike).
2. **Runs an auto-remediation ladder** when the probe hits the libmagic fingerprint: (i) discover + apply the env pairing; (ii) `pipx inject scancode-toolkit-mini typecode-libmagic` then re-discover; (iii) still broken → LAST-resort **advice only** (the OS package reinstall hint is logged, never executed — the system DB is usually healthy). A health re-probe runs after each step.
3. **Gates the dispatcher.** While the recorded status is `broken`, the dispatcher claims NOTHING; it re-probes every 15 minutes and auto-resumes on a passing probe (one WARN entering the pause, one INFO on exit — the v0.25.0 distribution-dispatcher pattern). An operator fixing the host out-of-band resumes claims without a restart.

> **Volume, not presence (2026-06-10).** An early version of the libmagic check flagged `broken` on the mere *presence* of an `offset invalid` warning. That false-positives a working install: a repaired libmagic (e.g. after `aveloxis upgrade-tools` injects typecode-libmagic) can emit a *handful* of benign warnings while scans complete normally and produce valid data. The wedging bug is different in **kind** — the corrupt DB emits one warning per bad entry at load time, repeating the fingerprint thousands of times (it saturates the preflight's 1 MB stderr cap). The check now requires the fingerprint to repeat past the systemic-spam threshold (≥ 50), so a few incidental warnings no longer read as broken.

### The status table

The outcome is upserted into `aveloxis_ops.aveloxis_status` (one row per subsystem, keyed by `status_name`; see [schema.md](../schema.md)):

```sql
SELECT status_name, status, status_detail, tool_version, data_collection_date
FROM aveloxis_ops.aveloxis_status WHERE status_name = 'scancode';
```

A `broken` row's `status_detail` for the libmagic case reads, in part: *"system libmagic magic database appears corrupt … run `aveloxis upgrade-tools` to inject typecode-libmagic (works on any OS), …"* followed by an OS-aware reinstall hint — `brew reinstall libmagic` on macOS, `apt-get install --reinstall libmagic-mgc libmagic1 file` on Linux (chosen via `runtime.GOOS`; `libmagic-mgc` is the package that actually ships `/usr/share/misc/magic.mgc` on Debian/Ubuntu). The table is generic by design — future subsystems record their own health under their own `status_name`, and the intent is to surface it to the operator (UI/API) over time.

### Per-repo failure capture is bounded (v0.25.28)

The startup preflight catches a *systemic* libmagic failure once. But even with a broken host libmagic, individual large repos still get claimed and fail. Pre-v0.25.28, `runOne` captured the full subprocess stderr in an **unbounded `bytes.Buffer`** and wrote it to a per-repo `repo_<id>_stderr.log` on failure. On 2026-06-11 a corrupt host `magic.mgc` made large repos (aws/aws-sdk-cpp, Azure/azure-rest-api-specs, aws/lumberyard) emit **15+ GB** of warning spam — buffered entirely in RAM (a multi-GB heap spike per failing repo) before being written as a 15 GB file, filling the scancode clone volume.

v0.25.28 replaces that buffer with a bounded `headTailBuffer` (`internal/collector/tail_buffer.go`): the first 1 MB (failure onset) plus the last 256 KB (exit context), with an elision marker reporting the true total byte count. RAM and disk are now fixed regardless of how much the subprocess spews. The failure log line also carries a `likely_cause` field when the captured stderr is libmagic-dominated, so a flood of large-repo failures reads as "the host magic DB is corrupt" rather than "these specific repos are broken."

**Code:** `internal/collector/scancode_preflight.go` (preflight + `classifyScancodeHealth`), `internal/collector/scancode_worker.go` + `internal/collector/tail_buffer.go` (`headTailBuffer`), `internal/db/aveloxis_status_store.go` (`SetAveloxisStatus`; the row is read by operator SQL), `internal/db/schema.sql` (table).
