# CI/CD Pipelines

Aveloxis uses GitHub Actions for continuous integration and deployment. All workflows are in `.github/workflows/`.

## Workflows

### Tests (`test.yml`) — unit tier

**Trigger:** Every push to any branch, every PR to main.

Runs `go test -race -coverprofile=coverage.out ./...`, with race detection and coverage, then three steps without the race detector for the tests that judge reading time or do less under it. Uploads coverage artifact on main branch pushes. No database service; tests gated on `AVELOXIS_TEST_DB` self-skip.

### Integration (`integration.yml`) — integration tier (v0.21.1)

**Trigger:** Every push to any branch, every PR to main. Runs in parallel with the unit-tier `test.yml` job.

Provisions a `postgres:16` service container, sets `AVELOXIS_TEST_DB=postgres://aveloxis_test:aveloxis_test@localhost:5432/aveloxis_test?sslmode=disable`, runs the migration-integration tests, then re-runs the entire test suite with the env var still set so any `AVELOXIS_TEST_DB`-gated tests added later (e.g. additional `*_integration_test.go` files) get exercised automatically. Each package creates, migrates and drops its own `aveloxis_t_*` database from that base (the service's user is a superuser, so it has `CREATEDB`); see [the contributor testing guide](../contributing/testing.md). The full-suite step runs with `-shuffle=on`, so a test that passes only because an earlier test left rows behind can fail (on the orders that put it first — so it shows as an intermittent red); the log prints `-test.shuffle N`, and `go test -shuffle=N` reproduces the order.

**Why split from `test.yml`:** separation of green-badge semantics. A green **Tests** status means unit-tier passed; a green **Integration** status means migrations + cross-table backfills actually ran against a real Postgres. If only one is green, the failure mode is obvious from the workflow badge.

**Why this matters operationally:** the v0.21.0 ship contained a backfill SQL referencing `aveloxis_scan.scancode_scans.created_at` — a column that doesn't exist (the table uses `data_collection_date`). The source-contract test pinned `MAX(created_at)` and silently passed because both sides of the contract agreed on the wrong answer. Production migrate failed with SQLSTATE 42703. `TestRunMigrationsOnFreshDB` (added in v0.21.1) catches this class of bug end-to-end by actually running RunMigrations against a Postgres service container and observing whether each statement parses + executes cleanly.

### Local dev — running the integration tier

The simplest path uses a throwaway Postgres container:

```bash
# Start an empty Postgres container.
docker run --rm -d --name aveloxis-test-pg -p 5433:5432 \
  -e POSTGRES_PASSWORD=test -e POSTGRES_DB=aveloxis_test postgres:16

# Run the integration tests against it.
AVELOXIS_TEST_DB="postgres://postgres:test@localhost:5433/aveloxis_test?sslmode=disable" \
  go test ./internal/db/ -run "TestRunMigrations" -v

# Run any other AVELOXIS_TEST_DB-gated tests in the codebase.
AVELOXIS_TEST_DB="postgres://postgres:test@localhost:5433/aveloxis_test?sslmode=disable" \
  go test ./... -v

# Tear down when done.
docker stop aveloxis-test-pg
```

Or, if you have an existing Postgres you want to use:

```bash
# Create a scratch DB on your existing Postgres instance.
psql -h localhost -U aveloxis -d postgres -c "CREATE DATABASE aveloxis_test;"

# Run with the test DB.
AVELOXIS_TEST_DB="host=localhost port=5432 user=aveloxis password=... dbname=aveloxis_test sslmode=prefer" \
  go test ./... -v

# Drop when done.
psql -h localhost -U aveloxis -d postgres -c "DROP DATABASE aveloxis_test;"
```

**Never** run the integration suite against a production server. Each package runs in its own database created from the one you name, but the suite creates and drops databases and login roles on that server, and `RealignDueDates`-style integration tests are unscoped within the database they run in.

Conventions for adding integration tests:

* Name the test `TestX_YIntegration` or put it in a file ending in `_integration_test.go`.
* Always gate on `os.Getenv("AVELOXIS_TEST_DB")` with `t.Skip` when empty, so `go test ./...` without the env var stays fast.
* For non-migration tests, seed rows with nanosecond-suffixed synthetic slugs (see `seedRealignRepo` in `internal/db/queue_realign_integration_test.go`) so parallel or repeated runs do not collide on `ON CONFLICT` constraints.
* Prefer strict-equality assertions (`approxEqual(..., time.Millisecond)`) where the SQL does not involve `NOW()`, since source-text tests cannot catch interval-arithmetic drift and this is where runtime regressions hide.

### Lint (`lint.yml`)

**Trigger:** Every PR to main.

Runs three blocking tiers in sequence: `go vet`, `staticcheck`, and [golangci-lint](https://golangci-lint.run/) at a pinned version. All three block the merge — run the pinned golangci-lint locally before pushing (bare staticcheck and golangci-lint disagree on some checks, e.g. ST1000).

### Docs (`docs.yml`)

**Trigger:** Every push to main, every PR to main.

Builds the Sphinx/MyST site exactly as Read the Docs does (Python 3.12, `docs/requirements.txt`) with `sphinx-build -W --keep-going`, so an unknown fence language, a code block that does not lex in its declared language, or a dead cross-reference fails the job — `--keep-going` walks the whole tree so one run lists every offender. `.readthedocs.yaml` enforces the same rule at publish time via `fail_on_warning`. `docs/requirements.txt` pins Sphinx, its theme and Markdown parser, Pygments and snowballstemmer to exact versions, so CI, Read the Docs and a local build use the same versions of them, and a CI step checks that the snowballstemmer pin matches the search stemmer the installed Sphinx ships. Before pushing, run the "Build docs" recipe in the README (`bash scripts/build-docs.sh`): it checks the installed toolchain against the pins, runs the same gate, and replaces the tracked `docs/_build/html` only after a clean build.

### CodeQL (`codeql.yml`)

**Trigger:** Every PR to main, plus weekly Monday scan.

Runs GitHub's [CodeQL](https://codeql.github.com/) security analysis with `security-extended` query suite for Go. Results appear in the Security tab on GitHub.

### Container Build (`container-build.yml`)

**Trigger:** Every PR to main.

Tests building the Docker image on:
- **Ubuntu** with Docker
- **Ubuntu** with Podman
- **macOS** with Docker (via colima)

Verifies the binary runs inside the container (`aveloxis version`). Does NOT push images.

### Docker Publish (`docker-publish.yml`)

**Trigger:** Every push to main.

Builds and publishes Docker images to [GitHub Container Registry](https://ghcr.io) (`ghcr.io/aveloxis/aveloxis`). Tags:
- `latest` — always the most recent main build
- Git SHA — for pinning to a specific commit
- Date stamp (`YYYY.MM.DD`) — for pinning to a specific day

## Status Badges

All workflows have status badges at the top of the README:

- [![Tests](https://github.com/aveloxis/aveloxis/actions/workflows/test.yml/badge.svg)](https://github.com/aveloxis/aveloxis/actions/workflows/test.yml)
- [![Lint](https://github.com/aveloxis/aveloxis/actions/workflows/lint.yml/badge.svg)](https://github.com/aveloxis/aveloxis/actions/workflows/lint.yml)
- [![CodeQL](https://github.com/aveloxis/aveloxis/actions/workflows/codeql.yml/badge.svg)](https://github.com/aveloxis/aveloxis/actions/workflows/codeql.yml)
- [![Container Build](https://github.com/aveloxis/aveloxis/actions/workflows/container-build.yml/badge.svg)](https://github.com/aveloxis/aveloxis/actions/workflows/container-build.yml)
- [![Docker Publish](https://github.com/aveloxis/aveloxis/actions/workflows/docker-publish.yml/badge.svg)](https://github.com/aveloxis/aveloxis/actions/workflows/docker-publish.yml)

## Dockerfile

The multi-stage `Dockerfile` in the repo root:
1. **Builder stage** — `golang:1.26-alpine` (the Go 1.26+ `go.mod` requires). The image's Go downloads the newer release that `go.mod`'s `toolchain` line names, which needs access to the Go module proxy; that release downloads dependencies and builds a static binary
2. **Runtime stage** — `alpine:3.20`, copies the binary, includes git/curl/ca-certificates for facade and libyear phases

Exposed ports: 5555 (monitor), 8082 (web), 8383 (API).

Default command: `aveloxis serve --workers 4 --monitor :5555`

## Running in Docker

```bash
# Pull from GHCR
docker pull ghcr.io/aveloxis/aveloxis:latest

# Start all three processes
docker run -d --name aveloxis-serve \
  -v ./aveloxis.json:/app/aveloxis.json \
  -v /data/repos:/data \
  -p 5555:5555 \
  ghcr.io/aveloxis/aveloxis:latest serve --workers 40

docker run -d --name aveloxis-web \
  -v ./aveloxis.json:/app/aveloxis.json \
  -p 8082:8082 \
  ghcr.io/aveloxis/aveloxis:latest web

docker run -d --name aveloxis-api \
  -v ./aveloxis.json:/app/aveloxis.json \
  -p 8383:8383 \
  ghcr.io/aveloxis/aveloxis:latest api
```

All containers share the same `aveloxis.json` and connect to the same PostgreSQL database.

## Schema change verification

PRs that modify `internal/db/schema.sql` or `internal/db/migrate.go`
go through an extra release-gate workflow: the contributor (and the
maintainer reviewing the PR) runs `aveloxis data-test` against the
last released tag to verify no row-loss regressions. Shipped in
v0.22.8.

### When the gate applies

A change is **schema-touching** if it:

- Adds, removes, or renames any column in `schema.sql`.
- Adds, removes, or modifies any constraint (FK, CHECK, UNIQUE, NOT
  NULL) in `schema.sql`.
- Adds or modifies any DDL step in `migrate.go` that runs against
  existing data.
- Changes any index declaration that affects a constraint's lookup
  path.

A change is **NOT schema-touching** (no gate required) if it only:

- Changes Go code (API layer, collector, web, scheduler).
- Adds tests, fixtures, or documentation.
- Modifies build / deployment infrastructure.
- Adjusts logging or metrics.

When in doubt, run the harness anyway. It's idempotent and ~1 hour
of wall-clock; cheap insurance.

### Running the gate

```bash
# From the working branch of the contributor, with the schema change
# checked out locally:
aveloxis data-test --released-tag origin/main
```

The harness:

1. Builds binaries from the given ref — a release tag or `origin/main`
   (via `git worktree`) — and the current working tree.
2. Provisions two scratch PostgreSQL databases.
3. Collects the same repositories into each — by default the standing
   set: `backstage/backstage`, `MISP/MISP` and `sunpy/sunpy`.
4. Diffs row counts table-by-table.
5. Writes a markdown report to `<work-dir>/report.md`.
6. Exits 0 if all rows PASS or FLAG; exits 1 on any FAIL.

The standing set pairs one large, busy repository (`backstage/backstage`:
review-comment volume, the page-size step-down, long histories) with two
active mid-size ones (`MISP/MISP`, `sunpy/sunpy`) whose Python and
JavaScript dependency trees exercise the analysis phases. Collections are
full and sequential, so a run takes hours — most of it on backstage. Pass
`--repo` (repeatable) to collect other repositories instead.

### Interpreting results

- **PASS** — equal row counts. Ship.
- **FLAG** — new schema captures more rows (likely new coverage).
  Review individually but generally fine.
- **FAIL** — released schema captured rows the new schema rejects.
  **Do not ship.** Investigate the root cause (usually a new
  constraint rejecting INSERTs that previously succeeded). Fix the
  regression and re-run.

Full interpretation guidance: [Schema-change verification](data-test.md).

### CI integration (optional)

For projects that want automated gating, the harness can drive a CI
job:

```yaml
- name: Schema-change verification
  if: contains(github.event.pull_request.labels.*.name, 'schema-change')
  run: |
    aveloxis data-test \
      --released-tag "$LAST_RELEASED" \
      --repo https://github.com/sunpy/sunpy \
      --work-dir /tmp/aveloxis-data-test-${{ github.run_id }}
  # Exit code 1 on FAIL → fails the workflow.

- name: Upload report on failure
  if: failure()
  uses: actions/upload-artifact@v4
  with:
    name: data-test-report
    path: /tmp/aveloxis-data-test-${{ github.run_id }}/report.md
```

This requires the CI runner to have:

- Access to a PostgreSQL server with CREATEDB privilege.
- API keys pre-seeded into a primary `aveloxis_ops.worker_oauth` table
  on that server.
- Enough wall-clock budget. The standing set takes most of a day
  (backstage alone takes hours per side), well past a hosted runner's
  job limit, so a CI job should pass `--repo` with one mid-size
  repository, as the example above does, and leave the standing set to
  the operator-run check.

For projects without those, the harness still works as an
operator-invoked local check before pushing the PR. The CI job is a
convenience, not a requirement.

## Fuzzing (`cifuzz.yml`)

ClusterFuzzLite builds and runs the repo's 7 native Go fuzz targets (`func Fuzz*` — mbox parsing, lockfile + manifest parsers, purl helpers, repo-URL parsers) on every PR. The build recipe lives in `.clusterfuzzlite/`; crashing inputs are committed back as permanent corpus regressions under `testdata/fuzz/`. The targets' seed corpora also run in every ordinary `go test ./...`.

## Network canary (`network-canary.yml`)

A weekly scheduled job runs the `AVELOXIS_TEST_NETWORK=1`-gated tests against the real deps.dev, OSV.dev, crates.io, GitHub search, and Pony Mail APIs — the contract-drift class that mocks structurally cannot catch (the deps.dev URL-encoding bug and the OSV querybatch-stubs bug both lived in that blind spot).

The GitHub traffic canary (`TestLiveGitHubTrafficContract`, since v0.29.118) checks the shape of the traffic answers (views, clones, popular paths and referrers) that the collection reads. GitHub serves traffic only to a token with push access to the repository, so `AVELOXIS_TEST_GITHUB_TOKEN` needs it on `aveloxis/aveloxis`, or on the `owner/repo` that the repository variable `AVELOXIS_TEST_TRAFFIC_REPO` names (the scheduled job passes the variable through the step's `env`, since a repository variable is not exported on its own); with a token that gets 403 the test skips and says so.

The GitLab statistics canary (`TestLiveGitLabProjectStatisticsContract`, since v0.29.118) checks the shape of `GET /projects/:id/statistics`, the answer behind GitLab's daily clone counts: `fetches.total`, and `fetches.days[]` with an integer `count` and a `YYYY-MM-DD` `date`, newest first, within the last 30 UTC days, and no unique count. GitLab serves it only to a key with at least the Reporter role (and the `read_api` scope), so the canary needs `AVELOXIS_TEST_GITLAB_TOKEN` to hold such a token and the repository variable `AVELOXIS_TEST_GITLAB_STATS_PROJECT` to hold the `group/project` path of a gitlab.com project the token has that role on. Without the token or the variable, or when GitLab answers 403 or 404, the test skips and says why.

The same workflow has four more jobs:

- **`facade`** (since v0.29.222) clones a real repository and runs the git-log collection end to end against a PostgreSQL service container.
- **`manifest-speed`** (since v0.29.226) runs, without the race detector, every test of the manifest readers that does less under it. Under the detector such a test compares fewer generated cases, reads a shorter hostile document, leaves out its slowest hostile builds, does not judge reading time, or allows a reading six times as long. Most of them also run without the detector on every push and pull request, in a step of the `test` job; the long ones run only here. It needs no network, and a failure here is not a registry or forge problem: look at the readers. `TestFullFormTestsAreTheTestsThatDoLessUnderTheDetector` keeps the list equal to the tests that read a race constant, and `TestTheWeeklyJobRunsEveryFullFormTest` keeps the job's command equal to the list, with no `env` block that could switch the detector on.
- **`tools`** builds the binary from the checkout and runs `aveloxis install-tools`, the way a host is set up (since 0.29.231; before, the job carried its own install commands). That installs the pinned scc and the latest scorecard and scancode. The job then runs each tool's output through the real parse structs.
- **`sbom-validators`** (since v0.29.67) installs the official SBOM validators, the SPDX project's `pyspdxtools` and CycloneDX's `cyclonedx-python-lib`, and runs `TestSBOMsPassTheOfficialValidators` on generated documents. It is its own job so a failing tool canary cannot skip it. Locally, set `AVELOXIS_TEST_SBOM_TOOLS` to a Python with both installed; the test skips without it.
