<!--
SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
SPDX-License-Identifier: MIT
-->

# Testing

Aveloxis follows TDD as a discipline: failing test first, then implementation, then verify. This chapter covers what kinds of tests exist, when to use which, and the patterns that have proved durable.

## The three tiers

### Tier 1 — Unit tests

Run against pure code, no database, no network. Live in `*_test.go` next to the code.

```bash
go test ./...
```

This is what CI runs and what every contributor runs constantly. Should always be green. Should always be fast (the full unit suite finishes in a few minutes, except for `internal/platform` which has ~40 s of network mock tests).

### Tier 2 — Integration tests

Run against a real PostgreSQL via the `AVELOXIS_TEST_DB` env var. Live in `*_integration_test.go` files.

```bash
AVELOXIS_TEST_DB="postgres://aveloxis:pw@localhost:5432/aveloxis_scratch?sslmode=prefer" \
    go test ./internal/db/ -v
```

Every integration test starts with:

```go
func TestSomething(t *testing.T) {
    dsn := os.Getenv("AVELOXIS_TEST_DB")
    if dsn == "" {
        t.Skip("AVELOXIS_TEST_DB not set — skipping integration test")
    }
    // ... rest of test
}
```

This means `go test ./...` (no env var) skips them cleanly. CI runs both modes — see `.github/workflows/integration.yml` for the Postgres-service-container recipe.

**A test skips only for its environment, never for its code.** The variable, token or tool it needs is missing, it runs as root, or it is on the wrong platform — and its message names that reason. A test whose subject moved, was renamed or cannot be found must **fail** (`t.Fatal`), not skip: a refactor should turn tests red, never quietly off. `TestNoStructuralSkips` (in `scripts/`) enforces this on the source, and `scripts/skip-census.sh` checks the closing run: with `AVELOXIS_TEST_DB` set it lists every skipped test and fails on any that is not in the reviewed, shrink-only `scripts/skip_census_baseline.txt`. When the suite itself fails it prints each failed package's own output (its `-test.shuffle` seed when the run shuffles, as CI's does) and the output of every test in it that failed or never finished (assertions, panic and race traces, a timeout's goroutine dump); the integration job keeps the whole `go test -json` stream as the `skip-census` artifact. A test that needs particular data seeds it; a test that needs a real collection runs behind its own variable (for example `AVELOXIS_TEST_REALDATA_DB`).

**Each package gets a database of its own.** `AVELOXIS_TEST_DB` names a *base* database. Every package with integration tests has a `TestMain` (by convention in `testmain_test.go`) that calls `testdb.Main` (`internal/testdb`). For each run it creates a fresh `aveloxis_t_<pid>_<random>` database next to the base one, prepares it as an established deployment (migrated, without the materialized views; the `Default` repo group, as id 1; a bootstrap admin signed up first, so fixture users are regular users unless a test promotes them), points `AVELOXIS_TEST_DB` at it for the package's tests, and drops it afterwards. Rows a killed or failed run leaves behind therefore never reach a later run, and packages that `go test ./...` runs in parallel never migrate the same database at once. The database is still shared by the package's own tests, in the order they run: a test can still pass because an earlier test in the same package left rows it relied on, which `-shuffle` surfaces rather than prevents (see the pre-cleanup note under Patterns). A run killed before it could drop its database leaves it behind; the next run's sweep drops every `aveloxis_t_*` database nobody is connected to (a live run keeps a connection open to its own). The role needs `CREATEDB`. A new package with integration tests adds the same `testmain_test.go`; `scripts/testdb_main_registry_test.go` fails the build until it does. Do not insert explicit ids into sequence-backed (`BIGSERIAL`) tables with values a fresh database's sequence will reach — the sequence does not advance, and the next row the code creates collides on the primary key (an explicit `repo_group_id = 1` did exactly that); insert without the id and use `RETURNING`, or use the store's helpers.

**Safety:** point `AVELOXIS_TEST_DB` at a scratch server, never a production one. Test data goes to the per-package databases, but the tests also act on the server as a whole: they create and drop databases there (the per-package ones, and `_avcolfill_sidedb` for the column-fill diff test), create and drop login roles (the backend-visibility tests), and some helpers (`store.RealignDueDates`, the `dm_` aggregate refresh, the `cntrb_id` migration) update every matching row of the database they run in.

### Tier 3 — `data-test` harness (cross-version regression detection)

The `aveloxis data-test` subcommand collects the same repositories into two scratch databases (one with a binary built from a release tag or `origin/main`, one with the local working-tree binary) and diffs them table by table. Catches schema-regression data loss before it ships. Without `--repo` it collects the standing set: `backstage/backstage`, `MISP/MISP` and `sunpy/sunpy` (a run takes hours, most of it on backstage).

```bash
aveloxis data-test --released-tag origin/main
```

This is documented in [`docs/guide/data-test.md`](../guide/data-test.md). You don't run it during normal feature work — it's the operator-side gate before a release.

## Static analysis — the three blocking linters (v0.27.36)

Every change must pass all three before it ships; CI (`lint.yml`) blocks on
each:

1. **`go vet ./...`** — the official analyzer; always compatible with the
   toolchain.
2. **`staticcheck ./...`** — blocking since v0.25.36; SA-class findings are
   bug-shaped.
3. **`golangci-lint run`** — blocking since v0.27.36. Configured in
   `.golangci.yml` (errcheck, govet, ineffassign, staticcheck, unused) with a
   documented exclusion philosophy: catch real bugs, don't drown signal in
   noise. The CI version is PINNED (bump deliberately, run locally first).

The exclusion rules in `.golangci.yml` are contracts, not conveniences —
each carries a rationale comment (e.g. `syscall.Kill` in the straggler-kill
defers expects ESRCH; `Tx.Rollback` in error paths is the pgx idiom; JSON
encoding to a ResponseWriter has no recovery once headers are sent). Adding
an exclusion requires the same justification in a comment. Discarding an
error WITHOUT an exclusion match requires an explicit `_ =` plus a comment
saying why best-effort is correct there — the project's audit history
shows silent error-dropping is this codebase's most repeated incident class.

Related tripwire: `TestNoInlineScanNilConditionals` (internal/db) bans the
`rows.Scan(...) == nil` inline-condition form, which silently drops rows on
scan failure and is invisible to errcheck because the value IS used.

## The standing gate list (definition of done)

Every release candidate passes, in order (v0.27.43; each tier's CI home
named):

1. **Unit** — `go test ./...` (test.yml, with `-race`).
2. **go vet** — lint.yml.
3. **staticcheck** — lint.yml, blocking since v0.25.36.
4. **golangci-lint** — lint.yml, blocking since v0.27.36, version-pinned.
5. **Cascade integration** — `AVELOXIS_TEST_DB=<scratch> go test ./...`
   (integration.yml: Postgres service, `-race`, TZ=America/Chicago).
6. **Fresh-empty-DB gate** — required whenever schema.sql or
   migrate.go change: create an empty database, run the db+collector
   suites against it (proves from-scratch migration ordering; the
   v0.27.9 lesson).
7. **`aveloxis data-verify`** — its battery runs automatically over
   each package's own test database after that package's tests pass
   (`testdb.Main`'s verify hook, `prepare.Verify`), so a test that leaks
   rows breaking an invariant the battery rates FAIL (cached queue counts
   that disagree with the tables, duplicate Default groups, case-variant
   duplicate repos, new cross-kind message collisions) fails its own
   package — WARN findings such as stranded repos do not; the integration
   workflow also runs the command end to end against a freshly migrated
   base database, as a smoke test. Run it manually against a scratch or
   production database for release candidates (`--ground-truth N` adds
   live-forge comparison, needs API keys — never in CI). FAIL exits 1.
8. **Network canaries** — network-canary.yml, weekly: live-API
   contract checks (OSV, registries, GraphQL parity fields,
   tool-binary versions).
9. **The local knob canary** (`TestLocalDevBuildDepsCanary`,
   internal/collector/local_canary_test.go) — before flipping any
   collection knob that changes dependency or findings volume, run
   the 22-repo profile harness against a dedicated scratch DB. It
   drives the real clone→analysis→scan machinery, needs NO GitHub
   API keys, and reports the baseline-vs-knobs-on delta per
   ecosystem (optional `AVELOXIS_CANARY_TRANSITIVE=1` third phase):

   ```bash
   createdb aveloxis_canary19
   AVELOXIS_CANARY_DB="postgres://…/aveloxis_canary19?sslmode=prefer"      go test ./internal/collector/ -run TestLocalDevBuildDepsCanary -v -timeout 180m
   ```

   Its first run (2026-07-21) caught three real integration bugs
   the fixture suites could not see — treat "the parsers are
   fixture-tested" as necessary but NOT sufficient for a
   volume-knob flip.

10. **Docs build** — docs.yml: `sphinx-build -W --keep-going` over
    `docs/`; every Sphinx/MyST warning (unknown fence language, a block
    that does not lex in its declared language, a dead cross-reference)
    is an error, matching Read the Docs' `fail_on_warning`.

## TDD discipline

The contract:

1. **Write a failing test.** Run it. See it fail. The failure message should make it obvious what behavior is missing.
2. **Implement the minimum needed to pass.** Don't add features beyond what the test requires.
3. **Verify everything passes.** Run `go test ./...` AND the integration tier if your change touches the DB.
4. **Then refactor if useful.** With tests passing, you can clean up confidently.

This isn't optional. It's the rule that prevents bugs like the v0.21.0 backfill that referenced a column name that didn't exist — the source-contract test PASSED because the SQL string contained the wrong column name and the test scanned for that same wrong name. v0.21.1's lesson: source-contract tests verify the code SAYS what you wrote, not that what you wrote is CORRECT against the actual schema. Hence the integration tier.

## The source-contract pattern

A test that reads the implementation file and asserts certain text/structure exists. Looks like this:

```go
func TestRunMigrationsAddsOnUpdateCascadeToAllCntrbIDFKs(t *testing.T) {
    src, err := os.ReadFile("migrate.go")
    if err != nil {
        t.Fatal(err)
    }
    code := string(src)

    if !strings.Contains(code, "ON UPDATE CASCADE") {
        t.Error("RunMigrations must add ON UPDATE CASCADE to every " +
            "cntrb_id child FK. Without this, the v0.22.2 cntrb_id " +
            "data migration can't propagate UPDATEs to child rows.")
    }
}
```

### When to use a source-contract test

- Pinning a load-bearing design choice that a "helpful" refactor might silently revert. Example: the v0.20.18 negative tripwire that fails CI if `batch_size` ever reappears as a JSON tag (the field was removed; tests prevent it sneaking back).
- Verifying the FROM of a query, the WHERE clause, the column list, when behavioral testing would require a complex DB fixture.
- Pinning that a function is wired into the right caller (`TestRunMigrationsInvokesEnsureCntrbIDFKIndexes` proves the helper is actually called from RunMigrations).

### When NOT to use a source-contract test

- When you can write a behavioral test that actually exercises the code. Behavioral > source-contract every time.
- When the "contract" is just gofmt formatting (the v0.22.0 phase-5 test had to be rewritten to be whitespace-tolerant after gofmt re-aligned a struct).

### The v0.21.1 lesson

Source-contract tests can give false confidence:

> v0.21.0 backfill SQL referenced `aveloxis_scan.scancode_scans.created_at` but the table uses `data_collection_date`. The source-contract test pinned `MAX(created_at)` as a needle in `migrate.go` and passed because both sides of the contract agreed on the wrong answer. Production migrate failed with `ERROR: column "created_at" does not exist (SQLSTATE 42703)`.

If you write a source-contract test for SQL that references a column from a different table, **also** write an integration test that runs the migration against a fresh database. The combination catches both refactor-rename drift (source-contract) and column-name typos (integration).

### Shared helpers: `internal/srctest` (v0.27.118)

All NEW source-contract tests use `internal/srctest` — the single, fixture-tested
home for the operations that used to be duplicated ad hoc (~40 read helpers, five
incompatible function-body extractors with *different scan windows*, comment
strippers, repo-root finders):

- `srctest.Root(t)` / `srctest.Read(t, "docs/...")` — repo-root discovery and
  root-relative reads (no more `../../` fragility)
- `srctest.FuncBody(t, src, "func (s *T) Name(")` — THE brace-counting extractor
  (string/comment-literal aware; excludes trailing comments — the legacy
  cut-at-next-`func ` windows were a false-match hazard)
- `srctest.StripGoComments` / `srctest.StripSQLComments` — literal-aware (a `//`
  inside a string or a `);` inside a SQL comment can no longer corrupt a scan)
- `srctest.BacktickLiterals`, `srctest.NormalizeWS`, `srctest.ContainsNormalized`
- `srctest.MinCount(t, what, got, min)` — the mandatory "my own corpus walk
  broke" guard for any test that scans directories

Adoption is **strangler-only**: legacy tests migrate when touched, tracked by the
shrink-only ratchet (`scripts/srctest_ratchet_test.go` +
`scripts/srctest_migration_baseline.txt` — defining a NEW duplicate helper fails
the build; a migrated site's baseline line must be deleted in the same diff).
**There is deliberately NO bulk migration of the remaining legacy files** —
refactoring working pins is itself a regression risk. When you do migrate a pin,
follow the **re-red protocol**: green → temporarily inject the violation the pin
exists to catch → confirm RED → revert → green. Interdependent pins (ones that
read other test files or share allowlists) migrate as a closed cluster in one
change.

### Finding a subject across a package (v0.29.98, stage 0.5)

A pin that reads a production file BY NAME (`os.ReadFile("server.go")`,
`srctest.Read(t, "internal/web/server.go")`) breaks when that file is split —
or, for a negative needle, passes vacuously because the old file still exists.
Name the function instead:

- `srctest.PackageFunc(t, dir, sig)` / `PackageFuncAt` — the ONE declaration
  starting with `sig` among the package's non-test files that build on this
  host (build constraints honoured); zero or several matches are fatal, and
  `sig` must end with `(` or `[` (the complete name, so a prefix cannot pin a
  longer name). `FuncBody` follows the same rules on a source you already hold.
- `srctest.PackageSource(t, dir, minFiles)` — the package's production source
  in one string, for NEGATIVE needles only (a token that must appear nowhere);
  never widen a positive needle to it.
- `srctest.FuncParts(t, src)` — a source split by function for registries
  keyed `srctest.SiteKey(dir, func)`; `srctest.ExecOrder` orders sites by
  execution from a root function (the migrate analyzer's resolver).

The split of a file migrates only the pins it breaks (the strangler rule, N26)
and each migrated pin is re-redded. `scripts/source_file_reads_baseline.txt`
lists every remaining by-name read (`TestSourceFileReadsOnlyShrink`; one
literal, or a `filepath.Join` of literal segments) and only shrinks; a per-file count registry that stays keyed by file is listed there too.

### SQL write scanning: `internal/srctest/sqlscan` (v0.27.124)

Tests that reason about SQL WRITE statements use the Phase 2 engine
instead of ad-hoc regexes:

- `sqlscan.Statements(srctest.PackageFiles(t, "internal/db", 30))` — every
  backtick SQL literal in a package, comment-stripped (literal-aware), SPLIT at
  quote-/`$$`-aware top-level semicolons, and attributed to its source file.
  Splitting matters: in the old concatenated-literal scan, a `SET col =` in an
  unrelated trailing statement of a multi-statement literal counted as a writer
  for the leading statement's table.
- `sqlscan.FindWrites(stmts, "aveloxis_data.repos")` — the INSERT/UPDATE
  statements naming a schema-qualified table (aveloxis_ops works too).
- `Stmt.WritesColumn(table, col)` — writer-position detection (INSERT column
  list or UPDATE SET left-hand side; WHERE/RETURNING/RHS appearances do NOT
  count — the v0.27.116 contract, fixtures moved wholesale).
- `Stmt.SetExprs(col)` — the depth-counting, quote-aware RHS extractor the
  Phase 3 write-policy matchers classify. `Stmt.SetExprsOf(table, col)` keeps
  the assignments that belong to a write of `table`: one statement can write
  two tables (a data-modifying CTE and the statement proper). A column written
  by its quoted name (`SET "col" = …`) is that column.
- `sqlscan.StrictArguments(root, files, env)` (v0.29.212; shrunk in v0.29.213)
  — every SQL argument of a package, found by type (a call of a
  database-library function that runs SQL, by object) and classified. There is
  no evaluator of Go: an argument is read only as a compiler constant; a listed
  pure function on compiler constants, by calling it (`strings.Join/Repeat/
  Replace/ReplaceAll/TrimSpace/TrimPrefix/TrimSuffix`, `+`, and `fmt.Sprintf`
  with `%s`, `%d` and `%%` only); text built by one of the store's own
  functions on constants, by running that function (`Env`); or a helper's
  parameter handed on untouched, read at its callers. Text with a gap in it (a
  number, a parameter) is NOT read: it is a hole.
- `sqlscan.CheckSites(args, sites, pins, tests)` — every hole must be
  registered, which means run. A registration names the store's builder
  function and its inputs, and the check runs the real builder for each input:
  the whole of a finite domain (with the test showing an input outside it gives
  no statement), or, for an open one, representative inputs, where what varies
  may reach the text only through `pgx.Identifier{...}.Sanitize()`, a
  registered quoting function, or (a number) `%d` and base-ten `strconv`.
  An open builder may choose its text by its input in ONE place only (one
  comparison of a parameter with a constant, both sides taken by the
  registered inputs; the cases of one switch count as one), and a count may
  only repeat a fragment (`if i > 0` for the separator is the one condition a
  counted loop may hold). An index or map lookup by a parameter, a
  `for cond {}` on one, or a return inside a counted loop is refused
  (v0.29.215): give such a builder a finite domain.
  Nothing is registered on a person's reading alone.
- **The run-time judge** (`internal/testdb/writejudge`, v0.29.213; as of
  v0.29.215) decides. It is a pgx tracer that `testdb.Main` installs for EVERY
  DB-tier package, with no code in the package. Every statement PRODUCTION code
  sends is parsed and judged by the same `CheckIn`, policies and Exceptions, in
  the test database's own catalog, and a violation fails the package after its
  tests.
  - **One file opens every pool and connection**: `internal/db/open.go`
    (`db.OpenPool`, `db.OpenPoolConfig`, `db.OpenConn`, `db.OpenConnConfig`).
    Each hands its configuration to the seam `internal/db/stmttrace.Wrap`
    (nil in every binary, so nothing changes outside tests), and puts the seam
    back after a caller's `BeforeConnect` hook. `scripts/pool_openers_test.go`
    fails on a pgx, pgxpool, pgconn, `stdlib` or `database/sql` constructor in
    any other non-test file, on one in a DB-tier package's test files outside
    its reviewed list, on a dot-import of those packages, and on non-test code
    that gives a `Tracer` field a value anywhere but `open.go` and the store's
    logging tracer. **A test that needs a pool of its own opens it with
    `db.OpenPool` or `db.OpenPoolConfig`**, never with the library: a pool
    opened with the library carries no judge, and what production sends on it
    is not seen.
  - **Whose statement it is** (`writejudge.Origin`) is read from the shape of
    the stack. Only test frames: the test sent it, a fixture, not judged.
    Production code anywhere on the stack: production's, judged. That includes
    test code that stands between production and the library: a test's
    closure run by a production retry or transaction helper, and a test's
    stand-in for a transaction that hands on what production gave it, in any
    spelling. The finding then names the test code it came through. A test
    that really sends its OWN text through a production helper registers
    itself, with the reason, in `writejudge.FixtureSenders` (file and
    declaration); the list is empty. No frame of the module at all (a bare
    `go pool.Exec(...)`): production's.
  - **A re-executed test binary is judged.** A test that runs `os.Args[0]`
    again as a child (a subprocess under test) needs nothing extra: the child's
    `testdb.Main` installs a judge that appends each record, one write per
    statement, to a file in a directory its ancestor named in
    `AVELOXIS_WRITE_JUDGE_CHILD_DIR`, and the ancestor's verdict includes them.
    A child that calls `os.Exit` or is killed has already handed over what it
    sent. Do not clear that variable from a child's environment: a child
    that sends a production statement without it fails and says so when its
    tests return (a child that opens no pool, such as a subprocess under test
    started with an environment the test built, is unaffected). A child that
    calls `os.Exit` itself is not caught by that check: without the variable
    nothing judges what it sent.
  - A statement sent with a `pgx.QueryRewriter` among its arguments
    (`pgx.NamedArgs` included; nothing in the module uses one) is held against
    production, because the tracer sees the text before the rewriter runs.
  - **The registry** is `internal/testdb/writejudge/registry.go`:
    `writejudge.Policies`, `writejudge.Exceptions`, and `writejudge.TempTables`
    (the temporary tables production declares). The judge and the store's
    static check read the same one.
- **The coverage requirement** is per call site, and it is checked by
  `scripts/skip-census.sh` (the closing suite) over the union of what every
  DB-tier package recorded (`AVELOXIS_STATEMENT_SITES_DIR`, set by the script).
  **An ordinary `go test ./internal/db/` judges what it sends but does not run
  this check**: one package cannot know what the others reach, so a new
  library call with no test passes every ordinary command and fails only
  `scripts/skip-census.sh`. Run that script (with `AVELOXIS_TEST_DB` exported)
  before calling a change to the store done.
  - Every call in `internal/db` of a library function that takes SQL
    (`sqlscan.RunnerCalls`) must have had a statement sent through it, or stand
    on `internal/db/testdata/unexecuted_statement_sites.txt`
    (`TestTheSuiteReachesEveryStatementSite`). That list is empty and only
    shrinks.
  - **When the closing suite says a new call site is unreached**, do not add
    the site to the list. Write a DB-tier test, in any package, that reaches
    the call on the store's pool (or one opened through `db.OpenPool` /
    `db.OpenPoolConfig`) and asserts what the statement did: seed what it
    reads, call the function, check the rows. If a test does call the function
    and the site is still unreached, the call sits on a branch the test does
    not take (an error arm, a retry, a conflict): drive that branch.
  - A site is reached by ANY one statement sent through it. A place that sends
    many texts (a builder, a list of migration steps, a loop) is covered when
    a test sends one of them; the judge does not say each of them ran.
    **What the count therefore does not see:** a new statement whose text is
    handed to an existing wrapper inside the package (`execMigrationStep`,
    `execCreateIndexConcurrently`, `runKeysetWindows`, the time-series
    helpers) adds no library call of its own, so it is covered as soon as any
    test reaches the wrapper's call, whether or not a test sends the new
    text. The same holds for `rowBatch.queue`, the one `Queue` call of the
    streaming lockfile replace, which stands for three statements
    (`openQueueSites` in `internal/db/statement_sites_test.go` is the
    reviewed list of such `Queue` calls). A new statement of that kind needs
    its own test by review, not by this count. The
    three listings whose text depends on a sort key and filters are covered
    variant by variant by their own tests instead
    (`internal/db/listing_orders_db_test.go`: every key of each allowlist, both
    directions, and every filter; the leaderboard's search folds case and
    finds a term inside a name, a key outside its allowlist is the order by
    repositories, and a member of a group with no queue row is listed). A
    test that demands an order between two rows must seed them unequal on
    some key the statement orders by, or the plan decides and not the
    statement. What those tests hold of the later keys of an order, found by
    removing or redirecting each one:

    - The queue page's last key, the repository id: pinned.
    - The package leaderboard's last key, the package's name, for the keys
      `repos`, `unresolved`, `cvss`, `transitive`, `versions` and `days`:
      pinned, by three seeded packages equal on every other key. For `repos`
      this holds only while the plan does not hand the three back in name
      order of itself; under a sorted aggregate the missing key is not seen.
    - The leaderboard's `name` key, whose last key is the ecosystem: its
      direction is pinned, its presence is not.
    - The second key of `days` and of `transitive`: held against being
      dropped or reversed, not against being pointed at another column that
      orders the fixture's rows the same way.
    - The repository listing's last key, the repository id: not pinned. Its
      rows come by id from the plan whether or not the statement orders by
      it.

    A new listing built from
    an allowlist needs a test of that shape.
  - The closing suite prints `statement sites: N library calls that take SQL in
    internal/db; 0 not reached by any DB-tier package`. To see what a run did
    not reach, point `AVELOXIS_STATEMENT_SITES_CHECK` at the folder of records
    and set `AVELOXIS_STATEMENT_SITES_OUT=file`.
- `sqlscan.ParseWrites(sql)` — the writes of a statement, read from the
  parse tree PostgreSQL's own parser gives (`pgread.go`; the parser is
  `github.com/wasilibs/go-pgquery`, the server's grammar compiled to
  WebAssembly, linked into tests only). `sqlscan.Check`
  judges with it and denies by default: a statement not read to its end, a
  target with no schema that assigns a registered column's name, and a write
  through a view over a registered table are violations.
- `sqlscan.StrictReferences(root, files)` — references to something that runs
  SQL which no reading of arguments covers (a runner taken as a value, rows
  written with no text, a library type that carries SQL arriving from or
  leaving to other code, a query rewriter among a call's arguments, the several
  results of one call as a runner's arguments, a returned SQL-running function
  that is held, a helper method of a generic type).
- `Stmt.WhereGuardsEmpty(col)` — recognizes the guarded fill-empty shape
  (`SET col = $N ... WHERE COALESCE(col, '') = ''` / `col IS NULL`).

What the two checks are for, and what is out of scope (Go written to get
around them), is stated in `internal/srctest/sqlscan/doc.go`. The text matchers above (`Statements`,
`FindWrites`, `WritesColumn`, `SetExprs`) remain for the other source
tripwires, whose flagship consumer is
`internal/db/column_writer_tripwire_test.go`; port verified behavior-identical
(same zero-violation pass on the real corpus; fake-column and stale-allowlist
mutations flag identically).

### Column write-policy registry (v0.27.126)

`internal/testdb/writejudge/registry.go` declares each protected column's ONE
write policy in `writejudge.Policies`, which the static test
`internal/db/column_write_policy_test.go` and the run-time judge both read
(`FillEmptyOnly` / `PreferNonemptyIncoming` /
`PreferNonNullIncoming` / `GreatestNonNull` / `AlwaysRefresh` / `InsertOnly`);
the sqlscan policy engine verifies every UPDATE SET assignment in the store
corpus conforms. Matchers are ORDER-SENSITIVE — a bug that shipped, verbatim
(`COALESCE(NULLIF(EXCLUDED.platform_repo_id, ''), repos.platform_repo_id)`,
incoming-first where fill-empty-only was intended) is a permanent canary
fixture in the engine's suite, and re-red-verified against the live registry.
**No SQL in the store goes unread (v0.29.203; every statement since v0.29.210).**
An SQL argument of a call that runs SQL in `internal/db` (reads included) is
read whole by the check, or it is registered, or `TestNoProtectedWriteGoesUnread`
fails. Nothing decides that an unread part "cannot matter". Triage, in this
order: write the statement as a constant (a value belongs in a placeholder) |
build it with one named function of the store from string constants, and add
that function to `columnWriteEnv` | register the function in
`columnWriteBuilders` with its inputs: the index of each member of a fixed
list (`indexedBuilders`), every key of a map it looks its input up in
(`keyedBuilders`), every combination of its bools (`boolBuilders`), or the
constants its callers pass. A registration with nothing run fails the test,
and an Exception names the file AND the function its statement stands in.
Source pins elsewhere in `internal/db`
hold some statements' text in place (the page-cache writer registry, the
shutdown and dedup pins): moving such text into a builder means re-anchoring
that pin in the same change.
An exported function that hands a parameter to a statement call is refused:
SQL does not enter the store from outside it.

Triage protocol for a red run (in the failure message; never weaken a
matcher): fix the SQL | correct the registered policy | add an `Exception`
WITH a reason. An `Exception` is for ONE statement, whole: its `Statement`
field is the statement's entire text (required for every kind), so it ends with
any change to the statement; `InBody` says the statement stands inside a DO
block or a function's body, and an Exception of the one kind does not excuse
the same statement of the other. Exceptions that suppress nothing are reported STALE and fail
the run. New schema columns with a meaningful write discipline register at
introduction (schema-migrations.md checklist step 7).

### Standing-rules registry (v0.27.127)

`scripts/standing_rules.go` is the machine-readable table of the project's
cross-cutting rules — {ID, one-line Statement, EnforcedBy test names,
ProcessOnly, Retired}. `TestStandingRulesRegistry` keeps it true: every
active rule's enforcing tests must exist; every `SR-<n>` citation in any
test must name a registered rule; IDs are never reused (Retired rules keep
theirs forever). New tripwires that enforce a standing rule cite their
SR-ID in a comment (`// Enforces SR-11 ...`). ProcessOnly rules are
review-time discipline and the analyzer candidates below.

### Convergence-contracts registry (v0.27.146 — SR-19 mechanized)

Anything documented as "rerun until done" / "self-draining" / "the
marker is the resume state" is a **convergence contract**: re-running
must skip completed work and reach a stable done state. The motivating
incident: `heal-collection-gaps` promised "rerun until 0 candidates"
while healed repos never left the candidate set — the contract was
prose, not a property.

`scripts/convergence_contracts_test.go` keeps every such contract
paired with a test that DRIVES its loop to done:

- The scanner sweeps every non-test source in `cmd/` + `internal/` +
  `scripts/` for the marker phrases, in comments and in string literals (a
  command's help text). Each hit belongs to a **declaration**: the function,
  method, variable, constant or type whose doc comment or body holds it, or,
  for a comment outside every declaration, the declaration that follows it.
  Every such declaration must be registered in `convergenceContracts` with at
  least one **driving test**, or carry a reviewed exemption with a reason.
- A row is `{Pkg: "internal/db", Decl: "PostgresStore.FillPackageKeysStep",
  DrivingTests: ...}`: the package directory and the declaration, never a
  file name. A row that named its file was a by-name read of a production
  source file, which the file-reads ratchet forbids adding, so until 0.29.202
  no new contract could be registered. Keyed by declaration, a row survives
  its file being split and still fails when the contract is renamed, moved to
  another package or reworded.
- A phrase in a file that has no declaration at all is a failure that no row
  can excuse: state the contract on the function or command that implements
  it. And a row covers ONE file's declaration of that name unless it says
  `Files: n` (same-named declarations in files built for different
  platforms); a second file carrying the phrase on that name fails until the
  row is reviewed and its count raised. Both rules exist so that a new
  contract can never be covered by an older contract's row.
- Driving tests are verified as real test FuncDecls via `go/parser`
  (never a source regex, which a `func Test…` in a comment or a string
  would satisfy).
- Staleness both ways: a registered or exempt declaration that stops
  carrying a marker fails until the row is removed.

**Registering a site is not the work — the driving test is.** A driving
test performs the unit of work, applies the SAME completion stamp the
production path applies, and asserts the claim/candidate/batch query
stops returning the row. Exemplars: `TestGapHealConvergesToZeroCandidates`
(the flagship e2e: candidate → threshold-0 fill against an httptest
forge → `RefreshQueueGatheredCounts` → candidate set empty),
`TestWhitespaceRewalkClaimDrainsStampedRepos`,
`TestMessageHealWorklistDrainsOnStamp`, and the dedup e2e's
candidate-drain assertion. A new resumable command writes its
convergence test first, then adds the registry row pointing at it.

### Analyzer graduation criteria (deliberately deferred)

All cross-cutting checks stay in `go test` (runs identically everywhere, zero
toolchain maintenance). Build a custom `go/analysis` analyzer ONLY when a rule
(a) needs type information or call-graph facts a text scan cannot approximate —
the live candidates are "a lookup ERROR is not 'no'" (`errors.Is`/ErrNoRows
discipline) and safego adoption — AND (b) has caused ≥2 review-missed incidents,
AND (c) the text-scan form has produced wrong results twice despite fixture
fixes.

### SQL parsing: tested micro-parsers now; pg_query_go pilot flagged

The SQL scanning helpers are regex/micro-parser based ON PURPOSE — every recorded
fragility incident was in a *scattered, untested* copy, which centralization plus
hostile fixtures addresses. **FLAGGED PILOT (2026-08-20)**: when the
write-policy engine lands, a shadow implementation on pg_query_go (real Postgres
AST) runs in an isolated nested module (`tools/sqlcheck-pilot/`, own go.mod so
the CGo dep never touches the main module) and is diffed against the regex
engine over the same corpus. If it actually works (no new false positives,
catches shapes regex can't, acceptable build friction, shorter check code), the
operator decides a going-forward migration plan then. Nothing ships on it until
that decision.

## Where expected values come from

A 2026-07-21 audit of the test suite found a recurring failure shape across the suite: **both-sides-agree-on-the-wrong-answer tests** — tests whose expected values were derived from the implementation under test, so implementation and expectation could be wrong *together* and the test would pass forever. Three shipped bugs came from this shape: the v0.21.0 backfill column name, the purl non-canonical encodings (pinned as correct by their own tests), and the PEP 639 license drift (every mock fixture predated the ecosystem change).

The rule: **every expected value in a test must trace to an authority that is not the code under test.** In descending order of strength:

1. **The specification itself** — committed as a fixture the test reads at run time, so refreshing the fixture refreshes the constraints. Examples: `internal/collector/testdata/purl_spec_cases.json` (purl-spec canonical cases), `testdata/sbom_schemas/` (the official CycloneDX 1.7 and SPDX 2.3 JSON schemas; since v0.29.67 generated documents are validated against the whole schemas, not only their `required` lists and enums), `internal/spdx/spdx_data.tsv` (the official SPDX license and exception lists, with each license's OSI status).
2. **The reference implementation's source** — when compatibility with another system is the claim, fetch that system's actual code and hand-derive vectors from it. Example: `augur_uuid_groundtruth_test.go` derives its UUID strings from chaoss/augur's `AugurUUID.py` byte rules, with one vector corroborated by a real production row.
3. **Hand computation from published formulas** — work the arithmetic in the test's comment so a reviewer can check it. Example: the COCOMO test's `ln(100)·1.0997 → e^x → ×2.94 ≈ 465.3` derivation.
4. **Real Postgres** — for SQL semantics (`date_trunc` bucketing, `ON CONFLICT` arbiters, FK behavior), the database is the ground truth; seed known rows and assert exact values. Never assert what a query "should" return by reading its SQL.
5. **Captured real responses** — fixtures fetched from the live API and committed verbatim (trimmed, never reshaped). Example: `testdata/registries/*.json`. Pair them with a network-gated live canary so drift between the frozen fixture and the living API surfaces weekly instead of never.

Self-authored mock responses are the *weakest* form of expected value — acceptable only for shapes you control end-to-end (our own JSON envelopes), never for third-party API responses, spec formats, or SQL semantics.

**Negative controls keep ground-truth tests honest.** A test that validates against an external authority should, where practical, also prove it can still *see* the bug class it guards — e.g. the bucket-alignment test asserts the pre-fix bare `date_trunc` form actually diverges under a non-UTC session; if it stops diverging, the test complains that its own detection power died.

### REGRESSION-PIN labeling

Some tests deliberately pin **current behavior** rather than independently-derived correctness — freezing output before a refactor, pinning a quirk we've decided to keep. These are legitimate, but they must not masquerade as correctness tests. Label them:

```go
// REGRESSION-PIN: expected values captured from the v0.27.x output,
// NOT independently derived. This test detects CHANGE, not
// correctness — if it fails after an intentional behavior change,
// re-capture; if it fails unexpectedly, investigate.
```

An unlabeled test asserting exact values is implicitly claiming those values are *right*, not merely *current*. Reviewers hold it to the ground-truth rule above.

### The review question

For every new test, ask: **"Could this test pass if the code were wrong in the way that matters?"** If the expected value came from running the code, the answer is yes — and the test is a change-detector at best. Trace the expectation to one of the five authorities above, or label it REGRESSION-PIN.

## The behavioral test pattern

Tests that exercise actual code through its public API:

```go
func TestSalvageHelperBehavioral(t *testing.T) {
    tempDir := t.TempDir()
    outputPath := filepath.Join(tempDir, "scan.json")
    jsonContent := map[string]any{
        "headers": []map[string]any{{
            "tool_version": "32.5.0",
            "errors":       []string{"Path: foo/bar.pdf"},
            "extra_data":   map[string]any{"files_count": 38},
        }},
    }
    b, _ := json.Marshal(jsonContent)
    os.WriteFile(outputPath, b, 0o644)

    filesCount, headerErrors, ok := salvageScancodeOutput(outputPath)
    if !ok {
        t.Fatal("expected salvage to succeed for valid JSON")
    }
    if filesCount != 38 {
        t.Errorf("expected filesCount=38, got %d", filesCount)
    }
    if len(headerErrors) != 1 {
        t.Errorf("expected 1 header error, got %d", len(headerErrors))
    }
}
```

Behavioral tests are preferred when they're cheap. Use source-contract tests only when behavioral testing is genuinely hard.

## The integration test pattern

```go
//go:build integration  // optional, if you want a build tag

func TestUpsertCommitProtectedFromInvalidUTF8(t *testing.T) {
    dsn := os.Getenv("AVELOXIS_TEST_DB")
    if dsn == "" {
        t.Skip("AVELOXIS_TEST_DB not set — skipping integration test")
    }

    ctx := context.Background()
    logger := slog.New(slog.NewTextHandler(io.Discard, nil))
    store, err := NewPostgresStore(ctx, dsn, logger)
    if err != nil {
        t.Fatalf("connect: %v", err)
    }
    // t.Cleanup, not defer: deferred calls run BEFORE t.Cleanup callbacks,
    // so a deferred Close would leave the fixture cleanup below running
    // against a closed pool (scripts/test_close_ordering_test.go bans it).
    t.Cleanup(store.Close)

    // No SetMatviewMode call: a store's zero-value MatviewMode is
    // MatviewsOff, so this migrate builds no views. A test OF the views
    // calls store.SetMatviewMode(MatviewsRebuild) first.
    if err := RunMigrations(ctx, store, logger); err != nil {
        t.Fatalf("migrate: %v", err)
    }

    // Seed any prerequisite rows (e.g. a parent repo for FK satisfaction).
    repoID := int64(-191919)
    if _, err := store.pool.Exec(ctx, `
        INSERT INTO aveloxis_data.repos (repo_id, platform_id, repo_git, repo_owner, repo_name, repo_archived)
        VALUES ($1, 1, 'https://example.invalid/x', 'x', 'x', FALSE)
        ON CONFLICT (repo_id) DO NOTHING`, repoID); err != nil {
        t.Fatalf("seed: %v", err)
    }
    t.Cleanup(func() {
        _, _ = store.pool.Exec(context.Background(),
            `DELETE FROM aveloxis_data.commits WHERE repo_id = $1`, repoID)
        _, _ = store.pool.Exec(context.Background(),
            `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
    })

    // The actual test...
}
```

Patterns to follow:

- **Negative repo IDs** (or no explicit id at all) for fixture rows: an explicit id a sequence-backed table's sequence will reach collides with the next row the code creates (see "Each package gets a database of its own").
- **`t.Cleanup`** to delete fixtures even if the test fails mid-run, registered right after the fixture's first write.
- **A neighbour row.** A statement with a `WHERE` is tested against at least one row it must leave alone, asserted unchanged (or, for a read, not returned). Seed the neighbour where a statement without its predicate would prefer it: before the row under test, with the newer date, with the same number in another repository. A test whose table holds only the rows it names cannot tell `WHERE repo_id = $1` from no `WHERE` at all.
- **Pre-cleanup** at the top of tests that reuse fixed fixture ids: the package's database persists across its own tests and across `-count` repetitions within one run, so a test that failed earlier in the run can leave rows that break a later one (a new run starts from a fresh database).
- **A refused delete is a failure.** Every child table of `contributors` (`contributor_identities`, `contributors_aliases`, the attribution columns) references it `ON DELETE RESTRICT`, so a cleanup that deletes the contributor alone is refused once the code under test has written a child row — and under a discarded error the row simply stays. Delete the children first, and report the error (`t.Errorf` in the cleanup; a pre-cleanup can `t.Fatalf`) rather than discard it: the Nightly `race-stress` run of 2026-12-15 failed `TestSenderResolvePassCoolsDownANoIdentitySender` on every `-count` repeat after the first because the linked contributor, canonical at the sender's address, survived its own cleanup and excluded the sender from the next repeat's candidate query, and only logging the discarded error showed why.
- **Materialized views**: the package's database is prepared without them, and a store's zero-value `MatviewMode` is `MatviewsOff`, so a test that migrates again builds none unless it asks (v0.29.57 — the views are optional; `serve` and `migrate` set the mode from `collection.materialized_views`). A test of view behavior calls `store.SetMatviewMode(MatviewsRebuild)` (`db.MatviewsRebuild` from another package; `MatviewsIfMissing` to test serve's startup behaviour) before `RunMigrations`. `TestRunMigrationsOnFreshDB` checks that every view builds on an empty database.

## What to test

### Always

- The success case (the happy path).
- At least one edge case — empty input, zero values, NULL, the boundary condition.
- Any branch in the code. If `if err != nil { ... } else { ... }`, both branches need coverage.

### Often valuable

- Idempotency: re-running the operation shouldn't change state. Especially for migrations + backfills.
- Concurrency edge cases: what happens if two collectors hit the same row?
- Error-class behavior: does the right error type bubble?
- Source-contract pins for invariants that "helpful" refactors might violate. The v0.20.18 dead-config tripwire and v0.22.13's R2-cntrb-login-preservation pin are good models.

### Skip

- Trivial getters/setters.
- Pure wiring (e.g. struct initialization in main.go) — unless the wiring is load-bearing (e.g. `TestRunMigrationsInvokesUTF8Tracer`).
- Standard library behavior (don't test `time.Now()`).

## Naming

Test names should describe what's pinned, not just what's tested:

```
TestRunOneAttemptsSalvageOnSubprocessFailure  // good — describes the contract
TestRunOne                                    // bad — too vague
TestSalvageWorks                              // bad — what does "works" mean
```

The maintainers use long test names. They show up in `go test -v` output and serve as documentation.

## Run patterns

```bash
# Everything, unit only, since AVELOXIS_TEST_DB not set
go test ./...

# One package, verbose
go test ./internal/db/ -v

# Single test
go test ./internal/collector/ -run TestSalvageHelperBehavioral -v

# Pattern match
go test ./internal/db/ -run "TestUTF8Tracer.*" -v

# Race detector, run periodically: it slows tests about 2x
go test ./... -race

# Force re-run, skip caching
go test ./... -count=1

# Integration tier
AVELOXIS_TEST_DB="postgres://..." go test ./internal/db/ -v -timeout 120s
```

## What good test failures look like

When a test fails, the failure message should:

1. Say what was expected vs what was observed.
2. Explain WHY this matters (the load-bearing invariant being violated).
3. Point at the relevant release note or production incident if applicable.

```go
if !strings.Contains(code, "ON UPDATE CASCADE") {
    t.Error("RunMigrations must add ON UPDATE CASCADE to every " +
        "cntrb_id child FK. Without this, the v0.22.2 cntrb_id " +
        "data migration can't propagate UPDATEs to child rows. " +
        "See the v0.22.1 release notes.")
}
```

A future contributor seeing this fail will understand both what to fix and why. Compare to a bare `t.Error("missing CASCADE")` which leaves them spelunking.

## Writing tests for code that depends on time

Use `time.Now()` directly in production code; in tests, either:

- Use real durations and accept ~10 ms tolerance: `if elapsed > 100*time.Millisecond { ... }`.
- Inject a clock function: `clock func() time.Time` field on the struct.

Aveloxis tends to use the first pattern — most time-sensitive code is at second / minute granularity, so millisecond drift in tests doesn't matter.

## Writing tests for goroutines

If your test spawns goroutines, use `sync.WaitGroup` or buffered channels to coordinate. Never use `time.Sleep` to wait for a goroutine — it's flaky.

For watchdog / ticker-style code, accept an injectable ticker duration:

```go
type LongJobsWatchdog struct {
    interval time.Duration
    // ...
}

// In tests: use 10ms; in production: 30s.
```

## Writing tests for HTTP clients

`httptest.NewServer` for full mock servers. For finer control, implement `http.RoundTripper` and inject it.

```go
type mockTransport struct {
    handler http.HandlerFunc
}
func (m *mockTransport) RoundTrip(req *http.Request) (*http.Response, error) {
    rec := httptest.NewRecorder()
    m.handler(rec, req)
    return rec.Result(), nil
}
```

See `internal/platform/httpclient_test.go` for patterns. Tests like `TestHTTPClientTreats500AsTransient` use httptest to verify retry behavior without hitting GitHub.

## CI

GitHub Actions runs:

- `test.yml`: `go test ./...` (with `-race`) on every push.
- `integration.yml`: PostgreSQL service container + `AVELOXIS_TEST_DB` integration tests
  (the `migrate` job), plus two deployment jobs (0.29.107): `upgrade-path`
  (the base release — the PR's base branch, or the newest release tag on a
  push — migrates an empty database and populates it; the head release
  migrates it again plain, `--skip-views` and plain, then the stamp, the
  seeded rows, index validity and data-verify must hold;
  `scripts/ci-upgrade-path.sh`) and `processes` (serve, api and web from
  one binary against one database, the contracts between them over HTTP:
  anonymous API refused, session → Bearer exchange, the form guard's 415/413
  before any gate, privilege per request, sign-out in web = 401 in api,
  clean SIGTERM; `scripts/ci-process-contracts.sh`).
- `nightly.yml` (scheduled on `main`, and by hand on any branch): `race-stress`
  (api, web, scheduler, platform under `-race -count=8 -cpu=2 -shuffle=on`)
  and `golden-collection` (`aveloxis data-test` between the newest release
  tag and the branch over a small fixed set; the GitLab half needs the
  `GITLAB_TOKEN` secret and the `GOLDEN_GITLAB_PROJECT` variable).
- `lint.yml`: `go vet` → `staticcheck` → `golangci-lint` (pinned version), all blocking.
- `codeql.yml`: security scanning.
- `cifuzz.yml`: ClusterFuzzLite over the 7 native Go fuzz targets.
- `network-canary.yml`: weekly live-API contract checks (`AVELOXIS_TEST_NETWORK=1`), and real-tool checks: the pinned scc and the latest scorecard and scancode, installed with `aveloxis install-tools`, and the official SBOM validators (`pyspdxtools` and `cyclonedx-python-lib`, via `AVELOXIS_TEST_SBOM_TOOLS`, which names a Python with both installed; the test skips when it is unset). To run the SBOM check locally, see the comment on `TestSBOMsPassTheOfficialValidators`.
- `docs.yml`: `sphinx-build -W --keep-going` over `docs/` — every Sphinx/MyST warning (unknown fence language, block that does not lex, dead cross-reference) is an error.

**Not run by any workflow: the build-tool harness (0.29.280).** `internal/manifest` reads Maven and Gradle builds from rules, without running either tool. `build_tools_*_test.go` there generate small build trees, run the real Maven (`help:effective-pom`) and Gradle (an init script that prints each project's declared dependencies, `--offline --no-daemon`) on each, and compare with the reader. They run only with `AVELOXIS_TEST_BUILD_TOOLS=1` and the tool, with a JDK, on `PATH`:

```bash
AVELOXIS_TEST_BUILD_TOOLS=1 go test ./internal/manifest/ -run 'TestTheMavenReaderAnswersAsMavenDoes|TestTheGradleReaderAnswersAsGradleDoes|TestBuildTool' -count=1 -v
```

Maven downloads its own plugins from Maven Central on the first run, into a temporary directory unless `AVELOXIS_TEST_MAVEN_REPO` names one to keep (`AVELOXIS_TEST_GRADLE_HOME` does the same for Gradle's caches). The trees are self-contained, with one exception: the case of a parent that is a module of the build with an empty `relativePath`, where Maven 3 looks for the parent in the repositories only and so asks Maven Central for a pom that does not exist. The tools run without the developer's `MAVEN_ARGS`, `MAVEN_OPTS`, `GRADLE_OPTS`, `JAVA_OPTS`, the JVM's own option variables and `ORG_GRADLE_PROJECT_*`, with empty Maven user and global settings and `~/.mavenrc` unread; `JAVA_HOME`, `PATH` and proxy variables are kept. A case in which neither the tool nor the reader has the named dependency fails: it compared nothing. Every difference between a tool and the reader is listed in `build_tools_known_differences_test.go` and asserted exactly, so the run fails on a new difference, on a reader answer that moves, and on a listed difference that has gone (delete its entry). The answers are those of the tool versions the run logs. Run it after any change to the Maven or Gradle readers.

The first four plus `docs.yml` must pass for a PR to merge — a Sphinx warning fails the docs job the same way a lint finding fails `lint.yml`. The maintainers can override but rarely do.
