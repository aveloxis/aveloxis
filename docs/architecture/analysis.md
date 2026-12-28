# Analysis

The analysis phase runs after the facade phase and performs dependency scanning, libyear calculation, and code complexity analysis. It uses a temporary full clone created from the bare clone.

---

## On-demand full clone design

The analysis phase needs to read file contents (manifest files for dependencies, all files for code complexity). Since the facade phase uses bare clones (no working tree), a temporary full checkout is created.

### Workflow

```
Bare clone (permanent)
    |
    v
git clone /bare.git /tmp/checkout    (local, no network)
    |
    v
Run dependency scanning
Run libyear calculation
Run scc (code complexity)
    |
    v
rm -rf /tmp/checkout                 (deleted after analysis)
```

### Key points

- The full clone is created locally from the bare clone -- no network request is needed.
- The checkout is deleted immediately after analysis completes.
- If the analysis phase fails (e.g., disk full), the bare clone is unaffected.
- Disk usage temporarily doubles during analysis (bare clone + full checkout).

---

## Dependency scanning

The dependency scanner walks the full checkout looking for manifest files across 14 ecosystems (the table below shows the core set; Elixir, Dart, and C/C++ manifests are also covered). It also parses 19 lockfile formats for locked versions, the transitive dependency closure, and parent→child dependency edges (`vuln_scan_transitive`, default on since v0.27.136).

Not everything a lockfile lists is a package from a registry. In a `package-lock.json`, a directory of the repository's own packages (a workspace member, a package installed by path) is not a lockfile entry, an npm alias is recorded under the real package, and a package taken from git or from a local tarball is left out (lockfile versions 2 and 3 since 0.30.4; version 1 since 0.29.175). See [Lockfile parsing](vulnerability-and-sbom.md#lockfile-parsing--19-formats).

### Supported ecosystems

| Manifest File | Ecosystem | Parser |
|---|---|---|
| `package.json` | npm (JavaScript/TypeScript) | JSON parser extracts `dependencies` + `devDependencies` |
| `requirements.txt` | Python (pip) | Line parser (the name matched in any letter case — `Requirements.txt` too — since v0.29.68), handles `==`, `>=` and comments; pip's option lines (`-e`, `-r`) are skipped, so an `-r` include is never followed |
| `go.mod` | Go | Parses `require` block |
| `Cargo.toml` | Rust (Cargo) | TOML parser extracts `[dependencies]` + `[dev-dependencies]` |
| `Gemfile` | Ruby (Bundler) | Parses `gem` declarations |
| `pom.xml` | Java (Maven) | The `artifactId` of every `<dependency>` element of the document: the project's own, a plugin's, and the entries of `dependencyManagement` |
| `pyproject.toml` | Python (PEP 621) | TOML parser extracts `[project.dependencies]` |
| `setup.py` | Python (setuptools) | Regex parser for `install_requires` |
| `build.gradle`, `build.gradle.kts` | Java (Gradle) | Reads every `dependencies` block (the build script's own included) as tokens, not by running it: each configuration; the string, map and Kotlin named-argument notations; `platform(...)`; versions held in a variable the file assigns. See "Gradle build files" below. |
| `composer.json` | PHP (Composer) | JSON parser extracts `require` + `require-dev` |
| `Package.swift` | Swift (SPM) | Parses `.package(url:)` declarations |
| `*.csproj`, `*.fsproj`, `*.vbproj` | .NET (NuGet) | Reads the `<PackageReference>` elements of a C#, F# or Visual Basic project file (the last two since 0.30.4): each package named in an element's `Include`, with the version the element writes as `Version` or `VersionOverride`, in an attribute or in a child element |

### Output

Results are stored in `aveloxis_data.repo_dependencies`:

| Column | Description |
|---|---|
| `repo_id` | The repository |
| `dep_name` | Dependency name |
| `dep_count` | Number of times this dependency appears |
| `dep_language` | Language/ecosystem |

### Multiple manifests

If a repo contains multiple manifest files (e.g., both `package.json` and `requirements.txt`), all are scanned. Dependencies from different ecosystems are stored as separate rows.

---

## Libyear calculation

For each versioned dependency found during scanning, the libyear calculator queries its package registry to determine how out-of-date the dependency is.

### What is libyear?

Libyear measures the age of a dependency by comparing the release date of the version in use against the release date of the latest available version:

```
libyear = (latest_release_date - current_release_date) / 365
```

A libyear of 0 means the dependency is up to date. A libyear of 2.5 means the version in use was released 2.5 years before the latest version.

### Supported registries

Thirteen registries are queried: npm, PyPI, Go proxy, crates.io, RubyGems, Maven Central, Packagist, Hex.pm, NuGet, pub.dev, Hackage, SwiftPM (via GitHub releases), and CRAN (via crandb). Examples:

| Registry | URL Pattern | Ecosystems |
|---|---|---|
| **npm** | `https://registry.npmjs.org/{package}` | JavaScript, TypeScript |
| **PyPI** | `https://pypi.org/pypi/{package}/json` | Python |
| **Go proxy** | `https://proxy.golang.org/{module}/@latest` | Go |
| **crates.io** | `https://crates.io/api/v1/crates/{crate}` | Rust |
| **RubyGems** | `https://rubygems.org/api/v1/versions/{gem}.json` | Ruby |
| **Maven Central** | `https://repo1.maven.org/maven2/{group path}/{artifact}/maven-metadata.xml` | Java, Kotlin, Scala |

How requests are made (since v0.29.56):

- **Go module paths and versions are case-encoded.** The module proxy replaces
  every uppercase letter with `!` and its lowercase form, so
  `github.com/Masterminds/semver/v3` is requested as
  `github.com/!masterminds/semver/v3`. The unencoded spelling returns 404.
- **Maven Central is read from the repository, not the search API.**
  `maven-metadata.xml` gives the latest release and the version list, and each
  version's `.pom` carries its publication time in the `Last-Modified` header —
  which is what makes a Maven libyear value possible at all.
- **Lookups GitHub hosts go through the API key pool**: the license of a Go
  module's repository, and a SwiftPM package's releases. They were anonymous
  before, which GitHub limits to 60 requests an hour per IP.
- **Answers are reused for a day.** Successful lookups and definitive
  "no such package" answers are cached in the process, keyed by package and
  version (and by repository for licenses). A failure that says nothing — a
  rate limit, a timeout, a server error — is never cached.
- **Registries with a published request rate are paced across all workers.**
  crates.io allows one request per second, so the collector spaces its requests
  to it however many repos are being analysed at once, and honours `Retry-After`
  on a 429 within the lookup's own time budget.
- **Dependencies that are not from the registry** — a local path or workspace
  package, a git or URL reference — are never looked up **for npm and cargo**:
  the registry package of the same name is a different thing, and the lookup
  only ever returned 404. One deliberate exception: a Cargo path dependency
  that ALSO declares a `version` is a published crate being developed locally
  (`published-member = { path = "../member", version = "2.1.0" }`), so that
  version is what gets published and it is looked up normally. They appear in the dependency inventory
  (`repo_dependencies`) but get no libyear row, so they do not enter the
  vulnerability scan as unscannable dependencies. One line per repository
  reports how many were skipped. Python splits the two: the
  libyear and vulnerability parsers drop such requirement lines while parsing
  — in every entry point (`requirements*.txt`, `pyproject.toml` including its
  Poetry tables, `setup.py`, `setup.cfg`, `Pipfile` and the dev/build
  variants) — so those dependencies get no libyear row and are never looked
  up in a registry. The inventory parser skips pip's option lines in
  `requirements.txt` (`-e`, `-r`), so an editable install has no inventory
  row. In the line-shaped entry points
  it reads (`requirements.txt` exactly, PEP 621 `dependencies`, `setup.py`
  and `setup.cfg`'s `install_requires`) one name rule applies (v0.29.66): a
  PEP 508 direct reference keeps the name before its `@`
  (`requests @ git+https://…` is stored as `requests`), and a line that names
  no package (a bare URL such as `https://example.com/pkg-1.0.tar.gz`, or a
  local path such as `./local-pkg`, an scp-style `git@github.com:o/r.git`, or
  prose such as `Note (optional)`) gets no inventory row. The requirements VARIANTS are read only by the
  libyear and vulnerability path, and only with `collection.dev_build_deps`
  on, so they produce no inventory row at all. That arm takes `.txt` files
  alone: a requirements variant by name (`requirements-dev.txt`,
  `test_requirements.txt`, matched case-insensitively) or any other `.txt`
  directly inside a directory named `requirements` (that directory name
  byte-exact),
  and never `requirements.txt` itself in any casing. Both walks match
  `requirements.txt` in any letter case (one normalizer, `manifest.CanonicalManifestName`,
  v0.29.68 — through v0.29.67 they matched it byte for byte and a
  `Requirements.txt` was collected by nothing), so `requirements/requirements.txt`
  and `Requirements.txt` are the ordinary manifest, gate or no gate. Every other
  manifest name stays byte-exact: the mixed-case keys (`Gemfile`, `Cargo.toml`,
  `Package.swift`, …) are the real names. The Poetry and Pipfile tables key on the
  dependency's name, so those rows keep the clean name too.
  The other ecosystems (RubyGems, Packagist, Maven, …) do not yet make this
  distinction: a `path:`- or `git:`-sourced gem is still looked up by name.

### Version cleaning

Before querying registries, version strings are cleaned:

- Leading `v` is stripped (`v1.2.3` -> `1.2.3`)
- Constraint operators are stripped (`>=1.2.3` -> `1.2.3`, `~>1.2` -> `1.2`)
- Whitespace is trimmed

### Output

Results are stored in `aveloxis_data.repo_deps_libyear`:

| Column | Description |
|---|---|
| `repo_id` | The repository |
| `name` | Dependency name |
| `requirement` | Version requirement string from the manifest |
| `type` | Dependency type (e.g., `"runtime"`, `"development"`) |
| `package_manager` | Package manager name |
| `current_version` | Version currently in use |
| `latest_version` | Latest available version |
| `current_release_date` | Release date of current version |
| `latest_release_date` | Release date of latest version |
| `libyear` | Years between current and latest (float) |

### A dependency keeps its row when the registry cannot answer (0.29.162)

The inventory says what a repository depends on. The manifest states that; the registry only adds the latest version, the dates and the licence. So a dependency whose lookup fails keeps its row, with its purl built from the manifest, `libyear` NULL, and the reason in `libyear_status`:

| `libyear_status` | Meaning |
|---|---|
| `resolved` | The registry answered with both dates the libyear needs (this version's and the latest release's), and libyear was computed. |
| `no_version` | No version could be worked out for the dependency. |
| `no_release_date` | The package is known, but a date the libyear needs is missing: this version's (also when the registry does not have this version at all; several registries cannot tell the two apart) or the latest release's. |
| `not_on_registry` | The registry says there is no such package (a private package, a typo, a deleted one). |
| `cannot_be_asked` | The coordinate is invalid, the host is one the resolver does not support, or, for Maven, there is no repository to ask (none configured, or every configured one distrusted). |
| `lookup_failed` | No answer this cycle (a timeout, a rate limit, a server error, an answer that names no version of the package). Asked again at the next analysis. |
| `no_timeline` | The ecosystem has no registry timeline (GitHub Actions). |
| `built_in_repository` | A module of the repository's own Maven build, asked for as its plain jar (a module packaged as a jar) or as its pom (a module of any packaging; a BOM imported from it included), at the version that build gives it, that every registry asked answered it does not have (0.30.4; such a row was `not_on_registry` until then). A BOM import, like any `dependencyManagement` entry, is a row only in a tree not read whole ("Maven: read as a tree" below). See below. Like `no_timeline`, it is not counted as an unknown libyear. |

A row written before 0.29.162 has no status. Three kinds of dependency get no row, and since 0.29.164 each is recorded in `repo_inventory_notes` with its kind and counted under the same kind in `repo_dependency_coverage.dependencies_without_row`:

- `non_registry`: it comes from a local path, a workspace, git or a URL, so it is not the registry package of the same name.
- `no_namespace`: no purl can be built for it (a Maven or Gradle coordinate with no group, for example).
- `name_rejected`: the declared name is not a package name. Each ecosystem has a name grammar (`pkgid.ValidName`); a name that fails it, holds a byte that cannot be stored, or is longer than 2,704 bytes gets no row, and the registry is not asked about it. Until 0.29.164 the registry was the only check, by answering for nothing else.

### A module of the repository's own Maven build (0.30.4)

Maven resolves an artifact that a project of the running build (the reactor) has from that project, and never asks a package repository for it. Asking Maven Central or a configured repository about a dependency on another module of the same build draws a 404 for every module the registries do not have at all (one that is published still has its metadata read, a SNAPSHOT version included). Such a dependency is still looked up exactly as any other, and every answer a registry gives is stored as before: a published module at a released version is `resolved`, with its latest version and libyear; a SNAPSHOT of a published module is `no_release_date`, with its latest version; a failure without an answer is `lookup_failed`. Only when every registry asked answers that it does not have it is the status `built_in_repository` instead of `not_on_registry`. The row keeps the version and the purl the manifest gives it, so the vulnerability scan and the SBOM see it exactly as before.

A dependency is taken for a module of the build only where every part of Maven's rule is decided:

- the dependency's group, artifact and version are values the reader gives (no property left unresolved, no version withheld);
- the dependency asks for a kind of artifact the module serves from the build: its `<type>` and `<classifier>` decided, no `<classifier>`, at a scope that is decided and is not `system` (which Maven reads from its `systemPath`; the scope is the one the dependency writes or, when it writes none, the one its `dependencyManagement` entry gives it in the pom that declares it, see "A managed scope" under "Maven: read as a tree"), and in every build the pom is read in, either the module's plain jar (no `<type>`, or `jar`) from a module packaged as a jar (no `<packaging>`, or `jar`; packaging is not inherited), or the module's pom (`<type>pom</type>`, a BOM import included) from a module of any packaging. Maven takes from the reactor what the module produces: a jar dependency on a module packaged as `pom` fails to resolve, a `test-jar` or a classifier is served from the module's class folders before `package` and, from `package` on, only when the module builds it, and a pom is served from any module, but not with a classifier (a BOM import with one is a build Maven refuses) and not when written `POM`. Any other kind keeps `not_on_registry`;
- exactly one pom of the declaring pom's own build (the poms its `<modules>` entries join) has exactly that group, artifact and version, and it is not the declaring pom;
- that module is in the reactor of every build the declaring pom may be read in: each root pom that builds the declaring pom, for sure or through a profile whose activation is not known, builds the module for sure. A module of another build in the same repository, or one that only some of those roots build, is not the reactor's in every build; neither is any dependency of a pom reached in more contexts than the reader keeps (its roots are then not all known);
- the command line of each of those builds is read and builds every project its `<modules>` entries list: a root whose `.mvn/maven.config` holds `-pl`/`--projects`, `-rf`/`--resume-from` or `-N`/`--non-recursive` (which build fewer projects) or `-f`/`--file` (which starts the build at the pom it names), or that this reader does not read, takes nothing for a module of the build. Neither does a root pom that the `.mvn/maven.config` of another directory names with `-f`: the build read for that root is the one started there. A BOM import alone is not held to `-pl` and `-rf`: Maven resolves an import while it reads the poms of the build, all of them, before a project list or a resume point leaves any project out, so the import is still taken from the build. Under `-N` Maven reads no module's pom, so an import of a module fails, and nothing is taken. Under `-f` the build is the named pom's: an import of a module fails where that pom's build does not hold the module, and is taken from the build where it does (a `-f` that names the root pom itself). The reader does not work out which of the two a `-f` is, and takes nothing under it;
- the module's coordinates are the same in each of those builds: written out, or, where a part is written as a property (a CI-friendly `${revision}`), worked out in a build context equal to theirs. A module whose version rests on a property, in a repository with no `.mvn` directory, has its coordinates worked out in its own directory's context, which is not the context of the build started at the root, so it is not taken for one (Maven would serve it from the reactor).

A `dependencyManagement` entry for a module of the build (a parent that manages its own modules at `${project.version}`) is matched by the same rule, and so is a dependency or a BOM import declared inside a profile. Such a declaration is a row whether or not its profile is part of the build, and it is matched as if the profile were on: with the profile on Maven takes it from the build, and with the profile off the declaration is no part of the build at all.

Known differences, each only a label on a row whose registries do not have it. Some dependencies Maven does take from the build are not matched, and keep `not_on_registry` as in 0.30.3:

- a `test-jar` or a classifier the module builds;
- the jar of a module packaged otherwise than as `jar` (`ejb`, `bundle` and `maven-plugin` modules produce a jar too), and the jar of a module whose packaging is written as a property (its pom is matched);
- any dependency under a root that a `maven.config` names with `-f`, its own or another directory's, though a `-f` that names the root pom itself builds the same projects;
- in a repository whose poms are read in 32 or more different build contexts (each aggregator's command line is one, and so is each merge of the command lines that build one pom), a dependency whose kind or scope every build decides alike by a different route, one on its command line and another in the pom. Past that number a pom that several builds build is read once, in a context merged from theirs, which keeps what is held in memory, and the work of reading the poms it imports, from growing with the number of builds; a value the builds set in different places is not decided there;
- a dependency whose managed scope is not decided, even where no scope it could have is `system`. The entry that manages it is held only by a profile the building machine activates, or its scope is written with a property such a profile sets, or a BOM import that such a profile would replace gives another scope, or the pom is read in a merged context (the bullet above) where one build's profile holds the entry, or the entry is in a parent or BOM fetched from a package repository, whose stored copy does not keep an entry's scope. Maven takes such a dependency from the build wherever its scope is not `system`; the reader does not work out which scopes are possible, and matches none of them.

Two differences go the other way. A dependency declared in a pom packaged `pom`, which other poms may inherit from, is matched by the scope the declaring pom's own entry gives it. A module below that manages the dependency again may give it another scope: where the module's entry says `system`, Maven reads the module's copy from its `systemPath`, and the one row, which stands for every module, is still matched.

The scope a `dependencyManagement` entry gives is read only where the reader reads the entry itself. An entry of a parent or BOM fetched from a package repository has no scope here, so a dependency it manages is not matched (the difference above). A parent or BOM that could not be obtained is not seen at all, and neither is an imported BOM that the reader does not look into for a dependency that writes its version ("A managed scope", under "Maven: read as a tree", says which). A dependency that writes no scope and would be given `system` by such a pom is still matched, though Maven reads it from its `systemPath`.

And a build Maven refuses outright (a `<module>` naming a directory that is not there, a cycle of modules, a cycle of BOM imports such as a pom that imports a module whose parent it is, an empty `<type>`) still has its modules matched. This is about the label only, not about the versions the reader stores for such a build. The analysis counts these rows per repository in one INFO line (`libyear: dependencies built by the repository's own Maven build that the configured registries do not have`, with a sample), apart from the not-found line below.

### The inventory is replaced whole (0.29.157)

The libyear phase works in three steps: it walks the clone and parses every manifest, it looks every declared dependency up, and only then does it write. The write is one transaction (`ReplaceRepoLibyear`): the previous rows are copied to `repo_deps_libyear_history`, deleted, and the new rows inserted. Either all of that happens or none of it.

So `repo_deps_libyear` is never partial. An analysis that stops before the write, for any reason (a `stop serve` during the lookups, a database error, a clone whose root cannot be read), has written nothing, and the previous inventory stands whole. The cost is that an interrupted analysis keeps none of its progress; the next one starts again.

Before 0.29.157 the previous rows were moved to history first and each new row was inserted after its own registry lookup. A vulnerability scan that read the table part-way found most dependencies missing and closed their findings as if they had been fixed.

Three consequences:

- A clone whose root cannot be read fails the phase and keeps the previous inventory. It used to be logged and treated as a repository with no dependencies.
- A registry answer or a requirement string that holds a byte PostgreSQL cannot store (a NUL, invalid UTF-8) is cleaned before the write and the row is kept. One such row used to be lost with a WARN.
- A dependency whose *name* holds such a byte gets no row: a cleaned name is a different name, and may be another package's. The analysis logs one WARN per repository with the count.

Since 0.29.159 the same transaction writes the repository's row in `repo_dependency_coverage`: how many manifests were found and parsed, which failed, how many dependencies were declared, and how many were given no row and why. An analysis that does not replace the inventory records when and why in that row's two attempt columns instead. A manifest that cannot be read is recorded there and logged; it used to contribute nothing, silently, for most formats.

Since 0.29.160 each row names the manifest that declared it (`manifest_path`), and a manifest that cannot be read or parsed keeps its dependencies: the replace carries its previous rows into the new inventory, as new rows, for as long as the file exists and fails. Deleting the file ends that. A row written before 0.29.160 names no manifest and cannot be carried.

The dependency-name inventory (`repo_dependencies`) is built the same way since 0.29.158: walked first, then replaced in one transaction (`ReplaceRepoDependencies`).

### Rate limiting

Each stored row also carries the registry-reported `license` (normalized to SPDX downstream) and a spec-conformant `purl` — these feed the license table, SBOM generation, and vulnerability scanning. Registry queries are not subject to GitHub/GitLab rate limits. However, some registries (notably crates.io) have their own rate limits. The libyear calculator makes requests sequentially to avoid overwhelming registries.

---

## Gradle build files

A Gradle build file is a program, and Aveloxis does not run it: the repositories it reads
are untrusted. From 0.29.295 the reader follows **Gradle's own evaluation order** and
evaluates every statement whose effect Gradle's code fixes, without running anything. The
rules below were read in Gradle 9.9.1's source (shipped with the distribution) and checked
against a running Gradle 9.9.1 by the build-tool harness and a corpus of build trees
recorded with it (`internal/manifest/testdata/gradle_corpus`).

**What a stored version means.** The reader gives the version a build file *declares*,
never the one Gradle *resolves*. In Gradle a plain version (`implementation
'g:a:1.0'`) is a required minimum: conflict resolution selects the greatest version
in the dependency graph, so a dependency of another dependency, a platform or a BOM
can raise it (with Gradle 9.9.1, a declared `1.0` resolved to `2.0` through another
dependency's requirement, and to `3.0` through a `platform(..)`). Only `strictly`
pins a version. Read a stored Gradle version as the lowest version the build accepts.
Where a repository commits a `gradle.lockfile`, the lockfile's resolved version is
used instead (`version_source` `locked`).

**The order.**

1. **The build.** A build file belongs to the build Gradle would start for it: the nearest
   directory above it with a settings file (`settings.gradle`, then `settings.gradle.kts`;
   the first that exists is used), a `buildSrc` directory, or, with no settings file, its
   own directory as a one-project build (a settings file that is a link inside the clone
   counts, as Gradle follows it). A directory with a settings file of its own that
   an outer build includes is read as the outer build's project (the build started at the
   repository's root).
2. **The settings file**, evaluated in one pass: `include` (in every spelling: several
   paths, lists, variables, loops over a literal list, Kotlin's `listOf(...).forEach`),
   `project(':x').projectDir` and `buildFileName`, `rootProject.name`, `gradle.ext`,
   `gradle.allprojects { }`, `includeBuild`, and version catalogues written with the
   settings DSL (`versionCatalogs { libs { version(..); library(..).versionRef(..) } }`,
   `from(files(..))`). A nested project's directory is its parent's at the moment it is
   included.
3. **Properties.** `gradle.properties` is read as Java's `Properties.load` reads it
   from bytes (each byte one ISO-8859-1 character; continuations, escapes, trailing
   blanks kept). A project's properties are the build
   root's file, then the file in the project's own directory; `version`, `group`,
   `status`, `buildDir` and `description` are the project's own properties, the rest are
   the defaults of its extra properties.
4. **Projects, in Gradle's order**: by depth, then by path, comparing names as Java's
   `compareToIgnoreCase` does; `evaluationDependsOn` is honoured. Each script runs in
   Gradle's two phases: `buildscript { }` and `plugins { }` first, then the rest top to
   bottom. An assignment takes effect where it is written; a declaration reads the values
   as they are at that point; `allprojects`, `subprojects`, `project(':x') { }` and
   `configure([...])` run their body on each target project where they are written;
   `apply from:` runs the script there (resolved against the project's directory; a link
   is followed while it stays inside the clone);
   `afterEvaluate { }` runs after the script. A precompiled script plugin of the build's
   own `buildSrc` runs its script where the plugin is applied.
5. **Lookup**, as Gradle's dynamic properties look a name up: the script's locals, then the
   project's own properties, its extra properties, its property defaults, then each parent
   project's extra properties and defaults (not its own properties such as `version`),
   then the build's catalogues and `buildSrc` constants. `rootProject.x`, `gradle.x`,
   `findProperty`, `hasProperty`, `property`, `?:` and `a ? b : c` are evaluated, a
   condition by Groovy truth (a non-empty string is true, `"false"` included; `==`
   between a string and a boolean is false).
6. **Lock state decides.** Where a project's configuration has locking activated
   (`dependencyLocking { lockAllConfigurations() }` reaching the project, or
   `activateDependencyLocking()` on the configuration), the version is the one the
   project's own lock file holds (`<project>/gradle.lockfile`, the file `lockFile` names,
   or the legacy `gradle/dependency-locks/<configuration>.lockfile`), for the declaring
   configuration's compile classpath (its runtime classpath for `runtimeOnly`), with
   `version_source` `locked`. A lock file is not read where locking is not activated, and
   a lock file of another directory (the root's) never answers for a project. In
   `LENIENT` mode a static declaration above the lock stands; a dependency the lock state
   does not hold while locking is on, a lock file Gradle refuses, and `STRICT` with no
   state for the configuration have no version (the build would fail). Where it cannot be
   decided whether locking is on (a condition, a plugin of the build's own), the lock
   decides only when it agrees with the declaration. The statements take effect in the
   order they run: `lockAllConfigurations()` and `unlockAllConfigurations()` (and
   `configurations.all { resolutionStrategy.(de)activateDependencyLocking() }`) set every
   configuration, a later `(de)activateDependencyLocking()` on one configuration (written
   `configurations.x.resolutionStrategy..`, `configurations.named('x') { .. }`,
   `configurations.getByName('x')..`, `configurations { x { resolutionStrategy { .. } } }`,
   Groovy or Kotlin) sets that one; `ignoredDependencies` (`group:module`, either part ending
   in `*`) takes a module out of the lock state and its validation. A reference to the
   lock DSL in any other shape, or in code that runs later or never (a task's closure,
   `plugins.withId`, a closure stored in a variable), leaves lock state not known for the
   projects it can reach (every project when the reader cannot tell which), also after an
   activation (a later deactivation, mode or ignore list the reader cannot read may undo
   it); a `lockFile`
   whose value the reader cannot work out leaves it not known, and the default file is
   then not read. A module line that is not `group:name:version` refuses only the lock ids
   it lists; a line not of two parts by `=`, a byte-order mark before the first line's
   text, or a byte that is not UTF-8 refuses the file (Gradle reads it as UTF-8, line by
   line). A lock file that is a link inside the clone is followed.
   `gradle/verification-metadata.xml` does not decide versions: Gradle's choice of version
   does not consult it.
7. **Platforms and BOMs** (`platform`, `enforcedPlatform`, Spring's dependency-management
   plugin) are applied per project, with the platforms, BOMs and repositories declared for
   that project in any file of the build, then the settings file's repositories (see
   "Gradle" in "A pom that is not known" below for their rules).

**Writes the reader does not model.** The evaluator reads the sure forms of a write: a
plain `=` that begins a statement onto a name, a dotted name or `ext['..']`, the setters it
knows (`ext.set`, `setProperty`, `setVersion`, `setGroup`, `version '..'`). Every other
write is found by a scan of the file's text, independent of the statement's shape: a
compound operator (`+=`, `-=`, `<<=`, `++` ..), a write in control flow without braces (`if
(c) v = ..`, `else`, `while`, `for`, `switch`, Kotlin `when`), `this.v`, `project?.v`,
`project(':x').v`, a multiple or chained assignment, an assignment inside an expression, a
map's subscript, `put`, `putAll`, `replace`, `replaceAll`, `<<` or `with` (`replace` on a
receiver known to be a string, `version`, `group`, a literal or a `toString()`, makes a new
string and writes nothing), a write through a local alias of a map,
`binding.setVariable`, `def (v, w) = ..`, a computed key (`ext["${..}"]`, which may be
any name), a Kotlin `var x by ..` delegate. A receiver word (`it`, `this`, `extensions`,
`extraProperties` ..) is trusted only in the forms the evaluator reads (`ext`, `extra`,
`project`, `rootProject` and those combined, a closure parameter's `ext`). The names such a
write can reach are not known for the rest of the
build from the moment its file is read (a read before it in the same file included). A
write into `properties` (of the project or of `ext`) sets nothing: the map is a copy.
`"${-> v}"` is read when the string is used, which is not modelled (not known); `\$` in a
string is a dollar; a Kotlin template `"$a.b"` is `a` then `.b`, a Groovy one the property
path `a.b` (a part that is not there fails the build). A project's `version` and `group`
are "unspecified" only while no plugin other than Gradle's own was applied to it (a plugin
may set them); Gradle's own are the 86 ids its distribution declares
(`META-INF/gradle-plugins` of its jars), by id or under `org.gradle.`, and any other id,
one without a dot included, is not Gradle's. An included build (`includeBuild`, also in `pluginManagement`) is the
repository's own code: its precompiled script plugins (at any depth under `src/main/groovy`
or `src/main/kotlin`) run where they are applied, as `buildSrc`'s do, and any other plugin of it is code the reader does not run. A project
directory that is a link inside the clone (or a `projectDir` moved onto one) is the project
of the file the link leads to; a build file that is a link to another project's build file
has that file's rows.

**What is not evaluated, and what it leaves.** A statement the reader cannot evaluate
makes unknown only the names it could set, for the projects it applies to, from that
point: a computed value (a method call, a file read, a date), a condition on what the
repository cannot give (an environment variable, a system property) for the names its
branches set, a setter whose name is computed (`ext.set(expr, ..)`), an applied script
that cannot be read or lies outside the clone, a plugin class of the build's own logic, an
extra-property write in a shape the reader does not know (any name of any project). A row
whose version depends on such a name has no version, with `version_reason`
`value_not_read`. A build file that no build evaluates (no `include` names its directory,
the project was moved with `projectDir`, `buildFileName` names another file, or a
`build.gradle.kts` beside a `build.gradle`) keeps its rows with no version and
`version_reason` `not_a_project`. A directory whose project status the settings file
leaves undecided (an `include` from a directory listing, a computed name, a settings
plugin outside a short list of known ones) gives `value_not_read`. Either kind of file is
read on its own, and a declaration the reader holds there (a loop, a list, a variable or an
expression it cannot read) leaves the whole file unread, as it does a project's build file:
the file is reported as not read and keeps its earlier rows, instead of its rows with no
version (0.29.320). Where a build's settings cannot be evaluated (a malformed
`gradle.properties`, the work bound, a settings file past the read bound), which files the
settings name is not known, so every `.gradle` and `.gradle.kts` file under that build other
than a settings file is reported as not read: a file the settings would name, and also a
script applied with `apply from`, an init script kept in the repository or a test
resource. Such a file keeps the rows it had; one that had none gets none, and only its
report as a manifest not read is new. Settings that evaluate but name files in a way the
reader does not trust leave those files unread; each file a decided
`project(':x').buildFileName` named is reported as a failed manifest and keeps its earlier
rows (since 0.29.322, and since 0.29.323 only these), unless a later statement can name
that project's file (since 0.29.324; see the known differences on build-file names). Init
scripts, `-P`, `ORG_GRADLE_PROJECT_*`, the user's `~/.gradle/gradle.properties` and the
distribution's are taken to be empty: the answer is for the build as the repository
defines it.

**Notations** are read as before: every configuration (the scope follows from its name: a
configuration with `test` in it is `dev`; `classpath`, annotation processors, `kapt` and
`ksp` are `build`; the rest `runtime`); `'group:artifact:version'`, the map and Kotlin
named-argument forms; catalogue accessors (`libs.guava`, `libs.bundles.x`,
`libs.versions.x.get()`), with catalogue aliases checked as Gradle checks them (a catalogue
Gradle refuses refuses the build); constants of `buildSrc` sources
(`object Versions { const val kotlin = "1.9" }`). What is not a dependency declares
nothing: `project(':core')`, `files(...)`, `fileTree(...)`, `gradleApi()`, `constraints { }`.
A dynamic version (`1.+`, `latest.release`) or a range leaves the row with no version and
with what was written in its requirement, unless lock state decides it. Repositories
blocks are recorded in `repo_declared_repositories` as before.

**Bounds.** A build is evaluated within 400 million tokens walked and lookups made, 1.8
million extra-property names across its projects, and project directories no longer than
4096 bytes; past any of them nothing is taken from the build and the file is reported as
not read (derived from the reading process's 180 s and 2048 MiB limits, a quarter of each,
and pinned by hostile inputs under 1 MB).

**Forms read since 0.29.317** (checked against Gradle 9.9.3 on fixtures of each form, and,
for 0.29.317, measured by an oracle run of Gradle 9.9.3 on 16 real builds: no right row
became wrong or withheld, and no file became unread; later releases' changes are measured
release by release, and the rows they withhold are listed among the known differences).

- **Kotlin's positional dependency arguments.** `implementation("g", "n", "1.0")` (the
  Kotlin DSL's `group, name, version, configuration, classifier, ext` and a configuring
  lambda, named arguments among them) is read as `implementation(group = "g", name = "n",
  version = "1.0")`: the same row, version and reason. It is read only where a
  configuration's own name calls it: `implementation`, `api`, `compileOnly`,
  `runtimeOnly`, `annotationProcessor`, `kapt`, `ksp`, a source set's `<set>Implementation`
  and the like, and the string-invoked `"implementation"(..)`. A call of another name (a
  helper the build defines, `logger.lifecycle(..)`) declares nothing. One notation followed
  by a lambda in the parentheses (`implementation(libs.x, { .. })`), or by a trailing
  comma, is that one dependency. A group or name the reader cannot read is read as in the
  string form `"g:n:1.0"`, in the named form too: a catalogue's entry, or a name of no
  value known (a loop's variable, a local given two values, a Groovy local holding `null`), leaves
  the build file unread; any other (an expression, `grp as String`) gives no row, never a
  row with no group. A literal `null` is an argument not given, in every form; in Kotlin a
  `null` group or name gives no row (Gradle refuses the build). A `.kts` file is
  read as Kotlin also where it is read on its own (the name inventory, a file whose project
  is not known). In a Groovy build file the same text is several notations, which Gradle
  refuses, and gives no row.
- **Build files the settings name.** A project's build file whose name the settings give it
  is read as that project's build file: `project(':a').buildFileName = 'a.gradle'`,
  `rootProject.buildFileName = 'main.gradle'`, and the loop Gradle's documentation shows,
  `rootProject.children.each { p -> p.buildFileName = "${p.name}.gradle" }` (Kotlin:
  `forEach { it.buildFileName = "${it.name}.gradle.kts" }`), which names the root's direct
  children included before it (not a grandchild, not a project included after the loop,
  as Gradle runs it). Any other mention of the word `name` in such settings (a rename by
  `name =`, `setName(..)` or a loop assigning names, among others; `rootProject.name = ..`
  alone is read) leaves the whole loop unread, for every child: each child's default
  `build.gradle` is read, as before 0.29.317 (the known difference below on loops and the
  word `name`). A literal name in the loop (`it.buildFileName = 'custom.gradle'`) names
  every child's file. A file the settings name is a manifest like `build.gradle` (it is
  recorded as not read when it is too large). Settings that name build files in a way the
  reader does not evaluate (a scan of the file tree, a helper function, any other loop
  body) leave those files unread, as before 0.29.317. The name inventory
  (`repo_dependencies`) still counts only files named `build.gradle` and
  `build.gradle.kts`.
- **`plugins {}` entries are rows**, as `buildscript { dependencies { classpath .. } }`
  ones are: Gradle puts each plugin's *marker*, `<id>:<id>.gradle.plugin`, on the
  project's build-script classpath. The row is that coordinate, in build scope, at the
  version written (`id 'x' version '1.0'`, `id("x").version("1.0")`, `kotlin("jvm")
  version ".."` for `org.jetbrains.kotlin.jvm`), `apply false` or not; or, with no
  version written, at the version the settings' `pluginManagement { plugins { } }` gives
  (a `val v: String by settings` there is the settings' property `v`); or the
  catalogue's entry for `alias(libs.plugins.x)` (its `version`, `strictly` or `require`;
  a `prefer` alone is no version, as for Gradle). Gradle's own plugins (`java`,
  `` `java-library` ``, `org.gradle.*`) give no row. An entry gives no row when the
  project or an ancestor already asks for that plugin (it is on that classpath; Gradle
  configures every ancestor first, `evaluationDependsOn` included), a version written or
  not; an entry gives none either when it names a precompiled script plugin of `buildSrc`
  or of an included build, a version written or not, and an entry with no version gives
  none when nothing gives it a version (a plugin of an included build). The
  Kotlin DSL's own `` `kotlin-dsl` ``, `` `embedded-kotlin` ``, `` `kotlin-dsl-base` ``
  and `` `kotlin-dsl-precompiled-script-plugins` ``, and `embeddedKotlin("x")`, are rows
  whose version, the one that ships with the Gradle that runs the build, is withheld; so
  is a version the reader cannot read, and one that is not one version (`1.+`, a range).
  A marker is published on the Gradle Plugin Portal, not Maven Central: its libyear is not
  looked up there.

**Known differences from Gradle.**

- `alias(libs.plugins.x)` into a catalogue the reader does not read (a version under a
  condition, as in `plugin('x', 'id').version(cond ? '1' : '2')`) gives no row: the
  plugin's id is not known. The build file's other rows are read. Since 0.29.323 the
  project is taken to apply a plugin of the build's own logic (the alias may be any
  plugin): its descendants' entries with no version have their versions withheld, also
  where Gradle declares no marker for them because the alias's plugin is on the
  project's classpath.
- A `plugins {}` entry with no version, where the settings include a build (`includeBuild`,
  at the top or in `pluginManagement`) whose directory the reader cannot work out or the
  clone does not hold (`'x'`, `file('x')`, `"$rootDir/x"`, `rootDir.resolve("x")` and
  `new File(rootDir, 'x')` of a directory the clone holds are read as `'x'` since 0.29.323;
  since 0.29.324 such a form is read only when the argument ends right after it, so
  `file('x').toPath().resolve('y').toFile()`, `rootDir.resolve("x").resolve("y")` and
  `'x' + '/y'` are not read, while `.canonicalPath`, `.canonicalFile`, `.absolutePath`,
  `.absoluteFile`, `.path` and `.parentFile` after the form are followed, except that,
  since 0.29.325, a `java.io.File` form (`new File(rootDir, ..)`, Kotlin
  `File(rootDir, ..)`, `rootDir.resolve(..)`) followed by a `.parentFile` that strips a `.`
  or `..` segment is not read, because Java keeps those segments and `getParentFile` strips
  only the last one (since 0.29.326 a `.` or `..` elsewhere in the literal, such as a
  leading `./`, is read as Java reads it: `new File(rootDir, './x/y').parentFile` is `x`);
  an absolute path is not read), gives no row when its version is withheld too
  (`pluginManagement`
  holds what the reader does not read, a resolution strategy or refreshVersions' `_`; an
  `alias(libs.plugins.x)` whose catalogue entry has no version; or a
  build-script classpath or `buildSrc` may hold the plugin): that build may define
  the plugin, and Gradle declares no marker for a plugin an included build defines (Flutter
  3.16's app template, whose `flutter_tools/gradle` build lives in the Flutter SDK). Where
  such an `includeBuild` sits under a condition Gradle does not meet (Apache Calcite's
  `property("…")?.let { includeBuild(it) }`), or where Gradle includes the build but the
  version is withheld for one of those reasons, this leaves out a marker Gradle does declare.
  Two Groovy spellings Gradle refuses are read: `rootDir.resolve('x')` is read as `'x'`
  (Groovy's `File` has no `resolve`, and Gradle fails the build), and a single-quoted
  `'$rootDir/x'`, which Groovy does not interpolate, is read as an include whose directory
  the reader cannot work out (Gradle fails the build: the directory `$rootDir/x` does not
  exist). `file('x/y').canonicalPath.parentFile` is read as `'x'`, where Gradle fails the
  build (a `String` has no `parentFile`).
- A `plugins {}` entry with no version, where the settings' `pluginManagement` holds a
  `resolutionStrategy`, a condition, a call, a local that is not `by settings` or a
  `plugins` entry the reader does not read, gives no row unless that block's `plugins`
  list names it (then its version is withheld). This leaves out plugins Gradle does declare
  there, rather than giving rows for plugins the build's own `buildSrc` or included builds
  define, which Gradle never declares. A non-core settings plugin whose jar also holds
  another plugin a project applies without a version is not seen: that entry takes
  `pluginManagement`'s version, though Gradle declares no marker for it. So is a plugin an
  ancestor project requests whose jar also holds another plugin a child applies without a
  version: the child's entry takes `pluginManagement`'s version (which ids a jar holds is not
  read; a root's `alpha version '1.0' apply false` beside a child's `beta`, where Gradle does
  declare `beta`, has the same shape). An entry
  with a version written there is withheld only where the settings mention
  `resolutionStrategy`, `eachPlugin`, `useVersion` or `useModule` anywhere (a
  `settingsEvaluated` hook too), or hold any `apply` (a script applied in any spelling may
  hold one; `apply false` and Kotlin's `.apply { }` withhold too): those override a
  written version, and a version `pluginManagement`'s `plugins` give an entry with none. A
  script run without the word `apply` (`evaluate`, `invokeMethod`) is not seen. Where a
  hook or an applied script holds the strategy or a `pluginManagement { plugins }`, an
  entry with no version that the settings' own block does not list gives no row. A settings plugin applied through the settings'
  `plugins { }` that sets one is not seen: the written version is stored. refreshVersions'
  placeholder (`version '_'`) is withheld wherever it is written (the build file, a
  catalogue entry, `pluginManagement`). So is one where a jar on a build-script classpath of the
  project or above, or on the settings' own build script classpath (anything in the
  settings' `buildscript { }` but its repositories), may be the plugin, and one in a build
  whose `buildSrc` has a `dependencies` or `configurations` block, an applied script, a
  plugin of its own (`gradlePlugin { }`, a plugin descriptor), a plugin applied that is not
  Gradle's, its `sourceSets` or `jar` configured, or a build file or descriptor the reader
  may not read (a link out of the clone) (any of them may put the plugin on every project's
  classpath; a `buildSrc` of `compileOnly` dependencies alone is withheld too). A plugin
  the settings' own `plugins { }` block applies gives no row in any project. Gradle
  declares the settings' version, or no marker at all. A project that applies a plugin the
  reader takes for the build's own logic (an entry it reads as having no version and that
  `pluginManagement` does not list, or a precompiled script plugin of an included build)
  has the versions of its descendants' entries with no version withheld, as that build's
  classpath may hold them; this withholds them too where the plugin is not the build's own
  (a plugin that a published jar an ancestor asks for holds).
- A `plugins {}` entry with a version written, where the settings include a build the
  reader cannot read (since 0.29.322; as above: an `includeBuild` whose directory the
  reader cannot work out, such as a local, an absolute path, a single-quoted
  `'$rootDir/x'` or, since 0.29.324, a form followed by more than the argument's end
  (`rootDir.resolve("x").resolve("y")`), or a directory the clone does not hold), has its version withheld, and the
  project is taken to apply a plugin of the build's own logic (its descendants' entries
  with no version then give no row there): that build may define the plugin, and Gradle
  declares no marker for a plugin an included build defines, nor for a plugin its
  classpath carries. A condition around the include plays no part: an include Gradle
  does not take, because its condition is not met, withholds the same (17 plugin versions
  in one measured real build). Where the plugin is a published one, Gradle declares the
  written version and the descendants' markers, which are withheld or left out here. A
  Kotlin DSL accessor whose argument the reader reads (`` `kotlin-dsl` ``,
  `embeddedKotlin("x")`, `kotlin("x")`) names a plugin of the Gradle distribution or the
  Kotlin project, never an included build's: its version is withheld there all the same,
  but the project is not marked (since 0.29.323). One whose argument the reader does not
  read (`kotlin("j" + "vm")`, `kotlin("$k")`) is an entry whose id it does not read, and
  marks the project as below.
- A `plugins {}` entry continued on the next line (`id("x")`, then `.version("1.0")` or
  `.apply(false)` on the line below; Kotlin and Groovy continue an expression over a line
  end before a `.`) is read with its continuation. Since 0.29.323 so are a safe call
  (`?.version("1.0")`, on the entry's line or the next; Gradle reads it as `.`), a line
  that ends in `.` (`id("x").`, then `version("1.0")`), and, in Kotlin, a line that ends
  in the infix `version` (`id("x") version`, then `"1.0"`). A continuation the reader
  does not read (a call other than `.version(..)` and `.apply(..)`, such as `.also { }`,
  on the entry's line (since 0.29.323) or the next) has the entry's version withheld,
  never the one on its first line, `pluginManagement`'s or the catalogue's, also where no
  version is written there and Gradle declares `pluginManagement`'s; the plugin is still
  taken to be on the project's classpath, so its descendants' entries for it give no row,
  as in Gradle. An entry whose id the reader does not read (`id("com.example." + "x")`)
  gives no row and, since 0.29.323, the project is taken to apply a plugin of the build's
  own logic (its descendants' entries with no version are withheld). Read where Gradle
  refuses the script: an entry ended by a `;` before such a line; `id("x") version "2.0"`
  with `.version("1.0")` on the next line (withheld); in Groovy, `id 'x'` with `.version('1.0')` on the next line, and
  `id 'x' version '1.0'` with `.apply(false)` on the next line (each read with its
  continuation; Gradle refuses a command expression continued so: "argument list must be
  exactly 1 literal String"); and Groovy's `id 'x' version`, then `'1.0'` on the next
  line (withheld). Since 0.29.324 a continuation stops at a line that begins another
  entry (`id`, `alias`, `kotlin`, `embeddedKotlin` or a backtick accessor), and that line
  is read as its own entry.
- A statement of a project's Kotlin `plugins {}` block that is not an entry the reader
  parses, such as a condition (`if (c) id("x") version "1.0"`, braced or not), a call
  with a lambda (`run { id(..) }`, `listOf(..).forEach { id(it) }`,
  `"x".also { id(it) }`) or a local, may request any plugin. Since 0.29.324 it gives no
  row and the project is taken to apply a plugin of the build's own logic, so a
  subproject's versionless entry is withheld instead of taking `pluginManagement`'s
  version. Under a false condition Gradle declares that version; the reader does not
  decide conditions. A Kotlin accessor written alone (`java`, `idea`, a `buildSrc`
  precompiled plugin such as `calcite.fmpp`) changes nothing. Groovy refuses any such
  statement ("only id(String), alias(Provider), or alias(ProviderConvertible) method
  calls allowed"). Since 0.29.325 this holds only for the script's own top-level
  `plugins {}`: a `plugins {}` nested in another block (`gradlePlugin { plugins { … } }`,
  `configure<…> { plugins { … } }`) is an extension's container, not plugin requests, and
  changes nothing. A lambda inside an entry that names `id`, `alias`, `kotlin` or
  `embeddedKotlin` (`id("y") version "1.0".also { id("x") version "1.0" }`) also takes the
  project to apply a plugin of the build's own logic (since 0.29.325); the plugin the lambda
  asks for gets no row. A lambda that asks for no plugin (`.also { }`, `println`) changes
  nothing. Since 0.29.326 the same holds for a request word (`id`, `alias`, `kotlin`,
  `embeddedKotlin`) anywhere in an entry past its head, in parentheses or inside a string
  template's `${..}` (since 0.29.327, outside a lambda or a template only a called request,
  `id(..)`, `kotlin(..)`, `alias(..)`, `embeddedKotlin(..)` or Groovy's `id 'x'`, counts: a
  property named like one, such as `libs.versions.kotlin`, is a value); a local named `id`
  in such a lambda is taken for a request too, so a
  child's version Gradle declares may be withheld. An annotation on the same line as the
  block (`@Suppress("DSL_SCOPE_VIOLATION") plugins {`) no longer hides it (since 0.29.326).
  Since 0.29.327 a `plugins {}` entry whose statement leaves a bracket open is not read;
  since 0.29.328, when its head is readable it keeps its row with the version withheld, and
  since 0.29.329 the project is taken to apply a plugin of the build's own logic whether or
  not the head reads (since 0.29.329 an entry is left open only by a script Gradle refuses,
  or by a lexer misread such as a brace inside a string nested in a template: see the
  lexing note below). A line that begins inside an earlier entry's brackets is part of
  that entry, not an entry of its own (since 0.29.329). A request through a function reference (`map(this::id)`,
  `(this::id)("x")`) counts as a request (since 0.29.328).
- Each Gradle file is lexed in its own language (since 0.29.329): in a Kotlin script
  (`.gradle.kts`) or a `buildSrc` Kotlin source (`.kt`) block comments nest, as Kotlin's do;
  in a Groovy script and in Groovy or Java sources a block comment ends at its first `*/`.
  Before, a nested Kotlin block comment ended early, so a declaration commented out inside
  it could give a row and one after it could be lost.
- In the settings' own `plugins {}`, `this.id(..)` is read as `id(..)`, and an `alias`,
  `kotlin` or `embeddedKotlin` request withholds a subproject's versionless entry (since
  0.29.326). For an included build, the reader walks its directory tree (since 0.29.328
  with its own budget per reading, never charged to the evaluation: past the budget, or at
  a directory it cannot list, it assumes such a plugin may exist; the build is never
  refused for the walk; since 0.29.329 a link to a file is followed and judged by its own
  path, and a link to a directory is not followed: the build is then taken to possibly
  define such a plugin, as it is for a link to a file that is dangling, leads outside the
  clone (or has an absolute target) or passes through more than 8 links): a versionless entry's `pluginManagement` version is withheld when a
  precompiled script plugin sits in a project two or more levels down, when the included
  settings mention `projectDir` or include a build, or when they cannot be read (since
  0.29.327; 0.29.326 withheld for any nested include path, also in a library build with no
  script plugins). Such a script in a directory the settings do not include, or one of
  another id, still withholds the version, where Gradle declares it.
- In Kotlin, a precompiled script plugin of an included build applied by its accessor
  (`` plugins { `my-conv` } ``) is refused by Gradle ("Unresolved reference"; only
  `buildSrc`'s script plugins have accessors). The reader takes the accessor for Gradle's
  own plugin or a script plugin, gives it no row, and reads the build's other rows.
- A plugin an included build defines itself (`gradlePlugin { }` there) is taken from
  that build, and Gradle declares no marker for it: the reader gives a marker row with the
  version written or the settings' version.
- In Kotlin, a positional or named-argument call inside `constraints { }`
  (`implementation("g", "n", "1.0")`, `implementation(group = "g", name = "n", ..)`)
  is the dependency handler's, not the constraint handler's: Gradle declares a dependency.
  The reader gives no row. Nor does the positional form of a configuration the build
  creates itself (`jooqRuntime("g", "n", "1.0")`), a `dependencyNotation =` argument, a
  call through `dependencies.` or `this.`, or a helper function the build defines. A
  notation followed by a configuring action held in a `val` (`implementation("g:n:1.0",
  noTx)`) leaves the build file unread. Two arguments are read as group and name only when
  the second is a written string, the first a written string with no `:`, or the second a
  `name =` argument; otherwise they are a notation and its configuring action
  (`implementation(grp, art)` gives no row). A positional call whose first argument is a
  call (`property("g") as String`) gives no row, and `platform(..)` followed by a
  configuring action gives no row for the platform.
- A settings file that applies a script (`apply from: 'gradle/names.gradle'`) is read
  without it: projects or build-file names the script sets are not seen.
- Where the settings name the children's files in a loop (by `${p.name}`, or one literal
  name for every child), any other mention of the word `name` in the settings (a rename
  of any form, `['name']`, a repository's or an included build's `name`,
  `gradle.ext.name`, `rootProject.setName`, a read of `project.name`), any
  `buildFileName` or `projectDir` outside the loop itself, and any `apply` in them leave
  the loop unread, as before 0.29.317: a rename is not followed, so none is assumed
  absent. The files the loop would name are not read, nor a file named before the loop;
  a child's default `build.gradle` is read, as before 0.29.317, though Gradle reads the
  named one. `rootProject.name = ..` alone is read as the root's name. A rename that never
  writes the word (a name built from strings, reflection,
  `Eval`, a local named `rootProject`) is not seen.
- In an interpolated coordinate, a bare `$name` followed by more text in another string
  (`"com.x:$n" + "x:1.0"`) is read as the longer name (`$nx`), and Kotlin's `"$n.core"` is
  read as Groovy's property path: a wrong value where that name is known, no row where it
  is a loop's variable. The same as before 0.29.317.
- A build-file name the settings give in a form the reader does not read (a value it
  cannot read, `setBuildFileName(..)`, a loop over a file tree, a `findProject(..)`
  result) is not seen: the project's `build.gradle`, where there is one beside the named
  file, is read as its build file, as before 0.29.317. An unread build script of the root
  or of a parent is read as declaring nothing for its subprojects (the same as any build
  file the reader leaves unread above them).
- A map entry by subscript in a dependency's named arguments (`group: lib['group']`)
  is not read: the dependency gives no row.
- In a process with a memory limit, a Gradle file the evaluation opens is refused when
  reading it could pass the memory left (`collection.manifest_read_memory_mb`), and the
  build files depending on it are reported not read. Files other than `*.gradle`
  (`*.gradle.kts`, catalogues, `gradle.properties`) are priced at the costliest
  unmeasured manifest, so at a limit far below the default they are refused sooner than
  their real cost would need.
- Map notation given as one argument (`implementation([group: 'g', name: 'n', version:
  '1.0'])`, a list of such maps, or a map held in a variable: `def m = [..];
  implementation m`) gives no row.
- A dependency given as a quoted entry of a map held in a variable
  (`Map m = rootProject.ext.deps; implementation m.'json'`) gives no row: the form is not
  read (found by an oracle run of Gradle 9.9.3 on Open-MBEE's sync-service, whose build
  files are all of this form).
- A plugin published on a repository is taken to set no project property a declaration
  reads; only the build's own plugins (in `buildSrc`) are treated as unknown code.
- A declaration under a condition the reader cannot decide is stored with its version, as a
  declaration of the file (Gradle may or may not make it).
- Both branches of an undecided condition setting the same value leave the name unknown.
- The dependencies a precompiled script plugin of `buildSrc` declares are not stored as
  rows of the build files that apply it.
- Every `gradle/*.versions.toml` is read as a catalogue; Gradle imports
  `libs.versions.toml` alone unless the settings file names the others.
  `defaultLibrariesExtensionName` is read when it is a literal (assigned, or given to
  its `.set(..)`, `.value(..)` or `.convention(..)`, the last only when no name is set;
  inside `dependencyResolutionManagement { }`, `settings.dependencyResolutionManagement
  { }` or its `versionCatalogs { }`): `libs.versions.toml` is imported under that name,
  and `libs` is not imported then (unless the settings create a `libs` catalogue). A name
  the reader cannot read (a variable, a concatenation, a provider such as
  `providers.gradleProperty(..)`, or a literal set under a condition it does not decide)
  may be `libs` or any other: a build file that names `libs`, or one of the other
  `gradle/*.versions.toml` catalogues, is not read; so is one that names, as a
  dependency, a name of a catalogue's form that no local, project property or other
  catalogue answers and whose entry `libs.versions.toml` has (`coords.kx` beside a file
  that declares `kx`; `coords.w` beside one with no `w` is read as what holds `coords`,
  since Gradle fails where `coords` is the catalogue). A catalogue the settings create
  may then be the default one: it is read as its block says, unless it declares a
  library or a bundle alias the file declares too, a plugin the file declares too whose
  `.versionRef` names no version of its block, a bundle member or a plugin's
  `.versionRef` that only the file has, or is itself a `from(..)`; each of these leaves
  every build file that names it unread. A build file that names through it an entry
  only the file has is not read either. A library of its block whose `.versionRef` names
  a version only the file has is stored without a version (`value_not_read`; Gradle
  takes the file's version if the catalogue is the default one, and refuses it
  otherwise); its other rows are read. A catalogue the settings create under the default
  catalogue's name is the one Gradle adds `libs.versions.toml` to, and it is read as
  Gradle builds the two: a version both declare is the block's, a library, a bundle or a
  plugin both declare is the file's (aliases normalized), and a bundle's members and a
  plugin's `.versionRef` are looked up in the two together. Gradle adds the file's
  libraries and plugins before its versions, and resolves the block's entry it replaces
  then: one with a `.versionRef` that the block's own versions do not declare (a version
  only the file has among them) makes Gradle refuse the catalogue, and every build file
  that names it is not read. One that is itself a `from(..)` (Gradle refuses it) leaves
  every build file that names it unread.
- A catalogue answers for a name only when nothing Gradle looks at first holds it. In a
  Groovy script that is a local variable in scope where the name is read (one declared
  inside an earlier block is not; a typed declaration such as `Map libs = ..` is a local
  as `def`'s is; a loop's variable and a closure's parameter are locals of their block,
  and a closure that runs later, such as `afterEvaluate`, does not see a local declared
  after it), or the project's own extra property or `gradle.properties` entry. The same
  holds for a name read through the project (`project.libs.x`, `it.`, a block's
  parameter), locals aside. A catalogue Gradle imports (`libs.versions.toml`,
  under the name `defaultLibrariesExtensionName` gives it, or one the settings file
  creates) is an extension of each project from that project's evaluation on: an
  ancestor's extra property comes after it, but in a block the root runs on a child
  before the child is evaluated, the child has no catalogue yet and the root's own extra
  property answers first. A closure Gradle runs later is read where it is written, but
  which projects are evaluated is what holds when it runs: in one Gradle runs once every
  project is configured (`gradle.projectsEvaluated`, `gradle.taskGraph.whenReady`,
  `gradle.buildFinished`, a task's `doFirst` and `doLast`, and a block run from one) the
  project's own extra property comes first, then the catalogue; in another
  (`plugins.withId`, `pluginManager.withPlugin`, `plugins.withType`, lazy task
  configuration, `gradle.afterProject`, a closure kept in a variable) the same. Such a
  closure read in the project's own script, or in an `afterEvaluate` (an `afterEvaluate`
  inside such a closure too), runs once the project's evaluation has begun, and no
  ancestor's property answers for the catalogue there. One a block of another project
  runs on a project whose evaluation has not begun (the root's `subprojects { }`) may run
  before it, where an ancestor's property of the name answers: an extra property or a
  `gradle.properties` entry the reader read leaves the build file unread, and so does a
  write the reader does not model that may have set one (a computed name such as
  `ext["${k}"] = v` or `props.each { k, v -> ext[k] = v }`, or a write it does not read
  onto the name itself), said in its own words. A task's configuration closure
  (`tasks.register`, `named`, `withType`, `configureEach`) keeps that rule wherever it is
  read: when, and whether, Gradle runs it is not modelled. The properties such a closure
  sees are the ones the projects held where the reader read it, not when Gradle runs it:
  a child's own extra property that the child's script sets is not seen from the root's
  `gradle.projectsEvaluated` block, and the catalogue answers there instead. In
  `afterEvaluate { p -> .. }` the parameter is the project: `p.dependencies { }` is its
  dependencies block and `p.libs` its catalogue. A closure that names its parameter has
  no `it` of its own: `it` there is an enclosing closure's, and where none gives one
  Gradle fails ("Could not get unknown property 'it'"), so a block written on `it`
  inside such a closure (`afterEvaluate { p -> it.dependencies { } }`) leaves the build
  file unread. In `gradle.projectsLoaded { g -> }` the parameter is the Gradle object,
  not a project. A dependency written as a
  catalogue's entry that the reader cannot resolve leaves the build file unread: through
  a receiver it does not know (a closure's parameter inside a closure of another object,
  as in `p.afterEvaluate { }`, `p.plugins.withId { }` or `gradle.afterProject { p -> }`),
  or whose catalogue's name is held by a value it does not read as a coordinate (a loop's
  element, a closure's parameter, a local or property of that name). An entry no
  catalogue has names nothing (Gradle fails on it).
  An ancestor's extra property hides a `gradle/*.versions.toml` that Gradle would not
  import, so such a file never overrides a real property of the same name. An imported
  catalogue the reader does not read as Gradle does (a settings block in a form it does
  not read; the renamed default catalogue beside a `gradle/*.versions.toml` of the new
  name; the cases of the default catalogue's name above) leaves every build file that
  names it unread. In a Kotlin script the accessor is a static extension property, and
  only a Kotlin local hides it. A catalogue version is read only through `.get()`:
  `${libs.versions.x}` without it is a provider, not a version, and the dependency is
  stored with no version (`value_not_read`). Aliases are matched as Gradle normalizes
  them (`-`, `_` and `.` alike). Gradle accepts two aliases
  that normalize alike, with a warning, and keeps one of them by an order of its own,
  not the file's. Which one it kept is left unknown: two versions that disagree leave
  what names them without a version; two libraries of one coordinate keep their row,
  without a version when they disagree or when either has a `version.ref` (Gradle
  refuses such a catalogue only when the alias it drops has the `version.ref`, and
  builds it otherwise); two libraries of different coordinates, and two bundles that
  name different libraries, give no row. Gradle refuses a `version.ref` to no version
  and a bundle that names no such library; in a `.toml` file what they declare is
  stored without a version (the settings DSL: below, where such a bundle or a plugin's
  reference leaves the catalogue unread). Since 0.29.322 a `.toml` file of a shape Gradle
  refuses is refused (a plain plugin string without exactly one `:`, a library string
  that is not `group:name:version`, a value that is not a string, a bundle that is not a
  list, `[[plugins]]`, an unknown table); other shapes the reader does not read leave the
  catalogue unread, with every build file that names it: a value holding an escape
  (`"a\u0062"`) or a multi-line string, and a quoted or subtable header (`["libraries"]`,
  `[libraries.foo]`), which Gradle reads.
- The settings DSL for catalogues reads `version`, `library`, `bundle`, `plugin` and
  `from` with literal arguments, with or without parentheses: a plugin with `.version(..)`
  or `.versionRef(..)` (plugins are not dependencies; its alias is checked as Gradle
  checks it), a bundle's list as Groovy's `[..]` or Kotlin's `listOf`, `mutableListOf` or
  `arrayListOf`. Every block of one catalogue's name (`tools { }` twice, or
  `create('tools') { }` then `tools { }`) is read into the one catalogue Gradle builds,
  in the order they run: a version declared twice (aliases normalized) keeps the first;
  a library, a bundle or a plugin declared twice keeps the last, and Gradle refuses the
  catalogue when the one it replaces has a `.versionRef` to a version not declared by
  then. These leave that catalogue unread, and every build file that names it is not
  read: a second `create(..)` or `register(..)` of a name the settings made already
  (Gradle refuses it); a `from(..)` beside any other statement of the catalogue, in its
  block or another (Gradle builds both, which the reader does not model); a block that
  declares into the catalogue under a condition the reader does not decide (since
  0.29.322; before, only an entry declared twice where one of the two was under such a
  condition);
  a rich version (`strictly`, `prefer`, a `.version { }` block); an argument
  that is not a literal (a variable, an interpolated string, a list with type arguments
  such as `listOf<String>(..)`); a chained call written without parentheses (`plugin 'kt',
  'id' version '1.0'`); a plugin with neither `.version` nor `.versionRef`, or with
  `.withoutVersion()`, a bundle that names no library of the catalogue, and a plugin's
  `.versionRef` to no version of it (Gradle refuses each; for the default catalogue's
  name the catalogue is the block with `libs.versions.toml` added); any other statement
  (a condition, a loop, a variable). A catalogue made by a form the reader does not read
  (`maybeCreate('x')`, `create('x', { .. })` with the closure as an argument) is not read
  either. An alias Gradle refuses refuses the build, and so does a catalogue file that
  declares a key or a table twice (Gradle's TOML parser refuses it).
- A loop in a dependencies block whose body can declare an external dependency
  (`['a', 'b'].each { implementation "g:$it:1.0" }`, Kotlin's `listOf(..).forEach { }`),
  and a Groovy list held by a local or an extra property
  and given to a configuration (`def deps = ['g:a:1.0']; implementation deps`), leave
  the build file unread. Gradle declares a row for each element; the reader does not
  iterate (0.29.314 read such loops and lists once per element, and 0.29.315 takes that
  out: elements holding a `:`, elements differing only in version, expressions over the
  element, `return` or `break` in the body and lists changed through another name gave
  wrong or dropped rows). The loops recognised are `each`, `forEach`, `eachWithIndex`,
  `forEachIndexed` and `times` followed by their closure. A `for` with a braced body is
  entered once, with its variable unknown: a group or name through the variable (`for (d in
  ['a', 'b']) { implementation "g:$d:1.0" }`) leaves the build file unread, a version
  through it (`implementation "g:a:$d"`) leaves that row with its version withheld, and a
  declaration that does not use it is read.
  **Known gaps** (their rows can be missing, with no reason recorded): other loop forms
  (`collect`, `upto`, `reverseEach`, Kotlin's `repeat`, `map` and `run`, `with`,
  `.each({ .. })` and `.each() { .. }`, a `for` without braces), a statement that
  declares through `println`, `print`, `def`, `val`, `var`, `return` or `assert`
  directly in a `dependencies { }` block or in a braced `for` body (`println(implementation
  'g:a:1.0')`, `def d = implementation 'g:a:1.0'`), a helper function of the build that
  declares, called directly in a `dependencies { }` block or a braced `for` body,
  `configure(project(..)) { implementation .. }`, and a `switch` or `synchronized`
  block directly in a `dependencies { }` block or a `for` body (its block is not
  entered). A loop body, local or extra property
  that gives a configuration the repository's own `project(..)`, `files(..)` or
  `fileTree(..)` is read as declaring nothing, but can still declare: through a
  configuring closure after the call, a function or closure of the build named like the
  configuration, `project` or `files`, or a call inside the arguments; those rows can be
  missing. Also missing: a list read by element,
  spread or interpolated (`deps[0]`, `deps.first()`, `implementation(*deps)`,
  `implementation "$deps"`), a whole coordinate held by a name and interpolated alone
  (`def x = 'g:a:1.0'; implementation "${x}"`), an entry of a local that is not a
  literal map (`new HashMap()`, `mutableMapOf<..>()`, `.toMutableMap()`), a map read by
  a method (`v.get('kx')`, `v.kx.toString()`, Kotlin's `getValue`), and map notation
  whose name or group the reader cannot evaluate (`name: n` with `n` computed; since
  0.29.317 no row is given then, never one with no group). **Known wrong values**: a value
  holding a `:` interpolated into one part of a coordinate (`def g = 'g:q';
  implementation "${g}:2.0"`) is split where the text is, not where Gradle splits the
  result; a write into a local map's entry inside a configuring block (`dependencies {
  v.kx = 'g:q:2.0'; implementation v.kx }`) is not seen, and the entry's earlier value
  is read; and a local map's entry written inside `ext { }` is taken as the project's
  `ext` map's, so `project.v.kx` reads it where Gradle reads the project's own. A local map's entry is the map's own: where the map is visible and its entry
  is not known (a computed key), the file is not read, and the project's value of the
  same name is never taken.
- A dependency held by a value the reader does not read leaves the build file unread: a
  local, or an extra property whose write it read, with no value known (`def lib =
  libs.kx`, `ext.lib = libs.kx`, Kotlin's `val lib = libs.kx`, a local of a closure
  Gradle runs later), a loop's variable or a loop over values it does not iterate, or
  whose body can declare an external dependency, in a dependencies block, a closure's
  parameter, a Groovy list given to a configuration, Kotlin's list given to a
  configuration (Gradle refuses it), an expression over a catalogue's entry
  (`libs.kx.get().toString()`, a call given one), and a string that interpolates a
  catalogue's entry, or a name whose value it does not read, where its group or name
  stands (`"${libs.kx.get()}"`, `"g:$d:1.0"` in a loop it does not iterate). A value
  that can hold no external coordinate is read as declaring none: a local or an extra
  property that is the repository's own project or files (`project(..)`, `files(..)`,
  `fileTree(..)`), and a loop (`each`, `forEach` and the others above) whose body only
  gives a configuration those, or is empty (a control-flow word such as `if` or `when`
  over them, a `return` or an `assert` is not a configuration, and holds the file). Anything else in such a body may declare,
  and leaves the file unread: `apply from:` (the script can declare anything), a
  statement led by `def`, `val`, `var`, `return` or `assert` (`def d = implementation
  "g:a:1.0"` declares), and any `println` or `print` (a template, a command expression
  in parentheses such as `println(implementation 'g:a:1.0')`, a getter or a local
  closure named `println` can declare). An entry of a
  map is read (`coords['w']`, Kotlin's `coords["w"]!!`). Any other value gives no row,
  as before: a name only a write the reader does not model may hold, one nothing holds
  (`projects.core`, a plugin's extension), a call (`project(..)`, `files(..)`, a helper
  function of the build), and a string whose group or name is a value it cannot read
  and that no local or property holds (a group a plugin may set, a name given two
  values).
- Lock state answers for the configurations of the Java plugins
  (`implementation`, `api`, `compileOnly`, `runtimeOnly`, the test ones,
  `annotationProcessor`); a configuration of another plugin (Android variants, Kotlin
  multiplatform) keeps its declared version. The script classpath's
  `buildscript-gradle.lockfile` is not read.
- A Spring BOM's property that the project was given more than one value, or one not read,
  is not known (`value_not_read`): when Spring's plugin reads it is not modelled.
- A name written `$x.y` with no map `x` is read as the property `x.y` (Gradle fails).
- Project names with letters whose case mapping differs between Java's and Go's Unicode
  tables may order differently.
- A `.gradle.dcl` (declarative) script is not read.
- `hasProperty`, `findProperty` and `property` of a name the project's extra properties
  and property files do not hold are not known (the name may be a task, an extension or a
  convention of the project): a condition or a fallback written with them leaves what it
  decides unknown.
- A declaration in a closure Gradle runs later or never (`plugins.withId`,
  `pluginManager.withPlugin`, `tasks.register`, `named`, `withType`, `configureEach`,
  `doFirst`, `doLast`, a closure assigned to a name) has no version; what it sets is not
  known from there.
- A plain assignment in a closure of another object (`java { }`, `dependencies { }`,
  `configurations { }`, a task's closure) to a name the project holds leaves that name
  unknown: Gradle sets the closure's delegate's property when it has one, else the
  project's. A write through an object the reader does not know (a loop's element, a
  receiver that is not the project) leaves that name unknown on every project that holds
  it; a statement that reaches the extra properties another way
  (`extensions.getByName('ext').set(..)`, `getExtensions().getExtraProperties()`,
  `metaClass`) leaves every name of the project unknown.
- A declaration that a block runs on several projects is one row: when the projects give
  it different versions, the row has none.
- `providers.gradleProperty(..)` is not read.
- A name a write the reader does not model can reach is not known for the whole build
  once that write's file is read, even where Gradle would still have the value before it
  (a read earlier in the file, another project); a closure stored in a variable and
  called later is not run (what it sets and declares is not known).
- A project's `version` with no write is not known once a plugin other than Gradle's own
  is applied to it, even a plugin that leaves it alone.
- `replace`/`replaceAll` on a name not known to be a string (an extra property holding a
  version, say) is taken to change it.
- Every file and directory of the build is reached through Go's `os.Root` on the clone's
  root: the kernel resolves links (its own `ELOOP`, `ENOTDIR`, `..` as it defines it) and
  `os.Root` refuses any name or link that leaves the root, without looking at anything
  outside. A directory reached through a link is opened from the clone's root in one call
  (at most 8 links, Go's `rootMaxSymlinks`) and a name in it is one more call, so a path
  follows at most 16 links, under the kernel's 32 (macOS) or 40 (Linux). Refused, so not
  read: a path that goes out of the clone and comes back in, an absolute link (even to a
  file inside the clone), a path through more links than that, a path longer than the
  platform's `PATH_MAX` (1024 on macOS, 4096 on Linux), and anything the kernel refuses.
  Only a name that is not there is absent, and a file where a directory is asked for is
  not there as a directory; any other error (a descriptor limit, a permission, an I/O
  error) leaves the build unread. A file is one project's build file by its path; when
  the path goes through a symbolic link, by the file it leads to (the clone's root says
  which file that is, so a read through up to 16 links has its file). Known difference:
  one build file that two projects reach, one of them through a symbolic link (a link to
  another project's build file, or a link and a hard link: git never checks out hard
  links), is given to the first of them in Gradle's order, where Gradle tells the two
  paths apart.
- The directories lookups land on are kept open while the build is read, so a deep
  directory is not walked again for each name in it. A directory held open holds every
  directory above it in the kernel (a vnode on macOS, a dentry on Linux), so the bound
  counts the directories held, each once (the directories on the way to one are kept
  too: they are held by it anyway, and the walk up from a build file to its build then
  opens each directory once): at most 4,096 per reading (fewer when the
  process may hold fewer than 16,384 descriptors). A directory reached through a link is
  never kept. On macOS the vnodes come from one table for the whole machine
  (`kern.maxvnodes`, 263,168 on the machine measured): the manifest children running at
  once on one host hold at most children x 4,096 of it (40 children: 163,840), and the
  host's other processes need the rest; on Linux there is no such table, and 4,096 dentries
  are a small amount of kernel memory. A reader that kept every directory it opened ran a
  macOS machine out of vnodes (3,000 projects each 120 directories deep), and every
  process on it got `ENFILE`.
- Every step of that resolution (an open of one name) is charged to the build's work
  bound at its measured price, which grows with the directory's depth; past the bound the
  build is not read at all, as for the other bounds. A call that follows a link is priced
  before it is made by walking it as `os.Root` will (each link's target, `..` restarting
  from the root), so a short path whose links re-walk a deep tree is charged for what it
  costs; that walk only prices, it decides nothing about which file a path names. A
  directory walked below (`buildSrc/src`) is opened once and every name below it reached
  from there. The calls made before a build is evaluated (the walk up from a build file to its
  build, finding the build's root, a file's place in the build) are charged to the same
  bound for the whole reading.
- `replaceAll` with two arguments on a name not known to be a string, and `it` inside
  `with` on the project's extra properties, are taken to write.
- A project's build file named with `buildFileName` other than `build.gradle` or
  `build.gradle.kts` is read only where the settings name it in a form the reader
  evaluates (since 0.29.317) and change it nowhere else: any other `buildFileName`,
  `setBuildFileName`, `projectDir` or `setProjectDir` in the settings (a `findProject`, a
  setter, an undecided `if`, a hook, a loop the reader does not read, a later run of the
  same statement it cannot decide), an `apply` or a `return` makes the reader read the
  names as 0.29.316 did: only `project(':x').buildFileName` counts (its
  script runs as the project's, a file other than `build.gradle` or
  `build.gradle.kts` is not read as a manifest, and the default file beside it is not
  read as the project's build file: its rows have no version); a
  name given as the root's or by a loop is the default again. Each file a decided
  `project(':x').buildFileName` named (the one form 0.29.316 followed), other than
  `build.gradle` or `build.gradle.kts`, is reported as a failed manifest, so its earlier rows
  are kept (since 0.29.322; since 0.29.323 only these), unless a later statement can name
  that project's file (since 0.29.324; narrowed in 0.29.325): a later loop, an undecided or
  computed project target, `findProject`, or another write the reader does not apply; then
  it is not reported, and its earlier rows are deleted. A root name names only the root's
  file, a write on another literal `project(':y')` names only y's, and a read of the name
  names none. If untrusted settings assign a project's build-file name a value the reader
  cannot work out, and no literal name is assigned, the project's default build file is
  still evaluated but its rows are reported as `value_not_read` (since 0.29.329; before, they
  were stored with versions, from a file Gradle may not read); since 0.29.326 a mention is taken for a read only when it plainly reads,
  prints or compares the name (`buildFileName -= 'a'`, `invokeMethod('setBuildFileName', ..)`
  and `metaClass.setProperty(..)` may name the file). A file named only by a loop or as the
  root's is not reported, so its earlier rows are deleted: such a name may be stale, or name a
  project Gradle never includes.
  Settings that write a name the reader holds in a form it does not apply (a closure, a
  method, `try`, `settings.with`, a literal-named `set`, `setProperty` or subscript, a typed
  declaration, a call on a list other than a read, the list passed to another call, a list or
  map that reaches another value (`[mods]`, `(mods)`, a cast, a ternary, `def m = mods`,
  `mods.&remove`, a closure's value, `each`'s value taken), a write through the script's
  `binding`, an assignment inside `${..}`; since 0.29.324 also a keyed write (`set`,
  `setProperty`, `put`, `setVariable`) or a subscript of the settings' `ext`, `extra` or
  `binding` whose key is not a plain string literal, a call on the `binding` other than a
  read, `evaluate(..)`, the settings object or its `ext` passed to a call or given to
  `with`, a write or a setter in an iteration closure over a held list or map
  (`cfg.each { it.value = .. }`), a write through a chained call's result, and an
  interpolated string nested in another's `${..}`; since 0.29.325 also a keyed write or
  `invokeMethod` inside `${..}` or on a call's result, the settings getters
  (`getSettings()`, `getExtensions()`, `getExtraProperties()`, `getBinding()`,
  `getVariables()`), a `for (.. in ..)` over a held list or map, an iteration call given a
  closure by name, and a subscript or scope call on a read closure's parameter) fall back
  the same way, including an `ext` write
  inside a block with its own `ext` (`dependencyResolutionManagement`, `buildCache`) and a
  `sort()` or `unique()` of a list. A call on a string, a string passed to a call, a named
  argument's key and a Kotlin `by settings` or `by extra` declaration change nothing, nor
  (since 0.29.324) a read call with literal arguments or a literal index inside `${..}`,
  `in` outside a `for` header (`'a' in mods`), or a read continued on the next line
  (`mods`, then `.size()`). Since 0.29.326, in settings that may change a value the reader
  holds, any write, setter, `++`/`--` or name passed to a call inside a closure of a read
  call (`each`, `collect`, `toSorted`, …) over that value, at any depth, and a read call
  given a name, fall back the same way (0.29.325 counted a dotted write in such a closure
  only through the closure's parameters, which missed a parameter passed under another
  name). Since 0.29.327 a name counts as given to a read call anywhere in its arguments:
  through `?.` or a line break in the chain, in parentheses or a ternary, or as a command
  expression's argument; in such a call's closure the same holds for any call other than
  the settings' own. A `buildFileName` assignment written over a line break is taken for a
  write. Since 0.29.328 the same holds for a read call's closure or arguments continued on
  the next line (a closure after a line break, after `()` and a line break, or after a
  backslash; arguments after a line that ends in `\`, `?`, `:`, `,` or another operator),
  and, inside such a closure, for a command expression anywhere on its line (after a
  braceless `if (..)`, `else`, `for (..)`, `while (..)` or `case ..:`). A settings list value
  holds at most the settings file's own bytes plus 2,704 (the longest value an interpolation
  gives), so a short list of a `$rootDir` path or `gradle.properties` values does not depend
  on the clone's path; a longer one (a list repeated by name) is not known.
  A `hasProperty` in the settings is known only for a `gradle.properties` name: of a local,
  or of a property set only under an undecided condition, it is undecided (since 0.29.322;
  before, it was taken as present). `new File(rootProject.projectDir, ..)` is taken from the
  build's root, not a moved root project's directory.
- A `.gradle` file under an included build's `src/main/groovy` (or a `.gradle.kts` under
  `src/main/kotlin`) is taken for a precompiled script plugin of that build whether or not
  the build applies `groovy-gradle-plugin` or `kotlin-dsl`: a `plugins {}` entry with that
  id then gives no row, where Gradle declares the published plugin. An included build's own
  `buildSrc` is not taken for that build's plugins.
- A `rootProject.name` the settings assign a value the reader does not read, or assign
  under a condition it cannot decide, leaves the root's name as its directory's: a build
  file that reads `rootProject.name` takes that name.
- A build-file or project name set through a member name the settings build at run time
  (`project(':a')."buildFile${'Name'}" = ..`, a computed subscript key, `invokeMethod`) is
  not seen: the settings are read as if it were not there.
- A project included under a renamed project's new path (`include 'b:c'` after
  `project(':a').name = 'b'`) is placed in the new path's default directory (`b/c`), not
  under the renamed project's (`a/c`) as Gradle places it; its build file there, by its
  default name or one the settings give, is read as that project's.
- A hasProperty of a known-absent name in the settings file is not known either, except
  for the build's `gradle.properties`.

## Maven: read as a tree (0.29.178)

A Maven dependency is often declared with no `<version>`: Maven takes it from
`dependencyManagement`. Aveloxis resolves that the way Maven does, from the poms in the
repository:

1. an entry in the same pom's `dependencyManagement`;
2. an entry in a parent pom's, up the chain (the nearest pom wins);
3. an entry in a BOM that any pom of the chain imports (`<scope>import</scope>`).

Properties (`${...}`) are resolved across the chain in the context of the pom being read,
so a property the child overrides changes what a parent's entry means for that child.

A parent is the pom at the child's `<relativePath>` (default `../pom.xml`; a directory
means its `pom.xml`), and only when its coordinates are the ones the child names. An empty
`<relativePath/>` means the parent is not in the repository. A BOM has coordinates and no
place: it is taken from the repository only when exactly one pom of the importing pom's
own build, or of the build of the pom being read, has those coordinates (0.29.216,
0.29.217; a build is the poms joined by `<modules>`, see "A pom that is not known" below). A fixture or template pom elsewhere in the
repository that carries the same coordinates is not a candidate. Nothing is read above the
clone and no symlink is followed.

A version found this way is stored with `version_source` `managed`.

**A parent or BOM that is not in the repository (0.29.182)** is fetched from the Maven
repositories in `collection.maven_repositories`, in order: a parent with an empty
`<relativePath/>`, one that is not at its place, every parent of a fetched pom, and a BOM
import no pom of the importing pom's build has the coordinates of. Not fetched: a snapshot, a version
range, an unresolved `${...}` reference, and a BOM whose coordinates two poms of that
build share.

Each answer is stored (`maven_pom_results`) and used before any request: a pom is fetched
once, ever; a repository's "I have none" is asked again after a day. When asking again
fails, the stored answer stands, so a repository's bad hour does not change a dependency's
version (and with it the dependency's findings). A dependency that still has no version
because a pom could not be obtained says why in `version_reason`; one that is simply
managed nowhere has no version and no reason. A dependency declared inside a `<plugin>` has build scope. One that writes no version has none: `dependencyManagement` applies to a project's dependencies and never to a plugin's (Maven refuses such a pom).

**A managed scope (0.30.4).** A dependency's scope is stored as `test` for Maven's `test`,
`build` for `provided` and for `compile-only` (which Maven 3.10 accepts beside the classic
scopes), and `runtime` for every other scope: `compile`, `runtime`, `system`, and any text
Maven does not accept as a scope (it warns and builds on). `compile-only` is stored as
`provided` is because Maven 3.10.3 treats the two alike where it was watched: both are on
the classpath it compiles the main and the test sources with, and neither is in the runtime
classpath it gives the jar plugin for a manifest's `Class-Path`. A run of the built program
was not observed. A pom that cannot be read as a tree is read by its text alone. That reader maps the scope as it is written, by the same table: it does not put a property's value in the place of a `<scope>` written with one (such a scope is stored as `runtime`), and it gives a dependency that writes no scope none from `dependencyManagement`. A dependency that writes no
`<scope>` takes the scope of the `dependencyManagement` entry that manages it, as Maven's
effective model does. That is the one entry that would give it a version (the same group,
artifact, type and classifier), in the pom itself, a parent, a profile that is on, or a BOM
of the repository that one of them imports. The dependency takes that scope whether or not
it writes its own version, and whether or not the entry gives a version: an entry with no
`<version>`, or with one that nothing sets, still gives its scope to a dependency that
writes its own version. A dependency that writes a `<scope>`, an empty one included,
keeps it, and a dependency no entry manages has compile scope (`runtime`). Until 0.30.4
such a dependency was stored at `runtime` scope whatever its entry said, so a test library
that a parent manages at `<scope>test</scope>` counted as a runtime dependency.

The managed scope is applied only where the reader reads the entry and can decide its
scope, and only to a dependency of a pom that no pom can inherit from: one whose `<packaging>` is not `pom`. The dependency
keeps the scope it had before (`runtime`) when:

- the dependency is declared in a pom whose `<packaging>` is `pom`, or is written with a
  property: only a pom packaged `pom` can be a parent (see "An inherited dependency" below);
- the entry is in a parent or a BOM fetched from a package repository: the stored copy of
  a fetched pom does not keep the scope of an entry, so the scope it gives is not known;
- the dependency writes its own version, and its entry is not found in files of the
  repository alone. Reading a scope asks no package repository. For such a dependency a BOM
  that the pom or one of its parents imports is looked into only when it is a pom of the
  repository in the same build (the poms that `<modules>` entries join), with each of its
  own parents at the place its child names (`<relativePath>`, by default `../pom.xml`; a
  parent file that cannot be read ends that chain). At the first imported BOM that is not,
  the search is over, and nothing behind it gives a scope. A dependency that writes no
  version is not held to this: it asks for its entry as it did before 0.30.4, parents and
  BOMs from package repositories included, and takes the scope with the version where the
  entry that answers is in a file of the repository;
- a parent or BOM that comes before the entry could not be obtained, so that which entry
  manages the dependency is not known;
- the entry's scope is written as a property whose value is not known (a profile that the
  building machine activates may set it) or that nothing sets;
- which entry manages the dependency is not decided for another reason: the dependency's
  `<type>` or `<classifier>`, the coordinates or the version of an entry, or a BOM import
  rests on a value that is not known;
- the pom is read by several builds (see "The build's command line" below) and they give
  the entry different scopes;
- the dependency is the pom's own declaration and a profile, on or of a state that is not
  known, declares the same dependency: Maven puts the profile's declaration in its place.
  Both declarations are rows, as every declaration of the document is (only the pom's own
  declaration that writes a version is left out when a profile that is on declares the
  dependency too). So where Maven's build has one dependency, the inventory can have two
  rows of that name: the profile's, with the scope Maven gives it, and the pom's own, at
  the scope it writes.

A dependency that writes its own `<scope>` with a property keeps its version when several
builds give that property different values (`-Ds=test` on one command line, `-Ds=provided`
on another). Its scope is then not decided, and it is stored as `runtime`. Until 0.30.4
such a dependency lost its version (`version_reason` `value_not_read`).

Reading a managed scope asks no package repository for anything, and changes neither
which parents and BOMs an analysis asks for nor when it asks for them. A dependency that
writes no version has always asked for the entry that manages it, and for the parents and
BOMs that question needs; its scope comes with the same answer. A dependency that writes
its version asked for nothing before scopes were read, and asks for nothing now: its scope
is looked for in files of the repository only (the list above says where that search
stops). An analysis that reaches its limit of 1,000 parents and BOMs therefore stops where
it stopped before 0.30.4.

**An inherited dependency (0.30.4).** A module has the dependencies its parents declare.
Aveloxis stores such a dependency once, as a row of the pom that declares it, with the
version that pom gives it. The modules that inherit it get no rows of their own. So the
one row stands for the declaring pom and for every module below it, and Maven does not
always give them all the same scope: each module takes the scope its own effective
`dependencyManagement` gives. With a parent that declares a library and manages it at
`<scope>test</scope>`, Maven gives a module below `compile` scope, and the parent's other
modules `test`, when a pom between them does any of these:

- manages the library again, with no scope or another one;
- sets the property the parent's entry writes its scope with;
- imports a BOM that manages the library, where the parent's entry comes from a BOM too;
- gives itself another `groupId`, where the parent's entry is keyed by `${project.groupId}`.

The reader does not work out what the modules below do. A row of a pom that another pom
can inherit from therefore keeps the scope it writes, as before 0.30.4: `runtime` when it
writes none. What this withholds: where every module really has the library at `test` or
`provided`, the row still says `runtime`, and a finding on it stays in the runtime view.
A pom packaged `pom` that nothing inherits from keeps `runtime` too, as before 0.30.4.
What it avoids: a row stored as `test` on the strength of the parent's entry, for a
library that a module below has at compile scope.

Which poms others can inherit from is told by the pom itself. Maven accepts as a parent
only a pom whose `<packaging>` is written `pom`, and refuses the build of a child of any
other (`Invalid packaging for parent POM ..., must be "pom" but is "jar"`). So a row of a
pom packaged `pom` keeps the scope it writes, whether or not a pom that inherits from it
is found in the repository, and so does a row of a pom whose packaging is written with a
property, which is not decided here. A pom with any other packaging, or with none (which
is `jar`), has no module below it in a build Maven runs, and its rows take the scope its
entries give. The poms that name a pom as their parent are not looked for: an heir in an
encoding the reader does not decode, one below such a pom, or one in a directory the
reader does not walk (`vendor`) would not be found, and Maven builds all three.

The version has the same limit, and it is older: a module below that manages the library
at another version is built with that version, and no row says so. The entry that gives
it is kept in the inventory (next section), so the version is still listed and scanned.

**A `dependencyManagement` entry is not a dependency (0.29.183).** It says which version a
dependency would get. Until this release each entry, and each BOM import's own
coordinate, was inventoried as a dependency, so an entry nothing uses had vulnerability
findings no module was exposed to. Now, in a tree read whole:

- an entry whose version a dependency took has no row of its own: that dependency is its row;
- an entry whose version was applied to no dependency (unused, or used at a version that
  overrides it), and a BOM import's own coordinate, is recorded as a note
  (`repo_inventory_notes`, kind `managed_unused`); a finding recorded on it closes with the
  reason `never_applied`;
- an entry that a module may take for a dependency it inherits stays a row (0.30.4). That
  is an entry in a pom below the pom that declares the dependency, where the declaration
  writes no version of its own: the modules from the entry's pom down are built with the
  entry's version, and no dependency row has it (see "An inherited dependency" above).
  Until 0.30.4 such an entry was noted as unused, and findings on the version those
  modules are built with closed as `never_applied`;
- an entry that a dependency left with no version may yet take stays a row (0.30.4). In
  some build of the repository Maven gives that dependency the entry's version: a profile
  that the building machine activates declares the same dependency with a version (with
  the profile off, the pom's own declaration takes the entry's), or the builds of the
  repository give the dependency different versions (the entries at those versions stay),
  or which entry manages it is not known (its `<type>` or `<classifier>` is a value of the
  building machine, or an entry keyed by such a value stands before the others; every
  entry of that group and artifact in the tree then stays). Until 0.30.4 such an entry was
  noted as unused, and findings on it closed as `never_applied`.

The inherited case is decided by name: a pom above the entry's pom, in its chain of
parents, declares a dependency with the entry's group and artifact and with no version of
its own (its version was managed, or could not be worked out). Known differences:

- an entry of another `<type>` or `<classifier>` than the inherited declaration, and a
  second entry of the same pom for the same dependency, stay rows too, though Maven
  applies neither;
- a declaration inside a profile counts whether or not the profile is on, as every
  declaration of a profile is a row;
- what a parent fetched from a package repository declares is not read, so an entry for a
  dependency that only such a parent declares is still noted as unused;
- a declaration that writes its own version keeps no entry, and neither does a plugin's
  dependency that writes its version: Maven gives neither the entry's version. A plugin's
  dependency that writes no version (a pom Maven refuses) counts as a declaration with no
  version, so an entry for the same artifact in a pom below the plugin's pom stays a row;
- an entry is still noted where no build of the repository gives it to the dependency: the
  dependency's own nearer entry manages it at a version that cannot be read (none written,
  a property nothing sets, a value of the building machine), the dependency asks for
  another type or classifier, or a profile of the default build declares the dependency
  with a version;
- an entry is matched as a taken version is, by group, artifact and version anywhere in
  the tree, so an entry at the same version in another pom of the tree stays too;
- the versions held for one pom are bounded by twice its dependencies: past that, a
  dependency that further builds give further versions keeps every entry of its name.

A tree is a pom, the poms its `<modules>` name, and every pom whose parent chain reaches
one of them. It is read whole unless one of the reasons below holds for a pom of it. In
any of those cases a module that was not seen may be the user of an entry, so that tree's
entries stay inventoried and `repo_dependency_coverage.maven_trees_not_whole` names the
tree with the reason. Other trees of the repository are unaffected: a broken fixture pom
is its own tree.

The reasons, as stored in `reason`. A tree with more than one reports one of them.

| `reason` | When |
|---|---|
| `a pom could not be read or parsed` | A pom of the tree is there and could not be read, or is not a pom Maven's reader accepts. |
| `a parent pom could not be obtained` | The parents of a pom were not followed to a pom with no parent: one is not in the repository and was not fetched, the file at its place could not be read, or the chain loops or is longer than the 32 poms the reader follows. |
| `a module could not be read` | A `<modules>` entry names a pom that is not there or could not be read. |
| `a profile holds dependencyManagement entries` | A pom of the tree has at least one `dependencyManagement` entry (a BOM import included) inside a profile, whether or not the profile is part of the build. The entries of a profile that is part of the build are applied to the versions and scopes stored; the tree is still treated as not read whole, so its entries stay rows. For a profile that the building machine activates, the reason given is `a profile's activation depends on the machine that builds`. Until 0.30.4 this reason read `dependencyManagement inside a profile is not applied`; a repository's stored reason keeps that text until a later analysis of it writes the column again. |
| `the build's command line (.mvn) could not be read` | The build's `.mvn` files are there and could not be read whole, or hold something this reader does not model (a settings file they name, for example). |
| `a profile's activation depends on the machine that builds` | A profile of a pom's parent chain is activated by the building machine (its JDK, operating system, environment) and would change something, or a BOM import is written with a value such a profile sets. |
| `an imported BOM could not be obtained` | A BOM import's coordinates could not be worked out, or its pom is not in the repository and was not fetched. |
| `a BOM import matches more than one pom of the repository` | Two or more poms of the build have the imported coordinates. |
| `an imported BOM could not be read whole` | The imported pom was obtained, but what is behind it is not known whole: its own parent chain, a profile of it that the building machine activates or, for a BOM that is a file of the repository, one with a `<file>` activator, or a BOM it imports (imports are followed 32 deep). |

## The clone is read by a process of its own (0.29.213)

Manifests and lockfiles are written by whoever owns the repository. A file can be shaped, by accident or on purpose, so that reading it takes minutes of processor time or gigabytes of memory, and counting work inside the readers does not find every such shape. So nothing in the collection worker reads what a repository's files say. Each analysis starts one child process (`aveloxis manifest-read`, the same program) and the child reads the clone.

**What the child does.** Three readings, each ending with its own completion message: the dependency names (with a list of the lockfile paths present, read from the directory, not from the files), the declarations with their versions (the walk the sections above describe, with Maven's and Gradle's trees and Go's test-only imports), and the lockfiles. Lockfiles are last because they are the only reading with no largest honest input. With `collection.own_package_names_compare` on (0.30.5, off by default) the child takes one more step after the three: it reads the package name each manifest declares for itself, for a count that is only logged ([Declared package names compared with the distribution worker](#declared-package-names-compared-with-the-distribution-worker-0305)).

**What the child has.** The clone directory and the options, and nothing else: an empty environment, no configuration file, no database connection, no network. A Maven parent or BOM that is not in the clone is asked of the analysis over the same pipe; the analysis answers from the configured repositories under the rules it always applied, and counts the coordinates asked (at most 1,000 an analysis; one more is a failed lookup).

**What the analysis trusts.** Nothing the child says. Every path must be inside the clone and in its plain form, every kind, ecosystem and reason must be one the roster knows, every count must add up, and a message that is too large, malformed or out of order ends the reading with nothing kept. The lockfile results are checked as they arrive and written to a temporary file (at most sixteen times the lockfiles' own size), so the worker does not hold them in memory.

**The two limits.** The child watches its own processor time and its Go heap against `collection.manifest_read_cpu_seconds` and `collection.manifest_read_memory_mb`, ten times a second, and ends itself past either. Processor time, not clock time: waiting for the analysis to answer a pom does not count. Before any file is read, its size times what reading its format costs (a factor per format; 0.29.216 measured each again on dense files and added a margin of one half to what was measured: from 6 for `Package.resolved` to 52 for `pubspec.lock` among lockfiles, from 15 for `pom.xml` to 100 for `requirements.txt` among manifests; [the configuration page](../getting-started/configuration.md) has the table) is compared with the memory left: a file that cannot fit is not read. It is recorded as one manifest or lockfile that could not be read, the rest of the repository is read, and a lockfile left unread this way keeps its previous rows and raises the caution. A file that passes is read into one buffer of its size. The factors are the highest cost over the shapes that were measured, not a bound over every file a reader accepts. A file of a shape that was not measured can cost more than its factor: a lockfile whose entries are almost all dependency edges with one-letter names (measured in review at two to three and a half times the factor for `Cargo.lock`, `uv.lock`, `pdm.lock`, `poetry.lock`, `Gemfile.lock`, `renv.lock` and `gradle.lockfile`), a `requirements.txt` of one-letter lines (twice its factor), and text that is not a file of its kind at all, which can cost more before the reader rejects it (a `pnpm-lock.yaml` of collections nested nine thousand deep, 97 times its length). Such a file is let by when it is small, and the child is stopped at its memory limit, which ends that repository's reading and no other's. The limit is on the Go heap; the child's resident memory has been measured at up to about one and a half times the setting. The same rule covers a file a reader opens for itself (a Gradle catalogue or applied script, a Maven parent, a Cargo workspace root, a Composer path repository): refused, it makes the build that needs it unread, never silently smaller. The analysis also stops the child by the clock (one minute plus four times the processor limit, not counting its own time answering), and the child ends itself if the analysis is gone.

**What a stopped reading means.** A reading that is stopped stores nothing of what it had read. One reading that is not stopped stores part: a lockfile too large to read is left out alone (the third row).

| Stopped during | Stored inventory | Stored lockfile rows | Recorded |
|---|---|---|---|
| the names or the declarations | stays as it was | the lockfile phase still runs, with nothing read: rows of lockfiles still in the clone stay, and when the names pass had listed the clone's lockfiles before the stop, rows of lockfiles that are gone are removed | `last_attempt_result` is `manifest_read_cpu_limit`, `manifest_read_memory_limit`, `manifest_read_timed_out` or `manifest_read_failed`; and, because the lockfiles went unread too, `lockfiles_unread_reason` is `lockfiles_not_reached` (0.29.215: no reading of them began, so none of the four reasons above is said of them), with the caution as in the row below |
| the lockfiles | replaced; a dependency keeps the locked version its stored lockfile row gives it, if that lockfile is still in the clone | rows of lockfiles still in the clone stay; rows of lockfiles that are gone are removed | `lockfiles_unread_reason` on the coverage record (0.29.214), an ERROR in the log naming the limit, and a caution on the repository's page; `last_attempt_result` is untouched, because the inventory was replaced |
| nothing: the reading finished, and one or more lockfiles were too large for the memory left (0.29.215) | replaced | replaced: every other lockfile's rows are this reading's, and each lockfile left unread keeps the rows of its last reading | `lockfiles_unread_reason` is `lockfiles_too_large` (0.29.216; 0.29.215 recorded `manifest_read_memory_limit`), `lockfiles_read_at` is kept, `lockfiles_failed` names each lockfile left unread with its size and the largest lockfile of its format the memory then left allowed (`too_large`, 0.29.306), an ERROR in the log names the lockfiles and the setting, and the caution is the third sentence below |

A repository whose lockfiles would store more than 4,000,000 rows has a reason of its own (0.29.306): `lockfile_rows_over_limit`. That snapshot is refused whole, so nothing of the reading is stored: the lockfile rows and `lockfiles_failed` are as earlier readings left them, and lockfiles too large for memory that the refused reading may also have skipped are not listed; the log names the row limit, and no setting raises it. Its caution is the dated one of the other reasons, dated as for any of them: by the last reading that completed (or, when none is recorded, by when the stored rows were written); after a `lockfiles_too_large` reading some stored rows are newer than that date. From 0.29.216 to 0.29.305 this case was recorded as `lockfiles_too_large` and took that reason's sentence, about some lockfiles and memory, which was not true of it.

The reading is tried again at the repository's next collection, not sooner. The first lockfile reading that completes sets `lockfiles_read_at` and clears the reason, and the caution goes.

While a caution is up, no surface says the repository has no vulnerabilities: `clean_result` is false, and the counts are unchanged (0.29.216). The caution has three sentences. For `lockfiles_too_large` with lockfile rows stored: "Some lockfiles could not be read (reading them would take more memory than allowed). Their versions and transitive dependencies may be out of date.", with no date, because no one date is true of the stored rows. With no lockfile row stored that reason takes the "could not be read" sentence below, since nothing stored can be out of date (0.29.217). For every other reason there are two, and which one is said is decided from what is stored (0.29.215). With lockfile rows stored for the repository: "Lockfiles last read <date>; the latest read did not finish (...). Versions and transitive dependencies may be out of date.", the date being when those rows were read (rows stored before 0.29.214 carry their own snapshot's date). With none stored: "Lockfiles could not be read (...). Transitive dependencies are not checked." The reason in the parentheses is the latest reading's. The sentences name no lockfile; the API's `coverage.lockfiles_unread.lockfiles` lists, for `lockfiles_too_large`, each lockfile too large with its size and limit (0.29.306), for a client to draw.

**Which program the child is.** On Linux the child is started from the running program's own image (`/proc/self/exe`), which stays what it was when the file on disk is replaced; if the link can be read and cannot be started, the file on disk is started and one WARN says so (a Linux host with no procfs at all cannot start the reader: the program's own path is read from the same place). On other systems it is started from the file on disk. The request carries the asking program's version and, when the child was started from a file on disk, its build (the file's length and time; 0.29.216: not asked on Linux, where the running image itself is started, so a `touch` of the file no longer matters there; elsewhere a `touch` reads as another build until `serve` is restarted); a child that is another version or another build refuses, the reading fails as `manifest_read_failed`, and the log says once, at ERROR, that the manifest reader is another version and `serve` must be restarted. At start, `serve` runs the reader once on an empty directory and logs `manifest reader ok` with the program, version, build and limits, or `manifest reader self-test FAILED` at ERROR with advice; `serve` goes on either way. The self-test has 30 seconds (0.29.216); past that it fails with "the reader did not answer about an empty directory within 30s". `manifest reader ok` is logged at Info.

**What else a worker takes from a repository, and what bounds it (restated in 0.29.216).** A tool's output is as much the repository's as its files are, and so are the rows a worker reads back from the database. The 0.29.215 release note said a worker holds no unbounded repository data. That was wrong, and the claim is withdrawn: review found a Go module expansion held at 3.7 GiB with every bound of that release respected, lockfile rows that were written as a stream and then read back whole to build the SBOM, and scc's rows not counted at all. What is true is listed here. Every place in the collector that takes a file's content, a directory's entries or a subprocess's output is registered in the source with one of two statements, "bounded" with its number or "NOT BOUNDED" with what it grows with, and a new unregistered read fails the build. The numbers are provisional.

| What the worker takes | Bounded? | The bound, or what it grows with |
|---|---|---|
| Go's module graph (`go list`, `go mod graph`) | bounded | For one repository, over all its modules and both commands: 2,000,000 lines, 128 MiB of line text, 8 KiB a line, and 64 MiB of output from one command. About 480 MiB held at the bounds. Past any of them the expansion is incomplete: the stored closure stays as it was and one WARN says so. A build of 280 modules and 607,803 edges, with lines about 100 bytes long, was measured to complete in about 127 MiB (about 155 MiB with lines of 160 bytes). The line bound is three times that build; the bound on text is about twice it, and is the one such a build meets first |
| The walk for `go.mod` files | bounded | 5,000,000 directory entries, 256 levels deep |
| scc's rows (one a file) | bounded | 5,000,000 rows, about 1 GiB. A report of more files fails the scan through its usual failure path and nothing is written |
| A scancode report | bounded | 256 MiB, held about two and a half times over while it is ingested. The number comes from an estimate, not from a real report. Past it the run fails |
| A scorecard report | bounded | 16 MiB. Past it the run fails |
| A repository's lockfile rows (lockfiles, packages, edges, the Go closure, carried rows) | bounded in rows | 4,000,000 for one repository: four times the largest snapshot of the fleets it was sized on (920,550 rows). A snapshot over it is refused whole: the previous rows stand, the reading is recorded `lockfile_rows_over_limit` (0.29.306; `lockfiles_too_large` before) and the caution shows. No setting raises it |
| One lockfile's parsed entries and edges | NOT bounded by a number of its own | Grows with the largest lockfile the reader's memory limit lets it read. Measured before 0.29.216: 556 MiB for a 60 MB `pnpm-lock.yaml`; a limit of 1024 MiB reads a `pnpm-lock.yaml` of at most about 22 MiB, and the 2048 default of 0.29.217 one of about 44.5 MiB, at which nothing was measured |
| The names and declarations of a repository's manifests | NOT bounded by a number of its own | Held whole until the analysis ends. Grows with the count of manifests and declarations. Measured at a limit of 1024 MiB, the default until 0.29.217 (not measured at 2048): 507 MiB of names, 347 MiB of declarations |
| One batch of the git log (500 commits) | NOT bounded in bytes | A commit holds a row for every file it touched. Measured: 963 MiB for one batch |
| Lockfile rows read back: SBOM generation, the vulnerability scan's targets, the rows carried for a lockfile that failed | NOT bounded in bytes | At most 4,000,000 rows for a snapshot written from 0.29.216 on. An SPDX document was measured at 1.6 GiB for 1,000,000 rows, so about 6.4 GiB at the limit. The scan's targets were measured at 396 MiB for 240 MB of lockfiles |
| A forge's answer to one GraphQL request | not this program's to bound | Read whole; its size is the forge's page |

Bounding a worker's memory as a whole (SBOM generation, the scan's targets, code counting, the git log, and what the worker holds of the reader's result) is planned work and is not in this release. Lockfile rows are written to the database one lockfile at a time inside one transaction, from the temporary file. The error output kept from a tool is bounded too: a git clone or fetch, scorecard and scancode's clone keep the first and last 16 KiB; a command whose output is streamed (git log, the Go commands) keeps the first 2 KiB; scancode's own run keeps the first 1 MiB and the last 256 KiB.

**No budgets inside the readers.** 0.29.195 to 0.29.212 counted work, and later memory and remote requests, inside the Maven and Gradle readers and refused a file or a tree past an allowance. Those allowances are gone: they refused an honest build of 3,000 Gradle projects, and one of them could give a dependency the wrong version. What remains inside the readers is what a single file's correctness needs: the largest build file read (8 MiB), the length of a parent chain (32), the size of an interpolated value.

**A pom that is not known.** A managed version is taken from a parent or a BOM only if every pom Maven would consult before it is known not to manage the artifact. A parent or BOM is looked for at its `relativePath` and then by its coordinates, before any package repository is asked. From 0.29.216 the lookup by coordinates is only among the poms of a build: the poms joined by `<modules>` entries, in either direction. Two builds are looked in: the build of the pom that names the coordinates, and (0.29.217) the build of the pom being read. The second matters for a parent that is used through `relativePath` and that no pom lists as a module: by the first rule alone it is a build of its own, and a BOM it imports from the build its child belongs to was not found. This stands for what Maven resolves without a repository, the projects of the build being run; which build Maven is run on is not known here. When the two builds together hold two poms with the coordinates, neither is taken. A pom elsewhere in the repository (a test fixture, an example, an archetype template, a vendored build) is never taken, whatever coordinates it gives itself; 0.29.215 took any one pom of the repository with the coordinates, and a fixture that called itself a published parent had its versions stored. A pom fetched from a repository is part of no build of the clone, so its parent and its imports are asked of the repositories and nothing of the clone is taken for them. A repository whose parent or BOM sits in the clone without being a module of the build now gets the published pom, or `inherited_not_found`.

A pom whose content is not known withholds: its lookup failed; its repository is refused; it was never asked for (a snapshot, a version range, `LATEST` or `RELEASE`, a coordinate that cannot be resolved or that no request can be built from, no repository configured, a repository the build declares that is not asked: `http`, credentials, `mavenLocal`, or `collection.declared_repository_fetch` off); it is in the build and could not be read (poms declared ISO-8859-1, Windows-1252, US-ASCII or XML 1.1 are read; other declared encodings, such as ISO-8859-15, are not, and withhold); two poms of the build carry its coordinates; it lies beyond a chain of 32 parents or 32 nested imports, or in a parent or import cycle. So does a pom that manages the artifact at a version it cannot give. The dependency then has no version and `version_reason` says why. A pom that every repository answered "not found" for does not withhold: that is an answer. A tree in which anything was withheld is reported not whole.

**Profiles since 0.29.286.** The rules below were checked against Maven itself, and four of them were wrong before. (1) A profile is evaluated: one activated by a property is decided on the assumption that no `-D` property is given (`!x` is active, a named value is not); one activated by a file is decided from the clone, in the directory of the pom being built, and never by following a path or a link out of the clone. (2) A default profile is off when another profile of the same pom is active; a child's active profile leaves its parent's default on. (3) A profile activated by the JDK, the operating system or a property of the building machine cannot be decided from a repository: what it would change, and what a default profile beside it sets, has no version and the reason `profile_not_determined`. (4) The `<modules>` of a default profile are joined into the build. A dependency managed by type or classifier takes only an entry of the same type and classifier. The paragraph that follows describes 0.29.216 to 0.29.285.

**The build's command line and the model's fields (the staged reader).** The build that is read is the one started at the root pom of the pom's build, with the `.mvn` directory that applies there. Its `maven.config` is read as Maven reads it (`-D`, `-P`, `-f`; a settings file it names makes the build unread): when a `-D` holds an `=` after the first character, its name is the text before that `=` with the characters at or below U+0020 trimmed from both ends, as Maven trims it (`-Dv =3.0` and `-D v=3.0` set `v`; a no-break space is kept), and its value is the rest as written; otherwise its name is the whole text trimmed and its value `true` (`-D==x` sets `=x`); a name that trims to nothing (`-D=`, `-D =3.0`) is one Maven does not start with, and the build is not read (logged); a one-letter option written with `=` against it takes what follows the `=` (`-D=v=3.0`, `-P=p`); an option whose value line is itself an option (`--define`, then `-Dv=3.0`) has no value, and Maven does not start; a reference in a `-D` value resolved, as Maven does when it starts, against the other `-D` options and then the JVM's properties of `jvm.config` (a reference to neither is left for the pom); `${session.topDirectory}` and `${session.rootDirectory}` in a `-D` value are resolved first, as Maven resolves them, to directories of the building machine: such a `-D` is set, its value is not written into a version (`value_not_read`), and a `<file>` activation by it is withheld; a `-D` whose value refers back to itself, directly or through others (other `-D` options, and the JVM's properties of `jvm.config` that a `-D` refers to, a `-D` of the same name standing over the JVM's), or reaches such a cycle among the JVM's properties, is a cycle Maven does not start with, and the build is not read (`value_not_read`, logged; the log names the first 32 names of the cycle and how many more there are); a cycle among the JVM's properties that no `-D` refers to is none; its `jvm.config` as the `mvn` script hands it to the JVM (line ends to spaces, `${MAVEN_PROJECTBASEDIR}` to the build's directory, words split at white space, each a pattern the shell may expand); an options file that `jvm.config` names with `-XX:VMOptionsFile` is read as the JVM reads it when it is a file of the clone no larger than a build file. A flags file that `jvm.config` names with `-XX:Flags` (the last one it names, which is the one the JVM reads) holds JVM flags and never a property (since 0.29.314; until then it was taken for a source of properties the reader does not know): one of the clone is read as the JVM reads it, and the build is not read (`value_not_read`, logged) when the file is not there, when it holds a word other than `+` or `-` before one of the flags the reader knows every JDK from 8 on takes (`UseSerialGC`, `UseParallelGC`, `UseG1GC`, `HeapDumpOnOutOfMemoryError`, `AlwaysPreTouch`, `UseNUMA`, `TieredCompilation`, `UnlockDiagnosticVMOptions`, `UnlockExperimentalVMOptions`), or when it names a collector and, with the command line's collector flags after it, not exactly one collector is on (two are refused; none, with one switched off, is refused on a machine that would choose that one); a flags file outside the clone, behind a link, larger than a build file, a directory, or named with a pattern is not read, and whether Maven starts then depends on what it holds, so the build is not read. A context whose options file or toolchains file is named by a path of the start directory is that directory's alone, not every directory's below the `.mvn`. A build whose `maven.config` names a settings file (`-s`, `--settings`, `-gs`, `--global-settings`, in any of the forms the reader's option parser takes, with any value or none, the first or a later one), or moves where Maven looks for its own (`-Duser.home`, `-Dmaven.conf`, by any spelling of `-D`), is not read: every row that rests on its command line is withheld (`value_not_read`, logged, the log naming the option that did it). A settings file is interpolated whole against the command line, the JVM's properties and the building machine's environment before it is parsed, and what it decides depends on all three; every attempt to model it stored versions Maven does not give, so the reader does not read one. A pom such a build and another build both build is read with each, and what they do not give alike is withheld. The settings of the building machine (`~/.m2/settings.xml`, the installation's `conf/settings.xml`) are not read by this reader, which answers for a build that has none of its own: what they would change is the building machine's. A build Maven does not start with gives no row a version (`value_not_read`, logged): an option `mvn --help` marks UNSUPPORTED (`-llr`), a builder other than `singlethreaded` and `multithreaded`, a `--color` other than `auto`, `always`, `never`, a `-T` of 0 or less, a toolchains file that is not there, an `extensions.xml` Maven's reader refuses (text between its elements, an element it does not know, an extension without a version), a pattern in an option whose value the JVM refuses as written (`--add-opens=*`, `--add-modules=ALL-*`, `-esa*`; `-ea:*`, `-verbose:gc*` and `--enable-native-access=ALL-*` are taken), `-Duser.dir`, an options file that is missing or that the JVM refuses, and a `jvm.config` `-D` (in its own words, in an options file of the clone, or with a pattern) of `java.home`, `java.system.class.loader`, `java.nio.file.spi.DefaultFileSystemProvider` or `jdk.module.main`, with any value, an empty one included (the JVM or Maven does not start; since 0.29.313). A `jvm.config` `-D` with which whether the JVM starts depends on the JDK the build runs on withholds every row that rests on the build's command line (`value_not_read`, logged; since 0.29.313): `java.security.manager` with any value or none (Maven 3.10.0 runs on JDK 8 and later; JDK 8 and 11 load any value but an empty one or `default` as a class, `allow` and `disallow` included, and JDK 24 and later refuse every value but `disallow`), and `java.ext.dirs` or `java.endorsed.dirs` with a value that is not empty (JDK 9 and later refuse it wherever it stands; one written empty, with no value, or as two double quotes, `""`, which the JVM takes for empty, is taken; two single quotes are refused). The two double quotes are the property's value then, which Maven refuses in a version: such a property is set, and a version that rests on it is withheld (since 0.29.314). A `-Dmaven.conf` or `-Duser.home` of `jvm.config` moves where Maven looks for its configuration and its own settings files (Maven may start with another `conf` directory, and reads the settings under it or under the other home): what such a build decides is withheld. What only the JVM's properties decide is withheld when the options file is outside the clone, a link or larger than a build file, or a `-D` name holds a pattern, and then a `-D` of `maven.config` whose value refers, at once or through what `jvm.config` sets, to a name that such a file or pattern may set withholds the build (`value_not_read`, logged with the `-D` and the name; since 0.29.313): what is not read may set that name to a value that refers back, a cycle Maven does not start with. A name is not one of those (since 0.29.314) when a `-D` of `maven.config` sets it, when it is `${session.topDirectory}`, `${session.rootDirectory}` or a name the machine sets after `jvm.config` (below), when `jvm.config` sets it after every file and pattern that may set it (the JVM takes the last `-D` of a name, and takes an options file's options and a pattern's expansion at its word's place; the value written there is followed for a cycle, as written), or when no pattern's literal start begins it (`-Dz*` makes only names that begin with `z`; an options file that is not read may make any name); a later word that the JVM refuses on every machine (`-version`, a word that is no option, `-Duser.dir`, a value option followed by a word that starts with a dash, `--add-modules=-x` and the like, `-cp=x`, `--source`) still withholds the build. A backslash in `jvm.config` makes the build's command line the machine's: the `mvn` script writes the file with the shell's `echo`, which reads a backslash as an escape in some shells and not in others, each its own way, so everything that rests on the command line is withheld (`value_not_read`) and logged; the words before it are read for a refusal; a pattern in a word that cannot become a `-D` (`-Xlog:gc*:file=gc.log`) changes nothing; a `-D` whose value is the build's directory, or holds a pattern after its first character, is set on every machine (one whose pattern is its first character may be set to nothing), and in each case the references written around the directory or the pattern are still followed for a cycle, as Maven follows them (the shell leaves a pattern that no file matches as written). A property that the `mvn` script sets after `jvm.config`'s options (`maven.home`, `classworlds.conf`, `library.jline.path`, `org.jline.terminal.exec.redirectPipeCreationMode`, `maven.multiModuleProjectDirectory`), or that the JVM sets after its command line on every machine (`java.version`, `java.class.path`, `sun.java.command`), is the building machine's whatever `jvm.config` writes: such a `-D` sets nothing and is no step of a cycle, and a version that rests on the property is withheld (`value_not_read`). `maven.conf` is set on every machine (Maven's launcher sets it to the installation's `conf` directory): a profile activated by its presence is on, and one activated by its absence off (since 0.29.314; both were not determined before). A property the JDK sets again on some virtual machines but that is not shown to be set again on every one (`java.vm.version`, `java.vm.name`, `java.vm.vendor`, `java.vm.info`, `java.vm.compressedOopsMode`, `java.vm.specification.version`, `java.vm.specification.vendor`, `java.vm.specification.name`, `jdk.debug`, `java.runtime.version`, `java.runtime.name`, `java.version.date`, `java.class.version`, `java.specification.version`, `java.specification.vendor`, `java.specification.name`, `java.vendor`, `java.vendor.version`, `java.vendor.url`, `java.vendor.url.bug`, `native.encoding`, `sun.jnu.encoding`, `sun.management.compiler`, `sun.java.launcher`, `sun.boot.library.path`; another `java.vm.` or `java.vendor` name keeps the value `jvm.config` gives it), or that Maven sets to its own after it has resolved `maven.config`'s `-D` options and before it builds the model (`maven.version`, `maven.build.version`: set on every machine, also when `jvm.config` writes it empty; since 0.29.313), is set by such a `-D` to a value that is not known: it is never the version, and its references are still followed for a cycle. A pom two builds list, each started at its own root with its own `.mvn`, is read with what the two agree on; a property they give different values is withheld, and the pom is read with each of those builds whole, a row being the one every build gives (the builds are read one at a time, and what is held is the merged context's rows, the first build's and the one being read, whatever the number of builds: since 0.29.313, 0.29.312 held every build's rows at once, 14.3 GB for 1,024 tops over a pom of 32,000 dependencies); the modules an aggregator's profiles list are decided in the context of the build that reaches it, and a root that may list the module through a profile whose activation is not known is one of those builds. Builds whose whole contexts are the same are read once; a pom several builds reach is read in their merged context, and two merged contexts are the same only when the builds they merge are. The modules a build reaches are followed over the modules it lists for sure first and then over those a profile of unknown state adds, so the answer does not depend on the order they are listed in; a profile's module that the list already holds is merged into it, as Maven merges it. A top whose modules form a cycle, or whose reactor holds one pom twice (the same file by two paths, the same file listed twice, two poms the build gives the same coordinates), is a build Maven refuses and gives no answer; a second way to a pom through a profile of unknown state is not counted. Coordinates are compared as the build started at the root gives them: a group, artifact or version written as a property is worked out in that build's context (a pom's own `.mvn` is not read from there), and only for a pom that can be the same project as another of the repository at all (no part written out differs). A part that context does not give (a machine value, a profile of unknown state, a property of a pom one of whose parents was not found, even one the command line or the pom itself sets: a known over-withholding) leaves the question open only when another pom the build reaches has the same known parts; then the build's answers are withheld rather than refused or given. The work this costs is bounded at about a million profile decisions in one analysis, past which a part written as a property is not known. A pom no top builds for sure (one listed only by an aggregator in that aggregator's own directory, or only by a build that is refused) is started at in its own directory's context; which of those starts count depends only on what reaches what, never on the names of the directories: a start that another counted start reaches for sure does not count, and starts that reach each other for sure all count (they disagree, and are withheld). Those starts are bounded together at about a million poms visited; past that no pom of the repository has its command line known. A pom still left is read in its own directory's context. A module that a profile switched off in the aggregator's own directory lists is a top of its own: what it gives that the build started above it would give differently is withheld, never given wrong. A pom reached in more than 1,024 contexts, or past about a million pom-and-context pairs in one analysis, has its command line withheld (builds that differ only in the directory `${project.rootDirectory}` falls back to are contexts of their own for both bounds); past that bound every pom a later top reaches has it withheld, whether or not that top would have changed its answer. When the repository's contexts are more than a BOM may be read in within one analysis, each profile is decided by each build and what they decide alike is kept, for every pom alike; the CI-friendly names (`revision`, `sha1`, `changelist`) they give different values are not known in the BOMs they import. An unprefixed reference to a field of the model (`${name}`, `${version}`, `${parent.version}`) is the `-D` property, then the poms' properties, then the JVM's, and the field only after them (`${packaging}` is the field before a property, not before `-D`); `${project.name}` is the field. `organization` (its name and url), `scm`, `issueManagement`, `ciManagement` and the list of licenses are inherited whole: the nearest pom that writes one decides, a field it leaves out is not taken from a parent, and an `scm` without a tag has the tag `HEAD`. A profile's managed entry takes the place of the pom's entry of the same group, artifact, type and classifier whatever their scopes: a profile can make an import an entry of compile scope, and back; and an entry of a nearer pom takes the place of a parent's import of the same key before any import is read. Whether an entry of `dependencyManagement` is a BOM import is decided on its type and scope as interpolated in each model; where either rests on a value that is not known, nothing after it is taken as the answer. A `<file>` activation's `${project.rootDirectory}` is the nearest directory from the pom being built upwards that has a `.mvn` directory, else the nearest directory with a `.mvn` from the directory the build is started in upwards, else that directory itself; builds that differ only in that directory are different builds, so a pom two such builds list has such an activation decided by each build, and what they decide differently is withheld. A dependency's coordinates are its own elements, whatever order they and its `<exclusions>` are written in. An import that a profile whose activation is not known adds, removes, changes or shadows is asked each way (with every alternative a profile of unknown state may put there), once per question anywhere in the tree of imports, with a bound on how many and how long, and the version every way gives, past the same reasons, is the version. A value is trimmed as Maven trims it: the characters at or below U+0020, and no other space (a version ending in a no-break space keeps it). A dependency whose managing entry writes a version nothing gives is withheld with `value_not_read`.

**When the Maven reader withholds a version (0.29.293).** A withheld version is stored as no version, with its reason; the reader never guesses. The conditions, all described above, in one place:

| Condition | What is withheld | Why |
|---|---|---|
| The build's `.mvn/maven.config` names a settings file (`-s`, `--settings`, `-gs`, `--global-settings`, in any form, with any value), or moves where Maven looks for its own (`-Duser.home`, `-Dmaven.conf`; in `jvm.config` too) | Every row that rests on that build's command line (`value_not_read`; the log names the option) | Maven interpolates a settings file against the command line, the JVM's properties and the building machine's environment before it parses it; every attempt to model that stored versions Maven does not give |
| A command line Maven does not start with: an UNSUPPORTED option, an unknown builder or `--color` value, a `-T` of 0 or less, a missing toolchains file, an `extensions.xml` Maven refuses, a JVM option the JVM refuses, `-Duser.dir`, a `-D` whose name is empty, an option whose value line is itself an option | Every row of that build (`value_not_read`) | Maven gives no answer for it |
| A backslash in `jvm.config` | Every row that rests on the command line (`value_not_read`) | The `mvn` script writes the file with the shell's `echo`, which differs from shell to shell |
| A value only the building machine gives: a JVM property from an options file outside the clone, behind a link or too large, or under a `-D` name holding a pattern; a JDK, operating-system or environment value | The values it decides | It depends on the machine that builds |
| A pom that two root builds reach, where the builds give a value differently | The values they disagree on | The answer depends on which build is started |
| A reactor Maven refuses (a cycle, one pom twice, two poms with the same coordinates) | No answer from that build; its poms are read from their own directories | Maven refuses that build |
| A pom with a parent that was not found | The parts of its coordinates written as properties, even one the command line or the pom sets (a known over-withholding) | A missing parent might set them |
| A pom read in more than 1,024 contexts, or past about a million pom-and-context pairs, profile decisions or poms visited in one analysis | The command line of the poms past the bound | The bounds keep a hostile repository inside the reader's limits |
| A pom whose content is not known (its lookup failed; its repository is refused; it was never asked for, such as a snapshot or a version range) | What that pom decides | Its content is not known |
| A managing entry that writes a version nothing gives | That dependency's version (`value_not_read`) | Nothing gives the value |
| A dependency whose `<version>` holds an element, as in `<version><b>1.0</b></version>`, or whose version text holds a `<` or a `>` (written with a CDATA section or with `&lt;`) | That dependency's version (`value_not_read`). The row keeps its name and takes no managed version | Maven refuses such a pom, and markup is not a version |

**Which elements of a pom are dependencies (0.30.4).** A `<dependency>` written inside a CDATA section, a processing instruction or a quoted attribute value is text, not a dependency; until 0.30.4 one inside a section was stored. A `<plugin>` or `<dependencyManagement>` written inside a section opens nothing. A plugin ends at its own end tag: a dependency after a configuration that holds an element named `plugin` is the plugin's, at build scope, whether that element writes an attribute or not; until 0.30.4 it was stored as a dependency of the project. An end tag may have white space after its name. A comment written inside a CDATA section or a processing instruction is that piece's text, as Maven reads it. A group or an artifact written as a section that holds a comment is read with the comment's text: it is no package name, and the dependency gets no row (`name_rejected`). Until 0.30.4 a comment written whole inside one section was taken out and the value read without it, and a comment's opener inside a processing instruction hid the elements behind the instruction, up to the end of the next comment. A file the tree reader does not decode is read by its text alone: one that is not well-formed XML, or one in an encoding the reader does not decode, such as GBK with a character outside ASCII. Since 0.30.4 the same rules hold there: what stands inside a CDATA section or a processing instruction is no dependency, plugin, `dependencyManagement`, profile, property, parent or coordinate of the project; a plugin, a profile, a `<build>`, a `<reporting>` and a `<properties>` element end at their own end tags; and a tag may have white space after its name. Until 0.30.4 that reader looked for each of these by its text. It reads on behind markup that does not end: a section, an instruction or a tag that is never closed is text there. Where an element of a name is never closed in such a file, each element of that name ends at the first end tag of the name, as before. Known differences from Maven remain here. A document type declaration (`<!DOCTYPE ...>`) is read as a tag, which ends at its first `>` outside quotes; Maven reads nothing of a declaration. So a `<dependency>` written in the quoted value of an entity there is no dependency in a file the tree reader decodes (until 0.30.4 it was stored as one). What stands behind that first `>` is read as the pom's own text, although it is still inside the declaration: a `<dependency>` there (in a processing instruction whose own text holds a `>` before it, say) can be read as a dependency, with its version, where Maven reads none, and an opening tag there opens its element for the pom behind the declaration too. An entity whose quoted value is a comment's opener (`<!--`) is taken for a comment that never ends, and nothing behind it is read. Texts of these last kinds are written to be misread, and no real pom with one is known; 0.30.3 misread such texts too, in these ways and in others. A `<dependency>` tag that writes an attribute with no colon in its name gives no row and no name; Maven refuses the pom (`Unknown attribute`). An attribute whose name has a colon (`xml:space`, an `xsi:` attribute, a namespace declaration such as `xmlns:q`) is passed over, as Maven passes over it, and the tag is read as a plain one; until 0.30.4 such a dependency had no row. The attributes must be set off by white space: a tag that writes two with none between them (`xml:space="preserve"xmlns:q="u"`), which Maven accepts, opens nothing here. A tag that writes one such attribute twice, which Maven refuses, is read as a plain one. In a file read by its text: a property or a coordinate of the project written as a CDATA section is left as written, where Maven reads the section's text, so a name or a version that refers to it is not resolved; a `<dependency>` inside the quoted value of an entity declaration in the document type is read as one, where Maven reads none; a `<properties>` element in a plugin's configuration outside every profile is read as the pom's, where Maven reads it as the plugin's; and of a property written twice the first is taken, where Maven takes the last. A `<plugin>` tag that writes an attribute with no colon in its name opens no plugin (Maven refuses the pom); inside a plugin it counts for where the plugin ends. One whose attributes all have a colon in their names opens a plugin. In a file read by its text, an element named `plugin` that writes an attribute, inside a plugin's configuration, still ends the plugin at its own end tag, and a dependency of the plugin written after it is stored as the project's, at `runtime` scope.

**The names a `pom.xml` declares (0.30.4).** The name inventory (the names and counts of `repo_dependencies`) takes one name for each `<dependency>` element: the text of that dependency's own `<artifactId>`. The names are decided as the rows are. For a file the tree reader decodes they are taken by the walk that finds its rows, which stops at markup that does not end; for a file it does not decode, by the walk of the reader of a pom's text, which reads on behind such markup. So every name of a pom that has rows is the `artifactId` of a `<dependency>` element the row reader read too. A name can stand where no row does: a dependency whose group or artifact cannot be made out is no row, a name written with a property is stored as written, and a pom longer than the tree reader's bound on a build file (8 MiB) has no rows at all (the file is reported as not read) while its names are still taken. The bound is on the file's bytes for the rows and on its text for the names: a UTF-16 pom inside the bound whose text is longer than the bound as UTF-8 has its rows from the one walk and its names from the other. What the row reader misreads, the names misread with it: each difference about a document type declaration named above gives a name as well as a row. An `<exclusion>`'s `artifactId` is not a name; until 0.30.4 it was counted as a dependency. A pom written on one line declares its names; until 0.30.4 it declared none. An `artifactId` that is empty or holds an element gives no name. A name written with a property is stored as written. An `artifactId` written as a CDATA section is the section's text, a comment inside it included; until 0.30.4 the comment was taken out.

**.NET project files (0.30.4).** An F# project (`*.fsproj`) and a Visual Basic project (`*.vbproj`) are read as a C# project (`*.csproj`) is: the three are one project format. Until 0.30.4 only `*.csproj` was read, so a package named only in an F# or Visual Basic project file had no dependency row and was not looked up or scanned, unless the repository also had a `packages.lock.json`, a `Directory.Packages.props` or a `packages.config`. The file's extension is matched exactly, in lower case, as `.csproj` always was. A project that names its packages with Paket (`paket.dependencies`, `paket.references`) and not with `<PackageReference>` is still not read.

A project file is read by its `<PackageReference>` elements, wherever they stand and however they are laid out. Each package named in an element's `Include` is a dependency. Its version is what the element writes as `Version` or `VersionOverride`, in an attribute or in a child element (`<Version>1.2.3</Version>`). Until 0.30.4 the file was read one line at a time, and these valid forms lost a dependency or its version: a version in a child element, attributes on the lines after `<PackageReference`, a second element on one line, values in single quotes, spaces round the `=`, a `VersionOverride`, and several packages in one `Include` (`Include="A;B"` was one dependency named `A;B`). The line reader also took any line that held the word `PackageReference` and an `Include`, so an element of another name, such as `<None Include="UsesPackageReference.pfx" />`, was stored as a dependency. It is none now.

MSBuild was not run to check this reading. Part of it is the rule of XML: where an element starts and ends, quotes of both kinds, white space round `=`, and that a comment, a CDATA section and a processing instruction hold no element. Three rules are taken from the documentation of MSBuild and NuGet and were not run: a child element of an item is its metadata, as an attribute of that name is; `Include` is a list separated by semicolons; `VersionOverride` is the version of a reference under central package management.

What is not read, or is kept as written:

- A property, item or metadata reference (`$(X)`, `@(X)`, `%(X)`) is not expanded. A version that holds one is not a version, and the dependency is stored without one. An `Include` that holds one is kept whole and is not a package name: it gets no row in the version inventory and no registry is asked. The name inventory (`repo_dependencies`) keeps it as written.
- `Update` and `Remove` declare no dependency and are not applied: a version changed by an `Update` is not seen.
- An `Exclude` is not applied. The `Include` of an element that writes one is kept whole, as written. One package written plainly is its dependency, as before; one whose `Include` is padded with white space or ends in a semicolon is kept so and is no package name. A list (`Include="A;B" Exclude="B"`) is not a package name either: it gets no row in the version inventory and no registry is asked. The name inventory (`repo_dependencies`) keeps it as written.
- A project file in an encoding other than UTF-8 and UTF-16 is not decoded. What it writes in ASCII is read: a reference whose label or condition holds a letter outside ASCII is still a dependency, with its name and version. A name that itself holds such a letter is handed on with the bytes the file writes, never repaired: it is left out of the name inventory and counted there, as a name is that the text cleaning would change, and it gets no row in the version inventory. A version that holds one is not a version (what follows a space or a comma in a version is cut off first, as for any version). An attribute whose name holds one makes its element unreadable, and no dependency is stored for it. So does a character reference to a private-use character of the range U+F700 to U+F7FF (such as `&#xF741;`) in a tag that also holds a byte that is not UTF-8; the character written by itself is kept as written.
- An element that is not closed by its own end tag keeps the version its start tag writes (none when the tag writes two that differ). A version in a child element of such an element is not read. A `<PackageReference>` written inside another one ends the outer one there in the same way: the outer keeps its start tag's version, whatever a child element before the inner one writes.
- A `<PackageReference>` tag that is not XML (a value without quotes, a bare `&`, a control character XML forbids) is no element and no dependency; until 0.30.4 the line reader stored most such tags.
- A `Condition` is not evaluated. A package referenced under two conditions is two dependencies.
- Only an element named exactly `PackageReference` is read. `<GlobalPackageReference>` is another element and is not read; until 0.30.4 the line reader stored one written in a project file as a dependency, with its version. Whether NuGet takes that element from a project file was not checked.
- `PackageReference`, `Include`, `Version`, `VersionOverride` and `PrivateAssets` are matched as written. An element or attribute in another case is not read.
- When one element writes its version twice and the values differ, the dependency is stored without a version: two attributes (`Version` and `VersionOverride`) on any element, or an attribute and a child element on an element that is closed by its own end tag. So is one whose child version has a `Condition` or holds more than plain text.
- `PrivateAssets="all"` marks a build-only package when it is an attribute. The child-element form is not read.
- The packages of one `Include` list share at most 2,704 bytes of version text; a list past that is stored without versions.
- The `requirement` of a dependency is its element's start tag as written. For a package of a list it is the package's name.
- `Directory.Packages.props` is still read line by line: a `<PackageVersion>` whose attributes stand on later lines, that is written in single quotes or with white space round the `=`, or that is the second on its line is not read. In `packages.config` a `<package>` written in single quotes or with white space round the `=` is not read. None of the 355 `<PackageVersion>` elements in the real files this was checked against is written in one of those ways.

In a .NET project file, `Directory.Packages.props` and `packages.config`, a package element written inside a CDATA section or a processing instruction is text and no dependency, as one inside a comment already was; until 0.30.4 it was stored as a dependency. A comment's opener inside a section or an instruction opens no comment. A section or an instruction that never ends is text, and what stands behind it is read.

**Known differences of the staged reader (0.29.293).** Each was found against Maven 3.10.0 and is kept as a case for a later version. A build started inside a module that a root builds is not modelled: the reader answers for the build started at the root. A pom whose parent chain has a gap (a parent not found) has every property part of its coordinates treated as not known, even one the command line or the pom itself sets, so it can be withheld where Maven builds it. A build whose `maven.config` names a settings file is withheld (above). A build Maven refuses for a reason in a pom (a version written `${}`, a profile activated by a property with no name) is still answered. In `maven.config`: a value line written with three dashes before an option name (`---D=x`), or with only an opening quote (`"-Dv=3.0`), or following a `--` line, is read as a value where Maven takes it for an option and refuses the build; `-f` followed by `--` is read where Maven refuses; `-f` followed by `-pom.xml` reads `pom.xml` where Maven builds `-pom.xml`; `--color` followed by `-Dv=3.0` is withheld where Maven builds it (its argument is optional). A `<file>` activation through a `-D` that holds a session directory or `maven.multiModuleProjectDirectory` is withheld where Maven decides it on the building machine; `${project.rootDirectory}` followed by a name with no separator, at the top of the repository, names a directory beside the repository and is withheld. A pom that more than 1,024 tops with no `.mvn` list is past the context bound (each top is a context of its own by the directory it starts in) and its command line is withheld, where Maven gives its value. In `jvm.config`: a file of the start directory whose name a pattern of a `-D` matches (`-Db=${a*}` beside a file named `-Db=${a}`) changes what the shell hands the JVM; the reader reads the word as written, so a cycle such a file makes is not found and the version is given where Maven refuses the build; a `-D` of a property the JDK may set again (above) is withheld where the JDK the build runs on would give a value; a `-D` of `maven.config` that refers to `maven.version` or `maven.build.version` while `jvm.config` sets it is withheld where Maven gives `jvm.config`'s value (it resolves the `-D` before it sets its own); `-Djava.security.manager=disallow` (the last of the name) is withheld where a JDK of 12 or later builds; and where `jvm.config`'s JVM properties are not all read, a `-D` of `maven.config` that refers to a name an options file that is not read sets plainly, a name the JDK sets again, or a name a pattern's literal start begins when no file of the start directory matches the pattern (`-Db*`, `-Db=1 -D*`, `-D?b`: the reader compares the literal start alone), is withheld where Maven builds; and a flags file (`-XX:Flags`) outside the clone, a directory named as one, a flag the reader does not know every JDK takes (a flag with a value, a flag of 64-bit JVMs alone, one the JVM is told to ignore with `-XX:+IgnoreUnrecognizedVMOptions`), and one that switches a collector off with none on, withhold the build where Maven, on the machine the cases were run on, builds.

**Profiles (0.29.216).** The build that is read is Maven's default build. A profile with `<activeByDefault>true</activeByDefault>` is applied as Maven applies it: its properties, its managed entries and its imports. A profile that is not active by default is decided as Maven decides it, where the repository's own files say enough:

- the command line: a profile that `.mvn/maven.config` asks for with `-P` is on, and one it asks off (`-P !id`) is off. This holds for the poms of the build; a profile of an imported BOM is not switched by `-P`;
- a `<property>` activator is looked up among the properties the command line sets (`-D` in `.mvn/maven.config`, then `.mvn/jvm.config`) and those every JVM sets, never among a pom's own `<properties>`. With a `<value>` it holds when the property has that value; with none, when the property is set and not empty; `!` negates either. A property every JVM sets to a value of the machine (`java.version`, `os.name`) decides an activator with no `<value>` and leaves one with a `<value>` not determined. An environment value (`env.X`) is not determined;
- a `<file>` activator is decided by looking in the repository, from the directory of the pom being built (a parent's profile is decided again for each pom that inherits it), with `${basedir}`, `${project.rootDirectory}`, the properties of the pom that holds the profile and the command line's put into the path. It is not determined where the path rests on a value of the machine. A profile of an imported BOM that comes from a package repository has no directory, and its `<file>` activator does not hold. For an imported BOM that is a file of the repository, Maven decides the activator in the BOM's own directory; the reader does not decide it, and what such a profile manages is withheld (`profile_not_determined`);
- a `<jdk>` activator is decided only where it gives one answer for every Java that runs Maven (1.8 and later): `[1.8,)` and `[1.5,)` are on, `(,1.8)` and `1.4` are off, `!1.4` is on. One that holds for some of those Javas and not for others (`[11,)`, `17`) is not determined;
- an `<os>` activator is never decided: a family, a name, an architecture and a version are the building machine's. Maven knows eleven family names and matches any other text as a part of the machine's `os.name` (on macOS, `<family>os x</family>` is on), so a family is the machine's whatever it names;
- a profile with several activators is on when all hold. A profile active by default is on when no other profile of the same pom is on, off when one is, and not determined when one may be.

What a profile of a state that is not determined would set, manage or import is neither applied nor ignored: a version that depends on it is withheld (`version_reason` `profile_not_determined`), a scope that depends on it is not applied, and the tree is not read whole (`a profile's activation depends on the machine that builds`), so its managed entries stay rows. The dependencies such a profile declares are rows either way.

0.29.215 withheld every version a profile might manage; those versions are back. `profile_managed` means one thing: a pom's own profile that is active by default declares the dependency with a version, so that pom's own declaration of it with no version is not given the managed version. A module below that declares the dependency itself is not affected (0.29.217; 0.29.215 and 0.29.216 withheld its version too). A `<properties>` element inside a profile's `<build>` or `<reporting>` is a plugin's: it is not the profile's and not the pom's, and is not read (0.29.218; 0.29.217 took it for a property of the pom, so it stood over the pom's own properties written after `<profiles>`). A file that is read by its text finds where a profile, its `<build>` and its `<reporting>` end by each one's own end tag (0.30.4; until then by the first end tag of that name, so the rule held up to that tag only). `<activeByDefault>` is read wherever it stands in the profile and in any case (0.29.217).

Known differences from Maven: a pom listed by two aggregators joins both builds; a fetched pom finds nothing in the clone, where Maven's reactor would serve a module of the running build; a profile whose activation rests on the building machine (most `<jdk>` activators, every `<os>` activator, an environment value) is neither on nor off, and what depends on it is withheld, where Maven on a given machine decides it; the same holds for a `<file>` activator of a profile of an imported BOM that is a file of the repository; a pom of the repository whose file is not named `pom.xml` and that is reached only through a `relativePath` finds no parent or BOM in the repository by coordinates.

**Gradle (0.29.215, corrected in 0.29.216).** Two mechanisms are told apart. *Platforms* (`platform`, `enforcedPlatform`): the highest recommended version wins, by Gradle's version ordering (numeric parts numerically, a number above a word, and `dev` < other words < `rc` < `snapshot` < `final` < `ga` < `release` < `sp`); one enforced version overrides; a platform that could not be obtained leaves a dependency with NO written version not determined. *The Spring dependency-management plugin* (`mavenBom` imports and Spring Boot's own BOM): BOMs apply in order, Boot's first, and the last that manages the artifact answers; explicit `dependency` entries override imports; only a BOM that is not known AFTER the answer withholds. When both mechanisms manage one artifact at different versions, or two versions cannot be ordered, the version is not determined (`platforms_disagree`). A value longer than is read gives `value_not_read`.

What 0.29.216 changed:

- **A written version stands.** It is stored as written. 0.29.215 raised it to a platform's higher version; that is right in Gradle only for a platform on the same configuration, which is not modelled, so the rule was removed.
- **The Spring plugin's property overrides are read.** A BOM entry whose version is written `${x.version}` takes the project's property when the project sets one: `ext['x.version'] = '...'`, `ext { set('x.version', '...') }`, Kotlin's `extra["x.version"] = "..."`, and `bomProperty("x.version", "...")` or `bomProperties(...)` inside the import. A value from `gradle.properties` also counts, because it is in the same variable scope, and so does what a build file above sets (not for a name that is an entry of a map in the build file being read: see below). In the build file being read only an assignment that is sure is taken (0.29.217): made at the top of the file, once, with a literal value. A property that file sets in any other way (inside `subprojects { }` or another block, under a condition, twice with different values, or to something that is not a literal, such as a call or an environment variable) is set by the build to a value that is not known: the dependencies the BOM manages through that property have no version, and `version_reason` is `value_not_read`. That includes a property that is the version of a BOM the Spring BOM imports (such as `jackson-bom.version`): what that BOM manages has no version, with `value_not_read`, and no repository is asked for it (0.29.218; 0.29.217 said `inherited_not_found`). The same reason is given to what a BOM imported after that one would manage, and to a dependency that nothing manages, because which BOM answers for a dependency is not known while one of them is not read. An entry of a map (`ext.slf4j = [version: '...']`) is not a project property and changes nothing, and neither is a dotted write of that entry (`ext.slf4j.version = '...'`, which puts a value into the map; 0.29.219: 0.29.218 took it for the property and stored its value). A name that is a map's entry and that the file also assigns by a quoted key (`ext['slf4j.version'] = '...'`, `set('slf4j.version', '...')`, `extra["slf4j.version"] = "..."`) is judged by those quoted-key assignments alone (0.29.218). A name that is a map's entry and has no quoted-key assignment in the file is not looked for in `gradle.properties` or in a build file above. These narrower rules are for the build file being read only. A property that reaches a project from a build file above it, or from a script one of them applies, is read by the earlier, looser rule (see the known differences). This applies to the Spring plugin only, not to `platform(...)`.
- **A platform or `mavenBom` named by coordinates is read from the repositories only.** A `pom.xml` of the repository is never taken for it: Gradle resolves those coordinates from the build's repositories and reads no pom of the checkout. A repository that keeps its BOM as a `pom.xml` and consumes it from Gradle at a version that is not published (a snapshot, or with no repository to ask) gets no version for those dependencies, with `inherited_not_found`.
- **Scope.** What `subprojects { }` declares (a platform, a `mavenBom`, a `dependencyManagement` entry) is for the subprojects and not for the root project's own dependencies; `allprojects { }` is for both. Management written for one configuration (`dependencyManagement { <configuration> { ... } }`) is for that configuration's rows only.
- **Apply order, one sure case.** A script's assignment stands over the file's own only when the file's assignment is a top-level `ext`/`extra` property written before its first `apply from:`, every `apply from:` is a top-level statement, and the script's assignment is a top-level property too. In every other arrangement the file's own value is read, as before 0.29.215.

Known differences from Gradle (platforms and Spring's plugin): a written version is not raised or replaced by a platform's; `overriddenByDependencies = false` is not read; a project property a Spring BOM uses that the project was given more than one value, or one that is not read, is not known (`value_not_read`), because when the plugin reads it is not modelled; an entry of a map (`ext.log4j2 = [version: '...']`) is no property `log4j2.version`, and a dotted write into a name that is no map leaves that property unknown (Gradle fails). Since 0.29.295 a Spring BOM's property is the project's own as Gradle's evaluation leaves it (its file, the blocks of other files run on it, its `gradle.properties`, its parents'), not a reading of the directories above.

These Maven rules are from the tool's documentation. The Gradle rules for platforms and Spring's plugin are too; Gradle's evaluation order, which feeds them, was checked against Gradle 9.9.1 ("Gradle build files" above).

## Declared package names compared with the distribution worker (0.30.5)

A manifest often names the package it describes: the `name` of a `package.json`, the `groupId:artifactId` of a `pom.xml`, the module path of a `go.mod`. This page calls that the manifest's *declared name*. The [distribution worker](distribution.md) reads declared names over GitHub's API, for the manifests at a repository's root and one directory below it, and stores them in `repo_distribution_manifest`. The analysis has the whole clone. Since 0.30.5 the analysis can read the declared names from the clone and count how its answer differs from the worker's.

**It is a measurement and nothing else.** The setting is `collection.own_package_names_compare`, and its default is `false`. With `true`, each analysis writes one INFO line of counts for its repository. Nothing is stored and nothing reads the result. No stored name, finding, own-package list, coverage record or analysis result changes. A comparison that fails writes a line to the log and changes nothing else. Because nothing is stored, the log is the data.

### What an analysis does with the setting on

1. The child process that reads the clone finishes its three readings as before ([The clone is read by a process of its own](#the-clone-is-read-by-a-process-of-its-own-029213)). Their results are complete before anything else happens.
2. The same child then takes one more step. It walks the clone and reads every `pom.xml` again, to work out which poms form one Maven build; the Maven reader walks the clone once more for its own index of the poms. It uses the clone's files alone for that: no package repository is asked. Then it walks the clone again and reads each file that is named as a manifest and whose type has a name reader (the table in section 3.5 of [the worker's page](distribution.md) lists the names and which of them have one). The name readers are the worker's own. The walks follow the rules of the other readings: `vendor`, `node_modules` and `.git` are not entered, a symbolic link is not followed, and a file too large for the memory left is not read.
3. No declared name leaves the child. A name is sent as the SHA-256 of its text, which is all a test for equality needs. So no name reaches the collection worker or the log.
4. When the analysis has finished its own phases (dependencies, libyear, lockfiles, scc), it reads the repository's row and its `repo_distribution_manifest` rows with one statement, matches the two sides by path, and writes the line.

It runs for every repository that is analysed: on GitHub, on GitLab and on other git hosts, in `serve` and in `aveloxis collect --analysis`. The distribution worker itself reads GitHub only. For a repository on GitLab or another git host the line counts the analysis's side against no worker rows.

With the setting off, the child is asked for nothing more than in 0.30.4 and no such line is written.

### Running the measurement

1. Check that the distribution worker has been running. The comparison reads what the worker stored. The worker is off by default (`collection.distribution_tracking_enabled`). Where it has never run, every line shows `worker_last_run_recorded=false` and `worker_rows=0`, and the measurement compares nothing useful.
2. Set `"own_package_names_compare": true` under `collection` in `aveloxis.json`.
3. Check that `log_level` is `info` (the default) or `debug`. The count line and the start-up line are both INFO. At `warn` or `error` neither is written, and the measurement produces nothing.
4. Restart `serve`. At every start the scheduler logs the value in use once, with `on=false` when the setting is off:

   ```text
   level=INFO msg="own package names compare" on=true what="measure only: with on=true each analysis logs one INFO line of counts (\"own package names: the analysis compared with the distribution worker\"); nothing is stored and no finding changes"
   ```

   In the log every line begins with `time=` and the time. The examples on this page leave that out.

   `aveloxis collect --analysis` does not write that line. It shows `own_package_names_compare=true` on its settings line at start, and only when the setting is on.
5. Let collection run. A repository gets one line each time it is analysed, so one full collection cycle gives a line for every repository that is analysed, except those that got one of the messages under [When there is no line](#when-there-is-no-line) instead.
6. Read the lines from `serve`'s log. Search for the message with `msg="` in front of it, as below. The start-up line of step 4 is not a comparison line, but it quotes the comparison's message inside its `what` field, at every start and with the setting off too. A search for the bare message counts it as well.

   ```bash
   # Count the comparison lines written so far
   grep -c 'msg="own package names: the analysis compared with the distribution worker"' ~/.aveloxis/aveloxis.log
   ```

   ```bash
   # Copy the comparison lines to a file of their own
   grep 'msg="own package names: the analysis compared with the distribution worker"' ~/.aveloxis/aveloxis.log > own-package-names.log
   ```

7. Set the key back to `false` and restart `serve`. Keep the log or the copied lines: nothing else records the measurement.

### The line

One line for each analysed repository for which both sides could be read. This one is for a made-up repository:

```text
level=INFO msg="own package names: the analysis compared with the distribution worker" repo_id=7 platform=GitHub worker_last_run_recorded=true worker_failed_attempts=0 worker_rows=6 worker_named=4 manifests=12 named=9 agree=3 differ=0 worker_only_not_in_clone=1 worker_only_skipped_directory=0 worker_only_too_large_or_unreadable=0 worker_only_no_name_read=0 worker_only_not_compared=0 analysis_only_root_or_first_level=2 analysis_only_worker_row_unnamed=1 analysis_only_deeper=4 analysis_only_no_worker_rows=0 analysis_named_not_compared=0 neither_named=1 worker_unnamed_not_compared=0 first_level_directories=9 first_level_directories_over_worker_limit=false first_level_directory_entries_max=41 first_level_entries_over_worker_limit=false evidence_root=1 evidence_maven_module=0 evidence_maven_module_tree_not_whole=0 evidence_standalone=8 evidence_maven_not_measured=0 module_of_a_build_measured_for="maven, from the clone's files alone (no repository is asked)" maven_trees=maven_trees_not_settled maven_builds_read_whole=0 maven_builds_not_read_whole=0 no_name_reader=2 no_name_read=1 name_not_storable=0 too_large=0 unreadable=0 symlinks_skipped=0 directories_skipped=2 entries_unreadable=0 not_listed=0 paths_not_storable=0 deeper_by_type="npm=4" deeper_example=packages/core/lib/package.json read_cpu_ms=12
```

Every count of manifests is a count of **files**, not of distinct package names. A few fields count other things, as their rows below say: directories and their entries (the `first_level_` fields, `directories_skipped`, `entries_unreadable`) and Maven builds (the two `maven_builds_` fields). No declared name is in the line. The one text taken from the repository is `deeper_example`, which is a path.

**Start from `platform`.** The worker lists manifests only for a repository on github.com, and the line does not say whether the worker lists this repository at all. For a repository on GitLab or another git host the worker's side is empty by design, whatever the other fields say ([What the worker's stored facts show](#what-the-workers-stored-facts-show)).

The words used below:

- A **manifest** is a file whose name the worker's table knows (`package.json`, `pom.xml`, `Cargo.toml`, `go.mod`, a `*.gemspec` and the rest), wherever it lies in the clone. The name is matched without regard to letter case.
- A manifest is **named** when a name was read from it and the name can be stored as written.
- **Root or first level** means at the clone's root or one directory below it. That is the depth the worker lists. **Deeper** means two directories down or more.
- The two sides are matched by path, exactly. Two names agree when they are the same text, letter case included.

**The repository and the worker's side**

| Field | Meaning |
|---|---|
| `repo_id` | The repository. |
| `platform` | `GitHub`, `GitLab`, or `Git` for another git host. `Unknown` for a platform the program has no name for. Read this first. |
| `worker_last_run_recorded` | `true` when the repository's row holds a time in `repos.distribution_last_run`. A stored fact and nothing more: it does not say that the worker listed the repository. See [What the worker's stored facts show](#what-the-workers-stored-facts-show). |
| `worker_failed_attempts` | The stored count of the worker's failed scans in a row (`repos.distribution_failed_attempts`; an empty value reads as 0). |
| `worker_rows` | The repository's rows in `repo_distribution_manifest`: one for each manifest the worker listed at the last scan that ended without an error. They can be older than the two values above. |
| `worker_named` | Those rows that hold a declared name. |

**The analysis's side**

| Field | Meaning |
|---|---|
| `manifests` | The manifests the walk reached, at any depth. |
| `named` | Those that are named. |

**The same path on both sides**

| Field | Meaning |
|---|---|
| `agree` | The worker's row has a name, the analysis read a name from the file at that path, and the two are the same. |
| `differ` | Both have a name and the two are not the same. |

**Only the worker has a name.** Each worker row with a name that is not in `agree` or `differ` is in one of these five, by the reason the analysis has no name for its path.

| Field | Meaning |
|---|---|
| `worker_only_not_in_clone` | The walk looked at every entry it met and found no regular file at that path. The file was removed, renamed or replaced by a symbolic link after the worker's scan. |
| `worker_only_skipped_directory` | The path lies under `vendor`, `node_modules` or `.git`, which the analysis does not enter. |
| `worker_only_too_large_or_unreadable` | The file is in the clone and was not read. |
| `worker_only_no_name_read` | The file is in the clone and the analysis got no name from it that can be stored. |
| `worker_only_not_compared` | Not known. The row's path is deeper than the first level, or the analysis's list of root and first-level manifests is not complete: `not_listed`, `paths_not_storable` or `entries_unreadable` is above 0. |

**Only the analysis has a name**

| Field | Meaning |
|---|---|
| `analysis_only_root_or_first_level` | In a repository the worker holds rows for: named manifests at the root or first level for which the worker has no name. This states a depth. It does not say that the worker could have listed the file. |
| `analysis_only_worker_row_unnamed` | The part of the count above for which the worker does have a row, with no name in it. |
| `analysis_only_deeper` | In a repository the worker holds rows for: named manifests deeper than the first level, where the worker never lists. |
| `analysis_only_no_worker_rows` | In a repository the worker holds no row for: every named manifest, at any depth. The line does not say why the worker holds none. |
| `analysis_named_not_compared` | In a repository the worker holds rows for: named manifests at the root or first level that were left out of the analysis's list (`not_listed`, `paths_not_storable`), so they could not be matched with a row. |
| `neither_named` | Worker rows with no name, for a path the analysis is known to have no name for either: it listed the file without a name, the path lies under a directory no walk enters, or its list is complete and the path is not in it. |
| `worker_unnamed_not_compared` | Worker rows with no name where the analysis's side is not known: the path is deeper than the first level, or the analysis's list of root and first-level manifests is not complete (`not_listed`, `paths_not_storable` or `entries_unreadable` is above 0). |

**The clone's first level, beside the worker's two limits.** On GitHub the worker descends into at most 50 of the root's directories and gets at most 1,000 entries of each. The two `_over_worker_limit` fields hold the clone against those limits for every repository; for one that is not on GitHub no listing applied them, and they mean nothing.

| Field | Meaning |
|---|---|
| `first_level_directories` | The directories directly under the clone's root. `.git` is not counted. `vendor`, `node_modules`, a submodule's directory and a directory that cannot be read are. |
| `first_level_directories_over_worker_limit` | `true` when that is more than 50. |
| `first_level_directory_entries_max` | The most entries one of those directories holds, among the directories the walk enters and can read. An entry that cannot be looked at counts as an entry. |
| `first_level_entries_over_worker_limit` | `true` when that is more than 1,000. |

**The kind of evidence each named manifest is.** Each named manifest is in exactly one of the five `evidence_` counts.

| Field | Meaning |
|---|---|
| `evidence_root` | Named manifests at the clone's root. |
| `evidence_maven_module` | Named `pom.xml` files below the root that belong to a Maven build of two or more poms (as a module or as the parent), where this step read the build whole from the clone's files. |
| `evidence_maven_module_tree_not_whole` | The same, where this step did not read the build whole. A build of two or more poms whose parent or imported BOM is outside the clone is counted here. A single pom with a parent outside the clone is not: it is `evidence_standalone`, or `evidence_root` at the root. |
| `evidence_standalone` | Every other named manifest: a file that merely lies in the clone, as far as this step can tell. That includes a `pom.xml` the step could not join to any build, such as one whose parent is in the clone and cannot be read. |
| `evidence_maven_not_measured` | Named `pom.xml` files below the root when the step does not know the clone's Maven builds (`maven_trees` is not `measured`). |
| `module_of_a_build_measured_for` | Always `maven, from the clone's files alone (no repository is asked)`. A reminder that the counts above are measured for Maven only. |
| `maven_trees` | `measured`: the builds were worked out. `maven_trees_not_settled`: the clone holds no `pom.xml`, or none that was read declares a dependency (an entry under `dependencyManagement` counts as one), so no build was worked out. `maven_tree_list_too_large`: the paths of the poms of the builds of two or more poms come to more than 1 MiB, counting each path's text and a small fixed amount for each path, and none is kept. |
| `maven_builds_read_whole` | Maven builds of two or more poms that this step read whole. |
| `maven_builds_not_read_whole` | Maven builds of two or more poms that it did not. This is not the stored `repo_dependency_coverage.maven_trees_not_whole`: see [What the counts do not mean](#what-the-counts-do-not-mean). |

**Manifests that are not named.** Each manifest that is not named is in exactly one of these.

| Field | Meaning |
|---|---|
| `no_name_reader` | Its type has no name reader: Gradle build files, `Gemfile`, `mix.exs`, `Package.swift`, `pubspec.yaml`, the conan files, the .NET project files, `*.cabal`, `*.podspec`. The file is not opened. |
| `no_name_read` | The reader ran and gave no name. |
| `name_not_storable` | The reader gave a name that holds a zero byte, another control character or bytes that are not UTF-8. The worker stores such a name as no name. |
| `too_large` | Not read: reading it would take more memory than the limit then left. |
| `unreadable` | It could not be read, or it is not a regular file. |

**What the walk passed over, and what the comparison left out**

| Field | Meaning |
|---|---|
| `symlinks_skipped` | Entries named as a manifest that are symbolic links. They are not followed and are in no count of manifests. (A link in a first-level directory is still one of that directory's entries.) |
| `directories_skipped` | Directories the walk did not enter: `vendor`, `node_modules`, `.git`. What they hold is in no count. A clone's own `.git` is one of them. |
| `entries_unreadable` | Entries of the clone the walk could not look at. |
| `not_listed` | Manifests at the root or first level that are counted and were left out of the list the paths are matched from, because the list was full. The list has a size limit that a repository with thousands of such manifests can reach. |
| `paths_not_storable` | The same, left out because the path cannot be stored as written (a control character, or bytes that are not UTF-8). The worker stores such a path cleaned, so the two could not be matched. |
| `deeper_by_type` | The named manifests deeper than the first level, by the worker's manifest type, such as `maven=12,npm=3`. Empty when there is none. It is filled whether or not the worker holds rows. |
| `deeper_example` | The path of the first such manifest the walk met whose path can be stored as written. Empty when there is none. |

**Cost**

| Field | Meaning |
|---|---|
| `read_cpu_ms` | The processor time the child used for the extra step, in milliseconds: its walks of the clone, its readings of the poms and the reading of the names. |

**The sums that hold on every line**

- `worker_named` = `agree` + `differ` + the five `worker_only_` counts.
- `worker_rows` = `worker_named` + `analysis_only_worker_row_unnamed` + `neither_named` + `worker_unnamed_not_compared`.
- With `worker_rows` at 0: `named` = `analysis_only_no_worker_rows`, and the other `analysis_only_` counts and `analysis_named_not_compared` are 0.
- With `worker_rows` above 0: `named` = `agree` + `differ` + `analysis_only_root_or_first_level` + `analysis_only_deeper` + `analysis_named_not_compared`, and `analysis_only_no_worker_rows` is 0.
- `named` = the five `evidence_` counts.
- `manifests` = `named` + `no_name_reader` + `no_name_read` + `name_not_storable` + `too_large` + `unreadable`.

`analysis_only_worker_row_unnamed` is part of `analysis_only_root_or_first_level`, so it is not added again in the fourth sum.

### What the worker's stored facts show

The line prints three things that are stored for the repository and draws no conclusion from them: whether a last-run time is recorded, the count of failed scans in a row, and the manifest rows. It does not print whether the worker lists the repository at all. Read them with what follows.

**The worker claims repositories of every forge, and lists manifests only for those on github.com.** It claims every collected repository that is not archived, in turn. For one whose URL is not on github.com it asks the forge nothing and stores no rows, and it records the pass exactly as it records a scan of a GitHub repository in which it found no manifest: a last-run time and a failure count of 0. So on a line with `platform=GitLab` or `platform=Git`, `worker_last_run_recorded=true` with `worker_rows=0` means only that the worker has passed over the repository. A migrate can clear that time again (below).

**Who writes each fact**

| Field | Written | Left alone, or cleared |
|---|---|---|
| `worker_last_run_recorded` | Set at the end of every scan that ended without an error, whatever the scan listed, and for a repository the worker does not list. Also set by the tenth failed scan in a row and by each failed scan after it: that is how the worker sets a failing repository aside for a full interval. | The reset that the worker's page gives for retrying a repository sooner ([section 6.4](distribution.md)) clears it, and leaves the rows of the earlier scan. |
| `worker_failed_attempts` | A failed scan adds one. | A scan that ended without an error sets it to 0, and so does the reset. |
| `worker_rows` | Replaced by each scan that ended without an error, with what that scan listed. | A failed scan and the reset leave them as they are. |

**A migrate writes two of these facts as well.** Every `aveloxis migrate` (each upgrade runs one) runs three steps on them, in this order:

1. When the database holds no row from deps.dev in `repo_distribution`, it clears the last-run time of every repository. A deployment with only GitLab or other git hosts is such a database. So is one where the worker is on and deps.dev knows none of its repositories.
2. It sets the failed-scan count to 0 and clears the last-run time of every repository whose count is above 0.
3. It gives a last-run time to every repository that has none and holds a row in `repo_distribution` or `repo_distribution_manifest`: the newest collection date of those rows.

What follows from the three:

- The count on a line is the failures since the last migrate.
- A last-run time can come from a migrate as well as from a scan.
- After a migrate a repository that had been set aside reads like any other until its scans fail again.
- On a database with no deps.dev row, after each migrate only the repositories that hold rows have a last-run time. Every other repository reads `worker_last_run_recorded=false` until the worker reaches it again, although the worker may have scanned it without an error before. That includes every repository that is not on github.com.

**`platform` is the repository's forge, not the worker's own test.** The worker lists a repository when its stored URL contains the text `github.com`. A line whose `platform` is not `GitHub` and whose `worker_rows` is above 0 is such a URL, for example a mirror whose path holds `github.com`: its rows came from the GitHub repository of the owner and name stored in the repository's row.

**What some lines show, and what they do not**

| On the line | What it shows | What it does not show |
|---|---|---|
| `worker_last_run_recorded=false`, `worker_rows=0` | No last-run time is stored now, and no rows. The worker is off or has not reached the repository, the repository is archived (the worker does not scan archived repositories), its scans have failed fewer than ten times in a row, or a migrate cleared the time since the worker's last scan (above). | That the repository has no manifest, or that the worker never scanned it. |
| `worker_last_run_recorded=false`, `worker_rows` above 0 | The last-run time was cleared after a scan stored these rows. | How old the rows are. |
| `worker_last_run_recorded=true`, `worker_failed_attempts=0`, `worker_rows` above 0 | A scan that ended without an error stored these rows, and no failed scan has been counted since then or since the last migrate. | That the scan was recent: the worker scans a repository once per interval. That no scan has failed since: a migrate puts the count back to 0. |
| `worker_last_run_recorded=true`, `worker_failed_attempts=0`, `worker_rows=0` | On GitHub: the last scan ended without an error and stored no manifest row. On any other platform: the worker passed over the repository. | That the worker looked and found no manifest. That is true only on GitHub, and there only of the part of the repository the worker lists. |
| `worker_failed_attempts` above 0, `worker_rows` above 0 | Scans have failed since the scan that stored these rows. | Anything about the repository as it is now: the rows are older than the failures. |
| `worker_last_run_recorded=true`, `worker_failed_attempts` at 10 or more | The repository is set aside after failed scans, and the recorded time may be the time it was set aside. | What the worker would list. With no rows this is "not known", not "no manifest". |

These columns can also be changed by hand, and the line prints them as they are.

**With the worker off, the measurement compares nothing.** The worker is off by default (`collection.distribution_tracking_enabled`). Where it has never run, every line shows `worker_last_run_recorded=false` and `worker_rows=0`, and every named manifest is in `analysis_only_no_worker_rows`. The line then counts the analysis's side and nothing else. The reverse does not hold: lines that all show no last-run time and no rows can also come from a deployment where the worker runs, soon after a migrate (above).

### What the counts do not mean

The line measures a difference between two readers that were built for different jobs. It is not a list of defects. Several counts are expected to be large.

- **GitLab and other git hosts have no worker rows.** Every named manifest of such a repository is in `analysis_only_no_worker_rows`, whether `worker_last_run_recorded` is `true` or `false`. That is the size of what the worker does not cover. It is not a failure, and it is not "the worker found nothing".
- **The worker lists only part of a repository.** It lists the root and the root's directories, at most the first 50 directories in the order GitHub gives them, and at most 1,000 entries of each. `analysis_only_deeper` is everything below that depth, and it is large for any repository with nested packages. `analysis_only_root_or_first_level` includes manifests in a directory past the first 50 and entries past the first 1,000. When either `_over_worker_limit` field is `true`, some of that count may be files the worker cannot have listed. The two fields compare only the clone's number of first-level directories and its largest first-level directory with the limits; they do not say where the counted manifests lie. Which 50 directories the worker listed is not known to the analysis. The worker also passes over a directory GitHub answers "not found" for.
- **The worker gets no content for some files.** GitHub gives no content for a file larger than 1 MB, and the worker's row for it has no name. The analysis reads the file from the clone. Such a file is in `analysis_only_worker_row_unnamed`.
- **The two sides are from different days.** The worker scans a repository once per cadence (`collection.distribution_tracking_interval_days`, 180 by default). The analysis reads today's clone. A package renamed since the scan is a `differ`. A manifest removed or moved since is `worker_only_not_in_clone`. One added since is `analysis_only_root_or_first_level`.
- **The same bytes can be read differently.** The analysis reads a file through its manifest reader, which drops a UTF-8 byte-order mark and turns UTF-16 into UTF-8 before the name is read. The worker hands the name reader the bytes GitHub serves. A `package.json` or `composer.json` that starts with a byte-order mark has a name for the analysis and none for the worker (`analysis_only_worker_row_unnamed`). For a manifest that is read line by line the mark spoils only the first line, so it depends on what that line is: a `Cargo.toml` whose first line is `[package]`, a `pyproject.toml` whose first line is `[project]` and a `go.mod` whose first line is the `module` line have no name for the worker, and a `Cargo.toml` that starts with a comment line has the same name on both sides. A `*.gemspec` in UTF-16 gives the analysis its real name and the worker a name made from the file name (`differ`). A `pom.xml` with a byte-order mark is read alike by both.
- **Types with no name reader have no name on either side.** They are in `no_name_reader`, and the worker's rows for them are in `neither_named` (or in `worker_unnamed_not_compared` when the analysis's list is not complete).
- **A name is whatever the reader gives.** A `*.gemspec` with no name line gets a name from its file name, on both sides. `DESCRIPTION`, `meta.yaml`, `recipe.yaml` and `Project.toml` are matched by name alone at any depth, so files of those names that are not package manifests are counted too. `deeper_by_type` gives the types of the deeper ones.
- **"Module of a build" is measured for Maven only, and from the clone alone.** A workspace member of npm, Cargo, Go or any other ecosystem is counted `evidence_root` or `evidence_standalone`. So is every test fixture and example that is a manifest. The step asks no package repository, so the poms of a Maven build of two or more poms whose parent or imported BOM is not in the clone are counted `evidence_maven_module_tree_not_whole`, although the analysis itself, which does ask the configured repositories, may have read that build whole ([Maven: read as a tree](#maven-read-as-a-tree-029178)). `maven_builds_not_read_whole` is not the stored `repo_dependency_coverage.maven_trees_not_whole`. The stored list is settled with the configured repositories, holds only trees that have `dependencyManagement` entries, and includes a tree of a single pom. The line counts every build of two or more poms, from the clone alone. A pom counts as part of a build here only when the build has two or more poms: a single pom whose parent is outside the clone is `evidence_standalone`, and so is a module whose parent is in the clone and cannot be read. A repository with poms that declare no dependency has `maven_trees=maven_trees_not_settled`, and its poms below the root are `evidence_maven_not_measured`, which is "not known", not "standalone".
- **The first-level counts are of the clone, not of GitHub's listing.** A submodule's directory counts as a first-level directory, although the worker does not descend into one. So does a directory the walk cannot read; its entries are not known and are not counted. The entries of `vendor` and `node_modules` are not counted in `first_level_directory_entries_max`, because no walk enters them.
- **One unreadable entry makes almost every unmatched worker row "not compared".** The step does not record where in the clone the entry lay. With `entries_unreadable` above 0 no worker row is counted `worker_only_not_in_clone`: a row with a name that the analysis did not list goes to `worker_only_not_compared`, and one without a name to `worker_unnamed_not_compared`. The exception is a row under `vendor`, `node_modules` or `.git`. That test comes first, and such a row stays in `worker_only_skipped_directory`, or in `neither_named` when it has no name.
- **`worker_named` can be lower than a count from SQL.** A stored name that today's rule would not store (it holds a control character) is counted as no name.
- **Counts are files.** Ten manifests that declare one name are ten.

`deeper_by_type` holds an `=`, so the log writes it in quotes. A script that splits the line on spaces must allow for quoted values; `module_of_a_build_measured_for` is quoted too.

### What it costs

With the setting on, each analysis does this more:

- In the child: the clone is walked twice more, once for the poms and once for the names. When the clone holds a `pom.xml` that the step reads, the Maven reader walks the clone a third time for its own index of the poms, whether or not a pom declares a dependency. Each `pom.xml` is read from disk four times in the step: three times while the Maven builds are worked out, and once for its name. Every other manifest whose type has a name reader is read once. (The reads were counted on small made-up builds.)
- In the collection worker: one statement against the database, which reads the repository's row and the worker's rows.

**The analysis waits for it.** The analysis phases start when the child has ended, so each analysis starts its own work later by the time the extra step takes. The job's duration figures include it: `duration` and `phase.facade_analysis` on the `job complete` line, and the last duration the monitor shows for the repository. They are for reading; nothing is decided from them.

**It has no limit of its own.** The step runs inside the child's existing limits. The processor limit (`collection.manifest_read_cpu_seconds`) counts the three readings and the step together. The memory limit (`collection.manifest_read_memory_mb`) is on what the child holds at any moment. The clock runs from the child's start (one minute plus four times the processor limit). A step stopped at a limit is a WARN and no line; the three readings were complete before it began, so the analysis is the same as with the setting off. Two things follow:

- A repository whose three readings already use most of its processor limit gets the WARN and no comparison line, at every collection.
- A clone on which the step itself is slow can hold a collection worker for as long as the limits leave, at every collection of that repository. Nothing counts those stops and nothing spaces them out.

**What was measured.** On one development machine, through the real child process, three runs each:

| Clone | The three readings | The extra step |
|---|---|---|
| A made-up Maven build of 664 poms, each a few lines | 0.18 to 0.20 s | 0.13 to 0.15 s |
| The same with 3,001 poms | 0.79 to 0.83 s | 0.62 to 0.65 s |
| The same with 12,001 poms | 3.4 to 3.6 s | 2.7 to 2.8 s |
| The source tree of Aveloxis itself, about 5,500 files | 0.22 to 0.31 s | 0.05 s |

All figures are processor time. In the Maven cases the step cost about three quarters of what the three readings cost, because it reads and works out every pom again. An earlier set of runs on the same machine was faster throughout by a tenth to a seventh, with the same proportion, so take the figures as a size and not as a rate.

**What was not measured.** Real Maven builds, whose poms are larger than these. Any repository but the one named. A fleet. A Linux server. The effect on the length of a collection cycle. The statement against a large database. `read_cpu_ms` is on every line so that the cost can be read from the fleet it runs on.

### When there is no line

A repository that is not analysed (it has no clone) gets no line and no message. A stop of `serve` is silent. The messages below are the ones the comparison writes when it has no line. Each of them means only this: there is no comparison line for this repository at this analysis. No stored row, finding or coverage record is different because of it.

**WARN: the names were not read**

```text
level=WARN msg="own package names: the manifests' declared names were not read — no comparison for this repository" repo_id=7 error="..." result=manifest_read_cpu_limit manifest_read_cpu_seconds=180 manifest_read_memory_mb=2048
```

| Field | Meaning |
|---|---|
| `repo_id` | The repository. |
| `error` | Why, in words. |
| `result` | Present when the child ended in one of its named ways: `manifest_read_cpu_limit`, `manifest_read_memory_limit`, `manifest_read_timed_out` or `manifest_read_failed`. |
| `manifest_read_cpu_seconds`, `manifest_read_memory_mb` | The limits the child ran under. |

The causes:

- The extra step was stopped at the processor limit, the memory limit or the clock. `error` says "while it read the declared package names".
- One of the three readings was stopped or failed before the step began. The analysis logs that as it does with the setting off, and this WARN follows. The cause is that reading, not the comparison ([troubleshooting](../guide/troubleshooting.md) has the entry for a reading stopped at a limit).
- The child sent something the analysis refused, ended without sending the names, or could not read the clone's root.

When the reason is that the manifest reader is another version of Aveloxis, which the log says once at ERROR for the whole process, this line is written at DEBUG.

**WARN: the worker's rows were not read**

```text
level=WARN msg="own package names: the distribution worker's rows could not be read — no comparison for this repository" repo_id=7 error="..."
```

The statement that reads the repository's row and its `repo_distribution_manifest` rows failed. `error` says why. A line with the worker's side missing would count "the worker has none" where the truth is "not known", so no line is written.

**ERROR: a defect in the measurement**

```text
level=ERROR msg="goroutine panic recovered (safego)" repo_id=7 name=own-names-comparison panic="..." stack="..."
```

| Field | Meaning |
|---|---|
| `repo_id` | The repository. |
| `name` | `own-names-comparison`: the comparison in the collection worker failed. `own-names-reading`: the handling of what the child sent failed; the first WARN above follows, with `handling the reading's frames panicked` in its `error`. |
| `panic`, `stack` | What failed and where. |

This is a defect in the measurement, and the analysis and its collection job go on. Please report it with the line. Turning the setting off stops it.

## Code complexity via scc

If [scc](https://github.com/boyter/scc) (Sloc Cloc and Code) is installed, Aveloxis runs it against the full checkout to get per-file code metrics.

### Installation

```bash
aveloxis install-tools
```

This installs `scc` with `go install github.com/boyter/scc/v4@v4.1.1-0.20261108043418-62ac0b03d79a`: scc's master at commit 62ac0b03, which reports `scc version 4.2.0 (beta)`. Since 0.29.144 the install, `aveloxis upgrade-tools` and the monthly tool update all install this one pinned version, the one the tool-output canaries validate, so every host counts lines the same way and an update never delivers a version nobody checked (before 0.29.144 they installed `scc/v3@latest`, which can never be newer than 3.7.0).

### Execution

```bash
scc -f json --by-file /path/to/checkout
```

The `--by-file` flag produces per-file output (not just per-language summaries). The `-f json` flag produces machine-readable JSON output.

### Output

Results are stored in `aveloxis_data.repo_labor`:

| Column | Description |
|---|---|
| `repo_id` | The repository |
| `repo_clone_date` | When the repo was cloned |
| `rl_analysis_date` | When the analysis was run |
| `programming_language` | Language of the file |
| `file_path` | Full path within the repo |
| `file_name` | File name only |
| `total_lines` | Total lines in the file |
| `code_lines` | Lines of code (excluding comments and blanks) |
| `comment_lines` | Lines of comments |
| `blank_lines` | Blank lines |
| `code_complexity` | Cyclomatic complexity score |
| `repo_url` | Git URL of the repo |
| `data_source` | The scc that produced the row, `scc <version>` (since 0.29.144; earlier rows say `scc`) |

### Which scc counted a row (0.29.144)

scc 4.x counts lines differently from 3.x. 3.x lost track of quotes in a few common shapes, a backtick rune (`` '`' ``) in Go, an apostrophe in a Python docstring, a quote inside a JavaScript regular-expression literal such as `/'/g`, and counted the comment and blank lines after it as code until the next matching quote. 4.x (and, for the JavaScript case, only the pinned 4.2.0 build, not the 4.1.0 release) counts them correctly. The file list, the languages and each file's total lines are the same; code lines fall and comment lines, blank lines and complexity rise, most in Python and JavaScript projects. Estimates derived from code lines, such as the COCOMO `labor_investment` query, fall with them.

Each analysis records the version in `data_source` on every row it writes: Aveloxis runs `scc --version` after a successful scan. If that probe fails, the scan is still stored and the rows say `scc` (version unknown), and the failure is logged as `could not read the scc version`. The version labels the rows only if the scc file is the one the scan ran: Aveloxis compares the file before the scan and after the probe (the same file, size and modification time), so an upgrade that lands during a scan leaves that scan's rows at `scc` and logs `the scc binary changed during this scan`. scc 4.x reads a configuration from `$SCC_CONFIG_PATH` and from `./.sccconfig` in its working directory, and either could change what it counts; Aveloxis runs scc (the scan and the version probe) with that variable removed and from a fresh empty directory, so neither a host's configuration nor a repository's own `.sccconfig` applies. The comparison is of the file `scc` resolves to (a symlink, as Homebrew installs, is followed); a wrapper script that runs another binary is compared as the script, so an upgrade of the binary behind it is not seen. Since 0.29.144 `aveloxis upgrade-tools` and the monthly update also check the installed binary: the update fails when another `scc` comes first on `PATH` or when the installed one does not report the pinned version. `repo_labor_history` keeps each snapshot's value, so a time series can be split where the counting changed:

```sql
SELECT data_source, MIN(rl_analysis_date), MAX(rl_analysis_date), SUM(code_lines)
FROM aveloxis_data.repo_labor_history
WHERE repo_id = 1
GROUP BY data_source;
```

### Snapshot rotation and history (v0.27.7)

`repo_labor` is **latest-snapshot-only**, following the house history pattern (`repo_info`, `repo_deps_scorecard`, `repo_distribution`): the current table holds exactly one per-file snapshot per repo — the most recent successful scc run — and prior snapshots live in `aveloxis_data.repo_labor_history`.

Each analysis run calls `ReplaceRepoLaborSnapshot`, which in **one transaction** rotates the repo's current rows into `repo_labor_history` and inserts the fresh per-file rows. Because rotation and insert are fused into a single store method, a caller cannot insert without rotating (the pre-v0.27.7 bug: every run stacked a full new snapshot and nothing was ever rotated or deleted — production reached 2.0M live rows / 29 GB, growing unboundedly). A failed insert rolls the rotation back too, so the previous snapshot stays current; scc failures return before the call, so a failed scan never rotates anything. A *successful* scan that finds zero source files still replaces — an empty current snapshot is the truth of the last observation.

`repo_labor_history` is declared `LIKE aveloxis_data.repo_labor INCLUDING ALL`, keeping the primary key on `repo_labor_id` (ids come from the shared parent sequence, so rotated rows never collide). Per the v0.25.1 lesson, a parent's natural-key UNIQUE constraints must not survive into a history table — `repo_labor` has none (only the BIGSERIAL PK, audited at v0.27.7), and an integration tripwire fails the build if one ever leaks in.

**One-shot migration.** The first `aveloxis migrate` after installing v0.27.7 moves every NON-latest snapshot into history, batched by keyset windows over the `repo_labor_id` primary key (the v0.26.6 bulk-backfill rule — no LIMIT-rescan loops, no per-batch global sorts). For each repo the cohort with the maximum `rl_analysis_date` stays; everything else moves. Legacy rows with `rl_analysis_date IS NULL` rotate to history as "oldest" whenever the repo has any dated snapshot; a repo whose rows are *all* NULL-dated keeps them (with no dates there is exactly one indistinguishable cohort, and it is by definition the latest). The migration is idempotent — a re-run moves nothing.

**Operator note — disk reclaim.** Moving ~90% of a 29 GB table leaves dead tuples behind in `repo_labor`. Plain `VACUUM` makes the space reusable by new rows but does **not** return it to the operating system. To actually reclaim the disk, run `pg_repack` (online, preferred) or `VACUUM FULL aveloxis_data.repo_labor` (takes an ACCESS EXCLUSIVE lock — use a maintenance window) after the migration completes.

**Downstream consumers are unchanged.** The `explorer_repo_files` / `explorer_repo_languages` materialized views and the COCOMO `labor_investment` snapshot query all filter to the latest `rl_analysis_date` per repo — exactly the cohort that stays in the current table. Analysts who want time-series questions ("how did this repo's LOC evolve?") query `repo_labor_history` directly.

### If scc is not installed

The code complexity phase is silently skipped. No error is logged. The `repo_labor` table remains empty for repos analyzed without scc.

### Materialized view

The `explorer_repo_languages` materialized view aggregates `repo_labor` data to provide per-repo language breakdowns for analytics tools.

---

## Disk usage summary

| Component | Persistence | Size |
|---|---|---|
| Bare clones | Permanent | 10 MB - 5+ GB per repo |
| Full checkouts | Temporary (deleted after analysis) | Roughly equal to bare clone |
| scc output | In-memory (written to DB) | Negligible |
| Registry responses | In-memory (written to DB) | Negligible |

For a repo with a 500 MB bare clone, the analysis phase temporarily uses an additional 500 MB for the full checkout, then frees it.

---

## Error handling

- **Missing manifest files:** Silently skipped. Not all repos have dependencies.
- **Malformed manifest files:** A warning is logged, but analysis continues with other manifests.
- **Registry errors:** If a registry query fails without an answer (a timeout, a rate limit, a server error), the dependency's libyear is not calculated. Other dependencies are still processed. Failures are counted per ecosystem and surfaced as one `libyear resolution failures for ecosystem` warning per repository, with a sample error. A lookup that ends with no row and no error is one of them (its row is stored `lookup_failed`), and so is a lookup that waited for another analysis's lookup of the same dependency when that lookup panicked. A registry's 200 answer that names no version of the package (an error body served with a 200, a changed response shape) is a failure too, not the package's answer: since 0.30.4 npm, PyPI, the Go module proxy, crates.io, RubyGems, NuGet and pub.dev treat it so, as Packagist, Hex, Hackage, CRAN and Maven already did. So is a NuGet page that the package's own index lists and that is answered "not found". Since 0.30.4 a dependency that every registry asked answered "not found" for (HTTP 404 or 410; from a Maven repository, also a metadata document that lists no versions; from npm, also its document for a package whose every version was unpublished; for Maven, from every configured repository that is not distrusted) is an answer, not a failure (a SwiftPM package, read through GitHub's API, keeps its not-found answers on the warning): it is counted apart and logged as one INFO line per repository and ecosystem (`libyear: dependencies not on the configured registries (every registry asked answered not found)`, with the count and a sample), and the warning holds every other error (a 403, a 429, a server error, a timeout, a coordinate that cannot be asked, every configured Maven repository distrusted; a distrusted repository among others is skipped and the rest are asked). Its row is kept as before, with `libyear_status` `not_on_registry`; a module of the repository's own Maven build is counted on its own INFO line instead (`built_in_repository`, above). For Maven, a repository a build declares is never asked about a dependency's versions, so an artifact published only there is counted in that INFO line; add the repository to `collection.maven_repositories` to have it asked. For Maven with several repositories configured, the sample on that INFO line names each repository asked, with the address asked there and its answer. A Maven repository's 200 whose body is not a Maven metadata document (a sign-in page, an XML error body) is a failure without an answer, whatever elements it holds: not a "not found", and not metadata even when it carries version elements. License lookups that fail without an answer get their own line (`libyear license lookups failed without an answer`); the row is still stored, without a license. When the replace of the inventory fails (`failed to replace the dependency inventory — the previous inventory is kept`), the lines that count the analysis's lookups are still logged: the failures warning, the two INFO lines, and the lines for rejected names and for dependencies not from a registry. The licence line and the warning about a registry that stopped answering (below) are not, because nothing was stored.

  **A registry that stops finding what it answered for (0.30.4).** One case of "not found" is raised as a warning: `libyear: dependencies a registry answered for before are answered not found now, and no dependency of this ecosystem was found (check the registry, and for Maven collection.maven_repositories, before the dependencies; the rows are stored as not on the registry and are looked up again when the cached answers expire)`. It is logged once per repository and ecosystem, after the inventory is stored, when two things hold for that ecosystem in one analysis: no lookup was answered with a package, and at least one dependency answered "not found" has a row in the stored inventory that a registry had answered for (`data_source` `package registry`; the stored inventory is the previous analysis's, read before it is replaced). It carries `not_found_deps` (the INFO line's count), `answered_before` (how many of those are of a name a registry had answered for; both count a dependency once per manifest that declares it), `sample_dep` (the first such name) and `sample_error` (the registry's answer about it; for Maven with several repositories, each repository asked, with its address and its answer). One false alarm is known: 0.30.3 stored a row from npm's answer for an unpublished package, and from 0.30.4 that answer is "not found", so at its first analysis after the upgrade a repository whose npm lookups find no package and that depends on an unpublished one raises the warning once with no change at the registry.

  What causes it: a registry that answers "not found" for what it had, because its address in the configuration is wrong or a path changed; or the one package of that ecosystem the repository depends on being removed from its registry. A registry that is down does not cause it: timeouts and server errors are failed lookups, on the failures warning, and so is a registry that answers with a sign-in page or a 403. A repository whose packages were never published has no stored registry answer and stays on the INFO line.

  Its limits:

  - *Several Maven repositories.* The default `collection.maven_repositories` has two entries. The warning is raised only where no Maven dependency of the repository was found on any configured repository. If one of several repositories starts answering "not found", a repository that still finds another artifact on another one gets no warning; the artifacts it no longer finds are stored `not_on_registry` and counted on the INFO line.
  - *Once.* It is raised by a repository's first analysis after the answers change. That analysis stores the rows as `not_on_registry`, so the next one has no registry answer to compare with and is silent, whether or not the registry has recovered. On a fleet the lines arrive over one recollection interval, one per repository, and then stop. To see whether the registry has recovered, read the INFO line's `deps`, or count rows by `libyear_status`.
  - *Cached answers.* A registry's answers are reused for a day inside the collecting process. While a dependency of the ecosystem is still answered from that cache, its row is kept and no warning is raised; the dependencies whose answers have expired are stored `not_on_registry` at once. The warning comes at the first analysis in which nothing of the ecosystem is found.
  - *Not raised* when the analysis before the change stored no registry answer for those dependencies: the repository is analysed for the first time, or every lookup of the ecosystem failed at the analysis before.
  - *Raised again*, at every analysis, while a manifest that cannot be parsed keeps a row a registry had answered for and another manifest declares the same name, answered "not found", with nothing of the ecosystem found.
  - *Raised one analysis late* when the replace of the inventory fails: nothing was stored, the line is not written, and the next analysis compares with the same inventory.
  - A dependency's name is compared exactly as declared; one whose spelling changed between two analyses is not matched.

  What is not counted: a module of the repository's own Maven build that no registry has is not counted as "not found" (one that a registry has counts as found); a lookup that failed without an answer counts as neither; a SwiftPM package is never warned about (its "not found" comes from GitHub's API and stays on the failures warning). The stored inventory is read once per analysis in which some ecosystem had no lookup answered with a package and at least one answered "not found", which includes every analysis of a repository whose packages of an ecosystem are all private; no registry gets an extra request. If that read fails, a warning says so (`libyear: the stored inventory could not be read, so this analysis's not-found answers were not compared with it`), nothing is claimed about the registry, and the analysis goes on to replace the inventory (a failure of that has its own ERROR). That repository's warning is then not raised, because the next analysis has nothing to compare with.
- **scc failure:** If scc crashes or returns invalid JSON, a warning is logged and `repo_labor` is not populated for that repo.
- **Disk full during checkout:** The checkout is cleaned up in a deferred function that runs even on error.

---

## Next steps

- [Facade Commits](facade-commits.md) -- how git log data is parsed before analysis
- [Materialized Views](materialized-views.md) -- views that aggregate analysis data
- [Overview](overview.md) -- system architecture overview
