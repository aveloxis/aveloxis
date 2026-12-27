# REST API

Aveloxis includes a REST API server for programmatic access to collected data, repository statistics, time-series metrics, SBOM downloads, and vulnerability information. Start it with:

```bash
# listens on api.addr, 127.0.0.1:8383 by default, and --addr overrides it
aveloxis api
```

The API runs as a separate process alongside `aveloxis serve` (collection) and `aveloxis web` (GUI). All three share the same PostgreSQL database. It refuses to start until `aveloxis migrate` has brought the schema to its own version.

## Changes for API clients in 0.30.4

- **`closed_reason` gains two values, and `counts` two keys** (`GET /api/v1/repos/{id}/vulnerabilities`). Both are for a package that moved between the repository's own packages and its dependencies; nothing was fixed in either case. `excluded_as_own`: a finding on a dependency, direct or transitive, closed because the scan now leaves that dependency out as one of the repository's own packages. `no_longer_own`: a finding about one of the repository's own packages (`class: self` while it was open) closed because the package is no longer asked about as the repository's own. The new count keys are `resolved_excluded_as_own` and `resolved_no_longer_own`, always present. Such a closure had no `closed_reason` until now and was counted in `resolved_unlabelled`; one made by 0.30.4 is counted under its new key, and the parts still sum to `resolved`. Closures made before 0.30.4 keep no reason and stay in `resolved_unlabelled`. A client that switches on `closed_reason` must expect the two values: show a value it does not know as closed for another reason, never as a fix. The wordings are "closed: its package is one of the repository's own" and "closed: its package is no longer one of the repository's own". See [The repository's own packages](../architecture/vulnerability-and-sbom.md#the-repositorys-own-packages).
- **`time_to_close.by_reason` gains the same two keys.** A closure with `excluded_as_own` is no longer in the time-to-close measure and is counted in `by_reason.excluded_as_own`. `by_reason.no_longer_own` is always 0: the object counts no finding about the repository's own package. On the package answers (`GET /api/v1/supply-chain/packages` and one package's profile), a closure with `excluded_as_own` of a finding at a known version is counted in the package's `closed_with_reason` and is in none of its other figures, as every closure with a reason is; the figures move when the supply-chain views are next refreshed. A finding about a repository's own package is in no package figure, so `no_longer_own` changes nothing there.
- **`first_detected_at` is kept across the two kinds of finding.** When a finding closes with one of the two new reasons and the same scan reports the same advisory for the same package on the other side (as a dependency's finding, or as the repository's own), the new finding has the older date. Before, it was first detected at that scan.
- **`libyear_status` gains `built_in_repository`** (dependency libyear rows, and a direct dependency's vulnerability finding): a Maven dependency on a module of the repository's own build, asked for as its plain jar (a module packaged as a jar) or as its pom (any module; a BOM import included), at the version that build gives it, that every registry asked answered it does not have. Such rows were `not_on_registry` until now (a BOM import is a row only where the Maven tree cannot be read whole; elsewhere it is a `managed_unused` note, as before); `libyear` is null as before, and the version, the purl and every other field are unchanged. A module a registry has keeps the registry's answer (`resolved`, `no_release_date`), and a lookup that failed stays `lookup_failed`. It is not an unknown: a row is an unknown when `libyear` is null and the status is neither `no_timeline` nor `built_in_repository`. So the licences answer still leaves these rows out and counts them in `left_out`, and the upstream-dependencies snapshot no longer counts them in `libyear_unknown` or `dev_libyear_unknown`. A vulnerability finding carries `libyear_status` only when every inventory row of its package in the repository has the same status, so a package with one `built_in_repository` row and one `not_on_registry` row (a module of the build that a standalone example pom outside the build also declares) shows no status where 0.30.3 showed `not_on_registry`.
- **A Maven dependency can now read `lookup_failed` where it read `not_on_registry` or had a libyear** (dependency libyear rows, and a direct dependency's vulnerability finding): when a Maven repository answers 200 with an XML body that is not a Maven metadata document (a sign-in page in XHTML, an XML error body). Such an answer says nothing about the artifact, so it is a failed lookup, asked again at the next analysis. Before, a body that parsed as XML was read as "not found", or, when it held version elements, as metadata.
- **An npm, PyPI, Go, cargo, RubyGems, NuGet or pub dependency can now read `lookup_failed` where it read `no_release_date` or `no_version`** (the same two places): when its registry answered 200 with a body that names no version of the package. A NuGet dependency can read `lookup_failed` where it read `not_on_registry`: when a page the package's index lists was answered "not found".
- **An unpublished npm package reads `not_on_registry`** where it read `no_release_date` or `no_version`: the npm registry answers 200 for a package whose every version was unpublished.
- **`scope` of a Maven dependency row can change from `runtime` to `test` or `build`** (dependency libyear rows), and with it the `dependency_scope` of a finding on that dependency (`GET /api/v1/repos/{id}/vulnerabilities`) and the split of `counts` into `runtime` and `dev`. A Maven dependency that writes no `<scope>` now takes the scope of the `dependencyManagement` entry that manages it, where that entry is in a pom of the repository itself and the dependency is declared in a pom whose `<packaging>` is neither `pom` nor written with a property; until now it was `runtime` whatever the entry said. A dependency at Maven's `compile-only` scope is `build` too, where it was `runtime`. A dependency declared in a pom packaged `pom` (the only kind Maven accepts as a parent), and one managed by a parent or BOM fetched from a package repository, stay `runtime`. The finding stays open and keeps its dates. The SBOM answers follow: the component is a test or build dependency, and `scope=runtime` leaves it out. No field is added or renamed. See [the scope of a Maven dependency's finding](../architecture/vulnerability-and-sbom.md#direct-vs-transitive).
- **A Maven `dependencyManagement` entry can be a dependency row again**: an entry for a dependency that a parent pom declares with no version, in a pom below that parent, or an entry that a dependency whose version could not be worked out may still take in some build. It was an inventory note (`managed_unused`), and findings on it closed as `never_applied`; it is a row now, and its findings are reported again.
- **A Maven plugin's dependency can lose its version** (dependency libyear rows): one declared inside a `<plugin>` with no `<version>` had the version of a `dependencyManagement` entry; it has none now, as in Maven. A finding at that version closes.
- **A Maven dependency can have a version where it had `version_reason` `value_not_read`**: one that writes its version, and a scope that several builds set differently. Its scope is `runtime`.
- **A Maven dependency can lose its version to `version_reason` `profile_not_determined`** (dependency libyear rows): one whose version depends on a profile activated by an `<os><family>` outside Maven's own eleven names, or on a `<file>` profile of an imported BOM that is a file of the repository. Both were decided before, sometimes wrongly; neither is decided now.
- **A .NET dependency can appear, or gain its version** (dependency libyear rows, and the vulnerability answers): a project file is read by its `<PackageReference>` elements, and F# and Visual Basic project files are read. A finding on a dependency that gains its version closes with `closed_reason` `version_determined` or `superseded`, and a finding at the version can open. A row can also go, and its findings close: one that came from an element of another name whose line held the word `PackageReference`, or from a tag that is not XML. A dependency whose element writes two different versions loses its version.
- **The findings of a repository with Maven modules can change** (`GET /api/v1/repos/{id}/vulnerabilities`, and the vulnerability counts on the statistics answers), once its distribution has been scanned again. A module that inherits its group is now among the repository's own packages under its real name: its advisories are listed with `class: self` and counted in `counts.self`; a finding a dependency on that module had closes with `excluded_as_own`, so `counts.current` falls and `counts.resolved` rises by it; a finding that came from a made-up module name closes with `no_longer_own`; and a dependency that a made-up name had hidden is scanned, so `counts.current` can rise. No field is added or renamed. See [The repository's own packages](../architecture/vulnerability-and-sbom.md#the-repositorys-own-packages).
- **Lockfile packages of a `package-lock.json` (lockfile versions 2 and 3) change at a repository's next analysis**: an npm alias is listed under the real package, and a directory of the repository and a package from git or from a local tarball are no longer listed. Findings and SBOM components follow, and `lockfile_certainty` `locked_packages`, a count of distinct package names, can fall. No field is added or renamed. See [What a `package-lock.json` entry is recorded as](../architecture/vulnerability-and-sbom.md#what-a-package-lockjson-entry-is-recorded-as-0304).

## Changes for API clients in 0.29.337

- **GitLab repositories only; no field is added or removed.** A merge request approval that still stands counts as a review: the approver is in the contributor lists of a window (and so in its affiliation and coverage counts), the approval is in the `reviews` count of the top contributors, and it is an action in the retention series. Before, GitLab approvals were stored as reviews that kept one approver per merge request.
- **GitLab issue and merge request events are stored for the first time** (opened, closed, merged, approved). Every answer that reads them changes for a GitLab repository once it is collected again: the contributors of a window (`/contributions/identities`) and the affiliation and coverage counts built on the same set (`/contributions/affiliations`, `/contributions/coverage`), the `contributors` metric series, and the `issues-active` route, whose series was empty for every GitLab repository.
- **Until a GitLab repository has had a full collection after the upgrade, it shows no reviews**: the migrate removes the old rows, and the next full collection reads the approvals.

## Changes for API clients in 0.29.335

- **`POST /api/v1/admin/monitor/queue/{repoID}/prioritize` can answer `409`**, with the plain-text body `repository already collecting data`, when a worker holds the repository's queue row (status `collecting`). Nothing is changed: prioritize it again when that collection has finished. Before, the route set the row back to `queued` under the worker, and a second worker could claim it. The `:5555` monitor's `POST /api/prioritize/{repoID}` answers the same.
- **A queue row's `last_error` (`GET /api/v1/admin/monitor/queue`) can be set on a job that succeeded.** A job that collected rows it could not store records `collected but not written (the job is recorded as successful; the log names each): ` followed by counts of staged rows, child writes and commit rows (for example `2 staged rows, 1 child write`). The job still succeeded and `last_collected` moved on; before, these counts were only in the log. So a `last_error` does not mean that the last job failed (it did not before either: a skipped job's reason, and the error of a git step that failed after a successful collection, are recorded there too). The next job that completes without a message clears it.

## Changes for API clients in 0.29.306

- **`coverage.lockfiles_unread.lockfiles`**, a new key, always sent: the lockfiles that were too large to read, each with `path`, `size_bytes` (its length; `null` when the reader did not know it, for a file that grew while it was read) and `limit_bytes` (the largest lockfile of that format the reader's memory then allowed). It is a list only for the reason `lockfiles_too_large`, and only when the coverage record says which lockfiles those were: it is `null` under every other reason, and for a repository whose last analysis ran on an older release, until its next analysis. `null` means not known, never "none".
- **`coverage.lockfiles_unread.reason` gains `lockfile_rows_over_limit`**: the reading's lockfiles would store more rows than are kept for one repository (4,000,000), so that reading was refused whole and stored nothing; lockfiles too large for memory may also have been skipped in that reading, and they are not listed. From 0.29.216 to 0.29.305 this case was reported as `lockfiles_too_large`, which now means only that some lockfiles would take more memory to read than allowed. Unlike `lockfiles_too_large`, it is dated as for any other reason: `last_read_at` is the last reading that completed (or, when none is recorded, when the stored rows were written); after a `lockfiles_too_large` reading some stored rows are newer than that date. Show it as for any other reason ("Lockfiles last read <date>; the latest read did not finish (they hold more rows than are kept for one repository). ..."). A repository recorded with `lockfiles_too_large` for this case keeps that reason until its next analysis. A client that does not know the value shows it as written, as the spec has always said.

## Changes for API clients in 0.29.266

- **`first_scan_is_proxy` on a package's `time_to_close` (since 0.29.264)** is true only when a closed or withdrawn finding was dated from a stand-in first scan. Before 0.29.264 it was also true when the only repository without a stored first-scan time had open findings alone, which no figure used. The medians and counts did not change.
- **`withdrawn_at` on a package's advisory row is not always `null`** (the 0.29.254 note said it was): it is set when the advisory was withdrawn after every finding counted on the row had closed, and such an advisory can be the package's `lead_advisory`. `urgent_advisory` is never a withdrawn one.

## Changes for API clients in 0.29.265

- **`published_at` on each advisory row of `GET /api/v1/supply-chain/packages/{ecosystem}/{name}`**: when the advisory was published, `null` when its record has no date.
- **A CycloneDX rating that carries a `vector` carries that vector's own score, or no `score`.** The 0.29.251 note said so; until this release a number stored for the advisory could be written beside a vector it did not come from.

## Changes for API clients in 0.29.257

- **`vulnerability_counts` on the repository statistics** (`GET /api/v1/repos/{id}/stats`, and each row of the batch route behind the list pages): one nested object with `current`, `malicious_anywhere`, `exploited_anywhere`, `self`, `malicious_self`, `exploited_self` and the five `tier_` counts. It is what a tile needs to alert on a malicious package or a known-exploited advisory, which the flat keys cannot: a malicious-package record carries no severity, so a repository whose only finding is one has `critical_vulns: 0`. `vulnerability_counts.current` equals `vulnerabilities`. The flat keys are unchanged.
- A client that does not find the object (an older API) should show "not known" for these counts, not 0.

## Changes for API clients in 0.29.255

- **`libyear_status` on a row of `GET /api/v1/repos/{id}/vulnerabilities`**: for a direct dependency, what the registry lookup of the package found, under the same name and values as the dependency inventory's field. It matters most on a malicious-package finding: `not_on_registry` there means the package is not on the public registry now, either because the registry removed it as malicious or because it is a private package that shares the name. It does not weaken the finding. The field is absent for a transitive package, when the repository declares the package more than once with different statuses, when one of the package's dependency rows has no recorded status, and when the inventory could not be read (the answer is then marked partial).

## Changes for API clients in 0.29.254

`GET /api/v1/supply-chain/packages/{ecosystem}/{name}`:

- **When it answers.** Exactly when the package list has a row for the package in that scope. It used to be 404 for a package with no finding at a known version; it now answers for a package flagged only where no version is determined (0.29.252) and for one that is only declared (0.29.253), found by its folded name. Another spelling of a declared-only package's name is 404.
- **Each advisory row** gains `malicious`, `exploited`, `withdrawn_at` (set when the advisory was withdrawn after every finding counted on the row had closed, and such an advisory can also be the package's `lead_advisory`; an advisory withdrawn while a finding was open has no row for that finding; `urgent_advisory` is never a withdrawn one) and `repos_undetermined`. A flagged advisory held only on dependencies with no determined version is now a row, after the others, with `repos` 0 and `repos_undetermined` above 0.
- **`repos`** leads with repositories flagged at a known version; each row has `flagged`.
- **`repos_undetermined`**, an object `{repos, total}` with its own limit (`?repos_undetermined=`): the repositories behind the two marks' undetermined counts.
- **`time_to_close`**, the object of 0.29.250, over the package's findings in scope. "Detected at the first scan" is judged per repository.

## Changes for API clients in 0.29.253

`GET /api/v1/supply-chain/packages` and the package profile:

- **`repos_declaring`**: repositories in scope whose inventory declares the package directly. It says "declaring", not "using": a package reached only through lockfiles has 0 here beside its repositories with findings. `null` means not known, never 0.
- **Packages that are only declared are listed**, and the profile answers for them. Such a row has `repos_declaring` above 0, every other count at 0, and `null` for the four fields 0.29.252 made nullable. Its `ecosystem` is spelled as a finding's is, and its `package_name` is the folded name (lower case; for PyPI, `_` and `.` as `-`). `total` counts these rows, so it is much larger than before on most deployments. They sort last under the six measured keys.
- **`sort=declaring`**.
- **For a while after the upgrade the count is `null` on every row and no declared-only package is listed.** The list can match a package to its declarations only when the package keys of the findings and of the inventory are all filled, which a `serve` does in the background after an upgrade; for the fleet-wide answer, also only after the views' next refresh, which `serve` requests when the fill completes. In that time `sort=declaring` is the default order.

## Changes for API clients in 0.29.252

`GET /api/v1/supply-chain/packages` and the package profile:

- **Four fields can now be `null`: `pct_unresolved`, `pct_transitive`, `worst_severity`, `max_cvss`.** This is a type change. They are `null` for one kind of row only, which did not exist before: a package listed because it is flagged (malicious or exploited) on dependencies with no determined version, and has no finding at a known version. Such a row has its counts at 0, at least one of the two `_undetermined` marks above 0, and `null` wherever a share, a median, a severity or a score would be: not applicable, never 0 and never UNKNOWN. Every row that existed before keeps the values it had, including `worst_severity: ""` and `max_cvss: 0` for a package whose advisories carry neither.
- **`total` and the list count such packages**, and the profile answers for them where it used to be 404. They sort last under `repos`, `unresolved`, `cvss`, `transitive`, `versions` and `days`, and in the second or fourth group under `exploited`.
- **`exposed_in_use`, `exposed_lowest_allowed`, `exposed_floating_ref`, `exposed_not_classified`**: repositories exposed now by evidence grade. A repository with current findings at two grades is counted under both.
- **A second lead**, `urgent_advisory` with `urgent_tier`, `urgent_cve`, `urgent_severity`, `urgent_fixed_version` and `urgent_advisory_repos`: the most urgent current advisory by tier (malware, exploited, likely, fix published, no fix published), then the widest. The existing `lead_*` fields are unchanged: the widest advisory over all the package's findings.
- **Dates on both leads**: `lead_published_at`, `lead_first_detected`, `urgent_published_at`, `urgent_first_detected`.

The reference's nullable fields added in 0.29.247 to 0.29.250 were written with `nullable: true`, which OpenAPI 3.1 does not define; they are `type: [X, "null"]` now, as the rest of the document has it. No response changed.

## Changes for API clients in 0.29.251

The SBOM exports with findings (`GET /api/v1/repos/{id}/sbom?vulns=1`) change in four ways:

- **CycloneDX `recommendation`** states a fact, `Fix published in 2.2.5`, where it used to give an instruction (`Upgrade flask to 2.2.5 or later`). A client that parsed the old sentence must change.
- **A CycloneDX rating leaves out what is not known.** With no vector, `vector` and `method` are absent, and `score` is present only when a number is stored. With a vector this server cannot score (CVSS version 4), `vector` and `method` are present and `score` is absent. `score: 0` now always means the vector scores 0.0. It used to be written for every advisory with no score, so a malicious-package record read "severity unknown, score 0".
- **CycloneDX `properties`** on a vulnerability: `aveloxis:malicious` = `true`; `aveloxis:exploited` = `true` with `aveloxis:exploited_sources` (the catalogues, sorted, joined by a comma); beside the existing `aveloxis:version_not_determined`.
- **SPDX**: the advisory reference's `comment` carries, in this order, "This advisory marks a malicious package.", "Listed as exploited by: kev." and the existing version-not-determined sentence, joined by a space. SPDX 2.3 has nowhere else for them.

A finding whose advisory was withdrawn is in neither document (since 0.29.241).

## Changes for API clients in 0.29.250

- **`time_to_close` on `GET /api/v1/repos/{id}/vulnerabilities`**, an object beside `counts`. For each severity (`critical`, `high`, `medium`, `low`, `unrated`) it gives the median and mean days from a finding's first detection in the repository to its close, the number of closures, and how many of those were first detected at the repository's first scan, whose true start is therefore unknown. The measure covers closures with no `closed_reason` of findings that were exposure while open. Closures with a reason (`by_reason`), closures made before reasons were recorded (`closed_before_reasons`) and withdrawn findings (`withdrawn`) are counted beside it. A median or mean is `null` when there is no closure. The existing `median_days_open` on the package views keeps its name and meaning: the age of current findings.

## Changes for API clients in 0.29.249

`GET /api/v1/supply-chain/packages` and the package profile: each package gains `malicious_repos`, `malicious_repos_undetermined`, `exploited_repos`, `exploited_repos_undetermined`, `top_probability` with `top_probability_percentile`, `top_probability_date` and `top_probability_cve`, and the list accepts `sort=exploited` and `sort=probability`. No existing field changes.

## Changes for API clients in 0.29.247

- **`source_values` on every vulnerability row** (`GET /api/v1/repos/{id}/vulnerabilities`). `severity` names the source the displayed severity, score and vector come from. When an exploitation catalogue lists the advisory, `exploited` lists each catalogue with the identifier it lists and `since`, the time it began to; `cve_rejected` does the same for a rejected CVE record. `exploited_sources` remains as the short form.
- **Three new routes, none of them cached:**
  - `GET /api/v1/repos/{id}/vulnerability-scores`: the EPSS score, percentile and score date of each CVE behind the repository's live findings, highest first. The scores are served apart because they move with every daily file, and a cached repository answer has no time limit.
  - `GET /api/v1/vulnerability-settings`: the two values of the band behind the `likely` label, and for each enrichment source whether its removals are held for the operator. A page that words the label ("crossed 10%, clears below 5%") or warns that a source's facts may be stale reads this.
  - `GET /api/v1/advisories/{id}`: one advisory's whole text, references, aliases and dates. The list carries an excerpt of the details (at most 2,000 bytes, cut at a character boundary, plus "..."); this is the rest. `text_complete` is false while the store holds only a copy from a finding or the identifier alone.

## Changes for API clients in 0.29.241

`GET /api/v1/repos/{id}/vulnerabilities`:

- **A new class, `withdrawn`.** A finding whose advisory was withdrawn by its source, while the finding was open, has `class` `withdrawn`. It is counted in the new `counts.withdrawn` and in no other key. A client that keys on `class` and treats an unknown value as "not exposure" needs no change.
- **`counts.resolved`, `current`, `self` and `unknown_version` no longer include withdrawn findings.** `resolved` can therefore go down, when a withdrawal is learned after a finding closed. It is still the total of class `closed` and still equals the sum of its `resolved_` parts.
- **New fields on every row**: `malicious`, `exploited`, `likely` and `cve_rejected` (booleans), `exploited_sources` (the catalogues that list the advisory, when any), `withdrawn_at` and `published` (when the advisory has them). Until a later release of this series loads the exploitation catalogues and scores, `exploited`, `likely` and `cve_rejected` are false.
- **`tier` on `exposure` rows**: `malware`, `exploited`, `likely`, `fix_published` or `no_fix_published`, the first that applies.
- **New `counts` keys**: `withdrawn`; `tier_malware`, `tier_exploited`, `tier_likely`, `tier_fix_published`, `tier_no_fix_published` (they sum to `current`); `exploited_current`; `malicious_unknown_version`, `exploited_unknown_version`; `malicious_self`, `exploited_self`; `malicious_anywhere` and `exploited_anywhere`.
- **The list's order changed.** Among current findings, those of a malicious package come first, then those of an advisory listed as exploited, then the severity order as before. A malicious-package record carries no severity, so these sorted last before.

A finding whose advisory is withdrawn is also left out of the repository counts on `/stats`, the package pages, the digest and both SBOM annotations.

## Changes for API clients in 0.29.219

No field or value changes. One Gradle answer differs from 0.29.218: a write through a
dotted name into a map (`ext.log4j2.version = '...'` after `ext.log4j2 = [version: '...']`) is no
longer taken for the Spring property `log4j2.version`, so a dependency managed through
that property has the BOM's own version again, as in 0.29.217. When such a write is
not a literal, the BOM's version is stored too, where 0.29.217 and 0.29.218 sent no
version and `version_reason: value_not_read`. When the file also sets the property once,
at the top level, by a quoted key with a literal value (`ext['log4j2.version'] = '...'`),
that value is sent; 0.29.218, when the two values differed, sent no version and
`value_not_read` there, and 0.29.217 the BOM's version or none.

## Changes for API clients in 0.29.218

**`version_reason: value_not_read`** is also given for a Gradle dependency managed by a
BOM that a Spring-imported BOM itself imports, when the property that holds that BOM's
version is set by the build in a way that is not read. 0.29.217 sent
`inherited_not_found` there. The same reason is given to what a BOM imported after
that one would manage, and to a dependency that nothing manages, because which BOM
answers for a dependency is not known while one of them is not read. No field or
value is added.

## Changes for API clients in 0.29.217

No field is added and no enum gains a value. Two `version_reason` values mean more, or
less, than their first descriptions said:

- **`value_not_read`** (Gradle) is now also given when the version is written with, or
  managed through, a variable or property the build sets in a way that is not read: a
  computed value, an assignment under a condition, or more than one assignment. That
  includes a property through which a BOM imported by Spring's dependency-management
  plugin manages the dependency (`ext['log4j2.version'] = someCall()`): 0.29.216 sent no
  `version_reason` for those rows, and before 0.29.216 they carried the BOM's default
  version. The first meaning stands too: an expression too long to be read whole.
- **`profile_managed`** (Maven) means only this: a profile that is active by default, in
  the pom that declares the dependency, declares it with a version, so the pom's own
  declaration with no version is not given a managed version. A profile that is not
  active by default gives no reason, and neither does a parent pom's profile. 0.29.215
  gave the reason behind any profile that managed the dependency; most of those rows have
  their version again.

`coverage.lockfiles_unread` with the reason `lockfiles_too_large` and `last_read_at` null
(no lockfile row is stored) takes the "Lockfiles could not be read (...). Transitive
dependencies are not checked." sentence, as every other reason does. The sentence with
no date is for `last_read_at` set.

`collection.manifest_read_memory_mb` defaults to 2048 (was 1024), so fewer repositories
carry `lockfiles_too_large`.

## Changes for API clients in 0.29.216

**`coverage.clean_result` is `false` while `coverage.lockfiles_unread` is set**, on the
three answers that carry the coverage object. A repository whose lockfiles went unread
has not been shown to be free of vulnerabilities: its transitive dependencies were not
checked, or were checked at versions that may be out of date. Nothing else in the object
changes: `state`, `count_blank` and every count are as before, so a repository scanned
with nothing found still reports `vulnerabilities: 0` and `state: scanned`. A client that
writes a "no vulnerabilities" sentence from `clean_result` now writes the coverage state
in its place (for example "Scanned."), with the caution beside it. A client that decides
the sentence from `state` alone should also require `lockfiles_unread` to be `null`.

`coverage.lockfiles_unread.reason` gains **`lockfiles_too_large`**: some lockfiles would
have taken more memory to read than `collection.manifest_read_memory_mb` allows, and
every other lockfile was read at that analysis. The lockfiles left unread keep the rows
of their last reading. No one date is true of the stored rows in this case, so show no
date when lockfile rows are stored: "Some lockfiles could not be read (reading them
would take more memory than allowed). Their versions and transitive dependencies may be
out of date." With none stored (`last_read_at` null), show the "Lockfiles could not be
read (...). Transitive dependencies are not checked." sentence instead (0.29.217). 0.29.215 reported this case as `manifest_read_memory_limit`, with the date
of an earlier reading. The same reason is given when a repository's lockfiles would store more rows than
are kept for one repository (4,000,000): that reading is refused whole and every stored
row is the previous reading's.

## Changes for API clients in 0.29.215

A dependency's **`version_reason`** (the libyear and dependency answers) can take three
more values. Each means the row has no version because the build file names none that can
be relied on:

- `profile_managed`: Maven. In 0.29.215, a profile of the build manages the dependency,
  and which profiles a build activates is not known. Since 0.29.216 it means one thing
  only: a profile that is active by default in the pom itself declares the dependency with
  a version (see the 0.29.217 entry above).
- `profile_not_determined` (0.29.286): Maven. The version depends on a profile whose
  activation cannot be decided from the repository: one activated by the JDK, the
  operating system, a property of the machine that builds, or a file path that cannot be
  followed inside the clone, and since 0.30.4 a `<file>` activator in a profile of an
  imported BOM that is a file of the repository. It is given for what that profile would change and for what
  a default profile beside it sets, because Maven switches a default profile off when
  another profile of the same pom is active.
- `platforms_disagree`: Gradle; more than one platform (or a platform and Spring's
  dependency-management plugin) gives the dependency a version and they do not agree in a
  way that can be settled.
- `not_a_project` (0.29.295): Gradle; the build file is no project's. The settings file
  of its build includes no project in that directory (no `include` names it, the project
  was moved elsewhere with `projectDir`, or `buildFileName` names another file), so Gradle
  never evaluates it. The declarations are kept, with no version.
- `value_not_read`: Gradle; the version is written with a value that is not read. In
  0.29.215 that is an expression too long to be read whole; 0.29.217 adds more cases (see
  its entry above).

Show a value you do not know as written. A dependency that had a version before 0.29.215
can have none after it, with one of these reasons, and the count of findings at a known
version can fall with it.

`coverage.lockfiles_unread.reason` gains `lockfiles_not_reached`, and `last_read_at`
changed meaning; both are described under 0.29.214 below.

## Changes for API clients in 0.29.214

The **`coverage`** object (`GET /api/v1/repos/{id}/vulnerabilities`,
`GET /api/v1/repos/{id}/stats`, `GET /api/v1/repos/stats?ids=`) gains
**`lockfiles_unread`**. It is `null` except when the repository's lockfiles went unread at
the last analysis; then it is an object:

- **`reason`**: `manifest_read_cpu_limit`, `manifest_read_memory_limit`,
  `manifest_read_timed_out`, `manifest_read_failed`, `root_unreadable`, or (0.29.215)
  `lockfiles_not_reached`: the reader was stopped while it read the manifests and never
  began on the lockfiles. Show a value you do not know as written.
- **`last_read_at`**: when the lockfile rows that are stored were read, or `null` when
  none is stored. The key is always sent. (0.29.214 sent the date of the last reading
  that finished since that release, which was `null` for every repository at first and
  could name a date whose lockfiles had since been deleted.)

Show it as a caution beside the coverage state, never in its place. With a date: the
exact versions and transitive dependencies in the answer are as old as that date. With no
date: no lockfile was read, so transitive dependencies are not checked. When the field is
`null`, or absent (an older server), show nothing.

`last_analysis_attempt.reason` can also be one of the four `manifest_read_*` values
(since 0.29.213; the reference listed three).

The SBOM's coverage marker gains `lockfiles_unread_reason` and `lockfiles_last_read_at`
in the same cases.

## Changes for API clients in 0.29.199

`GET /api/v1/repos/{id}/sbom`, both formats, with or without `vulns=1`:

- The document carries a **coverage marker**: CycloneDX `metadata.properties` named
  `aveloxis:coverage:*`, and an SPDX document `comment` that begins
  `aveloxis:coverage:`. It holds the coverage state, whether the dependencies are known,
  a recorded failed analysis attempt's reason, and the counts of failed and carried
  manifests. See [Vulnerabilities and SBOM](../architecture/vulnerability-and-sbom.md),
  "The coverage marker". A consumer that compares documents byte for byte will see the
  new fields.
- With `vulns=1`, a CycloneDX finding whose version is not determined carries the
  property `aveloxis:version_not_determined` = `true`. Its `analysis.state` stays
  `in_triage`, the nearest value the schema has.

## Changes for API clients in 0.29.198

`GET /api/v1/repos/{id}/deps` and its alias `/libyear`:

- **`libyear` can be `null`.** It was a number on every row, and an unknown read as 0,
  which is "up to date". It is now null when it is not known. A client that does
  arithmetic on it must skip nulls. `0` is still a number: at the latest version.
- **`libyear_status`** says why a row has a libyear or lacks one. A row is an unknown when
  `libyear` is null and the status is neither `no_timeline` nor (since 0.30.4) `built_in_repository`.
- **`scope`** on every row: `runtime`, `dev`, `test`, `build`, `optional` or `peer`.
  `dep_type` stays, as stored.
- `version_source` and `version_reason`, where they apply.

`GET /api/v1/repos/{id}/licenses` gains **`left_out`**: the dependencies outside the table
because the registry did not answer for them and nothing gave them a licence. They are
not in the `Unknown` row.

The `upstream_dependencies` snapshot's detail gains **`libyear_unknown`** and
**`dev_libyear_unknown`**: how many dependencies in each split the count and the medians
leave out.

## Changes for API clients in 0.29.197

`GET /api/v1/repos/{id}/vulnerabilities`, `GET /api/v1/repos/{id}/stats` and
`GET /api/v1/repos/stats?ids=` carry a **`coverage`** object: what is known about whether
the repository's dependencies were read and checked. One function decides it for all
three, so they cannot disagree.

- **`state`** is one of nine values, each with one wording (see the reference). It replaces
  any rule a client had for "has this been scanned".
- **`count_blank`**: show the count of findings blank. A 0 there would claim a check that
  did not happen (never scanned and nothing found; or nothing could be sent for
  checking).
- **`clean_result`**: a sentence that says there are no vulnerabilities may be used only
  when this is true.
- **`second_line`**, beside the state: a failed analysis attempt, no dependency inventory
  recorded, or an inventory older than the last attempt.
- The dates (`last_completed_scan_at`, `last_scan_attempt_at`, `analysed_at`), the last
  failed analysis attempt, and the counts of failed and carried manifests and of
  declared dependencies with no inventory row. The list answer adds the manifests' paths.

When the object is **absent** (one of its inputs could not be read; the list answer is
then partial and not cached), show "coverage not known": a count of zero is blank, never
0 and never "not yet scanned"; a non-zero count stays. Treat a `state` you do not know the
same way. On the statistics answers a failed coverage read fails the request, as the
count reads do. The list answer's top-level `scanned_at` keeps its meaning.

## Changes for API clients in 0.29.196

`GET /api/v1/repos/{id}/vulnerabilities`:

- Every finding carries **`class`**: `closed`, `self`, `version_not_determined` or
  `exposure`. The server decides it, by the rule its counts use. Key on it instead of
  working the class out from `resolved_at`, `dependency_kind` and `version_resolution`.
  A later release adds values (a withdrawn advisory); treat a value you do not know as
  its own group and never as exposure.
- An `exposure` finding carries **`evidence`**: `in_use`, `lowest_allowed`,
  `floating_ref` or `not_classified`.
- A `closed` finding that did not close because of a fix carries **`closed_reason`**.
- **`counts.resolved` is no longer "fixed".** It stays the total of closed findings, and
  is now split: `resolved_unlabelled` (closed with no recorded reason: most are resolved in the ordinary sense, and the key also holds closures made before their cause had a reason) and
  `resolved_superseded`, `resolved_version_determined`, `resolved_version_lost`,
  `resolved_version_changed`, `resolved_never_applied`, `resolved_unsendable`, and
  `resolved_other_reason` (closed for a reason this release does not name; never a fix).
  The parts sum to `resolved`. A client that shows "N resolved" should show `resolved_unlabelled`
  and name the others for what they are. 0.30.4 adds `resolved_excluded_as_own` and
  `resolved_no_longer_own` (see above).

## Changes for API clients in 0.29.178

`version_resolution` gains the value `managed`: a Maven dependency declared with no
version, whose version comes from `dependencyManagement` (see the table under the
vulnerabilities answer). Such a dependency was `unpinned` before, with no version in its
purl; its findings at the versionless purl close with `closed_reason` set, and a
dependency row's `current_version` and purl now carry the managed version.

## Changes for API clients in 0.29.177

Dependency rows (the repository's dependency list and libyear answers) and SBOM
components report the version in use where a lockfile determines it, so
`current_version`, the row's purl and `libyear` change at a repository's next analysis
with no change in the repository. A row declared `^4.0.0` and locked at 4.18.2 was
reported at 4.0.0 and is now reported at 4.18.2. The declaration is still in
`requirement`. Vulnerability findings are unaffected.

## Changes for API clients in 0.29.167

The package answers (`/api/v1/packages/...`, the leaderboard and one package's profile) gain
`closed_with_reason`: the findings on the package that closed for a reason other than a fix
(the package's version was worked out, lost or changed, or its purl can no longer be sent to
OSV). Those findings are no longer in any other figure of the answer: `cohort_repos`,
`findings`, `pct_unresolved`, `pct_transitive`, `worst_severity`, `max_cvss`,
`n_advisories` and the lead advisory, nor in the advisory list. A package or an advisory
whose only findings are such closures is no longer listed, and one package's profile then
answers 404.

## Changes for API clients in 0.29.145

`GET /api/v1/repos/{id}/stars`, `/forks` and `/watchers` leave out a metadata
snapshot whose count is unknown (NULL in `repo_info` or its history); before,
the row was returned with the value 0. For `/watchers` this removes rows: the
migrate of 0.29.145 clears the watcher count of every snapshot the GitHub REST
fallback wrote before 0.29.143, which held the repository's star count. A
client that plots the series sees a gap at those dates where it saw a spike.
`/watchers-count` still answers 0 for a latest snapshot whose count is
unknown. Since 0.29.143 a snapshot written by the REST fallback carries the
number of watchers (`subscribers_count`) in `/watchers`; before, it carried
the star count.

## Changes for API clients in 0.29.140

`GET /api/v1/repos/{id}/stats` carries `gone_history`: every stretch during
which the repository did not resolve on its forge, oldest first, each with
`gone_at`, the probe's `status` (404, 410 or 451; absent when unknown), the
`source` that saw it gone and, once it is back, `restored_at` and
`restored_source`. An entry without `restored_at` is the current gone state
(`gone_at` is unchanged). Absent when the repository was never gone. The
field is additive. `ForgeIDChange` (the admin listing and the stats
`forge_id_changes`) gains `observed_private`: whether the listing that last
observed the change was not public; absent when unknown (recorded before
0.29.140, or read by an api started before the migrate added the column — the
readers fall back to the older projection instead of failing the page).
Adopting a change that is not known public moves the id but does not lift a
gone stamp; the admin page's adoption keeps the recorded value (unknown stays
unknown), the CLI records the forge's answer. Until the database is migrated
to 0.29.140 (the api process does not migrate), the adoption route answers
`503` with a message naming the deploy steps and writes nothing. Nothing else
changes.

## Changes for API clients in 0.29.129

`POST /api/v1/admin/users/{userID}/sessions/revoke` with the caller's own
`userID` now answers `403 {"error": "reauthentication_required"}` when the
token's sign-in is older than `web.session_idle_minutes`, exactly as `POST
/api/v1/me/sessions/revoke` has since 0.29.125: ending every session of
one's own account is one sensitive change through every route. Another
account's sessions are ended at any sign-in age, as before.

## Changes for API clients in 0.29.125

A repository request whose URI — with its parameters in the canonical form
the cache keys on — is longer than 2,684 bytes is answered live, with
`Cache-Control: no-store` and no `ETag`, instead of being cached; every
shorter request is cached as before. The bound is what the saved re-warm
list's primary key can hold (PostgreSQL's btree entry limit for an 8 kB
page); no request a browser or the warm script makes comes near it.

## Changes for API clients in 0.29.124

`GET /api/v1/admin/cache`'s `rewarm.saved_requests` is the saved re-warm
list as this process last saved or loaded it: the list has one owner per
database (the first api process to start), and another api process reports
0. `/compare` uses a repository entity's cached `/metric-series` answer only
when that answer's window is the comparison's own; a comparison that
straddles the start of a week (or a month, with `bucket=month`) computes the
entity on its own window, so every series in one answer covers the same
buckets. The answer's shape is unchanged.

## Changes for API clients in 0.29.123

Three administrator routes show the api process's caches, read-only:
`GET /api/v1/admin/cache` (sizes, budgets and counters since the process
started, the re-warm's last pass), `GET /api/v1/admin/cache/repos?sort=`
(the repositories with cached answers, at most 100) and
`GET /api/v1/admin/cache/repos/{repoID}` (each cached answer, current or
why not). A signed-in administrator session only, like every admin route;
the fields are in the reference.

## Changes for API clients in 0.29.121

`/compare` takes each repository entity's series from the repository-page
cache: the series in its answer equals `/api/v1/repos/{repoID}/metric-series`
for the same `metric`, `since`, `until`, `bucket` and `retention_threshold`,
and both are computed once until the repository is collected again.
Organization entities are unchanged. The answer's shape is unchanged.

## Changes for API clients in 0.29.120

Cached answers no longer expire on a timer: an answer is valid until its
repository is collected again, scanned, or changed by a per-repository
repair command that writes it (the leftover-staging drain, `heal-messages`,
`heal-commit-daily`, `dedup-repos`, the mailing-list and Jira drains and
their backfills), or until its window moves. Answers that name contributors
were recomputed every `collection.enrich_interval_minutes` before; a name
the enrichment sweep fills in between collections now shows after the
repository's next collection. Fleet-wide contributor operations — contributor merges (`merge-cntrb-collisions`, `migrate-cntrb-ids`), identity backfills (`backfill-identities`) and the enrichment, search, affiliation and breadth sweeps — show in a repository's cached answers at its next collection. The default window of `/timeseries`, `/contributors/top` and
`/contributions/*` starts two years before the Monday (UTC) that starts
the current week, instead of two years before today, so the window, and the
cached answer, moves once a week rather than daily; a given `since` is used
as given. `/compare`'s per-entity series follow its repositories' collection
state with no age limit.

## Changes for API clients in 0.29.119

`GET /api/v1/repos/{repoID}/metric-series?metric=…` answers one temporal
metric's series for one repository: the body `/compare` answers for
`entities=repo:{repoID}` with the same parameters, served by the
repository-page cache (`ETag`, `304`, valid until the repository is
collected again). aveloxis-gui's repository page draws its metric charts
from it instead of `/compare`, so opening a repository page there no longer
records the repository in the viewer's "Comparisons" group; comparing it on
a comparison page still does. (The built-in GUI's repository page draws no
metric charts.)

**Commit authorship once the daily picture is complete (0.29.137).** For a
repository whose daily commit picture is complete
(`repos.commit_daily_complete_at`, set by a completed walk of its default
branch or by `aveloxis heal-commit-daily`), the commit arms of the
`contributors` and `committers` series read the daily commit table — one row
per repository, UTC day and author email — and a day's author is resolved by
one rule, the one `/contributors/top` applies: the stored identity while it
is live, else the forge's numeric user id, the login, then the house email
rule. A consequence, decided and kept: a day on which two distinct live identities authored commits
under ONE email resolves to one person or to none, where the per-file commit
rows counted two — crediting either would be fabricated identity, and the
table is keyed by email by design. A repository whose picture is not
complete keeps the per-file rows and their stored identities. Such days are
rare (two live identities, one email, one UTC day); a chart can change by
that much when a repository's picture first becomes complete.

## Changes for API clients in 0.29.114

`POST /api/v1/me/sessions/revoke` is never refused by a spent request quota
and is not counted, like `POST /api/v1/auth/logout`: an account at its hourly
or daily limit could not sign out everywhere (it got `429`).

## Changes for API clients in 0.29.113

Sessions (OWASP ASVS 5.0 review, release notes 0.29.113). Three routes:
`GET /api/v1/me/sessions` lists the account's live sessions (browser
sessions, `/auth/token` tokens, the web proxy's tokens; the one presenting
the request is `current`), `POST /api/v1/me/sessions/revoke` ends them
all (the caller's own included — its next request is `401`), and
`POST /api/v1/admin/users/{userID}/sessions/revoke` lets an administrator
end an account's. `POST /api/v1/me/email` now answers `403
{"error": "reauthentication_required"}` when the token's sign-in is older
than `web.session_idle_minutes` (30 by default; every session token — the
SPA's from `/auth/token`, the web proxy's — is judged by the sign-in of the
browser session it was minted from, and one whose browser session has
expired is refused): sign in again and retry. A
browser session of the web GUI idle past that bound is signed out; a
`/auth/token` token is not (it lives its 30 days, and the SPA can keep its
own idle rule). Every answer of the api process's handlers carries
`X-Content-Type-Options: nosniff` and `Strict-Transport-Security` (the
`http_timeout_seconds` 503 is written outside them and carries neither). The
per-IP `429` is logged once a minute per address.

## Changes for API clients in 0.29.110

Stage 4 of the admin-console program (release notes 0.29.110) changes how the
**built-in web GUI** reaches this API, not the API itself: the web process
attaches a Bearer token of the signed-in session to every `/api/` request it
forwards (minted on the session's first such request, held in the web
process, revoked by sign-out, replaced when the API refuses it) and forwards
no cookie. For a client of the web process: `POST /api/v1/auth/logout`
through the web's `/api/` proxy is refused (`403`) — the built-in GUI signs
out through `POST /logout`, which revokes the proxy's token with the session
— and the pages' requests now count against the account's session quotas
(shadow by default). Nothing changes for a client that calls the API with its
own token.

## Changes for API clients in 0.29.109

Stage 3 of the admin-console program (release notes 0.29.109). Each line
gives the new answer and the reason.

- **`GET /api/v1/admin/monitor/queue` accepts `page_size`** (at most 100;
  earlier releases always answered 100), carries `warnings` only when a
  batched read behind the page failed (the rows then show the repository id,
  never a bare slash, and the counts 0 — said, not shown as the truth), and
  answers an absurd `page` with the last addressable (empty) page and a `q`
  longer than any repository name with an empty page and a warning, where
  both were a `500` (an overflowed offset; a trigram scan nothing could
  match).
- **A collection's name is at most 200 characters and a whitespace-only name
  is refused** (`name required`; it was stored as given); **its description
  at most 1,000**; **a `position` outside int4 is a `400`** (`position must
  be between -2147483648 and 2147483647`) where the encoder's refusal was a
  `500`. One rule per text, in the service, so the API and the web console
  refuse alike.
- **`GET /api/v1/admin/capacity/accounts?login=` answers `404`** for an empty
  login or one longer than 255 characters (no forge issues one) without a
  query; the value is trimmed first in both GUIs.
- **A forge-ID adoption `note` is bounded at 1,000 characters** (it was 1,000
  bytes), the unit a form counts.
- **A value the database refuses on an operation that takes no URL** (SQLSTATE
  class 22, such as a NUL byte in a name) answers `400` `a value in the
  request was refused by the database (invalid text, or out of range)` where
  it answered `500`; the URL-taking operations keep their URL sentence.
- **A collection id of 0 or less is a `404`** (`no collection with that id`),
  as it was before the rules moved into the service.
- **The comparison page's "100%" mode is gone** (the built-in GUI draws
  `/api/v1/compare`, raw counts or z-scores); the API's comparison is
  unchanged.

## Changes for API clients in 0.29.100

Stage 1 of the admin-console program (release notes 0.29.100): the administrative rules moved into one service, and
several answers changed with them. Each line gives the new answer and the
reason; the per-route notes below carry the detail.

- **A group that is not the caller's is a `404` on every group route**
  (`/groups/{id}/repos`, `/orgs`, `/pending-adds`, the add, the removal),
  the same answer as for a group that does not exist: a group's existence
  is not disclosed. An administrator's session reads any group; an API
  token only its owner's.
- **A rejected group refuses an add with `409`**; before, the add went
  through and the scan skipped it.
- **Every refusal body on the group, decision, role, removal and forge-ID
  adopt routes is JSON `{"error": "…"}`**; some were plain text. (The
  supply-chain routes' `?group=` refusals — `400` for a group id that is not
  one, `404` for a group that is not the caller's — stay plain text, as the
  reference says.)
- **A paste's lines are each parsed as a repository URL first**: a missing
  scheme is supplied, GitHub, GitLab and any git host are accepted, a line
  that is not a repository URL comes back in `invalid` (`url: why`,
  credentials redacted) and is skipped while the rest go through; a paste
  with no usable line is a `400`. A GitHub deep link into a repository
  (`github.com/o/r/tree/main`, `/issues/…`) is not a repository URL; a GitLab
  path is taken as given, since a GitLab repository may sit at any depth.
- **Collections answer what they hold**: an id that does not exist is a `404`
  on the detail, the copy (which answered `200` and linked nothing), the
  update, the delete and the member-group routes (which answered `200` or
  `500`); a duplicate name is a `409` (it was a `500`).
- **The legacy pending-group approval is gone**: `GET /api/v1/admin/groups/pending`
  and the group decision route `POST /api/v1/admin/groups/{id}/{decision}`
  with its `approve` arm are removed — groups have been born approved
  since v0.27.20 and the migrate converted every pending one; the
  add-requests queue is the approval unit, and its own `approve`/`reject`
  decisions (`POST /api/v1/admin/add-requests/{id}/{decision}`) are
  unchanged. `POST /api/v1/admin/groups/{id}/reject` remains.
- **`POST /api/v1/admin/users/{id}/admin` requires the `admin` field** (`{}`
  used to demote the account); self-demotion is a `400`, no such user a `404`.
- **`POST /api/v1/admin/capacity/contact` requires `contact_email`** (`{}`
  used to clear the address; send `""` to clear).
- **An API token never administers**, whoever owns it (`403` on every
  `/admin/*` route), and never reads as an administrator. A demoted
  administrator's open session is refused by every operation of the service
  at once (privilege is read per operation); the administrative listing
  routes follow within a minute (the API's authorization cache).
- **GitLab groups are enumerated**, by `serve`, by full group path on the
  configured `gitlab.base_url` instance when GitLab API keys exist; an
  organization URL on that instance is registered as a GitLab group and a
  repository URL on it is collected as a GitLab repository, whatever its
  host name says. A GitLab group on another instance (or on any instance
  while `gitlab.base_url` is empty) is refused at the add (`400`) and at the
  decision (`409`), as a GitHub organization off `github.base_url` is. A
  GitLab repository URL on another instance is accepted and stored as a
  generic git repository (collected git-only): its users are another
  server's.
- **A forge ID is a positive decimal integer**: `POST /api/v1/admin/forge-id-changes/{repoID}/adopt`
  refuses anything else with `400` instead of recording it.
- **A collection copy's `group_name` is bounded** like any group name (at
  most 200 characters, `400` JSON past it; the copy created the group
  unbounded before).

## Changes for API clients in 0.29.102

Stage 2 of the admin-console program (release notes 0.29.102) makes the web
GUI safe; two of its changes touch clients of the **web process** (`aveloxis
web`, the OAuth origin aveloxis-gui signs in through):

- **`POST /auth/token` and `POST /logout` (`/auth/logout`) are POST-only.**
  A GET answers `405` and changes nothing. Minting a token and ending a
  session are state changes, and a state change never rides a GET (it was
  prefetchable and linkable). aveloxis-gui sends both as POST from its
  matching release, and its `check-setup.sh` requires 0.29.102.
- **Signing out of the web GUI ends the tokens that sign-in minted.** A
  token from `POST /auth/token` records the browser session it came from;
  `POST /logout` deletes the session and those tokens together (a `401`
  on the next request). A token minted from a session that merely expired
  keeps its own 30-day life, and `POST /api/v1/auth/logout` still ends one
  token on its own.
- **A cross-site `POST` to the web process is refused** (`403`). The
  request's `Origin` (or `Referer`) must be the web host or `web.spa_url`'s
  origin; a browser's `Sec-Fetch-Site: cross-site` is refused. aveloxis-gui
  on its own origin therefore needs `web.spa_url` set to that origin. A
  signed-in HTML form also carries a form token; the two GUI calls do not.
- **Every answer of the web process's handlers carries security headers** (the `http_timeout_seconds` 503 is written outside them): a
  Content-Security-Policy with one script source (`/static/`, which now
  serves the page scripts and Chart.js — no CDN), `frame-ancestors 'none'`,
  `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff` and a
  referrer policy. A page that embeds the web GUI in a frame stops working.

## Changes for API clients in 0.29.99

Stage 1b of the admin-console program (release notes 0.29.99) changed what
these routes answer. Each line gives the new behavior and the reason.

- **An unknown repository id is a `404` on every repository route**
  (`/repos/{id}/...`, the authz route included), before the caller's scope
  is decided. It was a `403` for API tokens and sessions, and whatever the
  handler did for everyone else (`200` with zeros on `/stats`, `500` on
  `/timeseries`). One answer per situation: `404` means no such
  repository, `403` means a known repository outside an API token's groups.
  An id of 0 or less is a `400` (`invalid repo_id`), like a non-integer.
- **A date that does not parse is a `400`** on the Augur metrics
  (`begin_date`, `end_date`), `/timeseries`, `contributions/*`,
  `/contributors/top` and `/contributors/elsewhere`. The value fell back to
  the default before, which hid a client's typo as a default window. The
  body names the parameter and the value (`invalid since "x": want
  YYYY-MM-DD`). Such a request is never served from the repository-page
  cache and never answered `304`.
- **Augur's `end_date` includes its day**, and the default window is the
  year before today through today (UTC days). The commit metrics
  (`committers`, `code-changes`, `code-changes-lines`, the commit half of
  `contributors-new`) count by the UTC day of the author timestamp, the
  same day `/timeseries` and `/compare` use, instead of the author's local
  date; a commit whose author date could not be parsed is not counted
  (it never was by `/timeseries`). The `date` of a bucket is the UTC
  midnight that starts it, serialized in UTC.
- **Empty lists are `[]`**, never `null`, at every depth of every answer.
- **The Augur catalog is scoped for API tokens**: `/repos`,
  `/repo-groups` (only groups holding one of the token's repositories),
  `/repo-groups/{id}/repos`, `/owner/{owner}/repo/{repo}`,
  `/rg-name/{name}` and `/rg-name/{name}/repo-name/{repo}` answer within
  the token's groups. A name that exists only outside the scope is the
  structured `403` naming the repository; a name that exists nowhere is
  `404`. With a name on two forges the GitHub repository is picked, then
  the lower id. The repository name of the group lookup now matches
  without regard to letter case, like the owner lookup. Sessions,
  administrators and callers without an identity keep the whole catalog.
- **`/watchers` returns the snapshot history** (one row per metadata
  snapshot), like `/stars` and `/forks`; rows keep the `watchers` key.
  Since 0.29.145 all three leave out a snapshot whose count is unknown.
- **`/repos/stats?ids=` refuses an entry that is not a repository id**
  with a `400` (it skipped the entry before), and its rows carry
  `archived`, `forked_from`, `last_activity_at` and `forge_id_changes` as
  the single-repository endpoint does: both are one reader now.
- **The searches match `%` and `_` literally** (`/repos/search`, the
  entity search's owner match, the monitor's queue search); they acted as
  SQL wildcards.

## Endpoints

### Health Check

```
GET /api/v1/health
```

Returns the server status and version.

```json
{"status": "ok", "version": "0.29.73"}
```

`version` is the running binary's.

### Public fleet stats

```
GET /api/v1/public/stats
```

Public (no token required, like `/health`) — the landing page's
fleet-scale numbers. `repos` is the TOTAL repository count in the
catalog (v0.27.68: archived repos included — they carry full
collected history and analysis, and the number should agree with the
monitor's queue view). v0.27.77 adds `commits`, `issues`, and `prs`
(sums of the collection queue's cached cumulative per-repo gathered
totals — never a live scan of the data tables) and `contributors`
(the contributor catalog count). Served from a 60-second cache that
keeps the last good values if the database hiccups. Still subject to
the per-IP rate limiter. The fields are in the [reference](../api/reference.rst) (`publicFleetStats`).

### Repository Statistics

```
GET /api/v1/repos/{repoID}/stats
```

Returns gathered (collected totals) vs metadata (API-reported totals) for a single repo. An id no repository has is a `404` (since 0.29.99; see "Changes for API clients"). The fields are in the [reference](../api/reference.rst) (`repositoryStats`). What the counts mean:

- **Gathered** counts are the collection queue's cached cumulative
  totals, as of the repo's last completed collection cycle (v0.27.85 —
  the same source and freshness as the monitor, group, and collection
  listings; previously three live `COUNT(*)` aggregates that cost
  ~23,500 buffer pages per call on a large repo).
- **Metadata** counts come from the most recent `repo_info` snapshot (GitHub GraphQL / GitLab API totals).
- **Vulnerabilities** come from OSV.dev vulnerability scanning.
- **forked_from** (v0.27.79, omitted when empty) is the upstream
  `owner/name` when the repository is a fork — captured from the forge
  on every Phase 0 cycle since v0.27.78. The literal
  `(unknown upstream)` means the forge reports fork status but the
  upstream was deleted or is inaccessible. Drives the repo page's
  "Forked from X" chip.
- **forge_id_changes** (v0.29.62, omitted when empty) lists the forge-ID
  changes the operator adopted with `aveloxis adopt-forge-id` or the admin
  approvals page's Adopt button: the
  upstream repository was deleted and re-created under the same URL, and
  the new one was treated as a continuation, so this row holds data from
  both. Each entry carries `old_forge_id`, `new_forge_id`,
  `forge_created_at` (when the forge created the new repository; omitted
  when unknown), `first_observed_at`, `adopted_at`, `adopted_by` and an
  optional `note`. Pending (observed, not adopted) changes are not listed.
  The repo page shows one notice per entry. Single-repo endpoint only.

### Forge-ID changes (admin, v0.29.63)

```
GET  /api/v1/admin/forge-id-changes?pending=1
POST /api/v1/admin/forge-id-changes/{repoID}/adopt
```

A repository deleted and re-created upstream under the same URL gets a new
forge ID. The org scan records the change as pending (it never changes the
repository row itself). `GET` lists the recorded changes: `repo_id`,
`repo_git`, `old_forge_id`, `new_forge_id`, `forge_created_at` (the new
repository's creation date, when the scan listed it), `first_observed_at`,
`last_observed_at`, and for adopted ones `adopted_at`, `adopted_by`, `note`.
A pending change whose old ID is no longer the one the repository stores
is `superseded`: it stays in the full list as history and can no longer be
adopted. `pending=1` lists only the
adoptable changes; the full list orders adoptable, superseded, then adopted.

`POST …/adopt` treats the new repository as a continuation: it moves the
stored forge ID to the one the scan observed and records the admin's login.
The JSON body names the change, since a repository can have more than one:
`{"old_forge_id": "…", "new_forge_id": "…", "note": "…"}` (the note is
optional, at most 1,000 bytes). Answers `400` without both IDs, `404` when
no unadopted change with that pair is recorded, and `409` when the change is
superseded (nothing is written). The api
process holds no forge API keys, so this adopts the recorded observation;
`aveloxis adopt-forge-id` asks the forge live. Both require an admin Bearer
session.

### API tokens (admin, v0.29.82)

```
GET  /api/v1/admin/api-tokens
POST /api/v1/admin/api-tokens
POST /api/v1/admin/api-tokens/{tokenID}/revoke
GET  /api/v1/admin/api-token-settings
POST /api/v1/admin/api-token-settings
```

Operator-issued API tokens for people who need more than the per-IP limit
(see "Rate limits" below). A token belongs to an existing account and
authenticates as that account, with its repository scope; it is counted
against its own hourly and daily allowances instead of the per-IP limit.

- `GET /api/v1/admin/api-tokens` lists every granted token, newest first
  (its owner, label, who granted it and when, expiry, allowances, last use
  and revocation; the fields are in the reference, `apiTokens`), plus the
  current `settings`. It never carries a token or its hash: only the hash
  is stored.
- `POST /api/v1/admin/api-tokens` grants one. Body:
  `{"user_id": 12, "label": "who or what it is for", "lifetime_days": 30,
  "rate_limit_per_hour": 1000, "rate_limit_per_day": 10000}`; the last
  three are optional and default to the current settings. Answers `201` with the token (`"token":
  "avx_…"`), shown this once and sent `no-store`. `400` for a missing or
  unknown `user_id`, an empty `label` or one over 200 characters, a
  lifetime that is not 1 to 365 days, or an allowance that is not a
  positive number. A token's allowances are fixed when it is granted.
- `POST …/{tokenID}/revoke` revokes a token: it stops working on its next
  call to any api process (every call with an API token rechecks it, one
  indexed lookup). Revoking a revoked token is a no-op; `404` for an
  unknown id.
- `GET`/`POST /api/v1/admin/api-token-settings` read and change the
  defaults the grant offers: `{"default_rate_limit_per_hour": 1000,
  "default_rate_limit_per_day": 10000, "default_lifetime_days": 30}` (the
  allowances positive, the lifetime 1 to 365 days; the values shown are
  the initial defaults since v0.29.89). The allowances are the
  `token_requests_per_hour` and `token_requests_per_day` quotas (the same
  values the Capacity page shows); one that `aveloxis.json` sets is
  refused with `409`. An omitted daily value is left unchanged.

All five require an admin **signed-in session**: an API token, even one
granted to an administrator, is refused (`403`) on every admin route — a
token works as its owner for data, never to administer — and, since
v0.29.86, never as an administrator for data either: it reads only the
repositories in its owner's groups, like any account's (see "Shared
links" below for what a token gets outside them). Grants, revocations
and changed defaults are logged with who did them; a refused token is
logged once a minute per address, and a token over an allowance once per
window, never with the token itself.

### Capacity (admin, v0.29.89)

```
GET  /api/v1/admin/capacity
GET  /api/v1/admin/capacity/largest
POST /api/v1/admin/capacity/quotas/{name}
POST /api/v1/admin/capacity/contact
GET  /api/v1/admin/capacity/accounts?login=…  (or ?user_id=…)
POST /api/v1/admin/capacity/accounts/{userID}
POST /api/v1/admin/capacity/signup-allowlist
POST /api/v1/admin/capacity/signup-allowlist/remove
```

The fair-use quotas (see "Rate limits" below and the `capacity` section
of the configuration guide), for aveloxis-gui's Capacity page.
Administrator sessions only, like the token routes.

- `GET /api/v1/admin/capacity` answers every quota as applied (its value,
  mode — `enforce`, `shadow` or `off` — and `source`, the `aveloxis.json`
  word, with `editable` for the ones this route may change), the contact
  address refusals name, sign-ups per UTC day over the last 30 days, the
  sign-up allowlist, the accounts with their own values, and the busiest
  accounts today by saved session requests (at most 25). The fields are in
  the reference (`capacityOverview`).
- `GET …/capacity/largest` lists the accounts with the most repositories
  in their groups (at most 25). It reads every group link, so the page
  loads it only when asked.
- `POST …/capacity/quotas/{name}` `{"allowed": 5000, "mode": "enforce"}`
  saves one quota; the api processes apply it within a minute. `409` when
  `aveloxis.json` sets the quota (DEFAULT, SHADOW or OFF), `404` for an
  unknown name, `400` for a value that is not positive or an unknown mode.
- `POST …/capacity/contact` `{"contact_email": "…"}` (the field is
  required since 0.29.100: `{}` used to clear the address) sets the address
  every refusal invites a heavy user to write to (empty: none offered).
- `GET …/capacity/accounts?login=…` (or `?user_id=…`) reads one account:
  its `user_id`, `login`, `provider` (the forge of its last sign-in) and
  `gitlab_host`, its `override`, its `repos` (`used`, `allowed`, `mode`,
  `exempt`) and its `requests_today`. `404` for no such account, `400` for a
  `user_id` that is not a positive integer in range. A login that more than
  one account has apart from letter case answers `409` with `candidates`
  (each `user_id`, `login`, `provider`, `gitlab_host`): open the right one by
  `?user_id=`.
- `POST …/capacity/accounts/{userID}` `{"repos_allowed": 5000,
  "requests_per_hour": null, "requests_per_day": 20000,
  "links_per_day": null, "note": "lab course, through May"}` raises or lowers one account's values (`null`:
  the quota's value; all `null` and no note removes the override).
- `POST …/capacity/signup-allowlist` `{"cidr": "192.0.2.0/24", "note":
  "…"}` exempts a network from the sign-up quota (an organization behind
  one address); `…/remove` `{"cidr": …}` removes it (`404` when it is not
  listed). Networks are stored normalised.

Every change is logged with who made it.

### Batch Statistics

```
GET /api/v1/repos/stats?ids=1,2,3,42
```

Returns stats for multiple repos in one call. Response is a map keyed by repo ID. Since 0.29.99 the single-repository endpoint and this one are the same reader: every row carries every field the single endpoint does (`archived`, `forked_from`, `last_activity_at`, `forge_id_changes` included), and an `ids` entry that is not a positive integer is a `400` instead of being skipped, and an id no repository has is left out of the answer (it was a row of zeros).

Since v0.28.7 the batch rows carry the same `gone_at` and
`metadata_as_of` fields as the single-repo endpoint (and, since
v0.29.70, `unavailable_reason` and `unavailable_url`), and requested ids
with no collection-queue row (the prelim-dequeued "gone" cohort) fall
back to live gathered counts instead of serving zeros — the two
endpoints can no longer disagree about a vanished repository. The
fallback runs only for that rare queueless subset; every tracked repo
stays on the cached queue counts.

Since v0.28.10 the id list is capped at **500 per request** (requests
above the cap get a 400) — the queueless fallback makes per-id cost
non-trivial for gone repos, so the batch stays bounded. Every real
consumer (monitor at 200/page, group pages at 100/page) sits well
under the cap.

### Time Series

```
GET /api/v1/repos/{repoID}/timeseries
GET /api/v1/repos/{repoID}/timeseries?since=2024-01-01
```

Returns weekly aggregated counts for commits, PRs opened, PRs merged, and issues.

Every commit window on this API — this series, `/contributors/top`, `/contributions/*`, `/compare` — ends no later than the latest plausible commit time, two UTC days after now, and starts no earlier than the earliest, 1970-01-02, whatever `since` and `until` say. An author timestamp is an absolute instant, so only a wrong committer clock can place one in the future (the margin is a day of skew rounded to a day-aligned edge), and a Unix clock cannot place one before the epoch, which is what an unset clock stamps. Repositories carry the occasional author date in 2080 or 1970, and such a date must not stretch a window. The rows stay stored; only the windows are bounded.

`since` (default: two years before the Monday, UTC, that starts the current
week; two years before today until 0.29.120) and `until` (default: the latest plausible
commit time; the last day of the window, inclusive) are `YYYY-MM-DD`; a value
that does not parse is a `400` (since 0.29.99). The fields are in the [reference](../api/reference.rst) (`repositoryTimeSeries`).

Weeks are Monday-aligned via PostgreSQL `date_trunc('week', timestamp)`. Queries use indexed timestamp columns for fast responses even on large databases.

### Metric series (v0.29.119)

```
GET /api/v1/repos/{repoID}/metric-series?metric=burstiness
GET /api/v1/repos/{repoID}/metric-series?metric=contributor_retention&bucket=month&retention_threshold=4
```

One temporal metric (see [Comparison analytics](#comparison-analytics-v0272)
and `docs/guide/metrics.md`) for one repository. The parameters, the window
rules and the body are `/compare`'s for `entities=repo:{repoID}`; the
difference is the cache: the answer carries an `ETag`, a repeat is
`X-Cache: hit`, and it stays valid until the repository's collection state
changes or its window moves (the default window moves each Monday, UTC, for
`bucket=week`, and on the 1st for `bucket=month`), where `/compare` caches
whole answers for 60 seconds per caller.
Nothing is recorded in the caller's "Comparisons" group. The fields are in
the [reference](../api/reference.rst) (`repositoryMetricSeries`).

### Dependency Licenses

```
GET /api/v1/repos/{repoID}/licenses
```

Returns a summary of dependency licenses with counts and OSI compliance status, in an envelope that says whether the repository has been scanned at all (see "Vulnerabilities and home tab" below). The fields are in the [reference](../api/reference.rst) (`repositoryLicenses`).

`license` is the table's row key: the license normalized to canonical SPDX, with the operands of `OR` and `AND` in a fixed order, so `MIT OR Apache-2.0`, `Apache-2.0 OR MIT` and `MIT/Apache-2.0` are one row (since v0.29.67). `is_osi` follows the SPDX license list's `isOsiApproved` (the list is embedded; no network): an `OR` is approved when any option is, an `AND` when every term is, and `X WITH exception` follows `X`. `Unknown` and free text are never approved, including an `OR` with free text in one option (`MIT OR proprietary` is not an expression); a `LicenseRef-` option counts as recognized.

| Parameter | Values | Default | Description |
|---|---|---|---|
| `scope` | `all`, `runtime` | `all` | v0.27.46: `runtime` filters to runtime-scope dependencies — the license-compliance-relevant set (dev/test/build/optional/peer tooling excluded). Unclassified deps count as runtime. The envelope echoes the effective `scope`. The GUI defaults its VIEW to runtime with an All toggle. |

### Repository Search

```
GET /api/v1/repos/search?q=augur
```

Case-insensitive search across repo name, owner, and URL. Returns up to 20 matches (id, owner, name); `[]` when nothing matches. `%` and `_` in the query match themselves (since 0.29.99). Used by the comparison page's autocomplete search. The fields are in the [reference](../api/reference.rst) (`repositorySearch`).

### SBOM Download

```
GET /api/v1/repos/{repoID}/sbom?format=cyclonedx
GET /api/v1/repos/{repoID}/sbom?format=spdx
```

Generates and downloads a Software Bill of Materials in CycloneDX 1.7 (1.5 until v0.29.67) or SPDX 2.3 JSON format. The SBOM is generated on-the-fly from collected dependency data.

Since v0.27.134, repositories with C2 lockfile data (`collection.vuln_scan_transitive` enabled) get the **real dependency graph**: lockfile transitives join the component/package list, CycloneDX's `dependencies` array carries actual parent→child links from the stored edges (root → direct set; parents → their children; unreachable packages stay leaves), and SPDX gains the matching package→package `DEPENDS_ON` relationships. Repositories without C2 data keep the flat pre-v0.27.134 shape byte-identical.

| Parameter | Values | Default | Description |
|---|---|---|---|
| `format` | `cyclonedx`, `spdx` | `cyclonedx` | SBOM format |
| `scope` | `all`, `runtime` | `all` | v0.27.46: `runtime` filters components to runtime-scope dependencies (the shipped surface). The default full document carries every scope, distinguished per-component — CycloneDX via the component `scope` field (required/optional/excluded), SPDX via typed dependency relationships (`DEV_DEPENDENCY_OF`, `TEST_DEPENDENCY_OF`, `BUILD_DEPENDENCY_OF`, `OPTIONAL_DEPENDENCY_OF`, `PROVIDED_DEPENDENCY_OF` for npm peers). Filtered downloads gain a `-runtime` filename marker. |
| `vulns` | `1` | absent | Annotate with the repo's CURRENT (unresolved) findings. CycloneDX: native `vulnerabilities` array (`affects.ref` = component purl). SPDX (v0.27.46 — previously a 400): package-level `externalRefs` with `referenceCategory: SECURITY`, `referenceType: advisory` linking each finding's OSV advisory — the SPDX 2.3-conformant vehicle. Filenames gain `-with-vulns`. |

Returns JSON with `Content-Disposition: attachment` header for download.

### Traffic (v0.29.118)

```
GET /api/v1/repos/{repoID}/traffic
```

Returns everything Aveloxis stored from the forge's traffic and statistics APIs for the repository, in one answer, without paging or date parameters. GitHub keeps traffic for 14 days only; Aveloxis keeps every read, so this history grows by about 730 daily rows a year.

```jsonc
{
  "repo_id": 42,
  "clones": [
    {"date": "2026-10-05", "count": 2, "uniques": 1},
    {"date": "2026-10-06", "count": 0, "uniques": 0}
    /* ... one row per stored day */
  ],
  "views": [
    {"date": "2026-10-05", "count": 5, "uniques": 3}
    /* ... */
  ],
  "windows": [
    {"kind": "clones", "start": "2026-10-05", "end": "2026-10-18", "uniques": 2},
    {"kind": "views", "start": "2026-10-05", "end": "2026-10-18", "uniques": 11}
  ],
  "weeks": [
    {"kind": "views", "week_start": "2026-10-05", "uniques": 8}
  ],
  "snapshot_date": "2026-10-19",
  "paths": [
    {"path": "/acme/widget", "title": "acme/widget", "count": 41, "uniques": 9}
  ],
  "referrers": [
    {"referrer": "github.com", "count": 20, "uniques": 5}
  ]
}
```

| Field | Meaning |
|---|---|
| `repo_id` | The repository. |
| `clones`, `views` | One row per stored UTC day: `date` (`YYYY-MM-DD`), `count` (clones or views that day) and `uniques` (distinct cloners or visitors that day; `null` when the forge does not count them, which today is GitLab's clones). |
| `windows` | One row per kind (`views` or `clones`) for each successful read: `kind`, `start` and `end` (the first and last day of the read's 14 daily buckets, both included) and `uniques`, GitHub's distinct visitors or cloners over that window. |
| `weeks` | Complete Monday-to-Sunday weeks inside a read's window: `kind`, `week_start` (the Monday) and `uniques`. A partial first or last week is never stored. |
| `snapshot_date` | The latest UTC collection date that stored a top path or referrer; `null` when none was ever stored. |
| `paths` | That date's top paths: `path`, `title`, `count` (views over GitHub's 14-day period) and `uniques`. |
| `referrers` | That date's top referring sites: `referrer`, `count` and `uniques`. |

How to read it:

- **Zeros are observations.** Every daily bucket GitHub returns, and every day of GitLab's 30-day period, is stored, zeros included, so a day with a row of `0` was read and had no traffic, and a day without a row was not read (a missed or failed collection). A repository with no rows at all is one Aveloxis cannot read.
- **No totals are stored.** A period's clones or views are the sum of its daily rows. Distinct visitors and cloners cannot be summed, so they exist only for the windows (`windows[].uniques`) and complete weeks (`weeks[].uniques`), as GitHub computed them.
- **The latest read wins.** GitHub can still revise its newest day; each day, window and week holds the figures of the latest read that returned it. The path and referrer snapshot of a date is replaced as a whole by a later read on that date; `paths` and `referrers` always come from the one `snapshot_date`, so an empty referrer list on that date answers `[]`, never an older date's referrers.
- **Order.** Days, windows and weeks are in date order (then kind); paths and referrers by `count`, then `uniques`, descending, as GitHub lists its top 10.
- **No traffic.** A repository whose collection key cannot read its forge's traffic answers empty arrays and `"snapshot_date": null`. GitHub serves traffic only to a key with push access (classic token) or the "Administration" repository permission set to read (fine-grained token). A GitLab repository answers its daily HTTP clone and pull counts (30 days, `GET /projects/:id/statistics`, Reporter role or higher) in `clones` with `uniques` null, and empty `views`, `windows`, `weeks`, `paths` and `referrers` with `"snapshot_date": null`, because GitLab has no API for page views, popular paths, referrers or unique visitors and cloners. An id with no repository answers the same to an unscoped caller (an administrator's session, or an anonymous call where `api.require_auth` is off or from an exempt network); any other session, and an API token, gets `403`.

Reading it from a script with an [API token](#authentication-getting-an-api-token): the token reads the repositories in its owner's groups, so add the repositories to one of the owner's groups first. A repository outside them is refused with `403 repo_out_of_scope` and a body that says how to add it.

```bash
SITE=aveloxis.example.org
curl -H "Authorization: Bearer $AVELOXIS_API_TOKEN" \
     "https://$SITE/api/v1/repos/42/traffic"
```

The answer is response-cached like the repository's other pages (send its `ETag` back as `If-None-Match` for a `304`); every traffic write moves the repository's cache state, so a new read is served after the next collection.

### Contributor identities in a window

```
GET /api/v1/repos/{repoID}/contributions/identities
GET /api/v1/repos/{repoID}/contributions/identities?since=2024-01-01
GET /api/v1/repos/{repoID}/contributions/identities?since=2024-01-01&until=2024-12-31
```

Returns every distinct contributor who made any kind of contribution to the repo in the requested window. The result is one row per person, suitable for rendering a roster or building an affiliation chart against a derived per-person grouping.

| Parameter | Type | Default | Description |
|---|---|---|---|
| `since` | date (YYYY-MM-DD) | two years before the Monday (UTC) that starts the current week | Window lower bound (inclusive) |
| `until` | date (YYYY-MM-DD) | unbounded (now) | Window upper bound (inclusive — see note below) |

The `until` date is treated as **inclusive** of the entire calendar day — the server shifts it by +1 day before comparing against the half-open `< upper` SQL filter, so passing `until=2024-12-31` captures everything through `2024-12-31T23:59:59.999Z`.

A date that does not parse as `YYYY-MM-DD` is a `400` naming the parameter (since 0.29.99; it fell back to the default before, which hid a client's typo as a default window), and so is `since >= until`.

One row per person: the identity (`cntrb_id`, `login`, `full_name`, `email`, `profile_company`, `location`) and the activity classification below. `login`, here and on every route that returns a contributor, is the display login: the first non-empty of the contributor's first-seen login, its current GitHub login and its GitLab username, and `""` when it has none. The fields are in the [reference](../api/reference.rst) (`repositoryContributorIdentities`).

All string fields are normalized server-side: `""` represents "no value recorded" (no per-field null handling needed on the client). Ordering is by `login NULLS LAST, full_name NULLS LAST` so unidentifiable contributors sort to the bottom of the roster.

**Activity classification fields** (v0.27.57, GitHub only — GitLab has no
equivalent of `restrictedContributionsCount`, so gl-side contributors keep
an empty `activity_class`): sourced from GitHub's GraphQL
`contributionsCollection` over the trailing year and refreshed by a
scheduler sweep on the breadth cooldown cadence.

| `activity_class` | Meaning |
|---|---|
| `public-active` | Public contributions > 0 in the trailing year. |
| `private-active` | Zero public, but the user disclosed private activity (`restricted_contribs_year` > 0 — the profile's "N contributions in private repositories"). |
| `dormant` | Nothing observable this year; `last_contribution_year` shows when they were last active. |
| `no-observable-activity` | Nothing, ever. Render this honestly — GitHub deliberately makes truly-inactive indistinguishable from active-only-in-private with disclosure off. |
| `""` | Never checked yet, GitLab-side contributor, or the account was deleted/renamed at check time. |

`public_contribs_year` is derived as calendar-total minus restricted
(the calendar includes disclosed private contributions).

**What counts as a contribution** (all in one window via the unified messages table and the standard work-tracking tables):

| Kind | Source table | Time column |
|---|---|---|
| Commit authorship | `aveloxis_data.commits` | `cmt_author_timestamp` |
| Issue opened | `aveloxis_data.issues` (`reporter_id`) | `created_at` |
| Issue closed | `aveloxis_data.issues` (`closed_by_id`) | `closed_at` |
| Issue event (label / assignment / reference) | `aveloxis_data.issue_events` | `created_at` |
| PR opened | `aveloxis_data.pull_requests` (`author_id`) | `created_at` |
| PR review submitted | `aveloxis_data.pull_request_reviews` | `submitted_at` |
| Merge request approved (GitLab, where approving is its own act and not a review; approvals that still stand) | `aveloxis_data.pull_request_approvals` | `approved_at` |
| PR event | `aveloxis_data.pull_request_events` | `created_at` |
| Any message (issue comment, PR conversation comment, inline review comment body) | `aveloxis_data.messages` | `msg_timestamp` |

Per the "Unified message architecture" contract, all three text-contribution kinds live in `messages` with `cntrb_id` as the author — one filter covers them all.

**What's intentionally not counted**:

- **Assignees and reviewers** who never actually *did* anything — being asked to review isn't a contribution. They show up in `*_assignees` / `*_reviewers` tables but aren't surfaced here.
- **Commits whose `cmt_ght_author_id` is NULL** — these are commits aveloxis hasn't been able to resolve to a contributor row (private email, or the search-resolve background ticker hasn't reached them yet). They don't have a `cntrb_id` to return. The number of such commits in a given window is queryable via the metric endpoints (`/code-changes`) and the gap is closed over time by the v0.19.2 search-resolve work.
- **`contributor_repo` rows from the breadth worker** — those represent "this person was active *anywhere* on the repo at some point" but the time semantics are different (collection-cycle timestamp, not when the contribution happened), so they don't belong in a contribution-window query.
- **Soft-deleted contributors** (`cntrb_deleted != 0`) — the v0.20.2 logical-merge path marks loser rows when a rename was detected. Filtering them out is the contract; merged identities surface only under the winning `cntrb_id`.

### Affiliation breakdown for the same window

```
GET /api/v1/repos/{repoID}/contributions/affiliations
GET /api/v1/repos/{repoID}/contributions/affiliations?since=2024-01-01&until=2024-12-31
```

Returns the count of **distinct contributors** per affiliation, using the same window and the same contribution-kind definition as `/contributions/identities`. The two endpoints share a single SQL CTE on the server so the two responses can never disagree on which people are in scope — a sum across this endpoint's `contributor_count` values equals the row count of `/contributions/identities`.

Same `since` / `until` parameters as the identities endpoint; same behavior on malformed input and `since >= until`.

One row per affiliation with its distinct-contributor count. The fields are in the [reference](../api/reference.rst) (`repositoryContributorAffiliations`).

Ordered by `contributor_count DESC` then `affiliation ASC`. The `(unknown)` bucket is included rather than hidden so callers can decide whether to surface unaffiliated contributors (often the right call on community projects) or omit them.

**Affiliation derivation priority** (applied per-contributor):

1. **`contributor_affiliations[domain_of(cntrb_canonical)]`** — the curated email-domain → org map maintained by aveloxis's `PopulateAffiliations` background task. This is the most reliable signal because it covers people whose GitHub/GitLab profile is blank but whose verified email domain is well-known (e.g. `@redhat.com` → "RedHat").
2. **`cntrb_company`** — what the user typed into their GitHub or GitLab profile. Freeform text; often blank, sometimes "@org" (the GitHub `@`-mention reference style — aveloxis strips the leading `@` before using it as an affiliation label).
3. **`(unknown)`** — fallback bucket for contributors with neither a domain-mapped canonical email nor a profile company string.

The derivation priority is deliberate: the curated domain map is updated by a background task that watches observed contributor data, while the profile field is freeform and easily stale ("Self-employed", "Earth", typos of well-known company names, etc.). When both are present the domain-mapped value wins because it's more likely to be canonical.

### Tweaks you can make on the client side

- **Narrow to creative work only**: this endpoint includes everything. To exclude event-only activity (labels, references) post-process the identities list against another endpoint that's restricted to commits/PRs/issues only, or filter on the client.
- **Group of repos**: the two endpoints are per-repo. For an org-wide rollup, call them for each repo in the group and merge the responses (the `cntrb_id` column is stable across repos so dedup is trivial).
- **Hide the `(unknown)` bucket**: filter on the client. The server returns it so the math reconciles with `/contributions/identities`.
- **Different windows**: `?since=YYYY-MM-DD` and `?until=YYYY-MM-DD` are both accepted independently. Omit `until` for "everything since `since`".

### Top contributors, ranked (v0.27.61)

```
GET /api/v1/repos/{repoID}/contributors/top
GET /api/v1/repos/{repoID}/contributors/top?since=2024-01-01&until=2024-12-31&limit=20
```

The ranked "who does the work here" table behind the repo page's Top
contributors card. Same `since`/`until` window semantics as the
`/contributions/*` endpoints (default: from two years before the Monday,
UTC, that starts the current week; `until` is inclusive); `limit` defaults to 20 and is capped at 100.

**Commit counts once the daily picture is complete (0.29.137 documents the
rule this endpoint has applied since the daily commit table existed).** The
commits column reads the daily commit table when the repository's picture
is complete, resolving each day's author by the rule the paragraph on
`/metric-series` above describes, and keeps that endpoint's consequence: a
day on which two distinct live identities authored commits under one
email credits one of them or neither, never both.

**Caching (since 0.29.71; 0.29.73).** With `api.response_cache_mb` set, a
repository's own GET answers (this endpoint, `/timeseries`, `/licenses`,
`/deps`, `/libyear`, `/scancode-*`, `/vulnerabilities`, `/scorecard`,
`/traffic`, `/sbom`, `/metric-series` and `/contributions/*`) are reused until the repository is collected
again or scanned; with it unset (the default) only this endpoint and
`/timeseries` are, up to 1,000 answers, and `/metric-series`, up to another
1,000. No answer
expires on a timer (since 0.29.120; answers that name contributors were
recomputed every `collection.enrich_interval_minutes` before): a name
filled in between collections shows after the repository's next
collection, and an answer whose window starts from the current date is
recomputed when its window moves, once a week for the defaults. These answers carry an
`ETag` (weak for answers that depend only on the repository's state); a
request whose `If-None-Match` names the current one gets
`304 Not Modified`. A response served from the cache carries `X-Cache: hit`.
Each entity's series on `/compare` is reused inside the response, and only a
whole-response hit (below) carries the header. Shareable answers carry
`Cache-Control: no-cache` with a weak `ETag`, so a client revalidates every
time and gets a 304 when nothing changed. An answer that depends on who
asks — the per-user routes, every `401`/`403`, and a response that just
added the repository to the caller's group — carries
`Cache-Control: private, no-store` and is never cached by anything.

A cacheable answer is computed once for everyone asking at the same time,
and (since 0.29.137) the computation outlives the caller that started it:
a client that disconnects mid-way — a front end whose read timeout is
shorter than `http_timeout_seconds`, a closed tab — no longer discards the
work, the answer is stored for the next caller, bounded by
`http_timeout_seconds` like the request itself. A warm run that gets a
`503` on a heavy chart therefore finds the answer stored on its next pass,
provided the computation finishes within that bound (a computation the
bound ends is logged; see Troubleshooting, "Charts or pages time out").

`GET /api/v1/authz/repos/{repoID}` (0.29.73) returns `204` when the caller
may read that repository, otherwise the same `401`/`403` the data endpoints
return. It returns no data.

`?bots=hide` (v0.27.69; widened v0.28.1 and v0.29.70) filters automation
identities by four markers: the non-human account types
`gh_type IN ('Bot', 'ProgrammaticAccessBot', 'Organization')`
(GitHub App accounts like `dependabot[bot]`; fine-grained-PAT
actors; org accounts acting as contributors — the codecov shape,
whose enriched row is typed Organization), the `[bot]` login
suffix, a login ending in `bot` (so `-bot`, `-robot` and
separator-less names such as `pytorchmergebot`; digits may follow —
the `k8s-ci-robot` class, which GitHub types as a regular User,
verified live), and the curated system-account list (actions-user,
web-flow, ghost, codecov, codecov-io, codecov-commenter — machine
accounts GitHub types as plain User). `Mannequin` rows are
deliberately NOT hidden: mannequins are import placeholders
standing in for unmatched humans, not automation. Logins ending in a
surname that ends in `bot` (abbot, barbot, cabot, chabot, jabot, rabot,
talbot) stay visible. Deliberately
broader than the `contributor_retention` metric's bot exclusion,
which is pinned to 8Knot parity; this one is a display filter. The same parameter works
on `/contributors/elsewhere` so the two surfaces stay consistent. Requires the
same repo scope as every other per-repo endpoint. This endpoint's answers
are cached as the caching paragraph above describes; `/contributors/elsewhere`
reads other repositories' activity and keeps a 60-second cache.

The answer echoes the window and the limit and ranks the contributors with their per-kind counts and a total. The fields are in the [reference](../api/reference.rst) (`repositoryTopContributors`).

What counts, per column: `commits` = DISTINCT commit hashes authored
(windowed on the commit's author timestamp); `issues` = issues opened;
`prs` = pull requests opened; `reviews` = PR reviews submitted, and on
GitLab the merge request approvals that still stand;
`comments` = unified messages (issue comments + PR conversation +
inline review comments). `total` is the sum and the ranking key.

Issue/PR **events** (labels, assignments, closes) deliberately do NOT
count here even though they DO count for cohort membership in
`/contributions/identities` — this endpoint ranks creative/review
work; the identities endpoint enumerates everyone who touched the
repo at all. `activity_class` is the v0.27.57 classification (empty =
never checked, GitLab-side, or — since v0.27.81 — an account whose
activity query exceeds GitHub's per-query resource budget even when
fetched alone; those accounts are stamped checked without a class so
they stop re-claiming). Commits whose author was never resolved
to a contributor identity are excluded — there is no identity to rank.

### Where else are these contributors active? (v0.27.64)

```
GET /api/v1/repos/{repoID}/contributors/elsewhere
GET /api/v1/repos/{repoID}/contributors/elsewhere?since=2026-02-01&limit=10
```

For the repo's top contributors (same ranking as `/contributors/top`;
`limit` default 10, cap 25), their top-10 OTHER repositories from the
v0.27.58 contributor daily-history tables (GitHub
contributionsCollection data), aggregated over the window (`since`
defaults to the trailing 180 days — the standard history window).
Each contributor carries `backfilled_at` and an `elsewhere` list of other repositories with active days and per-kind counts. The fields are in the [reference](../api/reference.rst) (`repositoryContributorsElsewhere`).

**Reading `backfilled_at`** (the honesty rule): a `null` stamp means
the v0.27.58 history backfill has not reached this contributor yet —
their empty `elsewhere` array is "history pending", NOT "active
nowhere else". Frontends must render the two differently. Exception
(v0.27.81; widened v0.28.1): accounts typed Bot /
ProgrammaticAccessBot / Organization and the curated system-account
list (actions-user, web-flow, ghost, codecov, codecov-io,
codecov-commenter) are excluded from the backfill claim entirely —
their stamps stay `null` permanently by design (their histories are
the most expensive to fetch and the contributor surfaces exclude
bots from display anyway). `repo_id`
is present only when the repo is tracked on this instance
(GitHub-side match; the history source is GitHub-only). The current
repo is excluded case-insensitively (GitHub's canonical casing can
differ from ours).

### One contributor's cross-repo activity (v0.27.64)

```
GET /api/v1/contributors/{cntrbID}/activity
GET /api/v1/contributors/{cntrbID}/activity?bucket=month&months=24
```

The person-level view: monthly per-repo activity buckets (top-10
repos by total activity in the window) plus the contribution
calendar's disclosed day-total series (`day_totals` — includes
private contributions when the user enabled disclosure, which is why
it can exceed the per-repo sum). `months` defaults 24, caps 60;
`bucket` accepts only `month` (400 otherwise — reserved for future
granularities). `cntrbID` must be a UUID (400 otherwise); unknown
contributors 404. Operational failures (database errors) surface as
500, never 404 — a 404 always means "this id parsed but nobody has
it" (v0.27.76).

Requires a Bearer identity but NOT repo scope: person-level history
spans repositories this instance doesn't track, so repo scope cannot
express an authorization boundary for it — and it is not anonymous
data, so a signed-in identity is the floor. Carries `backfilled_at`
with the same semantics as `/contributors/elsewhere`.

### Knowing whether your coverage is complete

```
GET /api/v1/repos/{repoID}/contributions/coverage
GET /api/v1/repos/{repoID}/contributions/coverage?since=2024-01-01&until=2024-12-31
```

Returns the enrichment-state snapshot for the same cohort as `/contributions/identities` and `/contributions/affiliations`. Operators call this **before drawing conclusions** from the affiliation breakdown to tell whether an `(unknown)` bucket represents truly unaffiliated contributors or just people the v0.18.29 enrichment ticker hasn't reached yet.

Same `since` / `until` parameters as the other two endpoints; same behavior on malformed input and `since >= until`.

The answer carries the window and the counts the field-by-field table below explains. The fields are in the [reference](../api/reference.rst) (`repositoryContributionsCoverage`).

The two timestamp fields are omitted entirely when the cohort has no rows in the relevant state (no pointer → field absent in JSON rather than emitting zero-time, which is operator-confusing).

**Reading the response.** A response with `total=412, enriched=389, affiliation_resolved=318, affiliation_unknown=94` reads as:

> 412 people contributed in the window. 389 of them have been successfully enriched via `/users/{login}` and 23 haven't yet — the enrichment ticker is still working through them. 318 have a resolvable affiliation (either via the curated email-domain map or via their profile company field). 94 are bucketed as `(unknown)` — but 23 of those might be the unenriched cohort that will pick up an affiliation once the ticker reaches them. So the **true** unaffiliated count for this window is somewhere between **71** (if all 23 unenriched contributors turn out to be unaffiliated) and **94** (if none of them do).

Operators surface this floor-and-ceiling on dashboards rather than reporting `(unknown)` alone — the latter conflates "no affiliation" with "we haven't asked yet."

**Field-by-field reference**:

| Field | Source signal | What it tells you |
|---|---|---|
| `total_contributors` | The cohort | Denominator for everything else |
| `enriched` | `contributors.cntrb_last_enriched_at IS NOT NULL` | `/users/{login}` successfully ran via v0.18.29 enrichment ticker (30-day cooldown) |
| `canonical_email` | `contributors.cntrb_canonical != ''` | Verified email known — drives domain → affiliation lookup |
| `gh_user_id_resolved` | `contributors.gh_user_id IS NOT NULL` | Person matched to numeric GitHub user (stable identity across renames) |
| `search_resolve_attempted` | `contributors.cntrb_last_search_attempted_at IS NOT NULL` | v0.19.2 search-resolve ticker has tried to look this person up by email (60-min cooldown, 30-day re-attempt) |
| `breadth_attempted` | `contributors.cntrb_last_breadth_at IS NOT NULL` | v0.20.17 breadth worker has tried `/users/{login}/events` (7-day cooldown) |
| `affiliation_resolved` | Domain-mapped via `contributor_affiliations` OR `cntrb_company != ''` | Will show up under a non-`(unknown)` affiliation in `/contributions/affiliations` |
| `affiliation_unknown` | `total_contributors − affiliation_resolved` | The `(unknown)` bucket in the affiliations breakdown |
| `enrichment_oldest_pending` | `MIN(data_collection_date)` among rows with NULL `cntrb_last_enriched_at` | How long the most-delayed unenriched contributor has been waiting — compare against your configured `enrich_interval_minutes` cadence |
| `enrichment_stalest` | `MIN(cntrb_last_enriched_at)` among enriched rows | Oldest "last refreshed" timestamp — surfaces the long tail of "enriched 18 months ago and never refreshed" |

**Spotting a stuck enrichment ticker.** If `enrichment_oldest_pending` is more than ~2× your configured `enrich_interval_minutes` behind `NOW()`, the ticker may be stuck. Since 0.29.283 it can also be old for good with a healthy ticker: a contributor with no GitHub evidence for its login and no GitLab user id is never looked up, so never stamped, and stays pending. With `api.response_cache_mb` set, this answer is the one computed at the repository's last collection (since 0.29.120 the enrichment sweep does not move it, and a repeat says `X-Cache: hit`), so a healthy ticker can look stuck here: confirm with the log lines and the SQL below, which read the live state. Investigation:

```bash
# What does the enrich interval look like?
grep enrich_interval_minutes ~/.aveloxis/aveloxis.json

# Has the enrichment ticker been ticking?
grep -E "EnrichThinContributors|enrichment" ~/.aveloxis/aveloxis.log | tail -20

# Are we burning API budget?
grep -E "all API keys rate-limited|rate limit" ~/.aveloxis/aveloxis.log | tail -10
```

If the ticker is running but enrichment is still falling behind, it's almost always API-key budget exhaustion (the v0.18.29 `EnrichBatchSize = 14000` per tick is sized for a 73-key fleet; smaller key pools can't keep up).

**What this endpoint doesn't tell you**:

- **Per-affiliation coverage drill-down**: the response is global to the cohort. If you need "what % of Acme Corp contributors have canonical emails" specifically, that's a derived query — call `/identities` and group client-side, or open an issue for a per-affiliation coverage endpoint.
- **Whether `PopulateAffiliations` is current**: the domain-mapped affiliations come from the `contributor_affiliations` table, which is rebuilt hourly by the v0.19.7 ticker. The table state at any given moment reflects the most recent successful rebuild, not a continuous live view. If you've just added new contributors with novel company strings, give it an hour for `PopulateAffiliations` to surface them in the map.
- **Fleet-wide coverage**: this endpoint is per-repo. For a fleet-wide rollup, call it per repo and aggregate (or, if there's operator demand, request a `/api/v1/contributions/coverage` global endpoint as a follow-up).

### When to use which endpoint

| Need | Use |
|---|---|
| "Who contributed to this repo in the last two years?" | `/contributions/identities` |
| "How many people from each company contributed?" | `/contributions/affiliations` |
| "Is the affiliation data trustworthy yet, or is enrichment still catching up?" | `/contributions/coverage` |
| "How many *new* contributors per month did this repo gain?" (Augur metric) | `/contributors-new` (the Augur-compatible aggregate endpoint) |
| "Total contributor count, no window" | `/contributors` (the Augur-compatible monthly aggregate) |
| "How many commits per week?" | `/timeseries` |

The Augur-compatible endpoints (`/contributors`, `/contributors-new`, etc.) follow Augur's swagger spec with `begin_date` / `end_date` / `period` query params and return aggregated counts. The `/contributions/*` endpoints follow the aveloxis convention (`since` / `until`) and return per-contributor identity rows, an aggregated affiliation roll-up, and a coverage snapshot respectively. The two groups serve different questions and don't overlap.

### Mailing-list collection coverage

```
GET /api/v1/mailing-list/stats
```

Fleet-wide rollup of the mailing-list ingestion subsystem ([architecture](../architecture/mailing-list.md)) — the same data as `aveloxis mailing-list-stats`. No parameters. Returns 500 if the query fails.

The keys are PascalCase (the rollup struct carries no JSON tags); the fields are in the [reference](../api/reference.rst) (`mailingListStats`). What they mean:

| Field | Meaning |
|---|---|
| `Lists` / `ScanComplete` | registered lists, and how many have finished their current scan |
| `EmailMessages` | total `email_message` rows |
| `Mirrors` | rows classified as mirror mail (`is_mirror`) |
| `SignaledCaptured` / `SignaledResolved` | messages that named a repo (Axis B) / those resolved to a repo we hold. The ratio is catalog-coverage, not quality — unresolved signals point at sibling repos not yet tracked. |
| `SenderTotal` / `SenderResolved` | mailing-list message bodies / those whose sender resolved to a contributor (improves over time via the hourly backfill) |
| `ByClass` | per-`msg_class` message counts |

## Scancode results

Per-file license and copyright data gathered by the decoupled scancode
worker (v0.21.0+).

- `GET /api/v1/repos/{repoID}/scancode-licenses` — aggregated license
  breakdown from per-file scan results, plus `last_run` and
  `scancode_version` freshness metadata.
- `GET /api/v1/repos/{repoID}/scancode-files` — per-file rows (path,
  detected license expression, copyright holders) backing the repo detail
  page's sortable table.

## Augur-compatible metric endpoints

For 8Knot and other Augur API consumers, the server also exposes the
Augur swagger-spec metric routes. They use Augur's parameter conventions
(`begin_date`, `end_date`, `period`) rather than the native `since`/`until`.
Both dates are inclusive UTC days (the default window is the year before
today through today), a date that does not parse is a `400`, an unknown
repository id is a `404`, and an empty series is `[]` (all since 0.29.99).
The series keep Aveloxis's uniform `value` field where Augur names the
field per metric; `/watchers` keeps Augur's `watchers`.

Catalog routes: `/api/v1/repo-groups`, `/api/v1/repos`,
`/api/v1/repos/{repoID}`, `/api/v1/repo-groups/{groupID}/repos`,
`/api/v1/owner/{owner}/repo/{repo}`, `/api/v1/rg-name/{rgName}`,
`/api/v1/rg-name/{rgName}/repo-name/{repoName}`. An API token sees only
its owner's groups through them (since 0.29.99): a group is listed when it
holds one of the token's repositories, a name that exists only outside the
scope is the structured `403`, a name that exists nowhere is `404`.

Per-repo metrics (all under `/api/v1/repos/{repoID}/`):

| Category | Endpoints |
|---|---|
| Issues | `issues-new`, `issues-closed`, `issues-active`, `issue-backlog`, `issue-throughput`, `issue-duration`, `average-issue-resolution-time`, `abandoned-issues`, `open-issues-count`, `closed-issues-count` |
| Pull requests | `pull-requests-new`, `reviews`, `reviews-accepted`, `reviews-declined`, `review-duration` |
| Commits | `committers`, `code-changes`, `code-changes-lines` |
| Contributors | `contributors`, `contributors-new` |
| Popularity | `stars`, `stars-count`, `forks`, `fork-count`, `watchers`, `watchers-count` |
| Code / deps | `languages`, `project-languages`, `project-files`, `project-lines`, `deps`, `libyear` |
| Other | `repo-messages`, `releases` |

### License drill-down on `/deps` (v0.28.1)

`GET /api/v1/repos/{repoID}/deps` accepts two optional parameters
that turn it into the drill-down behind the dependency-licenses
table:

- `license=<canonical>` — only rows whose license normalizes to the
  given canonical bucket (the same `NormalizeLicenseToSPDX` merge the
  licenses aggregate applies, so "MIT License"-spelled rows match the
  `MIT` bucket). Pass the `license` value exactly as the
  `/repos/{id}/licenses` response returned it.
- `scope=runtime|all` — the same scope filter as `/licenses`
  (`runtime` excludes dev/test/build/optional/peer rows). Invalid
  values are a 400.

With EITHER parameter present, the row universe mirrors the licenses
aggregate exactly (GitHub-Actions rows excluded — they carry no
license data), so a license bucket counting N always drills down to
exactly N rows. With NEITHER parameter, the legacy behavior is
unchanged: the full raw dependency list, unfiltered.

## CORS

CORS is handled by a single middleware (v0.27.1). With `api.cors_origins`
unset the API returns `Access-Control-Allow-Origin: *` (compatible with the
web GUI's cross-port fetches); once configured it becomes a strict
allowlist — set it in production deployments, listing the aveloxis-gui
origin (and the web GUI origin if its pages fetch the API cross-port).

## Deployment

The three processes are started together with `aveloxis start all` (pidfiles
and logs under `~/.aveloxis/`) or, on a production host, as systemd units
([Running as a Service](running-as-a-service.md)); the whole layout — proxy,
OAuth, the first admin, upgrades — is
[Production Deployment](../getting-started/deployment.md).

Each `api` process keeps its own state: the per-repository response cache
(up to `api.response_cache_mb`, or, when it is unset, 1,000 weekly-series and
top-contributor answers and 1,000 metric-series answers), a short authorization cache, and these rate-limit
counts: the per-IP buckets, the hour windows of session and API-token quotas
(`requests_per_hour`, `token_requests_per_hour`) and the per-user cap on
repositories added to Shared with Me by viewing them. All of those start over
when the process restarts, except the list of answers the re-warm would
recompute (`aveloxis_ops.page_cache_replay`): it is saved at each re-warm pass
and at a stop, and read back at start, so a restart recomputes them. The
list has one owner per database — the first `api` process to start claims
it (a Postgres advisory lock on that process's own database session, so the
api needs a direct or session-mode connection, never a transaction pooler;
after a database restart ends the session, the list is claimed again at the
next re-warm pass by whichever api process asks first); another process
logs that it re-warms from memory alone (and asks again at each pass), and a
restart of it starts empty.
The day counts of sessions and API tokens
(`requests_per_day`, `token_requests_per_day`) are shared through the
`aveloxis_ops.request_counts` table: every `api` process adds its counts there
about once a minute and when it stops, so they survive a restart and are
shared by all instances. Several instances behind a load balancer each compute
and hold their own answers (only the first keeps a saved re-warm list), and
the per-IP limits and hour windows are per instance; run one per host unless
that is what you want.

The web GUI's charts fetch the API through the web process, which proxies
`/api/*` to `web.api_internal_url` (`http://127.0.0.1:8383` by default);
when the API moves, that URL must follow. Behind a reverse proxy, keep the
GUI host's `/api/` on the web process — it attaches the signed-in session's
Bearer, so a direct route answers `401` under `api.require_auth` — and set
`web.trusted_proxy` and `api.trusted_proxy` so the per-visitor limits see
each visitor (since 0.29.91). A script with its own token reaches the API on
a host of its own (aveloxis-gui's host forwards `/api/` to the API itself);
see "Reverse proxy" in Production Deployment.

## Comparison analytics (v0.27.2)

See `docs/guide/metrics.md` for the metric definitions ("Improvements
on CHAOSS metrics"). Entities: `repo:<id>` or `org:<host>/<login>`
(≤7 per request; an org is the union of its tracked repos, capped at
500). All entities are validated against the caller's §2b scope.

**Out-of-scope selections auto-add (v0.27.14).** When an
authenticated non-admin selects a COLLECTED entity entirely outside
their groups, the request no longer dead-ends in a 403: the entity's
already-collected repos are added to the user's implicit
"Comparisons" group (created on first use, normal v0.19.0 status
rules — the same pattern as the v0.27.4 "Starred" group), the request
proceeds, and the response carries a one-time
`added_to_group: [{entity, group}]` notice for the GUI toast
(responses carrying it are never cached). Org entities add only the
org's already-collected repo set (≤500) — org TRACKING is never
registered, so the flow can never enqueue new collection; approval
continues to gate collection, not visibility. The structured 403
(`entity_out_of_scope`) remains for entities that resolve to nothing
collected.

**Comparisons is a persistent record (v0.27.86).** Every
authenticated compare — admins and in-scope selections included —
silently links its REPO entities into the caller's "Comparisons"
group, so the group is the standing record of what the user has
compared (before this, only the out-of-scope auto-add above wrote to
it, and admin comparisons left no trace). Repo entities only: org
entities are never recorded (an org expands to up to 500 repos).
Idempotent, best-effort (a record failure never fails the compare),
and notice-free — `added_to_group` stays reserved for the
scope-granting auto-add.

- `GET /api/v1/metrics` — the metric catalog (docs-as-data; drives
  the GUI's popovers and reference page).
- `GET /api/v1/compare?entities=repo:1,org:github.com/chaoss&metric=contributors&since=2023-07-01&until=2026-07-01&bucket=week`
  — temporal metrics; window defaults to the trailing 3 years; bucket
  week (default) or month; buckets are densified (aligned x-axes).
  Whole responses are cached 60s per (user, query) (`X-Cache: hit`). A
  repository entity's series is the repository-page cache's answer of
  `/api/v1/repos/{repoID}/metric-series` with the same parameters (since
  0.29.121), shared with the repository page; an organization entity's is
  reused until one of its repositories is collected again (no age limit
  since 0.29.120; see the caching note under the top-contributors
  endpoint). The default window starts on the
  bucket boundary three years before the last complete bucket.
  - **Per-entity window clamp (v0.27.24):** each entity's series is
    densified from `max(since, its first activity)` — the least of
    first issue, first PR, first commit, and the forge's repo
    creation date — so young repositories chart from when their data
    starts instead of padding zeros back to the window start. Each
    series entry carries `data_start` (`YYYY-MM-DD`, omitted when the
    entity has no dateable activity). Series in one response may
    therefore have **different lengths**: consumers must align them
    by bucket value, not array position. The clamp is per-entity, not
    per-metric — a repo whose issues begin a year after its commits
    shows that year as real flat zeros.
  - **`metric=contributor_retention`** (v0.27.16) additionally accepts
    `retention_threshold=N` (N ≥ 1, default **4** — 8Knot's
    "Contributions Required" default): contributors with ≥ N total
    contributions across all collected history are "repeat", the rest
    "drive-by", bucketed by the month/week of their FIRST
    contribution. Each series in the response carries `points`
    (per-bucket total) plus `parts.drive_by` and `parts.repeat`
    component series — the only multi-series temporal metric.
- `GET /api/v1/compare/snapshot?entities=...&metric=labor_investment`
  — snapshot metrics (labor_investment, upstream_dependencies,
  license_coverage) with per-entity value + as_of + detail.
- `GET /api/v1/entities/search?q=augur` — picker results in three
  classes: `in_scope` (chartable now), `collected` (one click to add),
  `uncollected` (submit a collection request).

## Rate limits

Aveloxis runs on limited hardware, so callers have fair-use limits. Every
refusal says which limit was reached, when it resets (or how to make
room) and whom to write to for more (v0.29.89).

The per-IP limit (`api.rate_limit_rps`, default 1 request per second with a
burst of `api.rate_limit_burst`, default 10, and `api.rate_limit_daily`,
default 1,000 per day) applies only to callers **without a valid token**
(v0.29.82). Clients on an exempt network (`api.exempt_cidrs`) are not
limited by it. A valid token is counted against its own quotas from every
address, exempt networks included.

- **A valid session token** (signed in, below) is counted per account
  against `requests_per_hour` (5,000, from the hour's first request) and
  `requests_per_day` (10,000, the UTC day). An administrator can give one
  account other values. An administrator's own session is counted but
  never refused.
- **An operator-issued API token** (`Authorization: Bearer avx_…`) is
  counted against its own hourly and daily allowances (by default 1,000
  an hour and 10,000 a day since v0.29.89; 5,000 an hour for tokens
  granted before), whatever address the calls come from.
- **No token, an unknown token or an expired one** is counted per IP, with
  `429` and `Retry-After` past the limit. An address over its limit that
  has just presented an invalid token gets its further tokens refused
  without a lookup for a minute, unless they are already known valid; such
  a refusal past the daily quota has a `Retry-After` of when that minute
  ends (an empty bucket's refusal keeps `Retry-After: 1`).

Each quota runs in a mode the operator chooses: **enforce** (refused past
the value), **shadow** (counted and logged, never refused: how a new limit
starts) or **off**. Hours are counted by each `api` process; days are
shared by all of them through the database, at most a minute behind.

An answer counted against an enforced quota carries the
[IETF `RateLimit-Policy` and `RateLimit` headers](https://datatracker.ietf.org/doc/draft-ietf-httpapi-ratelimit-headers/)
(for example `RateLimit-Policy: "token_requests_per_hour";q=1000;w=3600`
and `RateLimit: "token_requests_per_hour";r=998;t=3412`, the tightest
quota) and the older `X-RateLimit-Limit`, `X-RateLimit-Remaining` and
`X-RateLimit-Reset` (Unix seconds) for that quota; all of them and
`Retry-After` are readable by cross-origin browser clients. A quota in
shadow is not advertised.

A refusal by a quota is one JSON shape, never stored:

```json
{
  "error": "capacity_limit",
  "kind": "rate",
  "quota": "requests_per_hour",
  "window": "hour",
  "used": 5000,
  "allowed": 5000,
  "reset_at": "2026-10-10T14:02:11Z",
  "retry_after": 1834,
  "contact": "aveloxis.io@gmail.com",
  "message": "This account has reached its limit of 5,000 requests per hour. …"
}
```

A rate quota answers `429` with `Retry-After`. The repository allocation
(`"kind": "allocation"`, `quota` `repos_per_account`: at most 1,000
repositories across an account's groups, additions waiting for approval
included) answers `403` with `wanted` (how many more the refused change
would have added) and no `Retry-After`: nothing frees up with time. Make
room by removing repositories from your groups
(`POST /api/v1/groups/{groupID}/repos/{repoID}/remove`), or write to the
contact address. Removing makes room only for repositories you added
yourself: a group that tracks an organization gets that organization's
repositories linked back by the next scan. A repository you already have in
another group always links.

Repositories newly added to an account's groups are also counted per UTC day
(`quota` `repo_links_per_day`, `"kind": "rate"`: `429` with `Retry-After`
until 00:00 UTC). Removing one does not give the addition back, so the daily
count bounds adding, reading and removing in a loop. Repositories an
organization scan links count too, unless an administrator approved that
organization for that group (v0.29.91): an organization you add that is
already tracked elsewhere is approved automatically, and its repositories
count. Repositories a paste brings under `web.auto_approve_add_limit` count
as well, decided with the paste, all or nothing. A bulk add or a collection copy that does not fit adds nothing, even when
the same account adds from somewhere else at the same moment: the
repositories already tracked are linked, and the new ones recorded (for
approval, or as approved when `web.auto_approve_add_limit` applies, which
then processes them), in one step (v0.29.90).

`GET /api/v1/me` carries the caller's numbers in `capacity`: `repos`
(`used`, `allowed`, `mode`, `exempt`, `contact`) and `requests` (each
window's `quota`, `window`, `used`, `allowed`, `mode` and `reset_at`, as
this api process counts them).

## Authentication: getting an API token

When `api.require_auth` is `true`, every data endpoint (everything
except `GET /api/v1/health` and `GET /api/v1/public/stats`) requires a session token sent as
`Authorization: Bearer <token>`. Exempt-CIDR clients (same box / LAN
by default) bypass this for the read endpoints; the portal endpoints
above always require a token regardless.

**Using the web GUI**: nothing to do. The built-in GUI's web process mints a
token for your session and attaches it to every `/api/` request it forwards
(0.29.110; the browser never holds it, and signing out revokes it), so the
pages count against your session's request quotas like the SPA's. The SPA
exchanges your session for a token through `POST /auth/token` and stores it
in the browser.

**For scripts, curl, or notebooks**, mint a token through the same
exchange:

1. Sign in to the web GUI (GitHub or GitLab OAuth) in your browser.
2. In the same browser, mint a token with a POST to `/auth/token` (POST-only
   since 0.29.102; a GET answers `405`). The browser's console on the site
   does it in one line — the session cookie rides along:

   ```js
   fetch('/auth/token', {method: 'POST'}).then(r => r.json()).then(console.log)
   ```

   You get JSON back:

   ```json
   {"token": "64-hex-chars...", "expires_at": "2026-08-13T10:00:00Z",
    "user_id": 3, "login": "yourlogin"}
   ```

3. Copy the `token` value and send it on every request:

   ```bash
   SITE=aveloxis.example.org
   curl -H "Authorization: Bearer $TOKEN" \
        "https://$SITE/api/v1/compare?entities=repo:42&metric=contributors"
   ```

Token semantics:

- Tokens are DB-backed and live **30 days** — they survive server
  restarts. An expired or unknown token gets a structured 401; sign
  in again and mint a new one. A token the server could not resolve
  because the database failed (validating it, or reading its account
  flags or scope) gets a structured **503** with a try-again body
  (v0.29.68) — never the 401, which the GUI treats as "the token is
  gone"; retry the request.
- Each `POST /auth/token` mints a **new** token; existing tokens
  keep working until they expire, so long-running scripts aren't cut
  off when you log in elsewhere.
- **Signing out ends the token** (v0.29.82): `POST /api/v1/auth/logout`
  with the session token as the Bearer deletes it server-side (`204`; a
  missing token `401`, an API token `400` — an administrator revokes
  those; an already-invalid token gets `401` when `api.require_auth` is on,
  `204` otherwise). The GUI's Sign out calls
  it. Before 0.29.82 a token copied before sign-out stayed valid for its
  30 days. Signing out a session is never refused by a spent request quota
  and is not counted (v0.29.91); an API token on this route is counted like
  any request (it is answered `400`).
- Session tokens are stored only as their SHA-256 hash (v0.29.82), tagged
  with the algorithm (`sha256$…`, v0.29.88; API tokens likewise): a read of
  the database, or a backup, yields nothing a caller can present.
  Upgrading signs nobody out, with one exception: a database last migrated
  by v0.29.82–v0.29.86 signs every API session out once at the v0.29.88
  migrate (a session an older release wrote there could be stored raw but
  marked hashed). Rolling back below v0.29.82 signs every API session out
  once (the older release cannot read hashed tokens). Rolling back from
  v0.29.88 to v0.29.82–v0.29.87 makes every session AND every API token
  unusable while the older release runs (it looks for the untagged
  hash); re-upgrading makes them work again — do not re-grant API tokens. From
  v0.29.87, sessions an older release creates — during a rollback, or by a
  process still on the old version during a deploy — are removed by the
  next migrate, so their users sign in again once and nothing they stored
  is left behind.
- A token's role and repository scope are cached for 60 seconds per
  process. An admin mutation, and (v0.29.68) an add through
  `POST /api/v1/groups/{id}/repos` that linked or queued repositories,
  drop the cache in the process that served them. An approval decided in
  the **web** process reaches the **api** process only when its cache
  entry expires — up to 60 seconds; the two processes share no memory.
  Signing out (`POST /api/v1/auth/logout`, or the web GUI's sign-out,
  which deletes the tokens it minted) ends the token at once in every api
  process: a session token and an API token are both rechecked against
  their row on every call. Only the role and the repository scope keep
  the 60-second window.
- A server-side failure is a **500** whose body never carries the cause
  (`internal error; try again`, or a fixed phrase such as `package list
  failed`, v0.29.68); the cause is in the api log. Client-side refusals
  (400/403/404) keep their own messages.
- Your token carries **your** repository scope — every repo in any
  of your groups (pending included; approval gates new collection,
  not visibility of collected data). An administrator's signed-in
  session is unscoped; an API token never is (v0.29.86), whoever owns it.
- **Shared links (v0.27.82):** requesting a repo outside your groups
  auto-adds it to your implicit **"Shared with Me"** group and the
  request proceeds (v0.29.82: at most 100 such additions per user per
  hour across Shared with Me, the compare's Comparisons group and stars
  of repositories outside your groups — an organization entity counts
  once, and a request that links nothing new counts nothing; each `api`
  process keeps its own count, which starts over when it restarts; past
  that the request is `429` with `Retry-After` and the `capacity_limit`
  body, `quota` `shared_with_me_adds_per_hour` (v0.29.89), and that
  addition is not made, though entities of the same request resolved
  before it were; an organization entity's repositories are linked all or
  none (v0.29.91); with the account's repository allocation full, the
  request is refused with the `capacity_limit` body, see "Rate limits") — repo links are shareable between signed-in
  users (the Starred/Comparisons auto-add pattern, triggered by
  viewing). The response that performed the add carries a one-time
  `X-Aveloxis-Added-To-Group: Shared with Me` header (CORS-exposed)
  so GUIs can toast it; subsequent requests are ordinary in-scope
  reads. The auto-add LINKS the existing repo only — it never
  enqueues collection, never registers org tracking (the v0.27.20
  approval principle: approval gates collection, never visibility).
  Repo IDs with no repos row still return the structured 403
  (`repo_out_of_scope`), as do requests when the auto-add cannot be
  performed (fail closed).
- **An API token never auto-adds (v0.29.86).** The auto-add above is for
  a signed-in session following a shared link. A request with an API
  token for a repository outside its owner's groups (a repository route,
  the compare, a star) is refused `403` and nothing is written. The
  refusal says how to add it: `repo_url` (or, in the compare,
  `entity_url`), `your_groups` (each `group_id` and `name`),
  `add_to_existing_group` (`POST /api/v1/groups/{group_id}/repos` with
  the body to send) and `create_group` (`POST /api/v1/groups` with a
  name; then add to the new group's id). For an organization in the
  compare, `entity_repo_urls` lists its collected repositories and the
  add sends them all in one call (`urls`); registering the organization
  itself is not suggested, since that only queues tracking for approval.
  A repository still queued for collection is readable once added; one
  that is no longer queued waits for an administrator's approval, unless
  the add fits under `web.auto_approve_add_limit`, which adds it at once. Only
  groups that accept additions are listed. A repository id that does not
  exist gets the plain refusal, with no instructions.
  `GET /api/v1/repos/stats?ids=` answers a non-administrator — an API
  token or a signed-in session (v0.29.88) — only for the ids in its
  groups and leaves the others out. For an API token,
  `/repos/{id}/contributors/elsewhere` and `/contributors/{id}/activity`
  leave out collected repositories outside its owner's groups; a
  contributor's other repositories not collected here stay (v0.29.88).
  Refusals of this kind are logged once a minute per user and kind.
- Treat the token like a password. `POST /api/v1/auth/logout` with the
  token as the Bearer ends it (the GUI's Sign out does this). To end every
  session of an account at once, an operator runs one statement, which also
  removes any `aveloxis_ops.refresh_tokens` row carried over from Augur that
  points at a session (a plain session delete fails on it):
  `WITH gone AS (DELETE FROM aveloxis_ops.user_session_tokens WHERE user_id = N RETURNING token) DELETE FROM aveloxis_ops.refresh_tokens WHERE user_session_token IN (SELECT token FROM gone)`.

## Vulnerabilities and home tab (v0.27.4)

- `GET /api/v1/repos/{repoID}/vulnerabilities` — every finding ever
  recorded for the repo, most critical first, CURRENT findings before
  resolved-historical ones. Rows are never deleted: when a complete
  scan stops reporting a finding it is stamped `resolved_at`
  (most often the dependency was upgraded past it, or dropped; a closure
  that is not a fix carries `closed_reason`) and kept as historical
  record; a finding that reappears is un-resolved automatically.
  Each row carries `advisory_url` (osv.dev — resolves every id) and
  `cve_url` (app.opencve.io, only when a CVE id exists), plus
  `first_detected_at` / `last_seen_at` / `resolved_at` (absent =
  currently affected). The envelope's `counts` object has `current`,
  `resolved`, and `critical` (current-only), plus — v0.27.21 Phase
  C1 — `direct`, `transitive`, and `dev` (all current-only; pre-C1
  rows count as direct), and — v0.27.46 — `runtime` (current
  findings on runtime-scope dependencies: `current - dev`, the
  headline GUIs should lead with).

  **Unknown-version advisories (v0.29.70).** A dependency that
  declares no version (`version_resolution: "unpinned"`) was queried
  at OSV.dev without one, and OSV answers such a query with every
  advisory ever published for the package — most of them for old
  releases. The version in use is not determined, so whether the
  repository is affected is not known, and these rows are no longer
  dependency exposure: `current`, `critical`, `direct`,
  `transitive`, `dev` and `runtime` exclude them, and they are
  counted apart as `unknown_version` (with `unknown_version_critical`).
  Except GitHub Actions dependencies (`ecosystem` `githubactions`): a
  floating ref (`@v4`, `@main`) is stored `unpinned` too, but its
  advisories were matched against the ref, so they stay exposure.
  The rows themselves stay in `vulnerabilities`. The same definition
  applies to the repository stats (`vulnerabilities`,
  `critical_vulns`, and the new `vulnerabilities_version_unknown`),
  the operator digest and the supply-chain package views. Range floors
  (`range-floor`, `bounded-range`) stay exposure: the lowest version
  the declared range allows is affected.

  **Transitive findings (v0.27.21 Phase C1).** With
  `collection.vuln_scan_transitive` enabled, findings from the full
  lockfile closure carry `dependency_kind: "transitive"` (direct
  declarations carry `"direct"`; `""` = pre-C1 row that heals on the
  repo's next scan) and a `dependency_scope` when the lockfile flags
  the entry's scope. A package npm installed at more than one place is
  flagged development-only only when every copy is (0.30.4): npm sets `dev`
  on a package that is strictly part of the `devDependencies` tree, so a
  package with one copy outside that tree is a runtime dependency. Since v0.27.46 DIRECT findings carry
  `dependency_scope` too, stamped from the manifest's own scope
  (`dev`/`test`/`build`/`optional`/`peer`; `"runtime"` explicit since
  v0.27.51 — legacy `""` rows read as runtime and heal to the word on
  each repo's next scan). GUIs
  should lead with direct findings — a repo with 3 direct and 400
  transitive findings must never headline "403 vulnerabilities".

- `introduced_by` (v0.27.133, CURRENT transitive findings only): up
  to 3 attributions `{"root": "<direct dep>", "chain": ["<root>",
  ..., "<vulnerable package>"]}` walked from the stored lockfile
  edges. Each walk stays inside ONE lockfile's graph (v0.27.135) and
  roots on that lockfile's own direct dependencies plus the repo's
  manifest-declared set as a repo-wide fallback (v0.27.137) — in a
  monorepo, a package that is direct in one workspace never
  terminates another workspace's chain. Resolved-historical findings
  never carry the field (today's graph cannot explain an older
  snapshot's finding). ABSENT when no edge data exists (knob off, or
  an edge-less lockfile format) — treat absence as "attribution
  unavailable", never as "no parents".

- `introduced_by_total_roots` (v0.27.148): the TRUE count of distinct
  direct roots pulling the package in. `introduced_by` caps at 3
  emitted chains; this field is how a consumer distinguishes "exactly
  3 roots" from "30 roots, showing 3". When
  `introduced_by_total_roots == len(introduced_by)` the attribution
  set is complete; when it is larger, bumping the named roots alone
  may not remove the package. Omitted (0) when no chain resolved.

  **Version-resolution accuracy (v0.27.11).** Each finding also
  carries `declared_requirement` — the raw manifest requirement
  string (`apache-airflow>=3.0.0`) — and `version_resolution`, how
  the scanned version was chosen:

  | `version_resolution` | Meaning |
  |---|---|
  | `locked` | A committed lockfile resolved this package — the purl is the LOCKED version, not the range floor. Go dependencies are `locked` by construction (go.mod versions are exact under MVS). |
  | `exact` | `==X` or a bare version: the manifest names exactly one version. |
  | `bounded-range` | The requirement has an upper bound (`~=`, `^`, `~`, or a compound containing `<`/`<=`). The purl is the range FLOOR. |
  | `range-floor` | Lower bound only (`>=`, `>`). The purl is the FLOOR — the worst case the declaration permits, not the installed version. UIs should say so, e.g. "lowest allowed" beside the version, with the declared requirement. |
  | `managed` | (0.29.178) A Maven dependency declared with no version, whose version comes from `dependencyManagement`: in the same pom, a parent pom, or an imported BOM found in the repository. The purl is that version. Before 0.29.178 such a dependency was `unpinned`. |
  | `unpinned` | No version declared: OSV.dev was queried without one and returned every advisory for the package, so the version is not determined — counted apart as `unknown_version` (v0.29.70). For a GitHub Actions dependency it is a floating ref (a major tag or a branch) whose advisories were matched against the ref: exposure, counted in `current`. |

  Both fields are absent (`""`) on findings last touched by a
  pre-v0.27.11 scan and heal on the repo's next scan.

  The envelope carries `scanned_at` (v0.28.1) — the timestamp of the
  most recent COMPLETED vulnerability scan. `null` means the repo has
  never been scanned; a date on a zero-finding repo means "scanned,
  clean". The stamp is written only where OSV was actually consulted
  or the dependency universe was genuinely empty (v0.28.5): scan
  errors never stamp, and neither do the two degenerate passes that
  query nothing — a repo whose dependencies all lack purl mappings,
  or whose legacy targets were all dropped as malformed. Those stay
  `null` (honestly "not yet scanned") until a real scan runs, so a
  date + zero findings genuinely means "checked and clean". Frontends
  must render `null` distinctly (e.g. "not yet scanned"), never as a
  clean result.

  The envelope also gains `lockfile_certainty`, derived at read time: an
  `overall` verdict and, per ecosystem, the lockfile kind and how many
  packages it locks (the reference, `repositoryVulnerabilities`).

  `overall` is `full` when every ecosystem that has dependencies also
  has a committed lockfile (Go counts as covered by construction),
  `partial` when some do, `none` otherwise (including repos with no
  dependencies at all). `requirements.txt` is NEVER treated as a
  lockfile — even fully `==`-pinned it carries the same ambiguities
  as any other manifest (its pins classify per-finding as `exact`,
  but it does not contribute lockfile certainty).

  `scanned_version`
  (v0.27.14) is the version the scan actually ran against, derived
  from the purl (everything after the last `@`; empty when the purl
  carries no version) — pair it with the version-resolution class
  when rendering, since a range-declared dependency is scanned at its
  floor, not necessarily the installed version.
- `GET /api/v1/repos/{repoID}/sbom?vulns=1` — the CURRENT SBOM
  annotated with the repo's unresolved findings. CycloneDX: native
  `vulnerabilities` array (`affects.ref` = component purl). SPDX
  (since v0.27.46): package-level SECURITY/advisory `externalRefs` —
  the 2.3-conformant vehicle (the old 400 is gone).
- `GET /api/v1/repos/{repoID}/stats` — response gains (v0.27.50)
  `archived` (the forge's read-only status, read from the latest
  repo_info snapshot — the ACCURATE signal, distinct from the
  internal repos.repo_archived flag) and `last_activity_at`
  (most recent observed commit/issue/PR timestamp; omitted when the
  repo has no activity). The GUI derives the Archived/Dormant chip
  and the historical chart window from these. v0.27.84 adds
  `last_collected` (omitted when the repo has never completed a
  collection pass) — the GUI's signal to render the "queued for
  first collection" banner instead of misleading zeros. v0.28.1
  adds `gone_at` (omitted unless prelim's probe got a definitive
  404/410/451 — the repo no longer resolves on its forge; the GUI must
  suppress the queued banner and render the no-longer-available
  notice, with gone taking precedence over the archived chip) and
  `metadata_as_of` (the repo_info snapshot date behind the
  metadata_* counts, so gone repos can date their frozen metadata
  honestly). Also v0.28.1: for QUEUELESS repos (no collection_queue
  row — the prelim-dequeued gone cohort) the gathered counts fall
  back to live row counts instead of fabricated zeros; tracked
  repos keep the cached-count read.
  v0.29.70 adds `unavailable_reason` and `unavailable_url` (both
  omitted when empty): the forge's own message for a blocked or
  disabled repository, repeated on the repository page — GitHub's
  block answer on a 451 or 403 ("Repository access blocked (dmca)")
  with its notice link, or the text git prints when the forge refuses a
  clone ("Access to this repository has been disabled by GitHub
  staff."). At most 500 characters; the link is present only when it
  is an https URL. Independent of `gone_at`: a repository disabled by
  staff is not marked gone. Cleared when a clone succeeds again or the
  gone state is lifted. The batch endpoint carries the same two fields.
- `GET /api/v1/repos/{repoID}/licenses` — response is now an envelope
  `{"scanned": bool, "licenses": [...]}`. `scanned=false` means the
  dependency-analysis phase has not recorded anything for this repo
  yet; `scanned=true` with an empty list means the repository declares
  no dependencies.
- `PUT|DELETE /api/v1/repos/{repoID}/star` — star/unstar for the
  signed-in user (Bearer required unconditionally). Idempotent.
  Starring a repo outside the caller's groups auto-adds it to their
  implicit "Starred" group (created on first use) and the response
  carries `added_to_group: "Starred"` — approval only ever gates NEW
  collection, and stars can only target already-collected repos (a star
  of an id that names no repository is `404`, v0.29.82), so
  no approval is involved. Unstarring never removes the repo from
  the group (scope stays until the user prunes the group).
- `GET /api/v1/repos/{repoID}/star` — `{"starred": bool}`, the
  signed-in caller's current star state for one repo (v0.27.85 —
  backs the repo page's star toggle; every other starred signal is
  list-shaped). Bearer required unconditionally, same posture as
  PUT/DELETE; starred state is caller-personal, so repo scope does
  not apply.
- `GET /api/v1/home/repos?limit=50` (max 100; oversized values clamp) — the home-tab list: the user's
  starred repos first (always included), then the most active repos
  from their own groups over the trailing 90 days (issues + change
  requests opened). Default limit is 50 (v0.27.14; was 20). There is
  no cap on the number of repos a user may star — the limit only
  bounds how many rows the home list returns per request.
  Freshness (v0.29.0): the activity ranking reads the queue's cached
  `last_activity_90d`, stamped per completed collection cycle — the
  same as-of-last-collected freshness as every gathered count. The
  response is additionally cached per user for 5 minutes and served
  **stale-while-revalidate** past that: an expired entry returns
  immediately while one background refresh recomputes it (stale
  serving is bounded at one hour past expiry — older entries block
  on a fresh load, which the cached ranking keeps fast). The
  `X-Cache` header reports `hit`, `stale`, or `miss`; starring a
  repo invalidates the entry so the next request reorders
  immediately.
- `GET /api/v1/home/new-repos?days=30` — the "New Repositories" home
  feed (v0.27.62): `{"days", "fleet": [...], "mine": [...]}` where
  each row is `{repo_id, owner, name, org, added_at}`, newest-first,
  up to 200 rows per arm. `fleet` = repos added inside the window
  whose owner matches an org registered by an ADMIN user (the curated
  what's-new-on-this-instance signal); `mine` = same, for orgs the
  caller registered. Orgs whose owning group is rejected surface in
  neither arm. `days` defaults to 30, capped at 90. Requires a Bearer
  identity (discovery surface — not repo-scoped, same posture as
  `/repos/search`). `added_at` is the v0.27.60 fleet-entry stamp;
  rows created before that release carry a last-touch approximation,
  so the feed is honest-noisy for one window after that deploy.
  v0.27.84: rows surface only AFTER the repo's first completed
  collection pass — a freshly-added, never-collected repo would land
  users on an all-zeros page, so it stays out of the feed until it
  has data to show.
  Known v1 edge: GitLab nested-group paths (`group/subgroup`) don't
  equal `repo_owner` and fall out of the feed.
- `GET /api/v1/repos/{repoID}/scorecard` — the current OpenSSF
  Scorecard results for the repo:
  `{"repo_id", "scanned", "as_of", "overall", "mode", "checks": [{"name", "score"}]}`.
  `overall` is scorecard's aggregate headline score (one decimal);
  it is absent for repos whose last scan predates v0.27.4 and fills
  in on the next scheduled scorecard run. Check scores are 0–10 as
  reported by scorecard; `-1` means the check did not apply or was
  inconclusive (render as N/A, not as a failure). `scanned=false`
  means scorecard has never run for this repository.
  `mode` (v0.29.6, present when `scanned`) says which check SET this
  is: `"remote"` is the complete set (~18 checks, scorecard's `--repo`
  mode against GitHub); `"local"` is the subset a clone alone can
  answer (~11 checks — GitLab and generic-git repos always, and a
  GitHub repo whose only successful runs so far were local). A check
  absent from a local set was NOT measured — do not render a missing
  `Code-Review` or `Branch-Protection` as a zero. `""` marks rows
  written before v0.27.5. A local run never replaces a stored remote
  set (the partial-never-replaces-complete rule), so a repo's `mode`
  only moves from `local` to `remote`, never back.

## Supply-chain package view (v0.29.60)

The findings turned around: keyed by **package** instead of by repository,
so a reader can see what a Dependabot pull request for one library cannot
show — how many repositories in a cohort are exposed, how much of that
exposure is transitive, how long it has been open, which advisory leads, and
how many versions are in simultaneous use.

- `GET /api/v1/supply-chain/packages?ecosystem=npm&q=minimatch&sort=repos&limit=50&offset=0&group=12`
  — the leaderboard: one row per `(ecosystem, package_name)` in the cohort,
  `total` for paging, `sort` one of `repos` (default), `unresolved`, `cvss`,
  `transitive`, `versions`, `days`, `name`. Every row carries the profile
  fields below.
- `GET /api/v1/supply-chain/packages/{ecosystem}/{name}` — one package's
  profile plus `advisories` (most widespread first, each with `advisory_url`
  and `cve_url`), `versions` (each scanned version among CURRENT exposures
  with how many repositories run it — the version-agreement panel) and
  `repos` (the exposed repositories, most findings first; `?repos=` sets the
  list size, default 50, clamped at 500). A scoped npm name keeps its slash:
  `/supply-chain/packages/npm/@scope/name`. A package with no finding in the
  scope is `404`.

**Exposed-repository fields.** Each `repos` entry carries `repo_id`,
`repo_owner`, `repo_name`, `findings_unresolved` (its open findings on the
package), `transitive` (every open finding is transitive), `versions` (the
distinct scanned versions, in text order) and `version_detail` — the same
versions with their weight, one object per version:

```json
{"version": "1.1.15", "findings_unresolved": 3, "lockfiles": 16}
```

`findings_unresolved` is that version's open findings; `lockfiles` is how
many distinct lockfiles in the repository's current lockfile snapshot
resolve the package to exactly that version (the package is matched with
the same key the lockfile graph uses: ecosystem aliases such as
`gem`/`rubygems` fold together, names compare case-insensitively, and PyPI
names fold `_` and `.` to `-`). `lockfiles` can be `0`: a direct dependency
scanned at its manifest version, or an ecosystem without lockfiles. The
entries are ordered by open findings, most first, then by version compared
segment by segment as numbers (`1.0.2` before `1.0.10`). A finding whose
package URL carries no version counts in the repository's
`findings_unresolved` but has no `version_detail` entry, so the entries can
sum to less than the repository total.

**Profile fields.** `cohort_repos` (repositories that have ever had a finding
on the package) and `repos_unresolved` (have one now); `findings` /
`findings_unresolved` (rows: one per repository × advisory × version);
`pct_unresolved`, `pct_transitive` (share of rows whose dependency is
transitive — the exposure a manifest reader cannot see); `median_days_open`
(median age of the current findings); `worst_severity`, `max_cvss`,
`n_advisories`; `distinct_versions_in_use`, `modal_version` and
`modal_version_share_pct` (over `repos_with_known_versions`); and the lead
advisory — the one on the most repositories — as `lead_advisory`,
`lead_cve`, `lead_severity`, `lead_fixed_version`, `lead_advisory_repos`.

**Scope.** The envelope's `scope` says which cohort answered (`kind`,
`group_id`, `repos`) and what answered it: `source` is `matview` when the
fleet views served the request and `live` when the cohort was aggregated on
request (or the fleet was, on a deployment without the views). An admin
without `?group` reads the **fleet** from the materialized views
`explorer_package_exposure` and `explorer_package_advisory` (Aveloxis-owned:
refreshed every `collection.supply_chain_refresh_hours`, default 24, apart
from the weekly 8Knot rebuild — see [Materialized views](../architecture/materialized-views.md)); a signed-in user without `?group` reads their own scope — every
repository their groups hold — computed live; `?group=<id>` reads that
group's repositories live (a non-admin must own the group, and its
repositories are intersected with the caller's scope; an unknown or
unowned group is `404`). The live path aggregates the cohort's findings on
request through the repository index, milliseconds for hundreds of
repositories and about three seconds for a 62,000-repository scope on the
production fleet; responses are cached for 60 seconds per caller and query.
Both endpoints require a Bearer session.

## Portal and admin endpoints (v0.27.3)

These back the aveloxis-gui portal pages (group / monitor /
pending-groups / users). Unlike the read endpoints above — which are
gated by `api.require_auth` during rollout — **every endpoint here
requires a valid `Authorization: Bearer` token unconditionally**,
even from exempt-LAN addresses and while `require_auth` is off. They
carry user context (whose groups? who approves?) that cannot exist
without an identity. The `/api/v1/admin/*` routes additionally
require the caller's user to be an administrator (403 otherwise).

Per-user:

- `GET /api/v1/me` — `{user_id, login, name, avatar_url, provider, email,
  email_pending, is_admin, scope_repo_count}` (`login` added v0.27.77;
  `name` + `avatar_url` added v0.27.84 — the home greeting and nav avatar
  render the REAL signed-in identity, stored from OAuth and refreshed on
  every login; `provider` (`github` or `gitlab`), `email` and
  `email_pending` added 2026-10-04 for the profile page: `email` is the
  forge's own address taken at sign-in, or one confirmed through the
  mailed link; `email_pending` is an address awaiting confirmation, or
  empty). `scope_repo_count` is `-1` for an administrator's session
  (unscoped); through an API token `is_admin` is `false` and the count is
  the owner's groups' (v0.29.86). The GUI uses
  `is_admin` to decide whether to render the admin navigation.
- `POST /api/v1/me/email` (a signed-in session only: an API token is
  refused `403`, v0.29.88; a sign-in older than `web.session_idle_minutes`
  is `403 {"error": "reauthentication_required"}`, 0.29.113) — body
  `{"email": "…"}`: stores the address as
  pending and mails the confirmation link, for an account whose forge gave
  no email (a private GitHub address). `200 {"sent": true}`, or `422
  {"sent": false, "message": "…"}` with the reason (not a deliverable
  address; mail not configured — `mail.site_url` and the Gmail settings
  are required; a failed save or send). The link lands on the front end's
  profile page when `web.spa_url` is set, on the web process's
  `/account/email/confirm` otherwise. The same submission the web
  process's `/account/email` form runs.
- `GET /api/v1/me/sessions` (0.29.113) — the account's live sessions:
  `{sessions: [{kind, from_web_session, current, created_at,
  last_used_at, expires_at}]}`; `kind` is `web` (a browser session of the
  web GUI) or `api` (a Bearer token: `/auth/token`'s or the web proxy's,
  both minted from a browser session: `from_web_session` is `true` while
  that session lives, `false` once it has expired — the SPA's token
  outlives it by up to 29 days);
  `current` marks the one presenting the request; `last_used_at` moves
  (at most once a minute (every half bound when the bound is under two minutes)) for browser sessions only, and is a token's
  mint time. Operator-issued API tokens are not sessions.
- `POST /api/v1/me/sessions/revoke` (0.29.113) — ends every session of the
  account, this one included: `200 {"ok": true, "ended": N}`, then `401`
  for each of them. Since 0.29.125 it needs a sign-in within
  `web.session_idle_minutes`, like the address change: `403 {"error":
  "reauthentication_required"}` otherwise (judged by the sign-in of the
  browser session the token was minted from; a token whose browser session
  is gone has none that counts). Like sign-out, it is never refused by a
  spent request quota and is not counted (0.29.114).
- `POST /api/v1/me/email/confirm` — body `{"token": "…"}` from that link,
  for the signed-in account: `200 {"status": "confirmed"}`; `200 {"status":
  "invalid"}` for a token that is not live for this account (unknown,
  expired, already used, another account's — nothing changes); `500
  {"status": "error"}` when the database failed (the link still works).
- `GET /api/v1/groups` — the caller's groups:
  `{groups: [{group_id, name, status, repo_count, favorited,
  pending_adds}]}`. `status` is `approved`, `pending`, or `rejected`
  (empty legacy values normalize to `approved`). `pending_adds`
  (v0.27.84) counts the group's pending addition requests — the GUI
  renders "N additions awaiting approval" from it, since under the
  v0.27.20 model the GROUP is approved while its ADDITIONS may pend.
- `POST /api/v1/groups` with `{"name": "..."}` — create a group (a name
  of at most 200 characters, v0.29.88).
  Groups are created `approved` (v0.27.20 — the approval unit is the
  ADDITION of not-yet-collected repos/orgs, never the group
  container). Returns `{group_id}`.
- `GET /api/v1/groups/{groupID}/repos?page=1&page_size=50&sort=name&dir=asc`
  — one page of the group's repos in a pagination envelope:
  `{repos: [...], total, page, page_size, sort, dir}` (`page_size`
  defaults to 50, capped at 100). v0.27.75: the row shape and sort
  semantics are IDENTICAL to the collection detail listing. Each repo
  row is `{repo_id, owner, name, git_url, issues, prs, commits,
  last_collected?, last_activity?, starred}` — the counts are the
  collection queue's cached cumulative gathered totals (never a
  per-request aggregation), `last_activity` is the forge's own
  `last_updated` from the latest repo_info snapshot, and `starred`
  reflects the calling user's star state. `sort` accepts `name`
  (default), `issues`, `prs`, `commits`, `collected`, `activity`;
  `dir` accepts `asc` (default) or `desc`; unknown values fall back
  and the response echoes the effective sort. The group must be the
  caller's (an administrator's session reads any group; an API token
  only its owner's): otherwise a `404`, the same answer as for a group
  that does not exist (stage 1 of the admin-console refactor, 0.29.100).
- `POST /api/v1/groups/{groupID}/repos` with
  `{"url": "https://github.com/owner/repo", "kind": "repo"}` (or
  `"kind": "org"` with an org URL) — add a repo or track an org. A
  `urls` list carries at most 1,000 URLs per add (v0.29.88): paste a
  larger set in parts, or add its organization.
  This is the "request access / request collection" affordance the
  compare picker's three-class results point at: already-collected
  repos link instantly; new repos in a pending group wait for admin
  approval before collection starts.
  Bulk paste (2026-07-21): the body also accepts
  `{"urls": ["...", "..."], "kind": "repo"}` — every URL lands in ONE
  batched add (one approval unit per v0.27.20). `urls` wins when both
  fields are present; the single-`url` body remains accepted. The
  response carries `submitted` plus the outcome counts
  `{linked, enqueued, pending_approval?, request_id?, registered?}`.
  `linked` counts only repositories this request newly linked into the
  group: posting a repository that is already in the group again
  returns `linked: 0`.
  When `web.auto_approve_add_limit` lets a batch through and some of its
  repositories cannot be added, the others are still added and the call
  fails with an error saying how many could not be; sending the same
  URLs again retries them (v0.29.50). Every line is parsed as a
  repository URL first (0.29.100): a missing scheme is supplied, GitHub,
  GitLab and any git host are accepted, and a line that is not a
  repository URL is reported in `invalid` (each `url: why`, credentials
  redacted) and skipped while the rest go through; a paste with no
  usable line is a `400`. A group the caller does not own is a `404`
  (the same answer as a group that does not exist); a rejected group is
  a `409`; a URL longer than 1342 bytes (v0.29.54) or one the database
  refuses (such as one with a NUL byte; v0.29.52) is a `400`;
  repositories that could not be added and any server-side failure are
  a `500` with a plain message and no database text (v0.29.51). Every
  refusal body is JSON `{"error": "…"}`.
  Org outcomes (v0.27.84): `registered: 1` means the org is tracked
  NOW — admin adds always register, and a non-admin's add of an org
  that is ALREADY registered in a group that is not rejected auto-approves (it adds zero
  new collection: the org's repos are already tracked and its future
  repos already auto-enqueue via the existing registration; an
  auto-approved audit row is still recorded). A non-admin's add of a
  NEW org returns `pending_approval` — registering a new org is an
  open-ended future-repo commitment, so it awaits admin review.
  Orgs stay one per request — a multi-URL `kind: "org"` body is a 400.
  An add that would take the account past its repository allocation
  (v0.29.89) adds nothing and answers the `capacity_limit` body (see
  "Rate limits").
- `POST /api/v1/groups/{groupID}/repos/{repoID}/remove` — removes a
  repository from one of the caller's groups (v0.29.89). The repository
  stops counting toward the account's allocation once no other group of
  theirs holds it. `404` for a group that is not the caller's; `404` `that
  repository is not in that group` when the repository was not in the group
  (v0.29.91; before, the answer said removed either way).
- `GET /api/v1/groups/{groupID}/orgs` — the organizations tracked in
  the group (2026-07-21; read-only — registration goes through the
  POST above with `kind: "org"`). Envelope:
  `{orgs: [{org_request_id, url, name, platform, last_scanned?}]}`.
  `last_scanned` is omitted until the scheduler's org scan first
  visits the org. The group must be the caller's (an administrator's
  session reads any group; an API token only its owner's): otherwise a
  `404`, the same answer as for a group that does not exist.

Admin-only:

- `GET /api/v1/admin/users` —
  `{users: [{user_id, login, email, provider, is_admin, created_at,
  last_seen}]}`. Since v0.27.89 `created_at` is the REAL join date
  (INSERT-only `users.created_at`) and `last_seen` is
  `data_collection_date`, which every login re-stamps. Rows that
  predate v0.27.89 carry the migration's honest last-touch
  approximation as their join date (the table had no earlier
  timestamp to backfill from), so for those two fields start equal
  and diverge from the next login onward.
- `POST /api/v1/admin/users/{userID}/admin` with
  `{"admin": true|false}` — promote/demote; the field is required
  (0.29.100: `{}` used to demote the account). Self-demotion is refused
  (`400`). A demotion that would leave no admin at all is a
  `409` with `refusing to demote the last admin — promote another user
  first` (it was a `500` before 0.29.69); the count and the write
  are one locked transaction, so two demotions deciding at once cannot
  both pass. No such user is a `404`.
- `POST /api/v1/admin/users/{userID}/sessions/revoke` (0.29.113) — end
  every session of an account (a lost device, a suspected takeover): its
  web sessions, `/auth/token` tokens and the web proxy's tokens are
  deleted, each `401` at its next request; operator-issued API tokens are
  not touched. `200 {"ok": true, "ended": N}` (`0` for an account with
  none); a non-integer id is `400`. Naming the caller's own account is the
  same sensitive change as `POST /api/v1/me/sessions/revoke` and takes its
  rule: `403 {"error": "reauthentication_required"}` when the token's
  sign-in is older than `web.session_idle_minutes` (0.29.129). Logged.
- `POST /api/v1/admin/groups/{groupID}/reject` — reject a group: the
  group-level abuse lever (v0.27.20); it takes no further additions and
  its organizations stop being listed; its repositories stay. `404` for a
  group that does not exist. The legacy pending-group approval —
  `GET /api/v1/admin/groups/pending` and the `approve` decision — is gone
  since 0.29.100: groups have been born approved since v0.27.20 and the
  migrate converted every pending group then; the additions queue below
  is the approval unit.
- `GET /api/v1/groups/{groupID}/pending-adds` — the group's own
  awaiting-approval content (v0.27.20): repo URLs from pending
  add-requests plus pending org registrations, each with
  `request_id`, `kind`, `url`, `created_at`. The group must be the
  caller's (an administrator's session reads any group): otherwise a
  `404`, the same answer as for a group that does not exist; a
  server-side failure is a `500` without database text (v0.29.52).
  Envelope: `{pending: [...]}`.
- `GET /api/v1/admin/add-requests` — the v0.27.20 per-add approval
  queue: pending additions of not-yet-collected repos/orgs by
  non-admins. Each entry carries the requester (`user_login`,
  `user_email`), group, `kind` (`repos` | `org`), `item_count`,
  up to 10 `sample_urls` (or `org_url` for org requests), and
  `created_at`. Envelope: `{pending: [...]}`.
- `POST /api/v1/admin/add-requests/{requestID}/{decision}` where
  decision is `approve` or `reject` — decide one add-request.
  Approving a `repos` request creates + enqueues + links each item
  in the background (resumable — re-approving picks up unprocessed
  items); approving an `org` request registers the org for tracking
  (the scheduler's next org-scan tick collects its repos; re-approving
  an approved org request whose registration is missing registers it,
  returns `changed: true` and notifies the requester). The
  requester is notified by email when a mailer is configured.
  Response: `{ok: true, changed: bool}` — `changed=false` means the
  request was already decided (idempotent double-click). A request id that
  does not exist answers `404`. An org request that can never be registered
  answers `409` with the reason and "reject the request": an org that is
  not on this deployment's GitHub host or GitLab instance, a URL carrying credentials, or a
  request created before v0.29.54 whose URL is longer than the registration
  index holds (2,684 bytes).
- `GET /api/v1/admin/monitor/stats` — `{queue: {status: count}}`:
  `queued`, `collecting` (real jobs), `draining` (repos parked by the
  startup staging drain or by heal-collection-gaps, v0.29.64) and `total`.
- `GET /api/v1/admin/monitor/queue?page=1&q=augur` — the collection
  queue, up to 100 rows per page (`page_size`, default 100; since
  0.29.109 — earlier releases always answered 100), optional search. Each job carries the
  repo label (`owner/name`), status, priority, due_at,
  last_collected, last_error, gathered issue/PR/commit counts, AND
  the forge-reported meta counts (`meta_issues`, `meta_prs`,
  `meta_commits` from the latest repo_info snapshot) for
  gathered-vs-metadata comparison.
  Sortable (v0.29.0): `?sort=<key>&dir=asc|desc` with keys `repo`,
  `status`, `priority`, `due`, `last_run`, `issues`, `prs`,
  `commits`, `meta_issues`, `meta_prs`, `meta_commits` — resolved
  through a server-side allowlist (unknown keys keep the default
  collecting-first composite ordering); the envelope echoes the
  EFFECTIVE `sort`/`dir` (an unknown key echoes BOTH as `""` — the
  composite ordering has no single direction, so a caller's `dir` is
  never parroted when it was not applied). The `meta_*` keys order by the latest repo_info snapshot
  and are API-only — the SPA's paired "(ours / meta)" headers sort the
  gathered half. When a batched read behind the page fails (since
  0.29.109) the envelope carries `warnings` (an array of sentences:
  names unreadable — every `repo` is then the id; counts unreadable —
  the counts show 0) and the failure is logged; the key is absent
  otherwise.
- `POST /api/v1/admin/monitor/queue/{repoID}/prioritize` — the SPA
  monitor's "Boost" button (v0.27.14). Pushes the repo to priority 0,
  makes it immediately due, and sets its status to `queued` — the
  exact same `PrioritizeRepo` store call the legacy :5555 monitor's
  `/api/prioritize/{repoID}` makes. 404 when the repo has no queue
  row; 400 for a non-numeric id; 409 with the text `repository already collecting data` when a
  worker holds the row (status `collecting`): nothing is changed then, and the request is
  made again when that collection has finished (since 0.29.335).
  Returns `{ok: true, repo_id}`.

## Collections (v0.27.63)

Admin-curated groups-of-groups for the GUI home page ("Apache
Graduated", "CNCF Sandbox", …). A collection joins to LIVE
`user_groups` — never a frozen repo list — so admin org-groups that
auto-grow via org scans keep their collections fresh for free. Only
admin-owned groups may be members (link-time check). Mutations are
POST-everywhere because the CORS `Allow-Methods` header only
advertises GET/POST.

Reads (any authenticated user):

- `GET /api/v1/collections` — `{collections: [{collection_id, name,
  description, position, groups, repos, starred, created_at}]}`, repo
  counts deduped across member groups. Ordering (v0.27.70): the
  CALLER's starred collections first, then position, then name.
  `starred` reflects the calling user only — stars are a per-user
  sort preference, never a visibility control (every collection is
  visible to every authenticated user).
- `PUT /api/v1/collections/{collectionID}/star` /
  `DELETE .../star` — star / unstar the collection for the signed-in
  user (mirrors the repo-star routes). Both idempotent; PUT on a
  nonexistent collection returns 404. Response
  `{ok, starred}`.
- `GET /api/v1/collections/{collectionID}?page&page_size&sort&dir` — (`404`
  for a collection that does not exist, 0.29.100; `dir` is echoed as the
  direction applied, `asc` or `desc`) —
  member groups (each with live repo count) + one page of the deduped
  repo set: `{collection_id, groups, repos, total, page, page_size,
  sort, dir}`. Page size defaults 50, caps 100. v0.27.74: rows carry
  `issues`, `prs`, `commits` (the queue's CACHED cumulative counts —
  the monitor's numbers, never per-request aggregation),
  `last_collected`, `last_activity` (the FORGE's own last_updated
  from the latest repo_info snapshot — deliberately not a live
  per-table MAX, keeping page renders cheap at 3K-repo collection
  scale), and the calling user's `starred` flag. `sort` ∈ name |
  issues | prs | commits | collected | activity (allowlisted
  server-side; unknown falls back to name), `dir` ∈ asc | desc;
  repo_id is always the stable tiebreaker. The envelope echoes the
  EFFECTIVE sort/dir.
- `POST /api/v1/collections/{collectionID}/copy` with `{group_id}`
  (must be the caller's) or `{group_name}` (find-or-create for the
  caller; at most 200 characters, a `400` past it since 0.29.100) — links every repo of the collection into that group and
  returns `{added, group_id}` (repos already in the group no-op); a
  collection that does not exist is a `404` (0.29.100; it answered 200
  and linked nothing).
  **Never enqueues collection and never creates add-requests**:
  collection repos are already tracked, and approval only ever gates
  NEW collection (v0.27.20). The caller's auth scope and home cache
  are invalidated so the repos are visible on the next request.

Admin mutations (requireAdmin):

- `POST /api/v1/admin/collections` `{name, description, position}` →
  `{collection_id}`. Name is globally UNIQUE: a taken name is a `409`
  (0.29.100; it was a 500).
- `POST /api/v1/admin/collections/{collectionID}` `{name,
  description, position}` — update in place; `404` for a collection
  that does not exist, `409` for a taken name (0.29.100; both were 500s).
- `POST /api/v1/admin/collections/{collectionID}/delete` — removes
  the collection; member links cascade, member groups are untouched;
  `404` for a collection that does not exist (0.29.100; it answered 200).
- `POST /api/v1/admin/collections/{collectionID}/groups`
  `{group_id}` — link an ADMIN-OWNED group (400 for a group owned by
  a non-admin; `404` for a collection or a group that does not exist,
  0.29.100; linking an already-linked group is an idempotent ok).
- `POST /api/v1/admin/collections/{collectionID}/groups/{groupID}/remove`
  — unlink; the group and its repos are untouched; `404` for a
  collection that does not exist. Every administrative body on these
  routes is bounded (64 KiB) and read by one decoder (0.29.100).


## Window-boundary semantics (v0.27.39)

Two deliberate boundary behaviors that differ between endpoint
families — documented so cross-referencing them is not mistaken for a
data bug:

- **`until` inclusivity differs**: `/repos/{id}/timeseries` and the
  Augur metrics' `end_date` (since 0.29.99) treat the end day as
  INCLUSIVE (the named day's data appears — the handler shifts by +1 day
  internally); `/compare` treats the parsed date's midnight as EXCLUSIVE.
  Changing `/compare` would break existing consumers, so that divergence
  is documented rather than converged.
- **`/compare` ends at the last COMPLETE bucket** (v0.27.39): the
  in-progress week/month is never served as a data point — pre-fix it
  made every active repo's final point droop and painted phantom
  anomaly dots on trend charts. Request an explicit `until` inside a
  bucket and the series still ends at that bucket's start.
- **Commit bucketing is one rule since 0.29.99**: the Augur-compat
  metric routes, `/compare` and `/timeseries` all bucket commits by the
  UTC day of `cmt_author_timestamp`. (Until 0.29.98 the Augur routes used
  the author's LOCAL date, `cmt_author_date`, Augur's historical semantic,
  so the same commit could land in adjacent days across the two
  families.) A commit whose author date could not be parsed has no
  timestamp and is counted by no family.
