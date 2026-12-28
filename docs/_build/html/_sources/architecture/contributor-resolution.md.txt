# Contributor Resolution

Contributor resolution is the process of mapping platform user references — login names, numeric platform user IDs, commit-author emails, mailing-list sender emails — to canonical contributor records in the database. It is one of the most heavily-exercised paths in aveloxis: every issue reporter, PR author, review author, message author, event actor, commit author, and mailing-list sender triggers it.

The whole subsystem has three layers worth keeping distinct in your head:

1. **Data origins** — *where* a contributor reference enters the system (API actors, git commit authors, mailing-list senders). Each origin hands off a `login`, a `platform_user_id`, an email, or some subset.
2. **Shared processing** — the resolution logic the origins funnel through. Login/ID references go through `ContributorResolver.Resolve`; **bare emails** (commit authors, mailing-list senders) go through one shared chain, [`ResolveEmailToIdentity`](#shared-emailidentity-resolution).
3. **Identity** — the canonical `contributors` row (`cntrb_id`) every origin ultimately maps to, and the guarantees about it.

This document is the **public contract** for contributor data in aveloxis. The contract has thirteen rules covering identity-key determinism, immutability, deduplication, enrichment, and FK integrity. Operators rely on these guarantees when writing analytics queries against `aveloxis_data.contributors` and its child tables.

If you are looking for the high-level resolution flow, jump to [Resolution flow](#resolution-flow). If you are diagnosing a specific data-quality concern, jump to [Data-quality FAQ](#data-quality-faq) or [Diagnostic queries](#diagnostic-queries).

---

## What a contributor record represents

A row in `aveloxis_data.contributors` represents one **person or bot** that interacts with repositories aveloxis tracks. The same person may have a GitHub identity (`gh_user_id`, `gh_login`), a GitLab identity (`gl_id`, `gl_username`), one or more commit-author emails, or any combination of these. The `cntrb_id` UUID on the row is stable and is referenced from 16+ child tables (commits, issues, PRs, messages, reviews, events).

The schema separates three concerns:

- **`aveloxis_data.contributors`** — one row per individual; carries denormalized `gh_*` / `gl_*` columns for backward-compatible Augur queries and the canonical email (`cntrb_canonical`).
- **`aveloxis_data.contributor_identities`** — one row per `(platform, platform_user_id)` observation; the relational truth for "this person has this account on this platform."
- **`aveloxis_data.contributors_aliases`** — one row per distinct commit-author email, and per later address a forge reported for a contributor it names by number ([R5](#r5-email-aliasing)); maps alternate emails back to the canonical contributor.

A contributor with both a GitHub and a GitLab identity has one `contributors` row and two `contributor_identities` rows. A contributor with three different commit emails has one `contributors` row and three `contributors_aliases` rows.

---

## Where contributor data comes from

Three independent origins feed contributor data. They differ in *what identifier they carry* and *which resolution path they take*, but all converge on a single `contributors` row.

| Origin | Entry point | Identifier it carries | Resolution path |
|---|---|---|---|
| **Platform API actors** (issue/PR/review/comment authors, event actors) | Staged collector → `ContributorResolver.Resolve` | `login` + `platform_user_id` (+ name, email) | Login/ID lookup → deterministic-UUID INSERT ([Layer 1](#layer-1-api-phase-resolution-during-collection)) |
| **Git commit authors** | Facade → `CommitResolver.ResolveCommits` | a bare commit-author **email** (rarely a noreply login) | Commit-specific SHA lookup, then the [shared email→identity chain](#shared-emailidentity-resolution) ([Layer 2](#layer-2-git-phase-resolution-after-facade)) |
| **Mailing-list senders** | `MailingListProcessor` (drains staged email) + the sender-resolve ticker | a bare sender **email** (+ display name) | The [shared email→identity chain](#shared-emailidentity-resolution) ([Layer 3](#layer-3-background-tasks)) |

The key structural point: **the two email-bearing origins (commits, mailing-list senders) share one resolution chain.** A commit author and a mailing-list sender with the same email resolve to the same `contributors` row, and an email that resolves to a platform identity *later* (as the DB fills) is reconciled by the same background machinery for both. This is deliberate — see [Shared email→identity resolution](#shared-emailidentity-resolution).

---

## Contract rules

The thirteen rules below define what the system promises about contributor data. They are referenced by ID throughout the codebase (search for "R1", "R2", etc. in code comments).

### R1: Identity-key determinism

When `(platform, platform_user_id)` is known with `platform_user_id > 0`, `cntrb_id` MUST equal `PlatformUUID(platform, platform_user_id)`. This produces an Augur-byte-compatible UUID encoding the platform byte and the user ID. Two independent collections of the same GitHub or GitLab user produce the same UUID — cross-database joins on `cntrb_id` work without content drift.

When `platform_user_id == 0` (commit author with no resolved platform user), `cntrb_id` is a random `gen_random_uuid()`. This is the only legal source of nondeterminism, typically affecting <1% of contributors.

A row that existed before the numbered observation keeps its id (R2): a row made from a login alone, or an email-only row the address search linked, that a numbered observation is attached to under the rules of [Login is not identity](#login-is-not-identity). The id is derived in one place, `forgeUser.contributorID` in `internal/db/forge_user.go`, which is `PlatformUUID(platform, platform_user_id)` where `platform` is the server's own `platform_id`: github.com is 1, the database's GitLab server 2, and every other GitLab server an id of 100–199 (the range a later release registers servers in). A user of one server and the user of the same number on another are two people with two ids, which differ in byte 0.

### R2: Identity-key immutability

Once `cntrb_id` is written, collection MUST NOT change it. No collection path updates `cntrb_id` on an existing row. Two operator-run commands do, on purpose and outside collection: `aveloxis migrate-cntrb-ids` (v0.22.2, one time) swaps a random `cntrb_id` for the deterministic one where the platform user id is known, and the foreign keys' `ON UPDATE CASCADE` carries the change to every child row in the same transaction; and a merge of two rows for one person re-points the loser's identity and alias rows at the winner. If a row was inserted with a random UUID and the contributor later turns out to have a `gh_user_id`, the search-resolve background task adds the `gh_user_id` to the existing row but does NOT migrate the row to the deterministic UUID. The two would differ only in the value of `cntrb_id`, and changing it would orphan every FK reference (commits, issues, PRs, messages — 16+ columns).

This rule is the reason aveloxis does not ship a 16-table merge migration. The cleanup tools in [augur-contributor-resolver](https://github.com/aveloxis/augur-contributor-resolver) exist precisely because Augur did the opposite — letting `cntrb_id` mutate post-hoc and accumulating orphans. Aveloxis prevents the bad state at the write boundary.

### R3: `cntrb_login` partial uniqueness

The partial unique index `idx_contributors_login` enforces that no two rows share the same non-empty `cntrb_login`. Empty logins are unconstrained — multiple email-only contributors can coexist with `cntrb_login = ''`.

A numbered account whose login another account's row holds also has an empty `cntrb_login`, with its login in `gh_login` or `gl_username`: a login is not an identity, and the index does not make it one. See [Login is not identity](#login-is-not-identity).

**What `cntrb_login` holds: a forge username, never a person's name.** The column is the login a forge gave for the contributor when it was first observed. A person who is known only by an address has an empty `cntrb_login`: a mailing-list sender, and a git author from a forge listing that gives a name and an address but no username and no user id (GitLab's `/projects/:id/repository/contributors`). Such a git author is stored by `EnsureGitAuthorContributors` (`internal/db/git_author_contributors.go`) as an email-only contributor: `cntrb_login` empty, the address in `cntrb_email` and `cntrb_canonical`, the author name in `cntrb_full_name`, one `contributors_aliases` row for the address, no `contributor_identities` row. It is found again by the address, in any letter case, and never by the name. Two addresses with one author name are two rows. An entry with no usable address (none, a GitHub noreply address, an automated sender's) makes no row: a name alone identifies nobody. An address that is a registered mailing list's is not recognised by that rule (only the database function `is_automation_email` knows the registered lists), so a git author with a list's address gets a row, as it did before. An existing row the address finds is not written at all: no column of it changes, the author name included, and no alias is written for it. The name is written only on a row this path makes, when it makes it. A name longer than 1,344 bytes (`MaxGitAuthorNameBytes`: what still fits an entry of the index on the lower-cased name in the worst case) is left out and the author is stored without one.

Before that change the GitLab listing's author name was written to `cntrb_login`. Three things followed, and none can happen to a row made since: the name was looked up on GitHub as if it were a GitHub login; a forge user whose login equalled the name was matched to the author's row by login and its identity written onto it; and two people with one author name shared a row. **Rows written before the change are not corrected by it.** They keep the name in `cntrb_login`, and whatever was written onto them. When such a row holds the author's address as its `cntrb_email`, it is the row the address finds: the author observed again makes no second row and changes nothing on the old one. When it holds another address (a second person with the same author name, who was folded into the first person's row), the second address gets a row of its own from then on. A staged contributor payload that an earlier release wrote with the name as its login and that this release processes is stored by its address in the same way.

**Rename edge case.** When a platform user renames between observations:

1. **The rename lands on the login column of the forge (`gh_login` for GitHub, `gl_username` for GitLab), never on `cntrb_login`.** Every path that observes a rename — `UpsertContributorFull`, the batch upsert's rename recovery, and `RenameContributorGhLogin` — updates the current-display-name mirror and leaves the first-observed login alone. The batch upsert and `RenameContributorGhLogin` write it only for the account the row belongs to ([One row, several identity rows, one mirror](#one-row-several-identity-rows-one-mirror)). `Resolve` is not one of them: an existing `(platform_id, platform_user_id)` identity returns after healing identity metadata only, so a rename seen first by `Resolve` reaches `gh_login` on the next full contributor upsert, not at that call. Because no path re-writes an established `cntrb_login`, the partial unique index cannot trip on a rename at all.
2. If the new login was already observed under a different `cntrb_id`, that other row simply keeps it. Two rows representing the same person coexist with different logins, both visible in lookup queries, until outcome 3 merges them.
3. **(v0.20.2 onward)** When `runSearchResolve` later identifies the duplicate via the search API result and calls `LinkContributorToGitHubUser`, the function performs a **logical merge** (soft-delete pattern). A row that carries another GitHub user number than the one being linked is never part of it ([Login is not identity](#login-is-not-identity)). It picks a winner by [the one winner rule](#which-row-wins-a-merge), moves the account's identity row from the loser(s) to the winner, copies non-empty fields from the loser(s) into the winner, inserts `contributors_aliases` rows so the loser's emails resolve to the winner, and sets `cntrb_deleted = 1` on the loser(s). The loser rows are NOT deleted physically (preserving R2 identity-key immutability and R10 FK integrity); they're filtered out of every lookup query via `COALESCE(cntrb_deleted, 0) = 0`. Analytics/aggregate queries that JOIN on `cntrb_id` continue to see the loser rows so historical activity stays attributed correctly.

So outcome #2 is self-correcting: the next search-resolve cycle that processes the duplicate's email cleans it up automatically.

:::{note}
Until 2026-09-11 this was not true of one path. `UpsertContributorFull`'s row-exists-by-`cntrb_id` branch wrote `cntrb_login = $2` and relied on a SQLSTATE 23505 fallback when the index tripped. Measured on the production fleet, that single statement produced **all 555** `idx_contributors_login` violations in a five-day window — and its fallback omitted the `gh_login` update too, so every one of those renames was silently lost rather than merely recovered. Removing the write removed both problems: there is no collision to recover from, and `gh_login` now lands on the first attempt.
:::

**`cntrb_deleted` semantics (v0.20.2):**
- `0` (default) — active row, returned by lookup queries.
- `1` — loser of a rename merge. Never returned by `Resolve`'s lookup-by-login to a numbered reference and never adopted by the batch upsert for one ([Login is not identity](#login-is-not-identity)); filtered out of `FindLoginByEmail`, `FindContributorIDByLogin`, `GetThinContributorLogins`, `GetContributorsNeedingSearch`, and `PopulateAffiliations` candidate selection. Still visible to analytics queries that JOIN on `cntrb_id` directly (so historical FK references continue to resolve).
- The column already existed in the schema (legacy Augur compatibility); v0.20.2 repurposes it for the soft-delete merge semantics. Pre-v0.20.2 rows are all `cntrb_deleted = 0` or NULL — both treated as active by `COALESCE(cntrb_deleted, 0) = 0`.

### R4: Identity rows are denormalized truth

Every observation of `(platform_id, platform_user_id)` produces a row in `contributor_identities` (UNIQUE on the pair). The denormalized `gh_*` / `gl_*` columns on the `contributors` row are convenience copies; when they disagree with `contributor_identities`, the latter wins.

Backfill from `contributor_identities` to `contributors.gh_*` happens via `backfillGHColumns` and the mirror fill of `UpsertContributorBatch` (`backfillDenormalizedIdentity`). A row may carry several identity rows and has one mirror per forge, which describes the account the row belongs to: the batch's fill writes only the row the identity row belongs to, and only when the mirror is that account's to write ([One row, several identity rows, one mirror](#one-row-several-identity-rows-one-mirror)).

### R5: Email aliasing

Every distinct commit-author email observed for a resolved contributor lands in `contributors_aliases` with `alias_email = email` and `cntrb_id` pointing at the contributor. The `UNIQUE (alias_email)` constraint enforces that one email maps to exactly one contributor.

**An address a forge reports does not replace the stored `cntrb_email`; a later, different one is kept as an alias of the contributor the forge names by number (0.29.284).** `contributors.cntrb_email` is the first non-empty address observed for the contributor, and no path replaces it; which address that is depends on the order of observation. Nothing can correct a stored `cntrb_email` afterwards; that is the rule, not an oversight. Until 0.29.216 three write paths (the batch upsert and the two inserts of the contributor resolver) replaced the stored address with a newly observed one, and from 0.29.217 to 0.29.279 the later address was dropped. It is now kept as a `contributors_aliases` row, under the conditions below.

**`cntrb_canonical` is different: the profile's address replaces a stored one (0.29.218).** The commit resolver fills `cntrb_canonical` with the address the commit carries, only when the column is empty, and that is often a noreply or personal address. The profile enrichment later brings the forge's public address through the batch upsert, and it is the one writer that leaves noreply addresses out. The batch upsert takes a non-empty incoming canonical over the stored one, as every release to 0.29.215 did. An empty incoming value never clears a stored one. Every other writer of the column (the commit resolver, the search link, `SetContributorCanonical`, the v0.25.6 backfill, a merge) fills it only when it is empty. 0.29.216 and 0.29.217 made the batch stored-first for this column too, which left the commit address in place for good and took the organisation away from the affiliation lookups, which go by this column's domain; no host ran either release.

**Which observed addresses become an alias.** When a forge reports, for a contributor, an address that is not the stored `cntrb_email`, the batch upsert and the contributor resolver keep it as a `contributors_aliases` row (`tool_source` `aveloxis-contributor-observation`, `data_source` `Platform API`) when all of the following hold:

- **The observation names the contributor by the forge's numeric user id, the contributor is the row at that forge user's deterministic id, and the identity row for that platform and user id already belonged to it before the observation.** The deterministic id of a platform and user id is the `cntrb_id` that the batch upsert, the contributor resolver and the commit resolver give a row they create for that forge user ([R1](#r1-identity-key-determinism)). The two functions that write (`keepObservedAddress`, `keepReplacedLogins`) compute that id from the observation, and their statements write only when `contributor_identities` holds the pair for the contributor and the contributor's `cntrb_id` is that id. The identity row alone is not enough, because releases before the rules of [Login is not identity](#login-is-not-identity) made an identity row for whichever contributor a login reached, and those rows are still in a database: another person observed under that login (a recycled GitHub login, or the same username on the other forge) has an identity row that points at the stored contributor, and their address must not become that contributor's alias. A row with no number that a numbered observation adopts under those rules is not at the derived id either.
- **What that excludes.** Each of these keeps no observed address, whether or not it is the same person, because a login is not an identification:
  - An observation that carries no user id (GitLab's repository contributor listing gives a git author name and an address), whatever row its name matches. Since 0.29.288 such an author is stored by its address as an email-only contributor of its own ([R3](#r3-cntrb_login-partial-uniqueness)), and its name is matched against nothing.
  - A row with a random id (one written before deterministic ids, or one made from a name or from a commit author with no forge user) that the batch upsert's login match or the resolver's login lookup linked to a forge user. The identity row points at it; it is not at that user's deterministic id.
  - A row at one forge user's deterministic id that a login match linked to another forge user (a second account on the same forge under a recycled login, or an account on the other forge with the same username). It keeps addresses for its own forge user and none for the other.
  - An email-only row that the commit resolver's address search linked to a GitHub user (`LinkContributorToGitHubUser`). The link leaves the row's id and gives it the identity row. When the batch upsert later observes that user, the observation is written to that row (its identity row is there) and no second row is made; the row keeps no later address, because it is not at the deterministic id. (Before the login rules the batch made a second row at the deterministic id and left the identity row with the first; such pairs are not merged by this.)
  - A contributor created by an observation, for that observation: it takes the address as its `cntrb_email`. A later, different address is kept from the next observation on.
  - A row with the mirrored id (`gh_user_id`, `gl_id`) and no identity row, until it has one. A row the commit resolver creates for a GitHub user is at the deterministic id and has no identity row; the first batch observation of that user makes the identity row and keeps nothing, and the next one keeps a new address.
- **A row at a deterministic id is not certainly that forge user's (known residual).** A row that a login match reached is not at the other forge user's deterministic id as collection wrote it, but `aveloxis migrate-cntrb-ids` can since have moved it there. `aveloxis migrate-cntrb-ids` must not be run to widen this: it moves a row to the deterministic id of an identity row that points at it without testing how that identity was linked, so it also moves a row that a login match linked to another person's forge account onto that account's id, and from then on that person's addresses and replaced logins are kept for the row. Whether that command should test how an identity was linked is an open decision; until then the rule above holds only for rows the command has not moved.
- **The contributor is not soft-deleted.**
- **The address is a mailbox.** A blank address, a GitHub noreply address and an automated sender's address are never an alias; the rule is the one the commit resolver uses for commit addresses. Blanks around an address are removed.
- **The address is new for the contributor.** Addresses are compared without regard to letter case. The stored `cntrb_email` is not its own alias, and an address the contributor already has as an alias, in any letter case, makes no second row.

**An address that another contributor already holds stays where it is.** A holder is a contributor with an alias row for the address, or another live contributor whose own `cntrb_email` it is. If the holder is a live contributor, nothing is written and nothing moves: one address observed for two contributors is either two rows for one person or one address used by two people, and collection does not decide which. It is reported, once per batch, in a `contributor observation: addresses or replaced logins not kept` WARN with the count and the first pair of contributor ids (the contributor resolver, which has no batch, reports as its count reaches 1, 2, 4, 8 and so on). If the only holder is soft-deleted (the loser of a merge) and its alias row is for exactly that address, the row moves to the live contributor, as it does for commit addresses. If the only holder is soft-deleted and has the address in another letter case, nothing is written, nothing is sent and nothing is reported: the other-case row stays with the soft-deleted contributor as it is, and a soft-deleted contributor is never reported as a contributor that holds an address. No alias row is ever deleted by an observation.

**What is still not kept.** Within one batch, entries that name the same forge user (the same platform and user id) are merged before they are written, and one address per contributor is taken from a batch: the address of the first of those entries that carries an address that may be kept (not blank, not a noreply address, not an automated sender's). An entry with no such address is passed over. An entry with no user id is a login alone: it is not merged into a numbered entry of the same login, never supplies an address, and is written after the numbered entries, to the row that holds its login. (Before the login rules entries were merged by login, so two accounts under one login became one contributor.) The contributor resolver remembers a forge user for the length of a collection run, so a second, different address for the same user in the same run is not seen until the next run. The resolver keeps an address only for a forge user it finds by id and whose contributor is the row at that user's deterministic id; when it finds the row by login, or creates it, it keeps none, and a row it once linked by login keeps none on later runs either. `LinkContributorToGitHubUser` and `RenameContributorGhLogin` receive no address and keep none; a merge they perform turns the loser's `cntrb_email` into an alias as before. Addresses that were dropped before this was built are not recovered: they are kept the next time a forge reports them.

**The alias write is an optional step.** It runs after the contributor and identity rows are written, in a savepoint of its own (the batch) or a transaction of its own (the resolver), and it waits for a lock no longer than the server's `deadlock_timeout`. A step that cannot have its lock in that time, or that fails, is skipped and counted in the same WARN (`steps_skipped_lock_not_free`, `steps_failed`); the batch or the resolution it belongs to is complete either way, and the address is kept the next time it is observed. An address that is the stored one or already the contributor's alias costs no statement, and neither does an address for a contributor that keeps none or one that only a soft-deleted contributor holds in another letter case: the statement that writes or reads the contributor reports what is stored, and the alias write is sent only when it can write.

The batch upsert also still puts a reported address on the identity row's `email` when the observation names a platform user id (a non-empty value replaces, as before). The alias rows for commit-author addresses, for mailing-list senders and for the loser of a merge are written as before.

0.29.216 kept such addresses with a step that wrote the alias for a contributor matched by `cntrb_login` alone: two people whose git `user.name` is "root", or a name that equals another forge's login, match one row, and each one's address became that row's alias. 0.29.217 removed it. The conditions above are what replaced it.

If an email is observed under two different `cntrb_id`s, that is a duplicate-contributor bug, not a multi-mapping. Use the [Diagnostic queries](#diagnostic-queries) to detect this case.

**Consumer (v0.27.91): the affiliations map.** `PopulateAffiliations` builds its domain→company candidates from contributor profile emails PLUS the `contributors_aliases` bridge — the alias rows are what surface institutional domains seen only in git log (a gmail-profile contributor committing as `person@university.edu`). Before v0.27.91 that signal was (incorrectly) sought via an hourly join against the ~500M-row `commits` table, which could only ever return domains the profile query already had and whose parallel DISTINCT sort exhausted the production host's memory on 2026-08-16, crashing both Postgres backends and `aveloxis serve`. A commits-table join is now banned from `affiliations_populate.go` by the `TestPopulateAffiliationsNeverTouchesCommitsTable` tripwire. Both candidate queries also filter `COALESCE(cntrb_deleted, 0) = 0` — the merge-loser exclusion this document's R3 section has always claimed for `PopulateAffiliations` is real in code as of v0.27.91.

**A known limit of the map (0.29.219).** The profile query pairs `cntrb_email` with `cntrb_company` from one row. Since 0.29.216 `cntrb_email` is the first address observed, and `cntrb_company` is the latest the profile enrichment brought. So a contributor who is enriched a second time, after a change of employer, votes the old address's domain for the new company. Releases to 0.29.215 replaced the address when the profile showed a new one, and then voted the new domain; when the profile showed a company and no address they also kept the old address. The map takes the most common company per domain, so a domain with several contributors absorbs one such vote; a domain with one contributor does not. The query is unchanged from the released text. Reading `cntrb_canonical` there instead was measured and not taken: that column is often the commit address when a profile shows a company and no public address, and on two fleets it would have removed or moved far more votes than it corrected. A form that reads the canonical address only when it names an organisation and is not a commit alias is planned work.

### R6: Enrichment is best-effort, cooldown-bounded

A "thin" contributor has empty `cntrb_company` AND empty `cntrb_location`. The periodic enrichment ticker calls `client.EnrichContributor(login)` to fill these fields. If the platform profile is genuinely empty (the user has not set company / location), the row's `cntrb_last_enriched_at` is stamped to `NOW()` to suppress retry for the cooldown window (30 days). A lookup that fails with an answer about the login (not found, gone, not visible, or a request the forge rejects) is stamped the same way. Since v0.29.55, a lookup that fails without such an answer (a rate limit, a transient or auth failure, a shutdown, an empty key pool, a cut-off response, or any other error) is **not** stamped: it is retried on the next tick and counted in one `contributor enrichment: lookups failed without an answer about the login` WARN per run. Search resolution and mailing-list sender resolution follow the same rule for their attempt stamps (`search resolve: searches failed without an answer` and `mailing-list: sender resolves failed without an answer` WARNs), and a search response that does not decode is such a failure, not a "no match".

**Two lookups, each on its own forge and only with evidence (0.29.283).** The GitHub half looks a contributor's stored login up on GitHub, and only when there is GitHub evidence for that login: `gh_login`, or a GitHub identity row with a forge user id, carries it (compared without case). The GitLab half looks a contributor up on GitLab by its numeric `gl_id` (`GET /users/:id`), when the row has one and no GitHub evidence, and writes only the company and the location, only where they are empty, and only onto the row that carries that id. A contributor with neither kind of evidence is not looked up anywhere. That includes a GitLab project's git contributors: GitLab lists them by git author name and address only. They are stored with an empty login ([R3](#r3-cntrb_login-partial-uniqueness)); a row written before that rule holds the name in the login column. Before 0.29.283 such a row was looked up on GitHub by that name, and a same-named GitHub account, another person, had its profile and its GitHub identity written onto the row (0.29.278 left out only rows that carried GitLab evidence, which these do not). Rows written that way are not corrected by this release, and a row that got a GitHub login that way now counts as having GitHub evidence. A login-only contributor gets its forge identity from the commit resolver and the address search.

**A row with an empty `cntrb_login` is not looked up on GitHub**, even when it carries a GitHub user id and its login in `gh_login`. The lookup offers a row by its `cntrb_login`. When that was decided the answer was written back by login (the batch upsert's conflict target is `cntrb_login`, and the cooldown stamp was by `cntrb_login`), so it could not reach that row: it would land on the row that holds the login in `cntrb_login`, which may be another person, or create a second row for the same person. The answer is written back beside the row's own id now (next paragraph), but such a row is still not offered, and keeps a thin profile until the lookup offers rows by their `gh_login`.

**An answer is written only for the row it was asked for.** GitHub is asked by a row's login, and a login is not an identity ([Login is not identity](#login-is-not-identity)): the account that answers is whichever holds the login today. The collector hands each answer to the store beside the **id of the row it asked about** (`RecordEnrichmentAnswers`), and rows are stamped by that id. When the answer's GitHub number differs from a GitHub number the row carries (a positive mirror number, a numbered GitHub identity row, or the row's own derived id), the answer is another account's: nothing of it is written, to that row or to any other, the row is stamped so that it is not asked again before the cooldown, and the pass reports its count in one line (`contributor enrichment: answers that were not the offered contributor's were not written`). Any number the row carries counts: a row that carries two GitHub numbers (its own, and the identity row of a second account an earlier release attached) differs from every answer and is not filled by the enrichment. The enrichment never makes a contributors row: an account it alone has heard of was not observed acting. Where the batch upsert would have made one for an answer (GitHub spells the login in another letter case than the row holds it in; a row numbered on GitLab whose address differs from the answer's), nothing is written and the answer is counted in the same line. A row that carries no GitHub number takes its answer as before. The pass costs what it did (the batch upsert's statements and one stamp for each answer, by primary key) and one statement more, which asks for all its answers at once whose account each is.

**An identity with no forge user id has no identity row (0.29.278).** `contributor_identities` is keyed by platform and user id. `Resolve` has written no row for id 0 since v0.27.108; the batch upsert did until 0.29.278, so every such identity of a platform shared one row. The login observation in `contributor_login_history` is still recorded.

Two separate cooldown columns on `contributors` track two distinct background tasks:

- `cntrb_last_enriched_at` — `runEnrichment` cooldown (the separate `ResolveEmailsToCanonical` pass was removed in v0.29.68; it had not run since v0.19.7).
- `cntrb_last_search_attempted_at` — `runSearchResolve` (search-by-email) cooldown.

Without these cooldowns, every periodic tick would re-process the same "genuinely empty" rows forever, wasting GitHub Search API and core API quota.

A third stamp of the same kind is on another table (since 0.30.5): `aveloxis_data.unresolved_commit_emails.last_tried_at`. It is the commit resolver's 30-day hold on a commit author address that GitHub has no account for. It is written per address, not per contributor: the address resolved to no contributor. [R12](#r12-commit-author-resolution-chain-order) describes it.

### R7: Cached resolution on the hot path

Every UserRef observed during staged collection MUST go through `ContributorResolver.Resolve` (defined in `internal/db/contributors.go`), not a direct `UpsertContributor` call. The resolver caches `(platform, user_id) → cntrb_id` for the lifetime of the collection job. Two observations of the same user inside one repo's data hit the cache; across workers (different repos), each worker pays the cache-miss SELECT.

This rule is the input to the planned process-wide cache (Phase C of the internal refactor plan (not part of the published tree)), which lifts the cache to fleet scope.

### R8: Bulk operations dedup before flushing

`UpsertContributorBatch` MUST deduplicate in memory ("richest data wins") before flushing in a single transaction. An entry is keyed by the forge user it names (the forge and the number) when it names one, and by its login only when it has no number ([R5](#r5-email-aliasing), [Login is not identity](#login-is-not-identity)): two entries with different numbers under one login are two contributors, one account listed under two logins is one, and an entry with no number is not merged into a numbered entry of its login. Entries of one key are merged; the address that may be kept as an alias is the first usable one of the key. Per-row `UpsertContributor` calls in a tight loop are forbidden — that pattern produced 14,000 single-row transactions per enrichment cycle on a 100K-repo fleet (v0.18.28 pre-fix) and induced deadlocks on the contributors hot index.

The batch path is used by:

- `EnrichThinContributors` (after the periodic enrichment ticker; through `RecordEnrichmentAnswers`, as a batch that fills rows and makes none, [R6](#r6-enrichment-is-best-effort-cooldown-bounded))
- The staged processor's `processBatch` (for `EntityContributor` payloads)
- The legacy `Collector.collectContributors`

### R9: Idempotent re-collection

Every contributor INSERT carries an `ON CONFLICT` clause. Re-collecting the same repo produces the same final state — `DO UPDATE` coalesces non-empty incoming fields into existing fields without overwriting non-empty existing values. This is verified by the `TestAllDataInsertTablesHaveOnConflict` source-contract test.

### R10: Foreign-key integrity

Every `cntrb_id` referenced from a child table MUST exist in `contributors`. The resolver creates the parent row before any child row references it. This is what prevents the orphan-FK problem that drove the augur-contributor-resolver post-hoc fix scripts.

### R11: Search-resolve never modifies identity

The `runSearchResolve` background task and its `LinkContributorToGitHubUser` worker function MUST NOT modify `cntrb_id` (R2) or `cntrb_login` (R3). They only backfill `gh_user_id`, `gh_login`, the audit column `cntrb_last_search_attempted_at`, and add a `contributor_identities` row.

They do that only for a row that is not a numbered GitHub user yet. A row that already is one is not searched for, and a link sent for a row that belongs to another numbered GitHub account writes nothing but the attempt stamp ([The address search](#the-address-search)).

### R12: Commit author resolution chain order

`CommitResolver.resolveOne` tries these steps in this exact order for each unresolved commit, and stops at the first one that answers:

1. In-memory hash cache — same SHA seen this job
2. In-memory email cache — same email seen this job. A "not found" answer is cached too, so it answers here for the address's other commits
3. `ParseNoreplyEmail` — extracts login + user_id from `12345+username@users.noreply.github.com` (free, no API call)
4. Bot/junk email skip
5. `FindContributorByEmail` — DB lookup against existing `cntrb_email` / `cntrb_canonical` / `contributors_aliases`, comparing the address exactly as the commit spells it, letter case included; it answers with the contributor ROW, and the commit is attributed to that row. The row's empty mirror profile is copied from its account's identity row (`FillGitHubMirrorProfile`, below), once per row per run
6. GitHub Commits API (`/repos/{o}/{r}/commits/{sha}`) — one request (commit-specific; uses the SHA, not the email). It takes only the account GitHub links to the commit's **author** ([below](#only-the-authors-account-is-taken-0305))
7. The **shared API tail** `ResolveEmailViaAPI` (Search API by email → global commit-search by author-email) — 1–2 search-budget calls

Two checks sit between steps 5 and 6. Neither makes a request. A commit that is no longer on the default branch is skipped once the run has listed the branch (it lists it after the first 422 from step 6), and counted as `not_on_default_branch`. Then an address under the [unresolved-address hold](#the-unresolved-address-hold-0305) stops here: steps 6 and 7 are not run for it.

Steps 1–5 make no API request. Steps 6 and 7 do. Step 7 is NOT commit-specific — it is the same chain the mailing-list sender resolver uses (see [Shared email→identity resolution](#shared-emailidentity-resolution)). The commit resolver keeps its SHA lookup (step 6) ahead of it because the SHA is a stronger signal than an email for a commit.

**How often an address is asked about.** Within one run, an address that gets an answer from steps 6 and 7 is asked about once: the answer, a hit or a miss, is kept in the email cache and replayed for the address's other commits. The cache is keyed by the address exactly as the commit spells it. An address whose search failed without an answer (a rate limit, a transport failure, a server error) is not cached. Each of its further commits gets the step-6 lookup, and when that names no author the commit is counted as `transient_skipped` and no search is sent for it. Across runs, a commit that was resolved is not read again. A commit that stays unresolved is read again at every collection of its repository. Until 0.30.5 its address was then asked about again every time. Since 0.30.5 the hold below stops that for an address GitHub has answered about.

#### Only the author's account is taken (0.30.5)

The answer of step 6 can name two GitHub accounts: the one linked to the address the commit was **authored** with, and the one that **committed** it. The resolver reads the first and does not read the second.

Until 0.30.5, when the answer named no author account, the resolver took the committer's account instead, if the answer named one. The committer is the account that applied the commit, and often not the person who wrote it: the account GitHub commits web edits and merges with, a mirror bot, a maintainer who applied a contributor's patch. Each such commit was credited to that account, and the author's address was written as that account's alias.

The fallback is removed. A commit whose author has no linked account goes on to step 7, and when the searches find no one either it stays unresolved: `cmt_author_platform_username` stays empty, and no contributor row and no alias is written for it. No rule on names or addresses replaces the link. A committer whose name equals the author's is still not taken.

This costs requests. A commit that the fallback ended at step 6 now reaches step 7: one or two search requests the first time a run meets its address, at every collection until the address is held. `search_attempts` and `search_time` on the completion line rise for such a repository, most of all at the first collection of a long history.

**Attributions stored before 0.30.5 are not changed by it.** A commit already credited to its committer keeps that login and that contributor. An address the fallback wrote as an account's alias still resolves to that account at step 5, for commits collected after the upgrade too.

The commit resolver runs for GitHub repositories only. Commits of GitLab repositories and of other git hosts were never credited to a committer's account, and no hold applies to them.

Step 6 has four answers, and the run's completion line counts each ([What the run logs](#what-the-run-logs)):

| Answer of step 6 | What the resolver does | Counted as |
|---|---|---|
| 200, an account is linked to the author | The commit is resolved to that account | `api` |
| 200 for the commit that was asked about, no account linked to the author | Goes on to step 7 | `lookup_no_link` |
| 404 | Goes on to step 7. It says nothing about the address | `lookup_not_found` |
| 200 with a body that names no author account and is not the commit that was asked about (no `sha`, or another one) | Goes on to step 7. It says nothing about the address | `lookup_unrecognised` |

Any other failure of step 6 is not an answer: nothing is cached and nothing is stamped for the address. One of them has rules of its own, the 422.

#### When the commit lookup answers 422

GitHub can refuse a commit lookup with a 404 or with a 422. The resolver does not decide why GitHub chose one or the other; it handles the two statuses differently. A 404 is an answer (the table above). A 422 is an error:

- The commit is counted under `errors`, and the run logs a WARN `failed to resolve commit` with `hash` (the first eight characters) and `error`. The searches are not run for it.
- After the first 422 of a run the resolver lists the repository's default branch from its bare clone, once. A commit that answered 422 and is not on that branch is rewritten history: it is counted under `not_on_default_branch`, with no WARN, and from then on the run skips every commit that is not on the branch before it makes a request. The run reports the total in one INFO line, `commit resolution: unresolved commits no longer on the default branch were skipped (history rewritten upstream) — their rows are kept`. When the listing fails the run logs a WARN, `commit resolution: listing the default branch failed — commits not on it cannot be told apart this run`, and every 422 is an error.
- **After 50 errors of this kind in a row the run stops**, with the ERROR `commit resolution aborted: commits do not belong to this repo`. Its fields are `repo_id`, `owner`, `repo`, `consecutive_422`, `remaining` and `hint` (`the bare clone may be stale — delete the clone dir and re-collect`). The commits it did not reach are counted under `errors`. The stop is for a clone whose commits are another repository's: every lookup would answer 422.

**What starts the fifty again.** Any commit the run handles without an error: one that is resolved, one that ends unresolved, one answered from the run's cache, and one that is held. Any error that is not a 422 starts it again too. A commit skipped as `not_on_default_branch` or `transient_skipped` does not.

So the stop comes only when 50 commits in a row answer 422. Two cases follow.

- **A clone that is partly out of date: as in 0.30.4.** Commits that answer 422 stand between commits the run handles without an error. Unless fifty of them stand in a row, the stop does not come, and each such commit costs one lookup and one WARN at every collection. 0.30.4 behaved the same.
- **A clone that is wholly out of date and has commits of held addresses: new in 0.30.5.** A held commit is handled without a lookup, and starts the fifty again. 0.30.4 looked such a commit up, the lookup answered 422, and it counted toward the fifty. So a clone that 0.30.4 stopped at fifty can go on in 0.30.5, when commits of held addresses stand fewer than fifty apart in it. Every commit that is not held then costs one lookup and one WARN at every collection, and the ERROR with the `hint` is not logged.

#### The unresolved-address hold (0.30.5)

`aveloxis_data.unresolved_commit_emails` records the author addresses that a run ended without resolving, one row per address. Its column `last_tried_at` is the time GitHub last answered "no account" for the address. **An address is held while that time is less than 30 days old.** For a held address the resolver runs neither step 6 nor step 7. The commit stays unresolved, and is counted in `unresolved` and in `unresolved_cached`.

The hold only delays the API steps. Steps 1–5 run first at every collection, so an address that step 5 can answer resolves there whether it is held or not.

**What step 5 answers.** It answers when the address, in the spelling the commit has, names one live contributor row that has a GitHub login: the address is that row's `cntrb_email` or `cntrb_canonical`, or an alias of that row. It does not answer for a row that has no GitHub login, for a soft-deleted row, or for an address that two live rows hold as their own with no alias row to say which of the two ([Two live rows with one `gh_login`](#two-live-rows-with-one-gh_login)). Such a commit goes on to the hold check like any other. Step 5 compares exactly; see [Letter case](#letter-case-in-the-hold-and-in-the-database-lookup) below.

**What starts a hold.** `last_tried_at` is written only when both of these happened for the same commit in the run:

- step 6 answered 200 for the commit that was asked about, with no account linked to its author (`lookup_no_link`); and
- step 7 ended with an answer about the address: the user search and the commit search both found no one, or GitHub answered a search with a 422, its answer for an address that cannot be searched. The searches end at the 422.

**What does not start a hold.** None of these does:

- step 6 answered 404, or with a body that is not the commit asked about;
- step 6 failed in any other way, a 422 included ([above](#when-the-commit-lookup-answers-422));
- a search was refused with a status that is an answer, but not one about the address: for example a plain 403, a 404, a 410 or a 400. The resolver takes it as "no match" for the run. There is no WARN and no `errors` count: the commit is counted under `unresolved`, and the address is recorded without a stamp. At the default log level the only sign is an `unresolved` that rises with no `addresses_stamped` to match; at `debug` the line `commit author email search gave a definitive no-match` names the address and the error;
- a search failed without an answer: a rate limit, a transport failure, a server error. That commit is an error (`errors`, and a WARN `failed to resolve commit`), and the address's further commits in the run are counted under `transient_skipped`;
- the run ran out of API keys, or was stopped;
- the commit is not on the default branch;
- the address is an automated sender's, or the author string has no `@`. Such an address is never asked about. An automated sender's address gets a row in the table and never a `last_tried_at`.

Except in the last case, the address is asked about again at the next collection that meets one of its unresolved commits.

**How a hold ends.** A hold ends when `last_tried_at` is 30 days old. A skipped lookup does not move the stamp, so the 30 days run from GitHub's answer, not from the last collection. The next collection that meets an unresolved commit of the address then asks again, and the same answer starts a new hold. There is no configuration key for the 30 days, and no jitter: addresses stamped in the same collection cycle come due together. `serve` logs the value once at start, as `commit resolver: unresolved-address hold` with `hold`.

**What a hold costs.** An author who links the address to a GitHub account during a hold is credited through steps 6 and 7 only after the hold ends: at the first collection, 30 days or more after the stamp, of a repository that still has an unresolved commit of the address. How long after the 30 days that is depends on when the repository is next collected (`collection.days_until_recollect`, and the state of the queue). The commit is credited sooner when step 5 comes to answer for the address by another path: a live contributor row that has a GitHub login gets it, in the same spelling, as its address or as an alias.

**What the hold does not promise.** It does not bound the requests about an address to one in 30 days:

- A run reads the table once, at its start. A run that started before another repository's run stored a stamp still asks about the address.
- A stamp that could not be written holds nothing. The run counts it (`unresolved_record_failed`), logs one WARN, and the address is asked about again at the next collection.
- No stamp exists for an answer given before the upgrade to 0.30.5, so no address is held when the upgrade is done. An address that still has an unresolved commit is asked about again at the first collection that meets one, and is held from then on only when that collection's answers start a hold.
- An address that never gets the two answers that start a hold is never held. One whose commit answers 404, or whose search is refused, is asked about at every collection, as before 0.30.5.
- A run asks about an address through one of its commits: the first it reaches, in commit-hash order. When GitHub answers 404 for that commit, the address is not stamped in that run, whatever its other commits would have been answered. `lookup_not_found` counts those answers.

**Whose answer the stamp is.** The stamp records the answer of the one GitHub API the deployment collects from: github.com, or the server that `github.base_url` names. The table has no column for which server answered. After `github.base_url` is changed to another server, the stamps written from the old server's answers still hold their addresses against the new server, each until it is 30 days old.

**When the table cannot be read.** The run reads the table before it makes any request. When that read fails the run ends there, with the error `loading the unresolved-address state: ...`. `serve` logs it as a `commit resolution failed` WARN, and `aveloxis collect` records it among that repository's errors. No request is made and nothing is written. The next collection tries again.

The stamp holds no identity and never means "resolved". Nothing removes a row when its address later resolves. The row is not acted on then, because step 5 answers first.

#### Letter case in the hold and in the database lookup

For the hold, addresses are compared without letter case: a stamp written for `Ann@Example.org` holds `ann@example.org`. A row written since 0.30.5 stores the address as it was first seen, with surrounding whitespace removed.

Step 5, the database lookup, is different. It compares the address exactly as the commit spells it with `cntrb_email`, `cntrb_canonical` and `alias_email`. A commit authored as `Ann@Example.org` is not resolved by a contributor row or an alias that holds `ann@example.org`. It goes on to the hold check, and when the address is held it stays unresolved until the hold ends.

### R13: Documentation as a first-class deliverable

This document IS R13's deliverable. The contract is public. Operator-facing changes to contributor data shape MUST be reflected here in the same release that ships the code change. The source-contract test `TestContributorResolutionDocReferencesCanonicalFunctions` fails the build if any of `ContributorResolver.Resolve`, `UpsertContributorBatch`, or `LinkContributorToGitHubUser` is renamed without updating this doc.

## Login is not identity

A forge names its accounts by number. **An account of any type (User, Bot, Organization) is a contributor of its own, identified by its forge user number.** A login identifies nobody: a forge hands a freed login to the next account that asks for it, the same username on GitHub and on GitLab is two accounts, and an app's bot and the user or organisation of the same name are two accounts. So every contributor write that has a number decides by the number, and a login decides only where there is no number.

Before these rules several write paths treated a login as proof. A numbered observation under a login that a stored row held was attached to that row, whoever the row was: the row got the other account's identity row, an empty mirror column got its number, and from then on the other account's issues, pull requests and comments were counted under the row. The rules below are what replaced that. They are enforced in the statements themselves, through one owner (`internal/db/forge_user.go`): the key of a forge user, the one derivation of a contributor id from it, and the SQL fragments every write path is built from.

### Where a numbered observation goes

A numbered observation (the batch upsert, `ContributorResolver.Resolve`) is written, in this order, to:

1. **The contributor its identity row belongs to**, when the forge user already has an identity row and that contributor is not soft-deleted. An identity row that exists is never moved by collection.
2. **The row at the forge user's derived id** ([R1](#r1-identity-key-determinism)), when there is one.
3. **A row that holds its login**, only when both rules below allow it.
4. **Its own new row at its derived id** otherwise.

The three writers of a numbered observation (the batch upsert, `ContributorResolver.Resolve` and the commit resolver's `UpsertContributorFull`) go by this order, so they agree on where an account lives. All three write the account's identity row on the row they write it to (the row they make, the row they adopt, and a row of the account's that has none), so each finds the rows the others wrote.

**What the rules cost, and where.** A known contributor observed again is the bulk of every collection, so it is written by the statements of the release before the rules, each with one plain guard on the row it writes: the rules are asked once a batch (one probe finds the home of every numbered entry and what the rules say of it) and by a statement of their own only when a login finds a row that is not the account's home.

**No second row for an account that already has one.** When the account's identity row is on another row, live or soft-deleted, and no row is at its derived id, no new row is made: the resolver returns the identity's row whatever its state, so a row at the derived id would be a row nothing resolves to. The batch skips the observation, counts it, and reports the batch's count in one line (`contributor batch: observations skipped`). It is not a failure and is not reported as one. The commit resolver's upsert makes no row for it either: it returns the identity's row and writes nothing to it.

**An adoption is decided with the row locked.** A writer that is about to attach a numbered observation to a row its login found locks the row first and decides in a later statement, so that two accounts observed at once under one login cannot both be attached to it, and an account that got a row elsewhere while the writer waited for the lock is not attached to this one. The decision is the whole order above, not the two login rules alone. An adoption writes the account's identity row in the same transaction; when that row turns out to be on another row already, nothing is adopted. A writer that made a row for an account and then finds the account's identity row on another row (another session attached it meanwhile) rolls its own row back.

**Rule 1, the same forge.** A row found by its login takes a numbered observation only when the row carries no *other* user number of that forge. A row carries a number in three places, and all three are read: its mirror column (`gh_user_id`, `gl_id`), its `contributor_identities` rows, and its own `cntrb_id` when that is a derived id (a row at the derived id of a forge user is that user's row even with an empty mirror and no identity row). A soft-deleted row takes no numbered observation.

**A number is a positive number**, in each of the three places. Releases before 0.29.215 stored `0` in `gh_user_id` and `gl_id` for "no number", and nothing rewrites those rows: a mirror value of `0`, a negative one or `NULL` is no number, so such a row is adopted by the first numbered observation of its login like any row with no number (read as a number, the `0` made the row another account's and its own account a second row). The stored `0` itself stays: the mirror number is fill-only and its one empty value is `NULL`, so observation does not replace it.

**Rule 2, another forge.** A row that carries a number of another forge and none of the observed one may be the same person: many people use one handle on GitHub and on GitLab. It takes the observation, except when both sides have an address and the two differ. The row's addresses are its `cntrb_email`, its `cntrb_canonical`, the `email` of its identity rows and its `contributors_aliases` rows; the observation's is the address the forge reported with it (for the commit resolver, the commit address); they are compared without regard to letter case, trimmed, and with several on the row one that matches is enough. An address counts on either side only when it is a mailbox: a GitHub noreply address and an automated sender's address are not. When either side has no such address, the row is adopted.

Rule 2 is a heuristic. It keeps two accounts apart only when it has two addresses to tell them apart: **an account with no public address is adopted onto any row of its login that carries none of its forge's numbers.**

A row with no number of any forge (made from a login alone) is adopted by the first numbered observation under its login, as before.

**The account that is not adopted gets its own row**, at its derived id, with:

- `cntrb_login` **empty** when another row holds the login. `idx_contributors_login` is unique over the non-empty values only, so any number of rows may have none. The login is not claimed later: the holder's `cntrb_login` is its first-observed login for good ([R2](#r2-identity-key-immutability)), so it never comes free.
- its login in the login column of its own forge (`gh_login` or `gl_username`) and its number in the mirror column;
- its identity row.

Nothing is taken from, written to or merged with the row that holds the login: not a column, not an alias, not a login-history row.

Which of two accounts holds a login in `cntrb_login` is the one observed first. Within one batch it is the one with the lower number.

**A reader must not take `cntrb_login` for the login of a row.** A row's login is the first non-empty of `cntrb_login`, `gh_login` and `gl_username`. A lookup `WHERE cntrb_login = ...` does not find a row whose login was taken when it was made.

### One row, several identity rows, one mirror

A contributor row may carry several identity rows: one person with an account on each forge, and rows that earlier releases attached a second account to. It has **one mirror per forge** (`gh_user_id` and `gh_login` with the other `gh_*` columns; `gl_id` and `gl_username` with the other `gl_*` columns), and the mirror describes **the account the row belongs to**. A mirror is written from an observation only when:

- the mirror number is already that account's; or
- the mirror number is empty and the row is at that account's derived id; or
- the mirror number is empty and the row carries no other number of that forge.

So a second account whose identity row is on a row fills nothing in that row's mirror and never relabels its login. This holds for the batch upsert's mirror fill, for its rename relabel, for `UpsertContributorFull` and for `RenameContributorGhLogin`.

The number and the login of a mirror travel together: when an empty number is filled, the login beside it is set to that account's login. A stored login with no number beside it is a login nothing vouched for.

A batch entry attaches the one numbered identity it is keyed by. A second numbered account inside one entry is not attached (no collector sends one); it is counted in the batch's skipped line. A rename on GitLab is written to `gl_username`; before this it was written to `gh_login` whatever the forge.

`ContributorResolver.Resolve` fills the mirror of a row it creates at a derived id (it has the number and the login). It made such rows with an empty mirror before, which the address search read as "not yet a GitHub user".

### The address search

`GetContributorsNeedingSearch` offers a row to GitHub's user search only when the row is not a GitHub user yet: no number in `gh_user_id`, no numbered GitHub identity row, and not at a GitHub derived id. There is **no account-type filter**: a row that has only an address is linked to whatever account the search returns for it, of any type.

`LinkContributorToGitHubUser`, called with an account for a row that belongs to **another** numbered GitHub account, leaves the row alone: nothing of the account is written (no mirror, no identity row), no row is made for the account (it gets one at its own derived id when it is observed acting, as any account does), nothing is merged or soft-deleted. The search attempt is stamped, so the address is not searched again before the cooldown, the store returns `ErrContributorIsAnotherAccount`, and the scheduler reports the cycle's count in one line. `RenameContributorGhLogin` returns the same error for a row whose mirror is not the account's.

The merge candidates of both (`loadMergeCandidates`) never include a row that carries another GitHub number than the one being linked, by whichever arm it matched, and a row found by its login is a candidate only under both rules, with the address of the row being linked as the observation's: a GitLab user's row of the same login with another address is neither merged nor soft-deleted. A merge soft-deletes its losers, so a wrong candidate is data loss.

The candidates are read **under their row locks**: the link locks the row being linked, then the rows it read, in id order, and reads again, until a read finds no row it has not locked; the rename locks its row before reading it. A read with no lock decided on rows another session was changing: a link waiting for its winner's lock wrote its account onto a row another account had just been adopted onto. The live row the account's identity row is on is always a candidate (unless it carries another account's number).

Decided under those locks, three answers write nothing of the account; each stamps the search attempt of the linked row and the address search counts each kind once per cycle:

- the linked row belongs to another numbered GitHub account (`ErrContributorIsAnotherAccount`);
- the linked row is **soft-deleted** (`ErrContributorRowIsDeleted`): an earlier link of the same search batch merged it away after the batch read it. Before, the link wrote the account's mirror and identity row onto the soft-deleted row. The rename answers the same for a soft-deleted row;
- the account's identity row is on a **live row the link may not take** (`ErrAccountIsOnARowTheLinkCannotTake`): a row that carries another account's number too, the shape an earlier release left when it attached a second account to a row. Before, the link wrote the account onto the linked row as well, so it was on two live rows. The same answer when a candidate that may not lose (below) carries the account itself (its number, its identity row, or the row is at its derived id) and is not the winner: merging around it would leave the account on that row and on the winner.

A row that is (also) **another account's** is **never a merge loser**: any user number it carries, of either forge, by its mirror (`gh_user_id`, `gl_id`), its identity rows or its derived id, that is not the merged account's. One test (`isAnotherAccountsRowSQL`) decides it for the link, the rename and the operator's command, and it has one spelling: it may win when the rule below picks it, and otherwise it is left as it is, live, with that account on it. Before, the link's login arm could soft-delete such a row; the first spelling of the test read identity rows only, so a GitLab account's own row (by its derived id and its `gl_id`, without its identity row) or a row whose mirror named another GitHub account was still a loser; and the operator's command merged such a loser and moved every identity row it carried to the winner, so a second account (another forge's, or a second GitHub account an earlier release attached) went to the first account's row, or the other account's own derived-id row was soft-deleted. The command now leaves such pairs out of its sample, so they never hold its loop, and its plan line and its final line count them (`left_loser_carries_another_account`), on a dry run and when nothing is left to merge as well.

#### Which row wins a merge

One rule (`mergeWinner`) decides it for every path that merges one account's rows: the address search's link, the rename, and the operator's `aveloxis merge-cntrb-collisions`.

1. The row at the account's derived id (`PlatformUUID` of the forge and the number, R1): where every writer of a numbered observation makes and finds the account when nothing else says where it is.
2. Else the row the account's identity row is on: every writer finds the account there.
3. Else the oldest row: it has been referenced by foreign keys the longest.

The merge **moves the merged account's identity row from its losers to the winner**, and no other identity row (a loser carries no other account's numbered one; an unnumbered one written by an older release stays where it is), in the same transaction, so the account's identity row is never left on the soft-deleted loser. The command always moved them; the link and the rename kept the identity row's row as the winner instead for a while, and the two rules disagreed: a link committing between the command's sample and its merge made the command move the identity row onto the row the link had just soft-deleted, and the account was on no live row at all. The command now also locks the two rows of each pair (in id order) before it reads them, merges the pair only when both are live, the identity row is still on the loser and the rule still keeps the sampled winner, and otherwise skips the pair and counts it; it retries a deadlock like every other writer.

#### Cached contributor ids and the merge epoch

A process keeps contributor ids in memory: the resolver used by the staged processing (both passes) and the closed-by sweep caches one per forge user, the commit resolver one per author address and per commit, and the mailing-list drain one per sender address for each list it drains. A merge made by another process (the address search, the rename, the operator's command) can soft-delete a cached row, and the cache then answered with the dead row for the rest of its life. Every merge that soft-deletes a contributor bumps one counter, the **merge epoch** (the `contributor-merge-epoch` row of `aveloxis_ops.program_markers`), as the last statement of its transaction. Each cache remembers the epoch it was last checked under and reads it again **once per batch** (each batch of 500 staged rows, each chunk of the closed-by sweep, every 500 commits of a commit resolution run, each batch of a list's drain), never per hit, through one check (`MergeEpochGuard`). When the epoch moved, a cache holding at most one batch's worth of distinct ids (500) has them checked in one statement and the entries naming a soft-deleted row dropped; a cache with more has every entry that carries an id dropped, because checking it costs a statement over every id (about 77 ms at 50,000) and during an operator merge the epoch moves at every pair; either way the drops are counted. Entries that carry no id (a cached miss, a refused account, a sender with no contributor) are neither counted toward the bound nor dropped: they name no row a merge can take, and dropping them would only send their lookups again, a commit lookup and two search calls for each unresolvable author. A test reads the three packages for every map that caches contributor ids and fails until each is listed with its check, or exempt with a reason; the next lookup of their key reads the identity row again, which the merge moved to its winner. The drops are logged with the batch (`dropped`) and counted in the commit resolution's line (`cached_rows_merged_away`). Within one batch a cached id can still be one a merge soft-deleted during that batch. An alias write that finds the alias already this row's answers with one read (the common case: every resolved commit of a known author asks again). Otherwise it reads its contributor row under a share lock first and writes nothing to a soft-deleted one (counted as `aliases_not_written_row_merged`; the commit resolver then returns no id for the author, and a mailing-list sender is retried at the next tick, counted as `row_merged_away_retried_next_tick`, without the 30-day cooldown): an insert that waited for a merge's lock landed on the loser after the merge had moved the loser's aliases to its winner. The migrate's automation-phantom heal soft-deletes rows without a bump: it runs with the collection stopped, and its rows carry no login and no forge number, so no cache holds them.

`UpsertContributorFull` (the commit resolver) writes the row the account lives on (its identity row's live contributor, else the row at the derived id). A row that holds the login under another id is updated only when the order above allows it (decided with the row locked, the commit address being the observation's address for rule 2), and is given the account's identity row in the same transaction; otherwise the account's own row is made at the id the caller derived, with an empty `cntrb_login` when the login is taken. Its insert no longer adopts a row by login after a unique violation. The row it makes is made **with the account's identity row**, in one transaction; when the identity row turns out to be on another row (another session attached the account meanwhile) the row just made is rolled back and the write goes to the row the account is on. A row of the account's that has no identity row (one made before this writer wrote them) gets one when the commit resolver next writes it; an identity row already on another row is never moved.

Two outcomes of `UpsertContributorFull` are typed, and the commit resolver writes nothing more for them: the account's identity row is on a **soft-deleted** row with no row at its derived id (`ErrAccountOnADeletedRow`; a soft-deleted row is a merge's loser and is never an attribution target: the commit gets its login and no contributor, and the run line counts it as `accounts_on_deleted_rows`), and the account turns out to be on **two live rows** (its identity row was written on another live row while the upsert wrote the row at its derived id; `ErrAccountOnTwoLiveRows`, logged at WARN with both ids and counted as `accounts_on_two_live_rows`). The mailing-list link treats both as no stable identity.

After it writes a row, the commit resolver copies the account's profile (`gh_node_id`, `gh_avatar_url`, `gh_url`, `gh_html_url`, `gh_type`) into the row's empty mirror columns from **the identity row whose number is the mirror's** `gh_user_id`, and from no other. A row that carries a second account's identity row took that account's avatar, type and profile url from it before, whichever identity row the server met first.

The commit resolver makes the same copy (`FillGitHubMirrorProfile`, the same statement) for a row its database lookup finds, at most once per row per run however many commits and addresses its caches replay; the run line counts the statements sent (not the rows filled) as `db_hit_profile_copy_checks`. Before 0.29.331 a database hit wrote nothing. The staged processor's resolver writes a row's mirror login and number but not its profile, so a row it had written kept an empty avatar and empty profile urls once its author's address was known to the store. The copy never writes `gh_login` or `gh_user_id`, keeps a stored value, takes nothing from another account's identity row, and never writes a soft-deleted row. A failed copy is logged at WARN and does not fail the commit's resolution. The commit is still stamped resolved, and the resolver reads only unresolved commits, so the row is tried again only when a later run meets another unresolved commit of its author.

**Accepted: a deadlock between the commit resolver and the batch upsert.** The commit resolver's adoption locks the row that holds the login and then writes the account's identity row; a batch writing the same account writes the identity row first and then waits for that row (its next entry holds the login). The server detects the deadlock after `deadlock_timeout`, one of the two is retried by the store's retry, and both end with one live row for each account. One lock order for both would need the adoption to claim the identity row before it locks the holder, and the address search's link locks its candidates before it writes the identity row, so one of the pairs would deadlock instead.

**Accepted for the same reason: the link's deadlocks with another link and with the rename.** Each locks the row it was called for first and then the candidates it reads, so two of them whose rows are each other's candidates take the same rows in opposite orders. The server detects it after `deadlock_timeout` (one second by default), the store retries the transaction once, and the retry reads the rows as the other left them: in the tests every run ends with each account on one live row and no identity row on a soft-deleted row; the retried call may answer that its row is now soft-deleted, or belongs to the other account, and write nothing.

### Two live rows with one `gh_login`

In a login collision the holder's row and the newcomer's own row both carry the login in `gh_login`. They are two accounts, told apart by their numbers, and the three places that went by `gh_login` alone no longer pick between them:

- `UpsertContributorFull` makes the newcomer's row with its identity row (above), so the row is the account's by its identity row as well as by its id and its mirror.
- `FindContributorIDByLogin` (the commit resolver's alias step for a login resolved without a number, and the mailing-list link by a login alone) takes the GitHub user number when the caller has one. It answers with the one live row whose mirror holds that number; otherwise only when exactly one live row carries the login (and, for a caller with a number, only when that row's mirror does not hold another one); otherwise with none, and the caller makes no alias and no link. The mailing-list link reaches it without a number, and so does the commit resolver for a search answer that came with none, so for them a login that two live rows carry names nobody. Such a skip is counted in the commit resolution's one line (`aliases_login_names_no_single_row`).
- `BackfillCommitAuthorIDs` joins a commit to a contributor by the author login only when exactly one **live** row carries that login (compared without letter case, as the join is). A commit whose author login is on two or more live rows, or only on soft-deleted rows, keeps an empty `cmt_ght_author_id` until one live row carries the login; the next pass then joins it. Before, the statement kept whichever row the join met first, a soft-deleted one included. Each pass counts what it left (the logins and their commit rows, the two cases apart) in the commit resolution's one line (`backfill_logins_on_several_rows`, `backfill_commit_rows_on_several_rows`, `backfill_logins_only_on_deleted_rows`, `backfill_commit_rows_only_on_deleted_rows`).
- **A commit whose address names a row is attributed to that row.** The commit resolver keeps the contributor ROW it found, not only its login: the row the commit's address names (its `cntrb_email`, `cntrb_canonical` or an alias), or the row the account's upsert wrote. It sets the commit's `cmt_ght_author_id` to that row itself, so the login backfill's refusal of a login two rows carry does not reach such a commit. When two live rows hold one address as their own, the address's alias row decides when it names one of the two; otherwise (no alias, or an alias of a third row, which may come from a merge made before these rules) the address names nobody and the API strategies are asked. The login backfill is left for commits resolved to a login alone, and for commits an earlier release gave a login.

The pull-request owner references of GitHub's GraphQL path carry the owner's number: the head and base meta rows of a pull request named their owner by the name in `nameWithOwner` alone, although the query fetched the owner's `databaseId` for the repo rows, so after a login changed hands the meta row and the repo row of one pull request could resolve to two contributors. Both are one reference now. The REST path always sent the number with both (`head.user`, `head.repo.owner`); GitLab's merge-request meta rows carry no owner reference at all, and its repo rows one only with the owner's number.

### What is not closed

- **Existing rows are not rewritten.** No release splits, moves or un-merges a row. A row that already carries a second account's identity row keeps it, and every later numbered observation of that second account still resolves to that row (step 1 above), so its activity is still counted under the row. A row whose mirror already holds another account's number keeps it. Queries that list such rows are in [Diagnostic queries](#diagnostic-queries).
- **An identity row that points at a soft-deleted contributor** (the loser of a merge that did not move its identity rows) is still what `Resolve` returns for that forge user, so that user's activity is attributed to the soft-deleted row. Nothing records which row won the merge, so it is not followed. The batch upsert writes nothing for such an account unless a row is at its derived id. The commit resolver attributes no commit to it (the commits keep their login and no contributor, counted, for every commit of the author in the run), and a merge made now moves the merged account's identity row to its winner and never soft-deletes a row that carries another account's numbered identity row (the link, the rename and the operator's command apply one test). A row that carries the merged account's identity row and no other account's is still soft-deleted as a loser, with that identity row moved off it.
- **A soft-deleted row at an account's derived id, with no live row holding the account, is still written** by a numbered observation of that account: the row at the derived id is the account's, and nothing says where a merge sent it. Per writer: the batch upsert and `Resolve` write it and resolve to it; the commit resolver writes it and then returns no contributor (its alias write finds the row dead, counted as `aliases_not_written_row_merged`), so its commits keep their login and are not attributed or cached; the mailing-list sender link writes it, refuses the alias, and answers that there is no stable identity, so the sender is stamped with the 30-day cooldown (the link is retried at the next tick, with no cooldown, only when a merge took the row during the link: the account has a live row again, by its identity row or its derived id, or the sender is known by its login alone, whose lookup found a live row before the merge).
- **A login-only cache entry dropped after a merge resolves its login again**, and the login may still name the soft-deleted row (a reference with no user number goes to the row that holds its login, a soft-deleted one included: "A login alone still decides when there is no number", in this list).
- **One person with a GitHub account and a GitLab account on one row (a rule-2 adoption), and a second row at the GitHub account's derived id**, is never merged: the first row is the GitLab account's too, so it may not lose. The operator's command counts it with the other pairs it leaves (`left_loser_carries_another_account`); consolidating it is an operator decision.
- **`aveloxis migrate-cntrb-ids` does not bump the merge epoch** when its step that moves contributor ids lands; caches of a process running meanwhile can keep a moved id until they are dropped. Run it with the collection stopped.
- **A merge by login when there is no address to compare.** The link's login arm follows rule 2, so a row numbered on the other forge with no mailbox address (or the same one) is a candidate, and a merge may soft-delete it.
- **A login that two live rows carry names nobody** ([Two live rows with one `gh_login`](#two-live-rows-with-one-gh_login)). A commit address resolved to such a login with no number and no row gets no alias, a mailing-list sender resolved to it with no number is not linked, and commits attributed by that login alone keep an empty `cmt_ght_author_id`, until one live row carries the login. Nothing merges the two rows: they are two accounts. Rows that `UpsertContributorFull` made in a collision before it wrote identity rows have none; one is written when the account is next observed by the batch upsert or by `Resolve`.
- **Lookups that still go by a login.** The GitHub profile enrichment's question (it asks GitHub by a row's `cntrb_login`; the answer is compared with the row's numbers before anything is written, [R6](#r6-enrichment-is-best-effort-cooldown-bounded)), the breadth, activity and history sweeps (they ask GitHub by `gh_login`), a pull-request owner reference whose GraphQL node came with no owner object (the name alone is all there is), a GraphQL actor that is a Mannequin or an EnterpriseUserAccount (the queries fetch the number of a User, a Bot and an Organization; an EnterpriseUserAccount has none, and a Mannequin's was not verified to be a user number), and `aveloxis migrate-cntrb-ids` are not changed by these rules.
- **The GitHub profile enrichment leaves a row whose login changed hands unfilled.** Its login answers for another account, so nothing is written, and it is asked again after each cooldown (one request every 30 days) for as long as it stays thin. Asking GitHub by the row's number instead would fill it; that is not built.
- **A row with an empty `cntrb_login`** is not offered to the GitHub profile enrichment and is not a candidate of `migrate-cntrb-ids`.
- **A login alone still decides when there is no number.** A reference with no user number goes to the row that holds its login, a soft-deleted one included.
- **One GitLab server is collected.** A user number is an identity only on the server that issued it, and each server is its own `platform_id`: `contributor_identities` (unique on `platform_id` and the number), the login history and the derived id's byte 0 all carry it, and the rules read a user of another server as another forge (rule 2), never as "same number, same person". No code on this release observes a server other than github.com and the configured GitLab instance: registering servers and collecting from a second one come in a later release. Until then a GitLab repository on any other host is stored as generic git at its add and collected git-only (the host guard, [collection pipeline](../guide/collection-pipeline.md)), so no other server's users are written.
- **The per-forge mirror columns describe one account each.** `gh_*` mirror the row's github.com account. `gl_username`, `gl_web_url`, `gl_avatar_url`, `gl_full_name` and `gl_state` mirror the row's account on any GitLab server, and `gl_id` the account on server 2 only (the rule the multi-server release builds on). A server-2 account's username is kept: a server other than 2 writes the `gl_*` mirror only on a row whose `gl_id` holds no number. A row with no server-2 account shows the most recently observed GitLab username. The identity rows keep each account apart. Each mirror column has a registered write policy.

---

## Resolution flow

### Layer 1: API-phase resolution (during collection)

When the staged collector observes a UserRef from issues, PRs, events, or messages:

```
UserRef (login + platform_user_id + name + email + ...)
        |
        v
  ContributorResolver.Resolve
        |
        ├── 1. In-memory cache by (platform, user_id) — hit returns immediately
        |
        ├── 2. SELECT contributor_identities WHERE platform_id=? AND platform_user_id=?
        |       — hit caches and returns
        |
        ├── 3. SELECT contributors WHERE cntrb_login=?
        |       — a reference with no number: hit reuses the row, caches, returns
        |       — a numbered reference: the row is reused (its identities row
        |         made) only when the login rules allow it; otherwise step 4
        |
        └── 4. INSERT contributors + contributor_identities in one transaction
                 - userID > 0: ON CONFLICT (cntrb_id) DO UPDATE     — R1, R3
                   cntrb_login is the login, or empty when step 3 found it
                   held by a row that is not this forge user's; the mirror
                   columns of the forge are filled
                 - userID == 0: ON CONFLICT (cntrb_login) DO UPDATE — R3 partial
```

The rules of step 3 for a numbered reference are in [Login is not identity](#login-is-not-identity).

Step 3 (lookup-by-login before INSERT) was added in v0.19.2 to prevent the partial-unique-index race that produced "duplicate key value violates unique constraint idx_contributors_login" floods in production logs. Without it, two workers observing the same renamed user under the new login both attempt INSERT with different deterministic UUIDs and one trips the constraint.

### Layer 2: Git-phase resolution (after facade)

After the facade phase loads commits, `CommitResolver.ResolveCommits` reads the unresolved-address table once for the run's addresses, then walks every commit of the repository whose `cmt_author_platform_username` is NULL or empty and tries the chain in [R12](#r12-commit-author-resolution-chain-order). On a hit, it calls `UpsertContributorFull` to create or update the contributor row, then `EnsureContributorAlias` to record the commit email. On a miss, it records the address in the unresolved-address table, at most once per address per run. It runs for GitHub repositories only.

```
LoadUnresolvedEmailState(the run's addresses)  — which addresses are held

For each unresolved commit:
        |
        v
  resolveOne(hash, email)
        |
        ├── hash cache → email cache → noreply parse → bot skip → DB lookup
        |      → hold check (a held address stops here, unresolved)
        |      → Commits API (the author's account only) → shared API tail (Search → global commit-search)
        |
        v
  on hit:
        |
        ├── SetCommitAuthorLogin(repo, hash, login)
        ├── UpsertContributorFull(deterministic-uuid, login, gh_user_id, email)  — R1, R2
        └── EnsureContributorAlias(cntrb_id, email)                              — R5

  on no hit:
        |
        └── RecordUnresolvedEmail(email, tried)  — the first-seen row, or the
                                                   "no account" stamp (R12)

After all commits resolved:
        |
        └── BackfillCommitAuthorIDs(repo) — bulk UPDATE commits SET cmt_ght_author_id = ...
```

#### What the run logs

A run that had unresolved commits and ran to its end logs one line: `commit resolution complete` at INFO, or `commit resolution FAILED (no API keys available — most commits unresolved)` at ERROR. A run that was stopped, or that could not read the unresolved-address table, does not log it. The table has the six fields 0.30.5 added, and after them two older fields that are read with them (`unresolved` and `api`):

| Field | What it counts |
|---|---|
| `unresolved_cached` | The part of `unresolved` that was not asked about, because the commit's address is held. It is not a count beside `unresolved` |
| `addresses_stamped` | Addresses the run stored GitHub's "no account" answer for. Each starts a hold |
| `lookup_no_link` | Commit lookups that answered 200 with no account linked to the author |
| `lookup_not_found` | Commit lookups that answered 404 |
| `lookup_unrecognised` | Commit lookups that answered 200 with a body that is not the commit asked about. Never stamped |
| `unresolved_record_failed` | Addresses whose write to the unresolved-address table failed in this run |
| `unresolved` (older) | Commits that were handled without an error and ended with no author. It includes the held ones. Commits counted under `errors`, `transient_skipped`, `not_on_default_branch` or `key_exhausted` have no author either, and are not in it |
| `api` (older) | Commit lookups that named an account. Since 0.30.5 only an account linked to the author counts, so the number is lower than it was. The address's other commits in the run are answered from the cache and counted under `db_hit` |

The caller logs a second, shorter line, always `commit resolution complete` at INFO, whenever the run returned without an error. Under `serve` it is the scheduler's: `repo_id`, `resolved_api`, `resolved_noreply`, `unresolved` and, since 0.30.5, `unresolved_cached`. Under `aveloxis collect` it has the same fields without `repo_id`. Two things follow. After a long line that says `commit resolution FAILED (...)` at ERROR, the short line still says `commit resolution complete`. And for a repository with no unresolved commit the short line is the only one, with every count 0. A search of the log for `commit resolution complete` finds both kinds; the long line is the one that carries `total`.

When a write to the unresolved-address table failed, the run logs one WARN however many writes failed: `commit resolution: unresolved addresses could not be recorded; each is asked about again at the next collection`, with `repo_id`, `owner`, `repo`, `failed` (the count) and `first_error`. The run goes on, and a failed write never starts a hold. A run that is being stopped logs nothing for it.

`UpsertContributorFull` carries the most defensive logic in the codebase. Its row-exists-by-`cntrb_id` branch updates `gh_login` and backfills `gh_user_id` / `cntrb_canonical`, and deliberately leaves `cntrb_login` alone per [R2](#r2-identity-key-immutability) — so the partial-unique-index trip described in [R3](#r3-cntrb_login-partial-uniqueness) is not something it has to recover from, because it can no longer cause one. A rename it observes is reported as an Info line (`contributor rename observed by commit resolver`), which is the counterpart of the batch path's `contributor rename recovered in batch upsert`.

### Layer 3: Background tasks

Three periodic tickers run inside `aveloxis serve`. Each is rate-limited and cooldown-bounded per [R6](#r6-enrichment-is-best-effort-cooldown-bounded):

| Ticker | Cadence | What it does | Cooldown column |
|---|---|---|---|
| `runEnrichment` | 30 min | ≤14000 thin contributors → `client.EnrichContributor(login)` → `RecordEnrichmentAnswers` (the batch upsert for answers that are the row's; nothing for another account's) | `cntrb_last_enriched_at` |
| `runSearchResolve` | 1 hour | ≤100 contributors with email + no `gh_user_id` → `SearchUserByEmail` → `LinkContributorToGitHubUser` on hit | `cntrb_last_search_attempted_at` |
| `runMailingListSenderResolve` | 1 hour | ≤N mailing-list senders (≥ message threshold) with no resolved `cntrb_id` → [shared email→identity chain](#shared-emailidentity-resolution) → link/create on hit | `sender_last_resolve_attempt` |
| `runBreadth` | configurable | Discovers cross-repo contributor activity via Events API; writes `contributor_repo` only | n/a (per-contributor priority) |

The two email-resolve tickers (`runSearchResolve` for contributor rows, `runMailingListSenderResolve` for mailing-list senders) are the **convergence machinery**: an email observed before its owner's platform identity is known gets re-attempted as the DB fills, so email-only rows acquire a `gh_user_id` over days without re-collection. In addition to the tickers, every per-job collection runs the commit resolver (Layer 2); `cntrb_canonical` is filled by the enrichment ticker from the public email (there is no separate canonical pass since v0.19.7; its dead code was removed in v0.29.68).

### Shared email→identity resolution

Two origins carry a bare email rather than a platform login: **git commit authors** and **mailing-list senders**. Both resolve that email through ONE shared function so the two paths can never drift on what "resolve an email" means. It lives in `internal/collector/email_identity_resolver.go`:

```
ResolveEmailToIdentity(store, client, email)
        |
        ├── 1. ParseNoreplyEmail        — free; login+id from a GitHub noreply address
        ├── 2. bot/junk/non-email skip  — free
        ├── 3. FindContributorByEmail (DB) — existing cntrb_email / canonical / aliases
        └── 4. ResolveEmailViaAPI:
                 ├── SearchUserByEmail            — /search/users?q={email}+in:email   (public-profile email only, ~8–11%)
                 └── SearchCommitByAuthorEmail    — /search/commits?q=author-email:{email}  (GLOBAL; ~35%, the load-bearing step for private-profile emails)
```

- **`ResolveEmailToIdentity`** is the full chain (noreply → bot → DB → API tail). The mailing-list sender resolver and the batch `MailingListProcessor` call this.
- **`ResolveEmailViaAPI`** is just the API tail (Search → global commit-search). The `CommitResolver` calls this directly as its step 7, keeping its commit-specific SHA lookup (step 6) ahead of it — see [R12](#r12-commit-author-resolution-chain-order).
- A no-resolution outcome is `("", 0, "", nil)` — **not** an error. Every error of a search is returned to the caller: a refusal (a 403, a 404, the 422 for an address that cannot be searched) as well as a rate limit, a transport failure or a response that does not decode. The caller decides which of them is an answer (`platform.IsDefinitiveAnswer`) and which is a failure to retry.
- The returned `source` (`noreply` / `db` / `search` / `commit-search`) is telemetry: it tells operators *how* an email was resolved, which is the signal for tuning the API budget.

Global commit-search is the reason mailing-list senders resolve at all for the common case (a participant who keeps their profile email private but has authored a public commit somewhere on GitHub). It is the single highest-yield step and is why the chain is shared rather than duplicated per origin.

---

## GithubUUID / PlatformUUID

The deterministic UUID encoding is byte-compatible with Augur:

| Layout | When | Bytes |
|---|---|---|
| A | user ID 0 … 2³²−1 | `[0]` platform ID, `[1:5]` user ID (big-endian uint32), `[5:16]` zero. Augur's layout |
| B′ | user ID above 2³²−1 (or negative) | `[0]` platform ID, `[1:9]` user ID (big-endian uint64), `[9:15]` zero, `[15]` = `0x01` |

The platform ID in byte 0 is the server's `platform_id`: 1 for github.com, 2 for the database's GitLab server, 100–199 for other GitLab servers.

Example: GitHub user `12345` (platform=1):

```
Byte 0:  0x01
Bytes 1-4: 0x00003039  (12345 big-endian)
Remaining: 0x0000000000000000000000
UUID:    01000030-3900-0000-0000-000000000000
```

Layout B′ is not Augur-compatible by necessity (Augur has no representation for a user ID above 2³²−1). Its marker byte keeps it apart from layout A: without it, user k and user k×2³² had one id (the eight-byte layout's high 32 bits land in bytes 1–4 and its low 32 bits, bytes 5–8, are zero). Layout A is byte for byte what every release has written; no stored id changes, as no row of either production database was in the earlier eight-byte layout.

The function is `platformUUIDInternal` in `internal/db/github_uuid.go`. Beside it are its SQL twins, the one spelling of the layout in SQL: `identityDerivedIDSQL` derives the id of an identity row (the id migration and the collision merge build ids set-wise with it), and `contributorRowIDIsDerivedSQL` and `contributorRowIDForgeSQL` read a row's id (its derived tail, and byte 0). A test runs them in the database against the Go function over both layouts.

---

## Rename handling: which columns track renames, which don't

GitHub and GitLab both allow users to rename their account. The numeric `user_id` is stable across renames, so the deterministic `cntrb_id = PlatformUUID(platform, user_id)` keeps every cross-table reference valid. But the **login** field has multiple representations in the schema, and they behave differently on a rename. This is the contract.

### Three tables, three rename behaviors

#### `aveloxis_data.contributors` (one row per person)

| Column | Updated on rename? | Purpose |
|---|---|---|
| `cntrb_id` (PK) | **Never** | Stable identity. All FK references (19 child FK columns — see `cntrbIDChildFKs` in `internal/db/cntrb_id_cascade.go` and [R10](#r10-foreign-key-integrity)) depend on this. |
| `cntrb_login` | **Never** (R2 invariant) | Durable audit trail — the forge login as first observed for this contributor. A forge username, never a person's name; empty for a contributor known only by an address ([R3](#r3-cntrb_login-partial-uniqueness)) and for a numbered account whose login another account's row held when it was first observed ([Login is not identity](#login-is-not-identity)). Subject to `idx_contributors_login` partial unique index. Use this when asking "what was this person originally called?" |
| `gh_login` / `gl_username` | **Yes**, for the account the row belongs to | The "current display name" mirror. Updated by `RenameContributorGhLogin` (v0.22.12, breadth-worker 404 path) and by `UpsertContributorBatch`'s rename-recovery branch (v0.22.13, batch-upsert pkey-collision path), which writes a GitHub rename to `gh_login` and a GitLab rename to `gl_username` (it wrote both to `gh_login` before). For a numbered account whose login was another account's when it was first observed, this column is where its login is: its `cntrb_login` is empty. Indexed by `idx_contributors_gh_login` for case-insensitive lookups. Use this when asking "what is this person called RIGHT NOW?" |
| `gh_user_id` / `gl_id` | Never (write-once via COALESCE) | Stable platform integer ID. Drives the deterministic `cntrb_id`. An unknown id is NULL, never `0` (0.29.216: one path could store `0`, which fill-only writers then kept). |
| `cntrb_email` | Never (fill-only on every path, 0.29.216) | The first address observed. A different address observed later does not replace it. It is kept as a `contributors_aliases` row when the forge names the contributor by its numeric user id and the row is the one at that user id's deterministic id, and on the identity row's `email` when the batch upsert observes it ([R5](#r5-email-aliasing)). |
| `cntrb_canonical` | Not by a rename. Replaced by the profile enrichment's address (the batch upsert, 0.29.218); every other writer fills it only when empty | The canonical address ([R5](#r5-email-aliasing)). |
| `gh_node_id` | Never (fill-only) | Filled once when empty. |

A renamed contributor ends up with `cntrb_login='oldname'` and `gh_login='newname'` on **the same row**. Two different login values, each authoritative for a different question.

**Which login a reader shows: the display login.** Everything that returns or labels a contributor's login returns the first non-empty of `cntrb_login`, `gh_login` and `gl_username`, and the empty string when all three are empty. The readers are the REST API's contributor list, top contributors, "contributors elsewhere" and contributor activity routes (their `login` field), the "hide automation accounts" filter of top contributors (it tests the login it shows), and the `login` column of the 8Knot views `explorer_contributor_actions` (and its alias `augur_new_contributors`), `explorer_new_contributors` and `explorer_contributor_recent_actions`. In those views an action with no contributor row keeps a NULL `login`. The expression has one owner in the code (`contributorDisplayLoginSQL`, `internal/db/contributor_display_login.go`), and a test fails on a second fallback over these columns written with `COALESCE`, and on one of them labelled `login` alone.

Two things follow from the columns' defaults. "Empty" means the empty string or NULL: `gh_login` and `gl_username` default to the empty string, so an expression that skips only NULL shows a blank for a contributor known by its `gl_username` alone (every reader did until this rule had one owner, and the 8Knot views showed `cntrb_login` alone). And no column is trimmed: no writer and no index of the three trims, so a value of spaces is a login and is shown as stored.

The display login is for showing. It decides nothing about who a row is: joins, lookups and conflict targets name the column they mean. A query of your own that wants "the login to print" should use the same order:

```sql
SELECT COALESCE(NULLIF(cntrb_login, ''), NULLIF(gh_login, ''), NULLIF(gl_username, ''), '') AS login
FROM aveloxis_data.contributors;
```

#### `aveloxis_data.contributor_identities` (one row per `(platform_id, platform_user_id)`)

The unique key is `(platform_id, platform_user_id)`, so there is **one identity row per platform user** — not one per observation. On every observation:

```sql
INSERT INTO contributor_identities (cntrb_id, platform_id, platform_user_id, login, ...)
VALUES (...)
ON CONFLICT (platform_id, platform_user_id) DO UPDATE SET
    login = EXCLUDED.login,        -- overwritten in place
    name = EXCLUDED.name,
    email = COALESCE(NULLIF(EXCLUDED.email,''), contributor_identities.email),
    avatar_url = EXCLUDED.avatar_url,
    profile_url = EXCLUDED.profile_url;
```

The previous login is **overwritten** on the existing identity row. **We do NOT create a new identity row for a rename.** The identity row is a "current state per platform user" record, not a history. After a rename, the previous login at the identity layer is lost. It is in the [login history table](#login-history-table-v0230) when a path that records history observed it before the rename (see "Which writers record a login" there).

#### `aveloxis_data.commits` (one row per file per commit)

- `cmt_author_platform_username TEXT` — a **frozen raw string** set once at commit-resolution time. No FK constraint; just text. It stays at whatever login was current when the commit was attributed. Renames after the fact do not update it.
- `cmt_ght_author_id UUID` — the stable FK to `contributors(cntrb_id)`. **This is what keeps commit attribution correct across renames**, because the cntrb_id is deterministic from gh_user_id and the gh_user_id never changes.

`BackfillCommitAuthorIDs` resolves unresolved commits via `LOWER(cmt_author_platform_username) = LOWER(cn.gh_login)` (v0.20.12 Fix H, case-insensitive). A commit is joined only when exactly one live row carries its login ([Two live rows with one `gh_login`](#two-live-rows-with-one-gh_login)). It joins against the **current** `gh_login`, not `cntrb_login`. The function only updates rows with `cmt_ght_author_id IS NULL`, so once a commit is attributed it stays attributed regardless of subsequent renames.

**v0.25.6 coverage asymmetry closure.** Production audit on 2026-05-29 of a large production database (474M commit rows) found `cmt_ght_author_id` populated on 91.95% of rows but `cmt_author_platform_username` populated on only 77.58%. The asymmetry comes from API paths that stamp the UUID without updating the login text on every matching commit row (noreply email parsing, Commits API resolution, email-based backfill). v0.25.6 ships a one-shot migration `backfill cmt_author_platform_username from cmt_ght_author_id` that UPDATEs commits SET platform_username = c.gh_login wherever the UUID is populated but the login text isn't. After deploy, login-based queries against commits match the UUID-based queries' coverage. Soft-deleted contributors (R10 / v0.20.2 merge losers) are skipped per `COALESCE(c.cntrb_deleted, 0) = 0`.

### Operational consequences

**"Show me commits by user X (where X is the current login)"** — JOIN commits ON `cmt_ght_author_id`, then filter on `contributors.gh_login = 'X'`. The FK is stable; the gh_login mirror reflects current state. Works.

**"What was this commit's author at write time?"** — Read `commits.cmt_author_platform_username` directly. Frozen string. Useful for audit logs and historical accuracy.

**"What was this user's first observed login on aveloxis?"** — Read `contributors.cntrb_login`. Never mutates.

**"What login has this person been known by between then and now?"** — **Stored as of v0.23.0** in `aveloxis_data.contributor_login_history`. Every observed `(cntrb_id, platform_id, login)` triple gets a row, with `first_seen` preserved across re-observations and `last_seen` advancing. The `source` column tags the row with WHY it was created (`observation`, `rename_recovery`, `rename_breadth`, `replaced`, `backfill`). Pre-v0.23.0 only `cntrb_login` (first observation) and `gh_login` (current state) survived; intermediate renames between those two were lost. See the "Login history table (v0.23.0)" section below for query patterns.

### Login history table (v0.23.0)

`aveloxis_data.contributor_login_history` is the append-only audit trail of every login a contributor has been observed under. Schema:

```sql
CREATE TABLE aveloxis_data.contributor_login_history (
    history_id   BIGSERIAL PRIMARY KEY,
    cntrb_id     UUID NOT NULL REFERENCES contributors(cntrb_id)
                 ON UPDATE CASCADE ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED,
    platform_id  SMALLINT NOT NULL REFERENCES platforms(platform_id) DEFERRABLE INITIALLY DEFERRED,
    login        TEXT NOT NULL,
    first_seen   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source       TEXT NOT NULL DEFAULT 'observation',
    tool_source  TEXT NOT NULL DEFAULT 'aveloxis',
    tool_version TEXT NOT NULL DEFAULT '',
    UNIQUE (cntrb_id, platform_id, login)
);
```

`source` values:

| Value | Written by | Trigger |
|---|---|---|
| `observation` | `UpsertContributorBatch` per-identity loop | Steady-state per-cycle write — most rows have this source. |
| `rename_recovery` | `UpsertContributorBatch` rename-recovery branch (v0.22.13) | Pkey collision recovery: same gh_user_id, new login arrived in a batch. |
| `rename_breadth` | `RenameContributorGhLogin` (v0.22.12) | Breadth worker hit 404, looked up by id, found a different current login. |
| `replaced` | The batch upsert and `RenameContributorGhLogin` | A login that was stored for a forge user id when an observation brought another login for that id, and that the history did not hold yet. `first_seen` is when it was replaced, not when it was first held. |
| `backfill` | One-shot migration step at v0.23.0 install | Seeded from existing `contributor_identities` + `contributors.cntrb_login` so the history table starts populated. |

**Which writers record a login.** Two record the login they observe: the batch upsert records the login of every identity it writes (source `observation`, or `rename_recovery` when the row was relabelled), and `RenameContributorGhLogin` records the new login (`rename_breadth`). `UpsertContributorFull` (the commit resolver), the contributor resolver's identity upsert and the search link write a login with no history row.

**The login an observation replaces is recorded too** (source `replaced`), by the batch upsert and by `RenameContributorGhLogin`. When an observation carries, for a forge user id that already has an identity row, a login other than a stored one, the stored logins that the history does not hold yet are written to it: the login on the identity row, and the login mirrored on that identity's contributor row when the row carries the same numeric id (`gh_login` with `gh_user_id` for GitHub, `gl_username` with `gl_id` for GitLab). This is what keeps a login that a non-recording writer stored. The contributor is taken from the identity row of the platform and user id, never from a name, and only when it is the row at that forge user's deterministic id (as for an observed address in [R5](#r5-email-aliasing)). An identity row that a login match made points at a contributor with another id, and the login stored on it is not a login that contributor had, so no `replaced` row is written for it. Only the `replaced` row is refused. Two other writes of the same batch still act for a row a login match linked, as they did before this was built: the observed login is recorded in the row's history with source `observation`, and an empty `gh_user_id` or `gl_id` of the row is filled with the observed forge user's number. Those belong to login matching itself and are not changed here. The `replaced` row leaves out the same rows as R5 does, with the same residual: a row that `aveloxis migrate-cntrb-ids` moved onto another forge user's deterministic id gets that user's replaced logins. A soft-deleted contributor gets no row; logins are compared exactly, letter case included. The batch does this for the first identity of each contributor that carries a user id. Like the alias write it is an optional step with the same lock bound, it costs no statement when no stored login is missing from the history, and a step that is skipped is counted in the same WARN.

`cntrb_login` is not changed by any of this (R2). `gl_username` is filled once and is not updated when a GitLab user is renamed; the identity row's `login` is the current GitLab login, and the superseded `gl_username` is in the history. The contributor resolver and the search link replace no stored login and record none.

Common queries:

```sql
-- Every login this person has ever used, oldest first
SELECT login, first_seen, last_seen, source
FROM aveloxis_data.contributor_login_history
WHERE cntrb_id = $1::uuid
ORDER BY first_seen ASC;

-- Find all rename events (any contributor whose history has more than
-- one login on the same platform)
SELECT cntrb_id, platform_id, count(*) AS login_count,
       array_agg(login ORDER BY first_seen ASC) AS chronological
FROM aveloxis_data.contributor_login_history
GROUP BY cntrb_id, platform_id
HAVING count(*) > 1;

-- Resolve a historical login to a current contributor (e.g. when
-- joining against an external dataset that captured a now-stale login)
SELECT c.cntrb_id, c.gh_login AS current_login
FROM aveloxis_data.contributor_login_history h
JOIN aveloxis_data.contributors c USING (cntrb_id)
WHERE h.login = $1 AND h.platform_id = 1
ORDER BY h.last_seen DESC
LIMIT 1;
```

The rows are read by operator SQL (`SELECT … FROM aveloxis_data.contributor_login_history WHERE cntrb_id = … ORDER BY first_seen`); the Go reader that once wrapped that query had no caller and was removed in 0.29.109.

### Why the two write paths exist (v0.22.12 vs v0.22.13)

Both paths update `gh_login` on the existing contributor row and never touch `cntrb_login`. They differ in *trigger*:

| Path | Trigger | Code |
|---|---|---|
| `RenameContributorGhLogin` (v0.22.12) | Breadth worker hits HTTP 404 on `/users/{stored_login}/events`, falls back to `/user/{stored_id}`, finds a different login | `internal/db/contributor_search_resolve.go` |
| `UpsertContributorBatch` rename-recovery (v0.22.13) | Enrichment ticker / staged collector calls batch upsert with new login; deterministic-UUID INSERT trips `contributors_pkey` | `internal/db/postgres.go` |

The v0.22.13 path is inlined inside the batch transaction (rather than calling out to `RenameContributorGhLogin`) because the batch tx already holds the savepoint scope and a nested transaction would deadlock against itself. The shape of the UPDATE statement is identical between the two paths: `SET gh_login = $newLogin, cntrb_email = COALESCE(...)` — preserving the contract uniformly.

---

## Data-quality FAQ

### Why do I see two rows for the same person?

Most likely cause: a platform-user rename, where the old login still appears in historical observations and a new login already exists in the table from a separate observation. See [R3](#r3-cntrb_login-partial-uniqueness). The two rows have different `cntrb_login` values but represent the same person. To detect:

```sql
-- Two cntrb rows sharing a gh_user_id (definite duplicate)
SELECT gh_user_id, count(*) AS rows, array_agg(cntrb_login)
FROM aveloxis_data.contributors
WHERE gh_user_id > 0
GROUP BY gh_user_id
HAVING count(*) > 1;
```

To detect via identities:

```sql
-- Same (platform, platform_user_id) pointing at multiple cntrb_ids (orphan risk)
SELECT platform_id, platform_user_id, count(DISTINCT cntrb_id)
FROM aveloxis_data.contributor_identities
GROUP BY platform_id, platform_user_id
HAVING count(DISTINCT cntrb_id) > 1;
```

Duplicates are consolidated by the logical merge shipped in v0.20.2: the loser row is soft-deleted (`cntrb_deleted = 1`), its non-empty fields fold into the winner, and its email becomes an alias — see `internal/db/cntrb_id_merge.go` and the `aveloxis merge-cntrb-collisions` operator command. Read paths filter `COALESCE(cntrb_deleted, 0) = 0`; residual un-merged pairs are a known, bounded data-quality limitation.

### Why do two rows have the same login?

They are two accounts. A login is not an identity ([Login is not identity](#login-is-not-identity)): the account that had a login first holds it in `cntrb_login`, and an account that was observed under that login later (GitHub gave the freed login to someone else; the same username on the other forge with another address; an app's bot beside the user of its name) has its own row with an empty `cntrb_login` and the login in `gh_login` or `gl_username`. The two rows have different user numbers. They are not duplicates and are not merged.

### Why is `cntrb_canonical` empty?

Four legal reasons (post-v0.25.6):

1. The user has set their email to private on GitHub. `EnrichContributor` returns no email. After the 30-day cooldown the row is retried in case the user changed their setting, but typically stays empty.
2. The contributor is `email-only` (no `gh_user_id`, no `gl_id`) — created from a commit author with a non-noreply email but no resolvable platform account. `cntrb_canonical` may be set to the commit email itself, or empty if `UpsertContributorFull` was called with `commitEmail = ''`.
3. The contributor was created very recently and the enrichment ticker has not yet reached them. They appear in the next enrichment cycle.
4. The contributor is known only from GitLab. The GitLab profile lookup (0.29.283) fills the company and the location only, and the commit resolver does not run for GitLab repositories, so nothing fills this column from GitLab and waiting does not change it. (Before 0.29.283 a GitHub account with the same login could fill it: see [GitLab parity gaps](#gitlab-parity-gaps).)

**Pre-v0.25.6 there was one more cause**: the commit resolver's `ensureAlias` (strategies 2 — DB lookup — and 4 — Search API) populated the `contributors_aliases` table but did NOT update `cntrb_canonical` on the parent contributor row. The forward fix in v0.25.6 calls `SetContributorCanonical` on every alias insert, and the one-shot v0.25.6 migration `backfill cntrb_canonical from contributors_aliases` reads `MIN(alias_email)` per cntrb_id and fills empty canonicals from the alias table. After running `aveloxis migrate` on v0.25.6, that cause is closed; rows that remain empty fall into one of the four reasons above.

### What does `gh_user_id IS NULL` mean?

The contributor was created from a commit-only observation (no GitHub account observed yet), or from a UserRef that did not include a numeric `platform_user_id`. A row the contributor resolver made for a GitHub user before it filled the mirror columns also has an empty `gh_user_id` while it has a GitHub identity row and sits at a GitHub derived id: it is a GitHub user, the batch upsert fills its mirror when it next observes that user, and the address search does not ask about it. For the others, the `runSearchResolve` background task tries to backfill `gh_user_id` by searching GitHub for the email. If found, [R11](#r11-search-resolve-never-modifies-identity) backfills `gh_user_id` and `gh_login` without changing `cntrb_id`. If not found, `cntrb_last_search_attempted_at` is stamped and the row is skipped for the cooldown window (30 days).

GitLab users follow the same pattern with `gl_id`, but the GitLab `/users/search?email=` endpoint is admin-only on gitlab.com, so search-resolve produces no GitLab hits in practice.

### Why is `cntrb_id` random instead of the deterministic UUID?

The contributor was created when no `gh_user_id` (or `gl_id`) was known — typically from a commit author with no platform account observation. Per [R2](#r2-identity-key-immutability), the `cntrb_id` does NOT migrate to the deterministic UUID even if a `gh_user_id` is later discovered (search-resolve backfills `gh_user_id` on the same random-UUID row). Two columns side by side: random `cntrb_id`, populated `gh_user_id`. This is correct.

### Why does `cmt_author_platform_username` differ from `cntrb_login` for the same author?

The commit-author resolver may set `cmt_author_platform_username` to the resolved platform login at the time of resolution, and it stays at that historical value (it represents "who authored the commit at the time of authoring"). `cntrb_login` is *also* historical — the login as first observed for that contributor ([R2](#r2-identity-key-immutability)) — so the two can differ simply because they were captured at different moments. Neither follows a rename; `gh_login` is the column that does. Use `cmt_ght_author_id` (the `cntrb_id`) for current-identity joins.

### Why is a commit unresolved when its author has a GitHub account?

The commit resolver credits a commit only to the account GitHub links to the commit's **author** address ([R12](#r12-commit-author-resolution-chain-order)). An author who has an account, and whose commit address is not linked to it on GitHub, is not found by the commit lookup. Until 0.30.5 such a commit was credited to its committer instead, so it looked resolved. It now goes on to the e-mail searches, and when they find no one it stays unresolved, with an empty `cmt_author_platform_username`.

A second cause since 0.30.5: the address is under the 30-day [unresolved-address hold](#the-unresolved-address-hold-0305), because GitHub answered "no account" for it before the author linked it. [Troubleshooting](../guide/troubleshooting.md#a-commit-author-with-a-github-account-stays-unresolved) has the query that shows an address's hold and the log fields to read.

### Why does my query show contributors with no commits?

Contributors are created lazily from any UserRef — issue reporter, PR author, message author, etc. — not just commit authors. A contributor who only opened an issue but never authored a commit is legitimate.

---

## Diagnostic queries

Run these against your database. All are read-only.

```sql
-- 1. Counts by data quality bucket
SELECT
  count(*) FILTER (WHERE gh_user_id > 0) AS with_gh_user_id,
  count(*) FILTER (WHERE gl_id > 0) AS with_gl_id,
  count(*) FILTER (WHERE COALESCE(gh_user_id, 0) = 0 AND COALESCE(gl_id, 0) = 0) AS email_only,
  count(*) FILTER (WHERE cntrb_canonical = '' AND gh_login != '') AS gh_login_no_canonical,
  count(*) FILTER (WHERE cntrb_company = '' AND cntrb_location = '') AS thin,
  count(*) AS total
FROM aveloxis_data.contributors;
```

```sql
-- 2. Find duplicate-by-gh_user_id (R3 rename casualties or worse)
SELECT gh_user_id, count(*) AS dup_count, array_agg(cntrb_login ORDER BY data_collection_date DESC)
FROM aveloxis_data.contributors
WHERE gh_user_id > 0
GROUP BY gh_user_id
HAVING count(*) > 1
ORDER BY dup_count DESC
LIMIT 20;
```

```sql
-- 3. Identity rows pointing at multiple cntrb_ids (FK-orphan risk)
SELECT platform_id, platform_user_id, count(DISTINCT cntrb_id) AS distinct_parents
FROM aveloxis_data.contributor_identities
GROUP BY platform_id, platform_user_id
HAVING count(DISTINCT cntrb_id) > 1;
```

```sql
-- 4. Aliases pointing at multiple cntrb_ids (data-quality bug)
SELECT alias_email, count(DISTINCT cntrb_id)
FROM aveloxis_data.contributors_aliases
GROUP BY alias_email
HAVING count(DISTINCT cntrb_id) > 1;
```

```sql
-- 5. Enrichment progress: how many rows past cooldown still need a pass?
SELECT
  count(*) FILTER (WHERE cntrb_last_enriched_at IS NULL) AS never_enriched,
  count(*) FILTER (WHERE cntrb_last_enriched_at < NOW() - INTERVAL '30 days') AS past_cooldown,
  count(*) FILTER (WHERE cntrb_last_enriched_at >= NOW() - INTERVAL '30 days') AS within_cooldown
FROM aveloxis_data.contributors
WHERE cntrb_login != '' AND cntrb_company = '' AND cntrb_location = '';
```

```sql
-- 6. Search-resolve queue depth
SELECT count(*) AS candidates
FROM aveloxis_data.contributors
WHERE cntrb_email != ''
  AND gh_user_id IS NULL
  AND cntrb_email NOT LIKE '%noreply%'
  AND (cntrb_last_search_attempted_at IS NULL
       OR cntrb_last_search_attempted_at < NOW() - INTERVAL '30 days');
```

```sql
-- 7. Commits with unresolved authors per repo (Layer 2 progress)
SELECT r.repo_owner || '/' || r.repo_name AS repo,
       count(*) AS unresolved
FROM aveloxis_data.commits c
JOIN aveloxis_data.repos r ON r.repo_id = c.repo_id
WHERE c.cmt_author_platform_username IS NULL OR c.cmt_author_platform_username = ''
GROUP BY r.repo_owner, r.repo_name
ORDER BY unresolved DESC
LIMIT 20;
```

```sql
-- 8. FK integrity check: child rows referencing missing contributors
-- (Should always return 0 if R10 holds.)
SELECT 'commits' AS tbl, count(*)
FROM aveloxis_data.commits c
LEFT JOIN aveloxis_data.contributors ct ON ct.cntrb_id = c.cmt_ght_author_id
WHERE c.cmt_ght_author_id IS NOT NULL AND ct.cntrb_id IS NULL
UNION ALL
SELECT 'issues', count(*)
FROM aveloxis_data.issues i
LEFT JOIN aveloxis_data.contributors ct ON ct.cntrb_id = i.reporter_id
WHERE i.reporter_id IS NOT NULL AND ct.cntrb_id IS NULL
UNION ALL
SELECT 'pull_requests', count(*)
FROM aveloxis_data.pull_requests p
LEFT JOIN aveloxis_data.contributors ct ON ct.cntrb_id = p.author_id
WHERE p.author_id IS NOT NULL AND ct.cntrb_id IS NULL;

-- 9. Rows that carry two user numbers of one forge in their identity rows
-- (a second account attached before the login rules; not rewritten)
SELECT i.cntrb_id, i.platform_id, count(*) AS numbers, array_agg(i.login ORDER BY i.platform_user_id) AS logins
FROM aveloxis_data.contributor_identities i
JOIN aveloxis_data.contributors c ON c.cntrb_id = i.cntrb_id AND COALESCE(c.cntrb_deleted, 0) = 0
WHERE i.platform_user_id > 0
GROUP BY i.cntrb_id, i.platform_id
HAVING count(*) > 1;

-- 10. Rows whose GitHub mirror number is not among their GitHub identity rows
-- (the mirror describes another account than the identity rows do)
SELECT c.cntrb_id, c.cntrb_login, c.gh_login, c.gh_user_id
FROM aveloxis_data.contributors c
WHERE COALESCE(c.cntrb_deleted, 0) = 0
  AND c.gh_user_id > 0
  AND EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities i
              WHERE i.cntrb_id = c.cntrb_id AND i.platform_id = 1 AND i.platform_user_id > 0)
  AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities i
                  WHERE i.cntrb_id = c.cntrb_id AND i.platform_id = 1 AND i.platform_user_id = c.gh_user_id);

-- 11. Numbered accounts whose login was another account's when they were first observed
SELECT c.cntrb_id, c.gh_login, c.gl_username, c.gh_user_id, c.gl_id
FROM aveloxis_data.contributors c
WHERE c.cntrb_login = '' AND COALESCE(c.cntrb_deleted, 0) = 0
  AND (c.gh_user_id > 0 OR c.gl_id > 0);
```

---

## Intentional limitations

These are accepted trade-offs, NOT bugs. Operators should be aware before filing issues.

### The rename edge case (largely closed by v0.20.2)

Per [R3](#r3-cntrb_login-partial-uniqueness), a platform user who renames between observations historically produced two contributor rows when the new login was already observed under a different `cntrb_id`. v0.20.2 added a logical-merge path in `LinkContributorToGitHubUser` that resolves these duplicates the next time `runSearchResolve` processes the relevant email — see R3 for the full description.

The remaining residual case: a duplicate where the loser's email never gets re-observed by search-resolve (e.g., the email is private, or the user has set noreply). Those duplicates persist until either the email surfaces or an operator manually invokes the merge. For this rare case, a coalesce query is still useful:

```sql
-- Coalesce duplicate rows by gh_user_id, picking the most recently collected
SELECT DISTINCT ON (gh_user_id) cntrb_id, gh_user_id, cntrb_login, ...
FROM aveloxis_data.contributors
WHERE gh_user_id > 0
ORDER BY gh_user_id, data_collection_date DESC;
```

### Random-UUID rows for email-only contributors

Per [R1](#r1-identity-key-determinism), commit authors with no resolvable platform account get a random `cntrb_id`. Per [R2](#r2-identity-key-immutability), this UUID is not later migrated even if `gh_user_id` is discovered. Operators should not rely on `cntrb_id` byte-equality for joins across databases for the email-only subset.

### GitLab parity gaps

GitLab does not expose all the fields GitHub does. The accepted limitations (the GitHub/GitLab parity closure plan):

- **Watcher count** — no GitLab equivalent; `star_count` is the closest analog but semantically different.
- **GraphQL node IDs** (`gh_node_id`) — GitLab uses numeric project IDs only; `SrcRepoID` numeric serves the same purpose.
- **Contributor identity URL fields** (`gh_followers_url`, `gh_starred_url`, etc.) — GitHub-specific denormalized fields with no GitLab equivalent.
- **Search-by-email on GitLab** — admin-only on gitlab.com; `runSearchResolve` produces no GitLab hits in practice.
- **GitLab profiles are enriched for members only, and only two fields (0.29.283).** A contributor with a GitLab user id (a project member, or the author of an issue, merge request or comment) and no GitHub evidence is looked up on the configured GitLab instance by that id, and the profile's company and location fill empty columns. Nothing else of the profile is written: not `public_email`, so `cntrb_canonical` has no GitLab source, and the commit resolver does not run for GitLab repositories. A GitLab git contributor, which GitLab lists by author name and address only, has no id and is looked up nowhere on GitLab; it is a contributor known by its address, with an empty `cntrb_login` ([R3](#r3-cntrb_login-partial-uniqueness)), and like every row with an address and no GitHub user id it is a candidate of the address search. `cntrb_email` holds what the GitLab listings carried (the `email` or `public_email` of a user object, or for the contributors listing the git author's address). The lookup asks only the GitLab instance it first asked for this database: a GitLab user id is a number of one instance, so after `gitlab.base_url` is pointed at another instance the lookup stays off (one warning in the log) and collection goes on. The instance is recorded as its web address without the scheme, in the row `gitlab-enrichment-instance` of `aveloxis_ops.program_markers`. When the same instance only changed its address (a new host name), record the new one with `UPDATE aveloxis_ops.program_markers SET cursor_text = '<host and path, lower case, no scheme, no trailing slash>' WHERE marker = 'gitlab-enrichment-instance';`. That row is also the switch for the lookup alone: a value that is not the configured instance keeps it off. A lookup that gets no answer is not stamped; that contributor rests (one hour, then four, then nine, up to a week, for the life of the process) before it is asked again, and two lookups in a row with no answer end the tick's pass (0.29.287). Before 0.29.283 the GitHub enrichment picked logins with no check of the forge, and a GitHub account with the same login as a GitLab contributor filled that contributor's company, location and `cntrb_canonical`.
- **GitLab's git contributors have no username.** GitHub's `/repos/{owner}/{repo}/contributors` lists accounts (a login and a user id each; Aveloxis does not ask for the anonymous entries). GitLab's `/projects/:id/repository/contributors` lists git authors: a name, an address and commit counts. Aveloxis stores each one that has a usable address as a contributor known by that address (empty `cntrb_login`, the name in `cntrb_full_name`), and stores none for an entry without one. Nothing links the row to a project in `contributor_repo`, and the commit resolver, which stamps commits with a contributor, runs for GitHub repositories only. The row is read all the same: the daily commit table attributes a day's commits at read time to the one live contributor whose `cntrb_email` or `cntrb_canonical` is the commit's author address, then to the owner of an alias for it (`dailyAuthorIdentitySQL`), on every platform, and that feeds the commits column of the top contributors, the contributors and committers series and retention. What moves with this change: commits by an address that had no contributor row before (a person's second address, or the second of two people who shared an author name and so a row) are now attributed to that address's new row, and such a repository shows more contributors. Commits by an address that already had a row under the author's name were attributed to that row before and still are. A GitLab member and a git author with the same person behind them are two rows unless the member's row holds the author's address. On GitLab, a failure of the repository-contributors listing (`/projects/:id/repository/contributors`, the git authors) after the client's retries is logged as a WARN with the error's kind and counted on the job's closing line (`optional_listings_failed`), and does not fail the collection: the project members, the listing with user ids, were collected before it, and the authors come from the commits as well. GitHub's contributors listing is one listing of accounts, and its failure still fails the job.
- **A GitLab rename is not followed on the contributor row.** `contributors.gl_username` is filled once, when empty, and no path updates it when the user renames; `contributors.gh_login` follows a GitHub rename. The identity row's `login` and the login history do follow a GitLab rename. Not a GitLab API limitation: planned work.

### Cooldown windows are 30 days, not configurable

Per [R6](#r6-enrichment-is-best-effort-cooldown-bounded), `cntrb_last_enriched_at` and `cntrb_last_search_attempted_at` use a hard-coded 30-day cooldown. A user who unlocks their public profile within the cooldown window will not have their `cntrb_company` / `cntrb_location` updated until the window expires. The cooldown was chosen empirically to balance freshness against API quota.

The commit resolver's unresolved-address hold ([R12](#r12-commit-author-resolution-chain-order), since 0.30.5) is 30 days too and has no configuration key. An author who links a commit address to a GitHub account inside the hold is credited through the commit lookup and the searches only after it ends.

### Search-resolve is GitHub-only, low-yield

`runSearchResolve` only uses GitHub's `/search/users?q=email+in:email` because GitLab's equivalent endpoint is admin-only. Even on GitHub, success rate is moderate (~20–40% depending on the email cohort) because users frequently set email to private. The task is intentionally low-rate (100 candidates/hour) to stay within the 30/min/token search-API budget.

### The cache is per-job, not fleet-wide (today)

Per [R7](#r7-cached-resolution-on-the-hot-path), the `ContributorResolver` cache is scoped to one repo's collection. Two workers processing different repos that share contributors each pay the cache-miss SELECT. Phase C of the refactor plan lifts the cache to fleet scope — track that work in the internal refactor plan (not part of the published tree).

---

### Activity classification is GitHub-only (v0.27.57)

The `gh_activity_class` / `gh_public_contribs_year` /
`gh_restricted_contribs_year` / `gh_last_contribution_year` columns are
populated from GitHub's GraphQL `contributionsCollection` — the only
API surface on either forge that separates "publicly active" from
"privately active but disclosed" (`restrictedContributionsCount`) from
"quiet". GitLab has NO equivalent: a private-profile GitLab user's
events feed is simply empty, with no disclosed-private-count concept,
so gl-side contributors keep an empty `gh_activity_class` and any
front end must treat empty as "unknown", not "inactive". This is a
documented parity limitation, not a gap to close — the data does not
exist on GitLab's API. Note also the deliberate honesty boundary on
GitHub itself: `no-observable-activity` never claims "inactive",
because truly-inactive is indistinguishable from
active-only-in-private-with-disclosure-off (privacy by design).

**How a tick handles failure (v0.29.56).** The sweep claims 2,500
never-checked-or-oldest-checked contributors every 15 minutes and fetches them
in 25-login GraphQL queries. A query GitHub cannot finish is retried and then
subdivided; an account that fails alone is left out of the result, and the
scheduler stamps it checked without a class so it leaves the queue head. When a
chunk fails outright, the contributors already fetched are written and the
absentees of the chunks that COMPLETED are still retired; only the failed
chunk's logins are left alone, because a login the sweep got no answer about is
unknown, not deleted. Those stay at the head and are retried on the next tick.

This matters because the claim order is deterministic. Before v0.29.56 a failed
chunk discarded the whole tick's work, so the same 2,500 contributors were
re-claimed and failed again every 15 minutes — production classified nobody
between 2026-09-14 and 2026-09-17, with 1.2 million contributors never checked.

## GitLab vs GitHub: column-by-column parity matrix (v0.20.3)

Aveloxis collects contributor data from both GitHub and GitLab and stores them in the same `aveloxis_data.contributors` table. Some columns map cleanly between platforms; others are intentionally GitHub-only or GitLab-only. This matrix is the contract for what to expect when querying contributor data on a mixed-platform fleet.

| GitHub column | GitLab column | API source | Status |
|---|---|---|---|
| `gh_user_id` | `gl_id` | GitHub `/user`, `/users/{login}` ; GitLab `/user`, `/users?username=` | ✓ both populated (`ContributorIdentity.UserID`) |
| `gh_login` | `gl_username` | same | ✓ both populated (`ContributorIdentity.Login`). **Gap:** `gh_login` follows a rename; `gl_username` is filled once and does not (planned). `contributor_identities.login` follows on both platforms. |
| `gh_url` / `gh_html_url` | `gl_web_url` | same | ✓ both populated (`ContributorIdentity.URL`) |
| `gh_avatar_url` | `gl_avatar_url` | same | ✓ both populated (`ContributorIdentity.AvatarURL`) |
| `cntrb_full_name` | `cntrb_full_name` (also `gl_full_name`) | same | ✓ both populated (`ContributorIdentity.Name`) |
| `cntrb_email` | `cntrb_email` | GitHub `/user.email` (public only) ; GitLab `email` or `public_email` on the user objects its listings return, or the git author's address from the contributors listing | ≈ both filled with the first address observed (0.29.216); private-email users get `''` on either platform. The GitLab profile lookup (0.29.283) reads `GET /users/:id` and writes the company and the location only, not `public_email` (see [GitLab parity gaps](#gitlab-parity-gaps)) |
| `cntrb_company`, `cntrb_location` | same | GitHub: the profile enrichment; GitLab: the profile lookup by user id, for members (0.29.283) | ≈ A GitLab contributor with no GitLab user id is not looked up (see [GitLab parity gaps](#gitlab-parity-gaps)) |
| `gh_site_admin` | (gl_state implies isAdmin via `access_level >= 50`) | GitHub `/user.site_admin` ; GitLab project member `/access_level` | ≈ approximate. GitLab "Owner" role on a project maps to admin; the deployment-wide "is admin" GitHub field has no GitLab single-flag equivalent. Stored as a stringified bool on `gh_site_admin`; for GitLab the equivalent is implicit in `IsAdmin` at the identity row. |
| `gh_state` | `gl_state` | (aveloxis-internal — set to `'unresolved'` for placeholder rows; otherwise empty) | **Added in v0.20.12 to mirror gl_state.** GitHub's `/user` endpoint doesn't expose account-state lifecycle, so `gh_state` is NOT populated from API data. Its only writer today is the v0.20.12 placeholder backfill, which sets `gh_state = 'unresolved'` for contributor rows synthesized from `commits.cmt_author_platform_username` when no API resolution was possible. Analysts filter these out with `WHERE COALESCE(gh_state,'') NOT IN ('unresolved')`. The `'unresolved'` flag means "we observed this login in commit data but never got a profile from the API" — it's NOT a claim that the user was deleted, suspended, or renamed (we can't tell those apart from a single 404). |
| (none) | `gl_state` | GitLab `/users/.state` ("active", "blocked", "banned", "deactivated") | **GitLab-only field, populated as of v0.20.3.** Useful for filtering blocked/deactivated users out of contributor analytics. GitHub has no equivalent — its `/user` endpoint doesn't expose account-state lifecycle. |
| `gh_node_id` | (none) | GitHub GraphQL global node ID | accepted limitation. GitLab uses numeric project/user IDs; there's no GraphQL globally-unique node ID. `cntrb_id` (deterministic UUID) plays the same role at the aveloxis layer. |
| `gh_type` (User / Bot / Organization) | (none) | GitHub `/user.type` | accepted limitation. GitLab doesn't classify user accounts as Bot vs Organization at this granularity. Bot detection on GitLab data uses email patterns / heuristics. |
| `gh_gravatar_id` | (none — `avatar_url` already returns gravatar) | GitHub `/user.gravatar_id` | accepted limitation. GitLab's `avatar_url` is a complete URL that already includes gravatar where applicable; there's no separate id. |
| `gh_followers_url`, `gh_following_url`, `gh_gists_url`, `gh_starred_url`, `gh_subscriptions_url`, `gh_organizations_url`, `gh_repos_url`, `gh_events_url`, `gh_received_events_url` | (none) | GitHub `/user.{field}` | accepted limitation (8 fields). These are GitHub REST hypermedia links; GitLab's REST API uses path-based URLs derived from `gl_web_url`. Aveloxis stores them denormalized for backward-compatible Augur queries; downstream tools that need GitLab-side equivalents construct them as `gl_web_url + "/<segment>"`. |

### Querying contributor data on mixed-platform fleets

When you need a single value across both platforms, prefer the platform-agnostic `cntrb_*` columns over the platform-specific `gh_*` / `gl_*` ones. The `cntrb_login`, `cntrb_email`, `cntrb_company`, `cntrb_location`, `cntrb_full_name` fields are populated regardless of platform and are the recommended targets for analytics queries.

Use the platform-specific columns when you specifically need the GitHub or GitLab perspective — e.g., `gh_user_id` to join against externally-collected GitHub data, or `gl_state` to filter out blocked GitLab accounts.

### Closable gaps that aren't planned

The following GitHub fields don't have a GitLab equivalent we plan to add. They appear above as "accepted limitation":

- `gh_node_id`: GitLab has no GraphQL globally-unique node ID system. Numeric `gl_id` serves the same purpose at the GitLab side; `cntrb_id` (deterministic UUID per R1) serves the cross-platform role.
- `gh_type`: GitLab user-account taxonomy is binary (User vs not-a-User); the Bot/Organization distinction GitHub exposes doesn't exist there.
- `gh_followers_url` etc.: GitLab's REST URL scheme is path-derivable from `gl_web_url`. Storing duplicates would just be aveloxis copying a hyperlink that's reconstructable.

These are documented for transparency, not blocking issues. Closing them would require fabricating data — which would be worse for analyst trust than leaving the cells empty.

---

## Related code

| Function | File | Role |
|---|---|---|
| `ContributorResolver.Resolve` | `internal/db/contributors.go` | Layer 1: per-UserRef resolution. Three-tier lookup + branched ON CONFLICT INSERT. |
| `UpsertContributorBatch` | `internal/db/postgres.go` | Layer 1: bulk path with in-memory dedup; mandated by R8. |
| `UpsertContributorFull` | `internal/db/commit_resolver_store.go` | Layer 2: commit-resolver path with 23505 fallback. |
| `LinkContributorToGitHubUser` | `internal/db/contributor_search_resolve.go` | Layer 3: search-resolve link path; pinned by R11 not to modify identity. |
| `ResolveEmailToIdentity` / `ResolveEmailViaAPI` | `internal/collector/email_identity_resolver.go` | The shared email→identity chain used by commit + mailing-list resolution. |
| `EnrichThinContributors` | `internal/collector/enrich.go` | Layer 3: periodic enrichment ticker handler. |
| `CommitResolver.ResolveCommits` | `internal/collector/commit_resolver.go` | Layer 2: per-job commit-author chain (calls `ResolveEmailViaAPI` as step 7). |
| `LoadUnresolvedEmailState` / `RecordUnresolvedEmail` | `internal/db/unresolved_email_store.go` | Layer 2: the unresolved-address table. The read that decides which addresses are held, and the one writer collection has for the table (R12). The migrate's removal of duplicate rows also updates and deletes rows. |
| `MailingListProcessor` | `internal/collector/mailinglist_processor.go` | Drains staged mailing-list messages; resolves senders via `ResolveEmailToIdentity`. |
| `ParseNoreplyEmail` | `internal/collector/noreply.go` | R12 strategy 3 / shared-chain strategy 1. |
| `PlatformUUID` / `GithubUUID` | `internal/db/github_uuid.go` | R1 deterministic encoding (GitLab: `PlatformUUID(2, id)`). |

---

## Next steps

- [Facade Commits](facade-commits.md) — how git log data feeds Layer 2.
- [Staged Pipeline](staged-pipeline.md) — how staging feeds Layer 1.
- [Mailing-list ingestion](mailing-list.md) — how mailing-list senders feed Layer 3 (the third data origin).
- [Overview](overview.md) — system architecture.
