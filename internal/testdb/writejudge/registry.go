// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package writejudge

import "github.com/aveloxis/aveloxis/internal/srctest/sqlscan"

// The ONE registry of column write policies and their Exceptions (SR-11).
// It was internal/db's test data until 0.29.213; it lives here so that the
// run-time judge of every DB-tier package and the store's static check
// (internal/db/column_write_policy_test.go) judge by the same entries.

// Policies is the registry. Reasons are REQUIRED and cite the
// release that established the policy.
var Policies = []sqlscan.Registered{
	{Table: "aveloxis_data.repos", Column: "platform_repo_id", Policy: sqlscan.FillEmptyOnly,
		Reason: "the forge numeric ID never changes for a repo; an overwrite would erase the delete-and-recreate mismatch signal (v0.27.116/117)"},
	{Table: "aveloxis_data.repos", Column: "created_at", Policy: sqlscan.FillEmptyOnly,
		Reason: "a repository's creation date is an immutable fact (v0.27.104)"},
	{Table: "aveloxis_data.repos", Column: "updated_at", Policy: sqlscan.GreatestNonNull,
		Reason: "the forge's last-update time only increases; out-of-order refreshes must not regress it (v0.27.122)"},
	{Table: "aveloxis_data.repos", Column: "added_at", Policy: sqlscan.InsertOnly,
		Reason: "fleet-entry timestamp — INSERT-only so it can never degrade into last-touched (v0.27.60)"},
	{Table: "aveloxis_data.repos", Column: "forked_from", Policy: sqlscan.PreferNonemptyIncoming,
		Reason: "an id-less re-upsert must not wipe captured lineage; empty incoming preserves stored (v0.27.78)"},
	// v0.29.68 (worklist follow-up 8, review rounds 1-2): the three
	// collection-side metadata columns are INSERT-only for the identity
	// writer. UpsertRepo's conflict arm wrote them from its callers' zero
	// values (no caller carries them from the forge), blanking a collected
	// repository on every re-add; Phase 0's UpdateRepoMetadata is the
	// collection writer and the lifecycle writers (SidelineRepo, the
	// v0.27.50 migrate step) set repo_archived — each an Exception.
	{Table: "aveloxis_data.repos", Column: "repo_description", Policy: sqlscan.InsertOnly,
		Reason: "collected by Phase 0 (UpdateRepoMetadata) every cycle; the identity upsert never carries it, so its conflict arm must not touch it (v0.29.68, follow-up 8)"},
	{Table: "aveloxis_data.repos", Column: "primary_language", Policy: sqlscan.InsertOnly,
		Reason: "same as repo_description (v0.29.68, follow-up 8)"},
	{Table: "aveloxis_data.repos", Column: "repo_archived", Policy: sqlscan.InsertOnly,
		Reason: "collected by Phase 0 every cycle, both directions; set by the lifecycle writers on their own paths; the identity upsert never carries it (v0.29.68, follow-up 8)"},
	{Table: "aveloxis_data.repo_deps_vulnerabilities", Column: "first_detected_at", Policy: sqlscan.EarliestOfStoredAndIncoming,
		Reason: "v0.29.166: a finding's first detection never moves forward; a successor is handed its predecessor's date (summary/70, 4.3), and a plain re-observation offers NOW(), which is never earlier"},
	{Table: "aveloxis_data.repo_deps_vulnerabilities", Column: "entered_exposure_at", Policy: sqlscan.KeepCarryOrNow,
		Reason: "v0.29.166: a write may keep the stored time, take a predecessor's carried one, or stamp now, by the finding upsert's class-transition CASE; WHEN each applies is pinned by TestEnteredExposureIsSetWhenTheClassBecomesExposure and TestEnteredExposureIsCarried"},
	{Table: "aveloxis_data.repo_deps_libyear", Column: "package_key", Policy: sqlscan.FillEmptyOnly,
		Reason: "v0.29.173: written on insert (0.29.172) and never changed; the fill's UPDATE is guarded on the key being empty, so it cannot overwrite a key or race the insert"},
	{Table: "aveloxis_data.repo_lockfile_packages", Column: "package_key", Policy: sqlscan.FillEmptyOnly,
		Reason: "v0.29.173: as repo_deps_libyear.package_key"},
	// R4-4 (2026-12-02): the digest of an advisory's source statements is
	// derived, never carried: every write computes it from what the sources
	// say now (recomputeAdvisoryFactsSQL; the migrate's baseline fill,
	// which writes only a row with none).
	{Table: "aveloxis_data.advisories", Column: "assertions_digest", Policy: sqlscan.AlwaysRefresh,
		Reason: "R4-4 (2026-12-02): derived from the advisory's source statements at every write (advisory_assertions, cve_records through its identifier set), never from the stored value; the comparison with the stored digest is in WHERE, which decides whether the row changed and owes a stamp"},
	// R7W-1 (review round 1 of 0.29.301): the digest run's clock.
	{Table: "aveloxis_ops.vuln_digest_state", Column: "last_run_at", Policy: sqlscan.KeepCarryOrNow,
		Reason: "R7W-1, R2D-1: a digest run that sent stamps the clock its window was read at (handed in, DigestCommit.RunAt; a Sent commit without one is refused), one that did not keeps the stored clock (CommitDigestRun's CASE on Sent); it decides when the next digest is due (TestDigestIsDueOncePerIntervalWhileATransactionStaysOpen, TestDigestCadenceOnAFixedTickerIsOneInterval), and nothing else writes it"},
	{Table: "aveloxis_data.repos", Column: "vuln_scan_last_run", Policy: sqlscan.AlwaysRefresh,
		Reason: "completed-scan stamp — every completed vulnerability scan re-stamps NOW(); never written on error paths (v0.28.1 A4)"},
	{Table: "aveloxis_data.messages", Column: "msg_text_clean", Policy: sqlscan.AlwaysRefresh,
		Reason: "quote-stripped body — recomputed from the incoming raw body on every email upsert (Part B); a stale clean beside a refreshed raw would silently serve old text through the COALESCE read path"},
	{Table: "aveloxis_data.messages", Column: "msg_text_clean_rule", Policy: sqlscan.AlwaysRefresh,
		Reason: "the pattern-library version that produced msg_text_clean — travels with it on every write so --rule-rerun can find stale-rule rows"},
	{Table: "aveloxis_data.messages", Column: "msg_updated", Policy: sqlscan.GreatestNonNull,
		Reason: "the provider's comment edit time only increases; a stale replayed envelope must not regress it — it is the comparator the msg_text freshness guard reads (round 14)"},
	// 0.29.215 (review round 8, J8-3): the forge's numeric user ID is the
	// contributor's identity (SR-6: never fabricate identity; cntrb_id is
	// computed from it and is immutable). Every writer but one already
	// wrote it `COALESCE(col, $n)`, and the column had no policy: a test
	// mutant that overwrote an established ID passed every check.
	{Table: "aveloxis_data.contributors", Column: "gh_user_id", Policy: sqlscan.FillEmptyOnly,
		Reason: "the forge's numeric user ID is identity: once established it is never replaced by another (SR-6; 0.29.215). Empty is NULL and nothing else: 0 is never written to mean unknown (UpsertContributorFull sends NULL for an id that is not positive, the search link and the breadth rename refuse one, the batch and the resolver write it only when it is positive; no row of either production database held 0 on 2026-11-21), so a guard or a fill that treats 0 as empty is refused"},
	{Table: "aveloxis_data.contributors", Column: "gl_id", Policy: sqlscan.FillEmptyOnly,
		Reason: "the forge's numeric user ID is identity: once established it is never replaced by another (SR-6; 0.29.215). Empty is NULL and nothing else: 0 is never written to mean unknown (UpsertContributorFull sends NULL for an id that is not positive, the search link and the breadth rename refuse one, the batch and the resolver write it only when it is positive; no row of either production database held 0 on 2026-11-21), so a guard or a fill that treats 0 as empty is refused"},
	{Table: "aveloxis_data.contributors", Column: "cntrb_login", Policy: sqlscan.FillEmptyOnly,
		Reason: "R2 audit trail — the login as FIRST observed, so an established value never changes. " +
			"Tightened from PreferNonemptyIncoming on 2026-09-11 (F4): the commit-resolver branch that " +
			"re-wrote it was the sole source of all 555 idx_contributors_login violations in the " +
			"2026-09-06..09-11 production log and is gone, and the two remaining writers — the " +
			"ON CONFLICT (cntrb_id) race arms in commit_resolver_store.go and contributors.go — now " +
			"preserve the stored login and fill only an empty one, which also makes them structurally " +
			"unable to trip the partial unique index (v0.18.29 Fix 3, v0.22.0)"},
	// The contributor identity columns (operator, 2026-11-21; the contract
	// is docs/architecture/contributor-resolution.md, R2 to R5 and "Three
	// tables, three rename behaviors").
	{Table: "aveloxis_data.contributors", Column: "cntrb_email", Policy: sqlscan.FillEmptyOnly,
		Reason: "which of a person's addresses the row holds is the first one observed (non-deterministic by design): a later address never replaces it (operator 2026-11-21); the later one is kept as an alias when the forge names the contributor by its numeric user id (R5). A merge keeps the winner's and fills an empty one from the loser"},
	{Table: "aveloxis_data.contributors", Column: "cntrb_canonical", Policy: sqlscan.FillEmptyOnly,
		Reason: "the commit resolver, the search link, the canonical setter and the backfill fill the canonical address only when it is empty, and a merge keeps the winner's; the ONE writer that replaces a stored one is the batch upsert (its Exception below), which is how the profile enrichment's address takes the place of a commit address. Not an operator rule: the operator's fill-only rule of 2026-11-21 names cntrb_email (0.29.216 and 0.29.217 applied it to this column too and blocked the enrichment; review round 11)"},
	{Table: "aveloxis_data.contributors", Column: "gh_node_id", Policy: sqlscan.FillEmptyOnly,
		Reason: "the forge's node ID never changes for a user: filled once from the identity row and kept (R4; operator 2026-11-21)"},
	{Table: "aveloxis_data.contributors", Column: "gh_login", Policy: sqlscan.AlwaysRefresh,
		Reason: "the current-display-name mirror: the latest observed login replaces the stored one, and the logins a person has had are kept in contributor_login_history (\"Three tables, three rename behaviors\"; operator 2026-11-21)"},
	// The GitLab twin of gh_login, registered with the login rules: until
	// them it had one writer (the mirror fill of the batch) and no policy,
	// and the batch's relabel wrote a GitLab rename into gh_login.
	{Table: "aveloxis_data.contributors", Column: "gl_username", Policy: sqlscan.AlwaysRefresh,
		Reason: "the current-username mirror of the row's GitLab account, as gh_login is of its GitHub account: the latest observed username replaces the stored one (the batch's relabel of a renamed GitLab user), and the usernames a person has had are kept in contributor_login_history. The writers that do not refresh it are Exceptions: the mirror fills (an empty username only, or set together with an empty number) and the resolver's insert"},
	// The other per-forge mirror columns (summary/77 §1, item 5; the forge-instances release's
	// mirror rule, the operator's choice of 2026-12-02: gh_* describe the
	// row's github.com account, gl_* its account on any GitLab server, gl_id
	// server 2's). Registered by what their writers do: every writer fills an
	// empty value and keeps a stored one (the two mirror fills of the batch,
	// backfillDenormalizedIdentity and fillProvenMirror, and the commit
	// resolver's backfillGHColumns for gh_avatar_url, gh_url, gh_html_url
	// and gh_type), COALESCE(NULLIF(col, ''), v). gh_state has one writer,
	// the v0.20.12 placeholder INSERT (DO NOTHING on conflict).
	{Table: "aveloxis_data.contributors", Column: "gh_avatar_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror, backfillGHColumns; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror, backfillGHColumns; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_html_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror, backfillGHColumns; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_type", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror, backfillGHColumns; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_site_admin", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_gravatar_id", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_followers_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_following_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_gists_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_starred_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_subscriptions_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_organizations_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_repos_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_events_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_received_events_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's github.com account: filled from the identity when empty, a stored value kept (backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gh_state", Policy: sqlscan.InsertOnly,
		Reason: "the v0.20.12 placeholder backfill's marker ('unresolved'), written with the row it inserts and by nothing else (summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gl_web_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's account on a GitLab server (the forge-instances release's rule): filled from the identity when empty, a stored value kept; server 2 fills it on any row, another server only on a row whose gl_id holds no number (NULL or not positive), so a server-2 account's mirror is kept (gitLabMirrorOpenToObservedServerSQL; backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gl_avatar_url", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's account on a GitLab server (the forge-instances release's rule): filled from the identity when empty, a stored value kept; server 2 fills it on any row, another server only on a row whose gl_id holds no number (NULL or not positive), so a server-2 account's mirror is kept (gitLabMirrorOpenToObservedServerSQL; backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gl_full_name", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's account on a GitLab server (the forge-instances release's rule): filled from the identity when empty, a stored value kept; server 2 fills it on any row, another server only on a row whose gl_id holds no number (NULL or not positive), so a server-2 account's mirror is kept (gitLabMirrorOpenToObservedServerSQL; backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributors", Column: "gl_state", Policy: sqlscan.FillEmptyOnly,
		Reason: "a mirror of the row's account on a GitLab server (the forge-instances release's rule): filled from the identity when empty, a stored value kept; server 2 fills it on any row, another server only on a row whose gl_id holds no number (NULL or not positive), so a server-2 account's mirror is kept (gitLabMirrorOpenToObservedServerSQL; backfillDenormalizedIdentity, fillProvenMirror; summary/77)"},
	{Table: "aveloxis_data.contributor_identities", Column: "platform_id", Policy: sqlscan.InsertOnly,
		Reason: "R4: half of the row's unique key"},
	{Table: "aveloxis_data.contributor_identities", Column: "platform_user_id", Policy: sqlscan.InsertOnly,
		Reason: "R4: half of the row's unique key"},
	{Table: "aveloxis_data.contributor_identities", Column: "login", Policy: sqlscan.AlwaysRefresh,
		Reason: "the identity row is the current state per platform user: a rename overwrites the login in place (documented: \"Three tables, three rename behaviors\")"},
	{Table: "aveloxis_data.contributor_identities", Column: "email", Policy: sqlscan.PreferNonemptyIncoming,
		Reason: "the documented statement: email = COALESCE(NULLIF(EXCLUDED.email,''), contributor_identities.email): a non-empty observation replaces, an empty one never clears"},
	{Table: "aveloxis_data.contributors_aliases", Column: "canonical_email", Policy: sqlscan.InsertOnly,
		Reason: "R5: written with the alias row"},
	{Table: "aveloxis_data.contributors_aliases", Column: "alias_email", Policy: sqlscan.InsertOnly,
		Reason: "R5: the row's unique key"},
	// The login history (docs/architecture/contributor-resolution.md, "Login
	// history table"): a row says that a contributor was known by a login
	// on a platform, and since when. Nothing rewrites what it says; a
	// re-observation moves last_seen only. (first_seen is written by its
	// column default alone, so it has no statement to judge; cntrb_id here,
	// and on contributors_aliases and contributor_identities, is moved by
	// the merges, the alias repairs, the id migration and the foreign keys'
	// ON UPDATE CASCADE, and has no policy yet.)
	{Table: "aveloxis_data.contributor_login_history", Column: "platform_id", Policy: sqlscan.InsertOnly,
		Reason: "part of the row's unique key (cntrb_id, platform_id, login): written with the row and never changed"},
	{Table: "aveloxis_data.contributor_login_history", Column: "login", Policy: sqlscan.InsertOnly,
		Reason: "the login the row records, part of its unique key: written with the row and never changed (a new login is a new row)"},
	{Table: "aveloxis_data.contributor_login_history", Column: "source", Policy: sqlscan.InsertOnly,
		Reason: "why the row was made (observation, rename_recovery, rename_breadth, replaced, backfill): the first writer's reason stands"},
	{Table: "aveloxis_data.contributor_identities", Column: "node_id", Policy: sqlscan.PreferNonemptyIncoming,
		Reason: "pre-v0.27.103 GraphQL-rail rows carry empty node_id; a non-empty observation heals them, empty never clobbers (v0.27.103)"},
	{Table: "aveloxis_data.contributor_identities", Column: "user_type", Policy: sqlscan.PreferNonemptyIncoming,
		Reason: "same healing contract as node_id (v0.27.103)"},
	// v0.29.118 GitHub traffic (aveloxis/aveloxis#234): the latest read
	// wins. GitHub can still revise the newest day of a read, so a day,
	// a 14-day window or a week read again takes the later read's
	// figures and the later collection date.
	{Table: "aveloxis_data.repo_clones", Column: "total_clones", Policy: sqlscan.AlwaysRefresh,
		Reason: "latest read of the day wins: GitHub revises the newest day after the first read (v0.29.118)"},
	{Table: "aveloxis_data.repo_clones", Column: "unique_clones", Policy: sqlscan.AlwaysRefresh,
		Reason: "as total_clones; a read without a distinct count (NULL, never 0) replaces a stored number too, since the later read is the one that counts (v0.29.118)"},
	{Table: "aveloxis_data.repo_clones", Column: "data_collection_date", Policy: sqlscan.AlwaysRefresh,
		Reason: "the day's figures are those of the read made at this date (v0.29.118)"},
	{Table: "aveloxis_data.repo_views", Column: "total_views", Policy: sqlscan.AlwaysRefresh,
		Reason: "latest read of the day wins, as repo_clones (v0.29.118)"},
	{Table: "aveloxis_data.repo_views", Column: "unique_views", Policy: sqlscan.AlwaysRefresh,
		Reason: "as total_views (v0.29.118)"},
	{Table: "aveloxis_data.repo_views", Column: "data_collection_date", Policy: sqlscan.AlwaysRefresh,
		Reason: "as repo_clones.data_collection_date (v0.29.118)"},
	{Table: "aveloxis_data.repo_traffic_windows", Column: "uniques", Policy: sqlscan.AlwaysRefresh,
		Reason: "a window read again takes the later read's distinct count (v0.29.118)"},
	{Table: "aveloxis_data.repo_traffic_windows", Column: "data_collection_date", Policy: sqlscan.AlwaysRefresh,
		Reason: "as repo_clones.data_collection_date (v0.29.118)"},
	{Table: "aveloxis_data.repo_traffic_weeks", Column: "uniques", Policy: sqlscan.AlwaysRefresh,
		Reason: "a complete week lies in the window of 7 to 8 daily reads; the later read's distinct count wins (v0.29.118)"},
	{Table: "aveloxis_data.repo_traffic_weeks", Column: "data_collection_date", Policy: sqlscan.AlwaysRefresh,
		Reason: "as repo_clones.data_collection_date (v0.29.118)"},
	// The path and referrer snapshot of a date is replaced as a whole
	// (delete the date's rows, then insert the read's), never edited in
	// place: an UPDATE would keep an entry that dropped out of the top
	// 10 between two reads of one day (v0.29.118).
	{Table: "aveloxis_data.repo_traffic_paths", Column: "title", Policy: sqlscan.InsertOnly,
		Reason: "snapshot row: replaced with its date's snapshot, never updated in place (v0.29.118)"},
	{Table: "aveloxis_data.repo_traffic_paths", Column: "total_views", Policy: sqlscan.InsertOnly,
		Reason: "as title (v0.29.118)"},
	{Table: "aveloxis_data.repo_traffic_paths", Column: "unique_views", Policy: sqlscan.InsertOnly,
		Reason: "as title (v0.29.118)"},
	{Table: "aveloxis_data.repo_traffic_referrers", Column: "total_views", Policy: sqlscan.InsertOnly,
		Reason: "snapshot row, as repo_traffic_paths (v0.29.118)"},
	{Table: "aveloxis_data.repo_traffic_referrers", Column: "unique_views", Policy: sqlscan.InsertOnly,
		Reason: "as total_views (v0.29.118)"},
	// 0.30.5: when the deployment's one GitHub API (platform 1) last
	// answered "no account is linked to the author" for a commit of the
	// address, with the e-mail searches finding no one or GitHub answering
	// that the address cannot be searched. The one writer keeps the stored
	// time or stamps the database server's now. KeepCarryOrNow and not
	// GreatestNonNull, because the time is the server's own NOW() (the
	// freshness check compares with the same clock) and GreatestNonNull
	// takes a handed-in operand.
	//
	// What this policy does NOT enforce: that the stamp only moves forward.
	// KeepCarryOrNow reads a CASE whose results are the stored value, a
	// handed-in value or NOW(), and judges neither its conditions nor an
	// INSERT's value: a second writer that hands an older time in through a
	// CASE is accepted. Forward-only is held for the one writer by a
	// behavioural test (TestRecordUnresolvedEmailStampMovesForwardOnly) and
	// for the migrate's carry by TestUnresolvedEmailDedupNeverMovesAStampBack;
	// a new writer of this column needs its own.
	{Table: "aveloxis_data.unresolved_commit_emails", Column: "last_tried_at", Policy: sqlscan.KeepCarryOrNow,
		Reason: "0.30.5: RecordUnresolvedEmail keeps the stored time or stamps the server's now (its CASE keeps a stored time that is not older than now; that it never moves the stamp back is pinned by TestRecordUnresolvedEmailStampMovesForwardOnly, not by this policy); WHEN it is written is the commit resolver's rule, pinned by the resolver's stamp tests (TestUnresolvedStampIsWrittenOnlyOverAProvenAnswer, TestOnlyAnAnswerAboutTheAddressStamps)"},
}

// Exceptions are the deliberate, reviewed deviations. An entry that
// excuses nothing fails the run as STALE.
//
// Each PINS THE STATEMENT it excuses, whole (0.29.214): Statement is the
// statement as SQL, compared as PostgreSQL's parse tree (spacing, comments
// and the case of keywords aside), its WHERE included; Fragment says which
// assignment of it is the excused one. Before, an Exception gave the
// assigned expression alone, and went on excusing the statement after the
// WHERE its reason rested on was removed: the v0.27.50 step below, without
// `AND r.repo_gone_at IS NULL`, is the 0.29.140 regression that un-archived
// 426 gone repositories, and this registry would have let it through.
//
// To change an excused statement, change it here in the same commit, and
// read the Reason again while you do: it has to be true of the new text.
// The comments of the store's own copy are left out of these (a comment is
// not part of the tree).
var Exceptions = append(append([]sqlscan.Exception{
	{Table: "aveloxis_data.unresolved_commit_emails", Column: "last_tried_at", Kind: sqlscan.KindAssign, File: "internal/db/migrate.go", Decl: "ensureUnresolvedEmailFoldedUnique",
		Fragment: "grp.newest",
		Statement: `WITH grp AS (
			SELECT lower(email) AS folded, min(email_unresolved_id) AS keep_id, max(last_tried_at) AS newest
			FROM aveloxis_data.unresolved_commit_emails
			GROUP BY lower(email)
			HAVING count(*) > 1),
			carried AS (
			UPDATE aveloxis_data.unresolved_commit_emails kept
			SET last_tried_at = grp.newest
			FROM grp
			WHERE kept.email_unresolved_id = grp.keep_id
			AND grp.newest IS NOT NULL
			AND (kept.last_tried_at IS NULL OR kept.last_tried_at < grp.newest))
			DELETE FROM aveloxis_data.unresolved_commit_emails
			USING grp
			WHERE lower(email) = grp.folded AND email_unresolved_id <> grp.keep_id`,
		Reason: "0.30.5: the migrate's dedup of the unresolved-address record keeps the first row of each address and gives it the NEWEST stamp among the rows it deletes in the same statement. The value comes from other rows of the table, which no policy shape allows, but it is a stamp the answer of the deployment's one GitHub API was stored under for the same address (grp groups by lower(email), the index's own expression). It only moves the kept row's stamp forward, by the guard pinned here in the UPDATE's own WHERE (the kept row holds no stamp or an older one), which PostgreSQL checks again against the row after a lock wait: a stamp a resolver stored meanwhile stays (TestUnresolvedEmailDedupNeverMovesAStampBack). The group is restricted to addresses with more than one row (HAVING, pinned here), so a single row is never touched"},
	{Table: "aveloxis_data.repos", Column: "platform_repo_id", Kind: sqlscan.KindAssign, File: "internal/db/repo_forge_id_changes.go", Decl: "PostgresStore.adoptForgeIDInTx",
		Fragment: "$3",
		Statement: `UPDATE aveloxis_data.repos SET platform_repo_id = $3
			WHERE repo_id = $1 AND platform_repo_id = $2`,
		Reason: "v0.29.62 AdoptForgeID — the operator's explicit adoption of a re-created upstream (2026-09-23 decision), guarded WHERE platform_repo_id = the expected old ID (pinned here: the statement without that condition is another statement) in the same transaction that records the change in repo_forge_id_changes; the mismatch signal the fill-empty policy protects is preserved there, not erased"},
	{Table: "aveloxis_data.repos", Column: "added_at", Kind: sqlscan.KindAssign, File: "internal/db/migrate.go", Decl: "migrateStage10RecentReleases",
		Fragment: "COALESCE(data_collection_date, created_at, NOW())",
		Statement: `UPDATE aveloxis_data.repos
			SET added_at = COALESCE(data_collection_date, created_at, NOW())
			WHERE added_at IS NULL`,
		Reason: "the v0.27.60 one-shot backfill for pre-column rows — WHERE added_at IS NULL (pinned here) makes it self-disabling, so it can never degrade a real stamp"},
	{Table: "aveloxis_data.repos", Column: "repo_archived", Kind: sqlscan.KindAssign, File: "internal/db/repo_gone.go", Decl: "PostgresStore.SidelineRepo",
		Fragment: "TRUE",
		Statement: `WITH
			marked AS (
			UPDATE aveloxis_data.repos
			SET repo_archived = TRUE, repo_gone_at = NOW(), repo_gone_checked_at = NOW(),
			data_collection_date = NOW(), data_changed_at = NOW()
			WHERE repo_id = $1
			RETURNING repo_id, repo_gone_at
			),
			episode AS (
			INSERT INTO aveloxis_data.repo_gone_history (repo_id, gone_at, gone_status, gone_source)
			SELECT repo_id, repo_gone_at, $2, $3 FROM marked
			ON CONFLICT (repo_id) WHERE restored_at IS NULL DO NOTHING
			RETURNING repo_id
			)
			SELECT COUNT(*) FROM episode`,
		Reason: "SidelineRepo — the gone lifecycle sets the flag with the gone stamp (v0.29.68, follow-up 8: a lifecycle writer)"},
	{Table: "aveloxis_data.repos", Column: "repo_archived", Kind: sqlscan.KindAssign, File: "internal/db/migrate.go", Decl: "migrateStage10RecentReleases",
		Fragment: "(latest.status = 'Archived')",
		Statement: `UPDATE aveloxis_data.repos r
			SET repo_archived = (latest.status = 'Archived')
			FROM (
			SELECT DISTINCT ON (repo_id) repo_id, status
			FROM aveloxis_data.repo_info
			ORDER BY repo_id, data_collection_date DESC NULLS LAST, repo_info_id DESC
			) latest
			WHERE r.repo_id = latest.repo_id
			AND r.repo_gone_at IS NULL
			AND COALESCE(r.repo_archived, FALSE) IS DISTINCT FROM (latest.status = 'Archived')`,
		Reason: "the v0.27.50 one-shot backfill from repo_info.status for rows collected before Phase 0 propagated the flag. It must skip gone rows (AND r.repo_gone_at IS NULL, pinned here): a gone repository's flag is the gone lifecycle's, and the step without that condition is the 0.29.140 regression"},
	// RETIRED (2026-09-11, F4): the cntrb_login exception on
	// commit_resolver_store.go's row-exists-by-deterministic-ID branch
	// is gone because the WRITE is gone. Its reason argued the
	// freshly-resolved login "IS the truth" for a cntrb_id-keyed row —
	// true about the person, but cntrb_login is not the person's
	// current name, it is the first-observed one (R2), and gh_login
	// already carries the current name. Production settled the
	// argument: that statement produced all 555 idx_contributors_login
	// unique violations in the 2026-09-06..09-11 log, and its recovery
	// dropped the gh_login update too, so every affected rename was
	// lost outright. Deliberately NOT re-added as a differently-worded
	// exception — the code now agrees with the doc.
	{Table: "aveloxis_data.contributor_identities", Column: "node_id", Kind: sqlscan.KindAssign, File: "internal/db/contributors.go", Decl: "ContributorResolver.Resolve",
		Fragment: "COALESCE(NULLIF(node_id, ''), $3)", Statement: identityHealStatement,
		Reason: "the v0.27.112 step-2 IN-PLACE heal deliberately fills empties only — node_id never changes for a platform user, so fill-empty is a strictly more conservative shape than the registered prefer-nonempty (which governs the full upserts)"},
	{Table: "aveloxis_data.contributor_identities", Column: "user_type", Kind: sqlscan.KindAssign, File: "internal/db/contributors.go", Decl: "ContributorResolver.Resolve",
		Fragment: "COALESCE(NULLIF(user_type, ''), $4)", Statement: identityHealStatement,
		Reason: "same in-place-heal rationale as node_id (v0.27.112)"},
	// The contributor identity columns registered on 2026-11-21: the
	// statements that are deliberately another shape than the column's
	// policy. A merge fills from the LOSER's row (three statements, two
	// columns each); three writers of gh_login do not refresh it; two fills
	// of cntrb_canonical are guarded in a form that is not read; the alias
	// repair rewrites canonical_email with the alias it re-points.
	// cntrb_canonical in the batch upsert: incoming first, as in every
	// release to 0.29.215 (0.29.218, review round 11, C11-1).
	{Table: "aveloxis_data.contributors", Column: "cntrb_canonical", Kind: sqlscan.KindAssign, File: "internal/db/postgres.go", Decl: "PostgresStore.upsertOneContributor",
		Fragment: `COALESCE(NULLIF(EXCLUDED.cntrb_canonical, ''), contributors.cntrb_canonical)`,
		Statement: `WITH obs AS (SELECT $10::smallint AS platform_id, $11::bigint AS user_id, $12::text AS address,
        			                    $13::text AS login, $14::smallint AS github, $15::smallint AS gitlab,
        			                    $16::uuid AS det_id)
        			INSERT INTO aveloxis_data.contributors
        				(cntrb_id, cntrb_login, cntrb_email, cntrb_full_name,
        				 cntrb_company, cntrb_location, cntrb_canonical, cntrb_created_at,
        				 tool_source, tool_version, data_source)
        			SELECT COALESCE($1::uuid, gen_random_uuid()),
        			       $2,$3,$4,$5,$6,$7,$8,'aveloxis',$9,'GitHub API'
        			WHERE (SELECT obs.user_id IS NULL OR obs.det_id IS NULL
        		        OR EXISTS (SELECT 1 FROM aveloxis_data.contributors atdet WHERE atdet.cntrb_id = obs.det_id)
        		        OR NOT EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities ei
        		                       WHERE ei.platform_id = obs.platform_id AND ei.platform_user_id = obs.user_id
        		                         AND ei.platform_user_id > 0 AND ei.cntrb_id <> obs.det_id)
        		 FROM obs)
        			   OR EXISTS (SELECT 1 FROM aveloxis_data.contributors holds
        			              WHERE holds.cntrb_login = $2 AND holds.cntrb_login <> '')
        			ON CONFLICT (cntrb_login) WHERE cntrb_login != '' DO UPDATE SET
        				cntrb_email = COALESCE(NULLIF(contributors.cntrb_email, ''), EXCLUDED.cntrb_email),
        				cntrb_full_name = COALESCE(NULLIF(EXCLUDED.cntrb_full_name, ''), contributors.cntrb_full_name),
        				cntrb_company = COALESCE(NULLIF(EXCLUDED.cntrb_company, ''), contributors.cntrb_company),
        				cntrb_location = COALESCE(NULLIF(EXCLUDED.cntrb_location, ''), contributors.cntrb_location),
        				cntrb_canonical = COALESCE(NULLIF(EXCLUDED.cntrb_canonical, ''), contributors.cntrb_canonical),
        				cntrb_created_at = COALESCE(contributors.cntrb_created_at, EXCLUDED.cntrb_created_at),
        				tool_version = EXCLUDED.tool_version,
        				data_collection_date = NOW()
        			WHERE (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN TRUE
        		            WHEN own.cntrb_id IS NOT NULL THEN own.cntrb_id = contributors.cntrb_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            WHEN EXISTS (SELECT 1 FROM aveloxis_data.contributors atid WHERE atid.cntrb_id = obs.det_id) THEN FALSE
        		            ELSE (SELECT obs.user_id IS NULL
        		        OR (COALESCE(contributors.cntrb_deleted, 0) = 0
        		            AND NOT nums.differing
        		            AND (nums.same OR NOT nums.other OR BTRIM(obs.address) = ''
        		                 OR NOT addr.present OR addr.equal))
        		 FROM obs,
        		      LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums,
        		      LATERAL (SELECT COALESCE(bool_or(TRUE), FALSE) AS present,
        		                      COALESCE(bool_or(LOWER(BTRIM(a.email)) = LOWER(BTRIM(obs.address))), FALSE) AS equal
        		               FROM (SELECT mb.email
        		                     FROM (SELECT contributors.cntrb_email AS email
        		                           UNION ALL
        		                           SELECT contributors.cntrb_canonical
        		                           UNION ALL
        		                           SELECT ri.email FROM aveloxis_data.contributor_identities ri
        		                           WHERE ri.cntrb_id = contributors.cntrb_id
        		                           UNION ALL
        		                           SELECT ra.alias_email FROM aveloxis_data.contributors_aliases ra
        		                           WHERE ra.cntrb_id = contributors.cntrb_id) mb
        		                     WHERE (BTRIM(COALESCE(mb.email, '')) <> ''
        		        AND LOWER(BTRIM(mb.email)) NOT LIKE '%@users.noreply.github.com'
        		        AND NOT aveloxis_data.is_automation_email(BTRIM(mb.email)))) a) addr)
        		        END
        		 FROM obs LEFT JOIN LATERAL (SELECT oi.cntrb_id
        		 FROM aveloxis_data.contributor_identities oi
        		 JOIN aveloxis_data.contributors oc ON oc.cntrb_id = oi.cntrb_id AND COALESCE(oc.cntrb_deleted, 0) = 0
        		 WHERE oi.platform_id = obs.platform_id
        		   AND oi.platform_user_id = obs.user_id AND oi.platform_user_id > 0) own ON TRUE)
        			RETURNING cntrb_id, (xmax = 0),
        		CASE WHEN (SELECT obs.address <> ''
        		                  AND LOWER(obs.address) <> LOWER(BTRIM(COALESCE(contributors.cntrb_email, '')))
        		                  AND COALESCE(contributors.cntrb_deleted, 0) = 0
        		                  AND contributors.cntrb_id = obs.det_id
        		                  AND EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities oi
        		                              WHERE oi.platform_id = obs.platform_id AND oi.platform_user_id = obs.user_id
        		                                AND oi.platform_user_id > 0 AND oi.cntrb_id = contributors.cntrb_id)
        		           FROM obs)
        		     THEN COALESCE(
        		          (SELECT ARRAY[h.cntrb_id::text, h.deleted::text, h.exact::text]
        		           FROM (SELECT a.cntrb_id, COALESCE(o.cntrb_deleted, 0) AS deleted,
        		                        (a.alias_email = (SELECT obs.address FROM obs)) AS exact
        		                 FROM aveloxis_data.contributors_aliases a
        		                 JOIN aveloxis_data.contributors o ON o.cntrb_id = a.cntrb_id
        		                 WHERE LOWER(a.alias_email) = (SELECT LOWER(obs.address) FROM obs)
        		                 UNION ALL
        		                 SELECT e.cntrb_id, 0, FALSE
        		                 FROM aveloxis_data.contributors e
        		                 WHERE LOWER(e.cntrb_email) = (SELECT LOWER(obs.address) FROM obs)
        		                   AND COALESCE(e.cntrb_deleted, 0) = 0
        		                   AND e.cntrb_id <> contributors.cntrb_id) h
        		           ORDER BY (h.cntrb_id = contributors.cntrb_id) DESC, h.deleted, h.exact DESC, h.cntrb_id
        		           LIMIT 1),
        		          ARRAY['', '', ''])
        		END,
        		ARRAY(SELECT DISTINCT stored.login
        		      FROM obs
        		      JOIN aveloxis_data.contributor_identities i
        		        ON i.platform_id = obs.platform_id AND i.platform_user_id = obs.user_id AND i.platform_user_id > 0
        		      JOIN aveloxis_data.contributors ic ON ic.cntrb_id = i.cntrb_id AND COALESCE(ic.cntrb_deleted, 0) = 0
        		                                        AND ic.cntrb_id = obs.det_id
        		      CROSS JOIN LATERAL (VALUES
        		          (i.login),
        		          (CASE WHEN obs.platform_id = obs.github AND ic.gh_user_id = obs.user_id THEN ic.gh_login
        		                WHEN obs.platform_id = obs.gitlab AND ic.gl_id = obs.user_id THEN ic.gl_username END)
        		      ) AS stored(login)
        		      WHERE BTRIM(obs.login) <> ''
        		        AND COALESCE(stored.login, '') <> ''
        		        AND stored.login <> obs.login
        		        AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributor_login_history h
        		                        WHERE h.cntrb_id = i.cntrb_id AND h.platform_id = i.platform_id AND h.login = stored.login))`,
		Reason: "the profile enrichment's address replaces a stored one: it comes through this upsert as Canonical and is the one writer that leaves noreply addresses out, while the commit resolver fills the column first with whatever address the commit carries and itself never overwrites (commit_resolver.go: a real canonical is never overwritten with a commit author address). Stored-first here made the commit address permanent and the affiliation lookups, which go by this column's domain, lost the organisation. An empty incoming value never clears a stored one"},
	{Table: "aveloxis_data.contributors", Column: "cntrb_email", Kind: sqlscan.KindAssign, File: "internal/db/cntrb_id_merge.go", Decl: "mergeOnePairOnce",
		Fragment: `COALESCE(NULLIF(w.cntrb_email, ''), l.cntrb_email)`,
		Statement: `UPDATE aveloxis_data.contributors w
		SET cntrb_email = COALESCE(NULLIF(w.cntrb_email, ''), l.cntrb_email),
		    cntrb_canonical = COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical),
		    cntrb_company = COALESCE(NULLIF(w.cntrb_company, ''), l.cntrb_company),
		    cntrb_location = COALESCE(NULLIF(w.cntrb_location, ''), l.cntrb_location),
		    cntrb_full_name = COALESCE(NULLIF(w.cntrb_full_name, ''), l.cntrb_full_name),
		    data_collection_date = NOW()
		FROM aveloxis_data.contributors l
		WHERE w.cntrb_id = $1::uuid AND l.cntrb_id = $2::uuid`,
		Reason: "a merge of two rows of one person: the winner's value is kept and only an empty one is filled from the loser's (winner first), in the transaction that re-points the loser's aliases to the winner (operator 2026-11-21: merge statements are fill-only; another row of the table is not an incoming value, so the statement is pinned here)"},
	{Table: "aveloxis_data.contributors", Column: "cntrb_canonical", Kind: sqlscan.KindAssign, File: "internal/db/cntrb_id_merge.go", Decl: "mergeOnePairOnce",
		Fragment: `COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical)`,
		Statement: `UPDATE aveloxis_data.contributors w
		SET cntrb_email = COALESCE(NULLIF(w.cntrb_email, ''), l.cntrb_email),
		    cntrb_canonical = COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical),
		    cntrb_company = COALESCE(NULLIF(w.cntrb_company, ''), l.cntrb_company),
		    cntrb_location = COALESCE(NULLIF(w.cntrb_location, ''), l.cntrb_location),
		    cntrb_full_name = COALESCE(NULLIF(w.cntrb_full_name, ''), l.cntrb_full_name),
		    data_collection_date = NOW()
		FROM aveloxis_data.contributors l
		WHERE w.cntrb_id = $1::uuid AND l.cntrb_id = $2::uuid`,
		Reason: "a merge of two rows of one person: the winner's value is kept and only an empty one is filled from the loser's (winner first), in the transaction that re-points the loser's aliases to the winner (operator 2026-11-21: merge statements are fill-only; another row of the table is not an incoming value, so the statement is pinned here)"},
	{Table: "aveloxis_data.contributors", Column: "gh_login", Kind: sqlscan.KindAssign, File: "internal/db/commit_resolver_store.go", Decl: "PostgresStore.UpsertContributorFull",
		Fragment: `CASE WHEN (SELECT obs.user_id IS NULL FROM obs) OR (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $2 ELSE gh_login END`,
		Statement: `WITH obs AS (SELECT $5::smallint AS platform_id, $6::bigint AS user_id, $7::text AS address,
        			                    $8::text AS login, $9::smallint AS github, $10::smallint AS gitlab,
        			                    $11::uuid AS det_id)
        			UPDATE aveloxis_data.contributors
        			SET gh_login = CASE WHEN (SELECT obs.user_id IS NULL FROM obs) OR (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $2 ELSE gh_login END,
        			    gh_user_id = COALESCE(gh_user_id, CASE WHEN (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $3::bigint END),
        			    cntrb_canonical = COALESCE(NULLIF(cntrb_canonical,''), $4),
        			    data_collection_date = NOW()
        			WHERE cntrb_id = $1::uuid`,
		Reason: "the commit resolver's write to the row its account lives on refreshes gh_login for a call with no number (a login alone, as before) or when the row's mirror is the account's to write (mirrorIsOfObservedForgeUserSQL, forge_user.go), and keeps the stored login otherwise: the mirror describes the account the row belongs to. Until the login rules it set gh_login for any account that reached the row"},
	{Table: "aveloxis_data.contributors_aliases", Column: "canonical_email", Kind: sqlscan.KindAssign, File: "internal/db/contributor_observed.go", Decl: "keepObservedAddress",
		Fragment: `COALESCE(NULLIF(c.cntrb_canonical, ''), $4)`,
		Statement: `UPDATE aveloxis_data.contributors_aliases a
		SET cntrb_id = c.cntrb_id,
		    canonical_email = COALESCE(NULLIF(c.cntrb_canonical, ''), $4),
		    tool_source = $5,
		    data_source = $6,
		    data_collection_date = NOW()
		FROM aveloxis_data.contributors dead,
		     aveloxis_data.contributor_identities i
		     JOIN aveloxis_data.contributors c ON c.cntrb_id = i.cntrb_id
		WHERE i.platform_id = $2 AND i.platform_user_id = $3 AND i.platform_user_id > 0
		  AND i.cntrb_id = $1::uuid
		  AND c.cntrb_id = $7::uuid
		  AND COALESCE(c.cntrb_deleted, 0) = 0
		  AND a.alias_email = $4
		  AND dead.cntrb_id = a.cntrb_id
		  AND COALESCE(dead.cntrb_deleted, 0) <> 0
		  AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributors e
		                  WHERE LOWER(e.cntrb_email) = LOWER($4)
		                    AND e.cntrb_id <> c.cntrb_id AND COALESCE(e.cntrb_deleted, 0) = 0)`,
		Reason: "the alias repair of the observed-address step: the same move as EnsureContributorAlias's (an alias whose owner is soft-deleted, a merge's loser, is given to a live contributor with that contributor's canonical address; a live owner's alias is never touched), and narrower: the WHERE, pinned here, also requires that the contributor it goes to holds the identity row of the forge user id the address was observed with, so no caller can have it moved to a contributor matched by a name"},
	{Table: "aveloxis_data.contributors_aliases", Column: "canonical_email", Kind: sqlscan.KindAssign, File: "internal/db/commit_resolver_store.go", Decl: "PostgresStore.EnsureContributorAlias",
		Fragment: `COALESCE(NULLIF((SELECT cntrb_canonical FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid), ''), $2)`,
		Statement: `UPDATE aveloxis_data.contributors_aliases a
		SET cntrb_id = $1::uuid,
		    canonical_email = COALESCE(
		        NULLIF((SELECT cntrb_canonical FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid), ''),
		        $2),
		    tool_source = $3,
		    data_source = $4,
		    data_collection_date = NOW()
		FROM aveloxis_data.contributors dead
		WHERE a.alias_email = $2
		  AND dead.cntrb_id = a.cntrb_id
		  AND COALESCE(dead.cntrb_deleted, 0) <> 0`,
		Reason: "the alias repair: an alias whose owner is soft-deleted (a merge's loser; the WHERE, pinned here) is given to the active contributor with that contributor's canonical address. An active owner's alias is never touched. Two declarations send the one statement, as in 0.29.215: this one on the pool, ensureAliasTx in its caller's transaction"},
	{Table: "aveloxis_data.contributors_aliases", Column: "canonical_email", Kind: sqlscan.KindAssign, File: "internal/db/mailinglist_sender_resolve_store.go", Decl: "ensureAliasTx",
		Fragment: `COALESCE(NULLIF((SELECT cntrb_canonical FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid), ''), $2)`,
		Statement: `UPDATE aveloxis_data.contributors_aliases a
		SET cntrb_id = $1::uuid,
		    canonical_email = COALESCE(
		        NULLIF((SELECT cntrb_canonical FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid), ''),
		        $2),
		    tool_source = $3,
		    data_source = $4,
		    data_collection_date = NOW()
		FROM aveloxis_data.contributors dead
		WHERE a.alias_email = $2
		  AND dead.cntrb_id = a.cntrb_id
		  AND COALESCE(dead.cntrb_deleted, 0) <> 0`,
		Reason: "the alias repair, as PostgresStore.EnsureContributorAlias sends it on the pool: here in the caller's transaction (CreateEmailOnlyContributor)"},
	{Table: "aveloxis_data.contributors", Column: "cntrb_canonical", Kind: sqlscan.KindAssign, File: "internal/db/commit_resolver_store.go", Decl: "PostgresStore.SetContributorCanonical",
		Fragment: `$2`,
		Statement: `WITH target AS (
			SELECT COALESCE(cntrb_deleted, 0) <> 0 AS dead
			FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid
		), written AS (
			UPDATE aveloxis_data.contributors
			SET cntrb_canonical = $2
			WHERE cntrb_id = $1::uuid
			  AND (cntrb_canonical IS NULL OR length(cntrb_canonical) < 2)
			  AND COALESCE(cntrb_deleted, 0) = 0
			RETURNING 1
		)
		SELECT COALESCE((SELECT dead FROM target), false) AND NOT EXISTS (SELECT 1 FROM written)`,
		Reason: "a fill: the WHERE (pinned here) limits it to a stored value that is NULL or shorter than two characters, which no address is, on a live row (review 34, R34-5); the guard is not one of the forms read"},
	{Table: "aveloxis_data.contributors", Column: "cntrb_email", Kind: sqlscan.KindAssign, File: "internal/db/contributor_search_resolve.go", Decl: "PostgresStore.LinkContributorToGitHubUser",
		Fragment: `COALESCE(NULLIF(w.cntrb_email, ''),     l.cntrb_email)`,
		Statement: `UPDATE aveloxis_data.contributors AS w
        				SET cntrb_email     = COALESCE(NULLIF(w.cntrb_email, ''),     l.cntrb_email),
        				    cntrb_canonical = COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical),
        				    cntrb_company   = COALESCE(NULLIF(w.cntrb_company, ''),   l.cntrb_company),
        				    cntrb_location  = COALESCE(NULLIF(w.cntrb_location, ''),  l.cntrb_location),
        				    cntrb_full_name = COALESCE(NULLIF(w.cntrb_full_name, ''), l.cntrb_full_name)
        				FROM aveloxis_data.contributors AS l
        				WHERE w.cntrb_id = $1::uuid AND l.cntrb_id = $2::uuid`,
		Reason: "a merge of two rows of one person: the winner's value is kept and only an empty one is filled from the loser's (winner first), in the transaction that re-points the loser's aliases to the winner (operator 2026-11-21: merge statements are fill-only; another row of the table is not an incoming value, so the statement is pinned here)"},
	{Table: "aveloxis_data.contributors", Column: "cntrb_canonical", Kind: sqlscan.KindAssign, File: "internal/db/contributor_search_resolve.go", Decl: "PostgresStore.LinkContributorToGitHubUser",
		Fragment: `COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical)`,
		Statement: `UPDATE aveloxis_data.contributors AS w
        				SET cntrb_email     = COALESCE(NULLIF(w.cntrb_email, ''),     l.cntrb_email),
        				    cntrb_canonical = COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical),
        				    cntrb_company   = COALESCE(NULLIF(w.cntrb_company, ''),   l.cntrb_company),
        				    cntrb_location  = COALESCE(NULLIF(w.cntrb_location, ''),  l.cntrb_location),
        				    cntrb_full_name = COALESCE(NULLIF(w.cntrb_full_name, ''), l.cntrb_full_name)
        				FROM aveloxis_data.contributors AS l
        				WHERE w.cntrb_id = $1::uuid AND l.cntrb_id = $2::uuid`,
		Reason: "a merge of two rows of one person: the winner's value is kept and only an empty one is filled from the loser's (winner first), in the transaction that re-points the loser's aliases to the winner (operator 2026-11-21: merge statements are fill-only; another row of the table is not an incoming value, so the statement is pinned here)"},
	{Table: "aveloxis_data.contributors", Column: "gh_login", Kind: sqlscan.KindAssign, File: "internal/db/contributor_search_resolve.go", Decl: "PostgresStore.LinkContributorToGitHubUser",
		Fragment: `COALESCE(NULLIF(gh_login, ''), $3)`,
		Statement: `UPDATE aveloxis_data.contributors
        			SET gh_user_id = COALESCE(gh_user_id, $2),
        			    gh_login = COALESCE(NULLIF(gh_login, ''), $3),
        			    cntrb_last_search_attempted_at = NOW(),
        			    data_collection_date = NOW()
        			WHERE cntrb_id = $1::uuid`,
		Reason: "R11: search-resolve is a lower-confidence source and never modifies identity; it fills an empty gh_login and leaves an established one (operator 2026-11-21: deliberate, not to be changed)"},
	{Table: "aveloxis_data.contributors", Column: "cntrb_email", Kind: sqlscan.KindAssign, File: "internal/db/contributor_search_resolve.go", Decl: "PostgresStore.RenameContributorGhLogin",
		Fragment: `COALESCE(NULLIF(w.cntrb_email, ''),     l.cntrb_email)`,
		Statement: `UPDATE aveloxis_data.contributors AS w
				SET cntrb_email     = COALESCE(NULLIF(w.cntrb_email, ''),     l.cntrb_email),
				    cntrb_canonical = COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical),
				    cntrb_company   = COALESCE(NULLIF(w.cntrb_company, ''),   l.cntrb_company),
				    cntrb_location  = COALESCE(NULLIF(w.cntrb_location, ''),  l.cntrb_location),
				    cntrb_full_name = COALESCE(NULLIF(w.cntrb_full_name, ''), l.cntrb_full_name)
				FROM aveloxis_data.contributors AS l
				WHERE w.cntrb_id = $1::uuid AND l.cntrb_id = $2::uuid`,
		Reason: "a merge of two rows of one person: the winner's value is kept and only an empty one is filled from the loser's (winner first), in the transaction that re-points the loser's aliases to the winner (operator 2026-11-21: merge statements are fill-only; another row of the table is not an incoming value, so the statement is pinned here)"},
	{Table: "aveloxis_data.contributors", Column: "cntrb_canonical", Kind: sqlscan.KindAssign, File: "internal/db/contributor_search_resolve.go", Decl: "PostgresStore.RenameContributorGhLogin",
		Fragment: `COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical)`,
		Statement: `UPDATE aveloxis_data.contributors AS w
				SET cntrb_email     = COALESCE(NULLIF(w.cntrb_email, ''),     l.cntrb_email),
				    cntrb_canonical = COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical),
				    cntrb_company   = COALESCE(NULLIF(w.cntrb_company, ''),   l.cntrb_company),
				    cntrb_location  = COALESCE(NULLIF(w.cntrb_location, ''),  l.cntrb_location),
				    cntrb_full_name = COALESCE(NULLIF(w.cntrb_full_name, ''), l.cntrb_full_name)
				FROM aveloxis_data.contributors AS l
				WHERE w.cntrb_id = $1::uuid AND l.cntrb_id = $2::uuid`,
		Reason: "a merge of two rows of one person: the winner's value is kept and only an empty one is filled from the loser's (winner first), in the transaction that re-points the loser's aliases to the winner (operator 2026-11-21: merge statements are fill-only; another row of the table is not an incoming value, so the statement is pinned here)"},
	{Table: "aveloxis_data.contributors", Column: "cntrb_canonical", Kind: sqlscan.KindAssign, File: "internal/db/migrate.go", Decl: "migrateStage9DataQuality",
		Fragment: `sub.alias_email`,
		Statement: `UPDATE aveloxis_data.contributors c
		    SET cntrb_canonical = sub.alias_email
		   FROM (
		       SELECT cntrb_id, MIN(alias_email) AS alias_email
		         FROM aveloxis_data.contributors_aliases
		        WHERE COALESCE(alias_email, '') != ''
		        GROUP BY cntrb_id
		   ) sub
		  WHERE c.cntrb_id = sub.cntrb_id
		    AND COALESCE(c.cntrb_canonical, '') = ''
		    AND COALESCE(c.cntrb_deleted, 0) = 0`,
		Reason: "the v0.25.6 ledgered one-shot backfill: fills an EMPTY canonical (the WHERE, pinned here) from the contributor's own alias rows"},
	{Table: "aveloxis_data.contributors", Column: "gh_login", Kind: sqlscan.KindAssign, File: "internal/db/postgres.go", Decl: "backfillDenormalizedIdentity",
		Fragment: `CASE WHEN gh_user_id IS NULL THEN $3 ELSE COALESCE(NULLIF(gh_login,''), $3) END`,
		Statement: `WITH obs AS (SELECT $19::smallint AS platform_id, $20::bigint AS user_id, $21::smallint AS github, $22::smallint AS gitlab, $23::uuid AS det_id)
        			UPDATE aveloxis_data.contributors SET
        				gh_user_id = COALESCE(gh_user_id, $2),
        				gh_login = CASE WHEN gh_user_id IS NULL THEN $3 ELSE COALESCE(NULLIF(gh_login,''), $3) END,
        				gh_node_id = COALESCE(NULLIF(gh_node_id,''), $4),
        				gh_avatar_url = COALESCE(NULLIF(gh_avatar_url,''), $5),
        				gh_url = COALESCE(NULLIF(gh_url,''), $6),
        				gh_html_url = COALESCE(NULLIF(gh_html_url,''), $6),
        				gh_type = COALESCE(NULLIF(gh_type,''), $7),
        				gh_site_admin = COALESCE(NULLIF(gh_site_admin,''), $8),
        				gh_gravatar_id = COALESCE(NULLIF(gh_gravatar_id,''), $9),
        				gh_followers_url = COALESCE(NULLIF(gh_followers_url,''), $10),
        				gh_following_url = COALESCE(NULLIF(gh_following_url,''), $11),
        				gh_gists_url = COALESCE(NULLIF(gh_gists_url,''), $12),
        				gh_starred_url = COALESCE(NULLIF(gh_starred_url,''), $13),
        				gh_subscriptions_url = COALESCE(NULLIF(gh_subscriptions_url,''), $14),
        				gh_organizations_url = COALESCE(NULLIF(gh_organizations_url,''), $15),
        				gh_repos_url = COALESCE(NULLIF(gh_repos_url,''), $16),
        				gh_events_url = COALESCE(NULLIF(gh_events_url,''), $17),
        				gh_received_events_url = COALESCE(NULLIF(gh_received_events_url,''), $18)
        			WHERE cntrb_id = $1::uuid
        			  AND EXISTS (SELECT 1 FROM obs, aveloxis_data.contributor_identities oi
        		        WHERE oi.cntrb_id = contributors.cntrb_id AND oi.platform_id = obs.platform_id AND oi.platform_user_id = obs.user_id
        		          AND oi.platform_user_id > 0)
        			  AND (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs)`,
		Reason: "the mirror of an identity row onto the contributor's row fills an empty login only: in the batch upsert a rename reaches gh_login by renameRecoveryUpdateSQL, with its history row, and this statement must not undo it with the login of an older identity; the login is SET, not filled, only when the number beside it is being filled from empty in this statement (a stored login with no number is a login nothing vouched for). Its WHERE (pinned here) writes only the row the identity belongs to and only when the mirror is that account's to write (forge_user.go)"},
	{Table: "aveloxis_data.contributors", Column: "gh_login", Kind: sqlscan.KindAssign, File: "internal/db/postgres.go", Decl: "relabelRenamed",
		Fragment: `CASE WHEN (SELECT obs.platform_id = obs.github FROM obs) AND (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $2 ELSE gh_login END`,
		Statement: `WITH obs AS (SELECT $9::smallint AS platform_id, $10::bigint AS user_id, $11::text AS address,
        	                    $12::text AS login, $13::smallint AS github, $14::smallint AS gitlab,
        	                    $15::uuid AS det_id)
        	UPDATE aveloxis_data.contributors
        	SET gh_login        = CASE WHEN (SELECT obs.platform_id = obs.github FROM obs) AND (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $2 ELSE gh_login END,
        	    gl_username     = CASE WHEN (SELECT (obs.platform_id = 2 OR obs.platform_id BETWEEN 100 AND 199) FROM obs) AND (SELECT obs.platform_id = obs.gitlab OR COALESCE(contributors.gl_id, 0) <= 0 FROM obs) AND (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $2 ELSE gl_username END,
        	    cntrb_email     = COALESCE(NULLIF(cntrb_email, ''),     $3),
        	    cntrb_full_name = COALESCE(NULLIF(cntrb_full_name, ''), $4),
        	    cntrb_company   = COALESCE(NULLIF(cntrb_company, ''),   $5),
        	    cntrb_location  = COALESCE(NULLIF(cntrb_location, ''),  $6),
        	    cntrb_canonical = COALESCE(NULLIF(cntrb_canonical, ''), $7),
        	    tool_version    = $8,
        	    data_collection_date = NOW()
        	WHERE cntrb_id = $1::uuid
        	RETURNING
        		CASE WHEN (SELECT obs.address <> ''
        		                  AND LOWER(obs.address) <> LOWER(BTRIM(COALESCE(contributors.cntrb_email, '')))
        		                  AND COALESCE(contributors.cntrb_deleted, 0) = 0
        		                  AND contributors.cntrb_id = obs.det_id
        		                  AND EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities oi
        		                              WHERE oi.platform_id = obs.platform_id AND oi.platform_user_id = obs.user_id
        		                                AND oi.platform_user_id > 0 AND oi.cntrb_id = contributors.cntrb_id)
        		           FROM obs)
        		     THEN COALESCE(
        		          (SELECT ARRAY[h.cntrb_id::text, h.deleted::text, h.exact::text]
        		           FROM (SELECT a.cntrb_id, COALESCE(o.cntrb_deleted, 0) AS deleted,
        		                        (a.alias_email = (SELECT obs.address FROM obs)) AS exact
        		                 FROM aveloxis_data.contributors_aliases a
        		                 JOIN aveloxis_data.contributors o ON o.cntrb_id = a.cntrb_id
        		                 WHERE LOWER(a.alias_email) = (SELECT LOWER(obs.address) FROM obs)
        		                 UNION ALL
        		                 SELECT e.cntrb_id, 0, FALSE
        		                 FROM aveloxis_data.contributors e
        		                 WHERE LOWER(e.cntrb_email) = (SELECT LOWER(obs.address) FROM obs)
        		                   AND COALESCE(e.cntrb_deleted, 0) = 0
        		                   AND e.cntrb_id <> contributors.cntrb_id) h
        		           ORDER BY (h.cntrb_id = contributors.cntrb_id) DESC, h.deleted, h.exact DESC, h.cntrb_id
        		           LIMIT 1),
        		          ARRAY['', '', ''])
        		END,
        		ARRAY(SELECT DISTINCT stored.login
        		      FROM obs
        		      JOIN aveloxis_data.contributor_identities i
        		        ON i.platform_id = obs.platform_id AND i.platform_user_id = obs.user_id AND i.platform_user_id > 0
        		      JOIN aveloxis_data.contributors ic ON ic.cntrb_id = i.cntrb_id AND COALESCE(ic.cntrb_deleted, 0) = 0
        		                                        AND ic.cntrb_id = obs.det_id
        		      CROSS JOIN LATERAL (VALUES
        		          (i.login),
        		          (CASE WHEN obs.platform_id = obs.github AND ic.gh_user_id = obs.user_id THEN ic.gh_login
        		                WHEN obs.platform_id = obs.gitlab AND ic.gl_id = obs.user_id THEN ic.gl_username END)
        		      ) AS stored(login)
        		      WHERE BTRIM(obs.login) <> ''
        		        AND COALESCE(stored.login, '') <> ''
        		        AND stored.login <> obs.login
        		        AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributor_login_history h
        		                        WHERE h.cntrb_id = i.cntrb_id AND h.platform_id = i.platform_id AND h.login = stored.login))`,
		Reason: "the batch's rename relabel refreshes gh_login with the observed login ONLY for an observation of a GitHub user whose account the row's mirror describes (mirrorIsOfObservedForgeUserSQL, forge_user.go), and keeps the stored login otherwise: a row has one mirror and may carry a second account's identity row, and a GitLab rename goes to gl_username. Until this rule the statement set gh_login for any forge and any account that reached the row"},
	{Table: "aveloxis_data.contributors", Column: "gh_user_id", Kind: sqlscan.KindAssign, File: "internal/db/commit_resolver_store.go", Decl: "PostgresStore.UpsertContributorFull",
		Fragment: `COALESCE(gh_user_id, CASE WHEN (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $3::bigint END)`,
		Statement: `WITH obs AS (SELECT $5::smallint AS platform_id, $6::bigint AS user_id, $7::text AS address,
        			                    $8::text AS login, $9::smallint AS github, $10::smallint AS gitlab,
        			                    $11::uuid AS det_id)
        			UPDATE aveloxis_data.contributors
        			SET gh_login = CASE WHEN (SELECT obs.user_id IS NULL FROM obs) OR (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $2 ELSE gh_login END,
        			    gh_user_id = COALESCE(gh_user_id, CASE WHEN (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $3::bigint END),
        			    cntrb_canonical = COALESCE(NULLIF(cntrb_canonical,''), $4),
        			    data_collection_date = NOW()
        			WHERE cntrb_id = $1::uuid`,
		Reason: "the commit resolver's write to the row its account lives on fills an EMPTY gh_user_id (stored first, COALESCE) and only when the row's mirror is that account's to write (mirrorIsOfObservedForgeUserSQL, forge_user.go): a row may carry a second account's identity row and has one mirror. The fill value is a CASE over that condition, which the fill-only reader does not read as an incoming value, so the statement is pinned here"},
	{Table: "aveloxis_data.contributors", Column: "gh_login", Kind: sqlscan.KindAssign, File: "internal/db/contributors.go", Decl: "ContributorResolver.Resolve",
		Fragment: `CASE WHEN contributors.gh_user_id IS NULL AND EXCLUDED.gh_user_id IS NOT NULL
        					                THEN EXCLUDED.gh_login ELSE contributors.gh_login END`,
		Statement: `INSERT INTO aveloxis_data.contributors
        					(cntrb_id, cntrb_login, cntrb_email, cntrb_full_name, cntrb_created_at,
        					 gh_login, gh_user_id, gl_username, gl_id)
        				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        				ON CONFLICT (cntrb_id) DO UPDATE SET
        					cntrb_login = COALESCE(NULLIF(contributors.cntrb_login,''), EXCLUDED.cntrb_login),
        					cntrb_email = COALESCE(NULLIF(contributors.cntrb_email,''), EXCLUDED.cntrb_email),
        					cntrb_full_name = COALESCE(NULLIF(EXCLUDED.cntrb_full_name,''), contributors.cntrb_full_name),
        					gh_user_id = COALESCE(contributors.gh_user_id, EXCLUDED.gh_user_id),
        					gh_login = CASE WHEN contributors.gh_user_id IS NULL AND EXCLUDED.gh_user_id IS NOT NULL
        					                THEN EXCLUDED.gh_login ELSE contributors.gh_login END,
        					gl_id = COALESCE(contributors.gl_id, EXCLUDED.gl_id),
        					gl_username = CASE WHEN contributors.gl_id IS NULL AND EXCLUDED.gl_id IS NOT NULL
        					                   THEN EXCLUDED.gl_username ELSE contributors.gl_username END,
        					data_collection_date = NOW()
        				RETURNING cntrb_id::text, (xmax = 0)`,
		Reason: "the resolver's insert of a numbered forge user, in the arm that meets a row already at that user's derived id: the login is set together with an EMPTY mirror number being filled (the row is that account's by its id, and a stored login with no number beside it is a login nothing vouched for), and kept when the number is already there"},
	{Table: "aveloxis_data.contributors", Column: "gh_login", Kind: sqlscan.KindAssign, File: "internal/db/commit_resolver_store.go", Decl: "PostgresStore.UpsertContributorFull",
		Fragment: `COALESCE(NULLIF(EXCLUDED.gh_login,''), contributors.gh_login)`,
		Statement: `INSERT INTO aveloxis_data.contributors
        					(cntrb_id, cntrb_login, gh_login, gh_user_id, cntrb_canonical,
        					 tool_source, data_source, data_collection_date)
        				VALUES ($1::uuid, $5, $2, $3, $4,
        					'aveloxis-commit-resolver', 'GitHub API', NOW())
        				ON CONFLICT (cntrb_id) DO UPDATE SET
        					gh_login = COALESCE(NULLIF(EXCLUDED.gh_login,''), contributors.gh_login),
        					cntrb_login = COALESCE(NULLIF(contributors.cntrb_login,''), EXCLUDED.cntrb_login),
        					gh_user_id = COALESCE(contributors.gh_user_id, EXCLUDED.gh_user_id)
        				RETURNING (xmax = 0)`,
		Reason: "the commit resolver's insert, in the arm that lost a race to the same deterministic cntrb_id: the login it resolved replaces the stored one, and an empty one never clears the mirror (the latest observed login wins; an empty value is no observation)"},
	{Table: "aveloxis_data.contributors", Column: "cntrb_canonical", Kind: sqlscan.KindAssign, File: "internal/db/postgres.go", Decl: "PostgresStore.upsertOneContributor",
		Fragment: `COALESCE(NULLIF(EXCLUDED.cntrb_canonical, ''), contributors.cntrb_canonical)`,
		Statement: `WITH obs AS (SELECT $10::smallint AS platform_id, $11::bigint AS user_id, $12::text AS address,
        		                    $13::text AS login, $14::smallint AS github, $15::smallint AS gitlab,
        		                    $16::uuid AS det_id)
        		INSERT INTO aveloxis_data.contributors
        			(cntrb_id, cntrb_login, cntrb_email, cntrb_full_name,
        			 cntrb_company, cntrb_location, cntrb_canonical, cntrb_created_at,
        			 tool_source, tool_version, data_source)
        		VALUES (COALESCE($1::uuid, gen_random_uuid()),
        		        $2,$3,$4,$5,$6,$7,$8,'aveloxis',$9,'GitHub API')
        		ON CONFLICT (cntrb_login) WHERE cntrb_login != '' DO UPDATE SET
        			cntrb_email = COALESCE(NULLIF(contributors.cntrb_email, ''), EXCLUDED.cntrb_email),
        			cntrb_full_name = COALESCE(NULLIF(EXCLUDED.cntrb_full_name, ''), contributors.cntrb_full_name),
        			cntrb_company = COALESCE(NULLIF(EXCLUDED.cntrb_company, ''), contributors.cntrb_company),
        			cntrb_location = COALESCE(NULLIF(EXCLUDED.cntrb_location, ''), contributors.cntrb_location),
        			cntrb_canonical = COALESCE(NULLIF(EXCLUDED.cntrb_canonical, ''), contributors.cntrb_canonical),
        			cntrb_created_at = COALESCE(contributors.cntrb_created_at, EXCLUDED.cntrb_created_at),
        			tool_version = EXCLUDED.tool_version,
        			data_collection_date = NOW()
        		WHERE $11::bigint IS NULL
        		   OR (contributors.cntrb_id = $17::uuid
        		       AND (contributors.cntrb_id = $1::uuid OR COALESCE(contributors.cntrb_deleted, 0) = 0))
        		RETURNING cntrb_id, (xmax = 0),
        		CASE WHEN (SELECT obs.address <> ''
        		                  AND LOWER(obs.address) <> LOWER(BTRIM(COALESCE(contributors.cntrb_email, '')))
        		                  AND COALESCE(contributors.cntrb_deleted, 0) = 0
        		                  AND contributors.cntrb_id = obs.det_id
        		                  AND EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities oi
        		                              WHERE oi.platform_id = obs.platform_id AND oi.platform_user_id = obs.user_id
        		                                AND oi.platform_user_id > 0 AND oi.cntrb_id = contributors.cntrb_id)
        		           FROM obs)
        		     THEN COALESCE(
        		          (SELECT ARRAY[h.cntrb_id::text, h.deleted::text, h.exact::text]
        		           FROM (SELECT a.cntrb_id, COALESCE(o.cntrb_deleted, 0) AS deleted,
        		                        (a.alias_email = (SELECT obs.address FROM obs)) AS exact
        		                 FROM aveloxis_data.contributors_aliases a
        		                 JOIN aveloxis_data.contributors o ON o.cntrb_id = a.cntrb_id
        		                 WHERE LOWER(a.alias_email) = (SELECT LOWER(obs.address) FROM obs)
        		                 UNION ALL
        		                 SELECT e.cntrb_id, 0, FALSE
        		                 FROM aveloxis_data.contributors e
        		                 WHERE LOWER(e.cntrb_email) = (SELECT LOWER(obs.address) FROM obs)
        		                   AND COALESCE(e.cntrb_deleted, 0) = 0
        		                   AND e.cntrb_id <> contributors.cntrb_id) h
        		           ORDER BY (h.cntrb_id = contributors.cntrb_id) DESC, h.deleted, h.exact DESC, h.cntrb_id
        		           LIMIT 1),
        		          ARRAY['', '', ''])
        		END,
        		ARRAY(SELECT DISTINCT stored.login
        		      FROM obs
        		      JOIN aveloxis_data.contributor_identities i
        		        ON i.platform_id = obs.platform_id AND i.platform_user_id = obs.user_id AND i.platform_user_id > 0
        		      JOIN aveloxis_data.contributors ic ON ic.cntrb_id = i.cntrb_id AND COALESCE(ic.cntrb_deleted, 0) = 0
        		                                        AND ic.cntrb_id = obs.det_id
        		      CROSS JOIN LATERAL (VALUES
        		          (i.login),
        		          (CASE WHEN obs.platform_id = obs.github AND ic.gh_user_id = obs.user_id THEN ic.gh_login
        		                WHEN obs.platform_id = obs.gitlab AND ic.gl_id = obs.user_id THEN ic.gl_username END)
        		      ) AS stored(login)
        		      WHERE BTRIM(obs.login) <> ''
        		        AND COALESCE(stored.login, '') <> ''
        		        AND stored.login <> obs.login
        		        AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributor_login_history h
        		                        WHERE h.cntrb_id = i.cntrb_id AND h.platform_id = i.platform_id AND h.login = stored.login))`,
		Reason: "the batch upsert's lean INSERT, the statement of the common path: cntrb_canonical incoming first, as in the rule-carrying INSERT beside it and in every release to 0.29.215 (0.29.218, review round 11, C11-1): the profile enrichment brings the forge's public address as Canonical and takes the place of a commit address. Its conflict arm writes only the row the batch's probe found as the forge user's home (the guard on cntrb_id), or, for an entry with no number, the row of its login"},
	{Table: "aveloxis_data.contributors", Column: "gh_login", Kind: sqlscan.KindAssign, File: "internal/db/postgres.go", Decl: "fillProvenMirror",
		Fragment: `CASE WHEN gh_user_id IS NULL THEN $3 ELSE COALESCE(NULLIF(gh_login,''), $3) END`,
		Statement: `UPDATE aveloxis_data.contributors SET
        				gh_user_id = COALESCE(gh_user_id, $2),
        				gh_login = CASE WHEN gh_user_id IS NULL THEN $3 ELSE COALESCE(NULLIF(gh_login,''), $3) END,
        				gh_node_id = COALESCE(NULLIF(gh_node_id,''), $4),
        				gh_avatar_url = COALESCE(NULLIF(gh_avatar_url,''), $5),
        				gh_url = COALESCE(NULLIF(gh_url,''), $6),
        				gh_html_url = COALESCE(NULLIF(gh_html_url,''), $6),
        				gh_type = COALESCE(NULLIF(gh_type,''), $7),
        				gh_site_admin = COALESCE(NULLIF(gh_site_admin,''), $8),
        				gh_gravatar_id = COALESCE(NULLIF(gh_gravatar_id,''), $9),
        				gh_followers_url = COALESCE(NULLIF(gh_followers_url,''), $10),
        				gh_following_url = COALESCE(NULLIF(gh_following_url,''), $11),
        				gh_gists_url = COALESCE(NULLIF(gh_gists_url,''), $12),
        				gh_starred_url = COALESCE(NULLIF(gh_starred_url,''), $13),
        				gh_subscriptions_url = COALESCE(NULLIF(gh_subscriptions_url,''), $14),
        				gh_organizations_url = COALESCE(NULLIF(gh_organizations_url,''), $15),
        				gh_repos_url = COALESCE(NULLIF(gh_repos_url,''), $16),
        				gh_events_url = COALESCE(NULLIF(gh_events_url,''), $17),
        				gh_received_events_url = COALESCE(NULLIF(gh_received_events_url,''), $18)
        			WHERE cntrb_id = $1::uuid
        			  AND (COALESCE(gh_user_id, 0) <= 0 OR gh_user_id = $2)`,
		Reason: "the mirror of an identity row onto the contributor's row, for a row whose mirror the batch already knows to be the forge user's to write (it made the row, or its probe answered for it): fills an empty login only, and SETS the login only when the number beside it is being filled from empty in this statement, exactly as backfillDenormalizedIdentity's statement does; a rename reaches gh_login by the relabel. Its WHERE refuses a mirror that holds another number (gitHubMirrorEmptyOrOfArg2SQL). It is the lean statement of the common path (\"The lean guards\", forge_user.go)."},
	{Table: "aveloxis_data.contributors", Column: "gl_username", Kind: sqlscan.KindAssign, File: "internal/db/contributors.go", Decl: "ContributorResolver.Resolve",
		Fragment: `CASE WHEN contributors.gl_id IS NULL AND EXCLUDED.gl_id IS NOT NULL
        					                   THEN EXCLUDED.gl_username ELSE contributors.gl_username END`,
		Statement: `INSERT INTO aveloxis_data.contributors
        					(cntrb_id, cntrb_login, cntrb_email, cntrb_full_name, cntrb_created_at,
        					 gh_login, gh_user_id, gl_username, gl_id)
        				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        				ON CONFLICT (cntrb_id) DO UPDATE SET
        					cntrb_login = COALESCE(NULLIF(contributors.cntrb_login,''), EXCLUDED.cntrb_login),
        					cntrb_email = COALESCE(NULLIF(contributors.cntrb_email,''), EXCLUDED.cntrb_email),
        					cntrb_full_name = COALESCE(NULLIF(EXCLUDED.cntrb_full_name,''), contributors.cntrb_full_name),
        					gh_user_id = COALESCE(contributors.gh_user_id, EXCLUDED.gh_user_id),
        					gh_login = CASE WHEN contributors.gh_user_id IS NULL AND EXCLUDED.gh_user_id IS NOT NULL
        					                THEN EXCLUDED.gh_login ELSE contributors.gh_login END,
        					gl_id = COALESCE(contributors.gl_id, EXCLUDED.gl_id),
        					gl_username = CASE WHEN contributors.gl_id IS NULL AND EXCLUDED.gl_id IS NOT NULL
        					                   THEN EXCLUDED.gl_username ELSE contributors.gl_username END,
        					data_collection_date = NOW()
        				RETURNING cntrb_id::text, (xmax = 0)`,
		Reason: "the resolver's insert of a numbered forge user, in the arm that meets a row already at that user's derived id: the username is set together with an EMPTY gl_id being filled (the row is that account's by its id), and kept when the number is already there; the GitLab twin of the gh_login exception of this statement"},
	{Table: "aveloxis_data.contributors", Column: "gl_username", Kind: sqlscan.KindAssign, File: "internal/db/postgres.go", Decl: "backfillDenormalizedIdentity",
		Fragment: `CASE WHEN gl_id IS NULL THEN $3 ELSE COALESCE(NULLIF(gl_username,''), $3) END`,
		Statement: `WITH obs AS (SELECT $8::smallint AS platform_id, $9::bigint AS user_id, $10::smallint AS github, $11::smallint AS gitlab, $12::uuid AS det_id)
        			UPDATE aveloxis_data.contributors SET
        				gl_id = COALESCE(gl_id, $2),
        				gl_username = CASE WHEN gl_id IS NULL THEN $3 ELSE COALESCE(NULLIF(gl_username,''), $3) END,
        				gl_avatar_url = COALESCE(NULLIF(gl_avatar_url,''), $4),
        				gl_web_url = COALESCE(NULLIF(gl_web_url,''), $5),
        				gl_full_name = COALESCE(NULLIF(gl_full_name,''), $6),
        				gl_state = COALESCE(NULLIF(gl_state,''), $7)
        			WHERE cntrb_id = $1::uuid
        			  AND EXISTS (SELECT 1 FROM obs, aveloxis_data.contributor_identities oi
        		        WHERE oi.cntrb_id = contributors.cntrb_id AND oi.platform_id = obs.platform_id AND oi.platform_user_id = obs.user_id
        		          AND oi.platform_user_id > 0)
        			  AND (SELECT obs.platform_id = obs.gitlab OR COALESCE(contributors.gl_id, 0) <= 0 FROM obs)
        			  AND (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs)`,
		Reason: "the mirror of a GitLab identity row onto the contributor's row fills an empty username only (a rename reaches gl_username by the relabel, with its history row), and SETS it only when gl_id is being filled from empty in this statement: a stored username with no number beside it is one nothing vouched for. Its WHERE writes only the row the identity row belongs to, only when the mirror is that account's (ownsObservedForgeUserSQL, mirrorIsOfObservedForgeUserSQL), and, for a GitLab server other than 2, only on a row whose gl_id holds no number (gitLabMirrorOpenToObservedServerSQL): a server-2 account's username is kept, and a row with no server-2 account shows the most recently observed GitLab username (review round 1 of 0.29.296, A1)"},
	{Table: "aveloxis_data.contributors", Column: "gl_username", Kind: sqlscan.KindAssign, File: "internal/db/postgres.go", Decl: "fillProvenMirror",
		Fragment: `CASE WHEN gl_id IS NULL THEN $3 ELSE COALESCE(NULLIF(gl_username,''), $3) END`,
		Statement: `UPDATE aveloxis_data.contributors SET
        				gl_id = COALESCE(gl_id, $2),
        				gl_username = CASE WHEN gl_id IS NULL THEN $3 ELSE COALESCE(NULLIF(gl_username,''), $3) END,
        				gl_avatar_url = COALESCE(NULLIF(gl_avatar_url,''), $4),
        				gl_web_url = COALESCE(NULLIF(gl_web_url,''), $5),
        				gl_full_name = COALESCE(NULLIF(gl_full_name,''), $6),
        				gl_state = COALESCE(NULLIF(gl_state,''), $7)
        			WHERE cntrb_id = $1::uuid
        			  AND (COALESCE(gl_id, 0) <= 0 OR gl_id = $2)`,
		Reason: "the GitLab twin of the proven GitHub mirror fill: fills an empty username only, and SETS it only when gl_id is being filled from empty in this statement; a rename reaches gl_username by the relabel. Its WHERE refuses a mirror that holds another number (gitLabMirrorEmptyOrOfArg2SQL). It is the lean statement of the common path (\"The lean guards\", forge_user.go)."},
	{Table: "aveloxis_data.contributors", Column: "gl_username", Kind: sqlscan.KindAssign, File: "internal/db/postgres.go", Decl: "relabelRenamed",
		Fragment: `CASE WHEN (SELECT (obs.platform_id = 2 OR obs.platform_id BETWEEN 100 AND 199) FROM obs) AND (SELECT obs.platform_id = obs.gitlab OR COALESCE(contributors.gl_id, 0) <= 0 FROM obs) AND (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $2 ELSE gl_username END`,
		Statement: `WITH obs AS (SELECT $9::smallint AS platform_id, $10::bigint AS user_id, $11::text AS address,
        	                    $12::text AS login, $13::smallint AS github, $14::smallint AS gitlab,
        	                    $15::uuid AS det_id)
        	UPDATE aveloxis_data.contributors
        	SET gh_login        = CASE WHEN (SELECT obs.platform_id = obs.github FROM obs) AND (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $2 ELSE gh_login END,
        	    gl_username     = CASE WHEN (SELECT (obs.platform_id = 2 OR obs.platform_id BETWEEN 100 AND 199) FROM obs) AND (SELECT obs.platform_id = obs.gitlab OR COALESCE(contributors.gl_id, 0) <= 0 FROM obs) AND (SELECT CASE
        		            WHEN obs.user_id IS NULL THEN FALSE
        		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
        		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
        		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
        		            ELSE NOT (SELECT nums.differing FROM obs, LATERAL (SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
        		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
        		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
        		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
        		       WHERE contributors.gh_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
        		       WHERE contributors.gl_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
        		       FROM aveloxis_data.contributor_identities di
        		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
        		       UNION ALL
        		       SELECT (obs.platform_id = ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int),
        		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE -1 END
        		       WHERE right(contributors.cntrb_id::text, 15) IN ('00-000000000000', '00-000000000001') AND (('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int IN (1, 2) OR ('x' || left(contributors.cntrb_id::text, 2))::bit(8)::int BETWEEN 100 AND 199)) n) nums)
        		        END
        		 FROM obs) THEN $2 ELSE gl_username END,
        	    cntrb_email     = COALESCE(NULLIF(cntrb_email, ''),     $3),
        	    cntrb_full_name = COALESCE(NULLIF(cntrb_full_name, ''), $4),
        	    cntrb_company   = COALESCE(NULLIF(cntrb_company, ''),   $5),
        	    cntrb_location  = COALESCE(NULLIF(cntrb_location, ''),  $6),
        	    cntrb_canonical = COALESCE(NULLIF(cntrb_canonical, ''), $7),
        	    tool_version    = $8,
        	    data_collection_date = NOW()
        	WHERE cntrb_id = $1::uuid
        	RETURNING
        		CASE WHEN (SELECT obs.address <> ''
        		                  AND LOWER(obs.address) <> LOWER(BTRIM(COALESCE(contributors.cntrb_email, '')))
        		                  AND COALESCE(contributors.cntrb_deleted, 0) = 0
        		                  AND contributors.cntrb_id = obs.det_id
        		                  AND EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities oi
        		                              WHERE oi.platform_id = obs.platform_id AND oi.platform_user_id = obs.user_id
        		                                AND oi.platform_user_id > 0 AND oi.cntrb_id = contributors.cntrb_id)
        		           FROM obs)
        		     THEN COALESCE(
        		          (SELECT ARRAY[h.cntrb_id::text, h.deleted::text, h.exact::text]
        		           FROM (SELECT a.cntrb_id, COALESCE(o.cntrb_deleted, 0) AS deleted,
        		                        (a.alias_email = (SELECT obs.address FROM obs)) AS exact
        		                 FROM aveloxis_data.contributors_aliases a
        		                 JOIN aveloxis_data.contributors o ON o.cntrb_id = a.cntrb_id
        		                 WHERE LOWER(a.alias_email) = (SELECT LOWER(obs.address) FROM obs)
        		                 UNION ALL
        		                 SELECT e.cntrb_id, 0, FALSE
        		                 FROM aveloxis_data.contributors e
        		                 WHERE LOWER(e.cntrb_email) = (SELECT LOWER(obs.address) FROM obs)
        		                   AND COALESCE(e.cntrb_deleted, 0) = 0
        		                   AND e.cntrb_id <> contributors.cntrb_id) h
        		           ORDER BY (h.cntrb_id = contributors.cntrb_id) DESC, h.deleted, h.exact DESC, h.cntrb_id
        		           LIMIT 1),
        		          ARRAY['', '', ''])
        		END,
        		ARRAY(SELECT DISTINCT stored.login
        		      FROM obs
        		      JOIN aveloxis_data.contributor_identities i
        		        ON i.platform_id = obs.platform_id AND i.platform_user_id = obs.user_id AND i.platform_user_id > 0
        		      JOIN aveloxis_data.contributors ic ON ic.cntrb_id = i.cntrb_id AND COALESCE(ic.cntrb_deleted, 0) = 0
        		                                        AND ic.cntrb_id = obs.det_id
        		      CROSS JOIN LATERAL (VALUES
        		          (i.login),
        		          (CASE WHEN obs.platform_id = obs.github AND ic.gh_user_id = obs.user_id THEN ic.gh_login
        		                WHEN obs.platform_id = obs.gitlab AND ic.gl_id = obs.user_id THEN ic.gl_username END)
        		      ) AS stored(login)
        		      WHERE BTRIM(obs.login) <> ''
        		        AND COALESCE(stored.login, '') <> ''
        		        AND stored.login <> obs.login
        		        AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributor_login_history h
        		                        WHERE h.cntrb_id = i.cntrb_id AND h.platform_id = i.platform_id AND h.login = stored.login))`,
		Reason: "the batch's relabel of a known contributor observed under another login: gl_username takes the observed login for an observation of GitLab whose account the row's mirror describes (observedOnGitLabSQL, mirrorIsOfObservedForgeUserSQL) and, for a GitLab server other than 2, only on a row whose gl_id holds no number (gitLabMirrorOpenToObservedServerSQL; review round 1 of 0.29.296, A1); it is kept otherwise: a GitHub rename does not reach it, a row that carries a second account's identity row keeps the username of the account it belongs to, and a server-2 account's username is kept, so a row with no server-2 account shows the most recently observed GitLab username. Until the login rules the relabel wrote every rename into gh_login, whatever the forge"},
	{Table: "aveloxis_data.contributors", Column: "gh_login", Kind: sqlscan.KindAssign, File: "internal/db/commit_resolver_store.go", Decl: "PostgresStore.UpsertContributorFull",
		Fragment: `CASE WHEN $2::bigint IS NULL OR (COALESCE(gh_user_id, 0) <= 0 OR gh_user_id = $2) THEN $3 ELSE gh_login END`,
		Statement: `UPDATE aveloxis_data.contributors
        		SET gh_login = CASE WHEN $2::bigint IS NULL OR (COALESCE(gh_user_id, 0) <= 0 OR gh_user_id = $2) THEN $3 ELSE gh_login END,
        		    gh_user_id = COALESCE(gh_user_id, $2),
        		    cntrb_canonical = COALESCE(NULLIF(cntrb_canonical,''), $4),
        		    data_collection_date = NOW()
        		WHERE cntrb_id = $1::uuid`,
		Reason: "the commit resolver's write to the row at the account's own derived id, and its write for a call with no number: gh_login is refreshed for a call with no number (a login alone, as before) or when the mirror number is empty or is this very number (gitHubMirrorEmptyOrOfArg2SQL, the lean guard of forge_user.go, which is the whole mirror rule for a row at the account's own id), and kept otherwise: a mirror that holds another number keeps its login. It is the lean statement of the common path (\"The lean guards\", forge_user.go)."},
	// Operator decision, 2026-11-19 (option 1 of three): the pre-1970 repair
	// (cleanupBadTimestamps, a ledgered migrate step) clears a stored
	// created_at / updated_at, which each column's policy forbids. The
	// exception holds only while the statement's own condition limits it to
	// a year before 1970, which no forge date has (the value is Go's zero
	// time, written by an old bug). The next collection then stores the
	// real date, which both policies allow over an empty value.
	{Table: "aveloxis_data.repos", Column: "created_at", Kind: sqlscan.KindAssign, File: "internal/db/migrate.go", Decl: "cleanupBadTimestamps", Fragment: "NULL",
		Statement: `UPDATE aveloxis_data.repos SET "created_at" = NULL WHERE "created_at" IS NOT NULL AND EXTRACT(YEAR FROM "created_at") < 1970`,
		Reason:    "one-time repair of a value that is not a date (year before 1970); the condition is in the statement and the whole statement is matched"},
	{Table: "aveloxis_data.repos", Column: "updated_at", Kind: sqlscan.KindAssign, File: "internal/db/migrate.go", Decl: "cleanupBadTimestamps", Fragment: "NULL",
		Statement: `UPDATE aveloxis_data.repos SET "updated_at" = NULL WHERE "updated_at" IS NOT NULL AND EXTRACT(YEAR FROM "updated_at") < 1970`,
		Reason:    "one-time repair of a value that is not a date (year before 1970); the condition is in the statement and the whole statement is matched"},
}, updateRepoMetadataExceptions...), goneClearExceptions()...)

// identityHealStatement is ContributorResolver.Resolve's step-2 heal, which
// two Exceptions above excuse (one per column it fills).
const identityHealStatement = `UPDATE aveloxis_data.contributor_identities
	SET node_id = COALESCE(NULLIF(node_id, ''), $3),
	user_type = COALESCE(NULLIF(user_type, ''), $4)
	WHERE platform_id = $1 AND platform_user_id = $2`

// updateRepoMetadataStatement is Phase 0's one statement
// (PostgresStore.UpdateRepoMetadata): the collection writer of four columns
// the identity upsert may not touch. v0.29.68 (follow-up 8): the three
// collection-side columns are InsertOnly for the identity upsert; these are
// their real writers.
const updateRepoMetadataStatement = `UPDATE aveloxis_data.repos
	SET repo_description = $2,
	primary_language = $3,
	languages        = $4::jsonb,
	repo_archived    = $5,
	forked_from      = $6,
	platform_repo_id = COALESCE(NULLIF(repos.platform_repo_id, ''), $7),
	created_at = COALESCE(repos.created_at, $8),
	data_changed_at = CASE WHEN repos.created_at IS NULL AND $8::timestamptz IS NOT NULL THEN NOW() ELSE repos.data_changed_at END,
	updated_at = GREATEST(COALESCE($9, repos.updated_at), COALESCE(repos.updated_at, $9)),
	data_collection_date = NOW()
	WHERE repo_id = $1
	RETURNING COALESCE(platform_repo_id, '')`

var updateRepoMetadataExceptions = []sqlscan.Exception{
	{Table: "aveloxis_data.repos", Column: "repo_description", Kind: sqlscan.KindAssign, File: "internal/db/repo_metadata.go", Decl: "PostgresStore.UpdateRepoMetadata",
		Fragment: "$2", Statement: updateRepoMetadataStatement,
		Reason: "Phase 0's UpdateRepoMetadata is the collection writer: the forge's current description every cycle, an emptied one included (v0.29.68, follow-up 8)"},
	{Table: "aveloxis_data.repos", Column: "primary_language", Kind: sqlscan.KindAssign, File: "internal/db/repo_metadata.go", Decl: "PostgresStore.UpdateRepoMetadata",
		Fragment: "$3", Statement: updateRepoMetadataStatement,
		Reason: "Phase 0's UpdateRepoMetadata, as repo_description (v0.29.68, follow-up 8)"},
	{Table: "aveloxis_data.repos", Column: "repo_archived", Kind: sqlscan.KindAssign, File: "internal/db/repo_metadata.go", Decl: "PostgresStore.UpdateRepoMetadata",
		Fragment: "$5", Statement: updateRepoMetadataStatement,
		Reason: "Phase 0's UpdateRepoMetadata propagates the forge's archived status both directions (v0.27.50)"},
	{Table: "aveloxis_data.repos", Column: "forked_from", Kind: sqlscan.KindAssign, File: "internal/db/repo_metadata.go", Decl: "PostgresStore.UpdateRepoMetadata",
		Fragment: "$6", Statement: updateRepoMetadataStatement,
		Reason: "Phase 0's FetchRepoInfo is AUTHORITATIVE for fork lineage — a repo detaching from its upstream honestly clears the column (v0.27.78); the prefer-nonempty policy protects the id-less org-scan re-upsert path only"},
}

// goneClearStatements are the statements clearInTxUnderRowLock runs, one
// for each KIND of clearer of the gone stamp (the store's goneClear values:
// what the row must be, and whether the repository is queued again). The
// store builds each from a goneClear; each is pinned here whole, so a
// clearer added or changed is a statement no Exception names until a
// person has read it. Every one puts repo_archived back to the forge's
// latest snapshot with the same expression.
var goneClearStatements = []string{
	`WITH
		cleared AS (
		UPDATE aveloxis_data.repos
		SET repo_gone_at = NULL, repo_gone_checked_at = NULL,
		repo_unavailable_reason = NULL, repo_unavailable_url = NULL,
		repo_archived = COALESCE((SELECT ri.status = 'Archived' FROM aveloxis_data.repo_info ri
		WHERE ri.repo_id = $1
		ORDER BY ri.data_collection_date DESC NULLS LAST, ri.repo_info_id DESC
		LIMIT 1), FALSE),
		data_changed_at = NOW()
		WHERE repo_id = $1 AND repo_gone_at IS NULL AND COALESCE(repo_archived, FALSE)
		AND NOT EXISTS (SELECT 1 FROM aveloxis_ops.collection_queue q WHERE q.repo_id = $1)
		RETURNING repo_id
		),
		closed AS (
		UPDATE aveloxis_data.repo_gone_history h
		SET restored_at = NOW(), restored_source = $2
		FROM cleared
		WHERE h.repo_id = cleared.repo_id AND h.restored_at IS NULL
		RETURNING h.repo_id
		)
		INSERT INTO aveloxis_ops.collection_queue (repo_id, priority, status, due_at)
		SELECT $1, $3, 'queued', NOW()
		WHERE $4::boolean OR EXISTS (SELECT 1 FROM cleared)
		ON CONFLICT (repo_id) DO UPDATE SET
		priority = LEAST(collection_queue.priority, EXCLUDED.priority),
		status = CASE WHEN collection_queue.status = 'collecting' THEN collection_queue.status ELSE 'queued' END,
		due_at = CASE WHEN collection_queue.status = 'collecting' THEN collection_queue.due_at ELSE NOW() END,
		updated_at = NOW()`,
	`WITH
		cleared AS (
		UPDATE aveloxis_data.repos
		SET repo_gone_at = NULL, repo_gone_checked_at = NULL,
		repo_unavailable_reason = NULL, repo_unavailable_url = NULL,
		repo_archived = COALESCE((SELECT ri.status = 'Archived' FROM aveloxis_data.repo_info ri
		WHERE ri.repo_id = $1
		ORDER BY ri.data_collection_date DESC NULLS LAST, ri.repo_info_id DESC
		LIMIT 1), FALSE),
		data_changed_at = NOW()
		WHERE repo_id = $1 AND repo_gone_at IS NOT NULL
		RETURNING repo_id
		),
		closed AS (
		UPDATE aveloxis_data.repo_gone_history h
		SET restored_at = NOW(), restored_source = $2
		FROM cleared
		WHERE h.repo_id = cleared.repo_id AND h.restored_at IS NULL
		RETURNING h.repo_id
		)
		SELECT COUNT(*) FROM closed`,
	`WITH
		cleared AS (
		UPDATE aveloxis_data.repos
		SET repo_gone_at = NULL, repo_gone_checked_at = NULL,
		repo_unavailable_reason = NULL, repo_unavailable_url = NULL,
		repo_archived = COALESCE((SELECT ri.status = 'Archived' FROM aveloxis_data.repo_info ri
		WHERE ri.repo_id = $1
		ORDER BY ri.data_collection_date DESC NULLS LAST, ri.repo_info_id DESC
		LIMIT 1), FALSE),
		data_changed_at = NOW()
		WHERE repo_id = $1 AND repo_gone_at IS NOT NULL
		RETURNING repo_id
		),
		closed AS (
		UPDATE aveloxis_data.repo_gone_history h
		SET restored_at = NOW(), restored_source = $2
		FROM cleared
		WHERE h.repo_id = cleared.repo_id AND h.restored_at IS NULL
		RETURNING h.repo_id
		)
		INSERT INTO aveloxis_ops.collection_queue (repo_id, priority, status, due_at)
		SELECT $1, $3, 'queued', NOW()
		WHERE $4::boolean OR EXISTS (SELECT 1 FROM cleared)
		ON CONFLICT (repo_id) DO UPDATE SET
		priority = LEAST(collection_queue.priority, EXCLUDED.priority),
		status = CASE WHEN collection_queue.status = 'collecting' THEN collection_queue.status ELSE 'queued' END,
		due_at = CASE WHEN collection_queue.status = 'collecting' THEN collection_queue.due_at ELSE NOW() END,
		updated_at = NOW()`,
	`WITH
		cleared AS (
		UPDATE aveloxis_data.repos
		SET repo_gone_at = NULL, repo_gone_checked_at = NULL,
		repo_unavailable_reason = NULL, repo_unavailable_url = NULL,
		repo_archived = COALESCE((SELECT ri.status = 'Archived' FROM aveloxis_data.repo_info ri
		WHERE ri.repo_id = $1
		ORDER BY ri.data_collection_date DESC NULLS LAST, ri.repo_info_id DESC
		LIMIT 1), FALSE),
		data_changed_at = NOW()
		WHERE repo_id = $1 AND repo_gone_at IS NOT NULL AND platform_repo_id = $5
		AND NOT EXISTS (
		SELECT 1 FROM (SELECT h.restored_source, h.restored_at FROM aveloxis_data.repo_gone_history h
		WHERE h.repo_id = $1 AND h.restored_at IS NOT NULL
		ORDER BY h.restored_at DESC, h.episode_id DESC LIMIT 1) last
		WHERE last.restored_source = 'org-scan'
		AND NOT EXISTS (SELECT 1 FROM aveloxis_data.repo_info ri
		WHERE ri.repo_id = $1 AND ri.data_collection_date > last.restored_at
		UNION ALL
		SELECT 1 FROM aveloxis_data.repo_info_history rh
		WHERE rh.repo_id = $1 AND rh.data_collection_date > last.restored_at))
		RETURNING repo_id
		),
		closed AS (
		UPDATE aveloxis_data.repo_gone_history h
		SET restored_at = NOW(), restored_source = $2
		FROM cleared
		WHERE h.repo_id = cleared.repo_id AND h.restored_at IS NULL
		RETURNING h.repo_id
		)
		INSERT INTO aveloxis_ops.collection_queue (repo_id, priority, status, due_at)
		SELECT $1, $3, 'queued', NOW()
		WHERE $4::boolean OR EXISTS (SELECT 1 FROM cleared)
		ON CONFLICT (repo_id) DO UPDATE SET
		priority = LEAST(collection_queue.priority, EXCLUDED.priority),
		status = CASE WHEN collection_queue.status = 'collecting' THEN collection_queue.status ELSE 'queued' END,
		due_at = CASE WHEN collection_queue.status = 'collecting' THEN collection_queue.due_at ELSE NOW() END,
		updated_at = NOW()`,
}

func goneClearExceptions() []sqlscan.Exception {
	var out []sqlscan.Exception
	for _, st := range goneClearStatements {
		out = append(out, sqlscan.Exception{Table: "aveloxis_data.repos", Column: "repo_archived", Kind: sqlscan.KindAssign, File: "internal/db/repo_gone.go", Decl: "clearInTxUnderRowLock",
			Fragment: `COALESCE((SELECT ri.status = 'Archived' FROM aveloxis_data.repo_info ri
				WHERE ri.repo_id = $1
				ORDER BY ri.data_collection_date DESC NULLS LAST, ri.repo_info_id DESC
				LIMIT 1), FALSE)`,
			Statement: st,
			Reason:    "clearGoneCTE — every clearer of the gone stamp puts the flag back to the forge's latest snapshot (0.29.140, Copilot PR #252 eighth review: it stayed TRUE after a recovery)"})
	}
	return out
}

// TempTables are session tables that one text of the store creates and
// ANOTHER writes (two Exec calls on one connection), by bare name. A write
// of pg_temp.<name> is then a write of that session's own table and not of
// the schema (sqlscan.Catalog.Temp; the static check and the run-time judge
// both declare these). A temporary table created and written in ONE text
// needs no entry. None today: the store uses no temporary table.
var TempTables = []string{}
