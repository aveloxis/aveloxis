// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The repository-page cache's invalidation contract, enforced (v0.29.73;
// every cached answer since 0.29.120).
//
// The API keeps a repository's answers until RepoCacheState moves; none has a
// time limit (D6, 0.29.120, summary/63: the time series, metric series and
// contributor answers were keyed by the UTC day or aged by the enrichment
// interval before, and were left out of this registry for it). So every
// function that writes a table a cached answer reads must be covered, one of:
//
//   - stamps:    it stamps data_changed_at itself, in the same transaction or
//     statement as the data (stampRepoCacheStateSQL in its body, or the
//     column set inline on the same repos row);
//   - helper:    it runs only inside another function that stamps;
//   - job:       it runs only inside a queued collection job (the analysis
//     and facade phases, constructed only by the scheduler, or by the
//     one-shot collect, which stamps), whose CompleteJob moves the queue row
//     at the end;
//   - processor: it is written only by the staged processor (staged.go),
//     whose every ProcessRepo caller is covered
//     (TestProcessRepoCallersAreCovered);
//   - drain:     it runs only in the mailing-list or Jira drain (which
//     stamps through refreshRepoActivity) or at a listed site that stamps;
//   - migrate:   it runs during `aveloxis migrate`, after which the API
//     restarts on a binary whose version is in every cache key;
//   - fleet:     a fleet-wide identity operation (contributor rows, merges,
//     identity backfills): DECIDED to wait for each repository's next
//     collection (operator, 2026-10-28, D6/D7 — a per-contributor stamp
//     fans out across the fleet);
//   - unread:    it writes only columns no cached answer reads (named in the
//     reason);
//   - owed:      it writes an advisory, which is no repository's row: when a
//     displayed value changed it writes an owed stamp in its own
//     transaction (aveloxis_ops.advisory_owed; 0.29.239, operator decision
//     D13) and the settler stamps every holder. What this test checks is
//     PLACEMENT (the owed write is in the function); that a displayed
//     change owes and that no change does not is each owed writer's own
//     runtime pair, and that the settler converges is in the convergence
//     registry.
//   - load:      it is an enrichment source's load (0.29.247): it writes
//     what the source says of an identifier through factLoadBatches, which
//     in the same transaction derives the facts of the advisories carrying
//     that identifier and owes a stamp for each that changed
//     (recomputeFactsOfSourceIDs, recomputeAdvisoryFacts with
//     factStampHere). The check is that chain, link by link.
//
// A new writer of these tables fails this test until it is classified here.

// pageCacheTablesFile lists the tables the exact answers read; the API's
// TestPageCacheTablesAreWhatTheCachedHandlersRead derives the same set from
// the cached handlers' store calls (A11; its doc states the call shapes the
// walk cannot follow).
const pageCacheTablesFile = "testdata/page_cache_tables.txt"

// pageCacheTables reads pageCacheTablesFile: one table per line, "#"
// comments.
func pageCacheTables(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile(pageCacheTablesFile)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, line := range strings.Split(string(b), "\n") {
		if i := strings.Index(line, "#"); i >= 0 {
			line = line[:i]
		}
		if line = strings.TrimSpace(line); line != "" {
			out = append(out, line)
		}
	}
	// Only a reader that broke reads none; the list's exact contents are the
	// API test's to check against what the cached handlers read.
	srctest.MinCount(t, "page-cache tables listed", len(out), 1)
	return out
}

// repoColumnWriteRE matches a SET of one of the read repos columns in an
// UPDATE of repos (after withoutSQLComments: a ";" inside an SQL comment
// ended the match early and hid UpdateRepoMetadata's created_at write, round
// 1 finding 1 of 0.29.123), as `col =` or inside a multiple-column
// assignment's list, `SET (a, col) = (...)` (round 2 finding 3).
var repoColumnWriteRE = regexp.MustCompile("(?is)UPDATE\\s+(?:aveloxis_data\\.)?repos\\b[^;`]*?(?:\\bSET\\b[^;`]*?\\b(?:" + strings.Join(pageCacheRepoColumns, "|") + ")\\s*=|(?:\\bSET\\s*|,\\s*)\\([^()]*\\b(?:" + strings.Join(pageCacheRepoColumns, "|") + ")\\b[^()]*\\)\\s*=)")

// withoutSQLComments drops SQL line comments ("--" to the end of the line)
// from a function's source before the writer scan reads its statements.
func withoutSQLComments(src string) string {
	return regexp.MustCompile(`--[^\n]*`).ReplaceAllString(src, "")
}

// pageCacheRepoColumns are the repos columns a cached answer reads other than
// the identity, which the fingerprint itself carries: the first-activity
// floor and the daily table's completeness switch. Matched as a SET of an
// UPDATE of repos (the table itself has many unrelated writers).
var pageCacheRepoColumns = []string{"first_commit_at", "commit_daily_complete_at", "created_at"}

type pageWriterCoverage struct {
	how    string // "stamps", "helper", "job", "migrate"
	reason string
}

var pageCacheWriters = map[string]pageWriterCoverage{
	"InsertVulnerabilityBatch":         {"stamps", "a vulnerability scan (the job's, heal-vulnerabilities)"},
	"RecordScanCoverage":               {"stamps", "every vulnerability scan's outcome: the coverage state (0.29.197)"},
	"RecordInventoryAttempt":           {"stamps", "an analysis that did not replace the inventory: the coverage object's second line (0.29.197)"},
	"recordLockfileReadingOn":          {"stamps", "how an analysis's reading of the lockfiles ended: the coverage object's lockfiles_unread, which the pages' caution is drawn from (0.29.214). The one place the statement is sent, on the pool (RecordLockfileReading) or inside the snapshot replace's transaction (0.29.215); the statement stamps in itself"},
	"MarkStaleVulnerabilitiesResolved": {"stamps", "a vulnerability scan; stamps only when rows were resolved"},
	"FillPackageKeysStep":              {"stamps", "through packageKeyFillSQL (a statement builder, followed since 0.29.212). The inventory's step stamps the repositories whose rows it keyed: repo_deps_libyear.package_key is read by the vulnerabilities route's libyear_status (GetRepoLibyearStatuses, 0.29.255; VS-2, round 1 of the chunk-2 review). The lockfile's package_key and the findings' package_key and scanned_version are read by no repository-page answer (the supply-chain pages, which are not on the page cache), so those steps write without a stamp"},
	"UpdateCVSSScoreForVector":         {"owed", "heal-vulnerabilities --rescore-only: a command process; a running serve settles its stamps (TestTheRescoreOwesAStamp)"},
	"AddExploitedAssertions":           {"load", "a source's load: the assertion and the derivation of the advisory facts commit together (factLoadBatches), and every advisory whose fact changed owes a stamp (TestAddExploitedAssertionsClearsNothing)"},
	"ApplyCVERecords":                  {"load", "a source's load, as above (TestRejectedCVERecordSetsTheFactAndNeverWithdraws)"},
	"ApplyExploitedSnapshot":           {"load", "a source's load, as above (TestExploitedFollowsEverySourceThatAssertsIt)"},
	"ClearAdvisoryFetchFailures":       {"unread", "advisories.fetch_failures, fetch_retry_at: the feed's and the drain's backoff, which no cached answer reads"},
	"ConfirmFindings":                  {"unread", "repo_deps_vulnerabilities.decided_asked_at alone, which no cached answer reads: a re-link's confirmation of an unchanged finding must not replace the holder's pages (0.29.245; TestReLinkRepositoryEndToEnd asserts the cache state does not move)"},
	"SetLikelyBand":                    {"owed", "a change of the likely band resets the fact and owes a stamp for each advisory it moves (TestChangedBandResetsFromTheUpperValue)"},
	"recomputeAdvisoryFacts":           {"owed", "the one derivation of an advisory's stored facts: for a source's load it owes a stamp for every row it changed; inside upsertOneAdvisory that write owes by its own comparison of the displayed form (TestExploitedFollowsEverySourceThatAssertsIt, TestLikelyFactHasABand, TestRemovedAliasTakesItsFactsWithIt)"},
	"upsertOneAdvisory":                {"owed", "a fetched record stored by a scan or the drain (TestAnAdvisoryWriteOwesAStampWhenADisplayedValueChanged, TestFirstFillStampsAreHeld)"},
	"clearAdvisoryNotFound":            {"unread", "not_found_at, fill_state, gone_from_state, updated_at: no cached answer reads them"},
	"RecordAdvisoryFetchFailure":       {"unread", "fetch_failures, fetch_retry_at, updated_at: the drain's bookkeeping"},
	"RecordAdvisoryNotFound":           {"unread", "not_found_at, fill_state, gone_from_state, fetch_retry_at, updated_at: no cached answer reads them"},
	"seedAdvisoriesFromFindings":       {"migrate", "the seed of the advisory store"},
	"seedOrphanAdvisories":             {"migrate", "the orphan pass around the foreign key"},
	"fillAdvisoryAssertionsDigests":    {"migrate", "the baseline of assertions_digest (R4-4): a row with none takes the digest of what the sources say now and owes nothing by design (TestTheFirstAssertionDigestIsABaselineAndOwesNothing); a later change is owed by the derivation"},
	"ReplaceScorecard":                 {"stamps", "the job's scorecard phase and run-scorecard"},
	"ReplaceScancodeSnapshot":          {"stamps", "the decoupled scancode worker"},
	"HealUnknownLibyear":               {"stamps", "heal-libyear --apply"},
	"rotateScancodeRows":               {"helper", "ReplaceScancodeSnapshot"},
	"ReplaceRepoDependencies":          {"job", "analysis phase"},
	"ReplaceRepoLibyear":               {"job", "analysis phase"},
	"ReplaceRepoLockfileSnapshotFrom":  {"job", "analysis phase (lockfile scan); ReplaceRepoLockfileSnapshot is this, handed slices"},
	"DeleteRepoLockfileRowsAtPaths":    {"job", "analysis phase (lockfile scan whose lockfiles went unread: the rows of lockfiles that are gone, 0.29.214)"},
	"migrateStage10RecentReleases":     {"migrate", "a migration step"},
	// The staged processor reaches these outside any job too (heal-messages,
	// heal-collection-gaps, the leftover drain), so they stamp themselves.
	"RotateRepoInfoToHistory":   {"stamps", "staged repo_info processing, in or out of a job"},
	"InsertRepoInfo":            {"stamps", "staged repo_info processing, in or out of a job"},
	"UpsertRepoClone":           {"stamps", "staged clone stats processing, in or out of a job"},
	"UpsertRepoClones":          {"stamps", "staged clone stats processing, in or out of a job"},
	"UpsertRepoTraffic":         {"stamps", "staged traffic processing, in or out of a job"},
	"BackfillGitLabCommitCount": {"job", "the scheduler's facade phase (commit_count, which no cached answer reads)"},

	// 0.29.120 (D6/D7): the tables of the windowed and contributor answers.
	"RecordCommitBounds":             {"stamps", "the facade and the gone-recheck sweep: data_changed_at in the same UPDATE, when a bound moves"},
	"UpdateRepoMetadata":             {"stamps", "Phase 0, the metadata backfill sweep and backfill-repo-metadata: data_changed_at in the same UPDATE, when it fills created_at"},
	"FillRepoCommitDailyFromCommits": {"stamps", "heal-commit-daily, in its transaction"},
	// 0.29.140 (Copilot PR #252): the earlier-era restore runs inside the
	// adoption's transaction, which stamps when buckets were restored; the
	// migrate's copy is literal SQL in stage 10 (the "migrate" class).
	"restoreEarlierErasInTx":        {"helper", "adoptForgeIDInTx"},
	"dedupOnePair":                  {"stamps", "dedup-repos / reconcile-repos: the winner and every repository whose message a deleted loser conversation link named, in the merge's transaction"},
	"UpsertCommit":                  {"job", "the facade phase (the job, or collect, which stamps)"},
	"UpsertCommitBatch":             {"job", "the facade phase"},
	"ReplaceRepoCommitDaily":        {"job", "the facade phase"},
	"InvalidateCommitDailyComplete": {"job", "the facade phase"},
	"BackfillCommitAuthorIDs":       {"job", "commit resolution (the job, or collect)"},
	"UpsertIssue":                   {"processor", "staged issues"},
	"UpsertPullRequest":             {"processor", "staged pull requests"},
	"UpsertPRReview":                {"processor", "staged reviews"},
	"ReplacePRApprovals":            {"processor", "staged merge request approvals (0.29.337): its one caller is the staged processor's pull request arm"},
	"UpsertIssueEvent":              {"processor", "staged issue events"},
	"UpsertPREvent":                 {"processor", "staged pull request events"},
	"UpsertMessageBatch":            {"processor", "staged messages and their bridges; a bridge to a message another repository owns stamps that owner in its statement (stampLinkedOwnerSQL, 0.29.131)"},
	// Found once the scan read SQL held in package-level constants (A11).
	"UpsertReviewCommentBatch":          {"processor", "staged inline review comments (staged.go), through upsertMessageSQL"},
	"ensurePRMetaLinks":                 {"migrate", "migrate's PR meta link backfill"},
	"addCommitDailyCompleteColumn":      {"migrate", "the column's one-time stamp, a migration step"},
	"EnsureContributorAlias":            {"fleet", "a contributor alias (the commit resolver, mailing-list sender linking): it attributes an address's commits in every repository that has it — D7, identity waits for each repository's next collection"},
	"ensureAliasTx":                     {"fleet", "the alias of an email-only contributor that ensureEmailOnlyContributorTx makes or finds (a mailing-list sender, a git author): identity, D7 as EnsureContributorAlias"},
	"keepObservedAddress":               {"fleet", "a contributor alias for an address a forge reported for a contributor it names by number: identity, D7 as EnsureContributorAlias"},
	"DeriveIssueClosedByFromEvents":     {"processor", "staged issue closers"},
	"DeleteStaleConversationRefs":       {"drain", "heal-messages, which stamps its batch's repositories"},
	"ApplyTrackerAction":                {"drain", "the mailing-list drain; backfill-mailing-list-projection (BackfillKeyedIssueProjection stamps its batch)"},
	"LinkOrCreateIssueFromEmail":        {"drain", "the mailing-list drain; the projection backfill (stamps its batch)"},
	"UpsertJiraComment":                 {"drain", "the Jira drain"},
	"UpsertJiraIssueFromAPI":            {"drain", "the Jira drain; backfill-jira-identities (stamps each registration's repository)"},
	"UpsertMailingListMessageBody":      {"drain", "the mailing-list drain"},
	"bridgeEmailToIssueNoRecount":       {"drain", "UpsertJiraComment and BridgeEmailToIssue (the mailing-list drain, the projection backfill); a bridge to a message another repository owns stamps that owner in its statement (stampLinkedOwnerSQL, 0.29.131)"},
	"BackfillSyntheticJiraState":        {"migrate", "stage 10"},
	"HealAutomationPhantomContributors": {"migrate", "a migration step"},
	"backfillMsgKinds":                  {"migrate", "stage 1"},
	"dedupLinkedMsgIDsTx":               {"migrate", "stage 9"},
	"deduplicateCommits":                {"migrate", "stage 4"},
	"migrateStage6CountBackfills":       {"migrate", "stage 6"},
	"migrateStage9DataQuality":          {"migrate", "stage 9"},
	"BackfillClosedByFromEvents":        {"fleet", "backfill-identities: issue closers across the fleet"},
	"BackfillMailingListSenderIDs":      {"fleet", "the sender-resolution sweep across the fleet"},
	"SetIssueClosedBy":                  {"fleet", "backfill-identities' closer sweep across the fleet"},
	"ensureEmailOnlyContributorTx":      {"fleet", "contributor rows: the one writer of an email-only contributor, run by CreateEmailOnlyContributor (a mailing-list sender) and by EnsureGitAuthorContributors (a forge's git authors); a row it makes is referenced by nothing yet"},
	"LinkContributorToGitHubUser":       {"fleet", "contributor rows (the search-resolve sweep)"},
	"MarkBreadthAttemptedBatch":         {"fleet", "contributor bookkeeping the coverage answer reads"},
	"MarkContributorEnriched":           {"fleet", "contributor bookkeeping the coverage answer reads (the enrichment sweep)"},
	"RecordGitLabProfile":               {"fleet", "a contributor's company, location and enrichment stamp (the enrichment sweep's GitLab half, 0.29.283)"},
	"MarkContributorSearchAttempted":    {"fleet", "contributor bookkeeping the coverage answer reads"},
	"MigrateCntrbIDsBatch":              {"fleet", "migrate-cntrb-ids"},
	"MintJiraContributor":               {"fleet", "contributor rows (the Jira drain and its backfill)"},
	"PopulateAffiliations":              {"fleet", "contributor affiliations (the affiliations sweep)"},
	"RenameContributorGhLogin":          {"fleet", "contributor rows (the breadth sweep)"},
	"Resolve":                           {"fleet", "contributor rows (the staged processor's resolver, backfill-identities)"},
	"SetContributorCanonical":           {"fleet", "contributor rows"},
	"UpdateContributorActivityBatch":    {"fleet", "contributor activity class (the activity sweep)"},
	"UpsertContributorFull":             {"fleet", "contributor rows"},
	"backfillDenormalizedIdentity":      {"fleet", "contributor rows"},
	"fillProvenMirror":                  {"fleet", "contributor rows (backfillDenormalizedIdentity's lean statements, for a row the batch's probe answered for)"},
	"backfillGHColumns":                 {"fleet", "contributor rows"},
	"mergeOnePairOnce":                  {"fleet", "merge-cntrb-collisions"},
	"relabelRenamed":                    {"fleet", "contributor rows (the batch's relabel of a renamed contributor, which upsertOneContributor sent itself before the statement reported through RETURNING)"},
	"upsertOneContributor":              {"fleet", "contributor rows"},
	"BackfillIssueExternalKeys":         {"unread", "issues.external_key"},
	"MarkActivityCheckedBatch":          {"unread", "contributors.gh_activity_checked_at"},
	"MarkHistoryBackfilled":             {"unread", "contributors.gh_history_backfilled_at, gh_history_failed_at, gh_history_failures"},
	"MarkHistoryFetchFailed":            {"unread", "contributors.gh_history_failed_at, gh_history_failures"},
	"SetCommitAuthorLogin":              {"unread", "commits.cmt_author_platform_username"},
	"SetPRMetaLinks":                    {"unread", "pull_requests.meta_head_id, meta_base_id"},
	"StoreContributorActivityHistory":   {"unread", "contributor_activity_days and the gh_history_* columns"},
	"UpdateCommitWhitespaceBatch":       {"unread", "commits.cmt_added, cmt_removed, cmt_whitespace"},
	"UpdateMessageCleanBatch":           {"unread", "messages.msg_text_clean, msg_text_clean_rule"},
	"enrichNativeJiraIssue":             {"unread", "issues.jira_issue_id, external_key"},
	"recountIssueComments":              {"unread", "issues.comment_count"},
}

// jobCallers says where each job-, processor- or drain-classified writer may
// be called from outside internal/db, per writer (whole-branch review: one
// shared file list let every job writer be called from anywhere in
// scheduler.go, sweeps and lock release included), and how each site is
// covered: "phase" — a site of a phase the scheduler's job builds (the
// analysis collector, checked below) or whose constructor only covered
// callers build (builtBy) — or "stamps", a site whose own body stamps the
// repository it writes (StampReposChangedOutsideJob). A key is a file (the
// analysis collector's, kept from v0.29.73) or srctest.SiteKey(dir, func),
// one function wherever it lives in that package (v0.29.98). A writer is
// matched wherever it is referenced, a method value included
// (f.store.ReplaceRepoCommitDaily is taken, then called).
var jobCallers = map[string]map[string]string{
	"analysis":                      {"internal/collector/analysis.go": "phase", "internal/collector/lockfile_scan.go": "phase"},
	"BackfillGitLabCommitCount":     {srctest.SiteKey("internal/scheduler", "runFacadeAndAnalysis"): "phase"},
	"UpsertCommit":                  {srctest.SiteKey("internal/collector", "upsertCommitRowsFallback"): "phase"},
	"UpsertCommitBatch":             {srctest.SiteKey("internal/collector", "insertCommitBatch"): "phase"},
	"ReplaceRepoCommitDaily":        {srctest.SiteKey("internal/collector", "recordCommitDaily"): "phase"},
	"InvalidateCommitDailyComplete": {srctest.SiteKey("internal/collector", "invalidateUnrecordedDaily"): "phase"},
	"BackfillCommitAuthorIDs":       {srctest.SiteKey("internal/collector", "ResolveCommits"): "phase"},
	// The staged processor's writer sites (its ProcessRepo callers:
	// TestProcessRepoCallersAreCovered).
	"processor": {
		srctest.SiteKey("internal/collector", "ProcessRepo"):             "phase",
		srctest.SiteKey("internal/collector", "processStagedIssue"):      "phase",
		srctest.SiteKey("internal/collector", "processStagedPR"):         "phase",
		srctest.SiteKey("internal/collector", "processStagedIssueEvent"): "phase",
		srctest.SiteKey("internal/collector", "processStagedPREvent"):    "phase",
		srctest.SiteKey("internal/collector", "processStagedMessage"):    "phase",
		// Visible once the scan read named SQL (A11): UpsertReviewCommentBatch.
		srctest.SiteKey("internal/collector", "processStagedReviewComment"): "phase",
	},
	// The drains' row processors run only under DrainList / DrainOnce, which
	// stamp through refreshRepoActivity (checked below).
	"DeleteStaleConversationRefs":  {srctest.SiteKey("internal/collector", "runMessageHealPass"): "stamps"},
	"ApplyTrackerAction":           {srctest.SiteKey("internal/collector", "processRow"): "phase"},
	"LinkOrCreateIssueFromEmail":   {srctest.SiteKey("internal/collector", "processRow"): "phase"},
	"UpsertMailingListMessageBody": {srctest.SiteKey("internal/collector", "processRow"): "phase"},
	"BridgeEmailToIssue":           {srctest.SiteKey("internal/collector", "processRow"): "phase"},
	"UpsertJiraComment":            {srctest.SiteKey("internal/collector", "processEnvelope"): "phase"},
	"UpsertJiraIssueFromAPI": {
		srctest.SiteKey("internal/collector", "processEnvelope"):     "phase",
		srctest.SiteKey("cmd/aveloxis", "backfillJiraIdentitiesCmd"): "stamps",
	},
	"bridgeEmailToIssueNoRecount": {},
}

// jobCallersOf is the allowance for writer fn: its own entry, else its
// class's (the processor's, or the analysis collector's).
func jobCallersOf(fn string) map[string]string {
	if c, ok := jobCallers[fn]; ok {
		return c
	}
	if pageCacheWriters[fn].how == "processor" {
		return jobCallers["processor"]
	}
	return jobCallers["analysis"]
}

// drainEntries are the drains' entry points: each refreshes through
// refreshRepoActivity, which stamps (TestDrainRefreshStampsTheRepository).
var drainEntries = []string{"func (p *MailingListProcessor) DrainList(", "func (p *JiraProcessor) DrainOnce("}

// builtBy lists, for each constructor of a phase whose writers are
// classified by file, the places allowed to build it and how each is
// covered: "job" (the scheduler's queued job), "stamps" (the enclosing
// function stamps after its run: StampReposChangedOutsideJob), "queue" (the
// enclosing file parks and releases the queue row: LockReposForDrain and
// ReleaseDrainLock stamp updated_at), "unread" (a caller that runs only a
// path writing columns no cached answer reads, with the reason).
//
// A key is "package directory.Constructor": matched as pkg.Constructor( from
// other packages and as an unqualified call inside its own.
var builtBy = map[string]map[string]string{
	"internal/collector.NewFacadeCollector": {
		srctest.SiteKey("internal/scheduler", "runFacadeAndAnalysis"): "job",
		srctest.SiteKey("internal/collector", "NewWithOptions"):       "built: the one-shot Collector (NewWithOptions below)",
		srctest.SiteKey("cmd/aveloxis", "rewalkWhitespaceCmd"):        "unread: the whitespace walk writes only commits' line counts",
	},
	"internal/collector.NewCommitResolver": {
		srctest.SiteKey("internal/scheduler", "runCommitResolution"): "job",
		srctest.SiteKey("internal/collector", "CollectRepo"):         "built: the one-shot Collector (NewWithOptions below)",
	},
	"internal/collector.NewWithOptions": {
		srctest.SiteKey("cmd/aveloxis", "runCollect"):        "stamps",
		srctest.SiteKey("internal/collector", "New"):         "built: a wrapper (New below)",
		srctest.SiteKey("internal/collector", "NewWithKeys"): "built: a wrapper (NewWithKeys below)",
	},
	// The wrappers of NewWithOptions: no production caller may build them.
	"internal/collector.New":         {},
	"internal/collector.NewWithKeys": {},
	"internal/collector.NewGapFillerWithMode": {
		srctest.SiteKey("internal/scheduler", "runJob"):       "job",
		srctest.SiteKey("cmd/aveloxis", "collectorGapFiller"): "queue",
	},
	"internal/collector.NewOpenItemRefresherWithMode": {
		srctest.SiteKey("internal/scheduler", "runJob"): "job",
	},
	// The analysis-side phases' one owner (dependency analysis, SBOMs,
	// vulnerability scan): it alone builds the analysis collector
	// (TestPageCacheTableWritersAreCovered's constructor check).
	"internal/collector.NewAnalysisPhases": {
		srctest.SiteKey("internal/scheduler", "analysisPhases"): "job",
		srctest.SiteKey("cmd/aveloxis", "runCollect"):           "stamps",
	},
}

// ctorCallRE matches a call of builtBy key ctor from a function of package
// directory dir.
func ctorCallRE(ctor, dir string) *regexp.Regexp {
	pkgDir, name := ctor[:strings.LastIndex(ctor, ".")], ctor[strings.LastIndex(ctor, ".")+1:]
	if dir == pkgDir {
		return regexp.MustCompile(`(?:^|[^.\w])` + name + `\(`)
	}
	return regexp.MustCompile(`\b` + pkgDir[strings.LastIndex(pkgDir, "/")+1:] + `\.` + name + `\(`)
}

// processRepoCallers are the functions that call Processor.ProcessRepo (the
// staged processor's writers are classified "processor") and how each is
// covered: "job", "stamps" (its body stamps after the run), or the
// constructor of the type it is a method of (builtBy covers that).
var processRepoCallers = map[string]string{
	srctest.SiteKey("internal/scheduler", "collectAndProcess"):  "job",
	srctest.SiteKey("internal/scheduler", "drainOneRepo"):       "stamps",
	srctest.SiteKey("internal/collector", "runMessageHealPass"): "stamps",
	srctest.SiteKey("internal/collector", "collectAndProcess"):  "internal/collector.NewWithOptions",
	srctest.SiteKey("internal/collector", "refreshIssues"):      "internal/collector.NewOpenItemRefresherWithMode",
	srctest.SiteKey("internal/collector", "refreshPRs"):         "internal/collector.NewOpenItemRefresherWithMode",
	srctest.SiteKey("internal/collector", "fillIssueGaps"):      "internal/collector.NewGapFillerWithMode",
	srctest.SiteKey("internal/collector", "fillPRGaps"):         "internal/collector.NewGapFillerWithMode",
}

// dbDrainCallers are the functions inside internal/db that call a
// drain-classified writer without being one, and how each is covered:
// "stamps" (its body stamps the batch it wrote: stampBackfillRepos or
// StampReposChangedOutsideJob) or "drain" (only the drain files call it from
// outside the package).
var dbDrainCallers = map[string]string{
	"BackfillKeyedIssueProjection": "stamps",
	"BackfillThreadInheritance":    "stamps",
	"BridgeEmailToIssue":           "drain",
}

// sqlOf is a function's statements as the writer scan reads them: its own
// body plus the value of every package-level const or var it names,
// followed through the names those values hold in turn (whole-branch review
// of 0.29.119–0.29.123, A11: UpsertReviewCommentBatch wrote messages through
// upsertMessageSQL, and a scan of function bodies alone never saw it).
func sqlOf(part string, values map[string]string) string {
	identRE := regexp.MustCompile(`\b[A-Za-z_]\w*\b`)
	var b strings.Builder
	b.WriteString(part)
	seen := map[string]bool{}
	queue := identRE.FindAllString(part, -1)
	for len(queue) > 0 {
		name := queue[0]
		queue = queue[1:]
		v, ok := values[name]
		if !ok || seen[name] {
			continue
		}
		seen[name] = true
		b.WriteString("\n")
		b.WriteString(v)
		queue = append(queue, identRE.FindAllString(v, -1)...)
	}
	return b.String()
}

// statementBuilderParts adds the body of every registered statement
// builder to values, under the builder's name, and returns which functions
// they are.
func statementBuilderParts(t *testing.T, stripped map[string]string, values map[string]string) map[string]bool {
	t.Helper()
	registered := columnWriteBuilders(t)
	is := map[string]bool{}
	for _, src := range stripped {
		for fn, part := range srctest.FuncParts(t, src) {
			if _, ok := registered[fn]; ok && fn != srctest.PackageLevel {
				is[fn] = true
				values[fn] += "\n" + part
			}
		}
	}
	for name := range registered {
		if !is[name] && !strings.Contains(name, ".") {
			t.Errorf("the statement builder %s is registered with the write-policy check and is no function of internal/db", name)
		}
	}
	return is
}

// A writer that takes its statement from a builder is the writer of what
// the builder's text writes: the property the registry is about (which
// function writes which table) follows the call.
func TestSQLOfFollowsAStatementBuilder(t *testing.T) {
	values := map[string]string{
		"thingSteps":   "[]step{{`DELETE FROM aveloxis_data.commits WHERE repo_id = $1`}}",
		"thingStepSQL": "func thingStepSQL(i int) string { return thingSteps[i].sql }",
		"otherSQL":     "func otherSQL() string { return `DELETE FROM aveloxis_data.messages` }",
	}
	got := sqlOf("func Heal() { for i := range thingSteps2 { exec(thingStepSQL(i)) } }", values)
	if !strings.Contains(got, "DELETE FROM aveloxis_data.commits") {
		t.Errorf("a statement taken from a builder must be read where the builder is called: %q", got)
	}
	if strings.Contains(got, "aveloxis_data.messages") {
		t.Errorf("a builder the function never calls must not be read: %q", got)
	}
}

func TestSQLOfFollowsNamedStatements(t *testing.T) {
	values := map[string]string{
		"upsertThingSQL": "`INSERT INTO aveloxis_data.messages (a) VALUES ($1)`",
		"wrappedSQL":     "upsertThingSQL + ` ON CONFLICT DO NOTHING`",
		"unrelated":      "`DELETE FROM aveloxis_data.commits`",
	}
	got := sqlOf("func F() { exec(wrappedSQL) }", values)
	if !strings.Contains(got, "INSERT INTO aveloxis_data.messages") {
		t.Errorf("a statement named through another constant must be read: %q", got)
	}
	if strings.Contains(got, "DELETE FROM aveloxis_data.commits") {
		t.Errorf("a constant the function never names must not be read: %q", got)
	}
	if got := sqlOf("func F() { exec(upsertThingSQLv2) }", values); strings.Contains(got, "INSERT") {
		t.Errorf("a longer identifier is another name: %q", got)
	}
}

func TestPageCacheTableWritersAreCovered(t *testing.T) {
	files := srctest.PackageFiles(t, "internal/db", 20)
	tableRE := regexp.MustCompile(`(?i)(INSERT\s+INTO|UPDATE|DELETE\s+FROM)\s+(?:aveloxis_\w+\.)?(` + strings.Join(pageCacheTables(t), "|") + `)\b`)
	bodies := map[string]string{}
	found := map[string]bool{}
	values := map[string]string{}
	stripped := map[string]string{}
	for name, src := range files {
		stripped[name] = srctest.StripGoComments(src)
		for n, v := range srctest.PackageValues(t, stripped[name]) {
			values[n] = v
		}
	}
	// A statement BUILDER (a function registered with the write-policy
	// check, columnWriteBuilders: it returns a statement's text and runs
	// nothing) is not a writer. The writer is the function that calls it,
	// and that function's statements include the builder's text: the
	// builder's body stands among the values a name is followed to, exactly
	// as a named constant does (0.29.212: an extraction of SQL text into a
	// builder then needs no edit here).
	isBuilder := statementBuilderParts(t, stripped, values)
	for name, src := range stripped {
		for fn, part := range srctest.FuncParts(t, src) {
			if fn == srctest.PackageLevel || isBuilder[fn] {
				continue
			}
			bodies[fn] += part
			sql := withoutSQLComments(sqlOf(part, values))
			if tableRE.MatchString(sql) || repoColumnWriteRE.MatchString(sql) {
				found[fn] = true
				if _, ok := pageCacheWriters[fn]; !ok {
					t.Errorf("%s: %s writes a table the repository page's cached answers read, and is not classified in pageCacheWriters — stamp data_changed_at in the same transaction (stampRepoCacheStateSQL), or classify it with the reason it is covered",
						name, fn)
				}
			}
		}
	}
	srctest.MinCount(t, "writers of the page-cache tables", len(found), 70)
	for fn, cov := range pageCacheWriters {
		if !found[fn] {
			t.Errorf("pageCacheWriters lists %s, which no longer writes a page-cache table — remove it", fn)
			continue
		}
		switch cov.how {
		case "stamps":
			if msg := stampPlacement(bodies[fn]); msg != "" {
				t.Errorf("%s is classified as stamping but %s", fn, msg)
			}
		case "helper":
			if !strings.Contains(bodies[cov.reason], fn+"(") || !strings.Contains(bodies[cov.reason], "stampRepoCacheStateSQL") {
				t.Errorf("%s is classified as a helper of %s, which must call it and stamp", fn, cov.reason)
			}
		case "load":
			for _, link := range [][2]string{{fn, "s.factLoadBatches("}, {"factLoadBatches", "recomputeFactsOfSourceIDs("},
				{"recomputeFactsOfSourceIDs", "recomputeAdvisoryFacts("}, {"recomputeFactsOfSourceIDs", "factStampHere"}} {
				if !strings.Contains(bodies[link[0]], link[1]) {
					t.Errorf("%s is classified as a source's load, which owes through factLoadBatches, but %s no longer contains %q", fn, link[0], link[1])
				}
			}
			if cov.reason == "" {
				t.Errorf("%s is classified load without a reason", fn)
			}
		case "owed":
			if !strings.Contains(sqlOf(bodies[fn], values), "INSERT INTO aveloxis_ops.advisory_owed") {
				t.Errorf("%s is classified as owing a stamp but no statement of it inserts into aveloxis_ops.advisory_owed", fn)
			}
			if cov.reason == "" {
				t.Errorf("%s is classified owed without a reason", fn)
			}
		case "job", "processor", "drain", "migrate", "fleet", "unread":
			if cov.reason == "" {
				t.Errorf("%s is classified %s without a reason", fn, cov.how)
			}
		default:
			t.Errorf("%s: unknown coverage %q", fn, cov.how)
		}
	}

	// Inside the package: a drain writer is called only by another drain
	// writer, or by a reviewed caller that stamps or is itself reached only
	// from the drains.
	drainCallRE := map[string]*regexp.Regexp{}
	for fn, cov := range pageCacheWriters {
		if cov.how == "drain" {
			drainCallRE[fn] = regexp.MustCompile(`\.` + fn + `\(`)
		}
	}
	for caller, body := range bodies {
		if pageCacheWriters[caller].how == "drain" {
			continue
		}
		for fn, re := range drainCallRE {
			if !re.MatchString(body) {
				continue
			}
			switch dbDrainCallers[caller] {
			case "stamps":
				if !strings.Contains(body, "stampBackfillRepos(") && !strings.Contains(body, "StampReposChangedOutsideJob(") {
					t.Errorf("%s calls the drain writer %s and is classified as stamping, but its body stamps nothing", caller, fn)
				}
			case "drain":
			default:
				t.Errorf("%s (internal/db) calls the drain writer %s but is not reviewed in dbDrainCallers: stamp the repositories it writes, or classify it", caller, fn)
			}
		}
	}

	// The job, processor and drain classifications hold only while their
	// writers are called from their allowed sites alone, and the phases
	// those sites belong to are built only by covered callers (builtBy,
	// TestPhaseConstructorsAreBuiltOnlyByCoveredCallers).
	root := srctest.Root(t)
	var callWriters []string
	for fn, cov := range pageCacheWriters {
		if cov.how == "job" || cov.how == "processor" || cov.how == "drain" {
			callWriters = append(callWriters, fn)
		}
	}
	for caller, how := range dbDrainCallers {
		if how == "drain" {
			callWriters = append(callWriters, caller)
		}
	}
	callRE := regexp.MustCompile(`\.(` + strings.Join(callWriters, "|") + `)\b`)
	funcs := nonDBFuncParts(t)
	ctorRE := regexp.MustCompile(`\bNewAnalysisCollector\(`)
	examined, phaseOwners := 0, 0
	for _, dir := range []string{"internal", "cmd", "scripts"} {
		_ = filepath.WalkDir(filepath.Join(root, dir), func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			rel, _ := filepath.Rel(root, path)
			rel = filepath.ToSlash(rel)
			if strings.HasPrefix(rel, "internal/db/") {
				return nil
			}
			b, rerr := os.ReadFile(path)
			if rerr != nil {
				return rerr
			}
			src := srctest.StripGoComments(string(b))
			examined++
			for enclosing, part := range srctest.FuncParts(t, src) {
				for _, m := range callRE.FindAllStringSubmatch(part, -1) {
					ok := false
					for a, kind := range jobCallersOf(m[1]) {
						if a != rel && a != srctest.SiteKey(srctest.SiteDir(rel), enclosing) {
							continue
						}
						ok = true
						if kind == "stamps" && !bodyStamps(part, funcs) {
							t.Errorf("%s (%s) writes through %s and is allowed as stamping, but does not stamp the repository it writes", rel, enclosing, m[1])
						}
					}
					if !ok {
						t.Errorf("%s (%s) calls %s — a %s-classified page-cache writer outside its allowed sites (jobCallers): stamp, or reclassify", rel, enclosing, m[1], pageCacheWriters[m[1]].how)
					}
				}
			}
			// The analysis collector is built by the analysis phases' owner
			// alone: the collector file that declares NewAnalysisPhases,
			// where the scheduler's construction moved. Who may build THAT,
			// and how each is covered, is builtBy's NewAnalysisPhases entry.
			ownsPhases := srctest.SiteDir(rel) == "internal/collector" && strings.Contains(src, "\nfunc NewAnalysisPhases(")
			if ownsPhases {
				phaseOwners++
			}
			if ctorRE.MatchString(src) && !ownsPhases && rel != "internal/collector/analysis.go" {
				t.Errorf("%s constructs the analysis collector outside the analysis phases' owner (collector.NewAnalysisPhases, covered by builtBy): its writes would not be covered by CompleteJob or a stamp", rel)
			}
			return nil
		})
	}
	srctest.MinCount(t, "non-db Go files examined", examined, 50)
	if phaseOwners != 1 {
		t.Errorf("%d collector files declare NewAnalysisPhases, want 1: the analysis collector's one permitted builder was not found", phaseOwners)
	}
	for _, sig := range drainEntries {
		if !strings.Contains(srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", sig)), "refreshRepoActivity(") {
			t.Errorf("%s no longer refreshes through refreshRepoActivity (which stamps): its writers are covered by nothing", sig)
		}
	}
}

// nonDBFuncParts is every function of the non-test Go files outside
// internal/db, keyed by its SiteKey.
func nonDBFuncParts(t *testing.T) map[string]string {
	t.Helper()
	root := srctest.Root(t)
	out := map[string]string{}
	for _, dir := range []string{"internal", "cmd", "scripts"} {
		_ = filepath.WalkDir(filepath.Join(root, dir), func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			rel, _ := filepath.Rel(root, path)
			rel = filepath.ToSlash(rel)
			if strings.HasPrefix(rel, "internal/db/") {
				return nil
			}
			b, rerr := os.ReadFile(path)
			if rerr != nil {
				return rerr
			}
			for fn, part := range srctest.FuncParts(t, srctest.StripGoComments(string(b))) {
				if fn != srctest.PackageLevel {
					out[srctest.SiteKey(srctest.SiteDir(rel), fn)] += part
				}
			}
			return nil
		})
	}
	srctest.MinCount(t, "non-db functions", len(out), 500)
	return out
}

// stampingHelpers are the functions a run outside a job may stamp through
// instead of calling StampReposChangedOutsideJob itself (heal-messages
// defers its stamp, round 1 finding 2 of 0.29.123); each is checked to stamp.
var stampingHelpers = []string{srctest.SiteKey("internal/collector", "stampHealBatch")}

// bodyStamps reports whether a function body stamps the repositories it
// wrote: StampReposChangedOutsideJob itself, or a stampingHelpers function
// whose own body does.
func bodyStamps(body string, funcs map[string]string) bool {
	if strings.Contains(body, "StampReposChangedOutsideJob(") {
		return true
	}
	for _, h := range stampingHelpers {
		name := h[strings.Index(h, "|")+1:]
		if strings.Contains(body, name+"(") && strings.Contains(funcs[h], "StampReposChangedOutsideJob(") {
			return true
		}
	}
	return false
}

// coveredSite checks one reviewed caller against its claim.
func coveredSite(t *testing.T, site, how, body string, funcs map[string]string) {
	t.Helper()
	switch {
	case how == "job":
		if !strings.HasPrefix(site, "internal/scheduler|") {
			t.Errorf("%s is classified as the queued job but is not in the scheduler", site)
		}
	case how == "stamps":
		if !bodyStamps(body, funcs) {
			t.Errorf("%s is classified as stamping after its run but its body stamps nothing (StampReposChangedOutsideJob)", site)
		}
	case how == "queue":
		file := strings.Join(fileFuncs(site, funcs), "")
		if !strings.Contains(file, "LockReposForDrain(") || !strings.Contains(file, "ReleaseDrainLock(") {
			t.Errorf("%s is classified as parking the queue row, but its package lacks LockReposForDrain/ReleaseDrainLock", site)
		}
	case strings.HasPrefix(how, "unread: "), strings.HasPrefix(how, "built: "):
	default:
		if _, ok := builtBy[how]; !ok {
			t.Errorf("%s: unknown coverage %q", site, how)
		}
	}
}

// fileFuncs is every function of site's package (its directory).
func fileFuncs(site string, funcs map[string]string) []string {
	dir := site[:strings.Index(site, "|")+1]
	var out []string
	for k, v := range funcs {
		if strings.HasPrefix(k, dir) {
			out = append(out, v)
		}
	}
	return out
}

// TestProcessRepoCallersAreCovered — the staged processor's writers are
// covered only while every Processor.ProcessRepo call is at a reviewed site
// that is the queued job, stamps after its run, or is a method of a phase
// built only by covered callers (0.29.120, D7: the leftover drain's
// synchronous fallback and heal-messages wrote outside any job unstamped).
func TestProcessRepoCallersAreCovered(t *testing.T) {
	funcs := nonDBFuncParts(t)
	seen := map[string]bool{}
	for site, body := range funcs {
		if !strings.Contains(body, ".ProcessRepo(") {
			continue
		}
		seen[site] = true
		how, ok := processRepoCallers[site]
		if !ok {
			t.Errorf("%s calls Processor.ProcessRepo but is not reviewed in processRepoCallers: its staged writes would be served stale by the API until the next collection", site)
			continue
		}
		coveredSite(t, site, how, body, funcs)
	}
	srctest.MinCount(t, "ProcessRepo callers", len(seen), 8)
	for site := range processRepoCallers {
		if !seen[site] {
			t.Errorf("processRepoCallers lists %s, which no longer calls ProcessRepo — remove it", site)
		}
	}
}

// TestPhaseConstructorsAreBuiltOnlyByCoveredCallers — the file-classified
// writers (the facade's, the commit resolver's, the processor's) are covered
// only while their phases are built by covered callers alone.
func TestPhaseConstructorsAreBuiltOnlyByCoveredCallers(t *testing.T) {
	funcs := nonDBFuncParts(t)
	for ctor, allowed := range builtBy {
		self := srctest.SiteKey(ctor[:strings.LastIndex(ctor, ".")], ctor[strings.LastIndex(ctor, ".")+1:])
		seen := 0
		for site, body := range funcs {
			if site == self || !ctorCallRE(ctor, site[:strings.Index(site, "|")]).MatchString(body) {
				continue
			}
			seen++
			how, ok := allowed[site]
			if !ok {
				t.Errorf("%s builds %s, which is not one of its covered callers (builtBy): its writes would be served stale by the API", site, ctor)
				continue
			}
			coveredSite(t, site, how, body, funcs)
		}
		if seen < len(allowed) {
			t.Errorf("%s is built at %d sites but builtBy lists %d — remove the ones that no longer build it", ctor, seen, len(allowed))
		}
	}
}

// stampPlacement checks a stamping writer's body for a stamp in the SAME
// transaction or statement as its data (whole-branch review: only the
// token was checked, and a stamp moved after the commit — the shape PR
// review 5402109493 removed — passed). Accepted: the stamp inlined into the
// writer's SQL (a data-modifying CTE), or a tx.Exec / batch.Queue of it
// before the body's Commit. A stamp on the pool is a separate statement
// that can fail after the data commits. "" means placed correctly.
func stampPlacement(body string) string {
	// The column set inline in the writer's own UPDATE of the repository row
	// (RecordCommitBounds, 0.29.120): the same statement as its data —
	// `data_changed_at = NOW()` / `= CASE … NOW()`, or the column in a
	// multiple-column assignment (round 2 of 0.29.123) followed by the
	// stamp-on-change idiom `THEN NOW() ELSE <alias>.data_changed_at END`.
	// This checks PLACEMENT only — the column is assigned in the writer's
	// own statement, never on the pool after its data — not that the NOW()
	// it finds is the column's value: a NOW() in the WHERE, or at another
	// list position, still passes (decided as a class in round 4, after
	// rounds 3 and 4 each found one more spelling). The value is the runtime
	// tests' job, both sides for each inline-stamping writer:
	// TestRecordCommitBoundsStampsTheRepository (a change stamps) and
	// TestRecordCommitBoundsStampsOnlyAChange (no change, no stamp);
	// TestUpdateRepoMetadataStampsWhenItFillsCreatedAt (both).
	if regexp.MustCompile("(?is)UPDATE\\s+(?:aveloxis_data\\.)?repos\\b[^`]*?(?:\\bdata_changed_at\\s*=\\s*(?:NOW\\(\\)|CASE\\b[^`]*?\\bNOW\\(\\))|(?:\\bSET\\s*|,\\s*)\\([^()]*\\bdata_changed_at\\b[^()]*\\)\\s*=\\s*\\([^`]*?\\bTHEN\\s+NOW\\(\\)\\s+ELSE\\s+(?:\\w+\\.)?data_changed_at\\s+END\\b)").MatchString(withoutSQLComments(body)) {
		return ""
	}
	// The stamp as a statement of its own on the pool (inlined into a pool
	// statement's SQL is that statement, judged below).
	if regexp.MustCompile(`\.pool\.\w+\(ctx,\s*stampRepoCacheStateSQL`).MatchString(body) {
		return "it stamps on the pool, outside its data's transaction"
	}
	commit := strings.Index(body, ".Commit(")
	inTx := strings.Contains(body, ".Begin(")
	call := regexp.MustCompile(`\b(tx|pool)\.(?:Exec|Query|QueryRow)\(`)
	if inl := regexp.MustCompile("`\\s*\\+\\s*stampRepoCacheStateSQL\\s*\\+\\s*`").FindStringIndex(body); inl != nil {
		// Inlined into a statement: the writer's own one-statement write,
		// or, beside a transaction, a statement of that transaction before
		// its Commit (whole-branch review: an inlined stamp on the pool
		// after the Commit was accepted).
		if inTx {
			calls := call.FindAllStringSubmatchIndex(body[:inl[0]], -1)
			if len(calls) == 0 || body[calls[len(calls)-1][2]:calls[len(calls)-1][3]] != "tx" {
				return "its stamp is inlined into a statement outside its transaction"
			}
			if commit >= 0 && commit < inl[0] {
				return "its stamp comes after the transaction's Commit"
			}
		}
		return ""
	}
	loc := regexp.MustCompile(`(?:\btx\.Exec\(ctx,\s*|\bbatch\.Queue\()stampRepoCacheStateSQL`).FindStringIndex(body)
	if loc == nil {
		return "its body has no stamp in its transaction (tx.Exec or batch.Queue of stampRepoCacheStateSQL) nor in its statement"
	}
	if commit < 0 {
		return "its stamp is in no committed transaction"
	}
	if commit < loc[0] {
		return "its stamp comes after the transaction's Commit"
	}
	return ""
}

func TestStampPlacement(t *testing.T) {
	for body, ok := range map[string]bool{
		"tx.Exec(ctx, stampRepoCacheStateSQL+` WHERE`)\n tx.Commit(ctx)":                                                                                                  true,
		"batch.Queue(stampRepoCacheStateSQL+` WHERE`)\n br := tx.SendBatch(); tx.Commit(ctx)":                                                                             true,
		"q := `WITH a AS (...), s AS (` + stampRepoCacheStateSQL + ` WHERE ...)`":                                                                                         true,
		"tx.Commit(ctx)\n tx.Exec(ctx, stampRepoCacheStateSQL+` WHERE`)":                                                                                                  false,
		"tx.Commit(ctx)\n s.pool.Exec(ctx, stampRepoCacheStateSQL+` WHERE`)":                                                                                              false,
		"s.pool.Exec(ctx, stampRepoCacheStateSQL+` WHERE`)":                                                                                                               false,
		"s.pool.Exec(ctx, `WITH r AS (UPDATE ...), s AS (`+stampRepoCacheStateSQL+` WHERE ...)`)":                                                                         true,
		"tx, _ := s.pool.Begin(ctx)\n tx.Exec(ctx, `UPDATE x`)\n tx.Commit(ctx)\n s.pool.Exec(ctx, `WITH n AS (SELECT 1) `+stampRepoCacheStateSQL+` WHERE repo_id = $1`)": false,
		"tx, _ := s.pool.Begin(ctx)\n s.pool.Exec(ctx, `WITH n AS (SELECT 1) `+stampRepoCacheStateSQL+` WHERE x`)\n tx.Commit(ctx)":                                       false,
		"tx, _ := s.pool.Begin(ctx)\n tx.Exec(ctx, `WITH d AS (DELETE ...) `+stampRepoCacheStateSQL+` WHERE x`)\n tx.Commit(ctx)":                                         true,
		"tx.Exec(ctx, stampRepoCacheStateSQL+` WHERE`)":                                                                                                                   false,
		"x := stampRepoCacheStateSQL": false,
		// 0.29.120: the column inline in the writer's own UPDATE of repos.
		"s.pool.Exec(ctx, `UPDATE aveloxis_data.repos r SET first_commit_at = x, data_changed_at = NOW() WHERE r.repo_id = $1`)": true,
		"s.pool.Exec(ctx, `UPDATE aveloxis_data.repos r SET first_commit_at = x WHERE r.repo_id = $1`)":                          false,
		"s.pool.Exec(ctx, `UPDATE aveloxis_data.issues SET closed_at = x, data_changed_at = NOW()`)":                             false,
		// The multiple-column form (round 2 finding 3 of 0.29.123).
		"s.pool.Exec(ctx, `UPDATE aveloxis_data.repos r SET (first_commit_at, data_changed_at) = (SELECT b.f, CASE WHEN b.f IS DISTINCT FROM r.first_commit_at THEN NOW() ELSE r.data_changed_at END FROM (SELECT x AS f) b) WHERE r.repo_id = $1`)": true,
		"s.pool.Exec(ctx, `UPDATE aveloxis_data.repos r SET (first_commit_at, last_commit_at) = (SELECT b.f, NOW() FROM (SELECT x AS f) b) WHERE r.repo_id = $1`)":                                                                                   false,
		// Round 3 finding 4: a NOW() that is not data_changed_at's value.
		"s.pool.Exec(ctx, `UPDATE aveloxis_data.repos r SET (data_changed_at, first_commit_at) = (SELECT r.data_changed_at, NOW()) WHERE r.repo_id = $1`)":                            false,
		"s.pool.Exec(ctx, `UPDATE aveloxis_data.repos r SET (first_commit_at, data_changed_at) = (SELECT b.f, r.data_changed_at FROM (SELECT x AS f) b) WHERE r.updated_at < NOW()`)": false,
	} {
		if got := stampPlacement(body) == ""; got != ok {
			t.Errorf("stampPlacement(%q) accepted=%t, want %t (%s)", body, got, ok, stampPlacement(body))
		}
	}
}

// Round 1 finding 1 (0.29.123): the repos-column matcher reads past a ";"
// inside an SQL comment (UpdateRepoMetadata's "given repo; a DIFFERENT
// incoming ID" hid its created_at write from the registry).
func TestRepoColumnMatcherSeesPastSQLComments(t *testing.T) {
	src := "s.pool.QueryRow(ctx, `\n\tUPDATE aveloxis_data.repos\n\tSET a = $2,\n\t    -- one; two\n\t    created_at = COALESCE(repos.created_at, $8)\n\tWHERE repo_id = $1`)"
	if !repoColumnWriteRE.MatchString(withoutSQLComments(src)) {
		t.Error("an UPDATE of repos that sets created_at after a commented ';' must match")
	}
	if repoColumnWriteRE.MatchString(withoutSQLComments("s.pool.Exec(ctx, `UPDATE aveloxis_data.repos SET repo_name = $2 WHERE repo_id = $1`)")) {
		t.Error("an UPDATE of repos that sets no read column must not match")
	}
	// The multiple-column form (round 2 finding 3 of 0.29.123): a listed
	// read column is written; one only on the right side is not.
	if !repoColumnWriteRE.MatchString("s.pool.Exec(ctx, `UPDATE aveloxis_data.repos r SET\n (first_commit_at, last_commit_at) = (SELECT 1, 2) WHERE r.repo_id = $1`)") {
		t.Error("SET (first_commit_at, ...) = (...) writes a read column and must match")
	}
	if repoColumnWriteRE.MatchString("s.pool.Exec(ctx, `UPDATE aveloxis_data.repos r SET (repo_name, repo_owner) = (SELECT r.repo_git, COALESCE(r.first_commit_at, NOW())) WHERE r.repo_id = $1`)") {
		t.Error("a read column only on the right side of a multiple-column SET must not match")
	}
}
