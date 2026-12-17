// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// repo_dedup.go — store layer for `aveloxis dedup-repos` (v0.25.32).
//
// GitHub and GitLab treat owner/repo paths case-insensitively, but
// repos.repo_git was byte-exact-unique, so bulk-pasted case variants of
// already-tracked repos created full duplicate rows that each collected
// the same repository twice (1,220 pairs on the production fleet). This
// file merges each duplicate group down to one winner:
//
//   - winner = MIN(repo_id) — the oldest row, referenced the longest.
//     A wrong-cased winner is harmless: the Phase 0 case self-heal
//     (HealRepoCaseDrift) corrects its spelling on the next collection.
//   - group/user links (aveloxis_ops.user_repos) are repointed to the
//     winner so every group that referenced either variant keeps seeing
//     the repo.
//   - SHARED-COPY rows are repointed, never deleted. Tables whose unique
//     key is global rather than per-repo (messages: UNIQUE
//     (platform_msg_id, platform_id); commit_comment_ref; email_message)
//     hold ONE row for the pair — whichever variant collected first owns
//     it. Deleting "the loser's" rows there would destroy the only copy
//     or trip the winner's RESTRICT refs. contributor_repo is
//     deliberately NOT touched (v0.25.34): it is the breadth worker's
//     observational record keyed by the numeric gh_repo_id, not a
//     catalog reference.
//   - per-repo duplicated child data (issues, PRs, commits, ... — all
//     keyed UNIQUE (repo_id, platform_*)) is byte-duplicate of the
//     winner's and is hard-deleted leaves-first, then the loser repos
//     row itself is deleted. Nothing is lost: the winner holds the same
//     data.
//
// One transaction per pair; idempotent across runs (resolved pairs drop
// out of the candidate set). Pairs with either side mid-collection
// (status='collecting') are left out of the batch window (the dry-run
// sample and the end-of-run remaining count report them), and the
// LOSER's queue row is re-checked FOR UPDATE inside each pair
// transaction — a loser is never deleted out from under a worker (the
// winner is only ever repointed onto, so a winner claimed mid-pair is
// harmless).

package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// RepoDupPair is one case-variant duplicate pair: the winner that
// survives and the loser that merges into it.
type RepoDupPair struct {
	LowerGit   string
	WinnerID   int64
	WinnerGit  string
	WinnerName string
	LoserID    int64
	LoserGit   string
	// GroupSize is the number of case variants sharing LowerGit. All
	// production groups are pairs (2); larger groups drain one loser per
	// pass.
	GroupSize int
	// Last-collected timestamps for dry-run visibility (nil = never).
	WinnerLastCollected *time.Time
	LoserLastCollected  *time.Time
	// Collecting is true when either side's queue row is mid-collection;
	// the batch window excludes such pairs (v0.28.18) and the dry-run
	// sample shows them flagged.
	Collecting bool
	// IsRename marks a reconcile-repos rename pair (DedupRenamedRepoPair):
	// the winner is the redirect target, and the loser's stored forge ID
	// may belong to a repository that held the old URL before, so the
	// merge does not copy it (v0.29.63 review round 4).
	IsRename bool
}

// repoDupCandidatesSQL is the shared candidate query. Winner =
// MIN(repo_id); the LATERAL picks the lowest-id loser so >2-variant
// groups drain deterministically. Scoped to forge platforms — generic
// git hosts (platform 3) may legitimately be case-sensitive, so their
// case variants are NOT duplicates. $2 = TRUE drops mid-collection
// pairs from the window (the batch loop's shape — see
// DedupCaseVariantReposBatch); FALSE keeps them, flagged, for dry-run
// display.
const repoDupCandidatesSQL = `
	WITH dup_groups AS (
		SELECT LOWER(repo_git) AS lower_git,
		       MIN(repo_id)    AS winner_id,
		       COUNT(*)        AS group_size
		FROM aveloxis_data.repos
		WHERE platform_id IN (1, 2)
		GROUP BY LOWER(repo_git)
		HAVING COUNT(*) > 1
	), candidates AS (
		SELECT g.lower_git,
		       g.winner_id,
		       w.repo_git   AS winner_git,
		       w.repo_name  AS winner_name,
		       l.repo_id    AS loser_id,
		       l.repo_git   AS loser_git,
		       g.group_size,
		       qw.last_collected AS winner_last_collected,
		       ql.last_collected AS loser_last_collected,
		       (COALESCE(qw.status, '') = 'collecting'
		        OR COALESCE(ql.status, '') = 'collecting') AS collecting
		FROM dup_groups g
		JOIN aveloxis_data.repos w ON w.repo_id = g.winner_id
		JOIN LATERAL (
			SELECT r.repo_id, r.repo_git
			FROM aveloxis_data.repos r
			WHERE LOWER(r.repo_git) = g.lower_git
			  AND r.platform_id IN (1, 2)
			  AND r.repo_id <> g.winner_id
			ORDER BY r.repo_id
			LIMIT 1
		) l ON TRUE
		LEFT JOIN aveloxis_ops.collection_queue qw ON qw.repo_id = g.winner_id
		LEFT JOIN aveloxis_ops.collection_queue ql ON ql.repo_id = l.repo_id
	)
	SELECT lower_git, winner_id, winner_git, winner_name, loser_id, loser_git,
	       group_size, winner_last_collected, loser_last_collected, collecting
	FROM candidates
	WHERE NOT ($2::boolean AND collecting)
	ORDER BY lower_git
	LIMIT $1`

// CountCaseVariantRepoDups returns the number of unresolved case-variant
// duplicate groups among forge-platform repos.
func CountCaseVariantRepoDups(ctx context.Context, store *PostgresStore) (int, error) {
	var n int
	err := store.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT 1
			FROM aveloxis_data.repos
			WHERE platform_id IN (1, 2)
			GROUP BY LOWER(repo_git)
			HAVING COUNT(*) > 1
		) dup`).Scan(&n)
	return n, err
}

// SampleCaseVariantRepoDups returns up to limit candidate pairs for
// dry-run display — mid-collection pairs included, flagged Collecting.
func SampleCaseVariantRepoDups(ctx context.Context, store *PostgresStore, limit int) ([]RepoDupPair, error) {
	return sampleCaseVariantRepoDups(ctx, store, limit, false)
}

// sampleCaseVariantRepoDups is the candidate read behind both the
// dry-run sample and the batch loop; excludeCollecting = TRUE is the
// batch's window (a mid-collection pair at the head of the lower_git
// order must not occupy a slot every round).
func sampleCaseVariantRepoDups(ctx context.Context, store *PostgresStore, limit int, excludeCollecting bool) ([]RepoDupPair, error) {
	rows, err := store.pool.Query(ctx, repoDupCandidatesSQL, limit, excludeCollecting)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var pairs []RepoDupPair
	for rows.Next() {
		var p RepoDupPair
		if err := rows.Scan(&p.LowerGit, &p.WinnerID, &p.WinnerGit, &p.WinnerName,
			&p.LoserID, &p.LoserGit, &p.GroupSize,
			&p.WinnerLastCollected, &p.LoserLastCollected, &p.Collecting); err != nil {
			return pairs, err
		}
		pairs = append(pairs, p)
	}
	return pairs, rows.Err()
}

// errPairCollecting signals that the loser transitioned to 'collecting'
// between the candidate query and the pair transaction — skip, don't
// delete a repo out from under its worker.
var errPairCollecting = errors.New("pair is mid-collection")

// DedupCaseVariantReposBatch merges up to batchSize pairs, one
// transaction each. Returns how many merged and how many were skipped
// because a side was mid-collection. Callers loop until merged == 0;
// resolved pairs drop out of the candidate set, so re-runs are no-ops.
//
// The batch's candidate window EXCLUDES mid-collection pairs (v0.28.18):
// the window is the first batchSize groups in lower_git order, so a
// batchSize-long run of collecting pairs at the head (one 33-hour
// leftover drain per pair is a production shape) used to fill every
// round with skips, the loop read merged == 0 as "done", and no pair
// beyond the head was ever reached — the SR-19 "rerun until 0 pairs"
// contract could not converge. skippedCollecting now counts only the
// in-transaction race (a side claimed between the read and the FOR
// UPDATE); the CLI reports the groups still remaining afterwards.
func DedupCaseVariantReposBatch(ctx context.Context, store *PostgresStore, batchSize int) (merged, skippedCollecting int, err error) {
	// v0.28.18: refuse, naming the fix, rather than sequential-scan
	// email_message per pair (the gate's doc has the shape).
	if err := emailMessageFKIndexesReadyFor(ctx, store.pool, "repos"); err != nil {
		return 0, 0, err
	}
	if batchSize <= 0 {
		return 0, 0, fmt.Errorf("batchSize must be positive, got %d", batchSize)
	}
	pairs, err := sampleCaseVariantRepoDups(ctx, store, batchSize, true)
	if err != nil {
		return 0, 0, fmt.Errorf("load dedup candidates: %w", err)
	}
	for _, pair := range pairs {
		// Belt: the window excludes collecting pairs; kept so a caller
		// handing in a dry-run sample still skips them.
		if pair.Collecting {
			skippedCollecting++
			continue
		}
		// v0.27.114: bounded 40P01 retry per pair — a pair transaction
		// picked as the deadlock victim (concurrent collection writes,
		// or migration DDL beside a live serve) rolls back cleanly, and
		// "re-run" is already the documented recovery, so retry inline
		// instead of failing the whole command run. Non-deadlock errors
		// (incl. the errPairCollecting sentinel) pass through untouched.
		perr := store.withRetry(ctx, func(ctx context.Context) error {
			return dedupOnePair(ctx, store, pair)
		})
		if perr != nil {
			if errors.Is(perr, errPairCollecting) {
				skippedCollecting++
				continue
			}
			return merged, skippedCollecting, fmt.Errorf(
				"dedup %s (loser repo_id=%d -> winner repo_id=%d): %w",
				pair.LowerGit, pair.LoserID, pair.WinnerID, perr)
		}
		merged++

		// Post-merge: a winner that has never been collected gets
		// enqueued immediately. This is what makes the simple
		// MIN(repo_id) winner rule safe when the data-less side wins —
		// it just collects fresh.
		var collected bool
		qerr := store.pool.QueryRow(ctx,
			`SELECT last_collected IS NOT NULL FROM aveloxis_ops.collection_queue WHERE repo_id = $1`,
			pair.WinnerID).Scan(&collected)
		if errors.Is(qerr, pgx.ErrNoRows) || (qerr == nil && !collected) {
			if eerr := store.EnqueueRepo(ctx, pair.WinnerID, 100); eerr != nil {
				return merged, skippedCollecting, fmt.Errorf(
					"enqueue never-collected winner repo_id=%d: %w", pair.WinnerID, eerr)
			}
		}
	}
	return merged, skippedCollecting, nil
}

// loserJoinDeletes removes grandchild rows that carry NO repo_id column
// and must go before their parents. Each SQL takes $1 = loser repo_id.
var loserJoinDeletes = []struct {
	label string
	sql   string
}{
	{"pull_request_teams", `DELETE FROM aveloxis_data.pull_request_teams
		WHERE pull_request_id IN (SELECT pull_request_id FROM aveloxis_data.pull_requests WHERE repo_id = $1)`},
	{"pull_request_analysis", `DELETE FROM aveloxis_data.pull_request_analysis
		WHERE pull_request_id IN (SELECT pull_request_id FROM aveloxis_data.pull_requests WHERE repo_id = $1)`},
	{"pull_request_repo", `DELETE FROM aveloxis_data.pull_request_repo
		WHERE pr_repo_meta_id IN (SELECT pr_meta_id FROM aveloxis_data.pull_request_meta WHERE repo_id = $1)`},
	{"commit_parents", `DELETE FROM aveloxis_data.commit_parents
		WHERE cmt_id IN (SELECT cmt_id FROM aveloxis_data.commits WHERE repo_id = $1)`},
	{"library_dependencies", `DELETE FROM aveloxis_data.library_dependencies
		WHERE library_id IN (SELECT library_id FROM aveloxis_data.libraries WHERE repo_id = $1)`},
	{"library_version", `DELETE FROM aveloxis_data.library_version
		WHERE library_id IN (SELECT library_id FROM aveloxis_data.libraries WHERE repo_id = $1)`},
}

// loserRepoIDDeletes are the loser's per-repo duplicated child tables,
// hard-deleted as `DELETE FROM <table> WHERE repo_id = $1` in FK-safe
// leaves-first order: issue children -> review children -> reviews ->
// PR children -> issues/pull_requests -> commits -> repo-level tables.
// Every row here is byte-duplicate of the winner's collection of the
// same repository.
var loserRepoIDDeletes = []string{
	// message-bridge rows (reference the shared messages rows, which are
	// repointed — the loser's bridges duplicate the winner's)
	"aveloxis_data.issue_message_ref",
	"aveloxis_data.pull_request_review_message_ref",
	"aveloxis_data.pull_request_message_ref",
	"aveloxis_data.review_comments",
	// issue children
	"aveloxis_data.issue_labels",
	"aveloxis_data.issue_assignees",
	"aveloxis_data.issue_events",
	// PR children (reviews after their own children above)
	"aveloxis_data.pull_request_reviews",
	"aveloxis_data.pull_request_labels",
	"aveloxis_data.pull_request_assignees",
	"aveloxis_data.pull_request_reviewers",
	"aveloxis_data.pull_request_approvals",
	"aveloxis_data.pull_request_commits",
	"aveloxis_data.pull_request_files",
	"aveloxis_data.pull_request_events",
	"aveloxis_data.pull_request_meta",
	// parents
	"aveloxis_data.issues",
	"aveloxis_data.pull_requests",
	// git-side
	"aveloxis_data.commit_messages",
	"aveloxis_data.commits",
	// repo-level (no inter-dependencies; records before insights for
	// safety, everything else order-free)
	"aveloxis_data.releases",
	"aveloxis_data.repo_info",
	"aveloxis_data.repo_clones",
	// v0.29.118 GitHub traffic: per-repo reads like repo_clones above.
	"aveloxis_data.repo_views",
	"aveloxis_data.repo_traffic_paths",
	"aveloxis_data.repo_traffic_referrers",
	"aveloxis_data.repo_traffic_windows",
	"aveloxis_data.repo_traffic_weeks",
	"aveloxis_data.repo_badging",
	"aveloxis_data.dei_badging",
	"aveloxis_data.repo_insights_records",
	"aveloxis_data.repo_insights",
	"aveloxis_data.repo_dependencies",
	"aveloxis_data.repo_deps_libyear",
	// v0.29.159: the loser's coverage record describes the loser's
	// inventory, which goes with it; the winner keeps its own.
	"aveloxis_data.repo_dependency_coverage",
	// v0.29.164: the loser's notes go with its inventory.
	"aveloxis_data.repo_inventory_notes",
	"aveloxis_data.repo_declared_repositories",
	"aveloxis_data.repo_deps_scorecard",
	"aveloxis_data.repo_deps_vulnerabilities",
	// v0.27.11 lockfile inventory + direct-dep resolutions: per-repo
	// analysis snapshots, regenerated by the winner's next analysis
	// pass — plain per-repo delete is correct.
	"aveloxis_data.repo_lockfiles",
	"aveloxis_data.repo_lockfile_packages",
	"aveloxis_data.repo_lockfile_edges",
	"aveloxis_data.repo_sbom_scans",
	"aveloxis_data.libraries",
	"aveloxis_data.lstm_anomaly_results",
	"aveloxis_data.topic_model_meta",
	"aveloxis_data.repo_cluster_messages",
	"aveloxis_data.repo_topic",
	"aveloxis_data.repo_labor",
	// The facade's daily commit fold (FK to repos): the loser's rows count
	// the same commits as the winner's (its commits are deleted above), so
	// dropping them loses nothing.
	"aveloxis_data.repo_commit_daily",
	"aveloxis_data.repo_meta",
	"aveloxis_data.repo_stats",
	"aveloxis_data.message_analysis_summary",
	"aveloxis_data.message_sentiment_summary",
	"aveloxis_data.repo_distribution",
	"aveloxis_data.repo_distribution_manifest",
}

// loserHygieneDeletes covers tables that carry a repo_id column with NO
// foreign key: derived aggregates (rebuilt by RefreshAllRepoAggregates),
// history snapshots, scancode results, and network exports. Deleting the
// loser's rows keeps analytics from double-counting; nothing references
// them.
var loserHygieneDeletes = []string{
	"aveloxis_data.dm_repo_annual",
	"aveloxis_data.dm_repo_monthly",
	"aveloxis_data.dm_repo_weekly",
	"aveloxis_data.repo_info_history",
	"aveloxis_data.repo_deps_libyear_history",
	"aveloxis_data.repo_deps_scorecard_history",
	"aveloxis_data.repo_labor_history", // v0.27.7: rotated scc snapshots (no FK — LIKE doesn't copy them)
	"aveloxis_data.repo_distribution_history",
	"aveloxis_data.repo_distribution_manifest_history",
	"aveloxis_scan.scancode_scans",
	"aveloxis_scan.scancode_file_results",
	"aveloxis_scan.scancode_scans_history",
	"aveloxis_scan.scancode_file_results_history",
	"aveloxis_data.historical_repo_urls",
	"aveloxis_data.topic_model_event",
	"aveloxis_ops.network_weighted_commits",
	"aveloxis_ops.network_weighted_issues",
	"aveloxis_ops.network_weighted_pr_reviews",
	"aveloxis_ops.network_weighted_prs",
}

// Deliberately untouched: aveloxis_ops.worker_history (audit log of what
// each worker did — historical fact, not repo state) and the
// Augur-legacy no-write-path tables (repos_fetch_log, working_commits,
// repo_test_coverage, network_beyond_augur*).

// repointGroupLinksSQL and repointStarsSQL move a merged duplicate's
// user-facing links ($1 loser, $2 winner) onto the repository that stays, as
// ONE statement each: the delete and the insert read one snapshot, so a link
// a user adds to the loser while the merge runs is either moved (it existed
// when the statement ran) or refused at the merge's commit by the loser's
// delete (the fail-safe), never seen by the delete and missed by the insert
// (the fresh review of the fifth round's fix: two statements had that window
// once the row lock let the star's FK check through; group links had it
// before). Group links have no FK to repos, so their fail-safe is the link
// insert's FOR SHARE on the repository row (insertLinksSQL, Copilot PR #252
// twelfth review): a late link waits for the merge and then finds the loser
// gone. Shared by the dedup merge and the dataless rename heal.
const repointGroupLinksSQL = `
			WITH moved AS (DELETE FROM aveloxis_ops.user_repos WHERE repo_id = $1 RETURNING group_id)
			INSERT INTO aveloxis_ops.user_repos (group_id, repo_id)
			SELECT group_id, $2 FROM moved
			ON CONFLICT DO NOTHING`

const repointStarsSQL = `
			WITH moved AS (DELETE FROM aveloxis_ops.user_repo_stars WHERE repo_id = $1 RETURNING user_id)
			INSERT INTO aveloxis_ops.user_repo_stars (user_id, repo_id)
			SELECT user_id, $2 FROM moved
			ON CONFLICT DO NOTHING`

// dedupPairSteps are the statements that move the loser's rows onto the
// winner, in order, each under the name dedupOnePair logs and reports it
// by. The arguments each takes are dedupOnePair's (stepArgs, by the same
// name). A package-level list, so that the write-policy check runs every
// statement through dedupPairStepSQL.
var dedupPairSteps = []struct {
	label string
	sql   string
}{
	// One statement each (delete + insert on one snapshot; repo_gone.go).
	{"repoint user_repos", repointGroupLinksSQL},
	// v0.27.4: per-user stars are links like user_repos — repoint so
	// a user who starred either case variant keeps their star.
	{"repoint user_repo_stars", repointStarsSQL},
	{"delete loser collection_queue", `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1`},
	{"delete loser collection_status", `DELETE FROM aveloxis_ops.collection_status WHERE repo_id = $1`},
	{"delete loser staging", `DELETE FROM aveloxis_ops.staging WHERE repo_id = $1`},
	{"repoint mailing_list_staging", `UPDATE aveloxis_ops.mailing_list_staging SET repo_id = $2 WHERE repo_id = $1`},
	// v0.29.62: a forge-ID change is a fact about the upstream
	// repository both variants point at, and an adopted one is the
	// operator's record — repoint it, then drop the duplicates. When
	// the winner already holds the same change the two MERGE (v0.29.63,
	// round-2 #12 on v0.29.62: DO NOTHING deleted an adoption made on
	// the loser); the span covers both observations.
	//
	// First, for a case-variant pair, the winner's EMPTY forge ID is
	// filled from the loser's — fill-empty-only, the policy every
	// platform_repo_id writer follows (v0.29.63 review round 3: the
	// winner is the oldest row and often has none; both rows name the
	// same URL). A rename pair skips the fill (IsRename).
	//
	// Then the loser's adoptions (adopted_at, adopted_by and note
	// together) carry only when the winner now stores what the LOSER
	// stored, or stores nothing: the moves are then true of the winner,
	// or at least nothing it stores contradicts them yet. The empty
	// case is a rename pair's (no fill), where dropping to pending
	// discarded the operator's record for good (v0.29.64 review
	// round 1). Otherwise "adopted" would claim a move that never
	// happened on this row (round 1; round 4 found "unless the winner
	// stores the old ID" carrying a chain's later link onto a winner at
	// its start, which the Adopt button could then never finish). Such
	// changes arrive PENDING and are adopted in order. Dedup never
	// overwrites a stored forge ID.
	//
	// Accepted residual (v0.29.65 review round 2, declined): if the
	// rename winner's first scan then fills a DIFFERENT forge ID (the
	// old URL held another repository before the rename), the page
	// shows an adoption whose new ID the row never stored, and only
	// SQL undoes it. That needs an adoption, a later delete-recreate
	// and a rename at the old URL; the alternative discards the
	// adoption on every rename.
	//
	// The fill step: $2 is empty (and the step writes nothing) when the
	// loser has no stored forge ID, and for every rename pair.
	{"fill winner's empty forge ID", `
			UPDATE aveloxis_data.repos SET platform_repo_id = $2
			 WHERE repo_id = $1 AND COALESCE(platform_repo_id, '') = '' AND $2 <> ''`},
	{"repoint repo_forge_id_changes", `
			INSERT INTO aveloxis_data.repo_forge_id_changes AS c
				(repo_id, old_forge_id, new_forge_id, first_observed_at, last_observed_at, forge_created_at, adopted_at, adopted_by, note,
				 observed_private, tool_source, tool_version, data_source, data_collection_date)
			SELECT $2, l.old_forge_id, l.new_forge_id, l.first_observed_at, l.last_observed_at, l.forge_created_at,
			       CASE WHEN carries THEN l.adopted_at END,
			       CASE WHEN carries THEN l.adopted_by ELSE '' END,
			       CASE WHEN carries THEN l.note ELSE '' END,
			       -- 0.29.140 (Copilot PR #252, third review): the listing's
			       -- visibility moves with the observation; on a conflict the
			       -- LATER observation's answer wins (below).
			       l.observed_private,
			       -- The moved row keeps its provenance (PR #212 review: an
			       -- INSERT without these restamped it with this binary and NOW()).
			       l.tool_source, l.tool_version, l.data_source, l.data_collection_date
			  FROM aveloxis_data.repo_forge_id_changes l
			  CROSS JOIN LATERAL (
			      SELECT l.adopted_at IS NOT NULL AND EXISTS (
			          SELECT 1 FROM aveloxis_data.repos w
			           WHERE w.repo_id = $2 AND COALESCE(w.platform_repo_id, '') IN ('', $3)) AS carries) k
			 WHERE l.repo_id = $1
			ON CONFLICT (repo_id, old_forge_id, new_forge_id) DO UPDATE SET
				first_observed_at = LEAST(c.first_observed_at, EXCLUDED.first_observed_at),
				last_observed_at  = GREATEST(c.last_observed_at, EXCLUDED.last_observed_at),
				forge_created_at  = COALESCE(c.forge_created_at, EXCLUDED.forge_created_at),
				observed_private  = CASE WHEN EXCLUDED.last_observed_at > c.last_observed_at THEN EXCLUDED.observed_private
				                         WHEN EXCLUDED.last_observed_at < c.last_observed_at THEN c.observed_private
				                         ELSE COALESCE(c.observed_private, EXCLUDED.observed_private) END,
				adopted_at = CASE WHEN c.adopted_at IS NULL THEN EXCLUDED.adopted_at ELSE c.adopted_at END,
				adopted_by = CASE WHEN c.adopted_at IS NULL THEN EXCLUDED.adopted_by ELSE c.adopted_by END,
				note       = CASE WHEN c.adopted_at IS NULL THEN EXCLUDED.note ELSE c.note END`},
	{"delete loser repo_forge_id_changes", `DELETE FROM aveloxis_data.repo_forge_id_changes WHERE repo_id = $1`},
	// 0.29.140: the loser's gone episodes are observations about the
	// same upstream — carried to the winner. The invariant "an open
	// episode ⇔ the row's current gone state" holds across the merge
	// (round 2 F1): the loser's OPEN episode arrives CLOSED by this
	// merge when the winner is reachable (no stamp), and folds into the
	// winner's open episode when the winner is gone itself — one outage
	// seen twice, starting at the earlier observation — unless either
	// row holds evidence the upstream was reachable after it began,
	// which ends it there (Copilot PR #252, sixteenth review, and its two
	// L10 passes; carryGoneHistorySQL).
	// Copilot PR #252: the carry below reads the winner's gone state; a
	// clearer beside this transaction (prelim, the recheck, an adoption)
	// updates that same repos row, so the row lock taken first
	// serialises them — the winner's state the carry reads is the state
	// it commits against.
	{"repoint repo_gone_history", carryGoneHistorySQL},
	{"delete loser repo_gone_history", `DELETE FROM aveloxis_data.repo_gone_history WHERE repo_id = $1`},

	// --- Step 2: shared-copy repoints (UPDATE, never DELETE). These
	// tables are globally unique — the pair shares ONE row, owned by
	// whichever variant collected first. Unique keys exclude repo_id,
	// so the repoint can't conflict.
	{"repoint messages", `UPDATE aveloxis_data.messages SET repo_id = $2 WHERE repo_id = $1`},
	{"repoint email_message.repo_id", `UPDATE aveloxis_data.email_message SET repo_id = $2 WHERE repo_id = $1`},
	{"repoint email_message.signaled_repo_id", `UPDATE aveloxis_data.email_message SET signaled_repo_id = $2 WHERE signaled_repo_id = $1`},
	{"repoint commit_comment_ref", `UPDATE aveloxis_data.commit_comment_ref SET repo_id = $2 WHERE repo_id = $1`},
	// contributor_repo is DELIBERATELY not touched (v0.25.34). It is
	// the breadth worker's observational record of each contributor's
	// GitHub-WIDE event stream: its repo_git values overwhelmingly
	// reference repos Aveloxis does not track, it has no FK to repos,
	// and its stable repo key is the numeric gh_repo_id (case-immune).
	// The v0.25.32 repoint rewrote observational history AND
	// sequential-scanned the 51M-row table once per pair.
	{"migrate foundation_membership", `
			INSERT INTO aveloxis_ops.foundation_membership (foundation, status, project_name, homepage_url, repo_url)
			SELECT foundation, status, project_name, homepage_url, $2
			FROM aveloxis_ops.foundation_membership WHERE repo_url = $1
			ON CONFLICT DO NOTHING`},
	{"delete loser foundation_membership", `DELETE FROM aveloxis_ops.foundation_membership WHERE repo_url = $1`},

	// --- Step 2b: email_message links into the loser's issue/PR/
	// review trees (mailing-list projection, v0.25.7). Remap each
	// link to the winner's equivalent row by platform ID so the
	// bridge survives the merge; clear any leftover links whose
	// winner equivalent doesn't exist (their NO-ACTION-deferred FKs
	// would otherwise fail the transaction at COMMIT once the loser
	// rows are deleted).
	{"remap email_message issue links", `
			UPDATE aveloxis_data.email_message em
			SET linked_issue_id = wi.issue_id
			FROM aveloxis_data.issues li
			JOIN aveloxis_data.issues wi
			  ON wi.repo_id = $2 AND wi.platform_issue_id = li.platform_issue_id
			WHERE em.linked_issue_id = li.issue_id AND li.repo_id = $1`},
	{"clear unmapped email_message issue links", `
			UPDATE aveloxis_data.email_message SET linked_issue_id = NULL
			WHERE linked_issue_id IN (SELECT issue_id FROM aveloxis_data.issues WHERE repo_id = $1)`},
	{"remap email_message PR links", `
			UPDATE aveloxis_data.email_message em
			SET linked_pull_request_id = wp.pull_request_id
			FROM aveloxis_data.pull_requests lp
			JOIN aveloxis_data.pull_requests wp
			  ON wp.repo_id = $2 AND wp.platform_pr_id = lp.platform_pr_id
			WHERE em.linked_pull_request_id = lp.pull_request_id AND lp.repo_id = $1`},
	{"clear unmapped email_message PR links", `
			UPDATE aveloxis_data.email_message SET linked_pull_request_id = NULL
			WHERE linked_pull_request_id IN (SELECT pull_request_id FROM aveloxis_data.pull_requests WHERE repo_id = $1)`},
	{"remap email_message review links", `
			UPDATE aveloxis_data.email_message em
			SET linked_pr_review_id = wr.pr_review_id
			FROM aveloxis_data.pull_request_reviews lr
			JOIN aveloxis_data.pull_request_reviews wr
			  ON wr.repo_id = $2 AND wr.platform_review_id = lr.platform_review_id
			WHERE em.linked_pr_review_id = lr.pr_review_id AND lr.repo_id = $1`},
	{"clear unmapped email_message review links", `
			UPDATE aveloxis_data.email_message SET linked_pr_review_id = NULL
			WHERE linked_pr_review_id IN (SELECT pr_review_id FROM aveloxis_data.pull_request_reviews WHERE repo_id = $1)`},

	// --- Step 2c: cross-repo review links (v0.25.33). Review
	// comments used to resolve their parent review via a
	// globally-scoped FindReviewDBID (repo-scoped since v0.25.33),
	// so WINNER-owned bridge rows can point at LOSER-owned
	// pull_request_reviews rows — the 2026-07-08 production failure
	// (SQLSTATE 23503 on review_comments_pr_review_id_fkey). Remap
	// every bridge row (ANY repo_id) from a loser review to the
	// winner's copy of the same review; delete the leftovers with no
	// winner equivalent. No bridge may still reference a loser
	// review when Step 4 deletes them.
	//
	// v0.27.49 COLLISION GUARD: the original v0.25.33 note said
	// "neither table has a unique key involving pr_review_id, so
	// the remaps cannot conflict" — TRUE then, FALSE since
	// v0.27.15 created uq_pr_review_msg_ref (pr_review_id,
	// msg_id). Both copies of a duplicated repo share the SAME
	// messages rows (UNIQUE platform_msg_id/platform_id/msg_kind),
	// so the winner usually ALREADY holds the (winner_review,
	// msg) link the remap would create → 23505 (the 2026-07-22
	// reconcile-repos failure wave). The msg_ref remap now skips
	// rows whose winner-equivalent link exists; the blanket
	// delete below removes them (the winner already has that
	// link — dropping the loser's copy loses nothing).
	// review_comments' uniques don't involve pr_review_id, so its
	// remap stays unguarded.
	{"remap cross-repo review_comments", `
			UPDATE aveloxis_data.review_comments rc SET pr_review_id = wr.pr_review_id
			FROM aveloxis_data.pull_request_reviews lr
			JOIN aveloxis_data.pull_request_reviews wr
			  ON wr.repo_id = $2 AND wr.platform_review_id = lr.platform_review_id
			WHERE rc.pr_review_id = lr.pr_review_id AND lr.repo_id = $1`},
	{"delete unmappable review_comments cross-links", `
			DELETE FROM aveloxis_data.review_comments WHERE pr_review_id IN
			(SELECT pr_review_id FROM aveloxis_data.pull_request_reviews WHERE repo_id = $1)`},
	{"remap cross-repo pull_request_review_message_ref", `
			UPDATE aveloxis_data.pull_request_review_message_ref mr SET pr_review_id = wr.pr_review_id
			FROM aveloxis_data.pull_request_reviews lr
			JOIN aveloxis_data.pull_request_reviews wr
			  ON wr.repo_id = $2 AND wr.platform_review_id = lr.platform_review_id
			WHERE mr.pr_review_id = lr.pr_review_id AND lr.repo_id = $1
			  AND NOT EXISTS (
			      SELECT 1 FROM aveloxis_data.pull_request_review_message_ref x
			      WHERE x.pr_review_id = wr.pr_review_id AND x.msg_id = mr.msg_id)`},
	{"delete unmappable pull_request_review_message_ref cross-links", `
			DELETE FROM aveloxis_data.pull_request_review_message_ref WHERE pr_review_id IN
			(SELECT pr_review_id FROM aveloxis_data.pull_request_reviews WHERE repo_id = $1)`},
}

// dedupPairStepSQL is the statement of the i-th of dedupPairSteps.
func dedupPairStepSQL(i int) string { return dedupPairSteps[i].sql }

// The statements of dedupOnePair's three delete passes, for the i-th of
// their lists.
func loserJoinDeleteSQL(i int) string { return loserJoinDeletes[i].sql }

func loserRepoIDDeleteSQL(i int) string {
	table := loserRepoIDDeletes[i]
	return fmt.Sprintf(`DELETE FROM %s WHERE repo_id = $1`, table)
}

func loserHygieneDeleteSQL(i int) string {
	table := loserHygieneDeletes[i]
	return fmt.Sprintf(`DELETE FROM %s WHERE repo_id = $1`, table)
}

// dedupOnePair merges one loser into its winner inside a single
// transaction. Statement order matters — most child FKs are ON DELETE
// RESTRICT, which checks immediately even though the constraints are
// DEFERRABLE (RESTRICT cannot be deferred; verified empirically in
// v0.22.7).
func dedupOnePair(ctx context.Context, store *PostgresStore, pair RepoDupPair) error {
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer tx.Rollback(ctx)

	// Re-check the loser's queue status under lock: a worker can claim
	// the repo between the candidate query and this transaction.
	// Deleting a 'collecting' repo's rows would corrupt the in-flight
	// job (its CompleteJob would also resurrect a queue row for a repo
	// we just deleted).
	// Both repos rows first, in id order, before the queue row (Copilot PR
	// #252, third review): the gone writers go repos row → queue row, so the
	// merge agrees with them, and neither row can gain a gone episode
	// between the history carry below and the loser's delete.
	if _, err := tx.Exec(ctx, lockRepoRowsSQL, []int64{pair.LoserID, pair.WinnerID}); err != nil {
		return fmt.Errorf("lock repository rows: %w", err)
	}
	var loserStatus string
	err = tx.QueryRow(ctx,
		`SELECT COALESCE(status, '') FROM aveloxis_ops.collection_queue
		 WHERE repo_id = $1 FOR UPDATE`, pair.LoserID).Scan(&loserStatus)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("lock loser queue row: %w", err)
	}
	if loserStatus == "collecting" {
		return errPairCollecting
	}

	exec := func(label, sql string, args ...any) error {
		if _, e := tx.Exec(ctx, sql, args...); e != nil {
			return fmt.Errorf("%s: %w", label, e)
		}
		return nil
	}

	// The loser's forge ID, read under this transaction for the forge-ID
	// steps below (v0.29.63 review rounds 3–4). A loser deleted since the
	// candidate query (pgx.ErrNoRows, the typed not-found) is ABSENT: every
	// step then touches nothing, as before this read existed. Any other
	// error stops the merge (SR-5).
	var loserForgeID string
	if err := tx.QueryRow(ctx,
		`SELECT COALESCE(platform_repo_id, '') FROM aveloxis_data.repos WHERE repo_id = $1`,
		pair.LoserID).Scan(&loserForgeID); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("read loser forge ID: %w", err)
	}
	// A rename pair never copies the loser's ID onto the redirect target.
	fillForgeID := loserForgeID
	if pair.IsRename {
		fillForgeID = ""
	}

	// The repositories whose cached answers the loser's deleted conversation
	// links move, read before any step changes a row (Copilot's ninth review
	// of PR #246): the retention series counts a message under the MESSAGE's
	// repository once per conversation link it has, whatever the link's
	// repository (retention_store.go), and Step 4 deletes the loser's links
	// by repo_id. A loser-owned link can name a message another repository
	// owns — a third case variant that collected the comment first (messages
	// are one row per platform id), or a transferred issue — so that
	// repository's answer moves with the delete. They are stamped with the
	// winner at the end of this transaction. The loser's own messages become
	// the winner's (Step 2), which is stamped anyway; the review-side links
	// are left out because no cached answer reads them by the message's
	// repository. One id per repository (DISTINCT); no link to another
	// repository's message is the common case and reads as an empty array.
	// A read error stops the merge (SR-5): a stamp the merge cannot know is
	// not a stamp it may skip.
	var linkedOwners []int64
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(array_agg(DISTINCT m.repo_id), '{}'::bigint[])
		  FROM aveloxis_data.messages m
		  JOIN (SELECT msg_id FROM aveloxis_data.issue_message_ref WHERE repo_id = $1
		        UNION
		        SELECT msg_id FROM aveloxis_data.pull_request_message_ref WHERE repo_id = $1) br ON br.msg_id = m.msg_id
		 WHERE m.repo_id <> $1 AND m.repo_id <> $2`,
		pair.LoserID, pair.WinnerID).Scan(&linkedOwners); err != nil {
		return fmt.Errorf("read the repositories the loser's conversation links name: %w", err)
	}

	// --- Step 1: ops linkage. user_repos is repointed (PK (group_id,
	// repo_id), no FK on repo_id) so every group that referenced either
	// variant keeps the repo; queue/status/staging rows are loser-scoped
	// bookkeeping and go away.
	stepArgs := map[string][]any{
		"repoint user_repos":                                            {pair.LoserID, pair.WinnerID},
		"repoint user_repo_stars":                                       {pair.LoserID, pair.WinnerID},
		"delete loser collection_queue":                                 {pair.LoserID},
		"delete loser collection_status":                                {pair.LoserID},
		"delete loser staging":                                          {pair.LoserID},
		"repoint mailing_list_staging":                                  {pair.LoserID, pair.WinnerID},
		"fill winner's empty forge ID":                                  {pair.WinnerID, fillForgeID},
		"repoint repo_forge_id_changes":                                 {pair.LoserID, pair.WinnerID, loserForgeID},
		"delete loser repo_forge_id_changes":                            {pair.LoserID},
		"repoint repo_gone_history":                                     {pair.LoserID, pair.WinnerID, GoneSourceDedup},
		"delete loser repo_gone_history":                                {pair.LoserID},
		"repoint messages":                                              {pair.LoserID, pair.WinnerID},
		"repoint email_message.repo_id":                                 {pair.LoserID, pair.WinnerID},
		"repoint email_message.signaled_repo_id":                        {pair.LoserID, pair.WinnerID},
		"repoint commit_comment_ref":                                    {pair.LoserID, pair.WinnerID},
		"migrate foundation_membership":                                 {pair.LoserGit, pair.WinnerGit},
		"delete loser foundation_membership":                            {pair.LoserGit},
		"remap email_message issue links":                               {pair.LoserID, pair.WinnerID},
		"clear unmapped email_message issue links":                      {pair.LoserID},
		"remap email_message PR links":                                  {pair.LoserID, pair.WinnerID},
		"clear unmapped email_message PR links":                         {pair.LoserID},
		"remap email_message review links":                              {pair.LoserID, pair.WinnerID},
		"clear unmapped email_message review links":                     {pair.LoserID},
		"remap cross-repo review_comments":                              {pair.LoserID, pair.WinnerID},
		"delete unmappable review_comments cross-links":                 {pair.LoserID},
		"remap cross-repo pull_request_review_message_ref":              {pair.LoserID, pair.WinnerID},
		"delete unmappable pull_request_review_message_ref cross-links": {pair.LoserID},
	}
	for i, st := range dedupPairSteps {
		args, ok := stepArgs[st.label]
		if !ok {
			return fmt.Errorf("dedup step %q has no arguments", st.label)
		}
		if err := exec(st.label, dedupPairStepSQL(i), args...); err != nil {
			return err
		}
	}

	// --- Step 3: grandchildren without a repo_id column, join-deleted
	// before their parents.
	for i, jd := range loserJoinDeletes {
		if err := exec("join-delete "+jd.label, loserJoinDeleteSQL(i), pair.LoserID); err != nil {
			return err
		}
	}

	// --- Step 4: the loser's per-repo duplicated child data,
	// leaves-first.
	for i, table := range loserRepoIDDeletes {
		if err := exec("delete "+table,
			loserRepoIDDeleteSQL(i), pair.LoserID); err != nil {
			return err
		}
	}

	// --- Step 5: no-FK hygiene deletes (aggregates, history snapshots,
	// scancode results, network exports).
	for i, table := range loserHygieneDeletes {
		if err := exec("delete "+table,
			loserHygieneDeleteSQL(i), pair.LoserID); err != nil {
			return err
		}
	}

	// --- Step 6: the loser row itself.
	if err := exec("delete loser repos row",
		`DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, pair.LoserID); err != nil {
		return err
	}

	// The winner gained the loser's rows without a collection (dedup-repos
	// and reconcile-repos run outside any job, and leave the winner's queue
	// row alone): its cached answers move with the merge (D7, summary/63).
	// With it, every repository whose message a deleted loser link named
	// (linkedOwners, read above).
	if _, err := tx.Exec(ctx, stampRepoCacheStateSQL+` WHERE repo_id = ANY($1::bigint[])`,
		append(linkedOwners, pair.WinnerID)); err != nil {
		return fmt.Errorf("stamp winner and linked repositories data changed: %w", err)
	}

	return tx.Commit(ctx)
}
