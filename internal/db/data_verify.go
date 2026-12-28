// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Data-verification probe suite (v0.27.43, summary/18 Phase 5a).
//
// `aveloxis data-verify` runs this battery against a LIVE database —
// read-only, bounded, every query production-validated for cost during
// the 2026-07-21 audit — and reports invariant violations. This is
// what makes accuracy STAY absolute rather than audited-once: the DB
// is checked against its own invariants on demand (and against the
// forge's live answers via the --ground-truth flag).
//
// Severity semantics:
//   - FAIL: a code-enforced invariant is broken (cached counts diverge
//     from actual rows, batch and single endpoints disagree, NEW
//     cross-kind message corruption outside the known heal worklist,
//     duplicate Default groups, case-duplicate repos). Exit 1.
//   - WARN: known-and-healing state or operator-attention signal
//     (pending heal worklist, stranded repos awaiting reconcile-repos,
//     drift beyond the gap-detector threshold, fill-rate floors when
//     configured, schema behind the binary).
//   - OK: invariant verified.
//
// Every probe degrades gracefully: a probe error (including SQLSTATE
// 42P01 undefined_table on fleets whose schema predates the probe's
// tables) becomes a WARN finding naming the migration need — the run
// always completes and reports everything else.

package db

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/jackc/pgx/v5/pgconn"
)

// VerifyResult is one probe outcome.
type VerifyResult struct {
	Check    string `json:"check"`
	Severity string `json:"severity"` // "FAIL" | "WARN" | "OK"
	Detail   string `json:"detail"`
	// Sampled: the probe reads a random sample, so its detail differs run to
	// run on the same data (data-test's snapshot baseline compares such a
	// finding by check and severity only).
	Sampled bool `json:"sampled,omitempty"`
}

// VerifyOptions bounds and configures the battery.
type VerifyOptions struct {
	// Sample bounds the drift and equality probes (repos sampled from
	// the recently-collected set). 0 → 200 (the audit's sample size).
	Sample int
	// MinIdentityFill / MinSeverityKnown are optional FLOORS in
	// percent (0–100). 0 = report-only (no magic-number defaults —
	// the operator sets floors deliberately; the audit measured
	// 99.1–99.6% identity fill and 77% severity-known on the fleet).
	MinIdentityFill  float64
	MinSeverityKnown float64
	// DeterministicSample draws the sampled probes' repositories by a hash of
	// the repo_id instead of at random, so two copies of one database draw the
	// same rows and their findings compare exactly (data-test's snapshot
	// mode). A production run keeps the random sample: over many runs it
	// covers the fleet, a fixed one never would.
	DeterministicSample bool
}

// sampleOrder is the sampled probes' ORDER BY over a column holding the
// repo_id.
func (o VerifyOptions) sampleOrder(repoID string) string {
	if o.DeterministicSample {
		return "hashtext(" + repoID + "::text), " + repoID
	}
	return "random()"
}

// markSampled flags the named check's findings as read from a random sample.
func markSampled(results []VerifyResult, check string) {
	for i := range results {
		if results[i].Check == check {
			results[i].Sampled = true
		}
	}
}

// driftThresholdPct mirrors the gap detector's 5% semantic
// (gapExceedsThreshold in internal/collector): drift beyond it is the
// same signal gap fill acts on, so data-verify WARNs at the same line.
const driftThresholdPct = 5.0

// dataVerifyInvariants are the release invariants RunDataVerification
// probes, each with its statement and what it says when rows break it. A
// package-level list, so that the write-policy check runs every statement
// through dataVerifyInvariantSQL.
var dataVerifyInvariants = []struct {
	check, severity, query, bad, ok string
}{
	{
		check: "gone episodes match the stamps", severity: "FAIL",
		// Exactly one open episode per gone-stamped repository, none on
		// a reachable one (the gone marker opens it with the stamp, every
		// clearer closes it with the clear, in one transaction).
		query: `SELECT COUNT(*), COALESCE((array_agg(r.repo_id ORDER BY r.repo_id DESC))[1:5]::text, '{}')
				FROM aveloxis_data.repos r
				LEFT JOIN LATERAL (SELECT COUNT(*) AS open_n FROM aveloxis_data.repo_gone_history h
				                    WHERE h.repo_id = r.repo_id AND h.restored_at IS NULL) o ON TRUE
				WHERE (r.repo_gone_at IS NOT NULL AND o.open_n <> 1) OR (r.repo_gone_at IS NULL AND o.open_n > 0)`,
		bad: "%d repositories whose open gone episodes disagree with the stamp (a stamped one needs exactly one, a reachable one none) — e.g. repo_id %s",
		ok:  "every gone-stamped repository has one open episode, no reachable one has any",
	},
	{
		check: "gone and queued", severity: "WARN",
		// A pending re-probe: a user's re-add of a gone repository, which
		// prelim's next probe clears or sidelines. Many of them, or old
		// ones, mean the probe is not reaching them, or that it ends on
		// a page that is not the repository's (0.29.146: the forge's
		// sign-in page answers 200, which neither clears nor sidelines;
		// the log has `redirect target is not a repository URL`).
		query: `SELECT COUNT(*), COALESCE((array_agg(r.repo_id ORDER BY r.repo_id DESC))[1:5]::text, '{}')
				FROM aveloxis_data.repos r
				WHERE r.repo_gone_at IS NOT NULL
				  AND EXISTS (SELECT 1 FROM aveloxis_ops.collection_queue q WHERE q.repo_id = r.repo_id)`,
		bad: "%d gone-stamped repositories are queued — pending re-probes (a re-add); prelim's next probe settles each, unless it is redirected to a page that is not the repository's (the log then says `redirect target is not a repository URL` at each collection) — e.g. repo_id %s",
		ok:  "no gone-stamped repository is queued",
	},
	{
		check: "repositories without owner or name", severity: "WARN",
		// A row that is not a repository's (0.29.146). Two paths wrote
		// them before that release: the add path stored a URL that did
		// not parse as one (an organization's page) as a git-only row
		// with no owner and no name, never cloned; and a redirect to a
		// URL that did not parse blanked the owner and name of a row
		// that may hold collected data. Nothing repairs either: the
		// operator looks at each (the upgrade guide has the query).
		query: `SELECT COUNT(*), COALESCE((array_agg(r.repo_id ORDER BY r.repo_id DESC))[1:5]::text, '{}')
				FROM aveloxis_data.repos r
				WHERE COALESCE(r.repo_owner, '') = '' OR COALESCE(r.repo_name, '') = ''`,
		bad: "%d repository rows have no owner or no name (written before 0.29.146: an add of a URL that is not a repository's, such as an organization page, or a redirect to one) — look at each row's repo_git and whether it holds collected data before removing anything; the upgrade guide's 0.29.146 entry has the steps — e.g. repo_id %s",
		ok:  "every repository row has an owner and a name",
	},
	{
		check: "repositories at a forge account page", severity: "WARN",
		// A GitHub or GitLab row whose URL is under the forge's own
		// account space (platform.ForgeAccountSegments): before
		// 0.29.146 a redirect to the sign-in page was stored as the
		// repository's new URL (gitlab.com sends a project that went
		// private to /users/sign_in), and every later repository
		// redirected there was taken for that row's duplicate. A real
		// namespace can carry one of the names on GitLab, so this is a
		// WARN to look at, not a verdict.
		query: `SELECT COUNT(*), COALESCE((array_agg(r.repo_id ORDER BY r.repo_id DESC))[1:5]::text, '{}')
				FROM aveloxis_data.repos r
				WHERE r.platform_id IN (1, 2) AND r.repo_git ~* ` + sqlLiteral(forgeAccountPageRegex()),
		bad: "%d GitHub or GitLab repository rows have a URL under the forge's own account pages (a sign-in page stored as a redirect target before 0.29.146, unless the namespace is real) — look at each row's repo_git; the upgrade guide's 0.29.146 entry has the steps — e.g. repo_id %s",
		ok:  "no GitHub or GitLab repository row is stored under the forge's account pages",
	},
	{
		check: "earlier-era daily buckets", severity: "FAIL",
		// An adopted forge-ID change keeps the earlier repository's
		// commits in the daily table: no bucket before the era boundary
		// may sit below its fold from the append-only commits table (a
		// lowered bucket is the shape the 0.29.140 repair raises). Only
		// repositories whose daily table is complete; each one read
		// through a LATERAL scan of its own rows (a subquery with GROUP
		// BY is never flattened into a whole-table join).
		query: `WITH eras AS (
				SELECT c.repo_id, MAX((COALESCE(c.forge_created_at, c.first_observed_at) AT TIME ZONE 'UTC')::date) AS boundary
				FROM aveloxis_data.repo_forge_id_changes c
				JOIN aveloxis_data.repos r ON r.repo_id = c.repo_id AND r.commit_daily_complete_at IS NOT NULL
				WHERE c.adopted_at IS NOT NULL
				GROUP BY c.repo_id)
				SELECT COUNT(*), COALESCE((array_agg(DISTINCT f.repo_id ORDER BY f.repo_id DESC))[1:5]::text, '{}')
				FROM eras e
				CROSS JOIN LATERAL (
					SELECT co.repo_id, (co.cmt_author_timestamp AT TIME ZONE 'UTC')::date AS day, co.cmt_author_email AS email,
					       COUNT(DISTINCT co.cmt_commit_hash) AS n
					FROM aveloxis_data.commits co
					WHERE co.repo_id = e.repo_id AND co.cmt_author_timestamp IS NOT NULL
					  AND (co.cmt_author_timestamp AT TIME ZONE 'UTC')::date < e.boundary
					GROUP BY 1, 2, 3) f
				LEFT JOIN aveloxis_data.repo_commit_daily d
				       ON d.repo_id = f.repo_id AND d.day = f.day AND d.author_email = f.email
				WHERE COALESCE(d.commits, 0) < f.n`,
		bad: "%d earlier-era daily buckets sit below their fold from commits (the charts undercount the earlier repository) — e.g. repo_id %s",
		ok:  "every earlier-era bucket of an adopted change holds its commits",
	},
}

// dataVerifyInvariantSQL is the statement of the i-th of them.
func dataVerifyInvariantSQL(i int) string { return dataVerifyInvariants[i].query }

// RunDataVerification executes the probe battery. The returned slice
// is ordered FAIL → WARN → OK by the caller (sortVerifyResults).
func (s *PostgresStore) RunDataVerification(ctx context.Context, opts VerifyOptions) []VerifyResult {
	if opts.Sample <= 0 {
		opts.Sample = 200
	}
	var out []VerifyResult
	add := func(check, severity, detail string, args ...any) {
		out = append(out, VerifyResult{Check: check, Severity: severity, Detail: fmt.Sprintf(detail, args...)})
	}
	probeErr := func(check string, err error) {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
			add(check, "WARN", "probe table missing (%s) — run `aveloxis migrate` to bring the schema up to this binary", pgErr.Message)
			return
		}
		add(check, "FAIL", "probe failed: %v", err)
	}

	// ── Structural invariants ────────────────────────────────────

	// Case-duplicate repo groups (v0.25.32 backstop): must be zero.
	var n int64
	if err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM (
			SELECT LOWER(repo_git) FROM aveloxis_data.repos WHERE platform_id IN (1,2)
			GROUP BY LOWER(repo_git) HAVING COUNT(*) > 1) g`).Scan(&n); err != nil {
		probeErr("case-duplicate repos", err)
	} else if n > 0 {
		add("case-duplicate repos", "FAIL", "%d case-variant duplicate groups — run `aveloxis dedup-repos` (analytics double-count until drained)", n)
	} else {
		add("case-duplicate repos", "OK", "0 duplicate groups")
	}

	// AT MOST one Default repo_group (v0.27.17 consolidation). Zero is
	// legitimate — the group is lazily created on first collection, so
	// a fresh database (CI!) has none; only DUPLICATES are the bug.
	if err := s.pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM aveloxis_data.repo_groups WHERE rg_name = 'Default'`).Scan(&n); err != nil {
		probeErr("default repo_group singleton", err)
	} else if n > 1 {
		add("default repo_group singleton", "FAIL", "%d 'Default' groups (want at most 1) — the v0.27.17 lazy-creation bug shape", n)
	} else {
		add("default repo_group singleton", "OK", "%d Default group(s)", n)
	}

	// Stale 'collecting' rows: locks older than 24h mean an orphaned
	// claim (worker died without release).
	if err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM aveloxis_ops.collection_queue
		WHERE status = 'collecting' AND locked_at < NOW() - INTERVAL '24 hours'`).Scan(&n); err != nil {
		probeErr("stale collecting locks", err)
	} else if n > 0 {
		add("stale collecting locks", "WARN", "%d rows locked >24h — orphaned claims; recoverStale heals them on the next serve start", n)
	} else {
		add("stale collecting locks", "OK", "no locks older than 24h")
	}

	// Stranded repos (v0.27.39 class): non-archived, no queue row.
	if err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM aveloxis_data.repos r
		WHERE COALESCE(r.repo_archived, FALSE) = FALSE
		  AND NOT EXISTS (SELECT 1 FROM aveloxis_ops.collection_queue q WHERE q.repo_id = r.repo_id)`).Scan(&n); err != nil {
		probeErr("stranded repos", err)
	} else if n > 0 {
		add("stranded repos", "WARN", "%d non-archived repos have no queue row (invisible to the scheduler) — run `aveloxis reconcile-repos --dry-run`", n)
	} else {
		add("stranded repos", "OK", "every non-archived repo has a queue row")
	}

	// ── The gone history and the earlier era (0.29.140) ──────────
	// Each probe names up to five example repo_ids, the newest first (the
	// rows an incident just wrote), so an operator (and a test) can find
	// them. These run on a fleet after the deploy too.
	for i, inv := range dataVerifyInvariants {
		var examples string
		if err := s.pool.QueryRow(ctx, dataVerifyInvariantSQL(i)).Scan(&n, &examples); err != nil {
			probeErr(inv.check, err)
		} else if n > 0 {
			add(inv.check, inv.severity, inv.bad, n, examples)
		} else {
			add(inv.check, "OK", "%s", inv.ok)
		}
	}

	// INVALID indexes (0.29.142; the advice and the in-progress split
	// 0.29.144). See invalidIndexFindings for what each count means. The
	// progress rows are matched by this database (index OIDs are per
	// database; the view is cluster-wide). A build by another role is
	// visible only to a role with pg_read_all_stats: without it the row keeps
	// pid and datid and its index_relid is NULL, so such a build is counted
	// as hidden and its index reads INVALID.
	var building, hidden int64
	var invalidNames, buildingNames string
	if err := s.pool.QueryRow(ctx, `
		WITH progress AS (
			SELECT p.index_relid FROM pg_stat_progress_create_index p
			WHERE p.datid = (SELECT oid FROM pg_database WHERE datname = current_database())),
		v AS (
			SELECT n.nspname || '.' || i.relname AS name,
			       EXISTS (SELECT 1 FROM progress p WHERE p.index_relid = i.oid) AS building
			FROM pg_index x
			JOIN pg_class i ON i.oid = x.indexrelid
			JOIN pg_namespace n ON n.oid = i.relnamespace
			WHERE NOT x.indisvalid AND n.nspname IN ('aveloxis_data', 'aveloxis_ops', 'aveloxis_scan'))
		SELECT (SELECT COUNT(*) FROM v WHERE NOT building),
		       COALESCE((SELECT (array_agg(name ORDER BY name))[1:5]::text FROM v WHERE NOT building), '{}'),
		       (SELECT COUNT(*) FROM v WHERE building),
		       COALESCE((SELECT (array_agg(name ORDER BY name))[1:5]::text FROM v WHERE building), '{}'),
		       (SELECT COUNT(*) FROM progress WHERE index_relid IS NULL)`).Scan(&n, &invalidNames, &building, &buildingNames, &hidden); err != nil {
		probeErr("invalid indexes", err)
		probeErr("index builds in progress", err)
	} else {
		out = append(out, invalidIndexFindings(n, invalidNames, building, buildingNames, hidden)...)
	}

	// The case-insensitive e-mail indexes (0.29.141): built by the migrate,
	// CONCURRENTLY; missing means the migrate has not run (or a build failed
	// and was logged).
	if err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM unnest(ARRAY['idx_contributors_email_lower', 'idx_contributors_aliases_email_lower',
		                                  'idx_contributor_identities_email_lower']) AS want(name)
		WHERE NOT EXISTS (SELECT 1 FROM pg_class i JOIN pg_namespace n ON n.oid = i.relnamespace
		                  JOIN pg_index x ON x.indexrelid = i.oid
		                  WHERE n.nspname = 'aveloxis_data' AND i.relname = want.name AND x.indisvalid)`).Scan(&n); err != nil {
		probeErr("lower(email) indexes", err)
	} else if n > 0 {
		add("lower(email) indexes", "WARN", "%d of the three lower(email) indexes are missing or invalid — run `aveloxis migrate`", n)
	} else {
		add("lower(email) indexes", "OK", "the three lower(email) indexes are valid")
	}

	// The monitor's search index (0.30.4). The migrate skips it with a
	// warning when it cannot build it, and stamps the schema all the same:
	// see repoSearchIndexFinding. A lookup error is a failed probe, never
	// "missing".
	var searchIndex string
	if err := s.pool.QueryRow(ctx, repoSearchIndexStateSQL).Scan(&searchIndex); err != nil {
		probeErr("repository search index", err)
	} else {
		out = append(out, repoSearchIndexFinding(searchIndex))
	}

	// The unique index of the unresolved-address record (0.30.5). The
	// migrate skips it with a warning while duplicate rows remain, or while
	// an address is too long to be an index entry: see
	// unresolvedEmailIndexFinding. A lookup error is a failed probe, never
	// "missing".
	var unresolvedIndex string
	if err := s.pool.QueryRow(ctx, unresolvedEmailIndexStateSQL, unresolvedEmailFoldedUniqueIndex).Scan(&unresolvedIndex); err != nil {
		probeErr(unresolvedEmailIndexCheck, err)
	} else {
		out = append(out, unresolvedEmailIndexFinding(unresolvedIndex))
	}

	// Cross-kind message corruption (v0.27.38 class). THREE states:
	//   1. msg_kind column absent → the kinded arbiter is not in force;
	//      collisions are the KNOWN pre-migration state (WARN with the
	//      migrate instruction, never a corruption FAIL). Caught live on
	//      production 2026-07-21: a partial v0.27.38 migrate had created
	//      the worklist table but not the column, and the first version
	//      of this probe misread that as impossible-state corruption.
	//   2. migrated, worklist pending → known-and-healing (WARN).
	//   3. migrated, intersection OUTSIDE the worklist → NEW corruption,
	//      which the kinded arbiter makes impossible — FAIL loudly.
	var kindColExists bool
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM information_schema.columns
		WHERE table_schema = 'aveloxis_data' AND table_name = 'messages' AND column_name = 'msg_kind')`).Scan(&kindColExists); err != nil {
		probeErr("message kind schema", err)
		kindColExists = false
	}
	if !kindColExists {
		add("message kind schema", "WARN", "messages.msg_kind absent — the v0.27.38 kinded arbiter is NOT in force; cross-kind collisions are the known pre-migration state. Run `aveloxis migrate`, then `aveloxis heal-messages`")
		return append(out, s.postSchemaProbes(ctx, opts)...)
	}
	var pending int64
	if err := s.pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM aveloxis_ops.message_heal_worklist WHERE healed_at IS NULL`).Scan(&pending); err != nil {
		probeErr("message heal worklist", err)
	} else if pending > 0 {
		add("message heal worklist", "WARN", "%d cross-kind collision rows pending — run `aveloxis heal-messages`", pending)
	} else {
		add("message heal worklist", "OK", "no pending collision rows")
	}
	var newCollision bool
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM aveloxis_data.issue_message_ref imr
			JOIN aveloxis_data.review_comments rc ON rc.msg_id = imr.msg_id
			WHERE NOT EXISTS (
				SELECT 1 FROM aveloxis_ops.message_heal_worklist w WHERE w.msg_id = imr.msg_id))`).Scan(&newCollision); err != nil {
		probeErr("new cross-kind collisions", err)
	} else if newCollision {
		add("new cross-kind collisions", "FAIL", "a msg row is claimed by BOTH the issue bridge and review_comments OUTSIDE the known heal worklist — the kinded arbiter should make this impossible; investigate before trusting message text")
	} else {
		add("new cross-kind collisions", "OK", "bridge intersection ⊆ heal worklist")
	}

	out = append(out, s.postSchemaProbes(ctx, opts)...)
	return out
}

// cachedCountsProbeSQL is the cached-counts probe's statement, sampled at random or
// (deterministic) in a fixed order.
func cachedCountsProbeSQL(deterministic bool) string {
	opts := VerifyOptions{DeterministicSample: deterministic}
	return `
		WITH sample AS (
			SELECT repo_id, last_issues, last_prs FROM aveloxis_ops.collection_queue
			WHERE last_collected IS NOT NULL AND status = 'queued'
			ORDER BY ` + opts.sampleOrder("repo_id") + ` LIMIT LEAST($1, 30)
		)
		SELECT COUNT(*) FILTER (WHERE
			s.last_issues <> (SELECT COUNT(*) FROM aveloxis_data.issues i WHERE i.repo_id = s.repo_id)
			OR s.last_prs <> (SELECT COUNT(*) FROM aveloxis_data.pull_requests p WHERE p.repo_id = s.repo_id)),
			COUNT(*)
		FROM sample s`
}

// metadataDriftProbeSQL is the metadata-drift probe's statement, sampled at random or
// (deterministic) in a fixed order.
func metadataDriftProbeSQL(deterministic bool) string {
	opts := VerifyOptions{DeterministicSample: deterministic}
	return `
		WITH sample AS (
			SELECT q.repo_id, q.last_issues, q.last_prs
			FROM aveloxis_ops.collection_queue q
			WHERE q.last_collected > NOW() - INTERVAL '7 days'
			ORDER BY ` + opts.sampleOrder("q.repo_id") + ` LIMIT $1
		), meta AS (
			SELECT DISTINCT ON (ri.repo_id) ri.repo_id, ri.issues_count, ri.pr_count
			FROM aveloxis_data.repo_info ri
			JOIN sample s ON s.repo_id = ri.repo_id
			ORDER BY ri.repo_id, ri.data_collection_date DESC NULLS LAST, ri.repo_info_id DESC
		)
		SELECT COUNT(*) FILTER (WHERE
			(m.issues_count > 0 AND abs(s.last_issues - m.issues_count)::float / m.issues_count > $2 / 100.0)
			OR (m.pr_count > 0 AND abs(s.last_prs - m.pr_count)::float / m.pr_count > $2 / 100.0)),
			COUNT(*)
		FROM sample s JOIN meta m USING (repo_id)`
}

// postSchemaProbes are the probes independent of the msg_kind
// migration state — split out so the schema-behind early return above
// still runs the full remainder of the battery.
func (s *PostgresStore) postSchemaProbes(ctx context.Context, opts VerifyOptions) []VerifyResult {
	var out []VerifyResult
	add := func(check, severity, detail string, args ...any) {
		out = append(out, VerifyResult{Check: check, Severity: severity, Detail: fmt.Sprintf(detail, args...)})
	}
	probeErr := func(check string, err error) {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42P01" {
			add(check, "WARN", "probe table missing (%s) — run `aveloxis migrate` to bring the schema up to this binary", pgErr.Message)
			return
		}
		add(check, "FAIL", "probe failed: %v", err)
	}

	// ── Count-integrity probes (sampled) ─────────────────────────

	// Cached queue counts vs actual table counts. CompleteJob writes
	// these via COUNT subqueries (v0.21.2), so ANY mismatch is a FAIL.
	var mismatches, sampled int64
	if err := s.pool.QueryRow(ctx, cachedCountsProbeSQL(opts.DeterministicSample), opts.Sample).Scan(&mismatches, &sampled); err != nil {
		probeErr("cached counts vs actual", err)
	} else if mismatches > 0 {
		add("cached counts vs actual", "FAIL", "%d of %d sampled repos: collection_queue.last_issues/last_prs disagree with actual table counts — CompleteJob's cumulative-count contract is broken", mismatches, sampled)
	} else {
		add("cached counts vs actual", "OK", "%d sampled repos match exactly", sampled)
	}
	if !opts.DeterministicSample {
		markSampled(out, "cached counts vs actual")
	}

	// Gathered vs forge-reported metadata drift (the gap detector's
	// 5%% semantic). Drift is expected on high-velocity repos between
	// cycles → WARN, not FAIL; gap fill is the healer.
	var drifted int64
	if err := s.pool.QueryRow(ctx, metadataDriftProbeSQL(opts.DeterministicSample),
		opts.Sample, driftThresholdPct).Scan(&drifted, &sampled); err != nil {
		probeErr("gathered vs metadata drift", err)
	} else if drifted > 0 {
		add("gathered vs metadata drift", "WARN", "%d of %d recently-collected repos drift >%.0f%% from forge metadata — gap fill heals these on cycle", drifted, sampled, driftThresholdPct)
	} else {
		add("gathered vs metadata drift", "OK", "0 of %d sampled repos beyond the %.0f%% gap threshold", sampled, driftThresholdPct)
	}
	if !opts.DeterministicSample {
		markSampled(out, "gathered vs metadata drift")
	}

	// Batch vs single stats equality (the v0.27.36/1e contract): the
	// two vulnerability-count paths must agree row for row.
	out = append(out, s.verifyBatchSingleAgreement(ctx, opts.Sample))
	out = append(out, s.verifyFindingCopiesResult(ctx))

	// ── Fill rates (report-only unless floors configured) ────────

	var nullIDs, total int64
	if err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*) FILTER (WHERE reporter_id IS NULL), COUNT(*) FROM aveloxis_data.issues`).Scan(&nullIDs, &total); err != nil {
		probeErr("identity fill (issues)", err)
	} else if total > 0 {
		fill := 100 * float64(total-nullIDs) / float64(total)
		sev, note := "OK", ""
		if opts.MinIdentityFill > 0 && fill < opts.MinIdentityFill {
			sev, note = "WARN", fmt.Sprintf(" (below configured floor %.1f%%)", opts.MinIdentityFill)
		}
		add("identity fill (issues)", sev, "issues.reporter_id %.2f%% filled%s", fill, note)
	}
	var unknownSev, totalVulns int64
	if err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*) FILTER (WHERE a.severity = 'UNKNOWN' OR a.severity = ''), COUNT(*)
		FROM `+findingsWithAdvisorySQL+` WHERE `+liveFindingSQL).Scan(&unknownSev, &totalVulns); err != nil {
		probeErr("severity fill (vulnerabilities)", err)
	} else if totalVulns > 0 {
		known := 100 * float64(totalVulns-unknownSev) / float64(totalVulns)
		sev, note := "OK", " (UNKNOWN = OSV carries no severity data; honest per the no-guess policy)"
		if opts.MinSeverityKnown > 0 && known < opts.MinSeverityKnown {
			sev, note = "WARN", fmt.Sprintf(" (below configured floor %.1f%%)", opts.MinSeverityKnown)
		}
		add("severity fill (vulnerabilities)", sev, "%.2f%% of current findings carry a severity%s", known, note)
	}

	return out
}

// verifyBatchSingleAgreement compares GetRepoStatsBatch's vulnerability
// counts against CountRepoVulnerabilityClasses (every class, the
// unknown-version count included — v0.29.70) for a bounded sample of
// repos that HAVE findings — the surface where the two paths disagreed
// before v0.27.36 (batch counted resolved + self rows).
func (s *PostgresStore) verifyBatchSingleAgreement(ctx context.Context, sample int) VerifyResult {
	// Two samples (0.29.257): the lowest repository ids with findings, and
	// the lowest that hold a flagged or withdrawn finding. The first
	// alone would compare zeros for every count that looks at a flag.
	rows, err := s.pool.Query(ctx, `
		(SELECT DISTINCT repo_id FROM aveloxis_data.repo_deps_vulnerabilities
		 ORDER BY repo_id LIMIT LEAST($1, 10))
		UNION
		(SELECT DISTINCT v.repo_id FROM `+findingsWithAdvisorySQL+`
		 WHERE a.malicious OR a.exploited OR a.withdrawn_at IS NOT NULL
		 ORDER BY v.repo_id LIMIT LEAST($1, 10))`, sample)
	if err != nil {
		return VerifyResult{Check: "batch vs single stats", Severity: "FAIL", Detail: fmt.Sprintf("probe failed: %v", err)}
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return VerifyResult{Check: "batch vs single stats", Severity: "FAIL", Detail: fmt.Sprintf("probe scan failed: %v", err)}
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return VerifyResult{Check: "batch vs single stats", Severity: "FAIL", Detail: fmt.Sprintf("probe read failed: %v", err)}
	}
	if len(ids) == 0 {
		return VerifyResult{Check: "batch vs single stats", Severity: "OK", Detail: "no repos with findings to compare"}
	}
	batch, err := s.GetRepoStatsBatch(ctx, ids)
	if err != nil {
		return VerifyResult{Check: "batch vs single stats", Severity: "FAIL", Detail: fmt.Sprintf("batch stats failed: %v", err)}
	}
	for _, id := range ids {
		single, err := s.CountRepoVulnerabilityClasses(ctx, id)
		if err != nil {
			return VerifyResult{Check: "batch vs single stats", Severity: "FAIL", Detail: fmt.Sprintf("single count failed for repo %d: %v", id, err)}
		}
		b := batch[id]
		if !statsAgree(b, single) {
			got := "missing"
			if b != nil {
				got = fmt.Sprintf("%d/%d/%d", b.Vulnerabilities, b.CriticalVulns, b.VulnsVersionUnknown)
				if b.VulnerabilityCounts != nil {
					got += fmt.Sprintf(" %+v", *b.VulnerabilityCounts)
				}
			}
			return VerifyResult{Check: "batch vs single stats", Severity: "FAIL",
				Detail: fmt.Sprintf("repo %d: batch says %s, single says %d/%d/%d %+v (exposure/critical/version not determined, then the flagged, own-package and tier counts) — the two dashboard paths disagree (the pre-v0.27.36 bug shape)",
					id, got, single.Exposure, single.Critical, single.UnknownVersion, single.View())}
		}
	}
	return VerifyResult{Check: "batch vs single stats", Severity: "OK", Detail: fmt.Sprintf("%d repos with findings agree on both paths", len(ids))}
}

// statsAgree reports whether a batch stats row carries the single path's
// counts — every class, the unknown-version count included (v0.29.70 review
// round 7). A missing row disagrees.
func statsAgree(b *RepoStats, c VulnClassCounts) bool {
	return b != nil && b.Vulnerabilities == c.Exposure && b.CriticalVulns == c.Critical && b.VulnsVersionUnknown == c.UnknownVersion &&
		// 0.29.257: and every field of the nested object.
		b.VulnerabilityCounts != nil && *b.VulnerabilityCounts == c.View()
}

// SortVerifyResults orders FAIL → WARN → OK (stable within severity).
func SortVerifyResults(results []VerifyResult) []VerifyResult {
	rank := map[string]int{"FAIL": 0, "WARN": 1, "OK": 2}
	out := make([]VerifyResult, 0, len(results))
	for _, sev := range []string{"FAIL", "WARN", "OK"} {
		for _, r := range results {
			if rank[r.Severity] == rank[sev] && r.Severity == sev {
				out = append(out, r)
			}
		}
	}
	return out
}

// invalidIndexFindings words the INVALID-index results (0.29.142; 0.29.144).
// invalid counts INVALID indexes in the Aveloxis schemas with no visible
// build in progress, building those with one, and hidden the builds in this
// database whose index this role cannot see (another role's, without
// pg_read_all_stats).
//
// An interrupted concurrent build leaves an INVALID index that serves no
// query and still slows every write. The migrate drops and rebuilds only the
// indexes it builds itself, so the advice covers the other kind too (a production fleet's
// idx_contributor_repo_repo_git, an aborted hand-run build no migrate
// touches): drop it concurrently. A build still running is INVALID until it
// finishes — an interrupted migrate leaves its build running on the server —
// so it is a WARN, never an index to drop.
func invalidIndexFindings(invalid int64, invalidNames string, building int64, buildingNames string, hidden int64) []VerifyResult {
	var out []VerifyResult
	if invalid > 0 {
		detail := fmt.Sprintf("%d INVALID indexes (an interrupted concurrent build: it serves no query and slows every write) — e.g. %s. "+
			"First confirm no build of it is running: SELECT pid, phase FROM pg_stat_progress_create_index WHERE index_relid = '<schema.index>'::regclass "+
			"AND datid = (SELECT oid FROM pg_database WHERE datname = current_database()) returns no row, run as a role with pg_read_all_stats. "+
			"Then drop it with DROP INDEX CONCURRENTLY <schema.index>; the next `aveloxis migrate` rebuilds it if it is one the migrate builds, and any other (a hand-run build) stays dropped",
			invalid, invalidNames)
		if hidden > 0 {
			detail += fmt.Sprintf(". Caution: %d index builds of any kind are running in this database under a role this one cannot see (it lacks pg_read_all_stats), and an INVALID index above may be one of them", hidden)
		}
		out = append(out, VerifyResult{Check: "invalid indexes", Severity: "FAIL", Detail: detail})
	} else {
		out = append(out, VerifyResult{Check: "invalid indexes", Severity: "OK", Detail: "no INVALID index"})
	}
	var running []string
	if building > 0 {
		running = append(running, fmt.Sprintf("%d concurrent builds of INVALID indexes are running (INVALID until they finish; an interrupted migrate leaves its build running on the server) — e.g. %s", building, buildingNames))
	}
	if hidden > 0 {
		running = append(running, fmt.Sprintf("%d index builds of any kind are running under a role this one cannot see (it lacks pg_read_all_stats)", hidden))
	}
	if len(running) > 0 {
		out = append(out, VerifyResult{Check: "index builds in progress", Severity: "WARN", Detail: strings.Join(running, "; ") + "; rerun data-verify when they finish"})
	} else {
		out = append(out, VerifyResult{Check: "index builds in progress", Severity: "OK", Detail: "no concurrent index build is running"})
	}
	return out
}

// repoSearchIndexStateSQL reads what the catalog holds of
// idx_repos_owner_name_trgm, the trigram index the monitor's repository
// search needs: 'valid', 'invalid' (an interrupted concurrent build left it),
// or 'missing'. One row in every case, so that a read that fails is an error
// and never "missing".
const repoSearchIndexStateSQL = `
		SELECT COALESCE((
			SELECT CASE WHEN x.indisvalid THEN 'valid' ELSE 'invalid' END
			FROM pg_catalog.pg_class i
			JOIN pg_catalog.pg_namespace n ON n.oid = i.relnamespace
			JOIN pg_catalog.pg_index x ON x.indexrelid = i.oid
			WHERE n.nspname = 'aveloxis_data' AND i.relname = 'idx_repos_owner_name_trgm'), 'missing')`

// repoSearchIndexFinding words the result of repoSearchIndexStateSQL.
//
// The migrate builds the index and only warns when the pg_trgm extension
// could not be created, its operator class was not found, or the catalog
// could not be read (migrateReposTrgmIndex). The schema is stamped all the
// same, and serve skips the migration when the stamp is current, so nothing
// else notices a database left without the index. It is a WARN, never a
// FAIL: the index serves the search and nothing else, as in the migrate. (An
// INVALID index of any name is a FAIL of the check of INVALID indexes.)
// Any state but 'valid' is a WARN, so a state this function does not know is
// never read as a good one.
func repoSearchIndexFinding(state string) VerifyResult {
	const check = "repository search index"
	var is string
	switch state {
	case "valid":
		return VerifyResult{Check: check, Severity: "OK", Detail: "idx_repos_owner_name_trgm is valid"}
	case "missing":
		is = "is missing"
	case "invalid":
		is = "is INVALID (a concurrent build of it was interrupted, or is still running: the `invalid indexes` and `index builds in progress` findings say which)"
	default:
		is = fmt.Sprintf("is in a state this check does not know (%q)", state)
	}
	return VerifyResult{Check: check, Severity: "WARN", Detail: "idx_repos_owner_name_trgm " + is +
		": the monitor's repository search reads the whole repos table at every search. The migrate builds this index; when it cannot" +
		" (the pg_trgm extension could not be created or read) it warns and goes on. Run " + DeployStepsAdvice +
		", and read the warnings it prints about pg_trgm: docs/guide/troubleshooting.md, \"Search keystrokes freeze the dashboard\", explains each"}
}

// unresolvedEmailIndexCheck is the data-verify check of the unique index of
// the unresolved-address record.
const unresolvedEmailIndexCheck = "unresolved-address index"

// unresolvedEmailIndexStateSQL reads what the catalog holds of the index
// named $1 in aveloxis_data: 'valid', 'invalid' (an interrupted or refused
// concurrent build left it), or 'missing'. One row in every case, so that a
// read that fails is an error and never "missing" (as
// repoSearchIndexStateSQL, which names its own index in its text).
const unresolvedEmailIndexStateSQL = `
		SELECT COALESCE((
			SELECT CASE WHEN x.indisvalid THEN 'valid' ELSE 'invalid' END
			FROM pg_catalog.pg_class i
			JOIN pg_catalog.pg_namespace n ON n.oid = i.relnamespace
			JOIN pg_catalog.pg_index x ON x.indexrelid = i.oid
			WHERE n.nspname = 'aveloxis_data' AND i.relname = $1), 'missing')`

// unresolvedEmailIndexFinding words the result of
// unresolvedEmailIndexStateSQL for uq_unresolved_commit_emails_email_lower.
//
// The migrate builds the index after its dedup and only warns, in two
// cases, when it cannot (ensureUnresolvedEmailFoldedUnique): rows that are
// duplicates remain (something wrote beside the migrate; the next migrate,
// with everything stopped, builds it), or an address is too long to be an
// index entry (migrating again does not help until the row is removed by
// hand). So nothing else notices a database left without it, and this
// check cannot tell the two apart: it names both and says where each is
// told. An INVALID index of the name is another state with other causes:
// both of the migrate's warnings drop what their refused build left, so an
// INVALID one is left by a build that failed for another reason or was
// stopped (the migrate then ended with an error or a stop, not a warning),
// by a drop that failed, or by a build run by hand. A WARN, never a FAIL:
// the commit resolver works without the index (each lookup of an address
// then reads the whole table, and two workers can record one address
// twice; the next migrate's dedup removes the second row). Any state but
// 'valid' is a WARN, so a state this function does not know is never read
// as a good one.
func unresolvedEmailIndexFinding(state string) VerifyResult {
	const name = unresolvedEmailFoldedUniqueIndex
	// effect is what the table is like without a valid index, in every
	// state but "valid".
	const effect = ": unresolved_commit_emails is not held to one row per address, and the commit resolver reads the whole table for each address it looks up."
	var is string
	switch state {
	case "valid":
		return VerifyResult{Check: unresolvedEmailIndexCheck, Severity: "OK", Detail: name + " is valid"}
	case "missing":
		is = "is missing"
	case "invalid":
		// Not the two warning cases: each of those drops what its build
		// left, and the index is then missing, not INVALID.
		return VerifyResult{Check: unresolvedEmailIndexCheck, Severity: "WARN", Detail: name +
			" is INVALID (a concurrent build of it failed or was stopped, or is still running: the `invalid indexes` and `index builds in progress` findings say which)" + effect +
			" A migrate whose build of it failed ended with an error that says why. Stop every aveloxis process and run " + DeployStepsAdvice +
			": the next migrate drops the INVALID index and builds it again"}
	default:
		is = fmt.Sprintf("is in a state this check does not know (%q)", state)
	}
	return VerifyResult{Check: unresolvedEmailIndexCheck, Severity: "WARN", Detail: name + " " + is + effect +
		" The migrate builds this index after removing duplicate rows, and warns and goes on without it in two cases. The migrate's own warning says which." +
		" (1) Rows that are duplicates were there when it built (something wrote to the table while it ran): Stop every aveloxis process and run " + DeployStepsAdvice + "." +
		" (2) An address is too long to be an index entry: migrating again does not build it until that row is removed by hand; the migrate's warning says how to find it"}
}

// forgeAccountPageRegex is the POSIX pattern (matched with ~*, any case)
// of a URL whose first path segment is one of
// platform.ForgeAccountSegments and which has a second segment: the SQL
// form of platform.IsForgeAccountURL's path rule, built from the one list.
// The segments are constants of this program, quoted for the pattern.
func forgeAccountPageRegex() string {
	quoted := make([]string, 0, len(platform.ForgeAccountSegments))
	for _, seg := range platform.ForgeAccountSegments {
		quoted = append(quoted, regexp.QuoteMeta(seg))
	}
	return `^https?://[^/]+/(` + strings.Join(quoted, "|") + `)/[^/]`
}

// findingCopiesCheck names the proof for dropping the copies in the
// battery's output.
const findingCopiesCheck = "finding copies hold nothing the advisory store lacks"

// verifyFindingCopiesResult runs the proof for dropping the copied
// advisory columns (finding_copies_verify.go) as one finding of the
// battery. A copy that holds a value neither the advisory nor its history
// holds is the check's "fail" outcome and is reported as a WARN, not as a
// FAIL of the battery: the copies are still written, a scan can write one
// from a cached detail the store has moved past, and the release that
// drops the columns captures such values into the history first. A FAIL
// here would turn every release gate red for a state that release is built
// to handle. It reads every finding, in windows.
func (s *PostgresStore) verifyFindingCopiesResult(ctx context.Context) VerifyResult {
	rep, err := s.VerifyFindingCopies(ctx)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && (pgErr.Code == "42P01" || pgErr.Code == "42703") {
			return VerifyResult{Check: findingCopiesCheck, Severity: "WARN",
				Detail: fmt.Sprintf("the advisory store is missing (%s): run `aveloxis migrate`", pgErr.Message)}
		}
		return VerifyResult{Check: findingCopiesCheck, Severity: "FAIL", Detail: fmt.Sprintf("probe failed: %v", err)}
	}
	res := findingCopiesResult(rep)
	// Until the fill's first pass over the store has completed, seeded
	// advisories still hold the seed's choice among the copies; the counts
	// are then of the seed, not of the store the drop will rely on.
	var initialDone bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM aveloxis_ops.program_markers
		WHERE marker = $1 AND completed_at IS NOT NULL)`, advisoryDrainInitialMarker).Scan(&initialDone); err != nil {
		res.Detail += fmt.Sprintf(" (whether the advisory fill's first pass has completed could not be read: %v)", err)
	} else if !initialDone && rep.Findings > 0 {
		res.Detail += " (the advisory fill's first pass has not completed: these counts are provisional and are not the proof for the drop)"
	}
	return res
}

func findingCopiesResult(rep FindingCopyReport) VerifyResult {
	var b strings.Builder
	fmt.Fprintf(&b, "%d findings", rep.Findings)
	for _, col := range FindingCopyColumns {
		o := rep.Outcomes[col]
		fmt.Fprintf(&b, "; %s: %d empty, %d equal, %d explained, %d fail", col, o[CopyEmpty], o[CopyEqual], o[CopyExplained], o[CopyFail])
	}
	if rep.Fails() == 0 {
		return VerifyResult{Check: findingCopiesCheck, Severity: "OK", Detail: b.String()}
	}
	fmt.Fprintf(&b, ". %d findings have no advisory. First failures (repo_id/advisory column): %s",
		rep.NoAdvisory, strings.Join(rep.FailSamples, ", "))
	return VerifyResult{Check: findingCopiesCheck, Severity: "WARN", Detail: b.String()}
}
