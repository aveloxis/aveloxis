// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// v0.27.2 — comparison-analytics queries (plan §4/§5,
// summary/api-analytics-plan-2026-07-10.md). All temporal metrics are
// bucketed server-side; entity = one repo or an org (union of its
// tracked repos, DISTINCT applied across the union for
// people-counting metrics — the queries take repo-id SETS so a
// 7-entity comparison is 7 bounded queries, cacheable upstream).

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"
)

// WeeklyPoint is one bucketed value in a metric time series.
type WeeklyPoint struct {
	Bucket time.Time `json:"bucket"`
	Value  float64   `json:"value"`
}

// OrgRepoCap bounds how many repos an org entity may expand to.
const OrgRepoCap = 500

// ResolveOrgRepos expands an org entity (host + owner login) into its
// tracked repo ids, capped at OrgRepoCap.
func (s *PostgresStore) ResolveOrgRepos(ctx context.Context, host, login string) ([]int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT repo_id FROM aveloxis_data.repos
		WHERE LOWER(repo_owner) = LOWER($1)
		  AND LOWER(`+repoHostSQL+`) = LOWER($2)
		ORDER BY repo_id LIMIT $3`, login, host, OrgRepoCap)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// metricSeriesSQL maps each base temporal metric to its bucketed
// query. $1 = repo ids, $2 = since, $3 = until, %s (or %[1]s, where the
// bucket appears twice) = bucket (validated week|month upstream). A
// statement that reads the commits table takes the ids SPLIT instead: $4
// the ids whose daily commit table serves the window, $1 the rest (the
// commits arm's positive filter; the other arms read $1 || $4) —
// MetricWeeklySeries.
var metricSeriesSQL = map[string]string{
	// DISTINCT people with ANY contribution event in the bucket —
	// same source set as the v0.23.10 contributions CTE. $2/$3 the
	// window; the repositories are split (0.29.137; MetricWeeklySeries):
	// $4 those whose daily commit table serves the window — their commit
	// authors come from their days — and $1 the rest, whose commit-file
	// rows are read; the other arms read both ($1 || $4, cast: an untyped
	// || is text). $1 is the
	// POSITIVE filter of the commits arm (Copilot PR #249 #3: a complete
	// repository inside ANY($1) with a `<> ALL($4)` filter still had every
	// commit-file row fetched and then dropped — the scan this release
	// retires). The person is made distinct per bucket
	// FIRST, so the deleted-loser rule is asked once per (bucket, person),
	// not once per commit-file row (a production fleet, 2026-11-04: 497,889 probes for
	// one repository).
	"contributors": `
		SELECT p.bucket, COUNT(*)::float
		FROM (
			SELECT DISTINCT date_trunc('%[1]s', ts AT TIME ZONE 'UTC') AS bucket, cntrb
			FROM (
				SELECT created_at AS ts, reporter_id AS cntrb FROM aveloxis_data.issues WHERE repo_id = ANY($1::bigint[] || $4::bigint[]) AND reporter_id IS NOT NULL
				UNION ALL
				SELECT created_at, author_id FROM aveloxis_data.pull_requests WHERE repo_id = ANY($1::bigint[] || $4::bigint[]) AND author_id IS NOT NULL
				UNION ALL
				SELECT cmt_author_timestamp, cmt_ght_author_id FROM aveloxis_data.commits
				WHERE repo_id = ANY($1) AND cmt_ght_author_id IS NOT NULL
				UNION ALL
				SELECT (d.day::timestamp AT TIME ZONE 'UTC'), ` + dailyAuthorIdentitySQL + `
				FROM aveloxis_data.repo_commit_daily d
				WHERE d.repo_id = ANY($4)
				  AND d.day >= (($2::timestamptz) AT TIME ZONE 'UTC')::date
				  AND d.day <  (($3::timestamptz) AT TIME ZONE 'UTC')::date
				UNION ALL
				SELECT msg_timestamp, cntrb_id FROM aveloxis_data.messages WHERE repo_id = ANY($1::bigint[] || $4::bigint[]) AND cntrb_id IS NOT NULL
				UNION ALL
				SELECT created_at, cntrb_id FROM aveloxis_data.issue_events WHERE repo_id = ANY($1::bigint[] || $4::bigint[]) AND cntrb_id IS NOT NULL
				UNION ALL
				SELECT created_at, cntrb_id FROM aveloxis_data.pull_request_events WHERE repo_id = ANY($1::bigint[] || $4::bigint[]) AND cntrb_id IS NOT NULL
			) u
			WHERE ts >= $2 AND ts < $3 AND cntrb IS NOT NULL
		) p
		  -- v0.27.37 (Phase 1f): the catalog definition promises
		  -- soft-deleted merge-loser identities are excluded; the SQL
		  -- now actually does it (child FKs still point at loser
		  -- cntrb_ids, so without this a merged person counted twice).
		WHERE NOT EXISTS (
			SELECT 1 FROM aveloxis_data.contributors c
			WHERE c.cntrb_id = p.cntrb AND COALESCE(c.cntrb_deleted, 0) <> 0)
		GROUP BY 1 ORDER BY 1`,
	"change_requests": `
		SELECT date_trunc('%s', created_at AT TIME ZONE 'UTC'), COUNT(*)::float
		FROM aveloxis_data.pull_requests
		WHERE repo_id = ANY($1) AND created_at >= $2 AND created_at < $3
		GROUP BY 1 ORDER BY 1`,
	"change_requests_merged": `
		SELECT date_trunc('%s', merged_at AT TIME ZONE 'UTC'), COUNT(*)::float
		FROM aveloxis_data.pull_requests
		WHERE repo_id = ANY($1) AND merged_at IS NOT NULL AND merged_at >= $2 AND merged_at < $3
		GROUP BY 1 ORDER BY 1`,
	"issues": `
		SELECT date_trunc('%s', created_at AT TIME ZONE 'UTC'), COUNT(*)::float
		FROM aveloxis_data.issues
		WHERE repo_id = ANY($1) AND created_at >= $2 AND created_at < $3
		GROUP BY 1 ORDER BY 1`,
	"issues_closed": `
		SELECT date_trunc('%s', closed_at AT TIME ZONE 'UTC'), COUNT(*)::float
		FROM aveloxis_data.issues
		WHERE repo_id = ANY($1) AND closed_at IS NOT NULL AND closed_at >= $2 AND closed_at < $3
		GROUP BY 1 ORDER BY 1`,
	// Distinct commits per bucket: the daily table's counts for the
	// repositories it serves ($4), distinct hashes over the per-file rows
	// for the rest ($1; 0.29.137). A SET of repositories is never split
	// (MetricWeeklySeries): the hash path counts a commit a fork shares
	// with its upstream ONCE across the set, which daily counts cannot
	// (Copilot PR #249 #1).
	"code_change_commits": `
		SELECT a.bucket, SUM(a.n)::float
		FROM (
			SELECT date_trunc('%[1]s', cmt_author_timestamp AT TIME ZONE 'UTC') AS bucket, COUNT(DISTINCT cmt_commit_hash) AS n
			FROM aveloxis_data.commits
			WHERE repo_id = ANY($1) AND cmt_author_timestamp >= $2 AND cmt_author_timestamp < $3
			GROUP BY 1
			UNION ALL
			SELECT date_trunc('%[1]s', d.day::timestamp), SUM(d.commits)
			FROM aveloxis_data.repo_commit_daily d
			WHERE d.repo_id = ANY($4)
			  AND d.day >= (($2::timestamptz) AT TIME ZONE 'UTC')::date
			  AND d.day <  (($3::timestamptz) AT TIME ZONE 'UTC')::date
			GROUP BY 1
		) a
		GROUP BY 1 ORDER BY 1`,
	// Distinct resolved authors per bucket, the person distinct per bucket
	// before the deleted-loser rule (as contributors); the daily table's
	// authors for the repositories it serves ($4; dailyAuthorIdentitySQL,
	// the rule top contributors applies), the stored id for the rest.
	"committers": `
		SELECT p.bucket, COUNT(*)::float
		FROM (
			SELECT DISTINCT date_trunc('%[1]s', ts AT TIME ZONE 'UTC') AS bucket, cntrb
			FROM (
				SELECT cmt_author_timestamp AS ts, cmt_ght_author_id AS cntrb FROM aveloxis_data.commits
				WHERE repo_id = ANY($1) AND cmt_ght_author_id IS NOT NULL
				UNION ALL
				SELECT (d.day::timestamp AT TIME ZONE 'UTC'), ` + dailyAuthorIdentitySQL + `
				FROM aveloxis_data.repo_commit_daily d
				WHERE d.repo_id = ANY($4)
				  AND d.day >= (($2::timestamptz) AT TIME ZONE 'UTC')::date
				  AND d.day <  (($3::timestamptz) AT TIME ZONE 'UTC')::date
			) u
			WHERE ts >= $2 AND ts < $3 AND cntrb IS NOT NULL
		) p
		  -- v0.27.37 (Phase 1f): exclude soft-deleted merge losers,
		  -- matching the contributors metric and the catalog text.
		WHERE NOT EXISTS (
			SELECT 1 FROM aveloxis_data.contributors c
			WHERE c.cntrb_id = p.cntrb AND COALESCE(c.cntrb_deleted, 0) <> 0)
		GROUP BY 1 ORDER BY 1`,
}

// seriesBuckets are the buckets a series can be asked in, each mapped to
// the date_trunc unit it is (0.29.211): a reader takes the unit from the
// map, never from its caller, so that what reaches a statement's text is
// one of these values whatever was asked for.
var seriesBuckets = map[string]string{"week": "week", "month": "month"}

// metricSeriesStatement is MetricWeeklySeries' statement for a metric that
// is a key of metricSeriesSQL and a bucket that is one of seriesBuckets;
// anything else is refused here, before a statement exists.
func metricSeriesStatement(metric, bucket string) (string, error) {
	unit, ok := seriesBuckets[bucket]
	if !ok {
		return "", fmt.Errorf("invalid bucket %q", bucket)
	}
	q, ok := metricSeriesSQL[metric]
	if !ok {
		return "", fmt.Errorf("unknown temporal metric %q", metric)
	}
	return fmt.Sprintf(q, unit), nil
}

// MetricWeeklySeries returns the bucketed series for one base
// temporal metric over a repo-id set. bucket ∈ week|month (validated
// here as defense in depth — it is interpolated into SQL).
func (s *PostgresStore) MetricWeeklySeries(ctx context.Context, repoIDs []int64, metric, bucket string, since, until time.Time) ([]WeeklyPoint, error) {
	if _, ok := seriesBuckets[bucket]; !ok {
		return nil, fmt.Errorf("invalid bucket %q", bucket)
	}
	q, ok := metricSeriesSQL[metric]
	if !ok {
		return nil, fmt.Errorf("unknown temporal metric %q", metric)
	}
	args := []any{repoIDs, since, until}
	if strings.Contains(q, "$4") {
		// The statement itself says it takes the split (one list, not a
		// second registry of metric names — review round 2 F5; a statement
		// that reads commits without it is refused by the pin
		// TestEveryCommitReadingSeriesTakesTheDailySplit).
		// The commit arm (0.29.137; summary/49's rule): the daily table for
		// every repository whose picture is complete when the window is
		// UTC-day aligned — the chart windows are bucket starts, so they
		// are — and the commit-file rows for the rest, in one statement;
		// $1 becomes the rest, the commits arm's positive filter, so a
		// complete repository's per-file rows are never visited (Copilot
		// PR #249 #3). code_change_commits over a SET is never split: its
		// hash path deduplicates a commit shared across the set's
		// repositories, which daily counts cannot (Copilot PR #249 #1).
		live, daily := repoIDs, []int64{}
		if metric != "code_change_commits" || len(repoIDs) == 1 {
			served, err := s.commitDailyServesOf(ctx, repoIDs, since, until)
			if err != nil {
				return nil, fmt.Errorf("metric %s: %w", metric, err)
			}
			if len(served) > 0 {
				daily = served
				live = complementOf(repoIDs, served)
			}
		}
		args = []any{live, since, until, daily} // never nil: ANY(NULL) and $1 || NULL are NULL, not empty
	}
	stmt, err := metricSeriesStatement(metric, bucket)
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, stmt, args...)
	if err != nil {
		return nil, fmt.Errorf("metric %s: %w", metric, err)
	}
	defer rows.Close()
	var out []WeeklyPoint
	for rows.Next() {
		var p WeeklyPoint
		if err := rows.Scan(&p.Bucket, &p.Value); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// SnapshotValue is one snapshot-metric result for an entity.
type SnapshotValue struct {
	Value  float64        `json:"value"`
	AsOf   *time.Time     `json:"as_of,omitempty"`
	Detail map[string]any `json:"detail,omitempty"`
}

// LaborInvestmentSnapshot: COCOMO-II basic over the latest SCC scan.
// person-months = 2.94 · KLOC^1.0997 (documented in
// docs/guide/metrics.md with the $-conversion left to the caller).
func (s *PostgresStore) LaborInvestmentSnapshot(ctx context.Context, repoIDs []int64) (SnapshotValue, error) {
	var kloc float64
	var asOf *time.Time
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(SUM(rl.code_lines), 0) / 1000.0, MAX(rl.rl_analysis_date)
		FROM aveloxis_data.repo_labor rl
		JOIN (SELECT repo_id, MAX(rl_analysis_date) AS d
		      FROM aveloxis_data.repo_labor WHERE repo_id = ANY($1) GROUP BY repo_id) latest
		  ON latest.repo_id = rl.repo_id AND latest.d = rl.rl_analysis_date`, repoIDs).Scan(&kloc, &asOf)
	if err != nil {
		return SnapshotValue{}, err
	}
	pm := 0.0
	if kloc > 0 {
		pm = 2.94 * math.Pow(kloc, 1.0997)
	}
	return SnapshotValue{Value: pm, AsOf: asOf, Detail: map[string]any{
		"kloc": kloc, "model": "COCOMO-II basic: 2.94*KLOC^1.0997 person-months",
	}}, nil
}

// libyearUnknownSQL selects a dependency row whose libyear is not known and
// could be: no libyear, and a status other than the two that mean there is
// nothing to measure, "no timeline" and (0.30.4) "built in repository", a
// module of the repository's own Maven build. One spelling, for every
// aggregate that says how many unknowns it skipped; the Go twin is
// model.LibyearIsUnknown.
const libyearUnknownSQL = `(libyear IS NULL AND COALESCE(libyear_status, '') NOT IN ('no_timeline', 'built_in_repository'))`

// UpstreamDependenciesSnapshot: direct-dependency count + median
// libyear staleness from the latest libyear pass.
func (s *PostgresStore) UpstreamDependenciesSnapshot(ctx context.Context, repoIDs []int64) (SnapshotValue, error) {
	// v0.27.46 (summary/19 P3, decision #4 — regulatory alignment
	// over 8Knot compatibility): the HEADLINE count + median cover
	// runtime-scope deps only; dev/test/build/optional/peer split out
	// into detail companions. Staleness of pinned dev tooling is a
	// weaker signal than staleness of shipped deps, and the P2 Python
	// expansion would otherwise discontinuously jump every Python
	// repo's headline the week the knob flips on. DOCUMENTED SEMANTIC
	// BUMP: pre-v0.27.46 the headline counted all deps.
	var runtimeCount, devCount float64
	var runtimeMedian, devMedian *float64
	var runtimeUnknown, devUnknown int
	var asOf *time.Time
	// 0.29.198: the counts and medians are over the rows that HAVE a
	// libyear, as before; the rows that should have one and do not are
	// counted beside them (libyear_unknown), in the same runtime and
	// development split, so the aggregate says how many it skipped. A row
	// with no timeline to measure against (a GitHub Action) is not an
	// unknown: there is nothing to know.
	err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*) FILTER (WHERE libyear IS NOT NULL AND COALESCE(type, '') NOT IN ('dev','test','build','optional','peer'))::float,
		       COUNT(*) FILTER (WHERE libyear IS NOT NULL AND COALESCE(type, '') IN ('dev','test','build','optional','peer'))::float,
		       percentile_cont(0.5) WITHIN GROUP (ORDER BY libyear)
		           FILTER (WHERE libyear IS NOT NULL AND COALESCE(type, '') NOT IN ('dev','test','build','optional','peer')),
		       percentile_cont(0.5) WITHIN GROUP (ORDER BY libyear)
		           FILTER (WHERE libyear IS NOT NULL AND COALESCE(type, '') IN ('dev','test','build','optional','peer')),
		       MAX(data_collection_date) FILTER (WHERE libyear IS NOT NULL),
		       COUNT(*) FILTER (WHERE `+libyearUnknownSQL+` AND COALESCE(type, '') NOT IN ('dev','test','build','optional','peer')),
		       COUNT(*) FILTER (WHERE `+libyearUnknownSQL+` AND COALESCE(type, '') IN ('dev','test','build','optional','peer'))
		FROM aveloxis_data.repo_deps_libyear
		WHERE repo_id = ANY($1)`, repoIDs).
		Scan(&runtimeCount, &devCount, &runtimeMedian, &devMedian, &asOf, &runtimeUnknown, &devUnknown)
	if err != nil {
		return SnapshotValue{}, err
	}
	d := map[string]any{
		"total_count":         runtimeCount + devCount,
		"dev_count":           devCount,
		"libyear_unknown":     runtimeUnknown,
		"dev_libyear_unknown": devUnknown,
	}
	if runtimeMedian != nil {
		d["median_libyear"] = *runtimeMedian
	}
	if devMedian != nil {
		d["dev_median_libyear"] = *devMedian
	}
	return SnapshotValue{Value: runtimeCount, AsOf: asOf, Detail: d}, nil
}

// LicenseCoverageSnapshot: % of scanned source files carrying a
// detected SPDX license + distinct license count (scancode).
func (s *PostgresStore) LicenseCoverageSnapshot(ctx context.Context, repoIDs []int64) (SnapshotValue, error) {
	var total, licensed, distinct float64
	err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*)::float,
		       COUNT(*) FILTER (WHERE COALESCE(detected_license_expression_spdx,'') <> '')::float,
		       COUNT(DISTINCT NULLIF(detected_license_expression_spdx,''))::float
		FROM aveloxis_scan.scancode_file_results
		WHERE repo_id = ANY($1)`, repoIDs).Scan(&total, &licensed, &distinct)
	if err != nil {
		return SnapshotValue{}, err
	}
	pct := 0.0
	if total > 0 {
		pct = 100 * licensed / total
	}
	return SnapshotValue{Value: pct, Detail: map[string]any{
		"files_scanned": total, "files_with_license": licensed, "distinct_spdx": distinct,
	}}, nil
}

// OrgSearchResult is one owner-grouping for the entity picker.
type OrgSearchResult struct {
	Host      string `json:"host"`
	Login     string `json:"login"`
	RepoCount int    `json:"repo_count"`
}

// SearchOrgs groups tracked repos by owner for the compare picker.
func (s *PostgresStore) SearchOrgs(ctx context.Context, query string, limit int) ([]OrgSearchResult, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT LOWER(repo_owner),
		       COALESCE(MIN(`+repoHostSQL+`), ''),
		       COUNT(*)
		FROM aveloxis_data.repos
		WHERE repo_owner ILIKE $1 ESCAPE '\'
		GROUP BY 1 ORDER BY 3 DESC LIMIT $2`, LikeContains(query), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []OrgSearchResult
	for rows.Next() {
		var o OrgSearchResult
		if err := rows.Scan(&o.Login, &o.Host, &o.RepoCount); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

// LastActivityAt returns the most recent observed activity across the
// repo set — the MAX of last issue, last PR, and last commit (author
// timestamp). Unlike FirstActivityAt it deliberately omits
// repos.created_at (creation is not activity) and is NOT cached: last
// activity advances as a repo collects, so a process-lifetime cache
// would go stale (the v0.27.24 first-activity cache is safe only
// because first activity is immutable). ok=false when the repo set
// has no activity yet. (v0.27.50: the chart "last-active ceiling" for
// archived/dormant repos, mirror of the first-activity floor.)
//
// The commits arm, in order (both readers): the stored bound when
// plausible (exact; the facade writes it); else, when the repository's
// daily picture is complete, the last/first plausible day of
// repo_commit_daily (a UTC midnight: a lower bound of the true last
// instant, which every consumer rounds to a UTC day — one primary-key
// read); else the live scan of the commits table. A production fleet, 2026-10-07: with
// the daily table built fleet-wide, /stats still answered 503 on the
// nine largest repositories — their stored bounds were bogus (a 2085-dated
// commit the kernel forks share; an epoch first commit) and so read as
// unfilled until their next walk repairs them, and this reader was the one
// live scan left on the page (3.2M rows, 152 s, measured on a production fleet).
func (s *PostgresStore) LastActivityAt(ctx context.Context, repoIDs []int64) (time.Time, bool, error) {
	byRepo, err := s.lastActivityByRepo(ctx, repoIDs)
	if err != nil {
		return time.Time{}, false, err
	}
	var la time.Time
	ok := false
	for _, at := range byRepo {
		if !ok || at.After(la) {
			la, ok = at, true
		}
	}
	return la, ok, nil
}

// lastActivityByRepo is the one activity reader (stage 1b: the stats
// batch reads it per id; LastActivityAt is its MAX): each repository's
// most recent issue, pull request or commit, UTC. A repository with no
// activity is absent from the map.
//
// One row per arm per repository (O11 option 1, 2026-09-29): MAX over
// `repo_id = ANY($1)` cannot take PostgreSQL's one-row MIN/MAX path, so
// the issue and PR arms read every index entry of a giant repository.
// ORDER BY … DESC LIMIT 1 on (repo_id, created_at) reads one; IS NOT NULL
// because DESC puts NULLs first. The commits arm reads the stored
// repos.last_commit_at (O11 option 2): there is no (repo_id,
// cmt_author_timestamp) index — only a partial timestamp index from 2024
// on, which this query cannot use — so the live form reads every per-file
// commit row of the repository. The live scan is COALESCE's fallback,
// taken only while the column is unfilled (the facade fills it on the
// repository's next collection). A stored bound outside the plausible
// range (a bogus author date — 2080, or the epoch — written before the
// rule, 2026-10-07) reads as unfilled, and the live arm reads only
// plausible rows; the next walk repairs the stored value
// (RecordCommitBounds).
func (s *PostgresStore) lastActivityByRepo(ctx context.Context, repoIDs []int64) (map[int64]time.Time, error) {
	out := make(map[int64]time.Time, len(repoIDs))
	if len(repoIDs) == 0 {
		return out, nil
	}
	bound := LatestPlausibleCommitTime(time.Now())
	rows, err := s.pool.Query(ctx, `
		SELECT r.id, GREATEST(
			(SELECT created_at FROM aveloxis_data.issues
			  WHERE repo_id = r.id AND created_at IS NOT NULL ORDER BY created_at DESC LIMIT 1),
			(SELECT created_at FROM aveloxis_data.pull_requests
			  WHERE repo_id = r.id AND created_at IS NOT NULL ORDER BY created_at DESC LIMIT 1),
			COALESCE(
			  (SELECT last_commit_at FROM aveloxis_data.repos WHERE repo_id = r.id AND last_commit_at >= $3::timestamptz AND last_commit_at < $2::timestamptz),
			  (SELECT (MAX(d.day)::timestamp AT TIME ZONE 'UTC') FROM aveloxis_data.repo_commit_daily d
			    WHERE d.repo_id = r.id AND d.day >= ($3::timestamptz AT TIME ZONE 'UTC')::date AND d.day < ($2::timestamptz AT TIME ZONE 'UTC')::date
			      AND EXISTS (SELECT 1 FROM aveloxis_data.repos p WHERE p.repo_id = r.id AND p.commit_daily_complete_at IS NOT NULL)),
			  (SELECT cmt_author_timestamp FROM aveloxis_data.commits
			    WHERE repo_id = r.id AND cmt_author_timestamp IS NOT NULL AND cmt_author_timestamp >= $3::timestamptz AND cmt_author_timestamp < $2::timestamptz
			    ORDER BY cmt_author_timestamp DESC LIMIT 1))
		)
		FROM unnest($1::bigint[]) AS r(id)`, repoIDs, bound, EarliestPlausibleCommitTime())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		var la *time.Time
		if err := rows.Scan(&id, &la); err != nil {
			return nil, err
		}
		if la != nil {
			out[id] = la.UTC()
		}
	}
	return out, rows.Err()
}

// FirstActivityAt returns the earliest known activity across a repo
// set (v0.27.24): the LEAST of first issue, first PR, first commit
// (author timestamp), and the forge's repo creation date. It is the
// per-entity floor the compare endpoint clamps chart windows to, so a
// young repo's series starts when its data starts instead of at the
// requested window's beginning.
//
// ok=false means the set has no dateable activity at all (nothing
// collected yet) — callers fall back to the unclamped window.
//
// Fail-safe by construction: a repo with imported ancient history (or
// a bogus 1970 git timestamp) yields a floor BEFORE the window start,
// making the clamp a no-op — never hidden data inside the window.
// Postgres LEAST ignores NULL operands.
//
// Cost note: the issues/PR arms ride idx_issues_repo_created_reporter /
// idx_pull_requests_repo_created_author (0.29.77; the same (repo_id,
// created_at) keys as the v0.27.4 indexes they superseded) one row per
// repository. The commits
// arm reads the stored repos.first_commit_at (v0.29.70, O11 option 2)
// and scans the repository's per-file rows only while that column is
// unfilled — there is still deliberately no (repo_id,
// cmt_author_timestamp) index on the fleet's largest table. The API
// layer keeps each entity's floor in its series cache under the
// entity's collection generation (0.29.123): history can grow backward
// (an older history landing in a later collection), so the floor is
// read again when the repositories' state moves, never memoised for
// the process's life.
func (s *PostgresStore) FirstActivityAt(ctx context.Context, repoIDs []int64) (time.Time, bool, error) {
	if len(repoIDs) == 0 {
		return time.Time{}, false, nil
	}
	// Per-repository arms, as LastActivityAt (O11 option 1); a stored first
	// outside the plausible range (the epoch an unset clock stamps, or a
	// repository whose only dated commits were bogus when it was filled)
	// reads as unfilled (2026-10-07).
	bound := LatestPlausibleCommitTime(time.Now())
	var fa *time.Time
	err := s.pool.QueryRow(ctx, `
		SELECT MIN(LEAST(
			(SELECT created_at FROM aveloxis_data.issues
			  WHERE repo_id = r.id AND created_at IS NOT NULL ORDER BY created_at LIMIT 1),
			(SELECT created_at FROM aveloxis_data.pull_requests
			  WHERE repo_id = r.id AND created_at IS NOT NULL ORDER BY created_at LIMIT 1),
			COALESCE(
			  (SELECT first_commit_at FROM aveloxis_data.repos WHERE repo_id = r.id AND first_commit_at >= $3::timestamptz AND first_commit_at < $2::timestamptz),
			  (SELECT (MIN(d.day)::timestamp AT TIME ZONE 'UTC') FROM aveloxis_data.repo_commit_daily d
			    WHERE d.repo_id = r.id AND d.day >= ($3::timestamptz AT TIME ZONE 'UTC')::date AND d.day < ($2::timestamptz AT TIME ZONE 'UTC')::date
			      AND EXISTS (SELECT 1 FROM aveloxis_data.repos p WHERE p.repo_id = r.id AND p.commit_daily_complete_at IS NOT NULL)),
			  (SELECT cmt_author_timestamp FROM aveloxis_data.commits
			    WHERE repo_id = r.id AND cmt_author_timestamp IS NOT NULL AND cmt_author_timestamp >= $3::timestamptz AND cmt_author_timestamp < $2::timestamptz
			    ORDER BY cmt_author_timestamp LIMIT 1)),
			(SELECT created_at FROM aveloxis_data.repos WHERE repo_id = r.id)
		))
		FROM unnest($1::bigint[]) AS r(id)`, repoIDs, bound, EarliestPlausibleCommitTime()).Scan(&fa)
	if err != nil {
		return time.Time{}, false, err
	}
	if fa == nil {
		return time.Time{}, false, nil
	}
	return fa.UTC(), true, nil
}

// complementOf is ids without the members of served, in ids' order (both
// small: a chart's one repository, a comparison's at most 500).
func complementOf(ids, served []int64) []int64 {
	drop := make(map[int64]bool, len(served))
	for _, id := range served {
		drop[id] = true
	}
	rest := make([]int64, 0, len(ids))
	for _, id := range ids {
		if !drop[id] {
			rest = append(rest, id)
		}
	}
	return rest
}
