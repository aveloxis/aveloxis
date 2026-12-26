// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/spdx"
)

// WeeklyDataPoint is a single week's aggregated count for a metric.
type WeeklyDataPoint struct {
	WeekStart time.Time `json:"week_start"`
	Count     int       `json:"count"`
}

// TimeSeriesResult holds weekly time-series data for multiple metrics.
type TimeSeriesResult struct {
	RepoID    int64             `json:"repo_id"`
	RepoName  string            `json:"repo_name"`
	RepoOwner string            `json:"repo_owner"`
	Commits   []WeeklyDataPoint `json:"commits"`
	PRsOpened []WeeklyDataPoint `json:"prs_opened"`
	PRsMerged []WeeklyDataPoint `json:"prs_merged"`
	Issues    []WeeklyDataPoint `json:"issues"`
}

// weeklyCommitsSQL is the weekly commit series' statement: from the commit
// rows, or (daily) from the daily table that serves the window.
func weeklyCommitsSQL(daily bool) string {
	commitsSQL := `
		SELECT date_trunc('week', cmt_author_timestamp AT TIME ZONE 'UTC') AS week_start,
			COUNT(DISTINCT cmt_commit_hash) AS cnt
		FROM aveloxis_data.commits
		WHERE repo_id = $1 AND cmt_author_timestamp >= $2 AND cmt_author_timestamp < $3
		  AND cmt_author_timestamp IS NOT NULL
		GROUP BY week_start
		ORDER BY week_start`
	if daily {
		commitsSQL = dailyWeeklyCommitsSQL
	}
	return commitsSQL
}

// GetRepoTimeSeries returns weekly aggregated counts for a repo's key metrics
// between `since` and `until` (inclusive lower, exclusive upper), both
// clamped to the plausible range: the lower bound is at least the earliest
// plausible commit time (BoundedLower; a zero `since` means from it) and
// the upper at most the latest (BoundedUpper; a zero `until` means up to it).
// Uses date_trunc('week', timestamp) for consistent Monday-aligned weeks.
//
// v0.27.36: every query/scan error propagates. The pre-fix structure
// swallowed all four query errors and always returned nil, so a DB
// failure rendered as an empty chart indistinguishable from a genuinely
// inactive repo (summary/18 Phase 0b).
func (s *PostgresStore) GetRepoTimeSeries(ctx context.Context, repoID int64, since, until time.Time) (*TimeSeriesResult, error) {
	result := &TimeSeriesResult{RepoID: repoID}

	// Get repo name for labels.
	if err := s.pool.QueryRow(ctx,
		`SELECT repo_name, repo_owner FROM aveloxis_data.repos WHERE repo_id = $1`,
		repoID).Scan(&result.RepoName, &result.RepoOwner); err != nil {
		return nil, fmt.Errorf("time series repo lookup: %w", err)
	}

	// The bounds are resolveWindow's (stage 1b: one normalizer, shared
	// with the contributions readers): the upper bound is at most the
	// latest plausible commit time (a UTC midnight: an open-ended window
	// stays day-aligned so the daily commit table can serve it —
	// summary/49; and bogus future author dates never stretch the series —
	// 2026-10-07, NVIDIA/nova's 2080s), the lower no earlier than the
	// plausible floor (an unset clock stamps the epoch).
	since, upper := resolveWindow(since, until)

	// The commit series (summary/49): the daily table when it serves this
	// window, the commits table otherwise (one row per file per commit, so
	// count distinct hashes).
	daily, err := s.commitDailyServes(ctx, repoID, since, upper)
	if err != nil {
		return nil, fmt.Errorf("time series: %w", err)
	}
	result.Commits, err = s.weeklySeries(ctx, weeklyCommitsSQL(daily), repoID, since, upper)
	if err != nil {
		return nil, fmt.Errorf("weekly commits: %w", err)
	}

	result.PRsOpened, err = s.weeklySeries(ctx, `
		SELECT date_trunc('week', created_at AT TIME ZONE 'UTC') AS week_start,
			COUNT(*) AS cnt
		FROM aveloxis_data.pull_requests
		WHERE repo_id = $1 AND created_at >= $2 AND created_at < $3
		  AND created_at IS NOT NULL
		GROUP BY week_start
		ORDER BY week_start`, repoID, since, upper)
	if err != nil {
		return nil, fmt.Errorf("weekly PRs opened: %w", err)
	}

	result.PRsMerged, err = s.weeklySeries(ctx, `
		SELECT date_trunc('week', merged_at AT TIME ZONE 'UTC') AS week_start,
			COUNT(*) AS cnt
		FROM aveloxis_data.pull_requests
		WHERE repo_id = $1 AND merged_at >= $2 AND merged_at < $3
		  AND merged_at IS NOT NULL
		GROUP BY week_start
		ORDER BY week_start`, repoID, since, upper)
	if err != nil {
		return nil, fmt.Errorf("weekly PRs merged: %w", err)
	}

	result.Issues, err = s.weeklySeries(ctx, `
		SELECT date_trunc('week', created_at AT TIME ZONE 'UTC') AS week_start,
			COUNT(*) AS cnt
		FROM aveloxis_data.issues
		WHERE repo_id = $1 AND created_at >= $2 AND created_at < $3
		  AND created_at IS NOT NULL
		GROUP BY week_start
		ORDER BY week_start`, repoID, since, upper)
	if err != nil {
		return nil, fmt.Errorf("weekly issues: %w", err)
	}

	return result, nil
}

// weeklySeries runs one weekly-bucketed aggregate query and scans the
// points, surfacing every query, scan, and iteration error.
func (s *PostgresStore) weeklySeries(ctx context.Context, query string, repoID int64, since, upper time.Time) ([]WeeklyDataPoint, error) {
	rows, err := s.pool.Query(ctx, query, repoID, since, upper)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []WeeklyDataPoint{} // D6: a series with no activity is []
	for rows.Next() {
		var dp WeeklyDataPoint
		if err := rows.Scan(&dp.WeekStart, &dp.Count); err != nil {
			return nil, err
		}
		out = append(out, dp)
	}
	return out, rows.Err()
}

// LicenseCount is a single license with its count and OSI compliance status.
type LicenseCount struct {
	License string `json:"license"`
	Count   int    `json:"count"`
	IsOSI   bool   `json:"is_osi"`
}

// normalizeLicense is the license table's row key, shared by the aggregate
// (GetRepoLicensesScoped), the scancode table and the drill-down
// (DepsFiltered): NormalizeLicenseToSPDX, then internal/spdx.DisplayKey, so
// every spelling of one license choice ("MIT OR Apache-2.0",
// "Apache-2.0 OR MIT", "MIT/Apache-2.0") is one row (worklist 53, decision
// 4: the table only; the stored value and the SBOMs keep the registry's
// order).
func normalizeLicense(license string) string {
	return spdx.DisplayKey(NormalizeLicenseToSPDX(license))
}

// licenseRowUniverseSQL is the ONE spelling (SR-17) of the licenses
// table's row-universe predicates, shared by the aggregate
// (GetRepoLicensesScoped) and the drill-down (DepsFiltered) so the
// "clicking a bucket of N lists exactly N rows" reconciliation cannot
// drift when either side is edited. Positional contract: $1 = repo_id
// (consumed by the caller's WHERE), $2 = runtimeOnly. v0.27.47: the
// githubactions exclusion applies in BOTH scopes — those rows carry no
// license data, and counting them as 'Unknown' would pollute the
// compliance view (runtime already excludes them via type='build').
// v0.29.162: a row the registry did not answer for (libyear_status
// not_on_registry, cannot_be_asked or lookup_failed) that has no license is
// outside the universe for the same reason: nothing was asked about its
// license, so "Unknown" would be a claim about a question never put. Before
// that release such a dependency had no row at all, so the bucket does not
// grow. 0.30.4: built_in_repository is what not_on_registry is for a module
// of the repository's own Maven build (every registry asked answered "not
// found"; until 0.30.4 such a row was not_on_registry), and is left out the
// same way. A row with no status recorded, and a Go row that has its license
// from the forge, stay in.
const licenseRowUniverseSQL = `
		  AND ($2 = FALSE OR COALESCE(type, '') NOT IN ('dev','test','build','optional','peer'))
		  AND package_manager <> 'githubactions'
		  AND NOT (COALESCE(libyear_status, '') IN ('not_on_registry', 'cannot_be_asked', 'lookup_failed', 'built_in_repository')
		           AND TRIM(COALESCE(license, '')) = '')`

// licenseLeftOutSQL selects the rows the licence universe leaves out because
// the registry was never asked about their licence: the last clause of
// licenseRowUniverseSQL, the other way round. GitHub Actions rows are left
// out of the universe too, and are NOT counted here: they have no licence
// data by nature, and a count of them would say nothing about coverage.
const licenseLeftOutSQL = `
		  AND ($2 = FALSE OR COALESCE(type, '') NOT IN ('dev','test','build','optional','peer'))
		  AND package_manager <> 'githubactions'
		  AND (COALESCE(libyear_status, '') IN ('not_on_registry', 'cannot_be_asked', 'lookup_failed', 'built_in_repository')
		       AND TRIM(COALESCE(license, '')) = '')`

// CountRepoLicenseRowsLeftOut is how many of a repository's dependencies
// are outside the licences table under the same scope filter, because the
// registry did not answer for them and nothing gave them a licence
// (0.29.198; the licences answer's left_out). The table's "Unknown" bucket
// is a licence that was looked for and not found; these were not looked
// for.
func (s *PostgresStore) CountRepoLicenseRowsLeftOut(ctx context.Context, repoID int64, runtimeOnly bool) (int, error) {
	var n int
	err := s.pool.QueryRow(ctx, `SELECT COUNT(*) FROM aveloxis_data.repo_deps_libyear
		WHERE repo_id = $1`+licenseLeftOutSQL, repoID, runtimeOnly).Scan(&n)
	return n, err
}

// GetRepoLicensesScoped returns a summary of dependency licenses for a
// repo, with counts and OSI compliance indicators; dependencies with no
// declared license (empty, whitespace, or sentinel values like
// NOASSERTION) are grouped under "Unknown". An optional
// runtime-scope filter (v0.27.46, summary/19 P3 — decision #8:
// license COMPLIANCE obligations attach overwhelmingly to distributed
// runtime deps; dev tooling licenses are informational). runtimeOnly
// excludes rows whose type is a known non-runtime scope; "" and
// unrecognized values count as runtime (the IsRuntimeScope semantic,
// expressed in SQL).
func (s *PostgresStore) GetRepoLicensesScoped(ctx context.Context, repoID int64, runtimeOnly bool) ([]LicenseCount, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT COALESCE(NULLIF(TRIM(license), ''), 'Unknown') AS lic,
			COUNT(*) AS cnt
		FROM aveloxis_data.repo_deps_libyear
		WHERE repo_id = $1`+licenseRowUniverseSQL+`
		GROUP BY lic
		ORDER BY cnt DESC`, repoID, runtimeOnly)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	// Aggregate: SQL handles empty/whitespace → 'Unknown', Go normalizes
	// sentinel values (NOASSERTION, NONE, etc.) that SQL doesn't catch.
	counts := make(map[string]int)
	for rows.Next() {
		var lic string
		var cnt int
		if err := rows.Scan(&lic, &cnt); err != nil {
			return nil, err
		}
		counts[normalizeLicense(lic)] += cnt
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	result := []LicenseCount{} // D6: no dependencies is []
	for lic, cnt := range counts {
		result = append(result, LicenseCount{
			License: lic,
			Count:   cnt,
			IsOSI:   licenseKeyIsOSI(lic),
		})
	}
	// Sort by count descending for stable output.
	slices.SortFunc(result, func(a, b LicenseCount) int {
		if a.Count != b.Count {
			return b.Count - a.Count // descending
		}
		return strings.Compare(a.License, b.License)
	})
	return result, nil
}

// licenseKeyIsOSI is the OSI badge for a license-table ROW: key is already
// the table's normalized key (normalizeLicense), so it is judged as it is.
// Normalizing it again (isOSILicense) read an unidentified text's truncated
// first line ("MIT License") as that license (mcp-gopls review, v0.29.67).
func licenseKeyIsOSI(key string) bool { return spdx.OSIApproved(key) }
