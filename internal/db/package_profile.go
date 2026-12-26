// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The package profile's reads that look past findings at a known version
// (0.29.254; summary/70, 8.5): the marks on each advisory row and the
// advisories held only on undetermined versions; the repositories behind
// each mark's undetermined count; and the rows time to close is computed
// from. Each reads the findings of one package in a scope directly, as the
// profile's repository and version reads do; none is a view.

import (
	"context"
	"fmt"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

const profileCohortFilter = " AND v.repo_id = ANY($3)"

// packageAdvisoryMarksSQL is, per advisory of a package ($1 ecosystem, $2
// name), its stored facts and the number of repositories whose only
// current flagged finding of it is versionless: flagged on a
// version-not-determined finding and on no exposure finding of that
// advisory in the same repository. %s is the repo filter.
const packageAdvisoryMarksSQL = `
	SELECT r.vuln_id, r.cve_id, r.severity, r.cvss_score, r.malicious, r.exploited, r.withdrawn_at,
	       COUNT(*) FILTER (WHERE r.undetermined AND NOT r.known) AS repos_undetermined, r.published_at
	  FROM (SELECT v.vuln_id, v.repo_id, COALESCE(a.cve_id, '') AS cve_id, COALESCE(a.severity, '') AS severity,
	               COALESCE(a.cvss_score, 0) AS cvss_score, a.malicious, a.exploited, a.withdrawn_at, a.published_at,
	               bool_or(` + liveFindingSQL + ` AND (a.malicious OR a.exploited) AND ` + vulnClassSQL + ` = 'version_not_determined') AS undetermined,
	               bool_or(` + liveFindingSQL + ` AND (a.malicious OR a.exploited) AND ` + vulnClassSQL + ` = 'exposure')               AS known
	          FROM ` + findingsWithAdvisorySQL + `
	         WHERE v.ecosystem = $1 AND v.package_name = $2%s
	         GROUP BY v.vuln_id, v.repo_id, a.cve_id, a.severity, a.cvss_score, a.malicious, a.exploited, a.withdrawn_at, a.published_at) r
	 GROUP BY r.vuln_id, r.cve_id, r.severity, r.cvss_score, r.malicious, r.exploited, r.withdrawn_at, r.published_at
	 ORDER BY r.vuln_id`

func packageAdvisoryMarksStatement(cohort bool) string {
	if cohort {
		return fmt.Sprintf(packageAdvisoryMarksSQL, profileCohortFilter)
	}
	return fmt.Sprintf(packageAdvisoryMarksSQL, "")
}

// attachAdvisoryMarks sets the marks on the advisory rows of a package and
// appends, after them, a row for each flagged advisory held only on
// undetermined versions (its counts at a known version 0), by identifier.
func (s *PostgresStore) attachAdvisoryMarks(ctx context.Context, ecosystem, name string, repoIDs []int64, advisories []PackageAdvisory) ([]PackageAdvisory, error) {
	args := []any{ecosystem, name}
	if repoIDs != nil {
		args = append(args, repoIDs)
	}
	rows, err := s.pool.Query(ctx, packageAdvisoryMarksStatement(repoIDs != nil), args...)
	if err != nil {
		return nil, fmt.Errorf("package advisory marks %s/%s: %w", ecosystem, name, err)
	}
	defer rows.Close()
	at := make(map[string]int, len(advisories))
	for i, a := range advisories {
		at[a.VulnID] = i
	}
	for rows.Next() {
		var m PackageAdvisory
		if err := rows.Scan(&m.VulnID, &m.CVEID, &m.Severity, &m.MaxCVSS, &m.Malicious, &m.Exploited, &m.WithdrawnAt, &m.ReposUndetermined, &m.PublishedAt); err != nil {
			return nil, fmt.Errorf("package advisory marks %s/%s: scan: %w", ecosystem, name, err)
		}
		if i, listed := at[m.VulnID]; listed {
			advisories[i].Malicious, advisories[i].Exploited = m.Malicious, m.Exploited
			advisories[i].WithdrawnAt, advisories[i].ReposUndetermined = m.WithdrawnAt, m.ReposUndetermined
			continue
		}
		if m.ReposUndetermined > 0 {
			advisories = append(advisories, m)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("package advisory marks %s/%s: %w", ecosystem, name, err)
	}
	return advisories, nil
}

// PackageUndeterminedRepo is a repository of the profile's "version not
// determined" list: for at least one mark it has a current versionless
// finding with that flag and no current finding with that flag at a known
// version. Malicious and Exploited say for which mark.
type PackageUndeterminedRepo struct {
	RepoID    int64  `json:"repo_id"`
	Owner     string `json:"repo_owner"`
	Name      string `json:"repo_name"`
	Malicious bool   `json:"malicious"`
	Exploited bool   `json:"exploited"`
}

// packageUndeterminedReposSQL: $1 ecosystem, $2 name, then the cohort when
// there is one, then the limit. The total rides on every row, so it is the
// union of the two marks' undetermined repositories by construction.
const packageUndeterminedReposSQL = `
	WITH fl AS (
	    SELECT v.repo_id,
	           bool_or(a.malicious AND ` + vulnClassSQL + ` = 'exposure')               AS mal_known,
	           bool_or(a.malicious AND ` + vulnClassSQL + ` = 'version_not_determined') AS mal_undetermined,
	           bool_or(a.exploited AND ` + vulnClassSQL + ` = 'exposure')               AS ex_known,
	           bool_or(a.exploited AND ` + vulnClassSQL + ` = 'version_not_determined') AS ex_undetermined
	      FROM ` + findingsWithAdvisorySQL + `
	     WHERE v.ecosystem = $1 AND v.package_name = $2 AND ` + liveFindingSQL + `
	       AND (a.malicious OR a.exploited)
	       AND ` + vulnClassSQL + ` IN ('exposure', 'version_not_determined')%s
	     GROUP BY v.repo_id
	)
	SELECT fl.repo_id, r.repo_owner, r.repo_name,
	       (fl.mal_undetermined AND NOT fl.mal_known) AS malicious,
	       (fl.ex_undetermined AND NOT fl.ex_known)   AS exploited,
	       COUNT(*) OVER () AS total
	  FROM fl JOIN aveloxis_data.repos r USING (repo_id)
	 WHERE (fl.mal_undetermined AND NOT fl.mal_known) OR (fl.ex_undetermined AND NOT fl.ex_known)
	 ORDER BY (fl.mal_undetermined AND NOT fl.mal_known) DESC, r.repo_owner, r.repo_name
	 LIMIT $%d`

func packageUndeterminedReposStatement(cohort bool) string {
	if cohort {
		return fmt.Sprintf(packageUndeterminedReposSQL, profileCohortFilter, 4)
	}
	return fmt.Sprintf(packageUndeterminedReposSQL, "", 3)
}

// GetPackageUndeterminedRepos lists the profile's "version not
// determined" repositories, malicious first, with the number there are in
// all. limit follows the profile's other list (0: the default).
func (s *PostgresStore) GetPackageUndeterminedRepos(ctx context.Context, ecosystem, name string, repoIDs []int64, limit int) ([]PackageUndeterminedRepo, int, error) {
	if limit <= 0 {
		limit = packageExposureDefaultLimit
	}
	if limit > packageExposureMaxLimit {
		limit = packageExposureMaxLimit
	}
	args := []any{ecosystem, name}
	if repoIDs != nil {
		args = append(args, repoIDs)
	}
	args = append(args, limit)
	rows, err := s.pool.Query(ctx, packageUndeterminedReposStatement(repoIDs != nil), args...)
	if err != nil {
		return nil, 0, fmt.Errorf("package versionless repositories %s/%s: %w", ecosystem, name, err)
	}
	defer rows.Close()
	var out []PackageUndeterminedRepo
	total := 0
	for rows.Next() {
		var r PackageUndeterminedRepo
		if err := rows.Scan(&r.RepoID, &r.Owner, &r.Name, &r.Malicious, &r.Exploited, &total); err != nil {
			return nil, 0, fmt.Errorf("package versionless repositories %s/%s: scan: %w", ecosystem, name, err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("package versionless repositories %s/%s: %w", ecosystem, name, err)
	}
	return out, total, nil
}

// packageCloseRowsSQL is the findings of a package time to close is
// computed from: only the columns that rule reads, and per row whether it
// was first detected at its repository's first scan (the stored time, or,
// for a repository scanned before that was recorded, its earliest
// detection of anything) and whether that stand-in was used. The
// closed-before-reasons expression is GetRepoVulnerabilities': the
// emptiness of the two decision times, on a closed row only.
//
// Two things keep it bounded (review round 1, C2; the first form returned
// every finding of the package and ran a sub-query for each row):
//
//   - Only findings that are closed, or whose advisory is withdrawn, are
//     returned. The rule skips every other finding (an open one is in no
//     count of the object), so the answer is the same and the rows are the
//     package's history, not its whole present.
//   - The stand-in for a first-scan time is computed ONCE PER REPOSITORY
//     that lacks one, over that repository's findings, not once per row.
//     On a fleet upgraded from before the time was stored that is most
//     repositories.
//
// What is not bounded: a package with a very long closed history at fleet
// scope returns that many rows. Not measured on production.
const packageCloseRowsSQL = `
	WITH r AS (
	    SELECT v.repo_id, COALESCE(a.severity, '') AS severity, v.first_detected_at, v.resolved_at,
	           COALESCE(v.closed_reason, '') AS closed_reason,
	           (v.resolved_at IS NOT NULL AND v.decided_asked_at IS NULL AND v.decided_targets_at IS NULL) AS closed_before_reasons,
	           a.withdrawn_at, COALESCE(v.dependency_kind, '') AS dependency_kind,
	           COALESCE(v.version_resolution, '') AS version_resolution, COALESCE(v.ecosystem, '') AS ecosystem,
	           a.malicious, c.first_scan_at
	      FROM ` + findingsWithAdvisorySQL + `
	      LEFT JOIN aveloxis_data.repo_dependency_coverage c ON c.repo_id = v.repo_id
	     WHERE v.ecosystem = $1 AND v.package_name = $2
	       AND (v.resolved_at IS NOT NULL OR a.withdrawn_at IS NOT NULL)%s
	),
	proxy AS (
	    SELECT e.repo_id, MIN(e.first_detected_at) AS earliest
	      FROM aveloxis_data.repo_deps_vulnerabilities e
	     WHERE e.repo_id IN (SELECT DISTINCT repo_id FROM r WHERE first_scan_at IS NULL)
	     GROUP BY e.repo_id
	)
	SELECT r.severity, r.first_detected_at, r.resolved_at, r.closed_reason, r.closed_before_reasons,
	       r.withdrawn_at, r.dependency_kind, r.version_resolution, r.ecosystem, r.malicious,
	       COALESCE(r.first_detected_at <= COALESCE(r.first_scan_at, p.earliest), FALSE),
	       r.first_scan_at IS NULL
	  FROM r LEFT JOIN proxy p USING (repo_id)`

func packageCloseRowsStatement(cohort bool) string {
	if cohort {
		return fmt.Sprintf(packageCloseRowsSQL, profileCohortFilter)
	}
	return fmt.Sprintf(packageCloseRowsSQL, "")
}

// GetPackageCloseRows returns a package's findings in scope as the rows
// vulnclass.TimeToCloseAcross takes, with, per row, whether it was first
// detected at its repository's first scan, and whether a stand-in for a
// first-scan time was used for any repository.
func (s *PostgresStore) GetPackageCloseRows(ctx context.Context, ecosystem, name string, repoIDs []int64) ([]*model.VulnerabilityRow, []bool, bool, error) {
	args := []any{ecosystem, name}
	if repoIDs != nil {
		args = append(args, repoIDs)
	}
	rows, err := s.pool.Query(ctx, packageCloseRowsStatement(repoIDs != nil), args...)
	if err != nil {
		return nil, nil, false, fmt.Errorf("package findings for time to close %s/%s: %w", ecosystem, name, err)
	}
	defer rows.Close()
	var out []*model.VulnerabilityRow
	var atFirst []bool
	anyProxy := false
	for rows.Next() {
		v := &model.VulnerabilityRow{}
		var first *time.Time
		var at, proxy bool
		if err := rows.Scan(&v.Severity, &first, &v.ResolvedAt, &v.ClosedReason, &v.ClosedBeforeReasons, &v.WithdrawnAt,
			&v.DependencyKind, &v.VersionResolution, &v.Ecosystem, &v.Malicious, &at, &proxy); err != nil {
			return nil, nil, false, fmt.Errorf("package findings for time to close %s/%s: scan: %w", ecosystem, name, err)
		}
		if first != nil {
			v.FirstDetectedAt = *first
		}
		out = append(out, v)
		atFirst = append(atFirst, at)
		anyProxy = anyProxy || proxy
	}
	if err := rows.Err(); err != nil {
		return nil, nil, false, fmt.Errorf("package findings for time to close %s/%s: %w", ecosystem, name, err)
	}
	return out, atFirst, anyProxy, nil
}

// GetRepoLibyearStatuses returns, per package key, the libyear_status that
// every inventory row of that key in the repository carries (0.29.255):
// what the registry lookup of the package found. A key whose declarations
// carry different statuses (the same package declared at two versions, one
// of them unreleased) is left out: there is then no one answer for "the
// package", and none is made up.
//
// A key with a row that has no status is left out too (0.30.4; until then
// such a row was not counted, and the key got the status of its other
// rows). What that declaration's lookup found is not known, so the rows are
// not known to agree. The case is narrow: every analysis since 0.29.162
// writes a status on every row and replaces a repository's rows together,
// and of the rows a failed manifest keeps (ReplaceRepoLibyear carries them
// as they were stored) only one written by 0.29.160 or 0.29.161 can have a
// manifest path and no status. Rows with no key are not counted.
func (s *PostgresStore) GetRepoLibyearStatuses(ctx context.Context, repoID int64) (map[string]string, error) {
	// COUNT(col) and COUNT(DISTINCT col) leave NULLs out, COUNT(*) does not:
	// the second condition is "no row of the key has a NULL status".
	rows, err := s.pool.Query(ctx, `
		SELECT package_key, MIN(libyear_status)
		  FROM aveloxis_data.repo_deps_libyear
		 WHERE repo_id = $1 AND package_key IS NOT NULL AND package_key <> ''
		 GROUP BY package_key
		HAVING COUNT(DISTINCT libyear_status) = 1 AND COUNT(*) = COUNT(libyear_status)`, repoID)
	if err != nil {
		return nil, fmt.Errorf("libyear statuses of repository %d: %w", repoID, err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var key, status string
		if err := rows.Scan(&key, &status); err != nil {
			return nil, fmt.Errorf("libyear statuses of repository %d: scan: %w", repoID, err)
		}
		out[key] = status
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("libyear statuses of repository %d: %w", repoID, err)
	}
	return out, nil
}
