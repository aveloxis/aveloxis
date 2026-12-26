// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/aveloxis/aveloxis/internal/pkgid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Package exposure (v0.29.60) — the software-supply-chain view of the
// vulnerability findings, keyed by PACKAGE rather than by repository:
// for one dependency, how many repositories in a cohort are exposed,
// how much of that exposure is transitive (invisible to a manifest
// reader), how long it has been open, which advisory leads, and how many
// distinct versions are in simultaneous use. The GUI's dependencies page
// draws the "what the non-expert cannot see" panel from it.
//
// One SQL body serves two scopes (SR-17): the FLEET, materialized as
// aveloxis_data.explorer_package_exposure and explorer_package_advisory
// (built from this same text without the repo filter by
// CreateSupplyChainViews in supply_chain_views.go, v0.29.61), and a
// COHORT — a user's scope or one group's repositories — computed live
// with `repo_id = ANY($1)`. Fleet-wide the aggregate walks every finding
// (5.5M rows on the 2026-09-22 production fleet, ~3 s), which is why it
// is materialized; a cohort of hundreds of repositories aggregates in
// milliseconds through idx_repo_deps_vulns_repo_id.
//
// The live path is a per-request aggregate on a listing surface, which
// the web-api rules warn against (the v0.27.4 nginx-timeout class). It is
// kept because the alternative — a per-user materialization — has no
// refresh story, and because the cost is bounded and measured: one pass
// (the total rides on the rows as a window count), a 60 s response cache
// per caller and query in the API, page sizes clamped here, and the
// worst case on the production fleet (a 62,000-repository scope) 3.2 s —
// far inside any proxy timeout.

// PackageExposure is one package's cohort profile.
type PackageExposure struct {
	Ecosystem   string `json:"ecosystem"`
	PackageName string `json:"package_name"`
	// CohortRepos is how many repositories in the cohort have EVER had a
	// finding on this package; ReposUnresolved how many have one now.
	CohortRepos     int `json:"cohort_repos"`
	ReposUnresolved int `json:"repos_unresolved"`
	// Findings counts finding rows (one per repo × advisory × version).
	Findings           int `json:"findings"`
	FindingsUnresolved int `json:"findings_unresolved"`
	// PctUnresolved, PctTransitive, WorstSeverity and MaxCVSS are nil
	// (0.29.252) for a package with no finding in the population: one
	// listed only because it is flagged on dependencies with no determined
	// version. "Not applicable", never 0 and never UNKNOWN. A package with
	// findings keeps the values it always had (a severity of "" and a
	// score of 0 when no advisory carries one).
	PctUnresolved *float64 `json:"pct_unresolved"`
	PctTransitive *float64 `json:"pct_transitive"`
	// MedianDaysOpen is the median age of the CURRENT findings.
	MedianDaysOpen         *float64 `json:"median_days_open"`
	WorstSeverity          *string  `json:"worst_severity"`
	MaxCVSS                *float64 `json:"max_cvss"`
	Advisories             int      `json:"n_advisories"`
	DistinctVersionsInUse  int      `json:"distinct_versions_in_use"`
	ModalVersion           string   `json:"modal_version"`
	ModalVersionSharePct   *float64 `json:"modal_version_share_pct"`
	LeadAdvisory           string   `json:"lead_advisory"`
	LeadCVE                string   `json:"lead_cve"`
	LeadSeverity           string   `json:"lead_severity"`
	LeadFixedVersion       string   `json:"lead_fixed_version"`
	LeadAdvisoryRepos      int      `json:"lead_advisory_repos"`
	ReposWithKnownVersions int      `json:"repos_with_known_versions"`
	// ClosedWithReason (0.29.167) counts the findings on this package that
	// closed for a reason other than a fix (closed_reason: the version was
	// worked out, lost or changed, the purl can no longer be sent, or, from
	// 0.30.4, a repository's scan leaves the dependency out as one of that
	// repository's own packages). They are in no other figure here.
	ClosedWithReason int `json:"closed_with_reason"`
	// The two marks (0.29.249; summary/70, 8.5): repositories with a
	// current finding on this package whose advisory marks a malicious
	// package, or is listed as exploited. They are the only figures of the
	// row that look at dependencies with no declared version, and each is
	// two counts: at a known version, and with no determined version. A
	// repository flagged both ways is counted at a known version only.
	MaliciousRepos             int `json:"malicious_repos"`
	MaliciousReposUndetermined int `json:"malicious_repos_undetermined"`
	ExploitedRepos             int `json:"exploited_repos"`
	ExploitedReposUndetermined int `json:"exploited_repos_undetermined"`
	// TopProbability is the highest exploit-probability score among the
	// CVEs of the package's current advisories at a known version, with
	// its percentile, the date of the score file and the CVE it belongs
	// to. nil: no such CVE has a score ("no score", never 0).
	TopProbability           *float64   `json:"top_probability"`
	TopProbabilityPercentile *float64   `json:"top_probability_percentile"`
	TopProbabilityDate       *time.Time `json:"top_probability_date"`
	TopProbabilityCVE        string     `json:"top_probability_cve"`
	// Repositories exposed now, by evidence grade (0.29.252): a repository
	// is counted under each grade it has a current finding at, so the four
	// are not pinned to sum to ReposUnresolved.
	ExposedInUse         int `json:"exposed_in_use"`
	ExposedLowestAllowed int `json:"exposed_lowest_allowed"`
	ExposedFloatingRef   int `json:"exposed_floating_ref"`
	ExposedNotClassified int `json:"exposed_not_classified"`
	// The second lead: the most urgent current advisory by tier (then the
	// widest), beside the existing lead, which is the widest over all the
	// package's findings. Empty when the package has no current finding.
	UrgentAdvisory      string     `json:"urgent_advisory"`
	UrgentTier          string     `json:"urgent_tier"`
	UrgentCVE           string     `json:"urgent_cve"`
	UrgentSeverity      string     `json:"urgent_severity"`
	UrgentFixedVersion  string     `json:"urgent_fixed_version"`
	UrgentAdvisoryRepos int        `json:"urgent_advisory_repos"`
	UrgentPublishedAt   *time.Time `json:"urgent_published_at"`
	UrgentFirstDetected *time.Time `json:"urgent_first_detected"`
	// Each lead's advisory publication date and the earliest detection of
	// it in scope.
	LeadPublishedAt   *time.Time `json:"lead_published_at"`
	LeadFirstDetected *time.Time `json:"lead_first_detected"`
	// PackageKey is the package's key (pkgid.Key), the join to its
	// declarations; "" for findings that could not be keyed. Not sent.
	PackageKey string `json:"-"`
	// Declaring (0.29.253) is the number of repositories in scope whose
	// inventory declares the package, directly. nil is "not known", never
	// 0: the package keys are not all filled yet, or this package's
	// findings could not be keyed.
	Declaring *int `json:"repos_declaring"`
}

// PackageAdvisory is one advisory's footprint on a package in the cohort.
type PackageAdvisory struct {
	VulnID          string     `json:"vuln_id"`
	CVEID           string     `json:"cve_id"`
	Severity        string     `json:"severity"`
	MaxCVSS         float64    `json:"max_cvss"`
	FixedVersion    string     `json:"fixed_version"`
	Repos           int        `json:"repos"`
	ReposUnresolved int        `json:"repos_unresolved"`
	FirstSeen       *time.Time `json:"first_seen"`
	// PublishedAt (0.29.265) is when the advisory was published; nil when
	// its record carries no date.
	PublishedAt *time.Time `json:"published_at"`
	// 0.29.254 (summary/70, 8.5). Malicious and Exploited are the
	// advisory's stored facts; WithdrawnAt is when its source withdrew it:
	// set when that was after every finding counted on the row had closed
	// (a finding open at the withdrawal is in no row), nil otherwise.
	// ReposUndetermined counts the
	// repositories whose only current flagged finding of this advisory is
	// on a dependency with no determined version. An advisory held only
	// that way is a row with Repos 0 and this count beside it.
	Malicious         bool       `json:"malicious"`
	Exploited         bool       `json:"exploited"`
	WithdrawnAt       *time.Time `json:"withdrawn_at"`
	ReposUndetermined int        `json:"repos_undetermined"`
}

// PackageVersionUse is one scanned version's footprint among CURRENT
// exposures.
type PackageVersionUse struct {
	Version string `json:"version"`
	Repos   int    `json:"repos"`
}

// PackageExposedRepo is one exposed repository, for the drill-down list.
type PackageExposedRepo struct {
	RepoID             int64  `json:"repo_id"`
	Owner              string `json:"repo_owner"`
	Name               string `json:"repo_name"`
	FindingsUnresolved int    `json:"findings_unresolved"`
	Transitive         bool   `json:"transitive"`
	// Versions is the distinct scanned versions in text order (the
	// original field, kept for compatibility).
	Versions []string `json:"versions"`
	// VersionDetail is the same versions with their weight: open findings
	// and lockfile count per version, most findings first, then
	// CompareVersionish order. A versionless finding (a purl with no
	// version) counts in FindingsUnresolved but has no entry here.
	VersionDetail []PackageRepoVersion `json:"version_detail"`
	// Flagged (0.29.254): the repository has a current finding of this
	// package at a known version whose advisory is malicious or exploited.
	// Such repositories lead the list.
	Flagged bool `json:"flagged"`
}

// PackageRepoVersion is one scanned version in one exposed repository.
type PackageRepoVersion struct {
	Version            string `json:"version"`
	FindingsUnresolved int    `json:"findings_unresolved"`
	// Lockfiles is how many distinct lockfiles in the repository's
	// CURRENT lockfile snapshot (repo_lockfile_packages) resolve the
	// package to exactly this version. 0 is a real answer: a direct
	// dependency scanned at its manifest floor, or a lockfile-less
	// ecosystem.
	Lockfiles int `json:"lockfiles"`
}

// PackageExposureQuery scopes and pages the leaderboard.
type PackageExposureQuery struct {
	// RepoIDs restricts the cohort; nil means the whole fleet (served from
	// the materialized view).
	RepoIDs   []int64
	Ecosystem string
	Search    string // substring of package_name, case-insensitive
	Sort      string // one of PackageExposureSorts
	Limit     int
	Offset    int
}

// PackageExposureSorts is the sort-key allowlist (the listing-table
// grammar: names are bound to columns here, never interpolated from the
// request).
//
// Every order ends on the package's name and then its ecosystem (0.29.258):
// two ecosystems can hold a package of one name, and an order that stopped
// at the name left their relative place to the plan, so a row could move
// between two pages of one list.
var PackageExposureSorts = map[string]string{
	"repos": "cohort_repos DESC, package_name, ecosystem",
	// (findings = 0): a package with no finding in the population (0.29.252)
	// sorts last under every measured key; here it would otherwise tie, at
	// 0, with a package whose findings are all closed.
	"unresolved": "repos_unresolved DESC, (findings = 0), package_name, ecosystem",
	"cvss":       "max_cvss DESC NULLS LAST, cohort_repos DESC, package_name, ecosystem",
	"transitive": "pct_transitive DESC NULLS LAST, cohort_repos DESC, package_name, ecosystem",
	// 0.29.249. exploited: the top group first (D15): malicious at a known
	// version, malicious with no determined version, exploited at a known
	// version, exploited with no determined version; a package is in the
	// first group that applies, ordered inside it by that group's
	// repository count; then every other package in the default order.
	"exploited": `CASE WHEN malicious_repos > 0 THEN 1 WHEN malicious_repos_undetermined > 0 THEN 2
	                   WHEN exploited_repos > 0 THEN 3 WHEN exploited_repos_undetermined > 0 THEN 4 ELSE 5 END,
	              CASE WHEN malicious_repos > 0 THEN malicious_repos WHEN malicious_repos_undetermined > 0 THEN malicious_repos_undetermined
	                   WHEN exploited_repos > 0 THEN exploited_repos WHEN exploited_repos_undetermined > 0 THEN exploited_repos_undetermined
	                   ELSE cohort_repos END DESC, package_name, ecosystem`,
	// probability: the highest score; a package with none sorts last.
	"probability": "top_probability DESC NULLS LAST, cohort_repos DESC, package_name, ecosystem",
	// declaring (0.29.253): repositories declaring the package. While the
	// count is not known for any row it is the default order.
	"declaring": "repos_declaring DESC NULLS LAST, cohort_repos DESC, package_name, ecosystem",
	"versions":  "distinct_versions_in_use DESC, cohort_repos DESC, package_name, ecosystem",
	"days":      "median_days_open DESC NULLS LAST, cohort_repos DESC, package_name, ecosystem",
	"name":      "package_name, ecosystem",
}

const packageExposureDefaultLimit = 50
const packageExposureMaxLimit = 500

// notSelfFindingSQL restricts every supply-chain read in this file to
// dependency exposure — exposurePredicateSQL, the one definition the counts,
// the repo stats and the digest share (SR-17): no "self" rows (a
// repository's OWN published package — PR #212 review: one made a package
// read CRITICAL and its publisher an exposed repository), and no unpinned
// dependency's unknown-version advisories (v0.29.70).
const notSelfFindingSQL = exposurePredicateSQLv

// packageFindingsSQL is the per-finding base every package-level
// aggregate reads: one row per finding with its scanned version
// (scannedVersionSQL: the stored scanned_version column since 0.29.256,
// the purl's version for a row the fill has not reached) and the "current"
// flag. %s is the repo filter — "" for the fleet, or
// " AND v.repo_id = ANY($1)" for a cohort.
//
// v0.29.167: a closure with a reason is not a resolution (the finding was
// re-keyed, not fixed), so this base leaves those rows out and every
// aggregate built on it does too: the shares, the severity, the advisory
// count, the lead advisory, the versions, the advisory view. They are counted
// once, apart, by packageReasonedClosuresSQL.
const packageFindingsSQL = packageFindingsAllSQL + ` AND v.closed_reason IS NULL%s`

// packageFindingsAllSQL is the base before that filter. No %s: both users
// append their own tail.
const packageFindingsAllSQL = `
	SELECT v.ecosystem, v.package_name, v.repo_id, v.vuln_id, a.cve_id,
	       a.severity, a.cvss_score, v.fixed_version, v.dependency_kind,
	       v.first_detected_at, v.resolved_at, a.published_at, COALESCE(v.package_key, '') AS package_key,
	       ` + vulnEvidenceSQL + ` AS evidence, ` + vulnTierSQL + ` AS tier,
	       ` + liveFindingSQL + ` AS current,
	       ` + scannedVersionSQL + ` AS scanned_version
	  FROM ` + findingsWithAdvisorySQL + `
	 WHERE v.ecosystem <> '' AND v.package_name <> '' AND NOT ` + withdrawnSQL + notSelfFindingSQL

// packageFlaggedReposSQL is, per package and repository, whether a current
// finding of it is flagged, and how: malicious or exploited, at a known
// version or with no determined version. It is the WIDE base of the two
// marks: it carries the versionless findings that every other aggregate
// leaves out (packageFindingsSQL), and nothing else reads it, so no
// existing figure moves for them. The class is vulnclass's (vulnClassSQL):
// own-package and withdrawn findings are in neither. %s is the repo filter.
const packageFlaggedReposSQL = `
	SELECT v.ecosystem, v.package_name, v.repo_id,
	       bool_or(a.malicious AND ` + vulnClassSQL + ` = 'exposure')               AS mal_known,
	       bool_or(a.malicious AND ` + vulnClassSQL + ` = 'version_not_determined') AS mal_undetermined,
	       bool_or(a.exploited AND ` + vulnClassSQL + ` = 'exposure')               AS ex_known,
	       bool_or(a.exploited AND ` + vulnClassSQL + ` = 'version_not_determined') AS ex_undetermined,
	       MAX(COALESCE(v.package_key, '')) AS package_key
	  FROM ` + findingsWithAdvisorySQL + `
	 WHERE v.ecosystem <> '' AND v.package_name <> '' AND ` + liveFindingSQL + `
	   AND (a.malicious OR a.exploited)
	   AND ` + vulnClassSQL + ` IN ('exposure', 'version_not_determined')%s
	 GROUP BY v.ecosystem, v.package_name, v.repo_id`

// packageReasonedClosuresSQL counts, per package, the findings that closed
// with a reason. %s is the repo filter.
const packageReasonedClosuresSQL = `
	SELECT ecosystem, package_name, COUNT(*) AS closed_with_reason
	  FROM (` + packageFindingsAllSQL + ` AND v.closed_reason IS NOT NULL%s) r
	 GROUP BY ecosystem, package_name`

// purlVersionSQL reads the scanned version out of v.package_purl: the text
// after the LAST '@' when it contains no '/' (review round 1 on v0.29.60).
// A canonical purl escapes a scope's '@' as %40, but the scan preserves a
// legacy raw scoped purl (pkg:npm/@scope/name@1.0.0) minted before
// v0.27.29, whose FIRST '@' is the scope marker; a versionless one
// (pkg:npm/@scope/name) yields NULL, never "scope/name". One expression
// for every reader (SR-17).
const purlVersionSQL = `NULLIF(substring(v.package_purl FROM '@([^@/]+)$'), '')`

// scannedVersionSQL is a finding's scanned version, over v, for every
// reader here (0.29.256; summary/70, 5.7): the stored column where it is
// filled (the empty string there is "no version", which is NULL here), and
// the purl expression above for a row the fill has not reached. The two
// are one definition for good: a running serve cannot change a view's
// definition when the fill completes.
const scannedVersionSQL = `(CASE WHEN v.scanned_version IS NOT NULL THEN NULLIF(v.scanned_version, '') ELSE ` + purlVersionSQL + ` END)`

// severityRankSQL ranks a severity label so "worst" is CRITICAL > HIGH >
// MEDIUM > LOW, not alphabetical; %s is the column.
const severityRankSQL = `CASE upper(%s) WHEN 'CRITICAL' THEN 4 WHEN 'HIGH' THEN 3 WHEN 'MEDIUM' THEN 2 WHEN 'MODERATE' THEN 2 WHEN 'LOW' THEN 1 ELSE 0 END`

// advisoryFixedVersionSQL picks one advisory's fixed version across its
// findings: the most common NON-EMPTY one (review round 1 on v0.29.60: a
// stub row has none, and frequency voting let the empty value win a tie).
// The severity and the CVE were voted on the same way until 0.29.249; they
// are the advisory's own values now, read from the store, and are grouped
// by.
const advisoryFixedVersionSQL = `COALESCE(mode() WITHIN GROUP (ORDER BY fixed_version) FILTER (WHERE fixed_version <> ''), '')`

// packageExposureSQL is the cohort profile per (ecosystem, package): the
// body of explorer_package_exposure. The modal version share is over
// repositories whose current exposure carries a known version.
func packageExposureSQL(repoFilter string) string {
	return `
	WITH f AS (` + fmt.Sprintf(packageFindingsSQL, repoFilter) + `),
	per_pkg AS (
	    SELECT ecosystem, package_name,
	           COUNT(DISTINCT repo_id)                                   AS cohort_repos,
	           COUNT(DISTINCT repo_id) FILTER (WHERE current)            AS repos_unresolved,
	           COUNT(*)                                                  AS findings,
	           COUNT(*) FILTER (WHERE current)                           AS findings_unresolved,
	           ROUND(100.0 * COUNT(*) FILTER (WHERE current) / COUNT(*), 1)                          AS pct_unresolved,
	           ROUND(100.0 * COUNT(*) FILTER (WHERE dependency_kind = 'transitive') / COUNT(*), 1)  AS pct_transitive,
	           percentile_cont(0.5) WITHIN GROUP (ORDER BY EXTRACT(EPOCH FROM (NOW() - first_detected_at)) / 86400.0)
	               FILTER (WHERE current)                                AS median_days_open,
	           MAX(cvss_score)                                           AS max_cvss,
	           MAX(` + fmt.Sprintf(severityRankSQL, "severity") + `)     AS worst_rank,
	           COUNT(DISTINCT vuln_id)                                   AS n_advisories,
	           COUNT(DISTINCT scanned_version) FILTER (WHERE current)    AS distinct_versions_in_use,
	           COUNT(DISTINCT repo_id) FILTER (WHERE current AND scanned_version IS NOT NULL) AS repos_with_known_versions,
	           COUNT(DISTINCT repo_id) FILTER (WHERE current AND evidence = 'in_use')         AS exposed_in_use,
	           COUNT(DISTINCT repo_id) FILTER (WHERE current AND evidence = 'lowest_allowed') AS exposed_lowest_allowed,
	           COUNT(DISTINCT repo_id) FILTER (WHERE current AND evidence = 'floating_ref')   AS exposed_floating_ref,
	           COUNT(DISTINCT repo_id) FILTER (WHERE current AND evidence = 'not_classified') AS exposed_not_classified,
	           -- Names that fold to one key share it; a row with no key
	           -- contributes ''.
	           MAX(package_key) AS package_key
	      FROM f
	     GROUP BY ecosystem, package_name
	),
	versions AS (
	    SELECT ecosystem, package_name, scanned_version, COUNT(DISTINCT repo_id) AS repos
	      FROM f WHERE current AND scanned_version IS NOT NULL
	     GROUP BY ecosystem, package_name, scanned_version
	),
	modal AS (
	    SELECT DISTINCT ON (ecosystem, package_name)
	           ecosystem, package_name, scanned_version AS modal_version, repos AS modal_repos
	      FROM versions
	     ORDER BY ecosystem, package_name, repos DESC, scanned_version
	),
	advisories AS (
	    -- 0.29.249: the CVE and the severity are the advisory's own (every
	    -- finding of an advisory reads them from the store since
	    -- 0.29.239), so they are grouped by, not voted on. The fixed
	    -- version stays a pick: it is the finding's.
	    SELECT ecosystem, package_name, vuln_id, cve_id, severity, published_at,
	           ` + advisoryFixedVersionSQL + ` AS fixed_version,
	           COUNT(DISTINCT repo_id) AS repos,
	           MIN(first_detected_at) AS first_detected
	      FROM f
	     GROUP BY ecosystem, package_name, vuln_id, cve_id, severity, published_at
	),
	lead AS (
	    SELECT DISTINCT ON (ecosystem, package_name)
	           ecosystem, package_name, vuln_id, cve_id, severity, fixed_version, repos, published_at, first_detected
	      FROM advisories
	     ORDER BY ecosystem, package_name, repos DESC, vuln_id
	),
	-- 0.29.252, the second lead: over CURRENT findings only (f holds
	-- exposure alone), the advisory of the most urgent tier, an advisory's
	-- tier being the most urgent among its findings (the fix a finding
	-- carries can differ by repository); then the widest; then by name.
	urgent_adv AS (
	    SELECT ecosystem, package_name, vuln_id, cve_id, severity, published_at,
	           MIN(` + fmt.Sprintf(vulnTierRankSQL, "tier") + `) AS tier_rank,
	           ` + advisoryFixedVersionSQL + ` AS fixed_version,
	           COUNT(DISTINCT repo_id) AS repos,
	           MIN(first_detected_at) AS first_detected
	      FROM f WHERE current
	     GROUP BY ecosystem, package_name, vuln_id, cve_id, severity, published_at
	),
	urgent AS (
	    SELECT DISTINCT ON (ecosystem, package_name) *
	      FROM urgent_adv
	     ORDER BY ecosystem, package_name, tier_rank, repos DESC, vuln_id
	),
	reasoned AS (` + fmt.Sprintf(packageReasonedClosuresSQL, repoFilter) + `),
	flagged AS (` + fmt.Sprintf(packageFlaggedReposSQL, repoFilter) + `),
	marks AS (
	    SELECT ecosystem, package_name,
	           COUNT(*) FILTER (WHERE mal_known)                          AS malicious_repos,
	           COUNT(*) FILTER (WHERE mal_undetermined AND NOT mal_known) AS malicious_repos_undetermined,
	           COUNT(*) FILTER (WHERE ex_known)                           AS exploited_repos,
	           COUNT(*) FILTER (WHERE ex_undetermined AND NOT ex_known)   AS exploited_repos_undetermined,
	           MAX(package_key) AS package_key
	      FROM flagged
	     GROUP BY ecosystem, package_name
	),
	-- The highest exploit probability among the CVEs of the package's
	-- current advisories at a known version (f holds no other finding).
	prob AS (
	    SELECT DISTINCT ON (c.ecosystem, c.package_name)
	           c.ecosystem, c.package_name, sc.score, sc.percentile, sc.score_date, sc.source_id
	      FROM (SELECT DISTINCT ecosystem, package_name, vuln_id FROM f WHERE current) c
	      -- The identifiers of each advisory of the SCOPE: its own, and its
	      -- aliases by their index on the advisory. (Review round 1, C3:
	      -- this was a UNION over the whole of both tables, read on every
	      -- request whatever the scope.)
	      JOIN LATERAL (SELECT c.vuln_id AS sid
	                    UNION
	                    SELECT al.alias FROM aveloxis_data.advisory_aliases al WHERE al.vuln_id = c.vuln_id) ids ON TRUE
	      JOIN aveloxis_data.advisory_scores sc ON sc.source_id = ids.sid
	     ORDER BY c.ecosystem, c.package_name, sc.score DESC, sc.source_id
	)
	SELECT k.ecosystem, k.package_name, COALESCE(p.cohort_repos, 0) AS cohort_repos, COALESCE(p.repos_unresolved, 0) AS repos_unresolved,
	       COALESCE(p.findings, 0) AS findings, COALESCE(p.findings_unresolved, 0) AS findings_unresolved, p.pct_unresolved, p.pct_transitive,
	       p.median_days_open, p.max_cvss,
	       -- NULL for a package with no finding in the population; '' for
	       -- one whose advisories carry no severity, as it always was.
	       CASE WHEN p.package_name IS NULL THEN NULL
	            ELSE CASE p.worst_rank WHEN 4 THEN 'CRITICAL' WHEN 3 THEN 'HIGH' WHEN 2 THEN 'MEDIUM' WHEN 1 THEN 'LOW' ELSE '' END END AS worst_severity,
	       COALESCE(p.n_advisories, 0) AS n_advisories, COALESCE(p.distinct_versions_in_use, 0) AS distinct_versions_in_use,
	       COALESCE(p.repos_with_known_versions, 0) AS repos_with_known_versions,
	       COALESCE(m.modal_version, '') AS modal_version,
	       CASE WHEN p.repos_with_known_versions > 0 THEN ROUND(100.0 * m.modal_repos / p.repos_with_known_versions, 1) END AS modal_version_share_pct,
	       COALESCE(l.vuln_id, '') AS lead_advisory, COALESCE(l.cve_id, '') AS lead_cve,
	       COALESCE(l.severity, '') AS lead_severity, COALESCE(l.fixed_version, '') AS lead_fixed_version,
	       COALESCE(l.repos, 0) AS lead_advisory_repos,
	       -- v0.29.167, the LAST column: closures that are not fixes. A
	       -- package with only such closures has no per_pkg row, so no row.
	       COALESCE(rc.closed_with_reason, 0) AS closed_with_reason,
	       -- 0.29.249, appended: the marks and the highest probability.
	       COALESCE(mk.malicious_repos, 0) AS malicious_repos,
	       COALESCE(mk.malicious_repos_undetermined, 0) AS malicious_repos_undetermined,
	       COALESCE(mk.exploited_repos, 0) AS exploited_repos,
	       COALESCE(mk.exploited_repos_undetermined, 0) AS exploited_repos_undetermined,
	       pr.score AS top_probability, pr.percentile AS top_probability_percentile,
	       (pr.score_date::timestamp AT TIME ZONE 'UTC') AS top_probability_date, COALESCE(pr.source_id, '') AS top_probability_cve,
	       -- 0.29.252, appended: the grades, the second lead, the leads' dates.
	       COALESCE(p.exposed_in_use, 0) AS exposed_in_use, COALESCE(p.exposed_lowest_allowed, 0) AS exposed_lowest_allowed,
	       COALESCE(p.exposed_floating_ref, 0) AS exposed_floating_ref, COALESCE(p.exposed_not_classified, 0) AS exposed_not_classified,
	       COALESCE(u.vuln_id, '') AS urgent_advisory,
	       COALESCE(CASE u.tier_rank WHEN 1 THEN 'malware' WHEN 2 THEN 'exploited' WHEN 3 THEN 'likely'
	                                 WHEN 4 THEN 'fix_published' WHEN 5 THEN 'no_fix_published' END, '') AS urgent_tier,
	       COALESCE(u.cve_id, '') AS urgent_cve, COALESCE(u.severity, '') AS urgent_severity,
	       COALESCE(u.fixed_version, '') AS urgent_fixed_version, COALESCE(u.repos, 0) AS urgent_advisory_repos,
	       u.published_at AS urgent_published_at, u.first_detected AS urgent_first_detected,
	       l.published_at AS lead_published_at, l.first_detected AS lead_first_detected,
	       -- 0.29.253, appended: the join to the package's declarations.
	       COALESCE(NULLIF(p.package_key, ''), mk.package_key, '') AS package_key
	  -- 0.29.252: a package flagged only on dependencies with no determined
	  -- version has a marks row and no per_pkg row; it is listed, with its
	  -- counts at 0 and its shares, median, severity and score NULL.
	  FROM (SELECT ecosystem, package_name FROM per_pkg UNION SELECT ecosystem, package_name FROM marks) k
	  LEFT JOIN per_pkg p USING (ecosystem, package_name)
	  LEFT JOIN urgent u USING (ecosystem, package_name)
	  LEFT JOIN modal m USING (ecosystem, package_name)
	  LEFT JOIN lead  l USING (ecosystem, package_name)
	  LEFT JOIN reasoned rc USING (ecosystem, package_name)
	  LEFT JOIN marks mk USING (ecosystem, package_name)
	  LEFT JOIN prob pr USING (ecosystem, package_name)`
}

// packageAdvisorySQL is one row per (ecosystem, package, advisory): the
// body of explorer_package_advisory.
func packageAdvisorySQL(repoFilter string) string {
	return `
	WITH f AS (` + fmt.Sprintf(packageFindingsSQL, repoFilter) + `)
	SELECT ecosystem, package_name, vuln_id, cve_id, severity,
	       MAX(cvss_score) AS max_cvss,
	       ` + advisoryFixedVersionSQL + ` AS fixed_version,
	       COUNT(DISTINCT repo_id) AS repos,
	       COUNT(DISTINCT repo_id) FILTER (WHERE current) AS repos_unresolved,
	       MIN(first_detected_at) AS first_seen,
	       -- 0.29.265, the LAST column (review round 1, C4): the advisory's
	       -- publication date. It is also what tells this definition from
	       -- an older one. The view's columns had not changed since chunk
	       -- 1, so a view kept from then raised no undefined-column error
	       -- and went on answering from its old content (withdrawn
	       -- advisories included) beside a package row computed live.
	       published_at
	  FROM f
	 GROUP BY ecosystem, package_name, vuln_id, cve_id, severity, published_at`
}

// PackageExposureMatviewSQL and PackageAdvisoryMatviewSQL are the
// fleet-wide bodies as matviews.sql must carry them (no repo filter).
func PackageExposureMatviewSQL() string { return packageExposureSQL("") }
func PackageAdvisoryMatviewSQL() string { return packageAdvisorySQL("") }

const cohortFilter = " AND v.repo_id = ANY($1)"

// isUndefinedTable reports PostgreSQL's 42P01 (undefined_table): the ONE
// error that means a relation does not exist yet — here, a supply-chain
// view on a fleet whose migrate has not run, or whose view build failed
// (since v0.29.61 the pair is built whatever collection.materialized_views
// says). The fleet readers then
// aggregate live over the whole table (the same SQL, no filter) instead of
// failing; any other error is returned (SR-5).
func isUndefinedTable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "42P01"
}

// fleetViewCannotAnswer reports that a supply-chain view cannot answer a
// fleet reader: it is not built (42P01), or it is built from an EARLIER
// definition and lacks a column the reader selects (42703). Both happen on
// the supported paths: serve builds the pair only when a member is
// missing, so a view from the previous release stays until a migrate
// re-creates it, and a failed re-create keeps the previous view. The
// reader then aggregates live over the whole table, the same SQL the view
// is built from. If the reader's own SQL names a wrong column, the live
// query fails the same way and that error is returned. Any other error is
// returned as it is (SR-5).
func fleetViewCannotAnswer(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (pgErr.Code == "42P01" || pgErr.Code == "42703")
}

// The two fleet views, as the line below names them.
const (
	fleetExposureView = "explorer_package_exposure"
	fleetAdvisoryView = "explorer_package_advisory"
)

// olderFleetViewLogged makes the line below a once-per-process-and-view
// one: the condition holds for every fleet read until a migrate, and the
// answer itself says it was aggregated live. Per view, because the two are
// re-created separately and either can be the older one: with one switch
// for both, the second view's line was never written.
var olderFleetViewLogged sync.Map

// noteFleetViewFallback logs, once per view, that a fleet view exists and
// could not answer: an operator can do something about that one (run the
// migrate). A view that is simply not built is a configuration, and is not
// logged.
func (s *PostgresStore) noteFleetViewFallback(view string, err error) {
	var pgErr *pgconn.PgError
	if s.logger == nil || !errors.As(err, &pgErr) || pgErr.Code != "42703" {
		return
	}
	if _, logged := olderFleetViewLogged.LoadOrStore(view, true); logged {
		return
	}
	s.logger.Warn("a supply-chain view was built by an earlier release and lacks a column this build reads; its fleet package reads aggregate live (slower) until `aveloxis migrate` re-creates the view",
		"view", view, "error", pgErr.Message)
}

// exposureSelectColumns are a package row's columns as a reader selects
// them: the exposure columns (exposureColumns, one list for the view, the
// live body and the declared-only rows) and the declaring count the row
// builder adds.
func exposureSelectColumns() string {
	return exposureColumnList("", false) + ", repos_declaring"
}

func exposureScanTargets(e *PackageExposure) []any {
	return []any{&e.Ecosystem, &e.PackageName, &e.CohortRepos, &e.ReposUnresolved, &e.Findings, &e.FindingsUnresolved,
		&e.PctUnresolved, &e.PctTransitive, &e.MedianDaysOpen, &e.MaxCVSS, &e.WorstSeverity, &e.Advisories,
		&e.DistinctVersionsInUse, &e.ReposWithKnownVersions, &e.ModalVersion, &e.ModalVersionSharePct,
		&e.LeadAdvisory, &e.LeadCVE, &e.LeadSeverity, &e.LeadFixedVersion, &e.LeadAdvisoryRepos,
		&e.ClosedWithReason,
		&e.MaliciousRepos, &e.MaliciousReposUndetermined, &e.ExploitedRepos, &e.ExploitedReposUndetermined,
		&e.TopProbability, &e.TopProbabilityPercentile, &e.TopProbabilityDate, &e.TopProbabilityCVE,
		&e.ExposedInUse, &e.ExposedLowestAllowed, &e.ExposedFloatingRef, &e.ExposedNotClassified,
		&e.UrgentAdvisory, &e.UrgentTier, &e.UrgentCVE, &e.UrgentSeverity, &e.UrgentFixedVersion, &e.UrgentAdvisoryRepos,
		&e.UrgentPublishedAt, &e.UrgentFirstDetected, &e.LeadPublishedAt, &e.LeadFirstDetected,
		&e.PackageKey, &e.Declaring}
}

// settleExposure gives a scanned row the values its figures always had: a
// package with findings and no scored advisory has a score of 0, as before
// 0.29.252; nil is kept for a package with no finding in the population.
func settleExposure(e *PackageExposure) {
	if e.MaxCVSS == nil && e.Findings > 0 {
		zero := 0.0
		e.MaxCVSS = &zero
	}
}

func scanExposure(row pgx.Row) (*PackageExposure, error) {
	var e PackageExposure
	if err := row.Scan(exposureScanTargets(&e)...); err != nil {
		return nil, err
	}
	settleExposure(&e)
	return &e, nil
}

func scanExposureWithTotal(row pgx.Row) (*PackageExposure, int, error) {
	var e PackageExposure
	var total int
	if err := row.Scan(append(exposureScanTargets(&e), &total)...); err != nil {
		return nil, 0, err
	}
	settleExposure(&e)
	return &e, total, nil
}

// PackageExposurePage is one leaderboard page: the rows, the total number
// of packages in the cohort, and whether the answer was computed live (a
// cohort, or the fleet without its views) or read from the view.
type PackageExposurePage struct {
	Rows  []*PackageExposure
	Total int
	Live  bool
}

// Where ListPackageExposure reads from: the fleet's materialized view, the
// live computation over a cohort ($1 = its repositories), or the live
// computation over the fleet (when the view cannot answer).
const (
	exposureFromView = iota
	exposureFromCohort
	exposureFromLiveFleet
)

// packageExposureListSQL is ListPackageExposure's two statements, the page
// and the count: for a source, with or without the ecosystem and the name
// filters (whose arguments follow the cohort's, in that order), sorted by
// a key of PackageExposureSorts. Any other source or key is refused here,
// before a statement exists. The page's LIMIT and OFFSET are its last two
// arguments.
func packageExposureListSQL(source int, keyed, ecosystem, search bool, sortKey string) (page, count string, err error) {
	orderBy, ok := PackageExposureSorts[sortKey]
	if !ok {
		return "", "", fmt.Errorf("package exposure list: unknown sort %q", sortKey)
	}
	rows, err := packageRowsSQL(source, keyed)
	if err != nil {
		return "", "", err
	}
	src := rows + " x"
	n := 0
	if source == exposureFromCohort {
		n++
	}
	where := ""
	if ecosystem {
		n++
		where += fmt.Sprintf(" AND x.ecosystem = $%d", n)
	}
	if search {
		n++
		where += fmt.Sprintf(` AND lower(x.package_name) LIKE $%d ESCAPE '\'`, n)
	}
	page = "SELECT " + exposureSelectColumns() + ", COUNT(*) OVER () AS total FROM " + src + " WHERE TRUE" + where +
		" ORDER BY " + orderBy + fmt.Sprintf(" LIMIT $%d OFFSET $%d", n+1, n+2)
	return page, "SELECT COUNT(*) FROM " + src + " WHERE TRUE" + where, nil
}

// usageKeyed says whether a read may join the declarations: for a cohort
// or the live fleet, when the findings' and the inventory's key fills are
// both complete; for the fleet's views, at the mark their last build or
// refresh wrote.
func (s *PostgresStore) usageKeyed(ctx context.Context, source int) (bool, error) {
	if source == exposureFromView {
		return s.fleetUsageKeyed(ctx)
	}
	return s.packageKeysFilledForUsage(ctx)
}

// ListPackageExposure returns the leaderboard page. A nil RepoIDs reads the
// materialized view; a cohort aggregates live. One pass: the total rides
// on every row as COUNT(*) OVER () (the aggregated set is one row per
// package, so the window count is free — review round 1: the live path ran
// the whole aggregate twice per request); a page past the end counts the
// set once more.
func (s *PostgresStore) ListPackageExposure(ctx context.Context, q PackageExposureQuery) (*PackageExposurePage, error) {
	sortKey := q.Sort
	if _, ok := PackageExposureSorts[sortKey]; !ok {
		sortKey = "repos"
	}
	limit := q.Limit
	if limit <= 0 {
		limit = packageExposureDefaultLimit
	}
	if limit > packageExposureMaxLimit {
		limit = packageExposureMaxLimit
	}
	offset := max(q.Offset, 0)

	page := &PackageExposurePage{Live: q.RepoIDs != nil}
	source := exposureFromView
	args := []any{}
	if q.RepoIDs != nil {
		source = exposureFromCohort
		args = append(args, q.RepoIDs)
	}
	if q.Ecosystem != "" {
		args = append(args, q.Ecosystem)
	}
	if q.Search != "" {
		// A literal substring (PR #212 review): LIKE's wildcards in the
		// search text are escaped, so "_" (common in package names) and "%"
		// match only themselves.
		args = append(args, "%"+likeLiteral(strings.ToLower(q.Search))+"%")
	}
	pageArgs := append(append([]any{}, args...), limit, offset)
	keyed, err := s.usageKeyed(ctx, source)
	if err != nil {
		return nil, fmt.Errorf("package exposure list: whether the package keys are filled: %w", err)
	}
	pageSQL, countSQL, err := packageExposureListSQL(source, keyed, q.Ecosystem != "", q.Search != "", sortKey)
	if err != nil {
		return nil, err
	}
	// The same two statements over the live fleet, for when a fleet view
	// is not built, or is an earlier definition. A live answer goes by the
	// fills, not by the views' mark.
	liveKeyed := keyed
	if source == exposureFromView {
		if liveKeyed, err = s.usageKeyed(ctx, exposureFromLiveFleet); err != nil {
			return nil, fmt.Errorf("package exposure list: whether the package keys are filled: %w", err)
		}
	}
	livePageSQL, liveCountSQL, err := packageExposureListSQL(exposureFromLiveFleet, liveKeyed, q.Ecosystem != "", q.Search != "", sortKey)
	if err != nil {
		return nil, err
	}
	fellBack := false
	rows, err := s.pool.Query(ctx, pageSQL, pageArgs...)
	if err != nil && q.RepoIDs == nil && fleetViewCannotAnswer(err) {
		s.noteFleetViewFallback(fleetExposureView, err)
		fellBack = true
		page.Live = true
		rows, err = s.pool.Query(ctx, livePageSQL, pageArgs...)
	}
	if err != nil {
		return nil, fmt.Errorf("package exposure list: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		e, total, err := scanExposureWithTotal(rows)
		if err != nil {
			return nil, err
		}
		page.Total = total
		page.Rows = append(page.Rows, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(page.Rows) == 0 && offset > 0 {
		// A page past the end carries no window count; count the set once.
		var err error
		if fellBack {
			err = s.pool.QueryRow(ctx, liveCountSQL, args...).Scan(&page.Total)
		} else {
			err = s.pool.QueryRow(ctx, countSQL, args...).Scan(&page.Total)
		}
		if err != nil {
			return nil, fmt.Errorf("package exposure count: %w", err)
		}
	}
	return page, nil
}

// ErrPackageNotFound is the typed not-found for a package with no
// finding in the cohort (SR-5: only this means "absent").
var ErrPackageNotFound = errors.New("package has no findings in this cohort")

// packageExposureOneSQL is GetPackageExposure's statement: one package's
// row of a source, by its ecosystem and name exactly as stored (the two
// arguments after a cohort's repositories, and the package key after
// them when the source is keyed).
func packageExposureOneSQL(source int, keyed bool) (string, error) {
	return packageOneRowSQL(source, keyed)
}

// GetPackageExposure returns one package's cohort profile and whether it
// was computed live (a cohort, or the fleet without its view) rather than
// read from the view.
func (s *PostgresStore) GetPackageExposure(ctx context.Context, ecosystem, name string, repoIDs []int64) (*PackageExposure, bool, error) {
	live := repoIDs != nil
	source, args := exposureFromView, []any{ecosystem, name}
	if repoIDs != nil {
		source, args = exposureFromCohort, []any{repoIDs, ecosystem, name}
	}
	one := func(source int) (*PackageExposure, error) {
		keyed, err := s.usageKeyed(ctx, source)
		if err != nil {
			return nil, fmt.Errorf("whether the package keys are filled: %w", err)
		}
		oneSQL, err := packageExposureOneSQL(source, keyed)
		if err != nil {
			return nil, err
		}
		oneArgs := args
		if keyed {
			// The key the request's ecosystem and name fold to: what a
			// declared-only package is found by.
			oneArgs = append(append([]any{}, args...), pkgid.Key(ecosystem, name))
		}
		return scanExposure(s.pool.QueryRow(ctx, oneSQL, oneArgs...))
	}
	e, err := one(source)
	if err != nil && repoIDs == nil && fleetViewCannotAnswer(err) {
		s.noteFleetViewFallback(fleetExposureView, err)
		// A fleet view is not built, or is an earlier definition:
		// aggregate live over the whole table.
		live = true
		e, err = one(exposureFromLiveFleet)
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, live, ErrPackageNotFound
	}
	if err != nil {
		return nil, live, fmt.Errorf("package exposure %s/%s: %w", ecosystem, name, err)
	}
	return e, live, nil
}

// GetPackageAdvisories lists the advisories on one package, most
// widespread first.
func (s *PostgresStore) GetPackageAdvisories(ctx context.Context, ecosystem, name string, repoIDs []int64) ([]PackageAdvisory, error) {
	var rows pgx.Rows
	var err error
	if repoIDs != nil {
		rows, err = s.pool.Query(ctx, "SELECT vuln_id, cve_id, severity, max_cvss, fixed_version, repos, repos_unresolved, first_seen, published_at FROM ("+
			packageAdvisorySQL(cohortFilter)+") x WHERE x.ecosystem = $2 AND x.package_name = $3 ORDER BY repos DESC, vuln_id",
			repoIDs, ecosystem, name)
	} else {
		rows, err = s.pool.Query(ctx, `SELECT vuln_id, cve_id, severity, max_cvss, fixed_version, repos, repos_unresolved, first_seen, published_at
			FROM aveloxis_data.explorer_package_advisory WHERE ecosystem = $1 AND package_name = $2 ORDER BY repos DESC, vuln_id`,
			ecosystem, name)
		if err != nil && fleetViewCannotAnswer(err) {
			s.noteFleetViewFallback(fleetAdvisoryView, err)
			// The fleet view is not built, or is an earlier definition:
			// aggregate live over the whole table.
			rows, err = s.pool.Query(ctx, "SELECT vuln_id, cve_id, severity, max_cvss, fixed_version, repos, repos_unresolved, first_seen, published_at FROM ("+
				packageAdvisorySQL("")+") x WHERE x.ecosystem = $1 AND x.package_name = $2 ORDER BY repos DESC, vuln_id",
				ecosystem, name)
		}
	}
	if err != nil {
		return nil, fmt.Errorf("package advisories %s/%s: %w", ecosystem, name, err)
	}
	defer rows.Close()
	var out []PackageAdvisory
	for rows.Next() {
		var a PackageAdvisory
		var cvss *float64
		if err := rows.Scan(&a.VulnID, &a.CVEID, &a.Severity, &cvss, &a.FixedVersion, &a.Repos, &a.ReposUnresolved, &a.FirstSeen, &a.PublishedAt); err != nil {
			return nil, err
		}
		if cvss != nil {
			a.MaxCVSS = *cvss
		}
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	return s.attachAdvisoryMarks(ctx, ecosystem, name, repoIDs, out)
}

// packageVersionsInUseSQL is GetPackageVersionsInUse's statement, for the fleet or (cohort) for the
// repositories its last argument lists.
func packageVersionsInUseSQL(cohort bool) string {
	filter := ""
	if cohort {
		filter = " AND v.repo_id = ANY($3)"
	}
	return `
		SELECT ` + scannedVersionSQL + ` AS ver, COUNT(DISTINCT v.repo_id)
		  FROM ` + findingsWithAdvisorySQL + `
		 WHERE v.ecosystem = $1 AND v.package_name = $2 AND ` + liveFindingSQL + notSelfFindingSQL + filter + `
		 GROUP BY 1 HAVING ` + scannedVersionSQL + ` IS NOT NULL
		 ORDER BY 2 DESC, 1`
}

// GetPackageVersionsInUse is the version-agreement panel: each scanned
// version among CURRENT exposures and how many repositories run it. Live
// in both scopes (indexed by (ecosystem, package_name)).
func (s *PostgresStore) GetPackageVersionsInUse(ctx context.Context, ecosystem, name string, repoIDs []int64) ([]PackageVersionUse, error) {
	args := []any{ecosystem, name}
	if repoIDs != nil {
		args = append(args, repoIDs)
	}
	rows, err := s.pool.Query(ctx, packageVersionsInUseSQL(repoIDs != nil), args...)
	if err != nil {
		return nil, fmt.Errorf("package versions %s/%s: %w", ecosystem, name, err)
	}
	defer rows.Close()
	var out []PackageVersionUse
	for rows.Next() {
		var u PackageVersionUse
		if err := rows.Scan(&u.Version, &u.Repos); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	return out, rows.Err()
}

// packageExposedReposSQL is GetPackageExposedRepos' statement, for the fleet or (cohort) for the
// repositories its last argument lists.
func packageExposedReposSQL(cohort bool) string {
	filter := ""
	if cohort {
		filter = " AND v.repo_id = ANY($4)"
	}
	return `
		WITH f AS (
		    SELECT v.repo_id, v.dependency_kind, ` + scannedVersionSQL + ` AS ver, (a.malicious OR a.exploited) AS flagged
		      FROM ` + findingsWithAdvisorySQL + `
		     WHERE v.ecosystem = $1 AND v.package_name = $2 AND ` + liveFindingSQL + notSelfFindingSQL + filter + `
		),
		per_repo AS (
		    SELECT repo_id, COUNT(*) AS findings_unresolved,
		           bool_and(dependency_kind = 'transitive') AS transitive, bool_or(flagged) AS flagged
		      FROM f GROUP BY repo_id
		),
		per_ver AS (
		    SELECT repo_id, ver, COUNT(*) AS findings
		      FROM f WHERE ver IS NOT NULL GROUP BY repo_id, ver
		)
		SELECT p.repo_id, r.repo_owner, r.repo_name, p.findings_unresolved, p.transitive,
		       COALESCE(array_agg(pv.ver ORDER BY pv.ver) FILTER (WHERE pv.ver IS NOT NULL), '{}') AS versions,
		       COALESCE(array_agg(pv.findings ORDER BY pv.ver) FILTER (WHERE pv.ver IS NOT NULL), '{}') AS version_findings,
		       p.flagged
		  FROM per_repo p
		  JOIN aveloxis_data.repos r USING (repo_id)
		  LEFT JOIN per_ver pv USING (repo_id)
		 GROUP BY p.repo_id, r.repo_owner, r.repo_name, p.findings_unresolved, p.transitive, p.flagged
		 -- 0.29.254: repositories flagged at a known version first.
		 ORDER BY p.flagged DESC, p.findings_unresolved DESC, r.repo_owner, r.repo_name
		 LIMIT $3`
}

// GetPackageExposedRepos lists the repositories currently exposed to one
// package, most findings first, each with its per-version detail.
func (s *PostgresStore) GetPackageExposedRepos(ctx context.Context, ecosystem, name string, repoIDs []int64, limit int) ([]PackageExposedRepo, error) {
	if limit <= 0 {
		limit = packageExposureDefaultLimit
	}
	if limit > packageExposureMaxLimit {
		limit = packageExposureMaxLimit // the leaderboard's clamp (review round 2)
	}
	args := []any{ecosystem, name, limit}
	if repoIDs != nil {
		args = append(args, repoIDs)
	}
	// f is one row per CURRENT finding with its scanned version; per_ver
	// weighs each (repository, version). The versions array keeps its
	// original text order; the per-version arrays ride in the same order
	// and are re-sorted in Go (CompareVersionish is not SQL).
	rows, err := s.pool.Query(ctx, packageExposedReposSQL(repoIDs != nil), args...)
	if err != nil {
		return nil, fmt.Errorf("package repos %s/%s: %w", ecosystem, name, err)
	}
	defer rows.Close()
	var out []PackageExposedRepo
	for rows.Next() {
		var e PackageExposedRepo
		var counts []int64
		if err := rows.Scan(&e.RepoID, &e.Owner, &e.Name, &e.FindingsUnresolved, &e.Transitive, &e.Versions, &counts, &e.Flagged); err != nil {
			return nil, fmt.Errorf("package repos %s/%s: scan: %w", ecosystem, name, err)
		}
		if e.Versions == nil {
			e.Versions = []string{}
		}
		if len(counts) != len(e.Versions) {
			return nil, fmt.Errorf("package repos %s/%s: repo %d has %d versions but %d finding counts", ecosystem, name, e.RepoID, len(e.Versions), len(counts))
		}
		e.VersionDetail = make([]PackageRepoVersion, len(e.Versions))
		for i, v := range e.Versions {
			e.VersionDetail[i] = PackageRepoVersion{Version: v, FindingsUnresolved: int(counts[i])}
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("package repos %s/%s: %w", ecosystem, name, err)
	}
	if err := s.attachLockfileCounts(ctx, ecosystem, name, out); err != nil {
		return nil, err
	}
	for i := range out {
		d := out[i].VersionDetail
		sort.SliceStable(d, func(a, b int) bool {
			if d[a].FindingsUnresolved != d[b].FindingsUnresolved {
				return d[a].FindingsUnresolved > d[b].FindingsUnresolved
			}
			if c := CompareVersionish(d[a].Version, d[b].Version); c != 0 {
				return c < 0
			}
			return d[a].Version < d[b].Version // "1.0" and "1.0.0" compare equal; keep a total order
		})
	}
	return out, nil
}

// attachLockfileCounts fills each version's Lockfiles from the listed
// repositories' current lockfile snapshot. The match is the lockfile-graph
// key (pkgid.Key: the ecosystem alias fold — a finding stored under
// "gem" matches a Gemfile.lock row under "rubygems" — the lowercase name
// and PyPI's PEP 503 fold), decided in Go. The SQL only narrows the rows
// read to candidates and must never drop a row the key accepts: an ASCII
// row is lowercased under the "C" collation (ASCII-only, the same mapping
// as Go's for ASCII, whatever the database locale — a Turkish one maps
// 'I' elsewhere) and matched as a substring built from the same fold
// (pkgid.KeyName; LIKE's metacharacters escaped, PyPI's folded '-' a
// one-character wildcard for '-', '_' or '.'); a row with any non-ASCII
// character is always a candidate (Go's ToLower maps the Kelvin sign to
// 'k'), and a non-ASCII target narrows nothing.
//
// Versions are matched as text against the scanned version the purl
// carries. A direct locked target's purl carries the lockfile's
// resolved_version verbatim; a transitive's purl percent-escapes '%', '@',
// '?', '#' and space (pkgid.EscapeSegment), so the escaped spelling is also
// tried decoded. Accepted residue (L10 review): a DIRECT version that
// itself contains a valid %XX ("1.0%2B1") is also credited with the raw
// spelling's lockfiles, and one version seen both verbatim and escaped
// shows as two chips counting the same lockfile; both need versions no
// ecosystem is known to publish, and the finding rows do not record which
// spelling their purl used.
//
// Cost: the rows read are every lockfile row of the listed repositories
// (the repo_id index; the substring cannot use the name index). The list
// is capped at packageExposureMaxLimit and the GUI asks for 25; time a
// fleet-scope ?repos=500 on a popular transitive before relying on it.
func (s *PostgresStore) attachLockfileCounts(ctx context.Context, ecosystem, name string, repos []PackageExposedRepo) error {
	if len(repos) == 0 {
		return nil
	}
	ids := make([]int64, len(repos))
	for i, r := range repos {
		ids[i] = r.RepoID
	}
	target := pkgid.Key(ecosystem, name)
	folded := pkgid.KeyName(pkgid.FoldEcosystem(ecosystem), name)
	pattern := "%"
	if isASCII(folded) {
		lit := likeLiteral(folded)
		if pkgid.FoldEcosystem(ecosystem) == "pypi" {
			lit = strings.ReplaceAll(lit, "-", "_")
		}
		pattern = "%" + lit + "%"
	}
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT repo_id, ecosystem, package_name, resolved_version, lockfile_path
		  FROM aveloxis_data.repo_lockfile_packages
		 WHERE repo_id = ANY($1)
		   AND (lower(package_name COLLATE "C") LIKE $2 ESCAPE '\' OR package_name ~ '[^[:ascii:]]')`, ids, pattern)
	if err != nil {
		return fmt.Errorf("package repos %s/%s: lockfile counts: %w", ecosystem, name, err)
	}
	defer rows.Close()
	// repo -> version -> set of lockfile paths
	paths := map[int64]map[string]map[string]bool{}
	for rows.Next() {
		var repoID int64
		var eco, pkg, version, path string
		if err := rows.Scan(&repoID, &eco, &pkg, &version, &path); err != nil {
			return fmt.Errorf("package repos %s/%s: lockfile counts: scan: %w", ecosystem, name, err)
		}
		if pkgid.Key(eco, pkg) != target {
			continue
		}
		if paths[repoID] == nil {
			paths[repoID] = map[string]map[string]bool{}
		}
		if paths[repoID][version] == nil {
			paths[repoID][version] = map[string]bool{}
		}
		paths[repoID][version][path] = true
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("package repos %s/%s: lockfile counts: %w", ecosystem, name, err)
	}
	for i := range repos {
		for j := range repos[i].VersionDetail {
			v := repos[i].VersionDetail[j].Version
			found := paths[repos[i].RepoID][v]
			if raw, err := url.PathUnescape(v); err == nil && raw != v {
				// A transitive purl's escaped version: count the raw
				// spelling's lockfiles too (a path holding both is one).
				merged := map[string]bool{}
				for p := range found {
					merged[p] = true
				}
				for p := range paths[repos[i].RepoID][raw] {
					merged[p] = true
				}
				found = merged
			}
			repos[i].VersionDetail[j].Lockfiles = len(found)
		}
	}
	return nil
}

func isASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// ErrGroupNotFound is the typed not-found for a cohort group: it does not
// exist, or a non-admin caller does not own it (the existence of another
// user's group is not disclosed).
var ErrGroupNotFound = errors.New("group not found")

// GetGroupRepoIDs returns a group's repository ids for a cohort scope.
// The group must exist (review round 1: an admin asking for an unknown id
// got an empty cohort, not a 404). Who may read it is decided before this
// is called (admin.Service.GroupAccess; stage 1 of summary/59).
func (s *PostgresStore) GetGroupRepoIDs(ctx context.Context, groupID int64) ([]int64, error) {
	if _, _, err := s.GroupOwner(ctx, groupID); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT repo_id FROM aveloxis_ops.user_repos WHERE group_id = $1 ORDER BY repo_id`, groupID)
	if err != nil {
		return nil, fmt.Errorf("group repos: %w", err)
	}
	defer rows.Close()
	ids := []int64{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}
