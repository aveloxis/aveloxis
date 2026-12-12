// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
)

// exposurePredicateSQL (and its "v."-aliased twin) is the ONE SQL definition of "this finding is dependency
// exposure" for every count and supply-chain read (SR-17), appended to a
// WHERE clause over repo_deps_vulnerabilities. Its Go form is
// internal/vulnclass (Of), and TestVulnClassAgreesWithTheSQLPredicates holds
// the two equal over every combination of the columns they read. Two
// classes are not exposure:
//
//   - kind 'self' — advisories against the repository's OWN published
//     releases, versionless (v0.27.29);
//   - version_resolution 'unpinned' — the dependency declares no version,
//     so OSV was queried without one and answered with every advisory ever
//     published for the package (v0.29.70). The version in use is not
//     determined, so whether it is affected is not known. GitHub's
//     dependency graph and Trivy's default mode report nothing here.
//     Except GitHub Actions (ecosystem 'githubactions', review round 6):
//     a floating ref (@v4, @main) is stored 'unpinned' too, but its
//     advisories were MATCHED against the ref (actionRefAffected) — they
//     are exposure.
//
// Range floors ('range-floor', 'bounded-range') stay: the lowest version the
// declaration allows is affected, a conservative lower bound the page labels.
const (
	exposurePredicateSQL  = ` AND COALESCE(dependency_kind, '') <> 'self' AND NOT (COALESCE(version_resolution, '') = 'unpinned' AND COALESCE(ecosystem, '') <> 'githubactions')`
	exposurePredicateSQLv = ` AND COALESCE(v.dependency_kind, '') <> 'self' AND NOT (COALESCE(v.version_resolution, '') = 'unpinned' AND COALESCE(v.ecosystem, '') <> 'githubactions')`
)

// findingsWithAdvisorySQL is the FROM clause of every reader that shows or
// ranks by what an advisory says (0.29.239; summary/70, 5.2): a finding
// (v) with its advisory (a), through the finding's reference. The severity,
// the score, the vector, the text, the CVE, the aliases and the references
// are the advisory's, read from a; the copies of them on the finding are
// read by nothing but the writer and the proof for dropping them. Every
// finding has an advisory (a validated foreign key), so the join loses no
// row.
const findingsWithAdvisorySQL = `aveloxis_data.repo_deps_vulnerabilities v
		JOIN aveloxis_data.advisories a ON a.vuln_id = v.vuln_id`

// criticalSQL is the one "critical" rule the counts share
// (vulnclass.IsCritical, in SQL), over the advisory (alias a of
// findingsWithAdvisorySQL).
const criticalSQL = `(a.severity = 'CRITICAL' OR a.cvss_score >= 9.0)`

// withdrawnSQL is vulnclass's withdrawn rule in SQL, over a finding (v) and
// its advisory (a): the advisory is withdrawn, and not after the finding
// closed. A withdrawal at the instant of the close counts.
const withdrawnSQL = `(a.withdrawn_at IS NOT NULL AND (v.resolved_at IS NULL OR a.withdrawn_at <= v.resolved_at))`

// liveFindingSQL selects the findings that are still reported and whose
// advisory stands: every "current" count and list starts from it
// (0.29.241). A current finding of a withdrawn advisory is class withdrawn
// and is in none of them.
const liveFindingSQL = `(v.resolved_at IS NULL AND a.withdrawn_at IS NULL)`

// vulnClassSQL is vulnclass.Of in SQL, over v and a: the class as the API
// sends it. TestVulnClassAndTierAgreeWithTheirSQL holds the two equal.
const vulnClassSQL = `(CASE
		WHEN ` + withdrawnSQL + ` THEN 'withdrawn'
		WHEN v.resolved_at IS NOT NULL THEN 'closed'
		WHEN COALESCE(v.dependency_kind, '') = 'self' THEN 'self'
		WHEN COALESCE(v.version_resolution, '') = 'unpinned' AND COALESCE(v.ecosystem, '') <> 'githubactions' THEN 'version_not_determined'
		ELSE 'exposure' END)`

// vulnTierSQL is vulnclass.TierOf in SQL: the empty string unless the class
// is exposure, then the first rule met.
const vulnTierSQL = `(CASE
		WHEN ` + vulnClassSQL + ` <> 'exposure' THEN ''
		WHEN a.malicious THEN 'malware'
		WHEN a.exploited THEN 'exploited'
		WHEN a.likely THEN 'likely'
		WHEN COALESCE(v.fixed_version, '') <> '' THEN 'fix_published'
		ELSE 'no_fix_published' END)`

// vulnTierRankSQL orders the tiers, most urgent first, in the order of
// vulnclass.Tiers; 0 is "no tier". %s is an expression that yields a tier.
// TestTierRankFollowsTheTierList holds it to that list.
const vulnTierRankSQL = `(CASE %s WHEN 'malware' THEN 1 WHEN 'exploited' THEN 2 WHEN 'likely' THEN 3
		WHEN 'fix_published' THEN 4 WHEN 'no_fix_published' THEN 5 ELSE 0 END)`

// vulnEvidenceSQL is vulnclass.Evidence in SQL, over v and a: how sure the
// version an exposure finding was matched against is, and the empty string
// for a finding that is not exposure. TestEvidenceGradeAgreesWithItsSQL
// holds the two equal.
const vulnEvidenceSQL = `(CASE
		WHEN ` + vulnClassSQL + ` <> 'exposure' THEN ''
		WHEN COALESCE(v.version_resolution, '') IN ('locked', 'exact', 'managed') THEN 'in_use'
		WHEN COALESCE(v.version_resolution, '') IN ('range-floor', 'bounded-range') THEN 'lowest_allowed'
		WHEN COALESCE(v.version_resolution, '') = 'unpinned' THEN 'floating_ref'
		ELSE 'not_classified' END)`

// VulnClassCounts are a repository's CURRENT findings by class.
type VulnClassCounts struct {
	Exposure, Critical                     int // exposurePredicate
	UnknownVersion, UnknownVersionCritical int // unpinned dependency findings
	// 0.29.241. The two counts every surface that leads with flagged
	// findings uses (summary/70, 8.2): findings whose advisory is malicious,
	// and findings whose advisory is exploited, among exposure AND the
	// version-not-determined findings (which have no tier). They overlap
	// and are never summed.
	MaliciousAnywhere, ExploitedAnywhere int
	// Tiers counts the exposure findings by tier (vulnTierSQL), keyed by
	// the tier's name; the five sum to Exposure.
	Tiers map[string]int
	// 0.29.257: the current findings on the repository's own published
	// package, and the flagged among them.
	Self, MaliciousSelf, ExploitedSelf int
}

// vulnClassCountsSelectSQL is the select list of the class counts, over v
// and a, for rows that are live (liveFindingSQL): the one list the
// single-repository read and the batch statistics both use, so the two
// cannot count differently (data-verify compares their answers as well).
const vulnClassCountsSelectSQL = `
		       COUNT(*) FILTER (WHERE TRUE` + exposurePredicateSQL + `),
		       COUNT(*) FILTER (WHERE ` + criticalSQL + exposurePredicateSQL + `),
		       COUNT(*) FILTER (WHERE ` + unknownVersionSQL + `),
		       COUNT(*) FILTER (WHERE ` + criticalSQL + ` AND ` + unknownVersionSQL + `),
		       COUNT(*) FILTER (WHERE a.malicious AND ` + vulnClassSQL + ` IN ('exposure', 'version_not_determined')),
		       COUNT(*) FILTER (WHERE a.exploited AND ` + vulnClassSQL + ` IN ('exposure', 'version_not_determined')),
		       COUNT(*) FILTER (WHERE ` + vulnTierSQL + ` = 'malware'),
		       COUNT(*) FILTER (WHERE ` + vulnTierSQL + ` = 'exploited'),
		       COUNT(*) FILTER (WHERE ` + vulnTierSQL + ` = 'likely'),
		       COUNT(*) FILTER (WHERE ` + vulnTierSQL + ` = 'fix_published'),
		       COUNT(*) FILTER (WHERE ` + vulnTierSQL + ` = 'no_fix_published'),
		       COUNT(*) FILTER (WHERE ` + vulnClassSQL + ` = 'self'),
		       COUNT(*) FILTER (WHERE a.malicious AND ` + vulnClassSQL + ` = 'self'),
		       COUNT(*) FILTER (WHERE a.exploited AND ` + vulnClassSQL + ` = 'self')`

// scanVulnClassCounts reads one row of vulnClassCountsSelectSQL, after
// whatever columns lead it.
func scanVulnClassCounts(scan func(...any) error, lead ...any) (VulnClassCounts, error) {
	var c VulnClassCounts
	var malware, exploited, likely, fix, noFix int
	if err := scan(append(lead, &c.Exposure, &c.Critical, &c.UnknownVersion, &c.UnknownVersionCritical,
		&c.MaliciousAnywhere, &c.ExploitedAnywhere,
		&malware, &exploited, &likely, &fix, &noFix,
		&c.Self, &c.MaliciousSelf, &c.ExploitedSelf)...); err != nil {
		return VulnClassCounts{}, err
	}
	c.Tiers = map[string]int{"malware": malware, "exploited": exploited, "likely": likely,
		"fix_published": fix, "no_fix_published": noFix}
	return c, nil
}

// VulnerabilityCountsView is the statistics answer's vulnerability_counts
// object (0.29.257; summary/70, 8.4): what a tile needs to lead with
// flagged findings. Spelled as the list's counts are, with the same
// identities: the five tiers sum to Current, which equals the flat
// vulnerabilities key. It has no critical count (the flat critical_vulns
// is that).
type VulnerabilityCountsView struct {
	Current            int `json:"current"`
	MaliciousAnywhere  int `json:"malicious_anywhere"`
	ExploitedAnywhere  int `json:"exploited_anywhere"`
	Self               int `json:"self"`
	MaliciousSelf      int `json:"malicious_self"`
	ExploitedSelf      int `json:"exploited_self"`
	TierMalware        int `json:"tier_malware"`
	TierExploited      int `json:"tier_exploited"`
	TierLikely         int `json:"tier_likely"`
	TierFixPublished   int `json:"tier_fix_published"`
	TierNoFixPublished int `json:"tier_no_fix_published"`
}

// View is the counts as the statistics answer sends them.
func (c VulnClassCounts) View() VulnerabilityCountsView {
	return VulnerabilityCountsView{
		Current: c.Exposure, MaliciousAnywhere: c.MaliciousAnywhere, ExploitedAnywhere: c.ExploitedAnywhere,
		Self: c.Self, MaliciousSelf: c.MaliciousSelf, ExploitedSelf: c.ExploitedSelf,
		TierMalware: c.Tiers["malware"], TierExploited: c.Tiers["exploited"], TierLikely: c.Tiers["likely"],
		TierFixPublished: c.Tiers["fix_published"], TierNoFixPublished: c.Tiers["no_fix_published"],
	}
}

// CountRepoVulnerabilityClasses counts a repository's current findings by
// class, tier and flag. One statement.
func (s *PostgresStore) CountRepoVulnerabilityClasses(ctx context.Context, repoID int64) (VulnClassCounts, error) {
	c, err := scanVulnClassCounts(s.pool.QueryRow(ctx, `
		SELECT`+vulnClassCountsSelectSQL+`
		FROM `+findingsWithAdvisorySQL+`
		WHERE v.repo_id = $1 AND `+liveFindingSQL, repoID).Scan)
	if err != nil {
		return VulnClassCounts{}, fmt.Errorf("counting vulnerabilities: %w", err)
	}
	return c, nil
}

// unknownVersionSQL selects the unpinned dependency findings (not 'self'):
// vulnclass.IsVersionNotDetermined, in SQL.
const unknownVersionSQL = `COALESCE(version_resolution, '') = 'unpinned' AND COALESCE(ecosystem, '') <> 'githubactions' AND COALESCE(dependency_kind, '') <> 'self'`
