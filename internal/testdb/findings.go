// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package testdb

// WithSeededAdvisories wraps a test fixture's raw INSERT into
// aveloxis_data.repo_deps_vulnerabilities so that the one statement also
// gives every finding it inserts an advisory, filled from the values on
// its findings (state 'seeded', as the migrate fills the store from findings
// written before it existed): across the statement's rows for one advisory,
// the greatest CVE, the highest-ranked severity (a label outside the four
// ranks is kept as written), the greatest score, and the greatest non-empty
// text. A finding names its advisory by a foreign key
// since 0.29.237, so a fixture that inserted findings alone is refused at
// its commit.
//
// The statement's placeholders are unchanged, and the wrapper contains no
// '%', so it may be handed to fmt.Sprintf with the fixture's own verbs.
//
// A fixture that inserts an advisory's findings one statement at a time
// (a filled one, then stubs) ends with the same advisory as one that
// inserts them together: an advisory that exists and is still 'seeded'
// takes the better of its value and the new rows', by the same rule. An
// advisory in any other state is left as it is. Advisories are not one
// repository's rows: a test that needs an advisory to hold exactly its own
// values uses identifiers no other test uses, or deletes the advisory
// first.
func WithSeededAdvisories(insertFindings string) string {
	return `WITH _findings AS (` + insertFindings + `
		RETURNING vuln_id, cve_id, severity, cvss_score, cvss_vector, summary, details, source, vuln_references)
	INSERT INTO aveloxis_data.advisories
		(vuln_id, fill_state, source, cve_id, severity, cvss_score, cvss_vector, summary, details, vuln_references)
	SELECT f.vuln_id, 'seeded', COALESCE(MAX(f.source), ''), COALESCE(MAX(f.cve_id), ''),
	       CASE MAX(CASE upper(COALESCE(f.severity, '')) WHEN 'CRITICAL' THEN 4 WHEN 'HIGH' THEN 3 WHEN 'MEDIUM' THEN 2 WHEN 'MODERATE' THEN 2 WHEN 'LOW' THEN 1 ELSE 0 END)
	            WHEN 4 THEN 'CRITICAL' WHEN 3 THEN 'HIGH' WHEN 2 THEN 'MEDIUM' WHEN 1 THEN 'LOW'
	            ELSE COALESCE(NULLIF(MAX(f.severity), ''), 'UNKNOWN') END,
	       COALESCE(MAX(f.cvss_score), 0), COALESCE(MAX(f.cvss_vector), ''),
	       COALESCE(MAX(f.summary), ''), COALESCE(MAX(f.details), ''),
	       COALESCE((array_agg(f.vuln_references) FILTER (WHERE f.vuln_references IS NOT NULL AND f.vuln_references <> '[]'::jsonb))[1], '[]'::jsonb)
	FROM _findings f
	GROUP BY f.vuln_id
	ON CONFLICT (vuln_id) DO UPDATE SET
		source = GREATEST(advisories.source, EXCLUDED.source),
		cve_id = GREATEST(advisories.cve_id, EXCLUDED.cve_id),
		severity = CASE WHEN (CASE upper(EXCLUDED.severity) WHEN 'CRITICAL' THEN 4 WHEN 'HIGH' THEN 3 WHEN 'MEDIUM' THEN 2 WHEN 'LOW' THEN 1 ELSE 0 END)
		                   > (CASE upper(advisories.severity) WHEN 'CRITICAL' THEN 4 WHEN 'HIGH' THEN 3 WHEN 'MEDIUM' THEN 2 WHEN 'LOW' THEN 1 ELSE 0 END)
		                THEN EXCLUDED.severity ELSE advisories.severity END,
		cvss_score = GREATEST(advisories.cvss_score, EXCLUDED.cvss_score),
		cvss_vector = GREATEST(advisories.cvss_vector, EXCLUDED.cvss_vector),
		summary = GREATEST(advisories.summary, EXCLUDED.summary),
		details = GREATEST(advisories.details, EXCLUDED.details),
		vuln_references = CASE WHEN advisories.vuln_references = '[]'::jsonb THEN EXCLUDED.vuln_references ELSE advisories.vuln_references END
	WHERE advisories.fill_state = 'seeded'`
}
