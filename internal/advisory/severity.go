// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package advisory

import "strings"

// CVE finds the first CVE identifier in an alias list.
func CVE(aliases []string) string {
	for _, a := range aliases {
		if strings.HasPrefix(a, "CVE-") {
			return a
		}
	}
	return ""
}

// SeverityOf extracts the severity label, the CVSS score and the vector
// from a record. The advisory database's own label
// (database_specific.severity, which GHSA always sets) wins over the
// score-derived label. The numeric score is COMPUTED from the vector by the
// real CVSS base-score formula (cvss.go, v0.27.23): records carry the
// vector, not the number.
//
// Vector preference: a v3 vector is chosen over v2, and v2 over v4-only,
// because v3 and v2 can be scored (BaseScore) while v4's MacroVector
// scoring is deliberately not implemented. A v4-only record keeps its
// vector for display and yields score 0 ("no score"), never a guessed
// number.
func SeverityOf(v *Record) (label string, score float64, vector string) {
	pick := func(types ...string) string {
		for _, want := range types {
			for _, s := range v.Severity {
				if s.Type == want {
					return s.Score
				}
			}
		}
		return ""
	}
	vector = pick("CVSS_V3", "CVSS_V3_1", "CVSS_V2", "CVSS_V4")
	if sc, ok := BaseScore(vector); ok {
		score = sc
		label = ScoreLabel(score)
	}
	if dbLabel := strings.ToUpper(v.DatabaseSpecific.Severity); dbLabel != "" {
		if dbLabel == "MODERATE" {
			dbLabel = "MEDIUM"
		}
		label = dbLabel
	}
	if label == "" {
		return "UNKNOWN", score, vector
	}
	return label, score, vector
}

// ScoreLabel is the severity label of a CVSS base score.
func ScoreLabel(score float64) string {
	switch {
	case score >= 9.0:
		return "CRITICAL"
	case score >= 7.0:
		return "HIGH"
	case score >= 4.0:
		return "MEDIUM"
	case score > 0:
		return "LOW"
	default:
		return "UNKNOWN"
	}
}

// VersionRange finds the fixed and introduced versions for a package: the
// first of each listed for it, in the record's order. An empty package name
// matches every entry.
func VersionRange(affected []Affected, pkgName string) (fixed, introduced string) {
	for _, a := range affected {
		if a.Package.Name == pkgName || pkgName == "" {
			for _, r := range a.Ranges {
				for _, e := range r.Events {
					if e.Fixed != "" && fixed == "" {
						fixed = e.Fixed
					}
					if e.Introduced != "" && introduced == "" {
						introduced = e.Introduced
					}
				}
			}
		}
	}
	return
}

// DetailsExcerptBytes is where a finding list cuts an advisory's details:
// the excerpt is the first 2,000 bytes and the suffix "...", as the copy on
// a finding has always been. The full text is the stored advisory's.
const DetailsExcerptBytes = 2000

// DetailsExcerpt is the excerpt of an advisory's details that a finding
// carries and a finding list shows. It is the one cut: the scan applies it
// to the copy it writes on a finding, and the list reader to the stored
// text.
func DetailsExcerpt(details string) string {
	if len(details) <= DetailsExcerptBytes {
		return details
	}
	return details[:DetailsExcerptBytes] + "..."
}
