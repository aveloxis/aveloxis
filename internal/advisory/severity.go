// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package advisory

import (
	"strings"
	"unicode/utf8"
)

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
// Vector preference: CVSS_V3, CVSS_V3_1, CVSS_V2, CVSS_V4, and within a type
// the record's order. The score, the score-derived label and the returned
// vector are those of the FIRST vector in that order that can be scored
// (Copilot's review of PR #264, operator 2026-12-12): a v3 vector that says
// two things (a metric repeated with different values) or is malformed no
// longer hides a valid v2 vector of the same record. Before, the first
// vector found was the only one tried. A vector scoring 0.0 (no impact) is
// scored: it is the answer. When none can be scored (v4 only, or every
// vector invalid) the score is 0 ("no score") and the vector is the first in
// that order, kept for display as before.
func SeverityOf(v *Record) (label string, score float64, vector string) {
	vector, score, scored := pickVector(v.Severity)
	if scored {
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

// vectorPreference is the order SeverityOf tries a record's vectors in.
var vectorPreference = []string{"CVSS_V3", "CVSS_V3_1", "CVSS_V2", "CVSS_V4"}

// pickVector is SeverityOf's choice: the first vector, in vectorPreference
// and then record order, that BaseScore can score, with its score; else the
// first vector in that order, unscored.
func pickVector(severities []Severity) (vector string, score float64, scored bool) {
	first := ""
	for _, want := range vectorPreference {
		for _, s := range severities {
			if s.Type != want {
				continue
			}
			if sc, ok := BaseScore(s.Score); ok {
				return s.Score, sc, true
			}
			if first == "" {
				first = s.Score
			}
		}
	}
	return first, 0, false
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
// the excerpt is at most the first 2,000 bytes, cut at the start of a
// character, and the suffix "...". The full text is the stored advisory's.
const DetailsExcerptBytes = 2000

// DetailsExcerpt is the excerpt of an advisory's details that a finding
// carries and a finding list shows. It is the one cut: the scan applies it
// to the copy it writes on a finding, and the list reader to the stored
// text.
//
// The cut never splits a character (Copilot's review of PR #264): a
// character that straddles byte 2,000 is left out whole. Before, the cut
// was the byte, so the excerpt could end in half a character: invalid
// UTF-8, which the database tracer scrubs to U+FFFD on the way in (so the
// copy a scan wrote ended "\uFFFD..." and no longer equalled the excerpt
// computed from the advisory) and which the finding list handed out as it
// was. Copies written before this fix keep that scrubbed form; the copy
// check accepts it (db.copyValueEquals).
//
// The back-up is bounded by the longest character (utf8.UTFMax bytes):
// past it no character can straddle the cut, the text is not valid UTF-8
// there anyway, and the byte cut stands (it is scrubbed where it is
// stored). platform.TruncateForLog cuts the same way for log attributes;
// it is not shared: this package imports nothing of Aveloxis outside
// internal/model and internal/pkgid (record.go), and that one also strips
// control characters and backs up without a bound.
func DetailsExcerpt(details string) string {
	if len(details) <= DetailsExcerptBytes {
		return details
	}
	cut := DetailsExcerptBytes
	for back := 1; back < utf8.UTFMax && !utf8.RuneStart(details[cut]); back++ {
		cut--
	}
	if !utf8.RuneStart(details[cut]) {
		cut = DetailsExcerptBytes // no character starts in reach: not UTF-8 here
	}
	return details[:cut] + "..."
}
