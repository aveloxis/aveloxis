// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package advisory

import "testing"

// A vector that names a metric twice with DIFFERENT values says two things
// (Copilot's review of PR #264; v3.0 and v3.1 specifications, section 6: "A
// vector string must not include the same metric more than once"). Before,
// the last occurrence won: the scorer guessed which value the record meant.
// It gives no score from such a vector now. The same metric repeated with
// the SAME value is scored (operator, 2026-12-12): its meaning is not in
// doubt.
func TestARepeatedMetricWithAnotherValueGivesNoScore(t *testing.T) {
	for _, v := range []string{
		"CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H/A:N",      // was 9.1
		"CVSS:3.1/AV:P/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H/AV:N",     // was 9.8
		"CVSS:3.0/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H/AV:L",     // the 3.0 form
		"AV:N/AC:L/Au:N/C:P/I:P/A:P/AV:L",                       // v2, was 4.6
		"(AV:N/AC:L/Au:N/C:P/I:P/A:P/Au:S)",                     // v2, parenthesised
		"CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H/E:X/E:H",  // a temporal metric
		"CVSS:3.1/CVSS:3.0/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H", // two versions
	} {
		if s, ok := BaseScore(v); ok {
			t.Errorf("%s: scored %.1f; a metric repeated with another value makes the vector ambiguous, want no score", v, s)
		}
		rec := &Record{Severity: []Severity{{Type: "CVSS_V3", Score: v}}}
		if label, score, vector := SeverityOf(rec); score != 0 || label != "UNKNOWN" || vector != v {
			t.Errorf("%s: SeverityOf = %q %.1f %q; want UNKNOWN, no score, the vector kept for display", v, label, score, vector)
		}
	}
	for v, want := range map[string]float64{
		// Repeated with the same value: scored as if named once.
		"CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H/A:H":      9.8,
		"CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:N/AV:N/A:N": 9.1,
		"AV:N/AC:L/Au:N/C:P/I:P/A:P/AV:N":                       7.5,
		"CVSS:3.1/CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H": 9.8,
		// The controls: named once, and optional metrics once each.
		"CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H":          9.8,
		"CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:N":          9.1,
		"CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H/E:H/RL:O": 9.8,
		"AV:N/AC:L/Au:N/C:P/I:P/A:P":                            7.5,
		"(AV:N/AC:L/Au:N/C:P/I:P/A:P)":                          7.5,
	} {
		if s, ok := BaseScore(v); !ok || s != want {
			t.Errorf("%s: BaseScore = %.1f, %v; want %.1f", v, s, ok, want)
		}
	}
}

// SeverityOf takes the first vector it can score, in its preference order
// (operator, 2026-12-12): an unscorable v3 vector no longer hides a valid v2
// one. Score, label and vector are that vector's; the database's own label
// still wins the label.
func TestSeverityOfFallsBackToTheNextScorableVector(t *testing.T) {
	const (
		badV3  = "CVSS:3.1/AV:P/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H/AV:N"
		v2     = "AV:N/AC:L/Au:N/C:P/I:P/A:P"                   // 7.5
		goodV3 = "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:N" // 9.1
		v4     = "CVSS:4.0/AV:N/AC:L/AT:N/PR:N/UI:N/VC:H/VI:H/VA:H/SC:N/SI:N/SA:N"
		zeroV3 = "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:N/I:N/A:N"
	)
	cases := []struct {
		name       string
		sev        []Severity
		dbLabel    string
		wantLabel  string
		wantScore  float64
		wantVector string
	}{
		{"an invalid v3 and a valid v2", []Severity{{"CVSS_V3", badV3}, {"CVSS_V2", v2}}, "", "HIGH", 7.5, v2},
		{"the same, the v2 listed first", []Severity{{"CVSS_V2", v2}, {"CVSS_V3", badV3}}, "", "HIGH", 7.5, v2},
		{"an invalid V3 and a valid V3_1", []Severity{{"CVSS_V3", badV3}, {"CVSS_V3_1", goodV3}, {"CVSS_V2", v2}}, "", "CRITICAL", 9.1, goodV3},
		{"two V3 entries, the first invalid", []Severity{{"CVSS_V3", badV3}, {"CVSS_V3", goodV3}}, "", "CRITICAL", 9.1, goodV3},
		{"a valid v3 is still preferred to v2", []Severity{{"CVSS_V2", v2}, {"CVSS_V3", goodV3}}, "", "CRITICAL", 9.1, goodV3},
		{"a v3 scoring 0.0 is an answer, not a miss", []Severity{{"CVSS_V3", zeroV3}, {"CVSS_V2", v2}}, "", "UNKNOWN", 0, zeroV3},
		{"only an invalid vector, and the database's label", []Severity{{"CVSS_V3", badV3}}, "MODERATE", "MEDIUM", 0, badV3},
		{"a fallback to v2 under the database's label", []Severity{{"CVSS_V3", badV3}, {"CVSS_V2", v2}}, "LOW", "LOW", 7.5, v2},
		{"nothing scorable: the first vector is kept", []Severity{{"CVSS_V4", v4}, {"CVSS_V3", badV3}}, "", "UNKNOWN", 0, badV3},
		{"v4 alone", []Severity{{"CVSS_V4", v4}}, "", "UNKNOWN", 0, v4},
	}
	for _, c := range cases {
		rec := &Record{Severity: c.sev}
		rec.DatabaseSpecific.Severity = c.dbLabel
		label, score, vector := SeverityOf(rec)
		if label != c.wantLabel || score != c.wantScore || vector != c.wantVector {
			t.Errorf("%s: SeverityOf = %q %.1f %q; want %q %.1f %q", c.name, label, score, vector, c.wantLabel, c.wantScore, c.wantVector)
		}
	}
}
