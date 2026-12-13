// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"testing"

	"github.com/aveloxis/aveloxis/internal/advisory"
	"github.com/aveloxis/aveloxis/internal/model"
)

// The stored score and the SBOM's agree on a record whose preferred vector
// cannot be scored (Copilot's review of PR #264, operator 2026-12-12). The
// store keeps the vector SeverityOf chose (the first scorable one: here the
// v2 behind a v3 that repeats a metric with another value) and its score;
// cdxRating scores that same stored vector. A vector nothing can score keeps
// its vector and method in the rating and carries no score, not even a
// number a row may still hold from before.
func TestTheStoredAndExportedScoresAgreeOnARepeatedMetric(t *testing.T) {
	const badV3 = "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H/A:N"
	const v2 = "AV:N/AC:L/Au:N/C:P/I:P/A:P"
	rec := &advisory.Record{ID: "GHSA-dup", Severity: []advisory.Severity{{Type: "CVSS_V3", Score: badV3}, {Type: "CVSS_V2", Score: v2}}}
	form, err := advisory.StoreForm(rec, advisory.SourceOSV)
	if err != nil {
		t.Fatal(err)
	}
	if form.CVSSVector != v2 || form.CVSSScore != 7.5 || form.Severity != "HIGH" {
		t.Fatalf("stored %q %.1f %q; want the v2 vector, its 7.5 and HIGH", form.CVSSVector, form.CVSSScore, form.Severity)
	}
	row := &model.VulnerabilityRow{Severity: form.Severity, CVSSScore: form.CVSSScore, CVSSVector: form.CVSSVector}
	if r := cdxRating(row); r["score"] != form.CVSSScore || r["vector"] != v2 || r["method"] != "CVSSv2" {
		t.Errorf("rating %v; want the stored vector, its method and the stored score", r)
	}

	// Only the invalid vector: stored with no score, exported with none.
	rec.Severity = rec.Severity[:1]
	if form, err = advisory.StoreForm(rec, advisory.SourceOSV); err != nil {
		t.Fatal(err)
	}
	if form.CVSSVector != badV3 || form.CVSSScore != 0 {
		t.Fatalf("stored %q %.1f; want the vector kept and no score", form.CVSSVector, form.CVSSScore)
	}
	row = &model.VulnerabilityRow{Severity: "CRITICAL", CVSSScore: 9.1, CVSSVector: badV3} // a row scored before the fix
	r := cdxRating(row)
	if _, has := r["score"]; has {
		t.Errorf("rating %v carries a score for an ambiguous vector", r)
	}
	if r["vector"] != badV3 || r["method"] != "CVSSv31" || r["severity"] != "critical" {
		t.Errorf("rating %v; want the vector, its method and the severity kept", r)
	}
}
