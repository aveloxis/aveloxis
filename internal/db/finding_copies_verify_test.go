// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"strings"
	"testing"
)

// Each outcome, per column, in the order the check takes them
// (summary/70, 5.9): no advisory is FAIL before anything else; then Empty;
// then Equal; then Explained by an earlier form; anything else FAIL.
func TestClassifyFindingCopy(t *testing.T) {
	long := strings.Repeat("d", 3000)
	now := advisoryForm{Source: "osv.dev", CVEID: "CVE-2026-1", Severity: "HIGH", CVSSScore: 7.5, CVSSVector: "CVSS:3.1/AV:N",
		Summary: "now", Details: long, References: []any{map[string]any{"type": "WEB", "url": "https://x"}}, Aliases: []string{"CVE-2026-1", "PYSEC-1"}}
	earlier := advisoryForm{Source: "osv.dev", CVEID: "CVE-2026-0", Severity: "LOW", CVSSScore: 3.1, CVSSVector: "CVSS:3.1/AV:L",
		Summary: "earlier", Details: "earlier details", References: []any{}, Aliases: []string{"CVE-2026-0"}}

	// A copy that says exactly what the store says: the details through
	// the copy's own cut, the aliases as the finding carried them (with the
	// advisory's own identifier and a repeat, which the store leaves out).
	equal := findingCopy{VulnID: "GHSA-x", advisoryForm: now}
	equal.Details = long[:2000] + "..."
	equal.Aliases = []string{"GHSA-x", "CVE-2026-1", "CVE-2026-1", "PYSEC-1", ""}
	for col, got := range classifyFindingCopy(equal, &now, nil) {
		if got != CopyEqual {
			t.Errorf("an equal copy: %s is %q", col, got)
		}
	}
	// A copy written from a failed detail fetch: empty by the writer's own
	// rule in every column (UNKNOWN is the empty severity, 0 the empty
	// score, [] the empty references).
	empty := findingCopy{VulnID: "GHSA-x", advisoryForm: advisoryForm{Severity: "UNKNOWN", References: []any{}}}
	for col, got := range classifyFindingCopy(empty, &now, nil) {
		if got != CopyEmpty {
			t.Errorf("an empty copy: %s is %q", col, got)
		}
	}
	// Empty is taken before Equal: an empty copy of an advisory that is
	// itself empty is Empty, not Equal.
	blank := advisoryForm{Severity: "UNKNOWN"}
	if got := classifyFindingCopy(empty, &blank, nil)["severity"]; got != CopyEmpty {
		t.Errorf("an empty copy of an empty advisory: severity is %q, want empty", got)
	}
	// A copy that holds an earlier form: explained, with the history;
	// without it, FAIL.
	old := findingCopy{VulnID: "GHSA-x", advisoryForm: earlier}
	old.References = []any{map[string]any{"url": "https://old"}}
	withHistory := classifyFindingCopy(old, &now, []advisoryForm{{Summary: "unrelated"}, earlier})
	for _, col := range []string{"summary", "details", "severity", "cvss_score", "cvss_vector", "aliases", "cve_id"} {
		if withHistory[col] != CopyExplained {
			t.Errorf("a copy of an earlier form: %s is %q, want explained", col, withHistory[col])
		}
	}
	if withHistory["source"] != CopyEqual {
		t.Errorf("the source is the same in both forms: %q", withHistory["source"])
	}
	// Its references are in neither the advisory nor any earlier form.
	if withHistory["vuln_references"] != CopyFail {
		t.Errorf("references no form holds: %q, want fail", withHistory["vuln_references"])
	}
	for col, got := range classifyFindingCopy(old, &now, nil) {
		if col != "source" && got != CopyFail {
			t.Errorf("an earlier form with no history to explain it: %s is %q, want fail", col, got)
		}
	}
	// No advisory: FAIL in every column, an empty copy included.
	for col, got := range classifyFindingCopy(empty, nil, nil) {
		if got != CopyFail {
			t.Errorf("a finding with no advisory: %s is %q", col, got)
		}
	}
	// Every column is classified, once.
	if n := len(classifyFindingCopy(equal, &now, nil)); n != len(FindingCopyColumns) || n != 9 {
		t.Errorf("%d columns classified, want the nine", n)
	}
	// Alias order matters; a different order is not the same list.
	reordered := equal
	reordered.Aliases = []string{"PYSEC-1", "CVE-2026-1"}
	if got := classifyFindingCopy(reordered, &now, nil)["aliases"]; got != CopyFail {
		t.Errorf("aliases in another order: %q, want fail (the store keeps the record's order)", got)
	}
}
