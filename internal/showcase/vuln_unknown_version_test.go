// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package showcase

// v0.29.70 review round 6 F2: a repository whose only findings are the
// advisories of dependencies with no declared version (pytorch commits no
// lockfiles) has zero EXPOSURE, but must not read as clean: exposure is
// unknown. The tile and the security line say so.

import (
	"bytes"
	"strings"
	"testing"
)

func TestShowcaseSaysUnknownVersionInsteadOfClean(t *testing.T) {
	d := RepoPageData{Slug: "pytorch-pytorch", Owner: "pytorch", Name: "pytorch",
		VulnTotal: 0, VulnUnknownVersion: 104, VulnClean: true, VulnState: "scanned 2026-11-01"}
	var b bytes.Buffer
	if err := RenderRepo(&b, d); err != nil {
		t.Fatal(err)
	}
	out := b.String()
	if strings.Contains(out, "No open vulnerabilities") {
		t.Error("a repository with unknown-version advisories must not read as clean")
	}
	if !strings.Contains(out, "104 advisories for dependencies with no declared version (version not determined)") {
		t.Errorf("the security line must say the unknown-version count:\n%s", out)
	}
	if !strings.Contains(out, "104 version not determined") {
		t.Error("the Vulnerabilities tile must carry the unknown-version count")
	}

	// Exposure and unknown together: both said.
	d.VulnTotal, d.VulnCritical = 3, 1
	b.Reset()
	if err := RenderRepo(&b, d); err != nil {
		t.Fatal(err)
	}
	out = b.String()
	if !strings.Contains(out, "3 open vulnerabilities in dependencies (1 critical)") ||
		!strings.Contains(out, "104 advisories for dependencies with no declared version (version not determined)") {
		t.Errorf("both classes must be said:\n%s", out)
	}
}

// The showcase's label and sentence for the class say "version not
// determined" (summary/70, 8.2); the two earlier wordings, and the retired
// "scan pending", are banned from its templates.
func TestTheShowcaseDoesNotSayVersionUnknown(t *testing.T) {
	low := strings.ToLower(allTemplates)
	// The second is spelled in two parts: the repository-wide ban on that
	// description of the class reads this file too.
	for _, banned := range []string{"version unknown", "exposure" + " unknown", "scan pending"} {
		if strings.Contains(low, banned) {
			t.Errorf("a showcase template says %q", banned)
		}
	}
}

// 0.29.257 (summary/70, 8.4): the showcase leads with the worded alert
// for findings on a malicious package or a known-exploited advisory, on
// the tile and in the security line, before the critical count; a
// repository with none shows no alert.
func TestShowcaseLeadsWithTheFlaggedAlert(t *testing.T) {
	const alert = "Alert: 1 on a malicious package"
	d := RepoPageData{Slug: "o-r", Owner: "o", Name: "r", VulnTotal: 2, VulnCritical: 1, VulnState: "scanned 2026-11-01", VulnAlert: alert}
	var b bytes.Buffer
	if err := RenderRepo(&b, d); err != nil {
		t.Fatal(err)
	}
	out := b.String()
	if n := strings.Count(out, alert); n != 2 {
		t.Errorf("the alert is on the page %d time(s), want twice (the tile and the security line)", n)
	}
	if at, crit := strings.Index(out, alert), strings.Index(out, "1 critical"); at < 0 || crit < 0 || at > crit {
		t.Errorf("the alert (at %d) must come before the critical count (at %d)", at, crit)
	}
	// A malware-only repository with nothing at a known version: the page
	// does not read clean.
	d = RepoPageData{Slug: "o-r", Owner: "o", Name: "r", VulnClean: false, VulnCountBlank: false, VulnState: "scanned 2026-11-01", VulnAlert: alert}
	b.Reset()
	if err := RenderRepo(&b, d); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(b.String(), alert) {
		t.Error("a repository flagged only where no version is determined shows no alert")
	}
	d.VulnAlert = ""
	b.Reset()
	if err := RenderRepo(&b, d); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(b.String(), "Alert:") {
		t.Error("a repository with nothing flagged shows an alert")
	}
}
