// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package web

import (
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

// The repository page's vulnerability tile (summary/70, 4.8, N4; first
// pinned in v0.29.70 round 6 F2 for the findings counted apart): the count
// or a dash by the coverage view, the findings whose version is not
// determined named beside it, and the coverage state under it.
func TestVulnTile(t *testing.T) {
	at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	view := func(mut func(*vulnclass.CoverageInputs)) *vulnclass.CoverageView {
		in := vulnclass.CoverageInputs{HasRow: true, ScanStamp: &at}
		in.Coverage.AnalysedAt, in.Coverage.ScanAttemptAt = &at, &at
		in.Coverage.Scan.Outcome = model.ScanSent
		mut(&in)
		v := vulnclass.Coverage(in)
		return &v
	}
	for _, c := range []struct {
		what  string
		stats *db.RepoStats
		want  vulnTile
	}{
		{"the statistics could not be read", nil, vulnTile{Value: "unavailable"}},
		{"scanned, exposure, some version not determined",
			&db.RepoStats{Vulnerabilities: 5, CriticalVulns: 1, VulnsVersionUnknown: 2, Coverage: view(func(in *vulnclass.CoverageInputs) { in.CurrentExposure, in.HasFindings = 5, true })},
			vulnTile{Value: "5", Critical: 1, VersionNotDetermined: 2, State: "scanned 2026-11-01", Alerted: true}},
		{"scanned, nothing found: a real 0",
			&db.RepoStats{Coverage: view(func(*vulnclass.CoverageInputs) {})},
			vulnTile{Value: "0", State: "scanned 2026-11-01"}},
		{"never scanned: a dash, not a 0",
			&db.RepoStats{Coverage: view(func(in *vulnclass.CoverageInputs) { *in = vulnclass.CoverageInputs{} })},
			vulnTile{Value: "—", State: "not yet scanned"}},
		{"nothing could be sent, an older stamp: a dash",
			&db.RepoStats{Coverage: view(func(in *vulnclass.CoverageInputs) { in.Coverage.Scan.Outcome = model.ScanUnsendable })},
			vulnTile{Value: "—", State: "no dependency could be sent for checking; last completed scan 2026-11-01"}},
		{"scan failed, earlier findings: the count stays",
			&db.RepoStats{Vulnerabilities: 3, Coverage: view(func(in *vulnclass.CoverageInputs) {
				in.Coverage.Scan.Outcome, in.CurrentExposure, in.HasFindings = model.ScanFailed, 3, true
			})},
			vulnTile{Value: "3", State: "scan failed; last completed scan 2026-11-01"}},
		{"a failed analysis attempt is on the second line",
			&db.RepoStats{Coverage: view(func(in *vulnclass.CoverageInputs) {
				in.Coverage.AnalysedAt = nil
				in.Coverage.LastAttemptAt, in.Coverage.LastAttemptResult = &at, model.InventoryAttemptRootUnreadable
			})},
			vulnTile{Value: "0", State: "scanned 2026-11-01", SecondLine: "last analysis attempt failed (the clone could not be read)"}},
		{"lockfiles behind: the caution, beside the state",
			&db.RepoStats{Coverage: view(func(in *vulnclass.CoverageInputs) {
				in.Coverage.LockfilesLastRead, in.Coverage.LockfilesUnreadReason = &at, model.InventoryAttemptReadMemoryLimit
			})},
			vulnTile{Value: "0", State: "scanned 2026-11-01", LockfileCaution: "Lockfiles last read " + at.UTC().Format("2006-01-02") +
				"; the latest read did not finish (reading them took more memory than allowed). Versions and transitive dependencies may be out of date."}},
		{"lockfiles never read: the other caution",
			&db.RepoStats{Coverage: view(func(in *vulnclass.CoverageInputs) {
				in.Coverage.LockfilesUnreadReason = model.InventoryAttemptReadFailed
			})},
			vulnTile{Value: "0", State: "scanned 2026-11-01", LockfileCaution: "Lockfiles could not be read (the reader failed). Transitive dependencies are not checked."}},
		{"no coverage view, no findings: not known, and blank",
			&db.RepoStats{}, vulnTile{Value: "—", State: "coverage not known"}},
		{"no coverage view, findings: the count stays",
			&db.RepoStats{Vulnerabilities: 4}, vulnTile{Value: "4", State: "coverage not known"}},
	} {
		if got := vulnTileOf(c.stats); got != c.want {
			t.Errorf("%s:\n got %+v\nwant %+v", c.what, got, c.want)
		}
	}
	if statOrUnavailable(nil, func(s *db.RepoStats) int { return s.GatheredIssues }) != "unavailable" ||
		statOrUnavailable(&db.RepoStats{GatheredIssues: 7}, func(s *db.RepoStats) int { return s.GatheredIssues }) != "7" {
		t.Error("a count tile shows its number, or unavailable when the statistics could not be read")
	}
}

// The tile's short label for the class is "version not determined"
// (summary/70, 8.2). "version unknown" is banned from the page templates
// and from what they render.
func TestTheTileDoesNotSayVersionUnknown(t *testing.T) {
	if strings.Contains(strings.ToLower(allTemplates), "version unknown") {
		t.Error(`a page template says "version unknown"; the label is "version not determined"`)
	}
	if !strings.Contains(allTemplates, "version not determined") {
		t.Error("the tile no longer names the findings whose version is not determined")
	}
}

// 0.29.257 (summary/70, 8.4): the tile alerts in words when a finding is
// on a malicious package or a known-exploited advisory, or when one is
// critical; the two flagged counts are shown before the critical count;
// the tiers and the flagged own-package line follow.
func TestVulnTileAlertsAndTiers(t *testing.T) {
	stats := func(c db.VulnerabilityCountsView, critical int) *db.RepoStats {
		return &db.RepoStats{Vulnerabilities: c.Current, CriticalVulns: critical, VulnerabilityCounts: &c}
	}
	// A malware-only repository: no critical finding (a malicious-package
	// record carries no severity), and the tile still alerts.
	mal := vulnTileOf(stats(db.VulnerabilityCountsView{Current: 1, MaliciousAnywhere: 1, TierMalware: 1}, 0))
	if mal.Alert != "Alert: 1 on a malicious package" || !mal.Alerted || mal.Critical != 0 || mal.Tiers != "Malicious package 1" {
		t.Errorf("a malware-only repository: %+v", mal)
	}
	// Flagged only where no version is determined: nothing at a known
	// version, and the alert is still there.
	loose := vulnTileOf(stats(db.VulnerabilityCountsView{ExploitedAnywhere: 2}, 0))
	if loose.Alert != "Alert: 2 on a known-exploited advisory" || !loose.Alerted || loose.Tiers != "" {
		t.Errorf("flagged only on undetermined versions: %+v", loose)
	}
	// Critical alone marks the value; there is no flagged alert to word.
	crit := vulnTileOf(stats(db.VulnerabilityCountsView{Current: 3, TierFixPublished: 2, TierNoFixPublished: 1}, 1))
	if crit.Alert != "" || !crit.Alerted || crit.Tiers != "Fix published 2 · No fix published 1" {
		t.Errorf("critical alone: %+v", crit)
	}
	// Nothing flagged, nothing critical.
	calm := vulnTileOf(stats(db.VulnerabilityCountsView{Current: 2, TierFixPublished: 2}, 0))
	if calm.Alert != "" || calm.Alerted || calm.SelfFlagged != "" {
		t.Errorf("nothing flagged: %+v", calm)
	}
	self := vulnTileOf(stats(db.VulnerabilityCountsView{Self: 3, ExploitedSelf: 1}, 0))
	if self.SelfFlagged != "Advisories against its own published package: 1 known exploited" || self.Alert != "" {
		t.Errorf("a flagged own-package advisory: %+v", self)
	}
	// Statistics from a read with no nested object (the vulnerability read
	// did not run): no alert is claimed and none is denied by a 0.
	if got := vulnTileOf(&db.RepoStats{Vulnerabilities: 2}); got.Alert != "" || got.Tiers != "" {
		t.Errorf("no nested object: %+v", got)
	}
}
