// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package vulnclass

import "testing"

func TestFlaggedWordings(t *testing.T) {
	for _, c := range []struct {
		mal, ex int
		want    string
	}{
		{0, 0, ""},
		{2, 0, "Alert: 2 on a malicious package"},
		{0, 1, "Alert: 1 on a known-exploited advisory"},
		{2, 1, "Alert: 2 on a malicious package · 1 on a known-exploited advisory"},
	} {
		if got := FlaggedAlert(c.mal, c.ex); got != c.want {
			t.Errorf("FlaggedAlert(%d, %d) = %q, want %q", c.mal, c.ex, got, c.want)
		}
	}
	if got := SelfFlaggedLine(0, 0); got != "" {
		t.Errorf("no flagged own-package advisory: %q", got)
	}
	if got := SelfFlaggedLine(1, 2); got != "Advisories against its own published package: 1 malicious, 2 known exploited" {
		t.Errorf("SelfFlaggedLine(1, 2) = %q", got)
	}
	// Most urgent first; a tier with none is left out; nothing at all for
	// no exposure finding.
	if got := TierCountsLine(map[Tier]int{TierNoFixPublished: 3, TierMalware: 1, TierLikely: 0, TierFixPublished: 2}); got != "Malicious package 1 · Fix published 2 · No fix published 3" {
		t.Errorf("TierCountsLine = %q", got)
	}
	if got := TierCountsLine(nil); got != "" {
		t.Errorf("no finding: %q", got)
	}
	// Every tier has a label.
	for _, tier := range Tiers {
		if TierLabels[tier] == "" {
			t.Errorf("tier %s has no label", tier)
		}
	}
	if len(TierLabels) != len(Tiers) {
		t.Errorf("%d labels for %d tiers", len(TierLabels), len(Tiers))
	}
}
