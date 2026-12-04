// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package vulnclass

import (
	"fmt"
	"strings"
)

// The wordings every server-drawn surface uses for flagged findings and
// tiers (0.29.257; summary/70, 8.2, 8.4): the built-in tile and the
// showcase. One spelling each, here.

// TierLabels is how each tier is shown.
var TierLabels = map[Tier]string{
	TierMalware:        "Malicious package",
	TierExploited:      "Known exploited",
	TierLikely:         "Elevated exploit probability",
	TierFixPublished:   "Fix published",
	TierNoFixPublished: "No fix published",
}

// FlaggedAlert is the alert a tile shows, in words, when a repository has
// a current finding on a malicious package or on a known-exploited
// advisory, at a known version or with no determined version. The two
// counts overlap (a finding can be both) and are never added. "" when
// both are 0.
func FlaggedAlert(maliciousAnywhere, exploitedAnywhere int) string {
	var parts []string
	if maliciousAnywhere > 0 {
		parts = append(parts, fmt.Sprintf("%d on a malicious package", maliciousAnywhere))
	}
	if exploitedAnywhere > 0 {
		parts = append(parts, fmt.Sprintf("%d on a known-exploited advisory", exploitedAnywhere))
	}
	if len(parts) == 0 {
		return ""
	}
	return "Alert: " + strings.Join(parts, " · ")
}

// TierCountsLine is the exposure findings by tier, most urgent first, the
// tiers with none left out. "" when there is no exposure finding.
func TierCountsLine(counts map[Tier]int) string {
	var parts []string
	for _, t := range Tiers {
		if n := counts[t]; n > 0 {
			parts = append(parts, fmt.Sprintf("%s %d", TierLabels[t], n))
		}
	}
	return strings.Join(parts, " · ")
}

// SelfFlaggedLine is the line about the repository's own published
// package, shown only when one of its advisories is flagged. "" otherwise.
func SelfFlaggedLine(maliciousSelf, exploitedSelf int) string {
	var parts []string
	if maliciousSelf > 0 {
		parts = append(parts, fmt.Sprintf("%d malicious", maliciousSelf))
	}
	if exploitedSelf > 0 {
		parts = append(parts, fmt.Sprintf("%d known exploited", exploitedSelf))
	}
	if len(parts) == 0 {
		return ""
	}
	return "Advisories against its own published package: " + strings.Join(parts, ", ")
}
