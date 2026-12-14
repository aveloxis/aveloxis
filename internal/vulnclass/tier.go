// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package vulnclass

import "github.com/aveloxis/aveloxis/internal/model"

// Tier orders a finding of class Exposure by the evidence that it matters
// (summary/70, 8.2). The names describe evidence, not urgency. No other
// class has a tier.
type Tier string

// The tiers, in the order the rule tries them: the first that applies wins.
const (
	// TierMalware: the advisory marks the package itself as malicious.
	TierMalware Tier = "malware"
	// TierExploited: a catalogue lists the advisory as exploited.
	TierExploited Tier = "exploited"
	// TierLikely: its exploit probability is inside the configured band.
	TierLikely Tier = "likely"
	// TierFixPublished: the finding carries a fixed version. It means a fix
	// is published for the package, not a fix for the version in use.
	TierFixPublished Tier = "fix_published"
	// TierNoFixPublished: it carries none.
	TierNoFixPublished Tier = "no_fix_published"
	// TierNone: the finding is not of class Exposure.
	TierNone Tier = ""
)

// Tiers lists the tiers in the rule's order; every surface that counts by
// tier counts these.
var Tiers = []Tier{TierMalware, TierExploited, TierLikely, TierFixPublished, TierNoFixPublished}

// TierOf is the tier of a finding: TierNone unless its class is Exposure.
// It is computed from the advisory's stored facts whatever the advisory's
// fill state. Its SQL form is vulnTierSQL (internal/db), held equal by the
// same test as the class.
func TierOf(v *model.VulnerabilityRow) Tier {
	if Of(v) != Exposure {
		return TierNone
	}
	switch {
	case v.Malicious:
		return TierMalware
	case v.Exploited:
		return TierExploited
	case v.Likely:
		return TierLikely
	case v.FixedVersion != "":
		return TierFixPublished
	default:
		return TierNoFixPublished
	}
}

// TierCountKey is the key of a tier's count in the API's counts.
func TierCountKey(t Tier) string { return "tier_" + string(t) }
