// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package vulnclass

import (
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

func at(s string) *time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return &t
}

// Withdrawn is derived from the advisory and wins over every other class: a
// current finding of a withdrawn advisory, and a closed one whose advisory
// was withdrawn at or before it closed. A finding closed first and
// withdrawn later is a closure.
func TestWithdrawnClass(t *testing.T) {
	cases := []struct {
		name string
		v    model.VulnerabilityRow
		want Class
	}{
		{"current, advisory withdrawn", model.VulnerabilityRow{WithdrawnAt: at("2026-03-01T00:00:00Z")}, Withdrawn},
		{"current self finding, advisory withdrawn", model.VulnerabilityRow{DependencyKind: "self", WithdrawnAt: at("2026-03-01T00:00:00Z")}, Withdrawn},
		{"current versionless finding, advisory withdrawn", model.VulnerabilityRow{VersionResolution: "unpinned", Ecosystem: "npm", WithdrawnAt: at("2026-03-01T00:00:00Z")}, Withdrawn},
		{"closed after the withdrawal", model.VulnerabilityRow{ResolvedAt: at("2026-03-02T00:00:00Z"), WithdrawnAt: at("2026-03-01T00:00:00Z")}, Withdrawn},
		{"closed at the instant of the withdrawal", model.VulnerabilityRow{ResolvedAt: at("2026-03-01T00:00:00Z"), WithdrawnAt: at("2026-03-01T00:00:00Z")}, Withdrawn},
		{"closed first, withdrawn later", model.VulnerabilityRow{ResolvedAt: at("2026-03-01T00:00:00Z"), WithdrawnAt: at("2026-03-01T00:00:01Z")}, Closed},
		{"closed with a reason after the withdrawal", model.VulnerabilityRow{ResolvedAt: at("2026-03-02T00:00:00Z"), ClosedReason: "superseded", WithdrawnAt: at("2026-03-01T00:00:00Z")}, Withdrawn},
		{"not withdrawn", model.VulnerabilityRow{}, Exposure},
	}
	for _, c := range cases {
		if got := Of(&c.v); got != c.want {
			t.Errorf("%s: class %q, want %q", c.name, got, c.want)
		}
	}
}

// The tier of an exposure finding is the first rule met; no other class has
// one, whatever its advisory's facts.
func TestTierOf(t *testing.T) {
	cases := []struct {
		name string
		v    model.VulnerabilityRow
		want Tier
	}{
		{"malicious wins over everything", model.VulnerabilityRow{Malicious: true, Exploited: true, Likely: true, FixedVersion: "2.0"}, TierMalware},
		{"exploited wins over likely and a fix", model.VulnerabilityRow{Exploited: true, Likely: true, FixedVersion: "2.0"}, TierExploited},
		{"likely wins over a fix", model.VulnerabilityRow{Likely: true, FixedVersion: "2.0"}, TierLikely},
		{"a fixed version", model.VulnerabilityRow{FixedVersion: "2.0"}, TierFixPublished},
		{"nothing", model.VulnerabilityRow{}, TierNoFixPublished},
		{"exploited at the lowest allowed version", model.VulnerabilityRow{Exploited: true, VersionResolution: "range-floor"}, TierExploited},
		{"a floating Actions ref is exposure", model.VulnerabilityRow{Exploited: true, VersionResolution: "unpinned", Ecosystem: "githubactions"}, TierExploited},
		{"versionless has no tier", model.VulnerabilityRow{Malicious: true, VersionResolution: "unpinned", Ecosystem: "npm"}, TierNone},
		{"self has no tier", model.VulnerabilityRow{Exploited: true, DependencyKind: "self"}, TierNone},
		{"closed has no tier", model.VulnerabilityRow{Exploited: true, ResolvedAt: at("2026-03-01T00:00:00Z")}, TierNone},
		{"withdrawn has no tier", model.VulnerabilityRow{Malicious: true, WithdrawnAt: at("2026-03-01T00:00:00Z")}, TierNone},
	}
	for _, c := range cases {
		if got := TierOf(&c.v); got != c.want {
			t.Errorf("%s: tier %q, want %q", c.name, got, c.want)
		}
	}
	if len(Tiers) != 5 {
		t.Fatalf("Tiers lists %d tiers, want the five of the rule", len(Tiers))
	}
	for i, want := range []Tier{TierMalware, TierExploited, TierLikely, TierFixPublished, TierNoFixPublished} {
		if Tiers[i] != want {
			t.Errorf("Tiers[%d] = %q, want %q (the rule's order)", i, Tiers[i], want)
		}
	}
}
