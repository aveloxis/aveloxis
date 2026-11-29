// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package advisory says what an advisory says: the record a source
// publishes, its aliases, the packages and versions it names, its severity
// and its score. It decides nothing about a repository; internal/linking
// does that, and internal/vulnclass says what a stored finding is.
//
// The record type is OSV's published schema (ossf/osv-schema), read whole
// where the matcher or a reader needs it. Before 0.29.237 the decoder lived
// in internal/collector and kept only the introduced and fixed events of a
// range: no last_affected or limit event, no enumerated versions, no
// repository, no times. A store filled from that decoder would have carried
// the omission forward (summary/70, 5.1).
//
// It imports nothing of Aveloxis outside internal/model and internal/pkgid
// (summary/70, section 3), and does no I/O.
package advisory

import "time"

// DecoderFormat is the version of this decoder, stored with every advisory
// filled from a fetched record. A stored record with an older format is
// replaceable whatever its modified time, so a later change of what the
// decoder keeps can force a refill. Raise it when Record or CanonicalAffected
// starts keeping something it did not.
const DecoderFormat = 1

// Record is one advisory as its source publishes it (OSV's schema).
type Record struct {
	ID string `json:"id"`
	// Modified, Published and Withdrawn are RFC 3339 times as sent. Read
	// them through ModifiedAt, PublishedAt and WithdrawnAt: a value that
	// does not parse is "not known", never a reason to refuse the record.
	Modified  string `json:"modified,omitempty"`
	Published string `json:"published,omitempty"`
	Withdrawn string `json:"withdrawn,omitempty"`

	Summary    string      `json:"summary"`
	Details    string      `json:"details"`
	Aliases    []string    `json:"aliases"`
	Severity   []Severity  `json:"severity"`
	Affected   []Affected  `json:"affected"`
	References []Reference `json:"references"`
	// DatabaseSpecific.Severity carries the advisory database's own label
	// (GHSA: CRITICAL/HIGH/MODERATE/LOW), more authoritative than a label
	// derived from the vector when present.
	DatabaseSpecific struct {
		Severity string `json:"severity"`
	} `json:"database_specific"`
}

// Severity is one severity statement: its type (CVSS_V2, CVSS_V3, CVSS_V4)
// and the vector string.
type Severity struct {
	Type  string `json:"type"`
	Score string `json:"score"`
}

// Affected is one affected entry: a package, the ranges of its versions
// that are affected and the versions enumerated as affected.
type Affected struct {
	Package struct {
		Name      string `json:"name"`
		Ecosystem string `json:"ecosystem"`
		Purl      string `json:"purl"`
	} `json:"package"`
	Ranges   []Range  `json:"ranges"`
	Versions []string `json:"versions,omitempty"`
}

// Range is one range of an affected entry. Type is SEMVER, ECOSYSTEM or
// GIT; Repo is set for GIT ranges.
type Range struct {
	Type   string  `json:"type"`
	Repo   string  `json:"repo,omitempty"`
	Events []Event `json:"events"`
}

// Event is one event of a range. The schema allows exactly one of the four
// in an event.
type Event struct {
	Introduced   string `json:"introduced,omitempty"`
	Fixed        string `json:"fixed,omitempty"`
	LastAffected string `json:"last_affected,omitempty"`
	Limit        string `json:"limit,omitempty"`
}

// Reference is one link an advisory carries.
type Reference struct {
	Type string `json:"type"`
	URL  string `json:"url"`
}

// ModifiedAt is when the source last changed the record; ok is false when
// the record carries no time or one that does not parse.
func (r *Record) ModifiedAt() (time.Time, bool) { return parseTime(r.Modified) }

// PublishedAt is when the source first published the record.
func (r *Record) PublishedAt() (time.Time, bool) { return parseTime(r.Published) }

// WithdrawnAt is when the source withdrew the record; ok is false for a
// record that is not withdrawn.
func (r *Record) WithdrawnAt() (time.Time, bool) { return parseTime(r.Withdrawn) }

func parseTime(s string) (time.Time, bool) {
	if s == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}
