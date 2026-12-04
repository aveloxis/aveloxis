// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package model

import "time"

// The fill states of a stored advisory: where its content came from.
const (
	// AdvisorySeeded: filled by the migrate from the copies once kept on
	// every finding.
	AdvisorySeeded = "seeded"
	// AdvisoryStub: the identifier alone; the detail could not be fetched.
	AdvisoryStub = "stub"
	// AdvisoryFull: a fetched record.
	AdvisoryFull = "full"
	// AdvisoryUpstreamGone: the source answered not-found on separate days.
	AdvisoryUpstreamGone = "upstream_gone"
)

// AdvisoryRecord is an advisory in the form the store keeps: the displayed
// values, the times, and the affected entries. internal/advisory builds it
// from a fetched record; a record with Full unset is a stub (the identifier
// alone), which the store inserts when the advisory is absent and never
// lets replace anything.
type AdvisoryRecord struct {
	VulnID string
	Full   bool
	// Source is the advisory's source of record ("osv.dev").
	Source         string
	CVEID          string
	Severity       string
	CVSSScore      float64
	CVSSVector     string
	Summary        string
	Details        string
	ReferencesJSON []byte
	// Aliases are in the record's order.
	Aliases     []string
	PublishedAt *time.Time
	ModifiedAt  *time.Time
	WithdrawnAt *time.Time
	// DecoderFormat is the version of the decoder that read the record.
	DecoderFormat int
	Affected      []AdvisoryAffected
	// AffectedDigest is the digest of the affected entries in the canonical
	// form the matcher reads. Two records with the same digest need no
	// re-match of their holders.
	AffectedDigest string
}

// AdvisoryAffected is one affected entry of a fetched record, whole.
type AdvisoryAffected struct {
	// Ecosystem, Name and Purl are as the source writes them.
	Ecosystem string
	Name      string
	Purl      string
	// PackageKey is the key the inventory, the lockfile rows and the
	// findings carry for the package; "" when no repository can hold it by
	// key (a distribution's package, a git range).
	PackageKey string
	// RangesJSON and VersionsJSON are JSON arrays: every range with its
	// type, repository and events, and the versions enumerated as affected.
	RangesJSON   []byte
	VersionsJSON []byte
}

// AdvisoryState is what a writer reads of a stored advisory before deciding
// whether to send it a record.
type AdvisoryState struct {
	FillState     string
	ModifiedAt    *time.Time
	DecoderFormat int
	// NotFoundPending: the source has answered not-found for it once, or it
	// is upstream-gone. An answer that names it clears that.
	NotFoundPending bool
	// WithdrawnAt is when the source withdrew the advisory, nil when it
	// stands; FetchedAt when a fetched record was last stored for it, nil
	// when none ever was (0.29.241). Both are database times.
	WithdrawnAt *time.Time
	FetchedAt   *time.Time
	// InBackoff: a fetch of it failed and its retry time has not come
	// (0.29.246).
	InBackoff bool
}

// The states of a CVE record the store keeps.
const (
	CVEStatePublished = "PUBLISHED"
	CVEStateRejected  = "REJECTED"
)

// ExploitScore is one line of an exploit-probability file: the source's own
// identifier (a CVE), its score and its percentile, both from 0 to 1.
type ExploitScore struct {
	SourceID   string
	Score      float64
	Percentile float64
}

// CVERecordState is what the store keeps of a CVE record: its state.
type CVERecordState struct {
	CVEID string
	State string
}
