// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package advisory

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sort"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// SourceOSV is OSV as an advisory's source of record, as the findings have
// always spelled it.
const SourceOSV = "osv.dev"

// StoreForm is a fetched record in the form the store keeps.
func StoreForm(r *Record, source string) (model.AdvisoryRecord, error) {
	severity, score, vector := SeverityOf(r)
	out := model.AdvisoryRecord{
		VulnID: r.ID, Full: true, Source: source,
		CVEID: CVE(r.Aliases), Severity: severity, CVSSScore: score, CVSSVector: vector,
		Summary: r.Summary, Details: r.Details, Aliases: r.Aliases,
		PublishedAt: timePtr(r.PublishedAt()), ModifiedAt: timePtr(r.ModifiedAt()), WithdrawnAt: timePtr(r.WithdrawnAt()),
		DecoderFormat: DecoderFormat,
	}
	if len(r.References) > 0 {
		refs, err := json.Marshal(r.References)
		if err != nil {
			return out, err
		}
		out.ReferencesJSON = refs
	}
	for _, a := range r.Affected {
		ranges, err := json.Marshal(nonNilRanges(a.Ranges))
		if err != nil {
			return out, err
		}
		versions, err := json.Marshal(nonNilStrings(a.Versions))
		if err != nil {
			return out, err
		}
		key, _ := pkgid.KeyOfOSVPackage(a.Package.Ecosystem, a.Package.Name)
		out.Affected = append(out.Affected, model.AdvisoryAffected{
			Ecosystem: a.Package.Ecosystem, Name: a.Package.Name, Purl: a.Package.Purl,
			PackageKey: key, RangesJSON: ranges, VersionsJSON: versions,
		})
	}
	out.AffectedDigest = AffectedDigest(r.Affected)
	return out, nil
}

// Stub is the store form of an advisory known by its identifier alone.
func Stub(id string) model.AdvisoryRecord { return model.AdvisoryRecord{VulnID: id} }

// canonicalEntry is one affected entry as the holder lookup and the matcher
// read it, in a form that does not depend on the order a source lists
// entries, ranges or versions in (a range's events keep their order:
// AffectedDigest).
type canonicalEntry struct {
	Key      string           `json:"k"`
	Name     string           `json:"n"`
	Ranges   []canonicalRange `json:"r"`
	Versions []string         `json:"v"`
}

type canonicalRange struct {
	Type   string   `json:"t"`
	Repo   string   `json:"p"`
	Events []string `json:"e"`
}

// AffectedDigest is the digest of a record's affected entries in canonical
// form: only the entries a repository can hold by key, each with its
// package, ranges, events and enumerated versions. Entries, the ranges of an
// entry and the enumerated versions are sorted; the events of a range keep
// the record's order. Two records with one digest match the same
// repositories at the same versions, so a re-import that only reorders
// entries, ranges or versions, or that changes a summary, a severity or a
// distribution's entry, yields the same digest. A record with no keyed entry
// has the digest "".
//
// Event order is kept because Aveloxis's own readers depend on it
// (0.29.332, whole-branch review round 16; this replaces a comment that
// declined Copilot's review of 0.29.330 on PR #264 on the premise that every
// reader sorts the events, which is false):
//
//   - actionRefAffected (internal/collector/analysis_actions.go), which
//     matches a GitHub Actions ref on this side, reads a range's events in
//     array order and keeps the LAST introduced and the LAST fixed. A range
//     [introduced 0, fixed 2.0.0, introduced 3.0.0, fixed 3.1.0] does not
//     match v1.0.0; the same events with the two pairs swapped do.
//   - VersionRange (severity.go), the fixed and introduced versions a
//     finding carries, takes the first of each in the record's order.
//
// A spurious re-link costs a handful of OSV.dev requests for each repository
// that holds the package (thousands for a widely held action); a skipped one leaves
// wrong findings until the repository's next scan. The order of entries and
// of ranges changes no match: actionRefAffected answers true when ANY range
// of any entry matches. (VersionRange's first-listed answer does read the
// order of ranges and entries too; it is a finding's display field, not a
// match, and the next scan rewrites it.) Versions are an enumerated set.
func AffectedDigest(affected []Affected) string {
	var entries []canonicalEntry
	for _, a := range affected {
		key, ok := pkgid.KeyOfOSVPackage(a.Package.Ecosystem, a.Package.Name)
		if !ok {
			continue
		}
		e := canonicalEntry{Key: key, Name: a.Package.Name, Versions: append([]string(nil), a.Versions...)}
		sort.Strings(e.Versions)
		for _, r := range a.Ranges {
			cr := canonicalRange{Type: r.Type, Repo: r.Repo}
			for _, ev := range r.Events {
				// One letter per kind keeps "introduced 1.0" and "fixed 1.0"
				// apart; an event with none of the four says nothing.
				switch {
				case ev.Introduced != "":
					cr.Events = append(cr.Events, "i"+ev.Introduced)
				case ev.Fixed != "":
					cr.Events = append(cr.Events, "f"+ev.Fixed)
				case ev.LastAffected != "":
					cr.Events = append(cr.Events, "l"+ev.LastAffected)
				case ev.Limit != "":
					cr.Events = append(cr.Events, "m"+ev.Limit)
				}
			}
			// The events keep the record's order (see above): no sort.
			e.Ranges = append(e.Ranges, cr)
		}
		sort.Slice(e.Ranges, func(i, j int) bool { return rangeLess(e.Ranges[i], e.Ranges[j]) })
		entries = append(entries, e)
	}
	if len(entries) == 0 {
		return ""
	}
	// Whole entries are compared by their own serialisation, so that two
	// entries for one package (a record may split a package's ranges over
	// several) sort the same way whatever order they arrived in.
	texts := make([]string, len(entries))
	for i, e := range entries {
		b, _ := json.Marshal(e) // strings and slices of strings: cannot fail
		texts[i] = string(b)
	}
	sort.Strings(texts)
	h := sha256.New()
	for _, t := range texts {
		h.Write([]byte(t))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func rangeLess(a, b canonicalRange) bool {
	if a.Type != b.Type {
		return a.Type < b.Type
	}
	if a.Repo != b.Repo {
		return a.Repo < b.Repo
	}
	for i := 0; i < len(a.Events) && i < len(b.Events); i++ {
		if a.Events[i] != b.Events[i] {
			return a.Events[i] < b.Events[i]
		}
	}
	return len(a.Events) < len(b.Events)
}

func timePtr(t time.Time, ok bool) *time.Time {
	if !ok {
		return nil
	}
	return &t
}

func nonNilRanges(r []Range) []Range {
	if r == nil {
		return []Range{}
	}
	return r
}

func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
