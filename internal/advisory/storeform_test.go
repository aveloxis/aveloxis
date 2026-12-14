// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package advisory

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

const fullRecord = `{
  "id": "GHSA-aaaa-bbbb-cccc", "modified": "2026-03-04T05:06:07.123456789Z", "published": "2025-01-02T03:04:05Z",
  "withdrawn": "2026-05-01T00:00:00Z",
  "aliases": ["PYSEC-2025-1", "CVE-2025-0001", "CVE-2025-0002"],
  "summary": "s", "details": "d",
  "severity": [{"type": "CVSS_V3", "score": "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H"}],
  "database_specific": {"severity": "MODERATE"},
  "references": [{"type": "WEB", "url": "https://example.invalid/a"}],
  "affected": [
    {"package": {"ecosystem": "PyPI", "name": "Flask_SQLAlchemy", "purl": "pkg:pypi/flask-sqlalchemy"},
     "ranges": [{"type": "ECOSYSTEM", "events": [{"introduced": "0"}, {"fixed": "2.0"}, {"introduced": "3.0"}, {"last_affected": "3.4"}]},
                {"type": "GIT", "repo": "https://example.invalid/r.git", "events": [{"introduced": "0"}, {"limit": "abc"}]}],
     "versions": ["1.1", "1.0"]},
    {"package": {"ecosystem": "Debian:12", "name": "flask"}, "ranges": [{"type": "ECOSYSTEM", "events": [{"introduced": "0"}]}]}
  ]
}`

func decode(t *testing.T, s string) *Record {
	t.Helper()
	var r Record
	if err := json.Unmarshal([]byte(s), &r); err != nil {
		t.Fatal(err)
	}
	return &r
}

// The decoder keeps what makes a version affected, whole (summary/70, 5.1):
// every kind of event, the repository of a git range, the enumerated
// versions, and the record's three times.
func TestStoreFormKeepsTheWholeRecord(t *testing.T) {
	got, err := StoreForm(decode(t, fullRecord), SourceOSV)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Full || got.VulnID != "GHSA-aaaa-bbbb-cccc" || got.Source != "osv.dev" || got.DecoderFormat != DecoderFormat {
		t.Fatalf("header: %+v", got)
	}
	if got.CVEID != "CVE-2025-0001" {
		t.Errorf("CVEID = %q; the first CVE alias in the record's order", got.CVEID)
	}
	if got.Severity != "MEDIUM" || got.CVSSScore != 9.8 {
		t.Errorf("severity %q score %v; the database's label (MODERATE reads MEDIUM) and the computed score", got.Severity, got.CVSSScore)
	}
	if got.ModifiedAt == nil || got.ModifiedAt.Nanosecond() != 123456789 || got.PublishedAt == nil || got.WithdrawnAt == nil {
		t.Errorf("times: modified %v published %v withdrawn %v", got.ModifiedAt, got.PublishedAt, got.WithdrawnAt)
	}
	if strings.Join(got.Aliases, ",") != "PYSEC-2025-1,CVE-2025-0001,CVE-2025-0002" {
		t.Errorf("aliases reordered: %v", got.Aliases)
	}
	if len(got.Affected) != 2 {
		t.Fatalf("affected entries: %d; every entry is stored, keyed or not", len(got.Affected))
	}
	a := got.Affected[0]
	if a.PackageKey != "pypi|flask-sqlalchemy" || a.Name != "Flask_SQLAlchemy" || a.Ecosystem != "PyPI" || a.Purl != "pkg:pypi/flask-sqlalchemy" {
		t.Errorf("entry 0: %+v", a)
	}
	for _, want := range []string{`"last_affected":"3.4"`, `"limit":"abc"`, `"repo":"https://example.invalid/r.git"`, `"type":"GIT"`, `"fixed":"2.0"`} {
		if !strings.Contains(string(a.RangesJSON), want) {
			t.Errorf("ranges lack %s: %s", want, a.RangesJSON)
		}
	}
	if string(a.VersionsJSON) != `["1.1","1.0"]` {
		t.Errorf("versions: %s", a.VersionsJSON)
	}
	if b := got.Affected[1]; b.PackageKey != "" || string(b.VersionsJSON) != "[]" {
		t.Errorf("a distribution's entry has no key and an empty version list, not null: %+v", b)
	}
	if got.AffectedDigest == "" {
		t.Error("a record with a keyed entry has a digest")
	}
}

// A time that does not parse is "not known", never a refusal of the record.
func TestAnUnreadableTimeIsNotKnown(t *testing.T) {
	r := decode(t, `{"id":"X-1","modified":"yesterday","withdrawn":""}`)
	if _, ok := r.ModifiedAt(); ok {
		t.Error("an unparseable modified time read as known")
	}
	if _, ok := r.WithdrawnAt(); ok {
		t.Error("an empty withdrawn time read as withdrawn")
	}
	got, err := StoreForm(r, SourceOSV)
	if err != nil || got.ModifiedAt != nil || got.WithdrawnAt != nil || got.AffectedDigest != "" || got.ReferencesJSON != nil {
		t.Errorf("store form of a bare record: %+v, %v", got, err)
	}
}

func digestOf(t *testing.T, affected string) string {
	t.Helper()
	return AffectedDigest(decode(t, `{"id":"X","affected":`+affected+`}`).Affected)
}

// The re-link trigger (summary/70, 5.5): equal digests owe nothing. A
// re-import with the same entries, ranges and versions in another order is
// equal; so is a change to an entry no repository can hold by key. Each
// range's events keep their order here: reordering them is a change
// (TestAffectedDigestKeepsTheOrderOfARangesEvents).
func TestAffectedDigestIgnoresOrderAndUnkeyedEntries(t *testing.T) {
	base := `[{"package":{"ecosystem":"npm","name":"a"},"ranges":[{"type":"SEMVER","events":[{"introduced":"0"},{"fixed":"1.2.0"}]},{"type":"SEMVER","events":[{"introduced":"2.0.0"},{"fixed":"2.1.0"}]}],"versions":["1.0.0","1.1.0"]},
	          {"package":{"ecosystem":"npm","name":"b"},"ranges":[{"type":"SEMVER","events":[{"introduced":"0"}]}]}]`
	reordered := `[{"package":{"ecosystem":"npm","name":"b"},"ranges":[{"type":"SEMVER","events":[{"introduced":"0"}]}]},
	          {"package":{"ecosystem":"npm","name":"a","purl":"pkg:npm/a"},"versions":["1.1.0","1.0.0"],"ranges":[{"type":"SEMVER","events":[{"introduced":"2.0.0"},{"fixed":"2.1.0"}]},{"type":"SEMVER","events":[{"introduced":"0"},{"fixed":"1.2.0"}]}]},
	          {"package":{"ecosystem":"Debian:12","name":"a"},"ranges":[{"type":"ECOSYSTEM","events":[{"introduced":"0"}]}]}]`
	want := digestOf(t, base)
	if want == "" {
		t.Fatal("no digest for keyed entries")
	}
	if got := digestOf(t, reordered); got != want {
		t.Errorf("the same entries in another order, with a distribution's entry added, changed the digest")
	}
}

// A re-import that only reorders a range's events changes the digest, so it
// owes a re-link (0.29.332, whole-branch review round 16). The order is read:
// actionRefAffected (internal/collector) keeps a range's LAST introduced and
// LAST fixed, so the first range below does not match a GitHub Action pinned
// at v1.0.0 and the second does; VersionRange keeps the FIRST of each, which
// is what a finding records. The probe is the reviewer's.
func TestAffectedDigestKeepsTheOrderOfARangesEvents(t *testing.T) {
	const pairs = `[{"package":{"ecosystem":"GitHub Actions","name":"o/a"},"ranges":[{"type":"ECOSYSTEM","events":[%s]}]}]`
	inOrder := fmt.Sprintf(pairs, `{"introduced":"0"},{"fixed":"2.0.0"},{"introduced":"3.0.0"},{"fixed":"3.1.0"}`)
	swapped := fmt.Sprintf(pairs, `{"introduced":"3.0.0"},{"fixed":"3.1.0"},{"introduced":"0"},{"fixed":"2.0.0"}`)
	// The premise: a reader of this package answers differently.
	fa, ia := VersionRange(decode(t, `{"id":"X","affected":`+inOrder+`}`).Affected, "o/a")
	fb, ib := VersionRange(decode(t, `{"id":"X","affected":`+swapped+`}`).Affected, "o/a")
	if fa == fb && ia == ib {
		t.Fatalf("premise: VersionRange answers %q/%q for both orders", fa, ia)
	}
	a, b := digestOf(t, inOrder), digestOf(t, swapped)
	if a == "" || b == "" {
		t.Fatal("a GitHub Actions entry is keyed and has a digest")
	}
	if a == b {
		t.Error("reordering a range's events kept the digest: the re-import would owe no re-link")
	}
	// A two-event range reordered is a change too: the digest does not judge
	// which reorders a reader would notice.
	if digestOf(t, fmt.Sprintf(pairs, `{"introduced":"0"},{"fixed":"2.0.0"}`)) == digestOf(t, fmt.Sprintf(pairs, `{"fixed":"2.0.0"},{"introduced":"0"}`)) {
		t.Error("reordering a two-event range kept the digest")
	}
	// The same events in the same order, the range moved behind another,
	// keeps it: range order is not read by any match.
	two := `[{"package":{"ecosystem":"GitHub Actions","name":"o/a"},"ranges":[{"type":"ECOSYSTEM","events":[%s]},{"type":"ECOSYSTEM","events":[%s]}]}]`
	r1, r2 := `{"introduced":"0"},{"fixed":"2.0.0"}`, `{"introduced":"3.0.0"},{"fixed":"3.1.0"}`
	if digestOf(t, fmt.Sprintf(two, r1, r2)) != digestOf(t, fmt.Sprintf(two, r2, r1)) {
		t.Error("reordering whole ranges changed the digest")
	}
}

// What the matcher reads changes the digest, one field at a time.
func TestAffectedDigestChangesWithWhatTheMatcherReads(t *testing.T) {
	base := `[{"package":{"ecosystem":"npm","name":"a"},"ranges":[{"type":"SEMVER","events":[{"introduced":"0"},{"fixed":"1.2.0"}]}],"versions":["1.0.0"]}]`
	want := digestOf(t, base)
	for name, changed := range map[string]string{
		"a fixed version moved":          strings.Replace(base, `"fixed":"1.2.0"`, `"fixed":"1.3.0"`, 1),
		"fixed became last_affected":     strings.Replace(base, `"fixed":"1.2.0"`, `"last_affected":"1.2.0"`, 1),
		"fixed became introduced":        strings.Replace(base, `"fixed":"1.2.0"`, `"introduced":"1.2.0"`, 1),
		"a limit added":                  strings.Replace(base, `{"fixed":"1.2.0"}`, `{"fixed":"1.2.0"},{"limit":"2"}`, 1),
		"an enumerated version added":    strings.Replace(base, `["1.0.0"]`, `["1.0.0","1.0.1"]`, 1),
		"the range type changed":         strings.Replace(base, `"SEMVER"`, `"ECOSYSTEM"`, 1),
		"a git repository named":         strings.Replace(base, `"type":"SEMVER"`, `"type":"SEMVER","repo":"https://example.invalid/x"`, 1),
		"another package":                strings.Replace(base, `"name":"a"`, `"name":"c"`, 1),
		"another ecosystem":              strings.Replace(base, `"npm"`, `"PyPI"`, 1),
		"an entry for the package added": `[` + base[1:len(base)-1] + `,{"package":{"ecosystem":"npm","name":"a"},"ranges":[{"type":"SEMVER","events":[{"introduced":"5.0.0"}]}]}]`,
		"every entry removed":            `[]`,
	} {
		if got := digestOf(t, changed); got == want {
			t.Errorf("%s: the digest did not change", name)
		}
	}
	if digestOf(t, `[]`) != "" || digestOf(t, `[{"package":{"ecosystem":"Debian","name":"x"}}]`) != "" {
		t.Error("a record with no keyed entry has the empty digest")
	}
}

// Two entries that differ only in where a boundary between fields falls
// must not collide.
func TestAffectedDigestKeepsFieldsApart(t *testing.T) {
	a := digestOf(t, `[{"package":{"ecosystem":"npm","name":"a"},"versions":["1","2"]}]`)
	b := digestOf(t, `[{"package":{"ecosystem":"npm","name":"a"},"versions":["1\",\"2"]}]`)
	c := digestOf(t, `[{"package":{"ecosystem":"npm","name":"a"},"versions":["1"]},{"package":{"ecosystem":"npm","name":"a"},"versions":["2"]}]`)
	if a == b || a == c || b == c {
		t.Errorf("digests collide: %s %s %s", a, b, c)
	}
}

func TestStubIsTheIdentifierAlone(t *testing.T) {
	if s := Stub("GHSA-x"); s.Full || s.VulnID != "GHSA-x" || s.Source != "" || s.DecoderFormat != 0 {
		t.Errorf("stub: %+v", s)
	}
}
