// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"math/rand/v2"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/pkgid"
)

// incompressibleText is n bytes of text drawn at random from the alphabet,
// whose runes all have one byte length (n is a multiple of it): a value
// PostgreSQL cannot shrink much before it puts it in an index entry.
func incompressibleText(t *testing.T, n int, alphabet string) string {
	t.Helper()
	runes := []rune(alphabet)
	width := len(string(runes[0]))
	if n%width != 0 {
		t.Fatalf("%d bytes is not a whole number of %d-byte characters", n, width)
	}
	var b strings.Builder
	for b.Len() < n {
		b.WriteRune(runes[rand.IntN(len(runes))])
	}
	return b.String()
}

const (
	asciiAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
	// Capitals of two bytes each, which LOWER() rewrites.
	cyrillicCapitals = "АБВГДЕЖЗИЙКЛМНОПРСТУФХЦЧШЩЪЫЬЭЮЯ"
)

// A git author NAME too long for an index entry (the reviewer's case: 12,000
// random bytes; idx_contributors_full_name_lower is a B-tree on
// LOWER(cntrb_full_name)) must not fail the batch: the author is still a
// person known by the address, and the other authors of its chunk are
// written. Before the name was bounded the INSERT failed with SQLSTATE
// 54000, the chunk rolled back, and the repository's staged processing
// stopped at its contributors at every replay.
func TestAGitAuthorNameTooLongForAnIndexDoesNotFailTheBatch(t *testing.T) {
	f := newGitAuthorFixture(t, "gapoison")
	const reviewerPoisonBytes = 12_000
	poison, mate := f.address("poison"), f.address("mate")
	tally := f.ensure(
		GitAuthor{Email: poison, FullName: incompressibleText(t, reviewerPoisonBytes, asciiAlphabet)},
		GitAuthor{Email: mate, FullName: f.tag + " Mate"})
	if want := (GitAuthorTally{Ensured: 2, NamesTooLong: 1}); tally != want {
		t.Errorf("tally %+v, want %+v", tally, want)
	}
	if got := pathsText(t, f.store, `SELECT cntrb_login || '|' || cntrb_full_name FROM aveloxis_data.contributors WHERE cntrb_email = $1`, poison); got != "|" {
		t.Errorf("the author with the over-long name is stored as %q, want a row with no login and no name", got)
	}
	if got := pathsText(t, f.store, `SELECT cntrb_full_name FROM aveloxis_data.contributors WHERE cntrb_email = $1`, mate); got != f.tag+" Mate" {
		t.Errorf("the chunk-mate's name is %q, want it written", got)
	}
}

// The bound is derived, not chosen: the largest B-tree entry of the default
// page, less the entry's overhead, divided by the most LOWER() can lengthen
// a text (the index is on LOWER(cntrb_full_name)).
func TestTheGitAuthorNameBoundIsDerivedFromTheIndexEntryLimit(t *testing.T) {
	const btreeEntryLimit = 2704 // PostgreSQL: "exceeds btree version 4 maximum 2704" on the default 8 kB page
	if pkgid.MaxNameBytes != btreeEntryLimit {
		t.Fatalf("pkgid.MaxNameBytes = %d, want the B-tree entry limit %d the name bound is derived from", pkgid.MaxNameBytes, btreeEntryLimit)
	}
	if got, want := MaxGitAuthorNameBytes, (btreeEntryLimit-btreeEntryOverheadBytes)/lowerCaseMaxGrowth; got != want {
		t.Errorf("MaxGitAuthorNameBytes = %d, want %d", got, want)
	}
	if MaxGitAuthorNameBytes*lowerCaseMaxGrowth+btreeEntryOverheadBytes > btreeEntryLimit {
		t.Errorf("a name of %d bytes that LOWER() lengthens %d times does not fit an entry of %d bytes", MaxGitAuthorNameBytes, lowerCaseMaxGrowth, btreeEntryLimit)
	}
	// The growth the bound allows for, on characters that do grow: two
	// bytes to three in Go's simple mapping, which is PostgreSQL's too.
	for _, r := range "ȺȾ" {
		up, low := len(string(r)), len(strings.ToLower(string(r)))
		if low <= up || low > up*lowerCaseMaxGrowth {
			t.Errorf("%U is %d bytes and %d lower-cased: want it to grow, and by no more than %d times", r, up, low, lowerCaseMaxGrowth)
		}
	}
}

// A name exactly at the bound is stored, in the worst case for the index (a
// text that does not compress), with one-byte characters and with two-byte
// capitals that LOWER() rewrites. A name one character over the bound
// leaves cntrb_full_name empty and the row is still made.
func TestAGitAuthorNameAtTheBoundIsStoredAndOneOverItIsLeftOut(t *testing.T) {
	f := newGitAuthorFixture(t, "gabound")
	atASCII := incompressibleText(t, MaxGitAuthorNameBytes, asciiAlphabet)
	atCyrillic := incompressibleText(t, MaxGitAuthorNameBytes, cyrillicCapitals)
	overASCII := incompressibleText(t, MaxGitAuthorNameBytes, asciiAlphabet) + "x"
	overCyrillic := incompressibleText(t, MaxGitAuthorNameBytes, cyrillicCapitals) + "Ж"
	cases := []struct{ local, name, want string }{
		{"at-ascii", atASCII, atASCII},
		{"at-cyrillic", atCyrillic, atCyrillic},
		{"over-ascii", overASCII, ""},
		{"over-cyrillic", overCyrillic, ""},
	}
	var batch []GitAuthor
	for _, c := range cases {
		batch = append(batch, GitAuthor{Email: f.address(c.local), FullName: c.name})
	}
	if want := (GitAuthorTally{Ensured: len(cases), NamesTooLong: 2}); f.ensure(batch...) != want {
		t.Errorf("the tally is not %+v", want)
	}
	for _, c := range cases {
		got := pathsText(t, f.store, `SELECT cntrb_login || '|' || cntrb_full_name FROM aveloxis_data.contributors WHERE cntrb_email = $1`, f.address(c.local))
		if got != "|"+c.want {
			t.Errorf("%s: a name of %d bytes is stored as %d bytes (row %q...), want %d bytes and an empty login",
				c.local, len(c.name), len(got)-1, got[:min(len(got), 24)], len(c.want))
		}
	}
}

// The addresses come back in the order their locks are taken: never a
// smaller lock key after a larger one. Two sessions that share addresses
// then take the shared locks in one order. The input is put in the
// opposite order first, with the keys computed here by the writer's own
// function.
func TestUsableGitAuthorsComeInLockOrder(t *testing.T) {
	const addresses = 64
	in := make([]GitAuthor, addresses)
	for i := range in {
		in[i] = GitAuthor{Email: "lock-order-" + strings.Repeat("k", i+1) + "@example.org"}
	}
	sort.Slice(in, func(i, j int) bool {
		return emailContributorLockObj(in[i].Email) > emailContributorLockObj(in[j].Email)
	})
	if emailContributorLockObj(in[0].Email) <= emailContributorLockObj(in[addresses-1].Email) {
		t.Fatal("fixture: the input's lock keys are not in decreasing order")
	}
	out, unusable, tooLong := usableGitAuthors(in)
	if len(out) != addresses || unusable != 0 || tooLong != 0 {
		t.Fatalf("%d usable, %d unusable, %d names too long; want all %d usable", len(out), unusable, tooLong, addresses)
	}
	for i := 1; i < len(out); i++ {
		if prev, next := emailContributorLockObj(out[i-1].Email), emailContributorLockObj(out[i].Email); prev > next {
			t.Fatalf("address %d has lock key %d after %d: the locks are not taken in one order", i, next, prev)
		}
	}
}
