// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package model

import "testing"

// TestEmailKey (0.30.5): the one in-memory key of "these two addresses are
// the same address": outer space trimmed, letters lower-cased. It changes
// nothing inside the address but the case of its letters.
func TestEmailKey(t *testing.T) {
	for _, tc := range []struct{ name, in, want string }{
		{"already a key", "dev@example.com", "dev@example.com"},
		{"upper case", "Dev@Example.COM", "dev@example.com"},
		{"outer spaces", "  dev@example.com \t", "dev@example.com"},
		{"outer newline", "dev@example.com\n", "dev@example.com"},
		{"outer space and case", " DEV@EXAMPLE.COM ", "dev@example.com"},
		{"empty", "", ""},
		{"only space", " \t\n", ""},
		// Inner space is part of the address as git recorded it: kept.
		{"inner spaces", "m - @ - Halle.us", "m - @ - halle.us"},
		{"inner tab", "a\tB@x", "a\tb@x"},
		// Not an address at all: the key is still only its folded text.
		{"no at sign", "Some Name", "some name"},
		// Letters outside ASCII fold too (Unicode simple lower case).
		{"latin-1", "JOSÉ.NUÑEZ@Example.com", "josé.nuñez@example.com"},
		{"cyrillic", "ИВАН@Пример.RU", "иван@пример.ru"},
		{"greek", "ΑΛΦΑ@example.gr", "αλφα@example.gr"},
		{"non-letters kept", "a+b_c-1.2@x-y.z", "a+b_c-1.2@x-y.z"},
		{"quotes are not trimmed", `"Dev@Example.com"`, `"dev@example.com"`},
	} {
		if got := EmailKey(tc.in); got != tc.want {
			t.Errorf("%s: EmailKey(%q) = %q, want %q", tc.name, tc.in, got, tc.want)
		}
	}
}

// TestEmailKeyIsIdempotent: a key is its own key, so a set keyed by it can
// be asked with a key or with a spelling.
func TestEmailKeyIsIdempotent(t *testing.T) {
	for _, in := range []string{"", " A@B.c ", "JOSÉ@x.es", "ИВАН@x.ru", "m - @ - Halle.us", "İstanbul@x.tr", "STRASSE@x.de", "ΟΔΟΣ@x.gr"} {
		once := EmailKey(in)
		if twice := EmailKey(once); twice != once {
			t.Errorf("EmailKey(EmailKey(%q)) = %q, want %q", in, twice, once)
		}
	}
}

// TestEmailKeyJoinsCaseVariantsAndNothingElse: two spellings that differ
// only in letter case or outer space share a key; two that differ in
// anything else do not.
func TestEmailKeyJoinsCaseVariantsAndNothingElse(t *testing.T) {
	same := [][2]string{
		{"dev@example.com", "DEV@EXAMPLE.COM"},
		{"dev@example.com", " Dev@Example.com "},
		{"josé@example.com", "JOSÉ@EXAMPLE.COM"},
		{"иван@example.ru", "ИВАН@EXAMPLE.RU"},
	}
	for _, p := range same {
		if EmailKey(p[0]) != EmailKey(p[1]) {
			t.Errorf("%q and %q must share a key: %q != %q", p[0], p[1], EmailKey(p[0]), EmailKey(p[1]))
		}
	}
	different := [][2]string{
		{"dev@example.com", "dev@example.org"},
		{"dev@example.com", "d ev@example.com"},
		{"dev@example.com", "dev+x@example.com"},
		{"jose@example.com", "josé@example.com"},
		{"dev@example.com", `"dev@example.com"`},
	}
	for _, p := range different {
		if EmailKey(p[0]) == EmailKey(p[1]) {
			t.Errorf("%q and %q must NOT share a key (both give %q)", p[0], p[1], EmailKey(p[0]))
		}
	}
}
