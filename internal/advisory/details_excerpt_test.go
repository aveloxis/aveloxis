// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package advisory

import (
	"strings"
	"testing"
	"unicode/utf8"
)

// The excerpt never splits a character (Copilot's review of PR #264). The
// byte cut at 2,000 left half a character before the suffix: invalid UTF-8,
// which the database tracer scrubs on the way in (so the stored copy ended
// in U+FFFD and no longer equalled the excerpt the copy check computes) and
// which the finding list handed to its clients as it was.
func TestTheDetailsExcerptNeverSplitsACharacter(t *testing.T) {
	for _, ch := range []string{"é", "€", "😀"} { // two, three and four bytes
		for lead := DetailsExcerptBytes - len(ch) + 1; lead < DetailsExcerptBytes; lead++ {
			// The character straddles byte 2,000: it starts before the cut
			// and ends after it.
			full := strings.Repeat("a", lead) + ch + "tail"
			got := DetailsExcerpt(full)
			if !utf8.ValidString(got) {
				t.Fatalf("%d bytes then %q: the excerpt is not valid UTF-8 (ends %q)", lead, ch, got[len(got)-6:])
			}
			if want := strings.Repeat("a", lead) + "..."; got != want {
				t.Errorf("%d bytes then %q: excerpt of %d bytes ending %q; want the cut moved back to the character's start (%d bytes and the suffix)",
					lead, ch, len(got), got[max(0, len(got)-6):], lead)
			}
		}
		// A character that ends exactly at byte 2,000 is kept whole.
		full := strings.Repeat("a", DetailsExcerptBytes-len(ch)) + ch + "tail"
		if want := full[:DetailsExcerptBytes] + "..."; DetailsExcerpt(full) != want {
			t.Errorf("%q ending at byte 2,000 was not kept whole", ch)
		}
	}
	// Short texts and a text of exactly 2,000 bytes are whole; ASCII past
	// the cut is cut at 2,000 as always.
	for _, s := range []string{"", "short", strings.Repeat("é", DetailsExcerptBytes/2)} {
		if got := DetailsExcerpt(s); got != s {
			t.Errorf("a %d-byte text was cut", len(s))
		}
	}
	if got := DetailsExcerpt(strings.Repeat("x", 2500)); got != strings.Repeat("x", 2000)+"..." {
		t.Errorf("an ASCII text was cut at %d bytes, want 2,000", len(got)-3)
	}
	// Invalid input (a byte sequence the tracer has not seen yet) still
	// gives at most 2,000 bytes and the suffix, never an empty excerpt.
	for _, bad := range []string{
		strings.Repeat("\x80", 2500),
		// A character start further back than any character is long: the
		// run of continuation bytes is not a character, and the cut stays.
		strings.Repeat("a", DetailsExcerptBytes-10) + strings.Repeat("\x80", 20),
	} {
		if got := DetailsExcerpt(bad); len(got) != DetailsExcerptBytes+3 {
			t.Errorf("a text with continuation bytes at the cut gave an excerpt of %d bytes, want 2,000 and the suffix", len(got))
		}
	}
}
