// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/advisory"
)

// A details copy cut in the middle of a character is the copy, not a
// difference (Copilot's review of PR #264). Scans before the excerpt moved
// its cut to a character's start wrote the first 2,000 bytes; the tracer
// scrubbed the half character to U+FFFD. The check compared that with the
// excerpt of the advisory's text, which still held the half character, and
// FAILED every such finding. It accepts the new cut and the old one as
// stored, and still fails a copy that says something else.
func TestTheCopyCheckAcceptsBothCutsOfTheDetails(t *testing.T) {
	for _, ch := range []string{"é", "€", "😀"} {
		full := strings.Repeat("a", advisory.DetailsExcerptBytes-1) + ch + " and more text"
		now := advisoryForm{Details: full}
		oldStored := SafeUTF8(full[:advisory.DetailsExcerptBytes] + "...") // what the tracer wrote
		newStored := advisory.DetailsExcerpt(full)
		for name, copied := range map[string]string{"the old cut, scrubbed": oldStored, "the new cut": newStored, "the whole text": full} {
			c := findingCopy{VulnID: "GHSA-x", advisoryForm: advisoryForm{Details: copied}}
			if got := classifyFindingCopy(c, &now, nil)["details"]; got != CopyEqual {
				t.Errorf("%q: %s is %s, want equal", ch, name, got)
			}
			// The same through the history: an earlier form of the advisory
			// explains a copy cut either way.
			if got := classifyFindingCopy(c, &advisoryForm{Details: "rewritten"}, []advisoryForm{now})["details"]; got != CopyExplained {
				t.Errorf("%q: %s against an earlier form is %s, want explained", ch, name, got)
			}
		}
		for name, copied := range map[string]string{
			"other text":                strings.Repeat("b", advisory.DetailsExcerptBytes) + "...",
			"the old cut, not scrubbed": full[:advisory.DetailsExcerptBytes-1] + "��...", // one replacement too many
			"a shorter cut":             full[:advisory.DetailsExcerptBytes-2] + "...",
		} {
			c := findingCopy{VulnID: "GHSA-x", advisoryForm: advisoryForm{Details: copied}}
			if got := classifyFindingCopy(c, &now, nil)["details"]; got != CopyFail {
				t.Errorf("%q: %s is %s, want fail", ch, name, got)
			}
		}
	}
}
