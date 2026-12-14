// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package api

import "testing"

// An identifier PostgreSQL cannot hold is not an advisory's: it is
// answered 404 before the store is asked (review round 7: it reached the
// store, and the store's refusal was a 500 with an ERROR line).
func TestStorableText(t *testing.T) {
	for id, want := range map[string]bool{
		"GHSA-2m57-hf25-phgg": true, "CVE-2026-0001": true, "MAL-2026-1": true, "": true, "é": true,
		"a\x00b": false, "\x00": false, "\xff": false, "ok\xc3": false,
	} {
		if got := storableText(id); got != want {
			t.Errorf("storableText(%q) = %v, want %v", id, got, want)
		}
	}
}
