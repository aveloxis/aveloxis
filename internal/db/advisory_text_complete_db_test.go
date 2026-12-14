// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"testing"
)

// text_complete says the text is a fetched record's. An advisory the source
// no longer serves (upstream_gone) keeps the text it had, so its answer is
// the state it was entered from: a full record's text stays whole (VA-4,
// round 1 of the chunk-2 review: every upstream_gone row read false), a
// seeded copy or a stub's does not, and a row with no state recorded is not
// known to be whole.
func TestTextCompleteReadsTheStateAGoneAdvisoryCameFrom(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	clean := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'TXTC-%'`)
	}
	clean()
	t.Cleanup(clean)
	for _, tc := range []struct {
		id, state string
		from      any
		want      bool
	}{
		{"TXTC-FULL", "full", nil, true},
		{"TXTC-SEEDED", "seeded", nil, false},
		{"TXTC-STUB", "stub", nil, false},
		{"TXTC-GONE-FULL", "upstream_gone", "full", true},
		{"TXTC-GONE-SEEDED", "upstream_gone", "seeded", false},
		{"TXTC-GONE-STUB", "upstream_gone", "stub", false},
		{"TXTC-GONE-UNKNOWN", "upstream_gone", nil, false},
	} {
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, gone_from_state, summary, details)
			VALUES ($1, $2, $3, 'the summary', 'the details')`, tc.id, tc.state, tc.from)
		text, err := store.GetAdvisoryText(ctx, tc.id)
		if err != nil {
			t.Fatalf("%s: %v", tc.id, err)
		}
		if text.TextComplete != tc.want {
			t.Errorf("%s (%s, entered from %v): text_complete %v, want %v", tc.id, tc.state, tc.from, text.TextComplete, tc.want)
		}
		if text.Summary != "the summary" || text.Details != "the details" {
			t.Errorf("%s: the text %q / %q; want it served as stored", tc.id, text.Summary, text.Details)
		}
	}
}
