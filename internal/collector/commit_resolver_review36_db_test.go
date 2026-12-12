// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// Review 36, R36-3. The canonical half of the commit resolver's alias step
// counts a write refused because the row is soft-deleted
// (canonicals_not_written_row_merged), and does not log it as a failure;
// aliasForRow reaches it after a successful alias write.
func TestTheCanonicalWriteCountsARowMergedAway(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	dead := f.row(t, f.tag+"-gone", "", 1)
	res := &ResolveResult{}
	f.resolver.writeCanonical(ctx, dead, f.tag+"-commit@example.org", res)
	if res.CanonicalsOnMergedRows != 1 {
		t.Errorf("CanonicalsOnMergedRows = %d, want 1", res.CanonicalsOnMergedRows)
	}
	if strings.Contains(f.logs.String(), "failed to backfill canonical") {
		t.Errorf("the refusal was logged as a failure:\n%s", f.logs.String())
	}
	body := srctest.PackageFunc(t, "internal/collector", "func (r *CommitResolver) aliasForRow(")
	a, c := strings.Index(body, "r.writeAlias("), strings.Index(body, "r.writeCanonical(ctx, cntrbID, commitEmail, result)")
	if a < 0 || c < a {
		t.Errorf("aliasForRow does not write the canonical through writeCanonical after the alias")
	}
}
