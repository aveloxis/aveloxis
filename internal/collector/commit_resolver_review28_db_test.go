// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"strings"
	"testing"
)

// Review 28, F6. The commit resolver's alias write for a row a merge
// soft-deleted writes nothing, counts it in the run's line, and reports the
// row gone so that no canonical address is written to it either.
func TestTheCommitResolverWritesNoAliasForAMergedAwayRow(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	dead := f.row(t, f.tag+"-merged", f.tag+"-merged@example.org", 1)
	res := &ResolveResult{}
	if f.resolver.writeAlias(ctx, dead, f.tag+"-commit@example.org", res) {
		t.Errorf("writeAlias reported a soft-deleted row live")
	}
	if res.AliasesOnMergedRows != 1 || res.AliasesCreated != 0 {
		t.Errorf("aliases on merged rows %d, created %d; want 1 and 0", res.AliasesOnMergedRows, res.AliasesCreated)
	}
	if strings.Contains(f.logs.String(), "failed to create alias") {
		t.Errorf("the refusal was logged as a failure:\n%s", f.logs.String())
	}
	f.resolver.aliasForRow(ctx, dead, f.tag+"-commit2@example.org", res)
	var canonical *string
	if err := f.pool.QueryRow(ctx, `SELECT NULLIF(cntrb_canonical, '') FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, dead).Scan(&canonical); err != nil {
		t.Fatal(err)
	}
	if canonical != nil {
		t.Errorf("a canonical address %q was written onto the soft-deleted row", *canonical)
	}
}
