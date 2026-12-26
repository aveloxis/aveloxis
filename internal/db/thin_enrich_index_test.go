// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestThinEnrichIndexPredicateIsTheClaimsFilter (0.30.4): the partial index
// serves the enrichment claims only while its predicate is implied by their
// WHERE, so the predicate the migrate writes (stage 10) must be exactly the
// claims' static filter (thinContributorStaticSQL without its alias), which
// both the GitHub and the GitLab claim hold. An edit to either side alone
// fails here, before the planner quietly stops using the index.
//
// An edit to both sides together fails here too: the predicate the index was
// built with is written out below. A database that has the index keeps that
// predicate whatever the migrate step says afterwards, so the two may only
// change together with a new index name.
func TestThinEnrichIndexPredicateIsTheClaimsFilter(t *testing.T) {
	flat := func(s string) string { return strings.Join(strings.Fields(s), " ") }
	const builtPredicate = "COALESCE(cntrb_deleted, 0) = 0 AND (cntrb_company = '' OR cntrb_company IS NULL) AND (cntrb_location = '' OR cntrb_location IS NULL)"
	if got := flat(strings.ReplaceAll(thinContributorStaticSQL, "c.", "")); got != builtPredicate {
		t.Errorf("the enrichment claims' static filter is %q, want %q, the predicate idx_contributors_thin_enrich_due was built with. %s",
			got, builtPredicate, aChangedPredicateNeedsANewIndexName)
	}
	src := flat(srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func migrateStage10RecentReleases(")))
	want := flat("CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_contributors_thin_enrich_due " +
		"ON aveloxis_data.contributors (cntrb_last_enriched_at ASC NULLS FIRST) " +
		"WHERE " + strings.ReplaceAll(thinContributorStaticSQL, "c.", "") + "`)")
	if !strings.Contains(src, want) {
		t.Fatalf("migrateStage10RecentReleases must build idx_contributors_thin_enrich_due as:\n%s\n%s", want, aChangedPredicateNeedsANewIndexName)
	}
	for name, claim := range map[string]string{"GitHub": thinGitHubClaimSQL, "GitLab": thinGitLabClaimSQL} {
		if !strings.Contains(flat(claim), flat(thinContributorSQL)) {
			t.Errorf("the %s enrichment claim must filter on thinContributorSQL, which holds the index predicate", name)
		}
	}
}
