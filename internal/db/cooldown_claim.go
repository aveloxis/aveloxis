// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// cooldownClaim describes one of the contributor sweeps' claims: the rows
// whose due column is NULL (never done) or older than a jittered cooldown,
// never-done first, then oldest, at most a limit. Breadth, the activity
// check and the history backfill claim this way.
//
// Parameters of the rendered SQL: $1 the limit, $2 the cooldown (an
// interval), $3 the jitter fraction (BreadthCooldownJitterFrac). A caller's
// where may use further parameters ($4 on).
type cooldownClaim struct {
	// innerCols is each branch's select list, every expression aliased;
	// outerCols names those aliases for the final select.
	innerCols, outerCols string
	// where is the claim's own filter, without the due predicate.
	where string
	// col is the due column. It must have an index declared
	// (col ASC NULLS FIRST), which both branches walk in order.
	col string
}

// cooldownClaimSQL renders c (0.30.4, worklist §20 item 7).
//
// Until 0.30.4 each claim was one statement filtering
// `col IS NULL OR col < NOW() - jittered cooldown`. The jitter is random()
// per row, so the filter was not an index condition: the ordered index scan
// read rows until it had the limit, and once a sweep had caught up (fewer
// due rows than the limit) it read the WHOLE index. Production, 2026-12-20:
// the breadth claim read 3.37 million rows for 2,905 (8.9 s, every 20
// minutes); the activity and history claims took about 5% of all statement
// time in pg_stat_statements since 2026-11-05.
//
// The rendered statement is the same set in the same order. It is the union
// of two disjoint branches, each an ordered index scan with an index
// condition: the NULL rows (`col IS NULL`), and the rows older than the
// shortest cooldown the jitter can draw (`col < NOW() - $2 * (1 - $3)`,
// a necessary condition of the jittered filter, which still applies to each
// row). Each branch is limited, and the final ORDER BY ... LIMIT merges them
// in index order (NULLS FIRST). The merge opens both branches, so the due
// branch is always read up to its first row, even when the NULL rows alone
// fill the limit. That costs nothing where the first due row qualifies at
// once (breadth, the activity check), but the history claim's priority pass
// filters a class the index does not hold: with at least a limit of
// never-backfilled active contributors waiting, it walks the due branch to
// its first active row (about 3 s on production, where 0.30.3 stopped inside
// the NULL rows). DECLINED in review round 2 of 0.30.4 (R2B1): that state was
// absent on production (10 contributors passed the priority branch's NULL
// filters on 2026-12-20, below its limit of 100; the count rises as the
// activity check classifies new contributors), and the partial index on the
// active classes (worklist §20) removes the walk for both shapes.
//
// Measured for the breadth claim on production with production's settings:
// 564 ms instead of 8,947 ms, 107 thousand buffers instead of 3.34 million,
// the same number of rows.
func cooldownClaimSQL(c cooldownClaim) string {
	return `
		SELECT ` + c.outerCols + ` FROM (
			(SELECT ` + c.innerCols + `, ` + c.col + ` AS claim_due
			 FROM aveloxis_data.contributors
			 WHERE ` + c.where + `
			   AND ` + c.col + ` IS NULL
			 ORDER BY ` + c.col + ` ASC NULLS FIRST
			 LIMIT $1)
			UNION ALL
			(SELECT ` + c.innerCols + `, ` + c.col + ` AS claim_due
			 FROM aveloxis_data.contributors
			 WHERE ` + c.where + `
			   AND ` + c.col + ` < NOW() - ($2::interval * (1.0 - $3::float8))
			   AND ` + c.col + ` < NOW() - ($2::interval * (1.0 - $3::float8 + random() * 2.0 * $3::float8))
			 ORDER BY ` + c.col + ` ASC NULLS FIRST
			 LIMIT $1)
		) claim
		ORDER BY claim_due ASC NULLS FIRST
		LIMIT $1`
}
