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
	// (col ASC NULLS FIRST), which both branches walk in order. When the
	// where keeps only some rows and many others sort ahead of them, a
	// branch walks those others first: such a claim needs a partial index of
	// the same order whose predicate its where implies (the history claim's
	// priority pass has one).
	col string
}

// cooldownClaimSQL renders c.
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
// in index order (NULLS FIRST).
//
// The merge opens both branches, so the due branch is always read up to its
// first row, even when the NULL rows alone fill the limit. That is a few
// index entries when the oldest due entries of the index are rows the claim
// takes. Breadth and the activity check take every class. The history
// claim's priority pass takes the active classes only: on the index of every
// class it walked every due row of the other classes that sorts before the
// first due active row, on every claim, whichever branch filled the limit
// (on production about 750 thousand entries, 3.1 to 3.4 s and 803 thousand
// buffers, as often as once a minute). It scans
// idx_contributors_history_active_due instead, a partial index of the active
// classes whose predicate is the pass's own filter (historyActiveClassSQL),
// so its oldest due entry is a due active row. The fallback pass takes the
// other classes on the index of every class; it runs only when the priority
// pass came back short, so the due active rows it steps over are the ones
// that pass left (inside the jitter band, or never claimed).
//
// What a branch still reads beyond its limit is the rows its where drops. A
// pass with fewer claimable never-done rows than its limit reads every NULL
// entry of its index: for the history claim on production (2026-12-22) about
// 1,900 for the priority pass and about 55 thousand for the fallback pass.
//
// Measured for the breadth claim on production with production's settings:
// 564 ms instead of 8,947 ms, 107 thousand buffers instead of 3.34 million,
// the same number of rows.
//
// The history claim's priority pass was measured on a seeded table, not on
// production: production's row counts at one twentieth (168,720
// contributors, of them 37,500 due quiet rows before the first due active
// row and 95 never-backfilled active rows the claim cannot take), a limit
// of 100, PostgreSQL 18. The rows were inserted in random order, so that a
// row's stamp says nothing about where the row lies in the table (the
// planner's correlation for the stamp was 0.003). With the index of the
// active classes the pass read about 200 buffers in 0.14 ms when due rows
// fill the limit, and about 100 buffers when never-backfilled rows fill it;
// without that index it read about 39,700 buffers in 23 ms, and about 39,600
// in 27 ms. The forced generic plan read the same as the custom plan in each
// of the four.
//
// The layout decides the size of these numbers, though not which side wins.
// On the index of every class each due quiet entry the pass steps over costs
// a read of its row, to test the class. In a table filled in the order of the
// stamp those rows lie together, dozens to a buffer; on production each is in
// a buffer of its own (803 thousand buffers for about 750 thousand entries),
// which the random order reproduces. A figure from a table filled in stamp
// order understates the cost without the index many times over.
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
