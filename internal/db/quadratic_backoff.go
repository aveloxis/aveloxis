// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import "time"

// QuadraticBackoff is how long to wait after failures in a row: unit times
// the square of the count, and never more than limit. It is the growing wait
// every retry path of this program uses once a cohort of items keeps
// failing: one unit after the first failure, four after the second, nine
// after the third.
//
// No failure (a count below 1) is no wait, and so is a unit or a limit that
// is not positive. A product that does not fit in a time.Duration is the
// limit: the comparison is made by division, so nothing overflows.
//
// The claim queries that compute the same wait for many rows at once
// (scancode, distribution, the mailing lists, Jira, the advisory tables)
// keep their arithmetic in SQL, where the rows are; this is the Go spelling,
// for a caller that holds one count.
func QuadraticBackoff(failures int, unit, limit time.Duration) time.Duration {
	if failures < 1 || unit <= 0 || limit <= 0 {
		return 0
	}
	n := time.Duration(failures)
	if n > limit/unit {
		return limit // n*unit alone is past the limit
	}
	step := n * unit // at most limit, so it fits
	if n > limit/step {
		return limit // n*step is past the limit
	}
	return n * step
}
