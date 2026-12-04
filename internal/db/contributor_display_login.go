// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// contributorDisplayLoginSQL is the login a reader SHOWS for a contributor
// row, over c (the statement names aveloxis_data.contributors c): the first
// non-empty of cntrb_login, gh_login and gl_username, else the empty
// string. It is the one spelling (SR-17); every reader that
// returns or labels a contributor's login goes through it, and
// scripts/contributor_display_login_test.go refuses a second COALESCE over
// these columns and a bare one labelled login. It is a source scan: a
// fallback spelled another way (a CASE, a fallback done in Go) passes it, and
// TestReadersShowTheDisplayLoginOfEveryContributorRow is what catches a
// reader that shows something else. A later
// label that also names the forge instance changes here and nowhere else.
//
// The 8Knot views (matviews.sql) are plain SQL and cannot call this: each of
// their login labels writes this text out, inside a CASE that keeps NULL for
// an action with no contributor row, and
// TestMatviewsSpellTheDisplayLoginAsItsOwnerDoes fails on a label that is
// not this text. A change here therefore changes matviews.sql
// in the same commit, which is a changed view definition (a plain migrate).
//
// Why NULLIF on every column: gh_login and gl_username default to the empty
// string, not NULL, and COALESCE skips only NULL. The spelling this replaces
// tested cntrb_login alone, so a row with an empty cntrb_login, an empty
// gh_login and a GitLab username showed an empty login.
//
// "Empty" is the empty string or NULL, nothing else: no column is trimmed,
// because no writer and no index of these columns trims (the unique index on
// cntrb_login counts a value of spaces as a login). A value of spaces is
// shown as it is stored.
//
// This is for DISPLAY. It decides nothing about identity: a join, a filter
// that selects who is collected, or an ON CONFLICT target names the column
// it means.
const contributorDisplayLoginSQL = `COALESCE(NULLIF(c.cntrb_login, ''), NULLIF(c.gh_login, ''), NULLIF(c.gl_username, ''), '')`
