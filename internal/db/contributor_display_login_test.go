// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"regexp"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// matviewLoginSites is how many places matviews.sql labels an action with
// its contributor's login: nine arms in explorer_contributor_actions, six in
// explorer_new_contributors and nine in explorer_contributor_recent_actions.
// A new arm raises it; the scan fails below it, so that a rewrite the scan
// can no longer read is not a pass.
const matviewLoginSites = 9 + 6 + 9

// matviewLoginLabelSQL is the text matviews.sql carries at each login label,
// for the name the arm gives the contributors table (the owner's text is
// over c, and an arm that joins the table unaliased names it in full):
// the owner's display login, and NULL when no contributor row was joined
// (cntrb_id is the primary key, so it is NULL only then). The views reach
// contributors through outer joins, and a commit with no resolved author
// kept a NULL login when they read cntrb_login alone; it still does.
func matviewLoginLabelSQL(qualifier string) string {
	owner := contributorDisplayLoginSQL
	if qualifier != "c" {
		owner = strings.ReplaceAll(owner, "c.", qualifier+".")
	}
	return `CASE WHEN ` + qualifier + `.cntrb_id IS NOT NULL THEN ` + owner + ` END`
}

var (
	asLoginRe      = regexp.MustCompile(`\bAS login\b`)
	loginColumnsRe = regexp.MustCompile(`\b(cntrb_login|gh_login|gl_username)\b`)
)

// matviews.sql is plain SQL, so it cannot call contributorDisplayLoginSQL:
// every site writes the expression out. This is what keeps those copies the
// owner's text (SR-17): each "AS login" in the file is exactly the owner's
// rendering for the name the arm gives the contributors table, and outside
// those and the GROUP BY lists that carry their columns the file reads none
// of the three login columns, so that no arm labels with cntrb_login alone
// again and none spells a fallback of its own. Comments are stripped first.
func TestMatviewsSpellTheDisplayLoginAsItsOwnerDoes(t *testing.T) {
	sql := srctest.NormalizeWS(srctest.StripSQLComments(matviewsSQL))
	rest, owned := sql, 0
	for _, qualifier := range []string{"contributors", "c"} {
		site := srctest.NormalizeWS(matviewLoginLabelSQL(qualifier)) + " AS login"
		n := strings.Count(rest, site)
		if n == 0 {
			t.Errorf("no arm of matviews.sql labels with the display login of %q: the scan or the file changed", qualifier)
		}
		owned += n
		rest = strings.ReplaceAll(rest, site, "")
		// A commit arm collapses a commit's file rows with GROUP BY, which
		// must name the columns the expression reads.
		rest = strings.ReplaceAll(rest, qualifier+".cntrb_id, "+qualifier+".cntrb_login, "+qualifier+".gh_login, "+qualifier+".gl_username", "")
	}
	srctest.MinCount(t, "login labels of matviews.sql spelled as the owner spells them", owned, matviewLoginSites)
	if stray := len(asLoginRe.FindAllString(rest, -1)); stray != 0 {
		t.Errorf("%d \"AS login\" projection(s) in matviews.sql are not matviewLoginLabelSQL's text (contributorDisplayLoginSQL inside the no-row CASE): a label is the display login, written exactly as its owner renders it", stray)
	}
	for _, loc := range loginColumnsRe.FindAllStringIndex(rest, -1) {
		from, to := max(loc[0]-80, 0), min(loc[1]+40, len(rest))
		t.Errorf("matviews.sql reads a login column outside the display login: ...%s...", rest[from:to])
	}
}
