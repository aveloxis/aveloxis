// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The two read-only measurement queries an operator runs before deploying
// 0.29.284 or any later release over a database that ran an earlier one
// (docs/getting-started/upgrading.md, the 0.29.284 entry; the deploy ladder
// prints them as steps before the stop). They ask, of stored data, what the
// rule of contributor_observed.go would do: keep a later address only for
// the row at the identity's forge user's derived id.
//
// The derived id is identityDerivedIDSQL, the layout's one SQL twin
// (github_uuid.go, SR-17): no second spelling of the derivation exists
// outside it (TestForgeUserIdentityHasOneOwner). The identity row is
// therefore named ci, as the twin reads it. The twin is NULL for a platform
// that is not a forge, so such an identity row counts in neither query, as
// the store keeps no address for one (forgeUser.contributorID).
//
// Each constant is one statement with no double quote, dollar sign,
// backslash, backtick or exclamation mark, so the ladder can print it inside
// psql -xc "..." for a shell to pass unchanged. The upgrade note carries
// the same text (TestTheUpgradeNotesMeasurementQueriesAreTheStoresAndRun
// compares them after whitespace and runs both).
const (
	// observedAddressCandidateSQL is the conditions both queries share: an
	// identity row ci with a forge user number, its live contributor c at
	// that user's derived id, and an address on ci that would be a new,
	// keepable alias of c.
	observedAddressCandidateSQL = `ci.platform_user_id > 0
  AND COALESCE(c.cntrb_deleted, 0) = 0
  AND c.cntrb_id = (` + identityDerivedIDSQL + `)
  AND btrim(COALESCE(ci.email, '')) <> ''
  AND lower(btrim(ci.email)) <> lower(btrim(COALESCE(c.cntrb_email, '')))
  AND lower(btrim(ci.email)) NOT LIKE '%@users.noreply.github.com'
  AND NOT aveloxis_data.is_automation_email(btrim(ci.email))`

	aliasGainMeasurementSQL = `SELECT count(DISTINCT c.cntrb_id) AS contributors_that_would_gain_an_alias,
       count(*) AS identity_rows_with_such_an_address,
       count(DISTINCT c.cntrb_id) FILTER (WHERE btrim(COALESCE(c.cntrb_email, '')) = '') AS of_them_with_no_stored_address,
       count(DISTINCT c.cntrb_id) FILTER (WHERE ci.platform_id = 1) AS of_them_github,
       count(DISTINCT c.cntrb_id) FILTER (WHERE ci.platform_id = 2) AS of_them_gitlab
FROM aveloxis_data.contributor_identities ci
JOIN aveloxis_data.contributors c ON c.cntrb_id = ci.cntrb_id
WHERE ` + observedAddressCandidateSQL + `
  AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributors_aliases a
                  WHERE lower(a.alias_email) = lower(btrim(ci.email)))
  AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributors e
                  WHERE lower(e.cntrb_email) = lower(btrim(ci.email))
                    AND e.cntrb_id <> c.cntrb_id AND COALESCE(e.cntrb_deleted, 0) = 0)`

	aliasLeftMeasurementSQL = `SELECT
  (SELECT count(*)
   FROM aveloxis_data.contributor_identities ci
   JOIN aveloxis_data.contributors c ON c.cntrb_id = ci.cntrb_id
   WHERE ` + observedAddressCandidateSQL + `
     AND (EXISTS (SELECT 1 FROM aveloxis_data.contributors_aliases a
                  JOIN aveloxis_data.contributors o ON o.cntrb_id = a.cntrb_id
                  WHERE lower(a.alias_email) = lower(btrim(ci.email))
                    AND a.cntrb_id <> c.cntrb_id AND COALESCE(o.cntrb_deleted, 0) = 0)
          OR EXISTS (SELECT 1 FROM aveloxis_data.contributors e
                     WHERE lower(e.cntrb_email) = lower(btrim(ci.email))
                       AND e.cntrb_id <> c.cntrb_id AND COALESCE(e.cntrb_deleted, 0) = 0))
     AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributors_aliases mine
                     WHERE mine.cntrb_id = c.cntrb_id AND lower(mine.alias_email) = lower(btrim(ci.email)))
  ) AS observations_that_would_be_logged_and_left,
  (SELECT count(*)
   FROM aveloxis_data.contributors_aliases a
   JOIN aveloxis_data.contributors o ON o.cntrb_id = a.cntrb_id AND COALESCE(o.cntrb_deleted, 0) = 0
   JOIN aveloxis_data.contributors e ON lower(e.cntrb_email) = lower(a.alias_email)
                                     AND e.cntrb_id <> a.cntrb_id AND COALESCE(e.cntrb_deleted, 0) = 0
   WHERE a.alias_email <> ''
  ) AS aliases_that_are_another_live_contributors_own_address,
  (SELECT count(*) FROM (
     SELECT lower(cntrb_email)
     FROM aveloxis_data.contributors
     WHERE COALESCE(cntrb_deleted, 0) = 0 AND btrim(COALESCE(cntrb_email, '')) <> ''
     GROUP BY 1 HAVING count(*) > 1) d
  ) AS addresses_that_are_the_own_address_of_two_or_more_live_contributors`
)

// AliasMeasurementQueries returns the two measurement queries of the
// 0.29.284 upgrade note, oldest first (how many contributors would gain an
// alias; how many observations would be logged and left), each on one line
// (whitespace runs folded to one space, as no literal in them holds
// whitespace; foldSpace, the package's one folder), for a deploy step to
// print inside psql -xc "...".
func AliasMeasurementQueries() [2]string {
	return [2]string{foldSpace(aliasGainMeasurementSQL), foldSpace(aliasLeftMeasurementSQL)}
}
