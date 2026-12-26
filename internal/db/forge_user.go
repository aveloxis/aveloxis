// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// Who a forge user is, in ONE place (SR-17; the contract is "Login is not
// identity" in docs/architecture/contributor-resolution.md).
//
// A forge names its users by number, and the number is an identity only on
// the server that issued it: user 42 of two GitLab servers is two people. A
// login is no identity at all: a forge hands a freed login to the next
// account that asks, and one username on GitHub and on GitLab is two
// accounts. So every contributor write that has a number decides by the
// number, through what this file owns:
//
//   - forgeUser, the key (server, number), and contributorID, the ONE
//     derivation of the contributors row id from it;
//   - the SQL fragments below, the ONE spelling of "this row carries another
//     user number of the observed forge", of "this row is the observed forge
//     user's own", and of the two rules under which a row found by its LOGIN
//     may take a numbered observation.
//
// The write paths (the batch upsert, the resolver, the commit resolver's
// upsert, the merge candidates, the mirror columns) are built from these and
// spell none of it themselves; TestForgeUserIdentityHasOneOwner fails when a
// second spelling appears.
//
// Servers. A forge numbers its users per server, so the key's forge is the
// SERVER: its platform_id, one per server, as the forge-instances release builds them (summary/77
// option P, the operator's decision of 2026-09-14 and 2026-12-02):
// github.com is 1, the database's historical GitLab server 2, and every
// other GitLab server an id of model.GitLabInstanceIDMin..Max.
// contributor_identities is unique on (platform_id, platform_user_id), the
// derived id has the server's platform_id in byte 0, and "the same forge"
// in the rules below is the same platform_id: a user of server 198 is
// ANOTHER forge to a row of server 2 (rule 2), and never "same number, same
// person" as a user of 2. The FAMILY (is it GitLab, is it a forge at all)
// is model.Platform.IsGitLab / IsForge and their SQL twins
// (forge_platform_sql.go). Before chunk 2's storage step (summary/77) the
// key carried an instance field, always empty, and refused to derive an id
// for a non-empty one; a server's own platform_id replaced it. No code on
// this release observes a server other than 1 and 2: collection from
// another server is the forge-instances release's.

import (
	"errors"
	"fmt"

	"github.com/aveloxis/aveloxis/internal/model"
)

// ErrForgeUserNotIdentified is returned when the key names no forge user (no
// forge: a platform that is not github.com or a GitLab server; or a user
// number that is not positive), so no contributor id derives from it.
var ErrForgeUserNotIdentified = errors.New("the observation names no forge user by number")

// forgeUser is one account as its forge names it: the server (its
// platform_id) and the server's numeric user id.
type forgeUser struct {
	platform int16
	userID   int64
}

// gitHubUser is the key of a github.com account.
func gitHubUser(userID int64) forgeUser {
	return forgeUser{platform: int16(model.PlatformGitHub), userID: userID}
}

// identified: the key names a forge user by number. The platform must be a
// forge (model.Platform.IsForge: github.com, or a GitLab server, 2 or
// 100..199): a git-only host has no users, and a value outside that set is
// no server at all (0.29.309, review round 1, IS-2). Before, any platform
// other than 0 derived an id, and the id keeps the platform's low byte
// only, so -1 derived server 255's id and 257 github.com's.
func (u forgeUser) identified() bool {
	return model.Platform(u.platform).IsForge() && u.userID > 0
}

// contributorID is the id of the contributors row made FOR this forge user:
// the ONE derivation. Every write path takes the id from here.
func (u forgeUser) contributorID() (string, error) {
	if !u.identified() {
		return "", fmt.Errorf("%w (platform %d, user id %d)", ErrForgeUserNotIdentified, u.platform, u.userID)
	}
	return PlatformUUID(int(u.platform), u.userID).String(), nil
}

// GitHubUserContributorID is contributorID for a github.com account: the
// one derivation, for the caller outside the store that names a
// contributor row before it asks the store to write it (the commit
// resolver, which hands UpsertContributorFull the id of the account it
// resolved). A number that is not positive derives no id.
func GitHubUserContributorID(userID int64) (string, error) {
	return gitHubUser(userID).contributorID()
}

// obsArgs is the five values the short obs takes, in its order. A key that
// names no user sends a NULL number, which the fragments read as "a login
// alone". A user of another server is sent with its own platform_id, its
// number and its derived id: the fragments then read every stored number of
// another platform_id as another forge's (rule 2), and nothing as "the same
// user".
//
// github and gitlab are the servers whose numbers the MIRROR columns hold:
// gh_user_id is platform 1's and gl_id platform 2's (the forge-instances release's mirror rule:
// gl_id is filled for platform 2 only, since a number means nothing without
// its server and the column has none beside it). They are those two
// servers, not the families, on purpose.
func (u forgeUser) obsArgs() []any {
	var userID, detID any
	if u.identified() {
		userID = u.userID
	}
	if id, err := u.contributorID(); err == nil {
		detID = id
	}
	return []any{u.platform, userID, int16(model.PlatformGitHub), int16(model.PlatformGitLab), detID}
}

// The fragments below are written over the row a statement has in hand,
// named contributors (the table, unaliased), and over the statement's obs
// CTE, of which they read platform_id, user_id, github, gitlab, address and
// det_id. observation.obsArgs gives a full obs its values. A
// statement that decides for a forge user with no address and no login in
// hand (the commit resolver's upsert, the link, the merge candidates, the
// mirror columns, the login history) spells a short obs of its own, in the
// order of forgeUser.obsArgs: platform_id, user_id, github, gitlab, det_id,
// and an empty address where the address is read.

// idNumberOfAnotherUser stands, among a row's numbers, for the user number
// its own id was derived from when that is not the observed user's: the
// number itself is not read back out of the id, and no forge issues a
// negative one, so it differs from every observed number.
const idNumberOfAnotherUser = `-1`

// forgeNumbersOfRowSQL is the lateral subquery that reads every forge user
// number the row carries and says of them, for the observed forge user:
//
//   - differing: one is of the observed forge and is ANOTHER number;
//   - same: one is the observed number of the observed forge;
//   - other: one is of another forge (another platform_id: another forge
//     or another server of one).
//
// A number is a POSITIVE number, in each of the three places: no forge
// issues another, and releases before 0.29.215 stored 0 in the mirror
// columns for "no number" (nothing rewrites those rows). A mirror value
// that is 0, negative or NULL is no number: read as one, a 0 made its row
// another account's for every numbered observation of its login, and the
// row's own account then got a second row.
//
// A row carries a number in three places: its two mirror columns, its
// identity rows, and its own ID when that is a derived one (a row at the
// derived id of a forge user is that user's row, with or without a mirror
// or an identity row; such rows exist, the resolver made them so for
// years). A derived id is told by its tail, bytes 9..15, which layout A
// leaves zero and layout B' zero but for its marker in byte 15, and a random
// id has with odds of 2^-55 (contributorRowIDIsDerivedSQL); its first byte
// is the server (contributorRowIDForgeSQL), and only an id whose first byte
// is a forge that numbers its users (GitHub, a GitLab server:
// rowIDForgeIsAForgeSQL, the twin of model.Platform.IsForge) is read as a
// number: any other first byte is an id that only looks derived, and
// carries none.
//
// "Of the observed forge" is the same platform_id. The mirror numbers are
// of the two servers obs.github and obs.gitlab name (platform 1's
// gh_user_id, platform 2's gl_id), so for an observation of any other
// server they are "other".
//
// The identity rows are read by idx_contributor_identities_cntrb.
const forgeNumbersOfRowSQL = `(SELECT COALESCE(bool_or(n.this_forge AND n.user_id <> obs.user_id), FALSE) AS differing,
		        COALESCE(bool_or(n.this_forge AND n.user_id = obs.user_id), FALSE) AS same,
		        COALESCE(bool_or(NOT n.this_forge), FALSE) AS other
		 FROM (SELECT (obs.platform_id = obs.github) AS this_forge, contributors.gh_user_id AS user_id
		       WHERE contributors.gh_user_id > 0
		       UNION ALL
		       SELECT (obs.platform_id = obs.gitlab), contributors.gl_id
		       WHERE contributors.gl_id > 0
		       UNION ALL
		       SELECT (obs.platform_id = di.platform_id), di.platform_user_id
		       FROM aveloxis_data.contributor_identities di
		       WHERE di.cntrb_id = contributors.cntrb_id AND di.platform_user_id > 0
		       UNION ALL
		       SELECT (obs.platform_id = ` + contributorRowIDForgeSQL + `),
		              CASE WHEN contributors.cntrb_id = obs.det_id THEN obs.user_id ELSE ` + idNumberOfAnotherUser + ` END
		       WHERE ` + contributorRowIDIsDerivedSQL + `
		         AND ` + rowIDForgeIsAForgeSQL + `) n)`

// carriesAnotherUserOfTheForgeSQL: the row carries a user number of the
// observed forge that is not the observed one (rule 1). Such a row is
// another account, whatever login it holds. FALSE for an observation with
// no number.
const carriesAnotherUserOfTheForgeSQL = `(SELECT nums.differing FROM obs, LATERAL ` + forgeNumbersOfRowSQL + ` nums)`

// carriesNoGitHubUserSetwiseSQL: the row carries no GitHub user number, in
// none of the three places forgeNumbersOfRowSQL reads (for a GitHub
// observation of any number: neither "same" nor "differing"). It is spelled
// apart from that reading for a statement that asks it of EVERY row of the
// table (the address search's candidate list). The GitHub platform id is
// $2; the derived-id test is on the row itself and costs no probe; the
// identity rows are a plain anti-join, which the planner runs inside its
// parallel scan of the table. With the lateral reading in its place the
// scan was not run in parallel (a review measured 42 ms against 12.5 ms for
// the statement with no such test, on 202,000 contributors; this spelling:
// 19 ms). The two must agree row for row
// (TestTheSetwiseGitHubUserTestAgreesWithTheFragment).
const carriesNoGitHubUserSetwiseSQL = `(COALESCE(contributors.gh_user_id, 0) <= 0
		  AND NOT (` + contributorRowIDIsDerivedSQL + `
		           AND ` + contributorRowIDForgeSQL + ` = $2)
		  AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities gi
		                  WHERE gi.cntrb_id = contributors.cntrb_id
		                    AND gi.platform_id = $2 AND gi.platform_user_id > 0))`

// mirrorIsOfObservedForgeUserSQL: may the row's mirror columns of the
// observed forge (gh_user_id and gh_login, gl_id and gl_username, and the
// other gh_* and gl_* columns beside them) be written from the observation?
//
// A contributor row may carry SEVERAL identity rows (one person with
// several accounts; an organisation or a bot the address search attached,
// which the operator keeps, 2026-11-29). It has ONE mirror per forge, and
// the mirror describes the account the row BELONGS to. So: when the mirror
// number is there (a positive one), only for that number; when it is empty, for the user
// whose derived id the row sits at, and otherwise only when the row carries
// no other number of that forge (in an identity row, or as its own id).
// Never for an observation with no number.
//
// A GitLab server other than 2 has no number mirror (gl_id is platform 2's),
// so for its observation the first two arms never apply: the row at its
// derived id, or one that carries no other number of that server.
//
// The row's numbers are read (carriesAnotherUserOfTheForgeSQL, one probe of
// the identity table) only in the last arm: a CASE runs the subquery of the
// arm it takes and no other, and the arms before it need the row alone.
const mirrorIsOfObservedForgeUserSQL = `(SELECT CASE
		            WHEN obs.user_id IS NULL THEN FALSE
		            WHEN obs.platform_id = obs.github AND contributors.gh_user_id > 0 THEN contributors.gh_user_id = obs.user_id
		            WHEN obs.platform_id = obs.gitlab AND contributors.gl_id > 0 THEN contributors.gl_id = obs.user_id
		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
		            ELSE NOT ` + carriesAnotherUserOfTheForgeSQL + `
		        END
		 FROM obs)`

// ownsObservedForgeUserSQL: the identity row of the observed forge user
// belongs to this row. The mirror columns and the login history of a row
// are written from an identity only under it.
const ownsObservedForgeUserSQL = `EXISTS (SELECT 1 FROM obs, aveloxis_data.contributor_identities oi
		        WHERE oi.cntrb_id = contributors.cntrb_id
		          AND oi.platform_id = obs.platform_id AND oi.platform_user_id = obs.user_id
		          AND oi.platform_user_id > 0)`

// liveOwnerOfObservedForgeUserSQL is the contributor the identity row of the
// observed forge user points at, when that contributor is not soft-deleted;
// NULL otherwise. An identity row that exists is never moved by collection,
// so its live contributor is where a numbered observation goes, before the
// row at the derived id and before any row a login finds. A soft-deleted
// one is a merge's loser: nothing records which row won, so it is not
// followed and not written to.
const liveOwnerOfObservedForgeUserSQL = `(SELECT oi.cntrb_id
		 FROM aveloxis_data.contributor_identities oi
		 JOIN aveloxis_data.contributors oc ON oc.cntrb_id = oi.cntrb_id AND COALESCE(oc.cntrb_deleted, 0) = 0
		 WHERE oi.platform_id = obs.platform_id
		   AND oi.platform_user_id = obs.user_id AND oi.platform_user_id > 0)`

// isAMailboxSQL: the address mb.email is a mailbox: not blank, not a GitHub
// noreply address (it names a login, not a mailbox) and not an automated
// sender's. The SQL twin of model.NeverAnAliasEmail, the one rule for which
// addresses identify nobody: its noreply suffix, and the database's
// is_automation_email (model.IsAutomationEmail's twin, which also knows the
// registered list addresses). Rule 2 counts an address on either side only
// when it is a mailbox.
const isAMailboxSQL = `(BTRIM(COALESCE(mb.email, '')) <> ''
		        AND LOWER(BTRIM(mb.email)) NOT LIKE '%@users.noreply.github.com'
		        AND NOT aveloxis_data.is_automation_email(BTRIM(mb.email)))`

// ownerOfObservedForgeUserSQL is the contributor the identity row of the
// observed forge user points at, whatever its state; NULL when the forge
// user has no identity row.
const ownerOfObservedForgeUserSQL = `(SELECT ai.cntrb_id
		 FROM aveloxis_data.contributor_identities ai
		 WHERE ai.platform_id = obs.platform_id
		   AND ai.platform_user_id = obs.user_id AND ai.platform_user_id > 0)`

// adoptableByLoginSQL: may this row, FOUND BY ITS LOGIN, take the
// observation in obs? The two rules of the operator (2026-11-29):
//
//   - An observation with no number: yes. A login is all there is, and it
//     decides as it did.
//   - Rule 1, the same forge: no when the row carries another user number
//     of the observed forge. A soft-deleted row takes no numbered
//     observation either: it is a merge's loser.
//   - Rule 2, another forge or another server of it: a row that carries a
//     number of another forge and none of the observed one may be the same
//     person (many use one handle on both), EXCEPT when both sides have an
//     address and they differ. The row's addresses are its cntrb_email,
//     its cntrb_canonical, the email of its identity rows and its alias rows, each only when it
//     is a mailbox (isAMailboxSQL); the observation's is obs.address, which
//     its sender has filtered by the same rule (observation.usableAddress);
//     compared without letter case, trimmed. With several on the row, one
//     that is the observed address is enough.
//
// A row with no number at all is adoptable, as before these rules.
//
// Rule 2 is a heuristic and errs toward two rows only when it has two
// addresses to tell apart: an account with no public address is adopted
// onto any row of its login that carries none of its forge's numbers.
const adoptableByLoginSQL = `(SELECT obs.user_id IS NULL
		        OR (COALESCE(contributors.cntrb_deleted, 0) = 0
		            AND NOT nums.differing
		            AND (nums.same OR NOT nums.other OR BTRIM(obs.address) = ''
		                 OR NOT addr.present OR addr.equal))
		 FROM obs,
		      LATERAL ` + forgeNumbersOfRowSQL + ` nums,
		      LATERAL (SELECT COALESCE(bool_or(TRUE), FALSE) AS present,
		                      COALESCE(bool_or(LOWER(BTRIM(a.email)) = LOWER(BTRIM(obs.address))), FALSE) AS equal
		               FROM (SELECT mb.email
		                     FROM (SELECT contributors.cntrb_email AS email
		                           UNION ALL
		                           SELECT contributors.cntrb_canonical
		                           UNION ALL
		                           SELECT ri.email FROM aveloxis_data.contributor_identities ri
		                           WHERE ri.cntrb_id = contributors.cntrb_id
		                           UNION ALL
		                           SELECT ra.alias_email FROM aveloxis_data.contributors_aliases ra
		                           WHERE ra.cntrb_id = contributors.cntrb_id) mb
		                     WHERE ` + isAMailboxSQL + `) a) addr)`

// takesObservationSQL: may the row a statement reached by its LOGIN be
// written for the observation in obs? In the order that decides:
//
//  1. an observation with no number: yes (the login decides);
//  2. the observed forge user has an identity row with a live contributor:
//     only that contributor;
//  3. the row is the one at the derived id: yes;
//  4. another row is at the derived id: no, that one is the forge user's;
//  5. otherwise the two rules for a row found by login (adoptableByLoginSQL).
//
// A statement that gets FALSE writes nothing to the row and the observation
// goes to its own row at the derived id.
const takesObservationSQL = `(SELECT CASE
		            WHEN obs.user_id IS NULL THEN TRUE
		            WHEN own.cntrb_id IS NOT NULL THEN own.cntrb_id = contributors.cntrb_id
		            WHEN contributors.cntrb_id = obs.det_id THEN TRUE
		            WHEN EXISTS (SELECT 1 FROM aveloxis_data.contributors atid WHERE atid.cntrb_id = obs.det_id) THEN FALSE
		            ELSE ` + adoptableByLoginSQL + `
		        END
		 FROM obs LEFT JOIN LATERAL ` + liveOwnerOfObservedForgeUserSQL + ` own ON TRUE)`

// accountHasNoRowElsewhereSQL: may a NEW row be made for the observation at
// its derived id? Not when the observed forge user's identity row is on
// another row, live or soft-deleted, while no row is at the derived id: the
// account already has a row (the resolver returns it, whatever its state),
// and a second one at the derived id would be a row nothing resolves to.
// When a row IS at the derived id it is the account's by its id, and is
// written as before. TRUE for an observation with no number.
const accountHasNoRowElsewhereSQL = `(SELECT obs.user_id IS NULL OR obs.det_id IS NULL
		        OR EXISTS (SELECT 1 FROM aveloxis_data.contributors atdet WHERE atdet.cntrb_id = obs.det_id)
		        OR NOT EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities ei
		                       WHERE ei.platform_id = obs.platform_id AND ei.platform_user_id = obs.user_id
		                         AND ei.platform_user_id > 0 AND ei.cntrb_id <> obs.det_id)
		 FROM obs)`

// The lean guards. The fragments above are the rules, and they are not
// free: each reads the row's identity rows, and a statement that carries
// them costs tens of microseconds a row more to run and several times more
// to plan than the statement it grew from. The paths that write
// contributors run for millions of rows, and under the store's exec mode a
// statement the server keeps no reusable plan for is planned at every
// execution. So the COMMON paths (a known contributor observed again) send
// statements that carry none of them. Each such statement is sent only
// after a rule-carrying read answered for the row (the batch's home probe,
// knownHomesSQL, once a batch; the commit resolver's own probe), and carries
// one of the guards below, a plain comparison on the row being written, so
// that a write can land only on the row that answer was about and only
// while the row still says what the answer read. A statement whose guard
// refuses writes nothing, and its sender then asks the rules again.
//
// gitHubMirrorEmptyOrOfArg2SQL and gitLabMirrorEmptyOrOfArg2SQL: the row's
// number mirror of that forge holds no number, or holds the number the
// statement carries as its second argument. It is what
// mirrorIsOfObservedForgeUserSQL says of a row at the observed user's own
// derived id, and of any row for which a probe has answered that it carries
// no other number of the forge. The argument's position is part of the
// fragment: a statement that uses one puts the forge user number at $2.
const (
	gitHubMirrorEmptyOrOfArg2SQL = `(COALESCE(gh_user_id, 0) <= 0 OR gh_user_id = $2)`
	gitLabMirrorEmptyOrOfArg2SQL = `(COALESCE(gl_id, 0) <= 0 OR gl_id = $2)`
)

// gitHubMirrorHoldsArg2SQL and gitHubMirrorHoldsANumberSQL: the row's
// GitHub number mirror holds the number the statement carries as its second
// argument (FALSE of an empty mirror, and for a statement that carries no
// number, a NULL argument); it holds a number at all (a positive one). They
// are for a statement that picks among rows it found by gh_login
// (FindContributorIDByLogin): the row of the caller's number, and never a
// row whose mirror holds a number that is not the caller's. They read the
// mirror alone, as the lean guards do, and not the row's identity rows:
// that lookup runs for every commit address resolved without a number.
const (
	gitHubMirrorHoldsArg2SQL    = `COALESCE(gh_user_id = $2::bigint, FALSE)`
	gitHubMirrorHoldsANumberSQL = `(COALESCE(gh_user_id, 0) > 0)`
)

// observedOnGitHubSQL and observedOnGitLabSQL: the observation is of that
// forge. A forge's login mirror (gh_login, gl_username) is written only for
// an observation of that forge. gh_login mirrors github.com (platform 1)
// alone; gl_username mirrors every GitLab server (the forge-instances release's mirror rule, the
// operator's choice of 2026-12-02), so its test is the family's
// (obsPlatformIsAGitLabServerSQL), and a writer of the gl_* mirror adds
// gitLabMirrorOpenToObservedServerSQL beside it: a server-2 account's
// username is kept, and a row with no server-2 account shows the most
// recently observed GitLab username. The identity rows keep each account
// apart.
const (
	observedOnGitHubSQL = `(SELECT obs.platform_id = obs.github FROM obs)`
	observedOnGitLabSQL = `(SELECT ` + obsPlatformIsAGitLabServerSQL + ` FROM obs)`
)

// gitLabMirrorOpenToObservedServerSQL is the one rule for which GitLab
// server may write a row's gl_* mirror (gl_username, gl_web_url,
// gl_avatar_url, gl_full_name, gl_state; gl_id is server 2's alone): an
// observation of server 2 (obs.gitlab) may, by the mirror rules above and
// exactly as before; an observation of any other server only when the row's
// gl_id holds no number (NULL or not positive). gl_id is server 2's, so a
// row that holds it describes server 2's account, and a second server's
// account on the same row (its identity row) would otherwise put its
// username beside server 2's number, where no later server-2 observation
// under the row's own login restores it (review round 1 of 0.29.296, A1).
//
// Every writer of the gl_* mirror from an observation carries it, or states
// at its site why it needs none: the batch's relabel (renameRecoveryUpdateSQL)
// and the rule-carrying fill (gitLabMirrorFillSQL) carry it; the lean fill
// (gitLabProvenMirrorFillSQL) is sent for server 2 alone; the resolver's
// insert writes gl_username for another server only on a new row or with a
// gl_id it fills in the same statement, which another server never carries.
// It is never evaluated for an observation of GitHub, because the statements
// that carry it are GitLab-only: the relabel ANDs it with
// observedOnGitLabSQL, and the rule-carrying fill is sent for a GitLab
// identity alone. (For GitHub it would read FALSE on a row with a positive
// gl_id: obs.platform_id is 1, never obs.gitlab.)
const gitLabMirrorOpenToObservedServerSQL = `(SELECT obs.platform_id = obs.gitlab OR COALESCE(contributors.gl_id, 0) <= 0 FROM obs)`
