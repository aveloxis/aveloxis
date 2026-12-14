// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// What an observation of a contributor leaves behind beside the row itself
// (R5 and "Rename handling" in docs/architecture/contributor-resolution.md;
// the operator's design of 2026-11-29):
//
//   - an address a forge reports for a contributor whose row already holds
//     another one is kept as a contributors_aliases row;
//   - a login that an observation replaces is kept in
//     contributor_login_history.
//
// Both are OPTIONAL steps beside the contributor write, and both are built
// so that neither is written for a contributor that was matched by a name:
//
//   - The two functions that write (keepObservedAddress,
//     keepReplacedLogins) take the forge's numeric user id from the
//     observation, and their statements write only when
//     contributor_identities holds that (platform, user id) for the
//     contributor AND the contributor is the row at that forge user's
//     deterministic id, PlatformUUID(platform, user id), which the
//     functions compute from the same observation. The identity row alone
//     is not enough. Before the login rules (forge_user.go) one was made
//     for whichever contributor a LOGIN reached (the batch's INSERT landed
//     on the stored row of that login; the resolver looked a login up), so
//     another forge user under a recycled login, or under the same
//     username on the other forge, got an identity row that points at a
//     stranger's contributor, and those rows are still in a database.
//     Under the rules a row with no number, or the row of the same handle
//     on the other forge, is still adopted by its login, and such a row is
//     not at the forge user's deterministic id either.
//   - What that guarantees, exactly. No caller of those two functions can
//     have them write for a row a login match linked, as long as the row
//     is not at the forge user's deterministic id. The SQL constants take
//     the id as a parameter: sent directly with a forged id they are not
//     protected, which is why only those two functions send them
//     (TestTheObservedWriteStatementsAreSentOnlyByTheirTwoFunctions).
//   - What it does NOT guarantee. A row at a deterministic id is not
//     certainly that forge user's. A row a login match reached is not at
//     that id when collection wrote it, but `aveloxis migrate-cntrb-ids`
//     can since have MOVED it there: that command moves a row to the
//     deterministic id of an identity row that points at it and does not
//     test how the identity was linked (a known residual, the owner's to
//     decide; TestKnownResidualTheIDMigrationMovesALoginLinkedRowOntoTheOtherForgeUsersID).
//   - A contributor whose row is not at the deterministic id of the
//     observed forge user keeps no observed address and no replaced login,
//     the same person or not: a row with a random id that a login match
//     linked to the forge user, and an email-only row the address search
//     linked (LinkContributorToGitHubUser). Less is written, on purpose.
//     The cases are listed in R5 of contributor-resolution.md.
//   - Nothing is sent in the common case. The statement that already
//     writes or reads the contributor reports what is stored (its address,
//     who holds the observed one as an alias, the logins not yet in the
//     history), and a step is sent only for something new.
//   - A step waits for a lock no longer than the server's own
//     deadlock_timeout, inside a savepoint (or a transaction) of its own,
//     and a step that cannot have its lock, deadlocks or fails is skipped
//     and counted. It never ends the batch or the resolution it rides on.
//   - No existing row is deleted. One existing row may move: an alias whose
//     owner is a merge's soft-deleted loser goes to the identified live
//     contributor the address is observed for, as EnsureContributorAlias
//     has done since v0.29.0. An address a live contributor holds, as an
//     alias or as its own cntrb_email, is left and reported.

import (
	"context"
	"errors"
	"log/slog"
	"math/bits"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Provenance of the rows these steps write, so that they can be told from
// every other writer's.
const (
	observedAddressToolSource = "aveloxis-contributor-observation"
	observedAddressDataSource = "Platform API"
)

// lockNotAvailable is PostgreSQL's SQLSTATE for a lock_timeout that fired.
const lockNotAvailable = "55P03"

// observation is what one sighting of a contributor carries that these
// steps act on: the forge and its numeric user id, the login the forge
// gave for that id, and an address.
type observation struct {
	// platform is the server the sighting came from (its platform_id; one
	// per server, forge_user.go).
	platform int16
	userID   int64
	login    string
	address  string
}

// user is the forge user the observation names: the key every decision
// about whose observation this is goes by (forge_user.go).
func (o observation) user() forgeUser {
	return forgeUser{platform: o.platform, userID: o.userID}
}

// identified: the observation names a forge user by number. One that does
// not (a git author name, a login alone, a platform that is not a forge)
// keeps nothing. It is the key's own test (forgeUser.identified), not a
// second spelling of it (0.29.309, review round 1, IS-2).
func (o observation) identified() bool { return o.user().identified() }

// deterministicID is the cntrb_id a contributors row gets when it is made
// FOR the observed forge user (forgeUser.contributorID, the one derivation),
// or nil for an observation that names no forge user.
// The statements below take it as a parameter beside the forge user id and
// require the contributor to be the row at that id. The two functions that
// send them compute it here, from the observation they were given; it is
// not an argument of theirs.
func (o observation) deterministicID() any {
	id, err := o.user().contributorID()
	if err != nil {
		return nil
	}
	return id
}

// usableAddress is the observation's address as it may be kept: trimmed,
// or "" when it is blank or an address that is never an alias.
func (o observation) usableAddress() string {
	addr := strings.TrimSpace(o.address)
	if !o.identified() || model.NeverAnAliasEmail(addr) {
		return ""
	}
	return addr
}

// observationOf is the observation one contributor of a batch carries: its
// first identity with a forge user id (the one its deterministic cntrb_id
// comes from, desiredCntrbIDFor) and the address that came with it. A
// contributor with no such identity gives the zero observation.
//
// "A forge" is model.Platform.IsForge read on the identity's FULL platform
// value, before it is narrowed to the int16 of a platform_id (0.29.310,
// review round 2, P2-1, P2-2): narrowed first, 65537 was github.com (1),
// 65538 gitlab.com (2) and 65636 GitLab server 100. An identity of a
// platform that is not a forge is passed over, numbered or not: it names no
// forge user, so it is not the entry's key, and the forge identity after it
// is (it was the key before, the forge identity was then "another account"
// and was dropped, and the non-forge number's identity row went onto the row
// the login found; SR-6).
func observationOf(c *model.Contributor, idents []model.ContributorIdentity) observation {
	for _, ident := range idents {
		if ident.UserID <= 0 || !ident.Platform.IsForge() {
			continue
		}
		o := observation{platform: int16(ident.Platform), userID: ident.UserID, login: ident.Login}
		if c != nil {
			o.address = strings.TrimSpace(c.Email)
		}
		if o.address == "" {
			o.address = strings.TrimSpace(ident.Email)
		}
		return o
	}
	return observation{}
}

// obsArgs is the observation as the seven values every full obs CTE takes,
// in its order: platform_id, user_id, address, login, github, gitlab,
// det_id (github and gitlab as forgeUser.obsArgs sends them: the servers of
// the mirror numbers). An observation that is not identified sends NULLs
// and no address, so the reports compute nothing for it and the rules of
// forge_user.go read it as a login alone.
func (o observation) obsArgs() []any {
	var platform, userID any
	det := o.deterministicID()
	if o.identified() {
		platform, userID = o.platform, o.userID
	}
	return []any{platform, userID, o.usableAddress(), o.login,
		int16(model.PlatformGitHub), int16(model.PlatformGitLab), det}
}

// observedAddressReportSQL is one RETURNING (or SELECT) column about the
// contributors row a statement has in hand, for the observation in its obs
// CTE: whether the alias step has anything to do, and who holds the
// observed address as an alias.
//
//   - NULL: nothing to do. There is no address; or it is the row's own
//     cntrb_email (compared without case, trimmed); or the row is
//     soft-deleted; or the row is not the one at the observed forge user's
//     deterministic id (obs.det_id), as a row a login match reached is not
//     unless the id migration has since moved it there; or the identity row of the observed forge user id does not
//     ALREADY belong to this contributor. The last means a contributor
//     made by this very observation keeps no address from it: the next
//     observation finds the identity row there.
//   - {cntrb_id, cntrb_deleted, exact} of the address's holder, this
//     contributor first, then a live one, then a soft-deleted one whose
//     alias row is for exactly the address before one that has it in
//     another letter case; three empty strings when nobody holds the
//     address. A holder is a contributor with an alias row for the address,
//     or ANOTHER live contributor whose own cntrb_email it is. exact says
//     whether the stored alias text is the observed address letter for
//     letter: the repair moves only such a row (aliasNeedOf).
//
// The holder lookup is not run in the NULL case. An observation with an
// address that is not the stored one costs its statement the comparison
// with the row's own id and one probe of the identity table before it;
// one with the stored address again, or none, stops at the address. The
// lookup is served by idx_contributors_aliases_email_lower and
// idx_contributors_email_lower.
const observedAddressReportSQL = `
		CASE WHEN (SELECT obs.address <> ''
		                  AND LOWER(obs.address) <> LOWER(BTRIM(COALESCE(contributors.cntrb_email, '')))
		                  AND COALESCE(contributors.cntrb_deleted, 0) = 0
		                  AND contributors.cntrb_id = obs.det_id
		                  AND EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities oi
		                              WHERE oi.platform_id = obs.platform_id AND oi.platform_user_id = obs.user_id
		                                AND oi.platform_user_id > 0 AND oi.cntrb_id = contributors.cntrb_id)
		           FROM obs)
		     THEN COALESCE(
		          (SELECT ARRAY[h.cntrb_id::text, h.deleted::text, h.exact::text]
		           FROM (SELECT a.cntrb_id, COALESCE(o.cntrb_deleted, 0) AS deleted,
		                        (a.alias_email = (SELECT obs.address FROM obs)) AS exact
		                 FROM aveloxis_data.contributors_aliases a
		                 JOIN aveloxis_data.contributors o ON o.cntrb_id = a.cntrb_id
		                 WHERE LOWER(a.alias_email) = (SELECT LOWER(obs.address) FROM obs)
		                 UNION ALL
		                 SELECT e.cntrb_id, 0, FALSE
		                 FROM aveloxis_data.contributors e
		                 WHERE LOWER(e.cntrb_email) = (SELECT LOWER(obs.address) FROM obs)
		                   AND COALESCE(e.cntrb_deleted, 0) = 0
		                   AND e.cntrb_id <> contributors.cntrb_id) h
		           ORDER BY (h.cntrb_id = contributors.cntrb_id) DESC, h.deleted, h.exact DESC, h.cntrb_id
		           LIMIT 1),
		          ARRAY['', '', ''])
		END`

// replacedLoginsReportSQL is one RETURNING (or SELECT) column: the logins
// stored for the forge user in the statement's obs CTE that are not the
// observed login and are not yet in contributor_login_history. They are
// the login on the identity row (the batch's identity upsert replaces it)
// and the login mirrored on the identity's contributor row when that row
// carries the same numeric id (gh_login against gh_user_id, gl_username
// against gl_id). Read under the statement's snapshot, so a statement that
// itself replaces gh_login reports the login it replaces.
//
// A forge user with no identity row gives nothing, and so does one whose
// contributor is soft-deleted, and so does one whose identity row points
// at a contributor that is not the row at the forge user's deterministic
// id (obs.det_id): a login match may have made that identity row, and the
// login on it is then not one that contributor had.
const replacedLoginsReportSQL = `
		ARRAY(SELECT DISTINCT stored.login
		      FROM obs
		      JOIN aveloxis_data.contributor_identities i
		        ON i.platform_id = obs.platform_id AND i.platform_user_id = obs.user_id AND i.platform_user_id > 0
		      JOIN aveloxis_data.contributors ic ON ic.cntrb_id = i.cntrb_id AND COALESCE(ic.cntrb_deleted, 0) = 0
		                                        AND ic.cntrb_id = obs.det_id
		      CROSS JOIN LATERAL (VALUES
		          (i.login),
		          (CASE WHEN obs.platform_id = obs.github AND ic.gh_user_id = obs.user_id THEN ic.gh_login
		                WHEN obs.platform_id = obs.gitlab AND ic.gl_id = obs.user_id THEN ic.gl_username END)
		      ) AS stored(login)
		      WHERE BTRIM(obs.login) <> ''
		        AND COALESCE(stored.login, '') <> ''
		        AND stored.login <> obs.login
		        AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributor_login_history h
		                        WHERE h.cntrb_id = i.cntrb_id AND h.platform_id = i.platform_id AND h.login = stored.login))`

// observedReport is what those columns gave.
type observedReport struct {
	// known: the statement returned its row. Nothing is decided without it.
	known bool
	// aliasHolder: nil when the alias step has nothing to do; otherwise
	// {cntrb_id, cntrb_deleted, exact} of who holds the observed address,
	// each "" when nobody does.
	aliasHolder    []string
	replacedLogins []string
}

// addressDest is the scan target of observedAddressReportSQL.
func (r *observedReport) addressDest() []any { return []any{&r.aliasHolder} }

// loginDest is the scan target of replacedLoginsReportSQL.
func (r *observedReport) loginDest() []any { return []any{&r.replacedLogins} }

// aliasNeed is what the report says about the observed address.
type aliasNeed int

const (
	// aliasNothing: no address, the stored one, this contributor's alias
	// already, a contributor that keeps none, or an address only a
	// soft-deleted contributor holds and only in another letter case (the
	// insert refuses an address held in any case and the repair moves a row
	// for exactly the address, so the step could write nothing; the
	// other-case row is left as it is). Nothing is sent, nothing reported.
	aliasNothing aliasNeed = iota
	// aliasSend: nobody holds it, or a soft-deleted contributor holds
	// exactly it.
	aliasSend
	// aliasHeldByAnother: a live contributor holds it, as an alias or as its
	// own cntrb_email. Nothing is sent; it is counted and reported.
	aliasHeldByAnother
)

// aliasNeedOf decides, from the report alone, whether the alias step is
// sent for cntrbID. The step's statements decide again for themselves.
func (r *observedReport) aliasNeedOf(cntrbID string, o observation) (aliasNeed, string) {
	const holderFields = 3 // {cntrb_id, cntrb_deleted, exact}
	if !r.known || cntrbID == "" || o.usableAddress() == "" || len(r.aliasHolder) != holderFields {
		return aliasNothing, ""
	}
	holder, holderDeleted, exact := r.aliasHolder[0], r.aliasHolder[1], r.aliasHolder[2]
	switch {
	case holder == "":
		return aliasSend, ""
	case holder == cntrbID:
		return aliasNothing, ""
	case holderDeleted == "0":
		return aliasHeldByAnother, holder
	case exact == "true":
		return aliasSend, holder
	}
	return aliasNothing, ""
}

// identifiedContributorSQL is the ONE spelling of "this contributor is the
// forge user the observation named", over the identity row i and its
// contributor c: the identity row of ($2 platform, $3 user id) belongs to
// contributor $1; contributor $1 is the row at the id passed as $7, which
// keepObservedAddress sets to that forge user's deterministic id
// (observation.deterministicID); and it is not a merge's soft-deleted
// loser. Both alias statements below take their contributor through it
// (the insert as its FROM and WHERE, the repair as the same join and the
// same conditions). $7 is a parameter: the statements hold the rule for
// keepObservedAddress, their one sender, and not against a forged $7.
const (
	identifiedContributorJoinSQL = `aveloxis_data.contributor_identities i
		     JOIN aveloxis_data.contributors c ON c.cntrb_id = i.cntrb_id`
	identifiedContributorWhereSQL = `i.platform_id = $2 AND i.platform_user_id = $3 AND i.platform_user_id > 0
		  AND i.cntrb_id = $1::uuid
		  AND c.cntrb_id = $7::uuid
		  AND COALESCE(c.cntrb_deleted, 0) = 0`
	identifiedContributorSQL = `
		FROM ` + identifiedContributorJoinSQL + `
		WHERE ` + identifiedContributorWhereSQL
)

// observedAliasInsertSQL keeps address $4 as an alias of contributor $1.
// It writes nothing unless ALL of these hold, whatever contributor and
// address keepObservedAddress was given:
// the contributor is identified by the forge user id (above); the address
// is not blank and came trimmed; it is not the row's own cntrb_email; no
// alias row holds it in any letter case; it is not another live
// contributor's own cntrb_email (one address for two live contributors is
// two rows for one person or one address used by two, which collection
// does not decide). An address already held makes no second row and moves
// nothing (ON CONFLICT DO NOTHING).
//
// FOR SHARE OF i: the identity row is what says whose address this is, and
// the merge of two rows of one person (mergeOnePair) moves it first. This
// statement and that one therefore wait for each other, and after the wait
// this one reads the identity row again: an alias is not written for a
// contributor whose identity has just been merged away.
const observedAliasInsertSQL = `
		INSERT INTO aveloxis_data.contributors_aliases
			(cntrb_id, canonical_email, alias_email, cntrb_active,
			 tool_source, data_source, data_collection_date)
		SELECT c.cntrb_id, COALESCE(NULLIF(c.cntrb_canonical, ''), $4), $4, 1, $5, $6, NOW()` +
	identifiedContributorSQL + `
		  AND $4 <> '' AND $4 = BTRIM($4, E' \t\n\r')
		  AND LOWER(BTRIM(COALESCE(c.cntrb_email, ''))) <> LOWER($4)
		  AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributors_aliases x
		                  WHERE LOWER(x.alias_email) = LOWER($4))
		  AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributors e
		                  WHERE LOWER(e.cntrb_email) = LOWER($4)
		                    AND e.cntrb_id <> c.cntrb_id AND COALESCE(e.cntrb_deleted, 0) = 0)
		FOR SHARE OF i
		ON CONFLICT (alias_email) DO NOTHING`

// observedAliasRepairSQL is contributorAliasRepairSQL for the observed
// path: an alias row for exactly address $4 whose owner is soft-deleted
// goes to contributor $1, and only when $1 is identified by the forge user
// id as identifiedContributorSQL has it (the statement the commit resolver
// uses takes any contributor), and
// only when the address is not another live contributor's own cntrb_email.
// A live owner's alias is never touched. Sent after the insert wrote
// nothing, as its own statement, for the snapshot reason given at
// contributorAliasInsertSQL.
const observedAliasRepairSQL = `
		UPDATE aveloxis_data.contributors_aliases a
		SET cntrb_id = c.cntrb_id,
		    canonical_email = COALESCE(NULLIF(c.cntrb_canonical, ''), $4),
		    tool_source = $5,
		    data_source = $6,
		    data_collection_date = NOW()
		FROM aveloxis_data.contributors dead,
		     ` + identifiedContributorJoinSQL + `
		WHERE ` + identifiedContributorWhereSQL + `
		  AND a.alias_email = $4
		  AND dead.cntrb_id = a.cntrb_id
		  AND COALESCE(dead.cntrb_deleted, 0) <> 0
		  AND NOT EXISTS (SELECT 1 FROM aveloxis_data.contributors e
		                  WHERE LOWER(e.cntrb_email) = LOWER($4)
		                    AND e.cntrb_id <> c.cntrb_id AND COALESCE(e.cntrb_deleted, 0) = 0)`

// observedAliasHolderSQL reads who holds address $1, in any letter case,
// as the report does: contributor $2 first (by an alias row), then a live
// contributor (by an alias row, or by its own cntrb_email), then a
// soft-deleted one. It returns the holder and whether it is soft-deleted.
const observedAliasHolderSQL = `
		SELECT h.cntrb_id::text, h.deleted <> 0
		FROM (SELECT a.cntrb_id, COALESCE(o.cntrb_deleted, 0) AS deleted
		      FROM aveloxis_data.contributors_aliases a
		      JOIN aveloxis_data.contributors o ON o.cntrb_id = a.cntrb_id
		      WHERE LOWER(a.alias_email) = LOWER($1)
		      UNION ALL
		      SELECT e.cntrb_id, 0
		      FROM aveloxis_data.contributors e
		      WHERE LOWER(e.cntrb_email) = LOWER($1)
		        AND COALESCE(e.cntrb_deleted, 0) = 0
		        AND e.cntrb_id <> $2::uuid) h
		ORDER BY (h.cntrb_id = $2::uuid) DESC, h.deleted, h.cntrb_id
		LIMIT 1`

// aliasOutcome is what the alias step did.
type aliasOutcome int

const (
	// aliasUnchanged: nothing was written and no live contributor other
	// than this one holds the address.
	aliasUnchanged aliasOutcome = iota
	aliasWritten
	aliasMoved
	// aliasLeft: another LIVE contributor holds the address; it stays there.
	aliasLeft
)

// keepObservedAddress is the alias step: the one place an observed address
// becomes an alias. It returns what happened and, for aliasLeft, who holds
// the address. q is a transaction with the step's lock bound in force.
//
// The deterministic id the statements require of the contributor is taken
// from the observation here and is no argument of this function.
func keepObservedAddress(ctx context.Context, q pgSession, cntrbID string, o observation) (aliasOutcome, string, error) {
	addr := o.usableAddress()
	if cntrbID == "" || addr == "" {
		return aliasUnchanged, "", nil
	}
	args := []any{cntrbID, o.platform, o.userID, addr, observedAddressToolSource, observedAddressDataSource, o.deterministicID()}
	tag, err := q.Exec(ctx, observedAliasInsertSQL, args...)
	if err != nil {
		return aliasUnchanged, "", err
	}
	if tag.RowsAffected() > 0 {
		return aliasWritten, "", nil
	}
	if tag, err = q.Exec(ctx, observedAliasRepairSQL, args...); err != nil {
		return aliasUnchanged, "", err
	}
	if tag.RowsAffected() > 0 {
		return aliasMoved, "", nil
	}
	// Neither wrote. Either the address is held (by this contributor, which
	// is the end the step wants, or by another), or the statements refused
	// the contributor or the address. A soft-deleted holder is not "another
	// contributor that holds it": its row is left (it has the address in
	// another letter case, or the statements refused this contributor) and
	// nobody is named.
	var holder string
	var holderDeleted bool
	err = q.QueryRow(ctx, observedAliasHolderSQL, addr, cntrbID).Scan(&holder, &holderDeleted)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return aliasUnchanged, "", nil
	case err != nil:
		return aliasUnchanged, "", err
	case holder == cntrbID || holderDeleted:
		return aliasUnchanged, "", nil
	}
	return aliasLeft, holder, nil
}

// replacedLoginsInsertSQL keeps logins $4 in the history of the contributor
// the identity row of ($1 platform, $2 user id) belongs to, when that
// contributor is the row at the forge user's deterministic id, $7
// (observation.deterministicID, set by keepReplacedLogins, the
// statement's one sender; a parameter, so the statement is not protected
// against a forged one): a contributor that is not at that id gets none. A
// soft-deleted one gets none. $3 is the login just observed, which is never
// recorded as replaced. A login already in the history keeps its row as it
// is (its first_seen and last_seen say when it was observed).
const replacedLoginsInsertSQL = `
		INSERT INTO aveloxis_data.contributor_login_history
			(cntrb_id, platform_id, login, source, tool_version)
		SELECT DISTINCT i.cntrb_id, i.platform_id, r.login, $5, $6
		FROM aveloxis_data.contributor_identities i
		JOIN aveloxis_data.contributors ic ON ic.cntrb_id = i.cntrb_id AND COALESCE(ic.cntrb_deleted, 0) = 0
		CROSS JOIN unnest($4::text[]) AS r(login)
		WHERE i.platform_id = $1 AND i.platform_user_id = $2 AND i.platform_user_id > 0
		  AND ic.cntrb_id = $7::uuid
		  AND BTRIM(r.login) <> '' AND r.login <> $3
		ON CONFLICT (cntrb_id, platform_id, login) DO NOTHING`

// keepReplacedLogins is the replaced-login step: the one place a login an
// observation replaces is recorded. It returns the number of history rows
// written. q is a transaction with the step's lock bound in force. The
// deterministic id the statement requires is taken from the observation
// here.
func keepReplacedLogins(ctx context.Context, q pgSession, o observation, logins []string) (int64, error) {
	if !o.identified() || len(logins) == 0 {
		return 0, nil
	}
	tag, err := q.Exec(ctx, replacedLoginsInsertSQL,
		o.platform, o.userID, o.login, logins, LoginSourceReplaced, ToolVersion, o.deterministicID())
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// The lock bound of a step. A step waits for a lock no longer than the
// server's own deadlock_timeout: one that would wait longer than the
// server waits before it looks for a deadlock is given up (55P03) instead.
// The bound never LENGTHENS a lock_timeout already in force: a positive
// previous value that is shorter stays, and a previous value of zero ("no
// limit") or a longer one takes the server's deadlock_timeout. Both
// settings are read as the server gives them (text with a unit, such as
// 250ms, 1s or 1min, or a bare 0) and compared as intervals; the one that
// is set is one of those two texts, never a duration written here.
//
// The first statement reads the values in force and sets the bound, in
// that order (the CTE is computed before the row that calls set_config is
// projected); the second puts the previous value back. SET LOCAL
// lasts to the end of the TRANSACTION, not of a savepoint, so a step that
// succeeds restores it explicitly; a step that is rolled back to its
// savepoint has it restored by the rollback.
const (
	stepLockBoundSQL = `
		WITH prev AS MATERIALIZED (SELECT current_setting('lock_timeout') AS v,
		                                  current_setting('deadlock_timeout') AS deadlock)
		SELECT prev.v,
		       set_config('lock_timeout',
		                  CASE WHEN prev.v::interval > '0'::interval AND prev.v::interval < prev.deadlock::interval
		                       THEN prev.v ELSE prev.deadlock END,
		                  true)
		FROM prev`
	stepLockRestoreSQL = `SELECT set_config('lock_timeout', $1, true)`
)

// The savepoint of a step inside another transaction. One name serves
// every step: each is released before the next begins.
const (
	observedStepSavepointSQL         = `SAVEPOINT observed_step`
	observedStepSavepointRollbackSQL = `ROLLBACK TO SAVEPOINT observed_step`
	observedStepSavepointReleaseSQL  = `RELEASE SAVEPOINT observed_step`
)

// boundedStepInTx runs one optional step inside tx, in a savepoint of its
// own and under the lock bound.
//
// stepErr is the step's own failure: the savepoint has been rolled back
// (which also put lock_timeout back), the transaction is usable, and the
// caller counts the step as skipped. fatal means the savepoint statements
// themselves failed and the transaction cannot go on, exactly as for the
// batch's other savepoints.
func boundedStepInTx(ctx context.Context, tx pgx.Tx, step func() error) (stepErr, fatal error) {
	if _, err := tx.Exec(ctx, observedStepSavepointSQL); err != nil {
		return nil, err
	}
	var previous, bound string
	stepErr = tx.QueryRow(ctx, stepLockBoundSQL).Scan(&previous, &bound)
	if stepErr == nil {
		stepErr = step()
	}
	if stepErr == nil {
		var restored string
		stepErr = tx.QueryRow(ctx, stepLockRestoreSQL, previous).Scan(&restored)
	}
	if stepErr != nil {
		if _, err := tx.Exec(ctx, observedStepSavepointRollbackSQL); err != nil {
			return stepErr, err
		}
	}
	if _, err := tx.Exec(ctx, observedStepSavepointReleaseSQL); err != nil {
		return stepErr, err
	}
	return stepErr, nil
}

// boundedStepOnPool runs one optional step in a transaction of its own,
// under the lock bound, for the paths that hold no transaction when the
// step is due. SET LOCAL ends with the transaction, so nothing is restored.
// The returned error is the step's failure and never the caller's.
func (s *PostgresStore) boundedStepOnPool(ctx context.Context, step func(tx pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var previous, bound string
	if err := tx.QueryRow(ctx, stepLockBoundSQL).Scan(&previous, &bound); err != nil {
		return err
	}
	if err := step(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// observedTally counts what the steps of one batch (or one resolver) did,
// so that it is reported once and not once a contributor.
type observedTally struct {
	aliasesWritten int
	aliasesMoved   int
	loginsKept     int64
	// An address a live contributor already holds as an alias: left there.
	aliasesLeft int
	leftFor     string // the contributor the address was observed for (the first such)
	leftWith    string // the contributor that holds it
	// A step given up because its lock was not free within the bound.
	lockSkips int
	// A step that failed any other way (a deadlock among them).
	failures     int
	firstFailure error
	failedStep   string
	// Observations a batch did not write, each for a reason that is no
	// failure (reportSkips). They have counters of their own: sent through
	// the batch's first-failure report, one of them would stand in front of
	// a real failure that came after it.
	skippedRowElsewhere   int    // the account's identity row is on another row
	firstRowElsewhere     string // the login of the first such
	identitiesNotAttached int    // a second numbered account of a forge inside one entry
	// An identity of a platform that is not a forge (a git-only host's
	// number, a platform past the int16 range): never attached, and
	// counted apart from a second account (0.29.311, review round 3, I3-F2:
	// 0.29.310 counted it as one, so the line said "second accounts" for
	// an entry that carried a single account).
	identitiesNotOfAForge int
	// skippedNotObserved: entries of a batch that makes no rows whose
	// account has no row (upsertContributorBatch). It has a line of its
	// own, from the caller that asked for such a batch.
	skippedNotObserved int
	// existingRowsOnly is not a count. It is the one instruction a batch's
	// caller gives its entries (upsertContributorBatch), carried here
	// because the tally is what every entry's write is already handed: an
	// entry whose write MADE a contributors row is taken back and counted
	// in skippedNotObserved.
	existingRowsOnly bool
}

// reportSkips logs, once, the observations a batch skipped for a reason
// that is no failure. Nothing is logged when there were none.
func (t *observedTally) reportSkips(logger *slog.Logger) {
	if t.skippedRowElsewhere+t.identitiesNotAttached+t.identitiesNotOfAForge == 0 {
		return
	}
	logger.Info("contributor batch: observations skipped (nothing was written for them)",
		"account_has_a_row_elsewhere", t.skippedRowElsewhere,
		"first_login_with_a_row_elsewhere", t.firstRowElsewhere,
		"second_accounts_inside_one_entry", t.identitiesNotAttached,
		"identities_not_of_a_forge", t.identitiesNotOfAForge)
}

// The names of the two steps in the tally's report.
const (
	stepAlias = "contributors_aliases_observed_address"
	stepLogin = "contributor_login_history_replaced"
)

// noteStepError files a step's failure: a lock that was not free in time is
// a skip, a shutdown is neither and is not reported, anything else is a
// failure. Decided on the SQLSTATE, never on the message.
func (t *observedTally) noteStepError(step string, err error) {
	if err == nil || errors.Is(err, context.Canceled) {
		return
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == lockNotAvailable {
		t.lockSkips++
		return
	}
	t.failures++
	if t.firstFailure == nil {
		t.firstFailure, t.failedStep = err, step
	}
}

// noteAlias files what the alias step did for cntrbID.
func (t *observedTally) noteAlias(outcome aliasOutcome, cntrbID, holder string) {
	switch outcome {
	case aliasWritten:
		t.aliasesWritten++
	case aliasMoved:
		t.aliasesMoved++
	case aliasLeft:
		t.noteLeft(cntrbID, holder)
	}
}

// noteLeft counts an address left with the live contributor that holds it.
func (t *observedTally) noteLeft(cntrbID, holder string) {
	t.aliasesLeft++
	if t.leftFor == "" {
		t.leftFor, t.leftWith = cntrbID, holder
	}
}

// problems is how many things the tally holds that an operator is told of.
func (t *observedTally) problems() int { return t.aliasesLeft + t.lockSkips + t.failures }

// report logs the tally once: what was kept, at DEBUG, and one WARN for
// everything left, skipped or failed, with its counts and the first pair.
// Nothing is logged for a tally that holds nothing.
func (t *observedTally) report(logger *slog.Logger, where string) {
	if t.aliasesWritten+t.aliasesMoved > 0 || t.loginsKept > 0 {
		logger.Debug("contributor observation kept",
			"where", where,
			"aliases_written", t.aliasesWritten,
			"aliases_moved_from_deleted", t.aliasesMoved,
			"replaced_logins_kept", t.loginsKept)
	}
	if t.problems() == 0 {
		return
	}
	attrs := []any{
		"where", where,
		"addresses_left_with_another_contributor", t.aliasesLeft,
		"steps_skipped_lock_not_free", t.lockSkips,
		"steps_failed", t.failures,
	}
	if t.aliasesLeft > 0 {
		attrs = append(attrs, "first_left_observed_for", t.leftFor, "first_left_held_by", t.leftWith)
	}
	if t.firstFailure != nil {
		attrs = append(attrs, "first_failed_step", t.failedStep, "first_failure", t.firstFailure)
	}
	logger.Warn("contributor observation: addresses or replaced logins not kept (nothing was moved; the contributor writes are complete)", attrs...)
}

// reportAtDoublings is report for a tally with no end to report at (a
// resolver lives as long as its collection run): it logs when the number
// of problems reaches 1, 2, 4, 8, ..., so that a run reports a handful of
// times whatever it meets, each time with the running counts.
func (t *observedTally) reportAtDoublings(logger *slog.Logger, where string, before int) {
	now := t.problems()
	if now == before || bits.OnesCount(uint(now)) != 1 {
		return
	}
	t.report(logger, where)
}

// keepReplacedLoginsInTx is the replaced-login step inside tx, for the
// logins a report gave: in its savepoint, under the lock bound, and filed
// in the tally. Nothing is sent for no logins. The rows are counted as
// kept once the step has SUCCEEDED; a step that wrote them and then failed
// is rolled back to its savepoint and counts as the failure it is. A
// non-nil return is fatal to the transaction (the savepoint statements
// failed).
func keepReplacedLoginsInTx(ctx context.Context, tx pgx.Tx, o observation, logins []string, tally *observedTally) error {
	if len(logins) == 0 {
		return nil
	}
	var kept int64
	stepErr, fatal := boundedStepInTx(ctx, tx, func() error {
		var err error
		kept, err = keepReplacedLogins(ctx, tx, o, logins)
		return err
	})
	if fatal != nil {
		return fatal
	}
	if stepErr != nil {
		tally.noteStepError(stepLogin, stepErr)
		return nil
	}
	tally.loginsKept += kept
	return nil
}

// keepObservedInTx runs the two steps for one contributor of a transaction
// that has just written it: rep is what that write reported. Nothing is
// sent unless the report shows a replaced login to keep or an address
// nobody live holds. A non-nil return is fatal to the transaction (its
// savepoint statements failed); a step's own failure is in the tally.
func keepObservedInTx(ctx context.Context, tx pgx.Tx, cntrbID string, o observation, rep *observedReport, tally *observedTally) error {
	if !o.identified() || !rep.known {
		return nil
	}
	if err := keepReplacedLoginsInTx(ctx, tx, o, rep.replacedLogins, tally); err != nil {
		return err
	}
	switch need, holder := rep.aliasNeedOf(cntrbID, o); need {
	case aliasHeldByAnother:
		tally.noteLeft(cntrbID, holder)
	case aliasSend:
		var outcome aliasOutcome
		var heldBy string
		stepErr, fatal := boundedStepInTx(ctx, tx, func() error {
			var err error
			outcome, heldBy, err = keepObservedAddress(ctx, tx, cntrbID, o)
			return err
		})
		if fatal != nil {
			return fatal
		}
		if stepErr != nil {
			tally.noteStepError(stepAlias, stepErr)
			return nil
		}
		tally.noteAlias(outcome, cntrbID, heldBy)
	}
	return nil
}

// keepObservedAddressOnPool is the alias step for a path that holds no
// transaction (the contributor resolver): the same decision from the
// report, the same statements, in a transaction of their own under the
// same lock bound. It returns nothing: whatever happens is in the tally,
// and the caller's resolution stands.
func (s *PostgresStore) keepObservedAddressOnPool(ctx context.Context, cntrbID string, o observation, rep *observedReport, tally *observedTally) {
	switch need, holder := rep.aliasNeedOf(cntrbID, o); need {
	case aliasHeldByAnother:
		tally.noteLeft(cntrbID, holder)
	case aliasSend:
		var outcome aliasOutcome
		var heldBy string
		err := s.boundedStepOnPool(ctx, func(tx pgx.Tx) error {
			var err error
			outcome, heldBy, err = keepObservedAddress(ctx, tx, cntrbID, o)
			return err
		})
		if err != nil {
			tally.noteStepError(stepAlias, err)
			return
		}
		tally.noteAlias(outcome, cntrbID, heldBy)
	}
}
