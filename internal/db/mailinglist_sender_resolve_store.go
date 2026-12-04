// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"

	"github.com/jackc/pgx/v5"
)

// mailinglist_sender_resolve_store.go is the store layer for Phase 2 of the
// mailing-list subsystem (summary/12 §5): the runMailingListSenderResolve
// ticker takes mailing-list senders the DB can't resolve, runs them through
// the shared email→identity chain (Search + global commit-search), and
// links/creates the contributor on a hit. This file supplies the candidate
// selection, the per-sender cooldown/outcome stamp, and the link helper.

// SenderResolveCandidate is one mailing-list sender that needs API resolution:
// it appears on >= the message threshold of mailing-list messages, the DB
// can't already resolve it, and it's past its cooldown.
type SenderResolveCandidate struct {
	SenderEmail string
	MsgCount    int64
	// HumanClass is true when the sender has sent at least one message that is
	// NOT bot-relayed (i.e. not issue_event/github_mirror/commit_notify) — the
	// signal that the sender address is a human, not a Jira/GitBox/CI relay.
	// Phase 4 creates an email-only contributor only for HumanClass senders.
	HumanClass bool
}

// GetMailingListSenderResolveCandidates returns sender emails worth an API
// resolution attempt: appearing on >= minMessages email_message rows, NOT
// already resolvable from the DB (no matching contributor by
// cntrb_email/canonical and no alias), and either never attempted or past the
// cooldown. Ordered by message count desc (resolve the most-active senders
// first), capped at limit.
func (s *PostgresStore) GetMailingListSenderResolveCandidates(ctx context.Context, minMessages int, cooldownSeconds float64, limit int) ([]SenderResolveCandidate, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT em.sender_email, count(*) AS cnt,
		       bool_or(em.msg_class NOT IN ('issue_event','github_mirror','commit_notify')) AS human_class
		FROM aveloxis_data.email_message em
		LEFT JOIN aveloxis_ops.mailing_list_sender_resolve r ON r.sender_email = em.sender_email
		WHERE em.sender_email <> ''
		  AND COALESCE(r.resolved, FALSE) = FALSE
		  AND (r.last_attempt_at IS NULL OR r.last_attempt_at < NOW() - make_interval(secs => $1))
		  AND NOT EXISTS (
		      SELECT 1 FROM aveloxis_data.contributors c
		      WHERE COALESCE(c.cntrb_deleted, 0) = 0
		        AND (c.cntrb_email = em.sender_email OR c.cntrb_canonical = em.sender_email)
		  )
		  AND NOT EXISTS (
		      -- Copilot round 29 (PR #193): only an alias owned by an ACTIVE
		      -- contributor excludes the sender. The resolver's alias arm
		      -- requires cntrb_deleted = 0, so an alias pointing at a
		      -- soft-deleted merge loser resolves NOTHING — excluding on its
		      -- mere existence removed the sender from the retry pool
		      -- forever while their messages stayed unattributed.
		      SELECT 1 `+fmt.Sprintf(activeAliasOwnerCoreSQL, "em.sender_email")+`
		  )
		GROUP BY em.sender_email, r.last_attempt_at, r.resolved
		HAVING count(*) >= $2
		   -- The SQL twin, NOT the Go-side predicate: only the DB knows
		   -- "sender IS a registered list address" (DMARC-munged From headers
		   -- put list addresses on human mail — the I5 phantom-mint find).
		   -- In HAVING, not WHERE: the predicate depends only on the group
		   -- key, and per-row evaluation would run its registered-list
		   -- EXISTS ~13M times per hourly tick on the mailing-list
		   -- deployment (the v0.27.53/54 CPU class; review find #1).
		   AND NOT aveloxis_data.is_automation_email(em.sender_email)
		ORDER BY count(*) DESC
		LIMIT $3`, cooldownSeconds, minMessages, limit)
	if err != nil {
		return nil, fmt.Errorf("sender-resolve candidates: %w", err)
	}
	defer rows.Close()
	var out []SenderResolveCandidate
	for rows.Next() {
		var c SenderResolveCandidate
		if err := rows.Scan(&c.SenderEmail, &c.MsgCount, &c.HumanClass); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// emailContributorLockClass is the advisory-lock NAMESPACE for
// CreateEmailOnlyContributor. The two-arg pg_advisory_xact_lock(int,int)
// uses a lock space DISTINCT from the int64 pg_advisory_xact_lock(bigint)
// locks (migrate / Jira registration), so there is no cross-collision.
const emailContributorLockClass int32 = 0x41564C45 // "AVLE"

// emailContributorLockObj hashes the normalized email to the second lock
// key. An objID collision merely serializes two unrelated emails — harmless.
func emailContributorLockObj(email string) int32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(strings.ToLower(email)))
	return int32(h.Sum32())
}

// activeAliasOwnerCoreSQL is the ONE spelling (SR-17, code-review round
// 2026-09-06) of "this alias is owned by an ACTIVE contributor" — the
// predicate the candidate anti-join, the create-path probe, and the belt
// re-read must all agree on (they were three inline spellings before; a
// drift would make the retry pool disagree with the resolver about which
// aliases count). %s is the alias-email expression (a parameter or a
// correlated column).
const activeAliasOwnerCoreSQL = `FROM aveloxis_data.contributors_aliases a
		JOIN aveloxis_data.contributors c2 ON c2.cntrb_id = a.cntrb_id
		WHERE a.alias_email = %s AND COALESCE(c2.cntrb_deleted, 0) = 0`

// SenderResolveAuditSQL counts mailing-list senders stamped resolved with a
// login but no active alias — a link that never happened (the 0.29.68
// deploy checklist's audit step). One spelling of "active alias" with the
// candidate query (activeAliasOwnerCoreSQL, SR-17).
func SenderResolveAuditSQL() string {
	return `SELECT count(*) FROM aveloxis_ops.mailing_list_sender_resolve r WHERE r.resolved AND r.resolved_login <> '' AND NOT EXISTS (SELECT 1 ` +
		strings.Join(strings.Fields(fmt.Sprintf(activeAliasOwnerCoreSQL, "r.sender_email")), " ") + `)`
}

// ensureAliasTx is the tx-scoped twin of EnsureContributorAlias — it must run
// INSIDE ensureEmailOnlyContributorTx's transaction so the alias write is
// covered by the same advisory lock. The alias row carries the origin's
// provenance.
func ensureAliasTx(ctx context.Context, tx pgx.Tx, cntrbID, aliasEmail string, origin emailOnlyOrigin) error {
	// Round 29 + code-review round (2026-09-06): the shared two-statement
	// spelling (SR-17 — see contributorAliasInsertSQL's rationale in
	// commit_resolver_store.go). The repair reassigns a stale alias whose
	// owner is a soft-deleted merge loser; within a transaction each
	// statement still takes a fresh READ COMMITTED snapshot, so a rival
	// creator committed while we blocked is visible to the repair's
	// dead-owner guard and an ACTIVE owner is never stolen.
	tag, err := tx.Exec(ctx, contributorAliasInsertSQL,
		cntrbID, aliasEmail, origin.toolSource, origin.dataSource)
	if err != nil {
		return fmt.Errorf("ensure alias %q: %w", aliasEmail, err)
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, contributorAliasRepairSQL,
		cntrbID, aliasEmail, origin.toolSource, origin.dataSource); err != nil {
		return fmt.Errorf("repair alias %q: %w", aliasEmail, err)
	}
	return nil
}

// CreateEmailOnlyContributor materializes a contributor for a mailing-list
// sender we could not resolve to a platform identity (Phase 4 / §5g 2a). The
// row is email-only: random cntrb_id, cntrb_login/gh_login empty, cntrb_email +
// cntrb_canonical = the sender address. This is the same shape commit authors
// get when only an email is known, and it makes the sender countable in
// per-repo contributor analytics. Because gh_user_id stays NULL with a non-
// empty cntrb_email, the row matches GetContributorsNeedingSearch and rides the
// existing convergence ticker (LinkContributorToGitHubUser upgrades/merges it
// in place if the person's GitHub identity is found later). Idempotent: returns
// an existing contributor when the email already resolves. Returns "" for an
// empty/invalid email (caller skips).
func (s *PostgresStore) CreateEmailOnlyContributor(ctx context.Context, email string) (string, error) {
	email = strings.TrimSpace(email)
	if email == "" || !strings.Contains(email, "@") {
		return "", nil
	}
	var id string
	// One transaction for the one address. withRetry handles a 40P01 on
	// the insert; the advisory lock releases on rollback.
	if err := s.withRetry(ctx, func(ctx context.Context) error {
		id = ""
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if id, err = ensureEmailOnlyContributorTx(ctx, tx, email, "", mailingListSenderOrigin); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}); err != nil {
		return "", err
	}
	return id, nil
}

// emailOnlyOrigin is who asks for an email-only contributor: the
// provenance its rows carry and how the address is compared with what is
// stored.
type emailOnlyOrigin struct {
	// toolSource and dataSource are written on a contributor row and on an
	// alias row this origin makes.
	toolSource, dataSource string
	// anyCase: the address finds a live contributor that holds it as its
	// own cntrb_email or as an alias in ANY letter case, and a contributor
	// found by its own address is returned as it is, with no alias written
	// for it. Without it the lookups are the exact ones the mailing-list
	// path has always made, and the alias of a contributor found by its own
	// address is ensured.
	anyCase bool
}

// mailingListSenderOrigin is CreateEmailOnlyContributor's: a mailing-list
// sender. Its statements and their outcomes are those of every release
// since the path was built.
var mailingListSenderOrigin = emailOnlyOrigin{toolSource: MailingListToolSource, dataSource: "Mailing List"}

// emailOnlyOwnHolderSQL is the ONE spelling of "the live contributor that
// holds this address as its own" for the any-case origins: cntrb_email in
// any letter case (idx_contributors_email_lower), or cntrb_canonical
// exactly (idx_contributors_canonical_lookup; no index serves its lower
// case). %[1]s is the address expression. A scalar: the least cntrb_id of
// the holders, NULL when there is none, so that two sessions and two runs
// name the same row.
const emailOnlyOwnHolderSQL = `(SELECT MIN(c.cntrb_id::text) FROM aveloxis_data.contributors c
		WHERE COALESCE(c.cntrb_deleted, 0) = 0
		  AND (LOWER(c.cntrb_email) = LOWER(%[1]s) OR c.cntrb_canonical = %[1]s))`

// activeAliasOwnerAnyCaseSQL is activeAliasOwnerCoreSQL with the address
// compared without letter case (idx_contributors_aliases_email_lower). It
// is derived from that spelling, so the join and the live-owner rule stay
// written once (TestActiveAliasOwnerAnyCaseIsDerivedFromTheCore).
var activeAliasOwnerAnyCaseSQL = strings.Replace(activeAliasOwnerCoreSQL,
	activeAliasOwnerExactMatch, "LOWER(a.alias_email) = LOWER(%s)", 1)

// activeAliasOwnerExactMatch is the comparison of activeAliasOwnerCoreSQL
// that the any-case spelling replaces.
const activeAliasOwnerExactMatch = "a.alias_email = %s"

// emailOnlyAliasHolderSQL is the scalar twin of emailOnlyOwnHolderSQL for
// the alias side: the least cntrb_id of the live contributors that hold
// the address expression as an alias in any letter case, NULL for none.
func emailOnlyAliasHolderSQL(addressExpr string) string {
	return `(SELECT MIN(a.cntrb_id::text) ` + fmt.Sprintf(activeAliasOwnerAnyCaseSQL, addressExpr) + `)`
}

// emailOnlyHoldersSQL reads both holders of address $1 in one statement:
// the own-address holder and the alias holder, each the empty string for
// none.
var emailOnlyHoldersSQL = `SELECT COALESCE(` + fmt.Sprintf(emailOnlyOwnHolderSQL, "$1") + `, ''),
		       COALESCE(` + emailOnlyAliasHolderSQL("$1") + `, '')`

// emailOnlyContributorInsertSQL makes the email-only contributor: a random
// cntrb_id, NO login (cntrb_login and gh_login are the empty string: the
// row is a person known by an address, and a name is never a login),
// cntrb_email and cntrb_canonical the address $1, cntrb_full_name $2 (the
// empty string when the origin knows no name), provenance $3 and $4.
const emailOnlyContributorInsertSQL = `
			INSERT INTO aveloxis_data.contributors
				(cntrb_id, cntrb_login, gh_login, cntrb_email, cntrb_canonical,
				 cntrb_full_name, tool_source, data_source, data_collection_date)
			VALUES (gen_random_uuid(), '', '', $1, $1,
				$2, $3, $4, NOW())
			RETURNING cntrb_id::text`

// ensureEmailOnlyContributorTx is the ONE writer of an email-only
// contributor, for one address, inside the caller's transaction:
// CreateEmailOnlyContributor runs it in a transaction of its own, and
// EnsureGitAuthorContributors runs it for each address of a chunk in one
// transaction. It returns the cntrb_id of the live contributor the address
// stands for, which it made only when nobody held the address. The caller
// commits; any error leaves the transaction to be rolled back.
//
// Copilot round 28 (PR #193): SERIALIZE all creators for this email.
// Without the lock two scheduler processes both miss the probes below,
// both INSERT a contributor, and EnsureContributorAlias's
// ON CONFLICT (alias_email) DO NOTHING then leaves a DUPLICATE active
// contributor for one email — the loser's row owns no alias, so the
// direct attribution arm is ambiguous. The whole probe-then-create runs
// in ONE transaction under a per-email advisory xact lock, and the
// returned id is the contributor the alias actually points at. The lock
// key is of the address in lower case, so the two letter cases of one
// address wait for each other too.
func ensureEmailOnlyContributorTx(ctx context.Context, tx pgx.Tx, email, fullName string, origin emailOnlyOrigin) (string, error) {
	var id string
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`,
		emailContributorLockClass, emailContributorLockObj(email)); err != nil {
		return "", err
	}

	if origin.anyCase {
		// Probe INSIDE the lock, both holders in one statement. A holder
		// by its own address is that person, whatever its login and
		// whatever its row otherwise holds: it is returned untouched (no
		// alias is written for a row this path did not make). Then a
		// live alias owner. A lookup error is not "nobody" (SR-5).
		var own, alias string
		if err := tx.QueryRow(ctx, emailOnlyHoldersSQL, email).Scan(&own, &alias); err != nil {
			return "", fmt.Errorf("email-only holders of %q: %w", email, err)
		}
		if own != "" {
			return own, nil
		}
		if alias != "" {
			return alias, nil
		}
	} else {
		// Re-probe INSIDE the lock — a concurrent creator that already
		// committed is now visible.
		if e := tx.QueryRow(ctx, `
			SELECT cntrb_id::text FROM aveloxis_data.contributors
			WHERE COALESCE(cntrb_deleted, 0) = 0 AND (cntrb_email = $1 OR cntrb_canonical = $1)
			LIMIT 1`, email).Scan(&id); e == nil && id != "" {
			if aerr := ensureAliasTx(ctx, tx, id, email, origin); aerr != nil {
				return "", aerr
			}
			return id, nil
		}
		// Round 29 (PR #193): the alias probe must require an ACTIVE owner —
		// an alias pointing at a soft-deleted merge loser resolves nothing
		// (the resolver's alias arm filters cntrb_deleted=0), so returning
		// its dead owner here would hand back an unusable id; fall through
		// to the create path, whose alias upsert REASSIGNS the stale row.
		if e := tx.QueryRow(ctx,
			`SELECT a.cntrb_id::text `+fmt.Sprintf(activeAliasOwnerCoreSQL, "$1")+` LIMIT 1`,
			email).Scan(&id); e == nil && id != "" {
			return id, nil
		}
	}

	// Create — the lock serializes the callers of this function;
	// UNLOCKED alias writers can still race us, which the belt below
	// resolves (adopt the alias's actual owner, drop our insert).
	if e := tx.QueryRow(ctx, emailOnlyContributorInsertSQL,
		email, fullName, origin.toolSource, origin.dataSource).Scan(&id); e != nil {
		return "", fmt.Errorf("create email-only contributor %q: %w", email, e)
	}
	if aerr := ensureAliasTx(ctx, tx, id, email, origin); aerr != nil {
		return "", aerr
	}
	// Code-review round (2026-09-06): the belt re-read is LOAD-BEARING,
	// not best-effort. An UNLOCKED alias writer (the commit resolver,
	// LinkMailingListSender) can commit this alias_email pointing at a
	// DIFFERENT active contributor while we hold the per-email lock —
	// the repair's dead-owner guard then correctly refuses to steal,
	// and committing OUR insert anyway would leave a duplicate active
	// email-only contributor owning no alias (permanently excluded
	// from the repair pool by the candidates query's first anti-join).
	// So: read who actually owns the alias; if it is not our insert,
	// DELETE our own row (nothing references it yet — it was created
	// in this transaction) and adopt the owner. Errors surface —
	// a silently-aborted tx would defeat withRetry's 40P01
	// classification (Commit reports ErrTxCommitRollback, not the
	// PgError).
	var owner string
	berr := tx.QueryRow(ctx,
		`SELECT a.cntrb_id::text `+fmt.Sprintf(activeAliasOwnerCoreSQL, "$1")+` LIMIT 1`,
		email).Scan(&owner)
	switch {
	case berr == nil && owner != "" && owner != id:
		if _, derr := tx.Exec(ctx,
			`DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, id); derr != nil {
			return "", fmt.Errorf("drop duplicate email-only contributor %q: %w", email, derr)
		}
		id = owner
	case berr != nil && !errors.Is(berr, pgx.ErrNoRows):
		return "", fmt.Errorf("belt re-read for %q: %w", email, berr)
	}
	return id, nil
}

// MarkSenderResolveAttempt records the outcome of one resolution attempt.
// resolved=true is terminal (the candidate query's `COALESCE(r.resolved,
// FALSE) = FALSE` excludes it; the operator reset, the v0.29.2 re-open
// heal and — two processes only — a cooldown stamp racing a terminal one
// write it back); resolved=false stamps last_attempt_at so the sender exits the
// candidate pool until the cooldown elapses. On a terminal stamp source and
// login are taken from the stamp, empty or not (a bot, an invalid address
// and an email-only contributor are terminal too); a cooldown stamp writes
// resolved = false, advances last_attempt_at and KEEPS the earlier source
// and login (the DO UPDATE's ELSE arms;
// TestMarkSenderResolveAttemptCooldownKeepsTheEarlierOutcome).
func (s *PostgresStore) MarkSenderResolveAttempt(ctx context.Context, email string, resolved bool, source, login string) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO aveloxis_ops.mailing_list_sender_resolve
			(sender_email, last_attempt_at, resolved, resolved_source, resolved_login)
		VALUES ($1, NOW(), $2, $3, $4)
		ON CONFLICT (sender_email) DO UPDATE SET
			last_attempt_at = NOW(),
			resolved        = EXCLUDED.resolved,
			resolved_source = CASE WHEN EXCLUDED.resolved THEN EXCLUDED.resolved_source
			                       ELSE aveloxis_ops.mailing_list_sender_resolve.resolved_source END,
			resolved_login  = CASE WHEN EXCLUDED.resolved THEN EXCLUDED.resolved_login
			                       ELSE aveloxis_ops.mailing_list_sender_resolve.resolved_login END`,
		email, resolved, source, login)
	if err != nil {
		return fmt.Errorf("mark sender resolve attempt %q: %w", email, err)
	}
	return nil
}

// accountHasALiveHomeSQL says whether a GitHub account ($1; 0 for a login
// alone) has a live row: its identity row's contributor, or the row at its
// derived id ($2), live. Platform 1, a literal: a sender is resolved through
// the github.com address search, so its accounts are github.com's
// (summary/77).
const accountHasALiveHomeSQL = `
	SELECT EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities i
	               JOIN aveloxis_data.contributors c ON c.cntrb_id = i.cntrb_id
	               WHERE i.platform_id = 1 AND i.platform_user_id = $1 AND $1 > 0
	                 AND COALESCE(c.cntrb_deleted, 0) = 0)
	    OR EXISTS (SELECT 1 FROM aveloxis_data.contributors d
	               WHERE d.cntrb_id = $2::uuid AND COALESCE(d.cntrb_deleted, 0) = 0)`

// ErrSenderRowMergedAway is LinkMailingListSender's answer when a merge
// soft-deleted the sender's row while the link wrote it (review 31,
// R31-5): nothing was linked, and the caller retries at its next tick
// (no cooldown: the row the merge kept is there to link to).
var ErrSenderRowMergedAway = errors.New("the sender's row was merged away during the link")

// ErrNoStableIdentity is LinkMailingListSender's answer when no live row is
// the sender's to link to: a login with no contributor row and no forge id
// (nothing written), a login several live rows carry, an account whose
// identity row is on a soft-deleted row or that is on two live rows, or an
// account whose only row is a soft-deleted one at its derived id (that row
// was written by the upsert; the alias was refused). The sender was NOT
// linked (SR-18), and the caller cools it down.
var ErrNoStableIdentity = errors.New("no stable identity for the sender's login")

// LinkMailingListSender materializes the contributor for a resolved sender:
// it upserts the contributor for (login, ghUserID) — reusing UpsertContributorFull
// so a login already held under a different cntrb_id is updated in place — then
// records the sender email as an alias and backfills the canonical email. After
// this, the existing BackfillMailingListSenderIDs ticker stamps the sender's
// cntrb_id onto their already-written messages rows. Returns the contributor's
// cntrb_id. A login with no ghUserID and no existing contributor row, or one
// that several live rows carry (a login does not say which of them the
// sender is: FindContributorIDByLogin), is ErrNoStableIdentity: nothing is
// written, and the caller must not record a link (it may record the 30-day
// cooldown; the login may gain a row, or come down to one, later).
func (s *PostgresStore) LinkMailingListSender(ctx context.Context, senderEmail, login string, ghUserID int64) (string, error) {
	if login == "" {
		// The wiring never passes an empty login; typed all the same (review
		// round 8): a nil error here would be stamped as a link.
		return "", fmt.Errorf("%w: empty login", ErrNoStableIdentity)
	}
	var cntrbID string
	if ghUserID > 0 {
		id, err := gitHubUser(ghUserID).contributorID()
		if err != nil {
			return "", err
		}
		cntrbID = id
	} else {
		// No numeric id (an ID-less login@users.noreply.github.com address;
		// the commit search returns a null author as a no-hit, never as a
		// login): only proceed if the login already exists, so we never mint
		// a non-deterministic UUID for a maybe-duplicate person.
		// A lookup ERROR is not "no identity" (SR-5; review round 5 of the
		// worklist batch): on a nil error the caller stamps the sender
		// resolved — TERMINAL, out of the retry pool for good — and counts
		// it linked, so a swallowed failure recorded a link that never
		// happened (worse than item 18's 30-day cooldown).
		existing, err := s.FindContributorIDByLogin(ctx, login, ghUserID)
		if err != nil {
			return "", err
		}
		if existing == "" {
			// Nothing was written; the caller must not read this as a link
			// (review round 7): through v0.29.67 this returned ("", nil), and
			// the wiring stamped the sender resolved — terminal — with the
			// login and no alias, and counted it linked. Typed, so the caller
			// cannot mistake the skip for a link (SR-18).
			return "", fmt.Errorf("%w: login %q has no contributor row, or several live rows carry it, and the forge gave no numeric id", ErrNoStableIdentity, login)
		}
		cntrbID = existing
	}
	_, actualID, err := s.UpsertContributorFull(ctx, cntrbID, login, ghUserID, senderEmail)
	if errors.Is(err, ErrAccountOnADeletedRow) || errors.Is(err, ErrAccountOnTwoLiveRows) {
		// No live row is the account's to link the sender to (review 18,
		// M2 and L4): not linked, as a login with no row is not.
		return "", fmt.Errorf("%w: %w", ErrNoStableIdentity, err)
	}
	if err != nil {
		return "", err
	}
	if senderEmail != "" {
		if err := s.EnsureContributorAlias(ctx, actualID, senderEmail, MailingListToolSource, "Mailing List"); err != nil {
			if errors.Is(err, ErrContributorRowIsDeleted) {
				// The row is soft-deleted (review 28, F6). Retried at the next
				// tick only when the account now HAS a live row to link to (a
				// merge took the row during this link and kept the account on
				// its winner; review 31, R31-5). A row that was dead already
				// (an account whose derived-id row is a legacy loser, with no
				// live row) answers the same at every tick: the cooldown, or
				// it is written again every tick and takes the batch (review
				// 34, R34-1).
				//
				// A sender known by its login alone (no forge number) reached
				// a LIVE row (FindContributorIDByLogin answers live rows only),
				// so a dead row here is a merge during the link: retried, and
				// the next tick's lookup links the sender or cools it down
				// (review 36, R36-1: the test below reads only that dead row
				// for a login alone, and answered the cooldown).
				live := ghUserID <= 0
				if !live {
					if lerr := s.pool.QueryRow(ctx, accountHasALiveHomeSQL, ghUserID, cntrbID).Scan(&live); lerr != nil {
						return "", fmt.Errorf("read whether the account has a live row: %w", lerr)
					}
				}
				if live {
					return "", fmt.Errorf("%w: %w", ErrSenderRowMergedAway, err)
				}
				return "", fmt.Errorf("%w: %w", ErrNoStableIdentity, err)
			}
			return actualID, err
		}
		// Best-effort canonical backfill: the method keeps an existing
		// non-empty canonical (cntrb_canonical IS NULL OR length < 2). A
		// failure leaves cntrb_canonical empty — attribution still works
		// through the alias — and is logged the way ensureAlias logs its own
		// write failures (WARN; review round 6); a cancelled context is a
		// stop, not a defect.
		// A row soft-deleted since the alias gets no canonical (review 34,
		// R34-5): the link stands as written; logged at debug.
		if err := s.SetContributorCanonical(ctx, actualID, senderEmail); errors.Is(err, ErrContributorRowIsDeleted) {
			s.logger.Debug("mailing-list sender linked; the row was merged away before its canonical address was written", "cntrb_id", actualID)
		} else if err != nil && !errors.Is(err, context.Canceled) {
			s.logger.Warn("mailing-list sender linked but canonical backfill failed", "cntrb_id", actualID, "error", err)
		}
	}
	return actualID, nil
}
