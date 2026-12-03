// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Store methods supporting the v0.19.2 search-resolve background task.
//
// Pipeline:
//   1. Scheduler ticker fires (default once per hour).
//   2. runSearchResolve calls GetContributorsNeedingSearch(limit=N).
//   3. For each row: SearchUserByEmail. On hit, LinkContributorToGitHubUser.
//      On no-hit, or an error platform.IsDefinitiveAnswer accepts (a
//      rejected query), MarkContributorSearchAttempted; any other error
//      is left unstamped and retried next tick (v0.29.55).
//   4. cntrb_last_search_attempted_at stamps the row, excluding it
//      from future batches until the cooldown elapses.
//
// Critical contract for LinkContributorToGitHubUser: the function
// must NOT change cntrb_id (would orphan FK references in 16+ child
// tables) or cntrb_login (would re-enter the partial-unique-index
// collision class this whole feature is designed to avoid). Only
// gh_user_id, gh_login, and the audit columns are touched.

package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/jackc/pgx/v5"
)

// SearchResolveCandidate is a contributor row eligible for
// search-API resolution: has an email, lacks a platform user ID.
type SearchResolveCandidate struct {
	CntrbID string
	Email   string
}

// SearchResolveCooldown is the minimum interval between search
// attempts for the same contributor. Mirrors EnrichmentCooldown's
// 30-day window — a user whose email genuinely doesn't resolve to
// a GitHub account today is unlikely to suddenly resolve tomorrow,
// and re-trying soon wastes the 30/min/token search budget.
const SearchResolveCooldown = "30 days"

// GetContributorsNeedingSearch returns up to limit contributors with
// non-empty email, no gh_user_id, and either never-attempted or
// past-cooldown last_search_attempted_at. Excludes noreply emails
// (users.noreply.github.com et al.) — they're guaranteed search
// misses and would waste the rate limit.
// mergeLoserAliasRepointSQL (code-review round 2026-09-06, finding 5 —
// the ROOT CAUSE of the stale-alias class): every merge soft-deletes the
// loser but used to leave the loser's OWN contributors_aliases rows
// pointing at the now-dead cntrb_id. The resolver's alias arm filters to
// ACTIVE owners, so each merge manufactured aliases that resolved
// nothing while blocking re-creation (round 29's symptom). Repointing
// them to the winner INSIDE the merge transaction kills the class at
// the source. ONE spelling (SR-17), shared by all three merge paths
// (LinkContributorToGitHubUser, RenameContributorGhLogin, and
// cntrb_id_merge.go's MergeCntrbIDCollisionsBatch).
const mergeLoserAliasRepointSQL = `
		UPDATE aveloxis_data.contributors_aliases
		SET cntrb_id = $1::uuid, data_collection_date = NOW()
		WHERE cntrb_id = $2::uuid`

// ErrContributorIsAnotherAccount is returned when the contributor row a GitHub account was
// to be linked to, or relabelled for, belongs to ANOTHER numbered GitHub
// account (it carries another GitHub user number in its mirror column, in
// an identity row, or as the number its own id derives from). Nothing of
// the account was written to the row. The link leaves its attempt stamp, so
// the caller counts the result and does not search the address again
// before the cooldown.
var ErrContributorIsAnotherAccount = errors.New("the contributor row belongs to another numbered GitHub account")

// GetContributorsNeedingSearch returns the rows the address search asks
// GitHub about: live rows with an address and no GitHub user number.
//
// "No GitHub user number" is the whole row (carriesNoGitHubUserSetwiseSQL,
// forge_user.go), not the mirror column alone: a row with a numbered GitHub
// identity row, or at a GitHub derived id, already IS a GitHub user. The
// resolver made such rows with an empty gh_user_id for years, this query
// read the empty column as "unknown", and the search then returned any
// account with the row's public address (an organisation the person owns,
// a second account), which the link wrote into the row. Those rows are
// not rewritten; they are no longer asked about.
//
// The condition is the set-wise spelling: this statement reads the whole
// table, and with the lateral reading of the row's numbers in it the scan
// was not run in parallel and took three times as long.
func (s *PostgresStore) GetContributorsNeedingSearch(ctx context.Context, limit int) ([]SearchResolveCandidate, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT cntrb_id::text, cntrb_email
		FROM aveloxis_data.contributors
		WHERE COALESCE(cntrb_deleted, 0) = 0
		  AND cntrb_email != ''
		  AND gh_user_id IS NULL
		  AND cntrb_email NOT LIKE '%noreply%'
		  AND cntrb_email NOT LIKE '%no-reply%'
		  AND (cntrb_last_search_attempted_at IS NULL
		       OR cntrb_last_search_attempted_at < NOW() - INTERVAL '`+SearchResolveCooldown+`')
		  AND `+carriesNoGitHubUserSetwiseSQL+`
		ORDER BY data_collection_date DESC NULLS LAST
		LIMIT $1`, limit, int16(model.PlatformGitHub))
	if err != nil {
		return nil, fmt.Errorf("get contributors needing search: %w", err)
	}
	defer rows.Close()

	var out []SearchResolveCandidate
	for rows.Next() {
		var c SearchResolveCandidate
		if err := rows.Scan(&c.CntrbID, &c.Email); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// LinkContributorToGitHubUser applies a successful search hit to an
// existing contributor row: backfills gh_user_id and gh_login,
// inserts a contributor_identities row so the next (platform_id,
// platform_user_id) lookup hits the cache directly, and stamps
// cntrb_last_search_attempted_at.
//
// Critical: does NOT modify cntrb_id (would orphan 16+ FK columns)
// or cntrb_login (would trip idx_contributors_login when the
// resolved login differs from the row's stored login). The two
// columns stay where they are; only the platform-identity backfill
// happens here.
//
// If contributor_identities already has a row for (gh, ghUserID)
// pointing to a different cntrb_id, the INSERT silently does
// nothing (ON CONFLICT DO NOTHING) — that's a sign of a
// pre-existing duplicate the caller can't safely merge from here.
//
// A row that belongs to ANOTHER numbered GitHub account is left alone:
// nothing of this account is written to it, nothing is merged, the search
// attempt is stamped, and ErrContributorIsAnotherAccount is returned
// ("The address search" in docs/architecture/contributor-resolution.md).
func (s *PostgresStore) LinkContributorToGitHubUser(ctx context.Context, cntrbID, login string, ghUserID int64) error {
	// A GitHub user id that is not positive names nobody (0.29.217, review
	// round 10, S10-3). Bound as it came, 0 would be written over a NULL
	// gh_user_id, which fill-only then keeps, and would make the identity
	// row (1, 0) that every login-only reference collapses onto
	// (v0.27.108). The callers stop it; the store is where it cannot pass
	// (SR-18).
	if ghUserID <= 0 {
		return fmt.Errorf("link contributor: GitHub user id %d names no user", ghUserID)
	}
	// The link is done over when its identity INSERT found the account's
	// identity row on ANOTHER row than the one it had just linked
	// (errIdentityOwnerAppeared): another session made that row while this
	// one was choosing its candidates (the account was observed acting).
	// The transaction is rolled back, so nothing of the link is left, and
	// the second attempt reads that row among its candidates and merges as
	// it would have. ONE more attempt: a second mismatch is the standing
	// case of an identity row on a row that is no candidate (a soft-deleted
	// row, or one that carries another number), which the link leaves as it
	// always did.
	//
	// link is one attempt. With redoOnAnotherOwner it returns
	// errIdentityOwnerAppeared, having written nothing, when the account's
	// identity row turns out to be on another row.
	link := func(redoOnAnotherOwner bool) error {
		return s.withRetry(ctx, func(ctx context.Context) error {
			tx, err := s.pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer tx.Rollback(ctx)

			// v0.20.2 rename merge: detect ALL active rows that may
			// represent the same person before linking. Three matching
			// criteria — same gh_user_id, same cntrb_login, or the
			// caller-supplied cntrb_id (which we know exists). If only
			// one row matches (the caller-supplied cntrbID), the standard
			// link path runs unchanged. If 2+ rows match, that's the R3
			// rename edge case: pick a winner via pickMergeWinner, copy
			// non-empty fields from losers, mark losers cntrb_deleted=1,
			// link the winner.
			//
			// COALESCE(cntrb_deleted, 0) = 0 filters legacy rows where
			// the column might be NULL (the schema default is 0 but
			// historical data may have NULL).
			//
			// The same read says whether the row to be linked belongs to
			// ANOTHER numbered GitHub account (rule 1, forge_user.go). An
			// address is not proof either: GitHub's user search returns any
			// account with that public address, and an account of any type
			// (User, Bot, Organization) is a contributor of its own. Then
			// nothing of this account is written to the row: no mirror, no
			// identity row, no row for the account (it gets one at its own
			// derived id when it is observed acting), and nothing is merged or
			// soft-deleted. Only the attempt is stamped, so that the address is
			// not searched again before the cooldown.
			set, err := loadMergeCandidates(ctx, tx, cntrbID, login, ghUserID, false)
			if err != nil {
				return fmt.Errorf("load merge candidates: %w", err)
			}
			// Three answers write nothing of the account, decided under the
			// row's lock: the row is another account's; the row is
			// soft-deleted (review 22, F2: the fallback wrote the mirror and
			// the identity row onto the dead row); the account's identity
			// row is on a live row the link may not take (F4: the link
			// wrote the account onto the linked row too, two live rows).
			var refused error
			switch {
			case set.anotherAccount:
				refused = ErrContributorIsAnotherAccount
			case set.callerDeleted:
				refused = ErrContributorRowIsDeleted
			case set.ownerExcluded != "":
				refused = ErrAccountIsOnARowTheLinkCannotTake
			}
			if refused != nil {
				if _, err := tx.Exec(ctx, `
				UPDATE aveloxis_data.contributors
				SET cntrb_last_search_attempted_at = NOW()
				WHERE cntrb_id = $1::uuid`, cntrbID); err != nil {
					return fmt.Errorf("stamp refused link: %w", err)
				}
				if err := tx.Commit(ctx); err != nil {
					return err
				}
				s.logger.Debug("search link refused; nothing written",
					"cntrb_id", cntrbID, "login", login, "gh_user_id", ghUserID,
					"identity_cntrb_id", set.ownerExcluded, "reason", refused)
				return refused
			}

			winner, losers, keptCarriesAccount := mergePlan(set.candidates, ghUserID)
			if winner == nil {
				// The caller's row is live and not another account's, so it
				// is a candidate: no winner is a defect, not a state.
				return fmt.Errorf("link contributor %s: no merge candidate", cntrbID)
			}
			if keptCarriesAccount {
				// A row the merge may not take carries the account, and it
				// is not the winner: the account would stay on two live
				// rows (review 25, L1). Nothing written; stamped, counted.
				if _, err := tx.Exec(ctx, `
				UPDATE aveloxis_data.contributors
				SET cntrb_last_search_attempted_at = NOW()
				WHERE cntrb_id = $1::uuid`, cntrbID); err != nil {
					return fmt.Errorf("stamp refused link: %w", err)
				}
				if err := tx.Commit(ctx); err != nil {
					return err
				}
				s.logger.Debug("search link refused: a row the merge may not take carries the account; nothing written",
					"cntrb_id", cntrbID, "login", login, "gh_user_id", ghUserID, "winner", winner.cntrbID)
				return ErrAccountIsOnARowTheLinkCannotTake
			}

			// Process losers: the other candidates (mergePlan).
			for _, c := range losers {
				// The loser's identity row of this account goes to the winner
				// (mergeWinner): never left on a soft-deleted row.
				if _, err := tx.Exec(ctx, moveLoserIdentitySQL, winner.cntrbID, c.cntrbID, int16(model.PlatformGitHub), ghUserID); err != nil {
					return fmt.Errorf("move loser %s identity: %w", c.cntrbID, err)
				}
				// Copy any non-empty fields from loser into winner where
				// winner is empty (best-of merge). The UPDATE uses
				// COALESCE(NULLIF(winner_field, ''), loser_field) on each
				// column so existing winner values are preserved.
				if _, err := tx.Exec(ctx, `
				UPDATE aveloxis_data.contributors AS w
				SET cntrb_email     = COALESCE(NULLIF(w.cntrb_email, ''),     l.cntrb_email),
				    cntrb_canonical = COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical),
				    cntrb_company   = COALESCE(NULLIF(w.cntrb_company, ''),   l.cntrb_company),
				    cntrb_location  = COALESCE(NULLIF(w.cntrb_location, ''),  l.cntrb_location),
				    cntrb_full_name = COALESCE(NULLIF(w.cntrb_full_name, ''), l.cntrb_full_name)
				FROM aveloxis_data.contributors AS l
				WHERE w.cntrb_id = $1::uuid AND l.cntrb_id = $2::uuid`,
					winner.cntrbID, c.cntrbID); err != nil {
					return fmt.Errorf("merge fields from loser %s: %w", c.cntrbID, err)
				}
				// Insert alias mapping so the loser's commit emails still
				// resolve to the winner. ON CONFLICT DO NOTHING — if
				// another alias for that email already exists pointing
				// somewhere, leave it.
				if c.email != "" {
					if _, err := tx.Exec(ctx, `
					INSERT INTO aveloxis_data.contributors_aliases
						(cntrb_id, canonical_email, alias_email, cntrb_active,
						 tool_source, data_source, data_collection_date)
					VALUES (
						$1::uuid,
						COALESCE(
							(SELECT cntrb_canonical FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid),
							$2),
						$2, 1,
						'aveloxis-rename-merge', 'rename-merge', NOW())
					ON CONFLICT (alias_email) DO NOTHING`,
						winner.cntrbID, c.email); err != nil {
						return fmt.Errorf("insert alias for loser %s: %w", c.cntrbID, err)
					}
				}
				// Soft-delete the loser. R2 (identity-key immutability):
				// cntrb_id is preserved. R10 (FK integrity): every child
				// row that referenced this cntrb_id still resolves.
				// Finding 5 (code-review round): repoint the loser's OWN alias
				// rows to the winner BEFORE soft-deleting — otherwise this
				// merge mints the stale dead-owned aliases round 29 repairs.
				if _, err := tx.Exec(ctx, mergeLoserAliasRepointSQL,
					winner.cntrbID, c.cntrbID); err != nil {
					return fmt.Errorf("repoint loser %s aliases: %w", c.cntrbID, err)
				}
				if _, err := tx.Exec(ctx, `
				UPDATE aveloxis_data.contributors
				SET cntrb_deleted = 1, data_collection_date = NOW()
				WHERE cntrb_id = $1::uuid`,
					c.cntrbID); err != nil {
					return fmt.Errorf("soft-delete loser %s: %w", c.cntrbID, err)
				}
				s.logger.Info("rename-merge: soft-deleted duplicate contributor",
					"winner", winner.cntrbID, "loser", c.cntrbID,
					"login", login, "gh_user_id", ghUserID)
			}

			// Standard link path on the winner.
			if _, err = tx.Exec(ctx, `
			UPDATE aveloxis_data.contributors
			SET gh_user_id = COALESCE(gh_user_id, $2),
			    gh_login = COALESCE(NULLIF(gh_login, ''), $3),
			    cntrb_last_search_attempted_at = NOW(),
			    data_collection_date = NOW()
			WHERE cntrb_id = $1::uuid`,
				winner.cntrbID, ghUserID, login); err != nil {
				return fmt.Errorf("link contributor: %w", err)
			}

			// Identity row. Platform 1, a literal: the address search is a
			// github.com API, so its accounts are github.com's (summary/77).
			identTag, err := tx.Exec(ctx, `
			INSERT INTO aveloxis_data.contributor_identities
				(cntrb_id, platform_id, platform_user_id, login, name, email,
				 avatar_url, profile_url, node_id, user_type, is_admin)
			VALUES ($1::uuid, 1, $2, $3, '', '', '', '', '', '', FALSE)
			ON CONFLICT (platform_id, platform_user_id) DO NOTHING`,
				winner.cntrbID, ghUserID, login)
			if err != nil {
				return fmt.Errorf("backfill identity row: %w", err)
			}
			if identTag.RowsAffected() == 0 && redoOnAnotherOwner {
				// The identity row was there already. Whose? (Only asked in
				// this case, which is the account met a second time or a race.)
				var owner string
				if err := tx.QueryRow(ctx, `
				SELECT cntrb_id::text FROM aveloxis_data.contributor_identities
				WHERE platform_id = 1 AND platform_user_id = $1`, ghUserID).Scan(&owner); err != nil {
					return fmt.Errorf("read identity owner: %w", err)
				}
				if owner != winner.cntrbID {
					return errIdentityOwnerAppeared
				}
			}
			if len(losers) > 0 {
				// A merge soft-deleted contributors: the merge epoch
				// (merge_epoch.go), the transaction's last statement.
				if _, err := tx.Exec(ctx, bumpMergeEpochSQL); err != nil {
					return fmt.Errorf("bump the merge epoch: %w", err)
				}
			}

			return tx.Commit(ctx)
		})
	}
	err := link(true)
	if errors.Is(err, errIdentityOwnerAppeared) {
		err = link(false)
	}
	return err
}

// RenameContributorGhLogin applies a rename-detected update to an
// existing contributor row. Same transaction shape as
// LinkContributorToGitHubUser — reuses loadMergeCandidates and
// pickMergeWinner so the v0.20.2 logical-merge contract applies
// uniformly — but differs in one critical detail: the final UPDATE
// sets gh_login = $3 UNCONDITIONALLY, overwriting any stale value.
//
// Use case (v0.22.12): the breadth worker hits HTTP 404 on
// /users/{stored_gh_login}/events, queries /user/{stored_gh_user_id},
// finds a different current login, and calls this function to
// record the rename. Without unconditional overwrite, the breadth
// worker would keep querying the stale login on every cycle.
//
// Critical invariants preserved (per the LinkContributorToGitHubUser
// contract, R1-R10 in docs/architecture/contributor-resolution.md):
//
//   - cntrb_id is NOT modified (would orphan 16+ FK columns).
//   - cntrb_login is NOT modified (would trip idx_contributors_login
//     on the partial-unique index; cntrb_login is the historical
//     identity, gh_login is "what this person is called RIGHT NOW
//     on GitHub").
//   - Loser rows from the merge candidate set are soft-deleted
//     (cntrb_deleted = 1), not physically deleted.
//   - Email aliases for losers are preserved via
//     contributors_aliases inserts.
//
// Logs INFO when the stored gh_login differs from the new login so
// operators can audit rename events from the application log.
// (cntrb_login on the row serves as the durable record of the
// original observation; the application log captures the
// transition.)
func (s *PostgresStore) RenameContributorGhLogin(ctx context.Context, cntrbID, newLogin string, ghUserID int64) error {
	// A GitHub user id that is not positive names nobody (0.29.217, review
	// round 10, S10-3). Bound as it came, 0 would be written over a NULL
	// gh_user_id, which fill-only then keeps, and would make the identity
	// row (1, 0) that every login-only reference collapses onto
	// (v0.27.108). The callers stop it; the store is where it cannot pass
	// (SR-18).
	if ghUserID <= 0 {
		return fmt.Errorf("rename contributor login: GitHub user id %d names no user", ghUserID)
	}
	return s.withRetry(ctx, func(ctx context.Context) error {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)

		// The renamed row is LOCKED before anything about it is read (review
		// 18, H1: the link and the rename decided on rows read with no lock,
		// while another session could attach another account to them). The
		// merge candidates are locked and read again in loadMergeCandidates.
		if _, err := tx.Exec(ctx, lockContributorRowSQL, cntrbID); err != nil {
			return fmt.Errorf("lock the renamed row: %w", err)
		}

		// Capture stored gh_login before update for audit log. The same
		// read reports the logins stored for this GitHub user id that the
		// statements below replace and the history does not hold yet
		// (contributor_observed.go), so that a rename whose old
		// login is already recorded costs nothing more.
		//
		// And whether the row's mirror is this account's to write
		// (mirrorIsOfObservedForgeUserSQL, forge_user.go): gh_login
		// describes the account the row BELONGS to, so the rename of
		// another numbered account is refused before anything is written,
		// merged or soft-deleted.
		var oldGhLogin string
		obs := observation{platform: int16(model.PlatformGitHub), userID: ghUserID, login: newLogin}
		var rep observedReport
		mirrorIsTheirs := true
		if err := tx.QueryRow(ctx, `
			WITH obs AS (SELECT $2::smallint AS platform_id, $3::bigint AS user_id, $4::text AS address,
			                    $5::text AS login, $6::smallint AS github, $7::smallint AS gitlab,
			                    $8::uuid AS det_id)
			SELECT COALESCE(gh_login, ''), `+mirrorIsOfObservedForgeUserSQL+`,`+replacedLoginsReportSQL+`
			FROM aveloxis_data.contributors
			WHERE cntrb_id = $1::uuid`, append([]any{cntrbID}, obs.obsArgs()...)...,
		).Scan(append([]any{&oldGhLogin, &mirrorIsTheirs}, rep.loginDest()...)...); err != nil {
			if !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("read stored gh_login: %w", err)
			}
			// Row missing — race; let candidate scan handle it.
			oldGhLogin = ""
			rep = observedReport{}
			mirrorIsTheirs = true
		}
		if !mirrorIsTheirs {
			s.logger.Debug("rename refused: the row belongs to another numbered GitHub account",
				"cntrb_id", cntrbID, "new_login", newLogin, "gh_user_id", ghUserID)
			return ErrContributorIsAnotherAccount
		}

		// The replaced logins are recorded BEFORE the merge below, while
		// the identity's contributor is as the read found it, in a
		// savepoint of its own under the step's lock bound. An optional
		// step: its failure is reported and the rename goes on.
		if len(rep.replacedLogins) > 0 {
			var tally observedTally
			if fatal := keepReplacedLoginsInTx(ctx, tx, obs, rep.replacedLogins, &tally); fatal != nil {
				return fmt.Errorf("replaced-login step: %w", fatal)
			}
			tally.report(s.logger, "rename by GitHub user id")
		}

		// Reuse the v0.20.2 merge machinery so a rename that lands
		// on a login already claimed by another row is consolidated
		// correctly.
		set, err := loadMergeCandidates(ctx, tx, cntrbID, newLogin, ghUserID, true)
		if err != nil {
			return fmt.Errorf("load merge candidates: %w", err)
		}
		// A soft-deleted row gets nothing (review 22, F2): its rename was
		// written onto the dead row, identity row included.
		if set.callerDeleted {
			s.logger.Debug("rename refused: the row is soft-deleted; nothing written",
				"cntrb_id", cntrbID, "new_login", newLogin, "gh_user_id", ghUserID)
			return ErrContributorRowIsDeleted
		}
		// A kept row that carries the account (mergePlan) was on its own
		// live row before the rename and stays so: the rename relabels the
		// winner and creates no second row, so it is not refused.
		winner, losers, _ := mergePlan(set.candidates, ghUserID)
		if winner == nil {
			return fmt.Errorf("rename contributor %s: no merge candidate", cntrbID)
		}

		// Process losers — identical to LinkContributorToGitHubUser.
		for _, c := range losers {
			if _, err := tx.Exec(ctx, moveLoserIdentitySQL, winner.cntrbID, c.cntrbID, int16(model.PlatformGitHub), ghUserID); err != nil {
				return fmt.Errorf("move loser %s identity: %w", c.cntrbID, err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE aveloxis_data.contributors AS w
				SET cntrb_email     = COALESCE(NULLIF(w.cntrb_email, ''),     l.cntrb_email),
				    cntrb_canonical = COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical),
				    cntrb_company   = COALESCE(NULLIF(w.cntrb_company, ''),   l.cntrb_company),
				    cntrb_location  = COALESCE(NULLIF(w.cntrb_location, ''),  l.cntrb_location),
				    cntrb_full_name = COALESCE(NULLIF(w.cntrb_full_name, ''), l.cntrb_full_name)
				FROM aveloxis_data.contributors AS l
				WHERE w.cntrb_id = $1::uuid AND l.cntrb_id = $2::uuid`,
				winner.cntrbID, c.cntrbID); err != nil {
				return fmt.Errorf("merge fields from loser %s: %w", c.cntrbID, err)
			}
			if c.email != "" {
				if _, err := tx.Exec(ctx, `
					INSERT INTO aveloxis_data.contributors_aliases
						(cntrb_id, canonical_email, alias_email, cntrb_active,
						 tool_source, data_source, data_collection_date)
					VALUES (
						$1::uuid,
						COALESCE(
							(SELECT cntrb_canonical FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid),
							$2),
						$2, 1,
						'aveloxis-rename-merge', 'rename-merge', NOW())
					ON CONFLICT (alias_email) DO NOTHING`,
					winner.cntrbID, c.email); err != nil {
					return fmt.Errorf("insert alias for loser %s: %w", c.cntrbID, err)
				}
			}
			// Finding 5 (code-review round): repoint the loser's OWN alias
			// rows to the winner BEFORE soft-deleting — otherwise this
			// merge mints the stale dead-owned aliases round 29 repairs.
			if _, err := tx.Exec(ctx, mergeLoserAliasRepointSQL,
				winner.cntrbID, c.cntrbID); err != nil {
				return fmt.Errorf("repoint loser %s aliases: %w", c.cntrbID, err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE aveloxis_data.contributors
				SET cntrb_deleted = 1, data_collection_date = NOW()
				WHERE cntrb_id = $1::uuid`,
				c.cntrbID); err != nil {
				return fmt.Errorf("soft-delete loser %s: %w", c.cntrbID, err)
			}
			s.logger.Info("rename-merge: soft-deleted duplicate contributor",
				"winner", winner.cntrbID, "loser", c.cntrbID,
				"new_login", newLogin, "gh_user_id", ghUserID)
		}

		// The critical difference from LinkContributorToGitHubUser:
		// gh_login is set UNCONDITIONALLY. The caller has just
		// observed via /user/{id} that the current login differs
		// from the stored one. Preserving the stored value (via
		// COALESCE) would defeat the purpose of this function.
		// gh_user_id retains its COALESCE because the caller has
		// the same value the row already holds (we resolved /user/id
		// using it).
		if _, err = tx.Exec(ctx, `
			UPDATE aveloxis_data.contributors
			SET gh_login = $3,
			    gh_user_id = COALESCE(gh_user_id, $2),
			    data_collection_date = NOW()
			WHERE cntrb_id = $1::uuid`,
			winner.cntrbID, ghUserID, newLogin); err != nil {
			return fmt.Errorf("update gh_login on rename: %w", err)
		}

		// Identity row — same shape as LinkContributorToGitHubUser.
		// ON CONFLICT DO NOTHING because the identity row for this
		// (platform_id, platform_user_id) likely already exists
		// (otherwise we wouldn't have known to look up by id).
		if _, err = tx.Exec(ctx, `
			INSERT INTO aveloxis_data.contributor_identities
				(cntrb_id, platform_id, platform_user_id, login, name, email,
				 avatar_url, profile_url, node_id, user_type, is_admin)
			VALUES ($1::uuid, 1, $2, $3, '', '', '', '', '', '', FALSE)
			ON CONFLICT (platform_id, platform_user_id) DO UPDATE SET
				login = EXCLUDED.login`,
			winner.cntrbID, ghUserID, newLogin); err != nil {
			return fmt.Errorf("backfill identity row: %w", err)
		}

		// v0.23.0: record the new login in contributor_login_history
		// so the rename chain is preserved. Same tx as the gh_login
		// update so the history row appears iff the rename committed.
		// Platform 1 = GitHub (RenameContributorGhLogin is the GitHub-
		// specific breadth-worker path).
		if err = recordLoginObservation(ctx, tx, winner.cntrbID, gitHubUser(ghUserID), newLogin, LoginSourceRenameBreadth); err != nil {
			return fmt.Errorf("record login history: %w", err)
		}

		if oldGhLogin != "" && oldGhLogin != newLogin {
			s.logger.Info("contributor gh_login renamed",
				"cntrb_id", winner.cntrbID,
				"old_gh_login", oldGhLogin,
				"new_gh_login", newLogin,
				"gh_user_id", ghUserID)
		}
		if len(losers) > 0 {
			// A merge soft-deleted contributors: the merge epoch
			// (merge_epoch.go), the transaction's last statement.
			if _, err := tx.Exec(ctx, bumpMergeEpochSQL); err != nil {
				return fmt.Errorf("bump the merge epoch: %w", err)
			}
		}

		return tx.Commit(ctx)
	})
}

// mergeCandidate is one row in the candidate set returned by
// loadMergeCandidates. Used by pickMergeWinner to choose the survivor.
type mergeCandidate struct {
	cntrbID  string
	ghUserID *int64
	email    string
	dataDate time.Time
	// ownsIdentity: the account's identity row is on this row.
	ownsIdentity bool
	// carriesOtherIdentity: the row carries a numbered identity row of an
	// account other than the one being merged (another forge's, as a rule:
	// one of the account's own forge is "another account" and no
	// candidate). Such a row is never a merge loser (review 22, F3): its
	// soft-delete would leave that account resolving to a dead row.
	carriesOtherIdentity bool
}

// mergeSet is what loadMergeCandidates read under the locks.
type mergeSet struct {
	candidates []mergeCandidate
	// anotherAccount: the caller's row belongs to another numbered GitHub
	// account (live or soft-deleted).
	anotherAccount bool
	// callerDeleted: the caller's row is soft-deleted (an earlier link of
	// the same search batch merged it away; review 22, F2).
	callerDeleted bool
	// ownerExcluded: the account's identity row is on a LIVE row that is no
	// candidate (it carries another account's number: the shape of a row an
	// earlier release attached a second account to; review 22, F4).
	ownerExcluded string
}

// Typed answers of the link and the rename that write nothing of the
// account (each stamps the search attempt of the row it was called for;
// the address search counts them once per cycle).
var (
	// ErrContributorRowIsDeleted says the row the link or the rename was
	// called for is soft-deleted: a merge made it a loser after the caller
	// read it (review 22, F2). Nothing of the account is written to a
	// soft-deleted row.
	ErrContributorRowIsDeleted = errors.New("the contributor row is soft-deleted")
	// ErrAccountIsOnARowTheLinkCannotTake says the account is on a live row
	// the link may not merge: its identity row is on a row that carries
	// another account's number (review 22, F4), or a candidate that may
	// not lose (it carries another account's identity row) carries the
	// account and is not the winner (review 25, L1). Writing the account
	// onto the linked row, or merging around that row, would leave it on
	// two live rows, so nothing is written.
	ErrAccountIsOnARowTheLinkCannotTake = errors.New("the account's identity row is on a row the link cannot take")
)

// loadMergeCandidates returns every active contributor row matching
// the caller-supplied cntrbID OR the (login, ghUserID) being linked.
// Filters cntrb_deleted = 0 / NULL: already-merged rows are excluded
// so we don't re-merge transitively.
//
// A row that carries ANOTHER GitHub user number than ghUserID is never a
// candidate, by whichever arm it matched (carriesAnotherUserOfTheForgeSQL,
// forge_user.go): a merge soft-deletes its losers, so a wrong candidate is
// data loss. Before the login rules the login arm took whichever row held
// the login, so the row of the account that had a recycled login before
// could be merged into the account that has it now.
//
// anotherAccount says that of the caller-supplied row itself, live or
// soft-deleted: it belongs to another numbered GitHub account, and the
// caller must write nothing of this one to it.
//
// The candidates are read UNDER THEIR ROW LOCKS (review 18, H1). A read
// with no lock decided on rows another session was changing: while the
// link waited for its winner's lock, another account was adopted onto that
// row, and the link then wrote its own account onto it too (two GitHub
// accounts on one row), or soft-deleted a loser another account had just
// been adopted onto. So the caller's row is locked first, and the rows a
// read finds that are not locked yet are locked (in id order) and read
// again: the statement after the locks sees what any session that held
// them committed. This repeats until a read finds no row it has not
// locked; the rows that match are finite and each round locks at least one
// more, so it ends. A link whose candidate is its own row alone (the
// common case) costs one statement more than the unlocked read: the lock.
//
// rowLocked: the caller has locked its row in this transaction already (the
// rename, which reads the row before it asks for the candidates), so it is
// not locked again.
func loadMergeCandidates(ctx context.Context, tx pgx.Tx, cntrbID, login string, ghUserID int64, rowLocked bool) (mergeSet, error) {
	if !rowLocked {
		if _, err := tx.Exec(ctx, lockContributorRowSQL, cntrbID); err != nil {
			return mergeSet{}, err
		}
	}
	locked := map[string]bool{cntrbID: true}
	for {
		set, err := readMergeCandidates(ctx, tx, cntrbID, login, ghUserID)
		if err != nil {
			return mergeSet{}, err
		}
		var toLock []string
		for _, c := range set.candidates {
			if !locked[c.cntrbID] {
				toLock = append(toLock, c.cntrbID)
			}
		}
		if len(toLock) == 0 {
			return set, nil
		}
		if _, err := tx.Exec(ctx, `
			SELECT 1 FROM aveloxis_data.contributors
			WHERE cntrb_id = ANY($1::uuid[])
			ORDER BY cntrb_id
			FOR UPDATE`, toLock); err != nil {
			return mergeSet{}, err
		}
		for _, id := range toLock {
			locked[id] = true
		}
	}
}

// readMergeCandidates is one read of mergeCandidatesSQL.
func readMergeCandidates(ctx context.Context, tx pgx.Tx, cntrbID, login string, ghUserID int64) (mergeSet, error) {
	rows, err := tx.Query(ctx, mergeCandidatesSQL,
		append([]any{cntrbID, ghUserID, login}, gitHubUser(ghUserID).obsArgs()...)...)
	if err != nil {
		return mergeSet{}, err
	}
	defer rows.Close()
	var set mergeSet
	for rows.Next() {
		var c mergeCandidate
		var live, another bool
		if err := rows.Scan(&c.cntrbID, &c.ghUserID, &c.email, &c.dataDate, &live, &another, &c.ownsIdentity, &c.carriesOtherIdentity); err != nil {
			return mergeSet{}, err
		}
		if c.cntrbID == cntrbID {
			set.callerDeleted = !live
		}
		if another {
			set.anotherAccount = set.anotherAccount || c.cntrbID == cntrbID
			if live && c.ownsIdentity && c.cntrbID != cntrbID {
				set.ownerExcluded = c.cntrbID
			}
			continue
		}
		if live {
			set.candidates = append(set.candidates, c)
		}
	}
	return set, rows.Err()
}

// mergeCandidatesSQL is loadMergeCandidates' statement: the live rows its
// three arms match, and the caller-supplied row whatever its state, each
// with whether it is live and whether it carries another GitHub user
// number than the observed one.
//
// The LOGIN arm takes a row only under both login rules
// (adoptableByLoginSQL), with the address of the caller-supplied row as the
// observation's: a row numbered on the OTHER forge that holds the login,
// with an address that is not the linked row's, is another person's and is
// neither merged nor soft-deleted. Rule 1 alone let it through.
//
// A fourth arm takes the live row the account's GitHub identity row is on
// (review 18, M1): it is where every writer finds the account, so it is a
// candidate whatever its login or mirror, and it wins the merge
// (pickMergeWinner). Left out, an older row of the same account won and the
// row with the identity row was soft-deleted: from then on the account
// resolved to a soft-deleted row, for good.
//
// The number arm and the login arm each name the condition of the partial
// index that serves them (a gh_user_id that is not 0, a cntrb_login that is
// not empty; the callers refuse both values). Without it the server cannot
// plan the lookup for a value it does not know, so it kept no plan for this
// statement and planned it, rules and all, at every execution.
const mergeCandidatesSQL = `
		WITH obs AS (SELECT $4::smallint AS platform_id, $5::bigint AS user_id,
		                    $6::smallint AS github, $7::smallint AS gitlab, $8::uuid AS det_id,
		                    COALESCE((SELECT CASE WHEN ` + isAMailboxSQL + ` THEN BTRIM(mb.email) ELSE '' END
		                              FROM (SELECT linked.cntrb_email AS email
		                                    FROM aveloxis_data.contributors linked
		                                    WHERE linked.cntrb_id = $1::uuid) mb), '') AS address)
		SELECT cntrb_id::text, gh_user_id, COALESCE(cntrb_email, ''),
		       COALESCE(data_collection_date, NOW()),
		       COALESCE(cntrb_deleted, 0) = 0,
		       ` + carriesAnotherUserOfTheForgeSQL + `,
		       COALESCE(contributors.cntrb_id = (SELECT owner.cntrb_id FROM aveloxis_data.contributor_identities owner
		                                         WHERE owner.platform_id = $6 AND owner.platform_user_id = $2 AND owner.platform_user_id > 0), false),
		       (SELECT ` + isAnotherAccountsRowSQL + ` FROM obs)
		FROM aveloxis_data.contributors
		WHERE cntrb_id = $1::uuid
		   OR (COALESCE(cntrb_deleted, 0) = 0
		       AND ((gh_user_id = $2 AND gh_user_id <> 0)
		            OR (cntrb_login = $3 AND cntrb_login <> '' AND ` + adoptableByLoginSQL + `)
		            OR cntrb_id = (SELECT owner.cntrb_id FROM aveloxis_data.contributor_identities owner
		                           WHERE owner.platform_id = $6 AND owner.platform_user_id = $2 AND owner.platform_user_id > 0)))`

// mergeWinner is THE rule for which of one account's rows survives a
// merge, for every path that merges them (review 22, F1: the address
// search's link, the rename, and the operator's merge-cntrb-collisions,
// which had two rules between them; the command's pairs went one way and
// the link's the other, so a link committing between the command's sample
// and its merge left the account on no live row at all).
//
//  1. The row at the account's derived id (R1: PlatformUUID of the forge
//     and the number). It is where every writer of a numbered observation
//     makes and finds the account when nothing else says where it is.
//  2. Else the row the account's identity row is on: every writer finds
//     the account there.
//  3. Else the oldest row: it has been referenced by FK columns the
//     longest, and demoting it would touch the most child rows.
//
// A merge moves the account's identity rows from its losers to the winner
// in the same transaction (moveLoserIdentitySQL; the operator's command
// always did), so the identity row is never left on the soft-deleted
// loser (review 18, M1, which kept the identity owner as the winner
// instead and so disagreed with the command). An id that does not derive
// matches no candidate. Returns nil for no candidates.
func mergeWinner(candidates []mergeCandidate, fu forgeUser) *mergeCandidate {
	if len(candidates) == 0 {
		return nil
	}
	if det, err := fu.contributorID(); err == nil {
		for i := range candidates {
			if candidates[i].cntrbID == det {
				return &candidates[i]
			}
		}
	}
	for i := range candidates {
		if candidates[i].ownsIdentity {
			return &candidates[i]
		}
	}
	winner := &candidates[0]
	for i := 1; i < len(candidates); i++ {
		if candidates[i].dataDate.Before(winner.dataDate) {
			winner = &candidates[i]
		}
	}
	return winner
}

// mergePlan is the link's and the rename's merge: the winner by
// mergeWinner, and the losers, which are the other candidates except a
// row that carries another account's numbered identity row (review 22,
// F3: such a row stays as it is, live, with that account on it). The
// winner is nil when there is no candidate.
//
// keptCarriesAccount says that such a kept row carries the merged account
// itself (its number in the mirror, its identity row, or the row is at its
// derived id; review 25, L1): the account then stays on two live rows
// whatever the merge does, and the link writes nothing.
func mergePlan(candidates []mergeCandidate, ghUserID int64) (winner *mergeCandidate, losers []mergeCandidate, keptCarriesAccount bool) {
	winner = mergeWinner(candidates, gitHubUser(ghUserID))
	det, _ := gitHubUser(ghUserID).contributorID()
	for _, c := range candidates {
		if winner == nil || c.cntrbID == winner.cntrbID {
			continue
		}
		if !c.carriesOtherIdentity {
			losers = append(losers, c)
			continue
		}
		if c.ownsIdentity || c.cntrbID == det || (c.ghUserID != nil && *c.ghUserID == ghUserID) {
			keptCarriesAccount = true
		}
	}
	return winner, losers, keptCarriesAccount
}

// isAnotherAccountsRowSQL is THE test of whether a row is (also) another
// account's than the one being merged: any user number it carries, by its
// mirror (gh_user_id, gl_id), its identity rows or its derived id, of
// either forge, that is not the merged account's (forgeNumbersOfRowSQL's
// "differing" or "other"). Such a row is never a merge loser, for the
// link, the rename and the operator's merge-cntrb-collisions alike, and
// this is the one spelling of it (TestTheLoserRuleHasOneSpelling).
//
// Review 25 (H1) found the command merging a loser that carried a second
// account's identity row; review 28 (F1, F3) found the first spelling of
// this test reading identity rows only, so a GitLab account's own row (by
// its derived id and its gl_id, without its identity row) or a row whose
// mirror named another GitHub account was still a loser, and the command's
// rule was narrower than the link's. It reads the row as `contributors`
// and the merged account as `obs` (forge_user.go), both in scope.
const isAnotherAccountsRowSQL = `(SELECT nums.differing OR nums.other FROM ` + forgeNumbersOfRowSQL + ` nums)`

// moveLoserIdentitySQL moves a merge loser's identity row of the merged
// account to the winner ($1 winner, $2 loser, $3 platform, $4 number).
// Only that account's: a loser carries no other numbered identity
// (mergePlan).
const moveLoserIdentitySQL = `
	UPDATE aveloxis_data.contributor_identities
	SET cntrb_id = $1::uuid
	WHERE cntrb_id = $2::uuid AND platform_id = $3 AND platform_user_id = $4`

// MarkContributorSearchAttempted stamps cntrb_last_search_attempted_at
// without applying any other changes. Called when search returns no
// hit, or fails with a definitive answer (platform.IsDefinitiveAnswer) —
// both excluded from the next batch until cooldown. Since v0.29.55 an
// error that is not an answer (rate limit, transient, empty pool) is not
// stamped.
func (s *PostgresStore) MarkContributorSearchAttempted(ctx context.Context, cntrbID string) error {
	_, err := s.pool.Exec(ctx,
		`UPDATE aveloxis_data.contributors
		 SET cntrb_last_search_attempted_at = NOW()
		 WHERE cntrb_id = $1::uuid`, cntrbID)
	return err
}
