// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// CntrbIDCollision is one rename-merge case left over from the
// v0.22.2 cntrb_id migration: a contributor with a random cntrb_id
// (the "loser") whose target deterministic PlatformUUID is already
// owned by a different contributor row (the "winner"), typically
// because the GitHub user renamed between the two observations.
type CntrbIDCollision struct {
	LoserID        string
	LoserLogin     string
	WinnerID       string
	WinnerLogin    string
	PlatformID     int16
	PlatformUserID int64
}

// collisionsSQL is the candidate-pair query shared by the count
// and the merge loop. Its candidates are identity rows of the kind the
// v0.22.2 migration's candidateSetSQL starts from (a live row with a login,
// not at a GitHub-derived id, a number of layout A), and it selects
// the PAIRED case (the derived id already a different live row, which the
// count and the sample test) instead of the safe-to-migrate case. It does
// NOT carry candidateSetSQL's other exclusions (0.29.310, review round 2,
// ID2-I2: this comment said "same exclusion semantics", which stopped being
// true with IS-1): a row at the derived id of one of its own identities is
// not left out here (its own identity's candidate names itself as the
// winner, which the count and the sample drop), and a row that carries a
// number of a platform that is not a forge is not left out as a whole
// either (such a number is another account's to isAnotherAccountsRowSQL, so
// every pair of that row is a carries_another one).
//
// An identity row of a platform that is not a forge makes no pair: the twin
// derives no winner id for it (identityDerivedIDSQL is NULL), and the count
// and the sample both require the winner to be a row. It names no forge
// user, mergeWinner names no winner for it, and its pair was sampled and
// skipped at every batch before, so the command never ended (ID2-F1).
//
// carries_another says that the loser carries a numbered identity row of
// another account than the pair's (isAnotherAccountsRowSQL, the link's
// rule; review 25, H1; review 28, F1 and F3): such a row is never a merge loser. The count and
// the sample read `mergeable`, which leaves those pairs out (one place:
// a pair left out of the sample would otherwise come back in every batch),
// and CountCntrbIDCollisionsLoserCarriesAnotherAccount reports how many
// are left that way.
const collisionsSQL = `
WITH candidates AS (
  SELECT contributors.cntrb_id AS loser_id,
         contributors.cntrb_login AS loser_login,
         ci.platform_id,
         ci.platform_user_id,
         obs.det_id AS winner_id,
         ` + isAnotherAccountsRowSQL + ` AS carries_another
  FROM aveloxis_data.contributors
  JOIN aveloxis_data.contributor_identities ci ON contributors.cntrb_id = ci.cntrb_id
  -- The pair's account, as the loser rule reads it (forge_user.go's obs):
  -- its own platform_id (the server) and number, and the derived id
  -- (identityDerivedIDSQL, the SQL twin of the layout). github and gitlab
  -- stay the literals 1 and 2 (model.PlatformGitHub, model.PlatformGitLab)
  -- on purpose: they name the servers whose numbers the mirror columns hold
  -- (gh_user_id platform 1's, gl_id platform 2's), not the families.
  CROSS JOIN LATERAL (SELECT ci.platform_id, ci.platform_user_id AS user_id,
                             1::smallint AS github, 2::smallint AS gitlab,
                             ` + identityDerivedIDSQL + ` AS det_id) obs
  WHERE contributors.cntrb_login != ''
    -- Not a row at a GitHub-derived id (either layout; the literal 1 is
    -- github.com's platform_id): the candidates the command has taken
    -- since v0.22.2, GitLab-derived rows among them.
    AND NOT (` + contributorRowIDIsDerivedSQL + ` AND ` + contributorRowIDForgeSQL + ` = 1)
    AND ci.platform_user_id > 0
    -- Numbers of layout A only: no number above 2^32-1 exists on either
    -- database (summary/77 §8, Q21b). The twin derives B' all the same.
    -- The set is the same as before the twin for every id a release has
    -- written: the old row test (a GitHub byte 0 and bytes 10..15 zero) and
    -- the derived tail test above agree on layouts A and B,
    -- and differ only for a random id with bytes 10..15 zero and byte 9
    -- non-zero (2^-48) or a tail of B' (no stored row, Q21a); see
    -- candidateSetSQL (cntrb_id_migrate.go).
    AND ci.platform_user_id <= 4294967295
    AND COALESCE(contributors.cntrb_deleted, 0) = 0
),
mergeable AS (
  SELECT * FROM candidates WHERE NOT candidates.carries_another
)`

// CountCntrbIDCollisions returns the number of unresolved
// collision pairs. A pair is "unresolved" when both rows exist
// and the loser is not yet cntrb_deleted.
func CountCntrbIDCollisions(ctx context.Context, store *PostgresStore) (int, error) {
	var n int
	err := store.pool.QueryRow(ctx, collisionsSQL+`
		SELECT COUNT(*)
		FROM mergeable candidates
		WHERE EXISTS (
			SELECT 1 FROM aveloxis_data.contributors c2
			WHERE c2.cntrb_id = candidates.winner_id
			  AND c2.cntrb_id <> candidates.loser_id
			  AND COALESCE(c2.cntrb_deleted, 0) = 0
		)
	`).Scan(&n)
	return n, err
}

// CountCntrbIDCollisionsLoserCarriesAnotherAccount returns the number of
// pairs the command leaves because the loser carries another account's
// numbered identity row (review 25, H1): merging it would put that account
// on the winner's row, or soft-delete that account's own row.
func CountCntrbIDCollisionsLoserCarriesAnotherAccount(ctx context.Context, store *PostgresStore) (int, error) {
	var n int
	err := store.pool.QueryRow(ctx, collisionsSQL+`
		SELECT COUNT(*)
		FROM candidates
		WHERE candidates.carries_another AND EXISTS (
			SELECT 1 FROM aveloxis_data.contributors c2
			WHERE c2.cntrb_id = candidates.winner_id
			  AND c2.cntrb_id <> candidates.loser_id
			  AND COALESCE(c2.cntrb_deleted, 0) = 0
		)
	`).Scan(&n)
	return n, err
}

// SampleCntrbIDCollisions returns up to limit pairs for dry-run
// display. Joins back to aveloxis_data.contributors so the caller
// gets both logins in one query.
func SampleCntrbIDCollisions(ctx context.Context, store *PostgresStore, limit int) ([]CntrbIDCollision, error) {
	rows, err := store.pool.Query(ctx, collisionsSQL+`
		SELECT candidates.loser_id::text,
		       candidates.loser_login,
		       candidates.winner_id::text,
		       w.cntrb_login,
		       candidates.platform_id,
		       candidates.platform_user_id
		FROM mergeable candidates
		JOIN aveloxis_data.contributors w ON w.cntrb_id = candidates.winner_id
		WHERE w.cntrb_id <> candidates.loser_id
		  AND COALESCE(w.cntrb_deleted, 0) = 0
		ORDER BY candidates.loser_login
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CntrbIDCollision
	for rows.Next() {
		var c CntrbIDCollision
		if err := rows.Scan(&c.LoserID, &c.LoserLogin, &c.WinnerID, &c.WinnerLogin, &c.PlatformID, &c.PlatformUserID); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// MergeCntrbIDCollisionsBatch consolidates up to batchSize
// rename-merge collisions. For each pair (loser=random-UUID row,
// winner=deterministic-UUID row), runs the v0.20.2 phase D soft-
// merge pattern in one transaction:
//
//  1. Move the pair's contributor_identities row from loser to
//     winner (only that one: a loser that carries another account's
//     numbered identity row is never sampled; review 25, H1).
//     If the winner already holds that identity row the UPDATE
//     errors with SQLSTATE 23505 and the pair rolls back — the
//     operator gets a clear error pointing at the colliding pair.
//
//  2. Merge non-empty fields from loser into winner via
//     COALESCE(NULLIF(winner.field, ""), loser.field). Winner
//     values are preserved when present.
//
//  3. Insert a contributors_aliases row mapping loser.cntrb_email
//     to winner so commit-email resolution still routes to the
//     active contributor.
//
//  4. Mark loser cntrb_deleted = 1. The loser row stays in place
//     — every child FK referencing loser.cntrb_id keeps working;
//     read-path queries filter on COALESCE(cntrb_deleted, 0) = 0.
//
// Returns the number of pairs merged and the pairs skipped because the
// pair had changed since it was sampled (ErrCollisionPairChanged). A batch
// that merges nothing has drained what the sample can give: the next one
// would sample the same pairs again (the command stops there and reports
// the skipped pairs; 0.29.310, review round 2, ID2-F1). Re-running is
// idempotent.
func MergeCntrbIDCollisionsBatch(ctx context.Context, store *PostgresStore, batchSize int) (merged int, skipped []CntrbIDCollision, err error) {
	if batchSize <= 0 {
		return 0, nil, fmt.Errorf("batchSize must be > 0")
	}
	rows, err := SampleCntrbIDCollisions(ctx, store, batchSize)
	if err != nil {
		return 0, nil, fmt.Errorf("sample collisions: %w", err)
	}

	for _, pair := range rows {
		err := mergeOnePair(ctx, store, pair)
		if errors.Is(err, ErrCollisionPairChanged) {
			skipped = append(skipped, pair)
			continue
		}
		if err != nil {
			return merged, skipped, fmt.Errorf("merge pair (loser=%s, winner=%s): %w",
				pair.LoserLogin, pair.WinnerLogin, err)
		}
		merged++
	}
	return merged, skipped, nil
}

// ErrCollisionPairChanged says a sampled pair is no longer the pair the
// sample saw when its merge locked the two rows: one of them is
// soft-deleted, the loser no longer carries the account's identity row or
// now carries another account's, or the winner rule (mergeWinner) no longer
// keeps the sampled winner. Nothing
// was written; the batch counts it and goes on.
var ErrCollisionPairChanged = errors.New("the collision pair changed since it was sampled")

// mergePairStateSQL reads the two rows of a pair under their locks: for
// each, whether it is live, its data_collection_date, and whether the
// pair's identity row is on it.
// The last column says whether the row is (also) another account's
// (isAnotherAccountsRowSQL); $2..$6 are the pair's account as forge_user.go's
// obs: platform, number, the platform ids of the GitHub and GitLab mirror
// numbers, the derived id.
const mergePairStateSQL = `
	WITH obs AS (SELECT $2::smallint AS platform_id, $3::bigint AS user_id,
	                    $4::smallint AS github, $5::smallint AS gitlab, $6::uuid AS det_id)
	SELECT contributors.cntrb_id::text, COALESCE(contributors.cntrb_deleted, 0) = 0,
	       COALESCE(contributors.data_collection_date, NOW()),
	       EXISTS (SELECT 1 FROM aveloxis_data.contributor_identities i
	               WHERE i.cntrb_id = contributors.cntrb_id AND i.platform_id = $2 AND i.platform_user_id = $3),
	       (SELECT ` + isAnotherAccountsRowSQL + ` FROM obs)
	FROM aveloxis_data.contributors
	WHERE contributors.cntrb_id = ANY($1::uuid[])`

// mergeOnePair merges one sampled pair in one transaction, retried on a
// deadlock (review 22, F5: the command stopped on the first one).
//
// The pair was sampled with no lock, and the address search's link may
// have merged either row since (review 22, F1: the merge then moved the
// account's identity row onto a row the link had just soft-deleted, and
// the account was on no live row). So the two rows are locked first, in
// cntrb_id order (the link's order for the rows it locks), and the pair is
// checked again: both live, the identity row still on the loser, and the
// winner still the one mergeWinner keeps. Otherwise ErrCollisionPairChanged.
func mergeOnePair(ctx context.Context, store *PostgresStore, pair CntrbIDCollision) error {
	return store.withRetry(ctx, func(ctx context.Context) error {
		return mergeOnePairOnce(ctx, store, pair)
	})
}

func mergeOnePairOnce(ctx context.Context, store *PostgresStore, pair CntrbIDCollision) error {
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	ids := []string{pair.LoserID, pair.WinnerID}
	if _, err := tx.Exec(ctx, `
		SELECT 1 FROM aveloxis_data.contributors
		WHERE cntrb_id = ANY($1::uuid[])
		ORDER BY cntrb_id
		FOR UPDATE`, ids); err != nil {
		return fmt.Errorf("lock the pair: %w", err)
	}
	acct := forgeUser{platform: pair.PlatformID, userID: pair.PlatformUserID}
	rows, err := tx.Query(ctx, mergePairStateSQL, append([]any{ids}, acct.obsArgs()...)...)
	if err != nil {
		return fmt.Errorf("read the pair: %w", err)
	}
	var both []mergeCandidate
	loserHolds := false
	for rows.Next() {
		var c mergeCandidate
		var live bool
		var date time.Time
		if err := rows.Scan(&c.cntrbID, &live, &date, &c.ownsIdentity, &c.carriesOtherIdentity); err != nil {
			rows.Close()
			return fmt.Errorf("read the pair: %w", err)
		}
		c.dataDate = date
		if !live {
			continue
		}
		if c.cntrbID == pair.LoserID {
			// The loser rule of every merge (mergePlan): a row that carries
			// another account is never a loser.
			loserHolds = c.ownsIdentity && !c.carriesOtherIdentity
		}
		both = append(both, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read the pair: %w", err)
	}
	if len(both) != 2 || !loserHolds {
		return ErrCollisionPairChanged
	}
	if w := mergeWinner(both, forgeUser{platform: pair.PlatformID, userID: pair.PlatformUserID}); w == nil || w.cntrbID != pair.WinnerID {
		return ErrCollisionPairChanged
	}

	// Step 1: move the pair's identity row from the loser to the winner,
	// and only that one (moveLoserIdentitySQL, the link's statement; review
	// 25, H1: every identity row of the loser was moved, a second account's
	// with it). The loser carries no other account's (checked above).
	if _, err := tx.Exec(ctx, moveLoserIdentitySQL, pair.WinnerID, pair.LoserID, pair.PlatformID, pair.PlatformUserID); err != nil {
		return fmt.Errorf("move identities: %w", err)
	}

	// Step 2: merge non-empty fields from loser into winner with
	// prefer-existing semantics. Mirrors v0.20.2's pickMergeWinner
	// COALESCE pattern.
	if _, err := tx.Exec(ctx, `
		UPDATE aveloxis_data.contributors w
		SET cntrb_email = COALESCE(NULLIF(w.cntrb_email, ''), l.cntrb_email),
		    cntrb_canonical = COALESCE(NULLIF(w.cntrb_canonical, ''), l.cntrb_canonical),
		    cntrb_company = COALESCE(NULLIF(w.cntrb_company, ''), l.cntrb_company),
		    cntrb_location = COALESCE(NULLIF(w.cntrb_location, ''), l.cntrb_location),
		    cntrb_full_name = COALESCE(NULLIF(w.cntrb_full_name, ''), l.cntrb_full_name),
		    data_collection_date = NOW()
		FROM aveloxis_data.contributors l
		WHERE w.cntrb_id = $1::uuid AND l.cntrb_id = $2::uuid
	`, pair.WinnerID, pair.LoserID); err != nil {
		return fmt.Errorf("merge fields: %w", err)
	}

	// Step 3: insert loser's email as an alias pointing at winner.
	// Skip when loser has no email (no alias is meaningful in
	// that case). ON CONFLICT skip — the email may already map to
	// winner from a prior merge or via a normal contributor flow.
	if _, err := tx.Exec(ctx, `
		INSERT INTO aveloxis_data.contributors_aliases (cntrb_id, canonical_email, alias_email)
		SELECT $1::uuid,
		       COALESCE(NULLIF(w.cntrb_canonical, ''), w.cntrb_email),
		       l.cntrb_email
		FROM aveloxis_data.contributors w, aveloxis_data.contributors l
		WHERE w.cntrb_id = $1::uuid AND l.cntrb_id = $2::uuid
		  AND l.cntrb_email IS NOT NULL AND l.cntrb_email <> ''
		ON CONFLICT (alias_email) DO NOTHING
	`, pair.WinnerID, pair.LoserID); err != nil {
		return fmt.Errorf("insert alias: %w", err)
	}

	// Step 3b (code-review round 2026-09-06, finding 5): repoint the
	// loser's OWN alias rows to the winner before soft-deleting — a
	// dead-owned alias resolves nothing while blocking re-creation.
	if _, err := tx.Exec(ctx, mergeLoserAliasRepointSQL,
		pair.WinnerID, pair.LoserID); err != nil {
		return fmt.Errorf("repoint loser aliases: %w", err)
	}

	// Step 4: soft-delete the loser. Row stays in place; every FK
	// pointing at loser.cntrb_id remains valid; read-path queries
	// filter via COALESCE(cntrb_deleted, 0) = 0.
	if _, err := tx.Exec(ctx, `
		UPDATE aveloxis_data.contributors
		SET cntrb_deleted = 1, data_collection_date = NOW()
		WHERE cntrb_id = $1::uuid
	`, pair.LoserID); err != nil {
		return fmt.Errorf("soft-delete loser: %w", err)
	}

	// The merge epoch (merge_epoch.go): caches of contributor ids check
	// theirs at their next batch.
	if _, err := tx.Exec(ctx, bumpMergeEpochSQL); err != nil {
		return fmt.Errorf("bump the merge epoch: %w", err)
	}

	return tx.Commit(ctx)
}
