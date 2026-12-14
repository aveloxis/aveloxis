// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"log/slog"
)

// CntrbIDMigrationCounts is the result of a candidate-set count.
// total = all migration candidates; safe = no collision (target
// deterministic cntrb_id doesn't already exist on a different row);
// collisions = candidates whose target is taken (rename-merge case).
type CntrbIDMigrationCounts struct {
	Total      int
	Safe       int
	Collisions int
}

// candidateSetSQL is the load-bearing CTE shared by the count, the
// dry-run sample, and the live UPDATE. The target id is PlatformUUID of the
// identity row, built by identityDerivedIDSQL (github_uuid.go, the layout's
// one SQL twin); a row is left out when it already sits at a GitHub-derived
// id of either layout (contributorRowIDIsDerivedSQL, contributorRowIDForgeSQL;
// the literal 1 is github.com's platform_id), as since v0.22.2.
//
// Numbers of layout A only (<= 2^32-1), as before the twin: no number above
// it exists on either database (summary/77 §8, Q21b). The twin derives B'
// for such a number all the same.
//
// The set is the same as before the twin for every id a release has
// written, not for every id. The row test it replaced
// (LIKE '01%' AND LIKE '%000000000000': bytes 10..15 zero) and the derived
// tail test (bytes 9..15 zero, or 9..14 zero and the B' marker 0x01 in byte
// 15) agree on every id of layouts A and B. They differ only for an id no
// earlier release derived: a random id with bytes 10..15 zero and byte 9
// non-zero (the old test left it out, this one takes it; odds of 2^-48),
// and a B' id or a random id with that tail (this one leaves it out; no
// stored row has one, summary/77 §8, Q21a).
//
// A row already at the derived id of one of its own identities (of the
// numbers the set takes) is left out with ALL its identities (0.29.309,
// review round 1, IS-1). Such a row is a GitLab account's own row (a
// GitHub-derived one is left out above): its own identity's candidate has
// new_id = old_id, and every batch "migrated" it again, writing
// data_collection_date and counting a row, so the command's loop never
// reached a batch of 0 and the plan never said "nothing to migrate". The
// whole row is left out, not only that candidate: a row that also carries
// another identity had two join rows in the UPDATE ... FROM, and which one
// PostgreSQL takes is not defined (in the test, before this rule, it took
// the no-op at every batch; TestMigrateCntrbIDsLeavesARowAtItsOwnDerivedIDOut). Dropping only
// the no-op would make the move to the other identity's id certain; leaving
// the row out keeps it where it is. Every other row's candidates are what
// they were, and no candidate targets such a row's id but its own identity
// (contributor_identities is unique on the platform and the number), so no
// row can move because of this; the rows it changes are rows that now
// never move. Restricting every forge-derived row is summary/75 item 10,
// not this.
//
// An identity row of a platform that is not a forge is no candidate, and a
// row that carries one (a number of layout A, the numbers the set takes) is
// left out with ALL its identities (0.29.310, review round 2, ID2-F1). The
// twin derives no id for such a platform (identityDerivedIDSQL is NULL), as
// Go derives none: the row is not moved to one. The whole row is left out,
// its forge identities with it: a row that carries a numbered identity of a
// platform that is not a forge is held back whole and moved by no command
// (0.29.311, review round 3, I3-F1; the operator's decision). That is a
// choice, not a property of earlier releases: 0.29.309 moved such a row
// when it sat at a random id, and only a row at the "derived" id of its
// own git-only number was left out (the rule above). Whether any such row
// exists is the operator's query before 0.29.310 ships (production is to
// hold none). If some do, a narrower rule is the follow-up, with the
// operator's approval (recorded in the ledger): 0.29.309's set with the
// non-forge identity itself no candidate, and a row at its own git-only
// number's id still left out. The set only shrinks: every candidate it
// has, the set before had. A row left out now never moves, and keeps its
// id, so in a database that holds such a row another row whose derived id
// it sits at stays too. A database with no identity row of a platform that
// is not a forge has the set it had.
const candidateSetSQL = `
WITH candidates AS (
  SELECT contributors.cntrb_id AS old_id,
         contributors.cntrb_login,
         ci.platform_id,
         ci.platform_user_id,
         ` + identityDerivedIDSQL + ` AS new_id
  FROM aveloxis_data.contributors
  JOIN aveloxis_data.contributor_identities ci ON contributors.cntrb_id = ci.cntrb_id
  WHERE contributors.cntrb_login != ''
    AND NOT (` + contributorRowIDIsDerivedSQL + ` AND ` + contributorRowIDForgeSQL + ` = 1)
    AND ci.platform_user_id > 0
    AND ci.platform_user_id <= 4294967295
    AND COALESCE(contributors.cntrb_deleted, 0) = 0
    AND NOT EXISTS (
      SELECT 1 FROM aveloxis_data.contributor_identities ci
      WHERE ci.cntrb_id = contributors.cntrb_id
        AND ci.platform_user_id > 0
        AND ci.platform_user_id <= 4294967295
        AND (` + identityDerivedIDSQL + ` = contributors.cntrb_id
             OR NOT ` + identityPlatformIsAForgeSQL + `)
    )
)`

// CountCntrbIDMigrationCandidates returns the count breakdown for
// the v0.22.2 cntrb_id migration. No writes. Cheap on a 1.7M-
// contributor production DB (one indexed scan + correlated EXISTS).
func CountCntrbIDMigrationCandidates(ctx context.Context, store *PostgresStore) (CntrbIDMigrationCounts, error) {
	var out CntrbIDMigrationCounts
	err := store.pool.QueryRow(ctx, candidateSetSQL+`
		SELECT
			COUNT(*) AS total,
			COUNT(*) FILTER (WHERE NOT EXISTS (
				SELECT 1 FROM aveloxis_data.contributors c2
				WHERE c2.cntrb_id = candidates.new_id AND c2.cntrb_id <> candidates.old_id
			)) AS safe,
			COUNT(*) FILTER (WHERE EXISTS (
				SELECT 1 FROM aveloxis_data.contributors c2
				WHERE c2.cntrb_id = candidates.new_id AND c2.cntrb_id <> candidates.old_id
			)) AS collision_count
		FROM candidates
	`).Scan(&out.Total, &out.Safe, &out.Collisions)
	return out, err
}

// CntrbIDMigrationCandidate is one row in the dry-run sample.
type CntrbIDMigrationCandidate struct {
	Login          string
	OldID          string
	NewID          string
	PlatformUserID int64
}

// SampleCntrbIDMigrationCandidates returns up to `limit` non-
// collision candidate rows for dry-run display.
func SampleCntrbIDMigrationCandidates(ctx context.Context, store *PostgresStore, limit int) ([]CntrbIDMigrationCandidate, error) {
	rows, err := store.pool.Query(ctx, candidateSetSQL+`
		SELECT cntrb_login, old_id::text, new_id::text, platform_user_id
		FROM candidates
		WHERE NOT EXISTS (
			SELECT 1 FROM aveloxis_data.contributors c2
			WHERE c2.cntrb_id = candidates.new_id AND c2.cntrb_id <> candidates.old_id
		)
		ORDER BY cntrb_login
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []CntrbIDMigrationCandidate
	for rows.Next() {
		var c CntrbIDMigrationCandidate
		if err := rows.Scan(&c.Login, &c.OldID, &c.NewID, &c.PlatformUserID); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// MigrateCntrbIDsBatch runs one batched UPDATE of up to batchSize
// non-collision candidate rows, swapping random cntrb_id values to
// deterministic PlatformUUID form. ON UPDATE CASCADE (v0.22.1)
// propagates the change through every child FK column atomically
// in the same transaction.
//
// Returns the number of contributor rows updated this batch. Zero
// means there are no more eligible candidates (either drained, or
// only collisions remain).
func MigrateCntrbIDsBatch(ctx context.Context, store *PostgresStore, batchSize int) (int64, error) {
	if batchSize <= 0 {
		return 0, fmt.Errorf("batchSize must be > 0")
	}
	tag, err := store.pool.Exec(ctx, candidateSetSQL+`,
		batch AS (
			SELECT old_id, new_id
			FROM candidates
			WHERE NOT EXISTS (
				SELECT 1 FROM aveloxis_data.contributors c2
				WHERE c2.cntrb_id = candidates.new_id AND c2.cntrb_id <> candidates.old_id
			)
			LIMIT $1
		)
		UPDATE aveloxis_data.contributors c
		SET cntrb_id = b.new_id,
		    data_collection_date = NOW()
		FROM batch b
		WHERE c.cntrb_id = b.old_id`, batchSize)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// PrecheckCntrbIDCascade verifies every cntrb_id FK has ON UPDATE
// CASCADE. Returns the names of any constraints missing it. The
// v0.22.2 migration refuses to run when this list is non-empty
// (override available via --skip-precheck).
func PrecheckCntrbIDCascade(ctx context.Context, store *PostgresStore, logger *slog.Logger) ([]string, error) {
	rows, err := store.pool.Query(ctx, `
		SELECT tc.constraint_name, rc.update_rule
		FROM information_schema.table_constraints tc
		JOIN information_schema.referential_constraints rc
		  ON tc.constraint_name = rc.constraint_name AND tc.table_schema = rc.constraint_schema
		JOIN information_schema.constraint_column_usage ccu
		  ON rc.unique_constraint_name = ccu.constraint_name AND rc.unique_constraint_schema = ccu.table_schema
		WHERE tc.constraint_type = 'FOREIGN KEY'
		  AND ccu.table_schema = 'aveloxis_data'
		  AND ccu.table_name = 'contributors'
		  AND ccu.column_name = 'cntrb_id'
	`)
	if err != nil {
		return nil, fmt.Errorf("query referential_constraints: %w", err)
	}
	defer rows.Close()
	var missing []string
	for rows.Next() {
		var name, rule string
		if err := rows.Scan(&name, &rule); err != nil {
			return nil, err
		}
		if rule != "CASCADE" {
			missing = append(missing, fmt.Sprintf("%s (update_rule=%s)", name, rule))
		}
	}
	return missing, rows.Err()
}
