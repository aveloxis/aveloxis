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
