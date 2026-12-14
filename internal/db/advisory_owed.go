// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// Owed stamps (0.29.239; summary/70, 5.3, operator decision D13).
//
// A repository's cached answers have one validity stamp, and none has a
// time limit: every writer of a table they read stamps the repository in
// the transaction of its data. An advisory is not a repository's row. A
// change to one touches no finding, and stamping every repository that
// holds it inside the advisory write would take thousands of row locks in
// one transaction (the most-held advisory on the fleet of 2026-11-28 had
// 11,111 holders; the 99th percentile was 2,995).
//
// So a write that changes what a page shows of an advisory writes one OWED
// row in its own transaction, and a single loop, the settler, turns owed
// rows into stamps: it takes rows, finds the repositories holding those
// advisories, stamps them in bounded batches in repository order, and
// deletes exactly the rows it took. A page is stale from the advisory's
// commit to the settle: at most the pass in progress, the settler's
// interval, and the settling pass.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// advisoryHoldInitialFill is the cause of the first-fill hold, and the name
// of its row of program_markers: started by the migrate that seeds the
// store, ended by the settler when the drain's initial pass is complete or
// the hold's bound has passed.
const advisoryHoldInitialFill = "advisory_hold_initial_fill"

// advisoryDisplayedSQL is what a cached answer can show of an advisory row
// aliased a: its displayed form (advisoryVariantSQL), the facts read beside
// it, and the digest of the sources' statements it is sent with
// (assertions_digest, R4-4: source_values). A write owes a stamp exactly when this value differs before
// and after it. TestEveryAdvisoryColumnACachedReaderNamesIsDisplayed holds
// it a superset of the advisory columns the readers name, so that a column
// a reader starts to show cannot be left out.
const advisoryDisplayedSQL = `(` + advisoryVariantSQL + ` || jsonb_build_object(
		'published_at', a.published_at, 'withdrawn_at', a.withdrawn_at, 'malicious', a.malicious,
		'exploited', a.exploited, 'exploited_sources', a.exploited_sources, 'likely', a.likely,
		'cve_rejected', a.cve_rejected, 'assertions', a.assertions_digest))`

// oweAdvisoryStampSQL writes the owed stamp of one advisory write, in the
// writer's transaction, after the write: one row when the displayed value
// ($2, read before the write) differs from the stored one now, none when it
// does not. $3 says the write was a first fill (a seeded or stub row became
// a fetched record); such a row waits for the first-fill hold while that
// hold lasts, because the first fill changes nearly every advisory at once
// and settling as it goes would replay each repository's pages once per
// pass for days. A real change during the hold (a withdrawal on day two) is
// not a first fill and settles normally.
const oweAdvisoryStampSQL = `
	INSERT INTO aveloxis_ops.advisory_owed (kind, vuln_id, held_cause)
	SELECT 'stamp', a.vuln_id,
	       CASE WHEN $3::boolean AND EXISTS (
	                 SELECT 1 FROM aveloxis_ops.program_markers m
	                 WHERE m.marker = '` + advisoryHoldInitialFill + `' AND m.completed_at IS NULL)
	            THEN '` + advisoryHoldInitialFill + `' ELSE '' END
	FROM aveloxis_data.advisories a
	WHERE a.vuln_id = $1 AND ` + advisoryDisplayedSQL + ` IS DISTINCT FROM $2::jsonb
	ON CONFLICT (owed_id) DO NOTHING`

// OwedAdvisoryStamp is one owed row the settler took.
type OwedAdvisoryStamp struct {
	OwedID int64
	VulnID string
}

// StartAdvisoryFirstFillHold starts the first-fill hold if it has never
// been started. It is called by the migrate that seeds the store: the hold
// runs "from the deploy".
func (s *PostgresStore) StartAdvisoryFirstFillHold(ctx context.Context) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `INSERT INTO aveloxis_ops.program_markers (marker) VALUES ($1)
			ON CONFLICT (marker) DO NOTHING`, advisoryHoldInitialFill)
		return err
	})
}

// EndAdvisoryFirstFillHold ends the first-fill hold when its condition is
// met: the drain's initial pass is complete, or the hold is older than
// bound (so a drain that is switched off, or cannot finish, does not hold
// stamps for ever). It reports whether this call ended it and how long it
// ran. A hold that was never started, or has ended, is left alone.
func (s *PostgresStore) EndAdvisoryFirstFillHold(ctx context.Context, bound time.Duration) (ended bool, ran time.Duration, byBound bool, err error) {
	err = s.withRetry(ctx, func(ctx context.Context) error {
		var seconds float64
		qerr := s.pool.QueryRow(ctx, `
			UPDATE aveloxis_ops.program_markers h
			SET completed_at = NOW(), updated_at = NOW()
			WHERE h.marker = $1 AND h.completed_at IS NULL
			  AND (EXISTS (SELECT 1 FROM aveloxis_ops.program_markers d WHERE d.marker = $2 AND d.completed_at IS NOT NULL)
			       OR h.started_at <= NOW() - $3::interval)
			RETURNING EXTRACT(EPOCH FROM (NOW() - h.started_at)),
			          NOT EXISTS (SELECT 1 FROM aveloxis_ops.program_markers d WHERE d.marker = $2 AND d.completed_at IS NOT NULL)`,
			advisoryHoldInitialFill, advisoryDrainInitialMarker, bound).Scan(&seconds, &byBound)
		if errors.Is(qerr, pgx.ErrNoRows) {
			ended = false
			return nil // not started, already ended, or its condition is not met
		}
		if qerr != nil {
			return qerr
		}
		ended, ran = true, time.Duration(seconds*float64(time.Second))
		return nil
	})
	return ended, ran, byBound, err
}

// TakeOwedAdvisoryStamps returns up to limit owed stamp rows, oldest first,
// leaving those whose hold still lasts. Taking does not remove a row: the
// settler deletes what it took once the holders are stamped, and a settler
// that died simply takes the rows again.
func (s *PostgresStore) TakeOwedAdvisoryStamps(ctx context.Context, limit int) ([]OwedAdvisoryStamp, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT o.owed_id, o.vuln_id
		FROM aveloxis_ops.advisory_owed o
		WHERE o.kind = 'stamp'
		  AND (o.held_cause = '' OR NOT EXISTS (
		        SELECT 1 FROM aveloxis_ops.program_markers m
		        WHERE m.marker = o.held_cause AND m.completed_at IS NULL))
		ORDER BY o.owed_id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (OwedAdvisoryStamp, error) {
		var o OwedAdvisoryStamp
		err := row.Scan(&o.OwedID, &o.VulnID)
		return o, err
	})
}

// AdvisoryHolderRepos returns up to limit repositories, after afterRepoID in
// repository order, that have a finding for any of the advisories: resolved
// findings included, since a resolved finding's page shows the advisory too.
func (s *PostgresStore) AdvisoryHolderRepos(ctx context.Context, vulnIDs []string, afterRepoID int64, limit int) ([]int64, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT DISTINCT v.repo_id
		FROM aveloxis_data.repo_deps_vulnerabilities v
		WHERE v.vuln_id = ANY($1::text[]) AND v.repo_id > $2
		ORDER BY v.repo_id LIMIT $3`, vulnIDs, afterRepoID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

// StampRepoCacheStates replaces the cache state of a batch of repositories
// in one transaction. The rows are locked first, in repository order, FOR
// NO KEY UPDATE, so two stampers (or a stamper and a collection job) take
// them in one order and a foreign-key check on a repos row is not blocked.
func (s *PostgresStore) StampRepoCacheStates(ctx context.Context, repoIDs []int64) error {
	if len(repoIDs) == 0 {
		return nil
	}
	return s.withRetry(ctx, func(ctx context.Context) error {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `SELECT repo_id FROM aveloxis_data.repos WHERE repo_id = ANY($1::bigint[])
			ORDER BY repo_id FOR NO KEY UPDATE`, repoIDs); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, stampRepoCacheStateSQL+` WHERE repo_id = ANY($1::bigint[])`, repoIDs); err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
}

// DeleteOwedAdvisoryRows deletes exactly the owed rows named, by primary
// key. Never by a bound on the sequence: a writer whose row has a lower
// number can commit after the settler read, and a bound would remove a row
// the settler never saw.
func (s *PostgresStore) DeleteOwedAdvisoryRows(ctx context.Context, owedIDs []int64) error {
	if len(owedIDs) == 0 {
		return nil
	}
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `DELETE FROM aveloxis_ops.advisory_owed WHERE owed_id = ANY($1::bigint[])`, owedIDs)
		return err
	})
}
