// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The store half of the re-link consumer (0.29.245; summary/70, 5.5). An
// advisory write records an owed re-link when what the advisory affects
// became known or changed (advisory_store.go). The consumer takes those
// rows, finds the repositories concerned, re-links each (the collector's
// RelinkRepository), and deletes exactly the rows it took. A repository
// whose re-link fails is handed to the pending table, which then owns it.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// TakeOwedAdvisoryRelinks returns up to limit owed re-link rows, oldest
// first. As for stamps, taking does not remove a row. through, when not 0,
// keeps to the rows up to that owed row: the batch a resumed pass is in.
func (s *PostgresStore) TakeOwedAdvisoryRelinks(ctx context.Context, limit int, through int64) ([]OwedAdvisoryStamp, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT o.owed_id, o.vuln_id
		FROM aveloxis_ops.advisory_owed o
		WHERE o.kind = 'relink' AND ($2::bigint = 0 OR o.owed_id <= $2)
		ORDER BY o.owed_id LIMIT $1`, limit, through)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (OwedAdvisoryStamp, error) {
		var o OwedAdvisoryStamp
		err := row.Scan(&o.OwedID, &o.VulnID)
		return o, err
	})
}

// RelinkHolder is one repository to re-link, with the package keys to
// re-link in it, sorted.
type RelinkHolder struct {
	RepoID int64
	Keys   []string
}

// relinkHoldersSQL finds the repositories a set of advisories ($1) must be
// re-linked for, after repository $2, at most $3 of them, in repository
// order, each with its package keys:
//
//   - a repository that has an open finding for one of the advisories,
//     for that finding's package (so a correction that removes a package
//     from the advisory reaches it);
//   - a repository that holds a package one of the advisories affects, by
//     the package key stored on the inventory and on the lockfile
//     packages.
//
// There is no lookup by ecosystem and name: the key is the only index, so
// the consumer runs only when every key fill is complete. A repository
// that is gone, or not in the collection queue, is left out, as scheduled
// scans leave it out.
const relinkHoldersSQL = `
	WITH adv AS (
		SELECT u.vuln_id FROM unnest($1::text[]) AS u(vuln_id)
	), keys AS (
		SELECT DISTINCT af.package_key
		FROM aveloxis_data.advisory_affected af JOIN adv ON adv.vuln_id = af.vuln_id
		WHERE af.package_key <> ''
	), held AS (
		SELECT v.repo_id, v.package_key
		FROM aveloxis_data.repo_deps_vulnerabilities v JOIN adv ON adv.vuln_id = v.vuln_id
		WHERE v.resolved_at IS NULL AND v.package_key IS NOT NULL AND v.repo_id > $2
		UNION
		SELECT l.repo_id, l.package_key
		FROM aveloxis_data.repo_deps_libyear l JOIN keys k ON k.package_key = l.package_key
		WHERE l.repo_id > $2
		UNION
		SELECT p.repo_id, p.package_key
		FROM aveloxis_data.repo_lockfile_packages p JOIN keys k ON k.package_key = p.package_key
		WHERE p.repo_id > $2
	)
	SELECT h.repo_id, array_agg(DISTINCT h.package_key ORDER BY h.package_key)
	FROM held h
	JOIN aveloxis_data.repos r ON r.repo_id = h.repo_id AND r.repo_gone_at IS NULL
	WHERE EXISTS (SELECT 1 FROM aveloxis_ops.collection_queue q WHERE q.repo_id = h.repo_id)
	GROUP BY h.repo_id
	ORDER BY h.repo_id
	LIMIT $3`

// RelinkHolders returns the next page of repositories to re-link for the
// advisories.
func (s *PostgresStore) RelinkHolders(ctx context.Context, vulnIDs []string, afterRepoID int64, limit int) ([]RelinkHolder, error) {
	rows, err := s.pool.Query(ctx, relinkHoldersSQL, vulnIDs, afterRepoID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (RelinkHolder, error) {
		var h RelinkHolder
		err := row.Scan(&h.RepoID, &h.Keys)
		return h, err
	})
}

// NoteRelinkFailure hands a repository's packages whose re-link failed to
// the pending table: each (repository, package) row counts its failures
// and is due again after their square times AdvisoryFetchBackoffUnit, at
// most AdvisoryFetchBackoffCap (the drain's backoff, for the drain's
// reason).
func (s *PostgresStore) NoteRelinkFailure(ctx context.Context, repoID int64, keys []string, fromNewChange bool) error {
	if len(keys) == 0 {
		return nil
	}
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			INSERT INTO aveloxis_ops.advisory_relink_pending AS p (repo_id, package_key, failures, retry_at)
			SELECT $1, u.key, 1, NOW() + make_interval(secs => $3)
			FROM unnest($2::text[]) AS u(key)
			ON CONFLICT (repo_id, package_key) DO UPDATE
			SET failures = p.failures + 1,
			    retry_at = NOW() + make_interval(secs => LEAST($4::double precision,
			                   (p.failures + 1)::double precision * (p.failures + 1) * $3)),
			    -- The row's age restarts when the failure is of a NEW change
			    -- (review round 1, B10): its owed row is deleted after the
			    -- pass, so this row is all that is left of it, and under an
			    -- older row's age it could be aged out before its first
			    -- retry. A failed RETRY keeps the age: that is what ends it.
			    created_at = CASE WHEN $5::boolean THEN NOW() ELSE p.created_at END`,
			repoID, keys, AdvisoryFetchBackoffUnit.Seconds(), AdvisoryFetchBackoffCap.Seconds(), fromNewChange)
		return err
	})
}

// DueRelinkPending returns up to limit repositories with pending re-links
// that are due, in repository order, each with its due package keys.
func (s *PostgresStore) DueRelinkPending(ctx context.Context, limit int) ([]RelinkHolder, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT p.repo_id, array_agg(p.package_key ORDER BY p.package_key)
		FROM aveloxis_ops.advisory_relink_pending p
		WHERE p.retry_at <= NOW()
		GROUP BY p.repo_id
		ORDER BY p.repo_id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (RelinkHolder, error) {
		var h RelinkHolder
		err := row.Scan(&h.RepoID, &h.Keys)
		return h, err
	})
}

// ClearRelinkPending removes a repository's pending rows for packages whose
// re-link succeeded.
func (s *PostgresStore) ClearRelinkPending(ctx context.Context, repoID int64, keys []string) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `DELETE FROM aveloxis_ops.advisory_relink_pending
			WHERE repo_id = $1 AND package_key = ANY($2::text[])`, repoID, keys)
		return err
	})
}

// DeleteAgedRelinkWork deletes owed re-link rows and pending re-links
// created more than olderThan ago, and reports how many of each. By then
// the holders have been scanned, and a scan carries every change. Stamp
// rows are never aged out: the cache has no time limit, so a dropped stamp
// would leave a page stale for good.
func (s *PostgresStore) DeleteAgedRelinkWork(ctx context.Context, olderThan time.Duration) (owed, pending int64, err error) {
	err = s.withRetry(ctx, func(ctx context.Context) error {
		tag, err := s.pool.Exec(ctx, `DELETE FROM aveloxis_ops.advisory_owed
			WHERE kind = 'relink' AND created_at < NOW() - make_interval(secs => $1)`, olderThan.Seconds())
		if err != nil {
			return err
		}
		owed = tag.RowsAffected()
		tag, err = s.pool.Exec(ctx, `DELETE FROM aveloxis_ops.advisory_relink_pending
			WHERE created_at < NOW() - make_interval(secs => $1)`, olderThan.Seconds())
		if err != nil {
			return err
		}
		pending = tag.RowsAffected()
		return nil
	})
	return owed, pending, err
}

// relinkCursorMarker is the re-link pass's resume point (0.29.264; review
// round 1, B2): the batch it is in, as the highest owed row of the batch
// (bound_id), and the last repository it finished (cursor_id). A pass that
// is interrupted, by a shutdown or a store error, continues there; without
// it every interrupted pass began again at the first repository, and a
// pass longer than the time between restarts never completed.
const relinkCursorMarker = "advisory-relink-cursor"

// GetRelinkCursor returns the resume point, and whether there is one.
//
// rows is how many owed rows the batch held when it was last walked from
// its beginning (review round 2): a batch is "the rows up to the bound",
// and a row with a lower id can commit after the batch was first taken
// (identifiers are handed out before commit). A resumed pass that finds
// MORE rows than this walks the batch again from its first holder.
func (s *PostgresStore) GetRelinkCursor(ctx context.Context) (bound, after int64, rows int, ok bool, err error) {
	err = s.pool.QueryRow(ctx, `SELECT bound_id, cursor_id, rows_done FROM aveloxis_ops.program_markers WHERE marker = $1`,
		relinkCursorMarker).Scan(&bound, &after, &rows)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, 0, false, err
	}
	return bound, after, rows, true, nil
}

// SetRelinkCursor records the batch and the last repository finished.
func (s *PostgresStore) SetRelinkCursor(ctx context.Context, bound, after int64, rows int) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			INSERT INTO aveloxis_ops.program_markers (marker, bound_id, cursor_id, rows_done) VALUES ($1, $2, $3, $4)
			ON CONFLICT (marker) DO UPDATE SET bound_id = EXCLUDED.bound_id, cursor_id = EXCLUDED.cursor_id,
			    rows_done = EXCLUDED.rows_done, updated_at = NOW()`,
			relinkCursorMarker, bound, after, rows)
		return err
	})
}

// ClearRelinkCursor removes the resume point: the batch is done.
func (s *PostgresStore) ClearRelinkCursor(ctx context.Context) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `DELETE FROM aveloxis_ops.program_markers WHERE marker = $1`, relinkCursorMarker)
		return err
	})
}
