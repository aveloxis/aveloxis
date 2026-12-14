// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
)

// The contributor merge epoch (review 25, H2). A process keeps contributor
// ids in memory (the ContributorResolver's cache, the commit resolver's
// address and commit caches); a merge made by another process or session
// soft-deletes some of them, and a cached id then names a dead row for
// the rest of the cache's life. Every merge that soft-deletes a contributor
// (the address search's link, the rename, the operator's
// merge-cntrb-collisions) bumps one counter in the same transaction; a
// cache remembers the counter it was filled under, reads it again at most
// once per batch, and when it moved checks its ids in one statement and
// drops the dead ones. The counter is a row of aveloxis_ops.program_markers
// (its rows_done), so no table is added.
//
// The migrate's automation-phantom heal soft-deletes rows too and does not
// bump: it runs with the collection stopped, and the rows it takes carry
// no forge user number and no login, so no cache holds them.
const mergeEpochMarker = "contributor-merge-epoch"

// bumpMergeEpochSQL is the bump. It is a merge's LAST statement before its
// commit: the marker row is the one row every merge locks, and a merge
// that holds it waits for nothing more, so it adds no lock cycle; and the
// merges hold it only for their commit.
const bumpMergeEpochSQL = `
	INSERT INTO aveloxis_ops.program_markers (marker, rows_done)
	VALUES ('` + mergeEpochMarker + `', 1)
	ON CONFLICT (marker) DO UPDATE SET rows_done = program_markers.rows_done + 1, updated_at = NOW()`

// MergeEpoch reads the contributor merge epoch (0 before the first merge).
func (s *PostgresStore) MergeEpoch(ctx context.Context) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE((SELECT rows_done FROM aveloxis_ops.program_markers WHERE marker = '`+mergeEpochMarker+`'), 0)`).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("read the contributor merge epoch: %w", err)
	}
	return n, nil
}

// DeadContributorIDs returns which of ids are soft-deleted or absent: the
// ids a cache must drop. One statement for the whole set.
func (s *PostgresStore) DeadContributorIDs(ctx context.Context, ids []string) (map[string]bool, error) {
	dead := map[string]bool{}
	if len(ids) == 0 {
		return dead, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT q.id::text FROM unnest($1::uuid[]) AS q(id)
		WHERE NOT EXISTS (SELECT 1 FROM aveloxis_data.contributors c
		                  WHERE c.cntrb_id = q.id AND COALESCE(c.cntrb_deleted, 0) = 0)`, ids)
	if err != nil {
		return nil, fmt.Errorf("check cached contributor ids: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("check cached contributor ids: %w", err)
		}
		dead[id] = true
	}
	return dead, rows.Err()
}

// MergeEpochRevalidateMax is the most cached ids a cache re-validates when
// the epoch moved; a cache holding more is dropped whole instead (review 28,
// F5). It is one batch of the staged processing (the collector's
// processBatchSize, pinned equal there): re-validating is one statement
// over every cached id (about 77 ms at 50,000, and during an operator
// merge the epoch moves at every pair, so every batch of every worker would
// pay it), while a dropped cache costs at most one identity read per key
// the next batch actually uses, which is at most a batch's worth.
const MergeEpochRevalidateMax = 500

// EpochReader is what a cache's check reads: the merge epoch and which of
// its ids are dead. *PostgresStore is one.
type EpochReader interface {
	MergeEpoch(ctx context.Context) (int64, error)
	DeadContributorIDs(ctx context.Context, ids []string) (map[string]bool, error)
}

// MergeEpochGuard is one cache's record of the merge epoch it was last
// checked under: the one implementation of the check that every cache of
// contributor ids calls once per batch (the resolver's, the commit
// resolver's, the mailing-list drain's).
type MergeEpochGuard struct {
	epoch int64
	known bool
}

// ids returns the DISTINCT contributor ids the cache holds; entries that
// carry none (a cached miss, a refusal, a sender with no contributor) are
// not counted and are never dropped by the check: they name no row a merge
// can take away, and dropping them only sends their lookups again (review
// 31, R31-1: counting them made a commit run past about 500 resolved
// commits drop everything at every moved epoch, and each unresolvable
// author cost its commit lookup and two search calls again).
//
// Stale reads the epoch. Unchanged (and known): nothing to do, (nil, false,
// nil), and ids is not called. Moved, or never read: with at most
// MergeEpochRevalidateMax distinct ids, the dead ones (one statement); with
// more, dropAll, which the caller applies to the entries that carry an id
// and to no other. The guard records the new epoch only when the answer is
// complete, so a failed check is asked again at the next batch (SR-5: an
// unknown epoch is not "unchanged").
func (g *MergeEpochGuard) Stale(ctx context.Context, r EpochReader, ids func() []string) (dead map[string]bool, dropAll bool, err error) {
	epoch, err := r.MergeEpoch(ctx)
	if err != nil {
		return nil, false, err
	}
	if g.known && epoch == g.epoch {
		return nil, false, nil
	}
	held := ids()
	if len(held) > MergeEpochRevalidateMax {
		g.epoch, g.known = epoch, true
		return nil, true, nil
	}
	dead, err = r.DeadContributorIDs(ctx, held)
	if err != nil {
		return nil, false, err
	}
	g.epoch, g.known = epoch, true
	return dead, false, nil
}

// SyncMergeEpoch is the ContributorResolver's check, called at the start of
// a batch (never per hit), through MergeEpochGuard: when the merge epoch
// moved since the cache was checked, the dead ids are dropped (or the
// whole cache, past MergeEpochRevalidateMax); the next Resolve of a dropped
// key reads the identity row again, which a merge moved to its winner. The
// number dropped is returned and kept in StaleDropped. A failed read leaves
// the cache as it is and is returned.
func (r *ContributorResolver) SyncMergeEpoch(ctx context.Context) (int, error) {
	dead, dropAll, err := r.epochGuard.Stale(ctx, r.store, func() []string {
		seen := make(map[string]bool, len(r.cache))
		ids := make([]string, 0, len(r.cache))
		for _, id := range r.cache {
			if id != "" && !seen[id] {
				seen[id] = true
				ids = append(ids, id)
			}
		}
		return ids
	})
	if err != nil {
		return 0, err
	}
	dropped := 0
	for k, id := range r.cache {
		if id != "" && (dropAll || dead[id]) {
			delete(r.cache, k)
			dropped++
		}
	}
	r.StaleDropped += dropped
	return dropped, nil
}
