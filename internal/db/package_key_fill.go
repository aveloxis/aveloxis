// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// The package-key fill (summary/70, 4.2; v0.29.173). From 0.29.172 every
// inventory row and lockfile package row is written with its package key. A
// repository that is not analysed again (archived, gone, failing) keeps rows
// from before that release, with no key. The fill gives them one.
//
// It walks each table ONCE, by its surrogate key: each step takes the next
// batch of rows above the cursor and at or below the largest key the table
// had when the fill began. It never selects by "the key is NULL": a row that
// cannot be keyed (no ecosystem, no name) would be selected for ever and the
// walk would never end. Such a row is passed over, stays NULL and is counted.
// Rows inserted after the fill began are above the bound and carry their key
// by construction, with one exception that no released database can have:
// a row CARRIED for a manifest that failed (replaceLibyearDeleteAndCarrySQL)
// is a new row that copies package_key as stored. A row can be carried only
// if it names its manifest (0.29.160 on) and is keyless only if written
// before 0.29.172, so only a database that ran one of those twelve
// unreleased builds can hold one, and there it stays NULL and is counted
// where every keyless row is. Not handled further (review round 1 of the
// vulnerability program's first part, declined with this reason): the
// release upgrades from 0.29.146, whose rows name no manifest. The tables
// are replaced per analysis, so live rows are
// sparse in the key range; the walk asks for "the next N rows", not for
// fixed-width windows of keys, most of which would be empty.
//
// A stopped serve resumes at the stored cursor, and a complete marker ends
// the fill for good. TestPackageKeyFillRunsToDone drives it to done, two rows
// a step, over rows that include one that can never be keyed and one inserted
// after the bound was fixed, and checks that done is stable.

// PackageKeyFillTable names a table the fill walks.
type PackageKeyFillTable string

const (
	PackageKeyFillInventory PackageKeyFillTable = "repo_deps_libyear"
	PackageKeyFillLockfile  PackageKeyFillTable = "repo_lockfile_packages"
	// PackageKeyFillFindings (0.29.244): the findings, keyed by purl.
	PackageKeyFillFindings PackageKeyFillTable = "repo_deps_vulnerabilities"
)

// PackageKeyFillTables is the order the scheduler's loop walks them in.
var PackageKeyFillTables = []PackageKeyFillTable{PackageKeyFillInventory, PackageKeyFillLockfile, PackageKeyFillFindings}

// The statements, one literal per table: the write-policy analyzer reads
// literals and cannot judge a statement assembled from a table name.
const (
	fillInventoryBoundSQL = `SELECT COALESCE(MAX(repo_deps_libyear_id), 0) FROM aveloxis_data.repo_deps_libyear`
	fillInventoryPageSQL  = `
		SELECT repo_deps_libyear_id, COALESCE(package_manager, ''), COALESCE(name, ''), ''
		FROM aveloxis_data.repo_deps_libyear
		WHERE repo_deps_libyear_id > $1 AND repo_deps_libyear_id <= $2
		ORDER BY repo_deps_libyear_id LIMIT $3`
	// The inventory's write returns its repository: the step stamps it
	// (FillPackageKeysStep).
	fillInventoryWriteSQL = `
		UPDATE aveloxis_data.repo_deps_libyear SET package_key = $2
		WHERE repo_deps_libyear_id = $1 AND package_key IS NULL
		RETURNING repo_id`

	fillLockfileBoundSQL = `SELECT COALESCE(MAX(lockfile_pkg_id), 0) FROM aveloxis_data.repo_lockfile_packages`
	fillLockfilePageSQL  = `
		SELECT lockfile_pkg_id, COALESCE(ecosystem, ''), COALESCE(package_name, ''), ''
		FROM aveloxis_data.repo_lockfile_packages
		WHERE lockfile_pkg_id > $1 AND lockfile_pkg_id <= $2
		ORDER BY lockfile_pkg_id LIMIT $3`
	fillLockfileWriteSQL = `
		UPDATE aveloxis_data.repo_lockfile_packages SET package_key = $2
		WHERE lockfile_pkg_id = $1 AND package_key IS NULL`

	// The findings: the ecosystem, the name and, third, the purl, which
	// is what the key is computed from when it reads (findingPackageKey).
	fillFindingsBoundSQL = `SELECT COALESCE(MAX(vuln_id_seq), 0) FROM aveloxis_data.repo_deps_vulnerabilities`
	fillFindingsPageSQL  = `
		SELECT vuln_id_seq, COALESCE(ecosystem, ''), COALESCE(package_name, ''), COALESCE(package_purl, '')
		FROM aveloxis_data.repo_deps_vulnerabilities
		WHERE vuln_id_seq > $1 AND vuln_id_seq <= $2
		ORDER BY vuln_id_seq LIMIT $3`
	// 0.29.256: the same pass gives the row its scanned version ($3, never
	// NULL: "" is "the purl has none"), including a row whose key is
	// already there or cannot be computed ($2 NULL).
	fillFindingsWriteSQL = `
		UPDATE aveloxis_data.repo_deps_vulnerabilities
		   SET package_key = COALESCE(package_key, $2), scanned_version = COALESCE(scanned_version, $3)
		 WHERE vuln_id_seq = $1 AND (package_key IS NULL OR scanned_version IS NULL)`
)

// packageKeyOfFillRow is the key of one row a fill reads: the inventory's
// and the lockfile's from the manager and the name, a finding's by
// findingPackageKey.
func packageKeyOfFillRow(table PackageKeyFillTable, ecosystem, name, purl string) string {
	if table == PackageKeyFillFindings {
		return findingPackageKey(purl, ecosystem, name)
	}
	return packageKeyOrEmpty(ecosystem, name)
}

// PackageKeyFillsComplete reports whether every table's fill has run to
// its end. The ticker's fan-out looks repositories up by the key and has no
// other lookup, so it runs only then (summary/70, 5.5).
func (s *PostgresStore) PackageKeyFillsComplete(ctx context.Context) (bool, error) {
	for _, table := range PackageKeyFillTables {
		p, err := s.GetPackageKeyFillProgress(ctx, table)
		if err != nil {
			return false, err
		}
		if !p.Complete {
			return false, nil
		}
	}
	return true, nil
}

// packageKeyFillMarkerSQL is the statement that writes the fill's marker
// with its bound, for a table packageKeyFillSQL accepts.
func packageKeyFillMarkerSQL(table PackageKeyFillTable) (string, error) {
	boundSQL, _, _, err := packageKeyFillSQL(table)
	if err != nil {
		return "", err
	}
	return `
			INSERT INTO aveloxis_ops.program_markers (marker, bound_id)
			VALUES ($1, (` + boundSQL + `))
			ON CONFLICT (marker) DO NOTHING`, nil
}

func packageKeyFillSQL(table PackageKeyFillTable) (bound, page, write string, err error) {
	switch table {
	case PackageKeyFillInventory:
		return fillInventoryBoundSQL, fillInventoryPageSQL, fillInventoryWriteSQL, nil
	case PackageKeyFillLockfile:
		return fillLockfileBoundSQL, fillLockfilePageSQL, fillLockfileWriteSQL, nil
	case PackageKeyFillFindings:
		return fillFindingsBoundSQL, fillFindingsPageSQL, fillFindingsWriteSQL, nil
	}
	return "", "", "", fmt.Errorf("package-key fill: %q is not a table it walks", table)
}

func packageKeyFillMarker(table PackageKeyFillTable) string {
	return "package-key-fill:" + string(table)
}

// PackageKeyFillProgress is a fill's marker, as stored.
type PackageKeyFillProgress struct {
	Started   bool
	Complete  bool
	Cursor    int64
	Bound     int64
	Filled    int64 // rows visited that can be keyed (written, or already keyed)
	Unkeyable int64 // rows visited that cannot be keyed and were left NULL
	UpdatedAt time.Time
}

// GetPackageKeyFillProgress reads a fill's marker. A fill that has not begun
// has none: Started is false.
func (s *PostgresStore) GetPackageKeyFillProgress(ctx context.Context, table PackageKeyFillTable) (PackageKeyFillProgress, error) {
	var p PackageKeyFillProgress
	var completed *time.Time
	err := s.pool.QueryRow(ctx, `
		SELECT cursor_id, bound_id, rows_done, rows_skipped, completed_at, updated_at
		FROM aveloxis_ops.program_markers WHERE marker = $1`, packageKeyFillMarker(table)).
		Scan(&p.Cursor, &p.Bound, &p.Filled, &p.Unkeyable, &completed, &p.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, nil
	}
	if err != nil {
		return p, err
	}
	p.Started, p.Complete = true, completed != nil
	return p, nil
}

// FillPackageKeysStep does one step of a table's fill, of at most batch rows,
// and reports whether the fill is complete. The first step fixes the bound.
// The step's writes and the marker's advance commit together, so a step that
// fails is simply done again.
//
// The marker's cursor is the resume state: the next step, in this process or
// the next, begins where the last committed one ended.
//
// The inventory's key is read by a cached answer (the vulnerabilities
// route's libyear_status, GetRepoLibyearStatuses, 0.29.255), so the step
// stamps the repositories whose inventory rows it keyed, in its transaction
// (VS-2, round 1 of the chunk-2 review). Only rows it wrote: the walk visits
// every row below its bound, most of them keyed already, and stamping each
// visited repository would replace every cached page of the fleet. The
// lockfile's key and the findings' key and scanned version are read by no
// repository-page answer (the supply-chain pages read them, and are not on
// the page cache), so those steps stamp nothing.
func (s *PostgresStore) FillPackageKeysStep(ctx context.Context, table PackageKeyFillTable, batch int) (done bool, err error) {
	_, pageSQL, writeSQL, err := packageKeyFillSQL(table)
	if err != nil {
		return false, err
	}
	if batch < 1 {
		return false, fmt.Errorf("package-key fill: a step of %d rows", batch)
	}
	marker := packageKeyFillMarker(table)
	// The deadlock retry: the write meets the per-repository delete of the
	// inventory's whole replace.
	err = s.withRetry(ctx, func(ctx context.Context) error {
		done = false
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()

		// The marker row is created with the bound on the first step, and
		// locked for the step: two processes cannot both advance it. The
		// bound's subquery is planned on every step and used on the first;
		// it is MAX() of the primary key, which PostgreSQL answers from
		// the end of that index, so it is left as one statement (review
		// round 1, declined: reading it only when the marker is absent
		// would be a second statement and a window between the two).
		markerSQL, err := packageKeyFillMarkerSQL(table)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, markerSQL, marker); err != nil {
			return err
		}
		var cursor, bound int64
		var completed *time.Time
		if err := tx.QueryRow(ctx, `
			SELECT cursor_id, bound_id, completed_at FROM aveloxis_ops.program_markers
			WHERE marker = $1 FOR UPDATE`, marker).Scan(&cursor, &bound, &completed); err != nil {
			return err
		}
		// A complete marker is a shortcut, not the guarantee: a complete
		// fill's cursor is at its bound, so the page below would be empty
		// anyway. Every path ends at the one Commit below.
		done = completed != nil
		if !done {
			rows, err := tx.Query(ctx, pageSQL, cursor, bound, batch)
			if err != nil {
				return err
			}
			type item struct {
				id      int64
				key     string
				version string
			}
			var page []item
			for rows.Next() {
				var id int64
				var eco, name, purl string
				if err := rows.Scan(&id, &eco, &name, &purl); err != nil {
					rows.Close()
					return err
				}
				page = append(page, item{id, packageKeyOfFillRow(table, eco, name, purl), findingScannedVersion(purl)})
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
			if len(page) == 0 {
				// The cursor reached the bound: complete.
				done = true
				if _, err := tx.Exec(ctx, `UPDATE aveloxis_ops.program_markers
					SET completed_at = NOW(), updated_at = NOW() WHERE marker = $1`, marker); err != nil {
					return err
				}
			} else {
				b := &pgx.Batch{}
				var keyed, unkeyable int64
				for _, it := range page {
					if it.key == "" {
						unkeyable++
					} else {
						keyed++
					}
					args := []any{it.id, it.key}
					if table == PackageKeyFillFindings {
						// Every finding is written: one with no key still gets
						// its scanned version.
						args = []any{it.id, nullIfEmptyString(it.key), it.version}
					} else if it.key == "" {
						continue
					}
					b.Queue(writeSQL, args...)
				}
				// The repositories of the inventory rows written (the write
				// returns the row's repository when its guard let it write).
				var written []int64
				if b.Len() > 0 {
					br := tx.SendBatch(ctx, b)
					for i := 0; i < b.Len(); i++ {
						if table != PackageKeyFillInventory {
							if _, err := br.Exec(); err != nil {
								_ = br.Close()
								return err
							}
							continue
						}
						var repoID int64
						err := br.QueryRow().Scan(&repoID)
						if errors.Is(err, pgx.ErrNoRows) {
							continue // the row had its key already: not written
						}
						if err != nil {
							_ = br.Close()
							return err
						}
						written = append(written, repoID)
					}
					if err := br.Close(); err != nil {
						return err
					}
				}
				if len(written) > 0 {
					if _, err := tx.Exec(ctx, stampRepoCacheStateSQL+` WHERE repo_id = ANY($1::bigint[])`, written); err != nil {
						return err
					}
				}
				if _, err := tx.Exec(ctx, `UPDATE aveloxis_ops.program_markers
					SET cursor_id = $2, rows_done = rows_done + $3, rows_skipped = rows_skipped + $4, updated_at = NOW()
					WHERE marker = $1`, marker, page[len(page)-1].id, keyed, unkeyable); err != nil {
					return err
				}
			}
		}
		return tx.Commit(ctx)
	})
	return done, err
}
