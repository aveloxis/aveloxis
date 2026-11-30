// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The digest's state in the database (0.29.248; summary/70, 5.4).
//
// Two things are kept. The time of the last digest, which was one file per
// host user until this release (two serve processes on one host, each with
// its own database, advanced each other's window; two on ONE database both
// mail a digest that is due, then as now): it decides the ordinary section's window, by the
// database clock. And the record of what the top section has mailed: one
// row per repository, advisory and package. The top section has no window.
// A finding is mailed when it is admitted and has no row; its row is
// written in the transaction that advances the last-sent time, so a failed
// send records nothing; and a row is deleted when no admitted finding
// remains for it, so a finding admitted again is mailed again. A record
// cannot disagree with itself the way two clocks can.

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
)

// SeedDigestState creates the digest's state row if there is none, with
// the last-sent time read from the host file of earlier releases (nil when
// that file is absent or unreadable). serve calls it at every start,
// whether or not the digest is configured.
//
// advance says the file is known to be THIS database's (the scheduler's
// owner file names it; review round 2). Only then does a file time later
// than the stored one move a row that exists: an older binary that ran
// after a rollback mailed and wrote the file, and what it mailed must not
// be mailed again after the re-upgrade. Without it the file only seeds a
// database that has no row. The file is one per host user, and two serve
// processes of one user on two databases share it: read unconditionally
// (0.29.264 and 0.29.265 did), each start took the other database's later
// time and never mailed the findings in between.
//
// A file time ahead of the database's clock is taken as now: a time in
// the future would keep a digest from ever being due until it passed.
func (s *PostgresStore) SeedDigestState(ctx context.Context, fileStamp *time.Time, advance bool) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			INSERT INTO aveloxis_ops.vuln_digest_state (singleton, last_sent_at)
			VALUES (TRUE, CASE WHEN $1::timestamptz IS NULL THEN NULL ELSE LEAST($1::timestamptz, NOW()) END)
			ON CONFLICT (singleton) DO UPDATE
			SET last_sent_at = EXCLUDED.last_sent_at
			WHERE $2::boolean AND EXCLUDED.last_sent_at IS NOT NULL
			  AND (vuln_digest_state.last_sent_at IS NULL OR EXCLUDED.last_sent_at > vuln_digest_state.last_sent_at)`, fileStamp, advance)
		if err != nil {
			return err
		}
		// A source's mark means a run saw its first load over. Releases
		// 0.29.248 to 0.29.265 also wrote one when the hold's time bound
		// ended for a source that had never loaded; with that mark left,
		// its first real load's whole backlog would be mailed (review
		// round 3). A mark with no recorded load is removed here, at
		// every start; one with a load is never touched.
		_, err = s.pool.Exec(ctx, `
			UPDATE aveloxis_ops.vuln_digest_state d
			SET source_marks = (SELECT COALESCE(array_agg(m ORDER BY m), '{}') FROM unnest(d.source_marks) AS m
			                    WHERE EXISTS (SELECT 1 FROM aveloxis_ops.advisory_source_state st
			                                  WHERE st.source = m AND st.loaded_at IS NOT NULL))
			WHERE d.singleton
			  AND EXISTS (SELECT 1 FROM unnest(d.source_marks) AS m
			              WHERE NOT EXISTS (SELECT 1 FROM aveloxis_ops.advisory_source_state st
			                                WHERE st.source = m AND st.loaded_at IS NOT NULL))`)
		if err != nil {
			// The row exists by now; what failed is this removal.
			return fmt.Errorf("removing the marks of catalogues with no recorded load (they stay until the next start, and such a catalogue's first load would be mailed as a backlog): %w", err)
		}
		return nil
	})
}

// DigestStampOwner names this database for the digest's stamp file: a
// digest of the cluster's identifier and the database's name, so two
// databases of one cluster differ and nothing about the host is written
// to the file. An error means the name is not known (a server that does
// not let this role read its control data); the caller then takes nothing
// from the file.
func (s *PostgresStore) DigestStampOwner(ctx context.Context) (string, error) {
	var owner string
	err := s.withRetry(ctx, func(ctx context.Context) error {
		return s.pool.QueryRow(ctx, `
			SELECT encode(sha256(convert_to(
			       (SELECT system_identifier::text FROM pg_control_system()) || '/' || current_database(), 'UTF8')), 'hex')`).Scan(&owner)
	})
	return owner, err
}

// DigestWindow says whether a digest is due and what the ordinary section's
// window is, by the database clock. With no last-sent time the window opens
// one interval back (not at the epoch: switching the digest on must not
// mail the whole history) and a digest is due. Otherwise it is due when an
// interval has passed, and the window opens at the last-sent time.
func (s *PostgresStore) DigestWindow(ctx context.Context, interval time.Duration) (since, now time.Time, due bool, err error) {
	var last *time.Time
	err = s.pool.QueryRow(ctx, `
		SELECT NOW(), (SELECT last_sent_at FROM aveloxis_ops.vuln_digest_state WHERE singleton)`).Scan(&now, &last)
	if err != nil {
		return time.Time{}, time.Time{}, false, err
	}
	if last == nil {
		return now.Add(-interval), now, true, nil
	}
	return *last, now, now.Sub(*last) >= interval, nil
}

// HoldDigestWindow pins a failed first run's window: with no last-sent
// time, every later tick would open the window one interval back from its
// own now and drop the oldest findings. It writes since only where there is
// no last-sent time yet.
func (s *PostgresStore) HoldDigestWindow(ctx context.Context, since time.Time) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			INSERT INTO aveloxis_ops.vuln_digest_state (singleton, last_sent_at) VALUES (TRUE, $1)
			ON CONFLICT (singleton) DO UPDATE SET last_sent_at = EXCLUDED.last_sent_at
			WHERE vuln_digest_state.last_sent_at IS NULL`, since)
		return err
	})
}

// DigestKey identifies what the top section mails once: a repository, an
// advisory and a package. Two locked versions of one package are two
// findings and one key; a version bump keeps the key.
type DigestKey struct {
	RepoID     int64
	VulnID     string
	PackageKey string
}

// TopDigestFinding is one finding the top section admits: a live finding
// whose advisory is malicious or exploited, of class exposure or
// version-not-determined (never a published-release advisory of class
// self).
type TopDigestFinding struct {
	VulnDigestItem
	Key DigestKey
	// Mailable: its repository is neither gone nor out of the collection
	// queue. A finding that is admitted and not mailable is recorded
	// without mailing, so a repository that returns is not mailed its old
	// findings.
	Mailable bool
}

// DigestTopState is everything a run reads to decide the top section.
type DigestTopState struct {
	Admitted []TopDigestFinding
	// Sent is the record: the keys already mailed or recorded.
	Sent map[DigestKey]bool
	// BaselineTaken: a run has recorded the backlog. A run that finds it
	// false is the baseline run, whenever it occurs.
	BaselineTaken bool
	// MarkedSources: the enrichment sources whose first-load period a run
	// has seen over. SourcesOver: those whose first load is complete now.
	MarkedSources []string
	SourcesOver   []string
}

// GetDigestTopState reads the admitted findings, the record and the marks,
// in one transaction, so the deletes a run computes are from the same read
// as its admitted set.
func (s *PostgresStore) GetDigestTopState(ctx context.Context) (DigestTopState, error) {
	st := DigestTopState{Sent: map[DigestKey]bool{}}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return st, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var baseline *time.Time
	err = tx.QueryRow(ctx, `SELECT baseline_at, source_marks FROM aveloxis_ops.vuln_digest_state WHERE singleton`).
		Scan(&baseline, &st.MarkedSources)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return st, err
	}
	st.BaselineTaken = baseline != nil
	// A source's first load is over when a load of it was RECORDED. Not
	// when its hold marker is complete: the hold's time bound completes
	// that too, for a source that never loaded (review round 2), and the
	// run after its first real load then mailed its whole backlog.
	over, err := tx.Query(ctx, `
		SELECT st.source FROM aveloxis_ops.advisory_source_state st
		WHERE st.loaded_at IS NOT NULL
		ORDER BY 1`)
	if err != nil {
		return st, err
	}
	if st.SourcesOver, err = pgx.CollectRows(over, pgx.RowTo[string]); err != nil {
		return st, err
	}
	rows, err := tx.Query(ctx, `
		SELECT v.repo_id, r.repo_owner, r.repo_name, v.vuln_id, a.severity, COALESCE(v.package_purl, ''),
		       a.summary, v.first_detected_at, COALESCE(v.ecosystem, ''), v.package_name,
		       `+vulnClassSQL+`, `+vulnTierSQL+`, a.malicious, a.exploited, a.exploited_sources,
		       (r.repo_gone_at IS NULL AND EXISTS (SELECT 1 FROM aveloxis_ops.collection_queue q WHERE q.repo_id = v.repo_id))
		FROM `+findingsWithAdvisorySQL+`
		JOIN aveloxis_data.repos r ON r.repo_id = v.repo_id
		WHERE `+liveFindingSQL+` AND (a.malicious OR a.exploited)
		  AND `+vulnClassSQL+` IN ('exposure', 'version_not_determined')
		ORDER BY a.malicious DESC, r.repo_owner, r.repo_name, v.vuln_id, v.package_purl`)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		var f TopDigestFinding
		var eco, name string
		if err := rows.Scan(&f.RepoID, &f.RepoOwner, &f.RepoName, &f.VulnID, &f.Severity, &f.PackagePurl,
			&f.Summary, &f.FirstDetectedAt, &eco, &name, &f.Class, &f.Tier, &f.Malicious, &f.Exploited,
			&f.ExploitedSources, &f.Mailable); err != nil {
			rows.Close()
			return st, err
		}
		// The key is computed here, from the purl, not read from the
		// stored column, which a background fill reaches late.
		f.Key = DigestKey{RepoID: f.RepoID, VulnID: f.VulnID, PackageKey: findingPackageKey(f.PackagePurl, eco, name)}
		st.Admitted = append(st.Admitted, f)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return st, err
	}
	sent, err := tx.Query(ctx, `SELECT repo_id, vuln_id, package_key FROM aveloxis_ops.vuln_digest_sent`)
	if err != nil {
		return st, err
	}
	for sent.Next() {
		var k DigestKey
		if err := sent.Scan(&k.RepoID, &k.VulnID, &k.PackageKey); err != nil {
			sent.Close()
			return st, err
		}
		st.Sent[k] = true
	}
	sent.Close()
	return st, sent.Err()
}

// DigestCommit is what a run writes.
type DigestCommit struct {
	// Mailed and Recorded are the keys to add to the record: mailed by
	// this run, or recorded without mailing (the backlog, a repository
	// that is gone, a source still in its first load).
	Mailed, Recorded []DigestKey
	// Delete are the keys with no admitted finding left.
	Delete []DigestKey
	// Baseline marks the backlog as recorded. MarkSources adds sources
	// whose first-load period this run saw over.
	Baseline    bool
	MarkSources []string
	// Sent advances the last-sent time to the run's own now (the time
	// DigestWindow returned). False for a run whose send failed: it
	// commits its deletes and nothing else.
	Sent bool
	Now  time.Time
}

// CommitDigestRun writes a run in one transaction: the record's new rows,
// its deletes, the marks, and the last-sent time. A failed send therefore
// records nothing (the caller passes only Delete).
func (s *PostgresStore) CommitDigestRun(ctx context.Context, c DigestCommit) error {
	split := func(keys []DigestKey) (repos []int64, vulns, pkgs []string) {
		sort.Slice(keys, func(i, j int) bool {
			a, b := keys[i], keys[j]
			if a.RepoID != b.RepoID {
				return a.RepoID < b.RepoID
			}
			if a.VulnID != b.VulnID {
				return a.VulnID < b.VulnID
			}
			return a.PackageKey < b.PackageKey
		})
		for _, k := range keys {
			repos, vulns, pkgs = append(repos, k.RepoID), append(vulns, k.VulnID), append(pkgs, k.PackageKey)
		}
		return
	}
	return s.withRetry(ctx, func(ctx context.Context) error {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `INSERT INTO aveloxis_ops.vuln_digest_state (singleton) VALUES (TRUE)
			ON CONFLICT (singleton) DO NOTHING`); err != nil {
			return err
		}
		if repos, vulns, pkgs := split(c.Delete); len(repos) > 0 {
			if _, err := tx.Exec(ctx, `
				DELETE FROM aveloxis_ops.vuln_digest_sent d
				USING unnest($1::bigint[], $2::text[], $3::text[]) AS k(repo_id, vuln_id, package_key)
				WHERE d.repo_id = k.repo_id AND d.vuln_id = k.vuln_id AND d.package_key = k.package_key`,
				repos, vulns, pkgs); err != nil {
				return err
			}
		}
		for _, part := range []struct {
			keys   []DigestKey
			mailed bool
		}{{c.Mailed, true}, {c.Recorded, false}} {
			repos, vulns, pkgs := split(part.keys)
			if len(repos) == 0 {
				continue
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO aveloxis_ops.vuln_digest_sent (repo_id, vuln_id, package_key, mailed)
				SELECT k.repo_id, k.vuln_id, k.package_key, $4
				FROM unnest($1::bigint[], $2::text[], $3::text[]) AS k(repo_id, vuln_id, package_key)
				ON CONFLICT (repo_id, vuln_id, package_key) DO NOTHING`, repos, vulns, pkgs, part.mailed); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `
			UPDATE aveloxis_ops.vuln_digest_state
			SET baseline_at = CASE WHEN $1::boolean AND baseline_at IS NULL THEN NOW() ELSE baseline_at END,
			    source_marks = (SELECT COALESCE(array_agg(DISTINCT m ORDER BY m), '{}')
			                    FROM unnest(source_marks || $2::text[]) AS m),
			    -- GREATEST: two serve processes on one database can commit
			    -- out of order (the first to read the clock is the slower
			    -- to send), and the later time must stand, or the window
			    -- between the two is mailed again (review round 7).
			    last_sent_at = CASE WHEN $3::boolean THEN GREATEST(last_sent_at, $4::timestamptz) ELSE last_sent_at END
			WHERE singleton`, c.Baseline, c.MarkSources, c.Sent, NullTime(c.Now)); err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
}
