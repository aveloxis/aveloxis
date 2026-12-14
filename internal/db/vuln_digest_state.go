// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The digest's state in the database (0.29.248; summary/70, 5.4).
//
// Two things are kept. The last digest's times, which were one file per
// host user until this release (two serve processes on one host, each with
// its own database, advanced each other's window; two on ONE database both
// mail a digest that is due, then as now): its window's end decides where
// the ordinary section's next window opens (since 0.29.301), and its run's
// clock when the next digest is due (since 0.29.302; the clock its window
// was read at since 0.29.303), both by the database clock (DigestWindow). And the record of what the top section has mailed: one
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
// window is, by the database clock. The window is [since, end): a run
// reports the findings whose time (entered_exposure_at, else
// first_detected_at) is at or after since and before end, and the next run's
// since is this run's end (R7-3, decided 2026-12-02).
//
// end is the start of the oldest transaction still open in this database,
// or the read's clock less DigestPublishSlack when that is earlier (always,
// when none is open). A finding's time is NOW() in the transaction that
// writes it, which is that transaction's START, and a transaction still
// open while the digest reads commits later with a time the window has
// passed. Ending the window at the oldest open start leaves every such
// finding to the next window, and a finding with a time before end was
// committed before this read. Only this role's backends are looked at
// (digestHolderSQL; pg_stat_activity masks another role's transaction start
// unless this role holds pg_read_all_stats): Aveloxis's processes write as
// one role, and a backup or a person's session under another role does not
// hold the window back. A writer running as another role is not waited
// for. One transaction left open for longer than an interval holds every
// later finding out of the ordinary section until it ends; DigestWindow
// logs that (WARN). When this session's own transaction start cannot be
// read (track_activities is off, or its pg_stat_activity row is missing),
// no other session's can be either: the window then ends at the read's
// clock less the slack, and DigestWindow says so at WARN, once until the
// start can be read again (R7W-4).
//
// Whether a digest is due is decided by the clock of the last run that
// evaluated its window without a failed send (last_run_at, 0.29.302), never
// by the window's end (R7W-1): the end can stay behind an open transaction
// for hours (the weekly matview rebuild is one), and a due read from it was
// true at every check, mailing the top section at every one. The clock is
// the one this read returns (readAt; since 0.29.303), which the run hands
// back as DigestCommit.RunAt: the clock of its commit (0.29.302's) is later
// by the run's length, and on the scheduler's fixed checks the next one
// then fell short of the interval and every digest went out one check late
// (R2D-1: 24 h became 25 h). A digest is due when an interval has passed
// since that run, less half of checkEvery, the period of the caller's
// checks (digestDue; since 0.29.303). With no run clock stored (the last
// digest ran on a release before 0.29.302) last_sent_at serves, which
// releases before 0.29.301 wrote with the clock of their run and 0.29.301
// with its window's end; the later of the two serves when both are set (a
// rolled-back binary that mailed moves last_sent_at, and its run was then).
//
// With no stored end the window opens one interval back (not at the epoch:
// switching the digest on must not mail the whole history), or at end when
// that is earlier, and a digest is due. Otherwise the window opens at the
// stored end, last_sent_at: a release before 0.29.301 stored the clock of
// its run there, and releases since read it as that run's end. The first
// run after that upgrade covers [the older run's clock, end); a finding an
// older run missed (its write open across that run, with a time before the
// run's clock) stays missed.
func (s *PostgresStore) DigestWindow(ctx context.Context, interval, checkEvery time.Duration) (since, end, readAt time.Time, due bool, err error) {
	var now time.Time
	var last, lastRun, mine, oldest *time.Time
	var pid *int32
	var app *string
	err = s.pool.QueryRow(ctx, digestWindowSQL).Scan(&now, &last, &lastRun, &mine, &oldest, &pid, &app)
	if err != nil {
		return time.Time{}, time.Time{}, time.Time{}, false, err
	}
	s.noteDigestTracking(mine != nil)
	end = now.Add(-DigestPublishSlack)
	if oldest != nil && oldest.Before(end) {
		end = *oldest
		if now.Sub(end) >= interval && s.logger != nil && pid != nil && app != nil {
			s.logger.Warn("vuln digest: a transaction open for longer than the digest interval holds the window's end at its start; findings written since are mailed after it ends",
				"open_since", end, "pid", *pid, "application_name", *app)
		}
	}
	if last == nil {
		since = now.Add(-interval)
		if end.Before(since) {
			since = end
		}
		return since, end, now, true, nil
	}
	ran := *last
	if lastRun != nil && lastRun.After(ran) {
		ran = *lastRun
	}
	return *last, end, now, digestDue(now, ran, interval, checkEvery), nil
}

// digestDue says whether a digest whose last run read the clock at ran is
// due at now (0.29.303, R2D-1): once interval has passed, less half of
// checkEvery, the period of the caller's checks (the scheduler's hourly ticker; 0 means
// exactly the interval). Each run's clock is its read's, which a check
// reaches a varying moment after its tick (the goroutine starts, a pool
// connection is free, the statement starts); checked at exactly the
// interval, a read a moment quicker than the one before falls just short,
// and that digest waits a whole check (an hour) longer, a coin flip at
// every digest. Half a check puts the boundary midway between two checks,
// as far as it can be from both: a check due by the clock is due, and the
// check before it is not, for any difference between two reads' delays
// under half a check either way. The cost is the other side of the same
// half: when the checks' phase moves (a restart), a digest can come up to
// half a check before a whole interval has passed.
func digestDue(now, ran time.Time, interval, checkEvery time.Duration) bool {
	return now.Sub(ran) >= interval-checkEvery/2
}

// DigestPublishSlack is how far before the read's clock a window ends when
// no older transaction holds it back (R7W-3; 0.29.302). PostgreSQL fixes a
// transaction's NOW() as its first statement starts and publishes it in
// pg_stat_activity.xact_start a moment later, in the same backend, before
// that statement runs; a digest that reads in that gap does not see the
// writer, and a window ending at the read's own clock would pass the
// writer's time. The gap is a few function calls of one backend with no
// lock wait or I/O between them, microseconds even on a loaded server; a
// second is orders of magnitude above it, and costs only that a window
// ends a second before its run's clock (the next window starts there, so
// nothing is lost). Nothing waits for it.
const DigestPublishSlack = time.Second

// noteDigestTracking logs at WARN, once until it changes back, that this
// session's own transaction start is not in pg_stat_activity: with
// track_activities off for the server no session's is, so no open writer
// can hold the window back and it ends at the read's clock less the slack.
// This was silent before R7W-4.
func (s *PostgresStore) noteDigestTracking(visible bool) {
	if visible {
		s.digestTrackingWarned.Store(false)
		return
	}
	if s.digestTrackingWarned.Swap(true) || s.logger == nil {
		return
	}
	s.logger.Warn("vuln digest: this session's transaction start is not in pg_stat_activity (track_activities is off, or its row is missing); where the writing sessions are not tracked either, no open transaction can hold a digest window back, each window ends at its run's clock, and a finding whose write is open at that moment is in no digest's ordinary section")
}

// digestHolderSQL says whether pg_stat_activity row a is a transaction that
// holds a digest window's end back: a client session of this database under
// the role of the reading session (me.usesysid, from its own row), other
// than the reading session itself, with a transaction open.
// pg_stat_activity is cluster-wide, hence the database filter. One
// spelling, read by digestWindowSQL and by TestDigestHolderTruthTable over
// rows aliased a and me. A constant, so the statement it is part of is one
// the write-policy analyzer reads.
const digestHolderSQL = `a.datname = current_database()
		  AND a.usesysid = me.usesysid
		  AND a.pid <> pg_backend_pid()
		  AND a.backend_type = 'client backend'
		  AND a.xact_start IS NOT NULL`

// digestWindowSQL reads the database clock, the stored end of the last
// window and the clock of the last run that evaluated its window without a
// failed send, this session's own
// transaction start (NULL when tracking is off or its row is missing), and
// the oldest transaction that holds the window back (digestHolderSQL): its
// start, pid and application name. me has no FROM clause, so it is always
// one row and the read always returns one.
const digestWindowSQL = `
	SELECT NOW(), st.last_sent_at, st.last_run_at, me.xact_start, o.xact_start, o.pid, o.application_name
	FROM (SELECT (SELECT s.usesysid FROM pg_stat_activity s WHERE s.pid = pg_backend_pid()) AS usesysid,
	             (SELECT s.xact_start FROM pg_stat_activity s WHERE s.pid = pg_backend_pid()) AS xact_start) AS me
	LEFT JOIN aveloxis_ops.vuln_digest_state st ON st.singleton
	LEFT JOIN LATERAL (
		SELECT a.xact_start, a.pid, a.application_name
		FROM pg_stat_activity a
		WHERE ` + digestHolderSQL + `
		ORDER BY a.xact_start
		LIMIT 1) AS o ON TRUE`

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
	// Sent advances the stored window end (last_sent_at) to End, the
	// run's window end (DigestWindow's second value), never back, and
	// stamps RunAt, the run's clock (DigestWindow's third value), as
	// last_run_at, which decides when the next digest is due (R7W-1,
	// R2D-1). False for a run whose send failed: it commits its deletes
	// and nothing else. A Sent commit without a RunAt is refused.
	Sent  bool
	End   time.Time
	RunAt time.Time
}

// errDigestCommitWithoutRunClock: a commit of a run that sent must say when
// the run read its window (DigestCommit.RunAt); stamping the commit's own
// clock instead made every digest one check late (R2D-1).
var errDigestCommitWithoutRunClock = errors.New("a digest run that sent commits the clock its window was read at (DigestCommit.RunAt), and none was given")

// CommitDigestRun writes a run in one transaction: the record's new rows,
// its deletes, the marks, and the last-sent time. A failed send therefore
// records nothing (the caller passes only Delete).
func (s *PostgresStore) CommitDigestRun(ctx context.Context, c DigestCommit) error {
	if c.Sent && c.RunAt.IsZero() {
		return errDigestCommitWithoutRunClock
	}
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
			    last_sent_at = CASE WHEN $3::boolean THEN GREATEST(last_sent_at, $4::timestamptz) ELSE last_sent_at END,
			    -- R7W-1: the clock of the run, which decides when the next
			    -- digest is due: the clock its window was read at (R2D-1),
			    -- not this commit's, which is later by the run's length. Not
			    -- GREATEST: two serve processes on one database read and
			    -- commit their runs within moments of each other, and either
			    -- clock keeps the next digest an interval away.
			    last_run_at = CASE WHEN $3::boolean THEN $5::timestamptz ELSE last_run_at END
			WHERE singleton`, c.Baseline, c.MarkSources, c.Sent, NullTime(c.End), NullTime(c.RunAt)); err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
}
