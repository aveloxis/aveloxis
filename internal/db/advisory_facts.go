// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The stored facts of an advisory (summary/70, 5.3 and 5.6): exploited and
// the catalogues that say so, likely, cve_rejected.
//
// A source speaks about its own identifier (a CVE), never about an
// advisory. What it says is kept per source and identifier
// (advisory_assertions, advisory_scores, cve_records), and an advisory's
// facts are derived from those rows through its source-identifier set: its
// own identifier and its aliases. So an advisory first stored today for a
// CVE listed years ago has the fact at once, and an alias the source of
// record removes takes its facts with it.
//
// One statement derives the facts (recomputeAdvisoryFactsSQL). It runs in
// the advisory write, after the aliases are written, and in every source's
// load. Both take the identifier locks of advisory_store.go first, so a
// load storing an assertion for a CVE and a write creating the advisory
// aliased to it cannot each miss the other's uncommitted row. Two loads
// that reach one advisory through different identifiers share no
// identifier lock: they lock the advisory rows, in identifier order, in a
// statement of their own before the one that derives, so the second
// derives from what the first committed.

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/aveloxis/aveloxis/internal/model"
)

// advisoryFactBatch is how many source identifiers one transaction of a
// load locks and applies: the advisory write's batch, for its reason (a
// bounded number of locks, and of rows held, per transaction).
const advisoryFactBatch = advisoryUpsertBatch

// advisoryHoldPrefix begins the marker name of a source's first-load hold.
// The first-fill hold's own marker (advisoryHoldInitialFill) is spelled
// apart from it on purpose: no source is named "initial_fill".
const advisoryHoldPrefix = "advisory_hold_"

// advisorySourceHold is the marker name, and the held_cause, of a source's
// first-load hold.
func advisorySourceHold(source string) string { return advisoryHoldPrefix + source }

// lockAdvisoriesOfSourceIDsSQL locks, in identifier order, every advisory
// whose source-identifier set contains one of the identifiers, and returns
// them. A statement of its own: the derivation that follows then reads a
// snapshot taken after every earlier holder of these rows committed.
//
// Identifier order is the bytes' (COLLATE "C"), the order UpsertAdvisories
// writes in (Go's string order), as every statement that locks several
// advisories takes it (V3-1, round 3 of the chunk-2 review): the database's
// collation orders openSUSE-* before OSV-*, bytes the other way, and a
// locker in one order and a writer in the other deadlocked.
const lockAdvisoriesOfSourceIDsSQL = `
	SELECT a.vuln_id
	FROM aveloxis_data.advisories a
	WHERE a.vuln_id = ANY($1::text[])
	   OR a.vuln_id IN (SELECT al.vuln_id FROM aveloxis_data.advisory_aliases al WHERE al.alias = ANY($1::text[]))
	ORDER BY a.vuln_id COLLATE "C"
	FOR NO KEY UPDATE OF a`

// advisorySourceStatementsOfIDsSQL is every source's statement about an
// identifier in the source-identifier sets of a WITH query named ids
// (vuln_id, sid): each catalogue entry that lists one as exploited, and each
// rejected CVE record. Its columns are vuln_id, kind, source, source_id and
// changed_at (when the statement began). It is what the API sends as a
// finding's source_values (advisorySourceStatementsSQL) and what an
// advisory's assertions_digest digests (advisoryAssertionsDigestsSQL): one
// spelling, so a change to what is displayed is a change to the digest.
const advisorySourceStatementsOfIDsSQL = `
	SELECT i.vuln_id, 'exploited' AS kind, x.source, x.source_id, x.changed_at
	FROM ids i JOIN aveloxis_data.advisory_assertions x ON x.source_id = i.sid
	UNION ALL
	SELECT i.vuln_id, 'cve_rejected', '` + cveRecordSourceName + `', c.cve_id, c.changed_at
	FROM ids i JOIN aveloxis_data.cve_records c ON c.cve_id = i.sid
	WHERE c.state = '` + model.CVEStateRejected + `'`

// advisoryIDsOfArgSQL is the source-identifier sets of the advisories $1,
// as the WITH query ids that advisorySourceStatementsOfIDsSQL reads: each
// advisory's own identifier and its aliases. It reads the identifiers from
// the argument, not from advisories, so a statement that writes advisories
// computes from tables other than the one it writes; an identifier with no
// advisory row drops out where the statement joins advisories.
const advisoryIDsOfArgSQL = `ids AS (
		SELECT u.id AS vuln_id, u.id AS sid FROM unnest($1::text[]) AS u(id)
		UNION
		SELECT al.vuln_id, al.alias
		FROM aveloxis_data.advisory_aliases al WHERE al.vuln_id = ANY($1::text[])
	)`

// advisoryAssertionsDigestsSQL is, for each advisory of ids, the digest of
// its statements (R4-4, 2026-12-02): SHA-256, in hex, of a canonical JSON
// array with one [kind, source, identifier, began] per statement, sorted,
// the time in UTC to the microsecond (the session's zone does not enter).
// No statement digests '[]'. Scores are not in it: they are not displayed
// with a finding (they have their own route, never cached) and change
// daily.
const advisoryAssertionsDigestsSQL = `
	SELECT v.vuln_id,
	       encode(sha256(convert_to(COALESCE(
	           jsonb_agg(jsonb_build_array(s.kind, s.source, s.source_id,
	                                       to_char(s.changed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US'))
	                     ORDER BY s.kind, s.source, s.source_id) FILTER (WHERE s.kind IS NOT NULL),
	           '[]'::jsonb)::text, 'UTF8')), 'hex') AS digest
	FROM (SELECT DISTINCT vuln_id FROM ids) AS v
	LEFT JOIN (` + advisorySourceStatementsOfIDsSQL + `) AS s ON s.vuln_id = v.vuln_id
	GROUP BY v.vuln_id`

// advisoryLikelySQL is the band rule over the advisory being written (a),
// its facts (f) and the settings (st): set at the upper value, cleared below
// the lower one or with no score, kept in between, and left as it is when
// no band is stored. The value the derivation writes and the one it
// compares with the stored value, one spelling.
const advisoryLikelySQL = `CASE WHEN st.likely_upper IS NULL THEN a.likely
	            WHEN f.score IS NULL THEN FALSE
	            WHEN f.score >= st.likely_upper THEN TRUE
	            WHEN f.score < st.likely_lower THEN FALSE
	            ELSE a.likely END`

// recomputeAdvisoryFactsSQL derives the stored facts of the advisories $1
// from what the sources say of their source-identifier sets, writes the
// rows whose facts differ, and returns those.
//
//   - exploited_sources: the catalogues asserting any identifier of the
//     set, sorted; exploited: there is one.
//
//   - cve_rejected: a CVE record of the set is rejected.
//
//   - likely: the band. The highest score of the set at or above the upper
//     value sets it; a score below the lower value, or no score at all,
//     clears it; in between it keeps what it was. With no band stored (no
//     serve has started on this database) it is left as it is.
//
//   - assertions_digest (R4-4): the digest of the statements themselves
//     (advisoryAssertionsDigestsSQL). A second catalogue entry for an
//     advisory a catalogue already flags changes no aggregate above and
//     changes what is displayed (source_values); the digest makes it a
//     changed row. A row with no digest is changed too: a load derives an
//     advisory only when something of its identifiers changed (a
//     statement, a score, the band), and whether the page changed cannot
//     be told without the old digest, so it owes the stamp (an extra stamp
//     costs a refresh; a missing one leaves a page stale). The migrate
//     gives every row its first digest without a stamp
//     (fillAdvisoryAssertionsDigests); without that fill, every advisory
//     would be changed at its next derivation. After it a row has none
//     when a write that does not derive its facts created it: a release
//     before this one, or InsertVulnerabilityBatch storing an advisory it
//     read as present (so not one it derives) that was deleted before its
//     insert (R44-2, review round 1 of 0.29.301).
//
// The joins multiply rows (assertions by records by scores); every
// aggregate is one that multiplication cannot change.
const recomputeAdvisoryFactsSQL = `
	WITH ` + advisoryIDsOfArgSQL + `, facts AS (
		SELECT i.vuln_id,
		       COALESCE(array_agg(DISTINCT x.source ORDER BY x.source) FILTER (WHERE x.source IS NOT NULL), '{}') AS sources,
		       COALESCE(bool_or(c.state = '` + model.CVEStateRejected + `'), FALSE) AS rejected,
		       MAX(sc.score) AS score
		FROM ids i
		LEFT JOIN aveloxis_data.advisory_assertions x ON x.source_id = i.sid
		LEFT JOIN aveloxis_data.cve_records c ON c.cve_id = i.sid
		LEFT JOIN aveloxis_data.advisory_scores sc ON sc.source_id = i.sid
		GROUP BY i.vuln_id
	), digests AS (` + advisoryAssertionsDigestsSQL + `
	)
	UPDATE aveloxis_data.advisories a
	SET exploited = cardinality(f.sources) > 0, exploited_sources = f.sources,
	    cve_rejected = f.rejected, likely = ` + advisoryLikelySQL + `, assertions_digest = d.digest, updated_at = NOW()
	FROM facts f
	JOIN digests d ON d.vuln_id = f.vuln_id
	LEFT JOIN aveloxis_ops.advisory_settings st ON st.singleton
	WHERE a.vuln_id = f.vuln_id
	  AND (a.exploited_sources IS DISTINCT FROM f.sources
	       OR a.exploited IS DISTINCT FROM (cardinality(f.sources) > 0)
	       OR a.cve_rejected IS DISTINCT FROM f.rejected
	       OR a.likely IS DISTINCT FROM ` + advisoryLikelySQL + `
	       OR a.assertions_digest IS DISTINCT FROM d.digest)
	RETURNING a.vuln_id`

// oweAdvisoryFactStampsSQL owes one stamp for each advisory $1 whose facts
// a load changed: every stored fact is displayed, so a changed row is a
// displayed change. $2 names the load's hold; while that hold lasts the row
// carries it and waits (a source's first load changes a fact on a large
// share of the advisories at once), and after it the row is an ordinary
// one.
const oweAdvisoryFactStampsSQL = `
	INSERT INTO aveloxis_ops.advisory_owed (kind, vuln_id, held_cause)
	SELECT 'stamp', u.vuln_id,
	       CASE WHEN $2::text <> '' AND EXISTS (
	                 SELECT 1 FROM aveloxis_ops.program_markers m
	                 WHERE m.marker = $2::text AND m.completed_at IS NULL)
	            THEN $2::text ELSE '' END
	FROM unnest($1::text[]) AS u(vuln_id)
	ON CONFLICT (owed_id) DO NOTHING`

// factStampOwer says who owes the stamp for the facts a derivation changes.
type factStampOwer int

const (
	// factStampByCaller: the advisory write, which owes one stamp by its
	// own comparison of the whole displayed form (the facts are part of
	// it), after this derivation.
	factStampByCaller factStampOwer = iota
	// factStampHere: a source's load, or a reset. Every stored fact is
	// displayed, so each row the derivation changed owes a stamp.
	factStampHere
)

// recomputeAdvisoryFacts derives the facts of the advisories, which the
// caller's transaction has locked, and returns how many changed. With
// factStampHere it owes a stamp for each, held by hold while that hold
// lasts.
func recomputeAdvisoryFacts(ctx context.Context, tx pgx.Tx, vulnIDs []string, ower factStampOwer, hold string) (int, error) {
	if len(vulnIDs) == 0 {
		return 0, nil
	}
	rows, err := tx.Query(ctx, recomputeAdvisoryFactsSQL, vulnIDs)
	if err != nil {
		return 0, err
	}
	changed, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(changed) == 0 || ower == factStampByCaller {
		return len(changed), err
	}
	if _, err := tx.Exec(ctx, oweAdvisoryFactStampsSQL, changed, hold); err != nil {
		return 0, err
	}
	return len(changed), nil
}

// fillAdvisoryAssertionsDigestSQL gives each advisory of $1 that has no
// assertions_digest the digest of its statements now, and owes nothing: on
// the first migrate with the column every advisory is in this state, and
// what the sources say today is the baseline a later change is compared
// with. Without it each advisory's next derivation would count it changed
// (recomputeAdvisoryFactsSQL) and owe a stamp to every holder: on
// production about 5.6M (repository, advisory) pairs, and the daily score
// load derives most advisories. The caller's transaction has locked the
// rows (lockAdvisoriesOfIDsSQL).
const fillAdvisoryAssertionsDigestSQL = `
	WITH ` + advisoryIDsOfArgSQL + `, digests AS (` + advisoryAssertionsDigestsSQL + `
	)
	UPDATE aveloxis_data.advisories a
	SET assertions_digest = d.digest
	FROM digests d
	WHERE d.vuln_id = a.vuln_id AND a.assertions_digest IS NULL`

// lockAdvisoriesOfIDsSQL locks the advisories $1 in identifier order (the
// bytes', COLLATE "C", as lockAdvisoriesOfSourceIDsSQL says why), in a
// statement of its own: what follows then reads a snapshot taken after
// every earlier holder of these rows committed. The digest fill and the
// likely reset lock their windows with it; the clears of a pending
// not-found and of failed refreshes (updateLockedAdvisories) and the
// finding writer's derivation (InsertVulnerabilityBatch) lock their rows
// with it.
const lockAdvisoriesOfIDsSQL = `
	SELECT l.vuln_id FROM aveloxis_data.advisories l
	WHERE l.vuln_id = ANY($1::text[])
	ORDER BY l.vuln_id COLLATE "C"
	FOR NO KEY UPDATE`

// updateLockedAdvisories runs write, an UPDATE of the advisories $1, in a
// transaction that first locks them with lockAdvisoriesOfIDsSQL (V4-F1,
// round 4 of the chunk-2 review). An UPDATE ... WHERE vuln_id = ANY($1)
// alone locks its rows in the plan's order, which is the database's
// collation, and deadlocked with a locker that held OSV-* and waited on
// openSUSE-*. The ids need no order: the lock orders them.
func (s *PostgresStore) updateLockedAdvisories(ctx context.Context, ids []string, write string) error {
	if len(ids) == 0 {
		return nil
	}
	return s.withRetry(ctx, func(ctx context.Context) error {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, lockAdvisoriesOfIDsSQL, ids); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, write, ids); err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
}

// fillAdvisoryAssertionsDigests is the migrate's baseline of
// assertions_digest (fillAdvisoryAssertionsDigestSQL), in windows of
// advisoryFactBatch identifiers walked in key order, each its own
// transaction; it returns how many rows it filled. A row a release before
// this one creates after the fill (a rolling deploy) has no digest until
// something derives its facts; that derivation owes its stamp, once.
func (s *PostgresStore) fillAdvisoryAssertionsDigests(ctx context.Context) (int64, error) {
	var filled int64
	after := ""
	for {
		ids, err := s.queryStrings(ctx, `
			SELECT vuln_id FROM aveloxis_data.advisories
			WHERE assertions_digest IS NULL AND vuln_id > $1
			ORDER BY vuln_id LIMIT $2`, after, advisoryFactBatch)
		if err != nil {
			return filled, err
		}
		if len(ids) == 0 {
			return filled, nil
		}
		var n int64
		err = s.withRetry(ctx, func(ctx context.Context) error {
			tx, err := s.pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err := tx.Exec(ctx, lockAdvisoriesOfIDsSQL, ids); err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, fillAdvisoryAssertionsDigestSQL, ids)
			if err != nil {
				return err
			}
			n = tag.RowsAffected()
			return tx.Commit(ctx)
		})
		if err != nil {
			return filled, err
		}
		filled += n
		after = ids[len(ids)-1]
	}
}

// recomputeFactsOfSourceIDs is a load's derivation, inside its transaction
// and after its own rows are written: lock the advisories that carry any of
// the identifiers, derive, and owe a stamp for each that changed.
func recomputeFactsOfSourceIDs(ctx context.Context, tx pgx.Tx, sourceIDs []string, hold string) (int, error) {
	rows, err := tx.Query(ctx, lockAdvisoriesOfSourceIDsSQL, sourceIDs)
	if err != nil {
		return 0, err
	}
	vulnIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	return recomputeAdvisoryFacts(ctx, tx, vulnIDs, factStampHere, hold)
}

// AdvisoryFactLoad says what one load of a source did.
type AdvisoryFactLoad struct {
	// Added: rows of the source newly stored (an assertion, a score, a
	// record). Changed: stored rows whose value moved. Cleared: rows
	// removed because the source no longer carries them.
	Added, Changed, Cleared int
	// Advisories: advisories whose stored facts changed; each owes a stamp.
	Advisories int
	// HeldClears: advisory facts the load would have cleared and did not,
	// because the guard held them (ClearGuard). 0 when nothing is held.
	HeldClears int
}

// ClearGuard is the mass-clear guard of a snapshot load (summary/70, 5.3):
// a well-formed but shrunken file must not clear the fleet's facts without
// a person saying so. A load that would clear at least Min facts and more
// than Share of the facts the source accounts for has its additions applied
// and its clears held. Confirmed is the operator's word for this load: the
// guard does not apply. The zero value guards nothing (Share 0, Min 0 holds
// no load: see held).
type ClearGuard struct {
	Share     float64
	Min       int
	Confirmed bool
	// MeasureOnly: write nothing; report in HeldClears how many facts the
	// load would clear, against the store as it is now. The operator's
	// confirmation shows that number before it applies.
	MeasureOnly bool
}

// held reports whether a load that would clear wouldClear of flagged facts
// is held. The minimum itself is held; exactly the share is not over it.
func (g ClearGuard) held(wouldClear, flagged int) bool {
	if g.Confirmed || g.Share <= 0 || wouldClear == 0 {
		return false
	}
	return wouldClear >= g.Min && float64(wouldClear) > g.Share*float64(flagged)
}

func (l *AdvisoryFactLoad) add(o AdvisoryFactLoad) {
	l.Added += o.Added
	l.Changed += o.Changed
	l.Cleared += o.Cleared
	l.Advisories += o.Advisories
}

// factLoadBatches runs apply over the identifiers in sorted batches, each
// in one transaction of the source's load (sourceLoadTx: the fence of held
// first) that takes the batch's identifier locks next. The derivation's
// stamps wait on the source's first-load hold.
func (s *PostgresStore) factLoadBatches(ctx context.Context, held SourceLock, source string, ids []string,
	apply func(ctx context.Context, tx pgx.Tx, batch []string) (AdvisoryFactLoad, error)) (AdvisoryFactLoad, error) {
	ids = sortedDistinct(ids)
	var total AdvisoryFactLoad
	for start, n := 0, 0; start < len(ids); start, n = start+advisoryFactBatch, n+1 {
		batch := ids[start:min(start+advisoryFactBatch, len(ids))]
		var res AdvisoryFactLoad
		err := s.sourceLoadTx(ctx, held, source, func(ctx context.Context, tx pgx.Tx) error {
			res = AdvisoryFactLoad{}
			if _, err := tx.Exec(ctx, advisorySourceIDLockSQL, batch); err != nil {
				return err
			}
			var err error
			if res, err = apply(ctx, tx, batch); err != nil {
				return err
			}
			if res.Advisories, err = recomputeFactsOfSourceIDs(ctx, tx, batch, advisorySourceHold(source)); err != nil {
				return err
			}
			return nil
		})
		if err != nil {
			return total, err
		}
		total.add(res)
		if factBatchCommittedHook != nil {
			factBatchCommittedHook(source, n)
		}
	}
	return total, nil
}

// factBatchCommittedHook is a test seam: nil in production; a test sets it
// to stand between two batches of a load (after batch n of source
// committed), so a second load can be interleaved on purpose.
var factBatchCommittedHook func(source string, n int)

func sortedDistinct(ids []string) []string {
	seen := make(map[string]bool, len(ids))
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id != "" && !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out
}

func (s *PostgresStore) queryStrings(ctx context.Context, sql string, args ...any) ([]string, error) {
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// ApplyExploitedSnapshot makes the stored assertions of an exploitation
// catalogue equal to ids, the identifiers a complete and consistent copy of
// it lists: identifiers it newly lists are added, identifiers it no longer
// lists are cleared, and the facts of the advisories carrying either are
// derived again. An assertion that stands keeps the time it began; the time
// the source was read moves for all. The caller has checked the copy: a
// failed or truncated read must never reach here (it would clear).
//
// held is the source's lock the load holds (HoldAdvisorySourceLock): every
// write runs fenced by it (sourceLoadTx), and stops with
// ErrSourceLoadSuperseded once another load has claimed the source. nil is
// a write outside any load, which no loader makes (tests only).
func (s *PostgresStore) ApplyExploitedSnapshot(ctx context.Context, held SourceLock, source string, ids []string, guard ClearGuard) (AdvisoryFactLoad, error) {
	if source == "" {
		return AdvisoryFactLoad{}, fmt.Errorf("an exploited-catalogue load names no source")
	}
	ids = sortedDistinct(ids)
	stored, err := s.queryStrings(ctx, `SELECT source_id FROM aveloxis_data.advisory_assertions WHERE source = $1`, source)
	if err != nil {
		return AdvisoryFactLoad{}, fmt.Errorf("reading the stored assertions of %s: %w", source, err)
	}
	listed := make(map[string]bool, len(ids))
	for _, id := range ids {
		listed[id] = true
	}
	have := make(map[string]bool, len(stored))
	var work, clears []string
	for _, id := range stored {
		have[id] = true
		if !listed[id] {
			clears = append(clears, id)
		}
	}
	for _, id := range ids {
		if !have[id] {
			work = append(work, id)
		}
	}
	// The guard, measured over the advisories the store holds: how many of
	// those this source flags would lose the flag.
	heldClears := 0
	if len(clears) > 0 {
		var flagged, wouldClear int
		if err := s.pool.QueryRow(ctx, exploitedWouldClearSQL, source, clears).Scan(&flagged, &wouldClear); err != nil {
			return AdvisoryFactLoad{}, fmt.Errorf("measuring what the %s catalogue would clear: %w", source, err)
		}
		if guard.MeasureOnly {
			return AdvisoryFactLoad{HeldClears: wouldClear}, nil
		}
		if guard.held(wouldClear, flagged) {
			heldClears = wouldClear
		} else {
			work = append(work, clears...)
		}
	}
	if guard.MeasureOnly {
		return AdvisoryFactLoad{}, nil
	}
	total, err := s.factLoadBatches(ctx, held, source, work,
		func(ctx context.Context, tx pgx.Tx, batch []string) (AdvisoryFactLoad, error) {
			var add, clear []string
			for _, id := range batch {
				if listed[id] {
					add = append(add, id)
				} else {
					clear = append(clear, id)
				}
			}
			var res AdvisoryFactLoad
			if len(add) > 0 {
				tag, err := tx.Exec(ctx, `
					INSERT INTO aveloxis_data.advisory_assertions (source, source_id)
					SELECT $1, u.id FROM unnest($2::text[]) AS u(id)
					ON CONFLICT (source, source_id) DO NOTHING`, source, add)
				if err != nil {
					return res, err
				}
				res.Added = int(tag.RowsAffected())
			}
			if len(clear) > 0 {
				tag, err := tx.Exec(ctx, `
					DELETE FROM aveloxis_data.advisory_assertions
					WHERE source = $1 AND source_id = ANY($2::text[])`, source, clear)
				if err != nil {
					return res, err
				}
				res.Cleared = int(tag.RowsAffected())
			}
			return res, nil
		})
	if err != nil {
		return total, fmt.Errorf("applying the %s catalogue: %w", source, err)
	}
	// The read time is no fact: one statement, outside the identifier
	// locks, and still the load's (fenced): a superseded load writes
	// nothing.
	err = s.sourceLoadTx(ctx, held, source, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			UPDATE aveloxis_data.advisory_assertions SET read_at = NOW()
			WHERE source = $1 AND source_id = ANY($2::text[])`, source, ids)
		return err
	})
	if err != nil {
		return total, fmt.Errorf("stamping the read time of the %s catalogue: %w", source, err)
	}
	total.HeldClears = heldClears
	if err := s.recordHeldClears(ctx, held, source, heldClears); err != nil {
		return total, err
	}
	return total, nil
}

// exploitedWouldClearSQL counts the advisories source $1 flags as
// exploited, and those among them that would lose the flag if its
// assertions for the identifiers $2 were removed: no assertion of that
// source would remain on any identifier of their set.
const exploitedWouldClearSQL = `
	SELECT count(*),
	       count(*) FILTER (WHERE NOT EXISTS (
	           SELECT 1 FROM aveloxis_data.advisory_assertions x
	           WHERE x.source = $1 AND x.source_id <> ALL($2::text[])
	             AND (x.source_id = a.vuln_id
	                  OR x.source_id IN (SELECT al.alias FROM aveloxis_data.advisory_aliases al WHERE al.vuln_id = a.vuln_id))))
	FROM aveloxis_data.advisories a
	WHERE $1 = ANY(a.exploited_sources)`

// likelyWouldClearSQL returns the likely advisories that the scores
// ($1 identifiers, $2 scores: every score the new file gives for an
// identifier the store carries) would clear: the highest new score of
// their identifier set is below the band's lower value, or the file scores
// none of them. The first column of every row is the number of likely
// advisories in all.
const likelyWouldClearSQL = `
	WITH fresh AS (
		SELECT n.id, n.score FROM unnest($1::text[], $2::double precision[]) AS n(id, score)
	), lk AS (
		SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.likely
	), ids AS (
		SELECT lk.vuln_id, lk.vuln_id AS sid FROM lk
		UNION
		SELECT al.vuln_id, al.alias FROM aveloxis_data.advisory_aliases al JOIN lk ON lk.vuln_id = al.vuln_id
	), mx AS (
		SELECT i.vuln_id, MAX(f.score) AS score, array_agg(DISTINCT i.sid) AS sids
		FROM ids i LEFT JOIN fresh f ON f.id = i.sid
		GROUP BY i.vuln_id
	)
	SELECT (SELECT count(*) FROM lk), mx.sids
	FROM mx
	WHERE mx.score IS NULL
	   OR mx.score < (SELECT st.likely_lower FROM aveloxis_ops.advisory_settings st WHERE st.singleton)`

// AdvisorySourceState is what the store remembers of a source's loads.
type AdvisorySourceState struct {
	Stamp      string
	FileRows   int
	LoadedAt   *time.Time
	HeldClears int
	HeldAt     *time.Time
	// Failures: tries that failed in a row since the last applied load.
	Failures int
}

// GetAdvisorySourceState reads a source's state; a source never loaded has
// the zero state.
func (s *PostgresStore) GetAdvisorySourceState(ctx context.Context, source string) (AdvisorySourceState, error) {
	var st AdvisorySourceState
	err := s.pool.QueryRow(ctx, `
		SELECT stamp, file_rows, loaded_at, held_clears, held_at, failures
		FROM aveloxis_ops.advisory_source_state WHERE source = $1`, source).
		Scan(&st.Stamp, &st.FileRows, &st.LoadedAt, &st.HeldClears, &st.HeldAt, &st.Failures)
	if errors.Is(err, pgx.ErrNoRows) {
		return AdvisorySourceState{}, nil
	}
	return st, err
}

// RecordAdvisorySourceLoad records a load that was applied: what the file
// called itself and how many rows it held. Fenced by held, the load's
// source lock (sourceLoadTx): a load another has superseded records
// nothing (ErrSourceLoadSuperseded). nil: outside any load (tests only).
func (s *PostgresStore) RecordAdvisorySourceLoad(ctx context.Context, held SourceLock, source, stamp string, fileRows int) error {
	return s.sourceLoadTx(ctx, held, source, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO aveloxis_ops.advisory_source_state (source, stamp, file_rows, loaded_at, attempted_at)
			VALUES ($1, $2, $3, NOW(), NOW())
			ON CONFLICT (source) DO UPDATE
			SET stamp = EXCLUDED.stamp, file_rows = EXCLUDED.file_rows, loaded_at = EXCLUDED.loaded_at,
			    attempted_at = EXCLUDED.attempted_at, failures = 0`,
			source, stamp, fileRows)
		return err
	})
}

// AdvisorySourceDue reports whether a source should be loaded now: it was
// never loaded, or its last applied load is at least every old; and, after
// failures, the backoff since the last attempt has passed: the square of
// the failures in a row times AdvisoryFetchBackoffUnit (the drain's unit,
// for the drain's reason), never more than every. The clock is the
// database's.
func (s *PostgresStore) AdvisorySourceDue(ctx context.Context, source string, every time.Duration) (bool, error) {
	var due bool
	err := s.pool.QueryRow(ctx, `
		SELECT NOT EXISTS (
			SELECT 1 FROM aveloxis_ops.advisory_source_state st
			WHERE st.source = $1
			  AND ((st.loaded_at IS NOT NULL AND st.failures = 0 AND st.loaded_at > NOW() - make_interval(secs => $2))
			       OR (st.failures > 0 AND st.attempted_at >
			           NOW() - make_interval(secs => LEAST($2::double precision, st.failures::double precision * st.failures * $3))))
		)`, source, every.Seconds(), AdvisoryFetchBackoffUnit.Seconds()).Scan(&due)
	return due, err
}

// NoteAdvisorySourceSkipped records that a due source was looked at and
// its file was the one already applied: it is not due again for an
// interval. The stored stamp and rows stay.
func (s *PostgresStore) NoteAdvisorySourceSkipped(ctx context.Context, source string) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			UPDATE aveloxis_ops.advisory_source_state
			SET loaded_at = NOW(), attempted_at = NOW(), failures = 0
			WHERE source = $1`, source)
		return err
	})
}

// NoteAdvisorySourceFailure records a load that failed: the next attempt
// waits for the backoff of AdvisorySourceDue.
func (s *PostgresStore) NoteAdvisorySourceFailure(ctx context.Context, source string) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			INSERT INTO aveloxis_ops.advisory_source_state (source, attempted_at, failures)
			VALUES ($1, NOW(), 1)
			ON CONFLICT (source) DO UPDATE
			SET attempted_at = EXCLUDED.attempted_at, failures = advisory_source_state.failures + 1`, source)
		return err
	})
}

// EndAdvisorySourceHoldAfter ends a source's first-load hold when it has
// lasted bound or longer and its first load never completed, so that a
// source that cannot be loaded does not hold stamps for ever. It reports
// whether this call ended it.
func (s *PostgresStore) EndAdvisorySourceHoldAfter(ctx context.Context, source string, bound time.Duration) (bool, error) {
	var ended bool
	err := s.withRetry(ctx, func(ctx context.Context) error {
		tag, err := s.pool.Exec(ctx, `UPDATE aveloxis_ops.program_markers SET completed_at = NOW()
			WHERE marker = $1 AND completed_at IS NULL AND started_at <= NOW() - make_interval(secs => $2)`,
			advisorySourceHold(source), bound.Seconds())
		ended = err == nil && tag.RowsAffected() > 0
		return err
	})
	return ended, err
}

// recordHeldClears records how many facts a load of the source left set
// under the guard; 0 says none are held any more. Fenced by held, as every
// write of the load.
func (s *PostgresStore) recordHeldClears(ctx context.Context, held SourceLock, source string, n int) error {
	err := s.sourceLoadTx(ctx, held, source, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO aveloxis_ops.advisory_source_state (source, held_clears, held_at)
			VALUES ($1, $2, CASE WHEN $2 > 0 THEN NOW() END)
			ON CONFLICT (source) DO UPDATE
			SET held_clears = EXCLUDED.held_clears,
			    held_at = CASE WHEN EXCLUDED.held_clears = 0 THEN NULL
			                   WHEN advisory_source_state.held_clears = 0 THEN NOW()
			                   ELSE advisory_source_state.held_at END
			WHERE advisory_source_state.held_clears IS DISTINCT FROM EXCLUDED.held_clears`, source, n)
		return err
	})
	if err != nil {
		return fmt.Errorf("recording the held removals of %s: %w", source, err)
	}
	return nil
}

// The enrichment sources. The names are stored (advisory_assertions.source,
// exploited_sources, the source state) and sent by the API.
const (
	SourceKEV  = "kev"
	SourceEPSS = scoreSourceName
	SourceCVE  = cveRecordSourceName
	SourceEUVD = "euvd"
)

// AdvisorySources lists them; a source's place in the list is part of its
// lock's identifier, so the list only grows at its end.
var AdvisorySources = []string{SourceKEV, SourceEPSS, SourceCVE, SourceEUVD}

// advisorySourceLockBase begins the session locks of the sources ("AVLXSRC"
// and a zero byte); the source's place in AdvisorySources is added.
const advisorySourceLockBase int64 = 0x41564C5853524300

// HoldAdvisorySourceLock takes the source's lock without waiting: a load
// and the operator's confirmation of the same source hold it, so that a
// load cannot land between the confirmation's fetch and its apply, and two
// loads of one source never apply at once. held is false when another
// holder has it. The caller calls the lock's Release.
//
// The lock is a session's, and the load's statements run on other
// connections, so it can be lost while the load goes on: the session is
// terminated or its socket breaks (R2L-5, review round 2 of 0.29.301/302;
// the link lock's B5R-1). A load fetches for minutes with the session idle,
// so the session turns idle_session_timeout off while it holds the lock
// (keepLockSessionAlive, R3P-1); where it cannot, it can also time out. Two loads of a source applying at once can leave neither file's
// state: a snapshot clears what the other asserts, and the later stamp is
// recorded over a mixed result, which the next load then skips as the
// file already applied. So the load confirms the lock (Confirm) before it
// applies and again before it records the file as applied, and Release
// says at WARN when the lock was no longer held.
//
// Those confirmations cannot fence the apply itself, whose batches commit
// on other connections: a lock lost during it let a second load take the
// lock and apply while the first went on (Copilot's review of PR #264).
// So taking the lock also claims the source (claimSourceLoadSQL, on the
// lock's own session): the source's load_generation moves on, and the lock
// carries the value it moved to. Every write of the load checks that value
// in its own transaction (sourceLoadTx), so the writes of a load another
// has claimed since stop.
func (s *PostgresStore) HoldAdvisorySourceLock(ctx context.Context, source string) (lock SourceLock, held bool, err error) {
	for i, name := range AdvisorySources {
		if name != source {
			continue
		}
		l, ok, err := s.tryTakeAdvisoryLock(ctx, advisorySourceLockBase+int64(i))
		if err != nil || !ok {
			return nil, false, err
		}
		held := &advisorySourceLock{store: s, lock: l, source: source, loadErr: ctx.Err}
		// The claim runs first on the lock's session, before the SET of
		// keepLockSessionAlive: a shutdown that cuts off that SET leaves a
		// lock with a claim, which its release says at DEBUG as before.
		if err := l.conn.QueryRow(ctx, claimSourceLoadSQL, source).Scan(&held.generation); err != nil {
			l.sessionFailed(ctx, err)
			// Released through the source lock's own rule: a cancel that
			// cut off the claim is said at DEBUG, a lost session at WARN.
			held.Release()
			return nil, false, fmt.Errorf("claiming source %s for this load: %w", source, err)
		}
		s.keepLockSessionAlive(ctx, l)
		return held, true, nil
	}
	return nil, false, fmt.Errorf("%q is not an enrichment source (%v)", source, AdvisorySources)
}

// claimSourceLoadSQL claims source $1 for a new load: its load_generation
// moves on by one, and the statement returns the value it moved to. The
// update takes the state row's lock, so it waits for a write of an earlier
// load that is in flight (sourceLoadFenceSQL holds the row until that
// write commits); every write of the earlier load after it finds the
// generation moved. The row a source never loaded or tried gets here has
// no stamp and no loaded_at, which every reader of the table takes for
// "never loaded" (AdvisorySourceDue, the digest's first-load check). A
// claim the caller's cancel cut off while it waited may still complete on
// the server: the generation then moves past a value no load holds, which
// can supersede (fail) a load, never let two apply.
const claimSourceLoadSQL = `
	INSERT INTO aveloxis_ops.advisory_source_state (source, load_generation) VALUES ($1, 1)
	ON CONFLICT (source) DO UPDATE SET load_generation = advisory_source_state.load_generation + 1
	RETURNING load_generation`

// sourceLoadFenceSQL is the fence of a load's write: the source's
// load_generation, read with the state row locked until the write's
// transaction ends. A claim (claimSourceLoadSQL) waits for that lock, so a
// write that read its load's own generation commits before any later
// claim, and one that reads another's writes nothing.
const sourceLoadFenceSQL = `
	SELECT load_generation FROM aveloxis_ops.advisory_source_state
	WHERE source = $1
	FOR NO KEY UPDATE`

// ErrSourceLoadSuperseded says a write of an enrichment source's load was
// refused because another load has claimed the source since this one did
// (its lock was lost, and a second loader took it). The write's
// transaction wrote nothing; what the load's earlier writes committed came
// before the newer load's claim, and the newer load applies its file over
// it.
var ErrSourceLoadSuperseded = errors.New("another load has claimed the source since this load did, so this load writes nothing more")

// sourceLoadTx runs write in one transaction of a source's load: it first
// reads the fence (sourceLoadFenceSQL) and refuses, with
// ErrSourceLoadSuperseded, when the generation is not the one held's claim
// returned. Every write a load makes goes through it (the fact batches,
// the read time, the held removals, the record, the first-load hold): the
// one spelling of the fence. held must be the store's own lock of source,
// not yet released; nil is a write outside any load (tests only: the
// loaders always pass the lock they hold), which runs unfenced.
func (s *PostgresStore) sourceLoadTx(ctx context.Context, held SourceLock, source string, write func(ctx context.Context, tx pgx.Tx) error) error {
	var claim *advisorySourceLock
	if held != nil {
		l, ok := held.(*advisorySourceLock)
		switch {
		case !ok || l == nil || l.store != s:
			return fmt.Errorf("source %s: a load's write needs the source lock this store gave it", source)
		case l.source != source:
			return fmt.Errorf("source %s: a write was given the lock of source %s", source, l.source)
		case l.released.Load():
			return fmt.Errorf("source %s: its lock was already released, so the load writes nothing more", source)
		}
		claim = l
	}
	return s.withRetry(ctx, func(ctx context.Context) error {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if claim != nil {
			var generation int64
			err := tx.QueryRow(ctx, sourceLoadFenceSQL, source).Scan(&generation)
			if errors.Is(err, pgx.ErrNoRows) {
				// The claim wrote the row; nothing deletes one. A row that
				// is gone is not this load's claim.
				return fmt.Errorf("source %s: %w (its state row is gone)", source, ErrSourceLoadSuperseded)
			}
			if err != nil {
				return fmt.Errorf("source %s: reading its load's fence: %w", source, err)
			}
			if generation != claim.generation {
				return fmt.Errorf("source %s: %w (this load claimed generation %d, the source is at %d)", source, ErrSourceLoadSuperseded, claim.generation, generation)
			}
		}
		if err := write(ctx, tx); err != nil {
			return err
		}
		return tx.Commit(ctx)
	})
}

// SourceLock is a held enrichment source lock (HoldAdvisorySourceLock).
// Confirm says whether the lock's own session still holds it: nil only when
// it does, an error when it does not or that cannot be read (SR-5). Release
// ends it; it may be called more than once.
type SourceLock interface {
	Confirm(ctx context.Context) error
	Release()
}

// advisorySourceLock is a held source lock (SourceLock).
type advisorySourceLock struct {
	store  *PostgresStore
	lock   *heldAdvisoryLock
	source string
	// generation is the source's load_generation this load's claim moved
	// it to (claimSourceLoadSQL): the value every write of the load must
	// still find (sourceLoadTx).
	generation int64
	// loadErr is the load's context's Err (the context the lock was taken
	// under): non-nil once the load was cancelled. Read by Release only
	// through heldAdvisoryLock.closedByCancel.
	loadErr  func() error
	once     sync.Once
	released atomic.Bool
}

func (l *advisorySourceLock) Confirm(ctx context.Context) error {
	if l.released.Load() {
		return fmt.Errorf("source %s: its lock was already released", l.source)
	}
	if err := l.lock.confirm(ctx); err != nil {
		return fmt.Errorf("source %s's lock: %w", l.source, err)
	}
	return nil
}

// Release unlocks and says at WARN when the lock was no longer held: what
// the load wrote after it was lost was written without it. The link lock's
// rule (N3, the narrow check over 0.29.304; repositoryLinkLock.Release): a
// load whose cancel (a shutdown) cut off a statement on the lock's own
// session, which ends that session, is said at DEBUG, and a lock lost
// first and cancelled after is still a WARN (closedByCancel).
func (l *advisorySourceLock) Release() {
	l.once.Do(func() {
		l.released.Store(true)
		byCancel := l.lock.closedByCancel(l.loadErr)
		err := l.lock.releaseChecked()
		if err == nil || l.store.logger == nil {
			return
		}
		if byCancel {
			l.store.logger.Debug("enrichment source: the load was cancelled and its lock's session ended with it; the unlock was not confirmed",
				"source", l.source, "error", err, "cancelled", l.loadErr())
			return
		}
		l.store.logger.Warn("enrichment source: the source's lock was not held when its load ended (its session was terminated, timed out or lost its connection); the load confirms it before its apply and before it records the file, and stops at the first that fails",
			"source", l.source, "error", err)
	})
}

// AddExploitedAssertions adds a source's assertions for identifiers and
// clears none: for a source read incrementally, or a walk that did not
// complete, where absence is not removal. held fences every batch, as for
// ApplyExploitedSnapshot.
func (s *PostgresStore) AddExploitedAssertions(ctx context.Context, held SourceLock, source string, ids []string) (AdvisoryFactLoad, error) {
	if source == "" {
		return AdvisoryFactLoad{}, fmt.Errorf("an exploited-catalogue load names no source")
	}
	total, err := s.factLoadBatches(ctx, held, source, ids,
		func(ctx context.Context, tx pgx.Tx, batch []string) (AdvisoryFactLoad, error) {
			tag, err := tx.Exec(ctx, `
				INSERT INTO aveloxis_data.advisory_assertions (source, source_id)
				SELECT $1, u.id FROM unnest($2::text[]) AS u(id)
				ON CONFLICT (source, source_id) DO UPDATE SET read_at = NOW()
				WHERE advisory_assertions.read_at IS DISTINCT FROM NOW()`, source, batch)
			if err != nil {
				return AdvisoryFactLoad{}, err
			}
			return AdvisoryFactLoad{Added: int(tag.RowsAffected())}, nil
		})
	if err != nil {
		return total, fmt.Errorf("adding to the %s catalogue: %w", source, err)
	}
	return total, nil
}

// HeldSourceIDs returns every identifier some stored advisory carries: the
// advisories' own identifiers and their aliases. The loaders keep scores
// and CVE records for these alone.
func (s *PostgresStore) HeldSourceIDs(ctx context.Context) ([]string, error) {
	return s.queryStrings(ctx, `
		SELECT vuln_id FROM aveloxis_data.advisories
		UNION
		SELECT alias FROM aveloxis_data.advisory_aliases`)
}

// heldSourceIDsSQL is every identifier some stored advisory carries: the
// identifiers themselves and their aliases. Scores and CVE records are
// kept for these alone.
const heldSourceIDsSQL = `
	SELECT u.id FROM unnest($1::text[]) AS u(id)
	WHERE EXISTS (SELECT 1 FROM aveloxis_data.advisories a WHERE a.vuln_id = u.id)
	   OR EXISTS (SELECT 1 FROM aveloxis_data.advisory_aliases al WHERE al.alias = u.id)`

// scoreSourceName names the exploit-probability source in its hold.
const scoreSourceName = "epss"

// ApplyExploitScores makes the stored scores equal to a complete daily
// file: a score is kept only for an identifier some stored advisory
// carries, a stored score the file no longer gives is removed, and the
// likely fact of the advisories carrying a changed identifier is derived
// again under the band. As for the catalogue, the caller has checked the
// file. held, the epss source's lock, fences every write, as for
// ApplyExploitedSnapshot.
func (s *PostgresStore) ApplyExploitScores(ctx context.Context, held SourceLock, scores []model.ExploitScore, scoreDate time.Time, guard ClearGuard) (AdvisoryFactLoad, error) {
	byID := make(map[string]model.ExploitScore, len(scores))
	for _, sc := range scores {
		if sc.SourceID != "" {
			byID[sc.SourceID] = sc
		}
	}
	stored, err := s.queryStrings(ctx, `SELECT source_id FROM aveloxis_data.advisory_scores`)
	if err != nil {
		return AdvisoryFactLoad{}, fmt.Errorf("reading the stored scores: %w", err)
	}
	// The guard: the likely advisories this file would clear. When held,
	// the identifiers of those advisories are left exactly as stored (no
	// new score, no removal), so their fact stands and an advisory write
	// derives the same; everything else is applied.
	keepAsStored := map[string]bool{}
	heldClears := 0
	{
		ids := make([]string, 0, len(byID))
		vals := make([]float64, 0, len(byID))
		for id, sc := range byID {
			ids = append(ids, id)
			vals = append(vals, sc.Score)
		}
		rows, err := s.pool.Query(ctx, likelyWouldClearSQL, ids, vals)
		if err != nil {
			return AdvisoryFactLoad{}, fmt.Errorf("measuring what the scores would clear: %w", err)
		}
		var flagged int
		var sets [][]string
		for rows.Next() {
			var sids []string
			if err := rows.Scan(&flagged, &sids); err != nil {
				rows.Close()
				return AdvisoryFactLoad{}, fmt.Errorf("measuring what the scores would clear: %w", err)
			}
			sets = append(sets, sids)
		}
		if err := rows.Err(); err != nil {
			return AdvisoryFactLoad{}, fmt.Errorf("measuring what the scores would clear: %w", err)
		}
		if guard.MeasureOnly {
			return AdvisoryFactLoad{HeldClears: len(sets)}, nil
		}
		if guard.held(len(sets), flagged) {
			heldClears = len(sets)
			for _, sids := range sets {
				for _, id := range sids {
					keepAsStored[id] = true
				}
			}
		}
	}
	work := make([]string, 0, len(byID)+len(stored))
	for id := range byID {
		if !keepAsStored[id] {
			work = append(work, id)
		}
	}
	for _, id := range stored {
		if _, ok := byID[id]; !ok && !keepAsStored[id] {
			work = append(work, id)
		}
	}
	total, err := s.factLoadBatches(ctx, held, scoreSourceName, work,
		func(ctx context.Context, tx pgx.Tx, batch []string) (AdvisoryFactLoad, error) {
			var res AdvisoryFactLoad
			var gone []string
			var ids []string
			var vals, pcts []float64
			for _, id := range batch {
				sc, ok := byID[id]
				if !ok {
					gone = append(gone, id)
					continue
				}
				ids = append(ids, id)
				vals = append(vals, sc.Score)
				pcts = append(pcts, sc.Percentile)
			}
			if len(ids) > 0 {
				// xmax = 0 marks a row this statement inserted.
				rows, err := tx.Query(ctx, `
					INSERT INTO aveloxis_data.advisory_scores AS t (source_id, score, percentile, score_date)
					SELECT u.id, u.score, u.pct, $4::date
					FROM unnest($1::text[], $2::double precision[], $3::double precision[]) AS u(id, score, pct)
					WHERE u.id IN (`+heldSourceIDsSQL+`)
					ON CONFLICT (source_id) DO UPDATE
					SET score = EXCLUDED.score, percentile = EXCLUDED.percentile,
					    score_date = EXCLUDED.score_date, changed_at = NOW(), read_at = NOW()
					WHERE t.score IS DISTINCT FROM EXCLUDED.score OR t.percentile IS DISTINCT FROM EXCLUDED.percentile
					RETURNING (xmax = 0)`, ids, vals, pcts, scoreDate)
				if err != nil {
					return res, err
				}
				inserted, err := pgx.CollectRows(rows, pgx.RowTo[bool])
				if err != nil {
					return res, err
				}
				for _, ins := range inserted {
					if ins {
						res.Added++
					} else {
						res.Changed++
					}
				}
				if _, err := tx.Exec(ctx, `
					UPDATE aveloxis_data.advisory_scores SET read_at = NOW(), score_date = $2::date
					WHERE source_id = ANY($1::text[])`, ids, scoreDate); err != nil {
					return res, err
				}
			}
			if len(gone) > 0 {
				tag, err := tx.Exec(ctx, `DELETE FROM aveloxis_data.advisory_scores WHERE source_id = ANY($1::text[])`, gone)
				if err != nil {
					return res, err
				}
				res.Cleared = int(tag.RowsAffected())
			}
			return res, nil
		})
	if err != nil {
		return total, fmt.Errorf("applying the exploit-probability scores: %w", err)
	}
	total.HeldClears = heldClears
	if err := s.recordHeldClears(ctx, held, scoreSourceName, heldClears); err != nil {
		return total, err
	}
	return total, nil
}

// cveRecordSourceName names the CVE-record source in its hold.
const cveRecordSourceName = "cve"

// ApplyCVERecords stores the state of each CVE record some stored advisory
// carries (others are not kept), and derives cve_rejected for the
// advisories carrying one whose state is new or moved. held, the cve
// source's lock, fences every batch, as for ApplyExploitedSnapshot.
func (s *PostgresStore) ApplyCVERecords(ctx context.Context, held SourceLock, recs []model.CVERecordState) (AdvisoryFactLoad, error) {
	byID := make(map[string]string, len(recs))
	ids := make([]string, 0, len(recs))
	for _, r := range recs {
		if r.CVEID == "" || r.State == "" {
			continue
		}
		byID[r.CVEID] = r.State
		ids = append(ids, r.CVEID)
	}
	total, err := s.factLoadBatches(ctx, held, cveRecordSourceName, ids,
		func(ctx context.Context, tx pgx.Tx, batch []string) (AdvisoryFactLoad, error) {
			var res AdvisoryFactLoad
			states := make([]string, len(batch))
			for i, id := range batch {
				states[i] = byID[id]
			}
			rows, err := tx.Query(ctx, `
				INSERT INTO aveloxis_data.cve_records AS t (cve_id, state)
				SELECT u.id, u.state
				FROM unnest($1::text[], $2::text[]) AS u(id, state)
				WHERE u.id IN (`+heldSourceIDsSQL+`)
				ON CONFLICT (cve_id) DO UPDATE
				SET state = EXCLUDED.state, changed_at = NOW(), read_at = NOW()
				WHERE t.state IS DISTINCT FROM EXCLUDED.state
				RETURNING (xmax = 0)`, batch, states)
			if err != nil {
				return res, err
			}
			inserted, err := pgx.CollectRows(rows, pgx.RowTo[bool])
			if err != nil {
				return res, err
			}
			for _, ins := range inserted {
				if ins {
					res.Added++
				} else {
					res.Changed++
				}
			}
			if _, err := tx.Exec(ctx, `
				UPDATE aveloxis_data.cve_records SET read_at = NOW() WHERE cve_id = ANY($1::text[])`, batch); err != nil {
				return res, err
			}
			return res, nil
		})
	if err != nil {
		return total, fmt.Errorf("applying CVE records: %w", err)
	}
	return total, nil
}

// StartAdvisorySourceHold starts a source's first-load hold if it has never
// been started: the loader calls it before its first load, whose owed
// stamps then wait for EndAdvisorySourceHold. A hold happens once. Fenced
// by held, the load's source lock (sourceLoadTx); nil: outside any load.
func (s *PostgresStore) StartAdvisorySourceHold(ctx context.Context, held SourceLock, source string) error {
	return s.sourceLoadTx(ctx, held, source, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `INSERT INTO aveloxis_ops.program_markers (marker) VALUES ($1)
			ON CONFLICT (marker) DO NOTHING`, advisorySourceHold(source))
		return err
	})
}

// EndAdvisorySourceHold ends a source's first-load hold: its first load is
// complete (or its bound has passed), and the settler may take its rows.
// Fenced by held, the load's source lock (sourceLoadTx); nil: outside any
// load.
func (s *PostgresStore) EndAdvisorySourceHold(ctx context.Context, held SourceLock, source string) error {
	return s.sourceLoadTx(ctx, held, source, func(ctx context.Context, tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `UPDATE aveloxis_ops.program_markers SET completed_at = NOW()
			WHERE marker = $1 AND completed_at IS NULL`, advisorySourceHold(source))
		return err
	})
}

// likelyResetWindow is how many advisories one transaction of a band reset
// derives: the seed's window is for rows it writes whole; this one only
// reads scores and flips a flag, and takes a row lock on every advisory in
// the window (lockAdvisoriesOfIDsSQL over the window, whether it has a
// score or not; V4-I2, round 4 of the chunk-2 review), so it is the write
// batch's size.
const likelyResetWindow = advisoryUpsertBatch

// likelyResetMarker records a band reset that has begun: its cursor_text
// is the last advisory done, and completed_at is set when the walk ends.
const likelyResetMarker = "likely-band-reset"

// SetLikelyBand stores the band of the likely fact: set at upper, cleared
// below lower, both exploit probabilities from 0 to 1 with lower not above
// upper. The same values as stored change nothing. Other values reset
// every fact from the upper value alone (the band's memory does not survive
// a change of band) and owe a stamp for each fact that moves.
//
// The reset is a walk over every advisory, and it can be interrupted. The
// statement that stores a new band also records the walk as begun, and a
// later call with the SAME band finishes a walk that is recorded and not
// complete, from the advisory after the last one done (review round 6:
// the band was stored first and nothing recorded the walk, so an
// interrupted reset was never finished, and an advisory whose score sat
// inside the new band kept the old band's fact). It reports whether a
// reset ran: the band changed, or an unfinished one was finished.
func (s *PostgresStore) SetLikelyBand(ctx context.Context, upper, lower float64) (bool, error) {
	if !(upper > 0 && upper <= 1) || !(lower >= 0 && lower <= upper) {
		return false, fmt.Errorf("the likely band needs 0 <= lower <= upper <= 1 with upper above 0; got upper %v, lower %v", upper, lower)
	}
	var changed bool
	// began identifies the walk: the marker's started_at when this call
	// took it up. A walk writes its place and its completion only to the
	// marker it began (review round 7: two serve processes, a second band
	// change while the first walk still ran, and the older walk moved or
	// completed the NEWER change's marker; a stop of the newer walk then
	// left the advisories it had not reached on the older band).
	var began *time.Time
	err := s.withRetry(ctx, func(ctx context.Context) error {
		return s.pool.QueryRow(ctx, `
			WITH old AS (SELECT likely_upper, likely_lower FROM aveloxis_ops.advisory_settings WHERE singleton),
			up AS (
				INSERT INTO aveloxis_ops.advisory_settings (singleton, likely_upper, likely_lower)
				VALUES (TRUE, $1, $2)
				ON CONFLICT (singleton) DO UPDATE
				SET likely_upper = EXCLUDED.likely_upper, likely_lower = EXCLUDED.likely_lower, updated_at = NOW()
				WHERE advisory_settings.likely_upper IS DISTINCT FROM EXCLUDED.likely_upper
				   OR advisory_settings.likely_lower IS DISTINCT FROM EXCLUDED.likely_lower
				RETURNING 1),
			mk AS (
				INSERT INTO aveloxis_ops.program_markers (marker, cursor_text, completed_at)
				SELECT $3, '', NULL WHERE EXISTS (SELECT 1 FROM up)
				ON CONFLICT (marker) DO UPDATE
				SET cursor_text = '', completed_at = NULL, started_at = NOW(), updated_at = NOW()
				RETURNING started_at)
			SELECT EXISTS (SELECT 1 FROM up), (SELECT started_at FROM mk)`, upper, lower, likelyResetMarker).Scan(&changed, &began)
	})
	if err != nil {
		return false, fmt.Errorf("storing the likely band: %w", err)
	}
	// The walk that is owed: this change's, or an earlier one's that
	// stopped part-way.
	after, owed := "", changed
	if !changed {
		err := s.withRetry(ctx, func(ctx context.Context) error {
			err := s.pool.QueryRow(ctx, `SELECT cursor_text, started_at FROM aveloxis_ops.program_markers
				WHERE marker = $1 AND completed_at IS NULL`, likelyResetMarker).Scan(&after, &began)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			owed = err == nil
			return err
		})
		if err != nil {
			return false, fmt.Errorf("reading whether a reset of the likely facts is unfinished: %w", err)
		}
	}
	if !owed || began == nil {
		return false, nil
	}
	// The reset. Every advisory, in identifier windows; each window moves
	// the walk's recorded place in its own transaction.
	for {
		var n int
		var last string
		superseded := false
		err := s.withRetry(ctx, func(ctx context.Context) error {
			tx, err := s.pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()
			// The window is walked in the database's order (the key's
			// index serves it, and the recorded place compares in it);
			// its rows are locked in the writers' order, apart (V3-1,
			// round 3 of the chunk-2 review: one statement locked them in
			// the walk's order, and a writer holding OSV-* deadlocked with
			// it on openSUSE-*). An identifier is never updated, so the
			// window read before the lock is the window locked; a row
			// deleted between drops out of the lock, and the walk goes on
			// from the window's last identifier all the same.
			window, err := tx.Query(ctx, `
				SELECT a.vuln_id FROM aveloxis_data.advisories a
				WHERE a.vuln_id > $1
				ORDER BY a.vuln_id LIMIT $2`, after, likelyResetWindow)
			if err != nil {
				return err
			}
			walked, err := pgx.CollectRows(window, pgx.RowTo[string])
			if err != nil {
				return err
			}
			n = len(walked)
			if n == 0 {
				return nil
			}
			last = walked[n-1]
			rows, err := tx.Query(ctx, lockAdvisoriesOfIDsSQL, walked)
			if err != nil {
				return err
			}
			ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				return err
			}
			crows, err := tx.Query(ctx, resetLikelyFactsSQL, ids)
			if err != nil {
				return err
			}
			moved, err := pgx.CollectRows(crows, pgx.RowTo[string])
			if err != nil {
				return err
			}
			if len(moved) > 0 {
				if _, err := tx.Exec(ctx, oweAdvisoryFactStampsSQL, moved, ""); err != nil {
					return err
				}
			}
			tag, err := tx.Exec(ctx, `UPDATE aveloxis_ops.program_markers SET cursor_text = $2, updated_at = NOW()
				WHERE marker = $1 AND completed_at IS NULL AND started_at = $3`, likelyResetMarker, last, *began)
			if err != nil {
				return err
			}
			// The marker is no longer this walk's: a later change of band
			// began its own (or another process finished this one). The
			// window's facts stand; this walk ends, and the marker's own
			// walk carries on.
			superseded = tag.RowsAffected() == 0
			return tx.Commit(ctx)
		})
		if err != nil {
			return true, fmt.Errorf("resetting the likely facts after a change of band (the next start of serve goes on from where it stopped): %w", err)
		}
		if n == 0 {
			break
		}
		if superseded {
			return true, nil
		}
		after = last
	}
	if err := s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `UPDATE aveloxis_ops.program_markers SET completed_at = NOW(), updated_at = NOW()
			WHERE marker = $1 AND completed_at IS NULL AND started_at = $2`, likelyResetMarker, *began)
		return err
	}); err != nil {
		return true, fmt.Errorf("recording that the reset of the likely facts is complete (the next start of serve walks again, which changes nothing): %w", err)
	}
	return true, nil
}

// resetLikelyFactsSQL sets likely from the upper value alone for the
// advisories $1: the highest score of the source-identifier set is at or
// above it, or the fact is clear. The set is advisoryIDsOfArgSQL's (R44-3,
// review round 1 of 0.29.301: it spelled the set again, reading the
// advisory's own identifier from advisories; an identifier with no
// advisory row now drops out at the UPDATE's join instead, which writes
// the same rows). likelyWouldClearSQL and exploitedWouldClearSQL do not
// use it: neither reads the sets of the advisories an argument names (the
// first reads the set of every likely advisory, its argument being the new
// scores; the second asks, per flagged advisory, whether an assertion
// remains on its own set).
const resetLikelyFactsSQL = `
	WITH ` + advisoryIDsOfArgSQL + `, want AS (
		SELECT i.vuln_id,
		       COALESCE(MAX(sc.score) >= (SELECT st.likely_upper FROM aveloxis_ops.advisory_settings st WHERE st.singleton), FALSE) AS likely
		FROM ids i
		LEFT JOIN aveloxis_data.advisory_scores sc ON sc.source_id = i.sid
		GROUP BY i.vuln_id
	)
	UPDATE aveloxis_data.advisories a
	SET likely = w.likely, updated_at = NOW()
	FROM want w
	WHERE a.vuln_id = w.vuln_id AND a.likely IS DISTINCT FROM w.likely
	RETURNING a.vuln_id`
