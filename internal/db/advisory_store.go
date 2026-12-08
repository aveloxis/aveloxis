// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The advisory store (0.29.237; summary/70, 5.1): one row per advisory,
// with its aliases, its affected entries and the earlier forms of its
// displayed values. Before it, an advisory existed only as copies on every
// finding.

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/jackc/pgx/v5"
)

// advisoryUpsertBatch bounds one transaction of UpsertAdvisories: a large
// repository's first scan sends every advisory it holds, and one
// transaction for all of them would hold every identifier lock at once.
const advisoryUpsertBatch = 100

// advisoryLockAttempts bounds the loop that re-takes the identifier locks
// when the stored aliases turn out, under the lock, to name an identifier
// the transaction did not lock.
const advisoryLockAttempts = 5

// errAdvisoryLockSetGrew is that loop's signal. It is not a deadlock or a
// serialisation failure, so the store's retry does not handle it.
var errAdvisoryLockSetGrew = errors.New("the advisory's stored aliases name an identifier this transaction has not locked")

// advisorySourceIDLockSQL takes a transaction-level advisory lock for every
// identifier in $1, in the order of the lock keys. Every writer that
// derives an advisory's facts from identifiers (an advisory write here, a
// catalogue load later) takes these first, sorted, before it locks any
// advisory row: two records commonly share one CVE, and without one order
// two writers deadlock on it. The sub-select is ordered and not flattened
// (it has a sort), so the locks are taken in key order.
const advisorySourceIDLockSQL = `
	SELECT pg_advisory_xact_lock(k)
	FROM (SELECT DISTINCT hashtextextended('advisory_source_id:' || id, 0) AS k
	      FROM unnest($1::text[]) AS id ORDER BY 1) AS keys`

// advisoryVariantSQL is the displayed form of an advisory row aliased a:
// the columns once copied onto every finding. advisory_history stores
// earlier variants, and the proof for dropping the copies compares a copy
// with it. One expression, used by every statement that reads or records a
// variant.
const advisoryVariantSQL = `jsonb_build_object(
		'source', a.source, 'cve_id', a.cve_id, 'severity', a.severity,
		'cvss_score', a.cvss_score, 'cvss_vector', a.cvss_vector,
		'summary', a.summary, 'details', a.details, 'references', a.vuln_references,
		'aliases', COALESCE((SELECT jsonb_agg(x.alias ORDER BY x.ordinal, x.alias)
		                     FROM aveloxis_data.advisory_aliases x WHERE x.vuln_id = a.vuln_id), '[]'::jsonb))`

// advisoryMaliciousOfArgsSQL says whether an advisory is a malicious-package
// record, from its identifier ($1) and its aliases ($2, a text array). The
// statements that insert an advisory share it; the migrate's seed says the
// same over columns, and a database-tier test holds the two equal.
const advisoryMaliciousOfArgsSQL = `($1 LIKE 'MAL-%' OR EXISTS (SELECT 1 FROM unnest($2::text[]) AS mal(alias) WHERE mal.alias LIKE 'MAL-%'))`

// readAdvisoryForWriteSQL reads the stored row a fetched record is about to
// be written over, with its displayed form, and locks it FOR NO KEY UPDATE
// (a plain FOR UPDATE would block every finding batch's foreign-key check
// on the row).
//
// It is a statement of its own, ahead of the write, on purpose. The plan
// (summary/70, 5.1) put the read, the write and the history insert in one
// statement of three CTEs; in that form the row lock is taken whenever the
// executor first pulls from the reading CTE, and when that is after the
// writing CTE has updated the row, the locker finds the row modified by its
// own command and skips it without an error: the old form is then "absent"
// and no history is written (seen in this file's tests). Three statements
// in one transaction, under the identifier lock every advisory writer
// takes first, have no such order to get wrong.
const readAdvisoryForWriteSQL = `
	SELECT CASE WHEN a.fill_state = 'upstream_gone' THEN COALESCE(a.gone_from_state, 'stub') ELSE a.fill_state END,
	       a.affected_digest, a.modified_at, (` + advisoryVariantSQL + `)::text, ` + advisoryDisplayedSQL + `::text
	FROM aveloxis_data.advisories a WHERE a.vuln_id = $1
	FOR NO KEY UPDATE OF a`

// upsertFullAdvisorySQL writes a fetched record, under the guard: it
// replaces a row that is not full, a full row read by an older decoder, or
// a full row with an older modified time. Anything else is left exactly as
// it is, children and history included (the statement then affects no row).
const upsertFullAdvisorySQL = `
	INSERT INTO aveloxis_data.advisories
		(vuln_id, fill_state, decoder_format, source, cve_id, severity, cvss_score, cvss_vector,
		 summary, details, vuln_references, published_at, modified_at, withdrawn_at,
		 malicious, affected_digest, fetched_at)
	VALUES ($1, 'full', $3, $4, $5, $6, $7, $8, $9, $10, COALESCE($11::jsonb, '[]'::jsonb), $12, $13, $14,
		` + advisoryMaliciousOfArgsSQL + `, $15, NOW())
	ON CONFLICT (vuln_id) DO UPDATE SET
		fill_state = 'full', gone_from_state = NULL, not_found_at = NULL,
		decoder_format = EXCLUDED.decoder_format, source = EXCLUDED.source, cve_id = EXCLUDED.cve_id,
		severity = EXCLUDED.severity, cvss_score = EXCLUDED.cvss_score, cvss_vector = EXCLUDED.cvss_vector,
		summary = EXCLUDED.summary, details = EXCLUDED.details, vuln_references = EXCLUDED.vuln_references,
		published_at = EXCLUDED.published_at, modified_at = EXCLUDED.modified_at, withdrawn_at = EXCLUDED.withdrawn_at,
		malicious = EXCLUDED.malicious, affected_digest = EXCLUDED.affected_digest,
		fetched_at = EXCLUDED.fetched_at, fetch_failures = 0, fetch_retry_at = NULL, updated_at = NOW()
	WHERE advisories.fill_state <> 'full'
	   OR advisories.decoder_format < EXCLUDED.decoder_format
	   OR (EXCLUDED.modified_at IS NOT NULL
	       AND (advisories.modified_at IS NULL OR EXCLUDED.modified_at > advisories.modified_at))`

// recordAdvisoryVariantSQL keeps the displayed form a write replaced. The
// arbiter is the variant's digest, md5 of its text (a variant is too large
// for an index entry): a form the history already holds is not recorded
// twice. The migrate's seed computes the digest by the same expression.
const recordAdvisoryVariantSQL = `
	INSERT INTO aveloxis_data.advisory_history (vuln_id, variant, variant_digest, modified_at)
	SELECT $1, v.variant, md5(v.variant::text), $3::timestamptz
	FROM (SELECT $2::jsonb AS variant) AS v
	ON CONFLICT (vuln_id, variant_digest) DO NOTHING`

// insertAdvisoryStubSQL inserts an advisory known by its identifier alone,
// only where the store does not hold it: a stub never replaces anything.
const insertAdvisoryStubSQL = `
	INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, malicious)
	VALUES ($1, 'stub', ` + advisoryMaliciousOfArgsSQL + `)
	ON CONFLICT (vuln_id) DO NOTHING`

// insertAdvisoryFromFindingSQL is the finding writer's guarantee that its
// advisory exists: where the store does not hold the identifier ($1), it
// inserts a row from what the finding carries ($2 aliases, $3 source, $4
// CVE, $5 severity, $6 score, $7 vector, $8 summary, $9 details, $10
// references), with that finding's aliases in order. The state is 'seeded'
// (filled from a finding's copy, as the migrate fills the store) or, when
// the finding carries nothing by the writer's own emptiness rule, 'stub'.
// It never touches a row that exists.
const insertAdvisoryFromFindingSQL = `
	WITH ins AS (
		INSERT INTO aveloxis_data.advisories
			(vuln_id, fill_state, source, cve_id, severity, cvss_score, cvss_vector, summary, details, vuln_references, malicious)
		VALUES ($1,
			CASE WHEN COALESCE($4::text, '') <> '' OR COALESCE($5::text, '') NOT IN ('', 'UNKNOWN') OR COALESCE($6::double precision, 0) > 0
			          OR COALESCE($7::text, '') <> '' OR COALESCE($8::text, '') <> '' OR COALESCE($9::text, '') <> ''
			          OR COALESCE(array_length($2::text[], 1), 0) > 0
			          OR ($10::jsonb IS NOT NULL AND $10::jsonb <> '[]'::jsonb)
			     THEN 'seeded' ELSE 'stub' END,
			COALESCE($3::text, ''), COALESCE($4::text, ''), COALESCE(NULLIF($5::text, ''), 'UNKNOWN'), COALESCE($6::double precision, 0),
			COALESCE($7::text, ''), COALESCE($8::text, ''), COALESCE($9::text, ''), COALESCE($10::jsonb, '[]'::jsonb),
			` + advisoryMaliciousOfArgsSQL + `)
		ON CONFLICT (vuln_id) DO NOTHING
		RETURNING vuln_id
	)
	INSERT INTO aveloxis_data.advisory_aliases (vuln_id, alias, ordinal)
	SELECT ins.vuln_id, u.alias, MIN(u.ord)::int
	FROM ins CROSS JOIN LATERAL unnest($2::text[]) WITH ORDINALITY AS u(alias, ord)
	WHERE u.alias <> '' AND u.alias <> ins.vuln_id
	GROUP BY ins.vuln_id, u.alias
	ON CONFLICT (vuln_id, alias) DO NOTHING`

// AdvisoryWriteCounts says what one UpsertAdvisories call did.
type AdvisoryWriteCounts struct {
	// Filled: fetched records that were stored (inserted, or replacing a
	// row the guard let them replace).
	Filled int
	// Refused: fetched records the guard left out (the stored row is as new).
	Refused int
	// Stubs: identifiers inserted with no content.
	Stubs int
}

// GetAdvisoryStates reads, without locking, what the store holds for each
// identifier: its fill state, its modified time, its decoder format and
// whether a not-found is pending. An identifier the store does not hold is
// absent from the map. A scan reads this for the identifiers in its answer
// and sends only the records the store needs; sending every advisory on
// every scan would put every worker on the same popular rows on every job.
func (s *PostgresStore) GetAdvisoryStates(ctx context.Context, ids []string) (map[string]model.AdvisoryState, error) {
	out := make(map[string]model.AdvisoryState, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT vuln_id, fill_state, modified_at, decoder_format,
		       (not_found_at IS NOT NULL OR fill_state = 'upstream_gone'), withdrawn_at, fetched_at,
		       COALESCE(fetch_retry_at > NOW(), FALSE)
		FROM aveloxis_data.advisories WHERE vuln_id = ANY($1::text[])`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var st model.AdvisoryState
		if err := rows.Scan(&id, &st.FillState, &st.ModifiedAt, &st.DecoderFormat, &st.NotFoundPending, &st.WithdrawnAt, &st.FetchedAt, &st.InBackoff); err != nil {
			return nil, err
		}
		out[id] = st
	}
	return out, rows.Err()
}

// UpsertAdvisories stores advisory records: a fetched record under the
// guard of upsertFullAdvisorySQL, with its aliases and affected entries
// replaced and its earlier displayed form kept when (and only when) the
// guard let it in; a stub only where the
// advisory is absent. named are identifiers a query answer named in this
// cycle: for those a pending not-found is cleared and an upstream-gone row
// returns to the state it was entered from.
//
// It runs in its own short transactions, sorted by identifier, in bounded
// batches, BEFORE the caller's finding batch: if that batch then fails, the
// advisory rows are simply ahead. The sort is Go's byte order, which every
// statement that locks several advisories takes too (ORDER BY vuln_id
// COLLATE "C"; TestEveryAdvisoryLockStatementLocksInByteOrder).
func (s *PostgresStore) UpsertAdvisories(ctx context.Context, recs []model.AdvisoryRecord, named []string) (AdvisoryWriteCounts, error) {
	var total AdvisoryWriteCounts
	sorted := append([]model.AdvisoryRecord(nil), recs...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].VulnID < sorted[j].VulnID })
	for start := 0; start < len(sorted); start += advisoryUpsertBatch {
		chunk := sorted[start:min(start+advisoryUpsertBatch, len(sorted))]
		counts, err := s.upsertAdvisoryChunk(ctx, chunk)
		if err != nil {
			return total, fmt.Errorf("storing advisories %s to %s: %w", chunk[0].VulnID, chunk[len(chunk)-1].VulnID, err)
		}
		total.Filled += counts.Filled
		total.Refused += counts.Refused
		total.Stubs += counts.Stubs
	}
	if len(named) > 0 {
		if err := s.clearAdvisoryNotFound(ctx, named); err != nil {
			return total, fmt.Errorf("clearing pending not-found marks: %w", err)
		}
	}
	return total, nil
}

// upsertAdvisoryChunk is one transaction of UpsertAdvisories.
func (s *PostgresStore) upsertAdvisoryChunk(ctx context.Context, chunk []model.AdvisoryRecord) (AdvisoryWriteCounts, error) {
	ids := make([]string, 0, len(chunk))
	lockSet := map[string]bool{}
	for _, r := range chunk {
		ids = append(ids, r.VulnID)
		lockSet[r.VulnID] = true
		for _, a := range r.Aliases {
			if a != "" {
				lockSet[a] = true
			}
		}
	}
	// The stored aliases, read without a lock to size the first attempt;
	// the read under the lock below is the one that counts.
	stored, err := s.advisoryAliasesOf(ctx, s.pool, ids)
	if err != nil {
		return AdvisoryWriteCounts{}, err
	}
	for _, a := range stored {
		lockSet[a] = true
	}
	var counts AdvisoryWriteCounts
	for attempt := 0; ; attempt++ {
		err := s.withRetry(ctx, func(ctx context.Context) error {
			counts = AdvisoryWriteCounts{}
			tx, err := s.pool.Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(ctx) }()
			locked := make([]string, 0, len(lockSet))
			for id := range lockSet {
				locked = append(locked, id)
			}
			if _, err := tx.Exec(ctx, advisorySourceIDLockSQL, locked); err != nil {
				return err
			}
			// Under the lock: an alias stored since the first read (another
			// writer's record for one of these advisories) must be locked
			// too, or a removed alias could race a writer that derives
			// facts from it.
			now, err := s.advisoryAliasesOf(ctx, tx, ids)
			if err != nil {
				return err
			}
			grew := false
			for _, a := range now {
				if !lockSet[a] {
					lockSet[a] = true
					grew = true
				}
			}
			if grew {
				return errAdvisoryLockSetGrew
			}
			for i := range chunk {
				if err := upsertOneAdvisory(ctx, tx, &chunk[i], &counts); err != nil {
					return err
				}
			}
			return tx.Commit(ctx)
		})
		if errors.Is(err, errAdvisoryLockSetGrew) && attempt+1 < advisoryLockAttempts {
			continue
		}
		return counts, err
	}
}

// advisoryQuerier is the read both a pool and a transaction offer.
type advisoryQuerier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// advisoryAliasesOf returns the distinct stored aliases of the advisories.
func (s *PostgresStore) advisoryAliasesOf(ctx context.Context, q advisoryQuerier, ids []string) ([]string, error) {
	rows, err := q.Query(ctx, `SELECT DISTINCT alias FROM aveloxis_data.advisory_aliases WHERE vuln_id = ANY($1::text[])`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// upsertOneAdvisory writes one record inside the chunk's transaction.
func upsertOneAdvisory(ctx context.Context, tx pgx.Tx, r *model.AdvisoryRecord, counts *AdvisoryWriteCounts) error {
	if !r.Full {
		tag, err := tx.Exec(ctx, insertAdvisoryStubSQL, r.VulnID, []string{})
		if err != nil {
			return err
		}
		counts.Stubs += int(tag.RowsAffected())
		if tag.RowsAffected() > 0 {
			// A new row, known by its identifier alone: what the sources
			// already say of that identifier is its facts from the start.
			if _, err := recomputeAdvisoryFacts(ctx, tx, []string{r.VulnID}, factStampByCaller, ""); err != nil {
				return err
			}
		}
		return nil
	}
	var refs any
	if len(r.ReferencesJSON) > 0 {
		refs = string(sanitizeJSONForJSONB(r.ReferencesJSON))
	}
	aliases := r.Aliases
	if aliases == nil {
		aliases = []string{}
	}
	// The stored row, locked, before the write: its displayed form is what
	// the history keeps if the write applies.
	var (
		oldState, oldDigest, oldVariant, oldDisplayed string
		oldModified                                   *time.Time
		existed                                       = true
	)
	err := tx.QueryRow(ctx, readAdvisoryForWriteSQL, r.VulnID).Scan(&oldState, &oldDigest, &oldModified, &oldVariant, &oldDisplayed)
	if errors.Is(err, pgx.ErrNoRows) {
		existed = false
	} else if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, upsertFullAdvisorySQL,
		r.VulnID, aliases, r.DecoderFormat, r.Source, r.CVEID, r.Severity, r.CVSSScore, r.CVSSVector,
		r.Summary, r.Details, refs, r.PublishedAt, r.ModifiedAt, r.WithdrawnAt,
		r.AffectedDigest)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		// The guard left the stored row as it is: no child and no history.
		counts.Refused++
		return nil
	}
	// A stub has no displayed form and leaves none.
	if existed && oldState != model.AdvisoryStub {
		if _, err := tx.Exec(ctx, recordAdvisoryVariantSQL, r.VulnID, oldVariant, oldModified); err != nil {
			return err
		}
	}
	counts.Filled++
	// The children, replaced whole. Aliases are the source of record's;
	// affected entries are replaced for this record's source only.
	if _, err := tx.Exec(ctx, `DELETE FROM aveloxis_data.advisory_aliases WHERE vuln_id = $1`, r.VulnID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO aveloxis_data.advisory_aliases (vuln_id, alias, ordinal)
		SELECT $1, u.alias, MIN(u.ord)::int
		FROM unnest($2::text[]) WITH ORDINALITY AS u(alias, ord)
		WHERE u.alias <> '' AND u.alias <> $1
		GROUP BY u.alias
		ON CONFLICT (vuln_id, alias) DO NOTHING`, r.VulnID, aliases); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM aveloxis_data.advisory_affected WHERE vuln_id = $1 AND source = $2`, r.VulnID, r.Source); err != nil {
		return err
	}
	if n := len(r.Affected); n > 0 {
		eco, name, purl, key, ranges, versions := make([]string, n), make([]string, n), make([]string, n), make([]string, n), make([]string, n), make([]string, n)
		for i, a := range r.Affected {
			eco[i], name[i], purl[i], key[i] = a.Ecosystem, a.Name, a.Purl, a.PackageKey
			ranges[i], versions[i] = string(sanitizeJSONForJSONB(a.RangesJSON)), string(sanitizeJSONForJSONB(a.VersionsJSON))
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO aveloxis_data.advisory_affected
				(vuln_id, source, ordinal, ecosystem, package_name, package_purl, package_key, ranges, versions)
			SELECT $1, $2, u.ord::int, u.eco, u.name, u.purl, u.key, u.ranges::jsonb, u.versions::jsonb
			FROM unnest($3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::text[])
			     WITH ORDINALITY AS u(eco, name, purl, key, ranges, versions, ord)
			ON CONFLICT (vuln_id, source, ordinal) DO NOTHING`,
			r.VulnID, r.Source, eco, name, purl, key, ranges, versions); err != nil {
			return err
		}
	}
	// The owed re-link (summary/70, 5.5): recorded here, by whichever
	// writer's record changed what the advisory affects, and never inferred
	// by the ticker from its own write (a scan or the drain may apply a new
	// version first).
	if advisoryWriteOwesRelink(existed, oldState, oldDigest, r.AffectedDigest) {
		if _, err := tx.Exec(ctx, oweAdvisoryRelinkSQL, r.VulnID); err != nil {
			return err
		}
	}
	// The stored facts, derived from the source-identifier set as it is
	// now: a new advisory inherits what the sources already say of its
	// identifiers, and a removed alias takes its facts with it.
	if _, err := recomputeAdvisoryFacts(ctx, tx, []string{r.VulnID}, factStampByCaller, ""); err != nil {
		return err
	}
	// The owed stamp (summary/70, 5.3), in this transaction and after the
	// row, its aliases and its facts are written: what the pages of the advisory's
	// holders show has changed, or it has not. An advisory that did not
	// exist has no holder yet; its first finding's own write stamps that
	// repository.
	if existed {
		firstFill := oldState == model.AdvisorySeeded || oldState == model.AdvisoryStub
		if _, err := tx.Exec(ctx, oweAdvisoryStampSQL, r.VulnID, oldDisplayed, firstFill); err != nil {
			return err
		}
	}
	return nil
}

// advisoryWriteOwesRelink decides whether a stored fetched record changed
// what repositories must be matched against. oldState is the state the row
// had (for an upstream-gone row, the state it was entered from); the
// digests are of the affected entries in canonical form, "" when no entry
// can be held by key.
//
//	not stored before       owes when the record has keyed entries: no holder has a finding yet
//	seeded                  never: its findings came from answers that already applied those ranges
//	stub                    owes when the record has keyed entries
//	a fetched record        owes when the digest differs, in either direction
//
// A stub that is inserted owes nothing and does not come here.
func advisoryWriteOwesRelink(existed bool, oldState, oldDigest, newDigest string) bool {
	switch {
	case !existed, oldState == model.AdvisoryStub:
		return newDigest != ""
	case oldState == model.AdvisorySeeded:
		return false
	default:
		return oldDigest != newDigest
	}
}

// oweAdvisoryRelinkSQL records an owed re-link for advisory $1 when
// re-linking is on (advisory_settings.relink_on). One row per change,
// never merged; the consumer coalesces.
const oweAdvisoryRelinkSQL = `
	INSERT INTO aveloxis_ops.advisory_owed (kind, vuln_id)
	SELECT 'relink', $1
	WHERE EXISTS (SELECT 1 FROM aveloxis_ops.advisory_settings st WHERE st.singleton AND st.relink_on)
	ON CONFLICT (owed_id) DO NOTHING`

// SetAdvisoryRelink turns the recording of owed re-links on or off. serve
// sets it at start.
func (s *PostgresStore) SetAdvisoryRelink(ctx context.Context, on bool) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			INSERT INTO aveloxis_ops.advisory_settings (singleton, relink_on) VALUES (TRUE, $1)
			ON CONFLICT (singleton) DO UPDATE SET relink_on = EXCLUDED.relink_on, updated_at = NOW()
			WHERE advisory_settings.relink_on IS DISTINCT FROM EXCLUDED.relink_on`, on)
		return err
	})
}

// clearAdvisoryNotFoundSQL is clearAdvisoryNotFound's write over the
// advisories $1, which the transaction has locked.
const clearAdvisoryNotFoundSQL = `
	UPDATE aveloxis_data.advisories
	SET not_found_at = NULL,
	    fill_state = CASE WHEN fill_state = 'upstream_gone' THEN COALESCE(gone_from_state, 'stub') ELSE fill_state END,
	    gone_from_state = NULL, updated_at = NOW()
	WHERE vuln_id = ANY($1::text[])
	  AND (not_found_at IS NOT NULL OR fill_state = 'upstream_gone')`

// clearAdvisoryNotFound: a query answer that names an identifier is proof
// the source still has it. A first not-found is forgotten, and an
// upstream-gone row returns to the state it was entered from. The rows are
// locked first, in the lockers' order (updateLockedAdvisories).
func (s *PostgresStore) clearAdvisoryNotFound(ctx context.Context, named []string) error {
	return s.updateLockedAdvisories(ctx, named, clearAdvisoryNotFoundSQL)
}
