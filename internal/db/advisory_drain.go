// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The store half of the advisory drain (0.29.238; summary/70, 5.1): the
// standing loop that fetches a record for every advisory the store holds
// without one. The loop itself is the scheduler's (advisory_drain.go there).

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// The drain's two rows of program_markers. The pass row holds the cursor of
// the pass in progress and is started again for each pass; the initial row
// is written once, when the first pass ends, and never changes after.
const (
	advisoryDrainPassMarker    = "advisory_drain_pass"
	advisoryDrainInitialMarker = "advisory_drain_initial_pass"
)

// AdvisoryNotFoundConfirmAfter is how long after a first not-found a second
// one makes an advisory upstream-gone: "on separate days" (summary/70, 5.1).
// One answer is not enough; a source can lose a record for hours.
const AdvisoryNotFoundConfirmAfter = 24 * time.Hour

// AdvisoryFetchBackoffUnit is the drain's backoff unit: after n failed
// fetches in a row an identifier is not asked again for n squared units,
// capped at AdvisoryFetchBackoffCap. Quadratic, as every retry path of the
// fleet that met a failing cohort ended up (scancode, distribution, the
// history sweep). The cap is a week: a repository that holds the advisory
// asks for its detail again at each of its own scans anyway.
const (
	AdvisoryFetchBackoffUnit = time.Hour
	AdvisoryFetchBackoffCap  = 7 * 24 * time.Hour
)

// AdvisoryToFill is one identifier of a drain batch.
type AdvisoryToFill struct {
	VulnID string
	// InBackoff: a fetch failed and its retry time has not come. The drain
	// counts it as attempted in this pass and does not ask.
	InBackoff bool
}

// AdvisoryDrainProgress is the state of the drain's pass in progress.
type AdvisoryDrainProgress struct {
	Cursor    string
	Fetched   int64
	Skipped   int64
	StartedAt time.Time
	// InitialPassComplete: the first pass over the store has ended.
	InitialPassComplete bool
}

// BeginOrResumeAdvisoryDrainPass returns the pass in progress, starting one
// at the first identifier when none is (no row, or the last pass ended).
func (s *PostgresStore) BeginOrResumeAdvisoryDrainPass(ctx context.Context) (AdvisoryDrainProgress, error) {
	var p AdvisoryDrainProgress
	err := s.withRetry(ctx, func(ctx context.Context) error {
		return s.pool.QueryRow(ctx, `
			INSERT INTO aveloxis_ops.program_markers (marker) VALUES ($1)
			ON CONFLICT (marker) DO UPDATE SET
				cursor_text = CASE WHEN program_markers.completed_at IS NULL THEN program_markers.cursor_text ELSE '' END,
				rows_done = CASE WHEN program_markers.completed_at IS NULL THEN program_markers.rows_done ELSE 0 END,
				rows_skipped = CASE WHEN program_markers.completed_at IS NULL THEN program_markers.rows_skipped ELSE 0 END,
				started_at = CASE WHEN program_markers.completed_at IS NULL THEN program_markers.started_at ELSE NOW() END,
				updated_at = NOW(), completed_at = NULL
			RETURNING cursor_text, rows_done, rows_skipped, started_at,
			          EXISTS (SELECT 1 FROM aveloxis_ops.program_markers i WHERE i.marker = $2 AND i.completed_at IS NOT NULL)`,
			advisoryDrainPassMarker, advisoryDrainInitialMarker).
			Scan(&p.Cursor, &p.Fetched, &p.Skipped, &p.StartedAt, &p.InitialPassComplete)
	})
	return p, err
}

// NextAdvisoriesToFill returns up to limit identifiers after the cursor, in
// identifier order, that have no fetched record of the current decoder
// format: seeded and stub rows, and full rows read by an older decoder. An
// upstream-gone row is not asked for.
func (s *PostgresStore) NextAdvisoriesToFill(ctx context.Context, after string, decoderFormat, limit int) ([]AdvisoryToFill, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT vuln_id, (fetch_retry_at IS NOT NULL AND fetch_retry_at > NOW())
		FROM aveloxis_data.advisories
		WHERE vuln_id > $1
		  AND (fill_state IN ('seeded', 'stub') OR (fill_state = 'full' AND decoder_format < $2))
		ORDER BY vuln_id LIMIT $3`, after, decoderFormat, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (AdvisoryToFill, error) {
		var a AdvisoryToFill
		err := row.Scan(&a.VulnID, &a.InBackoff)
		return a, err
	})
}

// AdvanceAdvisoryDrainPass moves the pass's cursor past a batch and adds
// its counts. The cursor moves only over identifiers that were attempted
// (asked, or counted as attempted because they are in backoff).
func (s *PostgresStore) AdvanceAdvisoryDrainPass(ctx context.Context, cursor string, fetched, skipped int) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			UPDATE aveloxis_ops.program_markers
			SET cursor_text = $2, rows_done = rows_done + $3, rows_skipped = rows_skipped + $4, updated_at = NOW()
			WHERE marker = $1 AND completed_at IS NULL`,
			advisoryDrainPassMarker, cursor, fetched, skipped)
		return err
	})
}

// CompleteAdvisoryDrainPass records that the pass in progress reached the
// end of the store, and, the first time, that the initial pass is complete.
// It reports whether this was the initial pass.
func (s *PostgresStore) CompleteAdvisoryDrainPass(ctx context.Context) (initial bool, err error) {
	err = s.withRetry(ctx, func(ctx context.Context) error {
		tx, err := s.pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, `UPDATE aveloxis_ops.program_markers SET completed_at = NOW(), updated_at = NOW()
			WHERE marker = $1 AND completed_at IS NULL`, advisoryDrainPassMarker); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO aveloxis_ops.program_markers (marker, rows_done, rows_skipped, completed_at)
			SELECT $2, p.rows_done, p.rows_skipped, NOW() FROM aveloxis_ops.program_markers p WHERE p.marker = $1
			ON CONFLICT (marker) DO NOTHING`, advisoryDrainPassMarker, advisoryDrainInitialMarker)
		if err != nil {
			return err
		}
		initial = tag.RowsAffected() == 1
		return tx.Commit(ctx)
	})
	return initial, err
}

// RecordAdvisoryFetchFailure counts a fetch that failed for a reason other
// than not-found and sets when the identifier may be asked again.
func (s *PostgresStore) RecordAdvisoryFetchFailure(ctx context.Context, vulnID string) error {
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			UPDATE aveloxis_data.advisories
			SET fetch_failures = fetch_failures + 1,
			    fetch_retry_at = NOW() + LEAST($3::interval, ($2::interval) * ((fetch_failures + 1) * (fetch_failures + 1))),
			    updated_at = NOW()
			WHERE vuln_id = $1`, vulnID, AdvisoryFetchBackoffUnit, AdvisoryFetchBackoffCap)
		return err
	})
}

// RecordAdvisoryNotFound records that the source answered not-found for an
// advisory. The first such answer is only remembered (not_found_at) and the
// identifier is left alone for AdvisoryNotFoundConfirmAfter. A second one,
// at least that long after the first, with no query answer naming the
// identifier in between (which would have cleared the mark), makes the row
// upstream-gone: it keeps its content and the state it was entered from,
// and the drain stops asking. It reports whether the row became gone.
func (s *PostgresStore) RecordAdvisoryNotFound(ctx context.Context, vulnID string) (gone bool, err error) {
	err = s.withRetry(ctx, func(ctx context.Context) error {
		var state string
		qerr := s.pool.QueryRow(ctx, `
			UPDATE aveloxis_data.advisories
			SET gone_from_state = CASE WHEN not_found_at IS NOT NULL AND not_found_at <= NOW() - $2::interval AND fill_state <> 'upstream_gone'
			                           THEN fill_state ELSE gone_from_state END,
			    fill_state = CASE WHEN not_found_at IS NOT NULL AND not_found_at <= NOW() - $2::interval
			                      THEN 'upstream_gone' ELSE fill_state END,
			    not_found_at = COALESCE(not_found_at, NOW()),
			    fetch_retry_at = NOW() + $2::interval,
			    updated_at = NOW()
			WHERE vuln_id = $1
			RETURNING fill_state`, vulnID, AdvisoryNotFoundConfirmAfter).Scan(&state)
		if errors.Is(qerr, pgx.ErrNoRows) {
			return nil // the advisory is not in the store: nothing to mark
		}
		gone = state == "upstream_gone"
		return qerr
	})
	return gone, err
}

// advisoryFeedMarker is the marker of an ecosystem's modified list: its
// cursor_text is the time of the newest entry the feed has applied.
func advisoryFeedMarker(ecosystem string) string { return "advisory_feed:" + ecosystem }

// GetAdvisoryFeedMarker reads how far the feed has read an ecosystem's
// modified list. ok is false when it never has.
func (s *PostgresStore) GetAdvisoryFeedMarker(ctx context.Context, ecosystem string) (at time.Time, ok bool, err error) {
	var text string
	err = s.pool.QueryRow(ctx, `SELECT cursor_text FROM aveloxis_ops.program_markers WHERE marker = $1`,
		advisoryFeedMarker(ecosystem)).Scan(&text)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	at, err = time.Parse(time.RFC3339Nano, text)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("the feed marker of %s holds %q, not a time: %w", ecosystem, text, err)
	}
	return at, true, nil
}

// SetAdvisoryFeedMarker moves an ecosystem's marker to at. It never moves
// backwards: two serve processes may read the same list.
func (s *PostgresStore) SetAdvisoryFeedMarker(ctx context.Context, ecosystem string, at time.Time) error {
	text := at.UTC().Format(time.RFC3339Nano)
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			INSERT INTO aveloxis_ops.program_markers AS m (marker, cursor_text) VALUES ($1, $2)
			ON CONFLICT (marker) DO UPDATE SET cursor_text = EXCLUDED.cursor_text, updated_at = NOW()
			WHERE m.cursor_text::timestamptz < EXCLUDED.cursor_text::timestamptz`,
			advisoryFeedMarker(ecosystem), text)
		return err
	})
}

// AdvisoriesDueForRefetch returns up to limit fetched advisories whose last
// refresh failed and whose retry time has come, in identifier order. The
// drain owns rows that are not fetched records; these are the feed's: an
// advisory the modified list named, whose new record could not be read.
func (s *PostgresStore) AdvisoriesDueForRefetch(ctx context.Context, limit int) ([]string, error) {
	return s.queryStrings(ctx, `
		SELECT vuln_id FROM aveloxis_data.advisories
		WHERE fill_state = 'full' AND fetch_failures > 0 AND fetch_retry_at <= NOW()
		ORDER BY vuln_id LIMIT $1`, limit)
}

// ClearAdvisoryFetchFailures forgets the failed refreshes of advisories
// whose record was read again. A stored record resets the count itself;
// this is for a record the guard left out because the stored one is as
// new, which is a successful refresh all the same. The rows are locked
// first, in the lockers' order (updateLockedAdvisories).
func (s *PostgresStore) ClearAdvisoryFetchFailures(ctx context.Context, vulnIDs []string) error {
	if len(vulnIDs) == 0 {
		return nil
	}
	return s.updateLockedAdvisories(ctx, vulnIDs, clearAdvisoryFetchFailuresSQL)
}

// clearAdvisoryFetchFailuresSQL is ClearAdvisoryFetchFailures' write over
// the advisories $1, which the transaction has locked.
const clearAdvisoryFetchFailuresSQL = `
	UPDATE aveloxis_data.advisories SET fetch_failures = 0, fetch_retry_at = NULL
	WHERE vuln_id = ANY($1::text[]) AND fetch_failures > 0`
