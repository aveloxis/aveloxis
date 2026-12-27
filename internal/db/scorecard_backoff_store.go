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

// The scorecard phase's failure count: two columns of aveloxis_data.repos,
// as the scancode and distribution workers keep theirs.
//
//   - scorecard_failed_attempts: how many scorecard runs in a row ended at
//     the per-attempt time limit with nothing stored. A stored result puts
//     it back to 0.
//   - scorecard_last_failed_at: when the last of those runs ended, on the
//     database's clock.
//
// The store only keeps the two values. What counts as such a run, and how
// long a repository then waits, is the scorecard phase's rule (package
// collector, scorecard.go); the wait is not stored, so a change of
// collection.days_until_recollect applies to every repository at its next
// cycle.
//
// An operator reads the state with
//
//	SELECT repo_id, repo_git, scorecard_failed_attempts, scorecard_last_failed_at
//	FROM aveloxis_data.repos WHERE scorecard_failed_attempts > 0
//	ORDER BY scorecard_failed_attempts DESC;
//
// and makes a repository's next cycle try again with
//
//	UPDATE aveloxis_data.repos
//	SET scorecard_failed_attempts = 0, scorecard_last_failed_at = NULL
//	WHERE repo_id = X;

// ScorecardFailureState is a repository's scorecard failure count as stored.
type ScorecardFailureState struct {
	// Failures is the count of runs in a row that ended at the time limit
	// with nothing stored; 0 when there is none.
	Failures int
	// LastFailedAt is when the last of them ended; the zero time when none
	// is recorded.
	LastFailedAt time.Time
	// Now is the database's clock at the read or the write. A wait is
	// measured against it, so that the host's clock is never compared with
	// a time the database stamped.
	Now time.Time
}

// ScorecardFailureState reads a repository's failure count. A repository
// with no row has none: that is a definite answer. Any other failure of the
// read is returned as an error and is never "no failures" (SR-5).
func (s *PostgresStore) ScorecardFailureState(ctx context.Context, repoID int64) (ScorecardFailureState, error) {
	var (
		state    ScorecardFailureState
		failedAt *time.Time
	)
	err := s.pool.QueryRow(ctx, `
		SELECT COALESCE(scorecard_failed_attempts, 0), scorecard_last_failed_at, NOW()
		FROM aveloxis_data.repos
		WHERE repo_id = $1`, repoID).Scan(&state.Failures, &failedAt, &state.Now)
	if errors.Is(err, pgx.ErrNoRows) {
		return ScorecardFailureState{}, nil
	}
	if err != nil {
		return ScorecardFailureState{}, fmt.Errorf("scorecard failure count of repo %d: %w", repoID, err)
	}
	if failedAt != nil {
		state.LastFailedAt = *failedAt
	}
	return state, nil
}

// RecordScorecardFailure adds one to a repository's failure count, stamps
// the time, and returns the state it wrote. A repository with no row cannot
// be counted: the error wraps pgx.ErrNoRows.
//
// `aveloxis run-scorecard` reaches this without migrating, so it refuses on
// a schema behind the binary (RequireMigrated) with a message that says to
// migrate.
func (s *PostgresStore) RecordScorecardFailure(ctx context.Context, repoID int64) (ScorecardFailureState, error) {
	if err := s.RequireMigrated(ctx); err != nil {
		return ScorecardFailureState{}, err
	}
	var state ScorecardFailureState
	err := s.withRetry(ctx, func(ctx context.Context) error {
		return s.pool.QueryRow(ctx, `
			UPDATE aveloxis_data.repos
			SET scorecard_failed_attempts = COALESCE(scorecard_failed_attempts, 0) + 1,
			    scorecard_last_failed_at = NOW()
			WHERE repo_id = $1
			RETURNING scorecard_failed_attempts, scorecard_last_failed_at, NOW()`, repoID).
			Scan(&state.Failures, &state.LastFailedAt, &state.Now)
	})
	if err != nil {
		return ScorecardFailureState{}, fmt.Errorf("record a scorecard failure for repo %d: %w", repoID, err)
	}
	return state, nil
}

// ClearScorecardFailures puts a repository's failure count back to none. It
// is called after every stored scorecard result, and almost no repository
// has a count then: the WHERE leaves such a row unwritten.
func (s *PostgresStore) ClearScorecardFailures(ctx context.Context, repoID int64) error {
	if err := s.RequireMigrated(ctx); err != nil {
		return err
	}
	return s.withRetry(ctx, func(ctx context.Context) error {
		_, err := s.pool.Exec(ctx, `
			UPDATE aveloxis_data.repos
			SET scorecard_failed_attempts = 0,
			    scorecard_last_failed_at = NULL
			WHERE repo_id = $1
			  AND (scorecard_failed_attempts <> 0
			       OR scorecard_last_failed_at IS NOT NULL)`, repoID)
		return err
	})
}
