// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// The failure count from the subprocess to the stored row and back, with
// the real store: a run that ends at its time limit is counted, the phase's
// question then answers "wait" until the square of the count in cycles has
// passed on the database's clock, and a stored result clears the count.
func TestScorecardFailureCountWithTheRealStore(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("integration: set AVELOXIS_TEST_DB to run")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	pool := store.Pool()
	const repoGit = "https://gitlab.com/_av_scbackoff/repo"
	cleanup := func() {
		for _, q := range []string{
			`DELETE FROM aveloxis_data.repo_deps_scorecard_history WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_git=$1)`,
			`DELETE FROM aveloxis_data.repo_deps_scorecard WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_git=$1)`,
			`DELETE FROM aveloxis_data.repos WHERE repo_git=$1`,
		} {
			if _, err := pool.Exec(context.Background(), q, repoGit); err != nil {
				t.Logf("cleanup: %v", err)
			}
		}
	}
	cleanup()
	t.Cleanup(cleanup)
	var repoID int64
	if err := pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_owner, repo_name, platform_id)
		VALUES ($1, '_av_scbackoff', 'repo', 2) RETURNING repo_id`, repoGit).Scan(&repoID); err != nil {
		t.Fatal(err)
	}
	stored := func() (failures int, failedAt *time.Time) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT COALESCE(scorecard_failed_attempts, 0), scorecard_last_failed_at
			FROM aveloxis_data.repos WHERE repo_id = $1`, repoID).Scan(&failures, &failedAt); err != nil {
			t.Fatal(err)
		}
		return failures, failedAt
	}
	run := func(script string) (*ScorecardResult, string, error) {
		t.Helper()
		installFakeScorecard(t, script)
		logger, logs := infoLogger()
		res, err := RunScorecard(ctx, store, repoID, ScorecardOptions{
			RepoURL: repoGit, LocalPath: retainedClone(t), Timeout: scorecardBackoffTestLimit, CollectionCycle: day,
		}, logger)
		return res, logs.String(), err
	}
	check := func() error {
		t.Helper()
		logger, logs := infoLogger()
		err := CheckScorecardBackoff(ctx, store, repoID, day, logger)
		if logs.Len() != 0 {
			t.Errorf("the check logged:\n%s", logs)
		}
		return err
	}

	// Nothing counted: the phase runs.
	if err := check(); err != nil {
		t.Fatalf("a repository with nothing counted must run, got %v", err)
	}

	// The first run ends at its limit: one is stored, and the next attempt
	// is one cycle after the stored time.
	if res, logs, err := run(scriptSleeps); res != nil || !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(logs, scorecardCountedLine) {
		t.Fatalf("the sleeping run: result %v, error %v, logs:\n%s", res, err, logs)
	}
	failures, failedAt := stored()
	if failures != 1 || failedAt == nil {
		t.Fatalf("stored after the first timed-out run: %d at %v, want 1 with its time", failures, failedAt)
	}
	var wait *ScorecardBackoffError
	if err := check(); !errors.As(err, &wait) || wait.FailedAttempts != 1 || !wait.NextAttemptAt.Equal(failedAt.Add(day)) {
		t.Fatalf("after one counted run the check says %v, want a wait of one day from %v", err, failedAt)
	}

	// A run made by hand inside the wait is counted too: two in a row, and
	// the wait is four cycles.
	if _, _, err := run(scriptSleeps); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the second sleeping run: %v", err)
	}
	failures, failedAt = stored()
	if failures != 2 || failedAt == nil {
		t.Fatalf("stored after the second: %d at %v, want 2", failures, failedAt)
	}
	if err := check(); !errors.As(err, &wait) || wait.FailedAttempts != 2 || !wait.NextAttemptAt.Equal(failedAt.Add(4*day)) {
		t.Fatalf("after two counted runs the check says %v, want a wait of four days from %v", err, failedAt)
	}

	// A second before the wait ends it still waits; once it has passed, on
	// the database's clock, the phase runs.
	for _, tc := range []struct {
		ago      string
		wantWait bool
	}{
		{"4 days - 1 minute", true},
		{"4 days + 1 minute", false},
	} {
		if _, err := pool.Exec(ctx, `UPDATE aveloxis_data.repos SET scorecard_last_failed_at = NOW() - $2::interval WHERE repo_id = $1`, repoID, tc.ago); err != nil {
			t.Fatal(err)
		}
		if err := check(); errors.Is(err, ErrScorecardBackoff) != tc.wantWait {
			t.Errorf("the last counted run %s ago: the check says %v, want a wait: %v", tc.ago, err, tc.wantWait)
		}
	}

	// A quick failure changes nothing.
	if _, _, err := run(scriptFailsQuickly); err == nil {
		t.Fatal("the failing run returned no error")
	}
	if failures, _ = stored(); failures != 2 {
		t.Errorf("a quick failure changed the count to %d", failures)
	}

	// A stored result clears the count and its time.
	if res, _, err := run(scriptSucceeds); err != nil || res == nil || res.Discarded {
		t.Fatalf("the successful run: result %+v, error %v", res, err)
	}
	if failures, failedAt = stored(); failures != 0 || failedAt != nil {
		t.Errorf("after a stored result: %d at %v, want none", failures, failedAt)
	}
	if err := check(); err != nil {
		t.Errorf("after a stored result the check says %v, want the phase to run", err)
	}
}
