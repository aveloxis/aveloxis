// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// A distribution scan that panics, with the real store.
//
// The distribution worker claims a repository in a transaction that stays
// open, with the row locked, until the scan's outcome is written. A scan
// that panicked wrote no outcome: the transaction stayed open on a pooled
// connection, the row stayed locked, and the one runner was gone. The scan
// is now recorded as a failed scan, the same write a scan error gets, and
// the runner goes on.
//
// Gated on AVELOXIS_TEST_DB (scratch DB only).

package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aveloxis/aveloxis/internal/collector/distribution"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// distributionClaimsOf is the real store, claiming only the repositories
// of one test. A claim of any other repository is released and that
// repository put off with a failure stamp, which the test restores. Every
// claim handed out is kept, so the test can roll back one its worker left
// open.
type distributionClaimsOf struct {
	*db.PostgresStore
	raw  *pgxpool.Pool
	mine map[int64]bool

	mu     sync.Mutex
	handed []*db.DistributionJob
	putOff map[int64]*time.Time
}

func (c *distributionClaimsOf) ClaimNextDistributionRepo(ctx context.Context, cadence time.Duration, partial bool) (*db.DistributionJob, error) {
	for {
		job, err := c.PostgresStore.ClaimNextDistributionRepo(ctx, cadence, partial)
		if err != nil || job == nil {
			return job, err
		}
		if c.mine[job.RepoID] {
			c.mu.Lock()
			c.handed = append(c.handed, job)
			c.mu.Unlock()
			return job, nil
		}
		if err := c.PostgresStore.ReleaseDistributionClaim(ctx, job); err != nil {
			return nil, err
		}
		var was *time.Time
		if err := c.raw.QueryRow(ctx, `
			WITH before AS (SELECT distribution_last_failed_at AS was FROM aveloxis_data.repos WHERE repo_id = $1)
			UPDATE aveloxis_data.repos SET distribution_last_failed_at = NOW() FROM before WHERE repo_id = $1
			RETURNING before.was`, job.RepoID).Scan(&was); err != nil {
			return nil, err
		}
		c.mu.Lock()
		if _, seen := c.putOff[job.RepoID]; !seen {
			c.putOff[job.RepoID] = was
		}
		c.mu.Unlock()
	}
}

// restore rolls back every claim still open and gives the repositories it
// put off their failure stamps back.
func (c *distributionClaimsOf) restore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute) // test-only bound
	defer cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, job := range c.handed {
		_ = c.PostgresStore.ReleaseDistributionClaim(ctx, job) // an outcome was written for most: their transaction is closed
	}
	for repoID, was := range c.putOff {
		if _, err := c.raw.Exec(ctx, `UPDATE aveloxis_data.repos SET distribution_last_failed_at = $2 WHERE repo_id = $1`, repoID, was); err != nil {
			t.Errorf("restoring the failure stamp of repository %d: %v", repoID, err)
		}
	}
}

// scanByRepo is a distribution scanner that panics for one repository,
// fails for another and finds nothing for the rest.
type scanByRepo struct {
	panics, fails int64

	mu    sync.Mutex
	scans map[int64]int
}

const distributionScanPanic = "the distribution scanner panicked"

func (s *scanByRepo) Scan(_ context.Context, repoID int64, _, _, _ string) ([]model.PackageDistribution, []model.DistributionManifest, bool, error) {
	s.mu.Lock()
	s.scans[repoID]++
	s.mu.Unlock()
	switch repoID {
	case s.panics:
		panic(distributionScanPanic)
	case s.fails:
		return nil, nil, false, errors.New("the distribution scan failed")
	}
	return nil, nil, true, nil
}

func (s *scanByRepo) Healthy() bool { return true }

func (s *scanByRepo) scanned(repoID int64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.scans[repoID]
}

// distributionRow is what the worker's writes leave on a repository.
type distributionRow struct {
	Attempts int
	Failed   bool   // distribution_last_failed_at is set
	Ran      bool   // distribution_last_run is set
	Complete string // distribution_scan_complete, as text
	Backoff  string // the wait the claim applies after the last failure
}

func TestADistributionScanThatPanicsIsRecordedAndItsClaimClosed(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := db.NewPostgresStore(ctx, dsn, quiet)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := db.OpenPool(ctx, dsn)
	if err != nil {
		store.Close()
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)

	const slug = "_avdistpanic"
	deleteTestRepos(t, raw, slug)
	t.Cleanup(func() { deleteTestRepos(t, raw, slug) })
	seed := func(name string) int64 {
		t.Helper()
		var repoID int64
		if err := raw.QueryRow(ctx, `
			INSERT INTO aveloxis_data.repos (repo_group_id, platform_id, repo_git, repo_name, repo_owner)
			VALUES ((SELECT repo_group_id FROM aveloxis_data.repo_groups ORDER BY repo_group_id LIMIT 1), 1, $1, $2, $3)
			RETURNING repo_id`, "https://github.com/"+slug+"/"+name, name, slug).Scan(&repoID); err != nil {
			t.Fatal(err)
		}
		// The claim takes only a repository that has been collected.
		if _, err := raw.Exec(ctx, `
			INSERT INTO aveloxis_ops.collection_queue (repo_id, status, due_at, last_collected)
			VALUES ($1, 'queued', NOW() + interval '7 days', NOW() - interval '1 day')
			ON CONFLICT (repo_id) DO UPDATE SET last_collected = EXCLUDED.last_collected`, repoID); err != nil {
			t.Fatal(err)
		}
		return repoID
	}
	// Claimed in this order: never scanned, by repository id.
	panics, fails, scans := seed("panics"), seed("fails"), seed("scans")

	claims := &distributionClaimsOf{PostgresStore: store, raw: raw,
		mine: map[int64]bool{panics: true, fails: true, scans: true}, putOff: map[int64]*time.Time{}}
	// Registered after raw.Close and before store.Close, so it runs between
	// them: a claim left open is rolled back before the store's pool, which
	// waits for every connection, is closed.
	t.Cleanup(store.Close)
	t.Cleanup(func() { claims.restore(t) })

	row := func(repoID int64) distributionRow {
		t.Helper()
		var r distributionRow
		if err := raw.QueryRow(ctx, `
			SELECT COALESCE(distribution_failed_attempts, 0), distribution_last_failed_at IS NOT NULL,
			       distribution_last_run IS NOT NULL, COALESCE(distribution_scan_complete::text, 'null'),
			       (120 * GREATEST(COALESCE(distribution_failed_attempts, 0), 1) * GREATEST(COALESCE(distribution_failed_attempts, 0), 1))::text || ' seconds'
			FROM aveloxis_data.repos WHERE repo_id = $1`, repoID).Scan(&r.Attempts, &r.Failed, &r.Ran, &r.Complete, &r.Backoff); err != nil {
			t.Fatal(err)
		}
		return r
	}
	// lockable reports whether another connection can lock the row now.
	lockable := func(repoID int64) (bool, error) {
		tx, err := raw.Begin(ctx)
		if err != nil {
			return false, err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		var one int
		err = tx.QueryRow(ctx, `SELECT 1 FROM aveloxis_data.repos WHERE repo_id = $1 FOR UPDATE NOWAIT`, repoID).Scan(&one)
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55P03" { // lock_not_available
			return false, nil
		}
		return err == nil, err
	}
	// openClaims is the backends of this database that sit in a
	// transaction whose last statement was the distribution claim.
	openClaims := func() []string {
		t.Helper()
		rows, err := raw.Query(ctx, `
			SELECT 'pid ' || pid || ', ' || state || ' for ' || date_trunc('second', NOW() - state_change)::text
			FROM pg_stat_activity
			WHERE datname = current_database() AND pid <> pg_backend_pid()
			  AND state = 'idle in transaction' AND query LIKE '%WITH candidate AS%distribution_last_run%'`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}

	logs := &historyLog{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	scanner := &scanByRepo{panics: panics, fails: fails, scans: map[int64]int{}}
	run := func(until func() bool, what string) {
		t.Helper()
		w := distribution.NewWorker(distribution.WorkerOptions{Store: claims, Scanner: scanner, Workers: 1, Logger: logger})
		runCtx, cancel := context.WithCancel(ctx)
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			w.Run(runCtx)
		}()
		defer func() {
			cancel()
			select {
			case <-returned:
			case <-time.After(30 * time.Second):
				t.Errorf("the worker's Run did not return 30s after the stop")
			}
		}()
		deadline := time.Now().Add(20 * time.Second)
		for !until() {
			if time.Now().After(deadline) {
				// The worker is still running here: what it left is read
				// while its pool is open.
				free, lockErr := lockable(panics)
				t.Fatalf("%s was not reached in 20s. The repository whose scan panicked: scanned %d times, row %+v, lockable by another connection %v (%v). Backends in a transaction after a distribution claim: %v",
					what, scanner.scanned(panics), row(panics), free, lockErr, openClaims())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// One runner: the scan that panics, the scan that fails, the scan that
	// finds nothing, in that order.
	run(func() bool { return row(scans).Ran }, "the third repository's completed scan")

	// The scan that panicked left what the scan that failed left: one
	// strike, the failure stamp the backoff counts from, no completed run.
	byPanic, byError := row(panics), row(fails)
	if byError.Attempts != 1 || !byError.Failed || byError.Ran || byError.Backoff != "120 seconds" {
		t.Fatalf("the scan that returned an error left %+v, want one strike, a failure stamp, no run and a wait of 120 seconds: the ordinary failure path moved", byError)
	}
	if byPanic != byError {
		t.Errorf("the scan that panicked left %+v and the scan that failed %+v, want the same", byPanic, byError)
	}
	if n := scanner.scanned(panics); n != 1 {
		t.Errorf("the repository whose scan panicked was scanned %d times, want once: its backoff holds it as it holds any failed scan", n)
	}
	// Its claim is closed: the row can be locked, and no backend sits in
	// a transaction after a claim.
	if free, err := lockable(panics); err != nil || !free {
		t.Errorf("the row of the repository whose scan panicked cannot be locked by another connection (%v): its claim is still open", err)
	}
	if open := openClaims(); len(open) != 0 {
		t.Errorf("backends still in a transaction after a distribution claim: %v", open)
	}
	// The runner went on: the repository after it was scanned and stamped.
	if got := row(scans); got.Attempts != 0 || got.Failed || !got.Ran {
		t.Errorf("the repository scanned after the panic is %+v, want a completed scan with no strike", got)
	}
	var recovered []map[string]any
	for _, r := range recoverLines(logs.records(t)) {
		if r["name"] == "distribution-runner" && r["unit"] == "scan" {
			recovered = append(recovered, r)
		}
	}
	if len(recovered) != 1 || recovered[0]["level"] != "ERROR" || recovered[0]["repo_id"] != float64(panics) {
		t.Fatalf("the recover lines of the scan are %v, want one ERROR with repository %d", recovered, panics)
	}
	if p, _ := recovered[0]["panic"].(string); !strings.Contains(p, distributionScanPanic) {
		t.Errorf("the recover line lost the panic value: %v", recovered[0])
	}

	// A repository whose scan panics every time is sidelined as any
	// failing one is: at the strike limit the failure write also stamps
	// the run, and the cadence then holds the row.
	if _, err := raw.Exec(ctx, `
		UPDATE aveloxis_data.repos SET distribution_failed_attempts = $2, distribution_last_failed_at = NOW() - interval '2 days'
		WHERE repo_id = $1`, panics, db.DistributionMaxFailures-1); err != nil {
		t.Fatal(err)
	}
	run(func() bool { return row(panics).Attempts >= db.DistributionMaxFailures }, "the strike limit of the repository whose scan panics")
	if got := row(panics); got.Attempts != db.DistributionMaxFailures || !got.Failed || !got.Ran {
		t.Errorf("at the strike limit the repository whose scan panics is %+v, want %d strikes, a failure stamp and the run stamp that sidelines it", got, db.DistributionMaxFailures)
	}
	if n := scanner.scanned(panics); n != 2 {
		t.Errorf("the repository whose scan panics was scanned %d times in all, want twice", n)
	}
}
