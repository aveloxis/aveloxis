// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// A distribution scan whose completion write the database refuses, with the
// real store.
//
// The scan itself works. Its completion write fails every time, here on a
// registry row whose publication date is past the last one a PostgreSQL
// timestamp can hold. The claim was rolled back with nothing recorded, so the
// repository stayed first in the claim order: it was scanned again at every
// start, and with one runner no repository behind it was ever reached.
//
// A completion write that fails is now recorded as a failed scan, the same
// write a scan error gets: a strike, the backoff, the sideline at the
// strike limit. What the scan had begun to write is undone.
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

	"github.com/aveloxis/aveloxis/internal/collector/distribution"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// scanWithARefusedRow is a distribution scanner whose scan of one
// repository finds a row the database refuses, fails for another and
// finds one ordinary manifest for the rest.
type scanWithARefusedRow struct {
	refused, fails int64

	mu    sync.Mutex
	scans map[int64]int
}

// dateTheDatabaseRefuses is past the year 294276, the last a PostgreSQL
// timestamp can hold. The store passes a date through as it is given, so the
// refusal is the database's own.
var dateTheDatabaseRefuses = time.Date(300000, time.January, 1, 0, 0, 0, 0, time.UTC)

func (s *scanWithARefusedRow) Scan(_ context.Context, repoID int64, _, _, _ string) ([]model.PackageDistribution, []model.DistributionManifest, bool, error) {
	s.mu.Lock()
	s.scans[repoID]++
	s.mu.Unlock()
	switch repoID {
	case s.refused:
		return []model.PackageDistribution{{Ecosystem: "npm", PackageName: "zz-refused-date", Source: "deps.dev", FirstPublishedAt: dateTheDatabaseRefuses}},
			[]model.DistributionManifest{{ManifestPath: "package.json", ManifestType: "npm", PackageNameDeclared: "zz-an-ordinary-name"}}, true, nil
	case s.fails:
		return nil, nil, false, errors.New("the distribution scan failed")
	}
	return nil, []model.DistributionManifest{{ManifestPath: "package.json", ManifestType: "npm", PackageNameDeclared: "zz-an-ordinary-name"}}, true, nil
}

func (s *scanWithARefusedRow) Healthy() bool { return true }

func (s *scanWithARefusedRow) scanned(repoID int64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.scans[repoID]
}

func TestADistributionCompletionTheDatabaseRefusesIsRecordedAsAFailedScan(t *testing.T) {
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

	const slug = "_avdistwrite"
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
	refused, fails, scans := seed("refused"), seed("fails"), seed("scans")
	// The repository whose completion is refused has a manifest stored by
	// an earlier scan.
	if _, err := raw.Exec(ctx, `
		INSERT INTO aveloxis_data.repo_distribution_manifest (repo_id, manifest_path, manifest_type, package_name_declared)
		VALUES ($1, 'setup.py', 'pypi', 'zz-stored-earlier')`, refused); err != nil {
		t.Fatal(err)
	}

	claims := &distributionClaimsOf{PostgresStore: store, raw: raw,
		mine: map[int64]bool{refused: true, fails: true, scans: true}, putOff: map[int64]*time.Time{}}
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
	// stored is the repository's manifests, current and in history.
	stored := func(repoID int64) string {
		t.Helper()
		var s string
		if err := raw.QueryRow(ctx, `
			SELECT COALESCE((SELECT string_agg(package_name_declared, ',' ORDER BY manifest_path) FROM aveloxis_data.repo_distribution_manifest WHERE repo_id = $1), '') ||
			       ' / history ' || (SELECT COUNT(*) FROM aveloxis_data.repo_distribution_manifest_history WHERE repo_id = $1)`, repoID).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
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

	logs := &historyLog{}
	logger := slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	scanner := &scanWithARefusedRow{refused: refused, fails: fails, scans: map[int64]int{}}
	run := func(until func() bool, what string) {
		t.Helper()
		// Starts are paced, as in production, where the gap between two
		// starts is far longer than a scan: each claim then finds the
		// last scan over and its row unlocked. With no gap the dispatcher
		// claims the next row while the runner still holds the last one,
		// which hides a repository that stays first in the claim order.
		w := distribution.NewWorker(distribution.WorkerOptions{Store: claims, Scanner: scanner, Workers: 1, Logger: logger, StartInterval: 100 * time.Millisecond})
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
		deadline := time.Now().Add(10 * time.Second)
		for !until() {
			if time.Now().After(deadline) {
				t.Fatalf("%s was not reached in 10s. The repository whose completion the database refuses was scanned %d times and its row is %+v; the repository that fails was scanned %d times, the one that scans %d times",
					what, scanner.scanned(refused), row(refused), scanner.scanned(fails), scanner.scanned(scans))
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// One runner: the scan whose completion is refused, the scan that
	// fails, the scan that completes, in that order.
	run(func() bool { return row(scans).Ran }, "the third repository's completed scan")

	// The completion that was refused left what the scan that failed left:
	// one strike, the failure stamp the backoff counts from, no completed
	// run.
	byRefusal, byError := row(refused), row(fails)
	if byError.Attempts != 1 || !byError.Failed || byError.Ran || byError.Backoff != "120 seconds" {
		t.Fatalf("the scan that returned an error left %+v, want one strike, a failure stamp, no run and a wait of 120 seconds: the ordinary failure path moved", byError)
	}
	if byRefusal != byError {
		t.Errorf("the scan whose completion was refused left %+v and the scan that failed %+v, want the same", byRefusal, byError)
	}
	if n := scanner.scanned(refused); n != 1 {
		t.Errorf("the repository whose completion was refused was scanned %d times, want once: its backoff holds it as it holds any failed scan", n)
	}
	// What the completion had begun to write is undone: the manifest of the
	// earlier scan is still the current one, and nothing went to history.
	if got, want := stored(refused), "zz-stored-earlier / history 0"; got != want {
		t.Errorf("the manifests of the repository whose completion was refused are %q, want %q", got, want)
	}
	// Its claim is closed.
	if free, err := lockable(refused); err != nil || !free {
		t.Errorf("the row of the repository whose completion was refused cannot be locked by another connection (%v): its claim is still open", err)
	}
	// The scan after it completed as before.
	if got := row(scans); got.Attempts != 0 || got.Failed || !got.Ran || got.Complete != "true" {
		t.Errorf("the repository scanned after the refusal is %+v, want a completed scan with no strike", got)
	}
	if got, want := stored(scans), "zz-an-ordinary-name / history 0"; got != want {
		t.Errorf("the manifests of the repository that completed are %q, want %q", got, want)
	}
	// The refusal is logged once, at ERROR, with the repository and what
	// PostgreSQL said: SQLSTATE 22008, "timestamp out of range".
	var said []map[string]any
	for _, r := range logs.records(t) {
		if msg, _ := r["msg"].(string); strings.HasPrefix(msg, "distribution: mark complete failed") {
			said = append(said, r)
		}
	}
	if len(said) != 1 || said[0]["level"] != "ERROR" || said[0]["repo_id"] != float64(refused) {
		t.Fatalf("the lines of the completion that was refused are %v, want one ERROR with repository %d", said, refused)
	}
	if text, _ := said[0]["error"].(string); !strings.Contains(text, "insert repo_distribution:") || !strings.Contains(text, "22008") {
		t.Errorf("the ERROR does not carry the statement that failed and PostgreSQL's code: %v", said[0])
	}

	// A repository whose completion is refused every time is sidelined as
	// any failing one is: at the strike limit the failure write also stamps
	// the run, and the cadence then holds the row.
	if _, err := raw.Exec(ctx, `
		UPDATE aveloxis_data.repos SET distribution_failed_attempts = $2, distribution_last_failed_at = NOW() - interval '2 days'
		WHERE repo_id = $1`, refused, db.DistributionMaxFailures-1); err != nil {
		t.Fatal(err)
	}
	run(func() bool { return row(refused).Attempts >= db.DistributionMaxFailures }, "the strike limit of the repository whose completion is refused")
	if got := row(refused); got.Attempts != db.DistributionMaxFailures || !got.Failed || !got.Ran {
		t.Errorf("at the strike limit the repository whose completion is refused is %+v, want %d strikes, a failure stamp and the run stamp that sidelines it", got, db.DistributionMaxFailures)
	}
	if n := scanner.scanned(refused); n != 2 {
		t.Errorf("the repository whose completion is refused was scanned %d times in all, want twice", n)
	}
}
