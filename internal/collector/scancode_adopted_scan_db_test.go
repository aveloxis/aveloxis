// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// A scan still running from an earlier process, over three starts of the
// worker, with the real store.
//
// The lock row is a real one, read by the real listing, and the ingest and
// the stamp at the end are the real ones. The scan is a process of the
// test's own and a directory with a result the test writes when the scan
// "ends". The worker claims nothing here: the claim is the one fake.
//
// Gated on AVELOXIS_TEST_DB (scratch DB only).

package collector

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/hostid"
)

// locksOf is the real store for a worker that claims nothing and sees only
// the locks of one test's repositories. The toolchain status a start
// records is not written.
type locksOf struct {
	*db.PostgresStore
	mine   map[int64]bool
	claims atomic.Int64 // claims asked: the dispatcher asks only after the start's recovery
}

func (s *locksOf) ClaimNextScancodeRepo(context.Context, time.Duration, time.Duration) (*db.ScancodeJob, error) {
	s.claims.Add(1)
	return nil, nil
}

func (s *locksOf) ListLockedScancodeRows(ctx context.Context) ([]db.ScancodeLockedRow, error) {
	rows, err := s.PostgresStore.ListLockedScancodeRows(ctx)
	if err != nil {
		return nil, err
	}
	var mine []db.ScancodeLockedRow
	for _, r := range rows {
		if s.mine[r.RepoID] {
			mine = append(mine, r)
		}
	}
	return mine, nil
}

func (s *locksOf) SetAveloxisStatus(context.Context, string, string, string, string) error {
	return nil
}

func TestAScanStillRunningOutlivesAStopAndALaterStartIngestsItsResult(t *testing.T) {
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
	t.Cleanup(store.Close)
	raw := store.Pool()

	const slug = "_avscanadopt"
	cleanup := func() {
		c, cancel := context.WithTimeout(context.Background(), time.Minute) // test-only bound
		defer cancel()
		for _, q := range []string{
			`DELETE FROM aveloxis_scan.scancode_file_results WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = $1)`,
			`DELETE FROM aveloxis_scan.scancode_file_results_history WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = $1)`,
			`DELETE FROM aveloxis_scan.scancode_scans WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = $1)`,
			`DELETE FROM aveloxis_scan.scancode_scans_history WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = $1)`,
			`DELETE FROM aveloxis_data.repos WHERE repo_owner = $1`,
		} {
			if _, err := raw.Exec(c, q, slug); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	}
	cleanup()
	t.Cleanup(cleanup)

	scancodeToolStubs(t)
	pid, end := ownProcess(t)
	cloneDir := t.TempDir()
	hostname, _ := os.Hostname()
	var repoID int64
	if err := raw.QueryRow(ctx, `
		INSERT INTO aveloxis_data.repos (repo_git, repo_owner, repo_name, platform_id)
		VALUES ($1, $2, 'still-running', 1) RETURNING repo_id`, "https://github.com/"+slug+"/still-running", slug).Scan(&repoID); err != nil {
		t.Fatal(err)
	}
	dir, out := scanDirOf(t, cloneDir, repoID, "")
	// The row as a scan in flight leaves it when its worker is killed: the
	// claim's lock, and the process, boot, result path and host recorded
	// after the scan started.
	if _, err := raw.Exec(ctx, `UPDATE aveloxis_data.repos SET scancode_locked_at = NOW() WHERE repo_id = $1`, repoID); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordScancodeLockState(ctx, repoID, pid, hostid.BootID(), out, hostname); err != nil {
		t.Fatal(err)
	}

	row := func() scancodeRow {
		t.Helper()
		var r scancodeRow
		if err := raw.QueryRow(ctx, `
			SELECT scancode_locked_at IS NOT NULL, scancode_locked_pid IS NOT NULL, COALESCE(scancode_output_path, ''),
			       COALESCE(scancode_failed_attempts, 0), scancode_last_failed_at IS NOT NULL, scancode_last_run IS NOT NULL,
			       COALESCE(scancode_skip_reason, ''), COALESCE(scancode_version, ''), '',
			       (SELECT COUNT(*) FROM aveloxis_scan.scancode_scans s WHERE s.repo_id = r.repo_id)
			FROM aveloxis_data.repos r WHERE repo_id = $1`, repoID).Scan(&r.Locked, &r.HasPID, &r.OutputPath, &r.Attempts, &r.Failed, &r.Ran, &r.Skip, &r.Version, &r.Backoff, &r.Scans); err != nil {
			t.Fatal(err)
		}
		return r
	}
	inFlight := scancodeRow{Locked: true, HasPID: true, OutputPath: out}
	if got := row(); got != inFlight {
		t.Fatalf("the seeded row is %+v, want %+v", got, inFlight)
	}

	// start runs a worker from its start to a stop and returns what it
	// logged. The stop comes once the dispatcher has asked for a claim,
	// which it does only after the start's recovery.
	start := func() []map[string]any {
		t.Helper()
		log := &scancodeJSONLog{}
		locks := &locksOf{PostgresStore: store, mine: map[int64]bool{repoID: true}}
		w := NewScancodeWorker(locks, log.logger(), ScancodeWorkerOptions{CloneDir: cloneDir, StartInterval: 2 * time.Millisecond})
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			w.Run(runCtx)
		}()
		waitFor(t, "the worker's first claim", func() bool { return locks.claims.Load() > 0 })
		cancel()
		select {
		case <-returned:
		case <-time.After(60 * time.Second):
			t.Fatal("Run did not return 60s after the stop")
		}
		return log.records(t)
	}

	// The first start finds the scan running, and is stopped.
	const foundRunning = "scancode recover: live orphan detected"
	if recs := start(); len(logRecordsWith(recs, foundRunning)) != 1 {
		t.Fatalf("the first start did not find the scan running; it said: %v", messagesOf(recs, "scancode recover"))
	}
	if !exists(filepath.Join(dir, "main.go")) {
		t.Errorf("after the first stop the clone directory of the scan still running is gone")
	}
	if got := row(); got != inFlight {
		t.Errorf("after the first stop the row is %+v, want it as the scan left it, %+v", got, inFlight)
	}
	if !pidAlive(pid) {
		t.Fatalf("the process of the scan is gone after the first stop: a stop does not kill a scan the worker did not start")
	}

	// The second start finds it running again, and is stopped.
	if recs := start(); len(logRecordsWith(recs, foundRunning)) != 1 {
		t.Errorf("the second start did not find the scan running; it said: %v", messagesOf(recs, "scancode recover"))
	}
	if got := row(); got != inFlight {
		t.Errorf("after the second stop the row is %+v, want %+v", got, inFlight)
	}

	// The scan ends while no worker runs: it writes its result where it
	// was told to, and its process ends.
	if err := os.WriteFile(out, []byte(aScancodeReport), 0o644); err != nil {
		t.Errorf("the scan could not write its result, its directory was removed under it: %v", err)
	}
	end()

	// The third start finds the result and ingests it.
	recs := start()
	if n := len(logRecordsWith(recs, "scancode recover: ingested orphaned scancode result")); n != 1 {
		t.Errorf("%d lines say the third start ingested the result, want one; it said: %v", n, messagesOf(recs, "scancode recover"))
	}
	if got, want := row(), (scancodeRow{Ran: true, Version: "32.5.0", Scans: 1}); got != want {
		t.Errorf("after the third start the row is %+v, want %+v: the scan completed, with its result stored", got, want)
	}
}

// messagesOf returns the messages that begin with prefix.
func messagesOf(recs []map[string]any, prefix string) (out []string) {
	for _, r := range logRecordsWith(recs, prefix) {
		msg, _ := r["msg"].(string)
		out = append(out, msg)
	}
	return out
}
