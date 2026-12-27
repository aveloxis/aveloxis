// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// A result found at a start whose write the database refuses, with the real
// store.
//
// The result is a good one: it decodes. The database refuses its rows, here
// by a constraint the test adds to its own test database for one version
// string and removes again. The start read the refusal as a result that
// cannot be parsed: it cleared the lock, and the stop removed the result, so
// the repository was scanned again from the start although only the
// database had failed. The lock and the result are now left, and the next
// start, with the database taking the rows, ingests the same result.
//
// Gated on AVELOXIS_TEST_DB (scratch DB only).

package collector

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/hostid"
)

func TestARecoveredResultTheDatabaseRefusesIsKeptAndIngestedByALaterStart(t *testing.T) {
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

	const slug = "_avscanrefused"
	// The refusal: one version string no scan row may carry while the
	// constraint is there. It refuses nothing else, and it is removed when
	// the test ends, and before it starts if an earlier run was cut short.
	const refusedVersion = "0.0.0-refused-by-the-test"
	const constraint = "zz_test_refuses_one_scancode_version"
	dropConstraint := func() {
		c, cancel := context.WithTimeout(context.Background(), time.Minute) // test-only bound
		defer cancel()
		if _, err := raw.Exec(c, `ALTER TABLE aveloxis_scan.scancode_scans DROP CONSTRAINT IF EXISTS `+constraint); err != nil {
			t.Errorf("removing the test's constraint: %v", err)
		}
	}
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
	dropConstraint()
	cleanup()
	t.Cleanup(cleanup)
	t.Cleanup(dropConstraint)
	if _, err := raw.Exec(ctx, `ALTER TABLE aveloxis_scan.scancode_scans ADD CONSTRAINT `+constraint+
		` CHECK (scancode_version <> '`+refusedVersion+`') NOT VALID`); err != nil {
		t.Fatal(err)
	}

	scancodeToolStubs(t)
	cloneDir := t.TempDir()
	hostname, _ := os.Hostname()
	// A finished scan an earlier process left: its lock, a process that has
	// ended, and its result on disk.
	seed := func(name, result string) (repoID int64, out string) {
		t.Helper()
		if err := raw.QueryRow(ctx, `
			INSERT INTO aveloxis_data.repos (repo_git, repo_owner, repo_name, platform_id)
			VALUES ($1, $2, $3, 1) RETURNING repo_id`, "https://github.com/"+slug+"/"+name, slug, name).Scan(&repoID); err != nil {
			t.Fatal(err)
		}
		_, out = scanDirOf(t, cloneDir, repoID, result)
		pid, end := ownProcess(t)
		end()
		if _, err := raw.Exec(ctx, `UPDATE aveloxis_data.repos SET scancode_locked_at = NOW() WHERE repo_id = $1`, repoID); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordScancodeLockState(ctx, repoID, pid, hostid.BootID(), out, hostname); err != nil {
			t.Fatal(err)
		}
		return repoID, out
	}
	report := func(version string) string {
		return `{"headers":[{"tool_name":"scancode-toolkit","tool_version":"` + version + `","duration":1.5,"extra_data":{"files_count":1}}],"files":[]}`
	}
	refused, refusedOut := seed("refused", report(refusedVersion))
	taken, takenOut := seed("taken", report("32.5.0"))
	unreadable, unreadableOut := seed("unreadable", "this is not a scancode result")

	row := func(repoID int64) scancodeRow {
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
	// start runs a worker from its start to a stop, once its dispatcher has
	// asked for a claim, which it does only after the start's recovery.
	start := func() []map[string]any {
		t.Helper()
		log := &scancodeJSONLog{}
		locks := &locksOf{PostgresStore: store, mine: map[int64]bool{refused: true, taken: true, unreadable: true}}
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

	// The first start, with the database refusing one result's rows.
	recs := start()
	// The result the database refused: the row as it was, the result on
	// disk after the stop, and nothing stored. No strike: the scan did not
	// fail.
	if got, want := row(refused), (scancodeRow{Locked: true, HasPID: true, OutputPath: refusedOut}); got != want {
		t.Errorf("after a start that could not store its result the row is %+v, want it as the scan left it, %+v", got, want)
	}
	if !exists(refusedOut) {
		t.Errorf("the result the database refused was removed by the stop: only the database had failed, and the next start has nothing to ingest")
	}
	// PostgreSQL's words for the refusal: new row for relation
	// "scancode_scans" violates check constraint (SQLSTATE 23514).
	var said []map[string]any
	for _, r := range recs {
		if r["level"] == "WARN" && r["repo_id"] == float64(refused) {
			said = append(said, r)
		}
	}
	if text := ""; len(said) == 1 {
		text, _ = said[0]["error"].(string)
		if !strings.Contains(text, "23514") {
			t.Errorf("the WARN of the refusal does not carry PostgreSQL's code: %v", said[0])
		}
	} else {
		t.Errorf("the WARN lines of the repository whose result was refused are %v, want one", said)
	}
	// The result the database took was ingested and stamped, as before.
	if got, want := row(taken), (scancodeRow{Ran: true, Version: "32.5.0", Scans: 1}); got != want {
		t.Errorf("the repository whose result the database took is %+v, want %+v", got, want)
	}
	if exists(filepath.Dir(takenOut)) {
		t.Errorf("the clone directory of the result that was ingested is still there after the stop")
	}
	// The one that does not decode was cleared, as before: its lock gone,
	// no strike, its directory removed.
	if got, want := row(unreadable), (scancodeRow{}); got != want {
		t.Errorf("the repository whose result does not decode is %+v, want its lock cleared and nothing else, %+v", got, want)
	}
	if exists(filepath.Dir(unreadableOut)) {
		t.Errorf("the clone directory of the result that does not decode is still there after the stop")
	}

	// The database takes the rows again, and the next start ingests the
	// result it kept.
	dropConstraint()
	recs = start()
	if n := len(logRecordsWith(recs, "scancode recover: ingested orphaned scancode result")); n != 1 {
		t.Errorf("%d lines say the second start ingested a result, want one; it said: %v", n, messagesOf(recs, "scancode recover"))
	}
	if got, want := row(refused), (scancodeRow{Ran: true, Version: refusedVersion, Scans: 1}); got != want {
		t.Errorf("after the second start the row is %+v, want %+v: the scan completed from the result the first start kept", got, want)
	}
}
