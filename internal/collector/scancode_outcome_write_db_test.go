// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// An outcome write of the scancode worker that fails, with the real store:
// what it leaves on the repository's row, and when the claim takes the
// repository again.
//
// The claim, the lock columns, the failure record, the ingest and the stale
// check are the real ones. The one fake is the write that fails: the store
// is wrapped so that the skip stamp, the completion stamp or the timeout
// record of one repository returns an error.
//
// Gated on AVELOXIS_TEST_DB (scratch DB only).

package collector

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aveloxis/aveloxis/internal/db"
)

// scancodeClaimsOf is the real store, claiming only the repositories of one
// test, with the stamps of chosen repositories refused. A claim of any
// other repository is released and that repository put off with a failure
// stamp, which the test restores.
type scancodeClaimsOf struct {
	*db.PostgresStore
	raw  *pgxpool.Pool
	mine map[int64]bool

	skipRefused, completeRefused, timeoutRefused map[int64]bool

	mu     sync.Mutex
	putOff map[int64]*time.Time
}

var errStampRefusedByTheDatabase = errors.New("the database refused the stamp")

func (c *scancodeClaimsOf) MarkScancodeSkipped(ctx context.Context, repoID int64, reason string) error {
	if c.skipRefused[repoID] {
		return errStampRefusedByTheDatabase
	}
	return c.PostgresStore.MarkScancodeSkipped(ctx, repoID, reason)
}

func (c *scancodeClaimsOf) MarkScancodeComplete(ctx context.Context, repoID int64, version string) error {
	if c.completeRefused[repoID] {
		return errStampRefusedByTheDatabase
	}
	return c.PostgresStore.MarkScancodeComplete(ctx, repoID, version)
}

func (c *scancodeClaimsOf) RecordScancodeTimeout(ctx context.Context, repoID int64, sideline bool) error {
	if c.timeoutRefused[repoID] {
		return errStampRefusedByTheDatabase
	}
	return c.PostgresStore.RecordScancodeTimeout(ctx, repoID, sideline)
}

// claimMine is the worker's claim, until it gives a repository of the test
// or nothing.
func (c *scancodeClaimsOf) claimMine(ctx context.Context, t *testing.T, w *ScancodeWorker) *db.ScancodeJob {
	t.Helper()
	for {
		job, err := c.PostgresStore.ClaimNextScancodeRepo(ctx, w.cadence, w.staleLockWindow())
		if err != nil {
			t.Fatalf("the claim failed: %v", err)
		}
		if job == nil || c.mine[job.RepoID] {
			return job
		}
		var was *time.Time
		if err := c.raw.QueryRow(ctx, `
			WITH before AS (SELECT scancode_last_failed_at AS was FROM aveloxis_data.repos WHERE repo_id = $1)
			UPDATE aveloxis_data.repos SET scancode_last_failed_at = NOW(), scancode_locked_at = NULL FROM before WHERE repo_id = $1
			RETURNING before.was`, job.RepoID).Scan(&was); err != nil {
			t.Fatalf("putting off repository %d of another test: %v", job.RepoID, err)
		}
		c.mu.Lock()
		if _, seen := c.putOff[job.RepoID]; !seen {
			c.putOff[job.RepoID] = was
		}
		c.mu.Unlock()
	}
}

func (c *scancodeClaimsOf) restore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute) // test-only bound
	defer cancel()
	c.mu.Lock()
	defer c.mu.Unlock()
	for repoID, was := range c.putOff {
		if _, err := c.raw.Exec(ctx, `UPDATE aveloxis_data.repos SET scancode_last_failed_at = $2 WHERE repo_id = $1`, repoID, was); err != nil {
			t.Errorf("restoring the failure stamp of repository %d: %v", repoID, err)
		}
	}
}

// scancodeRow is what the worker's writes leave on a repository.
type scancodeRow struct {
	Locked     bool   // scancode_locked_at is set
	HasPID     bool   // scancode_locked_pid is set
	OutputPath string // scancode_output_path
	Attempts   int    // scancode_failed_attempts
	Failed     bool   // scancode_last_failed_at is set
	Ran        bool   // scancode_last_run is set
	Skip       string // scancode_skip_reason
	Version    string // scancode_version
	Backoff    string // the wait the claim applies after the last failure
	Scans      int    // rows of the repository in scancode_scans
}

func TestAScancodeStampThatFailsLeavesTheRowOfAFailedScan(t *testing.T) {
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

	const slug = "_avscanstamp"
	cleanup := func() {
		c, cancel := context.WithTimeout(context.Background(), time.Minute) // test-only bound
		defer cancel()
		for _, q := range []string{
			`DELETE FROM aveloxis_scan.scancode_file_results WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = $1)`,
			`DELETE FROM aveloxis_scan.scancode_file_results_history WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = $1)`,
			`DELETE FROM aveloxis_scan.scancode_scans WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = $1)`,
			`DELETE FROM aveloxis_scan.scancode_scans_history WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = $1)`,
			`DELETE FROM aveloxis_ops.collection_queue WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = $1)`,
			`DELETE FROM aveloxis_data.repos WHERE repo_owner = $1`,
		} {
			if _, err := raw.Exec(c, q, slug); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	}
	cleanup()
	t.Cleanup(cleanup)
	// A repository the claim takes: collected once, never scanned. One
	// with generated content is skipped without a clone.
	seed := func(name string, generated bool) int64 {
		t.Helper()
		languages := `{}`
		if generated {
			languages = `{"HTML": 6442450944}`
		}
		var repoID int64
		if err := raw.QueryRow(ctx, `
			INSERT INTO aveloxis_data.repos (repo_git, repo_owner, repo_name, platform_id, languages)
			VALUES ($1, $2, $3, 1, $4::jsonb) RETURNING repo_id`, "https://github.com/"+slug+"/"+name, slug, name, languages).Scan(&repoID); err != nil {
			t.Fatal(err)
		}
		if _, err := raw.Exec(ctx, `
			INSERT INTO aveloxis_ops.collection_queue (repo_id, status, due_at, last_collected)
			VALUES ($1, 'queued', NOW() + interval '7 days', NOW() - interval '1 day')
			ON CONFLICT (repo_id) DO UPDATE SET last_collected = EXCLUDED.last_collected`, repoID); err != nil {
			t.Fatal(err)
		}
		return repoID
	}
	// Claimed in this order: never scanned, by repository id.
	skipFails, stampFails, scanFails := seed("skip-fails", true), seed("stamp-fails", false), seed("scan-fails", false)
	timeoutFails := seed("timeout-fails", false)
	skipWorks, stampWorks := seed("skip-works", true), seed("stamp-works", false)

	claims := &scancodeClaimsOf{PostgresStore: store, raw: raw,
		mine:        map[int64]bool{skipFails: true, stampFails: true, scanFails: true, timeoutFails: true, skipWorks: true, stampWorks: true},
		skipRefused: map[int64]bool{skipFails: true}, completeRefused: map[int64]bool{stampFails: true}, timeoutRefused: map[int64]bool{timeoutFails: true},
		putOff: map[int64]*time.Time{}}
	t.Cleanup(func() { claims.restore(t) })
	log := &scancodeJSONLog{}
	w := NewScancodeWorker(claims, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})

	row := func(repoID int64) scancodeRow {
		t.Helper()
		var r scancodeRow
		if err := raw.QueryRow(ctx, `
			SELECT scancode_locked_at IS NOT NULL, scancode_locked_pid IS NOT NULL, COALESCE(scancode_output_path, ''),
			       COALESCE(scancode_failed_attempts, 0), scancode_last_failed_at IS NOT NULL, scancode_last_run IS NOT NULL,
			       COALESCE(scancode_skip_reason, ''), COALESCE(scancode_version, ''),
			       make_interval(hours => LEAST(GREATEST(COALESCE(scancode_failed_attempts, 0), 1) * GREATEST(COALESCE(scancode_failed_attempts, 0), 1), 168))::text,
			       (SELECT COUNT(*) FROM aveloxis_scan.scancode_scans s WHERE s.repo_id = r.repo_id)
			FROM aveloxis_data.repos r WHERE repo_id = $1`, repoID).Scan(&r.Locked, &r.HasPID, &r.OutputPath, &r.Attempts, &r.Failed, &r.Ran, &r.Skip, &r.Version, &r.Backoff, &r.Scans); err != nil {
			t.Fatal(err)
		}
		return r
	}
	// claim takes the repository the claim order gives next, which must be
	// want.
	claim := func(want int64, what string) db.ScancodeJob {
		t.Helper()
		job := claims.claimMine(ctx, t, w)
		if job == nil || job.RepoID != want {
			t.Fatalf("the claim gave %+v, want repository %d (%s)", job, want, what)
		}
		if got := row(want); !got.Locked || got.HasPID {
			t.Fatalf("the row of the claimed repository is %+v, want the claim's lock and no process yet", got)
		}
		return *job
	}
	// A scan that ran to its end with a result, as executeScan leaves it:
	// the process recorded on the row, the result file written.
	scanned := func(job db.ScancodeJob) *scanExecution {
		t.Helper()
		ex := failedExecution(t, nil)
		ex.outputPath = filepath.Join(t.TempDir(), "results.json")
		if err := os.WriteFile(ex.outputPath, []byte(`{"headers":[{"tool_name":"scancode-toolkit","tool_version":"32.5.0","duration":1.5,"extra_data":{"files_count":1}}],"files":[]}`), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := store.RecordScancodeLockState(ctx, job.RepoID, ex.pid, "", ex.outputPath, w.hostname); err != nil {
			t.Fatal(err)
		}
		if got := row(job.RepoID); !got.Locked || !got.HasPID || got.OutputPath != ex.outputPath {
			t.Fatalf("the row of a scan in flight is %+v, want its lock, its process and its result path", got)
		}
		return ex
	}
	// A scan the wall-clock timeout killed, as executeScan leaves it: the
	// process recorded on the row, and no result.
	timedOut := func(job db.ScancodeJob) *scanExecution {
		t.Helper()
		ex := failedExecution(t, sigkilledExitError(t))
		if err := store.RecordScancodeLockState(ctx, job.RepoID, ex.pid, "", ex.outputPath, w.hostname); err != nil {
			t.Fatal(err)
		}
		return ex
	}
	runOne := func(job db.ScancodeJob) {
		t.Helper()
		if escaped := runOneContained(w, ctx, job); escaped != nil {
			t.Fatalf("runOne panicked: %v", escaped)
		}
	}

	// 1. The skip stamp fails.
	runOne(claim(skipFails, "the skip whose stamp fails"))
	// 2. The completion stamp fails, after the result was ingested.
	job := claim(stampFails, "the scan whose completion stamp fails")
	w.finishScan(ctx, job, scanned(job))
	// 3. An ordinary failed scan: the clone refuses a URL that is not a
	// remote.
	job = claim(scanFails, "the scan that fails")
	job.RepoGit = "file:///nowhere"
	runOne(job)
	// 4. A scan that timed out, whose timeout record fails.
	job = claim(timeoutFails, "the scan whose timeout record fails")
	w.finishScan(ctx, job, timedOut(job))
	// 5 and 6. A skip and a scan whose stamps work.
	runOne(claim(skipWorks, "the skip whose stamp works"))
	job = claim(stampWorks, "the scan whose completion stamp works")
	w.finishScan(ctx, job, scanned(job))

	// A stamp that failed leaves what a failed scan leaves: no lock, one
	// strike, the failure stamp the backoff counts from, no completed run.
	byFailure := row(scanFails)
	if want := (scancodeRow{Attempts: 1, Failed: true, Backoff: "01:00:00"}); byFailure != want {
		t.Fatalf("the scan that failed left %+v, want %+v: the ordinary failure path moved", byFailure, want)
	}
	if got := row(skipFails); got != byFailure {
		t.Errorf("the skip whose stamp failed left %+v and the scan that failed %+v, want the same", got, byFailure)
	}
	// The scan's rows are ingested and stay; the rest equals a failed
	// scan's row.
	wantStamp := byFailure
	wantStamp.Scans = 1
	if got := row(stampFails); got != wantStamp {
		t.Errorf("the scan whose completion stamp failed left %+v, want %+v: the row of a failed scan, with the ingested scan kept", got, wantStamp)
	}
	if got := row(timeoutFails); got != byFailure {
		t.Errorf("the scan whose timeout record failed left %+v and the scan that failed %+v, want the same", got, byFailure)
	}
	// The stamps that worked left what they always left.
	if got, want := row(skipWorks), (scancodeRow{Ran: true, Skip: scancodeSkipReasonGeneratedContent, Backoff: "01:00:00"}); got != want {
		t.Errorf("the skip whose stamp worked left %+v, want %+v", got, want)
	}
	if got, want := row(stampWorks), (scancodeRow{Ran: true, Version: "32.5.0", Backoff: "01:00:00", Scans: 1}); got != want {
		t.Errorf("the scan whose completion stamp worked left %+v, want %+v", got, want)
	}

	// The running worker's own check clears a lock that has no process
	// recorded. Here it is asked with no age limit, for the minutes it
	// waits in production. After it, none of the six is claimed: the
	// four that failed are in their backoff, the two that were stamped
	// in their cadence.
	if _, err := store.ClearStaleNullPidLocks(ctx, 0); err != nil {
		t.Fatal(err)
	}
	if job := claims.claimMine(ctx, t, w); job != nil {
		t.Errorf("repository %d (%s) is claimed again at once, row %+v: a stamp that failed put it back at the head of the claim with no backoff", job.RepoID, job.RepoName, row(job.RepoID))
		if err := store.ClearScancodeLock(ctx, job.RepoID); err != nil {
			t.Fatal(err)
		}
	}

	// Once the backoff of one strike has passed, the four are claimed in
	// the order the claim gives any failed scan.
	failed := []int64{skipFails, stampFails, scanFails, timeoutFails}
	if _, err := raw.Exec(ctx, `UPDATE aveloxis_data.repos SET scancode_last_failed_at = NOW() - interval '61 minutes' WHERE repo_id = ANY($1)`, failed); err != nil {
		t.Fatal(err)
	}
	for i, want := range failed {
		job := claims.claimMine(ctx, t, w)
		if job == nil || job.RepoID != want {
			t.Fatalf("after the backoff, claim %d gave %+v, want repository %d", i+1, job, want)
		}
	}
	if job := claims.claimMine(ctx, t, w); job != nil {
		t.Errorf("a fifth repository was claimed after the backoff: %+v", job)
	}

	// A repository whose stamp fails every time is sidelined as any failing
	// one is: at the strike limit the failure record also stamps the run,
	// and the cadence then holds the row.
	if _, err := raw.Exec(ctx, `
		UPDATE aveloxis_data.repos SET scancode_failed_attempts = $2, scancode_last_failed_at = NOW() - interval '30 days', scancode_locked_at = NOW()
		WHERE repo_id = ANY($1)`, failed, db.ScancodeMaxFailures-1); err != nil {
		t.Fatal(err)
	}
	runOne(db.ScancodeJob{RepoID: skipFails, RepoOwner: slug, RepoName: "skip-fails", RepoGit: "https://github.com/" + slug + "/skip-fails", Languages: generatedContent()})
	job = db.ScancodeJob{RepoID: stampFails, RepoOwner: slug, RepoName: "stamp-fails"}
	w.finishScan(ctx, job, scanned(job))
	runOne(db.ScancodeJob{RepoID: scanFails, RepoOwner: slug, RepoName: "scan-fails", RepoGit: "file:///nowhere"})
	job = db.ScancodeJob{RepoID: timeoutFails, RepoOwner: slug, RepoName: "timeout-fails"}
	w.finishScan(ctx, job, timedOut(job))
	atLimit := row(scanFails)
	if want := (scancodeRow{Attempts: db.ScancodeMaxFailures, Failed: true, Ran: true, Backoff: "100:00:00"}); atLimit != want {
		t.Fatalf("at the strike limit the scan that fails is %+v, want %+v", atLimit, want)
	}
	if got := row(skipFails); got != atLimit {
		t.Errorf("at the strike limit the skip whose stamp fails is %+v and the scan that fails %+v, want the same", got, atLimit)
	}
	if got := row(timeoutFails); got != atLimit {
		t.Errorf("at the strike limit the scan whose timeout record fails is %+v and the scan that fails %+v, want the same", got, atLimit)
	}
	wantStamp = atLimit
	wantStamp.Scans = 1
	if got := row(stampFails); got != wantStamp {
		t.Errorf("at the strike limit the scan whose completion stamp fails is %+v, want %+v", got, wantStamp)
	}
	if _, err := raw.Exec(ctx, `UPDATE aveloxis_data.repos SET scancode_last_failed_at = NOW() - interval '30 days' WHERE repo_id = ANY($1)`, failed); err != nil {
		t.Fatal(err)
	}
	if job := claims.claimMine(ctx, t, w); job != nil {
		t.Errorf("repository %d is claimed after its tenth strike: the sideline did not hold it", job.RepoID)
	}

	// Each stamp that failed was logged once, with its repository, and
	// nothing was logged for the stamps that worked.
	recs := log.records(t)
	for repoID, want := range map[int64]string{
		skipFails:    "scancode runOne: MarkScancodeSkipped failed — recorded as a failed scan",
		stampFails:   "scancode runOne: MarkScancodeComplete failed — the scan is ingested; recorded as a failed scan",
		timeoutFails: "scancode runOne: RecordScancodeTimeout failed — recorded as a failed scan",
	} {
		// A scan that timed out also has the WARN of its killed
		// subprocess, which is not counted here.
		var said []map[string]any
		for _, r := range warnsNaming(recs, repoID) {
			if r["msg"] == want && r["error"] == errStampRefusedByTheDatabase.Error() {
				said = append(said, r)
			}
		}
		if len(said) != 2 {
			t.Errorf("%d WARN lines of repository %d say %q, want two, one for each write that failed: %v", len(said), repoID, want, warnsNaming(recs, repoID))
		}
	}
	for _, repoID := range []int64{skipWorks, stampWorks} {
		if warns := warnsNaming(recs, repoID); len(warns) != 0 {
			t.Errorf("repository %d, whose stamp worked, has WARN lines: %v", repoID, warns)
		}
	}
}
