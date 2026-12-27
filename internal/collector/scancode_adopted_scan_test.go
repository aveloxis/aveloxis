// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// What a stop leaves of a scan the worker did not start.
//
// A start finds the locks an earlier process left. A scan that is still
// running is watched until it ends, and a stop does not kill it: the next
// start finds it running, or finds its result and ingests it. The sweep at
// a stop removed every clone directory, that scan's included, so the scan
// lost the tree it was reading and the place its result is written to, and
// the next start called it a lost run.
//
// The sweep now leaves the clone directory of every repository whose lock
// the start left in place for the next start. It removes every other clone
// directory, as before.

// ownProcess starts a process of the test's own and returns its PID and a
// function that ends it and collects it. The worker only asks whether a
// process with the PID exists. The test ends this process itself; nothing
// here sends a signal to a process the test did not start.
func ownProcess(t *testing.T) (pid int, end func()) {
	t.Helper()
	cmd := exec.Command("sleep", "600")
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting the test's own process: %v", err)
	}
	ended := false
	end = func() {
		if ended {
			return
		}
		ended = true
		_ = cmd.Process.Kill()
		_ = cmd.Wait() // collected, so the PID is gone and not a zombie
	}
	t.Cleanup(end)
	return cmd.Process.Pid, end
}

// scanDirOf makes the clone directory of a scan of repoID in cloneDir, with
// one source file, and returns the directory and the path the scan writes
// its result to. With a result, the result file is written too.
func scanDirOf(t *testing.T, cloneDir string, repoID int64, result string) (dir, outputPath string) {
	t.Helper()
	dir = filepath.Join(cloneDir, fmt.Sprintf("repo_%d_1", repoID))
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	outputPath = filepath.Join(dir, "results.json")
	if result != "" {
		if err := os.WriteFile(outputPath, []byte(result), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dir, outputPath
}

// aScancodeReport is a result scancode could have written: one header, no
// findings.
const aScancodeReport = `{"headers":[{"tool_name":"scancode-toolkit","tool_version":"32.5.0","duration":1.5,"extra_data":{"files_count":1}}],"files":[]}`

// locksFound is a scancode store that lists the given rows as locked when
// a worker starts. It can refuse the completion stamp, fail the listing,
// and end the worker's context from inside the ingest, as a stop that
// lands there does.
type locksFound struct {
	*fakeScancodeStore
	rows         []db.ScancodeLockedRow
	stampFails   bool
	listErr      error
	stopInIngest context.CancelFunc
	ingestErr    error // the write of a result is refused with this error
}

var errStampRefused = errors.New("the completion stamp was refused")

// ListLockedScancodeRows answers as the real store does on a context that
// has ended: with the context's error.
func (s *locksFound) ListLockedScancodeRows(ctx context.Context) ([]db.ScancodeLockedRow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.listErr != nil {
		return nil, s.listErr
	}
	return s.rows, nil
}

func (s *locksFound) ReplaceScancodeSnapshot(ctx context.Context, repoID int64, meta db.ScancodeScanMeta, rows []*db.ScancodeFileRow) (int64, error) {
	if s.stopInIngest != nil {
		s.stopInIngest()
		return 0, context.Canceled
	}
	if s.ingestErr != nil {
		return 0, s.ingestErr
	}
	return s.fakeScancodeStore.ReplaceScancodeSnapshot(ctx, repoID, meta, rows)
}

func (s *locksFound) MarkScancodeComplete(ctx context.Context, repoID int64, version string) error {
	if s.stampFails {
		return errStampRefused
	}
	return s.fakeScancodeStore.MarkScancodeComplete(ctx, repoID, version)
}

// waitFor polls until done reports true.
func waitFor(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("%s: not reached in 20s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// A worker that starts beside a scan still running from an earlier
// process, and is then stopped: the scan's clone directory is still there,
// the scan's process was not signalled, and its lock was not touched. The
// clone directory of a lost run found at the same start is removed, as
// every clone directory was before.
func TestAStopLeavesTheCloneDirectoryOfAScanStillRunningFromAnEarlierProcess(t *testing.T) {
	scancodeToolStubs(t)
	pid, _ := ownProcess(t)
	cloneDir := t.TempDir()
	running, runningOut := scanDirOf(t, cloneDir, 55, "")
	lost, lostOut := scanDirOf(t, cloneDir, 56, "")
	log := &scancodeJSONLog{}
	inner := &fakeScancodeStore{}
	store := &locksFound{fakeScancodeStore: inner, rows: []db.ScancodeLockedRow{
		{RepoID: 55, RepoOwner: "o", RepoName: "still-running", LockedPID: pid, OutputPath: runningOut},
		{RepoID: 56, RepoOwner: "o", RepoName: "lost-run", OutputPath: lostOut},
	}}
	w := NewScancodeWorker(store, log.logger(), ScancodeWorkerOptions{CloneDir: cloneDir, StartInterval: 2 * time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		w.Run(ctx)
	}()
	// The dispatcher claims only after the start's recovery.
	waitFor(t, "the worker's first claim", func() bool { return inner.snapshot().claims > 0 })
	if n := len(logRecordsWith(log.records(t), "scancode recover: live orphan detected")); n != 1 {
		t.Fatalf("%d live-orphan lines at start, want one: the scan of the test's own process was not found running", n)
	}
	cancel()
	select {
	case <-returned:
	case <-time.After(60 * time.Second):
		t.Fatal("Run did not return 60s after the stop")
	}

	if !exists(running) || !exists(filepath.Join(running, "main.go")) {
		t.Errorf("the clone directory of the scan still running was removed by the stop: its tree and the place of its result are gone, and the next start finds a lost run")
	}
	if exists(lost) {
		t.Errorf("the clone directory of the lost run is still there after the stop: the stop's sweep no longer removes the directories nothing will read")
	}
	if !pidAlive(pid) {
		t.Errorf("the process of the scan still running is gone after the stop: a stop does not kill a scan the worker did not start")
	}
	// The lock of the lost run was cleared at start. Nothing was written
	// for the scan still running.
	if got, want := writesOf(inner), (scancodeWrites{Cleared: []int64{56}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes: %+v, want %+v", got, want)
	}
	recs := log.records(t)
	kept := logRecordsWith(recs, "scancode shutdown sweep: left the clone directories")
	if len(kept) != 1 || kept[0]["level"] != "INFO" || !reflect.DeepEqual(kept[0]["repo_ids"], []any{float64(55)}) {
		t.Errorf("the lines that say which clone directories the stop left are %v, want one INFO naming repository 55", kept)
	}
	if n := len(logRecordsWith(recs, scancodeStoppedCleanlyLine)); n != 1 {
		t.Errorf("%d clean-stop lines, want one", n)
	}
	// Nothing at WARN or ERROR but the start's own lines about the stub
	// toolchain of this test.
	for _, r := range recs {
		msg, _ := r["msg"].(string)
		if (r["level"] == "WARN" || r["level"] == "ERROR") && !strings.HasPrefix(msg, "scancode preflight") {
			t.Errorf("a stop beside a scan still running logged at %v: %v", r["level"], r)
		}
	}
}

// startBeside runs the start's recovery of a worker over the given locks
// and returns the worker. Its watch of a scan still running polls every
// few milliseconds.
func startBeside(t *testing.T, store ScancodeStore, cloneDir string) *ScancodeWorker {
	t.Helper()
	w := NewScancodeWorker(store, gateTestLogger(), ScancodeWorkerOptions{CloneDir: cloneDir})
	w.orphanPoll = 5 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	w.recoverOrphans(ctx)
	return w
}

// A scan found running whose process then ends with a result: the result
// is ingested and the row stamped, as before, and its clone directory is
// no longer kept. The stop's sweep removes it, as it removes every
// directory nothing will read.
func TestACloneDirectoryIsNoLongerKeptOnceItsScanIsIngestedAndStamped(t *testing.T) {
	pid, end := ownProcess(t)
	cloneDir := t.TempDir()
	dir, out := scanDirOf(t, cloneDir, 55, aScancodeReport)
	inner := &fakeScancodeStore{}
	w := startBeside(t, &locksFound{fakeScancodeStore: inner, rows: []db.ScancodeLockedRow{{RepoID: 55, LockedPID: pid, OutputPath: out}}}, cloneDir)

	// While the scan runs its directory is kept.
	w.sweepCloneDirAtShutdown()
	if !exists(dir) {
		t.Fatalf("the clone directory of a scan still running was removed by the sweep")
	}
	end()
	waitFor(t, "the stamp of the scan that ended", func() bool { return len(inner.snapshot().completed) == 1 })
	waitFor(t, "the end of the watch", func() bool { return len(w.locksLeftForNextStart()) == 0 })
	if got, want := writesOf(inner), (scancodeWrites{Completed: []int64{55}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes: %+v, want %+v", got, want)
	}
	w.sweepCloneDirAtShutdown()
	if exists(dir) {
		t.Errorf("the clone directory of a scan that was ingested and stamped is still there after the sweep")
	}
}

// A scan found running that ends with a result the store ingests but
// cannot stamp: the lock stays, as before, and the next start ingests the
// result again and stamps it. So the result must outlive a stop: the
// directory is kept.
func TestACloneDirectoryIsKeptWhileItsIngestedScanIsNotStamped(t *testing.T) {
	pid, end := ownProcess(t)
	cloneDir := t.TempDir()
	_, out := scanDirOf(t, cloneDir, 55, aScancodeReport)
	inner := &fakeScancodeStore{}
	store := &locksFound{fakeScancodeStore: inner, stampFails: true, rows: []db.ScancodeLockedRow{{RepoID: 55, LockedPID: pid, OutputPath: out}}}
	w := startBeside(t, store, cloneDir)
	end()
	waitFor(t, "the ingest of the scan that ended", func() bool {
		inner.mu.Lock()
		defer inner.mu.Unlock()
		return len(inner.snapshots) == 1
	})
	// The watch ends after the stamp is refused; give it a moment, then
	// sweep as a stop does.
	time.Sleep(50 * time.Millisecond)
	w.sweepCloneDirAtShutdown()
	if !exists(out) {
		t.Errorf("the result of a scan that was ingested and not stamped was removed by the sweep: the next start has nothing to ingest and stamp")
	}
	if got, want := writesOf(inner), (scancodeWrites{}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes after a stamp that was refused: %+v, want none: the lock is left for the next start", got)
	}
	if got := w.locksLeftForNextStart(); !reflect.DeepEqual(got, []int64{55}) {
		t.Errorf("the locks left for the next start are %v, want repository 55", got)
	}
}

// A scan found running that ends with no result: its lock is cleared, as
// before, and its directory is no longer kept.
func TestACloneDirectoryIsNoLongerKeptOnceItsScanEndedWithNoResult(t *testing.T) {
	pid, end := ownProcess(t)
	cloneDir := t.TempDir()
	dir, out := scanDirOf(t, cloneDir, 55, "")
	inner := &fakeScancodeStore{}
	w := startBeside(t, &locksFound{fakeScancodeStore: inner, rows: []db.ScancodeLockedRow{{RepoID: 55, LockedPID: pid, OutputPath: out}}}, cloneDir)
	end()
	waitFor(t, "the lock clear of the scan that ended", func() bool { return len(inner.snapshot().cleared) == 1 })
	waitFor(t, "the end of the watch", func() bool { return len(w.locksLeftForNextStart()) == 0 })
	w.sweepCloneDirAtShutdown()
	if exists(dir) {
		t.Errorf("the clone directory of a scan that ended with no result is still there after the sweep")
	}
	if got, want := writesOf(inner), (scancodeWrites{Cleared: []int64{55}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes: %+v, want %+v", got, want)
	}
}

// A finished scan found at start, whose process is gone and whose result
// is on disk. With a stamp that works the row is completed and its
// directory is swept at a stop, as before. With a stamp that is refused
// the lock stays for the next start, as before, and the result now
// outlives the stop.
func TestAResultFoundAtStartOutlivesAStopUntilItIsStamped(t *testing.T) {
	for name, tc := range map[string]struct {
		stampFails bool
		wantKept   bool
		want       scancodeWrites
	}{
		"the stamp works":      {false, false, scancodeWrites{Completed: []int64{55}}},
		"the stamp is refused": {true, true, scancodeWrites{}},
	} {
		t.Run(name, func(t *testing.T) {
			cloneDir := t.TempDir()
			_, out := scanDirOf(t, cloneDir, 55, aScancodeReport)
			other, _ := scanDirOf(t, cloneDir, 56, aScancodeReport) // no lock names it
			inner := &fakeScancodeStore{}
			store := &locksFound{fakeScancodeStore: inner, stampFails: tc.stampFails, rows: []db.ScancodeLockedRow{{RepoID: 55, OutputPath: out}}}
			w := startBeside(t, store, cloneDir)
			inner.mu.Lock()
			ingested := append([]int64(nil), inner.snapshots...)
			inner.mu.Unlock()
			if !reflect.DeepEqual(ingested, []int64{55}) {
				t.Fatalf("the start ingested %v, want the result of repository 55", ingested)
			}
			if got := writesOf(inner); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("store writes: %+v, want %+v", got, tc.want)
			}
			w.sweepCloneDirAtShutdown()
			if got := exists(out); got != tc.wantKept {
				t.Errorf("after the stop's sweep the result is there = %v, want %v", got, tc.wantKept)
			}
			if exists(other) {
				t.Errorf("the clone directory of a repository no lock names is still there after the sweep")
			}
		})
	}
}

// The watch of a scan still running asks every thirty seconds whether its
// process has ended. A test shortens it; a worker built without the
// constructor still polls at that interval.
func TestTheWatchOfARunningScanPollsEveryThirtySeconds(t *testing.T) {
	if got := NewScancodeWorker(&fakeScancodeStore{}, gateTestLogger(), ScancodeWorkerOptions{}).orphanPollInterval(); got != 30*time.Second {
		t.Errorf("a new worker polls a scan it found running every %v, want 30s", got)
	}
	if got := (&ScancodeWorker{}).orphanPollInterval(); got != 30*time.Second {
		t.Errorf("a worker with no interval set polls every %v, want 30s", got)
	}
}

// A worker that could not read the locks at its start knows nothing about
// the clone directories on disk: one may belong to a scan still running, or
// hold a result the next start can ingest. A stop then leaves them all, and
// the sweep of the next start removes the ones no lock names. Before, the
// stop removed every one of them. The read fails when the database does,
// and it is never made when the stop comes during the start itself.
func TestAStopLeavesEveryCloneDirectoryWhenTheLocksWereNotReadAtStart(t *testing.T) {
	for name, tc := range map[string]struct {
		listErr       error
		stoppedBefore bool
	}{
		"the read of the locks failed":             {listErr: errors.New("the database is down")},
		"the stop came before the locks were read": {stoppedBefore: true},
	} {
		t.Run(name, func(t *testing.T) {
			scancodeToolStubs(t)
			cloneDir := t.TempDir()
			dir, out := scanDirOf(t, cloneDir, 55, aScancodeReport)
			preflight := filepath.Join(cloneDir, "scancode-preflight-left-behind")
			if err := os.MkdirAll(preflight, 0o755); err != nil {
				t.Fatal(err)
			}
			log := &scancodeJSONLog{}
			inner := &fakeScancodeStore{}
			store := &locksFound{fakeScancodeStore: inner, listErr: tc.listErr, rows: []db.ScancodeLockedRow{{RepoID: 55, OutputPath: out}}}
			w := NewScancodeWorker(store, log.logger(), ScancodeWorkerOptions{CloneDir: cloneDir, StartInterval: 2 * time.Millisecond})

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.stoppedBefore {
				cancel()
			}
			returned := make(chan struct{})
			go func() {
				defer close(returned)
				w.Run(ctx)
			}()
			if !tc.stoppedBefore {
				waitFor(t, "the worker's first claim", func() bool { return inner.snapshot().claims > 0 })
				cancel()
			}
			select {
			case <-returned:
			case <-time.After(60 * time.Second):
				t.Fatal("Run did not return 60s after the stop")
			}

			if !exists(out) {
				t.Errorf("the result of a scan the worker knew nothing about was removed by the stop (%s)", dir)
			}
			if got, want := writesOf(inner), (scancodeWrites{}); !reflect.DeepEqual(got, want) {
				t.Errorf("store writes: %+v, want none", got)
			}
			// A temp directory of the toolchain check is no scan's: it is
			// removed as before.
			if exists(preflight) {
				t.Errorf("the temp directory of a toolchain check is still there after the stop")
			}
			if n := len(logRecordsWith(log.records(t), "scancode shutdown sweep: the locks were not read at this start")); n != 1 {
				t.Errorf("%d lines say why the stop left the clone directories, want one", n)
			}
		})
	}
}

// A stop that lands in the ingest of a result says nothing about the
// result. The lock and the result stay, and the next start ingests it.
// Before, the stop was read as a result that cannot be parsed: the lock was
// cleared and the result removed, and the repository was scanned again from
// the start. The result is found at start, or is the one of a scan that was
// found running and has ended.
func TestAStopInTheIngestOfAResultLeavesItForTheNextStart(t *testing.T) {
	for name, running := range map[string]bool{
		"a result found at start":                   false,
		"the result of a scan found running, ended": true,
	} {
		t.Run(name, func(t *testing.T) {
			cloneDir := t.TempDir()
			_, out := scanDirOf(t, cloneDir, 55, aScancodeReport)
			row := db.ScancodeLockedRow{RepoID: 55, OutputPath: out}
			end := func() {}
			if running {
				row.LockedPID, end = ownProcess(t)
			}
			log := &scancodeJSONLog{}
			inner := &fakeScancodeStore{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			store := &locksFound{fakeScancodeStore: inner, rows: []db.ScancodeLockedRow{row}, stopInIngest: cancel}
			w := NewScancodeWorker(store, log.logger(), ScancodeWorkerOptions{CloneDir: cloneDir})
			w.orphanPoll = 5 * time.Millisecond
			w.recoverOrphans(ctx)
			end()
			const left = "interrupted by shutdown — lock left for the next start"
			said := func() int {
				n := 0
				for _, r := range log.records(t) {
					if msg, _ := r["msg"].(string); strings.Contains(msg, left) && r["repo_id"] == float64(55) && r["level"] == "INFO" {
						n++
					}
				}
				return n
			}
			waitFor(t, "the line that says the ingest was cut off", func() bool { return said() > 0 })
			time.Sleep(20 * time.Millisecond) // a lock clear after the line would land here
			w.sweepCloneDirAtShutdown()

			if got, want := writesOf(inner), (scancodeWrites{}); !reflect.DeepEqual(got, want) {
				t.Errorf("store writes after a stop in the ingest: %+v, want none: the lock is left for the next start", got)
			}
			if !exists(out) {
				t.Errorf("the result was removed by the stop's sweep: the next start has nothing to ingest")
			}
			if got := w.locksLeftForNextStart(); !reflect.DeepEqual(got, []int64{55}) {
				t.Errorf("the locks left for the next start are %v, want repository 55", got)
			}
			if n := said(); n != 1 {
				t.Errorf("%d lines say the ingest was cut off, want one", n)
			}
			for _, r := range log.records(t) {
				if r["level"] == "WARN" || r["level"] == "ERROR" {
					t.Errorf("a stop logged at %v: %v", r["level"], r)
				}
			}
		})
	}
}

// A recovered result that the database refuses to store is a good result:
// it decoded, and only its write failed. It was read as a result that
// cannot be parsed, so its lock was cleared and the result removed, and the
// repository was scanned again from the start. The lock and the result are
// now left for the next start, and the refusal is logged with the
// repository. A result that truly does not decode is cleared as before.
func TestARecoveredResultIsKeptWhenOnlyItsWriteFailed(t *testing.T) {
	refused := errors.New("the database refused the rows")
	for name, tc := range map[string]struct {
		running   bool   // the scan was found running, and then ended
		result    string // what the scan wrote
		ingestErr error
		wantKept  bool
		want      scancodeWrites
	}{
		"found at start, the write refused":              {false, aScancodeReport, refused, true, scancodeWrites{}},
		"found running, ended, the write refused":        {true, aScancodeReport, refused, true, scancodeWrites{}},
		"found at start, not a result":                   {false, "this is not a scancode result", nil, false, scancodeWrites{Cleared: []int64{55}}},
		"found running, ended, not a result":             {true, "this is not a scancode result", nil, false, scancodeWrites{Cleared: []int64{55}}},
		"found at start, a result the store takes":       {false, aScancodeReport, nil, false, scancodeWrites{Completed: []int64{55}}},
		"found running, ended, a result the store takes": {true, aScancodeReport, nil, false, scancodeWrites{Completed: []int64{55}}},
	} {
		t.Run(name, func(t *testing.T) {
			cloneDir := t.TempDir()
			_, out := scanDirOf(t, cloneDir, 55, tc.result)
			row := db.ScancodeLockedRow{RepoID: 55, RepoOwner: "o", RepoName: "r", OutputPath: out}
			end := func() {}
			if tc.running {
				row.LockedPID, end = ownProcess(t)
			}
			log := &scancodeJSONLog{}
			inner := &fakeScancodeStore{}
			store := &locksFound{fakeScancodeStore: inner, rows: []db.ScancodeLockedRow{row}, ingestErr: tc.ingestErr}
			w := NewScancodeWorker(store, log.logger(), ScancodeWorkerOptions{CloneDir: cloneDir})
			w.orphanPoll = 5 * time.Millisecond
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			w.recoverOrphans(ctx)
			end()
			// The recovery of this row is over once it has logged what it
			// did with the result.
			outcome := func() bool {
				for _, r := range log.records(t) {
					msg, _ := r["msg"].(string)
					if r["repo_id"] == float64(55) && (strings.Contains(msg, "left for the next start") || strings.Contains(msg, "clearing lock") || strings.Contains(msg, "ingested")) {
						return true
					}
				}
				return false
			}
			waitFor(t, "the line that says what became of the result", outcome)
			time.Sleep(20 * time.Millisecond) // a write after the line would land here
			w.sweepCloneDirAtShutdown()

			if got := writesOf(inner); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("store writes: %+v, want %+v", got, tc.want)
			}
			if got := exists(out); got != tc.wantKept {
				t.Errorf("after the stop's sweep the result is there = %v, want %v", got, tc.wantKept)
			}
			var left []int64
			if tc.wantKept {
				left = []int64{55}
			}
			if got := w.locksLeftForNextStart(); !reflect.DeepEqual(got, left) && (len(got) != 0 || len(left) != 0) {
				t.Errorf("the locks left for the next start are %v, want %v", got, left)
			}
			var warned []map[string]any
			for _, r := range log.records(t) {
				if r["level"] == "WARN" && r["repo_id"] == float64(55) {
					warned = append(warned, r)
				}
			}
			if tc.ingestErr != nil {
				text := ""
				if len(warned) == 1 {
					text, _ = warned[0]["error"].(string)
				}
				if len(warned) != 1 || !strings.Contains(text, refused.Error()) {
					t.Errorf("the WARN lines are %v, want one with the repository and the refusal", warned)
				}
			} else if len(warned) != 0 {
				t.Errorf("WARN lines where no write failed: %v", warned)
			}
		})
	}
}
