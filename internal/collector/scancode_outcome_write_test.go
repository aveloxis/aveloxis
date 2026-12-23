// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
)

// An outcome write that fails.
//
// A scan ends with one write to its repository's row: the skip stamp, the
// completion stamp, or the failure record. Each also clears the row's lock.
// When the skip stamp or the completion stamp returned an error, the worker
// logged it and went on: the row kept its lock and got no strike. A lock
// with no process recorded was cleared some minutes later and the
// repository claimed again at once; a lock with a process recorded stayed
// until the stale-lock window had passed or the worker restarted.
//
// A stamp that fails is now recorded as a failed scan, through the write
// every failed scan takes: the lock is cleared, a strike is counted and the
// backoff starts, and the tenth strike sidelines the repository. A stamp
// that a stop cut off is not a failure, as before.

// outcomeWritesFail is a scancode store whose skip stamp, completion stamp,
// timeout record and failure record can each be made to fail. The timeout
// record can end the worker's context first, as a stop that lands in it
// does.
type outcomeWritesFail struct {
	*fakeScancodeStore
	skip, complete, timeout, failure error
	stopInTimeout                    context.CancelFunc
}

func (s *outcomeWritesFail) RecordScancodeTimeout(ctx context.Context, repoID int64, sideline bool) error {
	if s.stopInTimeout != nil {
		s.stopInTimeout()
		return context.Canceled
	}
	if s.timeout != nil {
		return s.timeout
	}
	return s.fakeScancodeStore.RecordScancodeTimeout(ctx, repoID, sideline)
}

func (s *outcomeWritesFail) MarkScancodeSkipped(ctx context.Context, repoID int64, reason string) error {
	if s.skip != nil {
		return s.skip
	}
	return s.fakeScancodeStore.MarkScancodeSkipped(ctx, repoID, reason)
}

func (s *outcomeWritesFail) MarkScancodeComplete(ctx context.Context, repoID int64, version string) error {
	if s.complete != nil {
		return s.complete
	}
	return s.fakeScancodeStore.MarkScancodeComplete(ctx, repoID, version)
}

func (s *outcomeWritesFail) RecordScancodeFailure(ctx context.Context, repoID int64) error {
	if s.failure != nil {
		return s.failure
	}
	return s.fakeScancodeStore.RecordScancodeFailure(ctx, repoID)
}

var errWriteRefused = errors.New("the database refused the write")

// writesOfAFailedScan is what an ordinary failed scan asks of the store:
// the clone refuses a URL that is not a remote.
func writesOfAFailedScan(t *testing.T, repoID int64) scancodeWrites {
	t.Helper()
	store := &fakeScancodeStore{}
	w := storeTestWorker(t, store)
	if escaped := runOneContained(w, context.Background(), db.ScancodeJob{RepoID: repoID, RepoOwner: "o", RepoName: "r", RepoGit: "file:///nowhere"}); escaped != nil {
		t.Fatalf("a scan that fails panicked: %v", escaped)
	}
	got := writesOf(store)
	if want := (scancodeWrites{Failed: []int64{repoID}}); !reflect.DeepEqual(got, want) {
		t.Fatalf("a scan that fails asked %+v of the store, want %+v: the ordinary failure path moved", got, want)
	}
	return got
}

// skippedJob is a job the worker skips without a clone: its one store
// write is the skip stamp.
func skippedJob(repoID int64) db.ScancodeJob {
	return db.ScancodeJob{RepoID: repoID, RepoOwner: "o", RepoName: "generated", RepoGit: "https://example.org/o/generated", Languages: generatedContent()}
}

// scannedExecution is what executeScan returns for a scan that exited
// zero and wrote a result.
func scannedExecution(t *testing.T) *scanExecution {
	t.Helper()
	ex := failedExecution(t, nil)
	ex.outputPath = filepath.Join(t.TempDir(), "results.json")
	if err := os.WriteFile(ex.outputPath, []byte(aScancodeReport), 0o644); err != nil {
		t.Fatal(err)
	}
	return ex
}

func ingested(f *fakeScancodeStore) []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.snapshots...)
}

// warnsNaming returns the WARN records that name the repository.
func warnsNaming(recs []map[string]any, repoID int64) (out []map[string]any) {
	for _, r := range recs {
		if r["level"] == "WARN" && r["repo_id"] == float64(repoID) {
			out = append(out, r)
		}
	}
	return out
}

func TestASkipStampThatFailsIsRecordedAsAFailedScan(t *testing.T) {
	inner := &fakeScancodeStore{}
	log := &scancodeJSONLog{}
	w := NewScancodeWorker(&outcomeWritesFail{fakeScancodeStore: inner, skip: errWriteRefused}, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})
	if escaped := runOneContained(w, context.Background(), skippedJob(7)); escaped != nil {
		t.Fatalf("runOne panicked: %v", escaped)
	}

	// The same write an ordinary failed scan gets, and nothing else.
	if got, want := writesOf(inner), writesOfAFailedScan(t, 7); !reflect.DeepEqual(got, want) {
		t.Errorf("a skip stamp that failed asked %+v of the store and a scan that failed %+v, want the same: the row keeps its lock and takes no strike", got, want)
	}
	warns := warnsNaming(log.records(t), 7)
	if len(warns) != 1 || warns[0]["msg"] != "scancode runOne: MarkScancodeSkipped failed — recorded as a failed scan" || warns[0]["error"] != errWriteRefused.Error() {
		t.Errorf("the WARN lines of the skip stamp that failed are %v, want one with the repository and the error", warns)
	}
}

// A skip stamp that works behaves as before: the stamp, and nothing else.
func TestASkipStampThatWorksWritesTheStampAlone(t *testing.T) {
	inner := &fakeScancodeStore{}
	log := &scancodeJSONLog{}
	w := NewScancodeWorker(&outcomeWritesFail{fakeScancodeStore: inner}, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})
	if escaped := runOneContained(w, context.Background(), skippedJob(7)); escaped != nil {
		t.Fatalf("runOne panicked: %v", escaped)
	}
	if got, want := writesOf(inner), (scancodeWrites{Skipped: []int64{7}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes of a skip: %+v, want %+v", got, want)
	}
	if warns := warnsNaming(log.records(t), 7); len(warns) != 0 {
		t.Errorf("a skip that worked logged at WARN: %v", warns)
	}
}

// A skip stamp that a stop cut off is a release, not a failure: the lock
// is cleared and no strike is counted.
func TestASkipStampCutOffByAStopTakesNoStrike(t *testing.T) {
	inner := &fakeScancodeStore{}
	log := &scancodeJSONLog{}
	w := NewScancodeWorker(&outcomeWritesFail{fakeScancodeStore: inner, skip: context.Canceled}, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if escaped := runOneContained(w, ctx, skippedJob(7)); escaped != nil {
		t.Fatalf("runOne panicked: %v", escaped)
	}
	if got, want := writesOf(inner), (scancodeWrites{Cleared: []int64{7}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes of a skip stamp cut off by a stop: %+v, want %+v", got, want)
	}
	for _, r := range log.records(t) {
		if r["level"] == "WARN" || r["level"] == "ERROR" {
			t.Errorf("a stop logged at %v: %v", r["level"], r)
		}
	}
}

func TestACompletionStampThatFailsIsRecordedAsAFailedScan(t *testing.T) {
	inner := &fakeScancodeStore{}
	log := &scancodeJSONLog{}
	w := NewScancodeWorker(&outcomeWritesFail{fakeScancodeStore: inner, complete: errWriteRefused}, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})
	w.finishScan(context.Background(), db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r"}, scannedExecution(t))

	// The scan's result was ingested, and stays ingested: the failure
	// record touches the repository's row only.
	if got := ingested(inner); !reflect.DeepEqual(got, []int64{7}) {
		t.Fatalf("the scan's result was ingested for %v, want repository 7", got)
	}
	if got, want := writesOf(inner), writesOfAFailedScan(t, 7); !reflect.DeepEqual(got, want) {
		t.Errorf("a completion stamp that failed asked %+v of the store and a scan that failed %+v, want the same: the row keeps its lock, with the process of the scan that ended, and takes no strike", got, want)
	}
	warns := warnsNaming(log.records(t), 7)
	if len(warns) != 1 || warns[0]["msg"] != "scancode runOne: MarkScancodeComplete failed — the scan is ingested; recorded as a failed scan" || warns[0]["error"] != errWriteRefused.Error() {
		t.Errorf("the WARN lines of the completion stamp that failed are %v, want one with the repository and the error", warns)
	}
}

// A completion stamp that works behaves as before: the ingest and the
// stamp, and nothing else.
func TestACompletionStampThatWorksWritesTheStampAlone(t *testing.T) {
	inner := &fakeScancodeStore{}
	log := &scancodeJSONLog{}
	w := NewScancodeWorker(&outcomeWritesFail{fakeScancodeStore: inner}, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})
	w.finishScan(context.Background(), db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r"}, scannedExecution(t))
	if got := ingested(inner); !reflect.DeepEqual(got, []int64{7}) {
		t.Fatalf("the scan's result was ingested for %v, want repository 7", got)
	}
	if got, want := writesOf(inner), (scancodeWrites{Completed: []int64{7}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes of a completed scan: %+v, want %+v", got, want)
	}
	if warns := warnsNaming(log.records(t), 7); len(warns) != 0 {
		t.Errorf("a scan that completed logged at WARN: %v", warns)
	}
}

// stampCutOffByAStop is a scancode store whose completion stamp fails
// while the worker's context is live at the call and ended when it
// returns, as a stop that lands in the stamp does. The stamp asked again
// on another context works or fails as set.
type stampCutOffByAStop struct {
	*fakeScancodeStore
	stop       context.CancelFunc
	retryFails bool
	asked      int
}

func (s *stampCutOffByAStop) MarkScancodeComplete(ctx context.Context, repoID int64, version string) error {
	s.asked++
	if s.asked == 1 {
		s.stop()
		return context.Canceled
	}
	if s.retryFails {
		return errWriteRefused
	}
	return s.fakeScancodeStore.MarkScancodeComplete(ctx, repoID, version)
}

// A completion stamp that a stop cut off is asked once more and is not a
// failure either way: stamped, or released with the lock cleared. No strike
// is counted.
func TestACompletionStampCutOffByAStopTakesNoStrike(t *testing.T) {
	for name, tc := range map[string]struct {
		retryFails bool
		want       scancodeWrites
	}{
		"the stamp asked again works": {false, scancodeWrites{Completed: []int64{7}}},
		"the stamp asked again fails": {true, scancodeWrites{Cleared: []int64{7}}},
	} {
		t.Run(name, func(t *testing.T) {
			inner := &fakeScancodeStore{}
			log := &scancodeJSONLog{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			store := &stampCutOffByAStop{fakeScancodeStore: inner, stop: cancel, retryFails: tc.retryFails}
			w := NewScancodeWorker(store, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})
			w.finishScan(ctx, db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r"}, scannedExecution(t))
			if store.asked != 2 {
				t.Errorf("the completion stamp was asked %d times, want twice", store.asked)
			}
			if got := writesOf(inner); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("store writes of a completion stamp cut off by a stop: %+v, want %+v", got, tc.want)
			}
			for _, r := range log.records(t) {
				if r["level"] == "WARN" || r["level"] == "ERROR" {
					t.Errorf("a stop logged at %v: %v", r["level"], r)
				}
			}
		})
	}
}

// When the database cannot be reached the failure record fails too.
// Nothing is recorded, both failures are logged with the repository, and
// the scan ends: the row keeps its lock, which the worker's own check of
// locks with no process clears after some minutes, and which the next
// start's recovery clears otherwise.
func TestAnOutcomeWriteAndItsFailureRecordThatBothFailAreBothLogged(t *testing.T) {
	for name, run := range map[string]func(w *ScancodeWorker, t *testing.T){
		"the skip stamp": func(w *ScancodeWorker, t *testing.T) {
			if escaped := runOneContained(w, context.Background(), skippedJob(7)); escaped != nil {
				t.Fatalf("runOne panicked: %v", escaped)
			}
		},
		"the completion stamp": func(w *ScancodeWorker, t *testing.T) {
			w.finishScan(context.Background(), db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r"}, scannedExecution(t))
		},
		"the timeout record": func(w *ScancodeWorker, t *testing.T) {
			w.finishScan(context.Background(), db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r"}, timedOutExecution(t))
		},
	} {
		t.Run(name, func(t *testing.T) {
			inner := &fakeScancodeStore{}
			log := &scancodeJSONLog{}
			store := &outcomeWritesFail{fakeScancodeStore: inner, skip: errWriteRefused, complete: errWriteRefused, timeout: errWriteRefused, failure: errWriteRefused}
			w := NewScancodeWorker(store, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})
			run(w, t)
			if got, want := writesOf(inner), (scancodeWrites{}); !reflect.DeepEqual(got, want) {
				t.Errorf("store writes with every outcome write refused: %+v, want none", got)
			}
			// The last two WARN lines of the repository. (A scan that timed
			// out has one before them, for the subprocess that was killed.)
			warns := warnsNaming(log.records(t), 7)
			if len(warns) < 2 {
				t.Fatalf("the WARN lines are %v, want the write that failed and then the failure record that failed, each with the repository", warns)
			}
			write, record := warns[len(warns)-2], warns[len(warns)-1]
			if msg, _ := write["msg"].(string); !strings.HasSuffix(msg, "recorded as a failed scan") || write["error"] != errWriteRefused.Error() ||
				record["msg"] != "scancode runOne: RecordScancodeFailure failed" || record["error"] != errWriteRefused.Error() {
				t.Errorf("the last two WARN lines are %v and %v, want the write that failed and then the failure record that failed, each with its error", write, record)
			}
		})
	}
}

// timedOutExecution is what executeScan returns for a scan the wall-clock
// timeout killed: a process ended by SIGKILL, and no result.
func timedOutExecution(t *testing.T) *scanExecution {
	t.Helper()
	return failedExecution(t, sigkilledExitError(t))
}

// The record of a scan that timed out is its outcome write too. When it
// failed, the row kept its lock, with the process of the scan the timeout
// had killed, and the timeout was not counted. It is now recorded as a
// failed scan, as a stamp that fails is.
func TestATimeoutRecordThatFailsIsRecordedAsAFailedScan(t *testing.T) {
	inner := &fakeScancodeStore{}
	log := &scancodeJSONLog{}
	w := NewScancodeWorker(&outcomeWritesFail{fakeScancodeStore: inner, timeout: errWriteRefused}, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})
	w.finishScan(context.Background(), db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r"}, timedOutExecution(t))

	if got, want := writesOf(inner), writesOfAFailedScan(t, 7); !reflect.DeepEqual(got, want) {
		t.Errorf("a timeout record that failed asked %+v of the store and a scan that failed %+v, want the same: the row keeps its lock and takes no strike", got, want)
	}
	var said []map[string]any
	for _, r := range warnsNaming(log.records(t), 7) {
		if r["msg"] == "scancode runOne: RecordScancodeTimeout failed — recorded as a failed scan" && r["error"] == errWriteRefused.Error() {
			said = append(said, r)
		}
	}
	if len(said) != 1 {
		t.Errorf("%d WARN lines say the timeout record failed, with the repository and the error; want one. The WARN lines: %v", len(said), warnsNaming(log.records(t), 7))
	}
}

// A timeout record that works behaves as before: the timeout is counted,
// and no strike.
func TestATimeoutRecordThatWorksCountsTheTimeoutAlone(t *testing.T) {
	inner := &fakeScancodeStore{}
	w := NewScancodeWorker(&outcomeWritesFail{fakeScancodeStore: inner}, gateTestLogger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})
	w.finishScan(context.Background(), db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r"}, timedOutExecution(t))
	if got, want := writesOf(inner), (scancodeWrites{TimedOut: []int64{7}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes of a scan that timed out: %+v, want %+v", got, want)
	}
}

// A timeout record that a stop cut off is a release: the lock is cleared,
// and neither a strike nor the timeout is counted.
func TestATimeoutRecordCutOffByAStopTakesNoStrike(t *testing.T) {
	inner := &fakeScancodeStore{}
	log := &scancodeJSONLog{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	w := NewScancodeWorker(&outcomeWritesFail{fakeScancodeStore: inner, stopInTimeout: cancel}, log.logger(), ScancodeWorkerOptions{CloneDir: t.TempDir()})
	w.finishScan(ctx, db.ScancodeJob{RepoID: 7, RepoOwner: "o", RepoName: "r"}, timedOutExecution(t))
	if got, want := writesOf(inner), (scancodeWrites{Cleared: []int64{7}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store writes of a timeout record cut off by a stop: %+v, want %+v", got, want)
	}
	for _, r := range log.records(t) {
		if r["level"] == "ERROR" || (r["level"] == "WARN" && r["msg"] != "scancode runOne: scancode subprocess failed") {
			t.Errorf("a stop logged at %v: %v", r["level"], r)
		}
	}
}
