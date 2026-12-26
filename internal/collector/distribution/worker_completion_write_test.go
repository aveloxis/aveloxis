// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package distribution

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// A completion write that fails.
//
// The scan worked and the write of what it found returned an error. The
// claim was rolled back with nothing recorded, so the repository stayed
// first in the claim order and was scanned again at every start. It is now
// recorded as a failed scan, through the store call a scan error goes
// through, unless a stop is what cut the write off.

// completionFails is a store whose completion write returns an error for
// one repository. It can end the worker's context first, as a stop that
// lands in the write does, and its failure record can fail too.
type completionFails struct {
	*fakeStore
	repoID     int64
	stop       context.CancelFunc
	failureErr error

	mu             sync.Mutex
	failureAsked   []int64
	completionSeen []int64
}

var errCompletionRefused = errors.New("the database refused the completion write")

func (s *completionFails) MarkDistributionComplete(ctx context.Context, job *db.DistributionJob,
	d []model.PackageDistribution, m []model.DistributionManifest, complete bool) error {
	if job.RepoID != s.repoID {
		return s.fakeStore.MarkDistributionComplete(ctx, job, d, m, complete)
	}
	s.mu.Lock()
	s.completionSeen = append(s.completionSeen, job.RepoID)
	s.mu.Unlock()
	if s.stop != nil {
		s.stop()
	}
	return errCompletionRefused
}

func (s *completionFails) RecordDistributionFailure(ctx context.Context, job *db.DistributionJob) error {
	s.mu.Lock()
	s.failureAsked = append(s.failureAsked, job.RepoID)
	s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err // a record on a context that has ended writes nothing
	}
	if s.failureErr != nil {
		return s.failureErr
	}
	return s.fakeStore.RecordDistributionFailure(ctx, job)
}

func (s *completionFails) asked() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.failureAsked...)
}

// levelLines returns the records at the level that name the repository.
func levelLines(recs []map[string]any, level string, repoID int64) (out []map[string]any) {
	for _, r := range recs {
		if r["level"] == level && r["repo_id"] == float64(repoID) {
			out = append(out, r)
		}
	}
	return out
}

func TestACompletionWriteThatFailsIsRecordedAsAFailedScan(t *testing.T) {
	// What a scan error asks of the store: one failure recorded for the
	// repository, and the next repository completed.
	byError := func() storeCalls {
		store := &fakeStore{queue: twoJobs()}
		w := NewWorker(WorkerOptions{Store: store, Scanner: scanFails{fakeScanner: &fakeScanner{}, repoID: 7}, Workers: 1, Logger: (&jsonLog{}).logger()})
		runUntil(t, w, func() bool { c := callsOf(store); return len(c.Completed)+len(c.Failed)+len(c.Released) >= 2 })
		return callsOf(store)
	}()
	if want := (storeCalls{Completed: []int64{8}, Failed: []int64{7}}); !reflect.DeepEqual(byError, want) {
		t.Fatalf("a scan error asked %+v of the store, want %+v: the ordinary failure path moved", byError, want)
	}

	log := &jsonLog{}
	store := &completionFails{fakeStore: &fakeStore{queue: twoJobs()}, repoID: 7}
	w := NewWorker(WorkerOptions{Store: store, Scanner: &fakeScanner{}, Workers: 1, Logger: log.logger()})
	runUntil(t, w, func() bool { c := callsOf(store.fakeStore); return len(c.Completed)+len(c.Failed)+len(c.Released) >= 2 })

	if got := callsOf(store.fakeStore); !reflect.DeepEqual(got, byError) {
		t.Errorf("a completion write that failed asked %+v of the store and a scan error %+v, want the same", got, byError)
	}
	errs := levelLines(log.records(t), "ERROR", 7)
	if len(errs) != 1 || errs[0]["msg"] != "distribution: mark complete failed — recorded as a failed scan" || errs[0]["error"] != errCompletionRefused.Error() || errs[0]["owner"] != "o" || errs[0]["repo"] != "panics" {
		t.Errorf("the ERROR lines of the completion that failed are %v, want one with the repository and the error", errs)
	}
}

// A completion write that works behaves as before: the completion, and no
// failure and no release.
func TestACompletionWriteThatWorksRecordsNoFailure(t *testing.T) {
	log := &jsonLog{}
	store := &completionFails{fakeStore: &fakeStore{queue: twoJobs()}, repoID: -1}
	w := NewWorker(WorkerOptions{Store: store, Scanner: &fakeScanner{}, Workers: 1, Logger: log.logger()})
	runUntil(t, w, func() bool { return len(callsOf(store.fakeStore).Completed) >= 2 })
	if got, want := callsOf(store.fakeStore), (storeCalls{Completed: []int64{7, 8}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store calls of two scans that completed: %+v, want %+v", got, want)
	}
	if got := store.asked(); len(got) != 0 {
		t.Errorf("a failure record was asked for %v after completions that worked", got)
	}
	for _, r := range log.records(t) {
		if r["level"] == "WARN" || r["level"] == "ERROR" {
			t.Errorf("two scans that completed logged at %v: %v", r["level"], r)
		}
	}
}

// A completion write that fails while the worker is stopping is a failed scan
// like any other. The write runs on a context of its own that a stop does not
// end, so a stop cannot be what failed it: the failure is the database's, it
// is logged at ERROR with its error, and it takes its strike. (Until review
// it was logged at INFO as "interrupted by shutdown" and released with no
// strike, on the evidence of a fake store that failed when the worker's
// context ended, which the real store does not do.)
func TestACompletionWriteThatFailsDuringAStopIsStillAFailedScan(t *testing.T) {
	log := &jsonLog{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &completionFails{fakeStore: &fakeStore{}, repoID: 7, stop: cancel}
	w := NewWorker(WorkerOptions{Store: store, Scanner: &fakeScanner{}, Workers: 1, Logger: log.logger()})

	w.processJob(ctx, &db.DistributionJob{RepoID: 7, RepoOwner: "o", RepoName: "r"})

	if ctx.Err() == nil {
		t.Fatal("the stop did not arrive during the completion write: the test proves nothing")
	}
	if got, want := callsOf(store.fakeStore), (storeCalls{Failed: []int64{7}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store calls after a completion write failed during a stop: %+v, want %+v", got, want)
	}
	recs := log.records(t)
	errs := levelLines(recs, "ERROR", 7)
	if len(errs) != 1 || errs[0]["msg"] != "distribution: mark complete failed — recorded as a failed scan" || errs[0]["error"] != errCompletionRefused.Error() {
		t.Errorf("the ERROR lines are %v, want the one that names the completion's error", errs)
	}
	for _, r := range recs {
		if msg, _ := r["msg"].(string); strings.Contains(msg, "interrupted by shutdown") {
			t.Errorf("a failed completion write was logged as a shutdown: %v", r)
		}
	}
}

// When the database cannot be reached the failure record fails too. Both
// failures are logged with the repository, nothing is recorded, the claim
// is released, and the runner goes on to the next repository.
func TestACompletionWriteAndItsFailureRecordThatBothFailAreBothLogged(t *testing.T) {
	log := &jsonLog{}
	gone := errors.New("the connection is gone")
	store := &completionFails{fakeStore: &fakeStore{queue: twoJobs()}, repoID: 7, failureErr: gone}
	w := NewWorker(WorkerOptions{Store: store, Scanner: &fakeScanner{}, Workers: 1, Logger: log.logger()})
	runUntil(t, w, func() bool { c := callsOf(store.fakeStore); return len(c.Completed)+len(c.Released) >= 2 })

	if got, want := callsOf(store.fakeStore), (storeCalls{Completed: []int64{8}, Released: []int64{7}}); !reflect.DeepEqual(got, want) {
		t.Errorf("store calls: %+v, want %+v: nothing recorded for the repository, its claim released, the next repository completed", got, want)
	}
	if got := store.asked(); !reflect.DeepEqual(got, []int64{7}) {
		t.Errorf("the failure record was asked for %v, want once for repository 7", got)
	}
	errs := levelLines(log.records(t), "ERROR", 7)
	if len(errs) != 2 || errs[0]["error"] != errCompletionRefused.Error() || errs[1]["msg"] != "distribution: record failure also failed" || errs[1]["error"] != gone.Error() {
		t.Errorf("the ERROR lines are %v, want the completion that failed and then the failure record that failed, each with the repository", errs)
	}
}

// sameRepositoryAgain is a store that gives the same repository at every
// claim, as the claim does for a repository that stays first in its order,
// and notes when each claim was asked. Its completion write fails and so
// does its failure record.
type sameRepositoryAgain struct {
	mu     sync.Mutex
	claims []time.Time
}

func (s *sameRepositoryAgain) ClaimNextDistributionRepo(context.Context, time.Duration, bool) (*db.DistributionJob, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims = append(s.claims, time.Now())
	return &db.DistributionJob{RepoID: 7, RepoOwner: "o", RepoName: "r"}, nil
}

func (s *sameRepositoryAgain) MarkDistributionComplete(context.Context, *db.DistributionJob, []model.PackageDistribution, []model.DistributionManifest, bool) error {
	return errCompletionRefused
}

func (s *sameRepositoryAgain) RecordDistributionFailure(context.Context, *db.DistributionJob) error {
	return errors.New("the connection is gone")
}

func (s *sameRepositoryAgain) ReleaseDistributionClaim(context.Context, *db.DistributionJob) error {
	return nil
}

func (s *sameRepositoryAgain) asked() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]time.Time(nil), s.claims...)
}

// A repository whose completion write and failure record both fail every
// time is claimed again no sooner than the gap between starts: the worker
// does not spin on it.
func TestAFailingCompletionIsClaimedAgainNoSoonerThanTheStartGap(t *testing.T) {
	const gap = 80 * time.Millisecond
	store := &sameRepositoryAgain{}
	w := NewWorker(WorkerOptions{Store: store, Scanner: &fakeScanner{}, Workers: 1, Logger: (&jsonLog{}).logger(), StartInterval: gap})
	runUntil(t, w, func() bool { return len(store.asked()) >= 4 })

	asked := store.asked()
	// The first claim comes at once. From the second on, a claim follows
	// the hand-over of the one before it by the gap; the claim before was
	// asked before that hand-over.
	for i := 1; i < len(asked); i++ {
		if between := asked[i].Sub(asked[i-1]); between < gap {
			t.Errorf("claim %d came %v after claim %d, want the gap of %v between starts", i+1, between, i, gap)
		}
	}
}
