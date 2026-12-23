// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// The scancode worker's two best-effort writes and a stop.
//
// clearLockBestEffort and recordFailureBestEffort write on the worker's
// context while it is live, and on a bounded context of their own once it
// has ended. A stop can arrive between that check and the write: the write
// then fails on the worker's context, and that is the stop, not a failure
// of the write.

// bestEffortStore is a scancode store whose two bookkeeping writes can end
// the worker's context while they run and answer with an error of the
// test's choosing. It keeps every context a write was given.
type bestEffortStore struct {
	*fakeScancodeStore
	during   func()                          // runs inside each write, before it answers
	answer   func(ctx context.Context) error // the write's answer; nil means success
	contexts []context.Context               // the context of each write, in order
	states   []error                         // ctx.Err() of each write's context when the write began
	bounds   []time.Duration                 // time left on each write's context; 0 when it has no deadline
}

func (s *bestEffortStore) write(ctx context.Context) error {
	s.contexts = append(s.contexts, ctx)
	s.states = append(s.states, ctx.Err())
	var left time.Duration
	if deadline, ok := ctx.Deadline(); ok {
		left = time.Until(deadline)
	}
	s.bounds = append(s.bounds, left)
	if s.during != nil {
		s.during()
	}
	if s.answer != nil {
		return s.answer(ctx)
	}
	return nil
}

func (s *bestEffortStore) ClearScancodeLock(ctx context.Context, _ int64) error {
	return s.write(ctx)
}

func (s *bestEffortStore) RecordScancodeFailure(ctx context.Context, _ int64) error {
	return s.write(ctx)
}

// bestEffortWrites are the two functions under test, each with the line it
// writes when its write fails.
var bestEffortWrites = []struct {
	name string
	run  func(w *ScancodeWorker, ctx context.Context, repoID int64)
	line string
}{
	{"clearLockBestEffort", (*ScancodeWorker).clearLockBestEffort, "scancode runOne: ClearScancodeLock failed"},
	{"recordFailureBestEffort", (*ScancodeWorker).recordFailureBestEffort, "scancode runOne: RecordScancodeFailure failed"},
}

// warnOrError returns the records at WARN or ERROR.
func warnOrError(recs []map[string]any) (out []map[string]any) {
	for _, r := range recs {
		if level, _ := r["level"].(string); level == "WARN" || level == "ERROR" {
			out = append(out, r)
		}
	}
	return out
}

// A stop that arrives while the write runs on the worker's context is not a
// failure: nothing is logged at WARN or ERROR. The write is not made a
// second time: the first one's outcome is unknown (the statement may have
// committed before the cancellation reached it), and a second
// RecordScancodeFailure would count the scan's failure twice.
func TestScancodeBestEffortWriteIsSilentWhenTheStopArrivesDuringIt(t *testing.T) {
	for _, tc := range bestEffortWrites {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			log := &scancodeJSONLog{}
			store := &bestEffortStore{fakeScancodeStore: &fakeScancodeStore{}}
			store.during = stop
			store.answer = func(ctx context.Context) error {
				// As the database driver answers a statement whose context
				// ended: the context's own error, wrapped.
				return fmt.Errorf("exec: %w", ctx.Err())
			}
			w := &ScancodeWorker{store: store, logger: log.logger()}

			tc.run(w, ctx, 7)

			if len(store.contexts) != 1 {
				t.Fatalf("the write was made %d times; want once, on the worker's context", len(store.contexts))
			}
			if store.states[0] != nil {
				t.Fatalf("the write began on a context that had already ended (%v): the test did not stop it mid-write", store.states[0])
			}
			if got := warnOrError(log.records(t)); len(got) != 0 {
				t.Errorf("a stop during the write was logged as a failure: %v", got)
			}
		})
	}
}

// The same when the write's error does not say it was cancelled: the worker
// asks its context, so a stop is read however the error surfaced.
func TestScancodeBestEffortWriteAsksTheContextNotTheError(t *testing.T) {
	for _, tc := range bestEffortWrites {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithCancel(context.Background())
			defer stop()
			log := &scancodeJSONLog{}
			store := &bestEffortStore{fakeScancodeStore: &fakeScancodeStore{}}
			store.during = stop
			store.answer = func(context.Context) error { return errors.New("conn closed") }
			w := &ScancodeWorker{store: store, logger: log.logger()}

			tc.run(w, ctx, 7)

			if got := warnOrError(log.records(t)); len(got) != 0 {
				t.Errorf("a write that failed as the stop arrived was logged as a failure: %v", got)
			}
		})
	}
}

// A write that fails while the worker's context is live is a failure, and
// is logged as one, once, with the repository and the error.
func TestScancodeBestEffortWriteLogsARealFailure(t *testing.T) {
	for _, tc := range bestEffortWrites {
		t.Run(tc.name, func(t *testing.T) {
			log := &scancodeJSONLog{}
			store := &bestEffortStore{fakeScancodeStore: &fakeScancodeStore{}}
			store.answer = func(context.Context) error { return errors.New("deadlock detected") }
			w := &ScancodeWorker{store: store, logger: log.logger()}
			ctx := context.Background()

			tc.run(w, ctx, 7)

			if len(store.contexts) != 1 || store.contexts[0] != ctx {
				t.Fatalf("the write ran %d times; want once, on the worker's own context", len(store.contexts))
			}
			got := warnOrError(log.records(t))
			if len(got) != 1 {
				t.Fatalf("a failed write on a live context logged %d lines at WARN or ERROR; want one: %v", len(got), got)
			}
			if got[0]["msg"] != tc.line || got[0]["level"] != "WARN" || got[0]["repo_id"] != float64(7) || got[0]["error"] != "deadlock detected" {
				t.Errorf("the failure line is %v; want %q at WARN with repo_id 7 and the error", got[0], tc.line)
			}
		})
	}
}

// Once the stop has come the write runs on a context of its own: not ended,
// bounded by scancodeBestEffortDBTimeout. No stop can end that one, so its
// failure is a failure and is logged; its success is silent.
func TestScancodeBestEffortWriteAfterTheStopRunsOnItsOwnBoundedContext(t *testing.T) {
	for _, tc := range bestEffortWrites {
		for _, fails := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fails=%v", tc.name, fails), func(t *testing.T) {
				ctx, stop := context.WithCancel(context.Background())
				stop()
				log := &scancodeJSONLog{}
				store := &bestEffortStore{fakeScancodeStore: &fakeScancodeStore{}}
				if fails {
					store.answer = func(context.Context) error { return context.DeadlineExceeded }
				}
				w := &ScancodeWorker{store: store, logger: log.logger()}

				tc.run(w, ctx, 7)

				if len(store.contexts) != 1 {
					t.Fatalf("the write was made %d times; want once", len(store.contexts))
				}
				if store.contexts[0] == ctx || store.states[0] != nil {
					t.Fatalf("after the stop the write ran on the worker's ended context (state %v); want a live context of its own", store.states[0])
				}
				if left := store.bounds[0]; left <= 0 || left > scancodeBestEffortDBTimeout {
					t.Errorf("the write's context has %v left; want a bound of at most %v", left, scancodeBestEffortDBTimeout)
				}
				got := warnOrError(log.records(t))
				switch {
				case !fails && len(got) != 0:
					t.Errorf("a write that succeeded after the stop logged %v", got)
				case fails && (len(got) != 1 || got[0]["msg"] != tc.line || got[0]["level"] != "WARN"):
					t.Errorf("a write that failed on its own bounded context logged %v; want the one line %q at WARN", got, tc.line)
				}
			})
		}
	}
}
