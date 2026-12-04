// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// failingSettlerStore fails every pass at its first statement and counts
// the passes.
type failingSettlerStore struct {
	mu     sync.Mutex
	passes int
}

func (f *failingSettlerStore) EndAdvisoryFirstFillHold(context.Context, time.Duration) (bool, time.Duration, bool, error) {
	f.mu.Lock()
	f.passes++
	f.mu.Unlock()
	return false, 0, false, errors.New("the database is away")
}

func (f *failingSettlerStore) TakeOwedAdvisoryStamps(context.Context, int) ([]db.OwedAdvisoryStamp, error) {
	return nil, nil
}

func (f *failingSettlerStore) AdvisoryHolderRepos(context.Context, []string, int64, int) ([]int64, error) {
	return nil, nil
}

func (f *failingSettlerStore) StampRepoCacheStates(context.Context, []int64) error { return nil }

func (f *failingSettlerStore) DeleteOwedAdvisoryRows(context.Context, []int64) error { return nil }

func (f *failingSettlerStore) DeleteAgedRelinkWork(context.Context, time.Duration) (int64, int64, error) {
	return 0, 0, nil
}

func (f *failingSettlerStore) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.passes
}

// SR-10, end to end (C-I3, round 1 of the chunk-2 review):
// collection.advisory_settle_minutes, from aveloxis.json to the settler's
// rest. The value is loaded from a file, handed to the settler the way Run
// hands it (the wiring is pinned below), and the settler, after a pass
// that fails, reports the rest it takes and takes it: no second pass comes
// at once. The request ticker of the supply-chain refreshes is built from
// the same accessor.
func TestAdvisorySettleMinutesReachesTheSettlersRest(t *testing.T) {
	for _, tc := range []struct {
		collection string
		rest       time.Duration
	}{
		{`{"advisory_settle_minutes": 7}`, 7 * time.Minute},
		{`{}`, config.DefaultAdvisorySettleMinutes * time.Minute},
	} {
		path := filepath.Join(t.TempDir(), "aveloxis.json")
		if err := os.WriteFile(path, []byte(`{"collection": `+tc.collection+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg, err := config.Load(path)
		if err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		var mu sync.Mutex
		logger := slog.New(slog.NewTextHandler(&lockedWriter{w: &buf, mu: &mu}, nil))
		store := &failingSettlerStore{}
		ctx, cancel := context.WithCancel(context.Background())
		stopped := make(chan struct{})
		// Run's call, with Run's arguments for the interval and the bound.
		go func() {
			defer close(stopped)
			runAdvisorySettler(ctx, store, logger, cfg.Collection.AdvisorySettleInterval(), cfg.Collection.AdvisoryFirstFillHold(), 0, nil)
		}()
		deadline := time.Now().Add(5 * time.Second)
		for store.count() == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		// Long enough for a loop that does not rest to pass many times.
		time.Sleep(300 * time.Millisecond)
		cancel()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Fatal("the settler did not stop at the shutdown during its rest")
		}
		if n := store.count(); n != 1 {
			t.Errorf("%s: %d passes in 300 ms; want 1, then the rest", tc.collection, n)
		}
		mu.Lock()
		logged := buf.String()
		mu.Unlock()
		if want := "rest=" + tc.rest.String(); !strings.Contains(logged, want) {
			t.Errorf("%s: the settler's line does not carry %s:\n%s", tc.collection, want, logged)
		}

		// The rest it takes is the one it reports (V2-2, round 2 of the
		// chunk-2 review: a loop that waited a fixed ten minutes passed the
		// checks above). The loop is handed a rest that records what it was
		// asked for and never ends; the production rest is pinned below.
		if got := restsAskedFor(t, store, logger, cfg.Collection.AdvisorySettleInterval(), cfg.Collection.AdvisoryFirstFillHold()); len(got) != 1 || got[0] != tc.rest {
			t.Errorf("%s: the settler asked to rest %v; want [%v]", tc.collection, got, tc.rest)
		}
	}

	// runAdvisorySettler hands its interval to the loop, which rests with
	// time.After.
	for sig, want := range map[string]string{
		"func runAdvisorySettler(":     "runAdvisorySettlerWith(ctx, store, logger, interval, holdBound, relinkAge, advisorySettleTake, advisorySettleRepoBatch, settled)",
		"func runAdvisorySettlerWith(": "advisorySettleLoop(ctx, store, logger, interval, holdBound, relinkAge, take, repoBatch, time.After, settled)",
	} {
		body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/scheduler", sig))
		if !srctest.ContainsNormalized(body, want) {
			t.Errorf("%s no longer contains %q: the rest's path from the knob moved; follow it here", sig, want)
		}
	}

	// Run hands the loaded value to the settler and to the request ticker,
	// and to nothing else in between.
	run := srctest.StripGoComments(srctest.PackageFunc(t, "internal/scheduler", "func (s *Scheduler) Run("))
	for _, want := range []string{
		"settleEvery, holdBound := s.cfg.Collection.AdvisorySettleInterval(), s.cfg.Collection.AdvisoryFirstFillHold()",
		"runAdvisorySettler(ctx, s.store, s.logger, settleEvery, holdBound,",
		"time.NewTicker(s.cfg.Collection.AdvisorySettleInterval())",
	} {
		if !srctest.ContainsNormalized(run, want) {
			t.Errorf("Run no longer contains %q: the knob's path to the settler moved; follow it here", want)
		}
	}
}

// restsAskedFor runs the settler's loop over a store whose every pass
// fails, with a rest that records each duration it is asked for and never
// ends, and returns the durations once the loop has asked for one.
func restsAskedFor(t *testing.T, store advisorySettlerStore, logger *slog.Logger, interval, holdBound time.Duration) []time.Duration {
	t.Helper()
	var mu sync.Mutex
	var asked []time.Duration
	rest := func(d time.Duration) <-chan time.Time {
		mu.Lock()
		asked = append(asked, d)
		mu.Unlock()
		return make(chan time.Time) // never ends: the loop leaves at the shutdown
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		advisorySettleLoop(ctx, store, logger, interval, holdBound, 0, advisorySettleTake, advisorySettleRepoBatch, rest, nil)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		n := len(asked)
		mu.Unlock()
		if n > 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the settler did not stop at the shutdown during its rest")
	}
	mu.Lock()
	defer mu.Unlock()
	return append([]time.Duration(nil), asked...)
}
