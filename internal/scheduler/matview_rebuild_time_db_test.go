// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// The weekly rebuild records when it ended, and the run loop reads that
// time at its hourly check. The rebuild runs in a goroutine of its own, so
// the two touch the time at once: run with the race detector, this test
// fails when the time is read and written without synchronisation.
//
// The rebuild here is an ordinary one that a stop cuts short: it has a real
// store, and its context is cancelled, so it refreshes nothing and returns
// as a rebuild does on a stop.
//
// Gated on AVELOXIS_TEST_DB (scratch DB only).

package scheduler

import (
	"context"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
)

func TestAMatviewRebuildRecordsItsTimeWhileTheHourlyCheckReadsIt(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	if MatviewRebuildActive.Load() {
		t.Fatal("MatviewRebuildActive is set before the test: another test left it")
	}
	t.Cleanup(func() { MatviewRebuildActive.Store(false) })
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := db.NewPostgresStore(context.Background(), dsn, quiet)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	logs := &historyLog{}
	// The check reads the time only on the rebuild day, so the rebuild day
	// is the day of the moment the reader below asks about.
	asked := time.Now()
	s := New(store, nil, nil, slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo})), Config{
		Workers:    3,
		Collection: &config.CollectionConfig{MatviewRebuildSkipDMAggregates: true, MatviewRebuildDay: asked.Weekday().String()},
	})
	if !s.matviewRebuildOwed(asked) {
		t.Fatalf("no rebuild is owed at %v, a %v, on a scheduler that has rebuilt nothing and rebuilds on that day: the check below would not read the time", asked, asked.Weekday())
	}

	// The run loop's side: the hourly check, asked again and again while
	// the rebuild runs and ends.
	stop := make(chan struct{})
	var reader sync.WaitGroup
	reader.Add(1)
	go func() {
		defer reader.Done()
		for {
			select {
			case <-stop:
				return
			default:
				s.matviewRebuildOwed(asked)
			}
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // a stop: the rebuild refreshes nothing
	before := time.Now()
	s.matviewPending.Store(true)
	s.maybeStartMatviewRebuild(ctx, make(chan struct{}, 3))
	deadline := time.Now().Add(60 * time.Second)
	for s.matviewPending.Load() || MatviewRebuildActive.Load() {
		if time.Now().After(deadline) {
			close(stop)
			reader.Wait()
			t.Fatalf("the rebuild did not end in 60s (matviewPending %v, MatviewRebuildActive %v)", s.matviewPending.Load(), MatviewRebuildActive.Load())
		}
		time.Sleep(time.Millisecond)
	}
	after := time.Now()
	close(stop)
	reader.Wait()

	// An ordinary rebuild behaves as before: no panic, its time recorded,
	// so that the check does not queue another on the same day.
	recs := logs.records(t)
	if panics := recoverLines(recs); len(panics) != 0 {
		t.Fatalf("the rebuild panicked: %v", panics)
	}
	ended := s.lastMatviewRebuild()
	if ended.Before(before.Add(-time.Second)) || ended.After(after.Add(time.Second)) {
		t.Errorf("the rebuild recorded %v as its end, want a time between %v and %v", ended, before, after)
	}
	s.cfg.Collection.MatviewRebuildDay = ended.Weekday().String()
	if s.matviewRebuildOwed(ended) {
		t.Errorf("a rebuild is owed again at the moment one ended")
	}
}
