// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"
)

// TestMigrationStoppedIsACancelledContextOnly: a stop is a cancelled context.
// A context whose deadline ran out is not one (its step failures are logged
// like any other), and neither is a live context.
func TestMigrationStoppedIsACancelledContextOnly(t *testing.T) {
	live := context.Background()
	cancelled, cancel := context.WithCancel(live)
	cancel()
	expired, release := context.WithDeadline(live, time.Now().Add(-time.Second))
	defer release()
	// A context derived from a cancelled one is stopped too.
	child, releaseChild := context.WithTimeout(cancelled, time.Hour)
	defer releaseChild()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want bool
	}{
		{"a live context", live, false},
		{"a cancelled context", cancelled, true},
		{"a context past its deadline", expired, false},
		{"a child of a cancelled context", child, true},
	} {
		if got := migrationStopped(tc.ctx); got != tc.want {
			t.Errorf("%s: migrationStopped = %v; want %v (its error is %v)", tc.name, got, tc.want, tc.ctx.Err())
		}
	}
}

// TestQuietOnceStoppedDropsEveryRecordAfterTheStop: the steps' handler passes
// every record until the stop and none after it, at every level, and a
// logger made from it with With or WithGroup behaves the same.
func TestQuietOnceStoppedDropsEveryRecordAfterTheStop(t *testing.T) {
	rec := &stopAtHandler{}
	stopped := false
	logger := slog.New(quietOnceStopped{Handler: rec, stopped: func() bool { return stopped }})
	with := logger.With("step", "one")
	group := logger.WithGroup("g")

	logger.Debug("d1")
	logger.Info("i1")
	logger.Warn("w1")
	logger.Error("e1")
	with.Error("with1")
	group.Warn("group1")
	if got := rec.recorded(); len(got) != 6 {
		t.Fatalf("before the stop %d of 6 records passed: %q", len(got), got)
	}

	stopped = true
	logger.Debug("d2")
	logger.Info("i2")
	logger.Warn("w2")
	logger.Error("e2")
	with.Error("with2")
	group.Warn("group2")
	if got := rec.recorded(); len(got) != 6 {
		t.Errorf("after the stop %d records passed; want none: %q", len(got)-6, got[6:])
	}
}

// TestStoppedMigrationLogsOneWarnAndReturnsTheCancellation: the end of a
// stopped migration is one WARN and an error a caller can tell from a failed
// migration.
func TestStoppedMigrationLogsOneWarnAndReturnsTheCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rec := &stopAtHandler{}
	err := stoppedMigration(ctx, slog.New(rec))
	if !errors.Is(err, context.Canceled) {
		t.Errorf("stoppedMigration returned %v; want an error that is context.Canceled", err)
	}
	if got := rec.recorded(); len(got) != 1 || got[0] != stoppedMigrationLine {
		t.Errorf("stoppedMigration logged %q; want only\n%s", got, stoppedMigrationLine)
	}
}
