// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"
)

// stopAtHandler records every log record as "LEVEL message key=value ...",
// and calls stop when it has seen the trigger message a given number of
// times: a stop that lands at a known place in the migration, whatever the
// speed of the machine.
type stopAtHandler struct {
	mu      sync.Mutex
	lines   []string
	trigger string
	after   int
	seen    int
	stop    func()
	// stoppedAt is how many lines had been recorded when stop was called.
	stoppedAt int
}

func (h *stopAtHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *stopAtHandler) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s", r.Level, r.Message)
	r.Attrs(func(a slog.Attr) bool {
		fmt.Fprintf(&b, " %s=%v", a.Key, a.Value)
		return true
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lines = append(h.lines, b.String())
	if h.trigger != "" && strings.Contains(r.Message, h.trigger) {
		h.seen++
		if h.seen == h.after {
			h.stoppedAt = len(h.lines)
			h.stop()
		}
	}
	return nil
}

func (h *stopAtHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *stopAtHandler) WithGroup(string) slog.Handler      { return h }

// recorded returns a copy of the lines recorded so far.
func (h *stopAtHandler) recorded() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.lines...)
}

// linesAt returns the recorded lines of one level.
func (h *stopAtHandler) linesAt(level slog.Level) []string {
	var out []string
	for _, l := range h.recorded() {
		if strings.HasPrefix(l, level.String()+" ") {
			out = append(out, l)
		}
	}
	return out
}

// stoppedMigrationLine is the one line a stopped migration logs, as the
// handler above records it. The upgrade guide quotes its first clause. The
// advice is the one every message about a schema behind the binary gives
// (DeployStepsAdvice).
const stoppedMigrationLine = "WARN schema migration stopped before it finished; the next migration runs every step again (each is safe to repeat): run " +
	"the steps `aveloxis deploy-checklist --pending` prints, with the migrate its last line names (`aveloxis migrate --skip-views` if it prints none)" +
	". The schema is stamped with this version only when a migration finishes"

// TestAStoppedMigrationSaysSoOnceAndDoesNotStamp (AVELOXIS_TEST_DB): a
// migration whose context is cancelled part-way (a stop of a serve that is
// migrating at its start) is a stop, not a failure of every step that had
// not run yet. It returns the cancellation,
// logs one line that says it was stopped and did not finish, logs nothing
// else after the stop and nothing at ERROR, and leaves the schema stamp as it
// was.
//
// Before, each remaining step logged its own failure on the cancelled
// context: 429 lines at ERROR and 40 at WARN for a stop at this place, and
// then "schema migrations completed with errors — aveloxis serve will refuse
// to start until these are resolved".
//
// The stop lands at the third step the ledger skips: after the base schema,
// with nearly every step still ahead.
func TestAStoppedMigrationSaysSoOnceAndDoesNotStamp(t *testing.T) {
	store, bg := v0251Connect(t)
	t.Cleanup(store.Close)

	readStamp := func() (version string, at time.Time) {
		t.Helper()
		if err := store.pool.QueryRow(bg, `SELECT schema_version, migrated_at FROM aveloxis_ops.schema_meta WHERE id`).Scan(&version, &at); err != nil {
			t.Fatalf("read the schema stamp: %v", err)
		}
		return version, at
	}
	versionBefore, atBefore := readStamp()

	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	h := &stopAtHandler{trigger: "migration step already completed (ledger)", after: 3, stop: cancel}
	err := RunMigrations(ctx, store, slog.New(h))

	if h.seen < h.after {
		t.Fatalf("the migration never reached its third ledgered step (%d seen), so it was not stopped part-way: %v", h.seen, err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("a stopped migration returned %v; want an error that is context.Canceled", err)
	}
	if err != nil && (!strings.Contains(err.Error(), "stopped before it finished") || strings.Contains(err.Error(), "error(s)") || strings.Contains(err.Error(), "\n")) {
		t.Errorf("a stopped migration must return one line that says it was stopped, not a list of step failures:\n%.600s", err)
	}
	lines := h.recorded()
	if errs := h.linesAt(slog.LevelError); len(errs) > 0 {
		t.Errorf("a stopped migration logged %d lines at ERROR; want none. The first:\n%.300s", len(errs), errs[0])
	}
	// After the stop: the one line, and nothing from the steps that had not
	// run.
	if after := lines[h.stoppedAt:]; len(after) != 1 || after[0] != stoppedMigrationLine {
		t.Errorf("after the stop the migration logged %d lines; want only\n%s\nThe first three:\n%s",
			len(after), stoppedMigrationLine, strings.Join(after[:min(3, len(after))], "\n"))
	}
	// What a stop is not: a finished run, failed or complete.
	for _, l := range lines {
		for _, wrong := range []string{"completed with errors", "refuse to start", "until these are resolved", "schema migrations complete"} {
			if strings.Contains(l, wrong) {
				t.Errorf("a stopped migration logged the verdict of a finished run: %.200s", l)
			}
		}
	}
	// Before the stop nothing was withheld: the run's first line is there.
	if len(lines) == 0 || lines[0] != "INFO running schema migrations" {
		t.Errorf("the lines before the stop are not all there; the first is %.200q", lines[:min(1, len(lines))])
	}

	versionAfter, atAfter := readStamp()
	if versionAfter != versionBefore || !atAfter.Equal(atBefore) {
		t.Errorf("the stopped migration stamped the schema: %s at %s, was %s at %s", versionAfter, atAfter, versionBefore, atBefore)
	}

	// The same database, not stopped: the migration finishes, says so and
	// stamps.
	done := &stopAtHandler{}
	if err := RunMigrations(bg, store, slog.New(done)); err != nil {
		t.Fatalf("the migration after the stopped one failed: %v", err)
	}
	if _, atDone := readStamp(); !atDone.After(atBefore) {
		t.Errorf("the finished migration did not stamp the schema (stamp still %s)", atBefore)
	}
	if errs := done.linesAt(slog.LevelError); len(errs) > 0 {
		t.Errorf("the finished migration logged at ERROR: %q", errs)
	}
	if all := done.recorded(); len(all) == 0 || !strings.HasPrefix(all[len(all)-1], "INFO schema migrations complete") {
		t.Errorf("the finished migration's last line is %.200q; want \"schema migrations complete\"", all[max(0, len(all)-1):])
	}
}
