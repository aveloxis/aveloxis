// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// settlerFixture: a real store, n repositories each holding the advisory
// SETL-<tag>-1 (and the last also SETL-<tag>-2), no hold.
type settlerFixture struct {
	store *db.PostgresStore
	repos []int64
	tag   string
}

func newSettlerFixture(t *testing.T, tag string, n int) *settlerFixture {
	t.Helper()
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	f := &settlerFixture{store: store, tag: tag}
	pool := store.Pool()
	clean := func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE $1`, "SETL-"+tag+"-%")
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE $1`, "SETL-"+tag+"-%")
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE $1`, "SETL-"+tag+"-%")
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = $1)`, "_avsetl"+tag)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_owner = $1`, "_avsetl"+tag)
	}
	clean()
	t.Cleanup(clean)
	// The hold, absent for the test and put back after it.
	var started time.Time
	var completed *time.Time
	had := pool.QueryRow(ctx, `SELECT started_at, completed_at FROM aveloxis_ops.program_markers WHERE marker = 'advisory_hold_initial_fill'`).Scan(&started, &completed) == nil
	if _, err := pool.Exec(ctx, `DELETE FROM aveloxis_ops.program_markers WHERE marker = 'advisory_hold_initial_fill'`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_ops.program_markers WHERE marker = 'advisory_hold_initial_fill'`)
		if had {
			_, _ = pool.Exec(c, `INSERT INTO aveloxis_ops.program_markers (marker, started_at, completed_at) VALUES ('advisory_hold_initial_fill', $1, $2)`, started, completed)
		}
	})
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("r%02d", i)
		id, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitHub, GitURL: "https://github.com/_avsetl" + tag + "/" + name, Owner: "_avsetl" + tag, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		f.repos = append(f.repos, id)
		rows := []*model.VulnerabilityRow{{VulnID: f.id(1), PackageName: "p", PackagePurl: "pkg:npm/p@1"}}
		if i == n-1 {
			rows = append(rows, &model.VulnerabilityRow{VulnID: f.id(2), PackageName: "q", PackagePurl: "pkg:npm/q@1"})
		}
		if err := store.InsertVulnerabilityBatch(ctx, id, rows); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func (f *settlerFixture) id(n int) string { return fmt.Sprintf("SETL-%s-%d", f.tag, n) }

func (f *settlerFixture) owe(t *testing.T, vulnID string) {
	t.Helper()
	if _, err := f.store.Pool().Exec(context.Background(), `INSERT INTO aveloxis_ops.advisory_owed (kind, vuln_id) VALUES ('stamp', $1)`, vulnID); err != nil {
		t.Fatal(err)
	}
}

func (f *settlerFixture) owed(t *testing.T) int {
	t.Helper()
	var n int
	if err := f.store.Pool().QueryRow(context.Background(), `SELECT count(*) FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE $1`, "SETL-"+f.tag+"-%").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (f *settlerFixture) states(t *testing.T) []string {
	t.Helper()
	out := make([]string, len(f.repos))
	for i, id := range f.repos {
		if err := f.store.Pool().QueryRow(context.Background(), `SELECT COALESCE(data_changed_at::text, '') FROM aveloxis_data.repos WHERE repo_id = $1`, id).Scan(&out[i]); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// settlerHooks wraps the real store: it counts the stamps of this test's
// repositories, can fail the n-th stamp batch, and can run something in the
// middle of a pass.
type settlerHooks struct {
	*db.PostgresStore
	mine       map[int64]bool
	stamps     map[int64]int
	batches    int
	failBatch  int
	duringPass func()
}

func (h *settlerHooks) TakeOwedAdvisoryStamps(ctx context.Context, limit int) ([]db.OwedAdvisoryStamp, error) {
	// Only this test's rows: the per-package database is shared with the
	// package's other tests.
	all, err := h.PostgresStore.TakeOwedAdvisoryStamps(ctx, 100000)
	var out []db.OwedAdvisoryStamp
	for _, o := range all {
		if len(o.VulnID) > 5 && o.VulnID[:5] == "SETL-" && len(out) < limit {
			out = append(out, o)
		}
	}
	return out, err
}

func (h *settlerHooks) StampRepoCacheStates(ctx context.Context, repoIDs []int64) error {
	h.batches++
	if h.failBatch == h.batches {
		return &net.OpError{Op: "write", Err: errors.New("the settler died here")}
	}
	if h.duringPass != nil {
		h.duringPass()
		h.duringPass = nil
	}
	for _, id := range repoIDs {
		if h.mine[id] {
			h.stamps[id]++
		}
	}
	return h.PostgresStore.StampRepoCacheStates(ctx, repoIDs)
}

func (f *settlerFixture) hooks() *settlerHooks {
	h := &settlerHooks{PostgresStore: f.store, mine: map[int64]bool{}, stamps: map[int64]int{}}
	for _, id := range f.repos {
		h.mine[id] = true
	}
	return h
}

// TestAdvisorySettlerConverges drives the settler's passes over the real
// store until nothing is owed (SR-19).
func TestAdvisorySettlerConverges(t *testing.T) {
	f := newSettlerFixture(t, "conv", 5)
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// Three rows for one advisory (three changes), one for another.
	f.owe(t, f.id(1))
	f.owe(t, f.id(1))
	f.owe(t, f.id(1))
	f.owe(t, f.id(2))
	before := f.states(t)
	time.Sleep(5 * time.Millisecond)

	// Pass 1 dies on its second batch of two repositories: the first batch
	// is stamped, and NOTHING is deleted (an advisory's holders span
	// batches; deleting with the first would lose the rest).
	h := f.hooks()
	h.failBatch = 2
	if _, _, err := advisorySettlePass(ctx, h, logger, time.Hour, 100, 2); err == nil {
		t.Fatal("the pass that died reported no error")
	}
	if got := f.owed(t); got != 4 {
		t.Fatalf("after a pass that died between batches %d rows are owed; want all 4 still there", got)
	}
	mid := f.states(t)
	if mid[0] == before[0] || mid[1] == before[1] || mid[2] != before[2] {
		t.Fatalf("after the first batch: states moved %v %v %v; want the first two stamped and the third not", mid[0] != before[0], mid[1] != before[1], mid[2] != before[2])
	}

	// Pass 2 runs to its end. While it runs, a writer owes another change:
	// that row is a different row and must survive the pass's delete.
	h = f.hooks()
	h.duringPass = func() { f.owe(t, f.id(2)) }
	more, _, err := advisorySettlePass(ctx, h, logger, time.Hour, 100, 2)
	if err != nil || more {
		t.Fatalf("pass 2: more %v, err %v", more, err)
	}
	for i, id := range f.repos {
		if h.stamps[id] != 1 {
			t.Errorf("repository %d was stamped %d times in one pass; want once (its advisory had three owed rows, and the last holds two advisories)", i, h.stamps[id])
		}
	}
	after := f.states(t)
	for i := range f.repos {
		if after[i] == before[i] {
			t.Errorf("repository %d was never stamped", i)
		}
	}
	if got := f.owed(t); got != 1 {
		t.Fatalf("after pass 2 %d rows are owed; want 1: the row written during the pass, and none of the four it took", got)
	}

	// Pass 3 settles that row: only the holder of the second advisory.
	h = f.hooks()
	if _, _, err := advisorySettlePass(ctx, h, logger, time.Hour, 100, 2); err != nil {
		t.Fatal(err)
	}
	if len(h.stamps) != 1 || h.stamps[f.repos[4]] != 1 {
		t.Errorf("pass 3 stamped %v; want only the one holder of the second advisory", h.stamps)
	}
	if got := f.owed(t); got != 0 {
		t.Fatalf("%d rows still owed after pass 3", got)
	}
	// Pass 4: nothing owed, nothing stamped.
	h = f.hooks()
	if more, _, err := advisorySettlePass(ctx, h, logger, time.Hour, 100, 2); err != nil || more || h.batches != 0 {
		t.Errorf("a pass with nothing owed: more %v, err %v, %d stamp batches", more, err, h.batches)
	}
}

// A pass that fills its take says more may be owed, and the loop then runs
// the next at once instead of resting.
func TestAdvisorySettlerRunsOnWhileMoreIsOwed(t *testing.T) {
	f := newSettlerFixture(t, "more", 2)
	for range 5 {
		f.owe(t, f.id(1))
	}
	h := f.hooks()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	more, _, err := advisorySettlePass(context.Background(), h, logger, time.Hour, 2, 100)
	if err != nil || !more || f.owed(t) != 3 {
		t.Fatalf("a pass limited to 2 rows of 5: more %v, err %v, %d left; want more, 3 left", more, err, f.owed(t))
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		// An interval of an hour: if the loop rested after a full take the
		// test would time out.
		runAdvisorySettlerWith(ctx, h, logger, time.Hour, time.Hour, 0, 2, 100, nil)
		close(done)
	}()
	deadline := time.After(20 * time.Second)
	for f.owed(t) != 0 {
		select {
		case <-deadline:
			t.Fatalf("%d rows still owed: the settler rested with more owed", f.owed(t))
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the settler did not return on shutdown")
	}
}

// collection.advisory_first_fill_hold_hours end to end (SR-10): the JSON
// value decides whether a hold started two hours ago still keeps a held
// row back.
func TestAdvisoryFirstFillHoldKnobEndToEnd(t *testing.T) {
	for _, tc := range []struct {
		name, collection string
		wantSettled      bool
	}{
		{"one hour: past its bound", `{"advisory_first_fill_hold_hours": 1}`, true},
		{"three hours: still held", `{"advisory_first_fill_hold_hours": 3}`, false},
		{"zero: no hold", `{"advisory_first_fill_hold_hours": 0}`, true},
		{"unset: a day, still held", `{}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "aveloxis.json")
			if err := os.WriteFile(path, []byte(`{"collection": `+tc.collection+`}`), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg, err := config.Load(path)
			if err != nil {
				t.Fatal(err)
			}
			f := newSettlerFixture(t, "knob", 1)
			ctx := context.Background()
			pool := f.store.Pool()
			if _, err := pool.Exec(ctx, `DELETE FROM aveloxis_ops.program_markers WHERE marker = 'advisory_drain_initial_pass'`); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `INSERT INTO aveloxis_ops.program_markers (marker, started_at) VALUES ('advisory_hold_initial_fill', NOW() - INTERVAL '2 hours')`); err != nil {
				t.Fatal(err)
			}
			if _, err := pool.Exec(ctx, `INSERT INTO aveloxis_ops.advisory_owed (kind, vuln_id, held_cause) VALUES ('stamp', $1, 'advisory_hold_initial_fill')`, f.id(1)); err != nil {
				t.Fatal(err)
			}
			h := f.hooks()
			if _, _, err := advisorySettlePass(ctx, h, slog.New(slog.NewTextHandler(io.Discard, nil)), cfg.Collection.AdvisoryFirstFillHold(), 100, 100); err != nil {
				t.Fatal(err)
			}
			if settled := f.owed(t) == 0; settled != tc.wantSettled {
				t.Errorf("the held row was settled = %v; want %v", settled, tc.wantSettled)
			}
			if (h.stamps[f.repos[0]] == 1) != tc.wantSettled {
				t.Errorf("the holder was stamped %d times; settled should be %v", h.stamps[f.repos[0]], tc.wantSettled)
			}
		})
	}
}

// collection.advisory_settle_minutes: 0 cannot be loaded (the settler
// cannot be turned off), and the loaded value is the loop's rest.
func TestAdvisorySettleMinutesKnob(t *testing.T) {
	load := func(collection string) (*config.Config, error) {
		path := filepath.Join(t.TempDir(), "aveloxis.json")
		if err := os.WriteFile(path, []byte(`{"collection": `+collection+`}`), 0o600); err != nil {
			t.Fatal(err)
		}
		return config.Load(path)
	}
	for _, bad := range []string{`{"advisory_settle_minutes": 0}`, `{"advisory_settle_minutes": -5}`, `{"advisory_settle_minutes": 1441}`, `{"advisory_first_fill_hold_hours": -1}`, `{"advisory_first_fill_hold_hours": 721}`} {
		if _, err := load(bad); err == nil {
			t.Errorf("%s was loaded; want it refused", bad)
		}
	}
	cfg, err := load(`{"advisory_settle_minutes": 7}`)
	if err != nil || cfg.Collection.AdvisorySettleInterval() != 7*time.Minute {
		t.Fatalf("7 minutes: %v, %v", cfg.Collection.AdvisorySettleInterval(), err)
	}
	if cfg, err := load(`{}`); err != nil || cfg.Collection.AdvisorySettleInterval() != 5*time.Minute || cfg.Collection.AdvisoryFirstFillHold() != 24*time.Hour {
		t.Fatalf("unset: %v", err)
	}
}
