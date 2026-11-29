// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The store half of the advisory drain, against the real database.

import (
	"context"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

func drainMarkersCleanup(t *testing.T, store *PostgresStore) {
	t.Helper()
	del := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_ops.program_markers WHERE marker IN ($1, $2)`,
			advisoryDrainPassMarker, advisoryDrainInitialMarker)
	}
	del()
	t.Cleanup(del)
}

func TestNextAdvisoriesToFillSelectsWhatHasNoCurrentRecord(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "DRN-")
	ctx := context.Background()
	mustExecRetry(ctx, t, store, `
		INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, gone_from_state, decoder_format, fetch_retry_at) VALUES
			('DRN-01', 'seeded', NULL, 0, NULL),
			('DRN-02', 'stub', NULL, 0, NOW() + INTERVAL '1 hour'),
			('DRN-03', 'full', NULL, 2, NULL),
			('DRN-04', 'full', NULL, 1, NULL),
			('DRN-05', 'upstream_gone', 'seeded', 0, NULL),
			('DRN-06', 'stub', NULL, 0, NOW() - INTERVAL '1 second'),
			('DRN-07', 'seeded', NULL, 0, NULL)`)
	ids := func(after string, format, limit int) []string {
		t.Helper()
		got, err := store.NextAdvisoriesToFill(ctx, after, format, limit)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, a := range got {
			if a.VulnID < "DRN-" || a.VulnID > "DRN-99" {
				continue // another test's rows in a shared database
			}
			s := a.VulnID
			if a.InBackoff {
				s += ":resting"
			}
			out = append(out, s)
		}
		return out
	}
	eq := func(got []string, want ...string) bool {
		if len(got) != len(want) {
			return false
		}
		for i := range got {
			if got[i] != want[i] {
				return false
			}
		}
		return true
	}
	// Decoder format 2: the full row at format 1 needs a refill, the one at
	// 2 does not; the gone row is never asked for; a retry time in the
	// future rests, one in the past does not.
	if got := ids("DRN-", 2, 100); !eq(got, "DRN-01", "DRN-02:resting", "DRN-04", "DRN-06", "DRN-07") {
		t.Errorf("format 2: %v", got)
	}
	if got := ids("DRN-", 1, 100); !eq(got, "DRN-01", "DRN-02:resting", "DRN-06", "DRN-07") {
		t.Errorf("format 1 (both full rows are current): %v", got)
	}
	// After a cursor, exclusive; and the limit.
	if got := ids("DRN-02", 2, 2); !eq(got, "DRN-04", "DRN-06") {
		t.Errorf("after DRN-02, limit 2: %v", got)
	}
}

func TestAdvisoryDrainPassMarkers(t *testing.T) {
	store := openTestStore(t)
	drainMarkersCleanup(t, store)
	ctx := context.Background()
	p, err := store.BeginOrResumeAdvisoryDrainPass(ctx)
	if err != nil || p.Cursor != "" || p.InitialPassComplete || p.Fetched != 0 {
		t.Fatalf("a first pass: %+v, %v", p, err)
	}
	if err := store.AdvanceAdvisoryDrainPass(ctx, "GHSA-m", 90, 10); err != nil {
		t.Fatal(err)
	}
	// A restart resumes the pass where it was.
	p, err = store.BeginOrResumeAdvisoryDrainPass(ctx)
	if err != nil || p.Cursor != "GHSA-m" || p.Fetched != 90 || p.Skipped != 10 || p.InitialPassComplete {
		t.Fatalf("a resumed pass: %+v, %v", p, err)
	}
	started := p.StartedAt
	initial, err := store.CompleteAdvisoryDrainPass(ctx)
	if err != nil || !initial {
		t.Fatalf("completing the first pass: initial %v, %v", initial, err)
	}
	// An advance after the pass ended moves nothing.
	if err := store.AdvanceAdvisoryDrainPass(ctx, "GHSA-z", 1, 1); err != nil {
		t.Fatal(err)
	}
	// The next pass starts at the beginning, with its own counts, and the
	// initial pass stays complete.
	time.Sleep(5 * time.Millisecond)
	p, err = store.BeginOrResumeAdvisoryDrainPass(ctx)
	if err != nil || p.Cursor != "" || p.Fetched != 0 || p.Skipped != 0 || !p.InitialPassComplete || !p.StartedAt.After(started) {
		t.Fatalf("the second pass: %+v (first started %v), %v", p, started, err)
	}
	if initial, err := store.CompleteAdvisoryDrainPass(ctx); err != nil || initial {
		t.Fatalf("completing the second pass: initial %v, %v; the initial pass is recorded once", initial, err)
	}
	var done int64
	if err := store.pool.QueryRow(ctx, `SELECT rows_done FROM aveloxis_ops.program_markers WHERE marker = $1`, advisoryDrainInitialMarker).Scan(&done); err != nil || done != 90 {
		t.Errorf("the initial pass's record: rows_done %d, %v; want the first pass's 90, unchanged by the second", done, err)
	}
}

func TestAdvisoryFetchFailureBackoff(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "DRN-")
	ctx := context.Background()
	advUpsert(t, store, nil, model.AdvisoryRecord{VulnID: "DRN-F"})
	wait := func() (failures int, hours float64) {
		t.Helper()
		if err := store.pool.QueryRow(ctx, `SELECT fetch_failures, EXTRACT(EPOCH FROM (fetch_retry_at - NOW())) / 3600.0
			FROM aveloxis_data.advisories WHERE vuln_id = 'DRN-F'`).Scan(&failures, &hours); err != nil {
			t.Fatal(err)
		}
		return failures, hours
	}
	near := func(got, want float64) bool { return got > want-0.01 && got < want+0.01 }
	for i, want := range []float64{1, 4, 9} {
		if err := store.RecordAdvisoryFetchFailure(ctx, "DRN-F"); err != nil {
			t.Fatal(err)
		}
		if n, h := wait(); n != i+1 || !near(h, want) {
			t.Errorf("after %d failures: counted %d, rests %.2f hours; want %v", i+1, n, h, want)
		}
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET fetch_failures = 500 WHERE vuln_id = 'DRN-F'`)
	if err := store.RecordAdvisoryFetchFailure(ctx, "DRN-F"); err != nil {
		t.Fatal(err)
	}
	if _, h := wait(); !near(h, AdvisoryFetchBackoffCap.Hours()) {
		t.Errorf("after many failures it rests %.2f hours; want the cap, %v", h, AdvisoryFetchBackoffCap.Hours())
	}
	// A stored record ends the backoff.
	advUpsert(t, store, nil, advFull("DRN-F", "arrived", ""))
	var failures int
	var retry *time.Time
	if err := store.pool.QueryRow(ctx, `SELECT fetch_failures, fetch_retry_at FROM aveloxis_data.advisories WHERE vuln_id = 'DRN-F'`).Scan(&failures, &retry); err != nil || failures != 0 || retry != nil {
		t.Errorf("after a stored record: failures %d, retry %v, %v", failures, retry, err)
	}
	// An identifier the store does not hold: nothing to count, no error.
	if err := store.RecordAdvisoryFetchFailure(ctx, "DRN-absent"); err != nil {
		t.Errorf("a failure for an absent advisory: %v", err)
	}
}

// upstream_gone is hard to enter and easy to leave (summary/70, 5.1).
func TestAdvisoryNotFoundNeedsTwoAnswersADayApart(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "DRN-")
	ctx := context.Background()
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, summary) VALUES ('DRN-N', 'seeded', 'kept')`)
	notFound := func() bool {
		t.Helper()
		gone, err := store.RecordAdvisoryNotFound(ctx, "DRN-N")
		if err != nil {
			t.Fatal(err)
		}
		return gone
	}
	if notFound() {
		t.Fatal("one not-found made the advisory upstream-gone")
	}
	r := advRead(t, store, "DRN-N")
	if r.state != "seeded" || r.notFound == nil {
		t.Fatalf("after the first not-found: %+v; want it remembered, state unchanged", r)
	}
	first := *r.notFound
	// It rests for a day, so the drain does not ask again within it.
	var rests bool
	if err := store.pool.QueryRow(ctx, `SELECT fetch_retry_at > NOW() + INTERVAL '23 hours' FROM aveloxis_data.advisories WHERE vuln_id = 'DRN-N'`).Scan(&rests); err != nil || !rests {
		t.Errorf("after a not-found the identifier rests a day: %v, %v", rests, err)
	}
	// A second not-found on the same day changes nothing, and does not
	// move the first one's time.
	if notFound() {
		t.Fatal("two not-founds on one day made the advisory upstream-gone")
	}
	if r := advRead(t, store, "DRN-N"); r.state != "seeded" || !r.notFound.Equal(first) {
		t.Fatalf("after a second not-found the same day: %+v (first at %v)", r, first)
	}
	// Just under a day: still not. Exactly a day or more: gone, entered
	// from 'seeded', content kept.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET not_found_at = NOW() - $1::interval + INTERVAL '1 minute' WHERE vuln_id = 'DRN-N'`, AdvisoryNotFoundConfirmAfter)
	if notFound() {
		t.Fatal("a second not-found a minute short of a day later made the advisory upstream-gone")
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET not_found_at = NOW() - $1::interval WHERE vuln_id = 'DRN-N'`, AdvisoryNotFoundConfirmAfter)
	if !notFound() {
		t.Fatal("a second not-found a day after the first did not make the advisory upstream-gone")
	}
	r = advRead(t, store, "DRN-N")
	if r.state != "upstream_gone" || r.goneFrom == nil || *r.goneFrom != "seeded" || r.summary != "kept" {
		t.Fatalf("the gone row: %+v; want upstream_gone from seeded with its content", r)
	}
	// Again while gone: the state it was entered from is not overwritten
	// with 'upstream_gone'.
	notFound()
	if r := advRead(t, store, "DRN-N"); r.goneFrom == nil || *r.goneFrom != "seeded" {
		t.Fatalf("a not-found on a gone row changed where it came from: %+v", r)
	}
	// Named by a query answer in between: the pending mark is cleared, so
	// the count of two starts again.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, not_found_at) VALUES ('DRN-P', 'stub', NOW() - INTERVAL '3 days')`)
	advUpsert(t, store, []string{"DRN-P"})
	if gone, err := store.RecordAdvisoryNotFound(ctx, "DRN-P"); err != nil || gone {
		t.Fatalf("a not-found after an answer named the identifier: gone %v, %v; the earlier not-found no longer counts", gone, err)
	}
	if gone, err := store.RecordAdvisoryNotFound(ctx, "DRN-absent"); err != nil || gone {
		t.Errorf("a not-found for an advisory the store does not hold: gone %v, %v", gone, err)
	}
}
