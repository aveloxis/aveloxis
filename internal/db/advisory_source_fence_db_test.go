// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The fence of an enrichment source's load (Copilot's review of PR #264,
// comment 4901255341): the source lock is a session's and the apply commits
// batch by batch on other connections, so a lock lost between two batches
// let a second loader take it, apply its newer file and record its stamp,
// while the first went on writing its older batches over it. Taking the
// lock claims the source (load_generation), and every write of the load
// checks the claim in its own transaction (sourceLoadTx).

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// fenceIDPrefix begins every identifier these tests write.
const fenceIDPrefix = "CVE-2096-"

// fenceIDs is n identifiers from fenceIDPrefix, the first one from.
func fenceIDs(from, n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("%s%05d", fenceIDPrefix, from+i)
	}
	return ids
}

// fenceCleanup removes what these tests write, before and after.
func fenceCleanup(t *testing.T, store *PostgresStore) {
	t.Helper()
	del := func() {
		ctx := context.Background()
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.advisory_assertions WHERE source_id LIKE 'CVE-2096-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.advisory_scores WHERE source_id LIKE 'CVE-2096-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.cve_records WHERE cve_id LIKE 'CVE-2096-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'CVE-2096-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'CVE-2096-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE 'CVE-2096-%'`)
		for _, source := range AdvisorySources {
			cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.advisory_source_state WHERE source = $1`, source)
			cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.program_markers WHERE marker = $1`, advisorySourceHold(source))
		}
	}
	del()
	t.Cleanup(del)
}

// fenceHold takes the source's lock; the test fails when another holds it.
func fenceHold(t *testing.T, store *PostgresStore, source string) *advisorySourceLock {
	t.Helper()
	held, ok, err := store.HoldAdvisorySourceLock(context.Background(), source)
	if err != nil || !ok {
		t.Fatalf("taking the lock of source %s: held %v, %v", source, ok, err)
	}
	t.Cleanup(held.Release)
	return held.(*advisorySourceLock)
}

// fenceLockHeldInPgLocks says whether some session holds the source's lock,
// read from pg_locks: never by taking it, which would claim the source.
func fenceLockHeldInPgLocks(t *testing.T, store *PostgresStore, source string) func() bool {
	return func() bool {
		key := int64(-1)
		for i, name := range AdvisorySources {
			if name == source {
				key = advisorySourceLockBase + int64(i)
			}
		}
		var held bool
		if err := store.pool.QueryRow(context.Background(), `
			SELECT EXISTS (SELECT 1 FROM pg_locks
			               WHERE locktype = 'advisory' AND granted AND objsubid = 1
			                 AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			                 AND classid = $1::bigint::oid AND objid = $2::bigint::oid)`,
			int64(uint32(key>>32)), int64(uint32(key))).Scan(&held); err != nil {
			t.Fatal(err)
		}
		return held
	}
}

// fenceSourceIDs is what the store holds for source, sorted: its
// assertions (kev, euvd), its scores with their values (epss) or its
// records with their states (cve).
func fenceSourceIDs(t *testing.T, store *PostgresStore, source string) []string {
	t.Helper()
	var sql string
	switch source {
	case SourceEPSS:
		sql = `SELECT source_id || '=' || score::text FROM aveloxis_data.advisory_scores WHERE source_id LIKE 'CVE-2096-%' ORDER BY 1`
	case SourceCVE:
		sql = `SELECT cve_id || '=' || state FROM aveloxis_data.cve_records WHERE cve_id LIKE 'CVE-2096-%' ORDER BY 1`
	default:
		sql = `SELECT source_id FROM aveloxis_data.advisory_assertions WHERE source = '` + source + `' AND source_id LIKE 'CVE-2096-%' ORDER BY 1`
	}
	got, err := store.queryStrings(context.Background(), sql)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// fenceCase is one source's apply: what loader A applies (more than one
// batch), what the newer loader B applies, and what the store holds after
// B alone.
type fenceCase struct {
	name   string
	source string
	// seed: the identifiers need stored advisories (scores and records are
	// kept only for identifiers some advisory carries).
	seed  bool
	apply func(ctx context.Context, store *PostgresStore, held SourceLock, newer bool) error
	want  func() []string
}

// fenceCases drives each source's apply path through the store: the KEV
// and EUVD snapshots, EUVD's additions (a failed walk), the scores, the CVE
// records.
func fenceCases() []fenceCase {
	aIDs := fenceIDs(0, 2*advisoryFactBatch+advisoryFactBatch/2) // three batches
	bIDs := append(fenceIDs(advisoryFactBatch+advisoryFactBatch/2, 20), fenceIDs(90000, 5)...)
	snapshot := func(source string) fenceCase {
		return fenceCase{name: source + " snapshot", source: source,
			apply: func(ctx context.Context, store *PostgresStore, held SourceLock, newer bool) error {
				ids := aIDs
				if newer {
					ids = bIDs
				}
				_, err := store.ApplyExploitedSnapshot(ctx, held, source, ids, ClearGuard{})
				return err
			},
			want: func() []string { return slices.Sorted(slices.Values(bIDs)) }}
	}
	all := fenceIDs(0, 2*advisoryFactBatch+advisoryFactBatch/2)
	scoreOf := func(newer bool) float64 {
		if newer {
			return 0.75
		}
		return 0.25
	}
	stateOf := func(newer bool) string {
		if newer {
			return model.CVEStateRejected
		}
		return model.CVEStatePublished
	}
	return []fenceCase{
		snapshot(SourceKEV),
		snapshot(SourceEUVD),
		{name: "euvd additions", source: SourceEUVD,
			apply: func(ctx context.Context, store *PostgresStore, held SourceLock, newer bool) error {
				if newer {
					_, err := store.ApplyExploitedSnapshot(ctx, held, SourceEUVD, bIDs, ClearGuard{})
					return err
				}
				_, err := store.AddExploitedAssertions(ctx, held, SourceEUVD, aIDs)
				return err
			},
			want: func() []string { return slices.Sorted(slices.Values(bIDs)) }},
		{name: "epss scores", source: SourceEPSS, seed: true,
			apply: func(ctx context.Context, store *PostgresStore, held SourceLock, newer bool) error {
				scores := make([]model.ExploitScore, len(all))
				for i, id := range all {
					scores[i] = model.ExploitScore{SourceID: id, Score: scoreOf(newer), Percentile: 0.5}
				}
				_, err := store.ApplyExploitScores(ctx, held, scores, time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC), ClearGuard{})
				return err
			},
			want: func() []string {
				var out []string
				for _, id := range all {
					out = append(out, fmt.Sprintf("%s=%v", id, scoreOf(true)))
				}
				return out
			}},
		{name: "cve records", source: SourceCVE, seed: true,
			apply: func(ctx context.Context, store *PostgresStore, held SourceLock, newer bool) error {
				recs := make([]model.CVERecordState, len(all))
				for i, id := range all {
					recs[i] = model.CVERecordState{CVEID: id, State: stateOf(newer)}
				}
				_, err := store.ApplyCVERecords(ctx, held, recs)
				return err
			},
			want: func() []string {
				var out []string
				for _, id := range all {
					out = append(out, id+"="+stateOf(true))
				}
				return out
			}},
	}
}

func fenceSeedAdvisories(t *testing.T, store *PostgresStore) {
	t.Helper()
	ids := fenceIDs(0, 2*advisoryFactBatch+advisoryFactBatch/2)
	recs := make([]model.AdvisoryRecord, len(ids))
	for i, id := range ids {
		recs[i] = factAdvisory(id, "2026-01-01T00:00:00Z")
	}
	advUpsert(t, store, nil, recs...)
}

// A load whose source lock is lost between two batches of its apply, while
// a newer load takes the lock, applies its file and records it, writes
// nothing more: its next batch is refused (ErrSourceLoadSuperseded), and so
// are its read time, its record and its holds. What the store holds is the
// newer load's file alone, under the newer load's stamp. Without the fence
// the older load's later batches landed over the newer file, and its stamp
// stood over the mixed result until the source's file next changed.
func TestALoadThatLostItsSourceLockStopsAtItsNextBatch(t *testing.T) {
	store := openTestStore(t)
	for _, c := range fenceCases() {
		t.Run(c.name, func(t *testing.T) {
			fenceCleanup(t, store)
			if c.seed {
				fenceSeedAdvisories(t, store)
			}
			ctx := context.Background()
			older := fenceHold(t, store, c.source)
			interleaved := false
			prev := factBatchCommittedHook
			t.Cleanup(func() { factBatchCommittedHook = prev })
			factBatchCommittedHook = func(source string, n int) {
				if source != c.source || interleaved {
					return
				}
				interleaved = true
				// The older load's first batch committed. Its lock's
				// session is lost, and a newer load takes the lock, applies
				// its file and records it.
				terminateLockSession(t, store, older.lock, fenceLockHeldInPgLocks(t, store, c.source))
				newer := fenceHold(t, store, c.source)
				if newer.generation <= older.generation {
					t.Fatalf("the newer load's claim %d is not after the older one's %d", newer.generation, older.generation)
				}
				if err := c.apply(ctx, store, newer, true); err != nil {
					t.Fatalf("the newer load's apply: %v", err)
				}
				if err := store.RecordAdvisorySourceLoad(ctx, newer, c.source, "newer", 1); err != nil {
					t.Fatalf("the newer load's record: %v", err)
				}
				newer.Release()
			}
			err := c.apply(ctx, store, older, false)
			if !interleaved {
				t.Fatal("the older load's apply never committed a batch; the case does not interleave")
			}
			if !errors.Is(err, ErrSourceLoadSuperseded) {
				t.Errorf("the older load's apply after the newer load's claim: err = %v, want ErrSourceLoadSuperseded", err)
			}
			if err := store.RecordAdvisorySourceLoad(ctx, older, c.source, "older", 1); !errors.Is(err, ErrSourceLoadSuperseded) {
				t.Errorf("the older load's record: err = %v, want ErrSourceLoadSuperseded", err)
			}
			if err := store.StartAdvisorySourceHold(ctx, older, c.source); !errors.Is(err, ErrSourceLoadSuperseded) {
				t.Errorf("the older load's first-load hold: err = %v, want ErrSourceLoadSuperseded", err)
			}
			if err := store.EndAdvisorySourceHold(ctx, older, c.source); !errors.Is(err, ErrSourceLoadSuperseded) {
				t.Errorf("the older load's end of the first-load hold: err = %v, want ErrSourceLoadSuperseded", err)
			}
			if got, want := fenceSourceIDs(t, store, c.source), c.want(); !slices.Equal(got, want) {
				t.Errorf("the store holds %d rows of source %s after both loads, want the newer file's %d alone\n got: %v\nwant: %v",
					len(got), c.source, len(want), got, want)
			}
			st, err := store.GetAdvisorySourceState(ctx, c.source)
			if err != nil {
				t.Fatal(err)
			}
			if st.Stamp != "newer" {
				t.Errorf("the recorded stamp is %q, want the newer load's", st.Stamp)
			}
			var markers int
			if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_ops.program_markers WHERE marker = $1`, advisorySourceHold(c.source)).Scan(&markers); err != nil {
				t.Fatal(err)
			}
			if markers != 0 {
				t.Errorf("the superseded load started the source's first-load hold (%d markers)", markers)
			}
		})
	}
}

// One load with many batches, and every other write of a load, completes
// under its own fence: the fence never waits on the load's own lock
// session, and the claim moves the generation once per lock taken.
func TestOneLoadCompletesUnderItsFence(t *testing.T) {
	store := openTestStore(t)
	for _, c := range fenceCases() {
		t.Run(c.name, func(t *testing.T) {
			fenceCleanup(t, store)
			if c.seed {
				fenceSeedAdvisories(t, store)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			held := fenceHold(t, store, c.source)
			committed := 0
			prev := factBatchCommittedHook
			t.Cleanup(func() { factBatchCommittedHook = prev })
			factBatchCommittedHook = func(source string, _ int) {
				if source == c.source {
					committed++
				}
			}
			if err := store.StartAdvisorySourceHold(ctx, held, c.source); err != nil {
				t.Fatalf("the first-load hold under the load's own lock: %v", err)
			}
			if err := c.apply(ctx, store, held, false); err != nil {
				t.Fatalf("one load's apply under its own fence: %v", err)
			}
			if committed < 2 {
				t.Errorf("the apply committed %d batches; the case must take more than one", committed)
			}
			if err := store.RecordAdvisorySourceLoad(ctx, held, c.source, "only", 7); err != nil {
				t.Fatalf("the record under the load's own lock: %v", err)
			}
			if err := store.EndAdvisorySourceHold(ctx, held, c.source); err != nil {
				t.Fatalf("the end of the first-load hold under the load's own lock: %v", err)
			}
			if st, err := store.GetAdvisorySourceState(ctx, c.source); err != nil || st.Stamp != "only" || st.FileRows != 7 {
				t.Errorf("state after the one load = %+v (%v), want its stamp and rows", st, err)
			}
			var generation int64
			if err := store.pool.QueryRow(ctx, `SELECT load_generation FROM aveloxis_ops.advisory_source_state WHERE source = $1`, c.source).Scan(&generation); err != nil {
				t.Fatal(err)
			}
			if generation != held.generation {
				t.Errorf("load_generation = %d after one load, want its claim %d", generation, held.generation)
			}
			held.Release()
			again := fenceHold(t, store, c.source)
			if again.generation != held.generation+1 {
				t.Errorf("the next lock's claim = %d, want %d: each lock taken moves the generation on by one", again.generation, held.generation+1)
			}
		})
	}
}

// A claim waits for a write of a load that is in flight: the write holds
// the state row from its fence to its commit, so the write is ordered
// before the newer load, whose reads of the store then see it.
func TestASourceClaimWaitsForAWriteInFlight(t *testing.T) {
	store := openTestStore(t)
	fenceCleanup(t, store)
	ctx := context.Background()
	held := fenceHold(t, store, SourceKEV)
	held.Release()
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var generation int64
	if err := tx.QueryRow(ctx, sourceLoadFenceSQL, SourceKEV).Scan(&generation); err != nil {
		t.Fatal(err)
	}
	if generation != held.generation {
		t.Fatalf("the fence reads %d, want the claim %d", generation, held.generation)
	}
	claimed := make(chan int64, 1)
	go func() {
		l, ok, err := store.HoldAdvisorySourceLock(ctx, SourceKEV)
		if err != nil || !ok {
			claimed <- -1
			return
		}
		claimed <- l.(*advisorySourceLock).generation
		l.Release()
	}()
	select {
	case g := <-claimed:
		t.Fatalf("the claim returned %d while a write of the earlier load held the fence", g)
	case <-time.After(500 * time.Millisecond):
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case g := <-claimed:
		if g != held.generation+1 {
			t.Errorf("the claim after the write committed = %d, want %d", g, held.generation+1)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the claim did not return after the write committed")
	}
}

// A write refuses a lock that is not this load's own: one released, one of
// another source, one another store took. The refusals write nothing.
func TestALoadsWriteRefusesALockThatIsNotItsOwn(t *testing.T) {
	store := openTestStore(t)
	fenceCleanup(t, store)
	ctx := context.Background()
	released := fenceHold(t, store, SourceKEV)
	released.Release()
	other := fenceHold(t, store, SourceEPSS)
	foreign := &advisorySourceLock{store: &PostgresStore{}, source: SourceKEV, generation: released.generation}
	for _, c := range []struct {
		what string
		held SourceLock
	}{
		{"a released lock", released},
		{"another source's lock", other},
		{"another store's lock", foreign},
	} {
		if _, err := store.ApplyExploitedSnapshot(ctx, c.held, SourceKEV, fenceIDs(0, 3), ClearGuard{}); err == nil {
			t.Errorf("a snapshot given %s was applied", c.what)
		}
		if err := store.RecordAdvisorySourceLoad(ctx, c.held, SourceKEV, "x", 1); err == nil {
			t.Errorf("a record given %s was written", c.what)
		}
	}
	if got := fenceSourceIDs(t, store, SourceKEV); len(got) != 0 {
		t.Errorf("refused writes stored %v", got)
	}
	if st, err := store.GetAdvisorySourceState(ctx, SourceKEV); err != nil || st.Stamp != "" {
		t.Errorf("refused records stored %+v (%v)", st, err)
	}
}

// A load superseded after its last batch committed writes nothing more:
// the snapshot's read time and the held removals, written after the
// batches, are fenced like them. (Its batches came before the newer load's
// claim, so the newer load applies its file over them.)
func TestALoadSupersededAfterItsLastBatchWritesNothingMore(t *testing.T) {
	store := openTestStore(t)
	for _, c := range fenceCases() {
		if c.name != SourceKEV+" snapshot" && c.name != "epss scores" {
			continue
		}
		t.Run(c.name, func(t *testing.T) {
			fenceCleanup(t, store)
			if c.seed {
				fenceSeedAdvisories(t, store)
			}
			ctx := context.Background()
			older := fenceHold(t, store, c.source)
			last := (2*advisoryFactBatch+advisoryFactBatch/2+advisoryFactBatch-1)/advisoryFactBatch - 1
			claimed := false
			// readAt is the latest read time of the source's assertions
			// when the newer load claimed it (the snapshot's).
			readAt := func() *time.Time {
				var at *time.Time
				if err := store.pool.QueryRow(ctx, `SELECT max(read_at) FROM aveloxis_data.advisory_assertions WHERE source = $1 AND source_id LIKE 'CVE-2096-%'`, c.source).Scan(&at); err != nil {
					t.Fatal(err)
				}
				return at
			}
			var atClaim *time.Time
			prev := factBatchCommittedHook
			t.Cleanup(func() { factBatchCommittedHook = prev })
			factBatchCommittedHook = func(source string, n int) {
				if source != c.source || n != last || claimed {
					return
				}
				claimed = true
				terminateLockSession(t, store, older.lock, fenceLockHeldInPgLocks(t, store, c.source))
				fenceHold(t, store, c.source).Release()
				atClaim = readAt()
			}
			err := c.apply(ctx, store, older, false)
			if !claimed {
				t.Fatalf("the apply never committed its batch %d", last)
			}
			if !errors.Is(err, ErrSourceLoadSuperseded) {
				t.Errorf("the older load's writes after its batches, once a newer load claimed the source: err = %v, want ErrSourceLoadSuperseded", err)
			}
			if after := readAt(); (atClaim == nil) != (after == nil) || (after != nil && !after.Equal(*atClaim)) {
				t.Errorf("the superseded load stamped its read time after the newer load's claim: %v, then %v", atClaim, after)
			}
		})
	}
}

// A claim that fails takes nothing: here a shutdown cuts it off while it
// waits behind a write in flight. The take returns the error, the source's
// lock is released (another load takes it), and the release is said at
// DEBUG as the shutdown's, not as a lost lock. The cut-off claim may still
// complete on the server once the write commits (the client closed the
// connection; the backend runs its statement on): that only moves the
// generation past a value no load holds, which can supersede (fail) a load,
// never let two apply.
func TestAClaimCutOffByAShutdownReleasesTheSourceLock(t *testing.T) {
	openTestStore(t) // migrated
	logs := &syncBuffer{}
	store, err := NewPostgresStore(context.Background(), os.Getenv("AVELOXIS_TEST_DB"),
		slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	fenceCleanup(t, store)
	ctx := context.Background()
	first := fenceHold(t, store, SourceKEV)
	first.Release()
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var generation int64
	if err := tx.QueryRow(ctx, sourceLoadFenceSQL, SourceKEV).Scan(&generation); err != nil {
		t.Fatal(err)
	}
	load, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	held, ok, err := store.HoldAdvisorySourceLock(load, SourceKEV)
	if err == nil || ok || held != nil {
		t.Fatalf("a claim cut off by a shutdown: held %v, ok %v, err %v; want an error and no lock", held, ok, err)
	}
	if !errors.Is(err, context.DeadlineExceeded) && load.Err() == nil {
		t.Errorf("the take's error is not the shutdown's: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	waitSourceLockFree(t, store, SourceKEV)
	next := fenceHold(t, store, SourceKEV)
	if next.generation <= first.generation {
		t.Errorf("the next claim = %d, want it past the first load's %d", next.generation, first.generation)
	}
	out := logs.String()
	if strings.Contains(out, "level=WARN") {
		t.Errorf("the release of a claim a shutdown cut off logged a WARN:\n%s", out)
	}
	if !strings.Contains(out, "level=DEBUG") || !strings.Contains(out, "source="+SourceKEV) {
		t.Errorf("want the cut-off claim's release said at DEBUG, naming source %s:\n%s", SourceKEV, out)
	}
}
