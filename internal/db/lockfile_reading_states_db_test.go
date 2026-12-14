// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest/sqlscan"
	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

// THE STATE TABLE of the lockfile reading (0.29.215, review round 8).
//
// What is stored before a reading is recorded:
//
//	record   no coverage record | a record with neither column | with the
//	         date (D1) | with a reason (R0) | with both
//	rows     lockfile rows stored for the repository (their snapshot dated
//	         D0, earlier than D1), or none
//
// The reading recorded:
//
//	CL  completed, the clone has lockfiles
//	CN  completed, the clone has none
//	NP  not completed (reason R), the clone is KNOWN to hold a lockfile
//	NU  not completed (reason R), nothing known of what the clone holds
//
// The columns after, and what a page says:
//
//	CL  date = now, reason cleared                              no caution
//	CN  date cleared, reason cleared                            no caution
//	NP  date kept, reason = R
//	NU  date kept, reason = R when rows are stored, or the record had a date
//	    or a reason; otherwise nothing is claimed (the repository may have
//	    no lockfile)
//
//	and for NP / NU with a reason: rows stored    -> "Lockfiles last read
//	    <date>; ..." with the record's date when it has one, else the stored
//	    snapshot's (D0: rows from before the column existed);
//	    no rows stored -> "Lockfiles could not be read ...", whatever date
//	    the record holds (the lockfiles read then are gone).
//
// Every cell is one row of lockfileReadingCells, driven through the real
// store and vulnclass.
var (
	lockfileStateD0 = time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	lockfileStateD1 = time.Date(2026, 11, 2, 23, 30, 0, 0, time.UTC)
)

const (
	lockfileStateR0 = model.InventoryAttemptReadCPULimit
	lockfileStateR  = model.InventoryAttemptReadMemoryLimit
)

type lockfileReadingCell struct {
	record string // "none", "empty", "date", "reason", "both"
	rows   bool
	input  string // "CL", "CN", "NP", "NU"
	// After: the date column ("", "now", "D1"), the reason column ("", "R"),
	// and the caution ("", "behind D0", "behind D1", "never").
	date, reason, caution string
}

var lockfileReadingCells = []lockfileReadingCell{
	// Completed with lockfiles: read now, nothing to say.
	{"none", false, "CL", "now", "", ""}, {"none", true, "CL", "now", "", ""},
	{"empty", false, "CL", "now", "", ""}, {"empty", true, "CL", "now", "", ""},
	{"date", false, "CL", "now", "", ""}, {"date", true, "CL", "now", "", ""},
	{"reason", false, "CL", "now", "", ""}, {"reason", true, "CL", "now", "", ""},
	{"both", false, "CL", "now", "", ""}, {"both", true, "CL", "now", "", ""},
	// Completed with none: both cleared.
	{"none", false, "CN", "", "", ""}, {"none", true, "CN", "", "", ""},
	{"empty", false, "CN", "", "", ""}, {"empty", true, "CN", "", "", ""},
	{"date", false, "CN", "", "", ""}, {"date", true, "CN", "", "", ""},
	{"reason", false, "CN", "", "", ""}, {"reason", true, "CN", "", "", ""},
	{"both", false, "CN", "", "", ""}, {"both", true, "CN", "", "", ""},
	// Not completed, lockfiles known present: always claimed.
	{"none", false, "NP", "", "R", "never"}, {"none", true, "NP", "", "R", "behind D0"},
	{"empty", false, "NP", "", "R", "never"}, {"empty", true, "NP", "", "R", "behind D0"},
	{"date", false, "NP", "D1", "R", "never"}, {"date", true, "NP", "D1", "R", "behind D1"},
	{"reason", false, "NP", "", "R", "never"}, {"reason", true, "NP", "", "R", "behind D0"},
	{"both", false, "NP", "D1", "R", "never"}, {"both", true, "NP", "D1", "R", "behind D1"},
	// Not completed, nothing known: claimed when there is something stored
	// or recorded to be behind on.
	{"none", false, "NU", "", "", ""}, {"none", true, "NU", "", "R", "behind D0"},
	{"empty", false, "NU", "", "", ""}, {"empty", true, "NU", "", "R", "behind D0"},
	{"date", false, "NU", "D1", "R", "never"}, {"date", true, "NU", "D1", "R", "behind D1"},
	{"reason", false, "NU", "", "R", "never"}, {"reason", true, "NU", "", "R", "behind D0"},
	{"both", false, "NU", "D1", "R", "never"}, {"both", true, "NU", "D1", "R", "behind D1"},
}

func TestTheLockfileReadingStateTable(t *testing.T) {
	if len(lockfileReadingCells) != 5*2*4 {
		t.Fatalf("%d cells; the table is 5 records x 2 x 4 readings", len(lockfileReadingCells))
	}
	store := openTestStore(t)
	ctx := context.Background()
	repoID := seedLibyearRotationRepo(t, store, ctx, "lockfile-state-table")
	clear := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`, repoID)
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID)
	}
	t.Cleanup(clear)
	inputs := map[string]model.LockfileReading{
		"CL": {Completed: true, Lockfiles: true},
		"CN": {Completed: true},
		"NP": {NotCompleted: lockfileStateR, Lockfiles: true},
		"NU": {NotCompleted: lockfileStateR},
	}
	reasonWords := vulnclass.LockfileUnreadReasonWording(lockfileStateR)
	cautions := map[string]string{
		"":          "",
		"behind D0": "Lockfiles last read 2026-10-01; the latest read did not finish (" + reasonWords + "). Versions and transitive dependencies may be out of date.",
		"behind D1": "Lockfiles last read 2026-11-02; the latest read did not finish (" + reasonWords + "). Versions and transitive dependencies may be out of date.",
		"never":     "Lockfiles could not be read (" + reasonWords + "). Transitive dependencies are not checked.",
	}
	seen := map[string]bool{}
	for _, c := range lockfileReadingCells {
		name := fmt.Sprintf("%s/rows=%v/%s", c.record, c.rows, c.input)
		if seen[name] {
			t.Fatalf("cell %s is in the table twice", name)
		}
		seen[name] = true
		t.Run(name, func(t *testing.T) {
			clear()
			switch c.record {
			case "none":
			case "empty":
				mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_dependency_coverage (repo_id) VALUES ($1)`, repoID)
			case "date":
				mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_dependency_coverage (repo_id, lockfiles_read_at) VALUES ($1, $2)`, repoID, lockfileStateD1)
			case "reason":
				mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_dependency_coverage (repo_id, lockfiles_unread_reason) VALUES ($1, $2)`, repoID, lockfileStateR0)
			case "both":
				mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_dependency_coverage (repo_id, lockfiles_read_at, lockfiles_unread_reason) VALUES ($1, $2, $3)`, repoID, lockfileStateD1, lockfileStateR0)
			default:
				t.Fatalf("record state %q", c.record)
			}
			if c.rows {
				// Two lockfiles of one snapshot; the later date is the
				// snapshot's.
				mustExecRetry(ctx, t, store, `
					INSERT INTO aveloxis_data.repo_lockfiles (repo_id, ecosystem, lockfile_path, lockfile_kind, data_collection_date)
					VALUES ($1, 'npm', 'package-lock.json', 'package-lock.json', $2), ($1, 'npm', 'web/yarn.lock', 'yarn.lock', $3)`,
					repoID, lockfileStateD0, lockfileStateD0.Add(-time.Hour))
			}
			before := time.Now().Add(-2 * time.Second)
			if err := store.RecordLockfileReading(ctx, repoID, inputs[c.input]); err != nil {
				t.Fatal(err)
			}
			cov, found, err := store.GetRepoDependencyCoverage(ctx, repoID)
			if err != nil || !found {
				t.Fatalf("found %v err %v: every reading leaves a record", found, err)
			}
			switch c.date {
			case "":
				if cov.LockfilesReadAt != nil {
					t.Errorf("date column = %v, want none", cov.LockfilesReadAt)
				}
			case "now":
				if cov.LockfilesReadAt == nil || cov.LockfilesReadAt.Before(before) {
					t.Errorf("date column = %v, want now", cov.LockfilesReadAt)
				}
			case "D1":
				if cov.LockfilesReadAt == nil || !cov.LockfilesReadAt.Equal(lockfileStateD1) {
					t.Errorf("date column = %v, want %v kept", cov.LockfilesReadAt, lockfileStateD1)
				}
			}
			wantReason := ""
			if c.reason == "R" {
				wantReason = lockfileStateR
			}
			if cov.LockfilesUnreadReason != wantReason {
				t.Errorf("reason column = %q, want %q", cov.LockfilesUnreadReason, wantReason)
			}
			// What the stored rows date, as the store decides it.
			switch {
			case !c.rows && cov.LockfilesLastRead != nil:
				t.Errorf("no lockfile row is stored and the record dates them %v", cov.LockfilesLastRead)
			case c.rows && cov.LockfilesLastRead == nil:
				t.Error("lockfile rows are stored and nothing dates them")
			}
			// And exactly which date: the record's when it has one, else
			// the stored snapshot's latest.
			if want, has := map[string]time.Time{"behind D0": lockfileStateD0, "behind D1": lockfileStateD1}[c.caution]; has &&
				(cov.LockfilesLastRead == nil || !cov.LockfilesLastRead.Equal(want)) {
				t.Errorf("the stored rows are dated %v, want %v", cov.LockfilesLastRead, want)
			}
			scanned := time.Now()
			view := vulnclass.Coverage(vulnclass.CoverageInputs{HasRow: true, ScanStamp: &scanned, Coverage: cov})
			if got := vulnclass.CoverageLockfileCaution(&view); got != cautions[c.caution] {
				t.Errorf("caution:\n got %q\nwant %q", got, cautions[c.caution])
			}
			// The batch read decides alike.
			in, err := store.GetRepoCoverageInputs(ctx, []int64{repoID})
			if err != nil {
				t.Fatal(err)
			}
			batch := vulnclass.Coverage(in[repoID])
			if got := vulnclass.CoverageLockfileCaution(&batch); got != cautions[c.caution] {
				t.Errorf("caution from the batch read:\n got %q\nwant %q", got, cautions[c.caution])
			}
		})
	}
}

// The reason shown is the LATEST reading's: a stopped reading replaces the
// reason an earlier one left, also when nothing is known of what the clone
// holds and no row is stored (round 8: the page named the wrong setting).
func TestALaterUnfinishedLockfileReadingReplacesTheReason(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := seedLibyearRotationRepo(t, store, ctx, "lockfile-latest-reason")
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID)
	})
	for _, r := range []model.LockfileReading{
		{NotCompleted: model.InventoryAttemptReadMemoryLimit, Lockfiles: true},
		{NotCompleted: model.InventoryAttemptRootUnreadable},
		{NotCompleted: model.LockfileUnreadNotReached},
	} {
		if err := store.RecordLockfileReading(ctx, repoID, r); err != nil {
			t.Fatal(err)
		}
		cov, _, err := store.GetRepoDependencyCoverage(ctx, repoID)
		if err != nil {
			t.Fatal(err)
		}
		if cov.LockfilesUnreadReason != r.NotCompleted {
			t.Errorf("after a reading that ended %q the record says %q", r.NotCompleted, cov.LockfilesUnreadReason)
		}
	}
}

// The reading can be written inside a transaction its caller owns, by the
// same statement: committed with it, and gone with it when it rolls back.
func TestTheLockfileReadingIsWrittenInTheCallersTransaction(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := seedLibyearRotationRepo(t, store, ctx, "lockfile-reading-tx")
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID)
	})
	in := func(commit bool, r model.LockfileReading) error {
		tx, err := store.pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(ctx)
		if err := recordLockfileReadingIn(ctx, tx, repoID, r); err != nil {
			return err
		}
		if commit {
			return tx.Commit(ctx)
		}
		return nil
	}
	if err := in(false, model.LockfileReading{Completed: true, Lockfiles: true}); err != nil {
		t.Fatal(err)
	}
	if _, found, err := store.GetRepoDependencyCoverage(ctx, repoID); err != nil || found {
		t.Fatalf("a rolled-back reading left a record: found %v err %v", found, err)
	}
	if err := in(true, model.LockfileReading{Completed: true, Lockfiles: true}); err != nil {
		t.Fatal(err)
	}
	cov, found, err := store.GetRepoDependencyCoverage(ctx, repoID)
	if err != nil || !found || cov.LockfilesReadAt == nil || cov.LockfilesUnreadReason != "" {
		t.Fatalf("a committed reading: found %v err %v record %+v", found, err, cov)
	}
	// The same refusals as on the pool, before anything is sent.
	if err := in(true, model.LockfileReading{NotCompleted: "made up"}); err == nil {
		t.Error("a reason that is not one of the list was accepted in a transaction")
	}
	var _ pgx.Tx // the transaction type the snapshot replace hands in
}

// lockfiles_read_at and lockfiles_unread_reason have ONE writer in the
// module: recordLockfileReadingOn's statement. Their discipline (date kept on a failed
// reading, reason cleared on a completed one) lives in that statement; a
// second statement assigning either would not have it.
func TestTheLockfileReadingColumnsHaveOneWriter(t *testing.T) {
	stmts := columnWriteReading(t).Statements
	if len(stmts) < 1000 {
		t.Fatalf("%d statements read; the store has more", len(stmts))
	}
	guarded := map[string]bool{"lockfiles_read_at": true, "lockfiles_unread_reason": true}
	writers := map[string]string{}
	for _, st := range stmts {
		ws, err := sqlscan.ParseWrites(st.SQL)
		if err != nil {
			continue // the policy test reports what does not parse
		}
		for _, w := range ws {
			if w.Table != "repo_dependency_coverage" {
				continue
			}
			touches := w.InsertAll || w.CopyAll
			for _, c := range append(append([]string{}, w.InsertColumns...), w.CopyColumns...) {
				touches = touches || guarded[c]
			}
			for _, set := range w.Sets {
				touches = touches || guarded[set.Column]
			}
			if touches {
				writers[st.SQL] = st.File + " " + st.Decl
			}
		}
	}
	if len(writers) != 1 {
		t.Fatalf("%d statements write the lockfile reading columns, want one: %v", len(writers), writers)
	}
	for _, where := range writers {
		if where != "internal/db/history.go recordLockfileReadingOn" {
			t.Errorf("the one writer is in %q, want recordLockfileReadingOn of internal/db/history.go", where)
		}
	}
}

// Two cells the table above cannot hold, because the reading REPLACES the
// snapshot (review round 9): a lockfile left unread for its size fails
// alone, every other lockfile is read and stored now, and the unread one's
// previous rows are carried into the new snapshot. Before 0.29.216 this was
// recorded with the reason of a reading that replaced nothing, and the page
// said "Lockfiles last read <the kept date>" over rows read today. It has a
// reason of its own, whose sentence has no date; the record's date is kept
// (it is still when a reading last COMPLETED).
func TestAReadingThatReplacedTheSnapshotWithALockfileUnreadSaysSoWithoutADate(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	const want = "Some lockfiles could not be read (reading them would take more memory than allowed). Their versions and transitive dependencies may be out of date."
	for _, record := range []string{"date", "none"} {
		t.Run("record="+record, func(t *testing.T) {
			repoID := seedLibyearRotationRepo(t, store, ctx, "lockfile-too-large-"+record)
			neighbour := seedLibyearRotationRepo(t, store, ctx, "lockfile-too-large-neighbour-"+record)
			t.Cleanup(func() {
				for _, id := range []int64{repoID, neighbour} {
					cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`, id)
					cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, id)
				}
			})
			// The earlier snapshot: two lockfiles, dated D0; with a record
			// of the reading (D1) or none (rows from before the columns).
			for _, id := range []int64{repoID, neighbour} {
				mustExecRetry(ctx, t, store, `
					INSERT INTO aveloxis_data.repo_lockfiles (repo_id, ecosystem, lockfile_path, lockfile_kind, data_collection_date)
					VALUES ($1, 'npm', 'package-lock.json', 'package-lock.json', $2), ($1, 'npm', 'web/yarn.lock', 'yarn.lock', $2)`, id, lockfileStateD0)
			}
			if record == "date" {
				mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_dependency_coverage (repo_id, lockfiles_read_at) VALUES ($1, $2)`, repoID, lockfileStateD1)
			}
			before := time.Now().Add(-2 * time.Second)
			// This reading: package-lock.json read, web/yarn.lock too large.
			// The caller hands the unread lockfile's previous rows back in
			// (the collector's carry), and the replace writes every row of
			// the new snapshot as of now, carried or read.
			// 0.29.306: with the reader's numbers, the yarn.lock's size and
			// the largest one the memory then left allowed; and a lockfile
			// that failed to parse beside it, which is not too large.
			size := int64(300 << 20)
			failed := []model.ManifestFailure{
				{Path: "web/yarn.lock", Kind: "yarn.lock", Reason: model.ManifestFailedRead, RowsCarried: 1,
					TooLarge: &model.FileTooLarge{SizeBytes: &size, LimitBytes: 146 << 20}},
				{Path: "api/Cargo.lock", Kind: "Cargo.lock", Reason: model.ManifestFailedParse}}
			err := store.ReplaceRepoLockfileSnapshotFrom(ctx, repoID, func(write func(LockfileRows) error) error {
				return write(LockfileRows{Inventory: []*RepoLockfileInfo{
					{Ecosystem: "npm", LockfilePath: "package-lock.json", LockfileKind: "package-lock.json", EntryCount: 1, DirectCount: 1},
					{Ecosystem: "npm", LockfilePath: "web/yarn.lock", LockfileKind: "yarn.lock", EntryCount: 1, DirectCount: 1}}})
			}, failed, func() model.LockfileReading {
				return model.LockfileReading{NotCompleted: model.LockfileUnreadTooLarge, Lockfiles: true}
			})
			if err != nil {
				t.Fatal(err)
			}
			cov, found, err := store.GetRepoDependencyCoverage(ctx, repoID)
			if err != nil || !found {
				t.Fatalf("found %v err %v", found, err)
			}
			if cov.LockfilesUnreadReason != model.LockfileUnreadTooLarge {
				t.Errorf("reason column = %q", cov.LockfilesUnreadReason)
			}
			if record == "date" && (cov.LockfilesReadAt == nil || !cov.LockfilesReadAt.Equal(lockfileStateD1)) {
				t.Errorf("date column = %v, want %v kept: no reading has completed since", cov.LockfilesReadAt, lockfileStateD1)
			}
			if record == "none" && cov.LockfilesReadAt != nil {
				t.Errorf("date column = %v, want none: no reading has ever completed", cov.LockfilesReadAt)
			}
			// The snapshot was replaced: the lockfile that was read is
			// stored as of now, and the unread one is still there.
			// The carried row is dated now too: a row's date is when its
			// snapshot was written, not when its lockfile was read, which
			// is why this case's sentence can name no date.
			var readAt, carriedAt time.Time
			var carried int
			if err := store.pool.QueryRow(ctx, `SELECT MAX(data_collection_date) FILTER (WHERE lockfile_path = 'package-lock.json'),
				MAX(data_collection_date) FILTER (WHERE lockfile_path = 'web/yarn.lock'),
				COUNT(*) FILTER (WHERE lockfile_path = 'web/yarn.lock') FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`, repoID).Scan(&readAt, &carriedAt, &carried); err != nil {
				t.Fatal(err)
			}
			if readAt.Before(before) || carried != 1 || !carriedAt.Equal(readAt) {
				t.Fatalf("the lockfile read is dated %v (want now); %d rows of the unread one are stored (want 1 carried), dated %v (want the snapshot's)", readAt, carried, carriedAt)
			}
			if got := cov.LockfilesFailed; len(got) != 2 || got[0].Path != "web/yarn.lock" || got[0].RowsCarried != 1 ||
				got[0].TooLarge == nil || got[0].TooLarge.SizeBytes == nil || *got[0].TooLarge.SizeBytes != size || got[0].TooLarge.LimitBytes != 146<<20 ||
				got[1].Path != "api/Cargo.lock" || got[1].TooLarge != nil {
				t.Errorf("the record's failed lockfiles: %+v; want web/yarn.lock with one row carried, its size and limit, and api/Cargo.lock not too large", got)
			}
			// As stored: the entry's "too_large" object, and none on the
			// other (the record's one writer replaces the value whole).
			var stored string
			if err := store.pool.QueryRow(ctx, `SELECT jsonb_path_query_array(lockfiles_failed, '$[*].too_large')::text
				FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID).Scan(&stored); err != nil {
				t.Fatal(err)
			}
			if want := `[{"size_bytes": 314572800, "limit_bytes": 153092096}]`; stored != want {
				t.Errorf("lockfiles_failed's too_large, as stored: %s; want %s", stored, want)
			}
			scanned := time.Now()
			for name, in := range map[string]func() vulnclass.CoverageInputs{
				"single": func() vulnclass.CoverageInputs {
					return vulnclass.CoverageInputs{HasRow: true, ScanStamp: &scanned, Coverage: cov}
				},
				"batch": func() vulnclass.CoverageInputs {
					all, err := store.GetRepoCoverageInputs(ctx, []int64{repoID})
					if err != nil {
						t.Fatal(err)
					}
					return all[repoID]
				},
			} {
				view := vulnclass.Coverage(in())
				if got := vulnclass.CoverageLockfileCaution(&view); got != want {
					t.Errorf("%s read: caution:\n got %q\nwant %q", name, got, want)
				}
				// The API's list of the lockfiles too large (0.29.306):
				// the one, with its size and limit; not the one that failed
				// to parse.
				body, err := json.Marshal(view.LockfilesUnread)
				if err != nil {
					t.Fatal(err)
				}
				if got := string(body); !strings.Contains(got, `"lockfiles":[{"path":"web/yarn.lock","size_bytes":314572800,"limit_bytes":153092096}]`) {
					t.Errorf("%s read: lockfiles_unread = %s; want the one lockfile too large, with its size and limit", name, got)
				}
			}
			// The neighbour is as it was: its rows, and no record.
			var n int
			var oldest time.Time
			if err := store.pool.QueryRow(ctx, `SELECT COUNT(*), MAX(data_collection_date) FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`, neighbour).Scan(&n, &oldest); err != nil {
				t.Fatal(err)
			}
			if _, found, _ := store.GetRepoDependencyCoverage(ctx, neighbour); found || n != 2 || !oldest.Equal(lockfileStateD0) {
				t.Errorf("the neighbour repository changed: %d rows dated %v, record %v", n, oldest, found)
			}
		})
	}
}

// A record written before 0.29.306 has no "too_large" in its failed
// lockfiles: that is read as not known, never as "none was too large", and
// the API's list is then null. A "too_large" of null reads the same. And
// the list is the reason's: under any other reason it is null although the
// record names lockfiles too large (a later reading that did not finish
// leaves the list of an earlier one standing).
func TestARecordWithoutTheSizesOfItsLockfilesTooLargeSaysNoList(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := seedLibyearRotationRepo(t, store, ctx, "lockfile-too-large-old-record")
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`, repoID)
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID)
	})
	mustExecRetry(ctx, t, store, `
		INSERT INTO aveloxis_data.repo_lockfiles (repo_id, ecosystem, lockfile_path, lockfile_kind, data_collection_date)
		VALUES ($1, 'npm', 'web/yarn.lock', 'yarn.lock', $2)`, repoID, lockfileStateD0)
	scanned := time.Now()
	for _, c := range []struct {
		name, failed, reason string
		wantList             string
	}{
		{"0.29.305's record", `[{"path": "web/yarn.lock", "kind": "yarn.lock", "reason": "read", "rows_carried": 1}]`, model.LockfileUnreadTooLarge, `null`},
		{"a null too_large", `[{"path": "web/yarn.lock", "kind": "yarn.lock", "reason": "read", "rows_carried": 1, "too_large": null}]`, model.LockfileUnreadTooLarge, `null`},
		{"no failed lockfile", `null`, model.LockfileUnreadTooLarge, `null`},
		{"the sizes, under another reason", `[{"path": "web/yarn.lock", "kind": "yarn.lock", "reason": "read", "rows_carried": 1, "too_large": {"size_bytes": 9, "limit_bytes": 8}}]`, model.InventoryAttemptReadCPULimit, `null`},
		{"the sizes, under the row limit", `[{"path": "web/yarn.lock", "kind": "yarn.lock", "reason": "read", "rows_carried": 1, "too_large": {"size_bytes": 9, "limit_bytes": 8}}]`, model.LockfileUnreadRowsOverLimit, `null`},
		{"the sizes, under their reason", `[{"path": "web/yarn.lock", "kind": "yarn.lock", "reason": "read", "rows_carried": 1, "too_large": {"size_bytes": 9, "limit_bytes": 8}}]`, model.LockfileUnreadTooLarge,
			`[{"path":"web/yarn.lock","size_bytes":9,"limit_bytes":8}]`},
		{"no size known", `[{"path": "web/yarn.lock", "kind": "yarn.lock", "reason": "read", "rows_carried": 1, "too_large": {"size_bytes": null, "limit_bytes": 0}}]`, model.LockfileUnreadTooLarge,
			`[{"path":"web/yarn.lock","size_bytes":null,"limit_bytes":0}]`},
	} {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID)
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_dependency_coverage (repo_id, lockfiles_failed, lockfiles_unread_reason)
			VALUES ($1, $2::jsonb, $3)`, repoID, c.failed, c.reason)
		cov, found, err := store.GetRepoDependencyCoverage(ctx, repoID)
		if err != nil || !found {
			t.Fatalf("%s: found %v err %v", c.name, found, err)
		}
		all, err := store.GetRepoCoverageInputs(ctx, []int64{repoID})
		if err != nil {
			t.Fatal(err)
		}
		for name, in := range map[string]vulnclass.CoverageInputs{
			"single": {HasRow: true, ScanStamp: &scanned, Coverage: cov},
			"batch":  all[repoID],
		} {
			view := vulnclass.Coverage(in)
			if view.LockfilesUnread == nil {
				t.Fatalf("%s, %s read: no caution", c.name, name)
			}
			var keys map[string]json.RawMessage
			body, _ := json.Marshal(view.LockfilesUnread)
			if err := json.Unmarshal(body, &keys); err != nil {
				t.Fatal(err)
			}
			if raw, has := keys["lockfiles"]; !has || string(raw) != c.wantList {
				t.Errorf("%s, %s read: lockfiles = %s (sent %v); want %s", c.name, name, raw, has, c.wantList)
			}
		}
	}
}

// A snapshot refused for its rows (LockfileSnapshotRows) changes nothing of
// what is stored, the record's failed lockfiles included: they are the
// previous reading's, with their sizes. The reading is then recorded with
// its own reason (0.29.306, model.LockfileUnreadRowsOverLimit, by the
// collector), and the API's list of lockfiles too large is null, since
// those sizes are not this reading's.
func TestASnapshotRefusedForItsRowsLeavesTheFailedLockfilesAndSendsNoList(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := seedLibyearRotationRepo(t, store, ctx, "lockfile-rows-over-limit")
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`, repoID)
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID)
	})
	size := int64(300 << 20)
	before := []model.ManifestFailure{{Path: "web/yarn.lock", Kind: "yarn.lock", Reason: model.ManifestFailedRead, RowsCarried: 1,
		TooLarge: &model.FileTooLarge{SizeBytes: &size, LimitBytes: 146 << 20}}}
	inventory := []*RepoLockfileInfo{
		{Ecosystem: "npm", LockfilePath: "package-lock.json", LockfileKind: "package-lock.json", EntryCount: 1, DirectCount: 1},
		{Ecosystem: "npm", LockfilePath: "web/yarn.lock", LockfileKind: "yarn.lock", EntryCount: 1, DirectCount: 1}}
	if err := store.ReplaceRepoLockfileSnapshotFrom(ctx, repoID, func(write func(LockfileRows) error) error {
		return write(LockfileRows{Inventory: inventory})
	}, before, func() model.LockfileReading {
		return model.LockfileReading{NotCompleted: model.LockfileUnreadTooLarge, Lockfiles: true}
	}); err != nil {
		t.Fatal(err)
	}
	storedBefore := lockfileSnapshotOf(t, store, repoID)
	// The next reading: every lockfile read, nothing failed, and more rows
	// than one repository may keep.
	err := store.ReplaceRepoLockfileSnapshotFrom(ctx, repoID, func(write func(LockfileRows) error) error {
		return write(LockfileRows{Inventory: make([]*RepoLockfileInfo, LockfileSnapshotRows+1)})
	}, nil, func() model.LockfileReading {
		t.Error("a refused snapshot recorded a reading in its transaction")
		return model.LockfileReading{Completed: true, Lockfiles: true}
	})
	if !errors.Is(err, ErrLockfileSnapshotTooLarge) {
		t.Fatalf("the replace: %v; want ErrLockfileSnapshotTooLarge", err)
	}
	if after := lockfileSnapshotOf(t, store, repoID); !reflect.DeepEqual(after, storedBefore) {
		t.Errorf("a refused snapshot changed what is stored:\n got %q\nwant %q", after, storedBefore)
	}
	if err := store.RecordLockfileReading(ctx, repoID, model.LockfileReading{NotCompleted: model.LockfileUnreadRowsOverLimit, Lockfiles: true}); err != nil {
		t.Fatalf("the store refused the reason %q: %v", model.LockfileUnreadRowsOverLimit, err)
	}
	cov, _, err := store.GetRepoDependencyCoverage(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	if cov.LockfilesUnreadReason != model.LockfileUnreadRowsOverLimit || len(cov.LockfilesFailed) != 1 || cov.LockfilesFailed[0].TooLarge == nil {
		t.Errorf("after the refusal: reason %q, failed lockfiles %+v; want the row limit's reason and the previous reading's list", cov.LockfilesUnreadReason, cov.LockfilesFailed)
	}
	scanned := time.Now()
	view := vulnclass.Coverage(vulnclass.CoverageInputs{HasRow: true, ScanStamp: &scanned, Coverage: cov})
	body, _ := json.Marshal(view.LockfilesUnread)
	if want := `"lockfiles":null`; view.LockfilesUnread == nil || !strings.Contains(string(body), want) {
		t.Errorf("lockfiles_unread after the refusal: %s; want the reason and %s", body, want)
	}
	// The refused reading stored nothing, so it is dated as for any other
	// reason (by the last reading that completed, or, with none recorded,
	// by when the stored rows were written): the dated sentence, with the
	// row limit's words.
	if got := vulnclass.CoverageLockfileCaution(&view); !strings.HasPrefix(got, "Lockfiles last read ") ||
		!strings.Contains(got, "("+vulnclass.LockfileUnreadReasonWording(model.LockfileUnreadRowsOverLimit)+")") {
		t.Errorf("the caution after the refusal: %q", got)
	}
}

// What the row limit's caution is dated by (review of 0.29.307, N3): the
// docs said "the latest of the stored rows' readings", which is not what the
// store does. A reading that does not complete keeps lockfiles_read_at
// (recordLockfileReadingOn), and the API's last_read_at is that column, or,
// when no completed reading is recorded, when the stored rows were written
// (lockfilesLastReadSQL). So after a lockfiles_too_large reading, which
// replaced the rows, then a lockfile_rows_over_limit reading, the date is
// the last COMPLETED reading's, and some stored rows are newer than it. This
// pins the documented rule (docs/api/openapi.yaml, docs/architecture/
// analysis.md): a change to it must change those words too.
func TestTheRowLimitsCautionIsDatedByTheLastCompletedReading(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	for _, c := range []struct {
		name string
		// completed: a reading that completed at lockfileStateD1 is recorded
		// (else the rows are from before the columns, dated D0, and no
		// reading is recorded).
		completed bool
	}{
		{"a completed reading recorded", true},
		{"no completed reading recorded", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			repoID := seedLibyearRotationRepo(t, store, ctx, "lockfile-row-limit-date-"+strings.ReplaceAll(c.name, " ", "-"))
			t.Cleanup(func() {
				cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`, repoID)
				cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID)
			})
			stored := lockfileStateD0
			if c.completed {
				stored = lockfileStateD1
				// The completed reading, through the one writer; then dated
				// D1, as if it had run then.
				if err := store.ReplaceRepoLockfileSnapshotFrom(ctx, repoID, func(write func(LockfileRows) error) error {
					return write(LockfileRows{Inventory: []*RepoLockfileInfo{
						{Ecosystem: "npm", LockfilePath: "package-lock.json", LockfileKind: "package-lock.json", EntryCount: 1, DirectCount: 1},
						{Ecosystem: "npm", LockfilePath: "web/yarn.lock", LockfileKind: "yarn.lock", EntryCount: 1, DirectCount: 1}}})
				}, nil, func() model.LockfileReading {
					return model.LockfileReading{Completed: true, Lockfiles: true}
				}); err != nil {
					t.Fatal(err)
				}
				mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_dependency_coverage SET lockfiles_read_at = $2 WHERE repo_id = $1`, repoID, lockfileStateD1)
				mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_lockfiles SET data_collection_date = $2 WHERE repo_id = $1`, repoID, lockfileStateD1)
			} else {
				mustExecRetry(ctx, t, store, `
					INSERT INTO aveloxis_data.repo_lockfiles (repo_id, ecosystem, lockfile_path, lockfile_kind, data_collection_date)
					VALUES ($1, 'npm', 'package-lock.json', 'package-lock.json', $2), ($1, 'npm', 'web/yarn.lock', 'yarn.lock', $2)`, repoID, lockfileStateD0)
			}
			// A lockfiles_too_large reading: it replaces the rows (dated
			// now), carries the unread one's, and keeps the date.
			replaced := time.Now().Add(-2 * time.Second)
			size := int64(300 << 20)
			if err := store.ReplaceRepoLockfileSnapshotFrom(ctx, repoID, func(write func(LockfileRows) error) error {
				return write(LockfileRows{Inventory: []*RepoLockfileInfo{
					{Ecosystem: "npm", LockfilePath: "package-lock.json", LockfileKind: "package-lock.json", EntryCount: 1, DirectCount: 1},
					{Ecosystem: "npm", LockfilePath: "web/yarn.lock", LockfileKind: "yarn.lock", EntryCount: 1, DirectCount: 1}}})
			}, []model.ManifestFailure{{Path: "web/yarn.lock", Kind: "yarn.lock", Reason: model.ManifestFailedRead, RowsCarried: 1,
				TooLarge: &model.FileTooLarge{SizeBytes: &size, LimitBytes: 146 << 20}}}, func() model.LockfileReading {
				return model.LockfileReading{NotCompleted: model.LockfileUnreadTooLarge, Lockfiles: true}
			}); err != nil {
				t.Fatal(err)
			}
			// Then a reading refused for its rows, recorded with its reason.
			if err := store.RecordLockfileReading(ctx, repoID, model.LockfileReading{NotCompleted: model.LockfileUnreadRowsOverLimit, Lockfiles: true}); err != nil {
				t.Fatal(err)
			}
			var newest time.Time
			if err := store.pool.QueryRow(ctx, `SELECT MAX(data_collection_date) FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`, repoID).Scan(&newest); err != nil {
				t.Fatal(err)
			}
			// The premise: the stored rows are the too-large reading's,
			// newer than the earlier reading (D1, or D0).
			if newest.Before(replaced) || !newest.After(stored) {
				t.Fatalf("the stored rows are dated %v; want the too-large reading's (after %v)", newest, replaced)
			}
			// Dated by the last completed reading (D1); with none recorded,
			// by when the stored rows were written (the too-large reading's).
			want := newest
			if c.completed {
				want = lockfileStateD1
			}
			cov, found, err := store.GetRepoDependencyCoverage(ctx, repoID)
			if err != nil || !found {
				t.Fatalf("found %v err %v", found, err)
			}
			if cov.LockfilesUnreadReason != model.LockfileUnreadRowsOverLimit {
				t.Fatalf("reason column = %q, want %q", cov.LockfilesUnreadReason, model.LockfileUnreadRowsOverLimit)
			}
			scanned := time.Now()
			all, err := store.GetRepoCoverageInputs(ctx, []int64{repoID})
			if err != nil {
				t.Fatal(err)
			}
			for name, in := range map[string]vulnclass.CoverageInputs{
				"single": {HasRow: true, ScanStamp: &scanned, Coverage: cov},
				"batch":  all[repoID],
			} {
				view := vulnclass.Coverage(in)
				if view.LockfilesUnread == nil {
					t.Fatalf("%s read: no caution", name)
				}
				var sent struct {
					LastReadAt *time.Time `json:"last_read_at"`
				}
				body, _ := json.Marshal(view.LockfilesUnread)
				if err := json.Unmarshal(body, &sent); err != nil {
					t.Fatal(err)
				}
				if sent.LastReadAt == nil || !sent.LastReadAt.Equal(want) {
					t.Errorf("%s read: last_read_at = %v (%s); want %v", name, sent.LastReadAt, body, want)
				}
				if got := vulnclass.CoverageLockfileCaution(&view); !strings.HasPrefix(got, "Lockfiles last read "+want.UTC().Format("2006-01-02")+";") {
					t.Errorf("%s read: the caution %q is not dated %s", name, got, want.UTC().Format("2006-01-02"))
				}
			}
		})
	}
}
