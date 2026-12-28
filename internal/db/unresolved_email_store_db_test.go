// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/jackc/pgx/v5/pgconn"
)

// The store half of the unresolved-address record (0.30.5):
// LoadUnresolvedEmailState, once per run, and RecordUnresolvedEmail, the
// one writer. Each behaviour is held in both states a database can be in:
// with the unique index on lower(email), and without it (the migrate skips
// the index, with a warning, while duplicate rows remain or while an
// address is too long to be an index entry).

// usMarker ends every address these tests store. Lower case: the tests
// that vary the case vary the local part.
const usMarker = "@ue-store.invalid"

// usFixture is ueFixture for this file's rows.
func usFixture(t *testing.T) (*PostgresStore, context.Context) {
	t.Helper()
	store, ctx := ueFixture(t)
	clean := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.unresolved_commit_emails WHERE lower(email) LIKE '%' || $1`, usMarker)
	}
	clean()
	// Registered after ueFixture's cleanup, so it runs before it: the rows
	// are gone when the index is restored.
	t.Cleanup(clean)
	return store, ctx
}

// inBothIndexStates runs the test with the unique index in place and again
// with it dropped.
func inBothIndexStates(t *testing.T, test func(t *testing.T, store *PostgresStore, ctx context.Context)) {
	t.Helper()
	for _, withIndex := range []bool{true, false} {
		name := "with the unique index"
		if !withIndex {
			name = "without the unique index"
		}
		t.Run(name, func(t *testing.T) {
			store, ctx := usFixture(t)
			if withIndex {
				if _, errs := runUEStep(ctx, t, store); len(errs) > 0 {
					t.Fatalf("building the index: %v", errs)
				}
			} else {
				dropUEIndex(ctx, t, store)
			}
			if _, ok := readUEIndex(ctx, t, store); ok != withIndex {
				t.Fatalf("index present = %v, want %v", ok, withIndex)
			}
			test(t, store, ctx)
		})
	}
}

// usRow is one stored row of these tests.
type usRow struct {
	id                 int64
	email              string
	stamp              *time.Time
	toolSource, source string
	toolVersion        string
	firstSeen          time.Time
}

func usRows(ctx context.Context, t *testing.T, store *PostgresStore) []usRow {
	t.Helper()
	rows, err := store.pool.Query(ctx, `
		SELECT email_unresolved_id, email, last_tried_at, tool_source, data_source, tool_version, data_collection_date
		FROM aveloxis_data.unresolved_commit_emails
		WHERE lower(email) LIKE '%' || $1 ORDER BY email_unresolved_id`, usMarker)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []usRow
	for rows.Next() {
		var r usRow
		if err := rows.Scan(&r.id, &r.email, &r.stamp, &r.toolSource, &r.source, &r.toolVersion, &r.firstSeen); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// usSeed stores a row whose stamp is the server's now moved by the interval
// ("" stores no stamp), and returns its id.
func usSeed(ctx context.Context, t *testing.T, store *PostgresStore, email, stampOffset string) int64 {
	t.Helper()
	var id int64
	if stampOffset == "" {
		mustQueryRowRetry(ctx, t, store, `INSERT INTO aveloxis_data.unresolved_commit_emails (email) VALUES ($1) RETURNING email_unresolved_id`, &id, email)
		return id
	}
	mustQueryRowRetry(ctx, t, store, `INSERT INTO aveloxis_data.unresolved_commit_emails (email, last_tried_at)
		VALUES ($1, NOW() + $2::interval) RETURNING email_unresolved_id`, &id, email, stampOffset)
	return id
}

// serverNow reads the database's clock: stamps are the server's time.
func serverNow(ctx context.Context, t *testing.T, store *PostgresStore) time.Time {
	t.Helper()
	var now time.Time
	if err := store.pool.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

// TestLoadUnresolvedEmailStateAnswersPresentAndFresh: for each address
// asked about, whether it has a row and whether its stamp is inside the
// lifetime. The lifetime is db.SearchResolveCooldown, 30 days (operator,
// 2026-12-21): a stamp a minute inside it is fresh, one a minute past it
// is stale, a row never stamped is present and not fresh, and an address
// with no row is in neither set.
func TestLoadUnresolvedEmailStateAnswersPresentAndFresh(t *testing.T) {
	inBothIndexStates(t, func(t *testing.T, store *PostgresStore, ctx context.Context) {
		usSeed(ctx, t, store, "fresh"+usMarker, "-1 day")
		usSeed(ctx, t, store, "almost"+usMarker, "-"+SearchResolveCooldown+" +1 minute")
		usSeed(ctx, t, store, "justpast"+usMarker, "-"+SearchResolveCooldown+" -1 minute")
		// The two boundary fixtures are where they are meant to be: a minute
		// either side of 30 days ago (the decided lifetime), read without
		// the constant.
		for _, name := range []string{"almost", "justpast"} {
			var age time.Duration
			if err := store.pool.QueryRow(ctx, `SELECT clock_timestamp() - last_tried_at FROM aveloxis_data.unresolved_commit_emails WHERE email = $1`,
				name+usMarker).Scan(&age); err != nil {
				t.Fatal(err)
			}
			// A day of 23 or 25 hours can lie inside the 30 days.
			const thirtyDays, slack = 30 * 24 * time.Hour, 90 * time.Minute
			if age < thirtyDays-slack || age > thirtyDays+slack {
				t.Fatalf("the fixture %s is %v old, want about 30 days", name, age)
			}
		}
		usSeed(ctx, t, store, "day29"+usMarker, "-29 days")
		usSeed(ctx, t, store, "day31"+usMarker, "-31 days")
		usSeed(ctx, t, store, "never"+usMarker, "")
		asked := []string{"fresh" + usMarker, "almost" + usMarker, "justpast" + usMarker, "day29" + usMarker, "day31" + usMarker,
			"never" + usMarker, "absent" + usMarker}

		present, fresh, err := store.LoadUnresolvedEmailState(ctx, asked)
		if err != nil {
			t.Fatalf("LoadUnresolvedEmailState: %v", err)
		}
		for _, tc := range []struct {
			addr           string
			present, fresh bool
		}{
			{"fresh" + usMarker, true, true},
			{"almost" + usMarker, true, true},
			{"justpast" + usMarker, true, false},
			{"day29" + usMarker, true, true},
			{"day31" + usMarker, true, false},
			{"never" + usMarker, true, false},
			{"absent" + usMarker, false, false},
		} {
			if present[tc.addr] != tc.present || fresh[tc.addr] != tc.fresh {
				t.Errorf("%s: present %v fresh %v, want present %v fresh %v", tc.addr, present[tc.addr], fresh[tc.addr], tc.present, tc.fresh)
			}
		}
		if len(present) != 6 || len(fresh) != 3 {
			t.Errorf("present holds %d addresses and fresh %d, want 6 and 3: %v / %v", len(present), len(fresh), present, fresh)
		}
	})
}

// TestLoadUnresolvedEmailStateAnswersInTheCallersSpellings: the comparison
// with stored rows is the database's, without letter case, and the answer
// is keyed by exactly what the caller handed in (outer space included: the
// store trims what it sends, not what it answers with). Every spelling of
// a stored address is answered for.
func TestLoadUnresolvedEmailStateAnswersInTheCallersSpellings(t *testing.T) {
	inBothIndexStates(t, func(t *testing.T, store *PostgresStore, ctx context.Context) {
		usSeed(ctx, t, store, "Mixed.Case"+usMarker, "-1 day")
		usSeed(ctx, t, store, "plain"+usMarker, "")
		asked := []string{
			"mixed.case" + usMarker, "MIXED.CASE" + strings.ToUpper(usMarker), "  Mixed.Case" + usMarker + " \n",
			"PLAIN" + usMarker, "plain" + usMarker, "plain" + usMarker, // one spelling twice
			"other" + usMarker,
		}
		present, fresh, err := store.LoadUnresolvedEmailState(ctx, asked)
		if err != nil {
			t.Fatalf("LoadUnresolvedEmailState: %v", err)
		}
		for _, a := range asked[:3] {
			if !present[a] || !fresh[a] {
				t.Errorf("%q: present %v fresh %v, want both (a spelling of a stored, stamped address)", a, present[a], fresh[a])
			}
		}
		for _, a := range asked[3:6] {
			if !present[a] || fresh[a] {
				t.Errorf("%q: present %v fresh %v, want present and not fresh", a, present[a], fresh[a])
			}
		}
		if present["other"+usMarker] {
			t.Error("an address with no row is present")
		}
		// Nothing but the caller's spellings comes back: not the stored one,
		// not a trimmed or folded one.
		if len(present) != 5 || present["Mixed.Case"+usMarker] || present["Mixed.Case"+usMarker+" \n"] {
			t.Errorf("present = %v, want exactly the five distinct spellings asked that have a row", present)
		}
	})
}

// TestLoadUnresolvedEmailStateWithDuplicateRows: without the index one
// address can hold several rows. One fresh stamp among them holds the
// address.
func TestLoadUnresolvedEmailStateWithDuplicateRows(t *testing.T) {
	store, ctx := usFixture(t)
	dropUEIndex(ctx, t, store)
	usSeed(ctx, t, store, "dup"+usMarker, "")
	usSeed(ctx, t, store, "DUP"+usMarker, "-40 days")
	usSeed(ctx, t, store, "Dup"+usMarker, "-2 days")
	usSeed(ctx, t, store, "old"+usMarker, "-40 days")
	usSeed(ctx, t, store, "OLD"+usMarker, "")
	present, fresh, err := store.LoadUnresolvedEmailState(ctx, []string{"dup" + usMarker, "old" + usMarker})
	if err != nil {
		t.Fatal(err)
	}
	if !present["dup"+usMarker] || !fresh["dup"+usMarker] {
		t.Errorf("dup: present %v fresh %v, want both (one of its rows is fresh)", present["dup"+usMarker], fresh["dup"+usMarker])
	}
	if !present["old"+usMarker] || fresh["old"+usMarker] {
		t.Errorf("old: present %v fresh %v, want present and not fresh (no row of it is fresh)", present["old"+usMarker], fresh["old"+usMarker])
	}
}

// TestLoadUnresolvedEmailStateReadsEveryChunk: a run's addresses are sent
// in chunks of unresolvedEmailLoadChunk. An address in each chunk, and at
// each chunk's edge, is answered for under its own spelling.
func TestLoadUnresolvedEmailStateReadsEveryChunk(t *testing.T) {
	store, ctx := usFixture(t)
	n := 2*unresolvedEmailLoadChunk + 7
	asked := make([]string, n)
	for i := range asked {
		asked[i] = fmt.Sprintf("chunk%06d%s", i, usMarker)
	}
	stored := []int{0, unresolvedEmailLoadChunk - 1, unresolvedEmailLoadChunk, 2*unresolvedEmailLoadChunk - 1, 2 * unresolvedEmailLoadChunk, n - 1}
	for i, at := range stored {
		offset := ""
		if i%2 == 0 {
			offset = "-1 day"
		}
		usSeed(ctx, t, store, strings.ToUpper(asked[at][:11])+asked[at][11:], offset)
	}
	present, fresh, err := store.LoadUnresolvedEmailState(ctx, asked)
	if err != nil {
		t.Fatal(err)
	}
	if len(present) != len(stored) {
		t.Fatalf("present holds %d addresses, want the %d stored", len(present), len(stored))
	}
	for i, at := range stored {
		if !present[asked[at]] || fresh[asked[at]] != (i%2 == 0) {
			t.Errorf("address %d (%s): present %v fresh %v, want present and fresh %v", at, asked[at], present[asked[at]], fresh[asked[at]], i%2 == 0)
		}
	}
	// No address: no statement, no error, empty sets.
	present, fresh, err = store.LoadUnresolvedEmailState(ctx, nil)
	if err != nil || len(present) != 0 || len(fresh) != 0 || present == nil || fresh == nil {
		t.Errorf("no addresses: (%v, %v, %v), want two empty sets and no error", present, fresh, err)
	}
}

// TestLoadUnresolvedEmailStateErrorIsNotAnEmptyRecord (SR-5, SR-16): a load
// that fails returns its error and no sets. Read as "nothing recorded", it
// would send the resolver to the deployment's GitHub API for every address
// the record holds.
func TestLoadUnresolvedEmailStateErrorIsNotAnEmptyRecord(t *testing.T) {
	store, ctx := usFixture(t)
	usSeed(ctx, t, store, "held"+usMarker, "-1 day")

	stopped, cancel := context.WithCancel(ctx)
	cancel()
	present, fresh, err := store.LoadUnresolvedEmailState(stopped, []string{"held" + usMarker})
	if err == nil || present != nil || fresh != nil {
		t.Fatalf("a cancelled load: (%v, %v, %v), want nil sets and an error", present, fresh, err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("the cancelled load's error does not carry context.Canceled, so a caller cannot tell a stop from a failure: %v", err)
	}

	// A closed pool: a second store on the same database, closed.
	closed, err := NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), store.logger)
	if err != nil {
		t.Fatal(err)
	}
	closed.Close()
	present, fresh, err = closed.LoadUnresolvedEmailState(ctx, []string{"held" + usMarker})
	if err == nil || present != nil || fresh != nil {
		t.Fatalf("a load on a closed pool: (%v, %v, %v), want nil sets and an error", present, fresh, err)
	}
}

// TestRecordUnresolvedEmailCreatesTheFirstSeenRowOnce: an address that was
// only seen gets one row, trimmed, with its letter case kept and no stamp;
// recording it again, in any spelling, changes nothing.
func TestRecordUnresolvedEmailCreatesTheFirstSeenRowOnce(t *testing.T) {
	inBothIndexStates(t, func(t *testing.T, store *PostgresStore, ctx context.Context) {
		before := serverNow(ctx, t, store)
		if err := store.RecordUnresolvedEmail(ctx, "  First.Seen"+usMarker+"\t", false); err != nil {
			t.Fatalf("RecordUnresolvedEmail: %v", err)
		}
		rows := usRows(ctx, t, store)
		if len(rows) != 1 {
			t.Fatalf("rows = %+v, want one", rows)
		}
		r := rows[0]
		if r.email != "First.Seen"+usMarker {
			t.Errorf("stored address %q, want it trimmed with its case kept", r.email)
		}
		if r.stamp != nil {
			t.Errorf("an address that was only seen is stamped: %v", r.stamp)
		}
		if r.toolSource != "aveloxis-commit-resolver" || r.source != "git" || r.toolVersion != ToolVersion {
			t.Errorf("provenance (%q, %q, %q), want (aveloxis-commit-resolver, git, %s)", r.toolSource, r.source, r.toolVersion, ToolVersion)
		}
		if r.firstSeen.Before(before.Add(-time.Second)) {
			t.Errorf("first seen %v is before the call (%v)", r.firstSeen, before)
		}
		for _, again := range []string{"First.Seen" + usMarker, "first.seen" + usMarker, " FIRST.SEEN" + usMarker} {
			if err := store.RecordUnresolvedEmail(ctx, again, false); err != nil {
				t.Fatalf("recording %q again: %v", again, err)
			}
		}
		got := usRows(ctx, t, store)
		if len(got) != 1 || got[0].id != r.id || got[0].email != r.email || got[0].stamp != nil || !got[0].firstSeen.Equal(r.firstSeen) {
			t.Errorf("rows after recording it again: %+v, want the first row unchanged", got)
		}
	})
}

// TestRecordUnresolvedEmailSeenDoesNotTouchAStamp: recording an address as
// merely seen leaves a stored stamp exactly where it is.
func TestRecordUnresolvedEmailSeenDoesNotTouchAStamp(t *testing.T) {
	inBothIndexStates(t, func(t *testing.T, store *PostgresStore, ctx context.Context) {
		usSeed(ctx, t, store, "stamped"+usMarker, "-3 days")
		was := usRows(ctx, t, store)[0]
		if err := store.RecordUnresolvedEmail(ctx, "STAMPED"+usMarker, false); err != nil {
			t.Fatal(err)
		}
		rows := usRows(ctx, t, store)
		if len(rows) != 1 || rows[0].stamp == nil || !rows[0].stamp.Equal(*was.stamp) {
			t.Errorf("rows after a seen-only record: %+v, want the one row with its stamp unmoved (%v)", rows, was.stamp)
		}
	})
}

// TestRecordUnresolvedEmailStampMovesForwardOnly: a tried address gets the
// server's time as its stamp: on a row never stamped, on a row with an
// older stamp, and on a new row. A stamp that is already later than the
// server's now is kept: the stamp never moves backwards.
func TestRecordUnresolvedEmailStampMovesForwardOnly(t *testing.T) {
	inBothIndexStates(t, func(t *testing.T, store *PostgresStore, ctx context.Context) {
		never := usSeed(ctx, t, store, "never"+usMarker, "")
		older := usSeed(ctx, t, store, "older"+usMarker, "-45 days")
		later := usSeed(ctx, t, store, "later"+usMarker, "+2 hours")
		laterWas := *usRows(ctx, t, store)[2].stamp

		before := serverNow(ctx, t, store)
		for _, a := range []string{"never", "older", "later", "new"} {
			if err := store.RecordUnresolvedEmail(ctx, a+usMarker, true); err != nil {
				t.Fatalf("stamping %s: %v", a, err)
			}
		}
		after := serverNow(ctx, t, store)

		rows := usRows(ctx, t, store)
		if len(rows) != 4 {
			t.Fatalf("rows = %+v, want four (three stored, one new)", rows)
		}
		stampedNow := func(r usRow) bool {
			return r.stamp != nil && !r.stamp.Before(before.Add(-time.Second)) && !r.stamp.After(after.Add(time.Second))
		}
		for _, r := range rows {
			switch r.id {
			case never, older:
				if !stampedNow(r) {
					t.Errorf("%s: stamp %v, want the server's now (between %v and %v)", r.email, r.stamp, before, after)
				}
			case later:
				if r.stamp == nil || !r.stamp.Equal(laterWas) {
					t.Errorf("%s: stamp %v, want the later stored one kept (%v): the stamp must never move backwards", r.email, r.stamp, laterWas)
				}
			default:
				if r.email != "new"+usMarker || !stampedNow(r) {
					t.Errorf("the new row %+v, want new%s stamped now", r, usMarker)
				}
			}
		}
		// And the load reads all four as held.
		_, fresh, err := store.LoadUnresolvedEmailState(ctx, []string{"never" + usMarker, "older" + usMarker, "later" + usMarker, "new" + usMarker})
		if err != nil || len(fresh) != 4 {
			t.Errorf("after the stamps, fresh = %v (err %v), want all four", fresh, err)
		}
	})
}

// TestRecordUnresolvedEmailCaseVariantUsesTheStoredRow: another spelling of
// a stored address stamps the stored row and inserts none; the stored
// spelling stays.
func TestRecordUnresolvedEmailCaseVariantUsesTheStoredRow(t *testing.T) {
	inBothIndexStates(t, func(t *testing.T, store *PostgresStore, ctx context.Context) {
		id := usSeed(ctx, t, store, "Stored.Spelling"+usMarker, "")
		if err := store.RecordUnresolvedEmail(ctx, "stored.spelling"+strings.ToUpper(usMarker), true); err != nil {
			t.Fatal(err)
		}
		rows := usRows(ctx, t, store)
		if len(rows) != 1 || rows[0].id != id || rows[0].email != "Stored.Spelling"+usMarker || rows[0].stamp == nil {
			t.Errorf("rows = %+v, want the stored row (id %d), its spelling kept, stamped", rows, id)
		}
	})
}

// TestRecordUnresolvedEmailStampsEveryRowOfTheAddress: while the index is
// absent an address can hold several rows; the stamp goes on all of them,
// so that whichever the next migrate keeps holds it.
func TestRecordUnresolvedEmailStampsEveryRowOfTheAddress(t *testing.T) {
	store, ctx := usFixture(t)
	dropUEIndex(ctx, t, store)
	usSeed(ctx, t, store, "twice"+usMarker, "")
	usSeed(ctx, t, store, "TWICE"+usMarker, "-50 days")
	if err := store.RecordUnresolvedEmail(ctx, "Twice"+usMarker, true); err != nil {
		t.Fatal(err)
	}
	rows := usRows(ctx, t, store)
	if len(rows) != 2 {
		t.Fatalf("rows = %+v, want the two stored rows and no third", rows)
	}
	cutoff := serverNow(ctx, t, store).Add(-time.Minute)
	for _, r := range rows {
		if r.stamp == nil || r.stamp.Before(cutoff) {
			t.Errorf("row %d (%s): stamp %v, want now", r.id, r.email, r.stamp)
		}
	}
}

// TestRecordUnresolvedEmailOuterSpaceRowIsAnotherAddress: a row stored
// with outer space by an older release never equals a trimmed address (the
// fold is lower(email) and nothing else). It stays as it is, and the
// trimmed address gets its own row: three such rows existed on production
// on 2026-12-27, and no code exists for them.
func TestRecordUnresolvedEmailOuterSpaceRowIsAnotherAddress(t *testing.T) {
	inBothIndexStates(t, func(t *testing.T, store *PostgresStore, ctx context.Context) {
		spaced := usSeed(ctx, t, store, " spaced"+usMarker, "")
		if err := store.RecordUnresolvedEmail(ctx, " spaced"+usMarker, true); err != nil {
			t.Fatal(err)
		}
		rows := usRows(ctx, t, store)
		if len(rows) != 2 {
			t.Fatalf("rows = %+v, want the old spaced row and a new trimmed one", rows)
		}
		for _, r := range rows {
			if r.id == spaced && (r.stamp != nil || r.email != " spaced"+usMarker) {
				t.Errorf("the old spaced row changed: %+v", r)
			}
			if r.id != spaced && (r.stamp == nil || r.email != "spaced"+usMarker) {
				t.Errorf("the new row %+v, want the trimmed address, stamped", r)
			}
		}
	})
}

// TestRecordUnresolvedEmailRefusesAnEmptyAddress: nothing is stored for an
// address that is empty once trimmed, and the caller is told.
func TestRecordUnresolvedEmailRefusesAnEmptyAddress(t *testing.T) {
	store, ctx := usFixture(t)
	var before int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.unresolved_commit_emails`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	for _, addr := range []string{"", "   ", "\t\n"} {
		for _, tried := range []bool{false, true} {
			if err := store.RecordUnresolvedEmail(ctx, addr, tried); !errors.Is(err, errUnresolvedEmailEmpty) {
				t.Errorf("RecordUnresolvedEmail(%q, %v) = %v, want the refusal", addr, tried, err)
			}
		}
	}
	var after int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.unresolved_commit_emails`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if after != before {
		t.Errorf("%d rows were stored for empty addresses", after-before)
	}
}

// TestRecordUnresolvedEmailReturnsItsError: a write that fails is returned
// (a stop as context.Canceled), never swallowed, and stores nothing.
func TestRecordUnresolvedEmailReturnsItsError(t *testing.T) {
	store, ctx := usFixture(t)
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	for _, tried := range []bool{false, true} {
		err := store.RecordUnresolvedEmail(stopped, "stopped"+usMarker, tried)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("tried %v on a cancelled context: %v, want an error that carries context.Canceled", tried, err)
		}
	}
	if rows := usRows(ctx, t, store); len(rows) != 0 {
		t.Errorf("rows after failed writes: %+v, want none", rows)
	}
}

// TestRecordUnresolvedEmailConcurrentWriters: workers on repositories that
// share an address record it at the same moment, in different spellings,
// some as seen and some as tried. With the index: one row, stamped, and no
// writer fails (a unique violation is another worker's insert, not a
// failure). Without it: no writer fails, every row of the address is
// stamped, and the next migrate leaves one.
func TestRecordUnresolvedEmailConcurrentWriters(t *testing.T) {
	inBothIndexStates(t, func(t *testing.T, store *PostgresStore, ctx context.Context) {
		_, withIndex := readUEIndex(ctx, t, store)
		const writers = 24
		spell := []string{"race" + usMarker, "RACE" + usMarker, "Race" + usMarker, " rAcE" + usMarker + " "}
		errs := make([]error, writers)
		start := make(chan struct{})
		var wg sync.WaitGroup
		for i := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs[i] = store.RecordUnresolvedEmail(ctx, spell[i%len(spell)], i%2 == 0)
			}()
		}
		close(start)
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Errorf("writer %d (tried %v): %v", i, i%2 == 0, err)
			}
		}
		rows := usRows(ctx, t, store)
		if withIndex && len(rows) != 1 {
			t.Fatalf("with the index, rows = %+v, want one", rows)
		}
		if len(rows) == 0 {
			t.Fatal("no row was stored")
		}
		// A tried writer that ran after every insert stamps every row; one
		// more, alone, makes that certain here.
		if err := store.RecordUnresolvedEmail(ctx, spell[0], true); err != nil {
			t.Fatal(err)
		}
		for _, r := range usRows(ctx, t, store) {
			if r.stamp == nil {
				t.Errorf("row %d (%s) is not stamped", r.id, r.email)
			}
		}
		if !withIndex {
			if _, errs := runUEStep(ctx, t, store); len(errs) > 0 {
				t.Fatalf("the next migrate: %v", errs)
			}
			if rows := usRows(ctx, t, store); len(rows) != 1 || rows[0].stamp == nil {
				t.Errorf("after the next migrate, rows = %+v, want one, stamped", rows)
			}
		}
	})
}

// TestRecordUnresolvedEmailUniqueViolationIsNotAFailure: the exact race the
// index turns into an error. Another worker has inserted the address and
// not yet committed: this writer's check sees no row, its insert waits on
// the index, and when the other commits it is refused (23505). That is
// "already recorded": no error for a seen address, and for a tried one the
// stamp goes on the other worker's row.
func TestRecordUnresolvedEmailUniqueViolationIsNotAFailure(t *testing.T) {
	for _, tried := range []bool{false, true} {
		t.Run(fmt.Sprintf("tried %v", tried), func(t *testing.T) {
			store, ctx := usFixture(t)
			if _, errs := runUEStep(ctx, t, store); len(errs) > 0 {
				t.Fatalf("building the index: %v", errs)
			}
			other, err := store.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = other.Rollback(context.Background()) }()
			var otherID int64
			if err := other.QueryRow(ctx, `INSERT INTO aveloxis_data.unresolved_commit_emails (email) VALUES ($1) RETURNING email_unresolved_id`,
				"Blocked"+usMarker).Scan(&otherID); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- store.RecordUnresolvedEmail(ctx, "blocked"+usMarker, tried) }()
			// Wait until the writer's insert is waiting on the other
			// transaction (a lock wait on a statement that names the table).
			deadline := time.Now().Add(20 * time.Second)
			for {
				var waiting int
				if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
					WHERE datname = current_database() AND wait_event_type = 'Lock' AND state = 'active'
					  AND query LIKE '%INSERT INTO aveloxis_data.unresolved_commit_emails%' AND pid <> pg_backend_pid()`).Scan(&waiting); err != nil {
					t.Fatal(err)
				}
				if waiting > 0 {
					break
				}
				select {
				case err := <-done:
					t.Fatalf("the writer returned (%v) before the other transaction committed: it did not meet the index", err)
				default:
				}
				if time.Now().After(deadline) {
					t.Fatal("the writer never waited on the other worker's insert")
				}
				time.Sleep(20 * time.Millisecond)
			}
			if err := other.Commit(ctx); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatalf("the refused insert was returned as a failure: %v", err)
			}
			rows := usRows(ctx, t, store)
			if len(rows) != 1 || rows[0].id != otherID || rows[0].email != "Blocked"+usMarker {
				t.Fatalf("rows = %+v, want the other worker's row alone", rows)
			}
			if (rows[0].stamp != nil) != tried {
				t.Errorf("stamp %v on the other worker's row, want stamped = %v", rows[0].stamp, tried)
			}
		})
	}
}

// TestRecordUnresolvedEmailDoesNotClaimAStampNoRowTook (SR-3): when a row
// of the address exists and the stamp reaches none (here a trigger keeps
// the row as it is; nothing in the product does), the writer says so. The
// resolver then does not treat the address as held.
func TestRecordUnresolvedEmailDoesNotClaimAStampNoRowTook(t *testing.T) {
	store, ctx := usFixture(t)
	usSeed(ctx, t, store, "frozen"+usMarker, "")
	mustExecRetry(ctx, t, store, `CREATE OR REPLACE FUNCTION aveloxis_data.ue_test_keep_row() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$`)
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `DROP TRIGGER IF EXISTS ue_test_keep_row ON aveloxis_data.unresolved_commit_emails`)
		cleanupExecRetry(context.Background(), store, `DROP FUNCTION IF EXISTS aveloxis_data.ue_test_keep_row()`)
	})
	mustExecRetry(ctx, t, store, `CREATE TRIGGER ue_test_keep_row BEFORE UPDATE ON aveloxis_data.unresolved_commit_emails
		FOR EACH ROW WHEN (OLD.email = 'frozen`+usMarker+`') EXECUTE FUNCTION aveloxis_data.ue_test_keep_row()`)

	err := store.RecordUnresolvedEmail(ctx, "frozen"+usMarker, true)
	if !errors.Is(err, errUnresolvedEmailStampNotWritten) {
		t.Fatalf("RecordUnresolvedEmail = %v, want the stamp-not-written error", err)
	}
	if rows := usRows(ctx, t, store); len(rows) != 1 || rows[0].stamp != nil {
		t.Errorf("rows = %+v, want the one row, unstamped", rows)
	}
}

// foldCorpus is pairs of spellings that are ONE address: they differ only
// in the case of letters, ASCII and not.
var foldCorpus = []struct{ name, a, b string }{
	{"ASCII", "Dev.Name+tag" + usMarker, "dEV.nAME+TAG" + usMarker},
	{"ASCII domain", "Ascii.Domain@UE-STORE.Invalid", "ascii.domain@ue-store.invalid"},
	{"Latin-1 letters", "JOSÉ.NUÑEZ" + usMarker, "josé.nuñez" + usMarker},
	{"Latin capital A with grave (production holds one such address)", "Àgnes" + usMarker, "àgnes" + usMarker},
	{"German umlauts", "JÜRGEN.MÖLLER" + usMarker, "jürgen.möller" + usMarker},
	{"Cyrillic", "ИВАН.ПЕТРОВ" + usMarker, "иван.петров" + usMarker},
	{"Greek", "ΑΛΦΑ.ΒΗΤΑ" + usMarker, "αλφα.βητα" + usMarker},
}

// databaseCollation names the collation the test database folds case
// under, for a failure message.
func databaseCollation(ctx context.Context, t *testing.T, store *PostgresStore) string {
	t.Helper()
	var collate, ctype, encoding, version string
	if err := store.pool.QueryRow(ctx, `
		SELECT d.datcollate, d.datctype, current_setting('server_encoding'), current_setting('server_version')
		FROM pg_database d WHERE d.datname = current_database()`).Scan(&collate, &ctype, &encoding, &version); err != nil {
		t.Fatalf("reading the database's collation: %v", err)
	}
	return fmt.Sprintf("collation %q, character type %q, encoding %s, PostgreSQL %s", collate, ctype, encoding, version)
}

// TestUnresolvedEmailSQLFoldTreatsCaseVariantsAsOneAddress is the agreement
// test of the address key (operator decision 2026-12-27, option c). Every
// comparison of an address with a stored row is PostgreSQL's, both sides
// folded: lower(email) = lower($n). So what must hold is that the
// DATABASE treats case variants, ASCII and not, as one address: the first
// spelling stores a row, the second finds it in the load and stamps that
// same row, and no second row appears. model.EmailKey, the key of the
// run's in-memory sets, joins the same pairs.
//
// The fold is the database's lower() under its collation and character
// type (production: UTF8, en_US.UTF-8, which folds letters outside ASCII).
// A database whose character type does not fold them (C or POSIX) keeps
// two rows for such a pair: nothing loops and no stamp is misread, but
// those two spellings are asked about separately. The failure names the
// collation the test ran under.
func TestUnresolvedEmailSQLFoldTreatsCaseVariantsAsOneAddress(t *testing.T) {
	inBothIndexStates(t, func(t *testing.T, store *PostgresStore, ctx context.Context) {
		under := databaseCollation(ctx, t, store)
		for _, p := range foldCorpus {
			if model.EmailKey(p.a) != model.EmailKey(p.b) {
				t.Errorf("%s: model.EmailKey keeps %q and %q apart", p.name, p.a, p.b)
			}
			var same bool
			if err := store.pool.QueryRow(ctx, `SELECT lower($1::text) = lower($2::text)`, p.a, p.b).Scan(&same); err != nil {
				t.Fatal(err)
			}
			if !same {
				t.Errorf("%s: the database does not fold %q and %q to one address (lower() differs) under %s", p.name, p.a, p.b, under)
			}
			if err := store.RecordUnresolvedEmail(ctx, p.a, false); err != nil {
				t.Fatalf("%s: recording %q: %v", p.name, p.a, err)
			}
			present, fresh, err := store.LoadUnresolvedEmailState(ctx, []string{p.b})
			if err != nil {
				t.Fatal(err)
			}
			if !present[p.b] || fresh[p.b] {
				t.Errorf("%s: %q was stored; the load of %q answers present %v fresh %v, want present and not fresh, under %s",
					p.name, p.a, p.b, present[p.b], fresh[p.b], under)
			}
			if err := store.RecordUnresolvedEmail(ctx, p.b, true); err != nil {
				t.Fatalf("%s: stamping %q: %v", p.name, p.b, err)
			}
			var n, stamped int
			if err := store.pool.QueryRow(ctx, `SELECT count(*), count(last_tried_at) FROM aveloxis_data.unresolved_commit_emails
				WHERE email IN ($1, $2)`, p.a, p.b).Scan(&n, &stamped); err != nil {
				t.Fatal(err)
			}
			if n != 1 || stamped != 1 {
				t.Errorf("%s: %d row(s), %d stamped, for %q and %q; want one row, stamped, under %s", p.name, n, stamped, p.a, p.b, under)
			}
			_, fresh, err = store.LoadUnresolvedEmailState(ctx, []string{p.a})
			if err != nil || !fresh[p.a] {
				t.Errorf("%s: after %q was stamped, the load of %q is not fresh (err %v), under %s", p.name, p.b, p.a, err, under)
			}
		}
		// Addresses that differ in more than case stay apart.
		for _, p := range [][2]string{
			{"jose" + usMarker, "josé" + usMarker},
			{"apart" + usMarker, "apart+x" + usMarker},
			{"dot.ted" + usMarker, "dotted" + usMarker},
			{"under_score" + usMarker, "under-score" + usMarker},
		} {
			if err := store.RecordUnresolvedEmail(ctx, p[0], true); err != nil {
				t.Fatal(err)
			}
			present, _, err := store.LoadUnresolvedEmailState(ctx, []string{p[1]})
			if err != nil {
				t.Fatal(err)
			}
			if present[p[1]] {
				t.Errorf("%q is read as the stored %q under %s", p[1], p[0], under)
			}
			if model.EmailKey(p[0]) == model.EmailKey(p[1]) {
				t.Errorf("model.EmailKey joins %q and %q", p[0], p[1])
			}
		}
	})
}

// TestRecordUnresolvedEmailTooLongForTheIndex: an address whose lower() is
// too long to be a btree entry. With the unique index PostgreSQL refuses
// the row (SQLSTATE 54000): the writer returns that error as it is (the
// resolver counts it and names it in its one WARN), nothing is stored, and
// the load answers "no row". The store adds no rule of its own for it.
// Without the index the row is stored like any other, which is how a
// database comes to hold one (see
// TestUnresolvedEmailMigrateSkipsTheIndexOverAnAddressTooLongToIndex).
func TestRecordUnresolvedEmailTooLongForTheIndex(t *testing.T) {
	inBothIndexStates(t, func(t *testing.T, store *PostgresStore, ctx context.Context) {
		_, withIndex := readUEIndex(ctx, t, store)
		long := strings.TrimSuffix(ueTooLong(t), ueMarker) + usMarker
		for _, tried := range []bool{true, false} {
			err := store.RecordUnresolvedEmail(ctx, long, tried)
			var pgErr *pgconn.PgError
			switch {
			case withIndex && (!errors.As(err, &pgErr) || pgErr.Code != "54000"):
				t.Errorf("tried %v, with the index: %v; want PostgreSQL's refusal (SQLSTATE 54000) returned", tried, err)
			case withIndex && !strings.Contains(err.Error(), "54000"):
				t.Errorf("tried %v: the error's text does not name the refusal: %v", tried, err)
			case !withIndex && err != nil:
				t.Errorf("tried %v, without the index: %v; want the row stored", tried, err)
			}
		}
		present, fresh, err := store.LoadUnresolvedEmailState(ctx, []string{long})
		if err != nil {
			t.Fatalf("the load of an address too long to index: %v", err)
		}
		if present[long] == withIndex || fresh[long] == withIndex {
			t.Errorf("present %v fresh %v with the index = %v; want the address absent with the index and stored, stamped, without it", present[long], fresh[long], withIndex)
		}
		if rows := usRows(ctx, t, store); (len(rows) == 0) != withIndex {
			t.Errorf("%d row(s) stored with the index = %v", len(rows), withIndex)
		}
	})
}

// TestUnresolvedEmailStampExactlyTheLifetimeOldIsStale: which side the
// boundary falls on. A stamp exactly db.SearchResolveCooldown old no longer
// holds its address; one microsecond younger does. Read from the load's own
// statement inside one transaction, where NOW() is a single value.
func TestUnresolvedEmailStampExactlyTheLifetimeOldIsStale(t *testing.T) {
	store, ctx := usFixture(t)
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	exactly, inside := "exactly"+usMarker, "inside"+usMarker
	if _, err := tx.Exec(ctx, `INSERT INTO aveloxis_data.unresolved_commit_emails (email, last_tried_at) VALUES
		($1, NOW() - INTERVAL '`+SearchResolveCooldown+`'),
		($2, NOW() - INTERVAL '`+SearchResolveCooldown+`' + INTERVAL '1 microsecond')`, exactly, inside); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, loadUnresolvedEmailStateSQL, []string{exactly, inside})
	if err != nil {
		t.Fatal(err)
	}
	fresh := map[int64]bool{}
	for rows.Next() {
		var ord int64
		var isFresh bool
		if err := rows.Scan(&ord, &isFresh); err != nil {
			t.Fatal(err)
		}
		fresh[ord] = isFresh
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(fresh) != 2 || fresh[1] || !fresh[2] {
		t.Errorf("fresh by place = %v; want the stamp exactly the lifetime old (place 1) stale and the one a microsecond inside it (place 2) fresh", fresh)
	}
}

// TestRecordUnresolvedEmailReturnsAnotherIndexesViolation: only a unique
// violation on the record's OWN index means "another worker has just
// recorded this address". A violation of any other unique index of the
// table is a failure the caller must see: read as "already recorded" it
// would report a row, and a stamp, that were never stored. (The table has
// no other unique index today but its primary key; the test gives it one.)
func TestRecordUnresolvedEmailReturnsAnotherIndexesViolation(t *testing.T) {
	inBothIndexStates(t, func(t *testing.T, store *PostgresStore, ctx context.Context) {
		const other = "ue_test_other_unique"
		t.Cleanup(func() { cleanupExecRetry(context.Background(), store, `DROP INDEX IF EXISTS aveloxis_data.`+other) })
		// One row per data_source among this file's addresses: the second
		// address the writer stores violates it.
		mustExecRetry(ctx, t, store, `CREATE UNIQUE INDEX `+other+` ON aveloxis_data.unresolved_commit_emails (data_source) WHERE email LIKE '%`+usMarker+`'`)
		if err := store.RecordUnresolvedEmail(ctx, "first"+usMarker, false); err != nil {
			t.Fatalf("the first address: %v", err)
		}
		for _, tried := range []bool{false, true} {
			err := store.RecordUnresolvedEmail(ctx, "second"+usMarker, tried)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != "23505" || pgErr.ConstraintName != other {
				t.Errorf("tried %v: %v; want the other index's unique violation returned", tried, err)
			}
		}
		if rows := usRows(ctx, t, store); len(rows) != 1 || rows[0].email != "first"+usMarker {
			t.Errorf("rows = %+v, want the first address alone", rows)
		}
		cleanupExecRetry(ctx, store, `DROP INDEX IF EXISTS aveloxis_data.`+other)
	})
}
