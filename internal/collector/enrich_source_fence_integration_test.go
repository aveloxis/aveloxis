// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// Copilot's review of PR #264 (comment 4901255341), through loadSource and
// the real store: a load confirms its source lock before the apply, then
// applies on other connections. A lock lost DURING the apply let a second
// load take the lock, apply its newer file and record it, and the first
// load's apply then landed over it: the store held the older file under
// the newer stamp, which the next load skips as the file already applied.
// The apply's writes are fenced by the load's claim of the source, so the
// older load's apply is refused (db.ErrSourceLoadSuperseded), the load
// reports that its apply stopped, and the store holds the newer file alone.
func TestALoadSupersededDuringItsApplyWritesNothingOverTheNewerLoad(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, dsn, quiet())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const source = db.SourceKEV
	cleanup := func() {
		bg := context.Background()
		for _, q := range []string{
			`DELETE FROM aveloxis_data.advisory_assertions WHERE source_id LIKE 'CVE-2095-%'`,
			`DELETE FROM aveloxis_ops.advisory_source_state WHERE source = '` + source + `'`,
			`DELETE FROM aveloxis_ops.program_markers WHERE marker = 'advisory_hold_` + source + `'`,
		} {
			if _, err := store.Pool().Exec(bg, q); err != nil {
				t.Errorf("cleanup %q: %v", q, err)
			}
		}
	}
	cleanup()
	t.Cleanup(cleanup)
	ids := func(from, n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("CVE-2095-%05d", from+i)
		}
		return out
	}
	olderIDs, newerIDs := ids(0, 250), ids(1000, 30)
	newerErr := errors.New("the newer load did not run")
	older := func(ctx context.Context, _ enrichStore, _ *slog.Logger, _ db.AdvisorySourceState, _ EnrichOptions) (sourceFile, error) {
		return sourceFile{stamp: "older", rows: len(olderIDs), apply: func(ctx context.Context, held db.SourceLock, guard db.ClearGuard) (db.AdvisoryFactLoad, error) {
			// The older load has confirmed its lock and begun its apply.
			// Its lock's session is lost, and a newer load runs whole.
			pid, ok := sourceLockSession(t, store, source)
			if !ok {
				t.Fatal("the older load applies without holding the source's lock")
			}
			var signalled bool
			if err := store.Pool().QueryRow(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&signalled); err != nil || !signalled {
				t.Fatalf("terminating the source lock's session %d: %v (%v)", pid, err, signalled)
			}
			for deadline := time.Now().Add(10 * time.Second); ; {
				if _, held := sourceLockSession(t, store, source); !held {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("the terminated session still holds the source's lock")
				}
				time.Sleep(20 * time.Millisecond)
			}
			newer := func(context.Context, enrichStore, *slog.Logger, db.AdvisorySourceState, EnrichOptions) (sourceFile, error) {
				return sourceFile{stamp: "newer", rows: len(newerIDs), apply: func(ctx context.Context, held db.SourceLock, guard db.ClearGuard) (db.AdvisoryFactLoad, error) {
					return store.ApplyExploitedSnapshot(ctx, held, source, newerIDs, guard)
				}}, nil
			}
			_, newerErr = loadSource(ctx, store, quiet(), source, EnrichOptions{}, newer, nil)
			return store.ApplyExploitedSnapshot(ctx, held, source, olderIDs, guard)
		}}, nil
	}
	_, err = loadSource(ctx, store, quiet(), source, EnrichOptions{}, older, nil)
	if newerErr != nil {
		t.Fatalf("the newer load: %v", newerErr)
	}
	if !errors.Is(err, db.ErrSourceLoadSuperseded) || !errors.Is(err, ErrEnrichApplyStopped) {
		t.Errorf("the older load: err = %v, want its apply stopped (ErrEnrichApplyStopped) because the newer load claimed the source (db.ErrSourceLoadSuperseded)", err)
	}
	got, err := store.Pool().Query(ctx, `SELECT source_id FROM aveloxis_data.advisory_assertions WHERE source = $1 AND source_id LIKE 'CVE-2095-%' ORDER BY 1`, source)
	if err != nil {
		t.Fatal(err)
	}
	var stored []string
	for got.Next() {
		var id string
		if err := got.Scan(&id); err != nil {
			t.Fatal(err)
		}
		stored = append(stored, id)
	}
	if err := got.Err(); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(stored, newerIDs) {
		t.Errorf("the store holds %d assertions of %s, want the newer file's %d alone (the older apply wrote over it)", len(stored), source, len(newerIDs))
	}
	st, err := store.GetAdvisorySourceState(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	if st.Stamp != "newer" || st.FileRows != len(newerIDs) {
		t.Errorf("the recorded load is %q with %d rows, want the newer load's", st.Stamp, st.FileRows)
	}
}
