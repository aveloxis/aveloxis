// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// sourceLockSession is the pid of the session holding an enrichment
// source's lock (db.HoldAdvisorySourceLock: the one-key advisory lock
// "AVLXSRC\x00" plus the source's place in db.AdvisorySources, which
// pg_locks shows as classid = its high 32 bits, objid = its low 32,
// objsubid = 1), and whether one holds it.
func sourceLockSession(t *testing.T, store *db.PostgresStore, source string) (int32, bool) {
	t.Helper()
	at := -1
	for i, s := range db.AdvisorySources {
		if s == source {
			at = i
		}
	}
	if at < 0 {
		t.Fatalf("%q is not an enrichment source", source)
	}
	key := int64(0x41564C5853524300) + int64(at)
	var pid int32
	err := store.Pool().QueryRow(context.Background(), `
		SELECT COALESCE((SELECT pid FROM pg_locks
		                 WHERE locktype = 'advisory' AND granted AND objsubid = 1
		                   AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
		                   AND classid = $1::bigint::oid AND objid = $2::bigint::oid LIMIT 1), 0)`,
		key>>32, key&0xFFFFFFFF).Scan(&pid)
	if err != nil {
		t.Fatal(err)
	}
	return pid, pid != 0
}

// R2L-5 (review round 2 of 0.29.301/302): an enrichment source's lock is a
// session's, like the link lock (B5R-1), and a load fetches for minutes
// (the CVE list's archive) with that session idle, then applies on other
// connections. A lock lost in between (idle_session_timeout, a terminated
// backend, a broken socket) let a second loader of the source apply its
// file concurrently: two snapshots interleaved can clear what the newer one
// asserts. The load now confirms the lock before it applies, applies
// nothing once it is lost, and the release says so at WARN.
func TestALoadWhoseSourceLockWasLostAppliesNothing(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logs := &lockedBuffer{}
	store, err := db.NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const source = db.SourceKEV
	// The load starts the source's first-load hold and may write its
	// state: what was not there before the test is removed after it.
	var hadState, hadHold bool
	if err := store.Pool().QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM aveloxis_ops.advisory_source_state WHERE source = $1),
		EXISTS (SELECT 1 FROM aveloxis_ops.program_markers WHERE marker = $2)`, source, "advisory_hold_"+source).Scan(&hadState, &hadHold); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if !hadState {
			_, _ = store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_ops.advisory_source_state WHERE source = $1`, source)
		}
		if !hadHold {
			_, _ = store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_ops.program_markers WHERE marker = $1`, "advisory_hold_"+source)
		}
	})
	applied := false
	read := func(ctx context.Context, _ enrichStore, _ *slog.Logger, _ db.AdvisorySourceState, _ EnrichOptions) (sourceFile, error) {
		// The fetch is over; the lock's session is lost before the apply.
		pid, held := sourceLockSession(t, store, source)
		if !held {
			t.Fatal("the load reads its file without holding the source's lock")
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
		return sourceFile{stamp: "r2l5-lost", rows: 1, apply: func(context.Context, db.SourceLock, db.ClearGuard) (db.AdvisoryFactLoad, error) {
			applied = true
			return db.AdvisoryFactLoad{}, nil
		}}, nil
	}
	before, err := store.GetAdvisorySourceState(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	_, loadErr := loadSource(ctx, store, slog.New(slog.NewTextHandler(logs, nil)), source, EnrichOptions{}, read, nil)
	if applied {
		t.Error("a load whose source lock was lost before its apply applied its file: a second loader of the source could have been applying too")
	}
	if loadErr == nil {
		t.Error("a load whose source lock was lost returned no error; want it to fail, to be tried again")
	}
	after, err := store.GetAdvisorySourceState(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	if after.Stamp != before.Stamp {
		t.Errorf("the lost load recorded its file %q as applied (was %q)", after.Stamp, before.Stamp)
	}
	out := logs.String()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, fmt.Sprintf("source=%s", source)) || !strings.Contains(out, "lock was not held") {
		t.Errorf("no WARN naming source %s says its lock was not held at release:\n%s", source, out)
	}
}
