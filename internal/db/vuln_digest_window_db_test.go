// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// R7W-6 (review round 1 of 0.29.301): which pg_stat_activity rows hold a
// digest window's end back, driven through the production predicate
// (digestHolderSQL) over synthetic rows, so each filter is pinned by the
// row that only it refuses. Removing the role filter survived every test
// before this one: the live tests run every session under one role. The
// reading session's own pid is pg_backend_pid(), so the row that carries it
// is the "this session" row.
func TestDigestHolderTruthTable(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	// One connection for every row: pg_backend_pid() must be the reading
	// session's own.
	conn, err := store.pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Release)
	var me uint32
	var mePID int32
	var db string
	if err := conn.QueryRow(ctx, `SELECT usesysid, pid, current_database() FROM pg_stat_activity WHERE pid = pg_backend_pid()`).Scan(&me, &mePID, &db); err != nil {
		t.Fatal(err)
	}
	start := time.Now().Add(-time.Hour)
	cases := []struct {
		name        string
		datname     string
		usesysid    uint32
		pid         int32
		backendType string
		xactStart   *time.Time
		want        bool
	}{
		{"a client session of this role and database with a transaction open", db, me, mePID + 1, "client backend", &start, true},
		{"another role's session", db, me + 1, mePID + 1, "client backend", &start, false},
		{"another database's session", db + "_elsewhere", me, mePID + 1, "client backend", &start, false},
		{"the reading session itself", db, me, mePID, "client backend", &start, false},
		{"a background worker", db, me, mePID + 1, "autovacuum worker", &start, false},
		{"a session with no transaction open", db, me, mePID + 1, "client backend", nil, false},
	}
	for _, tc := range cases {
		var got bool
		if err := conn.QueryRow(ctx, `SELECT `+digestHolderSQL+`
			FROM (SELECT $1::name AS datname, $2::oid AS usesysid, $3::int AS pid, $4::text AS backend_type, $5::timestamptz AS xact_start) a,
			     (SELECT $6::oid AS usesysid) me`,
			tc.datname, tc.usesysid, tc.pid, tc.backendType, tc.xactStart, me).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != tc.want {
			t.Errorf("digestHolderSQL(%s) = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// R7W-6: a transaction of this role open for longer than the interval is
// named at WARN, with its pid, when it holds the window's end back.
func TestDigestWindowNamesALongOpenTransaction(t *testing.T) {
	openTestStore(t) // migrated
	ctx := context.Background()
	logs := &syncBuffer{}
	store, err := NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	digestCleanup(t, store)
	interval := 200 * time.Millisecond

	if _, _, _, _, err := store.DigestWindow(ctx, interval, 0); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "level=WARN") {
		t.Fatalf("a read with nothing open for long logged a WARN:\n%s", logs.String())
	}
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	var pid int32
	if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	time.Sleep(DigestPublishSlack + interval)
	if _, _, _, _, err := store.DigestWindow(ctx, interval, 0); err != nil {
		t.Fatal(err)
	}
	out := logs.String()
	if !strings.Contains(out, "level=WARN") || !strings.Contains(out, "a transaction open for longer than the digest interval") || !strings.Contains(out, fmt.Sprintf("pid=%d", pid)) {
		t.Errorf("a transaction open for longer than the interval (pid %d) was not named at WARN:\n%s", pid, out)
	}
}

// R7W-4 (review round 1 of 0.29.301): with track_activities off, this
// session's transaction start is not published, and no writer's is when the
// setting is the server's: the window ends at the read's clock less the
// slack. That was silent. It is said at WARN, once until the start can be
// read again. The setting is driven on the store's only connection (a pool
// of one), where it lasts for the session; a role that may not set it (it is
// a superuser setting) is an environment the test cannot run in.
func TestDigestWindowSaysWhenTransactionsCannotBeSeen(t *testing.T) {
	openTestStore(t) // migrated
	ctx := context.Background()
	logs := &syncBuffer{}
	store, err := NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(logs, nil)), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	tracking := func(on bool) {
		t.Helper()
		_, err := store.pool.Exec(ctx, fmt.Sprintf(`SET track_activities = %v`, on))
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "42501" {
			t.Skipf("premise gone on this server: this role may not set track_activities (a superuser setting): %v", err)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	warnings := func() int {
		return strings.Count(logs.String(), "this session's transaction start is not in pg_stat_activity")
	}
	read := func() {
		t.Helper()
		if _, _, _, _, err := store.DigestWindow(ctx, time.Hour, 0); err != nil {
			t.Fatal(err)
		}
	}
	read()
	if n := warnings(); n != 0 {
		t.Fatalf("with tracking on: %d warnings", n)
	}
	tracking(false)
	read()
	read()
	if n := warnings(); n != 1 {
		t.Errorf("two reads with tracking off: %d warnings, want 1 (once until it changes back)", n)
	}
	tracking(true)
	read()
	tracking(false)
	read()
	if n := warnings(); n != 2 {
		t.Errorf("tracking off again after it was seen on: %d warnings in all, want 2", n)
	}
	tracking(true)
}
