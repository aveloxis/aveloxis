// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// lockTestIdleTimeout is the idle_session_timeout of the sessions these
// tests open: what the pool's connections go back to after a lock.
const lockTestIdleTimeout = 2 * time.Second

// idleTimeoutStore opens a store whose every session has
// idle_session_timeout set, as a server, role or database setting would
// set it, with a pool of conns connections.
func idleTimeoutStore(t *testing.T, logs *syncBuffer, conns int32) *PostgresStore {
	t.Helper()
	openTestStore(t) // migrated
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	// %20, not QueryEscape's "+": pgx does not decode "+" as a space here.
	dsn += sep + "options=" + strings.ReplaceAll(url.QueryEscape(fmt.Sprintf("-c idle_session_timeout=%d", lockTestIdleTimeout.Milliseconds())), "+", "%20")
	store, err := NewPostgresStore(context.Background(), dsn, slog.New(slog.NewTextHandler(logs, nil)), conns)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	return store
}

// R3P-1 (review round 3 over 0.29.303): a held lock's session has
// idle_session_timeout off for as long as it holds the lock, for a one-key
// lock and a two-key one alike, and the release puts the session's own
// value back before the connection returns to the pool: the setting never
// reaches a statement that holds no lock.
func TestALockSessionIgnoresTheIdleTimeoutUntilItsRelease(t *testing.T) {
	logs := &syncBuffer{}
	// Two connections: after a release, both can be taken at once, and the
	// lock's own is one of them.
	store := idleTimeoutStore(t, logs, 2)
	ctx := context.Background()
	want := lockTestIdleTimeout.String()
	for _, c := range []struct {
		what string
		take func() (*heldAdvisoryLock, bool, error)
	}{
		{"a one-key lock", func() (*heldAdvisoryLock, bool, error) { return store.tryHoldAdvisoryLock(ctx, 0x52335031) }},
		{"a two-key lock", func() (*heldAdvisoryLock, bool, error) { return store.tryHoldAdvisoryLockPair(ctx, 0x52335031, 1) }},
	} {
		l, held, err := c.take()
		if err != nil || !held {
			t.Fatalf("%s: held %v, err %v", c.what, held, err)
		}
		var during string
		if err := l.conn.QueryRow(ctx, `SHOW idle_session_timeout`).Scan(&during); err != nil {
			t.Fatal(err)
		}
		if during != "0" {
			t.Errorf("%s: its session's idle_session_timeout is %q while it holds the lock; want 0", c.what, during)
		}
		pid := l.conn.Conn().PgConn().PID()
		if err := l.releaseChecked(); err != nil {
			t.Fatalf("%s: the release of a held lock: %v", c.what, err)
		}
		a, err := store.pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		b, err := store.pool.Acquire(ctx)
		if err != nil {
			a.Release()
			t.Fatal(err)
		}
		returned := false
		for _, pc := range []*pgxpool.Conn{a, b} {
			var val string
			if err := pc.QueryRow(ctx, `SHOW idle_session_timeout`).Scan(&val); err != nil {
				a.Release()
				b.Release()
				t.Fatal(err)
			}
			if val != want {
				t.Errorf("%s: after its release, pool connection %d has idle_session_timeout %q; want the session's own %q", c.what, pc.Conn().PgConn().PID(), val, want)
			}
			returned = returned || pc.Conn().PgConn().PID() == pid
		}
		a.Release()
		b.Release()
		if !returned {
			t.Errorf("%s: its connection (pid %d) did not go back to the pool", c.what, pid)
		}
	}
	if out := logs.String(); strings.Contains(out, "level=WARN") {
		t.Errorf("a lock taken and released as it should be logged a WARN:\n%s", out)
	}
}

// R3P-1: a session that cannot turn its idle_session_timeout off keeps the
// lock: the failure is said at WARN, naming the lock, and the lock is held
// and confirmed as before.
func TestALockWhoseSessionCannotTurnTheIdleTimeoutOffIsStillHeld(t *testing.T) {
	logs := &syncBuffer{}
	store := idleTimeoutStore(t, logs, 4)
	ctx := context.Background()
	was := lockSessionIdleTimeoutOffSQL
	lockSessionIdleTimeoutOffSQL = `SET idle_session_timeout = -1` // out of range: refused by the server
	t.Cleanup(func() { lockSessionIdleTimeoutOffSQL = was })

	l, held, err := store.tryHoldAdvisoryLock(ctx, 0x52335032)
	if err != nil || !held {
		t.Fatalf("a lock whose session cannot turn its idle timeout off: held %v, err %v; want held", held, err)
	}
	if err := l.confirm(ctx); err != nil {
		t.Errorf("the lock is not confirmed: %v", err)
	}
	out := logs.String()
	if strings.Count(out, "level=WARN") != 1 || !strings.Contains(out, "could not turn idle_session_timeout off") || !strings.Contains(out, "lock=0x52335032") {
		t.Errorf("want one WARN naming lock 0x52335032 that says its session's idle_session_timeout stays on:\n%s", out)
	}
	if err := l.releaseChecked(); err != nil {
		t.Errorf("the release of a held lock: %v", err)
	}
}

// R3P-1: a SET cut off by the holder's cancelled context (a shutdown) is not
// a refused setting: nothing is said at WARN (the shutdown-classification
// ratchet's rule), and the holder's next statement returns the context's
// error.
func TestALockSessionWhoseSetIsCancelledSaysNothing(t *testing.T) {
	logs := &syncBuffer{}
	store := idleTimeoutStore(t, logs, 4)
	was := lockSessionIdleTimeoutOffSQL
	lockSessionIdleTimeoutOffSQL = `SELECT pg_sleep(30)` // cut off by the cancel below
	t.Cleanup(func() { lockSessionIdleTimeoutOffSQL = was })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	time.AfterFunc(300*time.Millisecond, cancel)
	l, held, err := store.tryHoldAdvisoryLock(ctx, 0x52335033)
	if err != nil || !held {
		t.Fatalf("premise: the lock is taken before the cancel: held %v, err %v", held, err)
	}
	if ctx.Err() == nil {
		t.Fatal("premise: the setting returned before the cancel")
	}
	_ = l.releaseChecked()
	if out := logs.String(); strings.Contains(out, "could not turn idle_session_timeout off") {
		t.Errorf("a setting cut off by a shutdown was said at WARN:\n%s", out)
	}
}

// R3P-4 (review round 3 over 0.29.303): a link cancelled while a statement
// runs on its lock's session (a shutdown during the close) ends that
// session (pgx closes a connection whose statement a context interrupted),
// so the unlock fails. That is the shutdown, not a lost lock: the release
// says nothing at WARN. A lock lost while the link's context is live is
// still said at WARN.
func TestACancelledLinksReleaseIsNotALostLock(t *testing.T) {
	openTestStore(t) // migrated
	ctx := context.Background()
	logs := &syncBuffer{}
	store, err := NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const repo = 7303

	link, cancel := context.WithCancel(ctx)
	defer cancel()
	held, err := store.HoldRepositoryLinkLock(link, repo)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(held.Release)
	conn := held.(*repositoryLinkLock).lock.conn
	time.AfterFunc(200*time.Millisecond, cancel)
	if _, err := conn.Exec(link, `SELECT pg_sleep(30)`); err == nil {
		t.Fatal("premise: the statement the shutdown interrupted returned no error")
	}
	if !conn.Conn().IsClosed() {
		t.Fatal("premise: the interrupted statement left its session open")
	}
	held.Release()
	if out := logs.String(); strings.Contains(out, "level=WARN") {
		t.Errorf("the release of a link cancelled by a shutdown logged a WARN:\n%s", out)
	}

	// Lost while the link's context is live: said at WARN.
	live, err := store.HoldRepositoryLinkLock(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(live.Release)
	pid := live.(*repositoryLinkLock).lock.conn.Conn().PgConn().PID()
	var signalled bool
	if err := store.pool.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&signalled); err != nil || !signalled {
		t.Fatalf("terminating the lock's session %d: %v (%v)", pid, err, signalled)
	}
	for deadline := time.Now().Add(10 * time.Second); linkLockHeld(t, store, repo) != 0; {
		if time.Now().After(deadline) {
			t.Fatal("the terminated session still holds the lock")
		}
		time.Sleep(20 * time.Millisecond)
	}
	live.Release()
	if out := logs.String(); strings.Count(out, "the repository's link lock was not held when the link ended") != 1 || !strings.Contains(out, fmt.Sprintf("repo_id=%d", repo)) {
		t.Errorf("a lock lost while its link's context was live: want one WARN naming repository %d:\n%s", repo, out)
	}
}
