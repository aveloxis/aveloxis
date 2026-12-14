// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/aveloxis/aveloxis/internal/model"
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

// terminateLockSession ends the backend whose session holds lock and waits
// until the server has let the lock go (a terminated backend's locks are
// released as it exits, not at the signal).
func terminateLockSession(t *testing.T, store *PostgresStore, l *heldAdvisoryLock, stillHeld func() bool) {
	t.Helper()
	pid := l.conn.Conn().PgConn().PID()
	var signalled bool
	if err := store.pool.QueryRow(context.Background(), `SELECT pg_terminate_backend($1)`, pid).Scan(&signalled); err != nil || !signalled {
		t.Fatalf("terminating the lock's session %d: %v (%v)", pid, err, signalled)
	}
	for deadline := time.Now().Add(10 * time.Second); stillHeld(); {
		if time.Now().After(deadline) {
			t.Fatalf("the terminated session %d still holds the lock", pid)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// N1 (the narrow check over 0.29.304): the DEBUG rule of R3P-4 read only
// whether the link was cancelled by the time of its release. A lock LOST
// FIRST, with the link cancelled afterwards (a shutdown that comes after a
// terminated session, a timed-out one, a broken socket), was then said at
// DEBUG, and the only record that the link wrote without its lock was
// gone. It is said at WARN, whatever read the dead session before the
// cancel: nothing (pgx does not know a server-terminated idle session is
// gone until something reads from it, so the unlock is the first read),
// the link's confirm, or the close.
func TestALinkLockLostBeforeItsLinkWasCancelledIsSaidAtWarn(t *testing.T) {
	openTestStore(t) // migrated
	for i, c := range []struct {
		what string
		// read is what the link sends on the dead session before the
		// cancel, under the link's still-live context; nil sends nothing.
		read func(ctx context.Context, store *PostgresStore, held model.LinkLock, repo int64) error
	}{
		{"nothing read the dead session", nil},
		{"the link's confirm read it", func(ctx context.Context, _ *PostgresStore, held model.LinkLock, _ int64) error {
			return held.Confirm(ctx)
		}},
		{"the close read it", func(ctx context.Context, store *PostgresStore, held model.LinkLock, repo int64) error {
			_, err := store.MarkStaleVulnerabilitiesResolved(ctx, held, repo, nil, nil, false, nil, model.DecisionGuard{})
			return err
		}},
	} {
		t.Run(c.what, func(t *testing.T) {
			logs := &syncBuffer{}
			store, err := NewPostgresStore(context.Background(), os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(store.Close)
			repo := int64(7305 + i)
			link, cancel := context.WithCancel(context.Background())
			defer cancel()
			held, err := store.HoldRepositoryLinkLock(link, repo)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(held.Release)
			lock := held.(*repositoryLinkLock).lock
			terminateLockSession(t, store, lock, func() bool { return linkLockHeld(t, store, repo) != 0 })
			if c.read != nil {
				if err := c.read(link, store, held, repo); err == nil {
					t.Fatal("premise: a statement on the terminated session succeeded")
				}
				if !lock.conn.Conn().IsClosed() {
					t.Fatal("premise: the failed read left the connection open")
				}
			} else if lock.conn.Conn().IsClosed() {
				t.Fatal("premise: pgx knew the terminated session was gone before anything read it")
			}
			cancel() // the shutdown, after the lock was lost
			held.Release()
			out := logs.String()
			if strings.Count(out, "level=WARN") != 1 || !strings.Contains(out, "the repository's link lock was not held when the link ended") || !strings.Contains(out, fmt.Sprintf("repo_id=%d", repo)) {
				t.Errorf("a link lock lost before its link was cancelled: want one WARN naming repository %d:\n%s", repo, out)
			}
			if strings.Contains(out, "the link was cancelled and its lock's session ended with it") {
				t.Errorf("a link lock lost before its link was cancelled was said as a shutdown:\n%s", out)
			}
		})
	}
}

// lockedSource is the source whose lock the db package's tests take (L2,
// review of 0.29.305). Each test binary runs in a database of its own
// (testdb.Main: aveloxis_t_<pid>_<random>), and advisory locks are per
// database, so no other package's tests can hold this lock. Within this
// package, a lock a test just ended can still be held for a moment by its
// exiting backend, which is what waitSourceLockFree waits out before a
// try-once take. The CVE source is kept from that round; any source would
// serve.
const lockedSource = SourceCVE

// waitSourceLockFree waits until no session holds the source's lock: one a
// test just ended may be held a moment longer by a backend that is exiting.
// It reads pg_locks and takes nothing.
func waitSourceLockFree(t *testing.T, store *PostgresStore, source string) {
	t.Helper()
	key := int64(-1)
	for i, name := range AdvisorySources {
		if name == source {
			key = advisorySourceLockBase + int64(i)
		}
	}
	if key < 0 {
		t.Fatalf("%q is not an enrichment source", source)
	}
	for deadline := time.Now().Add(10 * time.Second); ; {
		var held bool
		if err := store.pool.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_locks
			WHERE locktype = 'advisory' AND granted AND objsubid = 1
			  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			  AND classid = $1::bigint::oid AND objid = $2::bigint::oid)`, key>>32, key&0xFFFFFFFF).Scan(&held); err != nil {
			t.Fatal(err)
		}
		if !held {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the lock of source %s is still held after 10 s", source)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// N3 (the narrow check over 0.29.304): an enrichment source's lock has the
// link lock's rule. A shutdown that cuts off a statement on the lock's own
// session (the SET that turns its idle timeout off, here) ends that
// session, and the release's unlock then fails because of the shutdown:
// that is said at DEBUG, not as a lost lock. A lock lost while the load's
// context was live, cancelled after, is still a WARN.
func TestASourceLocksReleaseAfterACancelIsNotALostLock(t *testing.T) {
	openTestStore(t) // migrated
	newStore := func(t *testing.T, logs *syncBuffer) *PostgresStore {
		store, err := NewPostgresStore(context.Background(), os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(store.Close)
		return store
	}
	sourceLockHeld := func(store *PostgresStore, source string) func() bool {
		return func() bool {
			again, ok, err := store.HoldAdvisorySourceLock(context.Background(), source)
			if err != nil {
				t.Fatal(err)
			}
			if ok {
				again.Release()
			}
			return !ok
		}
	}

	t.Run("the shutdown cut off the lock's own statement", func(t *testing.T) {
		logs := &syncBuffer{}
		store := newStore(t, logs)
		waitSourceLockFree(t, store, lockedSource)
		was := lockSessionIdleTimeoutOffSQL
		lockSessionIdleTimeoutOffSQL = `SELECT pg_sleep(30)` // cut off by the cancel below
		t.Cleanup(func() { lockSessionIdleTimeoutOffSQL = was })
		load, cancel := context.WithCancel(context.Background())
		defer cancel()
		time.AfterFunc(300*time.Millisecond, cancel)
		held, ok, err := store.HoldAdvisorySourceLock(load, lockedSource)
		if err != nil || !ok {
			t.Fatalf("premise: the lock is taken before the cancel: held %v, err %v", ok, err)
		}
		t.Cleanup(held.Release)
		if load.Err() == nil || !held.(*advisorySourceLock).lock.conn.Conn().IsClosed() {
			t.Fatal("premise: the cancel cut off the statement on the lock's session and closed it")
		}
		held.Release()
		out := logs.String()
		if strings.Contains(out, "level=WARN") {
			t.Errorf("the release of a source lock whose session a shutdown ended logged a WARN:\n%s", out)
		}
		if !strings.Contains(out, "level=DEBUG") || !strings.Contains(out, "source="+lockedSource) {
			t.Errorf("want the shutdown's unconfirmed unlock said at DEBUG, naming source %s:\n%s", lockedSource, out)
		}
	})

	t.Run("lost while the load ran, cancelled after", func(t *testing.T) {
		logs := &syncBuffer{}
		store := newStore(t, logs)
		// The first subtest's lock session was closed, not pooled: its
		// backend may still hold the lock for a moment as it exits.
		waitSourceLockFree(t, store, lockedSource)
		load, cancel := context.WithCancel(context.Background())
		defer cancel()
		held, ok, err := store.HoldAdvisorySourceLock(load, lockedSource)
		if err != nil || !ok {
			t.Fatalf("the source's lock: held %v, err %v", ok, err)
		}
		t.Cleanup(held.Release)
		terminateLockSession(t, store, held.(*advisorySourceLock).lock, sourceLockHeld(store, lockedSource))
		cancel()
		held.Release()
		out := logs.String()
		if strings.Count(out, "level=WARN") != 1 || !strings.Contains(out, "the source's lock was not held when its load ended") || !strings.Contains(out, "source="+lockedSource) {
			t.Errorf("a source lock lost before its load was cancelled: want one WARN naming source %s:\n%s", lockedSource, out)
		}
	})
}

// N2 (the narrow check over 0.29.304): a RESET of the lock session's
// idle_session_timeout that fails closes the connection instead of handing
// it back to the pool with the lock's setting still on it. Its backend pid
// is never seen from the pool again.
func TestAFailedResetClosesTheLocksConnection(t *testing.T) {
	logs := &syncBuffer{}
	store := idleTimeoutStore(t, logs, 2)
	ctx := context.Background()
	was := lockSessionIdleTimeoutResetSQL
	lockSessionIdleTimeoutResetSQL = `RESET aveloxis_no_such_setting` // refused by the server (42704)
	t.Cleanup(func() { lockSessionIdleTimeoutResetSQL = was })

	l, held, err := store.tryHoldAdvisoryLock(ctx, 0x52335034)
	if err != nil || !held || !l.idleOff {
		t.Fatalf("premise: a lock whose session turned its idle timeout off: held %v, idleOff %v, err %v", held, l != nil && l.idleOff, err)
	}
	pid := l.conn.Conn().PgConn().PID()
	if err := l.releaseChecked(); err != nil {
		t.Fatalf("the unlock of a held lock: %v", err)
	}
	// Both of the pool's connections at once, three times: the lock's
	// would be one of them if it had gone back.
	for range 3 {
		a, err := store.pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		b, err := store.pool.Acquire(ctx)
		if err != nil {
			a.Release()
			t.Fatal(err)
		}
		for _, pc := range []*pgxpool.Conn{a, b} {
			var got uint32
			if err := pc.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&got); err != nil {
				a.Release()
				b.Release()
				t.Fatal(err)
			}
			if got == pid {
				t.Errorf("the connection whose RESET failed (pid %d) went back to the pool", pid)
			}
		}
		a.Release()
		b.Release()
	}
	out := logs.String()
	if strings.Count(out, "could not reset idle_session_timeout") != 1 || !strings.Contains(out, "lock=0x52335034") {
		t.Errorf("want one WARN naming lock 0x52335034 that says its RESET failed:\n%s", out)
	}
}

// N4 (the narrow check over 0.29.304): a server that refuses the SET
// refuses it for every lock (a PostgreSQL before 14 has no such setting,
// 42704, and a proxy that refuses SET refuses it every time), so the WARN
// is said once per store, not once per lock: on such a server it was one
// WARN per repository scan. Every lock is still held.
func TestARefusedIdleTimeoutSetIsSaidOncePerStore(t *testing.T) {
	logs := &syncBuffer{}
	store := idleTimeoutStore(t, logs, 4)
	ctx := context.Background()
	was := lockSessionIdleTimeoutOffSQL
	lockSessionIdleTimeoutOffSQL = `SET aveloxis_no_such_setting = 0` // refused by the server (42704)
	t.Cleanup(func() { lockSessionIdleTimeoutOffSQL = was })
	for i := range 3 {
		l, held, err := store.tryHoldAdvisoryLockPair(ctx, 0x52335035, int32(i))
		if err != nil || !held {
			t.Fatalf("lock %d: held %v, err %v; want held", i, held, err)
		}
		if err := l.confirm(ctx); err != nil {
			t.Errorf("lock %d is not confirmed: %v", i, err)
		}
		if err := l.releaseChecked(); err != nil {
			t.Errorf("the release of held lock %d: %v", i, err)
		}
	}
	if out := logs.String(); strings.Count(out, "level=WARN") != 1 || strings.Count(out, "could not turn idle_session_timeout off") != 1 {
		t.Errorf("three locks on a server that refuses the SET: want one WARN:\n%s", out)
	}
	// A second store (another connection pool) says it again.
	logs2 := &syncBuffer{}
	other := idleTimeoutStore(t, logs2, 4)
	l, held, err := other.tryHoldAdvisoryLockPair(ctx, 0x52335035, 9)
	if err != nil || !held {
		t.Fatalf("the second store's lock: held %v, err %v", held, err)
	}
	_ = l.releaseChecked()
	if out := logs2.String(); strings.Count(out, "could not turn idle_session_timeout off") != 1 {
		t.Errorf("the second store's first refused SET: want one WARN:\n%s", out)
	}
}

// L4 (review of 0.29.305): a context already done when the SET is sent (a
// deadline that expired between the lock and the SET) is a shutdown, not a
// server that refuses the SET. pgx returns the context's error without
// sending the SET and without closing the connection, so the SET's error
// was taken for a refusal: said at WARN, and the pool's one WARN spent, so a
// real refusal later was said only at DEBUG. Nothing is said for it now,
// and the WARN is left for a refusal.
func TestADoneContextAtTheSetIsNotARefusal(t *testing.T) {
	ctx := context.Background()
	for i, c := range []struct {
		what string
		ctx  func() (context.Context, context.CancelFunc)
	}{
		{"a deadline that expired", func() (context.Context, context.CancelFunc) {
			return context.WithDeadline(ctx, time.Now().Add(-time.Second))
		}},
		{"a cancel", func() (context.Context, context.CancelFunc) {
			done, cancel := context.WithCancel(ctx)
			cancel()
			return done, cancel
		}},
	} {
		t.Run(c.what, func(t *testing.T) {
			logs := &syncBuffer{}
			store := idleTimeoutStore(t, logs, 4)
			l, held, err := store.tryHoldAdvisoryLock(ctx, 0x52335037+int64(i))
			if err != nil || !held {
				t.Fatalf("the lock: held %v, err %v", held, err)
			}
			t.Cleanup(l.release)
			done, cancel := c.ctx()
			again := &heldAdvisoryLock{conn: l.conn, id: l.id, logger: store.logger}
			store.keepLockSessionAlive(done, again)
			cancel()
			if l.conn.Conn().IsClosed() {
				t.Fatal("premise: the SET under a done context left the connection open")
			}
			if again.idleOff || again.lostLive.Load() {
				t.Errorf("a SET under a done context turned the timeout off (%v) or lost the session (%v)", again.idleOff, again.lostLive.Load())
			}
			if out := logs.String(); strings.Contains(out, "level=WARN") {
				t.Errorf("a SET under a done context was said as a refusal:\n%s", out)
			}
			if store.idleOffRefusalSaid.Load() {
				t.Error("a SET under a done context spent the pool's one WARN of a refused SET")
			}
			// A refusal after it is still said at WARN.
			was := lockSessionIdleTimeoutOffSQL
			lockSessionIdleTimeoutOffSQL = `SET aveloxis_no_such_setting = 0` // refused by the server (42704)
			t.Cleanup(func() { lockSessionIdleTimeoutOffSQL = was })
			refused, held, err := store.tryHoldAdvisoryLockPair(ctx, 0x52335037, int32(i))
			if err != nil || !held {
				t.Fatalf("the lock the server refuses the SET for: held %v, err %v", held, err)
			}
			refused.release()
			if out := logs.String(); strings.Count(out, "level=WARN") != 1 || strings.Count(out, "could not turn idle_session_timeout off") != 1 {
				t.Errorf("a refused SET after a SET under a done context: want its one WARN:\n%s", out)
			}
		})
	}
}

// N1: a failure the server sent as it ended the session (a FATAL: a
// terminated backend, an idle_session_timeout) says the session was lost
// by the server, so it is a lost lock even when the context the statement
// ran under was cancelled by then; a failure under a cancelled context
// that is not one is the cancel's own. A failure that left the connection
// open (a statement error) says nothing of the session.
func TestASessionTheServerEndedIsLostEvenUnderACancel(t *testing.T) {
	openTestStore(t) // migrated
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	l, held, err := store.tryHoldAdvisoryLock(ctx, 0x52335036)
	if err != nil || !held {
		t.Fatalf("the lock: held %v, err %v", held, err)
	}
	t.Cleanup(l.release)
	open := &heldAdvisoryLock{conn: l.conn}
	_, stmtErr := l.conn.Exec(ctx, `SELECT 1/0`)
	if stmtErr == nil || l.conn.Conn().IsClosed() {
		t.Fatalf("premise: a statement error that leaves the session open (%v)", stmtErr)
	}
	open.sessionFailed(ctx, stmtErr)
	if open.lostLive.Load() {
		t.Error("a statement error on a live session was taken for a lost session")
	}
	stillHeld := func() bool {
		var n int
		if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted AND objsubid = 1
			AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
			AND objid = $1::bigint::oid`, int64(0x52335036)).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n != 0
	}
	terminateLockSession(t, store, l, stillHeld)
	_, fatal := l.conn.Exec(ctx, `SELECT 1`)
	var pgErr *pgconn.PgError
	if !errors.As(fatal, &pgErr) || pgErr.SeverityUnlocalized != "FATAL" || !l.conn.Conn().IsClosed() {
		t.Fatalf("premise: the first read of a terminated session returns the server's FATAL and closes the connection: %v (closed %v)", fatal, l.conn.Conn().IsClosed())
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	byServer := &heldAdvisoryLock{conn: l.conn}
	byServer.sessionFailed(cancelled, fatal)
	if !byServer.lostLive.Load() {
		t.Errorf("the server's FATAL (%v) under a cancelled context was taken for the cancel's own failure", fatal)
	}
	if byServer.closedByCancel(cancelled.Err) {
		t.Error("a session the server ended is a lost lock, not a cancel")
	}
	byCancel := &heldAdvisoryLock{conn: l.conn}
	byCancel.sessionFailed(cancelled, fmt.Errorf("timeout: %w", context.Canceled))
	if byCancel.lostLive.Load() || !byCancel.closedByCancel(cancelled.Err) {
		t.Error("a failure that is the cancel's own, on a closed connection under a cancelled context, is not the cancel's")
	}
	if byCancel.closedByCancel(ctx.Err) {
		t.Error("a closed connection under a live context was taken for a cancel")
	}
}

// serverEndedSession reads the unlocalized severity (lc_messages localizes
// the other: "FATAL" is "SCHWERWIEGEND" under German messages).
func TestServerEndedSessionReadsTheUnlocalizedSeverity(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{&pgconn.PgError{Severity: "SCHWERWIEGEND", SeverityUnlocalized: "FATAL", Code: "57P01"}, true},
		{&pgconn.PgError{Severity: "PANIK", SeverityUnlocalized: "PANIC"}, true},
		{fmt.Errorf("confirming: %w", &pgconn.PgError{Severity: "FATAL"}), true}, // a server that sent no unlocalized severity
		{&pgconn.PgError{Severity: "FATAL", SeverityUnlocalized: "ERROR", Code: "22012"}, false},
		{&pgconn.PgError{Severity: "ERROR", Code: "42704"}, false},
		{fmt.Errorf("timeout: %w", context.Canceled), false},
		{errors.New("unexpected EOF"), false},
	} {
		if got := serverEndedSession(c.err); got != c.want {
			t.Errorf("serverEndedSession(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}
