// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// closeStaleUnderLock is MarkStaleVulnerabilitiesResolved as a link calls
// it: under the repository's link lock, taken before and released after.
func closeStaleUnderLock(ctx context.Context, t *testing.T, store *PostgresStore, repoID int64, seen, preserve []string, selfOnly bool, reasons map[string]string, guard model.DecisionGuard) (int64, error) {
	t.Helper()
	lock, err := store.HoldRepositoryLinkLock(ctx, repoID)
	if err != nil {
		t.Fatalf("taking repository %d's link lock to close its findings: %v", repoID, err)
	}
	defer lock.Release()
	return store.MarkStaleVulnerabilitiesResolved(ctx, lock, repoID, seen, preserve, selfOnly, reasons, guard)
}

// linkLockHeld counts the sessions holding repository repoID's link lock.
func linkLockHeld(t *testing.T, store *PostgresStore, repoID int64) int {
	t.Helper()
	var n int
	if err := store.pool.QueryRow(context.Background(), `
		SELECT count(*) FROM pg_locks
		WHERE locktype = 'advisory' AND granted AND objsubid = 2
		  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND classid = $1::int4::oid AND objid = $2::int4::oid`, linkLockClass, int32(repoID)).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// B5: one link of a repository at a time. A second taker of the same
// repository's lock waits until the first releases; another repository's
// is taken at once; a release is final and may be called twice.
func TestRepositoryLinkLockExcludesOneRepository(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	lock, err := store.HoldRepositoryLinkLock(ctx, 7001)
	if err != nil {
		t.Fatal(err)
	}
	// Registered after the store's Close, so it runs first: a failure below
	// must not leave a held connection for Close to wait on.
	t.Cleanup(lock.Release)
	if n := linkLockHeld(t, store, 7001); n != 1 {
		t.Fatalf("after the lock was taken, %d sessions hold it; want 1", n)
	}
	other, err := store.HoldRepositoryLinkLock(ctx, 7002)
	if err != nil {
		t.Fatalf("another repository's lock: %v", err)
	}
	other.Release()

	wait, cancel := context.WithTimeout(ctx, 3*linkLockRetry)
	second, err := store.HoldRepositoryLinkLock(wait, 7001)
	cancel()
	if err == nil {
		t.Cleanup(second.Release)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a second link of the same repository: %v; want it to wait until its context ended", err)
	}
	got := make(chan error, 1)
	waitCtx, stopWaiting := context.WithTimeout(ctx, 10*linkLockRetry)
	t.Cleanup(stopWaiting)
	go func() {
		r, err := store.HoldRepositoryLinkLock(waitCtx, 7001)
		if err == nil {
			r.Release()
		}
		got <- err
	}()
	lock.Release()
	lock.Release() // a second call changes nothing
	select {
	case err := <-got:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * linkLockRetry):
		t.Fatal("the waiting link did not get the lock after it was released")
	}
	if n := linkLockHeld(t, store, 7001); n != 0 {
		t.Errorf("after every release, %d sessions hold the lock", n)
	}
}

// A holder holds one connection and needs another for its statements, and
// idle lock sessions must not take most of a throttled pool (B5R-3): a
// process holds one lock per LinkLockSlotDivisor connections, at least one.
// With two connections, a second repository's link waits for the first to
// end instead of taking the last connection.
func TestRepositoryLinkLocksLeaveAConnectionForTheirStatements(t *testing.T) {
	openTestStore(t) // migrated
	small, err := NewPostgresStore(context.Background(), os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(io.Discard, nil)), 2)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(small.Close)
	ctx := context.Background()
	held, err := small.HoldRepositoryLinkLock(ctx, 7011)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(held.Release)
	wait, cancel := context.WithTimeout(ctx, 3*linkLockRetry)
	leaked, err := small.HoldRepositoryLinkLock(wait, 7012)
	cancel()
	if err == nil {
		t.Cleanup(leaked.Release)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a second lock on a pool of two: %v; want it to wait", err)
	}
	// The holder can still run a statement.
	stmt, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := small.DatabaseNow(stmt); err != nil {
		t.Fatalf("the holder's statement: %v", err)
	}
	held.Release()
	second, err := small.HoldRepositoryLinkLock(ctx, 7012)
	if err != nil {
		t.Fatalf("the second lock after the first was released: %v", err)
	}
	second.Release()
}

// A pool of one connection cannot hold a lock and run a statement: the
// link is refused, not left to wait for a connection that never frees.
func TestRepositoryLinkLockRefusesAPoolOfOne(t *testing.T) {
	openTestStore(t)
	one, err := NewPostgresStore(context.Background(), os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(io.Discard, nil)), 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(one.Close)
	r, err := one.HoldRepositoryLinkLock(context.Background(), 7021)
	if err == nil {
		t.Cleanup(r.Release)
	}
	if !errors.Is(err, errLinkLockPoolTooSmall) {
		t.Errorf("a link lock on a pool of one: %v; want %v", err, errLinkLockPoolTooSmall)
	}
}

// B5R-3 (review round 1 of 0.29.301): the bound is one lock per
// LinkLockSlotDivisor connections, at least one, never the pool's last
// connection, and none on a pool of one.
func TestLinkLockSlotCountIsAShareOfThePool(t *testing.T) {
	for _, c := range []struct {
		conns int32
		want  int
	}{{0, 0}, {1, 0}, {2, 1}, {LinkLockSlotDivisor, 1}, {2*LinkLockSlotDivisor - 1, 1}, {2 * LinkLockSlotDivisor, 2}, {10, 2}, {40, 8}, {205, 41}} {
		got := linkLockSlotCount(c.conns)
		if got != c.want {
			t.Errorf("a pool of %d connections: %d link locks at once, want %d", c.conns, got, c.want)
		}
		if c.conns >= 2 && got > int(c.conns)-1 {
			t.Errorf("a pool of %d connections: %d link locks would leave a holder no connection", c.conns, got)
		}
	}
}

// The bound through the store: a pool of ten connections (the review's
// throttled example) holds two link locks at once, and a third waits.
func TestAThrottledPoolHoldsAShareOfLinkLocks(t *testing.T) {
	openTestStore(t) // migrated
	pool10, err := NewPostgresStore(context.Background(), os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(io.Discard, nil)), 10)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool10.Close)
	ctx := context.Background()
	for _, repo := range []int64{7041, 7042} {
		l, err := pool10.HoldRepositoryLinkLock(ctx, repo)
		if err != nil {
			t.Fatalf("lock %d of two on a pool of ten: %v", repo, err)
		}
		t.Cleanup(l.Release)
	}
	wait, cancel := context.WithTimeout(ctx, 3*linkLockRetry)
	third, err := pool10.HoldRepositoryLinkLock(wait, 7043)
	cancel()
	if err == nil {
		t.Cleanup(third.Release)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a third link lock on a pool of ten: %v; want it to wait for one of the two", err)
	}
}

// B5R-1: the lock is its session's. Confirm reads it on that session; once
// the session is terminated, Confirm fails and the release says so at WARN,
// naming the repository.
func TestALostLinkLockIsNotConfirmedAndItsReleaseSaysSo(t *testing.T) {
	openTestStore(t) // migrated
	ctx := context.Background()
	logs := &syncBuffer{}
	store, err := NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const repo = 7051
	lock, err := store.HoldRepositoryLinkLock(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lock.Release)
	if err := lock.Confirm(ctx); err != nil {
		t.Fatalf("a held lock was not confirmed: %v", err)
	}
	pid, _, held, err := store.RepositoryLinkLockHolder(ctx, repo)
	if err != nil || !held {
		t.Fatalf("the holder of a held lock: held %v, err %v", held, err)
	}
	var signalled bool
	if err := store.pool.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&signalled); err != nil || !signalled {
		t.Fatalf("terminating the lock's session %d: %v (%v)", pid, err, signalled)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		if _, _, held, err = store.RepositoryLinkLockHolder(ctx, repo); err != nil {
			t.Fatal(err)
		}
		if !held {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the terminated session still holds the lock")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := lock.Confirm(ctx); err == nil {
		t.Error("a lock whose session was terminated was confirmed")
	}
	if strings.Contains(logs.String(), "level=WARN") {
		t.Fatalf("a WARN before the release:\n%s", logs.String())
	}
	lock.Release()
	lock.Release()
	out := logs.String()
	if strings.Count(out, "the repository's link lock was not held when the link ended") != 1 || !strings.Contains(out, fmt.Sprintf("repo_id=%d", repo)) {
		t.Errorf("the release of a lost lock: want one WARN naming repository %d:\n%s", repo, out)
	}
	// A lock held to its release says nothing.
	again, err := store.HoldRepositoryLinkLock(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	again.Release()
	if n := strings.Count(logs.String(), "level=WARN"); n != 1 {
		t.Errorf("a lock held to its release logged a WARN (%d in all):\n%s", n, logs.String())
	}
}

// B5R-5: a wait past its bound is said once at WARN, naming the repository
// and the holding session's pid; a waiter that gives up (the re-linker)
// returns ErrLinkLockBusy there, and one that does not keeps waiting.
func TestALongLinkLockWaitIsNamedAndARelinkGivesUp(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	const repo = 7061
	holder, err := store.HoldRepositoryLinkLock(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(holder.Release)
	pid, _, held, err := store.RepositoryLinkLockHolder(ctx, repo)
	if err != nil || !held {
		t.Fatalf("the holder: held %v, err %v", held, err)
	}
	logs := &syncBuffer{}
	waiter, err := NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(waiter.Close)
	bound := linkLockRetry / 2

	// A scan's wait: named once, and it goes on until its context ends.
	scanCtx, cancel := context.WithTimeout(WithLinkLockWait(ctx, LinkLockWait{WarnAfter: bound}), 4*linkLockRetry)
	l, err := waiter.HoldRepositoryLinkLock(scanCtx, repo)
	cancel()
	if err == nil {
		l.Release()
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a scan's link waiting past its bound: %v; want it to wait on until its context ended", err)
	}
	out := logs.String()
	if strings.Count(out, "waited longer than a link takes") != 1 || !strings.Contains(out, fmt.Sprintf("repo_id=%d", repo)) ||
		!strings.Contains(out, fmt.Sprintf("holder_pid=%d", pid)) || !strings.Contains(out, "the link waits on") {
		t.Errorf("a wait past its bound: want one WARN naming repository %d and holder %d:\n%s", repo, pid, out)
	}

	// A re-link's wait: it gives the repository up at the bound.
	began := time.Now()
	relinkCtx, cancel := context.WithTimeout(WithLinkLockWait(ctx, LinkLockWait{WarnAfter: bound, GiveUp: true}), 10*linkLockRetry)
	l, err = waiter.HoldRepositoryLinkLock(relinkCtx, repo)
	cancel()
	if err == nil {
		l.Release()
	}
	if !errors.Is(err, ErrLinkLockBusy) {
		t.Fatalf("a re-link waiting past its bound: %v; want ErrLinkLockBusy", err)
	}
	if took := time.Since(began); took > bound+2*linkLockRetry {
		t.Errorf("the re-link gave up after %v; want at its bound %v (one poll late at most)", took, bound)
	}
	if n := strings.Count(logs.String(), "this re-link gives the repository up for this pass"); n != 1 {
		t.Errorf("the re-link's give-up: %d WARNs, want 1:\n%s", n, logs.String())
	}
	// Its slot was given back: with the holder gone it takes the lock.
	holder.Release()
	if l, err := waiter.HoldRepositoryLinkLock(WithLinkLockWait(ctx, LinkLockWait{WarnAfter: bound, GiveUp: true}), repo); err != nil {
		t.Errorf("after the holder released: %v", err)
	} else {
		l.Release()
	}
}

// R2L-1 (review round 2 of 0.29.301/302): the wait for one of the process's
// link lock slots is a wait like the lock's. With a pool of six connections
// the process holds one link lock at a time; while one link holds it, a
// re-link of another repository gives up at its bound with ErrLinkLockBusy
// and one WARN naming the full slots, instead of waiting silently until its
// context ends (one hung holder stopped all re-linking); a scan's link is
// named once and goes on waiting.
func TestAWaitForALinkLockSlotIsNamedAndARelinkGivesUp(t *testing.T) {
	openTestStore(t) // migrated
	ctx := context.Background()
	logs := &syncBuffer{}
	const conns = 6
	small, err := NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(logs, nil)), conns)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(small.Close)
	if n := linkLockSlotCount(conns); n != 1 {
		t.Fatalf("a pool of %d connections holds %d link locks at once; this test needs 1", conns, n)
	}
	const repoA, repoB = 7071, 7072
	holder, err := small.HoldRepositoryLinkLock(ctx, repoA)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(holder.Release)
	bound := 500 * time.Millisecond

	// A re-link of another repository: it gives up at its bound.
	began := time.Now()
	relinkCtx, cancel := context.WithTimeout(WithLinkLockWait(ctx, LinkLockWait{WarnAfter: bound, GiveUp: true}), 10*linkLockRetry)
	l, err := small.HoldRepositoryLinkLock(relinkCtx, repoB)
	cancel()
	if err == nil {
		l.Release()
	}
	if !errors.Is(err, ErrLinkLockBusy) {
		t.Fatalf("a re-link waiting past its bound for a link lock slot: %v; want ErrLinkLockBusy", err)
	}
	if took := time.Since(began); took > bound+linkLockRetry {
		t.Errorf("the re-link gave up after %v; want at its bound %v", took, bound)
	}
	out := logs.String()
	if strings.Count(out, "level=WARN") != 1 || !strings.Contains(out, "link lock slot") ||
		!strings.Contains(out, fmt.Sprintf("repo_id=%d", repoB)) || !strings.Contains(out, "slots_held=1") || !strings.Contains(out, "slots=1") ||
		!strings.Contains(out, "this re-link gives the repository up for this pass") {
		t.Errorf("a re-link's give-up on a slot: want one WARN naming repository %d and the full slots (1 of 1):\n%s", repoB, out)
	}
	// The give-up freed nothing it had not taken: the holder's slot is
	// still taken, so a third link still waits for it.
	if n := len(small.linkSlots); n != 1 {
		t.Errorf("after the give-up %d slots are taken; want the holder's 1", n)
		// Put the count right, or the holder's release below waits for
		// a slot that is not there and the test hangs instead of failing.
		for len(small.linkSlots) < 1 {
			small.linkSlots <- struct{}{}
		}
	}

	// A scan's link: named once, and it waits on until its context ends.
	scanCtx, cancel := context.WithTimeout(WithLinkLockWait(ctx, LinkLockWait{WarnAfter: bound}), 3*linkLockRetry)
	l, err = small.HoldRepositoryLinkLock(scanCtx, repoB)
	cancel()
	if err == nil {
		l.Release()
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a scan's link waiting past its bound for a slot: %v; want it to wait on until its context ended", err)
	}
	if n := strings.Count(logs.String(), "link lock slot"); n != 2 {
		t.Errorf("the scan's wait for a slot: %d WARNs naming a slot in all, want 2 (the re-link's and the scan's):\n%s", n, logs.String())
	}
	if !strings.Contains(logs.String(), "the link waits on") {
		t.Errorf("the scan's wait for a slot is not said to go on:\n%s", logs.String())
	}

	// Once the holder is done the slot is free and the link takes it.
	holder.Release()
	if l, err := small.HoldRepositoryLinkLock(WithLinkLockWait(ctx, LinkLockWait{WarnAfter: bound, GiveUp: true}), repoB); err != nil {
		t.Errorf("after the holder released: %v", err)
	} else {
		l.Release()
	}
}

// R2L-3 (review round 2 of 0.29.301/302): the close runs on the link lock's
// own session. It is refused without the repository's lock (none, another
// repository's, another store's, one released), and once the lock's
// session is gone, after a confirmation that passed, it fails and closes
// nothing: on a connection of its own, as before, it closed unlocked.
func TestTheCloseRunsOnlyOnItsLinkLocksSession(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := relinkRepo(t, store, "close-on-lock-session", false)
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{{VulnID: "GHSA-r2l3-close",
		PackageName: "p", PackagePurl: "pkg:npm/p@1.0.0", Ecosystem: "npm", Source: "osv.dev"}}); err != nil {
		t.Fatal(err)
	}
	open := func() bool {
		t.Helper()
		var n int
		if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.repo_deps_vulnerabilities
			WHERE repo_id = $1 AND resolved_at IS NULL`, repoID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	}
	closeWith := func(lock model.LinkLock) error {
		_, err := store.MarkStaleVulnerabilitiesResolved(ctx, lock, repoID, nil, nil, false, nil, model.DecisionGuard{})
		return err
	}

	// No lock, and a lock of another repository.
	if err := closeWith(nil); !errors.Is(err, errCloseNeedsItsLinkLock) {
		t.Errorf("a close with no lock: %v; want %v", err, errCloseNeedsItsLinkLock)
	}
	other, err := store.HoldRepositoryLinkLock(ctx, repoID+1)
	if err != nil {
		t.Fatal(err)
	}
	if err := closeWith(other); !errors.Is(err, errCloseNeedsItsLinkLock) {
		t.Errorf("a close under another repository's lock: %v; want %v", err, errCloseNeedsItsLinkLock)
	}
	other.Release()
	// Another store's lock of the same repository.
	second, err := NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	foreign, err := second.HoldRepositoryLinkLock(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	if err := closeWith(foreign); !errors.Is(err, errCloseNeedsItsLinkLock) {
		t.Errorf("a close under another store's lock: %v; want %v", err, errCloseNeedsItsLinkLock)
	}
	foreign.Release()
	// A released lock.
	released, err := store.HoldRepositoryLinkLock(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	released.Release()
	if err := closeWith(released); !errors.Is(err, errCloseNeedsItsLinkLock) {
		t.Errorf("a close under a released lock: %v; want %v", err, errCloseNeedsItsLinkLock)
	}
	if err := released.Confirm(ctx); !errors.Is(err, errLinkLockReleased) {
		t.Errorf("a released lock's confirmation: %v; want %v", err, errLinkLockReleased)
	}
	if !open() {
		t.Fatal("a refused close closed the finding")
	}

	// The lock is confirmed, then its session is terminated before the
	// close: the close fails on that session and closes nothing.
	lock, err := store.HoldRepositoryLinkLock(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lock.Release)
	if err := lock.Confirm(ctx); err != nil {
		t.Fatalf("a held lock was not confirmed: %v", err)
	}
	pid, _, held, err := store.RepositoryLinkLockHolder(ctx, repoID)
	if err != nil || !held {
		t.Fatalf("the holder of a held lock: held %v, err %v", held, err)
	}
	var signalled bool
	if err := store.pool.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&signalled); err != nil || !signalled {
		t.Fatalf("terminating the lock's session %d: %v (%v)", pid, err, signalled)
	}
	for deadline := time.Now().Add(10 * time.Second); ; {
		if _, _, held, err = store.RepositoryLinkLockHolder(ctx, repoID); err != nil {
			t.Fatal(err)
		}
		if !held {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the terminated session still holds the lock")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := closeWith(lock); err == nil {
		t.Error("a close whose lock's session was terminated after its confirmation ran")
	}
	if !open() {
		t.Error("a close whose lock was lost after its confirmation closed the finding: it ran without the lock")
	}

	// Under its own held lock it closes.
	lock.Release()
	if n, err := closeStaleUnderLock(ctx, t, store, repoID, nil, nil, false, nil, model.DecisionGuard{}); err != nil || n != 1 {
		t.Errorf("a close under the repository's held lock: closed %d, err %v; want 1", n, err)
	}
}

// R2L-5: an enrichment source's lock is confirmed on its own session as the
// link lock is (one check, heldAdvisoryLock.confirm, for a one-key lock as
// for a two-key one); once that session is terminated, Confirm fails and
// the release says so at WARN, naming the source. A lock held to its release
// says nothing, and a released lock is not confirmed.
func TestALostSourceLockIsNotConfirmedAndItsReleaseSaysSo(t *testing.T) {
	openTestStore(t) // migrated
	ctx := context.Background()
	logs := &syncBuffer{}
	store, err := NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const source = SourceEUVD
	held, ok, err := store.HoldAdvisorySourceLock(ctx, source)
	if err != nil || !ok {
		t.Fatalf("the source's lock: held %v, err %v", ok, err)
	}
	t.Cleanup(held.Release)
	if err := held.Confirm(ctx); err != nil {
		t.Fatalf("a held source lock was not confirmed: %v", err)
	}
	sl := held.(*advisorySourceLock)
	pid := sl.lock.conn.Conn().PgConn().PID()
	var signalled bool
	if err := store.pool.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, pid).Scan(&signalled); err != nil || !signalled {
		t.Fatalf("terminating the lock's session %d: %v (%v)", pid, err, signalled)
	}
	// Once the server has ended it, another session can take the lock.
	for deadline := time.Now().Add(10 * time.Second); ; {
		again, ok, err := store.HoldAdvisorySourceLock(ctx, source)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			again.Release()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the terminated session still holds the source's lock")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := held.Confirm(ctx); err == nil {
		t.Error("a source lock whose session was terminated was confirmed")
	}
	if strings.Contains(logs.String(), "level=WARN") {
		t.Fatalf("a WARN before the release:\n%s", logs.String())
	}
	held.Release()
	held.Release()
	out := logs.String()
	if strings.Count(out, "the source's lock was not held when its load ended") != 1 || !strings.Contains(out, "source="+source) {
		t.Errorf("the release of a lost source lock: want one WARN naming source %s:\n%s", source, out)
	}
	if err := held.Confirm(ctx); err == nil {
		t.Error("a released source lock was confirmed")
	}
	// Held to its release: confirmed, and nothing said.
	kept, ok, err := store.HoldAdvisorySourceLock(ctx, source)
	if err != nil || !ok {
		t.Fatalf("the source's lock again: held %v, err %v", ok, err)
	}
	if err := kept.Confirm(ctx); err != nil {
		t.Errorf("a held source lock was not confirmed: %v", err)
	}
	kept.Release()
	if n := strings.Count(logs.String(), "level=WARN"); n != 1 {
		t.Errorf("a source lock held to its release logged a WARN (%d in all):\n%s", n, logs.String())
	}
}
