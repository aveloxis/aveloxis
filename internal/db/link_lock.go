// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/aveloxis/aveloxis/internal/model"
)

// linkLockClass is the first key of the two-key advisory lock that every
// link of one repository holds (B5, decided 2026-12-02): "AVLK". The
// second key is the repository's id. The other two-key classes in the
// tree are 0x5C0, 0x617677 to 0x61767A and 0x41564C45 ("AVLE").
const linkLockClass int32 = 0x41564C4B

// linkLockRetry is how long a link waits between tries of a lock another
// link of the repository holds. The wait polls, as the migrate's lock does
// and for its reason: a session blocked inside pg_advisory_lock() holds a
// snapshot and an open transaction for the whole wait, which holds back a
// CREATE INDEX CONCURRENTLY and the digest window's end (oldest open
// transaction). Between tries the waiter holds no connection. A waiter
// starts at most this long after the holder ends; the migrate's lock waits
// the same.
const linkLockRetry = time.Second

// LinkLockSlotDivisor sizes how many link locks a process holds at once:
// one per this many of its pool's connections, at least one (B5R-3, review
// round 1 of 0.29.301). It is serve's charge per collection slot
// (scheduler.perSlotConnections, held equal by
// TestTheLinkLockShareIsServesSlotCharge), and a link runs inside a slot (a
// scan) or in the re-linker. A pool of N connections serves N divided by
// this many slots at their full width, so that many links at once is what
// the pool was sized to carry, and idle lock sessions then hold at most one
// connection in this many: the rest of the process keeps the others. The
// bound before (one fewer than the pool) let idle lock sessions take
// almost all of a throttled pool (database.pool_max_conns 10 with 40
// workers: 9 sessions holding nothing but a lock).
const LinkLockSlotDivisor = 5

// errLinkLockPoolTooSmall: a pool of one connection cannot link, since the
// lock's session holds that one and the link's statements need another.
var errLinkLockPoolTooSmall = errors.New("the connection pool has one connection; a link holds one for its repository's lock and needs another for its statements")

// ErrLinkLockBusy is the error of a link that gives up (LinkLockWait.GiveUp):
// it waited its bound for a lock another link of the repository held
// (B5R-5).
var ErrLinkLockBusy = errors.New("another link of the repository held its link lock for longer than this link waits")

// errLinkLockReleased: the lock was used after its Release, when its
// connection is back in the pool.
var errLinkLockReleased = errors.New("the repository's link lock was already released")

// errCloseNeedsItsLinkLock: MarkStaleVulnerabilitiesResolved was handed no
// lock, one of another store or repository, or one already released.
var errCloseNeedsItsLinkLock = errors.New("a close runs only under the repository's link lock, held by this store, on that lock's own session")

// LinkLockWait is how a link waits for its repository's lock (B5R-5,
// review round 1 of 0.29.301), from before it waits for one of the
// process's lock slots (R2L-1, review round 2). Past WarnAfter the wait is
// said once at WARN, naming the repository and what it waits for: the
// holding session's pid, or the slots, all held; with GiveUp the link then
// stops waiting and HoldRepositoryLinkLock returns ErrLinkLockBusy. The
// zero value waits with neither: a caller that does not say how long a
// link takes cannot say when a wait is long.
type LinkLockWait struct {
	WarnAfter time.Duration
	GiveUp    bool
}

type linkLockWaitKey struct{}

// WithLinkLockWait carries w to the HoldRepositoryLinkLock calls made under
// ctx (the link is internal/linking's, which does not know the bound: the
// collector does, from what a link holds the lock across).
func WithLinkLockWait(ctx context.Context, w LinkLockWait) context.Context {
	return context.WithValue(ctx, linkLockWaitKey{}, w)
}

func linkLockWaitOf(ctx context.Context) LinkLockWait {
	w, _ := ctx.Value(linkLockWaitKey{}).(LinkLockWait)
	return w
}

// HoldRepositoryLinkLock takes the repository's link lock and returns it.
// Every link (internal/linking, for a scan and for a re-link) holds it from
// before its first read of the repository's findings to after its last
// write, so two links of one repository run one after the other: a scan's
// close can no longer take a finding a re-link wrote after the scan read
// what was open (B5).
//
// The lock is a session lock on a connection of its own, because a link is
// several transactions (the findings' write, the close, the mark each
// commit alone). It is taken before the link begins any transaction, so a
// link never waits for it while holding a row lock, and nothing a holder
// waits for waits for it. It is held across the whole link, which includes
// network calls as well as statements: the withdrawal check
// (collector.omittedAdvisoryCheck) reads advisories OSV has not been asked
// about since the answer, six at a time, each bounded by the OSV client's
// timeout, and writes what it reads. A link's statements run on other
// connections of the pool, one at a time (the check's writes are
// serialized under its own mutex, TestTheWithdrawalChecksNotFoundRecordsRunOneAtATime),
// so a holder holds one connection and needs one more. The number of locks this process holds at once is bounded
// (LinkLockSlotDivisor) below the pool's connections, so some holder can
// always get one. In serve, a collection slot is charged five connections
// and a scan uses three (the slot's heartbeat and watchdog, and the scan's
// statements); the lock is the fourth.
//
// Because the lock is a session's and the statements are not, it can be
// lost while the link goes on: the link confirms it (LinkLock.Confirm)
// before the statement a second linker can make wrong, the close, which
// then runs on the lock's own session (MarkStaleVulnerabilitiesResolved,
// R2L-3), and the release says at WARN when it was no longer held (B5R-1).
func (s *PostgresStore) HoldRepositoryLinkLock(ctx context.Context, repoID int64) (model.LinkLock, error) {
	slots, err := s.linkLockSlots()
	if err != nil {
		return nil, err
	}
	// The bound runs from here, before the slot (R2L-1): with every slot
	// held (one, on a pool of under ten connections) by a link that hangs,
	// a wait for a slot is as long as a wait for the lock, and it was
	// silent and without end, the re-linker's included.
	wait := linkLockWaitOf(ctx)
	began := time.Now()
	warned := false
	var warnAt <-chan time.Time
	if wait.WarnAfter > 0 {
		timer := time.NewTimer(wait.WarnAfter)
		defer timer.Stop()
		warnAt = timer.C
	}
	for slotted := false; !slotted; {
		select {
		case slots <- struct{}{}:
			slotted = true
		case <-warnAt:
			warnAt, warned = nil, true
			s.warnLinkLockSlotWait(repoID, time.Since(began), len(slots), cap(slots), wait.GiveUp)
			if wait.GiveUp {
				// No slot was taken, so none is given back.
				return nil, fmt.Errorf("repository %d, after %v waiting for one of this process's %d link lock slots: %w",
					repoID, time.Since(began).Round(time.Second), cap(slots), ErrLinkLockBusy)
			}
		case <-ctx.Done():
			return nil, fmt.Errorf("waiting to lock repository %d for a link: %w", repoID, ctx.Err())
		}
	}
	for {
		// repo_id is BIGSERIAL; the int4 cast aliases ids above 2^31 onto
		// shared locks, which only adds waiting, never loses exclusion.
		lock, held, err := s.tryHoldAdvisoryLockPair(ctx, linkLockClass, int32(repoID))
		if err != nil {
			<-slots
			return nil, fmt.Errorf("locking repository %d for a link: %w", repoID, err)
		}
		if held {
			return &repositoryLinkLock{store: s, lock: lock, repoID: repoID, slots: slots, linkErr: ctx.Err}, nil
		}
		if wait.WarnAfter > 0 && !warned && time.Since(began) >= wait.WarnAfter {
			warned = true
			s.warnLinkLockWait(ctx, repoID, time.Since(began), wait.GiveUp)
			if wait.GiveUp {
				<-slots
				return nil, fmt.Errorf("repository %d, after %v: %w", repoID, time.Since(began).Round(time.Second), ErrLinkLockBusy)
			}
		}
		select {
		case <-ctx.Done():
			<-slots
			return nil, fmt.Errorf("waiting to lock repository %d for a link: %w", repoID, ctx.Err())
		case <-time.After(linkLockRetry):
		}
	}
}

// warnLinkLockSlotWait says, once per wait, that a link has waited past its
// bound for one of the process's link lock slots: every one is held
// (slotsHeld of capacity, read as the bound passed) by links of other
// repositories, so the wait is for one of them to end.
func (s *PostgresStore) warnLinkLockSlotWait(repoID int64, waited time.Duration, slotsHeld, capacity int, givingUp bool) {
	if s.logger == nil {
		return
	}
	then := "the link waits on"
	if givingUp {
		then = "this re-link gives the repository up for this pass"
	}
	s.logger.Warn("vulnerability link: waited longer than a link takes for a link lock slot of this process, every one held by a link of another repository; "+then,
		"repo_id", repoID, "waited", waited.Round(time.Second), "slots_held", slotsHeld, "slots", capacity)
}

// warnLinkLockWait says, once per wait, that a link has waited past its
// bound for its repository's lock, and which session holds it. A failed
// read of the holder is said in the same line; it never stops the wait.
func (s *PostgresStore) warnLinkLockWait(ctx context.Context, repoID int64, waited time.Duration, givingUp bool) {
	if s.logger == nil {
		return
	}
	then := "the link waits on"
	if givingUp {
		then = "this re-link gives the repository up for this pass"
	}
	pid, app, held, err := s.RepositoryLinkLockHolder(ctx, repoID)
	if errors.Is(err, context.Canceled) || ctx.Err() != nil {
		return // a shutdown, not a long wait: the wait returns the context's error next
	}
	switch {
	case err != nil:
		s.logger.Warn("vulnerability link: waited longer than a link takes for the repository's link lock; "+then+" (its holder could not be read)",
			"repo_id", repoID, "waited", waited.Round(time.Second), "error", err)
	case !held:
		s.logger.Warn("vulnerability link: waited longer than a link takes for the repository's link lock, which was just released; "+then,
			"repo_id", repoID, "waited", waited.Round(time.Second))
	default:
		s.logger.Warn("vulnerability link: waited longer than a link takes for the repository's link lock; "+then,
			"repo_id", repoID, "waited", waited.Round(time.Second), "holder_pid", pid, "holder_application_name", app)
	}
}

// RepositoryLinkLockHolder reads which session holds repository repoID's
// link lock in this database: its pid (from pg_locks, which every role
// reads) and its application name (from pg_stat_activity, filtered to this
// database; empty when masked). held is false when no session holds it.
func (s *PostgresStore) RepositoryLinkLockHolder(ctx context.Context, repoID int64) (pid int32, app string, held bool, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT l.pid, COALESCE(a.application_name, '')
		FROM pg_locks l
		LEFT JOIN pg_stat_activity a ON a.pid = l.pid AND a.datname = current_database()
		WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 2
		  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
		  AND l.classid = $1::int4::oid AND l.objid = $2::int4::oid
		LIMIT 1`, linkLockClass, int32(repoID)).Scan(&pid, &app)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, "", false, nil
	}
	if err != nil {
		return 0, "", false, err
	}
	return pid, app, true, nil
}

// repositoryLinkLock is a held link lock (model.LinkLock).
type repositoryLinkLock struct {
	store  *PostgresStore
	lock   *heldAdvisoryLock
	repoID int64
	slots  chan struct{}
	// linkErr is the link's context's Err (the context the lock was taken
	// under): non-nil once the link was cancelled. Read by Release only
	// through heldAdvisoryLock.closedByCancel.
	linkErr func() error
	once    sync.Once
	// released is set by Release before the connection goes back to the
	// pool; nothing is sent on it after.
	released atomic.Bool
}

// Confirm reads, on the lock's own session, whether that session still
// holds the lock (heldAdvisoryLock.confirm). Any error, the session's
// included, is "not confirmed".
func (l *repositoryLinkLock) Confirm(ctx context.Context) error {
	if l.released.Load() {
		return fmt.Errorf("repository %d: %w", l.repoID, errLinkLockReleased)
	}
	if err := l.lock.confirm(ctx); err != nil {
		return fmt.Errorf("repository %d's link lock: %w", l.repoID, err)
	}
	return nil
}

// Release unlocks, frees the process's slot, and says at WARN when the lock
// was no longer held: its session was gone or answered that it did not hold
// it, so whatever the link wrote after that was written without the lock.
// A link whose cancel (a shutdown) ended the lock's session is not said at
// WARN (R3P-4, review round 3 over 0.29.303): a statement its context
// interrupts on the lock's session, the close's, ends that session (pgx
// closes a connection whose statement was cut off), and the unlock then
// fails because of the shutdown, not because the lock was lost while the
// link went on; the link's own error says it was cancelled. That is said
// at DEBUG, and only that (N1, the narrow check over 0.29.304): the
// connection was already closed before the unlock, by the cancel and not by
// a session found gone first, and the link's context is done
// (heldAdvisoryLock.closedByCancel). A lock lost first and cancelled after
// is a WARN, as R3P-4 made it a DEBUG.
func (l *repositoryLinkLock) Release() {
	l.once.Do(func() {
		l.released.Store(true)
		byCancel := l.lock.closedByCancel(l.linkErr)
		err := l.lock.releaseChecked()
		<-l.slots
		if err == nil || l.store.logger == nil {
			return
		}
		if byCancel {
			l.store.logger.Debug("vulnerability link: the link was cancelled and its lock's session ended with it; the unlock was not confirmed",
				"repo_id", l.repoID, "error", err, "cancelled", l.linkErr())
			return
		}
		l.store.logger.Warn("vulnerability link: the repository's link lock was not held when the link ended (its session was terminated, timed out or lost its connection); what the link wrote after that was written without it, except the close, which runs on the lock's own session after confirming it there and is refused once the lock is lost",
			"repo_id", l.repoID, "error", err)
	})
}

// linkLockSlots is the process's bound on held link locks, sized once from
// the pool: one per LinkLockSlotDivisor connections, at least one, and a
// pool of one connection cannot link at all.
func (s *PostgresStore) linkLockSlots() (chan struct{}, error) {
	s.linkSlotsOnce.Do(func() {
		if n := linkLockSlotCount(s.pool.Config().MaxConns); n > 0 {
			s.linkSlots = make(chan struct{}, n)
		}
	})
	if s.linkSlots == nil {
		return nil, errLinkLockPoolTooSmall
	}
	return s.linkSlots, nil
}

// linkLockSlotCount is the bound for a pool of maxConns connections: zero
// for a pool of one (it cannot link), else max(1, maxConns /
// LinkLockSlotDivisor). It is never more than maxConns-1, so a holder can
// always get a connection for its statements.
func linkLockSlotCount(maxConns int32) int {
	if maxConns < 2 {
		return 0
	}
	return max(1, int(maxConns)/LinkLockSlotDivisor)
}
