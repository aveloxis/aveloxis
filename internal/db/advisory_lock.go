// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// advisoryUnlockTimeout bounds the unlock a held lock's release sends: it
// runs on a fresh context, because the caller's may be the one that was
// just canceled (the v0.27.130 lesson).
const advisoryUnlockTimeout = 10 * time.Second

// lockSessionIdleTimeoutOffSQL turns idle_session_timeout off for the
// session that has just taken a lock (keepLockSessionAlive). A variable only
// so that a test can make it fail; nothing else assigns it.
var lockSessionIdleTimeoutOffSQL = `SET idle_session_timeout = 0`

// lockSessionIdleTimeoutResetSQL puts the session's own idle_session_timeout
// back before a lock's connection returns to the pool (releaseChecked). A
// variable only so that a test can make it fail; nothing else assigns it.
var lockSessionIdleTimeoutResetSQL = `RESET idle_session_timeout`

// heldAdvisoryLock is a session-level advisory lock and the pool connection
// whose session holds it. The lock lives exactly as long as that session, so
// work that must happen only while the lock is held runs on conn: if the
// session dies, the work fails instead of running unlocked.
type heldAdvisoryLock struct {
	conn *pgxpool.Conn
	id   int64
	// pair, when set, makes it the two-key lock (class, key) instead of
	// id: the two-key space is the server's other one, apart from every
	// one-key lock (a repository's link lock, B5).
	pair *[2]int32
	// idleOff: the session's idle_session_timeout was turned off when the
	// lock was taken, and the release puts it back before the connection
	// returns to the pool.
	idleOff bool
	// lostLive: a statement on the lock's session found the session gone
	// while the context it ran under was live, or the server said it had
	// ended the session (sessionFailed). The lock was lost before any
	// cancel, so the release says so at WARN whatever the holder's context
	// is by then (closedByCancel).
	lostLive atomic.Bool
	logger   *slog.Logger
}

// name is how a log line names the lock.
func (l *heldAdvisoryLock) name() string {
	if l.pair != nil {
		return fmt.Sprintf("(%#x, %d)", l.pair[0], l.pair[1])
	}
	return fmt.Sprintf("%#x", l.id)
}

// keepLockSessionAlive turns idle_session_timeout off on the session that
// has just taken l (R3P-1, review round 3 over 0.29.303). A held lock's
// session sits idle while its holder works on other connections: a source's
// load fetches for minutes, a link waits on OSV. A server, role or database
// idle_session_timeout shorter than that ended the session (57P05) and the
// lock with it, so every load failed its confirm and long links had their
// close refused at every try. The setting is the session's own and the
// release resets it before the connection goes back to the pool, so it
// cannot reach a statement that is not a lock's (testdb's noIdleTimeout
// turns it off for testdb's idle connections for the same reason; the
// parameter exists from PostgreSQL 14, the documented minimum).
//
// Every role may set it (it is a user-settable parameter), so a refused SET
// means a server before PostgreSQL 14, which has no such setting (42704),
// or a proxy between Aveloxis and the server that refuses SET. Either
// refuses it for every lock, so the refusal is said at WARN once for the
// store's connection pool and at DEBUG after (N4, the narrow check over 0.29.304; on a PostgreSQL 13
// it was one WARN per repository scan). The lock is kept: it is held as it
// was before 0.29.304, with the session exposed to the timeout. A SET that
// finds the session already gone is not a refusal: it is a lock lost as it
// was taken, which the release says (sessionFailed).
func (s *PostgresStore) keepLockSessionAlive(ctx context.Context, l *heldAdvisoryLock) {
	_, err := l.conn.Exec(ctx, lockSessionIdleTimeoutOffSQL)
	if err == nil {
		l.idleOff = true
		return
	}
	if l.conn.Conn().IsClosed() {
		// The session ended under the SET: a shutdown that cut it off,
		// or a session that was gone. Not a refused setting; the
		// release says which it was.
		l.sessionFailed(ctx, err)
		return
	}
	if ctx.Err() != nil {
		// A done context before the SET was sent: a shutdown, or a
		// deadline that expired between the lock and the SET (L4, review
		// of 0.29.305: errors.Is(err, context.Canceled) missed the
		// deadline, which was then said as a refusal and spent the
		// pool's one WARN). Not a refusal; the holder's next statement
		// returns the context's error.
		return
	}
	if s.logger == nil {
		return
	}
	if s.idleOffRefusalSaid.CompareAndSwap(false, true) {
		s.logger.Warn("advisory lock: could not turn idle_session_timeout off on a lock's session: the server refused the SET (a PostgreSQL before 14, which has no such setting, or a proxy that refuses SET). The lock is held, and a server, role or database idle_session_timeout shorter than the time a lock is held idle ends its session and the lock with it. Said once for this connection pool; later locks are said at DEBUG",
			"lock", l.name(), "error", err)
		return
	}
	s.logger.Debug("advisory lock: could not turn idle_session_timeout off on a lock's session: the server refused the SET again; the lock is held",
		"lock", l.name(), "error", err)
}

// sessionFailed is told of every statement on the lock's own session that
// failed (the SET, the confirm, a link's close). When the failure closed the
// connection and the context the statement ran under was live, or the
// server sent the error that ended the session (a FATAL: a terminated
// backend, 57P01, an idle_session_timeout, 57P05), the session was lost
// before any cancel, and lostLive records it. A failure under a cancelled
// context that is not the server's FATAL is the cancel's own: pgx closes a
// connection whose statement a context cut off.
func (l *heldAdvisoryLock) sessionFailed(ctx context.Context, err error) {
	if err == nil || !l.conn.Conn().IsClosed() {
		return
	}
	if ctx.Err() == nil || serverEndedSession(err) {
		l.lostLive.Store(true)
	}
}

// serverEndedSession: err is the error the server sent as it ended the
// session, severity FATAL or PANIC. The unlocalized severity (sent by every
// supported server) is read, since the localized one follows lc_messages;
// the localized one only when a server sent no other.
func serverEndedSession(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	severity := pgErr.SeverityUnlocalized
	if severity == "" {
		severity = pgErr.Severity
	}
	return severity == "FATAL" || severity == "PANIC"
}

// closedByCancel says, read BEFORE the unlock, whether an unlock that fails
// next fails because of the holder's cancel and not because the lock was
// lost (N1, the narrow check over 0.29.304; R3P-4 read only the holder's
// context, so a lock lost first and cancelled after was said at DEBUG). All
// three must hold: the lock's connection is already closed (a cancel that
// cut off a statement on the session closed it; a session the server ended
// while nothing read it is not yet known to pgx, so its connection is still
// open, the unlock is the first read and fails, and that is a lost lock),
// no statement on the session found it gone first (lostLive), and the
// holder's context is done (holderErr, the context the lock was taken
// under). A lock lost while a cut-off statement was in flight on a session
// nothing had read since, with no FATAL read back, cannot be told from the
// cancel and is said at DEBUG.
func (l *heldAdvisoryLock) closedByCancel(holderErr func() error) bool {
	return l.conn.Conn().IsClosed() && !l.lostLive.Load() && holderErr != nil && holderErr() != nil
}

// tryHoldAdvisoryLock takes advisory lock id on a connection of its own,
// without waiting: held is false when another session holds it. The one
// spelling of a try-once session lock (the dm_ aggregate rebuild, the API's
// saved re-warm list); the migrate lock polls while it waits and the Jira
// registration lock is transaction-scoped, so they stay apart (whole-branch
// review of 0.29.119–0.29.123, A1).
func (s *PostgresStore) tryHoldAdvisoryLock(ctx context.Context, id int64) (*heldAdvisoryLock, bool, error) {
	l, held, err := s.tryTakeAdvisoryLock(ctx, id)
	if err != nil || !held {
		return nil, held, err
	}
	s.keepLockSessionAlive(ctx, l)
	return l, true, nil
}

// tryTakeAdvisoryLock is tryHoldAdvisoryLock without keepLockSessionAlive,
// for a holder that runs a statement of its own on the lock's session
// before it (an enrichment source's claim, HoldAdvisorySourceLock); that
// holder calls keepLockSessionAlive itself.
func (s *PostgresStore) tryTakeAdvisoryLock(ctx context.Context, id int64) (*heldAdvisoryLock, bool, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("acquiring a connection for advisory lock %#x: %w", id, err)
	}
	var held bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, id).Scan(&held); err != nil {
		conn.Release()
		return nil, false, fmt.Errorf("advisory lock %#x: %w", id, err)
	}
	if !held {
		conn.Release()
		return nil, false, nil
	}
	return &heldAdvisoryLock{conn: conn, id: id, logger: s.logger}, true, nil
}

// tryHoldAdvisoryLockPair is tryHoldAdvisoryLock for the two-key lock
// (class, key).
func (s *PostgresStore) tryHoldAdvisoryLockPair(ctx context.Context, class, key int32) (*heldAdvisoryLock, bool, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("acquiring a connection for advisory lock (%#x, %d): %w", class, key, err)
	}
	var held bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1, $2)`, class, key).Scan(&held); err != nil {
		conn.Release()
		return nil, false, fmt.Errorf("advisory lock (%#x, %d): %w", class, key, err)
	}
	if !held {
		conn.Release()
		return nil, false, nil
	}
	l := &heldAdvisoryLock{conn: conn, pair: &[2]int32{class, key}, logger: s.logger}
	s.keepLockSessionAlive(ctx, l)
	return l, true, nil
}

// confirm reads, on the lock's own session, whether that session still
// holds the lock: nil only when it does. Any error, the session's included,
// is "not confirmed" (SR-5). The session is named by the backend pid the
// connection was opened with (pg_backend_pid() is spelled only by
// probingSessionSQL, SR-17), and the read runs on that same connection, so
// a terminated session fails the read itself. pg_locks shows a two-key lock
// as (classid, objid) = (class, key) with objsubid 2, and a one-key lock as
// its high and low 32 bits with objsubid 1. The one check of a held session
// lock (the link lock's, B5R-1; an enrichment source's, R2L-5).
func (l *heldAdvisoryLock) confirm(ctx context.Context) error {
	classID, objID, subID := int64(uint32(l.id>>32)), int64(uint32(l.id)), 1
	if l.pair != nil {
		classID, objID, subID = int64(uint32(l.pair[0])), int64(uint32(l.pair[1])), 2
	}
	var held bool
	if err := l.conn.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM pg_locks
		               WHERE locktype = 'advisory' AND granted AND pid = $1
		                 AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
		                 AND classid = $2::bigint::oid AND objid = $3::bigint::oid AND objsubid = $4)`,
		int32(l.conn.Conn().PgConn().PID()), classID, objID, subID).Scan(&held); err != nil {
		l.sessionFailed(ctx, err)
		return fmt.Errorf("confirming the lock on its session: %w", err)
	}
	if !held {
		return errAdvisoryLockNotHeld
	}
	return nil
}

// release unlocks and returns the connection to the pool. An unconfirmed
// unlock destroys the session instead, so the lock can never outlive its
// holder on a pooled connection; so does a failed reset of the session's
// idle_session_timeout, so the lock's setting can never reach the pool.
func (l *heldAdvisoryLock) release() {
	_ = l.releaseChecked()
}

// errAdvisoryLockNotHeld: the session that took the lock answered the unlock
// with false, so the lock was no longer its own.
var errAdvisoryLockNotHeld = errors.New("the session that took the lock no longer held it")

// releaseChecked is release, and says why the unlock was not confirmed: the
// unlock's error (the session is gone, a broken socket, the timeout), or
// errAdvisoryLockNotHeld. nil means the lock was held until this release.
func (l *heldAdvisoryLock) releaseChecked() error {
	ctx, cancel := context.WithTimeout(context.Background(), advisoryUnlockTimeout)
	defer cancel()
	var unlocked bool
	var err error
	if l.pair != nil {
		err = l.conn.QueryRow(ctx, `SELECT pg_advisory_unlock($1, $2)`, l.pair[0], l.pair[1]).Scan(&unlocked)
	} else {
		err = l.conn.QueryRow(ctx, `SELECT pg_advisory_unlock($1)`, l.id).Scan(&unlocked)
	}
	if err == nil && !unlocked {
		err = errAdvisoryLockNotHeld
	}
	switch {
	case err != nil:
		_ = l.conn.Conn().Close(ctx)
	case l.idleOff:
		// Back to the session's own value (the server's, role's,
		// database's or connection's) before the pool hands the
		// connection to a statement that holds no lock.
		if _, rerr := l.conn.Exec(ctx, lockSessionIdleTimeoutResetSQL); rerr != nil {
			if l.logger != nil {
				l.logger.Warn("advisory lock: could not reset idle_session_timeout on the lock's session after the unlock; the connection is closed instead of going back to the pool",
					"lock", l.name(), "error", rerr)
			}
			_ = l.conn.Conn().Close(ctx)
		}
	}
	l.conn.Release()
	return err
}
