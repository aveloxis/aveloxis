// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"syscall"
)

// migrateStopNotice is the one line `aveloxis migrate` prints to the terminal
// when the first Ctrl-C or SIGTERM arrives. The migration's own log line
// follows when the run has ended (db.RunMigrations: "schema migration
// stopped before it finished").
//
// It promises an unstamped schema for every case but one. A signal can
// arrive after the schema is stamped: that migration is finished, exits 0,
// and must not be told to run again. Every earlier stop exits non-zero and
// leaves the stamp as it was, whatever its error says: the "stopped" line,
// the error of the wait for another migration, a failed connection, or the
// stamp statement the signal cancelled. So the line names the exit status,
// which tells the two apart in every case, and no log line, which does not.
const migrateStopNotice = "aveloxis migrate: stopping. A statement that is running is being cancelled on the database server. " +
	"Unless the migration had already finished (exit status 0), it ends without stamping the schema: run it again to finish. " +
	"A second Ctrl-C ends this process at once and can leave that statement running on the server."

// migrateSignalContext makes the context `aveloxis migrate` runs under: one
// that the first Ctrl-C (SIGINT) or SIGTERM cancels. It is a seam so a test
// can deliver the stop without signalling the test process. The production
// default is signal.NotifyContext over those two signals and is pinned by
// TestMigrateSignalContextProductionDefault; nothing outside a test may
// reassign it.
var migrateSignalContext = func() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// stopOnFirstSignal returns the context of a migration that the first
// signal stops and the second one kills.
//
// The first signal cancels the context: the database driver then cancels
// the statement in flight on the server, and the migration ends in its one
// "stopped" line with a non-zero exit. At that moment the signal handler is
// released, so the signals have their default action again and a second one
// ends the process where it stands, as any signal did before; and one line
// on the terminal says both things.
//
// done is called when the migration has ended. It releases the handler, and
// it returns only when the line of a signal that came before it is on the
// terminal: the command exits right after done, and a line still to be
// written then would be lost. So a signal before done prints the line
// exactly once, and a migration that was not stopped prints nothing. A
// terminal that does not take the line (a pipe nobody reads, a terminal
// paused with Ctrl-S) holds done as it holds every other line the command
// writes there; the handler is released before the write, so a second
// signal still ends the process. done may be called more than once.
func stopOnFirstSignal(terminal io.Writer) (ctx context.Context, done func()) {
	ctx, release := migrateSignalContext()
	ended := make(chan struct{})   // closed by done
	watched := make(chan struct{}) // closed when the watcher below has returned
	go func() {
		defer close(watched)
		select {
		case <-ctx.Done():
		case <-ended:
			// A signal and the end can both be waiting here, and select
			// then takes either: a signal that came before the end is
			// still a stop and still gets its line. done releases the
			// handler only after this goroutine has returned, so a
			// cancelled context here is a signal's doing.
			if ctx.Err() == nil {
				return
			}
		}
		release()
		fmt.Fprintln(terminal, migrateStopNotice)
	}()
	return ctx, sync.OnceFunc(func() {
		close(ended)
		<-watched
		release()
	})
}
