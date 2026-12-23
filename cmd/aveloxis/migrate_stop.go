// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

// migrateStopNotice is the one line `aveloxis migrate` prints to the terminal
// when the first Ctrl-C or SIGTERM arrives. The migration's own log line
// follows when the run has ended (db.RunMigrations: "schema migration
// stopped before it finished").
const migrateStopNotice = "aveloxis migrate: stopping. The statement that is running is being cancelled on the database server, " +
	"and the migration ends without stamping the schema: run it again to finish. " +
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
// done releases the handler when the migration has ended. A migration that
// was not stopped prints nothing.
func stopOnFirstSignal(terminal io.Writer) (ctx context.Context, done func()) {
	ctx, release := migrateSignalContext()
	unhook := context.AfterFunc(ctx, func() {
		release()
		fmt.Fprintln(terminal, migrateStopNotice)
	})
	return ctx, func() {
		// unhook first: once it returns true the function above never
		// runs, so releasing the handler here is not read as a signal.
		unhook()
		release()
	}
}
