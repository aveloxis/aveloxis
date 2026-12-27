// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package safego wraps goroutine launches with panic recovery + stack
// logging (v0.25.36, tech-debt Action 5). An unrecovered panic in ANY
// goroutine kills the whole process — before this package, a nil-map
// write in one background ticker or one repo's collection job took down
// every worker on the fleet with the stack only on stderr.
//
// Policy — which goroutines get wrapped:
//
//   - WRAP goroutines whose failure should DEGRADE the process, not
//     kill it: per-job collection work, worker-pool runners, periodic
//     background tasks (org refresh, enrichment, breadth, backfills),
//     watchdogs, monitors. Recovery means "this cycle/job is lost and
//     loudly logged; the fleet keeps collecting."
//   - LEAVE BARE goroutines whose death means the process is useless
//     and should crash loudly for the supervisor to restart: the
//     scheduler's own Run loop and the HTTP listeners in cmd/aveloxis.
//     Recovering those would leave a silent zombie process.
package safego

import (
	"log/slog"
	"runtime"
)

// Recover is the defer form of Go, for a goroutine written as
// `go func() { ... }()`. It recovers a panic of the function that defers
// it and logs the panic at ERROR with the name and a stack trace. It only
// logs: a goroutine whose caller must learn of the failure uses
// RecoverWith.
//
// Where to defer it. Go runs deferred calls last-in first-out. Defer
// Recover after any wg.Done, channel close or slot release the caller
// waits on, so that it runs before them and the panic's line is written
// first:
//
//	go func() {
//	    defer wg.Done()                        // deferred first, runs last
//	    defer safego.Recover(logger, "worker") // deferred last, runs first
//	    ...
//	}()
//
// In the other order the release runs first:
//
//	go func() {
//	    defer safego.Recover(logger, "worker")
//	    defer wg.Done() // runs before the recover: the caller goes on
//	    ...
//	}()
//
// The caller's next step (a tick's summary, the end of a shutdown drain,
// the exit of the process) then comes ahead of the panic's line, and a
// process that exits at that moment loses the line. A goroutine that
// releases nothing defers Recover as its first statement.
//
// (recover() only works when called directly by a deferred function,
// which Recover is.)
func Recover(logger *slog.Logger, name string) {
	if r := recover(); r != nil {
		buf := make([]byte, 64<<10)
		n := runtime.Stack(buf, false)
		if logger == nil {
			logger = slog.Default()
		}
		logger.Error("goroutine panic recovered (safego)",
			"name", name,
			"panic", r,
			"stack", string(buf[:n]))
	}
}

// RecoverWith is Recover for work whose caller must learn it failed (O6,
// v0.29.71): it logs the panic exactly as Recover does, then hands the
// recovered value to onPanic — which records an error, answers a waiting
// channel, cancels siblings. Recovering and carrying on would otherwise
// read as success (a history window silently missing, a Wait that never
// returns). Insert as `defer safego.RecoverWith(logger, name, onPanic)`;
// recover() works because RecoverWith itself is the deferred call.
//
// Defer it after a wg.Done, channel close or slot release the caller waits
// on, as Recover: it then runs before them, so the panic is logged and
// onPanic has recorded the loss before the caller can read the result.
func RecoverWith(logger *slog.Logger, name string, onPanic func(r any)) {
	if r := recover(); r != nil {
		buf := make([]byte, 64<<10)
		n := runtime.Stack(buf, false)
		if logger == nil {
			logger = slog.Default()
		}
		logger.Error("goroutine panic recovered (safego)",
			"name", name,
			"panic", r,
			"stack", string(buf[:n]))
		if onPanic != nil {
			onPanic(r)
		}
	}
}

// Go runs fn in a new goroutine. If fn panics, the panic is recovered
// and logged at ERROR with the given name and a stack trace; fn's own
// deferred functions run normally during the unwind (worker pools rely
// on deferred wg.Done for slot accounting).
//
// fn's own deferred functions run BEFORE Go's recover logs. A release that
// fn defers and its caller waits on (a wg.Done, a channel close, a slot)
// therefore runs ahead of the panic's line. Where the caller must not go on
// first, defer Recover inside fn, after the release:
//
//	safego.Go(logger, "tracked", func() {
//	    defer wg.Done()
//	    defer safego.Recover(logger, "tracked") // runs before Done
//	    ...
//	})
//
// Recover then logs a panic of fn's work before the release, and Go's own
// recover is left with a panic in the release itself.
func Go(logger *slog.Logger, name string, fn func()) {
	go func() {
		defer func() {
			if r := recover(); r != nil {
				buf := make([]byte, 64<<10)
				n := runtime.Stack(buf, false)
				if logger == nil {
					logger = slog.Default()
				}
				logger.Error("goroutine panic recovered (safego)",
					"name", name,
					"panic", r,
					"stack", string(buf[:n]))
			}
		}()
		fn()
	}()
}
