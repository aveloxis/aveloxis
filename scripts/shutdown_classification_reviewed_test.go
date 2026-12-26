// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"fmt"
	"sort"
	"strings"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// shutdownReviewedSite is a ctx-bound failure log the audit reports and a
// person has read. The reason is a fact about the code at the site, checked
// by opening it: why no stop can end the producing call, or why the log must
// be written whatever ended the work. It never says a site is fine without
// saying why.
type shutdownReviewedSite struct {
	dir, fn, msg string
	// sites is how many logs of fn carry msg and are reported; 0 means one.
	// More or fewer fail the test.
	sites  int
	reason string
}

// shutdownReviewed is the reviewed list of the shutdown-classification
// ratchet. Every entry must match exactly the logs the audit reports under
// its directory, function and message: an entry whose site is gone, renamed,
// reworded, or classified since fails the test, and so does a second log
// under the same key.
//
// Before adding an entry, try the two things that need none: classify the
// cancellation at the site, or run the call on a context the background rule
// reads (producerOnBackground).
var shutdownReviewed = []shutdownReviewedSite{
	{dir: "cmd/aveloxis", fn: "backfillJiraIdentitiesCmd",
		msg:    "jira backfill: cache-state stamp failed — the repository's cached API answers stay until its next collection",
		reason: "a failure even on a stop: db.StampReposChangedOutsideJob runs its statement under context.WithoutCancel with its own bound (outOfJobStampTimeout), so the command's interrupt does not end it, and a stamp that failed leaves the cached answers in place, which the line says"},
	{dir: "cmd/aveloxis", fn: "runCollect",
		msg:    "could not stamp the repository's cache state — its cached API answers may stay until its next collection",
		reason: "a failure even on a stop: db.StampReposChangedOutsideJob runs its statement under context.WithoutCancel with its own bound (outOfJobStampTimeout), so the command's interrupt does not end it, and a stamp that failed leaves the cached answers in place, which the line says"},
	{dir: "internal/api", fn: "internalGET",
		msg:    "internal request: unreplayable request",
		reason: "not reachable by a stop: the error is http.NewRequestWithContext's, which builds the request and does no I/O; it fails on a method or a URL it cannot use, never on a context that has ended"},
	{dir: "internal/api", fn: "saveReplaySet",
		msg:    "repository page cache re-warm: the replay list could not be saved — a restart may forget its changes until the next save",
		reason: "a failure even on a stop: the save runs on a context made with context.WithoutCancel, so a stop does not end it; it ends at its bound, or at the stop's own bound once a stop has come, and a save that did not complete leaves the list unsaved, which the line says"},
	{dir: "internal/db", fn: "StartDrainHeartbeat",
		msg:    "drain heartbeat failed",
		reason: "classified on the beat's own context, which the audit does not read: hbCtx is context.WithCancel over the caller's context and is given no deadline, so `hbCtx.Err() != nil` holds only when the caller was stopped or the returned stop function was called, and its arm returns before the line"},
	{dir: "internal/platform/github", fn: "ListRootManifests",
		msg:    "distribution: first-level directory skipped",
		reason: "not reachable by a stop: the log is in the arm of `emptyAnswer(err) || errors.Is(err, platform.ErrRequestRejected)`, the forge's own answer about the directory; platform.ClassifyError reads a cancellation as ClassCanceled, which is neither, so it takes the return below the arm"},
	{dir: "internal/web", fn: "fetchOAuthUser",
		msg:    "building the OAuth user request failed",
		reason: "not reachable by a stop: the error is http.NewRequestWithContext's, which builds the request and does no I/O; it fails on a method or a URL it cannot use, never on a context that has ended"},
}

// shutdownFloor is the least the scan must read in one area of the program:
// a package directory and the ones below it.
type shutdownFloor struct {
	area      string
	functions int // functions read, and package-level variable declarations, each read as one
	examined  int // ctx-bound failure logs examined
}

// shutdownFloors hold the scan's reach, area by area: a scan that stops
// seeing a package fails here even while the other packages keep the total
// up. They are floors, set below what the scan read when they were written
// (in the comments), so ordinary change does not trip them; they count what
// was EXAMINED, never what was reported. In internal/db the migration steps
// are read and not examined.
var shutdownFloors = []shutdownFloor{
	{area: "cmd", functions: 550, examined: 64},                 // 705 and 78
	{area: "internal", functions: 4700, examined: 300},          // 5953 and 354
	{area: "internal/api", functions: 310, examined: 8},         // 389 and 11
	{area: "internal/collector", functions: 800, examined: 155}, // 1002 and 181
	{area: "internal/db", functions: 1300, examined: 22},        // 1610 and 28
	{area: "internal/platform", functions: 380, examined: 4},    // 478 and 5
	{area: "internal/scheduler", functions: 160, examined: 105}, // 202 and 122
	// A few logs are examined in these two, and their reach is held by the
	// functions read as well.
	{area: "internal/admin", functions: 75, examined: 3}, // 96 and 4
	{area: "internal/web", functions: 130, examined: 2},  // 162 and 3
}

// reviewShutdownSites matches the logs the audit reports against the
// reviewed list. It returns the keys of the reported logs no entry names,
// sorted, and what is wrong with the list itself.
func reviewShutdownSites(sites []shutdownSite, reviewed []shutdownReviewedSite) (unreviewed, problems []string) {
	reported := map[string][]shutdownSite{}
	for _, s := range sites {
		if s.reported() {
			key := srctest.SiteKey(s.fn.dir, s.fn.name, s.msg)
			reported[key] = append(reported[key], s)
		}
	}
	entries := map[string]bool{}
	for _, e := range reviewed {
		key := srctest.SiteKey(e.dir, e.fn, e.msg)
		if entries[key] {
			problems = append(problems, fmt.Sprintf("reviewed entry %q is listed twice", key))
			continue
		}
		entries[key] = true
		if strings.TrimSpace(e.reason) == "" {
			problems = append(problems, fmt.Sprintf("reviewed entry %q gives no reason: an entry is a fact about the code at the site", key))
		}
		want := max(e.sites, 1)
		switch got := len(reported[key]); {
		case got == 0:
			problems = append(problems, fmt.Sprintf("reviewed entry %q matches no log the audit reports: the site is gone, renamed or reworded, or it classifies now — delete the entry, or read the site again and rewrite it", key))
		case got != want:
			problems = append(problems, fmt.Sprintf("reviewed entry %q reviews %d log(s) and the audit reports %d under it: read each one, then correct the entry's count", key, want, got))
		}
	}
	for key, under := range reported {
		if entries[key] {
			continue
		}
		for _, s := range under {
			unreviewed = append(unreviewed, s.fn.key(s.msg))
		}
	}
	sort.Strings(unreviewed)
	sort.Strings(problems)
	return unreviewed, problems
}

// shutdownReachProblems compares what the scan read with its floors, area by
// area.
func shutdownReachProblems(functions, examined map[string]int, floors []shutdownFloor) (problems []string) {
	if len(floors) == 0 {
		return []string{"the shutdown scan has no floors: nothing says how much it must read"}
	}
	for _, floor := range floors {
		fns, logs := 0, 0
		for dir, n := range functions {
			if inShutdownArea(dir, floor.area) {
				fns += n
			}
		}
		for dir, n := range examined {
			if inShutdownArea(dir, floor.area) {
				logs += n
			}
		}
		if fns < floor.functions {
			problems = append(problems, fmt.Sprintf("the shutdown scan read only %d functions in %s (floor %d): it no longer sees the package, and a scan that sees nothing passes forever", fns, floor.area, floor.functions))
		}
		if logs < floor.examined {
			problems = append(problems, fmt.Sprintf("the shutdown scan examined only %d ctx-bound failure logs in %s (floor %d): the corpus or the regexes broke; a silently-empty analyzer passes forever", logs, floor.area, floor.examined))
		}
	}
	return problems
}
