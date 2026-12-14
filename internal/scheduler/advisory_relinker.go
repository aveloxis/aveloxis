// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/db"
)

// advisoryRelinkStore is the store half of the re-link consumer.
type advisoryRelinkStore interface {
	PackageKeyFillsComplete(ctx context.Context) (bool, error)
	SetAdvisoryRelink(ctx context.Context, on bool) error
	TakeOwedAdvisoryRelinks(ctx context.Context, limit int, through int64) ([]db.OwedAdvisoryStamp, error)
	GetRelinkCursor(ctx context.Context) (bound, after int64, rows int, ok bool, err error)
	SetRelinkCursor(ctx context.Context, bound, after int64, rows int) error
	ClearRelinkCursor(ctx context.Context) error
	RelinkHolders(ctx context.Context, vulnIDs []string, afterRepoID int64, limit int) ([]db.RelinkHolder, error)
	DueRelinkPending(ctx context.Context, limit int) ([]db.RelinkHolder, error)
	NoteRelinkFailure(ctx context.Context, repoID int64, keys []string, fromNewChange bool) error
	ClearRelinkPending(ctx context.Context, repoID int64, keys []string) error
	DeleteOwedAdvisoryRows(ctx context.Context, owedIDs []int64) error
	// DatabaseNow is the database's clock: the pass's start is read from
	// it, the clock every scan's asked time comes from.
	DatabaseNow(ctx context.Context) (time.Time, error)
}

// relinkRepo re-links one repository for the packages in scope and reports
// whether a finding was written or closed.
type relinkRepo func(ctx context.Context, repoID int64, scope map[string]bool) (changed bool, err error)

// runAdvisoryRelinker is the re-link consumer (summary/70, 5.5): the loop
// that carries a new or changed advisory to the repositories that hold its
// package, without waiting for their next scan. Spawned once by Run.
//
// Each pass first retries the pending re-links that are due, then takes
// owed re-link rows, re-links every repository concerned once (several
// advisories, and several of a repository's packages, are one re-link),
// and deletes exactly the rows it took. The loop is self-draining: a taken
// row is deleted only after its last holder was re-linked or handed to the
// pending table, which then owns the retry; a row written during a pass is
// another row and is taken by the next; a pass that stops half-way leaves
// its rows to be taken again (a repeated re-link confirms and writes
// nothing).
//
// Re-links run one repository at a time: each is a handful of requests to
// OSV, and the loop must not compete with collection for it.
//
// With on false (collection.advisory_ticker), re-linking is off: no row is
// recorded, and scans carry every change, as before.
//
// fillOff is collection.package_key_fill_rows = 0: the fills never
// complete by themselves, so the wait is logged at WARN, naming the
// setting (review round 1, B11).
func runAdvisoryRelinker(ctx context.Context, store advisoryRelinkStore, relink relinkRepo, logger *slog.Logger, on, fillOff bool, interval time.Duration, changed func()) {
	if !on {
		if err := store.SetAdvisoryRelink(ctx, false); err != nil && !errors.Is(err, context.Canceled) && ctx.Err() == nil {
			logger.Warn("advisory re-linker: could not switch the recording of re-links off", "error", err)
		}
		return
	}
	wait := &fillWaitNote{fillOff: fillOff}
	for {
		more, n, err := advisoryRelinkPass(ctx, store, relink, logger, wait, advisorySettleTake, advisorySettleRepoBatch)
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return // shutdown, not a failure
		}
		if n > 0 && changed != nil {
			changed()
		}
		if err != nil {
			logger.Warn("advisory re-linker: a pass stopped; what it took is still owed and is taken again after the rest",
				"rest", interval, "error", err)
		} else if more {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

// fillWaitNote logs the wait for the package-key fills once per change of
// state, not on every pass (review round 1, B11: the line came every
// interval for as long as the fills ran). The loop owns one for its life.
type fillWaitNote struct {
	fillOff bool // collection.package_key_fill_rows is 0
	waiting bool // the last pass found the fills incomplete
}

// note records this pass's state and logs on entering the wait.
func (w *fillWaitNote) note(logger *slog.Logger, complete bool) {
	if complete || w.waiting {
		w.waiting = !complete
		return
	}
	w.waiting = true
	if w.fillOff {
		logger.Warn("advisory re-linker: waiting for the package-key fills, which are off (collection.package_key_fill_rows is 0); re-linking does not start until they complete, no re-link is recorded and scans carry every change")
		return
	}
	logger.Info("advisory re-linker: waiting for the package-key fills; until they are complete no re-link is recorded and scans carry every change")
}

// advisoryRelinkPass is one pass. It reports whether more is owed than it
// took, and how many repositories had a finding written or closed. wait
// carries the fill wait's state across passes; nil is a fresh one.
func advisoryRelinkPass(ctx context.Context, store advisoryRelinkStore, relink relinkRepo, logger *slog.Logger, wait *fillWaitNote, take, repoBatch int) (more bool, changed int, err error) {
	// The holders are looked up by the package key and by nothing else.
	complete, err := store.PackageKeyFillsComplete(ctx)
	if err != nil {
		return false, 0, err
	}
	if err := store.SetAdvisoryRelink(ctx, complete); err != nil {
		return false, 0, err
	}
	if wait == nil {
		wait = &fillWaitNote{}
	}
	wait.note(logger, complete)
	if !complete {
		return false, 0, nil
	}
	relinked, failed := 0, 0
	one := func(ctx context.Context, h db.RelinkHolder, wasPending bool) error {
		scope := make(map[string]bool, len(h.Keys))
		for _, k := range h.Keys {
			scope[k] = true
		}
		did, rerr := relink(ctx, h.RepoID, scope)
		if errors.Is(rerr, context.Canceled) || ctx.Err() != nil {
			return context.Canceled
		}
		if errors.Is(rerr, db.ErrLinkLockBusy) {
			// Another link held the repository's lock for longer than a
			// link takes (B5R-5): one stuck holder must not stop the
			// re-linker. The repository is skipped for this pass and handed
			// to the pending table, which retries it after its backoff.
			failed++
			logger.Warn("advisory re-linker: another link held the repository's link lock for longer than a link takes; the repository is skipped for this pass and retried after its backoff",
				"repo_id", h.RepoID, "packages", len(h.Keys), "error", rerr)
			return store.NoteRelinkFailure(ctx, h.RepoID, h.Keys, !wasPending)
		}
		if rerr != nil {
			failed++
			logger.Warn("advisory re-linker: a repository could not be re-linked; it is retried after its backoff, and its next scan carries the change in any case",
				"repo_id", h.RepoID, "packages", len(h.Keys), "error", rerr)
			return store.NoteRelinkFailure(ctx, h.RepoID, h.Keys, !wasPending)
		}
		relinked++
		if did {
			changed++
		}
		if wasPending {
			return store.ClearRelinkPending(ctx, h.RepoID, h.Keys)
		}
		return nil
	}

	due, err := store.DueRelinkPending(ctx, repoBatch)
	if err != nil {
		return false, changed, err
	}
	for _, h := range due {
		// A due retry is under no pass: it asks OSV every question again.
		if err := one(ctx, h, true); err != nil {
			return false, changed, err
		}
	}

	// The batch: the one an interrupted pass was in, by its highest owed
	// row, or a new one. A batch is fixed when it is first taken, so owed
	// rows that arrive while it runs are the next batch's and cannot move
	// its resume point.
	bound, resumeAfter, batchRows, resuming, err := store.GetRelinkCursor(ctx)
	if err != nil {
		return false, changed, err
	}
	if !resuming {
		bound, resumeAfter = 0, 0
	}
	// A resumed batch is taken with room for one row more than it held:
	// a batch first taken FULL would otherwise come back full whatever
	// had joined it, and the growth below would not show (review round 8).
	limit := take
	if resuming && batchRows >= take {
		limit = batchRows + 1
	}
	taken, err := store.TakeOwedAdvisoryRelinks(ctx, limit, bound)
	if err != nil {
		return false, changed, err
	}
	if len(taken) == 0 {
		if resuming {
			// The batch's rows are gone (aged out, or deleted by a pass
			// that could not clear its point): nothing to resume.
			if err := store.ClearRelinkCursor(ctx); err != nil {
				return false, changed, err
			}
			return true, changed, nil
		}
		return false, changed, nil
	}
	switch {
	case !resuming:
		bound, batchRows = taken[len(taken)-1].OwedID, len(taken)
		if err := store.SetRelinkCursor(ctx, bound, 0, batchRows); err != nil {
			return false, changed, err
		}
	case len(taken) > batchRows:
		// The batch GREW: a row with an identifier under the bound
		// committed after the batch was first taken. Its advisory's
		// holders before the resume point were never looked at for it,
		// and its row would be deleted with the batch. The batch is
		// walked again from its first holder (review round 2). A row that
		// aged out while another joined leaves the count as it was and is
		// not seen: its holders wait for their next scan.
		logger.Info("advisory re-linker: an owed row joined the batch in progress; the batch is walked again from its first repository",
			"rows_before", batchRows, "rows_now", len(taken))
		resumeAfter, batchRows = 0, len(taken)
		if err := store.SetRelinkCursor(ctx, bound, 0, batchRows); err != nil {
			return false, changed, err
		}
	}
	// One pass over this batch: a question OSV answered for one of its
	// repositories is not asked again for the next that holds the same
	// package. The clock is read HERE, after the take: see WithRelinkPass.
	// It is the DATABASE's clock (Copilot's review of PR #264): a cached
	// answer counts for the pass by the time it was asked, which a scan
	// reads from the database before its network phase.
	started, err := store.DatabaseNow(ctx)
	if err != nil {
		return false, changed, fmt.Errorf("reading the database clock for the re-link pass: %w", err)
	}
	batchCtx := collector.WithRelinkPass(ctx, started)
	seen := map[string]bool{}
	var vulnIDs []string
	owedIDs := make([]int64, 0, len(taken))
	for _, o := range taken {
		owedIDs = append(owedIDs, o.OwedID)
		if !seen[o.VulnID] {
			seen[o.VulnID] = true
			vulnIDs = append(vulnIDs, o.VulnID)
		}
	}
	sort.Strings(vulnIDs)
	after := resumeAfter
	for {
		holders, err := store.RelinkHolders(ctx, vulnIDs, after, repoBatch)
		if err != nil {
			return false, changed, err
		}
		if len(holders) == 0 {
			break
		}
		for _, h := range holders {
			if err := one(batchCtx, h, false); err != nil {
				return false, changed, err
			}
			// This repository is done (re-linked, or handed to the retry
			// table): the pass resumes after it.
			if err := store.SetRelinkCursor(ctx, bound, h.RepoID, batchRows); err != nil {
				return false, changed, err
			}
		}
		after = holders[len(holders)-1].RepoID
	}
	// After the last holder: every one was re-linked or is the pending
	// table's now.
	if err := store.DeleteOwedAdvisoryRows(ctx, owedIDs); err != nil {
		return false, changed, err
	}
	if err := store.ClearRelinkCursor(ctx); err != nil {
		return false, changed, err
	}
	logger.Info("advisory re-linker: repositories matched again for new or changed advisories",
		"advisories", len(vulnIDs), "owed_rows", len(owedIDs), "repositories", relinked,
		"repositories_changed", changed, "handed_to_retry", failed)
	// More to do when the batch was full, or when it was a resumed one:
	// rows owed since it was fixed were left for the next pass.
	return len(taken) >= take || resuming, changed, nil
}
