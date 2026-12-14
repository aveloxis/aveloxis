// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// advisorySettleTake is how many owed rows one settler pass takes. The rows
// of one advisory coalesce (a popular advisory changed by several scans is
// stamped once), and one advisory's holders are walked in batches, so this
// bounds only the identifier list a pass carries.
const advisorySettleTake = 1000

// advisorySettleRepoBatch is how many repositories the settler stamps in
// one transaction. Each stamp is a row lock held to the commit; the batch
// statistics statement was sized at 200 and 500 repositories, and the
// fleet's most-held advisory (11,111 holders on 2026-11-28) is 23 such
// transactions.
const advisorySettleRepoBatch = 500

// advisorySettlerStore is the store half of the settler.
type advisorySettlerStore interface {
	EndAdvisoryFirstFillHold(ctx context.Context, bound time.Duration) (ended bool, ran time.Duration, byBound bool, err error)
	TakeOwedAdvisoryStamps(ctx context.Context, limit int) ([]db.OwedAdvisoryStamp, error)
	AdvisoryHolderRepos(ctx context.Context, vulnIDs []string, afterRepoID int64, limit int) ([]int64, error)
	StampRepoCacheStates(ctx context.Context, repoIDs []int64) error
	DeleteOwedAdvisoryRows(ctx context.Context, owedIDs []int64) error
	DeleteAgedRelinkWork(ctx context.Context, olderThan time.Duration) (owed, pending int64, err error)
}

// runAdvisorySettler is the advisory settler (summary/70, 5.3, D13): the
// one loop that turns owed stamps into stamps. Spawned once by Run, so it
// is single-flight in a process; two serve processes on one database stamp
// twice at worst, which replays a page and loses nothing.
//
// Each pass ends the first-fill hold when its condition is met, takes the
// owed rows that are not held, stamps every repository holding one of their
// advisories once, in batches in repository order, and then deletes exactly
// the rows it took. The loop is self-draining: a taken row is deleted only
// after its last holder is stamped, a row written during a pass is another
// row and is taken by the next, and a pass that stops half-way leaves its
// rows to be taken again (an extra replay, never a loss).
func runAdvisorySettler(ctx context.Context, store advisorySettlerStore, logger *slog.Logger, interval, holdBound, relinkAge time.Duration, settled func()) {
	runAdvisorySettlerWith(ctx, store, logger, interval, holdBound, relinkAge, advisorySettleTake, advisorySettleRepoBatch, settled)
}

// advisoryRelinkAgeOut deletes re-link work older than relinkAge (0.29.245;
// summary/70, 5.5). It belongs to the settler, which always runs, so that
// rows left behind when the ticker is switched off, or while it waits for
// the key fills, are still removed: by that age every holder has been
// scanned, and a scan carries the change. Stamp rows are never aged out.
func advisoryRelinkAgeOut(ctx context.Context, store advisorySettlerStore, logger *slog.Logger, relinkAge time.Duration) {
	if relinkAge <= 0 {
		return
	}
	owed, pending, err := store.DeleteAgedRelinkWork(ctx, relinkAge)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return // shutdown, not a failure
		}
		logger.Warn("advisory settler: could not delete aged re-link work; it is tried again after the rest", "error", err)
		return
	}
	if owed > 0 || pending > 0 {
		logger.Info("advisory settler: re-link work older than its bound was deleted; the repositories concerned have been scanned since, and a scan carries the change",
			"owed_rows", owed, "pending_rows", pending, "older_than", relinkAge)
	}
}

// runAdvisorySettlerWith is runAdvisorySettler with its two sizes given. It
// rests with time.After (TestAdvisorySettleMinutesReachesTheSettlersRest
// pins the call).
func runAdvisorySettlerWith(ctx context.Context, store advisorySettlerStore, logger *slog.Logger, interval, holdBound, relinkAge time.Duration, take, repoBatch int, settled func()) {
	advisorySettleLoop(ctx, store, logger, interval, holdBound, relinkAge, take, repoBatch, time.After, settled)
}

// advisorySettleLoop is the settler's loop. rest is how it waits out its
// interval between passes: time.After in a serve, and in a test a function
// that records the duration it was asked for (V2-2, round 2 of the chunk-2
// review: a rest that ignored the interval passed the knob's test).
func advisorySettleLoop(ctx context.Context, store advisorySettlerStore, logger *slog.Logger, interval, holdBound, relinkAge time.Duration, take, repoBatch int, rest func(time.Duration) <-chan time.Time, settled func()) {
	for {
		advisoryRelinkAgeOut(ctx, store, logger, relinkAge)
		// A pass that filled its take is followed by the next at once: more
		// is owed than one pass carries (the release of the first-fill
		// hold).
		more, stamped, err := advisorySettlePass(ctx, store, logger, holdBound, take, repoBatch)
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return // shutdown, not a failure
		}
		// The supply-chain views join the advisory tables, so an advisory
		// change that reached pages must reach them too (5.3, 5.5).
		if stamped > 0 && settled != nil {
			settled()
		}
		if err != nil {
			logger.Warn("advisory settler: a pass stopped; what it took is still owed and is taken again after the rest",
				"rest", interval, "error", err)
		} else if more {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-rest(interval):
		}
	}
}

// advisorySettlePass runs one pass: at most take owed rows, their holders
// stamped repoBatch at a time. more reports that the pass took as many rows
// as it may, so more may be owed.
func advisorySettlePass(ctx context.Context, store advisorySettlerStore, logger *slog.Logger, holdBound time.Duration, take, repoBatch int) (more bool, stamped int, err error) {
	ended, ran, byBound, err := store.EndAdvisoryFirstFillHold(ctx, holdBound)
	if err != nil {
		return false, stamped, err
	}
	if ended {
		if byBound {
			logger.Warn("advisory first-fill hold ended by its bound, before the drain's first pass was complete; the page replacements it held are settled now, and advisories fetched from here on settle as they change",
				"held_for", ran.Round(time.Second), "bound", holdBound)
		} else {
			logger.Info("advisory first-fill hold ended: the drain's first pass is complete; the page replacements it held are settled now",
				"held_for", ran.Round(time.Second))
		}
	}
	taken, err := store.TakeOwedAdvisoryStamps(ctx, take)
	if err != nil {
		return false, stamped, err
	}
	if len(taken) == 0 {
		return false, stamped, nil
	}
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
	var after int64
	stamped = 0
	for {
		if err := ctx.Err(); err != nil {
			return false, stamped, err
		}
		repos, err := store.AdvisoryHolderRepos(ctx, vulnIDs, after, repoBatch)
		if err != nil {
			return false, stamped, err
		}
		if len(repos) == 0 {
			break
		}
		if err := store.StampRepoCacheStates(ctx, repos); err != nil {
			return false, stamped, err
		}
		stamped += len(repos)
		after = repos[len(repos)-1]
	}
	// Only now, with the last holder stamped: deleting with the first batch
	// would lose the rest if the settler died.
	if err := store.DeleteOwedAdvisoryRows(ctx, owedIDs); err != nil {
		return false, stamped, err
	}
	logger.Info("advisory settler: cached pages replaced for the holders of changed advisories",
		"owed_rows", len(owedIDs), "advisories", len(vulnIDs), "repositories", stamped)
	return len(taken) == take, stamped, nil
}
