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
func runAdvisorySettler(ctx context.Context, store advisorySettlerStore, logger *slog.Logger, interval, holdBound time.Duration) {
	runAdvisorySettlerWith(ctx, store, logger, interval, holdBound, advisorySettleTake, advisorySettleRepoBatch)
}

// runAdvisorySettlerWith is runAdvisorySettler with its two sizes given.
func runAdvisorySettlerWith(ctx context.Context, store advisorySettlerStore, logger *slog.Logger, interval, holdBound time.Duration, take, repoBatch int) {
	for {
		// A pass that filled its take is followed by the next at once: more
		// is owed than one pass carries (the release of the first-fill
		// hold).
		more, err := advisorySettlePass(ctx, store, logger, holdBound, take, repoBatch)
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return // shutdown, not a failure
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
		case <-time.After(interval):
		}
	}
}

// advisorySettlePass runs one pass: at most take owed rows, their holders
// stamped repoBatch at a time. more reports that the pass took as many rows
// as it may, so more may be owed.
func advisorySettlePass(ctx context.Context, store advisorySettlerStore, logger *slog.Logger, holdBound time.Duration, take, repoBatch int) (more bool, err error) {
	ended, ran, byBound, err := store.EndAdvisoryFirstFillHold(ctx, holdBound)
	if err != nil {
		return false, err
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
		return false, err
	}
	if len(taken) == 0 {
		return false, nil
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
	stamped := 0
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		repos, err := store.AdvisoryHolderRepos(ctx, vulnIDs, after, repoBatch)
		if err != nil {
			return false, err
		}
		if len(repos) == 0 {
			break
		}
		if err := store.StampRepoCacheStates(ctx, repos); err != nil {
			return false, err
		}
		stamped += len(repos)
		after = repos[len(repos)-1]
	}
	// Only now, with the last holder stamped: deleting with the first batch
	// would lose the rest if the settler died.
	if err := store.DeleteOwedAdvisoryRows(ctx, owedIDs); err != nil {
		return false, err
	}
	logger.Info("advisory settler: cached pages replaced for the holders of changed advisories",
		"owed_rows", len(owedIDs), "advisories", len(vulnIDs), "repositories", stamped)
	return len(taken) == take, nil
}
