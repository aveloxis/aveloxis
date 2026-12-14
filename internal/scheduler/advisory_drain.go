// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/aveloxis/aveloxis/internal/advisory"
	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// advisoryDrainBatch is how many identifiers the drain reads, asks for and
// stores at a time: one transaction of the store's advisory write
// (db.UpsertAdvisories commits 100 at a time), so a batch's records land
// together and the cursor moves once per batch.
const advisoryDrainBatch = 100

// advisoryDrainIdle is the rest between two passes: the backoff unit. An
// identifier whose fetch failed is not asked again sooner than that, so a
// pass that began earlier could only find advisories stored since.
const advisoryDrainIdle = db.AdvisoryFetchBackoffUnit

// advisoryDrainStore is the store half of the drain.
type advisoryDrainStore interface {
	BeginOrResumeAdvisoryDrainPass(ctx context.Context) (db.AdvisoryDrainProgress, error)
	NextAdvisoriesToFill(ctx context.Context, after string, decoderFormat, limit int) ([]db.AdvisoryToFill, error)
	AdvanceAdvisoryDrainPass(ctx context.Context, cursor string, fetched, skipped int) error
	CompleteAdvisoryDrainPass(ctx context.Context) (bool, error)
	RecordAdvisoryFetchFailure(ctx context.Context, vulnID string) error
	RecordAdvisoryNotFound(ctx context.Context, vulnID string) (bool, error)
	UpsertAdvisories(ctx context.Context, recs []model.AdvisoryRecord, named []string) (db.AdvisoryWriteCounts, error)
}

// advisoryFetch fetches one advisory in the store's form. A typed
// not-found is collector.ErrAdvisoryNotFound.
type advisoryFetch func(ctx context.Context, id string) (model.AdvisoryRecord, error)

// runAdvisoryDrain is the advisory drain (summary/70, 5.1): a standing loop
// that fetches a record for every advisory the store holds without one
// (seeded and stub rows, and fetched rows read by an older decoder), one
// request at a time. Spawned once by Run.
//
// A pass walks the store in identifier order from a cursor it keeps in the
// database, so a stopped serve resumes where it was. Every identifier in a
// pass is attempted once: asked, or counted as attempted because an earlier
// failure's retry time has not come. A fetch that fails for a reason other
// than not-found is counted against the identifier and retried in a later
// pass; a not-found is recorded and, when repeated a day later, makes the
// advisory upstream-gone, which stops the drain asking for it. So each pass
// is self-draining: every identifier it reads is filled, marked or set
// resting, the cursor moves past it, and the pass ends. The loop itself
// never ends; it rests and looks again for advisories stored since.
//
// It claims no collection job and holds no lock across a request.
func runAdvisoryDrain(ctx context.Context, store advisoryDrainStore, fetch advisoryFetch, logger *slog.Logger, on bool, idle time.Duration) {
	if !on {
		logger.Info("advisory drain is off (collection.advisory_drain is false)")
		return
	}
	for {
		worked, err := advisoryDrainPass(ctx, store, fetch, logger)
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return // shutdown, not a failure
		}
		if err != nil {
			// The store's own retry has already handled what retrying
			// cures. The pass resumes at its cursor after the rest.
			logger.Warn("advisory drain: a pass stopped; it resumes at its cursor after the rest", "rest", idle, "error", err)
		} else if worked {
			continue // a pass that did work is followed by the next at once
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(idle):
		}
	}
}

// advisoryDrainPass runs the pass in progress to its end. worked reports
// whether it asked for anything.
func advisoryDrainPass(ctx context.Context, store advisoryDrainStore, fetch advisoryFetch, logger *slog.Logger) (worked bool, err error) {
	progress, err := store.BeginOrResumeAdvisoryDrainPass(ctx)
	if err != nil {
		return false, err
	}
	cursor := progress.Cursor
	var filled, notFound, gone, failed, resting int
	for {
		if err := ctx.Err(); err != nil {
			return worked, err
		}
		batch, err := store.NextAdvisoriesToFill(ctx, cursor, advisory.DecoderFormat, advisoryDrainBatch)
		if err != nil {
			return worked, err
		}
		if len(batch) == 0 {
			break
		}
		var (
			recs            []model.AdvisoryRecord
			asked, skipped  int
			firstErr        error
			firstErrID      string
			batchFailed     int
			batchNotFound   int
			batchBecameGone int
			lastAttempted   = cursor
			stoppedMidBatch bool
		)
		for _, a := range batch {
			if ctx.Err() != nil {
				stoppedMidBatch = true
				break
			}
			if a.InBackoff {
				skipped++
				lastAttempted = a.VulnID
				continue
			}
			rec, ferr := fetch(ctx, a.VulnID)
			if ctx.Err() != nil {
				stoppedMidBatch = true
				break // a request cut by the shutdown is not an attempt
			}
			asked++
			lastAttempted = a.VulnID
			switch {
			case ferr == nil:
				recs = append(recs, rec)
			case errors.Is(ferr, collector.ErrAdvisoryNotFound):
				batchNotFound++
				isGone, merr := store.RecordAdvisoryNotFound(ctx, a.VulnID)
				if merr != nil {
					return worked, merr
				}
				if isGone {
					batchBecameGone++
				}
			default:
				batchFailed++
				if firstErr == nil {
					firstErr, firstErrID = ferr, a.VulnID
				}
				if merr := store.RecordAdvisoryFetchFailure(ctx, a.VulnID); merr != nil {
					return worked, merr
				}
			}
		}
		if len(recs) > 0 {
			// Stored before the cursor moves (SR-3: the marker stamps only
			// over work proven written). A record the store refuses is a
			// row another writer filled meanwhile.
			if _, err := store.UpsertAdvisories(ctx, recs, nil); err != nil {
				return worked, err
			}
		}
		if lastAttempted != cursor {
			if err := store.AdvanceAdvisoryDrainPass(ctx, lastAttempted, asked, skipped); err != nil {
				return worked, err
			}
			cursor = lastAttempted
		}
		worked = worked || asked > 0
		filled += len(recs)
		notFound += batchNotFound
		gone += batchBecameGone
		failed += batchFailed
		resting += skipped
		if batchFailed > 0 {
			// One line per batch, never one per identifier.
			logger.Warn("advisory drain: fetches failed; each is retried in a later pass, later each time",
				"failed", batchFailed, "first_vuln_id", firstErrID, "first_error", firstErr)
		}
		if stoppedMidBatch {
			return worked, ctx.Err()
		}
	}
	initial, err := store.CompleteAdvisoryDrainPass(ctx)
	if err != nil {
		return worked, err
	}
	// Reported by a pass that did something, and always by the first: its
	// completion is what an operator waits for after the deploy.
	if worked || initial {
		logger.Info("advisory drain: pass complete", "initial_pass", initial,
			"filled", filled, "not_found", notFound, "marked_upstream_gone", gone,
			"failed", failed, "resting_after_an_earlier_failure", resting)
	}
	return worked, nil
}
