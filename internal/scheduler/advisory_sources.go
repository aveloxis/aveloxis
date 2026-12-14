// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
)

// advisorySourcePoll is how often the loop looks at which sources are due.
// Every interval is a whole number of hours, and the backoff after a
// failure is counted in hours, so an hourly look is the finest that
// changes anything.
const advisorySourcePoll = time.Hour

// advisorySourceStore is what the loop itself needs of the store; the
// loaders take the store whole.
type advisorySourceStore interface {
	AdvisorySourceDue(ctx context.Context, source string, every time.Duration) (bool, error)
	NoteAdvisorySourceFailure(ctx context.Context, source string) error
	NoteAdvisorySourceSkipped(ctx context.Context, source string) error
	EndAdvisorySourceHoldAfter(ctx context.Context, source string, bound time.Duration) (bool, error)
}

// advisorySourcePlan is one enabled source: how often it is loaded, and its
// loader.
type advisorySourcePlan struct {
	source string
	every  time.Duration
	load   func(ctx context.Context) (collector.EnrichOutcome, error)
}

// advisorySourcePlans turns the configuration into the sources the loop
// runs, in the order it runs them, and the options every loader is given.
// The single place that reads these knobs for the loop.
func advisorySourcePlans(c *config.CollectionConfig, store *db.PostgresStore, logger *slog.Logger, workDir string) ([]advisorySourcePlan, collector.EnrichOptions) {
	share, min := c.SourceClearGuard()
	opts := collector.EnrichOptions{Guard: db.ClearGuard{Share: share, Min: min}, WorkDir: workDir}
	every := c.AdvisorySourceInterval()
	catalogues := map[string]bool{}
	for _, name := range c.ExploitedCatalogueList() {
		catalogues[name] = true
	}
	var plans []advisorySourcePlan
	if catalogues[config.CatalogueKEV] {
		plans = append(plans, advisorySourcePlan{source: db.SourceKEV, every: every, load: func(ctx context.Context) (collector.EnrichOutcome, error) {
			return collector.LoadKEV(ctx, store, logger, opts)
		}})
	}
	if c.EPSSScoresValue() {
		plans = append(plans, advisorySourcePlan{source: db.SourceEPSS, every: every, load: func(ctx context.Context) (collector.EnrichOutcome, error) {
			return collector.LoadEPSS(ctx, store, logger, opts)
		}})
	}
	if catalogues[config.CatalogueEUVD] {
		plans = append(plans, advisorySourcePlan{source: db.SourceEUVD, every: every, load: func(ctx context.Context) (collector.EnrichOutcome, error) {
			return collector.LoadEUVD(ctx, store, logger, opts)
		}})
	}
	if d := c.CVERecordsInterval(); d > 0 {
		plans = append(plans, advisorySourcePlan{source: db.SourceCVE, every: d, load: func(ctx context.Context) (collector.EnrichOutcome, error) {
			return collector.LoadCVERecords(ctx, store, logger, opts)
		}})
	}
	return plans, opts
}

// runAdvisorySources is the loop that keeps the enrichment sources loaded
// (summary/70, 5.6): once an hour it loads each source that is due. Spawned
// once by Run; two serve processes on one database are kept apart by each
// source's lock.
func runAdvisorySources(ctx context.Context, store advisorySourceStore, logger *slog.Logger, plans []advisorySourcePlan, holdBound time.Duration, applied func()) {
	if len(plans) == 0 {
		return
	}
	for {
		// A load that applied a file can move what the package views show
		// without owing any stamp (a score is in no cached answer, so no
		// settler pass follows it): the views are asked to refresh.
		if advisorySourcePass(ctx, store, logger, plans, holdBound) > 0 && applied != nil {
			applied()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(advisorySourcePoll):
		}
	}
}

// advisorySourcePass looks at every source once. A source that fails is
// noted, for its backoff, and the others still run: the sources are
// independent.
func advisorySourcePass(ctx context.Context, store advisorySourceStore, logger *slog.Logger, plans []advisorySourcePlan, holdBound time.Duration) (applied int) {
	for _, p := range plans {
		if ctx.Err() != nil {
			return applied
		}
		// A first load that never completes must not hold stamps for ever.
		if ended, err := store.EndAdvisorySourceHoldAfter(ctx, p.source, holdBound); err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return applied
			}
			logger.Warn("advisory sources: could not apply the first-load hold's bound", "source", p.source, "error", err)
		} else if ended {
			logger.Warn("an enrichment source's first-load hold ended by its bound: the first load did not complete in time, and what it did load is settled now",
				"source", p.source, "bound", holdBound)
		}
		due, err := store.AdvisorySourceDue(ctx, p.source, p.every)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return applied
			}
			logger.Warn("advisory sources: could not read whether a source is due; it is looked at again after the rest",
				"source", p.source, "rest", advisorySourcePoll, "error", err)
			continue
		}
		if !due {
			continue
		}
		out, err := p.load(ctx)
		if errors.Is(err, context.Canceled) || ctx.Err() != nil {
			return applied // shutdown, not a failure
		}
		switch {
		case err != nil:
			// Worded by the stage the load stopped at (VA-3, round 1 of
			// the chunk-2 review): "nothing was cleared" is true only of a
			// load that stopped before its apply.
			logger.Warn(advisorySourceFailureMessage(err), "source", p.source, "error", err)
			if nerr := store.NoteAdvisorySourceFailure(ctx, p.source); nerr != nil && ctx.Err() == nil {
				logger.Warn("advisory sources: could not record a failed load", "source", p.source, "error", nerr)
			}
		case out.Skipped == "":
			applied++
		case out.Skipped == collector.EnrichSameFile:
			if nerr := store.NoteAdvisorySourceSkipped(ctx, p.source); nerr != nil && ctx.Err() == nil {
				logger.Warn("advisory sources: could not record a look at a source", "source", p.source, "error", nerr)
			}
		}
	}
	return applied
}

// advisorySourceFailureMessage is the loop's line for a failed load, by the
// stage the load stopped at.
func advisorySourceFailureMessage(err error) string {
	switch {
	case errors.Is(err, collector.ErrEnrichApplied):
		return "an enrichment source's file was applied, clears included, and a step after the apply failed; it is tried again after its backoff"
	case errors.Is(err, collector.ErrEnrichApplyStopped):
		return "an enrichment source's apply stopped before it completed: what it applied stays, clears included, the file is not recorded as applied, and it is applied again after its backoff"
	default:
		return "an enrichment source could not be loaded; nothing was cleared, and it is tried again after its backoff"
	}
}
