// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"time"

	"github.com/aveloxis/aveloxis/internal/advisory"
	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// advisoryFeedEvery is the rest between two reads of the modified lists.
// OSV writes them on a quarter-hour cycle (the entry times of every list
// read on 2026-11-28 fall a few seconds after a quarter hour), so a
// shorter rest would read the same lists again.
const advisoryFeedEvery = 15 * time.Minute

// advisoryFeedOverlap is how far below its marker each read goes, so that
// an entry listed late is still seen. A day costs nothing: an entry the
// store already holds as new is skipped on a state read, without a request,
// and the lists carry about 350 entries a day in all.
const advisoryFeedOverlap = 24 * time.Hour

// advisoryFeedStore is the store half of the feed.
type advisoryFeedStore interface {
	GetAdvisoryFeedMarker(ctx context.Context, ecosystem string) (time.Time, bool, error)
	SetAdvisoryFeedMarker(ctx context.Context, ecosystem string, at time.Time) error
	GetAdvisoryStates(ctx context.Context, ids []string) (map[string]model.AdvisoryState, error)
	UpsertAdvisories(ctx context.Context, recs []model.AdvisoryRecord, named []string) (db.AdvisoryWriteCounts, error)
	RecordAdvisoryFetchFailure(ctx context.Context, vulnID string) error
	RecordAdvisoryNotFound(ctx context.Context, vulnID string) (bool, error)
	ClearAdvisoryFetchFailures(ctx context.Context, vulnIDs []string) error
	AdvisoriesDueForRefetch(ctx context.Context, limit int) ([]string, error)
}

// modifiedListReader reads the top of an ecosystem's modified list
// (collector.ReadModifiedSince).
type modifiedListReader func(ctx context.Context, ecosystem string, cutoff time.Time) (entries []collector.ModifiedEntry, newest time.Time, found bool, err error)

// runAdvisoryFeed is the ticker's feed (summary/70, 5.5): it reads OSV's
// modified lists and fetches each advisory that is new or changed, so the
// store learns of it without a scan having to ask. It only supplies
// fetches: what a stored record means for repositories is decided by the
// advisory write (owed stamps, owed re-links). Spawned once by Run.
//
// Per ecosystem it keeps a marker, the time of the newest entry it has
// applied. The first read after the deploy sets the marker to the top of
// the list and fetches nothing: the drain covers what already exists.
// Each later read goes down to the marker less an overlap and stops there.
// Entries are applied oldest first. An advisory whose fetch fails is
// counted and retried after its backoff (the drain's, on the advisory's own
// row), by this loop for a fetched record and by the drain for the rest,
// so one persistent failure neither blocks the marker nor is asked again
// on every tick. The marker moves only after the records read are stored.
func runAdvisoryFeed(ctx context.Context, store advisoryFeedStore, read modifiedListReader, fetch advisoryFetch, logger *slog.Logger, on bool, ecosystems []string, every time.Duration) {
	if !on {
		return
	}
	for {
		for _, eco := range ecosystems {
			if ctx.Err() != nil {
				return
			}
			n, failed, err := advisoryFeedPass(ctx, store, read, fetch, logger, eco, advisoryFeedOverlap)
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return // shutdown, not a failure
			}
			if err != nil {
				logger.Warn("advisory feed: an ecosystem's modified list could not be applied; its marker has not moved, and it is read again after the rest",
					"ecosystem", eco, "rest", every, "error", err)
				continue
			}
			if n > 0 || failed > 0 {
				logger.Info("advisory feed: new or changed advisories fetched", "ecosystem", eco, "fetched", n, "failed", failed)
			}
		}
		if n, failed, err := advisoryRefetchPass(ctx, store, fetch, logger); err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return
			}
			logger.Warn("advisory feed: the retry of failed refreshes stopped", "error", err)
		} else if n > 0 || failed > 0 {
			logger.Info("advisory feed: advisories whose refresh had failed were asked for again", "fetched", n, "failed", failed)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(every):
		}
	}
}

// advisoryFeedPass reads one ecosystem's list once and applies it.
func advisoryFeedPass(ctx context.Context, store advisoryFeedStore, read modifiedListReader, fetch advisoryFetch, logger *slog.Logger, ecosystem string, overlap time.Duration) (fetched, failed int, err error) {
	marker, started, err := store.GetAdvisoryFeedMarker(ctx, ecosystem)
	if err != nil {
		return 0, 0, err
	}
	if !started {
		// The first read: the marker goes to the top of the list. A cutoff
		// no entry reaches reads one chunk and returns the newest time.
		_, newest, found, err := read(ctx, ecosystem, time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC))
		if err != nil || !found || newest.IsZero() {
			return 0, 0, err
		}
		return 0, 0, store.SetAdvisoryFeedMarker(ctx, ecosystem, notAfter(newest, time.Now()))
	}
	entries, newest, found, err := read(ctx, ecosystem, marker.Add(-overlap))
	if err != nil || !found || len(entries) == 0 {
		return 0, 0, err
	}
	// The marker is never set past now (review round 1, B7). It only
	// moves forward, so a line dated in the future put the cutoff beyond
	// every real line for good. The line itself is left as listed: its
	// advisory is held as read once the stored record carries that same
	// modified time, which is where the list's time comes from. A record
	// whose own modified time is EARLIER than a future listed time is
	// fetched again at each pass until that time has come.
	newest = notAfter(newest, time.Now())
	// One line per advisory: its newest (the list has one, but a list
	// rewritten under the read could repeat an identifier).
	latest := map[string]time.Time{}
	var ids []string
	for _, e := range entries {
		if at, seen := latest[e.ID]; !seen || e.Time.After(at) {
			if !seen {
				ids = append(ids, e.ID)
			}
			latest[e.ID] = e.Time
		}
	}
	states, err := store.GetAdvisoryStates(ctx, ids)
	if err != nil {
		return 0, 0, err
	}
	var need []string
	for _, id := range ids {
		st, held := states[id]
		at := latest[id]
		switch {
		case held && st.InBackoff:
			// Its retry time has not come; the retry is the drain's or
			// the refetch pass's.
		case held && st.FillState == model.AdvisoryFull && st.DecoderFormat >= advisory.DecoderFormat &&
			((st.ModifiedAt != nil && !st.ModifiedAt.Before(at)) || (st.FetchedAt != nil && !st.FetchedAt.Before(at))):
			// The store holds this version, or read the record after it
			// was listed.
		default:
			need = append(need, id)
		}
	}
	// Oldest first.
	sort.Slice(need, func(i, j int) bool {
		if !latest[need[i]].Equal(latest[need[j]]) {
			return latest[need[i]].Before(latest[need[j]])
		}
		return need[i] < need[j]
	})
	fetched, failed, err = fetchAndStoreAdvisories(ctx, store, fetch, logger, need, states)
	if err != nil {
		return fetched, failed, err
	}
	// Stored, or counted for a retry: the marker may move (SR-3).
	return fetched, failed, store.SetAdvisoryFeedMarker(ctx, ecosystem, newest)
}

// advisoryRefetchPass asks again for fetched advisories whose refresh
// failed and whose retry time has come.
func advisoryRefetchPass(ctx context.Context, store advisoryFeedStore, fetch advisoryFetch, logger *slog.Logger) (fetched, failed int, err error) {
	due, err := store.AdvisoriesDueForRefetch(ctx, advisoryDrainBatch)
	if err != nil || len(due) == 0 {
		return 0, 0, err
	}
	states := make(map[string]model.AdvisoryState, len(due))
	for _, id := range due {
		states[id] = model.AdvisoryState{FillState: model.AdvisoryFull}
	}
	return fetchAndStoreAdvisories(ctx, store, fetch, logger, due, states)
}

// fetchAndStoreAdvisories fetches the advisories one request at a time and
// stores them in batches of the store's own transaction size. An
// identifier whose fetch fails is given a row if it has none (so the
// failure has somewhere to be counted) and counted; a not-found is recorded
// for a row the store holds. A store error stops the pass.
func fetchAndStoreAdvisories(ctx context.Context, store advisoryFeedStore, fetch advisoryFetch, logger *slog.Logger, ids []string, states map[string]model.AdvisoryState) (fetched, failed int, err error) {
	for start := 0; start < len(ids); start += advisoryDrainBatch {
		batch := ids[start:min(start+advisoryDrainBatch, len(ids))]
		var recs []model.AdvisoryRecord
		var read, failedIDs, stubs []string
		for _, id := range batch {
			if ctx.Err() != nil {
				return fetched, failed, ctx.Err()
			}
			rec, ferr := fetch(ctx, id)
			_, held := states[id]
			switch {
			case ferr == nil:
				rec.VulnID = id
				recs = append(recs, rec)
				read = append(read, id)
			case errors.Is(ferr, context.Canceled) || ctx.Err() != nil:
				return fetched, failed, context.Canceled
			case errors.Is(ferr, collector.ErrAdvisoryNotFound):
				// Listed and then gone: nothing to store. A held row
				// counts the answer toward upstream-gone.
				if held {
					if _, nerr := store.RecordAdvisoryNotFound(ctx, id); nerr != nil {
						return fetched, failed, nerr
					}
				}
			default:
				failed++
				failedIDs = append(failedIDs, id)
				if !held {
					stubs = append(stubs, id)
				}
			}
		}
		for _, id := range stubs {
			recs = append(recs, model.AdvisoryRecord{VulnID: id})
		}
		if len(recs) > 0 {
			sort.Slice(recs, func(i, j int) bool { return recs[i].VulnID < recs[j].VulnID })
			if _, err := store.UpsertAdvisories(ctx, recs, read); err != nil {
				return fetched, failed, err
			}
		}
		fetched += len(read)
		if err := store.ClearAdvisoryFetchFailures(ctx, read); err != nil {
			return fetched, failed, err
		}
		for _, id := range failedIDs {
			if err := store.RecordAdvisoryFetchFailure(ctx, id); err != nil {
				return fetched, failed, err
			}
		}
		if len(failedIDs) > 0 {
			logger.Warn("advisory feed: advisories could not be fetched; each is retried after its backoff",
				"failed", len(failedIDs), "sample", failedIDs[0])
		}
	}
	return fetched, failed, nil
}

// notAfter is t, or limit when t is later.
func notAfter(t, limit time.Time) time.Time {
	if t.After(limit) {
		return limit
	}
	return t
}
