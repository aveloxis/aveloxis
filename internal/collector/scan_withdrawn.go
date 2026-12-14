// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/safego"
)

// omittedStore is what the withdrawal check needs of the store.
type omittedStore interface {
	GetAdvisoryStates(ctx context.Context, ids []string) (map[string]model.AdvisoryState, error)
	UpsertAdvisories(ctx context.Context, recs []model.AdvisoryRecord, named []string) (db.AdvisoryWriteCounts, error)
	RecordAdvisoryNotFound(ctx context.Context, vulnID string) (bool, error)
}

// omittedAdvisoryCheck is the scan's answer to linking's question
// (linking.Universe.OmittedCheck; summary/70, 5.4): of the advisories a
// complete answer omitted for a package still in the build, which are
// withdrawn, and which could not be read?
//
// OSV leaves a withdrawn advisory out of its query answers, so the
// omission alone does not say the dependency moved past the advisory. For
// each advisory, with the time the answer was asked:
//
//   - the store says withdrawn: withdrawn, no request;
//   - the store holds a record fetched at or after that time, not
//     withdrawn: it closes, no request (both times are the database's);
//   - otherwise the record is read now. Withdrawn in it: withdrawn. A
//     not-found lets the finding close and is remembered toward
//     upstream_gone. Any other failure, a cancelled read included, leaves
//     the advisory unread, and linking holds its findings for this cycle:
//     a failed read is not "not withdrawn" (SR-5).
//
// The records read are stored before the answer is given, so the store's
// own rule (a queried finding of a withdrawn advisory is not closed) and
// the class agree with it. If the store cannot be read, or the records
// cannot be stored, every advisory concerned is unread.
func omittedAdvisoryCheck(store omittedStore, logger *slog.Logger, repoID int64,
	fetch func(ctx context.Context, id string) (model.AdvisoryRecord, error)) func(ctx context.Context, askedAt map[string]time.Time) (withdrawn, unread map[string]bool) {
	return func(ctx context.Context, askedAt map[string]time.Time) (withdrawn, unread map[string]bool) {
		withdrawn, unread = map[string]bool{}, map[string]bool{}
		ids := make([]string, 0, len(askedAt))
		for id := range askedAt {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		states, err := store.GetAdvisoryStates(ctx, ids)
		if err != nil {
			for _, id := range ids {
				unread[id] = true
			}
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return withdrawn, unread // a shutdown, not a failure
			}
			logger.Warn("could not read the advisory store before closing findings a complete answer omitted; they are kept open this cycle",
				"repo_id", repoID, "advisories", len(ids), "error", err)
			return withdrawn, unread
		}
		var toRead []string
		for _, id := range ids {
			st, held := states[id]
			switch {
			case held && st.WithdrawnAt != nil:
				withdrawn[id] = true
			case held && st.FillState == model.AdvisoryFull && st.FetchedAt != nil && !st.FetchedAt.Before(askedAt[id]):
				// Read since the answer was asked, and not withdrawn.
			default:
				toRead = append(toRead, id)
			}
		}
		if len(toRead) == 0 {
			return withdrawn, unread
		}
		var (
			mu       sync.Mutex
			recs     []model.AdvisoryRecord
			failures int
		)
		panicked := forEachOSVDetail(ctx, toRead, logger, func(id string) {
			rec, err := fetch(ctx, id)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				rec.VulnID = id
				recs = append(recs, rec)
			case errors.Is(err, ErrAdvisoryNotFound):
				// The source no longer has it: the finding may close.
				if _, nerr := store.RecordAdvisoryNotFound(ctx, id); nerr != nil {
					if errors.Is(nerr, context.Canceled) || ctx.Err() != nil {
						return // a shutdown, not a failure
					}
					logger.Warn("could not record an advisory's not-found answer", "repo_id", repoID, "vuln_id", id, "error", nerr)
				}
			default:
				unread[id] = true
				failures++
			}
		})
		// A read that panicked gave no answer: unread, and its finding is
		// held (the panic itself is logged with its stack by the worker).
		for _, id := range panicked {
			unread[id] = true
		}
		failures += len(panicked)
		// An identifier the workers never reached (a shutdown) was not read.
		done := make(map[string]bool, len(recs))
		for _, r := range recs {
			done[r.VulnID] = true
		}
		if ctx.Err() != nil {
			for _, id := range toRead {
				if !done[id] {
					unread[id] = true
				}
			}
		}
		if len(recs) > 0 {
			sort.Slice(recs, func(i, j int) bool { return recs[i].VulnID < recs[j].VulnID })
			if _, err := store.UpsertAdvisories(ctx, recs, nil); err != nil {
				for _, r := range recs {
					unread[r.VulnID] = true
				}
				if errors.Is(err, context.Canceled) || ctx.Err() != nil {
					return withdrawn, unread // a shutdown, not a failure
				}
				logger.Warn("could not store the advisory records read before closing findings; they are kept open this cycle",
					"repo_id", repoID, "advisories", len(recs), "error", err)
				return withdrawn, unread
			}
			for _, r := range recs {
				if r.WithdrawnAt != nil {
					withdrawn[r.VulnID] = true
				}
			}
		}
		if failures > 0 && ctx.Err() == nil {
			logger.Warn("advisory records could not be read before closing findings a complete answer omitted; those findings are kept open this cycle",
				"repo_id", repoID, "unread", failures, "asked", len(toRead))
		}
		return withdrawn, unread
	}
}

// exceptNamed wraps the check so that an advisory some answer of the scan
// named is not asked about and is in neither result: being named is proof
// the source has it and has not withdrawn it.
func exceptNamed(purlIDs map[string][]string,
	check func(ctx context.Context, askedAt map[string]time.Time) (withdrawn, unread map[string]bool)) func(ctx context.Context, askedAt map[string]time.Time) (withdrawn, unread map[string]bool) {
	return func(ctx context.Context, askedAt map[string]time.Time) (map[string]bool, map[string]bool) {
		named := map[string]bool{}
		for _, ids := range purlIDs {
			for _, id := range ids {
				named[id] = true
			}
		}
		ask := make(map[string]time.Time, len(askedAt))
		for id, at := range askedAt {
			if !named[id] {
				ask[id] = at
			}
		}
		if len(ask) == 0 {
			return map[string]bool{}, map[string]bool{}
		}
		return check(ctx, ask)
	}
}

// forEachOSVDetail runs do for each identifier on the detail phase's fixed
// workers (osvDetailWorkers) and returns when all are done. On a cancelled
// context the identifiers not yet handed out are skipped.
//
// Each call of do is recovered on its own, and the identifiers whose call
// panicked are returned (review round 1, A6). The recover used to sit at
// the worker: a panic ended that worker with its identifier accounted for
// nowhere, and after as many panics as there are workers nobody was left
// to take the rest, so the caller never returned. A caller for which "not
// read" matters must treat the returned identifiers as not read.
func forEachOSVDetail(ctx context.Context, ids []string, logger *slog.Logger, do func(id string)) (panicked []string) {
	idCh := make(chan string)
	var wg sync.WaitGroup
	var mu sync.Mutex
	one := func(id string) {
		defer safego.RecoverWith(logger, "osv-detail-fetch", func(any) {
			mu.Lock()
			panicked = append(panicked, id)
			mu.Unlock()
		})
		do(id)
	}
	for range osvDetailWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer safego.Recover(logger, "osv-detail-fetch") // the loop itself
			for id := range idCh {
				one(id)
			}
		}()
	}
feed:
	for _, id := range ids {
		select {
		case idCh <- id:
		case <-ctx.Done():
			break feed
		}
	}
	close(idCh)
	wg.Wait()
	sort.Strings(panicked)
	return panicked
}
