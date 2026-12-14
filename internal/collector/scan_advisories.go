// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"fmt"
	"log/slog"
	"sort"

	"github.com/aveloxis/aveloxis/internal/advisory"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// advisoryWriter is what storeScanAdvisories needs of the store.
type advisoryWriter interface {
	GetAdvisoryStates(ctx context.Context, ids []string) (map[string]model.AdvisoryState, error)
	UpsertAdvisories(ctx context.Context, recs []model.AdvisoryRecord, named []string) (db.AdvisoryWriteCounts, error)
}

// storeScanAdvisories stores the advisories a scan's answer names, before
// the scan's findings are written (summary/70, 5.1).
//
// It first reads, without locking, what the store holds for those
// identifiers, and sends only what the store needs: an advisory it does not
// hold, one that is not a fetched record, one read by an older decoder, or
// one whose record here is newer than the stored one. Sending every
// advisory on every scan would put every worker on the same popular rows
// on every job. An identifier whose detail could not be fetched is sent as
// a stub, which the store inserts only where the advisory is absent.
//
// An identifier the answer names is proof the source still has it: a
// pending not-found for it is cleared.
func storeScanAdvisories(ctx context.Context, store advisoryWriter, logger *slog.Logger, repoID int64, purlIDs map[string][]string, details map[string]*advisory.Record) error {
	seen := map[string]bool{}
	var ids []string
	for _, list := range purlIDs {
		for _, id := range list {
			if id != "" && !seen[id] {
				seen[id] = true
				ids = append(ids, id)
			}
		}
	}
	if len(ids) == 0 {
		return nil
	}
	sort.Strings(ids)
	states, err := store.GetAdvisoryStates(ctx, ids)
	if err != nil {
		return fmt.Errorf("reading the advisory store: %w", err)
	}
	var (
		recs  []model.AdvisoryRecord
		named []string
	)
	for _, id := range ids {
		st, held := states[id]
		if held && st.NotFoundPending {
			named = append(named, id)
		}
		rec := details[id]
		if rec == nil {
			if !held {
				recs = append(recs, advisory.Stub(id))
			}
			continue
		}
		if held && !advisoryRecordIsNews(st, rec) {
			continue
		}
		form, err := advisory.StoreForm(rec, advisory.SourceOSV)
		if err != nil {
			// Unreachable for a decoded record; never silent.
			logger.Warn("advisory record could not be put into its store form; stored as an identifier only",
				"repo_id", repoID, "vuln_id", id, "error", err)
			if !held {
				recs = append(recs, advisory.Stub(id))
			}
			continue
		}
		form.VulnID = id // the identifier asked for, whatever the record calls itself
		recs = append(recs, form)
	}
	if len(recs) == 0 && len(named) == 0 {
		return nil
	}
	counts, err := store.UpsertAdvisories(ctx, recs, named)
	if err != nil {
		return fmt.Errorf("storing advisories: %w", err)
	}
	if counts.Filled > 0 || counts.Stubs > 0 {
		logger.Info("advisories stored", "repo_id", repoID, "named", len(ids),
			"filled", counts.Filled, "stubs", counts.Stubs, "already_newer", counts.Refused)
	}
	return nil
}

// advisoryRecordIsNews reports whether a fetched record should be sent to a
// store that holds the advisory in the given state. It is the scan's
// pre-read form of the store's own guard (upsertFullAdvisorySQL), which
// decides again under its lock: this one only saves the write.
func advisoryRecordIsNews(st model.AdvisoryState, rec *advisory.Record) bool {
	if st.FillState != model.AdvisoryFull || st.DecoderFormat < advisory.DecoderFormat {
		return true
	}
	modified, ok := rec.ModifiedAt()
	if !ok {
		return false
	}
	return st.ModifiedAt == nil || modified.After(*st.ModifiedAt)
}
