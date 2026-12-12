// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/advisory"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

type fakeAdvisoryStore struct {
	states   map[string]model.AdvisoryState
	readErr  error
	writeErr error
	asked    []string
	recs     []model.AdvisoryRecord
	named    []string
	writes   int
}

func (f *fakeAdvisoryStore) GetAdvisoryStates(_ context.Context, ids []string) (map[string]model.AdvisoryState, error) {
	f.asked = ids
	return f.states, f.readErr
}

func (f *fakeAdvisoryStore) UpsertAdvisories(_ context.Context, recs []model.AdvisoryRecord, named []string) (db.AdvisoryWriteCounts, error) {
	f.writes++
	f.recs, f.named = recs, named
	return db.AdvisoryWriteCounts{}, f.writeErr
}

// What a scan sends to the store, by what the store holds: only what it
// needs. The boundary is stated: a record with the SAME modified time as
// the stored one is not sent; a newer one is.
func TestScanSendsOnlyTheAdvisoriesTheStoreNeeds(t *testing.T) {
	at := func(s string) *time.Time { v, _ := time.Parse(time.RFC3339, s); return &v }
	rec := func(id, modified string) *advisory.Record {
		return &advisory.Record{ID: id, Modified: modified, Summary: id}
	}
	store := &fakeAdvisoryStore{states: map[string]model.AdvisoryState{
		"B-same":       {FillState: "full", DecoderFormat: advisory.DecoderFormat, ModifiedAt: at("2026-01-01T00:00:00Z")},
		"C-newer":      {FillState: "full", DecoderFormat: advisory.DecoderFormat, ModifiedAt: at("2026-01-01T00:00:00Z")},
		"D-older":      {FillState: "full", DecoderFormat: advisory.DecoderFormat, ModifiedAt: at("2026-01-01T00:00:00Z")},
		"E-seeded":     {FillState: "seeded"},
		"F-stub":       {FillState: "stub", NotFoundPending: true},
		"G-format":     {FillState: "full", DecoderFormat: advisory.DecoderFormat - 1, ModifiedAt: at("2026-01-01T00:00:00Z")},
		"H-nodetail":   {FillState: "stub"},
		"I-undated":    {FillState: "full", DecoderFormat: advisory.DecoderFormat},
		"J-norecdate":  {FillState: "full", DecoderFormat: advisory.DecoderFormat, ModifiedAt: at("2026-01-01T00:00:00Z")},
		"K-gone":       {FillState: "upstream_gone", NotFoundPending: true},
		"L-gonedetail": {FillState: "upstream_gone", NotFoundPending: true},
	}}
	details := map[string]*advisory.Record{
		"A-absent": rec("A-absent", "2026-01-01T00:00:00Z"), "B-same": rec("B-same", "2026-01-01T00:00:00Z"),
		"C-newer": rec("C-newer", "2026-01-01T00:00:00.000000001Z"), "D-older": rec("D-older", "2025-12-31T23:59:59Z"),
		"E-seeded": rec("E-seeded", ""), "F-stub": rec("F-stub", ""), "G-format": rec("G-format", "2026-01-01T00:00:00Z"),
		"I-undated": rec("I-undated", "2026-01-01T00:00:00Z"), "J-norecdate": rec("J-norecdate", "not a time"),
		"L-gonedetail": rec("the record calls itself something else", ""),
	}
	purlIDs := map[string][]string{
		"pkg:npm/a@1": {"A-absent", "B-same", "C-newer", "D-older", "E-seeded", "F-stub", "", "A-absent"},
		"pkg:npm/b@1": {"G-format", "H-nodetail", "I-undated", "J-norecdate", "K-gone", "L-gonedetail", "M-absent-nodetail", "B-same"},
	}
	if err := storeScanAdvisories(context.Background(), store, quietLogger(), 1, purlIDs, details); err != nil {
		t.Fatal(err)
	}
	if len(store.asked) != 13 {
		t.Errorf("the pre-read asked for %d identifiers; want the 13 distinct non-empty ones: %v", len(store.asked), store.asked)
	}
	var sent []string
	for _, r := range store.recs {
		kind := "stub"
		if r.Full {
			kind = "full"
		}
		sent = append(sent, r.VulnID+":"+kind)
	}
	want := []string{"A-absent:full", "C-newer:full", "E-seeded:full", "F-stub:full", "G-format:full", "I-undated:full", "L-gonedetail:full", "M-absent-nodetail:stub"}
	if !reflect.DeepEqual(sent, want) {
		t.Errorf("sent\n %v\nwant\n %v", sent, want)
	}
	if want := []string{"F-stub", "K-gone", "L-gonedetail"}; !reflect.DeepEqual(store.named, want) {
		t.Errorf("named (a pending not-found the answer clears) = %v; want %v", store.named, want)
	}
}

// Nothing to send is no write at all; a store failure fails the scan.
func TestScanAdvisoryStoreFailures(t *testing.T) {
	ctx := context.Background()
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	held := &fakeAdvisoryStore{states: map[string]model.AdvisoryState{"X": {FillState: "full", DecoderFormat: advisory.DecoderFormat, ModifiedAt: &at}}}
	purlIDs := map[string][]string{"p": {"X"}}
	details := map[string]*advisory.Record{"X": {ID: "X", Modified: "2026-01-01T00:00:00Z"}}
	if err := storeScanAdvisories(ctx, held, quietLogger(), 1, purlIDs, details); err != nil || held.writes != 0 {
		t.Errorf("an advisory the store holds as new: err %v, %d writes; want none", err, held.writes)
	}
	none := &fakeAdvisoryStore{}
	if err := storeScanAdvisories(ctx, none, quietLogger(), 1, map[string][]string{"p": nil}, nil); err != nil || none.asked != nil {
		t.Errorf("an answer that names nothing read the store: %v %v", err, none.asked)
	}
	boom := &net.OpError{Op: "read", Err: errors.New("reset")}
	readFails := &fakeAdvisoryStore{readErr: boom}
	if err := storeScanAdvisories(ctx, readFails, quietLogger(), 1, purlIDs, details); !errors.Is(err, boom) || readFails.writes != 0 {
		t.Errorf("a failed pre-read: err %v, %d writes; want the error and no write (a read error is not \"absent\")", err, readFails.writes)
	}
	writeFails := &fakeAdvisoryStore{writeErr: boom}
	if err := storeScanAdvisories(ctx, writeFails, quietLogger(), 1, purlIDs, details); !errors.Is(err, boom) {
		t.Errorf("a failed write: err %v; want it returned", err)
	}
}
