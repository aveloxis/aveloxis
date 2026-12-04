// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The advisory store's write rules (summary/70, 5.1), against the real
// database: what replaces what, when the children and the history are
// written, and that a writer changes only its own source's rows.

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

func advTime(s string) *time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return &t
}

// advFull is a fetched record for the tests: one keyed affected entry and
// two aliases, everything else derived from the arguments.
func advFull(id, summary, modified string) model.AdvisoryRecord {
	r := model.AdvisoryRecord{
		VulnID: id, Full: true, Source: "osv.dev", CVEID: "CVE-2099-" + strings.TrimPrefix(id, "AVT-"),
		Severity: "HIGH", CVSSScore: 7.5, CVSSVector: "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:N/A:N",
		Summary: summary, Details: "details of " + summary,
		ReferencesJSON: []byte(`[{"type":"WEB","url":"https://example.invalid/` + id + `"}]`),
		Aliases:        []string{"PYSEC-" + id, "CVE-2099-" + strings.TrimPrefix(id, "AVT-")},
		DecoderFormat:  1,
		Affected: []model.AdvisoryAffected{{Ecosystem: "npm", Name: "avt-pkg", PackageKey: "npm|avt-pkg",
			RangesJSON: []byte(`[{"type":"SEMVER","events":[{"introduced":"0"},{"fixed":"1.2.0"}]}]`), VersionsJSON: []byte(`[]`)}},
		AffectedDigest: "digest-" + summary,
	}
	if modified != "" {
		r.ModifiedAt = advTime(modified)
	}
	return r
}

func advCleanup(t *testing.T, store *PostgresStore, prefix string) {
	t.Helper()
	del := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE $1`, prefix+"%")
	}
	del()
	t.Cleanup(del)
}

type advRow struct {
	state, summary, digest, source string
	format                         int
	modified                       *time.Time
	notFound                       *time.Time
	goneFrom                       *string
	malicious                      bool
	aliases, affected, history     int
}

func advRead(t *testing.T, store *PostgresStore, id string) advRow {
	t.Helper()
	var r advRow
	err := store.pool.QueryRow(context.Background(), `
		SELECT a.fill_state, a.summary, a.affected_digest, a.source, a.decoder_format, a.modified_at, a.not_found_at,
		       a.gone_from_state, a.malicious,
		       (SELECT count(*) FROM aveloxis_data.advisory_aliases x WHERE x.vuln_id = a.vuln_id),
		       (SELECT count(*) FROM aveloxis_data.advisory_affected x WHERE x.vuln_id = a.vuln_id),
		       (SELECT count(*) FROM aveloxis_data.advisory_history x WHERE x.vuln_id = a.vuln_id)
		FROM aveloxis_data.advisories a WHERE a.vuln_id = $1`, id).
		Scan(&r.state, &r.summary, &r.digest, &r.source, &r.format, &r.modified, &r.notFound, &r.goneFrom, &r.malicious,
			&r.aliases, &r.affected, &r.history)
	if err != nil {
		t.Fatalf("reading advisory %s: %v", id, err)
	}
	return r
}

func advUpsert(t *testing.T, store *PostgresStore, named []string, recs ...model.AdvisoryRecord) AdvisoryWriteCounts {
	t.Helper()
	c, err := store.UpsertAdvisories(context.Background(), recs, named)
	if err != nil {
		t.Fatalf("UpsertAdvisories: %v", err)
	}
	return c
}

// A full record always replaces a stub or a seeded row; a stub never
// replaces anything; full over full applies only for a newer modified time.
func TestAdvisoryFillStateRules(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "AVT-")
	ctx := context.Background()

	// A stub, then the same stub again, then a full record with no
	// modified time at all: full replaces stub.
	if c := advUpsert(t, store, nil, model.AdvisoryRecord{VulnID: "AVT-1"}); c.Stubs != 1 {
		t.Fatalf("first stub: %+v", c)
	}
	if c := advUpsert(t, store, nil, model.AdvisoryRecord{VulnID: "AVT-1"}); c.Stubs != 0 {
		t.Fatalf("a second stub wrote something: %+v", c)
	}
	if r := advRead(t, store, "AVT-1"); r.state != "stub" || r.aliases != 0 || r.history != 0 {
		t.Fatalf("after two stubs: %+v", r)
	}
	if c := advUpsert(t, store, nil, advFull("AVT-1", "first", "")); c.Filled != 1 {
		t.Fatalf("full over stub: %+v", c)
	}
	r := advRead(t, store, "AVT-1")
	if r.state != "full" || r.summary != "first" || r.aliases != 2 || r.affected != 1 || r.format != 1 {
		t.Fatalf("after full over stub: %+v", r)
	}
	if r.history != 0 {
		t.Errorf("a stub has no displayed form and must leave no history row; got %d", r.history)
	}

	// Full then stub: nothing moves.
	if c := advUpsert(t, store, nil, model.AdvisoryRecord{VulnID: "AVT-1"}); c.Stubs != 0 {
		t.Fatalf("a stub over a full row: %+v", c)
	}
	if r := advRead(t, store, "AVT-1"); r.state != "full" || r.summary != "first" {
		t.Fatalf("a stub replaced a full row: %+v", r)
	}

	// Full over full with no modified time on either side, and with equal
	// modified times: refused, row, children and history untouched.
	if c := advUpsert(t, store, nil, advFull("AVT-1", "second", "")); c.Refused != 1 || c.Filled != 0 {
		t.Fatalf("full over full without a modified time: %+v", c)
	}
	advUpsert(t, store, nil, advFull("AVT-2", "v1", "2026-01-01T00:00:00Z"))
	same := advFull("AVT-2", "v1-again", "2026-01-01T00:00:00Z")
	same.Aliases, same.Affected = []string{"ONLY-ONE"}, nil
	if c := advUpsert(t, store, nil, same); c.Refused != 1 {
		t.Fatalf("full over full with an equal modified time: %+v", c)
	}
	if r := advRead(t, store, "AVT-2"); r.summary != "v1" || r.aliases != 2 || r.affected != 1 || r.history != 0 {
		t.Fatalf("a refused record changed the row, its children or its history: %+v", r)
	}

	// A newer record applies; the old displayed form goes to the history,
	// once. An OLDER record after it leaves everything untouched.
	newer := advFull("AVT-2", "v2", "2026-02-01T00:00:00Z")
	newer.Aliases = []string{"CVE-2099-2", "GHSA-new", "GHSA-new", ""}
	newer.Affected = append(newer.Affected, model.AdvisoryAffected{Ecosystem: "Debian:12", Name: "x", RangesJSON: []byte(`[]`), VersionsJSON: []byte(`["1","2"]`)})
	if c := advUpsert(t, store, nil, newer); c.Filled != 1 {
		t.Fatalf("a newer full record: %+v", c)
	}
	r = advRead(t, store, "AVT-2")
	if r.summary != "v2" || r.aliases != 2 || r.affected != 2 || r.history != 1 || r.digest != "digest-v2" {
		t.Fatalf("after the newer record (aliases are distinct and non-empty; both entries stored): %+v", r)
	}
	var variantSummary string
	var variantAliases int
	if err := store.pool.QueryRow(ctx, `SELECT variant->>'summary', jsonb_array_length(variant->'aliases')
		FROM aveloxis_data.advisory_history WHERE vuln_id = 'AVT-2'`).Scan(&variantSummary, &variantAliases); err != nil {
		t.Fatal(err)
	}
	if variantSummary != "v1" || variantAliases != 2 {
		t.Errorf("the history holds summary %q with %d aliases; want the OLD form (v1, 2)", variantSummary, variantAliases)
	}
	if c := advUpsert(t, store, nil, advFull("AVT-2", "v1", "2026-01-01T00:00:00Z")); c.Refused != 1 {
		t.Fatalf("an older full record after a newer one: %+v", c)
	}
	if r := advRead(t, store, "AVT-2"); r.summary != "v2" || r.affected != 2 || r.history != 1 {
		t.Fatalf("an older record changed the row, its children or its history: %+v", r)
	}

	// A full row read by an older decoder is replaceable whatever its
	// modified time.
	redecoded := advFull("AVT-2", "v2-redecoded", "2026-02-01T00:00:00Z")
	redecoded.DecoderFormat = 2
	if c := advUpsert(t, store, nil, redecoded); c.Filled != 1 {
		t.Fatalf("a newer decoder format with an equal modified time: %+v", c)
	}
	if r := advRead(t, store, "AVT-2"); r.format != 2 || r.summary != "v2-redecoded" || r.history != 2 {
		t.Fatalf("after the re-decoded record: %+v", r)
	}
	// The same displayed form again (a third format): the history's
	// arbiter is the variant's digest, so nothing is duplicated.
	again := redecoded
	again.DecoderFormat = 3
	advUpsert(t, store, nil, again)
	if r := advRead(t, store, "AVT-2"); r.history != 3 {
		t.Fatalf("history rows after a third form: %d; want 3 (v1, v2, v2-redecoded)", r.history)
	}
	again.DecoderFormat = 4
	// Back to a form the history already holds (v2, whole), and on again.
	again.Summary, again.Details, again.Aliases = newer.Summary, newer.Details, newer.Aliases
	advUpsert(t, store, nil, again)
	back := again
	back.DecoderFormat, back.Summary, back.Details = 5, redecoded.Summary, redecoded.Details
	advUpsert(t, store, nil, back)
	if r := advRead(t, store, "AVT-2"); r.history != 3 {
		t.Fatalf("a variant already in the history was recorded twice: %d rows", r.history)
	}
}

// A seeded row is replaced by a full record even when the record carries
// no modified time, and its copy goes to the history.
func TestAFullRecordReplacesASeededRow(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "AVT-")
	ctx := context.Background()
	mustExecRetry(context.Background(), t, store, `INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, summary, severity, source)
		VALUES ('AVT-9', 'seeded', 'copied', 'LOW', 'osv.dev')`)
	mustExecRetry(context.Background(), t, store, `INSERT INTO aveloxis_data.advisory_aliases (vuln_id, alias, ordinal) VALUES ('AVT-9', 'CVE-2099-9', 1)`)
	if c := advUpsert(t, store, nil, advFull("AVT-9", "fetched", "")); c.Filled != 1 {
		t.Fatalf("full over seeded: %+v", c)
	}
	r := advRead(t, store, "AVT-9")
	if r.state != "full" || r.summary != "fetched" || r.history != 1 {
		t.Fatalf("after full over seeded: %+v", r)
	}
	var sev string
	if err := store.pool.QueryRow(ctx, `SELECT variant->>'severity' FROM aveloxis_data.advisory_history WHERE vuln_id = 'AVT-9'`).Scan(&sev); err != nil || sev != "LOW" {
		t.Errorf("the seeded copy's variant: severity %q, %v", sev, err)
	}
}

// A writer replaces only its own source's affected entries (summary/70,
// 5.1: from the third part of the program another source adds entries).
func TestAnAdvisoryWriteReplacesOnlyItsOwnSourcesEntries(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "AVT-")
	advUpsert(t, store, nil, advFull("AVT-3", "a", "2026-01-01T00:00:00Z"))
	mustExecRetry(context.Background(), t, store, `INSERT INTO aveloxis_data.advisory_affected (vuln_id, source, ordinal, package_key)
		VALUES ('AVT-3', 'another-source', 1, 'npm|other')`)
	advUpsert(t, store, nil, advFull("AVT-3", "b", "2026-02-01T00:00:00Z"))
	var others int
	if err := store.pool.QueryRow(context.Background(), `SELECT count(*) FROM aveloxis_data.advisory_affected
		WHERE vuln_id = 'AVT-3' AND source = 'another-source'`).Scan(&others); err != nil || others != 1 {
		t.Fatalf("another source's affected entry after an OSV write: %d rows, %v; want 1", others, err)
	}
	if r := advRead(t, store, "AVT-3"); r.affected != 2 {
		t.Fatalf("affected entries: %d; want this source's one and the other's one", r.affected)
	}
}

// A malicious-package record is flagged from its identifier or an alias, by
// one expression, for a stub as for a full record.
func TestAdvisoryMaliciousFlag(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "MAL-AVT-")
	advCleanup(t, store, "AVT-")
	byAlias := advFull("AVT-4", "x", "")
	byAlias.Aliases = []string{"CVE-2099-4", "MAL-2099-1"}
	advUpsert(t, store, nil, model.AdvisoryRecord{VulnID: "MAL-AVT-1"}, byAlias, advFull("AVT-5", "y", ""),
		model.AdvisoryRecord{VulnID: "AVT-6"})
	for id, want := range map[string]bool{"MAL-AVT-1": true, "AVT-4": true, "AVT-5": false, "AVT-6": false} {
		if got := advRead(t, store, id).malicious; got != want {
			t.Errorf("%s malicious = %v; want %v", id, got, want)
		}
	}
	// "NORMAL-..." contains MAL- and is not one.
	advUpsert(t, store, nil, model.AdvisoryRecord{VulnID: "AVT-NORMAL-7"})
	if advRead(t, store, "AVT-NORMAL-7").malicious {
		t.Error("an identifier that merely contains MAL- was flagged")
	}
}

// What a scan reads before it writes, and the not-found marks an answer
// clears by naming the identifier.
func TestAdvisoryStatesAndNamedIdentifiers(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "AVT-")
	ctx := context.Background()
	advUpsert(t, store, nil, advFull("AVT-1", "a", "2026-01-01T00:00:00Z"), model.AdvisoryRecord{VulnID: "AVT-2"})
	mustExecRetry(context.Background(), t, store, `UPDATE aveloxis_data.advisories SET not_found_at = NOW() WHERE vuln_id = 'AVT-2'`)
	mustExecRetry(context.Background(), t, store, `INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, gone_from_state, summary)
		VALUES ('AVT-3', 'upstream_gone', 'seeded', 'kept'), ('AVT-4', 'upstream_gone', 'full', 'kept too')`)
	got, err := store.GetAdvisoryStates(ctx, []string{"AVT-1", "AVT-2", "AVT-3", "AVT-absent"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 {
		t.Fatalf("states: %+v; an identifier the store does not hold is absent", got)
	}
	if s := got["AVT-1"]; s.FillState != "full" || s.ModifiedAt == nil || s.DecoderFormat != 1 || s.NotFoundPending {
		t.Errorf("AVT-1: %+v", s)
	}
	if s := got["AVT-2"]; s.FillState != "stub" || s.ModifiedAt != nil || !s.NotFoundPending {
		t.Errorf("AVT-2: %+v", s)
	}
	if s := got["AVT-3"]; s.FillState != "upstream_gone" || !s.NotFoundPending {
		t.Errorf("AVT-3: %+v", s)
	}
	if empty, err := store.GetAdvisoryStates(ctx, nil); err != nil || len(empty) != 0 {
		t.Errorf("no identifiers: %v %v", empty, err)
	}

	// Named by an answer: the pending mark goes, the gone row returns to
	// the state it was entered from, and its content is untouched. A row
	// that was not named keeps its state.
	advUpsert(t, store, []string{"AVT-2", "AVT-3", "AVT-1", "AVT-absent"})
	if r := advRead(t, store, "AVT-2"); r.notFound != nil || r.state != "stub" {
		t.Errorf("AVT-2 after being named: %+v", r)
	}
	if r := advRead(t, store, "AVT-3"); r.state != "seeded" || r.goneFrom != nil || r.summary != "kept" {
		t.Errorf("AVT-3 after being named: %+v", r)
	}
	if r := advRead(t, store, "AVT-4"); r.state != "upstream_gone" || r.goneFrom == nil {
		t.Errorf("AVT-4 was not named and changed: %+v", r)
	}
	// A successful fetch makes a gone row full.
	advUpsert(t, store, nil, advFull("AVT-4", "back", ""))
	if r := advRead(t, store, "AVT-4"); r.state != "full" || r.goneFrom != nil || r.summary != "back" || r.history != 1 {
		t.Errorf("AVT-4 after a fetched record: %+v", r)
	}
}

// More records than one transaction holds, handed over unsorted: all are
// stored.
func TestUpsertAdvisoriesInBatches(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "AVT-")
	var recs []model.AdvisoryRecord
	for i := 2*advisoryUpsertBatch + 7; i > 0; i-- {
		recs = append(recs, advFull("AVT-B"+strings.Repeat("0", 4-len(itoa(i)))+itoa(i), "s", ""))
	}
	if c := advUpsert(t, store, nil, recs...); c.Filled != len(recs) {
		t.Fatalf("filled %d of %d", c.Filled, len(recs))
	}
	var n int
	if err := store.pool.QueryRow(context.Background(), `SELECT count(*) FROM aveloxis_data.advisories WHERE vuln_id LIKE 'AVT-B%'`).Scan(&n); err != nil || n != len(recs) {
		t.Fatalf("stored %d of %d: %v", n, len(recs), err)
	}
}

// Two records commonly share one CVE. Writers that take the identifier
// locks in one order cannot deadlock on it, whatever order their batches
// list the advisories in; and concurrent first inserts of one advisory with
// different modified times end on the newer.
func TestConcurrentAdvisoryWritesShareIdentifiers(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "AVT-")
	mk := func(id, modified string) model.AdvisoryRecord {
		r := advFull(id, "s-"+modified, modified)
		r.Aliases = []string{"CVE-2099-SHARED", "AVT-ALIAS-" + id}
		return r
	}
	for round := 0; round < 20; round++ {
		var wg sync.WaitGroup
		errs := make(chan error, 4)
		run := func(recs ...model.AdvisoryRecord) {
			defer wg.Done()
			if _, err := store.UpsertAdvisories(context.Background(), recs, nil); err != nil {
				errs <- err
			}
		}
		older := time.Date(2026, 1, 1+round, 0, 0, 0, 0, time.UTC).Format(time.RFC3339)
		newer := time.Date(2026, 6, 1+round, 0, 0, 0, 0, time.UTC).Format(time.RFC3339)
		wg.Add(4)
		go run(mk("AVT-X", older), mk("AVT-Y", older))
		go run(mk("AVT-Y", newer), mk("AVT-X", newer))
		go run(mk("AVT-Z", older))
		go run(mk("AVT-Z", newer))
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("round %d: %v", round, err)
		}
		for _, id := range []string{"AVT-X", "AVT-Y", "AVT-Z"} {
			if r := advRead(t, store, id); r.summary != "s-"+newer || r.aliases != 2 {
				t.Fatalf("round %d: %s ended on %+v; want the newer record with its two aliases", round, id, r)
			}
		}
	}
}
