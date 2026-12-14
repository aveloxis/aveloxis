// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// Owed stamps (summary/70, 5.3) against the real database: which advisory
// writes owe one, what the hold keeps back, and what the settler's store
// functions take, stamp and delete.

import (
	"context"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

func owedCleanup(t *testing.T, store *PostgresStore, prefix string) {
	t.Helper()
	del := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE $1`, prefix+"%")
	}
	del()
	t.Cleanup(del)
}

// setHold puts the first-fill hold in a known state for the test and
// restores what was there: active (started `ago` in the past), ended, or
// absent.
func setHold(t *testing.T, store *PostgresStore, state string, ago time.Duration) {
	t.Helper()
	ctx := context.Background()
	type saved struct {
		started   time.Time
		completed *time.Time
	}
	var prev *saved
	var s saved
	if err := store.pool.QueryRow(ctx, `SELECT started_at, completed_at FROM aveloxis_ops.program_markers WHERE marker = $1`,
		advisoryHoldInitialFill).Scan(&s.started, &s.completed); err == nil {
		prev = &s
	}
	t.Cleanup(func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_ops.program_markers WHERE marker = $1`, advisoryHoldInitialFill)
		if prev != nil {
			cleanupExecRetry(context.Background(), store, `INSERT INTO aveloxis_ops.program_markers (marker, started_at, completed_at) VALUES ($1, $2, $3)`,
				advisoryHoldInitialFill, prev.started, prev.completed)
		}
	})
	mustExecRetry(ctx, t, store, `DELETE FROM aveloxis_ops.program_markers WHERE marker = $1`, advisoryHoldInitialFill)
	switch state {
	case "active":
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.program_markers (marker, started_at) VALUES ($1, NOW() - $2::interval)`, advisoryHoldInitialFill, ago)
	case "ended":
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.program_markers (marker, started_at, completed_at) VALUES ($1, NOW() - $2::interval, NOW())`, advisoryHoldInitialFill, ago)
	case "absent":
	default:
		t.Fatalf("setHold: unknown state %q", state)
	}
}

func owedRows(t *testing.T, store *PostgresStore, vulnID string) (n int, held string) {
	t.Helper()
	if err := store.pool.QueryRow(context.Background(), `SELECT count(*), COALESCE(max(held_cause), '')
		FROM aveloxis_ops.advisory_owed WHERE vuln_id = $1 AND kind = 'stamp'`, vulnID).Scan(&n, &held); err != nil {
		t.Fatal(err)
	}
	return n, held
}

// The advisory writer owes a stamp exactly when a displayed value changed
// (two runtime tests per owed writer: a change owes, no change does not;
// the changes include columns outside the obvious ones).
func TestAnAdvisoryWriteOwesAStampWhenADisplayedValueChanged(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "OWE-")
	owedCleanup(t, store, "OWE-")
	setHold(t, store, "absent", 0)

	// A new advisory has no holder: nothing is owed.
	advUpsert(t, store, nil, advFull("OWE-1", "s", "2026-01-01T00:00:00Z"))
	if n, _ := owedRows(t, store, "OWE-1"); n != 0 {
		t.Fatalf("a newly stored advisory owed %d stamps; it has no holder yet", n)
	}
	step := 1
	next := func(change func(r *model.AdvisoryRecord)) model.AdvisoryRecord {
		step++
		r := advFull("OWE-1", "s", time.Date(2026, 1, step, 0, 0, 0, 0, time.UTC).Format(time.RFC3339))
		if change != nil {
			change(&r)
		}
		return r
	}
	// A newer record with the SAME displayed values: stored (the guard
	// applies), and nothing is owed.
	if c := advUpsert(t, store, nil, next(nil)); c.Filled != 1 {
		t.Fatalf("the newer identical record was not stored: %+v", c)
	}
	if n, _ := owedRows(t, store, "OWE-1"); n != 0 {
		t.Fatalf("a write that changed no displayed value owed %d stamps", n)
	}
	// One change at a time, each owing exactly one more row. Each case
	// keeps the previous cases' values, so only its own column moves.
	want := 0
	state := func(r *model.AdvisoryRecord) {}
	for _, c := range []struct {
		name   string
		change func(r *model.AdvisoryRecord)
	}{
		{"the severity", func(r *model.AdvisoryRecord) { r.Severity = "CRITICAL" }},
		{"the score alone", func(r *model.AdvisoryRecord) { r.CVSSScore = 8.1 }},
		{"the vector", func(r *model.AdvisoryRecord) { r.CVSSVector = "CVSS:3.1/AV:L" }},
		{"the summary", func(r *model.AdvisoryRecord) { r.Summary = "reworded" }},
		{"the details", func(r *model.AdvisoryRecord) { r.Details = "more" }},
		{"an alias added", func(r *model.AdvisoryRecord) { r.Aliases = append(r.Aliases, "GHSA-added") }},
		{"the alias order", func(r *model.AdvisoryRecord) { r.Aliases = []string{r.Aliases[2], r.Aliases[0], r.Aliases[1]} }},
		{"the references", func(r *model.AdvisoryRecord) {
			r.ReferencesJSON = []byte(`[{"type":"FIX","url":"https://example.invalid/fix"}]`)
		}},
		{"the CVE", func(r *model.AdvisoryRecord) { r.CVEID = "CVE-2099-9999" }},
		{"a withdrawal", func(r *model.AdvisoryRecord) { r.WithdrawnAt = advTime("2026-06-01T00:00:00Z") }},
		{"the publication time", func(r *model.AdvisoryRecord) { r.PublishedAt = advTime("2025-01-01T00:00:00Z") }},
	} {
		prev, ch := state, c.change
		state = func(r *model.AdvisoryRecord) { prev(r); ch(r) }
		advUpsert(t, store, nil, next(state))
		want++
		if n, held := owedRows(t, store, "OWE-1"); n != want || held != "" {
			t.Fatalf("after changing %s: %d owed rows (held %q); want %d, not held", c.name, n, held, want)
		}
	}
	// What a reader does not show owes nothing: the affected entries (the
	// re-link's business, not the page's) and the decoder format.
	advUpsert(t, store, nil, next(func(r *model.AdvisoryRecord) {
		state(r)
		r.Affected, r.AffectedDigest, r.DecoderFormat = nil, "another", 7
	}))
	if n, _ := owedRows(t, store, "OWE-1"); n != want {
		t.Errorf("a change to the affected entries and the decoder format owed a stamp (%d rows, want %d)", n, want)
	}
	// A record the guard refuses writes nothing, so owes nothing.
	old := advFull("OWE-1", "an old record", "2025-01-01T00:00:00Z")
	if c := advUpsert(t, store, nil, old); c.Refused != 1 {
		t.Fatalf("the old record: %+v", c)
	}
	if n, _ := owedRows(t, store, "OWE-1"); n != want {
		t.Errorf("a refused record owed a stamp")
	}
}

// First-fill stamps are held while the hold lasts, whoever writes them; a
// real change during the hold is not.
func TestFirstFillStampsAreHeld(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "OWH-")
	owedCleanup(t, store, "OWH-")
	ctx := context.Background()
	seed := func(id, state string) {
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.advisories (vuln_id, fill_state, summary) VALUES ($1, $2, 'copied')`, id, state)
	}
	setHold(t, store, "active", time.Hour)
	seed("OWH-seeded", "seeded")
	seed("OWH-stub", "stub")
	advUpsert(t, store, nil, advFull("OWH-seeded", "fetched", ""), advFull("OWH-stub", "fetched", ""))
	for _, id := range []string{"OWH-seeded", "OWH-stub"} {
		if n, held := owedRows(t, store, id); n != 1 || held != advisoryHoldInitialFill {
			t.Errorf("%s first fill during the hold: %d rows, held %q; want one row held for the first fill", id, n, held)
		}
	}
	// A change to the now-full record, still during the hold: its own row,
	// not held, beside the held one.
	advUpsert(t, store, nil, advFull("OWH-seeded", "withdrawn since", "2026-03-01T00:00:00Z"))
	var free, held int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE held_cause = ''), count(*) FILTER (WHERE held_cause <> '')
		FROM aveloxis_ops.advisory_owed WHERE vuln_id = 'OWH-seeded'`).Scan(&free, &held); err != nil || free != 1 || held != 1 {
		t.Errorf("after a real change during the hold: %d free and %d held rows, %v; want one of each", free, held, err)
	}
	// The settler's take leaves the held rows and takes the free one.
	taken, err := store.TakeOwedAdvisoryStamps(ctx, 1000)
	if err != nil {
		t.Fatal(err)
	}
	var mine []string
	for _, o := range taken {
		if len(o.VulnID) > 4 && o.VulnID[:4] == "OWH-" {
			mine = append(mine, o.VulnID)
		}
	}
	if len(mine) != 1 || mine[0] != "OWH-seeded" {
		t.Errorf("taken during the hold: %v; want the one row that is not held", mine)
	}
	// After the hold a first fill owes like any change, and the held rows
	// are taken.
	setHold(t, store, "ended", time.Hour)
	seed("OWH-late", "stub")
	advUpsert(t, store, nil, advFull("OWH-late", "fetched", ""))
	if n, held := owedRows(t, store, "OWH-late"); n != 1 || held != "" {
		t.Errorf("a first fill after the hold ended: %d rows, held %q; want one, not held", n, held)
	}
	taken, err = store.TakeOwedAdvisoryStamps(ctx, 1000)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, o := range taken {
		if len(o.VulnID) > 4 && o.VulnID[:4] == "OWH-" {
			n++
		}
	}
	if n != 4 {
		t.Errorf("taken after the hold ended: %d of this test's rows; want all 4 (the two held ones included)", n)
	}
}

// The hold ends when the drain's first pass is complete, or at its bound.
func TestTheFirstFillHoldEndsOnTheDrainOrItsBound(t *testing.T) {
	store := openTestStore(t)
	drainMarkersCleanup(t, store)
	ctx := context.Background()
	end := func(bound time.Duration) (bool, bool) {
		t.Helper()
		ended, ran, byBound, err := store.EndAdvisoryFirstFillHold(ctx, bound)
		if err != nil {
			t.Fatal(err)
		}
		if ended && ran < 2*time.Hour-time.Minute {
			t.Errorf("the hold ran %v by its own account; it was started two hours ago", ran)
		}
		return ended, byBound
	}
	setHold(t, store, "absent", 0)
	if ended, _ := end(time.Nanosecond); ended {
		t.Error("a hold that was never started was ended")
	}
	setHold(t, store, "active", 2*time.Hour)
	// The drain is not done and the bound has not passed: it lasts. The
	// boundary: a bound of exactly its age or less ends it.
	if ended, _ := end(3 * time.Hour); ended {
		t.Fatal("the hold ended before its bound with the drain's first pass not complete")
	}
	if ended, byBound := end(2 * time.Hour); !ended || !byBound {
		t.Fatalf("at its bound: ended %v, by the bound %v; want both", ended, byBound)
	}
	if ended, _ := end(time.Nanosecond); ended {
		t.Error("a hold that has ended was ended again")
	}
	// The drain's first pass complete: it ends whatever the bound.
	setHold(t, store, "active", 2*time.Hour)
	if _, err := store.BeginOrResumeAdvisoryDrainPass(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := store.CompleteAdvisoryDrainPass(ctx); err != nil {
		t.Fatal(err)
	}
	if ended, byBound := end(1000 * time.Hour); !ended || byBound {
		t.Fatalf("with the drain's first pass complete: ended %v, by the bound %v; want ended, not by the bound", ended, byBound)
	}
	// Starting it again does not restart a hold that has run.
	if err := store.StartAdvisoryFirstFillHold(ctx); err != nil {
		t.Fatal(err)
	}
	var active bool
	if err := store.pool.QueryRow(ctx, `SELECT completed_at IS NULL FROM aveloxis_ops.program_markers WHERE marker = $1`, advisoryHoldInitialFill).Scan(&active); err != nil || active {
		t.Errorf("the hold was started a second time (active %v, %v)", active, err)
	}
}

// The rescore owes one stamp per advisory it changed and none otherwise,
// and stamps no repository itself.
func TestTheRescoreOwesAStamp(t *testing.T) {
	store := openTestStore(t)
	advCleanup(t, store, "OWR-")
	owedCleanup(t, store, "OWR-")
	ctx := context.Background()
	a, b := advFull("OWR-1", "a", ""), advFull("OWR-2", "b", "")
	a.CVSSVector, b.CVSSVector = "CVSS:3.1/OWR", "CVSS:3.1/OWR"
	a.CVSSScore, b.CVSSScore = 1, 6.6
	advUpsert(t, store, nil, a, b)
	if n, err := store.UpdateCVSSScoreForVector(ctx, "CVSS:3.1/OWR", 6.6); err != nil || n != 1 {
		t.Fatalf("rescore: %d advisories, %v; want the one whose score differed", n, err)
	}
	if n, _ := owedRows(t, store, "OWR-1"); n != 1 {
		t.Errorf("the rescored advisory owes %d stamps; want 1", n)
	}
	if n, _ := owedRows(t, store, "OWR-2"); n != 0 {
		t.Errorf("an advisory already at the score owes %d stamps; want 0", n)
	}
	if n, err := store.UpdateCVSSScoreForVector(ctx, "CVSS:3.1/OWR", 6.6); err != nil || n != 0 {
		t.Fatalf("the rescore again: %d, %v", n, err)
	}
	if n, _ := owedRows(t, store, "OWR-1"); n != 1 {
		t.Errorf("a rescore that changed nothing owed another stamp (%d rows)", n)
	}
}

// The settler deletes exactly the rows it took. A writer whose row has a
// LOWER number can commit after the settler's read (sequences are handed
// out before commit); that row must survive.
func TestTheSettlerNeverDeletesARowItDidNotTake(t *testing.T) {
	store := openTestStore(t)
	owedCleanup(t, store, "OWD-")
	setHold(t, store, "absent", 0)
	ctx := context.Background()
	// Session A inserts first (the lower number) and does not commit.
	txA, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txA.Rollback(ctx) }()
	var lowID int64
	if err := txA.QueryRow(ctx, `INSERT INTO aveloxis_ops.advisory_owed (kind, vuln_id) VALUES ('stamp', 'OWD-late') RETURNING owed_id`).Scan(&lowID); err != nil {
		t.Fatal(err)
	}
	// Session B inserts and commits: the higher number.
	var highID int64
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_ops.advisory_owed (kind, vuln_id) VALUES ('stamp', 'OWD-early') RETURNING owed_id`).Scan(&highID); err != nil {
		t.Fatal(err)
	}
	if lowID >= highID {
		t.Fatalf("the fixture's premise failed: the uncommitted row has number %d, the committed one %d", lowID, highID)
	}
	taken, err := store.TakeOwedAdvisoryStamps(ctx, 100000)
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, o := range taken {
		if o.OwedID == lowID {
			t.Fatal("the settler's read saw an uncommitted row")
		}
		if o.VulnID == "OWD-early" {
			ids = append(ids, o.OwedID)
		}
	}
	if len(ids) != 1 {
		t.Fatalf("taken: %v; want the committed row", ids)
	}
	// A commits after the read; then the settler deletes what it took.
	if err := txA.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteOwedAdvisoryRows(ctx, ids); err != nil {
		t.Fatal(err)
	}
	if n, _ := owedRows(t, store, "OWD-late"); n != 1 {
		t.Error("the row committed after the settler's read, with the lower number, was deleted: its change would never be settled")
	}
	if n, _ := owedRows(t, store, "OWD-early"); n != 0 {
		t.Error("the row the settler took was not deleted")
	}
	if err := store.DeleteOwedAdvisoryRows(ctx, nil); err != nil {
		t.Errorf("deleting nothing: %v", err)
	}
}

// The holders of an advisory: resolved findings included, in repository
// order, after a cursor, within a limit; and a batch stamp moves each
// repository's cache state.
func TestAdvisoryHoldersAndBatchStamp(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	var repos []int64
	for _, name := range []string{"owha", "owhb", "owhc"} {
		repos = append(repos, seedFixture(t, store, "OWHR-"+name+"-"))
	}
	advCleanup(t, store, "OWHR-")
	if err := store.InsertVulnerabilityBatch(ctx, repos[0], []*model.VulnerabilityRow{{VulnID: "OWHR-1", PackageName: "p", PackagePurl: "pkg:npm/p@1"}}); err != nil {
		t.Fatal(err)
	}
	if err := store.InsertVulnerabilityBatch(ctx, repos[1], []*model.VulnerabilityRow{
		{VulnID: "OWHR-1", PackageName: "p", PackagePurl: "pkg:npm/p@1"}, {VulnID: "OWHR-1", PackageName: "p", PackagePurl: "pkg:npm/p@2"}}); err != nil {
		t.Fatal(err)
	}
	if err := store.InsertVulnerabilityBatch(ctx, repos[2], []*model.VulnerabilityRow{{VulnID: "OWHR-2", PackageName: "p", PackagePurl: "pkg:npm/p@1"}}); err != nil {
		t.Fatal(err)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET resolved_at = NOW() WHERE repo_id = $1`, repos[0])
	got, err := store.AdvisoryHolderRepos(ctx, []string{"OWHR-1"}, 0, 10)
	if err != nil || len(got) != 2 || got[0] != repos[0] || got[1] != repos[1] {
		t.Fatalf("holders of OWHR-1 = %v, %v; want %v (a repository with two findings once; the resolved one included)", got, err, repos[:2])
	}
	if got, _ := store.AdvisoryHolderRepos(ctx, []string{"OWHR-1", "OWHR-2"}, repos[0], 1); len(got) != 1 || got[0] != repos[1] {
		t.Errorf("after the first, limit 1: %v; want %d", got, repos[1])
	}
	if got, _ := store.AdvisoryHolderRepos(ctx, []string{"OWHR-absent"}, 0, 10); len(got) != 0 {
		t.Errorf("holders of an advisory nobody holds: %v", got)
	}
	state := func(id int64) string {
		var s string
		if err := store.pool.QueryRow(ctx, `SELECT COALESCE(data_changed_at::text, '') FROM aveloxis_data.repos WHERE repo_id = $1`, id).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	before := []string{state(repos[0]), state(repos[1]), state(repos[2])}
	time.Sleep(5 * time.Millisecond)
	if err := store.StampRepoCacheStates(ctx, []int64{repos[1], repos[0]}); err != nil {
		t.Fatal(err)
	}
	if state(repos[0]) == before[0] || state(repos[1]) == before[1] {
		t.Error("a stamped repository's cache state did not move")
	}
	if state(repos[2]) != before[2] {
		t.Error("a repository outside the batch was stamped")
	}
	if err := store.StampRepoCacheStates(ctx, nil); err != nil {
		t.Errorf("stamping nothing: %v", err)
	}
}
