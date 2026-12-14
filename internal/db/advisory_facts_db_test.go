// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// The stored facts of an advisory (summary/70, 5.3 and 5.6), against the
// real database: exploited (with the catalogues that say so), likely (the
// band) and cve_rejected are derived from what the sources say of any
// identifier in the advisory's source-identifier set, by the advisory
// write and by a source's load alike.

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

const (
	factSrcA = "avf-catalogue-a"
	factSrcB = "avf-catalogue-b"
)

func factCleanup(t *testing.T, store *PostgresStore) {
	t.Helper()
	del := func() {
		ctx := context.Background()
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'AVF-%' OR vuln_id LIKE 'CVE-2098-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'AVF-%' OR vuln_id LIKE 'CVE-2098-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.advisory_assertions WHERE source LIKE 'avf-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.advisory_scores WHERE source_id LIKE 'CVE-2098-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.cve_records WHERE cve_id LIKE 'CVE-2098-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE 'AVF-%' OR vuln_id LIKE 'CVE-2098-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.advisory_settings`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.advisory_source_state WHERE source LIKE 'avf-%' OR source = 'epss'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.program_markers WHERE marker LIKE 'advisory_hold_avf-%'`)
	}
	del()
	t.Cleanup(del)
}

// factAdvisory is a fetched record with exactly these aliases.
func factAdvisory(id, modified string, aliases ...string) model.AdvisoryRecord {
	r := advFull(id, "summary of "+id, modified)
	r.CVEID = ""
	r.Aliases = aliases
	return r
}

type factRow struct {
	exploited, likely, rejected bool
	sources                     []string
}

func factRead(t *testing.T, store *PostgresStore, id string) factRow {
	t.Helper()
	var r factRow
	if err := store.pool.QueryRow(context.Background(), `
		SELECT exploited, exploited_sources, likely, cve_rejected
		FROM aveloxis_data.advisories WHERE vuln_id = $1`, id).
		Scan(&r.exploited, &r.sources, &r.likely, &r.rejected); err != nil {
		t.Fatalf("reading the facts of %s: %v", id, err)
	}
	return r
}

func factOwed(t *testing.T, store *PostgresStore, id string) int {
	t.Helper()
	var n int
	if err := store.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM aveloxis_ops.advisory_owed WHERE vuln_id = $1 AND kind = 'stamp'`, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func factSnapshot(t *testing.T, store *PostgresStore, source string, ids ...string) AdvisoryFactLoad {
	t.Helper()
	res, err := store.ApplyExploitedSnapshot(context.Background(), nil, source, ids, ClearGuard{})
	if err != nil {
		t.Fatalf("ApplyExploitedSnapshot(%s): %v", source, err)
	}
	return res
}

func factScores(t *testing.T, store *PostgresStore, scores ...model.ExploitScore) AdvisoryFactLoad {
	t.Helper()
	res, err := store.ApplyExploitScores(context.Background(), nil, scores, time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC), ClearGuard{})
	if err != nil {
		t.Fatalf("ApplyExploitScores: %v", err)
	}
	return res
}

func factBand(t *testing.T, store *PostgresStore, upper, lower float64) {
	t.Helper()
	if _, err := store.SetLikelyBand(context.Background(), upper, lower); err != nil {
		t.Fatalf("SetLikelyBand(%v, %v): %v", upper, lower, err)
	}
}

// An identifier is not an alias claim: an advisory whose own identifier is
// the CVE a catalogue lists, with no alias row at all, is exploited (the
// kernel's advisories are identified this way).
func TestAdvisoryWhoseIdentifierIsTheListedCVEIsExploited(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	advUpsert(t, store, nil, factAdvisory("CVE-2098-0001", "2026-01-01T00:00:00Z"))
	advUpsert(t, store, nil, factAdvisory("AVF-OTHER", "2026-01-01T00:00:00Z", "CVE-2098-0009"))

	res := factSnapshot(t, store, factSrcA, "CVE-2098-0001", "CVE-2098-7777")
	if res.Added != 2 || res.Cleared != 0 || res.Advisories != 1 {
		t.Errorf("load result = %+v, want 2 added, 0 cleared, 1 advisory changed", res)
	}
	got := factRead(t, store, "CVE-2098-0001")
	if !got.exploited || !reflect.DeepEqual(got.sources, []string{factSrcA}) {
		t.Errorf("the advisory identified by the listed CVE: %+v, want exploited by %s", got, factSrcA)
	}
	if other := factRead(t, store, "AVF-OTHER"); other.exploited || len(other.sources) != 0 {
		t.Errorf("an advisory the catalogue does not name: %+v", other)
	}
	if n := factOwed(t, store, "CVE-2098-0001"); n != 1 {
		t.Errorf("owed stamps for the newly exploited advisory = %d, want 1", n)
	}
	if n := factOwed(t, store, "AVF-OTHER"); n != 0 {
		t.Errorf("owed stamps for the untouched advisory = %d, want 0", n)
	}
}

// An advisory first stored after the catalogue was loaded is exploited at
// once: it does not wait for the source to deliver that CVE again, which an
// incremental source never would. A fetched record through its alias, and
// an identifier-only stub through its own identifier.
func TestAdvisoryStoredAfterTheLoadInheritsTheAssertion(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	factSnapshot(t, store, factSrcA, "CVE-2098-0002", "CVE-2098-0003")

	advUpsert(t, store, nil, factAdvisory("AVF-2", "2026-01-01T00:00:00Z", "PYSEC-X", "CVE-2098-0002"))
	if got := factRead(t, store, "AVF-2"); !got.exploited || !reflect.DeepEqual(got.sources, []string{factSrcA}) {
		t.Errorf("a record with a listed alias: %+v, want exploited", got)
	}
	advUpsert(t, store, nil, model.AdvisoryRecord{VulnID: "CVE-2098-0003"})
	if got := factRead(t, store, "CVE-2098-0003"); !got.exploited {
		t.Errorf("a stub whose identifier is listed: %+v, want exploited", got)
	}
}

// The finding writer's own guarantee that its advisory exists derives the
// facts too: a finding for a listed CVE that no scan stored first.
func TestFindingWriterAdvisoryInheritsTheAssertion(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	repoID := seedFixture(t, store, "AVF-")
	factSnapshot(t, store, factSrcA, "CVE-2098-0004")

	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{{
		VulnID: "AVF-4", Aliases: []string{"CVE-2098-0004"}, PackageName: "avf-pkg", PackagePurl: "pkg:npm/avf-pkg@1.0.0",
		Ecosystem: "npm", Severity: "HIGH", Summary: "s",
	}}); err != nil {
		t.Fatalf("InsertVulnerabilityBatch: %v", err)
	}
	if got := factRead(t, store, "AVF-4"); !got.exploited || !reflect.DeepEqual(got.sources, []string{factSrcA}) {
		t.Errorf("the advisory the finding writer created: %+v, want exploited", got)
	}
}

// exploited is true while any source asserts it, and the list of sources is
// itself displayed: a second catalogue naming an already-exploited advisory
// owes a stamp; a load that changes nothing owes none and keeps the time
// the assertion began; a catalogue that drops the entry clears its own
// assertion alone.
func TestExploitedFollowsEverySourceThatAssertsIt(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	advUpsert(t, store, nil, factAdvisory("AVF-5", "2026-01-01T00:00:00Z", "CVE-2098-0005"))

	factSnapshot(t, store, factSrcA, "CVE-2098-0005")
	if n := factOwed(t, store, "AVF-5"); n != 1 {
		t.Fatalf("owed after the first source = %d, want 1", n)
	}
	// Age the assertion so that a kept changed_at is distinguishable.
	if _, err := store.pool.Exec(ctx, `
		UPDATE aveloxis_data.advisory_assertions
		SET changed_at = '2026-01-01T00:00:00Z', read_at = '2026-01-01T00:00:00Z'
		WHERE source = $1`, factSrcA); err != nil {
		t.Fatal(err)
	}
	res := factSnapshot(t, store, factSrcA, "CVE-2098-0005")
	if res.Added != 0 || res.Cleared != 0 || res.Advisories != 0 {
		t.Errorf("a load that changes nothing reported %+v", res)
	}
	if n := factOwed(t, store, "AVF-5"); n != 1 {
		t.Errorf("owed after a load that changes nothing = %d, want still 1", n)
	}
	var changedKept, readMoved bool
	if err := store.pool.QueryRow(ctx, `
		SELECT changed_at = '2026-01-01T00:00:00Z', read_at > '2026-01-01T00:00:00Z'
		FROM aveloxis_data.advisory_assertions WHERE source = $1 AND source_id = 'CVE-2098-0005'`, factSrcA).
		Scan(&changedKept, &readMoved); err != nil {
		t.Fatal(err)
	}
	if !changedKept || !readMoved {
		t.Errorf("after an unchanged load: changed_at kept = %v, read_at moved = %v; want both", changedKept, readMoved)
	}

	factSnapshot(t, store, factSrcB, "CVE-2098-0005")
	got := factRead(t, store, "AVF-5")
	if !got.exploited || !reflect.DeepEqual(got.sources, []string{factSrcA, factSrcB}) {
		t.Errorf("after a second source: %+v, want both sources, sorted", got)
	}
	if n := factOwed(t, store, "AVF-5"); n != 2 {
		t.Errorf("owed after the second source = %d, want 2 (the source list is displayed)", n)
	}

	res = factSnapshot(t, store, factSrcA) // the catalogue no longer lists it
	if res.Cleared != 1 {
		t.Errorf("clearing load reported %+v, want 1 cleared", res)
	}
	got = factRead(t, store, "AVF-5")
	if !got.exploited || !reflect.DeepEqual(got.sources, []string{factSrcB}) {
		t.Errorf("after one source dropped it: %+v, want still exploited by %s", got, factSrcB)
	}
	factSnapshot(t, store, factSrcB)
	if got = factRead(t, store, "AVF-5"); got.exploited || len(got.sources) != 0 {
		t.Errorf("after every source dropped it: %+v, want not exploited", got)
	}
	if n := factOwed(t, store, "AVF-5"); n != 4 {
		t.Errorf("owed in all = %d, want 4 (one per displayed change)", n)
	}
}

// When the source of record removes an alias, the facts that came through
// it go with it, and the change owes a stamp like any displayed change.
func TestRemovedAliasTakesItsFactsWithIt(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	factSnapshot(t, store, factSrcA, "CVE-2098-0006")
	advUpsert(t, store, nil, factAdvisory("AVF-6", "2026-01-01T00:00:00Z", "CVE-2098-0006"))
	if !factRead(t, store, "AVF-6").exploited {
		t.Fatal("fixture: the advisory is not exploited through its alias")
	}
	before := factOwed(t, store, "AVF-6")
	r := factAdvisory("AVF-6", "2026-02-01T00:00:00Z")
	advUpsert(t, store, nil, r)
	if got := factRead(t, store, "AVF-6"); got.exploited || len(got.sources) != 0 {
		t.Errorf("after the alias was removed: %+v, want not exploited", got)
	}
	if n := factOwed(t, store, "AVF-6") - before; n != 1 {
		t.Errorf("owed for the removal = %d, want 1", n)
	}
}

// The likely fact has a band: set at the upper value, cleared only below
// the lower one, and in between it keeps what it was. An advisory with
// several CVEs takes the highest score; one with no score is not likely.
func TestLikelyFactHasABand(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	factBand(t, store, 0.5, 0.3)
	advUpsert(t, store, nil,
		factAdvisory("AVF-7", "2026-01-01T00:00:00Z", "CVE-2098-0007", "CVE-2098-0017"),
		factAdvisory("AVF-8", "2026-01-01T00:00:00Z", "CVE-2098-0008"))
	score := func(id string, v float64) model.ExploitScore {
		return model.ExploitScore{SourceID: id, Score: v, Percentile: v}
	}
	steps := []struct {
		name   string
		scores []model.ExploitScore
		want   bool
	}{
		{"below the upper value, never set", []model.ExploitScore{score("CVE-2098-0007", 0.4), score("CVE-2098-0017", 0.1)}, false},
		{"the higher of two CVEs reaches the upper value", []model.ExploitScore{score("CVE-2098-0007", 0.1), score("CVE-2098-0017", 0.5)}, true},
		{"inside the band, kept", []model.ExploitScore{score("CVE-2098-0007", 0.1), score("CVE-2098-0017", 0.3)}, true},
		{"below the lower value, cleared", []model.ExploitScore{score("CVE-2098-0007", 0.1), score("CVE-2098-0017", 0.29)}, false},
		{"inside the band again, still clear", []model.ExploitScore{score("CVE-2098-0007", 0.45), score("CVE-2098-0017", 0.1)}, false},
		{"set again", []model.ExploitScore{score("CVE-2098-0007", 0.9)}, true},
		{"the file no longer scores it", nil, false},
	}
	owed := 0
	prev := false
	for _, st := range steps {
		// A score for an identifier no advisory carries is not kept.
		factScores(t, store, append(st.scores, score("CVE-2098-9999", 0.99))...)
		if got := factRead(t, store, "AVF-7").likely; got != st.want {
			t.Fatalf("%s: likely = %v, want %v", st.name, got, st.want)
		}
		if st.want != prev {
			owed++
			prev = st.want
		}
		if n := factOwed(t, store, "AVF-7"); n != owed {
			t.Fatalf("%s: owed = %d, want %d (a stamp only when the fact moves)", st.name, n, owed)
		}
		if factRead(t, store, "AVF-8").likely {
			t.Fatalf("%s: an advisory with no score is likely", st.name)
		}
	}
	var kept int
	if err := store.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM aveloxis_data.advisory_scores WHERE source_id = 'CVE-2098-9999'`).Scan(&kept); err != nil {
		t.Fatal(err)
	}
	if kept != 0 {
		t.Errorf("a score for an identifier no advisory carries was stored")
	}
}

// The band's memory does not survive a change of band: other values reset
// every fact from the new upper value alone, and owe stamps for the
// changes. The same values again change nothing.
func TestChangedBandResetsFromTheUpperValue(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	factBand(t, store, 0.5, 0.3)
	advUpsert(t, store, nil,
		factAdvisory("AVF-9", "2026-01-01T00:00:00Z", "CVE-2098-0019"),
		factAdvisory("AVF-10", "2026-01-01T00:00:00Z", "CVE-2098-0020"))
	factScores(t, store, model.ExploitScore{SourceID: "CVE-2098-0019", Score: 0.6}, model.ExploitScore{SourceID: "CVE-2098-0020", Score: 0.2})
	// AVF-9 falls into the band and stays likely by memory.
	factScores(t, store, model.ExploitScore{SourceID: "CVE-2098-0019", Score: 0.4}, model.ExploitScore{SourceID: "CVE-2098-0020", Score: 0.2})
	if !factRead(t, store, "AVF-9").likely {
		t.Fatal("fixture: the fact did not stay set inside the band")
	}
	before9, before10 := factOwed(t, store, "AVF-9"), factOwed(t, store, "AVF-10")

	if changed, err := store.SetLikelyBand(ctx, 0.5, 0.3); err != nil || changed {
		t.Fatalf("the same band again: changed = %v, err = %v; want no change", changed, err)
	}
	if !factRead(t, store, "AVF-9").likely {
		t.Fatal("the same band again reset the fact")
	}
	changed, err := store.SetLikelyBand(ctx, 0.45, 0.1)
	if err != nil || !changed {
		t.Fatalf("a new band: changed = %v, err = %v; want changed", changed, err)
	}
	if factRead(t, store, "AVF-9").likely {
		t.Error("0.40 under a new upper value of 0.45 is still likely: the old band's memory survived")
	}
	if n := factOwed(t, store, "AVF-9") - before9; n != 1 {
		t.Errorf("owed for the reset fact = %d, want 1", n)
	}
	changed, err = store.SetLikelyBand(ctx, 0.2, 0.1)
	if err != nil || !changed {
		t.Fatalf("a lower band: changed = %v, err = %v", changed, err)
	}
	if !factRead(t, store, "AVF-9").likely || !factRead(t, store, "AVF-10").likely {
		t.Error("scores at or above the new upper value are not likely after the reset")
	}
	if n := factOwed(t, store, "AVF-10") - before10; n != 1 {
		t.Errorf("owed for the newly likely advisory = %d, want 1", n)
	}
	for _, bad := range [][2]float64{{0.3, 0.5}, {0, 0}, {1.5, 0.2}, {0.5, -0.1}} {
		if _, err := store.SetLikelyBand(ctx, bad[0], bad[1]); err == nil {
			t.Errorf("SetLikelyBand(%v, %v) was accepted", bad[0], bad[1])
		}
	}
}

// A rejected CVE record is kept for identifiers the store carries, reached
// through the identifier set, and shown as cve_rejected. It never withdraws
// the advisory. An advisory stored later inherits it.
func TestRejectedCVERecordSetsTheFactAndNeverWithdraws(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	advUpsert(t, store, nil, factAdvisory("AVF-11", "2026-01-01T00:00:00Z", "CVE-2098-0021"))

	res, err := store.ApplyCVERecords(ctx, nil, []model.CVERecordState{
		{CVEID: "CVE-2098-0021", State: model.CVEStateRejected},
		{CVEID: "CVE-2098-8888", State: model.CVEStateRejected}, // carried by no advisory: not kept
	})
	if err != nil {
		t.Fatalf("ApplyCVERecords: %v", err)
	}
	if res.Added != 1 || res.Advisories != 1 {
		t.Errorf("load result = %+v, want 1 record kept and 1 advisory changed", res)
	}
	if !factRead(t, store, "AVF-11").rejected {
		t.Error("the advisory of a rejected CVE is not cve_rejected")
	}
	var withdrawn *time.Time
	if err := store.pool.QueryRow(ctx, `SELECT withdrawn_at FROM aveloxis_data.advisories WHERE vuln_id = 'AVF-11'`).Scan(&withdrawn); err != nil {
		t.Fatal(err)
	}
	if withdrawn != nil {
		t.Error("a rejected CVE record withdrew the advisory")
	}
	if n := factOwed(t, store, "AVF-11"); n != 1 {
		t.Errorf("owed = %d, want 1", n)
	}
	// The same record again: nothing moves.
	if res, err = store.ApplyCVERecords(ctx, nil, []model.CVERecordState{{CVEID: "CVE-2098-0021", State: model.CVEStateRejected}}); err != nil || res.Advisories != 0 {
		t.Errorf("the same record again: %+v, %v", res, err)
	}
	// Published again: the fact clears.
	if _, err = store.ApplyCVERecords(ctx, nil, []model.CVERecordState{{CVEID: "CVE-2098-0021", State: model.CVEStatePublished}}); err != nil {
		t.Fatal(err)
	}
	if factRead(t, store, "AVF-11").rejected {
		t.Error("the fact survived the record's return to published")
	}
	if n := factOwed(t, store, "AVF-11"); n != 2 {
		t.Errorf("owed = %d, want 2", n)
	}
}

// A source's load and an advisory write take the same identifier locks: a
// load of a CVE waits while another transaction holds that identifier, so
// neither can miss the other's uncommitted row.
func TestSourceLoadWaitsForTheIdentifierLock(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	advUpsert(t, store, nil, factAdvisory("AVF-12", "2026-01-01T00:00:00Z", "CVE-2098-0022"))

	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, advisorySourceIDLockSQL, []string{"CVE-2098-0022"}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := store.ApplyExploitedSnapshot(ctx, nil, factSrcA, []string{"CVE-2098-0022"}, ClearGuard{})
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("the load finished while the identifier was locked (err = %v)", err)
	case <-time.After(400 * time.Millisecond):
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("the load after the lock was released: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the load never finished after the lock was released")
	}
	if !factRead(t, store, "AVF-12").exploited {
		t.Error("the advisory is not exploited after the load")
	}
}

// A source's first load is held like the first fill: its owed rows name the
// hold and the settler leaves them until the hold ends; a change after the
// hold owes an ordinary row.
func TestSourceFirstLoadIsHeld(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	advUpsert(t, store, nil,
		factAdvisory("AVF-13", "2026-01-01T00:00:00Z", "CVE-2098-0023"),
		factAdvisory("AVF-14", "2026-01-01T00:00:00Z", "CVE-2098-0024"))
	if err := store.StartAdvisorySourceHold(ctx, nil, factSrcA); err != nil {
		t.Fatalf("StartAdvisorySourceHold: %v", err)
	}
	factSnapshot(t, store, factSrcA, "CVE-2098-0023")
	cause := func(id string) string {
		var c string
		if err := store.pool.QueryRow(ctx,
			`SELECT held_cause FROM aveloxis_ops.advisory_owed WHERE vuln_id = $1 ORDER BY owed_id DESC LIMIT 1`, id).Scan(&c); err != nil {
			t.Fatalf("reading the owed row of %s: %v", id, err)
		}
		return c
	}
	if c := cause("AVF-13"); c != "advisory_hold_"+factSrcA {
		t.Errorf("held cause during the first load = %q", c)
	}
	taken, err := store.TakeOwedAdvisoryStamps(ctx, 1000)
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range taken {
		if o.VulnID == "AVF-13" {
			t.Error("the settler took a row whose hold still lasts")
		}
	}
	if err := store.EndAdvisorySourceHold(ctx, nil, factSrcA); err != nil {
		t.Fatalf("EndAdvisorySourceHold: %v", err)
	}
	taken, err = store.TakeOwedAdvisoryStamps(ctx, 1000)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, o := range taken {
		found = found || o.VulnID == "AVF-13"
	}
	if !found {
		t.Error("the held row was not released when the hold ended")
	}
	factSnapshot(t, store, factSrcA, "CVE-2098-0023", "CVE-2098-0024")
	if c := cause("AVF-14"); c != "" {
		t.Errorf("held cause after the hold ended = %q, want none", c)
	}
	// Starting the hold again after it ended does not hold again.
	if err := store.StartAdvisorySourceHold(ctx, nil, factSrcA); err != nil {
		t.Fatal(err)
	}
	factSnapshot(t, store, factSrcA, "CVE-2098-0023")
	if c := cause("AVF-14"); c != "" {
		t.Errorf("held cause after a second start = %q, want none (a hold happens once)", c)
	}
}

// A well-formed but shrunken catalogue must not un-flag the fleet without a
// person saying so (summary/70, 5.3). A load that would clear more than the
// guard's share of the source's flags, and at least its minimum count, has
// its additions applied and its clears held: the flags stay, the
// assertions stay stored, and the source's state says how many are held.
// The boundary: exactly the minimum count is held when it is over the
// share; exactly the share is not over it.
func TestMassClearOfACatalogueIsHeld(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	var recs []model.AdvisoryRecord
	var all []string
	for i := 0; i < 10; i++ {
		cve := fmt.Sprintf("CVE-2098-1%03d", i)
		all = append(all, cve)
		recs = append(recs, factAdvisory(fmt.Sprintf("AVF-G%d", i), "2026-01-01T00:00:00Z", cve))
	}
	advUpsert(t, store, nil, recs...)
	guard := ClearGuard{Share: 0.5, Min: 6}
	if res, err := store.ApplyExploitedSnapshot(ctx, nil, factSrcA, all, guard); err != nil || res.HeldClears != 0 || res.Advisories != 10 {
		t.Fatalf("the first load: %+v, %v", res, err)
	}
	flagged := func() int {
		var n int
		if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.advisories WHERE vuln_id ~ '^AVF-G[0-9]$' AND exploited`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	held := func() int {
		st, err := store.GetAdvisorySourceState(ctx, factSrcA)
		if err != nil {
			t.Fatal(err)
		}
		return st.HeldClears
	}
	// Five of ten would clear: exactly the share, not over it, and under
	// the minimum of six besides. Applied.
	res, err := store.ApplyExploitedSnapshot(ctx, nil, factSrcA, all[:5], guard)
	if err != nil || res.HeldClears != 0 || res.Cleared != 5 || flagged() != 5 {
		t.Fatalf("five of ten: %+v, %v, flagged %d; want applied", res, err, flagged())
	}
	// Back to ten, then a catalogue that keeps three and adds one: seven of
	// ten would clear. Over the share and at least the minimum: held.
	if _, err := store.ApplyExploitedSnapshot(ctx, nil, factSrcA, all, guard); err != nil {
		t.Fatal(err)
	}
	advUpsert(t, store, nil, factAdvisory("AVF-GNEW", "2026-01-01T00:00:00Z", "CVE-2098-1999"))
	shrunken := append(append([]string{}, all[:3]...), "CVE-2098-1999")
	res, err = store.ApplyExploitedSnapshot(ctx, nil, factSrcA, shrunken, guard)
	if err != nil {
		t.Fatal(err)
	}
	if res.HeldClears != 7 || res.Cleared != 0 || res.Added != 1 {
		t.Errorf("the shrunken catalogue: %+v, want 7 clears held, none applied, the addition applied", res)
	}
	if flagged() != 10 || !factRead(t, store, "AVF-GNEW").exploited {
		t.Errorf("flagged %d, new advisory exploited %v; want all ten kept and the addition made", flagged(), factRead(t, store, "AVF-GNEW").exploited)
	}
	if held() != 7 {
		t.Errorf("the source's state says %d clears held, want 7", held())
	}
	// The held assertions are still stored, so an advisory write agrees
	// with what is displayed.
	advUpsert(t, store, nil, factAdvisory("AVF-G9", "2026-02-01T00:00:00Z", "CVE-2098-1009"))
	if !factRead(t, store, "AVF-G9").exploited {
		t.Error("an advisory write during the hold cleared a held flag")
	}
	// Six of ten with a minimum of six: held (the minimum itself counts).
	res, err = store.ApplyExploitedSnapshot(ctx, nil, factSrcA, append(append([]string{}, all[:4]...), "CVE-2098-1999"), guard)
	if err != nil || res.HeldClears != 6 {
		t.Errorf("six of eleven flags: %+v, %v; want held", res, err)
	}
	// A measurement writes nothing and says what would clear.
	measure := guard
	measure.MeasureOnly = true
	if res, err = store.ApplyExploitedSnapshot(ctx, nil, factSrcA, shrunken, measure); err != nil || res.HeldClears != 7 || res.Added != 0 || res.Cleared != 0 {
		t.Errorf("a measurement: %+v, %v; want 7 and nothing written", res, err)
	}
	if flagged() != 10 || held() != 6 {
		t.Errorf("after a measurement: flagged %d, held %d; want the store as it was (10 and 6)", flagged(), held())
	}
	// The operator's confirmation applies the same file.
	confirmed := guard
	confirmed.Confirmed = true
	res, err = store.ApplyExploitedSnapshot(ctx, nil, factSrcA, shrunken, confirmed)
	if err != nil || res.Cleared != 7 || res.HeldClears != 0 {
		t.Errorf("the confirmed load: %+v, %v; want 7 cleared", res, err)
	}
	if flagged() != 3 || held() != 0 {
		t.Errorf("after the confirmation: flagged %d, held %d; want 3 and 0", flagged(), held())
	}
}

// The same guard for the scores: a file that would clear likely on more
// than the share of the likely advisories keeps those advisories' scores as
// they are and applies the rest.
func TestMassClearOfLikelyIsHeld(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	factBand(t, store, 0.5, 0.3)
	var recs []model.AdvisoryRecord
	var high, low []model.ExploitScore
	for i := 0; i < 8; i++ {
		cve := fmt.Sprintf("CVE-2098-2%03d", i)
		recs = append(recs, factAdvisory(fmt.Sprintf("AVF-L%d", i), "2026-01-01T00:00:00Z", cve))
		high = append(high, model.ExploitScore{SourceID: cve, Score: 0.9})
		low = append(low, model.ExploitScore{SourceID: cve, Score: 0.01})
	}
	recs = append(recs, factAdvisory("AVF-LOTHER", "2026-01-01T00:00:00Z", "CVE-2098-2900"))
	advUpsert(t, store, nil, recs...)
	guard := ClearGuard{Share: 0.5, Min: 4}
	date := time.Date(2026, 11, 28, 0, 0, 0, 0, time.UTC)
	if _, err := store.ApplyExploitScores(ctx, nil, high, date, guard); err != nil {
		t.Fatal(err)
	}
	likely := func() int {
		var n int
		if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.advisories WHERE (vuln_id ~ '^AVF-L[0-9]$' OR vuln_id = 'AVF-LOTHER') AND likely`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if likely() != 8 {
		t.Fatalf("fixture: %d likely, want 8", likely())
	}
	// A revised model: every score collapses, and another advisory rises.
	revised := append(append([]model.ExploitScore{}, low...), model.ExploitScore{SourceID: "CVE-2098-2900", Score: 0.95})
	res, err := store.ApplyExploitScores(ctx, nil, revised, date.AddDate(0, 0, 1), guard)
	if err != nil {
		t.Fatal(err)
	}
	if res.HeldClears != 8 || likely() != 9 {
		t.Errorf("the revised file: %+v, likely %d; want 8 clears held, all eight kept and the ninth set", res, likely())
	}
	var kept float64
	if err := store.pool.QueryRow(ctx, `SELECT score FROM aveloxis_data.advisory_scores WHERE source_id = 'CVE-2098-2000'`).Scan(&kept); err != nil {
		t.Fatal(err)
	}
	if kept != 0.9 {
		t.Errorf("the stored score of a held advisory is %v, want the earlier 0.9 (a write would then clear the flag)", kept)
	}
	if st, err := store.GetAdvisorySourceState(ctx, "epss"); err != nil || st.HeldClears != 8 {
		t.Errorf("the score source's state: %+v, %v", st, err)
	}
	confirmed := guard
	confirmed.Confirmed = true
	if res, err = store.ApplyExploitScores(ctx, nil, revised, date.AddDate(0, 0, 1), confirmed); err != nil || res.HeldClears != 0 {
		t.Fatalf("the confirmed file: %+v, %v", res, err)
	}
	if likely() != 1 {
		t.Errorf("after the confirmation %d are likely, want 1", likely())
	}
}

// What a load records of itself, and the lock a load and the operator's
// confirmation share: one holder per source at a time.
func TestAdvisorySourceStateAndLock(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	if st, err := store.GetAdvisorySourceState(ctx, factSrcA); err != nil || st.Stamp != "" || st.LoadedAt != nil {
		t.Fatalf("a source never loaded: %+v, %v", st, err)
	}
	if err := store.RecordAdvisorySourceLoad(ctx, nil, factSrcA, "2026.11.27", 1808); err != nil {
		t.Fatal(err)
	}
	st, err := store.GetAdvisorySourceState(ctx, factSrcA)
	if err != nil || st.Stamp != "2026.11.27" || st.FileRows != 1808 || st.LoadedAt == nil {
		t.Fatalf("after a recorded load: %+v, %v", st, err)
	}
	// A lock a test of this package just ended can still be held a moment by
	// its exiting backend; no other package can hold it, since each test
	// binary has a database of its own (lockedSource).
	waitSourceLockFree(t, store, lockedSource)
	first, held, err := store.HoldAdvisorySourceLock(ctx, lockedSource)
	if err != nil || !held {
		t.Fatalf("first hold: held %v, err %v", held, err)
	}
	if _, again, err := store.HoldAdvisorySourceLock(ctx, lockedSource); err != nil || again {
		t.Errorf("a second hold of the same source: held %v, err %v; want refused", again, err)
	}
	if other, ok, err := store.HoldAdvisorySourceLock(ctx, "epss"); err != nil || !ok {
		t.Errorf("another source's lock while the first is held: held %v, err %v", ok, err)
	} else {
		other.Release()
	}
	first.Release()
	if rel, ok, err := store.HoldAdvisorySourceLock(ctx, lockedSource); err != nil || !ok {
		t.Errorf("after the release: held %v, err %v", ok, err)
	} else {
		rel.Release()
	}
	if _, _, err := store.HoldAdvisorySourceLock(ctx, "no-such-source"); err == nil {
		t.Error("a lock for a source that is not one was given")
	}
}

// When a source is due: never loaded; an interval after its last applied
// load; and, after failures, only once the backoff since the last attempt
// has passed, which is the square of the failures in hours and never more
// than the interval.
func TestAdvisorySourceDue(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	due := func(every time.Duration) bool {
		d, err := store.AdvisorySourceDue(ctx, factSrcA, every)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	age := func(col string, d time.Duration) {
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.advisory_source_state SET `+col+` = NOW() - make_interval(secs => $2) WHERE source = $1`,
			factSrcA, d.Seconds())
	}
	if !due(24 * time.Hour) {
		t.Fatal("a source never loaded is not due")
	}
	if err := store.RecordAdvisorySourceLoad(ctx, nil, factSrcA, "v1", 10); err != nil {
		t.Fatal(err)
	}
	if due(24 * time.Hour) {
		t.Error("a source loaded a moment ago is due")
	}
	age("loaded_at", 24*time.Hour+time.Minute)
	if !due(24 * time.Hour) {
		t.Error("a source loaded more than an interval ago is not due")
	}
	// One failure: an hour's rest. Two: four hours. Seven (49 hours): the
	// interval's 24, not 49.
	if err := store.NoteAdvisorySourceFailure(ctx, factSrcA); err != nil {
		t.Fatal(err)
	}
	if due(24 * time.Hour) {
		t.Error("a source that just failed is due at once")
	}
	age("attempted_at", time.Hour+time.Minute)
	if !due(24 * time.Hour) {
		t.Error("an hour after one failure the source is not due")
	}
	if err := store.NoteAdvisorySourceFailure(ctx, factSrcA); err != nil {
		t.Fatal(err)
	}
	age("attempted_at", 3*time.Hour)
	if due(24 * time.Hour) {
		t.Error("three hours after a second failure the source is due (the rest is four)")
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.advisory_source_state SET failures = 7 WHERE source = $1`, factSrcA)
	age("attempted_at", 25*time.Hour)
	if !due(24 * time.Hour) {
		t.Error("the backoff is not capped at the interval")
	}
	// A look that found the same file counts as a load for the interval,
	// and keeps what was recorded.
	if err := store.NoteAdvisorySourceSkipped(ctx, factSrcA); err != nil {
		t.Fatal(err)
	}
	if st, _ := store.GetAdvisorySourceState(ctx, factSrcA); due(24*time.Hour) || st.Stamp != "v1" || st.FileRows != 10 {
		t.Errorf("after a skipped look: due %v, state %+v", due(24*time.Hour), st)
	}
	// The hold's bound.
	if err := store.StartAdvisorySourceHold(ctx, nil, factSrcA); err != nil {
		t.Fatal(err)
	}
	if ended, err := store.EndAdvisorySourceHoldAfter(ctx, factSrcA, time.Hour); err != nil || ended {
		t.Errorf("a hold a moment old was ended by an hour's bound: %v, %v", ended, err)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.program_markers SET started_at = NOW() - interval '61 minutes' WHERE marker = $1`, "advisory_hold_"+factSrcA)
	if ended, err := store.EndAdvisorySourceHoldAfter(ctx, factSrcA, time.Hour); err != nil || !ended {
		t.Errorf("a hold older than its bound was not ended: %v, %v", ended, err)
	}
	if ended, _ := store.EndAdvisorySourceHoldAfter(ctx, factSrcA, time.Hour); ended {
		t.Error("an ended hold was ended again")
	}
}

// A walk that did not complete adds what it read and clears nothing: an
// identifier the source asserted before and the walk did not reach keeps
// its assertion, a new one is added and flags its advisory, and one already
// stored keeps the time its assertion began.
func TestAddExploitedAssertionsClearsNothing(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	advUpsert(t, store, nil,
		factAdvisory("AVF-A1", "2026-01-01T00:00:00Z", "CVE-2098-3001"),
		factAdvisory("AVF-A2", "2026-01-01T00:00:00Z", "CVE-2098-3002"))
	factSnapshot(t, store, factSrcA, "CVE-2098-3001")
	if _, err := store.pool.Exec(ctx, `UPDATE aveloxis_data.advisory_assertions
		SET changed_at = '2026-01-01T00:00:00Z', read_at = '2026-01-01T00:00:00Z' WHERE source = $1`, factSrcA); err != nil {
		t.Fatal(err)
	}
	before := factOwed(t, store, "AVF-A1")

	res, err := store.AddExploitedAssertions(ctx, nil, factSrcA, []string{"CVE-2098-3002", "CVE-2098-3002", ""})
	if err != nil {
		t.Fatal(err)
	}
	if res.Advisories != 1 || res.Cleared != 0 {
		t.Errorf("result %+v, want one advisory changed and nothing cleared", res)
	}
	if !factRead(t, store, "AVF-A1").exploited {
		t.Error("an identifier the walk did not reach lost its assertion")
	}
	if !factRead(t, store, "AVF-A2").exploited {
		t.Error("the identifier the walk read did not flag its advisory")
	}
	if factOwed(t, store, "AVF-A1") != before || factOwed(t, store, "AVF-A2") != 1 {
		t.Errorf("owed: untouched advisory %d (was %d), flagged advisory %d; want unchanged and 1",
			factOwed(t, store, "AVF-A1"), before, factOwed(t, store, "AVF-A2"))
	}
	// Reading an identifier again keeps when its assertion began.
	if _, err := store.AddExploitedAssertions(ctx, nil, factSrcA, []string{"CVE-2098-3001"}); err != nil {
		t.Fatal(err)
	}
	var kept, moved bool
	if err := store.pool.QueryRow(ctx, `SELECT changed_at = '2026-01-01T00:00:00Z', read_at > '2026-01-01T00:00:00Z'
		FROM aveloxis_data.advisory_assertions WHERE source = $1 AND source_id = 'CVE-2098-3001'`, factSrcA).Scan(&kept, &moved); err != nil {
		t.Fatal(err)
	}
	if !kept || !moved {
		t.Errorf("an assertion read again: changed_at kept %v, read_at moved %v; want both", kept, moved)
	}
	if _, err := store.AddExploitedAssertions(ctx, nil, "", []string{"CVE-2098-3001"}); err == nil {
		t.Error("a load that names no source was accepted")
	}
}

// A band reset that was interrupted is finished by the next call with the
// same band (review round 6). The band is stored before the walk, so a
// later call sees "the same band": without a record of the unfinished
// walk it did nothing, and an advisory whose score sits inside the new
// band kept the old band's fact for as long as the score stayed there.
func TestAnInterruptedBandResetIsFinishedByTheNextCall(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	delMarker := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_ops.program_markers WHERE marker = 'likely-band-reset'`)
	}
	delMarker()
	t.Cleanup(delMarker)
	factBand(t, store, 0.5, 0.3)
	advUpsert(t, store, nil,
		factAdvisory("AVF-21", "2026-01-01T00:00:00Z", "CVE-2098-0021"),
		factAdvisory("AVF-22", "2026-01-01T00:00:00Z", "CVE-2098-0022"))
	factScores(t, store, model.ExploitScore{SourceID: "CVE-2098-0021", Score: 0.6}, model.ExploitScore{SourceID: "CVE-2098-0022", Score: 0.6})
	factScores(t, store, model.ExploitScore{SourceID: "CVE-2098-0021", Score: 0.4}, model.ExploitScore{SourceID: "CVE-2098-0022", Score: 0.4})
	if !factRead(t, store, "AVF-21").likely || !factRead(t, store, "AVF-22").likely {
		t.Fatal("fixture: the facts did not stay set inside the band")
	}
	// What an interrupted reset to (0.45, 0.1) leaves: the new band
	// stored, the walk recorded as begun and stopped after AVF-21, and
	// AVF-22 not yet visited.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.advisory_settings SET likely_upper = 0.45, likely_lower = 0.1 WHERE singleton`)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.program_markers (marker, cursor_text, completed_at) VALUES ('likely-band-reset', 'AVF-21', NULL)
		ON CONFLICT (marker) DO UPDATE SET cursor_text = EXCLUDED.cursor_text, completed_at = NULL`)
	changed, err := store.SetLikelyBand(ctx, 0.45, 0.1)
	if err != nil || !changed {
		t.Fatalf("the same band after an interrupted reset: changed = %v, err = %v; want the reset finished and reported", changed, err)
	}
	if factRead(t, store, "AVF-22").likely {
		t.Error("the advisory the interrupted reset had not reached is still likely at 0.40 under an upper value of 0.45")
	}
	if !factRead(t, store, "AVF-21").likely {
		t.Error("the walk started again from the beginning: it resumes after the last advisory done (this one was left as the fixture set it)")
	}
	var open int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_ops.program_markers WHERE marker = 'likely-band-reset' AND completed_at IS NULL`).Scan(&open); err != nil || open != 0 {
		t.Errorf("the reset is still recorded as unfinished (%d, %v)", open, err)
	}
	// Finished: the same band again does nothing.
	if changed, err := store.SetLikelyBand(ctx, 0.45, 0.1); err != nil || changed {
		t.Errorf("the same band after a finished reset: changed = %v, err = %v", changed, err)
	}
	// A change of band starts its walk from the beginning, whatever an
	// earlier walk's place was, and leaves it recorded as finished.
	if changed, err := store.SetLikelyBand(ctx, 0.41, 0.1); err != nil || !changed {
		t.Fatalf("a new band: changed = %v, err = %v", changed, err)
	}
	if factRead(t, store, "AVF-21").likely {
		t.Error("a new band did not reset the first advisory: its walk began at an earlier walk's place")
	}
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_ops.program_markers WHERE marker = 'likely-band-reset' AND completed_at IS NULL`).Scan(&open); err != nil || open != 0 {
		t.Errorf("a completed change of band is recorded as unfinished (%d, %v)", open, err)
	}
}

// A change of band begins its walk at the first advisory, whatever place
// an earlier, COMPLETED walk left in the marker (review round 7, R7-8: the
// statement that stores the band clears cursor_text, and nothing held
// that). The change is stopped before its first window commits (another
// transaction holds every advisory), then the same band is asked for
// again: the walk resumes from the marker's place, which must be the
// beginning, so the first advisory is reset.
func TestABandChangeStoppedBeforeItsFirstWindowStartsAgainAtTheBeginning(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	delMarker := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_ops.program_markers WHERE marker = 'likely-band-reset'`)
	}
	delMarker()
	t.Cleanup(delMarker)
	factBand(t, store, 0.5, 0.3)
	advUpsert(t, store, nil,
		factAdvisory("AVF-81", "2026-01-01T00:00:00Z", "CVE-2098-0081"),
		factAdvisory("AVF-82", "2026-01-01T00:00:00Z", "CVE-2098-0082"))
	factScores(t, store, model.ExploitScore{SourceID: "CVE-2098-0081", Score: 0.6}, model.ExploitScore{SourceID: "CVE-2098-0082", Score: 0.6})
	factScores(t, store, model.ExploitScore{SourceID: "CVE-2098-0081", Score: 0.4}, model.ExploitScore{SourceID: "CVE-2098-0082", Score: 0.4})
	if !factRead(t, store, "AVF-81").likely || !factRead(t, store, "AVF-82").likely {
		t.Fatal("fixture: the facts did not stay set inside the band")
	}
	// A completed walk whose place is the last advisory it did.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.program_markers (marker, cursor_text, completed_at) VALUES ('likely-band-reset', 'AVF-82', NOW())
		ON CONFLICT (marker) DO UPDATE SET cursor_text = EXCLUDED.cursor_text, completed_at = EXCLUDED.completed_at`)

	// Another transaction holds every advisory: the change stores its band
	// and records its walk, and its first window waits until the deadline.
	hold, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hold.Rollback(context.Background()) })
	if _, err := hold.Exec(ctx, `SELECT vuln_id FROM aveloxis_data.advisories FOR UPDATE`); err != nil {
		t.Fatal(err)
	}
	stopped, cancel := context.WithTimeout(ctx, 2*time.Second)
	_, err = store.SetLikelyBand(stopped, 0.45, 0.1)
	cancel()
	if err == nil {
		t.Fatal("premise: the change of band was not stopped before its first window")
	}
	if err := hold.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var upper float64
	var place string
	var completed *time.Time
	if err := store.pool.QueryRow(ctx, `SELECT s.likely_upper, m.cursor_text, m.completed_at FROM aveloxis_ops.advisory_settings s, aveloxis_ops.program_markers m
		WHERE s.singleton AND m.marker = 'likely-band-reset'`).Scan(&upper, &place, &completed); err != nil {
		t.Fatal(err)
	}
	if upper != 0.45 || completed != nil {
		t.Fatalf("premise: after the stop the band is %v and the walk completed at %v; want 0.45 stored and the walk open", upper, completed)
	}
	if place != "" {
		t.Errorf("the new walk's recorded place is %q, an earlier walk's; want the beginning", place)
	}
	changed, err := store.SetLikelyBand(ctx, 0.45, 0.1)
	if err != nil || !changed {
		t.Fatalf("the same band after the stop: changed = %v, err = %v; want the walk finished", changed, err)
	}
	if factRead(t, store, "AVF-81").likely || factRead(t, store, "AVF-82").likely {
		t.Error("after the walk was finished, an advisory at 0.40 under an upper value of 0.45 is still likely: it resumed at an earlier walk's place")
	}
}
