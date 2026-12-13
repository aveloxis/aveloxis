// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// R4-4 (chunk 2 review round 4; decided 2026-12-02): what each source says
// is displayed (source_values: a catalogue entry per identifier, with the
// time it began), so a change to it is a displayed change and owes a stamp.
// The derivation compared only the aggregates: a catalogue that lists a
// second identifier of an advisory it already flags leaves exploited and
// exploited_sources as they were, and owed nothing, so the cached pages
// kept the one entry.
func TestASecondEntryOfAFlaggingCatalogueOwesAStamp(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	advUpsert(t, store, nil, factAdvisory("AVF-44", "2026-01-01T00:00:00Z", "CVE-2098-0441", "CVE-2098-0442"))

	factSnapshot(t, store, factSrcA, "CVE-2098-0441")
	if n := factOwed(t, store, "AVF-44"); n != 1 {
		t.Fatalf("owed after the catalogue first flagged the advisory = %d, want 1", n)
	}
	res := factSnapshot(t, store, factSrcA, "CVE-2098-0441", "CVE-2098-0442")
	if n := factOwed(t, store, "AVF-44"); n != 2 || res.Advisories != 1 {
		t.Errorf("after the catalogue listed the advisory's second alias too: %d owed, %d advisories changed; want 2 and 1 (the catalogue's entries are displayed)", n, res.Advisories)
	}
	// Taking the entry away again is a displayed change too.
	res = factSnapshot(t, store, factSrcA, "CVE-2098-0441")
	if n := factOwed(t, store, "AVF-44"); n != 3 || res.Advisories != 1 {
		t.Errorf("after the catalogue dropped the second alias: %d owed, %d changed; want 3 and 1", n, res.Advisories)
	}
	// A load that changes nothing owes nothing.
	res = factSnapshot(t, store, factSrcA, "CVE-2098-0441")
	if n := factOwed(t, store, "AVF-44"); n != 3 || res.Advisories != 0 {
		t.Errorf("after an unchanged load: %d owed, %d changed; want 3 and 0", n, res.Advisories)
	}
}

// The same for the CVE records: a second rejected CVE of an advisory that
// is already cve_rejected is a second displayed statement.
func TestASecondRejectedCVEOfARejectedAdvisoryOwesAStamp(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	advUpsert(t, store, nil, factAdvisory("AVF-45", "2026-01-01T00:00:00Z", "CVE-2098-0451", "CVE-2098-0452"))
	if _, err := store.ApplyCVERecords(ctx, nil, []model.CVERecordState{{CVEID: "CVE-2098-0451", State: model.CVEStateRejected}}); err != nil {
		t.Fatal(err)
	}
	if n := factOwed(t, store, "AVF-45"); n != 1 {
		t.Fatalf("owed after the first rejected record = %d, want 1", n)
	}
	res, err := store.ApplyCVERecords(ctx, nil, []model.CVERecordState{{CVEID: "CVE-2098-0452", State: model.CVEStateRejected}})
	if err != nil {
		t.Fatal(err)
	}
	if n := factOwed(t, store, "AVF-45"); n != 2 || res.Advisories != 1 {
		t.Errorf("after the second alias's record was rejected too: %d owed, %d changed; want 2 and 1", n, res.Advisories)
	}
}

// The column's first value is a baseline. The migrate fills every advisory
// that has none with the digest of what the sources say now and owes
// nothing (otherwise every advisory's next derivation, the daily score load
// among them, would owe a stamp to each of its holders); a change after
// the baseline owes a stamp. A row still without one when a load derives
// it (one a release before this one created after the fill) owes its
// stamp: whether its page changed cannot be told.
func TestTheFirstAssertionDigestIsABaselineAndOwesNothing(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	advUpsert(t, store, nil, factAdvisory("AVF-46", "2026-01-01T00:00:00Z", "CVE-2098-0461", "CVE-2098-0462"))
	advUpsert(t, store, nil, factAdvisory("AVF-47", "2026-01-01T00:00:00Z", "CVE-2098-0471", "CVE-2098-0472"))
	factSnapshot(t, store, factSrcA, "CVE-2098-0461", "CVE-2098-0471")
	before46, before47 := factOwed(t, store, "AVF-46"), factOwed(t, store, "AVF-47")

	// As a database upgraded from a release without the column.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET assertions_digest = NULL WHERE vuln_id IN ('AVF-46', 'AVF-47')`)
	n, err := store.fillAdvisoryAssertionsDigests(ctx)
	if err != nil {
		t.Fatal(err)
	}
	digest := func(id string) *string {
		t.Helper()
		var d *string
		if err := store.pool.QueryRow(ctx, `SELECT assertions_digest FROM aveloxis_data.advisories WHERE vuln_id = $1`, id).Scan(&d); err != nil {
			t.Fatal(err)
		}
		return d
	}
	if n < 2 || digest("AVF-46") == nil || digest("AVF-47") == nil {
		t.Fatalf("the fill filled %d rows (digests %v, %v); want both advisories filled", n, digest("AVF-46"), digest("AVF-47"))
	}
	if again, err := store.fillAdvisoryAssertionsDigests(ctx); err != nil || again != 0 {
		t.Errorf("a second fill filled %d (%v); want 0: it touches only rows with no digest", again, err)
	}
	if a, b := factOwed(t, store, "AVF-46")-before46, factOwed(t, store, "AVF-47")-before47; a != 0 || b != 0 {
		t.Errorf("the fill owed %d and %d stamps; want none", a, b)
	}
	// The migrate is what runs the fill: a row left without a digest is
	// filled by the next migrate, without a stamp.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET assertions_digest = NULL WHERE vuln_id = 'AVF-46'`)
	if err := RunMigrations(ctx, store, slog.New(slog.NewTextHandler(io.Discard, nil))); err != nil {
		t.Fatal(err)
	}
	if digest("AVF-46") == nil || factOwed(t, store, "AVF-46") != before46 {
		t.Errorf("after a migrate: digest %v, %d stamps owed; want the digest filled and none owed", digest("AVF-46"), factOwed(t, store, "AVF-46")-before46)
	}
	// A load that changes nothing derives nothing and owes nothing.
	if res := factSnapshot(t, store, factSrcA, "CVE-2098-0461", "CVE-2098-0471"); res.Advisories != 0 {
		t.Errorf("a load that changed nothing reported %d advisories changed", res.Advisories)
	}

	// After the baseline, a second entry owes a stamp; and so does one for
	// a row that has no digest when the load derives it.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET assertions_digest = NULL WHERE vuln_id = 'AVF-47'`)
	factSnapshot(t, store, factSrcA, "CVE-2098-0461", "CVE-2098-0462", "CVE-2098-0471", "CVE-2098-0472")
	if a, b := factOwed(t, store, "AVF-46")-before46, factOwed(t, store, "AVF-47")-before47; a != 1 || b != 1 {
		t.Errorf("a second entry owed %d (baseline row) and %d (row with no digest) stamps; want 1 each", a, b)
	}
	if digest("AVF-47") == nil {
		t.Error("the derivation left the row with no digest")
	}
}

// The digest does not depend on the session: the time zone a connection
// runs in does not enter it (the stored digest is compared with one a
// later statement on another connection computes).
func TestTheAssertionDigestDoesNotDependOnTheSessionZone(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	advUpsert(t, store, nil, factAdvisory("AVF-48", "2026-01-01T00:00:00Z", "CVE-2098-0481"))
	factSnapshot(t, store, factSrcA, "CVE-2098-0481")
	digestIn := func(zone string) string {
		t.Helper()
		conn, err := store.pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Release()
		if _, err := conn.Exec(ctx, `SELECT set_config('TimeZone', $1, false)`, zone); err != nil {
			t.Fatal(err)
		}
		defer func() { _, _ = conn.Exec(context.Background(), `RESET TimeZone`) }()
		var d string
		if err := conn.QueryRow(ctx, `WITH `+advisoryIDsOfArgSQL+` `+advisoryAssertionsDigestsSQL, []string{"AVF-48"}).Scan(new(string), &d); err != nil {
			t.Fatal(err)
		}
		return d
	}
	utc, chicago, tokyo := digestIn("UTC"), digestIn("America/Chicago"), digestIn("Asia/Tokyo")
	if utc != chicago || utc != tokyo {
		t.Errorf("the digest differs by session zone: UTC %s, Chicago %s, Tokyo %s", utc, chicago, tokyo)
	}
	var stored string
	if err := store.pool.QueryRow(ctx, `SELECT assertions_digest FROM aveloxis_data.advisories WHERE vuln_id = 'AVF-48'`).Scan(&stored); err != nil || stored != utc {
		t.Errorf("the stored digest %q (%v) differs from the one computed now %q", stored, err, utc)
	}
}

// The time a statement began is displayed (source_values' since), so it is
// in the digest: a derivation that finds it moved owes a stamp though the
// set of statements is the same. No loader moves it alone today (an
// assertion keeps its first time; a CVE record's moves with its state);
// the pin keeps a later writer that does from going unstamped.
func TestTheAssertionDigestCarriesWhenEachStatementBegan(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	advUpsert(t, store, nil, factAdvisory("AVF-49", "2026-01-01T00:00:00Z", "CVE-2098-0491"))
	factSnapshot(t, store, factSrcA, "CVE-2098-0491")
	before := factOwed(t, store, "AVF-49")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisory_assertions SET changed_at = '2026-01-01T00:00:00Z'
		WHERE source = $1 AND source_id = 'CVE-2098-0491'`, factSrcA)
	// A score load derives the advisory and changes nothing else it shows.
	factScores(t, store, model.ExploitScore{SourceID: "CVE-2098-0491", Score: 0.01, Percentile: 0.01})
	if n := factOwed(t, store, "AVF-49") - before; n != 1 {
		t.Errorf("a statement whose begin time moved owed %d stamps at the next derivation; want 1", n)
	}
}
