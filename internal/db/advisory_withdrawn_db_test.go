// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// 0.29.241 (summary/70, 5.4, 8.2): a withdrawn advisory's findings leave
// every current count and list, and an omission does not close them.

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/vulnclass"
)

// withdrawnFixture stores findings for one repository, named by what their
// advisory is, and returns the repository.
func withdrawnFixture(t *testing.T, store *PostgresStore, prefix string) int64 {
	t.Helper()
	ctx := context.Background()
	repoID := seedFixture(t, store, prefix)
	row := func(id, pkg, sev string) *model.VulnerabilityRow {
		return &model.VulnerabilityRow{VulnID: prefix + id, PackageName: pkg, PackagePurl: "pkg:npm/" + pkg + "@1.0.0",
			Ecosystem: "npm", Severity: sev, Summary: "s", DependencyKind: "direct", VersionResolution: "locked"}
	}
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{
		row("LIVE", "wd-a", "CRITICAL"), row("WITHDRAWN", "wd-a", "CRITICAL"), row("WITHDRAWN-GONE", "wd-gone", "HIGH"),
		row("MAL", "wd-b", "UNKNOWN"), row("EXPLOITED", "wd-b", "LOW"), row("PLAIN", "wd-b", "HIGH"),
	}); err != nil {
		t.Fatal(err)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET withdrawn_at = NOW() - interval '1 day'
		WHERE vuln_id IN ($1, $2)`, prefix+"WITHDRAWN", prefix+"WITHDRAWN-GONE")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET malicious = TRUE WHERE vuln_id = $1`, prefix+"MAL")
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET exploited = TRUE, exploited_sources = '{kev}' WHERE vuln_id = $1`, prefix+"EXPLOITED")
	return repoID
}

func TestWithdrawnFindingsLeaveEveryCurrentCount(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := withdrawnFixture(t, store, "WDC-")

	c, err := store.CountRepoVulnerabilityClasses(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	if c.Exposure != 4 || c.Critical != 1 {
		t.Errorf("exposure %d critical %d, want 4 and 1: the two withdrawn findings (one critical) are not current", c.Exposure, c.Critical)
	}
	if want := map[string]int{"malware": 1, "exploited": 1, "likely": 0, "fix_published": 0, "no_fix_published": 2}; !reflect.DeepEqual(c.Tiers, want) {
		t.Errorf("tier counts %v, want %v (they sum to exposure)", c.Tiers, want)
	}
	if c.MaliciousAnywhere != 1 || c.ExploitedAnywhere != 1 {
		t.Errorf("malicious anywhere %d, exploited anywhere %d, want 1 and 1", c.MaliciousAnywhere, c.ExploitedAnywhere)
	}
	stats, err := store.GetRepoStatsBatch(ctx, []int64{repoID})
	if err != nil {
		t.Fatal(err)
	}
	if st := stats[repoID]; st == nil || st.Vulnerabilities != 4 || st.CriticalVulns != 1 {
		t.Errorf("repository stats: %+v, want 4 current and 1 critical", st)
	}
	uses, err := store.GetPackageVersionsInUse(ctx, "npm", "wd-gone", nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(uses) != 0 {
		t.Errorf("a package whose only finding is withdrawn shows versions in use: %+v", uses)
	}
	items, err := store.GetNewVulnerabilityFindings(ctx, time.Now().Add(-time.Hour), time.Now().Add(time.Hour), "LOW", true, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, it := range items {
		if it.VulnID == "WDC-WITHDRAWN" || it.VulnID == "WDC-WITHDRAWN-GONE" {
			t.Errorf("the digest lists a withdrawn finding: %s", it.VulnID)
		}
	}

	// The list: every row, with the class and the facts; live findings
	// first, a malicious package and an exploited advisory ahead of the
	// severity order, withdrawn ones after the live ones.
	rows, err := store.GetRepoVulnerabilities(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	var order []string
	classes := map[string]vulnclass.Class{}
	for _, v := range rows {
		order = append(order, v.VulnID)
		classes[v.VulnID] = vulnclass.Of(v)
	}
	want := []string{"WDC-MAL", "WDC-EXPLOITED", "WDC-LIVE", "WDC-PLAIN"}
	if len(order) != 6 {
		t.Fatalf("the list has %d rows, want all 6: %v", len(order), order)
	}
	for i, id := range want {
		if order[i] != id {
			t.Errorf("list position %d is %s, want %s (whole order %v)", i, order[i], id, order)
		}
	}
	if classes["WDC-WITHDRAWN"] != vulnclass.Withdrawn || classes["WDC-LIVE"] != vulnclass.Exposure {
		t.Errorf("classes: %v", classes)
	}
	for _, v := range rows {
		if v.VulnID == "WDC-EXPLOITED" && (!v.Exploited || len(v.ExploitedSources) != 1 || v.ExploitedSources[0] != "kev") {
			t.Errorf("the reader did not carry the exploited fact: %+v", v)
		}
		if v.VulnID == "WDC-WITHDRAWN" && v.WithdrawnAt == nil {
			t.Error("the reader did not carry the withdrawal time")
		}
	}
}

// OSV leaves a withdrawn advisory out of its answers. A finding whose
// package was asked about and whose advisory is withdrawn is not closed by
// that omission; one whose package left the build closes; one whose
// advisory stands closes.
func TestAnOmissionDoesNotCloseAWithdrawnFinding(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := withdrawnFixture(t, store, "WDO-")
	asked, err := store.DatabaseNow(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The scan asked about wd-a and wd-b and reports nothing; wd-gone is
	// no longer a target.
	guard := model.DecisionGuard{TargetsReadAt: asked, AnswerAskedAt: map[string]time.Time{
		"pkg:npm/wd-a@1.0.0": asked, "pkg:npm/wd-b@1.0.0": asked}}
	n, err := closeStaleUnderLock(ctx, t, store, repoID, nil, nil, false, nil, guard)
	if err != nil {
		t.Fatal(err)
	}
	if n != 5 {
		t.Errorf("closed %d findings, want 5 (every one but the queried withdrawn one)", n)
	}
	open := map[string]bool{}
	rows, err := store.GetRepoVulnerabilities(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	classes := map[string]vulnclass.Class{}
	for _, v := range rows {
		open[v.VulnID] = v.ResolvedAt == nil
		classes[v.VulnID] = vulnclass.Of(v)
	}
	if !open["WDO-WITHDRAWN"] {
		t.Error("the queried finding of a withdrawn advisory was closed by the omission")
	}
	if open["WDO-WITHDRAWN-GONE"] {
		t.Error("the finding of a dependency that left the build stayed open")
	}
	if open["WDO-LIVE"] {
		t.Error("a finding whose advisory stands stayed open after a complete answer omitted it")
	}
	// Withdrawn before it closed: still class withdrawn, in no resolved count.
	if classes["WDO-WITHDRAWN-GONE"] != vulnclass.Withdrawn || classes["WDO-WITHDRAWN"] != vulnclass.Withdrawn {
		t.Errorf("classes after the close: %v", classes)
	}
	if classes["WDO-LIVE"] != vulnclass.Closed {
		t.Errorf("class of the closed finding: %v", classes["WDO-LIVE"])
	}
}

// Each source's own statement is carried on the row (summary/70, 8.6): for
// "exploited", every catalogue that lists the advisory, the identifier it
// lists and since when; for a rejected CVE record, the CVE and since when.
// The time is when the value last changed, never when it was read.
func TestFindingsCarryEachSourcesStatement(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	repoID := seedFixture(t, store, "AVF-")
	advUpsert(t, store, nil,
		factAdvisory("AVF-SV1", "2026-01-01T00:00:00Z", "CVE-2098-4001", "CVE-2098-4002"),
		factAdvisory("AVF-SV2", "2026-01-01T00:00:00Z", "CVE-2098-4003"))
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{
		{VulnID: "AVF-SV1", PackageName: "p", PackagePurl: "pkg:npm/p@1.0.0", Ecosystem: "npm", Summary: "s"},
		{VulnID: "AVF-SV2", PackageName: "q", PackagePurl: "pkg:npm/q@1.0.0", Ecosystem: "npm", Summary: "s"},
	}); err != nil {
		t.Fatal(err)
	}
	factSnapshot(t, store, factSrcB, "CVE-2098-4002")
	factSnapshot(t, store, factSrcA, "CVE-2098-4001", "CVE-2098-9999")
	if _, err := store.ApplyCVERecords(ctx, nil, []model.CVERecordState{
		{CVEID: "CVE-2098-4002", State: model.CVEStateRejected}, {CVEID: "CVE-2098-4003", State: model.CVEStatePublished}}); err != nil {
		t.Fatal(err)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisory_assertions SET changed_at = '2026-03-01T00:00:00Z', read_at = NOW() WHERE source = $1`, factSrcA)

	rows, err := store.GetRepoVulnerabilities(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]*model.VulnerabilityRow{}
	for _, v := range rows {
		byID[v.VulnID] = v
	}
	sv1 := byID["AVF-SV1"]
	if sv1 == nil || len(sv1.ExploitedBy) != 2 {
		t.Fatalf("AVF-SV1 exploited by %+v, want the two catalogues", sv1.ExploitedBy)
	}
	if got := sv1.ExploitedBy[0]; got.Source != factSrcA || got.SourceID != "CVE-2098-4001" ||
		!got.Since.Equal(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("the first source's statement: %+v, want %s on CVE-2098-4001 since 2026-03-01 (when it began, not when it was read)", got, factSrcA)
	}
	if got := sv1.ExploitedBy[1]; got.Source != factSrcB || got.SourceID != "CVE-2098-4002" {
		t.Errorf("the second source's statement: %+v", got)
	}
	if len(sv1.RejectedBy) != 1 || sv1.RejectedBy[0].SourceID != "CVE-2098-4002" || sv1.RejectedBy[0].Source != SourceCVE {
		t.Errorf("AVF-SV1 rejected by %+v, want the one rejected CVE", sv1.RejectedBy)
	}
	if sv2 := byID["AVF-SV2"]; len(sv2.ExploitedBy) != 0 || len(sv2.RejectedBy) != 0 {
		t.Errorf("AVF-SV2 carries statements %+v %+v, want none: its CVE is published and no catalogue lists it", sv2.ExploitedBy, sv2.RejectedBy)
	}
}

// What the three uncached routes read (summary/70, 5.3).
func TestAdvisoryUncachedReads(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	repoID := seedFixture(t, store, "AVF-")
	long := strings.Repeat("d", 5000)
	full := factAdvisory("AVF-U1", "2026-01-01T00:00:00Z", "CVE-2098-5002", "CVE-2098-5001")
	full.Details = long
	advUpsert(t, store, nil, full, factAdvisory("AVF-U2", "2026-01-01T00:00:00Z", "CVE-2098-5003"),
		factAdvisory("AVF-UCLOSED", "2026-01-01T00:00:00Z", "CVE-2098-5004"))
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{
		{VulnID: "AVF-U1", PackageName: "p", PackagePurl: "pkg:npm/p@1.0.0", Ecosystem: "npm", Summary: "s"},
		{VulnID: "AVF-U2", PackageName: "q", PackagePurl: "pkg:npm/q@1.0.0", Ecosystem: "npm", Summary: "s"},
		{VulnID: "AVF-UCLOSED", PackageName: "r", PackagePurl: "pkg:npm/r@1.0.0", Ecosystem: "npm", Summary: "s"},
		{VulnID: "AVF-USEEDED", PackageName: "s", PackagePurl: "pkg:npm/s@1.0.0", Ecosystem: "npm", Summary: "copied"},
	}); err != nil {
		t.Fatal(err)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET resolved_at = NOW() WHERE repo_id = $1 AND vuln_id = 'AVF-UCLOSED'`, repoID)
	factBand(t, store, 0.5, 0.3)
	factScores(t, store,
		model.ExploitScore{SourceID: "CVE-2098-5001", Score: 0.2, Percentile: 0.5},
		model.ExploitScore{SourceID: "CVE-2098-5002", Score: 0.9, Percentile: 0.99},
		model.ExploitScore{SourceID: "CVE-2098-5004", Score: 0.7, Percentile: 0.9})

	// Scores: the CVEs of the advisories behind LIVE findings, highest
	// first; an advisory with no score has no row.
	scores, truncated, err := store.GetRepoExploitScores(ctx, repoID)
	if err != nil || truncated {
		t.Fatalf("scores: truncated %v, err %v", truncated, err)
	}
	if len(scores) != 2 || scores[0].CVE != "CVE-2098-5002" || scores[0].VulnID != "AVF-U1" || scores[0].Score != 0.9 ||
		scores[1].CVE != "CVE-2098-5001" || scores[0].ScoreDate == nil {
		t.Errorf("scores %+v, want the two CVEs of AVF-U1, highest first, and nothing for a closed finding or an unscored advisory", scores)
	}

	// Settings: the band as stored, and every source with its state.
	if err := store.RecordAdvisorySourceLoad(ctx, nil, SourceEPSS, "x", 1); err != nil {
		t.Fatal(err)
	}
	settings, err := store.GetAdvisorySettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if settings.LikelyUpper == nil || *settings.LikelyUpper != 0.5 || settings.LikelyLower == nil || *settings.LikelyLower != 0.3 {
		t.Errorf("band %v %v, want 0.5 and 0.3", settings.LikelyUpper, settings.LikelyLower)
	}
	if len(settings.Sources) != len(AdvisorySources) {
		t.Fatalf("%d sources, want every one of %v", len(settings.Sources), AdvisorySources)
	}
	for _, src := range settings.Sources {
		if src.Source == SourceEPSS && (src.RemovalsHeld || src.LoadedAt == nil) {
			t.Errorf("the score source: %+v, want loaded and nothing held", src)
		}
	}

	// Full text: whole, with the aliases in the record's order; an advisory
	// still held as a finding's copy says its text is not complete.
	text, err := store.GetAdvisoryText(ctx, "AVF-U1")
	if err != nil {
		t.Fatal(err)
	}
	if text.Details != long || !text.TextComplete || len(text.Aliases) != 2 || text.Aliases[0] != "CVE-2098-5002" {
		t.Errorf("full text: %d bytes of details (want %d), complete %v, aliases %v (want the record's order)", len(text.Details), len(long), text.TextComplete, text.Aliases)
	}
	if seeded, err := store.GetAdvisoryText(ctx, "AVF-USEEDED"); err != nil || seeded.TextComplete || seeded.Summary != "copied" {
		t.Errorf("a seeded advisory: %+v, %v; want its copied summary and text_complete false", seeded, err)
	}
	if _, err := store.GetAdvisoryText(ctx, "AVF-NO-SUCH"); !errors.Is(err, ErrAdvisoryNotStored) {
		t.Errorf("an identifier the store does not hold: err %v, want ErrAdvisoryNotStored", err)
	}
}

// The reader marks a closure made before reasons were recorded: closed,
// with both decision times empty. An open finding is never marked, and a
// closure decided under the rule is not.
func TestReaderMarksClosuresMadeBeforeReasons(t *testing.T) {
	store := openTestStore(t)
	factCleanup(t, store)
	ctx := context.Background()
	repoID := seedFixture(t, store, "AVF-")
	now, err := store.DatabaseNow(ctx)
	if err != nil {
		t.Fatal(err)
	}
	row := func(id string, decided bool) *model.VulnerabilityRow {
		v := &model.VulnerabilityRow{VulnID: id, PackageName: "p", PackagePurl: "pkg:npm/" + strings.ToLower(id) + "@1.0.0", Ecosystem: "npm", Summary: "s"}
		if decided {
			v.AskedAt, v.TargetsReadAt = now, now
		}
		return v
	}
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{
		row("AVF-OLD-CLOSED", false), row("AVF-NEW-CLOSED", true), row("AVF-OLD-OPEN", false)}); err != nil {
		t.Fatal(err)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET resolved_at = NOW()
		WHERE repo_id = $1 AND vuln_id IN ('AVF-OLD-CLOSED', 'AVF-NEW-CLOSED')`, repoID)
	rows, err := store.GetRepoVulnerabilities(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, v := range rows {
		got[v.VulnID] = v.ClosedBeforeReasons
	}
	if !got["AVF-OLD-CLOSED"] || got["AVF-NEW-CLOSED"] || got["AVF-OLD-OPEN"] {
		t.Errorf("closed before reasons: %v; want only the closed finding that was never decided under the rule", got)
	}
}
