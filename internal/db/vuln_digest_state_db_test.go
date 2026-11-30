// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

func digestCleanup(t *testing.T, store *PostgresStore) {
	t.Helper()
	del := func() {
		ctx := context.Background()
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.vuln_digest_sent`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.vuln_digest_state`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'DGS-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'DGS-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.program_markers WHERE marker LIKE 'advisory_hold_dgs-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.advisory_source_state WHERE source LIKE 'dgs-%'`)
	}
	del()
	t.Cleanup(del)
}

// The last-sent time lives in the database: seeded once (from the file of
// earlier releases, or with none), read by the database clock, pinned by a
// failed first run, and advanced only by a run that sent.
func TestDigestWindowInTheDatabase(t *testing.T) {
	store := openTestStore(t)
	digestCleanup(t, store)
	ctx := context.Background()
	day := 24 * time.Hour

	// No row at all, then a row with no time: due, one interval back.
	for i := 0; i < 2; i++ {
		since, now, due, err := store.DigestWindow(ctx, day)
		if err != nil || !due || !since.Equal(now.Add(-day)) {
			t.Fatalf("no last-sent time: since %v now %v due %v err %v; want due, one interval back", since, now, due, err)
		}
		if err := store.SeedDigestState(ctx, nil, false); err != nil {
			t.Fatal(err)
		}
	}
	// A failed first run pins its window; a second pin does not move it.
	pin := time.Now().Add(-30 * time.Hour).Truncate(time.Microsecond)
	if err := store.HoldDigestWindow(ctx, pin); err != nil {
		t.Fatal(err)
	}
	if err := store.HoldDigestWindow(ctx, pin.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	since, now, due, err := store.DigestWindow(ctx, day)
	if err != nil || !due || !since.Equal(pin) {
		t.Fatalf("after a pin: since %v (want %v), due %v, err %v", since, pin, due, err)
	}
	// A run that sent advances to its own now; then nothing is due until
	// an interval has passed.
	if err := store.CommitDigestRun(ctx, DigestCommit{Sent: true, Now: now}); err != nil {
		t.Fatal(err)
	}
	if since, _, due, err = store.DigestWindow(ctx, day); err != nil || due || !since.Equal(now) {
		t.Errorf("just after a digest: since %v (want %v), due %v, err %v", since, now, due, err)
	}
	// A run whose send failed commits without Sent: the time stays.
	if err := store.CommitDigestRun(ctx, DigestCommit{Now: now.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _ = store.DigestWindow(ctx, day); !since.Equal(now) {
		t.Errorf("a run that did not send moved the last-sent time to %v", since)
	}
	// The seed never overwrites: the file of an earlier release is read
	// once.
	old := now.Add(-100 * day)
	if err := store.SeedDigestState(ctx, &old, true); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _ = store.DigestWindow(ctx, day); !since.Equal(now) {
		t.Errorf("a second seed overwrote the last-sent time with %v", since)
	}
	// A LATER file time moves a row that exists only when the file is
	// known to be this database's (review round 2: read unconditionally,
	// one database's digest advanced another's window).
	// A commit never moves the last-sent time BACK (review round 7): two
	// serve processes on one database can commit out of order, and the
	// later time must stand.
	if err := store.CommitDigestRun(ctx, DigestCommit{Sent: true, Now: now.Add(-10 * time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _ = store.DigestWindow(ctx, day); !since.Equal(now) {
		t.Errorf("a run that read the clock earlier and committed later moved the last-sent time back to %v, want %v kept", since, now)
	}
	base := now.Add(-10 * time.Hour)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.vuln_digest_state SET last_sent_at = $1 WHERE singleton`, base)
	later := now.Add(-5 * time.Hour)
	if err := store.SeedDigestState(ctx, &later, false); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _ = store.DigestWindow(ctx, day); !since.Equal(base) {
		t.Errorf("a file not known to be this database's moved the last-sent time from %v to %v", base, since)
	}
	if err := store.SeedDigestState(ctx, &later, true); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _ = store.DigestWindow(ctx, day); !since.Equal(later) {
		t.Errorf("this database's own later file left the time at %v, want %v", since, later)
	}
	// A file time in the future is taken as now, on a row and on none.
	future := now.Add(1000 * day)
	if err := store.SeedDigestState(ctx, &future, true); err != nil {
		t.Fatal(err)
	}
	if since, dbNow, _, _ := store.DigestWindow(ctx, day); since.After(dbNow) {
		t.Errorf("a file time in the future left the last-sent time at %v, after the database's now %v: no digest is due until then", since, dbNow)
	}
	cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.vuln_digest_state`)
	if err := store.SeedDigestState(ctx, &future, false); err != nil {
		t.Fatal(err)
	}
	if since, dbNow, _, _ := store.DigestWindow(ctx, day); since.After(dbNow) {
		t.Errorf("a first seed from a future file time: %v, after the database's now %v", since, dbNow)
	}
	// The name the stamp file carries: stable, and nothing readable.
	owner, err := store.DigestStampOwner(ctx)
	if err != nil || len(owner) != 64 {
		t.Fatalf("the stamp owner: %q (%v), want 64 hex digits", owner, err)
	}
	if again, _ := store.DigestStampOwner(ctx); again != owner {
		t.Errorf("the stamp owner changed between two reads: %q, %q", owner, again)
	}
	// On a database with no row, the seed carries the file's time.
	cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.vuln_digest_state`)
	if err := store.SeedDigestState(ctx, &old, false); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _ = store.DigestWindow(ctx, day); !since.Equal(old.Truncate(time.Microsecond)) {
		t.Errorf("the seed from the file: since %v, want %v", since, old)
	}
}

// What the top section reads and writes: the admitted findings with their
// keys and whether they can be mailed, the record, the marks.
func TestDigestTopState(t *testing.T) {
	store := openTestStore(t)
	digestCleanup(t, store)
	ctx := context.Background()
	queued := relinkRepo(t, store, "digest-queued", true)
	gone := relinkRepo(t, store, "digest-gone", true)
	row := func(id, pkg, purl, kind, res string) *model.VulnerabilityRow {
		return &model.VulnerabilityRow{VulnID: id, PackageName: pkg, PackagePurl: purl, Ecosystem: "npm", Severity: "LOW", Summary: "s",
			DependencyKind: kind, VersionResolution: res}
	}
	if err := store.InsertVulnerabilityBatch(ctx, queued, []*model.VulnerabilityRow{
		row("DGS-MAL", "evil", "pkg:npm/evil@1.0.0", "direct", "locked"),
		row("DGS-MAL", "evil", "pkg:npm/evil@2.0.0", "transitive", "locked"), // a second locked version: one key
		row("DGS-EXPLOITED", "lib", "pkg:npm/lib@1.0.0", "direct", "locked"),
		row("DGS-VERSIONLESS", "any", "pkg:npm/any", "direct", "unpinned"),
		row("DGS-SELF", "own", "pkg:npm/own", "self", ""),
		row("DGS-PLAIN", "lib", "pkg:npm/lib@1.0.0", "direct", "locked"),
		row("DGS-WITHDRAWN", "lib", "pkg:npm/lib@1.0.0", "direct", "locked"),
		row("DGS-NOPURL", "bare", "", "direct", "locked"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.InsertVulnerabilityBatch(ctx, gone, []*model.VulnerabilityRow{row("DGS-MAL", "evil", "pkg:npm/evil@1.0.0", "direct", "locked")}); err != nil {
		t.Fatal(err)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET malicious = TRUE WHERE vuln_id IN ('DGS-MAL', 'DGS-VERSIONLESS', 'DGS-SELF', 'DGS-NOPURL')`)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET exploited = TRUE, exploited_sources = '{dgs-src}' WHERE vuln_id IN ('DGS-EXPLOITED', 'DGS-WITHDRAWN')`)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.advisories SET withdrawn_at = NOW() WHERE vuln_id = 'DGS-WITHDRAWN'`)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET repo_gone_at = NOW() WHERE repo_id = $1`, gone)

	st, err := store.GetDigestTopState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	type seen struct {
		mailable bool
		class    string
		key      string
		n        int
	}
	got := map[string]seen{}
	for _, f := range st.Admitted {
		if f.RepoID != queued && f.RepoID != gone {
			continue
		}
		name := f.VulnID
		if f.RepoID == gone {
			name += "@gone"
		}
		s := got[name]
		s.mailable, s.class, s.key, s.n = f.Mailable, f.Class, f.Key.PackageKey, s.n+1
		got[name] = s
	}
	if g := got["DGS-MAL"]; g.n != 2 || !g.mailable || g.class != "exposure" || g.key != "npm|evil" {
		t.Errorf("the malicious package: %+v, want two findings with one key, mailable", g)
	}
	if g := got["DGS-MAL@gone"]; g.n != 1 || g.mailable {
		t.Errorf("the gone repository's finding: %+v, want admitted and not mailable", g)
	}
	if g := got["DGS-EXPLOITED"]; g.n != 1 || !g.mailable {
		t.Errorf("the exploited advisory's finding: %+v", g)
	}
	if g := got["DGS-VERSIONLESS"]; g.n != 1 || g.class != "version_not_determined" {
		t.Errorf("a flagged finding with no determined version: %+v, want it admitted", g)
	}
	if g := got["DGS-NOPURL"]; g.n != 1 || g.key != "npm|bare" {
		t.Errorf("a flagged finding with no purl: %+v, want its key from the ecosystem and name", g)
	}
	for _, id := range []string{"DGS-SELF", "DGS-PLAIN", "DGS-WITHDRAWN"} {
		if _, in := got[id]; in {
			t.Errorf("%s is admitted: an own-package advisory, an unflagged finding and a withdrawn one never are", id)
		}
	}
	if st.BaselineTaken || len(st.Sent) != 0 {
		t.Errorf("before any run: baseline %v, record %v", st.BaselineTaken, st.Sent)
	}

	// A run's commit: rows added (mailed or recorded), a key deleted, the
	// baseline and a source's mark; a second add of the same key is one row.
	malKey := DigestKey{RepoID: queued, VulnID: "DGS-MAL", PackageKey: "npm|evil"}
	exKey := DigestKey{RepoID: queued, VulnID: "DGS-EXPLOITED", PackageKey: "npm|lib"}
	if err := store.CommitDigestRun(ctx, DigestCommit{Recorded: []DigestKey{malKey, exKey}, Baseline: true, MarkSources: []string{"dgs-src"}}); err != nil {
		t.Fatal(err)
	}
	if err := store.StartAdvisorySourceHold(ctx, "dgs-over"); err != nil {
		t.Fatal(err)
	}
	if err := store.StartAdvisorySourceHold(ctx, "dgs-running"); err != nil {
		t.Fatal(err)
	}
	if err := store.EndAdvisorySourceHold(ctx, "dgs-over"); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordAdvisorySourceLoad(ctx, "dgs-over", "stamp", 3); err != nil {
		t.Fatal(err)
	}
	// A source whose first load never completed and whose hold ended by
	// its time bound is NOT over (review round 2): when it loads at last,
	// the run that first sees its facts must record them, not mail the
	// whole backlog.
	if err := store.StartAdvisorySourceHold(ctx, "dgs-bound"); err != nil {
		t.Fatal(err)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.program_markers SET started_at = NOW() - interval '2 days' WHERE marker = 'advisory_hold_dgs-bound'`)
	if ended, err := store.EndAdvisorySourceHoldAfter(ctx, "dgs-bound", time.Hour); err != nil || !ended {
		t.Fatalf("ending the hold by its bound: %v, %v", ended, err)
	}
	if err := store.CommitDigestRun(ctx, DigestCommit{Mailed: []DigestKey{malKey}, Delete: []DigestKey{exKey}, MarkSources: []string{"dgs-src", "dgs-b"}}); err != nil {
		t.Fatal(err)
	}
	st, err = store.GetDigestTopState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !st.BaselineTaken || !st.Sent[malKey] || st.Sent[exKey] || len(st.Sent) != 1 {
		t.Errorf("after two commits: baseline %v, record %v; want the baseline taken and the one key kept", st.BaselineTaken, st.Sent)
	}
	if len(st.MarkedSources) != 2 || st.MarkedSources[0] != "dgs-b" || st.MarkedSources[1] != "dgs-src" {
		t.Errorf("marked sources %v, want the two, once each", st.MarkedSources)
	}
	// A start removes the mark of a source with no recorded load, and
	// keeps the others (review round 3): dgs-src and dgs-b never loaded;
	// dgs-over did.
	if err := store.CommitDigestRun(ctx, DigestCommit{MarkSources: []string{"dgs-over"}}); err != nil {
		t.Fatal(err)
	}
	if err := store.SeedDigestState(ctx, nil, false); err != nil {
		t.Fatal(err)
	}
	afterStart, err := store.GetDigestTopState(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(afterStart.MarkedSources) != 1 || afterStart.MarkedSources[0] != "dgs-over" {
		t.Errorf("marks after a start: %v; want only dgs-over, the one source with a recorded load", afterStart.MarkedSources)
	}
	if !afterStart.BaselineTaken || !afterStart.Sent[malKey] {
		t.Error("the start's cleanup of marks touched the baseline or the record")
	}
	over := map[string]bool{}
	for _, s := range st.SourcesOver {
		over[s] = true
	}
	if !over["dgs-over"] || over["dgs-running"] || over["dgs-bound"] {
		t.Errorf("sources whose first load is over: %v; want dgs-over, and neither dgs-running nor dgs-bound (its hold ended by the bound, with no load)", st.SourcesOver)
	}
}
