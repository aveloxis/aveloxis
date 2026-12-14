// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"math"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/testdb"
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

	// No row at all, then a row with no time: due, one interval back from
	// the read's clock (the end is that clock less the slack, R7W-3).
	for i := 0; i < 2; i++ {
		since, end, _, due, err := store.DigestWindow(ctx, day, 0)
		if err != nil || !due || !since.Equal(end.Add(DigestPublishSlack-day)) {
			t.Fatalf("no last-sent time: since %v end %v due %v err %v; want due, one interval back from the read's clock", since, end, due, err)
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
	since, now, readAt, due, err := store.DigestWindow(ctx, day, 0)
	if err != nil || !due || !since.Equal(pin) {
		t.Fatalf("after a pin: since %v (want %v), due %v, err %v", since, pin, due, err)
	}
	// A run that sent advances to its own now; then nothing is due until
	// an interval has passed.
	if err := store.CommitDigestRun(ctx, DigestCommit{Sent: true, End: now, RunAt: readAt}); err != nil {
		t.Fatal(err)
	}
	if since, _, _, due, err = store.DigestWindow(ctx, day, 0); err != nil || due || !since.Equal(now) {
		t.Errorf("just after a digest: since %v (want %v), due %v, err %v", since, now, due, err)
	}
	// A run whose send failed commits without Sent: the time stays.
	if err := store.CommitDigestRun(ctx, DigestCommit{End: now.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _, _ = store.DigestWindow(ctx, day, 0); !since.Equal(now) {
		t.Errorf("a run that did not send moved the last-sent time to %v", since)
	}
	// The seed never overwrites: the file of an earlier release is read
	// once.
	old := now.Add(-100 * day)
	if err := store.SeedDigestState(ctx, &old, true); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _, _ = store.DigestWindow(ctx, day, 0); !since.Equal(now) {
		t.Errorf("a second seed overwrote the last-sent time with %v", since)
	}
	// A LATER file time moves a row that exists only when the file is
	// known to be this database's (review round 2: read unconditionally,
	// one database's digest advanced another's window).
	// A commit never moves the last-sent time BACK (review round 7): two
	// serve processes on one database can commit out of order, and the
	// later time must stand.
	if err := store.CommitDigestRun(ctx, DigestCommit{Sent: true, End: now.Add(-10 * time.Hour), RunAt: readAt}); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _, _ = store.DigestWindow(ctx, day, 0); !since.Equal(now) {
		t.Errorf("a run that read the clock earlier and committed later moved the last-sent time back to %v, want %v kept", since, now)
	}
	base := now.Add(-10 * time.Hour)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.vuln_digest_state SET last_sent_at = $1 WHERE singleton`, base)
	later := now.Add(-5 * time.Hour)
	if err := store.SeedDigestState(ctx, &later, false); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _, _ = store.DigestWindow(ctx, day, 0); !since.Equal(base) {
		t.Errorf("a file not known to be this database's moved the last-sent time from %v to %v", base, since)
	}
	if err := store.SeedDigestState(ctx, &later, true); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _, _ = store.DigestWindow(ctx, day, 0); !since.Equal(later) {
		t.Errorf("this database's own later file left the time at %v, want %v", since, later)
	}
	// A file time in the future is taken as now, on a row and on none.
	future := now.Add(1000 * day)
	if err := store.SeedDigestState(ctx, &future, true); err != nil {
		t.Fatal(err)
	}
	if since, end, _, _, _ := store.DigestWindow(ctx, day, 0); since.After(end.Add(DigestPublishSlack)) {
		t.Errorf("a file time in the future left the last-sent time at %v, after the database's now %v: no digest is due until then", since, end.Add(DigestPublishSlack))
	}
	cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.vuln_digest_state`)
	if err := store.SeedDigestState(ctx, &future, false); err != nil {
		t.Fatal(err)
	}
	if since, end, _, _, _ := store.DigestWindow(ctx, day, 0); since.After(end.Add(DigestPublishSlack)) {
		t.Errorf("a first seed from a future file time: %v, after the database's now %v", since, end.Add(DigestPublishSlack))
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
	if since, _, _, _, _ = store.DigestWindow(ctx, day, 0); !since.Equal(old.Truncate(time.Microsecond)) {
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
	if err := store.StartAdvisorySourceHold(ctx, nil, "dgs-over"); err != nil {
		t.Fatal(err)
	}
	if err := store.StartAdvisorySourceHold(ctx, nil, "dgs-running"); err != nil {
		t.Fatal(err)
	}
	if err := store.EndAdvisorySourceHold(ctx, nil, "dgs-over"); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordAdvisorySourceLoad(ctx, nil, "dgs-over", "stamp", 3); err != nil {
		t.Fatal(err)
	}
	// A source whose first load never completed and whose hold ended by
	// its time bound is NOT over (review round 2): when it loads at last,
	// the run that first sees its facts must record them, not mail the
	// whole backlog.
	if err := store.StartAdvisorySourceHold(ctx, nil, "dgs-bound"); err != nil {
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

// R7-3: the window's end. With no other transaction open in this database
// it is the read's own now less DigestPublishSlack (R7W-3); with one open
// since before that, it is that transaction's start (the time every finding
// the transaction writes carries); a transaction open in ANOTHER database of
// the cluster does not count (pg_stat_activity is cluster-wide).
func TestDigestWindowEndsAtTheOldestOpenTransaction(t *testing.T) {
	store := openTestStore(t)
	digestCleanup(t, store)
	ctx := context.Background()
	day := 24 * time.Hour

	before, err := store.DatabaseNow(ctx)
	if err != nil {
		t.Fatal(err)
	}
	since, end, _, due, err := store.DigestWindow(ctx, day, 0)
	if err != nil {
		t.Fatal(err)
	}
	after, err := store.DatabaseNow(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if end.Before(before.Add(-DigestPublishSlack)) || end.After(after.Add(-DigestPublishSlack)) {
		t.Fatalf("with no transaction open the window ends at %v; want the read's now less %v, between %v and %v", end, DigestPublishSlack, before, after)
	}
	if !due || !since.Equal(end.Add(DigestPublishSlack-day)) {
		t.Errorf("first run with nothing open: since %v, due %v; want one interval before the end", since, due)
	}

	// Another database's open transaction is not this database's.
	elsewhere, err := url.Parse(os.Getenv("AVELOXIS_TEST_DB"))
	if err != nil {
		t.Fatal(err)
	}
	elsewhere.Path = "/postgres"
	other, err := OpenConn(ctx, elsewhere.String())
	if err != nil {
		t.Fatalf("connecting to the cluster's postgres database: %v", err)
	}
	t.Cleanup(func() { _ = other.Close(context.Background()) })
	otherTx, err := other.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = otherTx.Rollback(context.Background()) })
	if _, err := otherTx.Exec(ctx, `SELECT 1`); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	before, _ = store.DatabaseNow(ctx)
	if _, end, _, _, err = store.DigestWindow(ctx, day, 0); err != nil || end.Before(before.Add(-DigestPublishSlack)) {
		t.Fatalf("with a transaction open in another database the window ends at %v (err %v); want this database's now less the slack, at or after %v", end, err, before.Add(-DigestPublishSlack))
	}

	// A transaction open here since before the slack: the window ends at
	// its start. (One that began within the slack is behind the end
	// already: the end is earlier than its start.)
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	var started time.Time
	if err := tx.QueryRow(ctx, `SELECT NOW()`).Scan(&started); err != nil {
		t.Fatal(err)
	}
	time.Sleep(DigestPublishSlack + 50*time.Millisecond)
	since, end, readAt, due, err := store.DigestWindow(ctx, day, 0)
	if err != nil || !end.Equal(started) {
		t.Fatalf("with a transaction open since %v the window ends at %v (err %v); want its start", started, end, err)
	}
	// The first run opens one interval before NOW, not before the end:
	// the end only holds back what has not committed yet.
	if !due || !since.After(end.Add(-day)) || !since.Before(end) {
		t.Errorf("first run with a transaction open since %v: since %v, due %v; want one interval before the read's now", end, since, due)
	}
	// A transaction open for longer than an interval: a first run opens
	// the window at its start, not after it (and the read logs it).
	if since, end, _, _, err := store.DigestWindow(ctx, time.Millisecond, 0); err != nil || !since.Equal(started) || !end.Equal(started) {
		t.Errorf("first run, a transaction open for longer than the interval: [%v, %v) (err %v); want both at its start %v", since, end, err, started)
	}
	// A run commits that end; the next window starts AT it, so the open
	// transaction's findings, timed at exactly that instant, are in it.
	if err := store.CommitDigestRun(ctx, DigestCommit{Sent: true, End: end, RunAt: readAt}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if since, _, _, _, err = store.DigestWindow(ctx, day, 0); err != nil || !since.Equal(started) {
		t.Errorf("the next window starts at %v (err %v); want the open transaction's start %v", since, err, started)
	}
}

// R7-3: the window is half-open, [since, until), at both ends: a finding
// timed at since is in it, one timed at until is not (it is the next
// window's first instant).
func TestDigestFindingsWindowIsHalfOpen(t *testing.T) {
	store := openTestStore(t)
	digestCleanup(t, store)
	ctx := context.Background()
	repoID := relinkRepo(t, store, "digest-halfopen", true)
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	for _, c := range []struct {
		id string
		ts time.Time
	}{{"DGS-AT-SINCE", at}, {"DGS-AT-UNTIL", at.Add(time.Hour)}, {"DGS-BEFORE", at.Add(-time.Microsecond)}, {"DGS-INSIDE", at.Add(time.Minute)}} {
		mustExecRetry(ctx, t, store, testdb.WithSeededAdvisories(`
			INSERT INTO aveloxis_data.repo_deps_vulnerabilities
				(repo_id, vuln_id, package_name, package_purl, ecosystem, severity, source,
				 dependency_kind, version_resolution, first_detected_at, entered_exposure_at)
			VALUES ($1, $2, 'dgspkg', 'pkg:pypi/dgspkg@1.0.0', 'PyPI', 'CRITICAL', 'osv.dev', 'direct', 'locked', $3, $3)`), repoID, c.id, c.ts)
	}
	items, err := store.GetNewVulnerabilityFindings(ctx, at, at.Add(time.Hour), "LOW", true, true)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, it := range items {
		if it.RepoID == repoID {
			got[it.VulnID] = true
		}
	}
	if !got["DGS-AT-SINCE"] || !got["DGS-INSIDE"] || got["DGS-AT-UNTIL"] || got["DGS-BEFORE"] {
		t.Errorf("the window [since, until) read %v; want the findings at since and inside, not the one at until nor before", got)
	}
}

// R7W-1 (review round 1 of 0.29.301): whether a digest is due is decided by
// the clock of the last run that evaluated its window, not by the stored
// window end. The
// end is held at the start of the oldest open transaction of this role, so
// while one stays open for longer than the interval the end stays behind
// it; due read from the end was true at every check, and the top section
// went out at every hourly tick (on production, every weekly matview
// rebuild, which is one transaction for hours).
//
// The interval is a second (R3T-2, review round 3 over 0.29.303: at 300 ms
// the second and third checks, which run just after the first, had only
// that much margin on a loaded machine), and the sleeps are its multiples.
func TestDigestIsDueOncePerIntervalWhileATransactionStaysOpen(t *testing.T) {
	store := openTestStore(t)
	digestCleanup(t, store)
	ctx := context.Background()
	interval := time.Second

	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	if _, err := tx.Exec(ctx, `SELECT 1`); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * interval)

	for run := 1; run <= 3; run++ {
		_, end, readAt, due, err := store.DigestWindow(ctx, interval, 0)
		if err != nil {
			t.Fatal(err)
		}
		if want := run == 1; due != want {
			t.Fatalf("check %d with a transaction open for longer than the interval: due %v, want %v (the run before sent just now)", run, due, want)
		}
		if due {
			if err := store.CommitDigestRun(ctx, DigestCommit{Sent: true, End: end, RunAt: readAt}); err != nil {
				t.Fatal(err)
			}
		}
	}
	// An interval after the run that sent, the next one is due again.
	time.Sleep(interval + interval/6)
	if _, _, _, due, err := store.DigestWindow(ctx, interval, 0); err != nil || !due {
		t.Errorf("an interval after the last run: due %v (err %v), want due", due, err)
	}
}

// R2D-1 (review round 2 of 0.29.301/302): the scheduler checks on a fixed
// ticker whose period divides the interval (hourly checks, whole-hour
// intervals), and a run takes time (its queries and the mail) before it
// commits. A digest must be due exactly one interval after the last one:
// with the commit's clock stamped as the run's, the next check fell a run's
// length short of the interval and every digest went out one tick late (24 h
// became 25 h).
//
// Each check is numbered by its read's clock, round((readAt - the first
// read) / tick), not by the loop (R3T-1, review round 3 over 0.29.303): a
// tick the ticker drops (a slow receive) then shifts no count, and a check
// whose read is late by up to half a tick keeps its number. The tick is
// 400 ms, so the due decision's boundary is 200 ms from both neighbouring
// checks' reads.
func TestDigestCadenceOnAFixedTickerIsOneInterval(t *testing.T) {
	store := openTestStore(t)
	digestCleanup(t, store)
	ctx := context.Background()
	tick := 400 * time.Millisecond
	const every = 4
	interval := every * tick
	// The queries and the send: longer than half a tick, the due
	// decision's tolerance (digestDue), so the test tells the read's clock
	// from the commit's whatever the tolerance absorbs (stamped with the
	// commit's clock, the check an interval later falls 40 ms short of the
	// boundary and the digest goes out a tick late), and shorter than a
	// tick, so each run ends before the next check.
	runCost := 240 * time.Millisecond

	tk := time.NewTicker(tick)
	defer tk.Stop()
	var dueTicks []int
	var firstRead time.Time
	for i := 0; i < 22; i++ {
		<-tk.C
		_, end, readAt, due, err := store.DigestWindow(ctx, interval, tick)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			firstRead = readAt
		}
		if !due {
			continue
		}
		dueTicks = append(dueTicks, int(math.Round(float64(readAt.Sub(firstRead))/float64(tick))))
		time.Sleep(runCost)
		if err := store.CommitDigestRun(ctx, DigestCommit{Sent: true, End: end, RunAt: readAt}); err != nil {
			t.Fatal(err)
		}
	}
	if len(dueTicks) < 5 {
		t.Errorf("due at ticks %v; want one digest every %d ticks over 22 or more (five or six)", dueTicks, every)
	}
	for j := 1; j < len(dueTicks); j++ {
		if gap := dueTicks[j] - dueTicks[j-1]; gap != every {
			t.Errorf("due at ticks %v: digest %d came %d ticks after the one before, want %d (the interval)", dueTicks, j, gap, every)
			break
		}
	}
	// A run that sent and does not say when it read its window is refused:
	// the commit's own clock is what made every digest late.
	if err := store.CommitDigestRun(ctx, DigestCommit{Sent: true, End: time.Now()}); !errors.Is(err, errDigestCommitWithoutRunClock) {
		t.Errorf("a Sent commit without the run's clock: %v; want %v", err, errDigestCommitWithoutRunClock)
	}
}

// R2D-1: the due decision. A check at the interval is due, and so is one
// that reads a moment quicker than the last digest's run did (up to half a
// check, the boundary included); the check before it is not, nor one more
// than half a check short. With no period (0) the interval is exact.
func TestDigestDueIsHalfACheckEitherSideOfTheInterval(t *testing.T) {
	ran := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	day, hour := 24*time.Hour, time.Hour
	for _, c := range []struct {
		what       string
		gap        time.Duration
		checkEvery time.Duration
		due        bool
	}{
		{"exactly the interval", day, hour, true},
		{"a read a millisecond quicker than the last", day - time.Millisecond, hour, true},
		{"a read a little under half a check quicker", day - hour/2 + time.Millisecond, hour, true},
		{"half a check short, the boundary", day - hour/2, hour, true},
		{"just past half a check short", day - hour/2 - time.Millisecond, hour, false},
		{"the check before, a millisecond slower than the last", day - hour + time.Millisecond, hour, false},
		{"the check before, exactly", day - hour, hour, false},
		{"no period: exactly the interval", day, 0, true},
		{"no period: a millisecond short", day - time.Millisecond, 0, false},
	} {
		if got := digestDue(ran.Add(c.gap), ran, day, c.checkEvery); got != c.due {
			t.Errorf("%s (%v after the last run, checks every %v): due %v, want %v", c.what, c.gap, c.checkEvery, got, c.due)
		}
	}
}
