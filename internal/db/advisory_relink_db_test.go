// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// 0.29.244 (summary/70, 5.5): the package key on a finding, and the owed
// re-link rows an advisory write leaves when the packages or versions it
// affects changed.

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

func relinkCleanup(t *testing.T, store *PostgresStore) {
	t.Helper()
	del := func() {
		ctx := context.Background()
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'RLK-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'RLK-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE 'RLK-%'`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.advisory_settings`)
		cleanupExecRetry(ctx, store, `DELETE FROM aveloxis_ops.program_markers WHERE marker = 'package-key-fill:repo_deps_vulnerabilities'`)
	}
	del()
	t.Cleanup(del)
}

func relinkOwed(t *testing.T, store *PostgresStore, id string) int {
	t.Helper()
	var n int
	if err := store.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM aveloxis_ops.advisory_owed WHERE vuln_id = $1 AND kind = 'relink'`, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A finding is stored with the key of its package, computed from its purl
// (or, with no readable purl, from its ecosystem and name), so the ticker
// can find the repositories that hold a package.
func TestFindingIsStoredWithItsPackageKey(t *testing.T) {
	store := openTestStore(t)
	relinkCleanup(t, store)
	ctx := context.Background()
	repoID := seedFixture(t, store, "RLK-")
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{
		{VulnID: "RLK-PURL", PackageName: "Flask", PackagePurl: "pkg:pypi/flask@2.0.0", Ecosystem: "PyPI", Summary: "s"},
		{VulnID: "RLK-NOPURL", PackageName: "left-pad", PackagePurl: "", Ecosystem: "npm", Summary: "s"},
		{VulnID: "RLK-NOTHING", PackageName: "x", PackagePurl: "", Ecosystem: "", Summary: "s"},
	}); err != nil {
		t.Fatal(err)
	}
	key := func(id string) *string {
		var k *string
		if err := store.pool.QueryRow(ctx, `SELECT package_key FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id = $1`, id).Scan(&k); err != nil {
			t.Fatal(err)
		}
		return k
	}
	wantPurl, _, _ := pkgid.KeyOfPurl("pkg:pypi/flask@2.0.0")
	if k := key("RLK-PURL"); k == nil || *k != wantPurl {
		t.Errorf("a finding with a purl: key %v, want %q", k, wantPurl)
	}
	wantName, _ := pkgid.KeyOfOSVPackage("npm", "left-pad")
	if k := key("RLK-NOPURL"); k == nil || *k != wantName {
		t.Errorf("a finding with no purl: key %v, want %q from its ecosystem and name", k, wantName)
	}
	if k := key("RLK-NOTHING"); k != nil {
		t.Errorf("a finding that cannot be keyed: key %q, want NULL", *k)
	}

	// The fill gives a key to rows written before the column, passes over
	// the one that cannot be keyed, and ends.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET package_key = NULL WHERE vuln_id LIKE 'RLK-%'`)
	for i := 0; ; i++ {
		done, err := store.FillPackageKeysStep(ctx, PackageKeyFillFindings, 2)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			break
		}
		if i > 100000 {
			t.Fatal("the findings fill never ended")
		}
	}
	if k := key("RLK-PURL"); k == nil || *k != wantPurl {
		t.Errorf("after the fill: key %v, want %q", k, wantPurl)
	}
	if k := key("RLK-NOPURL"); k == nil || *k != wantName {
		t.Errorf("after the fill: key %v, want %q", k, wantName)
	}
	if k := key("RLK-NOTHING"); k != nil {
		t.Errorf("after the fill the unkeyable row has key %q", *k)
	}
	if done, err := store.PackageKeyFillsComplete(ctx); err != nil || !done {
		// The other two tables' fills are driven here too, so the answer
		// is about all three.
		for _, table := range PackageKeyFillTables {
			for {
				d, ferr := store.FillPackageKeysStep(ctx, table, 1000)
				if ferr != nil {
					t.Fatal(ferr)
				}
				if d {
					break
				}
			}
		}
		if done, err = store.PackageKeyFillsComplete(ctx); err != nil || !done {
			t.Errorf("every fill ran to its end and PackageKeyFillsComplete says %v, %v", done, err)
		}
	}
}

// relinkAdvisory is a fetched record affecting one npm package up to a
// fixed version.
func relinkAdvisory(id, modified, fixed string) model.AdvisoryRecord {
	r := advFull(id, "summary", modified)
	r.CVEID, r.Aliases = "", nil
	r.Affected = []model.AdvisoryAffected{{Ecosystem: "npm", Name: "rlk-pkg", PackageKey: "npm|rlk-pkg",
		RangesJSON: []byte(`[{"type":"SEMVER","events":[{"introduced":"0"},{"fixed":"` + fixed + `"}]}]`), VersionsJSON: []byte(`[]`)}}
	r.AffectedDigest = "digest-fixed-" + fixed
	return r
}

// What must be re-linked is recorded by the advisory write, whoever makes
// it (summary/70, 5.5): a row of kind relink when the packages or versions
// the advisory affects became known or changed, and none otherwise.
func TestAdvisoryWriteOwesAReLinkWhenWhatItAffectsChanged(t *testing.T) {
	store := openTestStore(t)
	relinkCleanup(t, store)
	ctx := context.Background()
	if err := store.SetAdvisoryRelink(ctx, true); err != nil {
		t.Fatal(err)
	}

	// Inserted as a fetched record: no holder has a finding for it yet.
	advUpsert(t, store, nil, relinkAdvisory("RLK-NEW", "2026-01-01T00:00:00Z", "1.2.0"))
	if n := relinkOwed(t, store, "RLK-NEW"); n != 1 {
		t.Errorf("a new advisory with affected packages owes %d re-links, want 1", n)
	}
	// The same record again (refused by the guard), then a newer record
	// that changes only its summary: nothing.
	advUpsert(t, store, nil, relinkAdvisory("RLK-NEW", "2026-01-01T00:00:00Z", "1.2.0"))
	reworded := relinkAdvisory("RLK-NEW", "2026-02-01T00:00:00Z", "1.2.0")
	reworded.Summary = "reworded"
	advUpsert(t, store, nil, reworded)
	if n := relinkOwed(t, store, "RLK-NEW"); n != 1 {
		t.Errorf("a reworded summary owes a re-link (%d rows, want still 1): OSV re-imports records in bulk", n)
	}
	// Changed ranges: owes.
	advUpsert(t, store, nil, relinkAdvisory("RLK-NEW", "2026-03-01T00:00:00Z", "1.3.0"))
	if n := relinkOwed(t, store, "RLK-NEW"); n != 2 {
		t.Errorf("changed ranges: %d re-link rows, want 2", n)
	}
	// Affected entries removed altogether (a correction): owes, so the
	// repositories that have a finding lose it.
	gone := relinkAdvisory("RLK-NEW", "2026-04-01T00:00:00Z", "1.3.0")
	gone.Affected, gone.AffectedDigest = nil, ""
	advUpsert(t, store, nil, gone)
	if n := relinkOwed(t, store, "RLK-NEW"); n != 3 {
		t.Errorf("affected entries removed: %d re-link rows, want 3", n)
	}

	// A stub owes nothing; filling it does.
	advUpsert(t, store, nil, model.AdvisoryRecord{VulnID: "RLK-STUB"})
	if n := relinkOwed(t, store, "RLK-STUB"); n != 0 {
		t.Errorf("a stub owes %d re-links, want 0: there are no ranges to find holders by", n)
	}
	advUpsert(t, store, nil, relinkAdvisory("RLK-STUB", "2026-01-01T00:00:00Z", "1.2.0"))
	if n := relinkOwed(t, store, "RLK-STUB"); n != 1 {
		t.Errorf("a stub filled: %d re-link rows, want 1", n)
	}

	// A seeded row filled owes nothing: its findings came from answers that
	// already applied those ranges.
	repoID := seedFixture(t, store, "RLK-SEED-")
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{
		{VulnID: "RLK-SEEDED", PackageName: "rlk-pkg", PackagePurl: "pkg:npm/rlk-pkg@1.0.0", Ecosystem: "npm", Severity: "HIGH", Summary: "s"}}); err != nil {
		t.Fatal(err)
	}
	if st := advRead(t, store, "RLK-SEEDED"); st.state != model.AdvisorySeeded {
		t.Fatalf("fixture: the finding writer's advisory is %q, want seeded", st.state)
	}
	advUpsert(t, store, nil, relinkAdvisory("RLK-SEEDED", "2026-01-01T00:00:00Z", "1.2.0"))
	if n := relinkOwed(t, store, "RLK-SEEDED"); n != 0 {
		t.Errorf("a seeded row filled owes %d re-links, want 0", n)
	}

	// A fetched record with no keyed entry (a distribution's advisory)
	// owes nothing when new.
	none := relinkAdvisory("RLK-NOKEY", "2026-01-01T00:00:00Z", "1.2.0")
	none.Affected, none.AffectedDigest = nil, ""
	advUpsert(t, store, nil, none)
	if n := relinkOwed(t, store, "RLK-NOKEY"); n != 0 {
		t.Errorf("a new advisory nothing can hold owes %d re-links, want 0", n)
	}

	// With re-linking off, no row is written at all: scans carry
	// everything, as before the ticker.
	if err := store.SetAdvisoryRelink(ctx, false); err != nil {
		t.Fatal(err)
	}
	advUpsert(t, store, nil, relinkAdvisory("RLK-OFF", "2026-01-01T00:00:00Z", "1.2.0"))
	if n := relinkOwed(t, store, "RLK-OFF"); n != 0 {
		t.Errorf("with re-linking off a new advisory owes %d re-links, want 0", n)
	}
}

// relinkRepo is a tracked repository for the holder tests.
func relinkRepo(t *testing.T, store *PostgresStore, name string, queued bool) int64 {
	t.Helper()
	ctx := context.Background()
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitHub,
		GitURL: "https://github.com/_avrelink/" + name, Owner: "_avrelink", Name: name})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		for _, stmt := range []string{
			`DELETE FROM aveloxis_ops.advisory_relink_pending WHERE repo_id = $1`,
			`DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`,
			`DELETE FROM aveloxis_data.repo_lockfile_packages WHERE repo_id = $1`,
			`DELETE FROM aveloxis_data.repo_deps_libyear WHERE repo_id = $1`,
			`DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1`,
			`DELETE FROM aveloxis_data.repos WHERE repo_id = $1`,
		} {
			cleanupExecRetry(c, store, stmt, repoID)
		}
	})
	if queued {
		if err := store.EnqueueRepo(ctx, repoID, 100); err != nil {
			t.Fatal(err)
		}
	}
	return repoID
}

// The repositories a changed advisory is re-linked for (summary/70, 5.5):
// those that already have a finding for it, and those that hold a package
// it affects, found through the stored package key on the inventory, the
// lockfile packages and the findings. Each with the package keys to
// re-link. Repositories that are gone or not in the collection queue are
// left out, as scheduled scans leave them out.
func TestRelinkHolders(t *testing.T) {
	store := openTestStore(t)
	relinkCleanup(t, store)
	ctx := context.Background()
	advUpsert(t, store, nil, relinkAdvisory("RLK-H", "2026-01-01T00:00:00Z", "1.2.0")) // affects npm|rlk-pkg

	byInventory := relinkRepo(t, store, "inventory", true)
	byLockfile := relinkRepo(t, store, "lockfile", true)
	byFinding := relinkRepo(t, store, "finding", true)
	gone := relinkRepo(t, store, "gone", true)
	untracked := relinkRepo(t, store, "untracked", false)
	bystander := relinkRepo(t, store, "bystander", true)
	inv := func(repoID int64, name, key string) {
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_deps_libyear (repo_id, name, package_manager, current_version, package_key)
			VALUES ($1, $2, 'npm', '1.0.0', $3)`, repoID, name, key)
	}
	inv(byInventory, "rlk-pkg", "npm|rlk-pkg")
	inv(gone, "rlk-pkg", "npm|rlk-pkg")
	inv(untracked, "rlk-pkg", "npm|rlk-pkg")
	inv(bystander, "something-else", "npm|something-else")
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_lockfile_packages (repo_id, ecosystem, package_name, resolved_version, lockfile_path, package_key)
		VALUES ($1, 'npm', 'rlk-pkg', '1.0.0', 'package-lock.json', 'npm|rlk-pkg')`, byLockfile)
	// A repository with a finding for the advisory at a package the
	// advisory no longer names: it is re-linked for that package, so a
	// correction reaches it.
	if err := store.InsertVulnerabilityBatch(ctx, byFinding, []*model.VulnerabilityRow{
		{VulnID: "RLK-H", PackageName: "rlk-old", PackagePurl: "pkg:npm/rlk-old@1.0.0", Ecosystem: "npm", Summary: "s"}}); err != nil {
		t.Fatal(err)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET repo_gone_at = NOW() WHERE repo_id = $1`, gone)

	got := map[int64][]string{}
	after := int64(0)
	pages := 0
	for {
		page, err := store.RelinkHolders(ctx, []string{"RLK-H"}, after, 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		pages++
		for _, h := range page {
			if h.RepoID <= after {
				t.Fatalf("holders are not in repository order: %d after %d", h.RepoID, after)
			}
			got[h.RepoID], after = h.Keys, h.RepoID
		}
	}
	if pages != 2 {
		t.Errorf("three holders in pages of two came in %d pages, want 2", pages)
	}
	want := map[int64][]string{byInventory: {"npm|rlk-pkg"}, byLockfile: {"npm|rlk-pkg"}, byFinding: {"npm|rlk-old"}}
	for id, keys := range want {
		if len(got[id]) != 1 || got[id][0] != keys[0] {
			t.Errorf("repository %d: keys %v, want %v", id, got[id], keys)
		}
	}
	for name, id := range map[string]int64{"gone": gone, "untracked": untracked, "bystander": bystander} {
		if _, in := got[id]; in {
			t.Errorf("the %s repository is among the holders", name)
		}
	}
}

// A repository whose re-link failed is kept for the same loop to retry,
// with a counter and a backoff, so one persistent failure neither blocks
// the others nor is retried on every pass.
func TestRelinkPendingBacksOff(t *testing.T) {
	store := openTestStore(t)
	relinkCleanup(t, store)
	ctx := context.Background()
	repoID := relinkRepo(t, store, "pending", true)
	due := func() []RelinkHolder {
		t.Helper()
		hs, err := store.DueRelinkPending(ctx, 100)
		if err != nil {
			t.Fatal(err)
		}
		var mine []RelinkHolder
		for _, h := range hs {
			if h.RepoID == repoID {
				mine = append(mine, h)
			}
		}
		return mine
	}
	if err := store.NoteRelinkFailure(ctx, repoID, []string{"npm|b", "npm|a"}, false); err != nil {
		t.Fatal(err)
	}
	if len(due()) != 0 {
		t.Error("a re-link that just failed is due at once")
	}
	age := func(d string) {
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.advisory_relink_pending SET retry_at = retry_at - $2::interval WHERE repo_id = $1`, repoID, d)
	}
	age("61 minutes")
	hs := due()
	if len(hs) != 1 || len(hs[0].Keys) != 2 || hs[0].Keys[0] != "npm|a" {
		t.Fatalf("an hour after one failure: %+v, want the repository with both keys, sorted", hs)
	}
	// A second failure of one key: four hours for that key.
	if err := store.NoteRelinkFailure(ctx, repoID, []string{"npm|a"}, false); err != nil {
		t.Fatal(err)
	}
	age("3 hours")
	if hs = due(); len(hs) != 1 || len(hs[0].Keys) != 1 || hs[0].Keys[0] != "npm|b" {
		t.Errorf("three hours after a second failure of one key: %+v, want only the other key due", hs)
	}
	if err := store.ClearRelinkPending(ctx, repoID, []string{"npm|b"}); err != nil {
		t.Fatal(err)
	}
	age("2 hours")
	if hs = due(); len(hs) != 1 || hs[0].Keys[0] != "npm|a" {
		t.Errorf("after the other key was cleared: %+v", hs)
	}
}

// Re-link work that is older than its bound is deleted: holders have been
// scanned since. Stamp rows are never aged out (the cache has no time
// limit, so a dropped stamp would leave a page stale for good).
func TestAgedRelinkWorkIsDeleted(t *testing.T) {
	store := openTestStore(t)
	relinkCleanup(t, store)
	ctx := context.Background()
	repoID := relinkRepo(t, store, "aged", true)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.advisory_owed (kind, vuln_id, created_at) VALUES
		('relink', 'RLK-OLD', NOW() - interval '3 days'), ('relink', 'RLK-YOUNG', NOW() - interval '1 day'),
		('stamp', 'RLK-OLD', NOW() - interval '300 days')`)
	if err := store.NoteRelinkFailure(ctx, repoID, []string{"npm|old", "npm|young"}, false); err != nil {
		t.Fatal(err)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.advisory_relink_pending SET created_at = NOW() - interval '3 days' WHERE repo_id = $1 AND package_key = 'npm|old'`, repoID)
	owed, pending, err := store.DeleteAgedRelinkWork(ctx, 48*time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if owed < 1 || pending < 1 {
		t.Errorf("deleted %d owed rows and %d pending rows, want at least one of each", owed, pending)
	}
	left := func(q string, args ...any) int {
		var n int
		if err := store.pool.QueryRow(ctx, q, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if n := left(`SELECT count(*) FROM aveloxis_ops.advisory_owed WHERE vuln_id = 'RLK-OLD' AND kind = 'relink'`); n != 0 {
		t.Error("an aged re-link row was kept")
	}
	if n := left(`SELECT count(*) FROM aveloxis_ops.advisory_owed WHERE vuln_id = 'RLK-YOUNG' AND kind = 'relink'`); n != 1 {
		t.Error("a re-link row younger than the bound was deleted")
	}
	if n := left(`SELECT count(*) FROM aveloxis_ops.advisory_owed WHERE vuln_id = 'RLK-OLD' AND kind = 'stamp'`); n != 1 {
		t.Error("a stamp row was aged out")
	}
	if n := left(`SELECT count(*) FROM aveloxis_ops.advisory_relink_pending WHERE repo_id = $1`, repoID); n != 1 {
		t.Errorf("%d pending rows left, want the young one", n)
	}
	// The take: re-link rows only, oldest first.
	rows, err := store.TakeOwedAdvisoryRelinks(ctx, 100, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, r := range rows {
		if r.VulnID == "RLK-OLD" {
			t.Error("the take returned a deleted or a stamp row")
		}
		found = found || r.VulnID == "RLK-YOUNG"
	}
	if !found {
		t.Error("the take did not return the owed re-link")
	}
}

// A pending row's age restarts when the failure is of a NEW change, and is
// kept when it is a failed retry (review round 1, B10).
func TestRelinkPendingAgeRestartsForANewChange(t *testing.T) {
	store := openTestStore(t)
	relinkCleanup(t, store)
	ctx := context.Background()
	repoID := relinkRepo(t, store, "pending-age", true)
	age := func() time.Duration {
		t.Helper()
		var seconds float64
		if err := store.pool.QueryRow(ctx, `SELECT EXTRACT(EPOCH FROM (NOW() - created_at)) FROM aveloxis_ops.advisory_relink_pending
			WHERE repo_id = $1 AND package_key = 'npm|a'`, repoID).Scan(&seconds); err != nil {
			t.Fatal(err)
		}
		return time.Duration(seconds * float64(time.Second))
	}
	old := func() {
		t.Helper()
		mustExecRetry(ctx, t, store, `UPDATE aveloxis_ops.advisory_relink_pending SET created_at = NOW() - interval '3 days' WHERE repo_id = $1`, repoID)
	}
	if err := store.NoteRelinkFailure(ctx, repoID, []string{"npm|a"}, true); err != nil {
		t.Fatal(err)
	}
	old()
	// A failed RETRY: the age stands (it is what lets the row age out).
	if err := store.NoteRelinkFailure(ctx, repoID, []string{"npm|a"}, false); err != nil {
		t.Fatal(err)
	}
	if got := age(); got < 71*time.Hour {
		t.Errorf("a failed retry left the row %v old, want its three days kept", got)
	}
	// A NEW change fails for the same repository and package: the row is
	// all that is left of it, and it starts its own age.
	if err := store.NoteRelinkFailure(ctx, repoID, []string{"npm|a"}, true); err != nil {
		t.Fatal(err)
	}
	if got := age(); got > time.Minute {
		t.Errorf("a new change's failure left the row %v old, want its age restarted", got)
	}
	var failures int
	if err := store.pool.QueryRow(ctx, `SELECT failures FROM aveloxis_ops.advisory_relink_pending WHERE repo_id = $1 AND package_key = 'npm|a'`, repoID).Scan(&failures); err != nil || failures != 3 {
		t.Errorf("failures %d (%v), want 3: the backoff counts every failure", failures, err)
	}
}

// The re-link pass's resume point, against the stored row (0.29.264;
// review round 1, B2): none at first; set and read back; moved; a batch's
// bound limits the owed rows a resumed pass takes; cleared.
func TestRelinkCursorIsStoredAndBoundsTheBatch(t *testing.T) {
	store := openTestStore(t)
	relinkCleanup(t, store)
	ctx := context.Background()
	clear := func() {
		cleanupExecRetry(context.Background(), store, `DELETE FROM aveloxis_ops.program_markers WHERE marker = $1`, relinkCursorMarker)
	}
	clear()
	t.Cleanup(clear)
	if _, _, _, ok, err := store.GetRelinkCursor(ctx); err != nil || ok {
		t.Fatalf("with no resume point: ok %v, err %v", ok, err)
	}
	if err := store.SetRelinkCursor(ctx, 40, 0, 3); err != nil {
		t.Fatal(err)
	}
	if err := store.SetRelinkCursor(ctx, 40, 17, 3); err != nil {
		t.Fatal(err)
	}
	bound, after, rows, ok, err := store.GetRelinkCursor(ctx)
	if err != nil || !ok || bound != 40 || after != 17 || rows != 3 {
		t.Fatalf("the resume point read back: bound %d, after %d, ok %v, err %v; want 40, 17", bound, after, ok, err)
	}
	// The bound keeps a resumed pass to its batch: rows owed since are
	// the next batch's.
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.advisory_owed (kind, vuln_id) VALUES ('relink', 'RLK-CUR-1'), ('relink', 'RLK-CUR-2'), ('relink', 'RLK-CUR-3')`)
	all, err := store.TakeOwedAdvisoryRelinks(ctx, 100, 0)
	if err != nil {
		t.Fatal(err)
	}
	var mine []OwedAdvisoryStamp
	for _, o := range all {
		if strings.HasPrefix(o.VulnID, "RLK-CUR-") {
			mine = append(mine, o)
		}
	}
	if len(mine) != 3 {
		t.Fatalf("%d of the three owed rows taken with no bound", len(mine))
	}
	through, err := store.TakeOwedAdvisoryRelinks(ctx, 100, mine[1].OwedID)
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range through {
		if o.OwedID > mine[1].OwedID {
			t.Errorf("a take bounded at owed row %d returned row %d (%s): a row owed after the batch was fixed", mine[1].OwedID, o.OwedID, o.VulnID)
		}
	}
	got := 0
	for _, o := range through {
		if strings.HasPrefix(o.VulnID, "RLK-CUR-") {
			got++
		}
	}
	if got != 2 {
		t.Errorf("the bounded take returned %d of this test's rows, want the first two", got)
	}
	if err := store.ClearRelinkCursor(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, _, ok, err := store.GetRelinkCursor(ctx); err != nil || ok {
		t.Errorf("after the clear: ok %v, err %v", ok, err)
	}
}
