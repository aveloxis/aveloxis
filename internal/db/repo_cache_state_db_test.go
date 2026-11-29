// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/testdb"
)

// TestRepoCacheStates — v0.29.73: the state the API's repository-page cache
// is validated against. Every writer the repository page can observe moves
// it: the queue row (claim, CompleteJob, re-queue), the decoupled scancode
// worker's stamp and the vulnerability scan's stamp. A repository with no
// queue row still has a state (it exists); an unknown id is absent, never a
// zero state another id could share.
func TestRepoCacheStates(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testMigrate(ctx, t, store)
	var a, b int64
	for i, id := range []*int64{&a, &b} {
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_name, repo_owner, platform_id)
			VALUES ($1, 'r', '_avrcs', 1) RETURNING repo_id`, "https://github.com/_avrcs/r"+string(rune('a'+i))).Scan(id); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = store.pool.Exec(context.Background(), `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id IN ($1, $2)`, a, b)
		_, _ = store.pool.Exec(context.Background(), `DELETE FROM aveloxis_data.repos WHERE repo_id IN ($1, $2)`, a, b)
	})
	if _, err := store.pool.Exec(ctx, `INSERT INTO aveloxis_ops.collection_queue (repo_id, last_collected) VALUES ($1, '2026-09-01T00:00:00Z')`, a); err != nil {
		t.Fatal(err)
	}
	const missing = int64(-1)
	read := func() map[int64]RepoCacheState {
		t.Helper()
		m, err := store.RepoCacheStates(ctx, []int64{a, b, missing})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	s0 := read()
	if _, ok := s0[missing]; ok {
		t.Error("an unknown repository id must be absent from the map")
	}
	if _, ok := s0[b]; !ok {
		t.Error("a repository without a queue row must still have a state")
	}
	if s0[a].Collecting {
		t.Error("a queued repository is not collecting")
	}
	if s0[a].Fingerprint() == s0[b].Fingerprint() {
		t.Error("two repositories with different queue rows must not share a fingerprint")
	}

	step := func(name, sql string, id int64, wantCollecting bool) {
		t.Helper()
		before := read()[id].Fingerprint()
		if _, err := store.pool.Exec(ctx, sql, id); err != nil {
			t.Fatal(err)
		}
		after := read()[id]
		if after.Fingerprint() == before {
			t.Errorf("%s must change the fingerprint", name)
		}
		if after.Collecting != wantCollecting {
			t.Errorf("%s: Collecting = %t, want %t", name, after.Collecting, wantCollecting)
		}
	}
	step("a claim (status collecting, updated_at stamped)",
		`UPDATE aveloxis_ops.collection_queue SET status = 'collecting', updated_at = NOW() WHERE repo_id = $1`, a, true)
	step("a completed job (status queued, last_collected advanced)",
		`UPDATE aveloxis_ops.collection_queue SET status = 'queued', last_collected = NOW(), updated_at = NOW() WHERE repo_id = $1`, a, false)
	step("a scancode run", `UPDATE aveloxis_data.repos SET scancode_last_run = NOW() WHERE repo_id = $1`, a, false)
	step("a vulnerability scan", `UPDATE aveloxis_data.repos SET vuln_scan_last_run = NOW() WHERE repo_id = $1`, a, false)

	// A heartbeat stamps only locked_at; the fingerprint must not churn.
	before := read()[a].Fingerprint()
	if _, err := store.pool.Exec(ctx, `UPDATE aveloxis_ops.collection_queue SET locked_at = NOW() WHERE repo_id = $1`, a); err != nil {
		t.Fatal(err)
	}
	if read()[a].Fingerprint() != before {
		t.Error("a heartbeat (locked_at only) must not change the fingerprint")
	}

	if m, err := store.RepoCacheStates(ctx, nil); err != nil || len(m) != 0 {
		t.Errorf("no ids: got %v, %v; want an empty map", m, err)
	}
}

// TestRepoCacheStateSeesWritersOutsideTheJob — review round 1, finding 2:
// `aveloxis run-scorecard` (ReplaceScorecard) and `heal-vulnerabilities
// --rescore-only` (UpdateCVSSScoreForVector) rewrite what the repository page
// shows outside any collection job. The writers themselves stamp the queue
// row (SR-18: the owning layer enforces, so every caller is covered); a
// rescore that changes nothing stamps nothing.
func TestRepoCacheStateSeesWritersOutsideTheJob(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testMigrate(ctx, t, store)
	var a, other int64
	for i, id := range []*int64{&a, &other} {
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_name, repo_owner, platform_id)
			VALUES ($1, 'r', '_avrcsw', 1) RETURNING repo_id`, "https://github.com/_avrcsw/r"+string(rune('a'+i))).Scan(id); err != nil {
			t.Fatal(err)
		}
		if _, err := store.pool.Exec(ctx, `INSERT INTO aveloxis_ops.collection_queue (repo_id, last_collected, updated_at)
			VALUES ($1, '2026-09-01T00:00:00Z', '2026-09-01T00:00:00Z')`, *id); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repo_deps_scorecard WHERE repo_id IN ($1, $2)`, a, other)
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repo_deps_scorecard_history WHERE repo_id IN ($1, $2)`, a, other)
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id IN ($1, $2)`, a, other)
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_ops.collection_queue WHERE repo_id IN ($1, $2)`, a, other)
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repos WHERE repo_id IN ($1, $2)`, a, other)
	})
	fp := func(id int64) string {
		t.Helper()
		m, err := store.RepoCacheStates(ctx, []int64{id})
		if err != nil {
			t.Fatal(err)
		}
		return m[id].Fingerprint()
	}

	before, otherBefore := fp(a), fp(other)
	if _, err := store.ReplaceScorecard(ctx, a, "remote", []ScorecardRow{{Name: "Code-Review", Score: "8"}},
		func(string, bool) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if fp(a) == before {
		t.Error("a scorecard written outside the collection job must change the repository's cache state")
	}
	if fp(other) != otherBefore {
		t.Error("another repository's scorecard state must not move")
	}

	const vector = "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H"
	if _, err := store.pool.Exec(ctx, testdb.WithSeededAdvisories(`INSERT INTO aveloxis_data.repo_deps_vulnerabilities (repo_id, vuln_id, package_name, cvss_vector, cvss_score)
		VALUES ($1, 'GHSA-avrcsw', 'pkg', $2, 0)`), a, vector); err != nil {
		t.Fatal(err)
	}
	// 0.29.239: the rescore writes the advisory store and OWES the stamp;
	// the settler pays it. settle is the settler's pass over this test's
	// advisories, through the store functions the loop uses.
	settle := func(vulnIDs ...string) {
		t.Helper()
		var owed []int64
		rows, err := store.pool.Query(ctx, `SELECT owed_id FROM aveloxis_ops.advisory_owed WHERE kind = 'stamp' AND vuln_id = ANY($1::text[])`, vulnIDs)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			owed = append(owed, id)
		}
		rows.Close()
		if len(owed) == 0 {
			return // nothing owed: nothing is stamped
		}
		holders, err := store.AdvisoryHolderRepos(ctx, vulnIDs, 0, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.StampRepoCacheStates(ctx, holders); err != nil {
			t.Fatal(err)
		}
		if err := store.DeleteOwedAdvisoryRows(ctx, owed); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE 'GHSA-avrcsw%'`)
	})
	before, otherBefore = fp(a), fp(other)
	n, err := store.UpdateCVSSScoreForVector(ctx, vector, 9.8)
	if err != nil || n < 1 {
		t.Fatalf("rescore: %d rows, %v", n, err)
	}
	if fp(a) != before {
		t.Error("a CVSS rescore stamped the repository itself; since 0.29.239 it owes the stamp and the settler pays it")
	}
	settle("GHSA-avrcsw")
	if fp(a) == before {
		t.Error("a CVSS rescore of a repository's advisory, once settled, must change its cache state")
	}
	if fp(other) != otherBefore {
		t.Error("a repository without the rescored vector must not move")
	}
	// PR #226 review: a repository without a queue row — a gone repository,
	// dequeued with its data kept — must move too: the stamp lives on its
	// repos row, which always exists.
	var gone int64
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_name, repo_owner, platform_id)
		VALUES ('https://github.com/_avrcsw/gone', 'gone', '_avrcsw', 1) RETURNING repo_id`).Scan(&gone); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, gone)
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, gone)
	})
	const goneVector = "CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:N/A:N"
	if _, err := store.pool.Exec(ctx, testdb.WithSeededAdvisories(`INSERT INTO aveloxis_data.repo_deps_vulnerabilities (repo_id, vuln_id, package_name, cvss_vector, cvss_score)
		VALUES ($1, 'GHSA-avrcsw-gone', 'pkg', $2, 0)`), gone, goneVector); err != nil {
		t.Fatal(err)
	}
	goneBefore := fp(gone)
	if n, err := store.UpdateCVSSScoreForVector(ctx, goneVector, 7.5); err != nil || n != 1 {
		t.Fatalf("rescore of the gone repository: %d rows, %v", n, err)
	}
	settle("GHSA-avrcsw-gone")
	if fp(gone) == goneBefore {
		t.Error("a rescore of a repository with no queue row (gone, data kept), once settled, must change its cache state")
	}

	before = fp(a)
	if n, err := store.UpdateCVSSScoreForVector(ctx, vector, 9.8); err != nil || n != 0 {
		t.Fatalf("an unchanged rescore: %d rows, %v", n, err)
	}
	settle("GHSA-avrcsw", "GHSA-avrcsw-gone")
	if fp(a) != before {
		t.Error("a rescore that changes nothing must not move the cache state")
	}
}

// PR #226 review 5402109493: the data writers outside a collection job —
// the decoupled scancode worker's snapshot and a vulnerability scan's
// inserts and resolutions (heal-vulnerabilities) — move the cache state in
// the SAME transaction as the data, through data_changed_at. Their own
// completion stamps (scancode_last_run via MarkScancodeComplete,
// vuln_scan_last_run via SetVulnScanLastRun) are separate statements that
// can fail after the data committed, leaving it under the old fingerprint.
func TestRepoCacheStateMovesWithTheDataWrite(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testMigrate(ctx, t, store)
	var id int64
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_name, repo_owner, platform_id)
		VALUES ('https://github.com/_avrcsdata/r', 'r', '_avrcsdata', 1) RETURNING repo_id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_scan.scancode_file_results WHERE repo_id = $1`, id)
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_scan.scancode_scans WHERE repo_id = $1`, id)
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, id)
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, id)
	})
	fp := func() string {
		t.Helper()
		m, err := store.RepoCacheStates(ctx, []int64{id})
		if err != nil {
			t.Fatal(err)
		}
		return m[id].Fingerprint()
	}
	moves := func(name string, write func() error) {
		t.Helper()
		before := fp()
		if err := write(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if fp() == before {
			t.Errorf("%s must move the cache state by itself, before any completion stamp", name)
		}
	}
	moves("a scancode snapshot", func() error {
		_, err := store.ReplaceScancodeSnapshot(ctx, id, ScancodeScanMeta{Version: "32.0.0", FilesScanned: 1},
			[]*ScancodeFileRow{{Path: "LICENSE", DetectedLicenseExpressionSPDX: "MIT"}})
		return err
	})
	row := &model.VulnerabilityRow{VulnID: "GHSA-avrcsdata", PackageName: "flask", PackagePurl: "pkg:pypi/flask@2.0.0",
		Severity: "HIGH", Source: "osv.dev"}
	moves("a vulnerability insert", func() error { return store.InsertVulnerabilityBatch(ctx, id, []*model.VulnerabilityRow{row}) })
	moves("a vulnerability resolution", func() error {
		n, err := store.MarkStaleVulnerabilitiesResolved(ctx, id, nil, nil, false, nil, model.DecisionGuard{})
		if err == nil && n != 1 {
			t.Errorf("resolved %d rows, want 1", n)
		}
		return err
	})
	before := fp()
	if n, err := store.MarkStaleVulnerabilitiesResolved(ctx, id, nil, nil, false, nil, model.DecisionGuard{}); err != nil || n != 0 {
		t.Fatalf("a resolution with nothing to resolve: %d, %v", n, err)
	}
	if fp() != before {
		t.Error("a resolution that changes nothing must not move the cache state")
	}
}

// PR #226 review 5403078495: the single-row InsertVulnerability writes the
// same rows the repository page shows, so it moves the cache state too (it
// delegates to the stamped batch writer: one upsert spelling, SR-17).
func TestSingleVulnerabilityInsertMovesTheCacheState(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testMigrate(ctx, t, store)
	var id int64
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_name, repo_owner, platform_id)
		VALUES ('https://github.com/_avrcsone/r', 'r', '_avrcsone', 1) RETURNING repo_id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, id)
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, id)
	})
	fp := func() string {
		m, err := store.RepoCacheStates(ctx, []int64{id})
		if err != nil {
			t.Fatal(err)
		}
		return m[id].Fingerprint()
	}
	before := fp()
	if err := store.InsertVulnerability(ctx, id, &model.VulnerabilityRow{VulnID: "GHSA-avrcsone", PackageName: "p",
		PackagePurl: "pkg:npm/p@1.0.0", Severity: "HIGH", Source: "osv.dev"}); err != nil {
		t.Fatal(err)
	}
	if fp() == before {
		t.Error("a single-row vulnerability insert must move the cache state")
	}
}

// StampReposChangedOutsideJob is the stamp for a whole run that writes outside the
// queue (the one-shot `aveloxis collect`): it moves the cache state of that
// repository only.
func TestStampReposChangedOutsideJobMovesOnlyItsRepositories(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testMigrate(ctx, t, store)
	var a, b int64
	for i, id := range []*int64{&a, &b} {
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_name, repo_owner, platform_id)
			VALUES ($1, 'r', '_avstamp', 1) RETURNING repo_id`, "https://github.com/_avstamp/r"+string(rune('a'+i))).Scan(id); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = store.pool.Exec(context.Background(), `DELETE FROM aveloxis_data.repos WHERE repo_id IN ($1, $2)`, a, b)
	})
	states := func() map[int64]RepoCacheState {
		m, err := store.RepoCacheStates(ctx, []int64{a, b})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	before := states()
	if err := store.StampReposChangedOutsideJob(ctx, []int64{a}); err != nil {
		t.Fatal(err)
	}
	after := states()
	if after[a].Fingerprint() == before[a].Fingerprint() {
		t.Error("the stamped repository's cache state must move")
	}
	if after[b].Fingerprint() != before[b].Fingerprint() {
		t.Error("another repository must not move")
	}
}

// PR #226 review 5404268512: the SBOM names the repository (repo_name,
// repo_owner, repo_git), so a rename must move the cache state — through
// both rename writers, whatever the queue does afterwards (a failed
// follow-up enqueue, a repository with no queue row). The identity is part
// of the state itself, so a future rename writer is covered without a stamp.
func TestRepoRenameMovesTheCacheState(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testMigrate(ctx, t, store)
	var id int64
	if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_name, repo_owner, platform_id)
		VALUES ('https://github.com/_avren/old', 'old', '_avren', 1) RETURNING repo_id`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = store.pool.Exec(context.Background(), `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, id)
	})
	fp := func() string {
		t.Helper()
		m, err := store.RepoCacheStates(ctx, []int64{id})
		if err != nil {
			t.Fatal(err)
		}
		return m[id].Fingerprint()
	}
	f0 := fp()
	if err := store.UpdateRepoURL(ctx, id, "https://github.com/_avren/new"); err != nil {
		t.Fatal(err)
	}
	f1 := fp()
	if f1 == f0 {
		t.Error("UpdateRepoURL renamed the repository but the cache state did not move: the old SBOM stays valid")
	}
	if err := store.UpdateRepoURLs(ctx, id, "https://github.com/_avren/new", "https://github.com/_avren2/new"); err != nil {
		t.Fatal(err)
	}
	if fp() == f1 {
		t.Error("UpdateRepoURLs renamed the repository but the cache state did not move")
	}
}

// Whole-branch review: the SBOM's license comes from the latest repo_info
// row, and the staged processor writes it outside any job too
// (heal-messages, heal-collection-gaps, the leftover drain) — so both
// repo_info writers move the cache state themselves.
func TestRepoInfoWritersMoveTheCacheState(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testMigrate(ctx, t, store)
	var id, other int64
	for _, c := range []struct {
		dst  *int64
		name string
	}{{&id, "r"}, {&other, "bystander"}} {
		if err := store.pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_name, repo_owner, platform_id)
			VALUES ('https://github.com/_avrinfo/'||$1, $1, '_avrinfo', 1) RETURNING repo_id`, c.name).Scan(c.dst); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		bg := context.Background()
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repo_info_history WHERE repo_id = $1`, id)
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repo_info WHERE repo_id = $1`, id)
		_, _ = store.pool.Exec(bg, `DELETE FROM aveloxis_data.repos WHERE repo_id IN ($1, $2)`, id, other)
	})
	changedOf := func(repo int64) time.Time {
		t.Helper()
		m, err := store.RepoCacheStates(ctx, []int64{repo})
		if err != nil {
			t.Fatal(err)
		}
		return m[repo].DataChangedAt
	}
	changed := func() time.Time { return changedOf(id) }
	bystander := changedOf(other)
	before := changed()
	if err := store.InsertRepoInfo(ctx, &model.RepoInfo{RepoID: id, License: "MIT"}); err != nil {
		t.Fatal(err)
	}
	afterInsert := changed()
	if !afterInsert.After(before) {
		t.Errorf("InsertRepoInfo must stamp data_changed_at: before %v after %v", before, afterInsert)
	}
	if err := store.RotateRepoInfoToHistory(ctx, id); err != nil {
		t.Fatal(err)
	}
	if after := changed(); !after.After(afterInsert) {
		t.Errorf("RotateRepoInfoToHistory must stamp data_changed_at: before %v after %v", afterInsert, after)
	}
	// Only that repository: a stamp that reached every row would drop every
	// cached page of the fleet on each collection.
	if got := changedOf(other); !got.Equal(bystander) {
		t.Errorf("another repository must not move: %v -> %v", bystander, got)
	}
}
