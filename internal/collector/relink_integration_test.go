// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A re-link end to end, against the real database and a stand-in for OSV
// (summary/70, 5.5). A repository holds two packages. An advisory for one
// of them is new, another was dropped. The re-link of that package writes
// the new finding and closes the dropped one, and touches nothing of the
// other package, whose finding the stand-in no longer reports either. It
// is not a scan: no scan mark and no coverage record. A second re-link
// finds everything unchanged and writes nothing: the last-seen time and
// the cache state stay, and only the time of the last decision moves.
func TestReLinkRepositoryEndToEnd(t *testing.T) {
	f, logger := scanFixture(t, "relink")
	ctx := context.Background()
	if err := f.store.ReplaceRepoLibyear(ctx, f.repoID, []*model.LibyearRow{
		{Name: "express", PackageManager: "npm", CurrentVersion: "4.0.0", Requirement: "4.0.0", Purl: "pkg:npm/express@4.0.0", Type: "runtime"},
		{Name: "left-pad", PackageManager: "npm", CurrentVersion: "1.0.0", Requirement: "1.0.0", Purl: "pkg:npm/left-pad@1.0.0", Type: "runtime"},
	}, nil, model.InventoryCoverage{}); err != nil {
		t.Fatal(err)
	}
	if err := f.store.InsertVulnerabilityBatch(ctx, f.repoID, []*model.VulnerabilityRow{
		{VulnID: "GHSA-rl-dropped", PackageName: "express", PackagePurl: "pkg:npm/express@4.0.0", Ecosystem: "npm", Source: "osv.dev", DependencyKind: "direct", VersionResolution: "exact"},
		{VulnID: "GHSA-rl-other", PackageName: "left-pad", PackagePurl: "pkg:npm/left-pad@1.0.0", Ecosystem: "npm", Source: "osv.dev", DependencyKind: "direct", VersionResolution: "exact"},
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = f.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'GHSA-rl-%'`)
	})
	osv := &osvPaged{pages: map[string][][]string{"pkg:npm/express@4.0.0": {{"GHSA-rl-new"}}}}
	osv.serve(t)

	scope := map[string]bool{"npm|express": true}
	res, err := RelinkRepository(ctx, f.store, f.repoID, logger, nil, true, scope)
	if err != nil {
		t.Fatal(err)
	}
	if res.VulnsWritten != 1 || res.VulnsResolved != 1 {
		t.Errorf("the re-link wrote %d and closed %d, want 1 and 1", res.VulnsWritten, res.VulnsResolved)
	}
	for _, reqs := range osv.requests {
		for _, q := range reqs {
			if q != "pkg:npm/express@4.0.0@0" {
				t.Errorf("OSV was asked about %s: a re-link asks about its packages alone", q)
			}
		}
	}
	open := map[string]bool{}
	rows, err := f.store.Pool().Query(ctx, `SELECT vuln_id, resolved_at IS NULL FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, f.repoID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		var isOpen bool
		if err := rows.Scan(&id, &isOpen); err != nil {
			t.Fatal(err)
		}
		open[id] = isOpen
	}
	rows.Close()
	if !open["GHSA-rl-new"] {
		t.Error("the new advisory's finding was not written")
	}
	if open["GHSA-rl-dropped"] {
		t.Error("the finding the answer for its package omits stayed open")
	}
	if !open["GHSA-rl-other"] {
		t.Error("a finding of a package outside the scope was closed")
	}
	var scanned *time.Time
	var covRows int
	if err := f.store.Pool().QueryRow(ctx, `SELECT vuln_scan_last_run, (SELECT count(*) FROM aveloxis_data.repo_dependency_coverage c WHERE c.repo_id = r.repo_id AND c.last_scan_attempt_at IS NOT NULL)
		FROM aveloxis_data.repos r WHERE repo_id = $1`, f.repoID).Scan(&scanned, &covRows); err != nil {
		t.Fatal(err)
	}
	if scanned != nil || covRows != 0 {
		t.Errorf("after a re-link: scan mark %v, coverage rows with a scan time %d; a re-link is not a scan", scanned, covRows)
	}

	// Again, with nothing changed.
	type state struct {
		lastSeen, changed time.Time
		decided           *time.Time
	}
	read := func() state {
		var s state
		if err := f.store.Pool().QueryRow(ctx, `SELECT v.last_seen_at, r.data_changed_at, v.decided_asked_at
			FROM aveloxis_data.repo_deps_vulnerabilities v JOIN aveloxis_data.repos r ON r.repo_id = v.repo_id
			WHERE v.repo_id = $1 AND v.vuln_id = 'GHSA-rl-new'`, f.repoID).Scan(&s.lastSeen, &s.changed, &s.decided); err != nil {
			t.Fatal(err)
		}
		return s
	}
	before := read()
	time.Sleep(20 * time.Millisecond)
	res, err = RelinkRepository(ctx, f.store, f.repoID, logger, nil, true, scope)
	if err != nil {
		t.Fatal(err)
	}
	after := read()
	if res.VulnsWritten != 0 || res.VulnsConfirmed != 1 || res.VulnsResolved != 0 {
		t.Errorf("the second re-link: written %d, confirmed %d, closed %d; want 0, 1, 0", res.VulnsWritten, res.VulnsConfirmed, res.VulnsResolved)
	}
	if !after.lastSeen.Equal(before.lastSeen) {
		t.Error("a confirmation moved last_seen_at, which is in the cached answer")
	}
	if !after.changed.Equal(before.changed) {
		t.Error("a re-link that changed no finding stamped the repository's cache state")
	}
	if before.decided == nil || after.decided == nil || !after.decided.After(*before.decided) {
		t.Errorf("the confirmation did not move decided_asked_at (%v then %v)", before.decided, after.decided)
	}

	// A repository that holds no package of the scope is left alone.
	res, err = RelinkRepository(ctx, f.store, f.repoID, logger, nil, true, map[string]bool{"npm|not-held": true})
	if err != nil || res.VulnsWritten != 0 || res.VulnsResolved != 0 {
		t.Errorf("a scope the repository does not hold: %+v, %v", res, err)
	}
	if n := len(osv.requests); n != 2 {
		t.Errorf("OSV was asked %d times in all, want 2: nothing is asked for a scope the repository does not hold", n)
	}
}

// The re-link keeps a finding the scan keeps (review round 1, B1, the
// reviewer's scenario against the database): `foo` is declared with no purl
// (a git dependency), a lockfile makes `foo@2.0.0` a target, and an old
// finding at `foo@1.0.0` is open from when foo was a registry dependency.
// The re-link of foo asks about 2.0.0 and gets no advisory; the old finding
// is not under any question that was asked ("we did not ask" is not
// "fixed", v0.28.8), so it stays open, as the scan leaves it.
func TestReLinkKeepsAFindingOfAPurllessDeclaration(t *testing.T) {
	f, logger := scanFixture(t, "relink-blank")
	ctx := context.Background()
	if err := f.store.ReplaceRepoLibyear(ctx, f.repoID, []*model.LibyearRow{
		{Name: "foo", PackageManager: "npm", Requirement: "git+https://example.com/foo.git", Type: "runtime"},
	}, nil, model.InventoryCoverage{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cctx := context.Background()
		for _, q := range []string{
			`DELETE FROM aveloxis_data.repo_lockfile_packages WHERE repo_id = $1`,
			`DELETE FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`,
		} {
			if _, err := f.store.Pool().Exec(cctx, q, f.repoID); err != nil {
				t.Logf("cleanup %q: %v", q, err)
			}
		}
	})
	if err := f.store.ReplaceRepoLockfileSnapshot(ctx, f.repoID, nil, []*model.RepoLockfilePackage{
		{Ecosystem: "npm", PackageName: "foo", ResolvedVersion: "2.0.0", LockfilePath: "package-lock.json"},
	}, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := f.store.InsertVulnerabilityBatch(ctx, f.repoID, []*model.VulnerabilityRow{
		{VulnID: "GHSA-b1-old", PackageName: "foo", PackagePurl: "pkg:npm/foo@1.0.0", Ecosystem: "npm", Source: "osv.dev", DependencyKind: "direct", VersionResolution: "exact"},
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = f.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'GHSA-b1-%'`)
	})
	osv := &osvPaged{pages: map[string][][]string{}}
	osv.serve(t)

	res, err := RelinkRepository(ctx, f.store, f.repoID, logger, nil, true, map[string]bool{"npm|foo": true})
	if err != nil {
		t.Fatal(err)
	}
	asked := 0
	for _, reqs := range osv.requests {
		for _, q := range reqs {
			asked++
			if q != "pkg:npm/foo@2.0.0@0" {
				t.Errorf("OSV was asked about %s; the one target in scope is foo@2.0.0 from the lockfile", q)
			}
		}
	}
	if asked != 1 {
		t.Fatalf("premise: OSV was asked %d questions, want the lockfile target alone", asked)
	}
	if res.VulnsResolved != 0 {
		t.Errorf("the re-link closed %d findings, want 0", res.VulnsResolved)
	}
	var open bool
	if err := f.store.Pool().QueryRow(ctx, `SELECT resolved_at IS NULL FROM aveloxis_data.repo_deps_vulnerabilities
		WHERE repo_id = $1 AND vuln_id = 'GHSA-b1-old'`, f.repoID).Scan(&open); err != nil {
		t.Fatal(err)
	}
	if !open {
		t.Error("the re-link closed the old finding of a purl-less declaration; the scan keeps it open")
	}
}

// One re-link pass asks each question once (review round 1, B2): two
// repositories hold express@4.0.0, and one pass (WithRelinkPass, the
// scheduler's shared cache) re-links both through the real fetch path. OSV
// is asked the query once and the new advisory's detail once; the second
// repository is answered by what the pass itself fetched.
func TestOneRelinkPassAsksOSVOncePerPackage(t *testing.T) {
	a, logger := scanFixture(t, "relink-pass-a")
	b, _ := scanFixture(t, "relink-pass-b")
	ctx := context.Background()
	for _, f := range []*wholeReplaceFixture{a, b} {
		if err := f.store.ReplaceRepoLibyear(ctx, f.repoID, []*model.LibyearRow{
			{Name: "express", PackageManager: "npm", CurrentVersion: "4.0.0", Requirement: "4.0.0", Purl: "pkg:npm/express@4.0.0", Type: "runtime"},
		}, nil, model.InventoryCoverage{}); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() {
		_, _ = a.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'GHSA-b2-%'`)
	})
	var mu sync.Mutex
	var queries []string
	details := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if id, ok := strings.CutPrefix(r.URL.Path, "/v1/vulns/"); ok {
			details++
			_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "modified": "2026-11-01T00:00:00Z", "summary": "b2"})
			return
		}
		var req osvBatchRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode: %v", err)
		}
		results := make([]map[string]any, 0, len(req.Queries))
		for _, q := range req.Queries {
			queries = append(queries, q.Package.Purl)
			results = append(results, map[string]any{"vulns": []map[string]string{{"id": "GHSA-b2-new"}}})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	}))
	t.Cleanup(srv.Close)
	oldBatch, oldVulns := osvBatchURL, osvVulnURLBase
	osvBatchURL, osvVulnURLBase = srv.URL+"/v1/querybatch", srv.URL+"/v1/vulns/"
	t.Cleanup(func() { osvBatchURL, osvVulnURLBase = oldBatch, oldVulns })

	cache := NewOSVCache()
	// The pass starts at a database time, as the re-linker reads it after
	// its take: entries are judged by their asked time, read from the same
	// clock (Copilot's review of PR #264).
	started, err := a.store.DatabaseNow(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pass := WithRelinkPass(ctx, started)
	scope := map[string]bool{"npm|express": true}
	for _, f := range []*wholeReplaceFixture{a, b} {
		res, err := RelinkRepository(pass, f.store, f.repoID, logger, cache, true, scope)
		if err != nil {
			t.Fatal(err)
		}
		if res.VulnsWritten != 1 {
			t.Errorf("repository %d: the re-link wrote %d findings, want the new advisory's one", f.repoID, res.VulnsWritten)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(queries) != 1 || queries[0] != "pkg:npm/express@4.0.0" {
		t.Errorf("OSV was asked %v over the pass, want express@4.0.0 once: the second holder is answered by the pass", queries)
	}
	if details != 1 {
		t.Errorf("the new advisory's detail was fetched %d times over the pass, want once", details)
	}
}
