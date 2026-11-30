// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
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
