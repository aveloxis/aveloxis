// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// The chains that introduce a transitive package (introduced_by) are
// served on a live finding only: not on a closed one (round 19) and not on
// an open one whose advisory was withdrawn (VS-1, round 1 of the chunk-2
// review: only ResolvedAt was checked, so a withdrawn finding was shown the
// path that "brought it in", implying an exposure the class denies).
func TestIntroducedByIsServedOnLiveTransitiveFindingsOnly(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	tag := fmt.Sprintf("_avchainw%d", time.Now().UnixNano())
	var repoID int64
	if err := store.Pool().QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_name, repo_owner, platform_id)
		VALUES ($1, 'chains', $2, 1) RETURNING repo_id`, "https://github.com/"+tag+"/chains", tag).Scan(&repoID); err != nil {
		t.Fatal(err)
	}
	live, withdrawn, closed := "CHW-LIVE"+tag, "CHW-WDRN"+tag, "CHW-CLSD"+tag
	t.Cleanup(func() {
		c := context.Background()
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, repoID)
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.advisories WHERE vuln_id = ANY($1)`, []string{live, withdrawn, closed})
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repo_lockfile_edges WHERE repo_id = $1`, repoID)
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repo_lockfile_packages WHERE repo_id = $1`, repoID)
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`, repoID)
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID)
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
	})

	// express (direct) -> qs (transitive).
	if err := store.ReplaceRepoLockfileSnapshot(ctx, repoID,
		[]*db.RepoLockfileInfo{{Ecosystem: "npm", LockfilePath: "package-lock.json", LockfileKind: "package-lock.json", EntryCount: 2, DirectCount: 1}},
		[]*model.RepoLockfilePackage{
			{Ecosystem: "npm", PackageName: "express", ResolvedVersion: "4.0.0", LockfilePath: "package-lock.json", Direct: true},
			{Ecosystem: "npm", PackageName: "qs", ResolvedVersion: "6.0.0", LockfilePath: "package-lock.json"},
		},
		[]*db.RepoLockfileEdge{{Ecosystem: "npm", LockfilePath: "package-lock.json", ParentName: "express", ParentVersion: "4.0.0", ChildName: "qs"}},
		nil); err != nil {
		t.Fatal(err)
	}
	var rows []*model.VulnerabilityRow
	for _, id := range []string{live, withdrawn, closed} {
		rows = append(rows, &model.VulnerabilityRow{VulnID: id, PackageName: "qs", PackagePurl: "pkg:npm/qs@6.0.0", Ecosystem: "npm",
			Source: "osv.dev", Summary: "s", DependencyKind: "transitive", VersionResolution: "locked"})
	}
	if err := store.InsertVulnerabilityBatch(ctx, repoID, rows); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Pool().Exec(ctx, `UPDATE aveloxis_data.advisories SET withdrawn_at = NOW() - interval '1 day' WHERE vuln_id = $1`, withdrawn); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Pool().Exec(ctx, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET resolved_at = NOW() WHERE repo_id = $1 AND vuln_id = $2`, repoID, closed); err != nil {
		t.Fatal(err)
	}

	s, err := NewWithOptions(store, logger, Options{ExemptCIDRs: DefaultExemptCIDRs, ResponseCacheBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/repos/"+strconv.FormatInt(repoID, 10)+"/vulnerabilities", nil)
	req.RemoteAddr = "127.0.0.1:50000"
	s.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("GET = %d %s", w.Code, w.Body.String())
	}
	var body struct {
		Vulnerabilities []struct {
			VulnID       string          `json:"vuln_id"`
			Class        string          `json:"class"`
			IntroducedBy json.RawMessage `json:"introduced_by"`
		} `json:"vulnerabilities"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	class := map[string]string{}
	for _, v := range body.Vulnerabilities {
		got[v.VulnID] = len(v.IntroducedBy) > 0 && string(v.IntroducedBy) != "null"
		class[v.VulnID] = v.Class
	}
	if len(got) != 3 {
		t.Fatalf("the answer lists %d findings, want 3: %s", len(got), w.Body.String())
	}
	if !got[live] {
		t.Errorf("the live transitive finding has no introduced_by (class %s): the fixture does not build a chain", class[live])
	}
	if got[withdrawn] {
		t.Errorf("the withdrawn finding (class %s) is served introduced_by: a withdrawn advisory is no exposure", class[withdrawn])
	}
	if got[closed] {
		t.Errorf("the closed finding (class %s) is served introduced_by", class[closed])
	}
}
