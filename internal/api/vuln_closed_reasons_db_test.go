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
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// The two own-package reasons from the stored rows to the answer a client
// reads, over HTTP: each closed finding's closed_reason, the counts, and
// the time-to-close object's by_reason.
func TestTheVulnerabilitiesAnswerCarriesTheOwnPackageReasons(t *testing.T) {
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
	tag := fmt.Sprintf("_avownapi%d", time.Now().UnixNano())
	var repoID int64
	if err := store.Pool().QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_name, repo_owner, platform_id)
		VALUES ($1, 'modules', $2, 1) RETURNING repo_id`, "https://github.com/"+tag+"/modules", tag).Scan(&repoID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, repoID)
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID)
		_, _ = store.Pool().Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
	})
	id := func(what string) string { return "GHSA-" + tag + "-" + what }
	row := func(what, purl, kind string) *model.VulnerabilityRow {
		return &model.VulnerabilityRow{VulnID: id(what), PackageName: what, PackagePurl: purl, Ecosystem: "maven", Severity: "HIGH",
			Source: "osv.dev", VersionResolution: "exact", DependencyKind: kind}
	}
	rows := []*model.VulnerabilityRow{
		row("left-out", "pkg:maven/org.example/service@1.0", "direct"),
		row("left-out-too", "pkg:maven/org.example/common@1.0", "transitive"),
		row("was-own", "pkg:maven/org.example/plugin", "self"),
		row("fixed", "pkg:maven/org.example/lib@1.0", "direct"),
		row("still-open", "pkg:maven/org.example/kept@1.0", "direct"),
	}
	if err := store.InsertVulnerabilityBatch(ctx, repoID, rows); err != nil {
		t.Fatal(err)
	}
	key := func(v *model.VulnerabilityRow) string { return v.VulnID + "|" + v.PackagePurl }
	lock, err := store.HoldRepositoryLinkLock(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	n, err := store.MarkStaleVulnerabilitiesResolved(ctx, lock, repoID, []string{key(rows[4])}, nil, false, map[string]string{
		key(rows[0]): model.ClosedExcludedAsOwn, key(rows[1]): model.ClosedExcludedAsOwn, key(rows[2]): model.ClosedNoLongerOwn,
	}, model.DecisionGuard{})
	lock.Release()
	if err != nil || n != 4 {
		t.Fatalf("closed %d, err %v; want 4", n, err)
	}
	// The coverage record gives the answer its time-to-close object.
	if err := store.RecordScanCoverage(ctx, repoID, model.ScanCoverage{Outcome: model.ScanSent, FirstScan: true}); err != nil {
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
		t.Fatalf("GET the vulnerabilities = %d %s", w.Code, w.Body.String())
	}
	var got struct {
		Vulnerabilities []struct {
			VulnID       string  `json:"vuln_id"`
			Class        string  `json:"class"`
			ClosedReason *string `json:"closed_reason"`
		} `json:"vulnerabilities"`
		Counts      map[string]int `json:"counts"`
		TimeToClose *struct {
			ByReason map[string]int `json:"by_reason"`
		} `json:"time_to_close"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	reasons := map[string]string{}
	for _, v := range got.Vulnerabilities {
		r := "(absent)"
		if v.ClosedReason != nil {
			r = *v.ClosedReason
		}
		reasons[strings.TrimPrefix(v.VulnID, "GHSA-"+tag+"-")] = v.Class + " " + r
	}
	want := map[string]string{
		"left-out": "closed excluded_as_own", "left-out-too": "closed excluded_as_own", "was-own": "closed no_longer_own",
		// An ordinary closure and an open finding send no closed_reason.
		"fixed": "closed (absent)", "still-open": "exposure (absent)",
	}
	if !mapsEqual(reasons, want) {
		t.Errorf("class and closed_reason by finding = %v\n                              want %v", reasons, want)
	}
	for k, wantN := range map[string]int{
		"resolved": 4, "resolved_excluded_as_own": 2, "resolved_no_longer_own": 1, "resolved_unlabelled": 1,
		"resolved_other_reason": 0, "current": 1,
	} {
		if n, present := got.Counts[k]; !present || n != wantN {
			t.Errorf("counts.%s = %d (present %v), want %d", k, n, present, wantN)
		}
	}
	if got.TimeToClose == nil {
		t.Fatal("the answer has no time_to_close object")
	}
	if n, present := got.TimeToClose.ByReason["excluded_as_own"]; !present || n != 2 {
		t.Errorf("time_to_close.by_reason.excluded_as_own = %d (present %v), want 2", n, present)
	}
	if n, present := got.TimeToClose.ByReason["no_longer_own"]; !present || n != 0 {
		t.Errorf("time_to_close.by_reason.no_longer_own = %d (present %v), want 0 and present", n, present)
	}
}
