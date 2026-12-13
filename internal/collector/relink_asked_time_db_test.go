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

	"github.com/aveloxis/aveloxis/internal/advisory"
	"github.com/aveloxis/aveloxis/internal/model"
)

// The T0 < T1 < T2 interleaving end to end (Copilot's review of PR #264): a
// scan asked about express@4.0.0 at T0 and its answer settled, with the old
// advisory's detail, after the pass began at T1. The re-link of the pass
// asks OSV again (the query and the detail) and writes the change, where it
// used the T0 answer and confirmed the old finding.
func TestARelinkPassReasksWhatAScanAskedBeforeIt(t *testing.T) {
	f, logger := scanFixture(t, "relink-asked")
	ctx := context.Background()
	if err := f.store.ReplaceRepoLibyear(ctx, f.repoID, []*model.LibyearRow{
		{Name: "express", PackageManager: "npm", CurrentVersion: "4.0.0", Requirement: "4.0.0", Purl: "pkg:npm/express@4.0.0", Type: "runtime"},
	}, nil, model.InventoryCoverage{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = f.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'GHSA-b4-%'`)
	})
	var mu sync.Mutex
	queries, details := 0, map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if id, ok := strings.CutPrefix(r.URL.Path, "/v1/vulns/"); ok {
			details[id]++
			_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "modified": "2026-12-01T00:00:00Z", "summary": "the pass's " + id})
			return
		}
		queries++
		_ = json.NewEncoder(w).Encode(map[string]any{"results": []map[string]any{{"vulns": []map[string]string{{"id": "GHSA-b4-new"}, {"id": "GHSA-b4-kept"}}}}})
	}))
	t.Cleanup(srv.Close)
	oldBatch, oldVulns := osvBatchURL, osvVulnURLBase
	osvBatchURL, osvVulnURLBase = srv.URL+"/v1/querybatch", srv.URL+"/v1/vulns/"
	t.Cleanup(func() { osvBatchURL, osvVulnURLBase = oldBatch, oldVulns })

	t0, err := f.store.DatabaseNow(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t1 := t0.Add(time.Second) // the pass begins after the scan asked
	cache := NewOSVCache()
	// Stored at T2: after the pass began, by this process's clock.
	cache.now = func() time.Time { return time.Now().Add(time.Hour) }
	cache.putAnswer("pkg:npm/express@4.0.0", []string{"GHSA-b4-kept"}, t0)
	cache.putDetail("GHSA-b4-kept", &advisory.Record{ID: "GHSA-b4-kept", Summary: "T0's detail"}, t0)

	res, err := RelinkRepository(WithRelinkPass(ctx, t1), f.store, f.repoID, logger, cache, true, map[string]bool{"npm|express": true})
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if queries != 1 {
		t.Errorf("OSV was asked %d times; the answer asked at T0 must be asked again by a pass begun at T1", queries)
	}
	if details["GHSA-b4-kept"] != 1 {
		t.Errorf("the detail asked at T0 was fetched %d times in the pass, want once", details["GHSA-b4-kept"])
	}
	if res.VulnsWritten != 2 {
		t.Errorf("the re-link wrote %d findings, want the change's two (GHSA-b4-new, GHSA-b4-kept)", res.VulnsWritten)
	}
	var summary string
	if err := f.store.Pool().QueryRow(ctx, `SELECT summary FROM aveloxis_data.advisories WHERE vuln_id = 'GHSA-b4-kept'`).Scan(&summary); err != nil {
		t.Fatal(err)
	}
	if summary != "the pass's GHSA-b4-kept" {
		t.Errorf("the advisory holds %q, want the detail the pass fetched", summary)
	}
}
