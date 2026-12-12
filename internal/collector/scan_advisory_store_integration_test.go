// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// 0.29.237 (summary/70, 5.1): a scan stores the advisories its answer
// names, before its findings: a fetched record whole, an identifier whose
// detail could not be fetched as a stub, and nothing at all for an advisory
// the store already holds as new.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// advisoryOSV serves one advisory list for every query and the detail
// records it is given; a detail that is absent from the map answers 500.
type advisoryOSV struct {
	mu      sync.Mutex
	ids     []string
	details map[string]string
	fetched map[string]int
}

func newAdvisoryOSV(t *testing.T) *advisoryOSV {
	t.Helper()
	o := &advisoryOSV{details: map[string]string{}, fetched: map[string]int{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		o.mu.Lock()
		defer o.mu.Unlock()
		if id, ok := strings.CutPrefix(r.URL.Path, "/v1/vulns/"); ok {
			o.fetched[id]++
			body, have := o.details[id]
			if !have {
				http.Error(w, "boom", http.StatusInternalServerError)
				return
			}
			_, _ = w.Write([]byte(body))
			return
		}
		var req struct {
			Queries []json.RawMessage `json:"queries"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		vulns := make([]map[string]string, len(o.ids))
		for i, id := range o.ids {
			vulns[i] = map[string]string{"id": id}
		}
		results := make([]map[string]any, len(req.Queries))
		for i := range results {
			results[i] = map[string]any{"vulns": vulns}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	}))
	t.Cleanup(srv.Close)
	oldBatch, oldVulns := osvBatchURL, osvVulnURLBase
	osvBatchURL, osvVulnURLBase = srv.URL+"/v1/querybatch", srv.URL+"/v1/vulns/"
	t.Cleanup(func() { osvBatchURL, osvVulnURLBase = oldBatch, oldVulns })
	return o
}

func (o *advisoryOSV) set(ids []string, details map[string]string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.ids, o.details = ids, details
}

type storedAdvisory struct {
	state, summary, cve string
	aliases, affected   int
	withdrawn           bool
	updated             string
}

func readStoredAdvisory(t *testing.T, f *wholeReplaceFixture, id string) (storedAdvisory, bool) {
	t.Helper()
	var a storedAdvisory
	err := f.store.Pool().QueryRow(context.Background(), `
		SELECT a.fill_state, a.summary, a.cve_id, a.withdrawn_at IS NOT NULL, a.updated_at::text,
		       (SELECT count(*) FROM aveloxis_data.advisory_aliases x WHERE x.vuln_id = a.vuln_id),
		       (SELECT count(*) FROM aveloxis_data.advisory_affected x WHERE x.vuln_id = a.vuln_id AND x.package_key = 'npm|left-pad')
		FROM aveloxis_data.advisories a WHERE a.vuln_id = $1`, id).
		Scan(&a.state, &a.summary, &a.cve, &a.withdrawn, &a.updated, &a.aliases, &a.affected)
	if err != nil {
		return a, false
	}
	return a, true
}

func advisoryDetail(id, summary, modified string) string {
	return `{"id":"` + id + `","modified":"` + modified + `","published":"2025-01-01T00:00:00Z","summary":"` + summary + `",
		"aliases":["CVE-2099-7777"],"database_specific":{"severity":"HIGH"},
		"affected":[{"package":{"ecosystem":"npm","name":"left-pad"},"ranges":[{"type":"SEMVER","events":[{"introduced":"0"},{"fixed":"9.9.9"}]}]}]}`
}

func TestAScanStoresTheAdvisoriesItsAnswerNames(t *testing.T) {
	f, logger := scanFixture(t, "advstore")
	ctx := context.Background()
	const full, stub = "GHSA-avst-full-0001", "GHSA-avst-stub-0001"
	t.Cleanup(func() {
		_, _ = f.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, f.repoID)
		_, _ = f.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'GHSA-avst-%'`)
	})
	if err := os.WriteFile(filepath.Join(f.dir, "package.json"), []byte(`{"dependencies":{"left-pad":"1.0.0"}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := f.ac.scanLibyear(ctx, f.repoID, f.dir, f.ac.readClone(ctx, f.repoID, f.dir), nil, &AnalysisResult{}); err != nil {
		t.Fatal(err)
	}
	osv := newAdvisoryOSV(t)
	osv.set([]string{full, stub}, map[string]string{full: advisoryDetail(full, "first", "2026-01-01T00:00:00Z")})

	// nil cache: every scan reads the fake.
	if _, err := ScanVulnerabilities(ctx, f.store, f.repoID, logger, nil, true); err != nil {
		t.Fatal(err)
	}
	a, ok := readStoredAdvisory(t, f, full)
	if !ok || a.state != "full" || a.summary != "first" || a.cve != "CVE-2099-7777" || a.aliases != 1 || a.affected != 1 {
		t.Fatalf("the fetched advisory after the first scan: %+v (stored %v); want a full record with its alias and its affected entry", a, ok)
	}
	s, ok := readStoredAdvisory(t, f, stub)
	if !ok || s.state != "stub" || s.summary != "" {
		t.Fatalf("the advisory whose detail could not be fetched: %+v (stored %v); want a stub", s, ok)
	}
	if got := f.openFindings(t); got != 2 {
		t.Fatalf("%d open findings; want one per advisory", got)
	}

	// The same answer again: the store holds the record as new, so the
	// advisory row is not written (the per-job contention class).
	if _, err := ScanVulnerabilities(ctx, f.store, f.repoID, logger, nil, true); err != nil {
		t.Fatal(err)
	}
	if again, _ := readStoredAdvisory(t, f, full); again.updated != a.updated {
		t.Errorf("an unchanged advisory was written again by the second scan (updated_at %s, then %s)", a.updated, again.updated)
	}

	// The stub's detail arrives, and the full record is modified upstream
	// (withdrawn): both are stored by the next scan.
	withdrawn := strings.Replace(advisoryDetail(full, "second", "2026-02-01T00:00:00Z"), `"published"`, `"withdrawn":"2026-02-01T00:00:00Z","published"`, 1)
	osv.set([]string{full, stub}, map[string]string{full: withdrawn, stub: advisoryDetail(stub, "late", "2026-01-15T00:00:00Z")})
	if _, err := ScanVulnerabilities(ctx, f.store, f.repoID, logger, nil, true); err != nil {
		t.Fatal(err)
	}
	if a, _ := readStoredAdvisory(t, f, full); a.summary != "second" || !a.withdrawn {
		t.Errorf("the modified advisory: %+v; want the newer record, withdrawn", a)
	}
	if s, _ := readStoredAdvisory(t, f, stub); s.state != "full" || s.summary != "late" || s.affected != 1 {
		t.Errorf("the stub after its detail arrived: %+v; want a full record", s)
	}
	var history int
	if err := f.store.Pool().QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.advisory_history WHERE vuln_id = $1`, full).Scan(&history); err != nil || history != 1 {
		t.Errorf("history rows of the modified advisory: %d, %v; want its first form", history, err)
	}
}
