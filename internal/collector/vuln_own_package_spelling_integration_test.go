// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// A dependency written with another spelling of one of the repository's own
// package names, end to end: stored rows, the scan's targets, a stub OSV
// that answers by purl, the linking and the store (AVELOXIS_TEST_DB).
//
// The shape is a Python project that publishes "<name>-lib" and whose
// requirements file asks for "<name>.lib". PyPI reads "-", "_" and "." in a
// name as one separator, so the two are one package, and the package key
// says so. The scan leaves the dependency out as the repository's own under
// either spelling, and a finding the dependency had closes with the reason
// that says nothing was fixed.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/pkgid"
)

func TestADependencySpelledAnotherWayIsLeftOutAsTheRepositorysOwn(t *testing.T) {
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

	tag := fmt.Sprintf("ownspell%d", time.Now().UnixNano())
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitHub,
		GitURL: "https://github.com/_avownspelling/" + tag, Owner: "_avownspelling", Name: tag})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, stmt := range []string{
			"DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1",
			"DELETE FROM aveloxis_data.repo_distribution_manifest WHERE repo_id = $1",
			"DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1",
			"DELETE FROM aveloxis_data.repo_deps_libyear_history WHERE repo_id = $1",
			"DELETE FROM aveloxis_data.repo_deps_libyear WHERE repo_id = $1",
			"DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1",
			"DELETE FROM aveloxis_data.repos WHERE repo_id = $1",
		} {
			_, _ = store.Pool().Exec(context.Background(), stmt, repoID)
		}
	})

	// Names unique to this run: the advisory store is shared by the
	// package's tests.
	ownName := tag + "-lib"     // what the project's own manifest declares
	asWritten := tag + ".lib"   // what its requirements ask for: the same PyPI package
	underscore := tag + "_Lib"  // and a third spelling, in a second manifest
	elsewhere := tag + "-other" // somebody else's package
	depPurl := pkgid.Purl("pypi", asWritten, "2.0")
	underscorePurl := pkgid.Purl("pypi", underscore, "2.1")
	otherPurl := pkgid.Purl("pypi", elsewhere, "1.0")
	ownPurl := pkgid.SelfPurl("pypi", ownName)
	// The premise, from the one function that says what a package is: three
	// purls, one package.
	ownKey := pkgid.Key("pypi", ownName)
	for _, p := range []string{depPurl, underscorePurl, ownPurl} {
		if key, _, ok := pkgid.KeyOfPurl(p); !ok || key != ownKey {
			t.Fatalf("the purl %q has the key %q; this test needs it to be the own package's, %q", p, key, ownKey)
		}
	}
	if depPurl == pkgid.Purl("pypi", ownName, "2.0") {
		t.Fatalf("the dependency's purl %q is the own name's purl: this test is about two spellings", depPurl)
	}
	adv := func(what string) string { return "GHSA-" + tag + "-" + what }

	// What OSV holds, by the purl it is asked about. A package asked about
	// with no version answers with its whole history.
	answers := map[string][]string{
		depPurl:        {adv("lib")},
		underscorePurl: {adv("lib")},
		ownPurl:        {adv("lib"), adv("lib-old")},
		otherPurl:      {adv("other")},
	}
	var asked []string
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/querybatch", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Queries []struct {
				Package struct {
					Purl string `json:"purl"`
				} `json:"package"`
			} `json:"queries"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		results := make([]map[string]any, len(req.Queries))
		for i, q := range req.Queries {
			asked = append(asked, q.Package.Purl)
			stubs := []map[string]string{}
			for _, id := range answers[q.Package.Purl] {
				stubs = append(stubs, map[string]string{"id": id, "modified": "2026-01-01T00:00:00Z"})
			}
			results[i] = map[string]any{"vulns": stubs}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	})
	mux.HandleFunc("GET /v1/vulns/{id}", func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprintf(w, `{"id":%q,"summary":"a problem","database_specific":{"severity":"HIGH"}}`, r.PathValue("id"))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	oldBatch, oldVulns := osvBatchURL, osvVulnURLBase
	osvBatchURL, osvVulnURLBase = srv.URL+"/v1/querybatch", srv.URL+"/v1/vulns/"
	t.Cleanup(func() { osvBatchURL, osvVulnURLBase = oldBatch, oldVulns })

	if err := store.ReplaceRepoLibyear(ctx, repoID, []*model.LibyearRow{
		{Name: asWritten, Requirement: "==2.0", PackageManager: "pypi", CurrentVersion: "2.0", Purl: depPurl},
		{Name: underscore, Requirement: "==2.1", PackageManager: "pypi", CurrentVersion: "2.1", Purl: underscorePurl},
		{Name: elsewhere, Requirement: "==1.0", PackageManager: "pypi", CurrentVersion: "1.0", Purl: otherPurl},
	}, nil, model.InventoryCoverage{}); err != nil {
		t.Fatal(err)
	}

	type finding struct {
		open         bool
		reason, kind string
	}
	findings := func() map[string]finding {
		t.Helper()
		rows, err := store.Pool().Query(ctx, `
			SELECT vuln_id || '|' || package_purl, resolved_at IS NULL, COALESCE(closed_reason, ''), COALESCE(dependency_kind, '')
			FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, repoID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		out := map[string]finding{}
		for rows.Next() {
			var k string
			var f finding
			if err := rows.Scan(&k, &f.open, &f.reason, &f.kind); err != nil {
				t.Fatal(err)
			}
			out[k] = f
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return out
	}
	scan := func() *VulnerabilityResult {
		t.Helper()
		asked = nil
		res, err := ScanVulnerabilities(ctx, store, repoID, logger, nil, true)
		if err != nil {
			t.Fatalf("ScanVulnerabilities: %v", err)
		}
		return res
	}
	check := func(when string, want map[string]finding) {
		t.Helper()
		got := findings()
		if len(got) != len(want) {
			t.Errorf("%s: %d findings stored, want %d: %+v", when, len(got), len(want), got)
		}
		for k, w := range want {
			g, ok := got[k]
			if !ok {
				t.Errorf("%s: no finding %s", when, k)
				continue
			}
			if g != w {
				t.Errorf("%s: %s is open=%v reason=%q kind=%q; want open=%v reason=%q kind=%q", when, k, g.open, g.reason, g.kind, w.open, w.reason, w.kind)
			}
		}
	}
	open := func(kind string) finding { return finding{open: true, kind: kind} }

	// 1. Nothing says the package is the repository's own yet: every
	// dependency is scanned.
	if res := scan(); res.SelfDepsExcluded != 0 {
		t.Fatalf("first scan: %d dependencies left out as own, want none", res.SelfDepsExcluded)
	}
	check("before the name is known", map[string]finding{
		adv("lib") + "|" + depPurl:        open("direct"),
		adv("lib") + "|" + underscorePurl: open("direct"),
		adv("other") + "|" + otherPurl:    open("direct"),
	})

	// 2. The project's own manifest is read, and declares the package under
	// its hyphenated name.
	if _, err := store.Pool().Exec(ctx, `
		INSERT INTO aveloxis_data.repo_distribution_manifest (repo_id, manifest_path, manifest_type, package_name_declared)
		VALUES ($1, 'pyproject.toml', 'pypi', $2)`, repoID, ownName); err != nil {
		t.Fatal(err)
	}
	if res := scan(); res.SelfDepsExcluded != 2 {
		t.Errorf("second scan: %d dependencies left out as own, want 2 (both spellings of the own package)", res.SelfDepsExcluded)
	}
	for _, p := range asked {
		if p == depPurl || p == underscorePurl {
			t.Errorf("the own package was asked about as a dependency (%s)", p)
		}
	}
	check("with the name known", map[string]finding{
		// Left out as the repository's own, under each spelling: not a fix.
		adv("lib") + "|" + depPurl:        {kind: "direct", reason: model.ClosedExcludedAsOwn},
		adv("lib") + "|" + underscorePurl: {kind: "direct", reason: model.ClosedExcludedAsOwn},
		// The package's advisories, as the repository's own.
		adv("lib") + "|" + ownPurl:     open("self"),
		adv("lib-old") + "|" + ownPurl: open("self"),
		// Somebody else's package is scanned as before.
		adv("other") + "|" + otherPurl: open("direct"),
	})
}
