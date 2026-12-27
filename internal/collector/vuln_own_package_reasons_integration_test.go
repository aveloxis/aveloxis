// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// A package moves between the repository's own packages and its
// dependencies, end to end: stored rows, the scan's targets, a stub OSV
// that answers by purl, the linking and the store (AVELOXIS_TEST_DB).
//
// The shape is a Maven build whose module had a made-up name that is the
// name of a real plugin. While it has that name, a dependency on the plugin
// is left out and the plugin's advisories are listed as the repository's
// own, and a dependency on the module itself is scanned as somebody else's
// package. When the module gets its real name both turn round, and nothing
// was fixed in either direction: each closure carries the reason that says
// so, and the finding that replaces it keeps the date the advisory was
// first seen for the package.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

func TestAPackageMovingBetweenOwnAndDependencyClosesWithItsReason(t *testing.T) {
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

	tag := fmt.Sprintf("ownpkg%d", time.Now().UnixNano())
	repoID, err := store.UpsertRepo(ctx, &model.Repo{Platform: model.PlatformGitHub,
		GitURL: "https://github.com/_avownreason/" + tag, Owner: "_avownreason", Name: tag})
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
	group := "org." + tag
	const pluginGroup = "org.apache.maven.plugins"
	plugin := pluginGroup + ":" + tag + "-jar-plugin"
	module, third, gone := group+":service", group+":third", group+":gone"
	purl := func(name, version string) string {
		p := "pkg:maven/" + strings.Replace(name, ":", "/", 1)
		if version != "" {
			p += "@" + version
		}
		return p
	}
	adv := func(what string) string { return "GHSA-" + tag + "-" + what }

	// What OSV holds, by the purl it is asked about. A package asked about
	// with no version answers with its whole history.
	answers := map[string][]string{
		purl(module, "1.0"):   {adv("module")},
		purl(module, ""):      {adv("module"), adv("module-old")},
		purl(plugin, "3.4.2"): {adv("plugin")},
		purl(plugin, ""):      {adv("plugin"), adv("plugin-old")},
		purl(third, "2.0"):    {adv("third")},
		purl(gone, "1.0"):     {adv("gone")},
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

	declare := func(names ...string) {
		t.Helper()
		versions := map[string]string{module: "1.0", plugin: "3.4.2", third: "2.0", gone: "1.0"}
		rows := make([]*model.LibyearRow, 0, len(names))
		for _, n := range names {
			rows = append(rows, &model.LibyearRow{Name: n, Requirement: versions[n], PackageManager: "maven",
				CurrentVersion: versions[n], Purl: purl(n, versions[n])})
		}
		if err := store.ReplaceRepoLibyear(ctx, repoID, rows, nil, model.InventoryCoverage{}); err != nil {
			t.Fatal(err)
		}
	}
	// The one module pom's declared name, as the distribution worker stores
	// it.
	nameTheModule := func(name string) {
		t.Helper()
		if _, err := store.Pool().Exec(ctx, `
			INSERT INTO aveloxis_data.repo_distribution_manifest (repo_id, manifest_path, manifest_type, package_name_declared)
			VALUES ($1, 'service/pom.xml', 'maven', $2)
			ON CONFLICT (repo_id, manifest_path) DO UPDATE SET package_name_declared = EXCLUDED.package_name_declared`, repoID, name); err != nil {
			t.Fatal(err)
		}
	}
	type finding struct {
		open          bool
		reason, kind  string
		firstDetected time.Time
		entered       *time.Time
	}
	findings := func() map[string]finding {
		t.Helper()
		rows, err := store.Pool().Query(ctx, `
			SELECT vuln_id || '|' || package_purl, resolved_at IS NULL, COALESCE(closed_reason, ''), COALESCE(dependency_kind, ''),
			       first_detected_at, entered_exposure_at
			FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1`, repoID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		out := map[string]finding{}
		for rows.Next() {
			var k string
			var f finding
			if err := rows.Scan(&k, &f.open, &f.reason, &f.kind, &f.firstDetected, &f.entered); err != nil {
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
	check := func(when string, got map[string]finding, want map[string]finding) {
		t.Helper()
		if len(got) != len(want) {
			t.Errorf("%s: %d findings stored, want %d: %+v", when, len(got), len(want), got)
		}
		for k, w := range want {
			g, ok := got[k]
			if !ok {
				t.Errorf("%s: no finding %s", when, k)
				continue
			}
			if g.open != w.open || g.reason != w.reason || g.kind != w.kind {
				t.Errorf("%s: %s is open=%v reason=%q kind=%q; want open=%v reason=%q kind=%q", when, k, g.open, g.reason, g.kind, w.open, w.reason, w.kind)
			}
		}
	}
	key := func(what, name, version string) string { return adv(what) + "|" + purl(name, version) }
	open := func(kind string) finding { return finding{open: true, kind: kind} }
	closed := func(kind, reason string) finding { return finding{kind: kind, reason: reason} }

	// 1. The module has the made-up name. The dependency on the plugin is
	// left out, the plugin's history is listed as the repository's own, and
	// the dependency on the module is scanned as anybody's.
	declare(module, plugin, third, gone)
	nameTheModule(plugin)
	if res := scan(); res.SelfDepsExcluded != 1 {
		t.Errorf("first scan: %d dependencies left out as own, want 1 (the plugin)", res.SelfDepsExcluded)
	}
	check("with the made-up name", findings(), map[string]finding{
		key("module", module, "1.0"):  open("direct"),
		key("plugin", plugin, ""):     open("self"),
		key("plugin-old", plugin, ""): open("self"),
		key("third", third, "2.0"):    open("direct"),
		key("gone", gone, "1.0"):      open("direct"),
	})
	for _, p := range asked {
		if p == purl(plugin, "3.4.2") {
			t.Errorf("the plugin was asked about as a dependency (%s) while its name is on the own-package list", p)
		}
	}
	// All of it was first seen long ago.
	longAgo := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	if _, err := store.Pool().Exec(ctx, `UPDATE aveloxis_data.repo_deps_vulnerabilities
		SET first_detected_at = $2::timestamptz, entered_exposure_at = CASE WHEN entered_exposure_at IS NULL THEN NULL ELSE $2::timestamptz END
		WHERE repo_id = $1`, repoID, longAgo); err != nil {
		t.Fatal(err)
	}

	// 2. The module gets its real name, and one dependency is removed from
	// the build.
	declare(module, plugin, third)
	nameTheModule(module)
	started := time.Now().Add(-time.Minute)
	if res := scan(); res.SelfDepsExcluded != 1 {
		t.Errorf("second scan: %d dependencies left out as own, want 1 (the module)", res.SelfDepsExcluded)
	}
	for _, p := range asked {
		if p == purl(module, "1.0") {
			t.Errorf("the module was asked about as a dependency (%s), and it is the repository's own", p)
		}
	}
	second := findings()
	check("with the real name", second, map[string]finding{
		// Left out as the repository's own: not a fix.
		key("module", module, "1.0"): closed("direct", model.ClosedExcludedAsOwn),
		// The module's advisories, as the repository's own.
		key("module", module, ""):     open("self"),
		key("module-old", module, ""): open("self"),
		// No longer the repository's own: not a fix.
		key("plugin", plugin, ""):     closed("self", model.ClosedNoLongerOwn),
		key("plugin-old", plugin, ""): closed("self", model.ClosedNoLongerOwn),
		// The plugin, scanned as the dependency it is.
		key("plugin", plugin, "3.4.2"): open("direct"),
		key("third", third, "2.0"):     open("direct"),
		// Removed from the build: the ordinary closure, with no reason.
		key("gone", gone, "1.0"): closed("direct", ""),
	})
	// The advisory was first seen for the package long ago, on whichever
	// side the package was then.
	for _, k := range []string{key("module", module, ""), key("plugin", plugin, "3.4.2")} {
		if got := second[k].firstDetected; !got.Equal(longAgo) {
			t.Errorf("%s was first detected %v; want the date of the finding it replaces, %v", k, got, longAgo)
		}
	}
	// An advisory that was listed for no finding before is new.
	if got := second[key("module-old", module, "")].firstDetected; got.Before(started) {
		t.Errorf("%s was first detected %v; it replaces no finding and is new", key("module-old", module, ""), got)
	}
	// The plugin's finding ENTERS exposure now: what it replaces was a
	// listing of the package's history, never exposure. And a finding about
	// the repository's own package has no such time.
	if e := second[key("plugin", plugin, "3.4.2")].entered; e == nil || e.Before(started) {
		t.Errorf("the plugin's finding entered exposure at %v; want now", e)
	}
	if e := second[key("module", module, "")].entered; e != nil {
		t.Errorf("the module's own-package finding has a time of entering exposure, %v; it is not exposure", e)
	}

	// 3. The names turn back (the distribution evidence changes again). The
	// module is a dependency like any other: its finding is REPORTED again,
	// so it is open again with no reason and the date it always had; and
	// the closures of this scan are labelled the other way round.
	nameTheModule(plugin)
	scan()
	third3 := findings()
	check("with the names turned back", third3, map[string]finding{
		key("module", module, "1.0"):   open("direct"),
		key("module", module, ""):      closed("self", model.ClosedNoLongerOwn),
		key("module-old", module, ""):  closed("self", model.ClosedNoLongerOwn),
		key("plugin", plugin, ""):      open("self"),
		key("plugin-old", plugin, ""):  open("self"),
		key("plugin", plugin, "3.4.2"): closed("direct", model.ClosedExcludedAsOwn),
		key("third", third, "2.0"):     open("direct"),
		key("gone", gone, "1.0"):       closed("direct", ""),
	})
	if got := third3[key("module", module, "1.0")].firstDetected; !got.Equal(longAgo) {
		t.Errorf("the reopened finding was first detected %v; want %v, as before it closed", got, longAgo)
	}
}
