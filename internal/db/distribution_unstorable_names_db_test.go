// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A name PostgreSQL cannot store as it is: one with a zero byte, another
// control character, or bytes that are not UTF-8. A manifest can declare
// one (the JSON escape of a zero byte decodes to a zero byte), and the
// database refused the whole completion for it, every time, although the
// repository's other rows were fine.
//
// Such a name is not a package name, and it is never repaired: a cleaned
// name would be one nobody declared, and the scan would take it for one of
// the repository's own packages. A declared name is stored as no name, with
// its manifest's row kept. A registry row whose ecosystem or package name is
// such a value names no package and is not stored. A path is a place, not an
// identity, and is stored cleaned.

func TestADistributionCompletionWithholdsNamesTheDatabaseCannotStore(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	var logged bytes.Buffer
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewJSONHandler(&logged, &slog.HandlerOptions{Level: slog.LevelInfo})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	repoID, _, _ := pathsRepo(t, store, "dist-unstorable",
		"aveloxis_data.repo_distribution_history", "aveloxis_data.repo_distribution_manifest_history",
		"aveloxis_data.repo_distribution", "aveloxis_data.repo_distribution_manifest")
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_ops.collection_queue (repo_id, status, due_at, last_collected)
		VALUES ($1, 'queued', NOW() + interval '7 days', NOW() - interval '1 day')`, repoID)

	job := claimMine(t, store, ctx, repoID)
	if job == nil {
		t.Fatal("the seeded repository was not claimed")
	}
	logged.Reset()
	err = store.MarkDistributionComplete(ctx, job,
		[]model.PackageDistribution{
			{Ecosystem: "npm", PackageName: "zz-unst-published", VersionCount: 3, Source: "deps.dev"},
			{Ecosystem: "npm", PackageName: "zz-unst\x00published", VersionCount: 1, Source: "deps.dev"},
			{Ecosystem: "np\x00m", PackageName: "zz-unst-ecosystem", VersionCount: 1, Source: "deps.dev"},
		},
		[]model.DistributionManifest{
			{ManifestPath: "package.json", ManifestType: "npm", PackageNameDeclared: "zz-unst\x00declared"},
			{ManifestPath: "php/composer.json", ManifestType: "packagist", PackageNameDeclared: "zz-unst\xffdeclared"},
			{ManifestPath: "rb/x.gemspec", ManifestType: "rubygems", PackageNameDeclared: "zz-unst\x07declared"},
			{ManifestPath: "setup.py", ManifestType: "pypi", PackageNameDeclared: "zz-unst-declared"},
			{ManifestPath: "rs\x01/Cargo.toml", ManifestType: "cargo", PackageNameDeclared: "zz-unst-crate"},
		}, true)
	if err != nil {
		// On a store that passes the names through, PostgreSQL's words are:
		// ERROR: invalid byte sequence for encoding "UTF8": 0x00 (SQLSTATE
		// 22021).
		_ = store.ReleaseDistributionClaim(ctx, job)
		t.Fatalf("the completion was refused: %v. One name the database cannot store fails the scan of the whole repository, every time", err)
	}

	// Each manifest keeps its row. A declared name the database cannot
	// store is stored as no name, never as a cleaned one; a path is stored
	// cleaned.
	if got, want := pathsText(t, store, `
		SELECT string_agg(manifest_path || ' (' || manifest_type || ') = [' || package_name_declared || ']', '; ' ORDER BY manifest_path)
		FROM aveloxis_data.repo_distribution_manifest WHERE repo_id = $1`, repoID),
		"package.json (npm) = []; php/composer.json (packagist) = []; rb/x.gemspec (rubygems) = []; rs/Cargo.toml (cargo) = [zz-unst-crate]; setup.py (pypi) = [zz-unst-declared]"; got != want {
		t.Errorf("the stored manifests are\n  %s\nwant\n  %s", got, want)
	}
	// A registry row that names no package is not stored. The others are.
	if got, want := pathsText(t, store, `
		SELECT string_agg(ecosystem || '/' || package_name || ' x' || version_count, '; ' ORDER BY package_name)
		FROM aveloxis_data.repo_distribution WHERE repo_id = $1`, repoID), "npm/zz-unst-published x3"; got != want {
		t.Errorf("the stored registry rows are %q, want %q", got, want)
	}
	if got, want := pathsText(t, store, `
		SELECT 'failed ' || COALESCE(distribution_failed_attempts, 0) || ', run ' || (distribution_last_run IS NOT NULL) || ', complete ' || distribution_scan_complete
		FROM aveloxis_data.repos WHERE repo_id = $1`, repoID), "failed 0, run true, complete true"; got != want {
		t.Errorf("the repository after the completion is %q, want %q", got, want)
	}

	// What reads the names: neither the packages the scan takes for the
	// repository's own, nor the names it leaves out of the scan, hold a
	// cleaned name or an empty one.
	own, err := store.GetRepoSelfAdvisoryPackages(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	var ownNames []string
	for _, p := range own {
		ownNames = append(ownNames, p.Ecosystem+"/"+p.PackageName)
		if p.PackageName == "" || strings.Contains(p.PackageName, "zz-unstdeclared") || strings.Contains(p.PackageName, "zz-unstpublished") {
			t.Errorf("the repository's own packages hold %q/%q: a name nobody declared, or none", p.Ecosystem, p.PackageName)
		}
	}
	for _, want := range []string{"pypi/zz-unst-declared", "cargo/zz-unst-crate"} {
		if !strings.Contains(strings.Join(ownNames, " "), want) {
			t.Errorf("the repository's own packages are %v, want %s among them", ownNames, want)
		}
	}
	self, err := store.GetRepoSelfPackageNames(ctx, repoID)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", "zz-unstdeclared", "zz-unstpublished", "zz-unst-ecosystem"} {
		if self[name] {
			t.Errorf("the names left out of the repository's scan hold %q", name)
		}
	}
	for _, name := range []string{"zz-unst-declared", "zz-unst-crate", "zz-unst-published"} {
		if !self[name] {
			t.Errorf("the names left out of the repository's scan lack %q", name)
		}
	}

	// It is said once, with the repository and the counts.
	var said []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logged.String()), "\n") {
		rec := map[string]any{}
		if json.Unmarshal([]byte(line), &rec) == nil && rec["repo_id"] == float64(repoID) {
			said = append(said, rec)
		}
	}
	if len(said) != 1 || said[0]["level"] != "WARN" || said[0]["declared_names_withheld"] != float64(3) || said[0]["registry_rows_withheld"] != float64(2) || said[0]["paths_cleaned"] != float64(1) {
		t.Errorf("the lines of the completion are %v, want one WARN with 3 declared names withheld, 2 registry rows withheld and 1 path cleaned", said)
	}

	// A completion with nothing to withhold says nothing.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repos SET distribution_last_run = NULL WHERE repo_id = $1`, repoID)
	job = claimMine(t, store, ctx, repoID)
	if job == nil {
		t.Fatal("the repository was not claimed a second time")
	}
	logged.Reset()
	if err := store.MarkDistributionComplete(ctx, job,
		[]model.PackageDistribution{{Ecosystem: "npm", PackageName: "zz-unst-published", VersionCount: 4, Source: "deps.dev"}},
		[]model.DistributionManifest{{ManifestPath: "setup.py", ManifestType: "pypi", PackageNameDeclared: "zz-unst-déclaré"}}, true); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logged.String(), "withheld") {
		t.Errorf("a completion with nothing to withhold logged: %s", logged.String())
	}
	// A name in letters outside ASCII is a name, stored as it is.
	if got, want := pathsText(t, store, `SELECT package_name_declared FROM aveloxis_data.repo_distribution_manifest WHERE repo_id = $1`, repoID), "zz-unst-déclaré"; got != want {
		t.Errorf("the declared name is stored as %q, want %q", got, want)
	}
}
