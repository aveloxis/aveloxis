// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

// 0.29.256 (summary/70, 5.7): the scanned version as a stored column,
// written by the finding writer and the findings key fill through one
// function, and read by one expression that falls back to the purl for a
// row the fill has not reached.

import (
	"context"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// scannedVersionCorpus: purl shapes the findings table holds, with the
// version the stored column gets and the version the purl expression
// reads. Where the two differ the row says why; those are the output
// changes of this release, and a new difference fails the test.
var scannedVersionCorpus = []struct {
	purl, stored, fromPurl, why string
}{
	{"pkg:npm/lodash@4.17.21", "4.17.21", "4.17.21", ""},
	{"pkg:npm/%40scope/name@1.0.0", "1.0.0", "1.0.0", ""},
	{"pkg:npm/@scope/name@1.0.0", "1.0.0", "1.0.0", ""},
	{"pkg:npm/@scope/name", "", "", ""},
	{"pkg:pypi/flask", "", "", ""},
	{"pkg:maven/org.apache/commons-lang3@3.12.0", "3.12.0", "3.12.0", ""},
	{"pkg:golang/github.com/gin-gonic/gin@v1.9.1", "v1.9.1", "v1.9.1", ""},
	{"pkg:githubactions/actions/checkout@v4", "v4", "v4", ""},
	{"", "", "", ""},
	// An escaped '+' is kept as written by both (pkgid unescapes the
	// characters it escapes itself, and '+' is not one).
	{"pkg:golang/github.com/x/y@v2.0.0%2Bincompatible", "v2.0.0%2Bincompatible", "v2.0.0%2Bincompatible", ""},
	// The differences.
	{"pkg:npm/lodash@4.17.21?arch=x86", "4.17.21", "4.17.21?arch=x86",
		"a qualifier is not part of the version"},
	{"pkg:npm/lodash@4.17.21#lib/x", "4.17.21", "",
		"a subpath is not part of the version; the purl expression read no version at all"},
	{"pkg:unknowntype/name@1.0.0", "", "1.0.0",
		"a purl of a type Aveloxis does not build has no key and no stored version"},
	{"not-a-purl@1.0.0", "", "1.0.0",
		"a string that is not a purl has no stored version"},
	// Review round 1 (B3) found four more; the first is common (a GitHub
	// Action pinned to a branch).
	{"pkg:githubactions/actions/checkout@releases/v1", "releases/v1", "",
		"a version that holds a '/' (an Action pinned to a branch ref): the purl expression read no version"},
	{"pkg:npm/foo@github:a/b", "github:a/b", "",
		"a version that is a git reference with a '/': the purl expression read no version"},
	{"pkg:npm/foo@npm:bar@1.0.0", "npm:bar@1.0.0", "1.0.0",
		"an npm alias: the stored version is the whole alias, the purl expression read its tail"},
	{"pkg:npm/foo@1.0.0%40beta", "1.0.0@beta", "1.0.0%40beta",
		"an escaped '@' in the version is unescaped in the stored value"},
}

func TestScannedVersionStoredAgainstThePurlExpression(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	differences := 0
	for _, c := range scannedVersionCorpus {
		if got := findingScannedVersion(c.purl); got != c.stored {
			t.Errorf("findingScannedVersion(%q) = %q, want %q", c.purl, got, c.stored)
		}
		var fromPurl *string
		if err := store.pool.QueryRow(ctx, `SELECT `+purlVersionSQL+` FROM (SELECT $1::text AS package_purl) v`, c.purl).Scan(&fromPurl); err != nil {
			t.Fatal(err)
		}
		got := ""
		if fromPurl != nil {
			got = *fromPurl
		}
		if got != c.fromPurl {
			t.Errorf("the purl expression on %q = %q, want %q", c.purl, got, c.fromPurl)
		}
		if (c.stored != c.fromPurl) != (c.why != "") {
			t.Errorf("%q: stored %q, from the purl %q, and the corpus says %q: every difference is stated, and nothing else is", c.purl, c.stored, c.fromPurl, c.why)
		}
		if c.why != "" {
			differences++
		}
	}
	if differences != 8 {
		t.Errorf("%d stated differences, want the eight the upgrade notes document", differences)
	}
}

func TestScannedVersionIsWrittenFilledAndRead(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	clean := func() {
		c := context.Background()
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.repo_deps_vulnerabilities WHERE vuln_id LIKE 'PSV-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_data.advisories WHERE vuln_id LIKE 'PSV-%'`)
		cleanupExecRetry(c, store, `DELETE FROM aveloxis_ops.advisory_owed WHERE vuln_id LIKE 'PSV-%'`)
	}
	clean()
	t.Cleanup(clean)
	repoID := relinkRepo(t, store, "psv-one", true)
	row := func(id, purl string) *model.VulnerabilityRow {
		return &model.VulnerabilityRow{VulnID: id, PackageName: "psv", PackagePurl: purl, Ecosystem: "golang", Severity: "HIGH",
			DependencyKind: "direct", VersionResolution: "locked"}
	}
	// The writer stores it: the version without its qualifier, and '' for none.
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{
		row("PSV-1", "pkg:golang/example.com/psv@v2.0.0?goos=linux"), row("PSV-2", "pkg:golang/example.com/psv")}); err != nil {
		t.Fatal(err)
	}
	stored := func(id string) *string {
		t.Helper()
		var v *string
		if err := store.pool.QueryRow(ctx, `SELECT scanned_version FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1 AND vuln_id = $2`, repoID, id).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	if v := stored("PSV-1"); v == nil || *v != "v2.0.0" {
		t.Errorf("the writer stored %v for a version followed by a qualifier", v)
	}
	if v := stored("PSV-2"); v == nil || *v != "" {
		t.Errorf("the writer stored %v for a purl with no version, want the empty string (filled, none)", v)
	}
	// The reader: the stored value; '' is no version; and for a row not
	// yet filled, the purl's.
	read := func(id string) *string {
		t.Helper()
		var v *string
		if err := store.pool.QueryRow(ctx, `SELECT `+scannedVersionSQL+` FROM aveloxis_data.repo_deps_vulnerabilities v WHERE v.repo_id = $1 AND v.vuln_id = $2`, repoID, id).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	if v := read("PSV-1"); v == nil || *v != "v2.0.0" {
		t.Errorf("read %v, want the stored version", v)
	}
	if v := read("PSV-2"); v != nil {
		t.Errorf("read %q for a finding with no version, want NULL", *v)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET scanned_version = NULL WHERE repo_id = $1`, repoID)
	if v := read("PSV-1"); v == nil || *v != "v2.0.0?goos=linux" {
		t.Errorf("an unfilled row read %v, want the purl expression's value", v)
	}
	// The fill's write: gives the version to a row that has its key and
	// to one that has neither, keeps a value already there, and does
	// nothing to a row that has both.
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET package_key = NULL WHERE repo_id = $1 AND vuln_id = 'PSV-2'`, repoID)
	seq := func(id string) int64 {
		var n int64
		if err := store.pool.QueryRow(ctx, `SELECT vuln_id_seq FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1 AND vuln_id = $2`, repoID, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	mustExecRetry(ctx, t, store, fillFindingsWriteSQL, seq("PSV-1"), "ignored|key", "v2.0.0")
	mustExecRetry(ctx, t, store, fillFindingsWriteSQL, seq("PSV-2"), nil, "")
	var key1, key2 *string
	if err := store.pool.QueryRow(ctx, `SELECT package_key FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1 AND vuln_id = 'PSV-1'`, repoID).Scan(&key1); err != nil {
		t.Fatal(err)
	}
	if err := store.pool.QueryRow(ctx, `SELECT package_key FROM aveloxis_data.repo_deps_vulnerabilities WHERE repo_id = $1 AND vuln_id = 'PSV-2'`, repoID).Scan(&key2); err != nil {
		t.Fatal(err)
	}
	if v := stored("PSV-1"); v == nil || *v != "v2.0.0" || key1 == nil || *key1 == "ignored|key" {
		t.Errorf("the fill on a keyed row: version %v, key %v; want the version filled and the key kept", v, key1)
	}
	if v := stored("PSV-2"); v == nil || *v != "" || key2 != nil {
		t.Errorf("the fill on a row with no key to give: version %v, key %v; want '' and still no key", v, key2)
	}
	mustExecRetry(ctx, t, store, fillFindingsWriteSQL, seq("PSV-1"), nil, "something-else")
	if v := stored("PSV-1"); v == nil || *v != "v2.0.0" {
		t.Errorf("a second fill changed the version to %v", v)
	}
}

// The scan's dependency read is in a total order (0.29.259): a package
// declared in two manifests with two ranges comes back in the same order
// whichever row was written first, so the finding's declared_requirement
// (the first declaration read) does not depend on the plan.
func TestScanDependenciesAreReadInATotalOrder(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	read := func(first, second [2]string) []string {
		t.Helper()
		repoID := relinkRepo(t, store, "pso-"+first[0][:1]+second[0][:1], true)
		for _, d := range [][2]string{first, second} {
			mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_deps_libyear (repo_id, name, package_manager, requirement, current_version, manifest_path)
				VALUES ($1, 'js-yaml', 'npm', $2, '1.0.0', $3)`, repoID, d[1], d[0])
		}
		mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repo_deps_libyear (repo_id, name, package_manager, requirement, current_version, manifest_path)
			VALUES ($1, 'a-first', 'npm', '^1', '1.0.0', 'z/package.json')`, repoID)
		deps, err := store.GetRepoDepsForVulnScan(ctx, repoID)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, d := range deps {
			got = append(got, d.Name+" "+d.Requirement)
		}
		return got
	}
	a, b := [2]string{"app/package.json", "^4.1.0"}, [2]string{"docs/package.json", "^3.13.1"}
	want := []string{"a-first ^1", "js-yaml ^4.1.0", "js-yaml ^3.13.1"}
	for _, got := range [][]string{read(a, b), read(b, a)} {
		if len(got) != 3 || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
			t.Errorf("read %v, want %v whichever declaration was written first (by name, then the manifest's path)", got, want)
		}
	}
}
