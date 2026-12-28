// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// collection.own_package_names_compare through a whole analysis, against the
// database (0.30.5): from the configuration file to the one INFO line, and,
// with the key off and on, the same analysis in everything else.

// analysisOutcome is what one analysis left: its result, the rows it
// stored, its coverage record, and the lines it logged that are not the
// comparison's own.
type analysisOutcome struct {
	Result       AnalysisResult
	Errors       []string
	Inventory    []string
	Dependencies []string
	Lockfiles    string
	Coverage     string
	Lines        []string
	// Own are the comparison's lines (the INFO line, or a WARN).
	Own []map[string]any
}

// outcomeOf gathers it. The log's records are told apart by their message
// and level; what differs between any two analyses of one repository (the
// time, the temporary clone's path, how long something took) is left out.
func (f *wholeReplaceFixture) outcomeOf(t *testing.T, res *AnalysisResult, log *bytes.Buffer) analysisOutcome {
	t.Helper()
	out := analysisOutcome{Inventory: f.inventory(t), Dependencies: f.dependencyNames(t)}
	if res != nil {
		out.Result = *res
		for _, e := range res.Errors {
			out.Errors = append(out.Errors, e.Error())
		}
		out.Result.Errors, out.Result.ClonePath = nil, ""
	}
	ctx := context.Background()
	if err := f.store.Pool().QueryRow(ctx, `
		SELECT COALESCE(string_agg(lockfile_path || ' ' || package_name || '@' || resolved_version, '; ' ORDER BY lockfile_path, package_name, resolved_version), '')
		FROM aveloxis_data.repo_lockfile_packages WHERE repo_id = $1`, f.repoID).Scan(&out.Lockfiles); err != nil {
		t.Fatal(err)
	}
	cov, found, err := f.store.GetRepoDependencyCoverage(ctx, f.repoID)
	if err != nil {
		t.Fatal(err)
	}
	out.Coverage = fmt.Sprintf("found=%v analysed=%v last_attempt=%q manifests=%d/%d failed=%v declared=%d lockfiles_failed=%v lockfiles_unread=%q", found, cov.AnalysedAt != nil, cov.LastAttemptResult,
		cov.Inventory.ManifestsParsed, cov.Inventory.ManifestsFound, cov.Inventory.ManifestsFailed, cov.Inventory.DependenciesDeclared, cov.LockfilesFailed, cov.LockfilesUnreadReason)
	for _, rec := range jsonLines(t, log) {
		msg, _ := rec["msg"].(string)
		if strings.HasPrefix(msg, "own package names") {
			out.Own = append(out.Own, rec)
			continue
		}
		out.Lines = append(out.Lines, fmt.Sprint(rec["level"], " ", msg))
	}
	return out
}

// sameAnalysis reports, a part at a time, what differs between two outcomes
// but for the comparison's own lines.
func sameAnalysis(t *testing.T, what string, a, b analysisOutcome) {
	t.Helper()
	for _, part := range []struct {
		name string
		a, b any
	}{
		{"result", a.Result, b.Result}, {"phase errors", a.Errors, b.Errors}, {"stored inventory", a.Inventory, b.Inventory},
		{"stored dependency names", a.Dependencies, b.Dependencies}, {"stored lockfile packages", a.Lockfiles, b.Lockfiles},
		{"coverage record", a.Coverage, b.Coverage}, {"log lines", a.Lines, b.Lines},
	} {
		if !reflect.DeepEqual(part.a, part.b) {
			t.Errorf("%s: the %s differ: %+v AGAINST %+v", what, part.name, part.a, part.b)
		}
	}
}

// bareCloneOf makes the repository's bare clone under cloneDir from a tree
// of files, with the real git.
func bareCloneOf(t *testing.T, cloneDir string, repoID int64, files map[string]string) {
	t.Helper()
	work := writeClone(t, files)
	git := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "init.defaultBranch=main", "-c", "commit.gpgsign=false"}, args...)...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	git(work, "init", "--quiet")
	git(work, "add", "-A")
	git(work, "commit", "--quiet", "-m", "fixture")
	git(work, "clone", "--quiet", "--bare", work, BareClonePath(cloneDir, repoID))
}

// SR-10, end to end: the key in a configuration file, loaded as serve loads
// it (the defaults, then the file), to the INFO line of an analysis. With
// true, one line with the counts of the clone against the worker's rows.
// Absent and false, the default: no line, and the analysis is the same
// analysis in every other respect.
func TestOwnPackageNamesCompareFromTheFileToTheLine(t *testing.T) {
	f := newWholeReplaceFixture(t, "ownnames", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, npmAnswer) })
	ctx := context.Background()
	cloneDir := t.TempDir()
	dep := uniq(t, "own-names-dep")
	bareCloneOf(t, cloneDir, f.repoID, map[string]string{
		"package.json":            `{"name":"@own/root","dependencies":{"` + dep + `":"1.0.0"}}`,
		"web/package.json":        `{"name":"own-web-now"}`,
		"web/Cargo.toml":          "[package]\nname = \"own-crate\"\n",
		"a/b/c/setup.cfg":         "[metadata]\nname = own-deep\n",
		"build.gradle":            "group = 'org.example'\n",
		"vendor/dep/package.json": `{"name":"vendored"}`,
	})
	// The distribution worker's rows for the repository: one that agrees,
	// one whose name has changed since, one whose file is gone, and one
	// under a directory no walk enters.
	t.Cleanup(func() {
		_, _ = f.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.repo_distribution_manifest WHERE repo_id = $1`, f.repoID)
		_, _ = f.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.repo_lockfile_packages WHERE repo_id = $1`, f.repoID)
	})
	for _, row := range [][]any{
		{"package.json", "npm", "@own/root"},
		{"web/package.json", "npm", "own-web-then"},
		{"gone/setup.py", "pypi", "own-gone"},
		{"vendor/package.json", "npm", "own-vendored"},
		{"build.gradle", "maven", ""},
	} {
		if _, err := f.store.Pool().Exec(ctx, `INSERT INTO aveloxis_data.repo_distribution_manifest (repo_id, manifest_path, manifest_type, package_name_declared) VALUES ($1, $2, $3, $4)`,
			append([]any{f.repoID}, row...)...); err != nil {
			t.Fatal(err)
		}
	}
	workerRowsBefore := f.workerRows(t)

	analyse := func(key string) analysisOutcome {
		t.Helper()
		body := `"repo_clone_dir": ` + fmt.Sprintf("%q", cloneDir)
		if key != "" {
			body += `, "own_package_names_compare": ` + key
		}
		cfg := loadCollectionJSON(t, body)
		var log bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelInfo}))
		p := NewAnalysisPhases(f.store, logger, &cfg.Collection, nil, nil)
		p.tempDir = t.TempDir()
		res, err := p.Analyze(ctx, f.repoID)
		if err != nil {
			t.Fatalf("own_package_names_compare %q: Analyze: %v", key, err)
		}
		return f.outcomeOf(t, res, &log)
	}
	// One analysis first, compared with nothing: the registry client says
	// some things once for the process (its answers are cached, its
	// response-size mark is a high-water mark), and the three analyses
	// compared below all come after that.
	analyse("")
	absent, off, on := analyse(""), analyse("false"), analyse("true")

	for name, o := range map[string]analysisOutcome{"absent": absent, "false": off} {
		if len(o.Own) != 0 {
			t.Errorf("own_package_names_compare %s: the analysis logged %v; want no line of the comparison", name, o.Own)
		}
	}
	if len(on.Own) != 1 || on.Own[0]["msg"] != ownNamesLineMessage || on.Own[0]["level"] != "INFO" {
		t.Fatalf("own_package_names_compare true: the comparison logged %v; want the one INFO line", on.Own)
	}
	line := on.Own[0]
	for k, want := range map[string]any{
		"repo_id": float64(f.repoID), "platform": "GitHub",
		// The rows of this test are written by the test, not by the worker:
		// no last-run time was ever recorded for the repository. (What the
		// worker's own writers leave is
		// TestTheLinePrintsWhatTheWorkerStoredOfEachRepository's.)
		"worker_last_run_recorded": false, "worker_failed_attempts": 0.0, "worker_unnamed_not_compared": 0.0,
		"worker_rows": 5.0, "worker_named": 4.0, "manifests": 5.0, "named": 4.0,
		"agree": 1.0, "differ": 1.0,
		"worker_only_not_in_clone": 1.0, "worker_only_skipped_directory": 1.0, "worker_only_too_large_or_unreadable": 0.0, "worker_only_no_name_read": 0.0, "worker_only_not_compared": 0.0,
		"analysis_only_root_or_first_level": 1.0, "analysis_only_worker_row_unnamed": 0.0, "analysis_only_deeper": 1.0, "analysis_only_no_worker_rows": 0.0,
		// The root holds web, a and vendor (the clone's own .git is in no
		// forge's listing); web is the largest, with two entries.
		"first_level_directories": 3.0, "first_level_directories_over_worker_limit": false, "first_level_directory_entries_max": 2.0, "first_level_entries_over_worker_limit": false,
		"neither_named": 1.0, "evidence_root": 1.0, "evidence_standalone": 3.0, "evidence_maven_module": 0.0,
		"no_name_reader": 1.0, "directories_skipped": 2.0, // .git and vendor
		"deeper_by_type": "pypi=1", "deeper_example": "a/b/c/setup.cfg",
		"module_of_a_build_measured_for": ownNamesModuleMeasure, "maven_trees": ownModulesNotSettled,
	} {
		if line[k] != want {
			t.Errorf("the line's %s = %v, want %v", k, line[k], want)
		}
	}
	for _, name := range []string{"@own/root", "own-web-now", "own-web-then", "own-crate", "own-deep", "own-gone"} {
		if strings.Contains(fmt.Sprint(line), name) {
			t.Errorf("the declared name %q is in the line: %v", name, line)
		}
	}

	// The analysis itself is the same analysis, key absent, off and on: its
	// result, what it stored, its coverage record and every other line.
	sameAnalysis(t, "the key absent and false", absent, off)
	sameAnalysis(t, "the key off and on", off, on)
	if off.Result.Dependencies == 0 || len(off.Inventory) != 1 || len(off.Lines) < 4 || len(off.Errors) != 0 {
		t.Errorf("premise: the analysis stored and logged something to compare: %+v", off)
	}
	// The child is asked for the names exactly when the key is on: a
	// reading of this clone by a collector built from the file holds the
	// names with true, and nothing of them with false or with no key.
	plain := writeClone(t, map[string]string{"package.json": `{"name":"own-plain"}`})
	for key, want := range map[string]bool{"": false, `"own_package_names_compare": false`: false, `"own_package_names_compare": true`: true} {
		cfg := loadCollectionJSON(t, key)
		ac := NewAnalysisPhases(f.store, slog.New(slog.NewTextHandler(io.Discard, nil)), &cfg.Collection, nil, nil).newCollector()
		read := ac.readClone(ctx, f.repoID, plain)
		if read.runErr != nil || read.run == nil {
			t.Fatalf("key %q: the clone was not read: %v", key, read.runErr)
		}
		if got := read.run.ownNames != nil; got != want || read.run.ownNamesErr != nil || (!want && read.run.ownNamesCPU != 0) {
			t.Errorf("key %q: the reading holds the declared names: %v (their error %v); want %v", key, got, read.run.ownNamesErr, want)
		}
		read.close()
	}
	// With no pom source (the distrusted hosts could not be read, so the
	// declarations are not asked for), the request still asks for the names
	// when the key is on, and the reading settles the Maven trees itself.
	closed, err := db.NewPostgresStore(ctx, os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	closed.Close()
	for _, key := range []bool{false, true} {
		ac := *f.ac
		ac.store, ac.OwnPackageNamesCompare = closed, key
		read := ac.readClone(ctx, f.repoID, plain)
		if read.pomsErr == nil || read.runErr != nil || read.run == nil {
			t.Fatalf("key %v: premise: no pom source could be made and the clone was read all the same: poms %v, run %v", key, read.pomsErr, read.runErr)
		}
		if got := read.run.ownNames != nil; got != key || read.run.ownNamesErr != nil {
			t.Errorf("key %v, no pom source: the reading holds the declared names: %v (their error %v)", key, got, read.run.ownNamesErr)
		}
		if err := read.run.passErr(manifestPassDeclarations, read.runErr); err == nil {
			t.Errorf("key %v: the declarations were read with no pom source", key)
		}
		read.close()
	}
	// And the worker's rows are as they were: the comparison reads.
	if after := f.workerRows(t); after != workerRowsBefore {
		t.Errorf("the worker's rows changed:\n before %s\n after  %s", workerRowsBefore, after)
	}
}

// workerRows are the repository's manifest rows, current and history, as
// text.
func (f *wholeReplaceFixture) workerRows(t *testing.T) string {
	t.Helper()
	var current, history string
	if err := f.store.Pool().QueryRow(context.Background(), `
		SELECT COALESCE(string_agg(manifest_path || '=' || manifest_type || '=' || COALESCE(package_name_declared, '<null>') || '@' || data_collection_date::text, '; ' ORDER BY manifest_path), ''),
		       (SELECT count(*)::text FROM aveloxis_data.repo_distribution_manifest_history WHERE repo_id = $1)
		FROM aveloxis_data.repo_distribution_manifest WHERE repo_id = $1`, f.repoID).Scan(&current, &history); err != nil {
		t.Fatal(err)
	}
	return current + " | history rows " + history
}

// The reading of the names killed by the CPU limit, through a whole
// analysis: the analysis is the one an analysis with the key off makes of
// the same clone under the same limit (its result, its stored rows, its
// coverage record, its lines), and the comparison says ONE WARN and no
// line.
func TestAnAnalysisWhoseNamesWereStoppedAtTheCPULimitIsUnchanged(t *testing.T) {
	f := newWholeReplaceFixture(t, "ownnamescpu", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, npmAnswer) })
	ctx := context.Background()
	t.Cleanup(func() {
		_, _ = f.store.Pool().Exec(context.Background(), `DELETE FROM aveloxis_data.repo_lockfile_packages WHERE repo_id = $1`, f.repoID)
	})
	cloneDir := t.TempDir()
	bare := BareClonePath(cloneDir, f.repoID)
	if out, err := exec.Command("git", "init", "--bare", "--quiet", bare).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v: %s", err, out)
	}
	// The clone an analysis gets: a small build, and one conda recipe of
	// sixteen megabytes of short lines linked into many directories. No
	// pass reads a recipe; the reading of the names reads every one, which
	// is many times the CPU limit below. A stand-in for `git clone` makes
	// it, with links: a real checkout would write each copy out.
	dep := uniq(t, "own-names-cpu-dep")
	template := writeClone(t, map[string]string{
		"package.json":     `{"name":"root","dependencies":{"` + dep + `":"1.0.0"}}`,
		"requirements.txt": "requests==2.31.0\n",
	})
	if err := os.WriteFile(filepath.Join(template, "meta.yaml"), bytes.Repeat([]byte("a:\n"), (16<<20)/3), 0o600); err != nil {
		t.Fatal(err)
	}
	const links = 150
	bin := t.TempDir()
	script := fmt.Sprintf(`#!/bin/sh
# git clone <bare> <workdir>
mkdir -p "$3" || exit 1
cp %[1]q/package.json %[1]q/requirements.txt "$3"/ || exit 1
i=0
while [ $i -lt %[2]d ]; do
  mkdir "$3/r$i" && ln %[1]q/meta.yaml "$3/r$i/meta.yaml" || exit 1
  i=$((i+1))
done
`, template, links)
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	SetManifestLimits(limitsFromConfig(t, `"manifest_read_cpu_seconds": 1`))
	t.Cleanup(func() { installedManifestLimits.Store(nil) })

	analyse := func(key bool) analysisOutcome {
		t.Helper()
		cfg := loadCollectionJSON(t, fmt.Sprintf(`"repo_clone_dir": %q, "own_package_names_compare": %v`, cloneDir, key))
		var log bytes.Buffer
		p := NewAnalysisPhases(f.store, slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelInfo})), &cfg.Collection, nil, nil)
		p.tempDir = t.TempDir()
		res, err := p.Analyze(ctx, f.repoID)
		if err != nil {
			t.Fatalf("own_package_names_compare %v: Analyze: %v", key, err)
		}
		return f.outcomeOf(t, res, &log)
	}
	analyse(false) // the registry client's once-a-process lines, as above
	off := analyse(false)
	if len(off.Errors) != 0 || len(off.Inventory) != 2 || off.Result.Dependencies == 0 || !strings.Contains(off.Coverage, `analysed=true last_attempt=""`) {
		t.Fatalf("premise: with the key off the analysis of this clone fits the limit and stores its inventory: %+v", off)
	}
	on := analyse(true)
	sameAnalysis(t, "the key off, and on with the reading of the names stopped at the CPU limit", off, on)
	if len(off.Own) != 0 {
		t.Errorf("with the key off the comparison logged %v", off.Own)
	}
	if len(on.Own) != 1 || on.Own[0]["msg"] != ownNamesNotReadMessage || on.Own[0]["level"] != "WARN" ||
		on.Own[0]["result"] != model.InventoryAttemptReadCPULimit || on.Own[0]["manifest_read_cpu_seconds"] != 1.0 {
		t.Errorf("with the key on the comparison logged %v; want ONE WARN that the names were not read, with the CPU limit as its result, and no line", on.Own)
	}
}
