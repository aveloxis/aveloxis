// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/manifest"
)

// 0.29.317: a Gradle project's build file whose name its settings give it
// (buildFileName; Spring's <module>.gradle) is a manifest of the clone, read
// through the real child: its rows carry its own path; and when it is too
// large to read, it is recorded as a manifest that was not read
// (Walk.DeclaredKind), never skipped as no manifest at all. Before, the walk
// offered only build.gradle and build.gradle.kts to the reader (the G0 lab:
// 519 rows, 20.5%, never read).
func TestACustomNamedGradleBuildFileIsAManifestOfTheClone(t *testing.T) {
	write := func(dir string, files map[string]string) {
		t.Helper()
		for rel, text := range files {
			p := filepath.Join(dir, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	settings := "rootProject.name = 'x'\ninclude 'core'\nrootProject.children.each { project ->\n    project.buildFileName = \"${project.name}.gradle\"\n}\n"
	read := func(dir string, heap int64) *manifestDeclared {
		t.Helper()
		run, err := runManifestChild(context.Background(), manifestRequest{Passes: []string{manifestPassDeclarations}, Dir: dir, RemotePomLimit: 5},
			ManifestLimits{CPU: 120 * time.Second, HeapBytes: heap}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil || run == nil || run.decl == nil {
			t.Fatalf("the child gave no declarations: %v", err)
		}
		return run.decl
	}

	dir := t.TempDir()
	write(dir, map[string]string{
		"settings.gradle":  settings,
		"build.gradle":     "",
		"core/core.gradle": "apply plugin: 'java'\ndependencies { implementation 'org.example:core-lib:1.2' }\n",
	})
	decl := read(dir, 1024<<20)
	found := false
	for _, d := range decl.Deps {
		if d.Name == "org.example:core-lib" {
			found = true
			if d.ManifestPath != "core/core.gradle" || d.Version != "1.2" {
				t.Errorf("core-lib: path %q version %q; want core/core.gradle 1.2", d.ManifestPath, d.Version)
			}
		}
	}
	if !found {
		t.Fatalf("core/core.gradle was not read: deps %+v, failed %+v", decl.Deps, decl.Failed)
	}

	// The same file, too large for the room this process has: a manifest
	// that was not read, by its path and the Gradle kind. In this process
	// (the child stops itself at any limit low enough for a 6 MiB build
	// file, whatever its name: measured at 12 to 32 MiB), with the limit
	// set the way the read-bound tests set it.
	big := t.TempDir()
	var b strings.Builder
	b.WriteString("apply plugin: 'java'\ndependencies {\n")
	for b.Len() < 6<<20 {
		b.WriteString("    implementation 'org.example:filler:1.0'\n")
	}
	b.WriteString("}\n")
	write(big, map[string]string{"settings.gradle": settings, "build.gradle": "", "core/core.gradle": b.String()})
	t.Cleanup(func() { cloneReadHeapLimit.Store(0) })
	// The limit is set over the LIVE heap: the refusal collects before it
	// decides (cloneFileRefusal), so a limit over a heap full of an earlier
	// test's garbage left room for the whole file under -race -shuffle (the
	// fourth closing run of 0.29.317: 142,987 rows read, none refused).
	runtime.GC()
	cloneReadHeapLimit.Store(processHeapBytes() + 1<<20)
	decl, err := readManifestDeclarations(big, manifest.Options{}, nil, 0, slog.New(slog.NewTextHandler(io.Discard, nil)), 7)
	cloneReadHeapLimit.Store(0)
	if err != nil {
		t.Fatal(err)
	}
	recorded := false
	for _, f := range decl.Failed {
		if f.Path == "core/core.gradle" {
			recorded = true
			if f.Kind != "build.gradle" {
				t.Errorf("core/core.gradle failed as kind %q; want build.gradle", f.Kind)
			}
		}
	}
	if !recorded {
		t.Errorf("core/core.gradle too large to read is not among the failed: %+v (deps %d)", decl.Failed, len(decl.Deps))
	}
}

// Review of 0.29.317, F1 (a regression), through the real child: a custom
// named build file too large to read is recorded as a manifest that was not
// read, and the rest of the clone is read. Asking whether it was a build file
// started an evaluation that read it: the child stopped at its limit and the
// whole declarations pass was lost (the reviewer's fixture, at 128 MiB).
func TestATooLargeCustomBuildFileCostsTheChildNothingElse(t *testing.T) {
	dir := t.TempDir()
	var b strings.Builder
	b.WriteString("apply plugin: 'java'\ndependencies {\n")
	for b.Len() < 6<<20 {
		b.WriteString("    implementation 'org.example:filler:1.0'\n")
	}
	b.WriteString("}\n")
	for rel, text := range map[string]string{
		"settings.gradle":  "include 'core'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
		"core/core.gradle": b.String(),
		"web/package.json": `{"dependencies": {"left-pad": "1.3.0"}}`,
	} {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	run, err := runManifestChild(context.Background(), manifestRequest{Passes: []string{manifestPassDeclarations}, Dir: dir, RemotePomLimit: 5},
		ManifestLimits{CPU: 120 * time.Second, HeapBytes: 128 << 20}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil || run == nil || run.decl == nil {
		t.Fatalf("the child gave no declarations: %v", err)
	}
	leftPad, recorded := false, false
	for _, d := range run.decl.Deps {
		leftPad = leftPad || d.Name == "left-pad"
	}
	for _, f := range run.decl.Failed {
		recorded = recorded || f.Path == "core/core.gradle"
	}
	if !leftPad || !recorded {
		t.Errorf("left-pad read %v, core/core.gradle recorded as not read %v; want both (failed %+v)", leftPad, recorded, run.decl.Failed)
	}
}

// Review of 0.29.317, F4: a Groovy build file a settings file names
// (core.gradle) is read by the same reader as build.gradle, and is priced
// as one: it was priced as the costliest unmeasured manifest, and refused at
// a room where the same text named build.gradle was read whole.
func TestAGroovyGradleFileIsPricedAsABuildFile(t *testing.T) {
	for _, p := range []string{"core/core.gradle", "x/quality.gradle"} {
		if got, want := readCostFactor(p), readCostFactor("build.gradle"); got != want {
			t.Errorf("readCostFactor(%s) = %d; build.gradle's is %d", p, got, want)
		}
	}
}

// Review of 0.29.317, round 2, R2-2, through the real child: with a root
// build.gradle the build's evaluation runs before the walk reaches a large
// custom-named build file, and it read that file whole (up to
// MaxBuildFileBytes): the child stopped and every pass was lost. The
// evaluator's reads now stop at the process's read bound: the build file is
// noted unread, and the rest of the clone is read (the reviewer's shape
// custom-deps-rootbuild, at 128 MiB).
func TestTheBuildsEvaluationReadsWithinTheChildsBound(t *testing.T) {
	dir := t.TempDir()
	var b strings.Builder
	b.WriteString("apply plugin: 'java'\ndependencies {\n")
	for i := 0; b.Len() < 6<<20; i++ {
		fmt.Fprintf(&b, "    implementation 'g:a%d:1'\n", i)
	}
	b.WriteString("}\n")
	for rel, text := range map[string]string{
		"settings.gradle":  "include 'core'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
		"build.gradle":     "apply plugin: 'java'\ndependencies { implementation 'g:root:1.0' }\n",
		"core/core.gradle": b.String(),
		"web/package.json": `{"dependencies": {"left-pad": "1.3.0"}}`,
	} {
		p := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	run, err := runManifestChild(context.Background(), manifestRequest{Passes: []string{manifestPassDeclarations}, Dir: dir, RemotePomLimit: 5},
		ManifestLimits{CPU: 120 * time.Second, HeapBytes: 128 << 20}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil || run == nil || run.decl == nil {
		t.Fatalf("the child gave no declarations: %v", err)
	}
	leftPad := false
	for _, d := range run.decl.Deps {
		leftPad = leftPad || d.Name == "left-pad"
	}
	recorded := false
	for _, f := range run.decl.Failed {
		recorded = recorded || f.Path == "core/core.gradle"
	}
	if !leftPad || !recorded {
		t.Errorf("left-pad read %v, core/core.gradle recorded as not read %v; want both (failed %+v)", leftPad, recorded, run.decl.Failed)
	}
}
