// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// gradleWriteFiles writes files (a value starting gradleProbeLink is a
// link to the rest) under a new temporary root.
func gradleWriteFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for rel, body := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if target, ok := strings.CutPrefix(body, gradleProbeLink); ok {
			if err := os.Symlink(target, p); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// gradleWork reads path through a new walk: its rows and failure, the
// resolver's work outside any evaluation, and the most any evaluation
// did.
func gradleWork(t *testing.T, root, path string) (d Declarations, outside, eval int) {
	t.Helper()
	w := NewWalk(root, nil)
	defer w.Close()
	d = w.Read(filepath.Join(root, filepath.FromSlash(path)), Options{})
	for _, e := range w.gradle.evals {
		eval = max(eval, e.work)
	}
	return d, w.gradle.fs.outside, eval
}

// Review 53, H1: the walk up from a build file to its build asks every
// directory above it. It is charged to the reading's bound (it runs before
// any evaluation), and it opens each directory once: the directories on
// the way are kept, so each is one step from the one below it, not a walk
// from the clone's root again (which costs about depth/3 walks of the
// whole path in all: 67 at 200 deep).
func TestTheWalkUpIsChargedAndWalksEachDirectoryOnce(t *testing.T) {
	const depth = 200
	leaf := strings.Repeat("d/", depth-1) + "build.gradle"
	root := gradleWriteFiles(t, map[string]string{"settings.gradle": "rootProject.name = 'x'\n", "build.gradle": "",
		leaf: "dependencies { implementation 'g:m:1.0' }\n"})
	d, outside, eval := gradleWork(t, root, leaf)
	if d.Failure != nil {
		t.Fatalf("the build: %v", d.Failure)
	}
	walk := gradleSteps(0, depth)
	t.Logf("outside %d (%.1f walks of the whole path), the evaluation %d", outside, float64(outside)/float64(walk), eval)
	// Each directory above the file is asked three settings names, each an
	// Lstat and a call one step from it (about 6 walks' price in all), and
	// the walk down to it is made once (2): far under 20.
	if outside > 20*walk {
		t.Errorf("the walk up cost %d, %.1f walks of the whole path: a directory is opened again from the root", outside, float64(outside)/float64(walk))
	}
	if outside < walk {
		t.Fatalf("the walk up cost %d, less than one walk of the path (%d): it is not charged", outside, walk)
	}
	was := gradleEvalWorkLimit
	t.Cleanup(func() { gradleEvalWorkLimit = was })
	gradleEvalWorkLimit = max(outside/2, 2*eval)
	if outside <= gradleEvalWorkLimit {
		t.Fatalf("the walk up (%d) is not most of the work (evaluation %d)", outside, eval)
	}
	d, _, _ = gradleWork(t, root, leaf)
	if d.Failure == nil || !errors.Is(d.Failure, errGradleBuildTooCostly) || len(d.Deps) != 0 {
		t.Errorf("past the bound by the walk up alone: %v, %d rows; want errGradleBuildTooCostly and none", d.Failure, len(d.Deps))
	}
}

// Review 53, L1: a call os.Root follows a link in is priced before it is
// made, by the steps os.Root will take: here a build file is a link whose
// target re-walks a 100-deep chain from the clone's root at each of its
// eight ".." (gradleWalkPriced). The same tree with a link straight to the
// file costs eight walks of the chain less.
func TestALinksWalkIsPricedBeforeItIsMade(t *testing.T) {
	const depth = 100
	chain := strings.TrimSuffix(strings.Repeat("c/", depth), "/")
	tree := func(target string) string {
		return gradleWriteFiles(t, map[string]string{"settings.gradle": "include 'p'\n", "build.gradle": "",
			chain + "/x/keep": "", chain + "/build.gradle": "apply plugin: 'java'\ndependencies { implementation 'g:m:1.0' }\n",
			"L": gradleProbeLink + chain, "p/build.gradle": gradleProbeLink + target})
	}
	work := func(target string) int {
		d, outside, eval := gradleWork(t, tree(target), "p/build.gradle")
		if d.Failure != nil || len(d.Deps) != 1 {
			t.Fatalf("%s: %v %+v; want the g:m row", target, d.Failure, d.Deps)
		}
		return outside + eval
	}
	straight := work("../L/build.gradle")
	restarts := work("../L/" + strings.Repeat("x/../", 7) + "build.gradle")
	t.Logf("straight %d, through 8 restarts %d (a walk of the chain %d)", straight, restarts, gradleSteps(0, depth))
	if restarts-straight < 8*gradleSteps(0, depth) {
		t.Errorf("the restarts cost %d more; os.Root walks the %d-deep chain 8 more times (%d each)", restarts-straight, depth, gradleSteps(0, depth))
	}
}

// Review 53, M1: a directory asked for that is a file (a file named
// gradle at the root, a link named gradle to a file, an included build's
// src/main/groovy that is a file) is not there as a directory: an answer,
// and the build is read as Gradle reads it.
func TestAFileWhereADirectoryIsAskedIsNotThere(t *testing.T) {
	build := "apply plugin: 'java'\next.v = findProperty('v') ?: '1.0'\ndependencies { implementation \"g:m:$v\" }\n"
	for name, files := range map[string]map[string]string{
		"a file named gradle":              {"gradle": "#!/bin/sh\n"},
		"gradle a link to a file":          {"wrapper.sh": "#!/bin/sh\n", "gradle": gradleProbeLink + "wrapper.sh"},
		"an included src/main/groovy file": {"logic/settings.gradle": "rootProject.name = 'logic'\n", "logic/src/main/groovy": "not a directory\n"},
	} {
		files["build.gradle"], files["gradle.properties"] = build, "v=2.0\n"
		files["settings.gradle"] = "rootProject.name = 'r'\n"
		if _, ok := files["logic/settings.gradle"]; ok {
			files["settings.gradle"] += "includeBuild 'logic'\n"
		}
		d, _, _ := gradleWork(t, gradleWriteFiles(t, files), "build.gradle")
		if d.Failure != nil || len(d.Deps) != 1 || d.Deps[0].Version != "2.0" {
			t.Errorf("%s: %v %+v; want g:m 2.0", name, d.Failure, d.Deps)
		}
	}
}
