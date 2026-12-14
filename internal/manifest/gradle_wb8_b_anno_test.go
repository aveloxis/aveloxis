// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"strings"
	"testing"
)

// wb8Read reads rel of a tree written from files: its rows (wb1Read's
// form), the most work any evaluation of the walk did, and its failure.
func wb8Read(t *testing.T, files map[string]string, rel string) (string, int, error) {
	t.Helper()
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
	var out []string
	for _, x := range d.Deps {
		if x.Version != "" {
			out = append(out, x.Name+":"+x.Version)
		} else {
			out = append(out, x.Name+"/"+x.VersionReason)
		}
	}
	work := 0
	if w.gradle != nil {
		for _, e := range w.gradle.evals {
			work = max(work, e.work)
		}
	}
	if d.Failure == nil {
		return strings.Join(out, " "), work, nil
	}
	return strings.Join(out, " "), work, d.Failure
}

// The whole-branch review of 0.29.315 to 0.29.326, round 8, C8-1 (L10 of
// Z-1): the first phase looked past a leading annotation with
// gradleAnnotationEnd, which scanned an unclosed @a( to the end of the
// file, charged the scan after it and returned "none"; the loop then moved
// on one token, so every later line scanned to the end again: N lines of
// @a( cost N squared (480 KB 14.7 s, 1.8 MB past the child's CPU limit;
// from 20,000 lines the file was refused at the work bound, where head325
// read its dependency row, WB/r8-C/genc.py annocut, annocutkts, annofile).
// The parenthesis's partner now comes from the file's index, so each line
// costs its head: the work at four times the lines is about four times,
// and 20,000 lines read the row.
func TestWB8AnnotationCutOffIsLinear(t *testing.T) {
	for _, c := range []struct {
		name, file, dep, line, want string
	}{
		{"annocut", "build.gradle", "dependencies { implementation 'g:r:1.0' }\n", "@a(\n", "g:r:1.0"},
		{"annocutkts", "build.gradle.kts", "dependencies { implementation(\"g:r:1.0\") }\n", "@a(\n", "g:r:1.0"},
		{"annofile", "build.gradle.kts", "dependencies { implementation(\"g:r:1.0\") }\n", "@file:S(\n", "g:r:1.0"},
		// Cut off after a closed one on each line: the closed one is
		// passed, the open one costs its head.
		{"annomixed", "build.gradle.kts", "dependencies { implementation(\"g:r:1.0\") }\n", "@S(x) @a(\n", "g:r:1.0"},
	} {
		files := func(n int) map[string]string {
			return map[string]string{"settings.gradle": "rootProject.name = 'p'\n", c.file: c.dep + strings.Repeat(c.line, n)}
		}
		rows, small, failure := wb8Read(t, files(2000), c.file)
		if failure != nil || rows != c.want {
			t.Errorf("%s at 2,000 lines: %q %v; want %q", c.name, rows, failure, c.want)
			continue
		}
		rows, big, failure := wb8Read(t, files(8000), c.file)
		if failure != nil || rows != c.want {
			t.Errorf("%s at 8,000 lines: %q %v; want %q", c.name, rows, failure, c.want)
			continue
		}
		if ratio := float64(big) / float64(small+1); ratio > scalingLimit {
			t.Errorf("%s: four times the lines cost %.1f times the work (%d -> %d); linear is about four", c.name, ratio, small, big)
		}
		if rows, _, failure := wb8Read(t, files(20000), c.file); failure != nil || rows != c.want {
			t.Errorf("%s at 20,000 lines: %q %v; want %q (head325 read it)", c.name, rows, failure, c.want)
		}
	}
}

// What must still work (Gradle 9.9.3, WB/r7-Z/out/oracle-z.txt g03, g11;
// WB/fix16/fx/oracle-f16.txt g12-g15): the annotated plugins {} block is
// the first phase's block after the index-based look past the annotation,
// for an annotation of nested parentheses and one with a use-site target,
// and an annotation cut off before a block leaves it unread, as before.
func TestWB8AnnotationPastByTheIndexStillFindsTheBlock(t *testing.T) {
	withheld := wb4oX + "/value_not_read"
	wb4oCheck(t, []wb4oCase{
		// g11's shape with the argument nested: root x 1.0, a none.
		{"nested root", wb7zKts("@Suppress(names = [\"A\", f(\"B\", g(1))]) plugins {\n    id(\"com.example.x\") version \"1.0\"\n}\n"), "build.gradle.kts", wb4oX + ":1.0"},
		{"nested a", wb7zKts("@Suppress(names = [\"A\", f(\"B\", g(1))]) plugins {\n    id(\"com.example.x\") version \"1.0\"\n}\n"), "a/build.gradle.kts", ""},
		// g12's shape: a target and a newline before the annotated block.
		{"target root", wb7zKts("@file:Suppress(\"UnstableApiUsage\")\n@Suppress(\"DSL_SCOPE_VIOLATION\") plugins {\n    id(\"com.example.y\") version \"1.0\"\n}\n"), "build.gradle.kts", wb4oY + ":1.0"},
		{"target a", wb7zKts("@file:Suppress(\"UnstableApiUsage\")\n@Suppress(\"DSL_SCOPE_VIOLATION\") plugins {\n    id(\"com.example.y\") version \"1.0\"\n}\n"), "a/build.gradle.kts", wb4oX + ":2.0"},
		// g03's shape: the root's entry in run { } is not read (S-2), so
		// the child is withheld, never 2.0.
		{"g03 a", wb7zKts("@Suppress(\"DSL_SCOPE_VIOLATION\") plugins {\n    run { id(\"com.example.x\") version \"1.0\" }\n}\n"), "a/build.gradle.kts", withheld},
	})
}

// The first phase stops at the work bound (C8-1's direction: the loop went
// on past it, each annotation charged again): a script past the bound at
// its index costs no more read in two phases than in one (10,000
// annotations of five tokens: 60,000 more without the stop).
func TestWB8FirstPhaseStopsAtTheWorkBound(t *testing.T) {
	content := "plugins { id 'java' }\n" + strings.Repeat("@S(x)\n", 10000)
	run := func(limit int, twoPhase bool) (int, bool) {
		e := newGEval(&gradleTree{root: string(filepath.Separator) + "\x00none"}, "")
		e.staticVars = map[string]string{}
		e.alone, e.limit = true, limit
		path := "\x00build.gradle"
		p := &gProject{path: ":", name: "project", bean: map[string]gVal{}, ext: map[string]gVal{}}
		e.projects[":"] = p
		e.order = []*gProject{p}
		e.runScript(path, content, p, path, nil, twoPhase)
		return e.work, e.over
	}
	one, over1 := run(100, false)
	two, over2 := run(100, true)
	if !over1 || !over2 {
		t.Fatalf("under a bound of 100: over %v (one phase), %v (two)", over1, over2)
	}
	if two != one {
		t.Errorf("past the bound: work %d read in two phases, %d in one; the first phase went on past the bound", two, one)
	}
	// Under no bound the first phase does charge its annotations (the
	// comparison above can see it).
	whole1, _ := run(1<<40, false)
	whole2, _ := run(1<<40, true)
	if whole2 < whole1+10000*5 {
		t.Errorf("under no bound: work %d in two phases, %d in one; the first phase charges its annotations", whole2, whole1)
	}
}
