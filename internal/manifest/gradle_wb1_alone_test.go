// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// wb1Read reads one file of a tree through the walk: its rows (name:version
// or name/<reason>, sorted) and its failure.
func wb1Read(t *testing.T, files map[string]string, rel string) (string, error) {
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
	sort.Strings(out)
	if d.Failure == nil {
		return strings.Join(out, " "), nil // a nil *ReadError is no failure
	}
	return strings.Join(out, " "), d.Failure
}

// The whole-branch review of 0.29.315-0.29.319, round 1, A-1: a file whose
// project the reader cannot place (gradleEvalDeclared's status-unknown
// branch, read alone) held a loop's declarations as the in-build path
// holds them, but the alone read never looked at the hold: the rows
// outside the loop were stored and the loop's were dropped in silence.
// Gradle 9.9.3 (WB/r1-A/out-or7) declares, for :docs-x whose directory the
// settings move to docs/:
//
//	A01, A02, A04, A05: g:x:1.0 g:a:1.0 g:b:1.0
//	A03:                g:x:1.0 g:a:1.0 g:b:2.0
//
// 0.29.314 stored all three names (value_not_read); 0.29.316 to 0.29.319
// stored g:x alone. readGradleBuildAlone now says the file is held, and
// gradleEvalDeclared answers that as it does for a file of a build.
func TestAFileReadAloneSaysWhenItsEvaluationHolds(t *testing.T) {
	for name, c := range map[string]struct {
		content string
		kotlin  bool
	}{
		"A01 a literal list's each": {"dependencies {\n implementation 'g:x:1.0'\n ['a','b'].each { implementation \"g:$it:1.0\" }\n}\n", false},
		"A02 an ext list's each":    {"ext { coreProjects = ['a','b'] }\ndependencies {\n implementation 'g:x:1.0'\n coreProjects.each { implementation \"g:$it:1.0\" }\n}\n", false},
		"A03 a list given":          {"def deps = ['g:a:1.0','g:b:2.0']\ndependencies {\n implementation 'g:x:1.0'\n implementation deps\n}\n", false},
		"A04 a for loop's variable": {"dependencies {\n implementation 'g:x:1.0'\n for (d in ['a','b']) { implementation \"g:$d:1.0\" }\n}\n", false},
		"A05 Kotlin's forEach":      {"dependencies {\n implementation(\"g:x:1.0\")\n listOf(\"a\",\"b\").forEach { implementation(\"g:$it:1.0\") }\n}\n", true},
	} {
		if _, err := readGradleBuildAlone("plugins { id 'java-library' }\n"+c.content, c.kotlin); err == nil || !errors.Is(err, errGradleDependencyUnread) {
			t.Errorf("%s: %v; want errGradleDependencyUnread", name, err)
		}
	}
	// What must still work: a file with nothing held reads, every row.
	b, err := readGradleBuildAlone("dependencies {\n implementation 'g:x:1.0'\n implementation 'g:y:2.0'\n}\n", false)
	if err != nil || len(gradleNames(b)) != 2 {
		t.Errorf("nothing held: %v, %v; want g:x and g:y read", err, gradleNames(b))
	}
	// And the name inventory keeps what it read, as before.
	if names := parseBuildGradle("dependencies {\n implementation 'g:x:1.0'\n ['a','b'].each { implementation \"g:$it:1.0\" }\n}\n"); len(names) != 1 || names[0] != "g:x" {
		t.Errorf("name inventory: %v; want g:x, as before", names)
	}
}

// The review's A-2: evValueUnread answered the name it as a closure's own
// it (inside another object's closure) before asking the locals, so a
// Kotlin loop variable named it was neither read nor held: its
// declarations were dropped in silence, where a variable of any other name
// holds the file. Gradle 9.9.3 (WB/r1-A/out-or2) declares:
//
//	I04 for (it: String in listOf("g:a:1.0")) { implementation(it) }   g:a:1.0
//	I05 for (it in listOf("g:a:1.0", "g:b:2.0")) { implementation(it) }
//	    implementation("g:x:1.0")                                      g:a:1.0 g:b:2.0 g:x:1.0
//	K02 for (it in listOf("a")) { implementation("g:$it:1.0") }       g:a:1.0
//	K04 ... implementation(group = "g", name = it, version = "1.0")    g:a:1.0
//
// 0.29.314 read each (it read loops); 0.29.316 to 0.29.319 stored nothing
// (I05: g:x alone). K05, the same as K04 with a variable named x, is
// held: the control.
func TestAKotlinLoopVariableNamedItIsHeldAsAnyOther(t *testing.T) {
	head := "plugins { `java-library` }\n"
	for name, deps := range map[string]string{
		"I04": "dependencies { for (it: String in listOf(\"g:a:1.0\")) { implementation(it) } }\n",
		"I05": "dependencies { for (it in listOf(\"g:a:1.0\", \"g:b:2.0\")) { implementation(it) }\n implementation(\"g:x:1.0\") }\n",
		"K02": "dependencies { for (it in listOf(\"a\")) { implementation(\"g:$it:1.0\") } }\n",
		"K04": "dependencies { for (it in listOf(\"a\")) { implementation(group = \"g\", name = it, version = \"1.0\") } }\n",
		"K05": "dependencies { for (x in listOf(\"a\")) { implementation(group = \"g\", name = x, version = \"1.0\") } }\n",
	} {
		rows, failure := wb1Read(t, map[string]string{"settings.gradle.kts": "rootProject.name=\"p\"\n", "build.gradle.kts": head + deps}, "build.gradle.kts")
		if failure == nil || !errors.Is(failure, errGradleDependencyUnread) || rows != "" {
			t.Errorf("%s: rows %q, failure %v; want the file not read (errGradleDependencyUnread)", name, rows, failure)
		}
	}
	// What must still work: a local val named it with a value the reader
	// reads gives its row (Gradle 9.9.3 declares g:a:1.0;
	// WB/fix1/oracle/out-a2, V01), and a closure's own it in a forEach is
	// held as before (Gradle declares g:a:1.0, V02).
	rows, failure := wb1Read(t, map[string]string{"settings.gradle.kts": "rootProject.name=\"p\"\n",
		"build.gradle.kts": head + "dependencies { val it = \"g:a:1.0\"\n implementation(it) }\n"}, "build.gradle.kts")
	if failure != nil || rows != "g:a:1.0" {
		t.Errorf("val it = a coordinate: rows %q, failure %v; want g:a:1.0", rows, failure)
	}
	rows, failure = wb1Read(t, map[string]string{"settings.gradle.kts": "rootProject.name=\"p\"\n",
		"build.gradle.kts": head + "dependencies { listOf(\"g:a:1.0\").forEach { implementation(it) } }\n"}, "build.gradle.kts")
	if failure == nil || !errors.Is(failure, errGradleDependencyUnread) || rows != "" {
		t.Errorf("forEach's own it: rows %q, failure %v; want the file not read", rows, failure)
	}
}
