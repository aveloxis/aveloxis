// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"testing"
)

// The whole-branch review of 0.29.315-0.29.319, round 1, A-1: a file whose
// project the reader cannot place (gradleEvalDeclared's status-unknown
// branch, read alone by readGradleBuildAs) held a loop's declarations as
// the in-build path holds them, but the alone path never looked at the
// hold: the rows outside the loop were stored and the loop's were dropped
// in silence. Gradle 9.9.3 (WB/r1-A/out-or7) declares, for :docs-x whose
// directory the settings move to docs/:
//
//	A01, A02, A04, A05: g:x:1.0 g:a:1.0 g:b:1.0
//	A03:                g:x:1.0 g:a:1.0 g:b:2.0
//
// 0.29.314 stored all three names (value_not_read); 0.29.316 to 0.29.319
// stored g:x alone. The held file is now not read, as in a build.
func TestAFileReadAloneIsNotReadWhenItsEvaluationHoldsInATree(t *testing.T) {
	settings := "rootProject.name='p'\ninclude 'docs-x'\nfindProject(':docs-x').projectDir = new File(settingsDir, 'docs')\n"
	root := "plugins { id 'java-library' }\n"
	for name, docs := range map[string]string{
		"A01 a literal list's each": "dependencies {\n implementation 'g:x:1.0'\n ['a','b'].each { implementation \"g:$it:1.0\" }\n}\n",
		"A02 an ext list's each":    "ext { coreProjects = ['a','b'] }\ndependencies {\n implementation 'g:x:1.0'\n coreProjects.each { implementation \"g:$it:1.0\" }\n}\n",
		"A03 a list given":          "def deps = ['g:a:1.0','g:b:2.0']\ndependencies {\n implementation 'g:x:1.0'\n implementation deps\n}\n",
		"A04 a for loop's variable": "dependencies {\n implementation 'g:x:1.0'\n for (d in ['a','b']) { implementation \"g:$d:1.0\" }\n}\n",
		"A06 a file of no project":  "",
	} {
		t.Run(name, func(t *testing.T) {
			files := map[string]string{"settings.gradle": settings, "build.gradle": root, "docs/build.gradle": "plugins { id 'java-library' }\n" + docs}
			rel := "docs/build.gradle"
			if docs == "" {
				// A06: a build file in a directory that is no project's;
				// Gradle reads nothing from it.
				files = map[string]string{"settings.gradle": "rootProject.name='p'\n", "build.gradle": root,
					"stray/build.gradle": "dependencies {\n implementation 'g:x:1.0'\n ['a','b'].each { implementation \"g:$it:1.0\" }\n}\n"}
				rel = "stray/build.gradle"
			}
			rows, failure := wb1Read(t, files, rel)
			if failure == nil || !errors.Is(failure, errGradleDependencyUnread) || rows != "" {
				t.Errorf("rows %q, failure %v; want the file not read (errGradleDependencyUnread), never g:x alone", rows, failure)
			}
		})
	}
	// Kotlin, A05: listOf(..).forEach { implementation("g:$it:1.0") }.
	files := map[string]string{
		"settings.gradle.kts":   "rootProject.name=\"p\"\ninclude(\"docs-x\")\nfindProject(\":docs-x\")!!.projectDir = File(settingsDir, \"docs\")\n",
		"build.gradle.kts":      "plugins { `java-library` }\n",
		"docs/build.gradle.kts": "plugins { `java-library` }\ndependencies {\n implementation(\"g:x:1.0\")\n listOf(\"a\",\"b\").forEach { implementation(\"g:$it:1.0\") }\n}\n",
	}
	if rows, failure := wb1Read(t, files, "docs/build.gradle.kts"); failure == nil || !errors.Is(failure, errGradleDependencyUnread) || rows != "" {
		t.Errorf("A05: rows %q, failure %v; want the file not read", rows, failure)
	}
	// What must still work: a file read alone with nothing held keeps its
	// rows, each with no version (the status-unknown branch's answer).
	files = map[string]string{"settings.gradle": settings, "build.gradle": root,
		"docs/build.gradle": "plugins { id 'java-library' }\ndependencies {\n implementation 'g:x:1.0'\n implementation 'g:y:2.0'\n}\n"}
	if rows, failure := wb1Read(t, files, "docs/build.gradle"); failure != nil || rows != "g:x/value_not_read g:y/value_not_read" {
		t.Errorf("nothing held: rows %q, failure %v; want g:x and g:y, no version", rows, failure)
	}
}
