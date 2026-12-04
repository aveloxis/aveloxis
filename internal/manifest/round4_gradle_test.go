// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// Review round 4 of the vulnerability program's first part: the Gradle tree.

// R4-M3. Directories whose build files all apply ONE script that itself
// applies many small scripts: every directory took a layer for every small
// script (and a check of each), k directories times k scripts. What the
// shared script and the scripts it applies leave behind is built once and
// taken by reference (gradleBundle): one link per directory.
func r4Fanout(k int) (files map[string]string, reads []string) {
	var all strings.Builder
	files = map[string]string{}
	for i := 0; i < k; i++ {
		fmt.Fprintf(&all, "apply from: 's%d.gradle'\n", i)
		files[fmt.Sprintf("gradle/s%d.gradle", i)] = fmt.Sprintf("ext.a%d = '1.%d'\n", i, i)
	}
	files["gradle/all.gradle"] = all.String()
	for d := 0; d < k; d++ {
		files[fmt.Sprintf("p%d/build.gradle", d)] = "apply from: \"$rootDir/gradle/all.gradle\"\n"
		rel := fmt.Sprintf("p%d/c/build.gradle", d)
		// The last small script's variable: what the scripts assign must
		// reach the project below, through the shared run of layers.
		files[rel] = fmt.Sprintf("dependencies { implementation \"g:a:$a%d\" }\n", k-1)
		reads = append(reads, rel)
	}
	return files, reads
}

// r4Publishing is an honest build of the kind that reads a script again for
// every module: each module sets a property of its own (its artifact's
// name) that the shared publishing script reads.
func r4Publishing(modules, scriptBytes int) (files map[string]string, reads []string) {
	var script strings.Builder
	script.WriteString("apply plugin: 'maven-publish'\ngroup = GROUP\nversion = VERSION_NAME\next.artifact = \"$POM_ARTIFACT_ID\"\n")
	for i := 0; script.Len() < scriptBytes; i++ {
		fmt.Fprintf(&script, "afterEvaluate { project ->\n  publishing {\n    publications {\n      release%d(MavenPublication) {\n        groupId = GROUP\n        artifactId = project.name\n        version = VERSION_NAME\n      }\n    }\n  }\n}\n", i)
	}
	files = map[string]string{
		"settings.gradle":       "rootProject.name = 'app'\n",
		"gradle.properties":     "GROUP=com.example\nVERSION_NAME=1.2.3\nkotlin_version=1.9.0\n",
		"build.gradle":          "allprojects {\n repositories { google(); mavenCentral() }\n}\n",
		"gradle/publish.gradle": script.String(),
	}
	for i := 0; i < modules; i++ {
		var deps strings.Builder
		for d := 0; d < 12; d++ {
			fmt.Fprintf(&deps, "    implementation \"com.example.lib%d:artifact-%d:1.%d.0\"\n", d, i+d, d)
		}
		files[fmt.Sprintf("module%d/gradle.properties", i)] = fmt.Sprintf("POM_ARTIFACT_ID=module-%d\nPOM_NAME=Module %d\n", i, i)
		rel := fmt.Sprintf("module%d/build.gradle", i)
		files[rel] = "plugins {\n  id 'com.android.library'\n  id 'org.jetbrains.kotlin.android'\n}\napply from: \"$rootDir/gradle/publish.gradle\"\n" +
			"android {\n  namespace 'com.example.module'\n  compileSdk 34\n  defaultConfig { minSdk 24 }\n}\ndependencies {\n" + deps.String() +
			"    implementation \"org.jetbrains.kotlin:kotlin-stdlib:$kotlin_version\"\n}\n"
		reads = append(reads, rel)
	}
	return files, reads
}

// R4-M13. An honest build of that kind is read: 1,000 modules of about a
// kilobyte, each reading its own property through a 60 KB script. (Under
// the work allowances of 0.29.210 and 0.29.211, 138 modules were refused.)
func TestAnHonestPublishingBuildIsRead(t *testing.T) {
	files, reads := r4Publishing(1000, 60<<10)
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	for _, rel := range reads {
		got := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
		if got.Failure != nil || len(got.Deps) != 13 {
			t.Fatalf("%s: %d dependencies, failure %v", rel, len(got.Deps), got.Failure)
		}
	}
}
