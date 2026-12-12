// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// wb8pTree is round 8's p fixture (WB/r8-B/fx/p.json): pluginManagement
// gives x 2.0, the root asks for y 1.0, a asks for x with no version, and
// the settings include the build at dir (in pluginManagement when
// inPM); more holds the included build's files, by path under dir.
func wb8pTree(dir string, inPM bool, more map[string]string) map[string]string {
	settings := "pluginManagement { \n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '2.0' } }\nincludeBuild('" + dir + "')\ninclude 'a'\n"
	if inPM {
		settings = "pluginManagement { includeBuild('" + dir + "')\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '2.0' } }\n\ninclude 'a'\n"
	}
	f := map[string]string{"settings.gradle": settings, "build.gradle": "plugins { id 'com.example.y' version '1.0' }\n", "a/build.gradle": "plugins { id 'com.example.x' }\n"}
	for rel, body := range more {
		f[dir+"/"+rel] = body
	}
	return f
}

// The whole-branch review of 0.29.315 to 0.29.326, round 8, B8-3 (L10 of
// Z-4): includeNested was set for every included build whose settings
// include a nested path, a library composite with no build logic among
// them (includeBuild('lib'), lib including core:api), so a's versionless
// x was withheld where Gradle 9.9.3 declares pluginManagement's 2.0
// (WB/r8-B/out/oracle-p.txt p10, p11). And B8-4 (Z-4's residual): an
// included build's settings that apply more.gradle, whose include
// 'plugins:conv' nests the script plugin com.example.x, were read as
// including nothing, and a stored 2.0 where Gradle declares no row (p12).
// The included build's tree is walked instead (one bounded, charged walk):
// a precompiled script plugin deeper than the reader's one-level search
// withholds the version, however the settings include its project; none,
// and the version is pluginManagement's.
func TestWB8IncludedBuildNestedOnlyWithANestedScriptPlugin(t *testing.T) {
	x2, y1, withheld := wb4oX+":2.0", wb4oY+":1.0", wb4oX+"/value_not_read"
	p10 := wb8pTree("lib", false, map[string]string{"settings.gradle": "rootProject.name = 'lib'\ninclude 'core:api'\n", "build.gradle": "\n",
		"core/build.gradle": "\n", "core/api/build.gradle": "plugins { id 'java-library' }\n"})
	p10c := wb8pTree("lib", false, map[string]string{"settings.gradle": "rootProject.name = 'lib'\ninclude 'api'\n", "build.gradle": "\n",
		"api/build.gradle": "plugins { id 'java-library' }\n"})
	p11 := wb8pTree("lib", false, map[string]string{"settings.gradle.kts": "rootProject.name = \"lib\"\ninclude(\":core:api\")\n", "build.gradle.kts": "\n",
		"core/build.gradle.kts": "\n", "core/api/build.gradle.kts": "plugins { `java-library` }\n"})
	p12 := wb8pTree("build-logic", true, map[string]string{"settings.gradle": "rootProject.name = 'build-logic'\napply from: 'more.gradle'\n",
		"more.gradle": "include 'plugins:conv'\n", "build.gradle": "\n", "plugins/conv/build.gradle": "plugins { id 'groovy-gradle-plugin' }\n",
		"plugins/conv/src/main/groovy/com.example.x.gradle": "plugins { id 'base' }\n"})
	p13 := wb8pTree("build-logic", true, map[string]string{"settings.gradle": "rootProject.name = 'build-logic'\ndef ps = ['plugins:conv']\nps.each { include(it) }\n",
		"build.gradle": "\n", "plugins/conv/build.gradle": "plugins { id 'groovy-gradle-plugin' }\n",
		"plugins/conv/src/main/groovy/com.example.x.gradle": "plugins { id 'base' }\n"})
	// A Kotlin script plugin three levels down, its settings including
	// nothing nested the reader can see.
	kts := wb8pTree("build-logic", true, map[string]string{"settings.gradle.kts": "rootProject.name = \"build-logic\"\napply(from = \"more.gradle.kts\")\n",
		"more.gradle.kts": "include(\":a:b:conv\")\n", "build.gradle.kts": "\n", "a/b/conv/build.gradle.kts": "plugins { `kotlin-dsl` }\n",
		"a/b/conv/src/main/kotlin/com/example/x.gradle.kts": "plugins { base }\n"})
	wb4oCheck(t, []wb4oCase{
		{"p10 a", p10, "a/build.gradle", x2},
		{"p10 root", p10, "build.gradle", y1},
		{"p10c a", p10c, "a/build.gradle", x2},
		{"p11 a", p11, "a/build.gradle", x2},
		{"p11 root", p11, "build.gradle", y1},
		// Gradle declares no row (p12, p13); withheld, never 2.0.
		{"p12 a", p12, "a/build.gradle", withheld},
		{"p12 root", p12, "build.gradle", y1},
		{"p13 a", p13, "a/build.gradle", withheld},
		{"kts deep a", kts, "a/build.gradle", withheld},
	})
	// The layout the settings make unknown still withholds, as head326
	// did: a moved project directory, a build the included build includes
	// itself, and settings that cannot be read.
	for _, c := range []struct{ name, settings string }{
		{"projectDir", "rootProject.name = 'lib'\ninclude 'api'\nproject(':api').projectDir = file('../elsewhere/api')\n"},
		{"includeBuild", "rootProject.name = 'lib'\nincludeBuild('../other')\n"},
	} {
		f := wb8pTree("lib", false, map[string]string{"settings.gradle": c.settings, "build.gradle": "\n", "api/build.gradle": "\n"})
		if got := wb1Markers(t, f, "a/build.gradle"); got != withheld {
			t.Errorf("%s a: %q; want %q", c.name, got, withheld)
		}
	}
}

// The walk is charged by what it lists (an included build of four times
// the directories costs more), it stops at the first nested script, and a
// script plugin one level down is still the one-level search's (Z-4 p00:
// a's x is the included build's, no row), not a nested one.
func TestWB8IncludedBuildWalkIsChargedAndFindsOnlyDeeperScripts(t *testing.T) {
	lib := func(dirs int) map[string]string {
		more := map[string]string{"settings.gradle": "rootProject.name = 'lib'\n", "build.gradle": "\n"}
		for i := range dirs {
			more[fmt.Sprintf("m%d/sub/src/main/java/X.java", i)] = "class X {}\n"
		}
		return wb8pTree("lib", false, more)
	}
	_, small, _ := wb8Read(t, lib(50), "a/build.gradle")
	rows, big, failure := wb8Read(t, lib(200), "a/build.gradle")
	if failure != nil || !strings.Contains(rows, wb4oX+":2.0") {
		t.Fatalf("200 directories, no script plugin: %q %v; want a's x at 2.0", rows, failure)
	}
	// Each directory listed is charged gradleStepTokens at least: 150
	// more directories of four levels, at least 150 * 4 such steps.
	if big-small < 150*4*gradleStepTokens {
		t.Errorf("work %d for 50 directories, %d for 200: the walk is not charged", small, big)
	}
	// Depth one: the one-level search's script (no row for a's x: it is
	// the included build's plugin).
	one := wb8pTree("build-logic", true, map[string]string{"settings.gradle": "rootProject.name = 'build-logic'\ninclude 'conv'\n", "build.gradle": "\n",
		"conv/build.gradle": "plugins { id 'groovy-gradle-plugin' }\n", "conv/src/main/groovy/com.example.other.gradle": "plugins { id 'base' }\n"})
	if got := wb1Markers(t, one, "a/build.gradle"); got != wb4oX+":2.0" {
		t.Errorf("one level, another id: %q; want %q (oracle-f16b.txt p07)", got, wb4oX+":2.0")
	}
	// A .gradle file outside src/main/groovy deep down is no script plugin.
	notScript := wb8pTree("lib", false, map[string]string{"settings.gradle": "rootProject.name = 'lib'\ninclude 'core:api'\n", "build.gradle": "\n",
		"core/api/build.gradle": "\n", "core/api/gradle/x.gradle": "\n", "core/api/src/test/groovy/x.gradle": "\n"})
	if got := wb1Markers(t, notScript, "a/build.gradle"); got != wb4oX+":2.0" {
		t.Errorf("deep .gradle files that are no script plugins: %q; want %q", got, wb4oX+":2.0")
	}
}

// gradleSettingsMoveProjects's edges: a project directory set or a build
// included makes the layout unknown; includes of any shape do not.
func TestWB8SettingsMoveProjects(t *testing.T) {
	for _, c := range []struct {
		src  string
		want bool
	}{
		{"include 'conv'", false},
		{"include 'plugins:conv'", false},
		{"include name", false},
		{"['p:c'].each { include it }", false},
		{"apply from: 'more.gradle'", false},
		{"project(':conv').projectDir = file('x')", true},
		{"project(\":conv\").projectDir = file(\"x\")", true},
		{"includeBuild('other')", true},
		{"settings.includeBuild(\"other\")", true},
	} {
		e := &gEval{limit: 1 << 40}
		if got := gradleSettingsMoveProjects(e, c.src); got != c.want {
			t.Errorf("%q: %v; want %v", c.src, got, c.want)
		}
		if e.work < len(c.src) {
			t.Errorf("%q: charged %d for %d bytes", c.src, e.work, len(c.src))
		}
	}
}

// What the walk passes over and what it costs (Gradle 9.9.3,
// WB/fix18/fx/oracle-q.txt): a script plugin under a hidden directory is
// no project's (q01: a's x at 2.0, read so); one deep down that the
// settings do not include (q02) or one of another id (q03) is no plugin
// of a's x either (Gradle 2.0), and the reader withholds a's x: whether a
// deep project is included, and which ids its scripts give, is not read
// (the accepted cost, an honest hold, as p06 before it). A directory that
// cannot be listed may hold one: withheld (SR-5), except as root, which
// lists a directory of mode 000.
func TestWB8IncludedBuildWalkEdges(t *testing.T) {
	x2, withheld := wb4oX+":2.0", wb4oX+"/value_not_read"
	lib := func(more map[string]string) map[string]string {
		m := map[string]string{"settings.gradle": "rootProject.name = 'lib'\ninclude 'api'\n", "build.gradle": "\n", "api/build.gradle": "plugins { id 'java-library' }\n"}
		for k, v := range more {
			m[k] = v
		}
		return wb8pTree("lib", false, m)
	}
	script := func(dir, id string) map[string]string {
		return map[string]string{dir + "/build.gradle": "plugins { id 'groovy-gradle-plugin' }\n", dir + "/src/main/groovy/" + id + ".gradle": "plugins { id 'base' }\n"}
	}
	q03 := lib(script("tools/conv", "com.example.other"))
	q03["lib/settings.gradle"] = "rootProject.name = 'lib'\ninclude 'api'\ninclude 'tools:conv'\n"
	wb4oCheck(t, []wb4oCase{
		{"q01 hidden", lib(script(".tools/conv", "com.example.x")), "a/build.gradle", x2},
		{"q02 not included (cost)", lib(script("samples/demo", "com.example.x")), "a/build.gradle", withheld},
		{"q03 another id (cost)", q03, "a/build.gradle", withheld},
	})
	files := lib(map[string]string{"core/locked/X.java": "class X {}\n"})
	root := writeTree(t, files)
	locked := filepath.Join(root, "lib", "core", "locked")
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, "a", "build.gradle"), Options{})
	want := withheld
	if os.Geteuid() == 0 {
		want = x2 // root lists a directory of mode 000: walked whole
	}
	var got []string
	for _, x := range d.Deps {
		if strings.HasSuffix(x.Name, ".gradle.plugin") {
			if x.Version != "" {
				got = append(got, x.Name+":"+x.Version)
			} else {
				got = append(got, x.Name+"/"+x.VersionReason)
			}
		}
	}
	if strings.Join(got, " ") != want {
		t.Errorf("a directory of the included build that cannot be listed: %q (failure %v); want %q", got, d.Failure, want)
	}
}
