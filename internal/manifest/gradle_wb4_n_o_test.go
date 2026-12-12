// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "testing"

// Round 4 of the whole-branch review of 0.29.315 to 0.29.322, O-1: an
// included build written as file('x'), "$rootDir/x", rootDir.resolve("x")
// (the spellings of the review of 0.29.318, round 1, R1-1), new File(rootDir,
// 'x'), Kotlin's File(rootDir, "x") or "${settingsDir}/x" was taken for one
// the reader could not read (includeUnread), so the root's written plugin
// version was withheld and the child's pluginManagement version dropped.
// Gradle 9.9.3 declares both (WB/r4-O/out/oracle-o2.txt p1y, p2y, p7y;
// WB/fix9/fx/oracle-w4.txt O1_*), as 0.29.321 stored them. They are read
// now as the literal directory (gradleIncludedBuildDir).
func TestWB4OIncludedBuildLiteralSpellingsAreRead(t *testing.T) {
	for _, c := range []struct {
		name  string
		kts   bool
		files map[string]string
	}{
		{"p1y_groovy_file_incl_root_written", false, map[string]string{"a/build.gradle": "plugins { id 'com.example.x' }\n", "build-logic/build.gradle": "\n", "build-logic/settings.gradle": "rootProject.name = 'build-logic'\n", "build.gradle": "plugins { id 'com.example.y' version '1.0' apply false }\n", "settings.gradle": "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n includeBuild(file('build-logic'))\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n"}},
		{"p2y_kts_rootdir_interp_root_written", true, map[string]string{"a/build.gradle.kts": "plugins { id(\"com.example.x\") }\n", "build-logic/build.gradle": "\n", "build-logic/settings.gradle": "rootProject.name = 'build-logic'\n", "build.gradle.kts": "plugins { id(\"com.example.y\") version \"1.0\" apply false }\n", "settings.gradle.kts": "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n includeBuild(\"$rootDir/build-logic\")\n plugins { id(\"com.example.x\") version \"1.0\" } }\ninclude(\"a\")\n"}},
		{"p7y_kts_rootdir_resolve_root_written", true, map[string]string{"a/build.gradle.kts": "plugins { id(\"com.example.x\") }\n", "build-logic/build.gradle": "\n", "build-logic/settings.gradle": "rootProject.name = 'build-logic'\n", "build.gradle.kts": "plugins { id(\"com.example.y\") version \"1.0\" apply false }\n", "settings.gradle.kts": "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n includeBuild(rootDir.resolve(\"build-logic\"))\n plugins { id(\"com.example.x\") version \"1.0\" } }\ninclude(\"a\")\n"}},
		{"O1_new_file_rootdir", false, map[string]string{"a/build.gradle": "plugins { id 'com.example.x' }\n", "build-logic/build.gradle": "\n", "build-logic/settings.gradle": "rootProject.name = 'build-logic'\n", "build.gradle": "plugins { id 'com.example.y' version '1.0' apply false }\n", "settings.gradle": "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n includeBuild(new File(rootDir, 'build-logic'))\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n"}},
		{"O1_settingsdir_gstring", false, map[string]string{"a/build.gradle": "plugins { id 'com.example.x' }\n", "build-logic/build.gradle": "\n", "build-logic/settings.gradle": "rootProject.name = 'build-logic'\n", "build.gradle": "plugins { id 'com.example.y' version '1.0' apply false }\n", "settings.gradle": "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n includeBuild(\"${settingsDir}/build-logic\")\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n"}},
		{"O1_kt_file_ctor", true, map[string]string{"a/build.gradle.kts": "plugins { id(\"com.example.x\") }\n", "build-logic/build.gradle": "\n", "build-logic/settings.gradle": "rootProject.name = 'build-logic'\n", "build.gradle.kts": "plugins { id(\"com.example.y\") version \"1.0\" apply false }\n", "settings.gradle.kts": "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n includeBuild(File(rootDir, \"build-logic\"))\n plugins { id(\"com.example.x\") version \"1.0\" } }\ninclude(\"a\")\n"}},
		{"O1_kt_file_call", true, map[string]string{"a/build.gradle.kts": "plugins { id(\"com.example.x\") }\n", "build-logic/build.gradle": "\n", "build-logic/settings.gradle": "rootProject.name = 'build-logic'\n", "build.gradle.kts": "plugins { id(\"com.example.y\") version \"1.0\" apply false }\n", "settings.gradle.kts": "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n includeBuild(file(\"build-logic\"))\n plugins { id(\"com.example.x\") version \"1.0\" } }\ninclude(\"a\")\n"}},
		{"O1_cmd_file_top", false, map[string]string{"a/build.gradle": "plugins { id 'com.example.x' }\n", "build-logic/build.gradle": "\n", "build-logic/settings.gradle": "rootProject.name = 'build-logic'\n", "build.gradle": "plugins { id 'com.example.y' version '1.0' apply false }\n", "settings.gradle": "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n plugins { id 'com.example.x' version '1.0' } }\nincludeBuild file('build-logic')\ninclude 'a'\n"}},
	} {
		root, child := "build.gradle", "a/build.gradle"
		if c.kts {
			root, child = "build.gradle.kts", "a/build.gradle.kts"
		}
		if got, want := pluginRows(t, c.files, child), "com.example.x:com.example.x.gradle.plugin:1.0/ build"; got != want {
			t.Errorf("%s %s: %q; want %q", c.name, child, got, want)
		}
		if got, want := pluginRows(t, c.files, root), "com.example.y:com.example.y.gradle.plugin:1.0/ build"; got != want {
			t.Errorf("%s %s: %q; want %q", c.name, root, got, want)
		}
	}
	// A known difference, unchanged: a directory that is not a literal
	// (Signal-Android's rootDir.resolve(libsignalClientPath + "/java") under
	// if (libsignalClientPath is String)) stays an included build the reader
	// cannot read, so the root's written version is withheld and the child's
	// versionless entry gives no row, where Gradle 9.9.3 declares both
	// (oracle-o2.txt p8: the condition is false).
	p8 := map[string]string{"a/build.gradle.kts": "plugins { id(\"com.example.x\") }\n", "build.gradle.kts": "plugins { id(\"com.example.y\") version \"1.0\" apply false }\n", "settings.gradle.kts": "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n \n plugins { id(\"com.example.x\") version \"1.0\" } }\nval p = if (extra.has(\"libPath\")) extra.get(\"libPath\") else null\nif (p is String) {\n  includeBuild(rootDir.resolve(p + \"/java\"))\n}\ninclude(\"a\")\n"}
	if got := pluginRows(t, p8, "a/build.gradle.kts"); got != "" {
		t.Errorf("p8 a/build.gradle.kts: %q; want no row (the include is not read)", got)
	}
	if got, want := pluginRows(t, p8, "build.gradle.kts"), "com.example.y:com.example.y.gradle.plugin:/value_not_read build"; got != want {
		t.Errorf("p8 build.gradle.kts: %q; want %q", got, want)
	}
	// An absolute path is never the clone's directory of that name: Gradle
	// 9.9.3 fails ("Included build '/abs/build-logic' does not exist",
	// WB/fix9/fx/oracle-w4c.txt); the include is not read, so nothing is
	// taken from the clone's abs/build-logic (0.29.322 listed it and stored
	// both versions).
	abs := map[string]string{
		"settings.gradle":                 "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n includeBuild('/abs/build-logic')\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
		"build.gradle":                    "plugins { id 'com.example.y' version '1.0' apply false }\n",
		"a/build.gradle":                  "plugins { id 'com.example.x' }\n",
		"abs/build-logic/settings.gradle": "rootProject.name = 'build-logic'\n",
		"abs/build-logic/build.gradle":    "\n",
	}
	if got := pluginRows(t, abs, "a/build.gradle"); got != "" {
		t.Errorf("an absolute includeBuild path: a/build.gradle %q; want no row", got)
	}
	if got, want := pluginRows(t, abs, "build.gradle"), "com.example.y:com.example.y.gradle.plugin:/value_not_read build"; got != want {
		t.Errorf("an absolute includeBuild path: build.gradle %q; want %q", got, want)
	}
}
