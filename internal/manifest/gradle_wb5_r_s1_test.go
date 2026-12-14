// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "testing"

// wb5s1 are round 5's S fixtures (WB/r5-S/fx/s1.json, and fixer 12's t1,
// t2, t4): an included build
// gradle/plugins whose subproject conv has the script plugin my-conv, the
// root applying my-conv 1.0 and a applying pluginManagement's x 1.0.
var wb5s1 = map[string]map[string]string{
	"t1_parent_trailing_slash": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild(file('gradle/plugins/conv/').parentFile)\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"t2_cmd_brace_same_line": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement {\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' }\n includeBuild 'gradle/plugins' }\ninclude 'a'\n",
	},
	"t4_parent_is_root": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild(file('gradle').parentFile)\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s00_control_plain": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild('gradle/plugins')\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s01_file_topath_resolve": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild(file('gradle').toPath().resolve('plugins').toFile())\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s02_kts_resolve_chain": {
		"a/build.gradle.kts":                                 "plugins { id(\"com.example.x\") }\n",
		"build.gradle.kts":                                   "plugins { id(\"my-conv\") version \"1.0\" }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle.kts":                                "pluginManagement { includeBuild(rootDir.resolve(\"gradle\").resolve(\"plugins\"))\n repositories { maven { url = uri(\"file:///fx/m2\") } }\n plugins { id(\"com.example.x\") version \"1.0\" } }\ninclude(\"a\")\n",
	},
	"s03_rootdir_concat": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild(\"$rootDir/gradle\" + \"/plugins\")\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s04_plain_concat": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild('gradle' + '/plugins')\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s05_file_parent": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild(file('gradle/plugins/conv').parentFile)\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s06_kts_file_resolve": {
		"a/build.gradle.kts":                                 "plugins { id(\"com.example.x\") }\n",
		"build.gradle.kts":                                   "plugins { id(\"my-conv\") version \"1.0\" }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle.kts":                                "pluginManagement { includeBuild(file(\"gradle\").resolve(\"plugins\"))\n repositories { maven { url = uri(\"file:///fx/m2\") } }\n plugins { id(\"com.example.x\") version \"1.0\" } }\ninclude(\"a\")\n",
	},
	"s07_file_trailing_slash": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild(file('gradle/plugins/'))\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s08_file_dot": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild(file('./gradle/plugins'))\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s10_file_interp": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild(file(\"${rootDir}/gradle/plugins\"))\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s11_rootdir_dotdot_in": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild(\"$rootDir/gradle/../gradle/plugins\")\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s12_canonical": {
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"build.gradle":                                       "plugins { id 'my-conv' version '1.0' }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle":                                    "pluginManagement { includeBuild(file('gradle/plugins').canonicalPath)\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s13_wrong_dir_drops_published": {
		"a/build.gradle":  "plugins { id 'com.example.x' }\n",
		"build.gradle":    "plugins { id 'com.example.y' version '1.0' }\n",
		"settings.gradle": "pluginManagement { includeBuild(file('tools').toPath().resolve('plugins').toFile())\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
		"tools/other/src/main/groovy/com.example.y.gradle":   "plugins { id 'base' }\n",
		"tools/plugins/build.gradle":                         "\n",
		"tools/plugins/conv2/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"tools/plugins/conv2/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"tools/plugins/settings.gradle":                      "rootProject.name = 'plugins'\ninclude 'conv2'\n",
	},
	"s13c_control": {
		"a/build.gradle":  "plugins { id 'com.example.x' }\n",
		"build.gradle":    "plugins { id 'com.example.y' version '1.0' }\n",
		"settings.gradle": "pluginManagement { includeBuild('tools/plugins')\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
		"tools/other/src/main/groovy/com.example.y.gradle":   "plugins { id 'base' }\n",
		"tools/plugins/build.gradle":                         "\n",
		"tools/plugins/conv2/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"tools/plugins/conv2/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"tools/plugins/settings.gradle":                      "rootProject.name = 'plugins'\ninclude 'conv2'\n",
	},
	"s14_no_settings_file": {
		"a/build.gradle":                      "plugins { id 'com.example.x' }\n",
		"build.gradle":                        "plugins { id 'my-conv' version '1.0' }\n",
		"conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"settings.gradle":                     "pluginManagement { includeBuild('conv')\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
	},
	"s15_kts_file_new": {
		"a/build.gradle.kts":                                 "plugins { id(\"com.example.x\") }\n",
		"build.gradle.kts":                                   "plugins { id(\"my-conv\") version \"1.0\" }\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"settings.gradle.kts":                                "pluginManagement { includeBuild(File(settingsDir, \"gradle/plugins\"))\n repositories { maven { url = uri(\"file:///fx/m2\") } }\n plugins { id(\"com.example.x\") version \"1.0\" } }\ninclude(\"a\")\n",
	},
}

// Round 5 of the whole-branch review of 0.29.315 to 0.29.323, S-1: the
// includeBuild resolver matched a form as a prefix and ignored what
// followed it, so file('gradle').toPath().resolve('plugins').toFile() (s01),
// Kotlin rootDir.resolve("gradle").resolve("plugins") (s02),
// "$rootDir/gradle" + "/plugins" (s03), 'gradle' + '/plugins' (s04) and
// Kotlin file("gradle").resolve("plugins") (s06) read gradle/ for the
// included build. Gradle 9.9.3 (WB/r5-S/out/oracle-s1.txt) declares no root
// row (my-conv is gradle/plugins' script plugin) and a's x 1.0; the reader
// stored a phantom my-conv 1.0 at the root. In s13 the wrong directory
// (tools/) held a script of the root's published com.example.y, and the
// root's row was dropped where Gradle declares com.example.y 1.0. A form
// followed by more is now an include the reader does not read (head322's
// answer): the root's row is withheld, never a wrong value, never dropped.
//
// What must still work (oracle-s1.txt, each the same as the plain control
// s00): file('x/') s07, file('./x') s08, file("${rootDir}/x") s10,
// "$rootDir/x/../x" s11, .canonicalPath s12, Kotlin File(settingsDir, "x")
// s15, a directory with no settings file s14, and file('x/conv').parentFile
// s05, now read as the directory above.
func TestWB5S1AnIncludeBuildFormFollowedByMoreIsNotRead(t *testing.T) {
	const conv = "my-conv:my-conv.gradle.plugin"
	const x = "com.example.x:com.example.x.gradle.plugin"
	const y = "com.example.y:com.example.y.gradle.plugin"
	controlA := x + ":/value_not_read build"
	for _, c := range []struct{ name, root, a string }{
		{"s01_file_topath_resolve", conv + ":/value_not_read build", ""},
		{"s02_kts_resolve_chain", conv + ":/value_not_read build", ""},
		{"s03_rootdir_concat", conv + ":/value_not_read build", ""},
		{"s04_plain_concat", conv + ":/value_not_read build", ""},
		{"s06_kts_file_resolve", conv + ":/value_not_read build", ""},
		{"s13_wrong_dir_drops_published", y + ":/value_not_read build", ""},
		{"s13c_control", y + ":1.0/ build", x + ":1.0/ build"},
		{"s00_control_plain", "", controlA},
		{"s05_file_parent", "", controlA},
		{"s07_file_trailing_slash", "", controlA},
		{"s08_file_dot", "", controlA},
		{"s10_file_interp", "", controlA},
		{"s11_rootdir_dotdot_in", "", controlA},
		{"s12_canonical", "", controlA},
		{"s14_no_settings_file", "", controlA},
		{"s15_kts_file_new", "", controlA},
		// Fixer 12's (WB/fix12/gen/fx12a.json, fx12b.json; Gradle 9.9.3,
		// WB/fix12/or/oracle-a.txt, oracle-b.txt): file('x/conv/').parentFile
		// and a command form ended by the block's closing brace include
		// gradle/plugins as s00 does; parentFile of a top-level directory is
		// the root build itself, which Gradle refuses (rc 1): not read.
		{"t1_parent_trailing_slash", "", controlA},
		{"t2_cmd_brace_same_line", "", controlA},
		{"t4_parent_is_root", conv + ":/value_not_read build", ""},
	} {
		f, ok := wb5s1[c.name]
		if !ok {
			t.Fatalf("%s: no such fixture", c.name)
		}
		root, a := "build.gradle", "a/build.gradle"
		if _, kts := f["build.gradle.kts"]; kts {
			root, a = "build.gradle.kts", "a/build.gradle.kts"
		}
		if got := pluginRows(t, f, root); got != c.root {
			t.Errorf("%s %s: %q; want %q", c.name, root, got, c.root)
		}
		if got := pluginRows(t, f, a); got != c.a {
			t.Errorf("%s %s: %q; want %q", c.name, a, got, c.a)
		}
	}
}

// The resolver's edges (round 5, S-1): the argument ends at a line end, a
// closing brace or the end of the file as well as at ")"; parentFile of a
// top-level directory is the settings' own directory, never an included
// build of it; an accessor that is not one of the same directory's is not
// followed.
func TestWB5S1IncludedBuildDirEdges(t *testing.T) {
	toks := func(src string) []gradleTok {
		ts := gradleTokens(src, gradleGroovy)
		if len(ts) > 0 && ts[0].kind == 'p' && ts[0].text == "(" {
			ts = ts[1:]
		}
		return ts
	}
	for _, c := range []struct {
		src  string
		want string // "" is not known
	}{
		{"'gradle/plugins'", "gradle/plugins"},
		{"'gradle/plugins' }", "gradle/plugins"},
		{"'gradle/plugins'\ninclude 'a'", "gradle/plugins"},
		{"('gradle/plugins') {\n}", "gradle/plugins"},
		{"('gradle/plugins', { })", "gradle/plugins"},
		{"file('gradle/plugins')", "gradle/plugins"},
		{"(file('gradle/plugins').canonicalFile.absolutePath)", "gradle/plugins"},
		{"(file('gradle/plugins/conv').parentFile)", "gradle/plugins"},
		{"(file('gradle/plugins/').parentFile)", "gradle"},
		{"(file('gradle').parentFile)", ""},
		{"(file('./gradle/').parentFile)", ""},
		{"(file('gradle').parentFile.parentFile)", ""},
		{"(new File(rootDir, 'gradle/plugins').canonicalPath)", "gradle/plugins"},
		{"(File(settingsDir, \"gradle/plugins\").parentFile)", "gradle"},
		{"(file('gradle').name)", ""},
		{"(file('gradle').toPath())", ""},
		{"('gradle/plugins'.trim())", ""},
		{"('gradle' + '/plugins')", ""},
		{"('gradle'.canonicalPath)", ""},
		{"(rootDir.resolve(\"gradle\").resolve(\"plugins\"))", ""},
		{"(\"$rootDir/gradle\" + \"/plugins\")", ""},
	} {
		got, ok := gradleIncludedBuildDir(toks(c.src))
		if !ok {
			got = ""
		}
		if got != c.want {
			t.Errorf("includeBuild %s: %q (%v); want %q", c.src, got, ok, c.want)
		}
	}
}
