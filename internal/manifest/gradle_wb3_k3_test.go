// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"strings"
	"testing"
)

// The whole-branch review of 0.29.315 to 0.29.321, round 3, K-3: a plugins
// {} entry continued on the next line by a call (a newline, then
// .version("1.0") or .apply(false)) was read as the first line alone. The
// statement ends at the newline (gradleStatementSpan), so
// id("com.example.x") NEWLINE .version("1.0") was a versionless entry and
// took pluginManagement's (or the catalogue's) 2.0. Kotlin and Groovy both
// continue an expression over a newline before ".", and Gradle 9.9.3
// declares the version written on the continued line:
//
//	k07  kts, no pluginManagement entry for x   root x:1.0, a y:1.0  (WB/r3-K/out/oracle-k1.txt)
//	k11  kts, pluginManagement x 2.0            root x:1.0, a y:1.0  (oracle-k2.txt)
//	k11g Groovy, the same                       root x:1.0, a y:1.0  (oracle-k2.txt)
//	k12  kts alias(libs.plugins.xp), xp at 2.0  root x:1.0           (oracle-k3.txt)
//	k12g Groovy, the same                       root x:1.0           (oracle-k3.txt)
//	k13  kts .version("1.0") .apply(false)      root x:1.0, a y:1.0  (oracle-k3.txt)
//	k14  kts, the child's entry                 a x:1.0              (oracle-k3.txt)
//	f06  a comment and a blank line between     x:1.0, y:1.0         (WB/fix5/fx/oracle-f5.txt)
//	f05  .apply(false) alone, pm x 2.0          root x:2.0, a y:1.0  (oracle-f5.txt)
//	d02  .version on the line, .apply(false)    root x:1.0, a y:1.0  (WB/r2-G/out/oracle-g5.txt)
//	     on the next (what must still work)
//
// The reader stored 2.0 (k11 to k14, f06), nothing at the root and a
// withheld child (k07). The continuation is now read with the entry, by
// the one reader of the form (gradlePluginRequest). A version there the
// reader cannot read is withheld, as on the entry's own line; and a
// continuation that reader does not read at all leaves the entry's
// version written but unread: withheld, never pluginManagement's or the
// catalogue's (oracle-f5.txt, WB/fix5/fx/oracle-f8.txt):
//
//	f01  .version(System.getProperty("nope") ?: "1.0")  Gradle x:1.0; withheld
//	f02  version "2.0" NEWLINE .version("1.0")          Gradle refuses the script; withheld
//	f08  .version("1.0") NEWLINE .also { }              Gradle x:1.0; withheld (stored 2.0)
//	f08v .also { } alone, pm x 2.0                      Gradle x:2.0; withheld (the cost)
func TestAPluginsEntryContinuedOnTheNextLineIsReadWithIt(t *testing.T) {
	const x, y = "com.example.x:com.example.x.gradle.plugin", "com.example.y:com.example.y.gradle.plugin"
	pmY := map[string]string{"settings.gradle.kts": "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n" +
		" plugins { id(\"com.example.y\") version \"1.0\" } }\ninclude(\"a\")\n", "a/build.gradle.kts": "plugins { id(\"com.example.y\") }\n"}
	pmXY := map[string]string{"settings.gradle.kts": "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n" +
		" plugins { id(\"com.example.x\") version \"2.0\"; id(\"com.example.y\") version \"1.0\" } }\ninclude(\"a\")\n",
		"a/build.gradle.kts": "plugins { id(\"com.example.y\") }\n"}
	pmXYg := map[string]string{"settings.gradle": "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n" +
		" plugins { id 'com.example.x' version '2.0'; id 'com.example.y' version '1.0' } }\ninclude 'a'\n",
		"a/build.gradle": "plugins { id 'com.example.y' }\n"}
	alias := func(settings, settingsBody, file, body string) map[string]string {
		return map[string]string{settings: settingsBody, "gradle/libs.versions.toml": "[plugins]\nxp = { id = \"com.example.x\", version = \"2.0\" }\n",
			file: body}
	}
	k07 := wb2Build(pmY, map[string]string{"build.gradle.kts": "plugins {\n    id(\"com.example.x\")\n        .version(\"1.0\")\n}\n"})
	k11 := wb2Build(pmXY, map[string]string{"build.gradle.kts": "plugins {\n    id(\"com.example.x\")\n        .version(\"1.0\")\n}\n"})
	k11g := wb2Build(pmXYg, map[string]string{"build.gradle": "plugins {\n    id('com.example.x')\n        .version('1.0')\n}\n"})
	k12 := alias("settings.gradle.kts", "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n }\ninclude(\"a\")\n",
		"build.gradle.kts", "plugins {\n    alias(libs.plugins.xp)\n        .version(\"1.0\")\n}\n")
	k12g := alias("settings.gradle", "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n }\ninclude 'a'\n",
		"build.gradle", "plugins {\n    alias(libs.plugins.xp)\n        .version('1.0')\n}\n")
	k13 := wb2Build(pmXY, map[string]string{"build.gradle.kts": "plugins {\n    id(\"com.example.x\")\n        .version(\"1.0\")\n        .apply(false)\n}\n"})
	k14 := wb2Build(pmXY, map[string]string{"build.gradle.kts": "", "a/build.gradle.kts": "plugins {\n    id(\"com.example.x\")\n        .version(\"1.0\")\n}\n"})
	f06 := wb2Build(pmXY, map[string]string{"a/build.gradle.kts": "", "build.gradle.kts": "plugins {\n    id(\"com.example.x\") // the x plugin\n\n" +
		"        .version(\"1.0\") /* pinned */\n    id(\"com.example.y\")\n}\n"})
	f05 := wb2Build(pmXY, map[string]string{"build.gradle.kts": "plugins {\n    id(\"com.example.x\")\n        .apply(false)\n}\n"})
	d02 := wb2Build(pmY, map[string]string{"build.gradle.kts": "plugins {\n    id(\"com.example.x\").version(\"1.0\")\n        .apply(false)\n}\n"})
	f01 := wb2Build(pmXY, map[string]string{"build.gradle.kts": "plugins {\n    id(\"com.example.x\")\n        .version(System.getProperty(\"nope\") ?: \"1.0\")\n}\n"})
	f02 := wb2Build(pmXY, map[string]string{"build.gradle.kts": "plugins {\n    id(\"com.example.x\") version \"2.0\"\n        .version(\"1.0\")\n}\n"})
	f08 := wb2Build(pmXY, map[string]string{"build.gradle.kts": "plugins {\n    id(\"com.example.x\")\n        .version(\"1.0\")\n        .also { }\n}\n"})
	f08v := wb2Build(pmXY, map[string]string{"build.gradle.kts": "plugins {\n    id(\"com.example.x\")\n        .also { }\n}\n"})
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  string
	}{
		{"k07 root", k07, "build.gradle.kts", x + ":1.0"},
		{"k07 a", k07, "a/build.gradle.kts", y + ":1.0"},
		{"k11 root", k11, "build.gradle.kts", x + ":1.0"},
		{"k11 a", k11, "a/build.gradle.kts", y + ":1.0"},
		{"k11g root", k11g, "build.gradle", x + ":1.0"},
		{"k11g a", k11g, "a/build.gradle", y + ":1.0"},
		{"k12 root", k12, "build.gradle.kts", x + ":1.0"},
		{"k12g root", k12g, "build.gradle", x + ":1.0"},
		{"k13 root", k13, "build.gradle.kts", x + ":1.0"},
		{"k13 a", k13, "a/build.gradle.kts", y + ":1.0"},
		{"k14 a", k14, "a/build.gradle.kts", x + ":1.0"},
		{"f06 root", f06, "build.gradle.kts", x + ":1.0 " + y + ":1.0"},
		{"f05 root", f05, "build.gradle.kts", x + ":2.0"},
		{"f05 a", f05, "a/build.gradle.kts", y + ":1.0"},
		{"d02 root", d02, "build.gradle.kts", x + ":1.0"},
		{"d02 a", d02, "a/build.gradle.kts", y + ":1.0"},
		{"f01 root", f01, "build.gradle.kts", x + "/value_not_read"},
		{"f01 a", f01, "a/build.gradle.kts", y + ":1.0"},
		{"f02 root", f02, "build.gradle.kts", x + "/value_not_read"},
		{"f08 root", f08, "build.gradle.kts", x + "/value_not_read"},
		{"f08 a", f08, "a/build.gradle.kts", y + ":1.0"},
		{"f08v root", f08v, "build.gradle.kts", x + "/value_not_read"},
	} {
		if got := wb1Markers(t, c.files, c.rel); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// K-3's continuation scan (pluginContinued) is charged: each line end it
// skips and each token it copies counts against the work bound. An entry
// followed by 2,000 continued lines, each after a blank line, costs at
// least 2,000 x 8 more than the same lines after a statement that is no
// plugins {} entry (their work is otherwise equal but for the entry
// itself): 3 a line for the line ends skipped, 6 for the tokens copied.
func TestAPluginsEntrysContinuationIsCharged(t *testing.T) {
	const n = 2000
	work := func(first string) int {
		body := "plugins {\n    " + first + "\n" + strings.Repeat("\n        .apply(false)\n", n) + "}\n"
		root := writeTree(t, map[string]string{"settings.gradle.kts": "include(\"a\")\n", "build.gradle.kts": body, "a/build.gradle.kts": ""})
		tr := newGradleTree(root, nil)
		defer tr.Close()
		return tr.evalFor(filepath.Join(root, "build.gradle.kts")).work
	}
	if entry, other := work("id(\"com.example.x\")"), work("println(\"x\")"); entry-other < n*8 {
		t.Errorf("an entry with %d continued lines charged %d more than a statement that is no entry; want at least %d", n, entry-other, n*8)
	}
}
