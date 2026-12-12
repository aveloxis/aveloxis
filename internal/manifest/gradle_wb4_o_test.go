// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"strings"
	"testing"
)

const (
	wb4oX = "com.example.x:com.example.x.gradle.plugin"
	wb4oY = "com.example.y:com.example.y.gradle.plugin"
)

// wb4oPM is the settings of the round-4 O fixtures: pluginManagement gives
// x 2.0 and y 1.0, and the project a is included.
var (
	wb4oPM = "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n" +
		" plugins { id(\"com.example.x\") version \"2.0\"; id(\"com.example.y\") version \"1.0\" } }\ninclude(\"a\")\n"
	wb4oPMg = "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n" +
		" plugins { id 'com.example.x' version '2.0'; id 'com.example.y' version '1.0' } }\ninclude 'a'\n"
)

func wb4oKts(root, a string) map[string]string {
	return map[string]string{"settings.gradle.kts": wb4oPM, "build.gradle.kts": root, "a/build.gradle.kts": a}
}

func wb4oGroovy(root, a string) map[string]string {
	return map[string]string{"settings.gradle": wb4oPMg, "build.gradle": root, "a/build.gradle": a}
}

type wb4oCase struct {
	name  string
	files map[string]string
	rel   string
	want  string
}

func wb4oCheck(t *testing.T, cases []wb4oCase) {
	t.Helper()
	for _, c := range cases {
		if got := wb1Markers(t, c.files, c.rel); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// The whole-branch review of 0.29.315 to 0.29.322, round 4, O-3(b): a
// plugins {} entry continued on the next line by what pluginContinued did
// not follow, a trailing "." (id("x"). NEWLINE version("1.0")), a Kotlin
// infix version split from its value (id("x") version NEWLINE "1.0") or a
// safe call (NEWLINE ?.version("1.0")), was read as its first line alone:
// the root's entry was refused (no row, nothing on the classpath, so the
// child took pluginManagement's 2.0) or versionless (pluginManagement's
// 2.0). A safe call on the entry's own line was refused too. Gradle 9.9.3
// reads `?.` as `.` and follows each of these (WB/r4-O/out/oracle-o1.txt,
// oracle-o4.txt; WB/fix8/fx/oracle-w.txt):
//
//	o01  kts trailing dot           root x:1.0, a none        (reader: a x:2.0)
//	o01g Groovy trailing dot        root x:1.0, a none        (reader: a x:2.0)
//	o02  kts infix split            root x:1.0, a none        (reader: a x:2.0)
//	o11  kts NEWLINE ?.version      root x:1.0, a y:1.0       (reader: root x:2.0)
//	o11g Groovy, the same           root x:1.0, a y:1.0       (reader: root x:2.0)
//	r3   kts, the child asks for x  root x:1.0, a none        (reader: root x:2.0)
//	r4   Groovy ?.version same line root x:1.0, a none        (reader: a x:2.0)
//	w4   kts infix split, then apply false   root x:1.0, a y:1.0
//	w5   kts trailing dot, then apply(false) root x:2.0, a y:1.0
//	w6   Groovy trailing dot in the child    a x:1.0
//	w7   kts ?.version, NEWLINE ?.apply(false)  root x:1.0, a none
//	w9   kts NEWLINE .version("1.0"). NEWLINE apply(false)  root x:1.0, a none
//	     (a continued line that itself ends in ".": WB/fix8/fx/oracle-w3.txt)
//
// What must still work (oracle-o1.txt): o04 (a comment line between), o06
// (the next line another entry), o10 (infix version, NEWLINE .apply).
func TestWB4OPluginsEntryFollowedPastATrailingDotAnInfixVersionOrASafeCall(t *testing.T) {
	o01 := wb4oKts("plugins {\n    id(\"com.example.x\").\n        version(\"1.0\")\n}\n", "plugins { id(\"com.example.x\") }\n")
	o01g := wb4oGroovy("plugins {\n    id('com.example.x').\n        version('1.0')\n}\n", "plugins { id 'com.example.x' }\n")
	o02 := wb4oKts("plugins {\n    id(\"com.example.x\") version\n        \"1.0\"\n}\n", "plugins { id(\"com.example.x\") }\n")
	o11 := wb4oKts("plugins {\n    id(\"com.example.x\")\n        ?.version(\"1.0\")\n}\n", "plugins { id(\"com.example.y\") }\n")
	o11g := wb4oGroovy("plugins {\n    id('com.example.x')\n        ?.version('1.0')\n}\n", "plugins { id 'com.example.y' }\n")
	r3 := wb4oKts("plugins {\n    id(\"com.example.x\")\n        ?.version(\"1.0\")\n}\n", "plugins { id(\"com.example.x\") }\n")
	r4 := wb4oGroovy("plugins {\n    id('com.example.x')?.version('1.0')\n}\n", "plugins { id 'com.example.x' }\n")
	w4 := wb4oKts("plugins {\n    id(\"com.example.x\") version\n        \"1.0\" apply false\n}\n", "plugins { id(\"com.example.y\") }\n")
	w5 := wb4oKts("plugins {\n    id(\"com.example.x\").\n        apply(false)\n}\n", "plugins { id(\"com.example.y\") }\n")
	w6 := wb4oGroovy("", "plugins {\n    id('com.example.x').\n        version('1.0')\n}\n")
	w7 := wb4oKts("plugins {\n    id(\"com.example.x\")?.version(\"1.0\")\n        ?.apply(false)\n}\n", "plugins { id(\"com.example.x\") }\n")
	w9 := wb4oKts("plugins {\n    id(\"com.example.x\")\n        .version(\"1.0\").\n        apply(false)\n}\n", "plugins { id(\"com.example.x\") }\n")
	o04 := wb4oKts("plugins {\n    id(\"com.example.x\")\n    // pinned below\n        .version(\"1.0\")\n}\n", "plugins { id(\"com.example.y\") }\n")
	o06 := wb4oKts("plugins {\n    id(\"com.example.y\")\n    id(\"com.example.x\")\n        .version(\"1.0\")\n}\n", "")
	o10 := wb4oKts("plugins {\n    id(\"com.example.x\") version \"1.0\"\n        .apply(false)\n}\n", "plugins { id(\"com.example.y\") }\n")
	wb4oCheck(t, []wb4oCase{
		{"o01 root", o01, "build.gradle.kts", wb4oX + ":1.0"},
		{"o01 a", o01, "a/build.gradle.kts", ""},
		{"o01g root", o01g, "build.gradle", wb4oX + ":1.0"},
		{"o01g a", o01g, "a/build.gradle", ""},
		{"o02 root", o02, "build.gradle.kts", wb4oX + ":1.0"},
		{"o02 a", o02, "a/build.gradle.kts", ""},
		{"o11 root", o11, "build.gradle.kts", wb4oX + ":1.0"},
		{"o11 a", o11, "a/build.gradle.kts", wb4oY + ":1.0"},
		{"o11g root", o11g, "build.gradle", wb4oX + ":1.0"},
		{"o11g a", o11g, "a/build.gradle", wb4oY + ":1.0"},
		{"r3 root", r3, "build.gradle.kts", wb4oX + ":1.0"},
		{"r3 a", r3, "a/build.gradle.kts", ""},
		{"r4 root", r4, "build.gradle", wb4oX + ":1.0"},
		{"r4 a", r4, "a/build.gradle", ""},
		{"w4 root", w4, "build.gradle.kts", wb4oX + ":1.0"},
		{"w4 a", w4, "a/build.gradle.kts", wb4oY + ":1.0"},
		{"w5 root", w5, "build.gradle.kts", wb4oX + ":2.0"},
		{"w5 a", w5, "a/build.gradle.kts", wb4oY + ":1.0"},
		{"w6 a", w6, "a/build.gradle", wb4oX + ":1.0"},
		{"w7 root", w7, "build.gradle.kts", wb4oX + ":1.0"},
		{"w7 a", w7, "a/build.gradle.kts", ""},
		{"w9 root", w9, "build.gradle.kts", wb4oX + ":1.0"},
		{"w9 a", w9, "a/build.gradle.kts", ""},
		{"o04 root", o04, "build.gradle.kts", wb4oX + ":1.0"},
		{"o04 a", o04, "a/build.gradle.kts", wb4oY + ":1.0"},
		{"o06 root", o06, "build.gradle.kts", wb4oX + ":1.0 " + wb4oY + ":1.0"},
		{"o10 root", o10, "build.gradle.kts", wb4oX + ":1.0"},
		{"o10 a", o10, "a/build.gradle.kts", wb4oY + ":1.0"},
	})
}

// Round 4, O-3(a): an entry gradlePluginRequest refuses (more on its line
// than id(..) [version ..] [apply ..]) was neither a row nor on the
// project's classpath, so a child's versionless entry took
// pluginManagement's 2.0 where Gradle 9.9.3 declares none. The entry is now
// read as its id with a version written and not read (withheld), as a
// continuation the reader does not read is (K-3), so the plugin is on the
// project's classpath; an entry whose id is not read either marks the
// project (markLogicPlugin: it may be any plugin). Gradle 9.9.3
// (WB/r4-O/out/oracle-o4.txt, oracle-o1.txt; WB/fix8/fx/oracle-w.txt):
//
//	r1   kts id("x").version("1.0").also { }   root x:1.0, a none  -> root withheld, a none
//	r2   kts id("x").also { }                  root x:2.0, a none  -> root withheld, a none
//	o02g Groovy infix split                    the script refused  -> root withheld, a none
//	w1   kts id("com.example." + "x")          root x:2.0, a none  -> root none, a withheld
//
// What must still work (oracle-o1.txt, o15): an entry continued by what the
// reader does not read stays withheld and its child's other plugin stays.
func TestWB4OAnUnreadPluginsEntryIsOnTheProjectsClasspath(t *testing.T) {
	r1 := wb4oKts("plugins {\n    id(\"com.example.x\").version(\"1.0\").also { }\n}\n", "plugins { id(\"com.example.x\") }\n")
	r2 := wb4oKts("plugins {\n    id(\"com.example.x\").also { }\n}\n", "plugins { id(\"com.example.x\") }\n")
	o02g := wb4oGroovy("plugins {\n    id 'com.example.x' version\n        '1.0'\n}\n", "plugins { id 'com.example.x' }\n")
	w1 := wb4oKts("plugins {\n    id(\"com.example.\" + \"x\")\n}\n", "plugins { id(\"com.example.x\") }\n")
	o15 := wb4oKts("plugins {\n    id(\"com.example.x\") version \"1.0\"\n        .also { }\n}\n", "plugins { id(\"com.example.y\") }\n")
	wb4oCheck(t, []wb4oCase{
		{"r1 root", r1, "build.gradle.kts", wb4oX + "/value_not_read"},
		{"r1 a", r1, "a/build.gradle.kts", ""},
		{"r2 root", r2, "build.gradle.kts", wb4oX + "/value_not_read"},
		{"r2 a", r2, "a/build.gradle.kts", ""},
		{"o02g root", o02g, "build.gradle", wb4oX + "/value_not_read"},
		{"o02g a", o02g, "a/build.gradle", ""},
		{"w1 root", w1, "build.gradle.kts", ""},
		{"w1 a", w1, "a/build.gradle.kts", wb4oX + "/value_not_read"},
		{"o15 root", o15, "build.gradle.kts", wb4oX + "/value_not_read"},
		{"o15 a", o15, "a/build.gradle.kts", wb4oY + ":1.0"},
	})
}

// Round 4, O-2: an alias(..) whose catalogue entry the reader does not
// know (a catalogue it leaves unread: an escape, M-3; a declaring block
// under an undecided condition, M-2; a settings entry with a version it
// does not read) gave no row and returned before the project's classpath
// was recorded, so a child's versionless entry took pluginManagement's 2.0
// (v1, v2, w8), or pluginManagement's 1.0 beside an included build whose
// script the alias may name (u1, u2), where Gradle 9.9.3 declares none
// (WB/r4-O/out/oracle-o6.txt, oracle-o5.txt; WB/fix8/fx/oracle-w2.txt).
// The project is now marked (markLogicPlugin): the alias may be any
// plugin. The child's version is withheld. v0, the catalogue read, must
// still give the root's 1.0 and the child none.
func TestWB4OAnUnresolvedPluginAliasMarksTheProject(t *testing.T) {
	pm2 := "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n plugins { id 'com.example.x' version '2.0' } }\ninclude 'a'\n"
	toml := func(note string) string {
		return "[versions]\nnote = \"" + note + "\"\n[plugins]\nxp = { id = \"com.example.x\", version = \"1.0\" }\n"
	}
	child := "plugins { id 'com.example.x' }\n"
	rootAlias := "plugins { alias(libs.plugins.xp) apply false }\n"
	v0 := map[string]string{"settings.gradle": pm2, "gradle/libs.versions.toml": toml("ab"), "build.gradle": rootAlias, "a/build.gradle": child}
	v1 := map[string]string{"settings.gradle": pm2, "gradle/libs.versions.toml": toml("a\\u0062"), "build.gradle": rootAlias, "a/build.gradle": child}
	v2 := map[string]string{"settings.gradle": pm2 + "if (System.getenv('NOPE_X_UNSET') != null) {\n" +
		"  dependencyResolutionManagement { versionCatalogs { libs { version('note', '2') } } }\n}\n",
		"gradle/libs.versions.toml": toml("ab"), "build.gradle": rootAlias, "a/build.gradle": child}
	w8 := map[string]string{"settings.gradle": pm2 + "dependencyResolutionManagement { versionCatalogs { libs { " +
		"plugin('xp', 'com.example.x').version(System.getenv('NOPE_X_UNSET') ?: '1.0') } } }\n",
		"build.gradle": rootAlias, "a/build.gradle": child}
	conv := func(settingsTail, note string) map[string]string {
		return map[string]string{
			"settings.gradle": "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n plugins { id 'com.example.x' version '1.0' } }\n" +
				"includeBuild('conv')\ninclude 'a'\n" + settingsTail,
			"gradle/libs.versions.toml":           "[versions]\nnote = \"" + note + "\"\n[plugins]\nxp = { id = \"my.conv\", version = \"1.0\" }\n",
			"build.gradle":                        "plugins { alias(libs.plugins.xp) }\n",
			"a/build.gradle":                      child,
			"conv/settings.gradle":                "rootProject.name = 'conv'\n",
			"conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\nrepositories { maven { url \"file:///fx/m2\" } }\ndependencies { implementation 'org.example.plugins:real-x:1.0' }\n",
			"conv/src/main/groovy/my.conv.gradle": "plugins { id 'base' }\n",
		}
	}
	u1 := conv("", "a\\u0062")
	u2 := conv("if (System.getenv('NOPE_X_UNSET') != null) {\n  dependencyResolutionManagement { versionCatalogs { libs { version('note', '2') } } }\n}\n", "ab")
	wb4oCheck(t, []wb4oCase{
		{"v0 root", v0, "build.gradle", wb4oX + ":1.0"},
		{"v0 a", v0, "a/build.gradle", ""},
		{"v1 a", v1, "a/build.gradle", wb4oX + "/value_not_read"},
		{"v2 a", v2, "a/build.gradle", wb4oX + "/value_not_read"},
		{"w8 a", w8, "a/build.gradle", wb4oX + "/value_not_read"},
		{"u1 a", u1, "a/build.gradle", wb4oX + "/value_not_read"},
		{"u2 a", u2, "a/build.gradle", wb4oX + "/value_not_read"},
	})
}

// Round 4, O-1 (the reader's part): a Kotlin DSL accessor (`kotlin-dsl`,
// embeddedKotlin(..), kotlin(..)) under settings that include a build the
// reader could not read marked the project as if the included build might
// define it, so a child's versionless entry was withheld (p9: a's
// com.example.x at pluginManagement's 1.0, given by 0.29.321, gone at
// 0.29.322). Those plugins come from the Gradle distribution or the Kotlin
// project, never from an included build: no mark. Gradle could not run p9
// offline (the kotlin-dsl plugin is not in the lab's repository:
// WB/r4-O/out/oracle-o2.txt, "Plugin [id: 'org.gradle.kotlin.kotlin-dsl',
// version: '6.7.13'] was not found"); the expectation is 0.29.321's answer,
// the child's pluginManagement version, which the kotlin-dsl plugin (whose
// jar carries only the Kotlin DSL's and the Kotlin plugin's ids) cannot
// change. The accessor's own version stays withheld. The include here is
// one no reader works out (the reviewer's p9 has rootDir.resolve(..), which
// a resolver may come to read): includeUnread is the premise.
func TestWB4OAKotlinDslAccessorDoesNotMarkTheProject(t *testing.T) {
	p9 := func(root string) map[string]string {
		return map[string]string{
			"settings.gradle.kts": "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n" +
				" includeBuild(System.getenv(\"NOPE_X_UNSET\") ?: \"build-logic\")\n plugins { id(\"com.example.x\") version \"1.0\" } }\ninclude(\"a\")\n",
			"build.gradle.kts":            root,
			"a/build.gradle.kts":          "plugins { id(\"com.example.x\") }\n",
			"build-logic/settings.gradle": "rootProject.name = 'build-logic'\n",
			"build-logic/build.gradle":    "\n",
		}
	}
	dsl := p9("plugins { `kotlin-dsl` }\nrepositories { gradlePluginPortal() }\n")
	emb := p9("plugins { embeddedKotlin(\"jvm\") }\n")
	kot := p9("plugins { kotlin(\"jvm\") version \"2.0.0\" }\n")
	// What must still work: a published plugin's written version there
	// still marks (K-4).
	pub := p9("plugins { id(\"com.example.y\") version \"1.0\" }\n")
	wb4oCheck(t, []wb4oCase{
		{"p9 root", dsl, "build.gradle.kts", "org.gradle.kotlin.kotlin-dsl:org.gradle.kotlin.kotlin-dsl.gradle.plugin/value_not_read"},
		{"p9 a", dsl, "a/build.gradle.kts", wb4oX + ":1.0"},
		{"embeddedKotlin a", emb, "a/build.gradle.kts", wb4oX + ":1.0"},
		{"kotlin(jvm) a", kot, "a/build.gradle.kts", wb4oX + ":1.0"},
		{"published a", pub, "a/build.gradle.kts", ""},
	})
}

// The head fallback is charged too: an entry whose head holds n arguments
// (refused, so read by pluginHead) costs at least 3n more than the same
// statement that is no plugins {} entry (2n tokens walked by the safe-call
// scan and 2n again by the head's; uncharged, the head's half is missing).
func TestWB4OAPluginsEntrysHeadFallbackIsCharged(t *testing.T) {
	const n = 2000
	args := "\"com.example.x\"" + strings.Repeat(", \"a\"", n-1)
	work := func(head string) int {
		body := "plugins {\n    " + head + "(" + args + ")\n}\n"
		root := writeTree(t, map[string]string{"settings.gradle.kts": "include(\"a\")\n", "build.gradle.kts": body, "a/build.gradle.kts": ""})
		tr := newGradleTree(root, nil)
		defer tr.Close()
		return tr.evalFor(filepath.Join(root, "build.gradle.kts")).work
	}
	if entry, other := work("id"), work("println"); entry-other < 3*n {
		t.Errorf("an entry whose head holds %d arguments charged %d more than a statement that is no entry; want at least %d", n, entry-other, 3*n)
	}
}

// The safe-call scan is charged: an entry whose
// 2,000 continued lines each begin with a safe call costs at least 2,000 x
// 8 more than the same lines after a statement that is no plugins {} entry.
func TestWB4OASafeCallContinuationIsCharged(t *testing.T) {
	const n = 2000
	work := func(first string) int {
		body := "plugins {\n    " + first + "\n" + strings.Repeat("\n        ?.apply(false)\n", n) + "}\n"
		root := writeTree(t, map[string]string{"settings.gradle.kts": "include(\"a\")\n", "build.gradle.kts": body, "a/build.gradle.kts": ""})
		tr := newGradleTree(root, nil)
		defer tr.Close()
		return tr.evalFor(filepath.Join(root, "build.gradle.kts")).work
	}
	if entry, other := work("id(\"com.example.x\")"), work("println(\"x\")"); entry-other < n*8 {
		t.Errorf("an entry with %d safe-call lines charged %d more than a statement that is no entry; want at least %d", n, entry-other, n*8)
	}
}
