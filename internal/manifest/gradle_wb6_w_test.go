// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"strings"
	"testing"
)

// wb6wZ is the third plugin of the round-6 W fixtures: pluginManagement
// gives it 2.0 and nothing in the root asks for it, so a child's
// versionless entry of it shows whether the root was marked.
const wb6wZ = "com.example.z:com.example.z.gradle.plugin"

// wb6wPM is WB/fix14/fx/n.json's settings: pluginManagement gives x 2.0,
// y 1.0 and z 2.0, and the project a is included.
var (
	wb6wPM = "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n" +
		" plugins { id(\"com.example.x\") version \"2.0\"; id(\"com.example.y\") version \"1.0\"; id(\"com.example.z\") version \"2.0\" } }\ninclude(\"a\")\n"
	wb6wPMg = "pluginManagement { repositories { maven { url 'file:///fx/m2' } }\n" +
		" plugins { id 'com.example.x' version '2.0'; id 'com.example.y' version '1.0'; id 'com.example.z' version '2.0' } }\ninclude 'a'\n"
)

func wb6wKts(root string) map[string]string {
	return map[string]string{"settings.gradle.kts": wb6wPM, "build.gradle.kts": root,
		"a/build.gradle.kts": "plugins { id(\"com.example.x\"); id(\"com.example.z\") }\n"}
}

// wb6wGP is a gradlePlugin {} block of a plugin build: its plugins {} is
// the extension's container of plugin declarations, not the script's
// plugins {} block.
const wb6wGP = "gradlePlugin {\n    plugins {\n        create(\"p\") {\n            id = \"com.example.p\"\n" +
	"            implementationClass = \"org.example.P\"\n        }\n    }\n}\n"

// The whole-branch review of 0.29.315 to 0.29.324, round 6, W-2: the
// pluginOther test (top() == "plugins", S-2) took any block of that name
// for the script's plugins {}: gradlePlugin { plugins { create("p") { } } }
// (and register(..), Groovy's named p { }, create('p'), configure<..>)
// marked the project, so the child's versionless x was withheld where
// Gradle 9.9.3 declares pluginManagement's 2.0 (WB/r6-W/out/oracle-w.txt
// k10, k11, k12, k15, k16; WB/fix14/fx/oracle-n.txt n07, n11, n13).
// 0.29.323 stored it. Only the script's own plugins {} (its top level)
// holds plugin requests.
func TestWB6WNestedPluginsBlockDoesNotMarkTheProject(t *testing.T) {
	x2 := wb4oX + ":2.0"
	kts := func(root string) map[string]string {
		return wb4oKts(root, "plugins { id(\"com.example.x\") }\n")
	}
	groovy := func(root string) map[string]string {
		return wb4oGroovy(root, "plugins { id 'com.example.x' }\n")
	}
	jgp := "plugins {\n    `java-gradle-plugin`\n}\n"
	gjgp := "plugins {\n    id 'java-gradle-plugin'\n}\n"
	k16 := map[string]string{
		"settings.gradle.kts":  strings.Replace(wb4oPM, "include(\"a\")", "include(\"a\", \"a:b\")", 1),
		"build.gradle.kts":     "plugins {\n    id(\"com.example.y\") version \"1.0\"\n}\n",
		"a/build.gradle.kts":   jgp + wb6wGP,
		"a/b/build.gradle.kts": "plugins { id(\"com.example.x\") }\n",
	}
	n13 := map[string]string{
		"settings.gradle": strings.Replace(wb6wPMg, "include 'a'", "include 'a', 'a:b'", 1),
		"build.gradle":    "plugins { id 'com.example.y' version '1.0' }\n",
		"a/build.gradle": gjgp + "gradlePlugin {\n    plugins {\n        p {\n            id = 'com.example.p'\n" +
			"            implementationClass = 'org.example.P'\n        }\n    }\n}\n",
		"a/b/build.gradle": "plugins { id 'com.example.x'; id 'com.example.z' }\n",
	}
	wb4oCheck(t, []wb4oCase{
		{"k10 a", kts(jgp + wb6wGP), "a/build.gradle.kts", x2},
		{"k11 a", kts(jgp + strings.Replace(wb6wGP, "create(", "register(", 1)), "a/build.gradle.kts", x2},
		{"k12 a", groovy(gjgp + "gradlePlugin {\n    plugins {\n        p {\n            id = 'com.example.p'\n" +
			"            implementationClass = 'org.example.P'\n        }\n    }\n}\n"), "a/build.gradle", x2},
		{"k15 a", groovy(gjgp + "gradlePlugin {\n    plugins {\n        create('p') {\n            id = 'com.example.p'\n" +
			"            implementationClass = 'org.example.P'\n        }\n    }\n}\n"), "a/build.gradle", x2},
		{"k16 a/b", k16, "a/b/build.gradle.kts", x2},
		{"k16 root", k16, "build.gradle.kts", wb4oY + ":1.0"},
		{"n07 a", wb6wKts(jgp + strings.Replace(wb6wGP, "gradlePlugin {", "configure<GradlePluginDevelopmentExtension> {", 1)),
			"a/build.gradle.kts", x2 + " " + wb6wZ + ":2.0"},
		{"n11 a", wb6wKts("plugins {\n    `java-gradle-plugin`\n    id(\"com.example.y\") version \"1.0\"\n}\n" + wb6wGP),
			"a/build.gradle.kts", x2 + " " + wb6wZ + ":2.0"},
		{"n11 root", wb6wKts("plugins {\n    `java-gradle-plugin`\n    id(\"com.example.y\") version \"1.0\"\n}\n" + wb6wGP),
			"build.gradle.kts", wb4oY + ":1.0"},
		{"n13 a/b", n13, "a/b/build.gradle", x2 + " " + wb6wZ + ":2.0"},
	})
	// What must still work: a statement of the script's own plugins {}
	// that is no entry marks the project, beside a gradlePlugin block too
	// (S-2; Gradle 9.9.3, WB/fix14/fx/oracle-n.txt n08: the root's x, so
	// the child's x is no 2.0; the child's z, which the mark withholds, is
	// S-2's accepted cost).
	withheld := wb4oX + "/value_not_read " + wb6wZ + "/value_not_read"
	wb4oCheck(t, []wb4oCase{
		{"n08 a", wb6wKts("plugins {\n    id(\"com.example.y\") version \"1.0\"\n    run { id(\"com.example.x\") version \"1.0\" }\n}\n"),
			"a/build.gradle.kts", withheld},
		{"n08 with gradlePlugin a", wb6wKts("plugins {\n    `java-gradle-plugin`\n    run { id(\"com.example.x\") version \"1.0\" }\n}\n" + wb6wGP),
			"a/build.gradle.kts", withheld},
		// The block not at the file's first token: the first phase walks
		// it from its own statement (gradleWalkAtTop), after a line end or
		// a buildscript block's "}".
		{"n08 after an import a", wb6wKts("import java.io.File\n\nplugins {\n    id(\"com.example.y\") version \"1.0\"\n    run { id(\"com.example.x\") version \"1.0\" }\n}\n"),
			"a/build.gradle.kts", withheld},
		{"n08 after buildscript a", wb6wKts("buildscript { }\nplugins {\n    id(\"com.example.y\") version \"1.0\"\n    run { id(\"com.example.x\") version \"1.0\" }\n}\n"),
			"a/build.gradle.kts", withheld},
		{"n08 after buildscript same line a", wb6wKts("buildscript { } \nplugins { run { id(\"com.example.x\") version \"1.0\" } }\n"),
			"a/build.gradle.kts", withheld},
	})
}

// gradleWalkAtTop's cases: a walk from the file's start or from a
// statement of its top level (after a line end or a "}") is at the top; a
// body's walk (after its "{" or a closure parameter's "->") is not.
func TestWB6WWalkAtTop(t *testing.T) {
	toks := gradleTokens("buildscript { }\nallprojects { p -> plugins { } }\n", gradleGroovy)
	at := func(text string, nth int) int {
		for k, tk := range toks {
			if tk.text == text {
				if nth == 0 {
					return k
				}
				nth--
			}
		}
		t.Fatalf("no %q in %v", text, toks)
		return -1
	}
	for _, c := range []struct {
		name string
		lo   int
		want bool
	}{
		{"file start", 0, true},
		{"after the line end", at("allprojects", 0), true},
		{"after a }", at("}", 0) + 1, true},
		{"a body, after its {", at("{", 1) + 1, false},
		{"a body, after p ->", at(">", 0) + 1, false},
		{"past the end", len(toks) + 1, false},
		{"negative", -1, false},
	} {
		if got := gradleWalkAtTop(toks, c.lo); got != c.want {
			t.Errorf("%s (lo %d): %v; want %v", c.name, c.lo, got, c.want)
		}
	}
}

// pluginLambdaAsks is charged by the tokens it looks at: a lambda of n
// words that ask for nothing costs at least n, and the answer for one that
// ends in a request is yes. In parentheses (full) as after the entry.
func TestWB6WLambdaScanIsCharged(t *testing.T) {
	const n = 5000
	words := strings.Repeat(" w", n)
	for _, c := range []struct {
		name, src string
		want      bool
	}{
		{"after, nothing", "id(\"y\") version \"1.0\".also {" + words + " }", false},
		{"after, a request", "id(\"y\") version \"1.0\".also {" + words + " id(\"x\") }", true},
		{"after, a request past a nested lambda", "id(\"y\") version \"1.0\".also {" + words + " run { }; id(\"x\") }", true},
		{"after, a request past its end", "id(\"y\") version \"1.0\".also {" + words + " }\nid(\"x\")", false},
		{"after a line end, a request", "id(\"y\") version \"1.0\".also\n{" + words + " this.id(\"x\") }", true},
		{"in parentheses, nothing", "id(\"y\").version(run {" + words + " })", false},
		{"in parentheses, a request", "id(\"y\").version(run {" + words + " alias(x) })", true},
		{"no lambda", "id(\"y\") version \"1.0\"", false},
	} {
		toks := gradleTokens(c.src, gradleGroovy)
		end := len(toks)
		for k, tk := range toks {
			if tk.kind == 'n' || (tk.kind == 'p' && tk.text == "{" && !strings.Contains(c.name, "parentheses")) {
				end = k
				break
			}
		}
		e := &gEval{limit: 1 << 40}
		b := &gradleBuild{ev: &gEvalCtx{e: e}}
		if got := b.pluginLambdaAsks(toks, toks[:end], end); got != c.want {
			t.Errorf("%s: %v; want %v", c.name, got, c.want)
		}
		if c.name != "no lambda" && e.work < n {
			t.Errorf("%s: charged %d for a lambda of %d words; want at least %d", c.name, e.work, n, n)
		}
	}
}

// wb6wNoWrongRoot fails when the root's markers hold a version Gradle
// 9.9.3 does not declare for that plugin: each is Gradle's (want) or
// withheld. A row Gradle declares and the reader does not give is the
// accepted O-3 answer for a request the reader does not read.
func wb6wNoWrongRoot(t *testing.T, name string, files map[string]string, want map[string]string) {
	t.Helper()
	got := wb1Markers(t, files, "build.gradle.kts")
	if strings.HasPrefix(got, "FAILED") {
		t.Errorf("%s root: %s", name, got)
		return
	}
	for _, r := range strings.Fields(got) {
		coord, version, _ := strings.Cut(r, ".gradle.plugin")
		version = strings.TrimPrefix(version, ":")
		if version != "/value_not_read" && want[coord] != version {
			t.Errorf("%s root: %q; Gradle declares %q", name, r, want[coord])
		}
	}
}

// Round 6, W-3: a lambda inside a plugins {} entry asks for another
// plugin: id("y") version "1.0".also { id("x") version "1.0" } (k01, on
// the next line k02 and k03, n10), and a version written as
// run { id("x") version "1.0"; "1.0" } (k04, k05 in parentheses, k06
// past an infix split). The entry was read as y (pluginHead), and the
// inner id sits under a block named for the entry, so nothing marked the
// project: the child's versionless x stored pluginManagement's 2.0 where
// Gradle 9.9.3 declares the root's x and nothing in the child
// (WB/r6-W/out/oracle-w.txt k01-k06; WB/fix14/fx/oracle-n.txt n03, n10,
// n12; oracle-n2.txt n15, this.id). 0.29.314 to 0.29.324 all stored it.
// The entry now marks the project, as a statement that is no entry does
// (S-2): the child's x is withheld.
func TestWB6WLambdaInsidePluginEntryMarksTheProject(t *testing.T) {
	kts := func(root string) map[string]string {
		return wb4oKts(root, "plugins { id(\"com.example.x\") }\n")
	}
	withheld := wb4oX + "/value_not_read"
	gradleRoot := map[string]string{"com.example.x:com.example.x": "1.0", "com.example.y:com.example.y": "1.0"}
	for _, c := range []struct {
		name  string
		files map[string]string
	}{
		{"k01", kts("plugins {\n    id(\"com.example.y\") version \"1.0\".also { id(\"com.example.x\") version \"1.0\" }\n}\n")},
		{"k02", kts("plugins {\n    id(\"com.example.y\") version \"1.0\".\n        also { id(\"com.example.x\") version \"1.0\" }\n}\n")},
		{"k03", kts("plugins {\n    id(\"com.example.y\").version(\"1.0\")\n        .also { id(\"com.example.x\") version \"1.0\" }\n}\n")},
		{"k04", kts("plugins {\n    id(\"com.example.y\") version run { id(\"com.example.x\") version \"1.0\"; \"1.0\" }\n}\n")},
		{"k05", kts("plugins {\n    id(\"com.example.y\").version(run { id(\"com.example.x\") version \"1.0\"; \"1.0\" })\n}\n")},
		{"k06", kts("plugins {\n    id(\"com.example.y\") version\n        run { id(\"com.example.x\") version \"1.0\"; \"1.0\" }\n}\n")},
	} {
		if got := wb1Markers(t, c.files, "a/build.gradle.kts"); got != withheld {
			t.Errorf("%s a: %q; want %q (never pluginManagement's 2.0)", c.name, got, withheld)
		}
		wb6wNoWrongRoot(t, c.name, c.files, gradleRoot)
	}
	// With z in the child (WB/fix14/fx/oracle-n.txt, oracle-n2.txt): the
	// child's x is withheld, never 2.0; z, which Gradle declares at 2.0, is
	// withheld by the mark as S-2's statements withhold it (its accepted
	// cost), never stored at another version.
	both := wb4oX + "/value_not_read " + wb6wZ + "/value_not_read"
	for _, c := range []struct {
		name  string
		files map[string]string
	}{
		{"n03", wb6wKts("plugins {\n    id(\"com.example.y\") version \"1.0\".also { id(\"com.example.x\") version \"1.0\" }\n}\n")},
		{"n10", wb6wKts("plugins {\n    id(\"com.example.y\") version \"1.0\".\n        also { id(\"com.example.x\") version \"1.0\" }\n}\n")},
		{"n12", wb6wKts("plugins {\n    id(\"com.example.y\") version \"1.0\".also { id(\"com.example.x\") version \"1.0\" apply false }\n}\n")},
		{"n15", wb6wKts("plugins {\n    id(\"com.example.y\") version \"1.0\".also { this.id(\"com.example.x\") version \"1.0\" }\n}\n")},
	} {
		if got := wb1Markers(t, c.files, "a/build.gradle.kts"); got != both {
			t.Errorf("%s a: %q; want %q", c.name, got, both)
		}
		wb6wNoWrongRoot(t, c.name, c.files, gradleRoot)
	}
}

// What must still work (Gradle 9.9.3, WB/fix14/fx/oracle-n.txt n01, n02,
// n04, n05, n06, n09; oracle-n2.txt n16): a lambda in an entry that names
// no plugin request (no id, alias, kotlin or embeddedKotlin in it) asks
// for nothing: Gradle declares the child's x and z at pluginManagement's
// 2.0, and the reader keeps them. The root's y stays withheld, today's
// honest answer for a version the reader does not read (K-3, o15; Gradle
// declares 1.0).
func TestWB6WLambdaWithNoRequestDoesNotMarkTheProject(t *testing.T) {
	child := wb4oX + ":2.0 " + wb6wZ + ":2.0"
	y := wb4oY + "/value_not_read"
	for _, c := range []struct{ name, root string }{
		{"n01", "plugins {\n    id(\"com.example.y\") version \"1.0\".also { }\n}\n"},
		{"n02", "plugins {\n    id(\"com.example.y\") version \"1.0\".also { println(it) }\n}\n"},
		{"n04", "plugins {\n    id(\"com.example.y\") version run { \"1.0\" }\n}\n"},
		{"n05", "plugins {\n    id(\"com.example.y\").version(run { \"1.0\" })\n}\n"},
		{"n06", "plugins {\n    id(\"com.example.y\") version \"1.0\".also { `java-library` }\n}\n"},
		{"n09", "plugins {\n    id(\"com.example.y\").version(\"1.0\")\n        .also { println(it) }\n}\n"},
		{"n16", "plugins {\n    id(\"com.example.y\") version \"1.0\".also { kotlin.io.println(it) }\n}\n"},
	} {
		files := wb6wKts(c.root)
		if got := wb1Markers(t, files, "a/build.gradle.kts"); got != child {
			t.Errorf("%s a: %q; want %q (Gradle 9.9.3)", c.name, got, child)
		}
		if got := wb1Markers(t, files, "build.gradle.kts"); got != y {
			t.Errorf("%s root: %q; want %q", c.name, got, y)
		}
	}
	// A plain entry keeps its row and the child its 2.0 (n00).
	files := wb6wKts("plugins {\n    id(\"com.example.y\") version \"1.0\"\n}\n")
	if got := wb1Markers(t, files, "a/build.gradle.kts"); got != child {
		t.Errorf("n00 a: %q; want %q", got, child)
	}
	if got := wb1Markers(t, files, "build.gradle.kts"); got != wb4oY+":1.0" {
		t.Errorf("n00 root: %q; want %q", got, wb4oY+":1.0")
	}
}
