// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"strings"
	"testing"
)

// wb7zKts is round 7's Z fixture (WB/r7-Z/fx/z.json): pluginManagement
// gives x 2.0 and y 1.0, the root's build is root, and a asks for x with
// no version.
func wb7zKts(root string) map[string]string {
	return wb4oKts(root, "plugins { id(\"com.example.x\") }\n")
}

// The whole-branch review of 0.29.315 to 0.29.325, round 7, Z-1: an
// annotation on the plugins {} block's own line (@Suppress(
// "DSL_SCOPE_VIOLATION") plugins {, Android's 2022 workaround) hid the
// block from the first phase, whose statement head was the "@", so it
// never ran it (the second walks it as a block of no name, which reads
// nothing of it). The
// root's run { id("x") version "1.0" } then marked nothing and the child
// stored pluginManagement's 2.0 (g03), and a plain entry's row was lost
// while the child stored 2.0 (g11). Gradle 9.9.3 (WB/r7-Z/out/oracle-z.txt
// g03, g11; WB/fix16/fx/oracle-f16.txt g12-g15):
//
//	g03  @Suppress(..) plugins { run { id x 1.0 } }   root x:1.0, a none
//	g11  @Suppress(..) plugins { id x 1.0 }           root x:1.0, a none
//	g14  @Suppress("A", "B") plugins { id x 1.0 }     root x:1.0, a none
//	g12  @file:.. NEWLINE @Suppress(..) plugins { id y 1.0 }  root y:1.0, a x:2.0
//	g13  plugins { id y 1.0 } @Suppress(..) val v = "1"       root y:1.0, a x:2.0
//	g15  the child's block annotated                  root y:1.0, a x:2.0
//
// A leading annotation (@name, @name(..), @file:name(..)) is now no
// statement head for the first phase. g03's root entry is not read (S-2): the child's x is
// withheld, never 2.0.
func TestWB7ZAnnotatedPluginsBlockIsThePluginsBlock(t *testing.T) {
	withheld := wb4oX + "/value_not_read"
	g03 := wb7zKts("@Suppress(\"DSL_SCOPE_VIOLATION\") plugins {\n    run { id(\"com.example.x\") version \"1.0\" }\n}\n")
	g11 := wb7zKts("@Suppress(\"DSL_SCOPE_VIOLATION\") plugins {\n    id(\"com.example.x\") version \"1.0\"\n}\n")
	g14 := wb7zKts("@Suppress(\"A\", \"B\") plugins {\n    id(\"com.example.x\") version \"1.0\"\n}\n")
	g12 := wb7zKts("@file:Suppress(\"UnstableApiUsage\")\n@Suppress(\"DSL_SCOPE_VIOLATION\") plugins {\n    id(\"com.example.y\") version \"1.0\"\n}\n")
	g13 := wb7zKts("plugins {\n    id(\"com.example.y\") version \"1.0\"\n}\n@Suppress(\"UNUSED_VARIABLE\") val v = \"1\"\n")
	g15 := wb4oKts("plugins {\n    id(\"com.example.y\") version \"1.0\"\n}\n", "@Suppress(\"DSL_SCOPE_VIOLATION\") plugins { id(\"com.example.x\") }\n")
	// What must still work: the annotation on the line above (g03b), as
	// head325 read it.
	g03b := wb7zKts("@Suppress(\"DSL_SCOPE_VIOLATION\")\nplugins {\n    run { id(\"com.example.x\") version \"1.0\" }\n}\n")
	wb4oCheck(t, []wb4oCase{
		{"g03 a", g03, "a/build.gradle.kts", withheld},
		{"g11 root", g11, "build.gradle.kts", wb4oX + ":1.0"},
		{"g11 a", g11, "a/build.gradle.kts", ""},
		{"g14 root", g14, "build.gradle.kts", wb4oX + ":1.0"},
		{"g14 a", g14, "a/build.gradle.kts", ""},
		{"g12 root", g12, "build.gradle.kts", wb4oY + ":1.0"},
		{"g12 a", g12, "a/build.gradle.kts", wb4oX + ":2.0"},
		{"g13 root", g13, "build.gradle.kts", wb4oY + ":1.0"},
		{"g13 a", g13, "a/build.gradle.kts", wb4oX + ":2.0"},
		{"g15 root", g15, "build.gradle.kts", wb4oY + ":1.0"},
		{"g15 a", g15, "a/build.gradle.kts", wb4oX + ":2.0"},
		{"g03b a", g03b, "a/build.gradle.kts", withheld},
	})
}

// gradleAnnotationEnd's edges: the index after an annotation that starts
// at toks[i], or i when there is none (or it is cut off).
func TestWB7ZAnnotationEnd(t *testing.T) {
	for _, c := range []struct {
		src  string
		want string // the first token after the annotation; "" at the end, "=" when none
	}{
		{"@Suppress(\"X\") plugins", "plugins"},
		{"@Suppress plugins", "plugins"},
		{"@file:Suppress(\"X\")\nplugins", "\n"},
		{"@Suppress(names = [\"A\", f(\"B\")]) val", "val"},
		{"@kotlin.Suppress(\"X\") val", "val"},
		{"@Suppress(\"X\"", "="},  // cut off: no annotation
		{"@(\"X\") plugins", "="}, // no name
		{"@", "="},
	} {
		toks := gradleTokens(c.src, gradleGroovy)
		e := &gEval{limit: 1 << 40}
		j := gradleAnnotationEnd(e, toks, 0, len(toks))
		got := "="
		switch {
		case j == 0:
		case j >= len(toks):
			got = ""
		case toks[j].kind == 'n':
			got = "\n"
		default:
			got = toks[j].text
		}
		if got != c.want {
			t.Errorf("%q: after %q; want %q", c.src, got, c.want)
		}
		if j > 0 && e.work < j {
			t.Errorf("%q: charged %d for %d tokens", c.src, e.work, j)
		}
	}
}

// Round 7, Z-2 (W-3's gaps): pluginLambdaAsks looked for a request word
// only inside braces and never inside a string's ${..}: a request in
// parentheses after the head (l02 if (..), l03 .let { } inside
// .version(..), l04 apply (..)) or in a template (l01, l05) asked for x
// and left the child at pluginManagement's 2.0, where Gradle 9.9.3
// declares the root's x and nothing in the child (WB/r7-Z/out/oracle-z.txt
// l01-l05). Every token of the entry past its head is looked at now, at
// any depth, and the words of each ${..}: the child's x is withheld, as
// for any entry whose lambda asks (W-3).
func TestWB7ZRequestPastTheEntryHeadMarksTheProject(t *testing.T) {
	withheld := wb4oX + "/value_not_read"
	gradleRoot := map[string]string{"com.example.x:com.example.x": "1.0", "com.example.y:com.example.y": "1.0"}
	for _, c := range []struct{ name, root string }{
		{"l01", "plugins {\n    id(\"com.example.y\") version \"1.0\".also { println(\"${id(\"com.example.x\") version \"1.0\"}\") }\n}\n"},
		{"l02", "plugins {\n    id(\"com.example.y\") version (if (id(\"com.example.x\").version(\"1.0\") != null) \"1.0\" else \"2.0\")\n}\n"},
		{"l03", "plugins {\n    id(\"com.example.y\").version(id(\"com.example.x\").version(\"1.0\").let { \"1.0\" })\n}\n"},
		{"l04", "plugins {\n    id(\"com.example.y\") version \"1.0\" apply (id(\"com.example.x\").version(\"1.0\") == null)\n}\n"},
		{"l05", "plugins {\n    id(\"com.example.y\") version \"${id(\"com.example.x\").version(\"1.0\").let { \"1.0\" }}\"\n}\n"},
		// A template inside a template.
		{"l05 nested", "plugins {\n    id(\"com.example.y\") version \"${\"${id(\"com.example.x\").version(\"1.0\").let { \"1\" }}\"}.0\"\n}\n"},
	} {
		files := wb7zKts(c.root)
		if got := wb1Markers(t, files, "a/build.gradle.kts"); got != withheld {
			t.Errorf("%s a: %q; want %q (never pluginManagement's 2.0)", c.name, got, withheld)
		}
		wb6wNoWrongRoot(t, c.name, files, gradleRoot)
	}
	// What must still work (Gradle 9.9.3): a plain entry (l00), and a
	// template whose words ask for nothing (WB/fix16/fx/oracle-f16.txt
	// l11; wire's test projects' "${properties["wireVersion"]}" is that
	// shape) leave the child's 2.0.
	for _, c := range []struct{ name, root string }{
		{"l00", "plugins {\n    id(\"com.example.y\") version \"1.0\"\n}\n"},
		{"l11", "plugins {\n    id(\"com.example.y\") version \"${\"1.0\"}\"\n}\n"},
		{"wire's shape", "plugins {\n    id(\"com.example.y\").version(\"${properties[\"yVersion\"]}\")\n}\n"},
	} {
		if got := wb1Markers(t, wb7zKts(c.root), "a/build.gradle.kts"); got != wb4oX+":2.0" {
			t.Errorf("%s a: %q; want %q (Gradle 9.9.3)", c.name, got, wb4oX+":2.0")
		}
	}
	// Z-7, accepted: a lambda's word id that is no request (l06, a local
	// named id) still withholds the child's x, where Gradle 9.9.3 declares
	// 2.0 (oracle-z.txt l06): withheld, never a wrong value.
	l06 := wb7zKts("plugins {\n    id(\"com.example.y\") version \"1.0\".also { val id = it; println(id) }\n}\n")
	if got := wb1Markers(t, l06, "a/build.gradle.kts"); got != withheld {
		t.Errorf("l06 a: %q; want %q", got, withheld)
	}
}

// The template scan is charged by the bytes it reads: a template of n
// words that ask for nothing costs at least n.
func TestWB7ZTemplateScanIsCharged(t *testing.T) {
	const n = 5000
	words := strings.Repeat(" w", n)
	for _, c := range []struct {
		name, src string
		want      bool
	}{
		{"template, nothing", "id(\"y\") version \"${" + words + "}\"", false},
		{"template, a request", "id(\"y\") version \"${" + words + " id(\"x\") }\"", true},
		{"nested template, a request", "id(\"y\") version \"${\"${" + words + " this.id(\"x\") }\"}\"", true},
		{"a string, no ${", "id(\"y\") version \"" + words + " id\"", false},
		{"a plain string with a dollar", "id(\"y\") version '${" + words + " id(\"x\") }'", false},
		{"template, a number then id", "id(\"y\") version \"${" + words + " 1id }\"", false},
		{"template, id in a character", "id(\"y\") version \"${" + words + " 'i' + \"id\" }\"", false},
		{"template, id in a nested string's template", "id(\"y\") version \"${" + words + " \"a${id(\"x\")}\" }\"", true},
		{"template, id after a nested string closes", "id(\"y\") version \"${" + words + " \"}\" + alias(x) }\"", true},
	} {
		toks := gradleTokens(c.src, gradleGroovy)
		e := &gEval{limit: 1 << 40}
		b := &gradleBuild{ev: &gEvalCtx{e: e}}
		if got := b.pluginLambdaAsks(toks, toks, len(toks)); got != c.want {
			t.Errorf("%s: %v; want %v", c.name, got, c.want)
		}
		if strings.Contains(c.name, "template") && e.work < n {
			t.Errorf("%s: charged %d for a template of %d words; want at least %d", c.name, e.work, n, n)
		}
	}
}

// Round 7, Z-3: the settings' plugins {} block was read by the plain word
// id only: this.id("com.example.x") version "1.0" (s02) put x on the
// settings' classpath unseen, and the child stored pluginManagement's 2.0
// where Gradle 9.9.3 declares nothing (WB/r7-Z/out/oracle-z2.txt s02). A
// request word of any other spelling (this.id, alias, kotlin,
// embeddedKotlin) leaves every directory unknown, as an id the settings
// do not know does (s01): the child, read alone, gives no versionless row.
func TestWB7ZSettingsPluginsRequestOfAnotherSpellingIsUnknown(t *testing.T) {
	pm := "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n" +
		" plugins { id(\"com.example.x\") version \"2.0\"; id(\"com.example.y\") version \"1.0\" } }\n"
	tree := func(plugins string) map[string]string {
		s := pm
		if plugins != "" {
			s += "plugins {\n" + plugins + "\n}\n"
		}
		return map[string]string{"settings.gradle.kts": s + "include(\"a\")\n", "build.gradle.kts": "\n",
			"a/build.gradle.kts": "plugins { id(\"com.example.x\") }\n"}
	}
	wb4oCheck(t, []wb4oCase{
		{"s02 a", tree("    this.id(\"com.example.x\") version \"1.0\""), "a/build.gradle.kts", ""},
		// What must still work (Gradle 9.9.3, WB/r7-Z/out/oracle-z2.txt
		// s00, s01, s03; WB/fix16/fx/oracle-f16.txt s04, s06): the plain
		// id, a condition around a plugin the settings know (nessie's
		// shape), no plugins {} at all.
		{"s00 a", tree("    id(\"com.example.x\") version \"1.0\""), "a/build.gradle.kts", ""},
		{"s01 a", tree("    run { id(\"com.example.x\") version \"1.0\" }"), "a/build.gradle.kts", ""},
		{"s03 a", tree(""), "a/build.gradle.kts", wb4oX + ":2.0"},
		{"s04 a", tree("  id(\"com.gradle.develocity\") version \"1.0\"\n  if (true) {\n    id(\"org.gradle.toolchains.foojay-resolver-convention\") version \"1.0\"\n  }"),
			"a/build.gradle.kts", wb4oX + ":2.0"},
	})
}

// Z-3's other spellings: kotlin("x") in the settings' plugins {} puts
// org.jetbrains.kotlin.x on every project's classpath, so a child's
// versionless entry of it gets no marker (Gradle 9.9.3,
// WB/fix16/fx/oracle-f16d.txt s07; head325 stored pluginManagement's 2.0).
// The reader does not read which plugin such a spelling names: the
// child's version is withheld, as under a settings buildscript classpath.
// Without it (s08) the child keeps 2.0.
func TestWB7ZSettingsKotlinAccessorWithholdsAChildsVersion(t *testing.T) {
	const k = "org.jetbrains.kotlin.x:org.jetbrains.kotlin.x.gradle.plugin"
	pm := "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n" +
		" plugins { id(\"org.jetbrains.kotlin.x\") version \"2.0\" } }\n"
	tree := func(plugins string) map[string]string {
		return map[string]string{"settings.gradle.kts": pm + plugins + "include(\"a\")\n", "build.gradle.kts": "\n",
			"a/build.gradle.kts": "plugins { id(\"org.jetbrains.kotlin.x\") }\n"}
	}
	wb4oCheck(t, []wb4oCase{
		{"s07 a", tree("plugins { kotlin(\"x\") version \"1.0\" }\n"), "a/build.gradle.kts", k + "/value_not_read"},
		{"s08 a", tree(""), "a/build.gradle.kts", k + ":2.0"},
	})
}

// wb7zLogic is round 7's p fixture (WB/r7-Z/fx/z.json): pluginManagement
// includes build-logic and gives x 2.0; the root asks for x with no
// version; build-logic's settings are settings, and its project at dir
// has the script plugin com.example.x.
func wb7zLogic(settingsName, settings, dir string) map[string]string {
	return map[string]string{
		"settings.gradle": "pluginManagement { includeBuild('build-logic')\n repositories { maven { url 'file:///fx/m2' } }\n" +
			" plugins { id 'com.example.x' version '2.0' } }\ninclude 'a'\n",
		"build.gradle":                                "plugins { id 'com.example.x' }\n",
		"a/build.gradle":                              "\n",
		"build-logic/" + settingsName:                 settings,
		"build-logic/build.gradle":                    "\n",
		dir + "/build.gradle":                         "plugins { id 'groovy-gradle-plugin' }\n",
		dir + "/src/main/groovy/com.example.x.gradle": "plugins { id 'base' }\n",
	}
}

// Round 7, Z-4 (worklist summary/43 section 9.5, "findScriptPlugins one
// level", now reaching a wrong value): includedBuildLogic looks for script
// plugins one level into an included build. build-logic including
// plugins:conv, whose script is com.example.x, made the root's
// versionless x pluginManagement's 2.0, where Gradle 9.9.3 declares
// nothing (the included build's plugin; WB/r7-Z/out/oracle-z.txt p01;
// WB/fix16/fx/oracle-f16.txt p04, p05). An included build whose settings
// include a nested project path, an include the reader cannot read, a
// moved project directory or a build of its own now withholds the version
// pluginManagement gives a versionless entry: the row is withheld, never
// 2.0 (Gradle may declare it, p06, or not, p01: which is not read).
func TestWB7ZNestedIncludedBuildProjectWithholdsPluginManagementVersions(t *testing.T) {
	withheld := wb4oX + "/value_not_read"
	continued := wb7zLogic("settings.gradle", "rootProject.name = 'build-logic'\ninclude 'conv0',\n  'plugins:conv'\n", "build-logic/plugins/conv")
	continued["build-logic/conv0/build.gradle"] = "\n"
	wb4oCheck(t, []wb4oCase{
		{"p01 root", wb7zLogic("settings.gradle", "rootProject.name = 'build-logic'\ninclude 'plugins:conv'\n", "build-logic/plugins/conv"), "build.gradle", withheld},
		{"p05 kts root", wb7zLogic("settings.gradle.kts", "rootProject.name = \"build-logic\"\ninclude(\":plugins:conv\")\n", "build-logic/plugins/conv"), "build.gradle", withheld},
		{"p04 projectDir root", wb7zLogic("settings.gradle", "rootProject.name = 'build-logic'\ninclude 'conv'\nproject(':conv').projectDir = file('plugins/conv')\n", "build-logic/plugins/conv"), "build.gradle", withheld},
		{"loop root", wb7zLogic("settings.gradle", "rootProject.name = 'build-logic'\n['plugins:conv'].each { include it }\n", "build-logic/plugins/conv"), "build.gradle", withheld},
		{"continued root", continued, "build.gradle", withheld},
		// What must still work (Gradle 9.9.3, oracle-z.txt p00;
		// oracle-f16.txt p03): one level, with or without a leading colon,
		// and several in one include, as head325 read them.
		{"p00 root", wb7zLogic("settings.gradle", "rootProject.name = 'build-logic'\ninclude 'conv'\n", "build-logic/conv"), "build.gradle", ""},
		{"p03 root", wb7zLogic("settings.gradle", "rootProject.name = 'build-logic'\ninclude ':conv'\n", "build-logic/conv"), "build.gradle", ""},
	})
	// The cost (oracle-f16.txt p06): a published x beside a nested
	// project whose script is another id; Gradle declares the root's 2.0,
	// the reader withholds it.
	p06 := wb7zLogic("settings.gradle", "rootProject.name = 'build-logic'\ninclude 'plugins:conv'\n", "build-logic/plugins/conv")
	p06["build-logic/plugins/conv/src/main/groovy/com.example.other.gradle"] = p06["build-logic/plugins/conv/src/main/groovy/com.example.x.gradle"]
	delete(p06, "build-logic/plugins/conv/src/main/groovy/com.example.x.gradle")
	if got := wb1Markers(t, p06, "build.gradle"); got != withheld {
		t.Errorf("p06 root: %q; want %q", got, withheld)
	}
	// One level, a published x the included build does not define: the
	// root keeps pluginManagement's 2.0 (oracle-f16b.txt p07).
	one := wb7zLogic("settings.gradle", "rootProject.name = 'build-logic'\ninclude 'conv'\n", "build-logic/conv")
	one["build-logic/conv/src/main/groovy/com.example.other.gradle"] = one["build-logic/conv/src/main/groovy/com.example.x.gradle"]
	delete(one, "build-logic/conv/src/main/groovy/com.example.x.gradle")
	if got := wb1Markers(t, one, "build.gradle"); got != wb4oX+":2.0" {
		t.Errorf("one level, published x root: %q; want %q", got, wb4oX+":2.0")
	}
}

// Round 7, Z-5 (W-2 left incomplete): the plugins {} entry case of the
// walk was not gated to the script's own plugins {} block, so a block of
// that name inside another (protobuf { plugins { id("grpc") { } } }, square/
// wire's wire-grpc-tests) read id("grpc") as a request and marked the
// project: the child's x was withheld where Gradle 9.9.3 declares
// pluginManagement's 2.0 (WB/fix16/fx/oracle-f16.txt z5_nested_plugins_kts,
// z5_nested_plugins_groovy).
func TestWB7ZNestedPluginsEntryDoesNotMarkTheProject(t *testing.T) {
	kts := wb7zKts("plugins { id(\"com.example.y\") version \"1.0\" }\nclass PS { fun id(s: String, b: () -> Unit) {} }\n" +
		"class PB { fun plugins(a: PS.() -> Unit) {} }\nfun protobuf(a: PB.() -> Unit) { PB().a() }\nprotobuf {\n    plugins {\n        id(\"grpc\") { }\n    }\n}\n")
	groovy := wb4oGroovy("plugins { id 'com.example.y' version '1.0' }\nclass PB { def plugins(Closure c) { } }\nextensions.create('protobuf', PB)\n"+
		"protobuf {\n    plugins {\n        id('grpc') { }\n    }\n}\n", "plugins { id 'com.example.x' }\n")
	wb4oCheck(t, []wb4oCase{
		{"kts a", kts, "a/build.gradle.kts", wb4oX + ":2.0"},
		{"kts root", kts, "build.gradle.kts", wb4oY + ":1.0"},
		{"groovy a", groovy, "a/build.gradle", wb4oX + ":2.0"},
		{"groovy root", groovy, "build.gradle", wb4oY + ":1.0"},
	})
}

// Round 7, Z-6 (L10 of W-1): new File(rootDir, './gradle/plugins/conv')
// .parentFile (x06) was not read, its "." segment taken for one that
// .parentFile keeps; java.io.File's getParentFile strips only the last
// segment, so only a "." or ".." segment that a .parentFile strips is not
// known. Gradle 9.9.3 includes gradle/plugins for each of these
// (WB/r7-Z/out/oracle-z.txt x06; WB/fix16/fx/oracle-f16.txt x12-x15: no
// root row, a's x 1.0): the root's my-conv is the included build's script
// (no row), and a's x is withheld as in the control (w00).
func TestWB7ZJavaFileDotSegmentKeptByParentFileIsRead(t *testing.T) {
	const conv = "my-conv:my-conv.gradle.plugin"
	controlA := wb4oX + ":/value_not_read build"
	unread := conv + ":/value_not_read build"
	for _, c := range []struct {
		name, arg string
		kts       bool
		root, a   string
	}{
		{"x06_newfile_dotslash_parent", "new File(rootDir, './gradle/plugins/conv').parentFile", false, "", controlA},
		{"x12_dotdot_in_kept", "new File(rootDir, 'gradle/../gradle/plugins/conv').parentFile", false, "", controlA},
		{"x13_dot_in_kept", "new File(rootDir, 'gradle/plugins/./conv').parentFile", false, "", controlA},
		{"x14_kts_dotslash", "File(rootDir, \"./gradle/plugins/conv\").parentFile", true, "", controlA},
		{"x15_dotslash_twice_parent", "new File(rootDir, './gradle/plugins/conv/x').parentFile.parentFile", false, "", controlA},
		// What must still work: W-1's (WB/r6-W/out/oracle-w.txt w01, w02):
		// the segment .parentFile strips is "." or "..".
		{"w01", "new File(rootDir, 'gradle/plugins/.').parentFile", false, unread, ""},
		{"w02", "new File(rootDir, 'gradle/plugins/conv/..').parentFile", false, unread, ""},
	} {
		f := wb6wTree(c.arg, c.kts)
		root, a := "build.gradle", "a/build.gradle"
		if c.kts {
			root, a = "build.gradle.kts", "a/build.gradle.kts"
		}
		if got := pluginRows(t, f, root); got != c.root {
			t.Errorf("%s %s: %q; want %q", c.name, root, got, c.root)
		}
		if got := pluginRows(t, f, a); got != c.a {
			t.Errorf("%s %s: %q; want %q", c.name, a, got, c.a)
		}
	}
	for _, c := range []struct{ src, want string }{
		{"(new File(rootDir, './gradle/plugins/conv').parentFile)", "gradle/plugins"},
		{"(new File(rootDir, 'gradle//plugins//conv/').parentFile)", "gradle/plugins"},
		{"(new File(rootDir, 'gradle/./plugins').parentFile)", "gradle"}, // WB/fix16/fx/oracle-f16c.txt x16
		{"(new File(rootDir, 'gradle/plugins/conv/..').parentFile)", ""},
		{"(new File(rootDir, './conv').parentFile)", ""},         // the settings' own directory
		{"(new File(rootDir, '../x/conv').parentFile)", ""},      // above it
		{"(new File(rootDir, 'x/../../y/conv').parentFile)", ""}, // above it, once cleaned
		{"(new File(rootDir, 'conv').parentFile)", ""},           // the settings' own directory
		{"(rootDir.resolve(\"./gradle/plugins/x\").parentFile)", "gradle/plugins"},
	} {
		ts := gradleTokens(c.src, gradleGroovy)[1:]
		got, ok := gradleIncludedBuildDir(ts)
		if !ok {
			got = ""
		}
		if got != c.want {
			t.Errorf("includeBuild %s: %q (%v); want %q", c.src, got, ok, c.want)
		}
	}
}

// Nested templates are read in one pass: 2,000 levels of "${"${..}"}"
// cost the string's length once, not the depth times it (a re-scan per
// level took 100 such entries past the work bound where head325 read
// them, WB/fix16/hostile/h1_nested_tmpl), and a request at the deepest
// level is still found.
func TestWB7ZNestedTemplatesAreReadOnce(t *testing.T) {
	for _, inner := range []string{"w", "id(\"x\")"} {
		s := inner
		for range 2000 {
			s = "\"${" + s + "}\""
		}
		toks := gradleTokens(s, gradleGroovy)
		if len(toks) != 1 || toks[0].kind != 's' {
			t.Fatalf("%d tokens for one nested string", len(toks))
		}
		e := &gEval{limit: 1 << 40}
		got := gradleTemplateAsks(e, toks[0])
		if want := inner != "w"; got != want {
			t.Errorf("inner %s: %v; want %v", inner, got, want)
		}
		if e.work > 2*len(s) {
			t.Errorf("inner %s: charged %d for a string of %d bytes; want at most %d", inner, e.work, len(s), 2*len(s))
		}
	}
}

// gradleTemplateAsks's edges, on the string's text as the tokenizer keeps
// it (the code of each ${..}, the text around it, strings inside).
func TestWB7ZTemplateAsksEdges(t *testing.T) {
	for _, c := range []struct {
		text string
		want bool
	}{
		{`${id("x")}`, true},
		{`${this.id("x")}`, true},
		{`${"}" + alias(x)}`, true},     // a brace in a string inside the code
		{`${"a${id("x")}"}`, true},      // a template of a string inside
		{`${"a${x}b" + id("y")}`, true}, // code again after a nested string's template
		{`${x} id`, false},              // the text after the template
		{`id ${x}`, false},              // the text before it
		{`${'id'}`, false},              // a single-quoted string inside
		{`${'\'' + kotlin("x")}`, true}, // an escaped quote in it
		{`\${id("x")}`, false},          // no template: the $ is escaped
		{`${ids + idx}`, false},
		{`${1id}`, false},
		{`${x.map { kotlin("y") }}`, true}, // a lambda's braces inside
	} {
		e := &gEval{limit: 1 << 40}
		if got := gradleTemplateAsks(e, gradleTok{kind: 's', text: c.text, interp: true}); got != c.want {
			t.Errorf("%s: %v; want %v", c.text, got, c.want)
		}
	}
	e := &gEval{limit: 1 << 40}
	if gradleTemplateAsks(e, gradleTok{kind: 's', text: `${id("x")}`}) {
		t.Errorf("a single-quoted string has no template")
	}
}
