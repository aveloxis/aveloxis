// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"strings"
	"testing"
)

// The whole-branch review of 0.29.315 to 0.29.328, round 10, u24 (and the
// chain before it: worklist W-4, B9-1, B10-2, B10-3): Kotlin nests block
// comments, Groovy and Java do not, and the tokenizer ended every block
// comment at its first */. In a .kts file the rest of a nested comment was
// read as code: a commented-out plugins {} entry gave a withheld row of a
// plugin Gradle never declares (u24's com.example.q, SR-6), a "(" in the
// comment left an entry open (B9-1), and an entry after it was dropped.
// The language is threaded from the file's name (gradleLangOf) to the
// lexer (gradleCommentEnd).

// wb10CommentToks renders gradleTokens' tokens, statement ends left out.
func wb10CommentToks(src string, lang gradleLang) string {
	var out []string
	for _, t := range gradleTokens(src, lang) {
		if t.kind != 'n' {
			out = append(out, t.text)
		}
	}
	return strings.Join(out, " ")
}

// The lexer's rule, against Gradle 9.9.3's reading of the same comments
// in a dependencies block (WB/fix24/fx/oracle-k.txt: k01 to k09 Kotlin,
// k02 and k12 Groovy; each declares g:a:1.0 and never g:q:9.9).
func TestWB10KotlinBlockCommentsNest(t *testing.T) {
	for _, c := range []struct {
		name, src      string
		kotlin, groovy string
	}{
		// k01: Kotlin's comment ends at the */ that closes the first /*;
		// Groovy's at the first */ (k02: Gradle declares what follows it).
		{"k01/k02 nested", "/* a /* b */ c */ d", "d", "c * / d"},
		// k03: a quote inside a comment opens no string in either (Kotlin's
		// lexer reads comments before strings; k12 for Groovy).
		{"k03/k12 a quote inside", "/* \"/*\" */ c */ d", "d", "c * / d"},
		// k04: a // inside a block comment is part of it.
		{"k04 a line comment inside", "/* // /* */ c */ d", "d", "c * / d"},
		// k05: a doc comment nests as a block comment does.
		{"k05 a doc comment", "/** doc /* inner */ c */ d", "d", "c * / d"},
		// k06: /**/ inside is a comment opened and closed.
		{"k06 an empty comment inside", "/*/**/*/ d", "d", "* / d"},
		// k07: the / of /*/ closes nothing and opens nothing.
		{"k07 slash star slash", "/*/ c */ d", "d", "d"},
		// k08: three levels.
		{"k08 three levels", "/* 1 /* 2 /* 3 */ 2 */ c */ d", "d", "2 * / c * / d"},
		// k09: two comments one after the other are two, in both.
		{"k09 two comments", "/* a */ d /* b */", "d", "d"},
		// Unclosed: the rest of the file is the comment (as before Kotlin's
		// rule, which Gradle refuses: an unclosed comment is an error).
		{"unclosed nested", "/* a /* b */ c", "", "c"},
		{"unclosed", "/* a c", "", ""},
		{"cut after the opening", "d /*", "d", "d"},
		{"cut after a nested opening", "d /* /*", "d", "d"},
		// A comment inside a string is not one (the string is read first).
		{"a comment in a string", "\"/* a /* b */\" d", "/* a /* b */ d", "/* a /* b */ d"},
	} {
		if got := wb10CommentToks(c.src, gradleKotlin); got != c.kotlin {
			t.Errorf("%s, Kotlin: %q; want %q", c.name, got, c.kotlin)
		}
		if got := wb10CommentToks(c.src, gradleGroovy); got != c.groovy {
			t.Errorf("%s, Groovy: %q; want %q", c.name, got, c.groovy)
		}
	}
}

// gradleLangOf is the extension's language, as Gradle picks a script's
// (.kts Kotlin, else Groovy) and buildSrc compiles a source's (.kt Kotlin;
// .java and .groovy are not).
func TestWB10LanguageOfAFileIsItsExtension(t *testing.T) {
	for _, c := range []struct {
		path string
		want gradleLang
	}{
		{"build.gradle.kts", gradleKotlin},
		{"/r/settings.gradle.kts", gradleKotlin},
		{"/r/buildSrc/src/main/kotlin/conv.gradle.kts", gradleKotlin},
		{"/r/buildSrc/src/main/kotlin/Versions.kt", gradleKotlin},
		{"\x00build.gradle.kts", gradleKotlin},
		{"build.gradle", gradleGroovy},
		{"/r/settings.gradle", gradleGroovy},
		{"/r/buildSrc/src/main/java/Versions.java", gradleGroovy},
		{"/r/buildSrc/src/main/groovy/Versions.groovy", gradleGroovy},
		{"/r/deps.gradle", gradleGroovy},
		{"/r/kts/build.gradle", gradleGroovy},
	} {
		if got := gradleLangOf(c.path); got != c.want {
			t.Errorf("%q: %d; want %d", c.path, got, c.want)
		}
	}
}

// The files of a build, read: each Kotlin file's nested comment is a
// comment, each Groovy file's ends at its first */, against Gradle 9.9.3
// (WB/fix24/fx/oracle-k.txt).
func TestWB10NestedCommentReadsAsGradle(t *testing.T) {
	kd := func(body string) map[string]string {
		return map[string]string{"settings.gradle.kts": "rootProject.name = \"p\"\n",
			"build.gradle.kts": "plugins { java }\ndependencies {\n" + body + "\n}\n"}
	}
	gd := func(body string) map[string]string {
		return map[string]string{"settings.gradle": "rootProject.name = 'p'\n",
			"build.gradle": "plugins { id 'java' }\ndependencies {\n" + body + "\n}\n"}
	}
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  string
	}{
		// k06: before, the comment ended at the first */ and the */ left
		// over lost the declaration after it (no row); Gradle g:a:1.0.
		{"k06 an empty comment inside", kd(`    /*/**/*/ implementation("g:a:1.0")`), "build.gradle.kts", "g:a:1.0"},
		// k15, k16: a template's ${..} is lexed in its file's language, so
		// a nested comment inside one is a comment (before: withheld;
		// WB/fix24/fx/oracle-k2.txt, Gradle g:a:1.0, and k16's g:m:3.0).
		{"k15 a comment in a template", map[string]string{"settings.gradle.kts": "rootProject.name = \"p\"\n",
			"build.gradle.kts": "plugins { java }\nval v = \"1.0\"\ndependencies {\n    implementation(\"g:a:${/* a /* b */ c */ v}\")\n}\n"},
			"build.gradle.kts", "g:a:1.0"},
		{"k16 a catalogue's name in it", map[string]string{"settings.gradle.kts": "rootProject.name = \"p\"\n",
			"gradle/libs.versions.toml": "[versions]\nvv = \"2.0\"\n[libraries]\nmm = \"g:m:3.0\"\n",
			"build.gradle.kts":          "plugins { java }\nval v = \"1.0\"\ndependencies {\n    implementation(\"g:a:${/* a /* b */ libs */ v}\")\n    implementation(libs.mm)\n}\n"},
			"build.gradle.kts", "g:a:1.0 g:m:3.0"},
		// k18: the scan of the writes the evaluator does not model
		// (gradleWriteScan) ends a comment as the lexer does: a write inside
		// a nested comment writes nothing (before: v taken as written,
		// withheld; WB/fix24/fx/oracle-k3.txt, Gradle g:a:1.0). k19, Groovy:
		// the write after the first */ is a write, v not known (Gradle
		// g:a:1.0.1; withheld, as before).
		{"k18 a write in a nested comment", map[string]string{"settings.gradle.kts": "rootProject.name = \"p\"\n",
			"build.gradle.kts": "plugins { java }\nvar v = \"1.0\"\n/* a /* b */ v += \".1\" */\ndependencies {\n    implementation(\"g:a:$v\")\n}\n"},
			"build.gradle.kts", "g:a:1.0"},
		{"k19 Groovy, a write after the first */", map[string]string{"settings.gradle": "rootProject.name = 'p'\n",
			"build.gradle": "plugins { id 'java' }\ndef v = '1.0'\n/* a /* b */ v += '.1'\ndependencies {\n    implementation \"g:a:$v\"\n}\n"},
			"build.gradle", "g:a/value_not_read"},
		// k20b: a buildSrc Kotlin source's constants are lexed as Kotlin:
		// the x inside the nested comment is no second assignment (before:
		// two values, x not known, withheld). Gradle's lab cannot compile a
		// Kotlin buildSrc offline (WB/fix24/fx/oracle-k5.txt k20b, k20k: no
		// kotlin-dsl); the rule is Kotlin's lexer, the one .kts files go
		// through (k01, k08).
		{"k20b a buildSrc Kotlin constant", map[string]string{"settings.gradle.kts": "rootProject.name = \"p\"\n",
			"buildSrc/src/main/kotlin/V.kt": "object V {\n    /* a /* b */\n    const val x = \"2.0\"\n    */\n    const val x = \"1.0\"\n}\n",
			"build.gradle.kts":              "plugins { java }\ndependencies { implementation(\"g:a:${V.x}\") }\n"},
			"build.gradle.kts", "g:a:1.0"},
		// What must still work (each read so before): the Kotlin shapes
		// Gradle reads g:a:1.0 from, and Groovy's first */.
		{"k01", kd("    /* a /* b */ implementation(\"g:q:9.9\") */\n    implementation(\"g:a:1.0\")"), "build.gradle.kts", "g:a:1.0"},
		{"k03", kd("    /* \"/*\" */ implementation(\"g:q:9.9\") */\n    implementation(\"g:a:1.0\")"), "build.gradle.kts", "g:a:1.0"},
		{"k08", kd("    /* 1 /* 2 /* 3 */ 2 */ implementation(\"g:q:9.9\") */\n    implementation(\"g:a:1.0\")"), "build.gradle.kts", "g:a:1.0"},
		{"k09", kd(`    /* a */ implementation("g:a:1.0") /* b */`), "build.gradle.kts", "g:a:1.0"},
		{"k02 Groovy's first */", gd("    /* a /* b */ implementation 'g:a:1.0'"), "build.gradle", "g:a:1.0"},
		{"k12 Groovy, a quote inside", gd("    /* '/*' */ implementation 'g:a:1.0'"), "build.gradle", "g:a:1.0"},
		// k13, k14: an applied script is lexed in its own language, whatever
		// the applying file's.
		{"k13 an applied Kotlin script", map[string]string{"settings.gradle.kts": "rootProject.name = \"p\"\n",
			"build.gradle.kts": "plugins { java }\napply(from = \"deps.gradle.kts\")\n",
			"deps.gradle.kts":  "dependencies {\n    /* a /* b */ \"implementation\"(\"g:q:9.9\") */\n    \"implementation\"(\"g:a:1.0\")\n}\n"},
			"build.gradle.kts", "g:a:1.0"},
		{"k14 an applied Groovy script", map[string]string{"settings.gradle.kts": "rootProject.name = \"p\"\n",
			"build.gradle.kts": "plugins { java }\napply(from = \"deps.gradle\")\n",
			"deps.gradle":      "dependencies {\n    /* a /* b */ implementation 'g:a:1.0'\n}\n"},
			"build.gradle.kts", "g:a:1.0"},
	} {
		if got, err := wb10Read(t, c.files, nil, c.rel); err != nil || got != c.want {
			t.Errorf("%s: %q %v; want %q", c.name, got, err, c.want)
		}
	}
	// k10, k11: the settings file. Kotlin's include("b") inside the nested
	// comment includes nothing (Gradle: a's row alone; b was read as a
	// project before, its version withheld); Groovy's after the first */
	// includes b (Gradle: a's and b's rows).
	k10 := map[string]string{"settings.gradle.kts": "include(\"a\")\n/* x /* y */ include(\"b\") */\n",
		"build.gradle.kts":   "\n",
		"a/build.gradle.kts": "plugins { java }\ndependencies { implementation(\"g:a:1.0\") }\n",
		"b/build.gradle.kts": "plugins { java }\ndependencies { implementation(\"g:b:1.0\") }\n"}
	k11 := map[string]string{"settings.gradle": "include 'a'\n/* x /* y */ include 'b'\n",
		"build.gradle":   "\n",
		"a/build.gradle": "plugins { id 'java' }\ndependencies { implementation 'g:a:1.0' }\n",
		"b/build.gradle": "plugins { id 'java' }\ndependencies { implementation 'g:b:1.0' }\n"}
	// k21: buildSrc's build.gradle.kts whose dependencies block is inside a
	// nested comment adds nothing: no row of it (before: g:x:1, a row
	// Gradle never declares), and the settings' version of the root's
	// plugin stands (before: withheld, the buildSrc taken to add a runtime
	// dependency). Gradle 9.9.3: the root's y 1.0 alone
	// (WB/fix24/fx/oracle-k5.txt k21).
	k21 := map[string]string{"settings.gradle.kts": "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } }\n plugins { id(\"com.example.y\") version \"1.0\" } }\nrootProject.name = \"p\"\n",
		"buildSrc/build.gradle.kts": "/* a /* b */ dependencies { implementation(\"g:x:1\") } */\n",
		"build.gradle.kts":          "plugins { id(\"com.example.y\") }\n"}
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  string
	}{
		{"k21 root", k21, "build.gradle.kts", wb4oY + ":1.0"},
		{"k21 buildSrc", k21, "buildSrc/build.gradle.kts", ""},
		{"k10 a", k10, "a/build.gradle.kts", "g:a:1.0"},
		{"k10 b (not a project)", k10, "b/build.gradle.kts", "g:b/not_a_project"},
		{"k11 a", k11, "a/build.gradle", "g:a:1.0"},
		{"k11 b", k11, "b/build.gradle", "g:b:1.0"},
	} {
		if got, err := wb10Read(t, c.files, nil, c.rel); err != nil || got != c.want {
			t.Errorf("%s: %q %v; want %q", c.name, got, err, c.want)
		}
	}
}

// The plugin rows of the chain, now read as Gradle 9.9.3 reads them: u24's
// commented-out entry gives no row (WB/r10-B/out/oracle-b10.txt u24: the
// root's y 1.0, a's x 2.0, no q), W-4's t09 neither (WB/r6-W/out/oracle-w.txt
// t09: the root's x 1.0 alone), and an entry beside a nested comment holding
// "(" is closed (WB/r9-B/out/oracle-q1.txt u01, u10, u15, u16: the root's
// y 1.0 (and z 1.0), a's x 2.0). u20, u21, u23 and u25 read as their twins
// with a plain comment do (oracle-b10.txt u20t; Gradle reads the two
// alike): the comment says nothing.
func TestWB10NestedCommentPluginRows(t *testing.T) {
	x1, x2, xw := wb4oX+":1.0", wb4oX+":2.0", wb4oX+"/value_not_read"
	y1 := wb4oY + ":1.0"
	z1 := "com.example.z:com.example.z.gradle.plugin:1.0"
	u24 := wb9uTree("    id(\"com.example.y\") version \"1.0\"\n    /* a /* b */ id(\"com.example.q\") version \"9.9\" ( */")
	t09 := wb9uTree("    /* a /* b */ id(\"com.example.y\") version \"1.0\" */\n    id(\"com.example.x\") version \"1.0\"")
	u01 := wb9uTree(`    id("com.example.y") version "1.0" /* a /* b */ ( */`)
	u10 := wb9uTree("    id(\"com.example.y\") version \"1.0\" /* a /* b */ ( */\n    id(\"com.example.z\") version \"1.0\" apply false")
	u15 := wb9uTree("    id(\"com.example.y\") version \"1.0\"\n    /* a /* b */ ( */\n    id(\"com.example.z\") version \"1.0\" apply false")
	u16 := wb9uTree("    id(\"com.example.z\") version \"1.0\" apply false\n    id(\"com.example.y\") version \"1.0\" /* a /* b */ ( */")
	wb4oCheck(t, []wb4oCase{
		{"u24 root", u24, "build.gradle.kts", y1},
		{"u24 a", u24, "a/build.gradle.kts", x2},
		{"t09 root", t09, "build.gradle.kts", x1},
		{"u01 root", u01, "build.gradle.kts", y1},
		{"u01 a", u01, "a/build.gradle.kts", x2},
		{"u10 root", u10, "build.gradle.kts", y1 + " " + z1},
		{"u10 a", u10, "a/build.gradle.kts", x2},
		{"u15 root", u15, "build.gradle.kts", y1 + " " + z1},
		{"u15 a", u15, "a/build.gradle.kts", x2},
		{"u16 root", u16, "build.gradle.kts", y1 + " " + z1},
		{"u16 a", u16, "a/build.gradle.kts", x2},
		// What must still work: the control.
		{"u00 root", wb9uTree(`    id("com.example.y") version "1.0"`), "build.gradle.kts", y1},
		{"u00 a", wb9uTree(`    id("com.example.y") version "1.0"`), "a/build.gradle.kts", x2},
	})
	for _, c := range []struct{ name, nested, plain string }{
		{"u20", `    id("com.example.y") version "1.0" /* a /* b */ ( */ .also { id("com.example.x") version "1.0" }`,
			`    id("com.example.y") version "1.0" /* a b */ .also { id("com.example.x") version "1.0" }`},
		{"u21", "    id(\"com.example.y\") version \"1.0\" /* a /* b */ ( */\n        .also { id(\"com.example.x\") version \"1.0\" }",
			"    id(\"com.example.y\") version \"1.0\" /* a b */\n        .also { id(\"com.example.x\") version \"1.0\" }"},
		{"u23", `    id("com.example.y") version "1.0" /* a /* b */ ( */ apply (id("com.example.x") != null)`,
			`    id("com.example.y") version "1.0" /* a b */ apply (id("com.example.x") != null)`},
		{"u25", `    kotlin("jvm") version "1.0" /* a /* b */ ( */ .also { id("com.example.x") version "1.0" }`,
			`    kotlin("jvm") version "1.0" /* a b */ .also { id("com.example.x") version "1.0" }`},
	} {
		for _, rel := range []string{"build.gradle.kts", "a/build.gradle.kts"} {
			got, want := wb10Markers(t, wb9uTree(c.nested), nil, rel), wb10Markers(t, wb9uTree(c.plain), nil, rel)
			if got != want {
				t.Errorf("%s %s: %q; its twin with a plain comment reads %q", c.name, rel, got, want)
			}
		}
	}
	// The twins' answer is the honest one (never a's 2.0): an entry whose
	// lambda asks for a plugin marks the project.
	if got := wb10Markers(t, wb9uTree(`    id("com.example.y") version "1.0" /* a b */ .also { id("com.example.x") version "1.0" }`), nil, "a/build.gradle.kts"); got != xw {
		t.Errorf("u20t a: %q; want %q", got, xw)
	}
	// A Groovy plugins {} block keeps Groovy's rule: the entry after the
	// first */ is read (Gradle 9.9.3: WB/fix24/fx/oracle-g.txt g01, the
	// root's y 1.0 and a's x 2.0).
	g01 := map[string]string{
		"settings.gradle": "pluginManagement { repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '2.0'; id 'com.example.y' version '1.0' } }\ninclude 'a'\n",
		"build.gradle":    "plugins {\n    /* a /* b */ id 'com.example.y' version '1.0'\n}\n",
		"a/build.gradle":  "plugins { id 'com.example.x' }\n",
	}
	wb4oCheck(t, []wb4oCase{
		{"g01 root", g01, "build.gradle", y1},
		{"g01 a", g01, "a/build.gradle", x2},
	})
}
