// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"sort"
	"strings"
	"testing"
)

// Kotlin's positional form of a dependency, implementation("g", "n", "v")
// (0.29.317, the G0 lab's fourth run: 72 rows of opensearch-java were never
// read). The expectations are Gradle 9.9.3's declared rows for the same
// file (summary/_g0lab/oracle-fixtures/0317-plugins-positional-custom.json,
// build "plugins-kts", project :a):
//
//	implementation      g:m:None   g:n:1.0   g:o:3.0   g:p:1.0   g:q:2.0   g:r:4.0
//	testImplementation  g:s:5.0
func TestKotlinPositionalDependencyArguments(t *testing.T) {
	files := map[string]string{
		"settings.gradle.kts": "include(\"a\")\n",
		"a/build.gradle.kts": `plugins { java }
val v = "3.0"
dependencies {
  implementation("g", "n", "1.0")
  implementation("g", "m")
  implementation("g", "o", v)
  implementation("g", "p", "1.0", classifier = "sources")
  implementation("g", "q", version = "2.0")
  implementation("g", "r", "4.0") { isTransitive = false }
  testImplementation("g", "s", "5.0", null, "tests", "jar")
}
`,
	}
	got := strings.Join(gScopeRows(t, files, "a/build.gradle.kts"), "\n")
	want := strings.Join([]string{"g:m:/", "g:n:1.0/", "g:o:3.0/", "g:p:1.0/", "g:q:2.0/", "g:r:4.0/", "g:s:5.0/"}, "\n")
	if got != want {
		t.Errorf("Kotlin positional arguments:\n--- got\n%s\n--- want\n%s", got, want)
	}
}

// The same text in a Groovy file is three notations ("g", "n" and "1.0"),
// each of which Gradle refuses as a module notation: no row is read from it,
// as before 0.29.317.
func TestGroovyReadsNoPositionalForm(t *testing.T) {
	files := map[string]string{
		"settings.gradle": "include 'a'\n",
		"a/build.gradle":  "apply plugin: 'java'\ndependencies {\n  implementation(\"g\", \"n\", \"1.0\")\n  implementation 'g:kept:2.0'\n}\n",
	}
	got := strings.Join(gScopeRows(t, files, "a/build.gradle"), "\n")
	if got != "g:kept:2.0/" {
		t.Errorf("Groovy: got %q, want only g:kept:2.0", got)
	}
}

// A positional argument is read exactly as the same named argument is:
// the same rows, versions and reasons, and the same whole-file hold, for
// values the reader reads and values it does not.
func TestKotlinPositionalReadsAsTheNamedForm(t *testing.T) {
	for _, c := range []struct{ name, prelude, positional, named string }{
		{"literal", "", `implementation("g", "n", "1.0")`, `implementation(group = "g", name = "n", version = "1.0")`},
		{"no version", "", `implementation("g", "n")`, `implementation(group = "g", name = "n")`},
		{"a val", "val v = \"3.0\"\n", `implementation("g", "n", v)`, `implementation(group = "g", name = "n", version = v)`},
		{"assigned twice", "var v = \"1.0\"\nif (System.getenv(\"X\") != null) { v = \"2.0\" }\n",
			`implementation("g", "n", v)`, `implementation(group = "g", name = "n", version = v)`},
		{"a template", "val v = \"3.0\"\n", `implementation("g", "n", "$v")`, `implementation(group = "g", name = "n", version = "$v")`},
		{"unknown", "", `implementation("g", "n", System.getenv("V"))`, `implementation(group = "g", name = "n", version = System.getenv("V"))`},
		// (A platform(..) of positional arguments is refused by Gradle 9.9.3:
		// "Too many arguments"; review of 0.29.317, P4: not pinned.)
		{"a variable group", "val grp = \"g\"\n", `implementation(grp, "n", "1.0")`, `implementation(group = grp, name = "n", version = "1.0")`},
		{"a concatenated group", "", `implementation("g" + "x", "n", "1.0")`, `implementation(group = "g" + "x", name = "n", version = "1.0")`},
	} {
		read := func(stmt string) string {
			files := map[string]string{
				"settings.gradle.kts": "include(\"a\")\n",
				"a/build.gradle.kts":  "plugins { java }\n" + c.prelude + "dependencies {\n  " + stmt + "\n}\n",
			}
			root := writeTree(t, files)
			w := NewWalk(root, nil)
			defer w.Close()
			d := w.Read(root+"/a/build.gradle.kts", Options{})
			out := gradleRows(d.Deps)
			for _, x := range d.Deps {
				out += " reason=" + x.VersionReason
			}
			if d.Failure != nil {
				out += " FAILED"
			}
			return out
		}
		if p, n := read(c.positional), read(c.named); p != n {
			t.Errorf("%s: positional %q, named %q", c.name, p, n)
		}
	}
}

// Review of 0.29.317, P2: the Kotlin DSL's positional overload has no
// vararg form, so any call of 2 to 7 arguments whose first is not a
// "g:n:v" string is it; a shape outside the first gate fell to the
// coordinates loop and was dropped in silence. Gradle 9.9.3 (the
// reviewer's p5 and p1 builds) declares each of these.
func TestKotlinPositionalShapesGradleAccepts(t *testing.T) {
	files := map[string]string{
		"settings.gradle.kts": "include(\"a\")\n",
		"a/build.gradle.kts": `plugins { java }
val grp = "g"
dependencies {
  implementation(grp, "k06b", "1.0")
  implementation("g", name = "k06", version = "1.0")
  implementation(group = "g", "k11", "1.0")
  implementation("g", "r33", "1.0", null, null, null, { isTransitive = false })
  implementation("g", "keep", "2.0")
}
`,
	}
	got := strings.Join(gScopeRows(t, files, "a/build.gradle.kts"), "\n")
	want := strings.Join([]string{"g:k06:1.0/", "g:k06b:1.0/", "g:k11:1.0/", "g:keep:2.0/", "g:r33:1.0/"}, "\n")
	if got != want {
		t.Errorf("--- got\n%s\n--- want\n%s", got, want)
	}
}

// Review of 0.29.317, P1: a .kts file read on its own (a file whose project
// the reader cannot tell; the name inventory) is Kotlin, and its positional
// form is read there too: every row withheld as the others beside it, and
// its name counted.
func TestKotlinPositionalInAFileReadOnItsOwn(t *testing.T) {
	files := map[string]string{
		"settings.gradle.kts": "file(\".\").listFiles().forEach { if (it.isDirectory) include(it.name) }\n",
		"a/build.gradle.kts":  "plugins { java }\ndependencies {\n  implementation(\"g\", \"d3pos\", \"1.0\")\n  implementation(group = \"g\", name = \"d3named\", version = \"1.0\")\n}\n",
	}
	got := strings.Join(gScopeRows(t, files, "a/build.gradle.kts"), "\n")
	if got != "g:d3named:/value_not_read\ng:d3pos:/value_not_read" {
		t.Errorf("read on its own: %q", got)
	}
	names := parseBuildGradleKts(files["a/build.gradle.kts"])
	sort.Strings(names)
	if strings.Join(names, " ") != "g:d3named g:d3pos" {
		t.Errorf("name inventory: %v", names)
	}
}

// Review of 0.29.317, round 2 (R2-P1, R2-P2, R2-P3), against Gradle 9.9.3
// (the reviewer's fixtures f1, f2, f3, f5).
//   - One notation with a configuring lambda inside the parentheses, or a
//     trailing comma, is one dependency, as before 0.29.317 (the widened
//     gate dropped them).
//   - A call that is not a configuration's (a helper the build defines, a
//     logger, an extra property) declares nothing.
//   - A group or name the reader cannot read holds the file: never a row
//     with no group, never a silent drop.
func TestKotlinPositionalRoundTwo(t *testing.T) {
	read := func(files map[string]string, rel string) (rows string, failed bool) {
		t.Helper()
		root := writeTree(t, files)
		w := NewWalk(root, nil)
		defer w.Close()
		d := w.Read(root+"/"+rel, Options{})
		var out []string
		for _, x := range d.Deps {
			out = append(out, x.Name+":"+x.Version)
		}
		sort.Strings(out)
		return strings.Join(out, " "), d.Failure != nil
	}
	one := map[string]string{
		"settings.gradle.kts":       "include(\"a\")\n",
		"gradle/libs.versions.toml": "[libraries]\nfoo1 = \"g:s01:1.0\"\nfoo5 = \"g:s05:1.0\"\n",
		"a/build.gradle.kts": `plugins { java }
val coords2 = "g:s02:1.0"
val v = "1.0"
dependencies {
  implementation(libs.foo1, { isTransitive = false })
  implementation(coords2, { isTransitive = false })
  implementation("g:s03:" + v, { isTransitive = false })
  implementation(libs.foo5,)
  "implementation"(coords2, { isTransitive = false })
  add("implementation", "g:s10:1.0", { isTransitive = false })
}
`,
	}
	if rows, failed := read(one, "a/build.gradle.kts"); failed || rows != "g:s01:1.0 g:s02:1.0 g:s02:1.0 g:s03:1.0 g:s05:1.0 g:s10:1.0" {
		t.Errorf("one notation with a lambda or a trailing comma: %q (failed %v)", rows, failed)
	}
	none := map[string]string{
		"settings.gradle.kts": "include(\"a\")\n",
		"a/build.gradle.kts": `plugins { java }
val grp = "g"
val nm = "t01"
fun DependencyHandlerScope.myDeps(a: String, b: String) { add("implementation", "org.my:$a:$b") }
dependencies {
  logger.lifecycle(grp, nm)
  project.extra.set("ka", "kb")
  implementation("g", "keep", "1.0")
}
`,
	}
	if rows, failed := read(none, "a/build.gradle.kts"); failed || rows != "g:keep:1.0" {
		t.Errorf("calls that are no configuration's: %q (failed %v); want only g:keep:1.0", rows, failed)
	}
	// Round 3 (R3-P1): a group or name the reader cannot read is read by
	// the string form's one rule (SR-17): a catalogue's entry or a name of
	// no value known (a loop's variable) holds the file; any other gives no
	// row of its own (never a row with no group), and the file's other rows
	// stand (a value given two values, an expression).
	for _, stmt := range []string{
		`implementation(grp as String, "p2", "1.0")`,
		`implementation("g", nm.uppercase(), "1.0")`,
		`implementation(group = grp.lowercase(), name = "n12", version = "1.0")`,
	} {
		files := map[string]string{
			"settings.gradle.kts": "include(\"a\")\n",
			"a/build.gradle.kts":  "plugins { java }\nval grp = \"g\"\nval nm = \"t\"\ndependencies {\n  " + stmt + "\n  implementation(\"g\", \"keep\", \"1.0\")\n}\n",
		}
		if rows, failed := read(files, "a/build.gradle.kts"); failed || rows != "g:keep:1.0" {
			t.Errorf("%s: rows %q (failed %v); want only g:keep:1.0, the file read", stmt, rows, failed)
		}
	}
}

// Round 3 of the review, R3-P1 (a regression vs 0.29.316): the Scala
// cross-build in the map form. A name of a value given two values (under a
// condition the reader does not decide) names nothing, as in the string
// form, and the file's other rows stand; a loop's variable holds the file,
// as in the string form. Gradle 9.9.3 declares c:lib_2.13:1, c:agreed:k and
// g:keep:2.0 (the reviewer's fixture c1m).
func TestGroovyMapFormReadsAnUnreadNameAsTheStringFormDoes(t *testing.T) {
	settings := "if (System.getenv('S') != null) { gradle.ext.scala = [depVersion: '2.13', same: 'k'] } else { gradle.ext.scala = [depVersion: '2.12', same: 'k'] }\ninclude 'a'\n"
	for _, c := range []struct{ stmt, want string }{
		{`implementation group: 'c', name: "lib_${gradle.scala.depVersion}", version: '1'`, "g:keep:2.0"},
		{`implementation group: "c${gradle.scala.depVersion}", name: 'lib', version: '1'`, "g:keep:2.0"},
		{`implementation "c:lib_${gradle.scala.depVersion}:1"`, "g:keep:2.0"},
	} {
		files := map[string]string{"settings.gradle": settings,
			"a/build.gradle": "apply plugin: 'java'\ndependencies {\n  " + c.stmt + "\n  implementation 'g:keep:2.0'\n}\n"}
		root := writeTree(t, files)
		w := NewWalk(root, nil)
		d := w.Read(root+"/a/build.gradle", Options{})
		w.Close()
		var rows []string
		for _, x := range d.Deps {
			rows = append(rows, x.Name+":"+x.Version)
		}
		sort.Strings(rows)
		if d.Failure != nil || strings.Join(rows, " ") != c.want {
			t.Errorf("%s: %q (failure %v); want %q, the file read", c.stmt, strings.Join(rows, " "), d.Failure, c.want)
		}
	}
	// A catalogue's entry as the name holds the file (fields' own rule:
	// the loop's case below is held by the loop rules too).
	kts := map[string]string{"settings.gradle.kts": "include(\"a\")\n",
		"gradle/libs.versions.toml": "[versions]\nnn = \"n02\"\n",
		"a/build.gradle.kts":        "plugins { java }\ndependencies {\n  implementation(group = \"g\", name = libs.versions.nn.get(), version = \"1.0\")\n  implementation(\"g:keep:2.0\")\n}\n"}
	root := writeTree(t, kts)
	w := NewWalk(root, nil)
	if d := w.Read(root+"/a/build.gradle.kts", Options{}); d.Failure == nil {
		t.Errorf("a catalogue's entry as the name: read, rows %v; want the file held", d.Deps)
	}
	w.Close()
	// A loop's variable in the name holds the file, in both forms.
	for _, stmt := range []string{`implementation group: 'g', name: "$d", version: '1.0'`, `implementation "g:$d:1.0"`} {
		files := map[string]string{"settings.gradle": "include 'a'\n",
			"a/build.gradle": "apply plugin: 'java'\ndependencies {\n  for (d in ['x', 'y']) { " + stmt + " }\n  implementation 'g:keep:2.0'\n}\n"}
		root := writeTree(t, files)
		w := NewWalk(root, nil)
		d := w.Read(root+"/a/build.gradle", Options{})
		w.Close()
		if d.Failure == nil {
			t.Errorf("%s in a loop: read, rows %v; want the file held", stmt, d.Deps)
		}
	}
}

// Round 4 of the review, R4-P1 and R4-P2, against Gradle 9.9.3 (the
// reviewer's fixtures g04, g12, g13, k08 to k10, g07). The hold test reads
// a name as the string form's builder writes it (${n}, not $n): a loop's
// variable followed by a literal (n + 'Core', gg + '.sub') holds the file,
// as "com.x:${n}Core:1.0" does. A name read through a local that shadows a
// catalogue's name is read, not held.
func TestFieldsHoldReadsTheNameAsTheStringForm(t *testing.T) {
	failed := func(files map[string]string, rel string) bool {
		root := writeTree(t, files)
		w := NewWalk(root, nil)
		defer w.Close()
		return w.Read(root+"/"+rel, Options{}).Failure != nil
	}
	for _, stmt := range []string{
		`implementation group: 'com.x', name: n + 'Core', version: '1.0'`,
		`implementation group: n + '.sub', name: 'y', version: '1.0'`,
		`implementation group: 'com.x', name: n + '_core', version: '1.0'`,
	} {
		files := map[string]string{"settings.gradle": "include 'a'\n",
			"a/build.gradle": "apply plugin: 'java'\ndependencies {\n  for (n in ['a1', 'a2']) { " + stmt + " }\n  implementation 'g:keep:2.0'\n}\n"}
		if !failed(files, "a/build.gradle") {
			t.Errorf("%s in a for loop: read; want the file held", stmt)
		}
	}
	for _, stmt := range []string{
		`implementation(group = "com.x", name = n + "Core", version = "1.0")`,
		`implementation("com.x", n + "Core", "1.0")`,
	} {
		files := map[string]string{"settings.gradle.kts": "include(\"a\")\n",
			"a/build.gradle.kts": "plugins { java }\ndependencies {\n  for (n in listOf(\"a1\", \"a2\")) { " + stmt + " }\n  implementation(\"g:keep:2.0\")\n}\n"}
		if !failed(files, "a/build.gradle.kts") {
			t.Errorf("%s in a for loop: read; want the file held", stmt)
		}
	}
	shadow := map[string]string{"settings.gradle": "include 'a'\n", "gradle/libs.versions.toml": "[libraries]\nkx = \"g:kx:1.0\"\n",
		"a/build.gradle": "apply plugin: 'java'\ndef libs = [grp: 'com.sh']\ndependencies {\n  implementation group: libs.grp, name: 'z', version: '1.0'\n  implementation 'g:keep:2.0'\n}\n"}
	root := writeTree(t, shadow)
	w := NewWalk(root, nil)
	d := w.Read(root+"/a/build.gradle", Options{})
	w.Close()
	var rows []string
	for _, x := range d.Deps {
		rows = append(rows, x.Name+":"+x.Version)
	}
	sort.Strings(rows)
	if d.Failure != nil || strings.Join(rows, " ") != "com.sh:z:1.0 g:keep:2.0" {
		t.Errorf("a local shadowing the catalogue's name: %v (failure %v); want com.sh:z:1.0 g:keep:2.0", rows, d.Failure)
	}
}

// Round 5 of the review, R5-3: a literal null is "not given" in every form
// (Gradle 9.9.3 declares None:n03:1.0; 0.29.316 stored the no-group row).
func TestALiteralNullIsNotGivenInEveryForm(t *testing.T) {
	files := map[string]string{"settings.gradle": "include 'a'\n",
		"a/build.gradle": "apply plugin: 'java'\ndependencies {\n  implementation group: null, name: 'n03', version: '1.0'\n  implementation 'g:keep:2.0'\n}\n"}
	got := strings.Join(gScopeRows(t, files, "a/build.gradle"), " ")
	if got != ":n03:1.0/ g:keep:2.0/" {
		t.Errorf("group: null: %q; want :n03:1.0 beside g:keep:2.0", got)
	}
}

// Round 6 of the review, R6-1: in Kotlin a literal null group or name is
// refused by Gradle 9.9.3 ("Parameter specified as non-null is null"): no
// row, where the reader stored one with no group.
func TestKotlinNullGroupOrNameGivesNoRow(t *testing.T) {
	for _, stmt := range []string{`implementation(null, "n01", "1.0")`, `implementation(group = null, name = "n02", version = "1.0")`} {
		files := map[string]string{"settings.gradle.kts": "include(\"a\")\n",
			"a/build.gradle.kts": "plugins { java }\ndependencies {\n  " + stmt + "\n  implementation(\"g:keep:2.0\")\n}\n"}
		if got := strings.Join(gScopeRows(t, files, "a/build.gradle.kts"), " "); got != "g:keep:2.0/" {
			t.Errorf("%s: %q; want only g:keep:2.0", stmt, got)
		}
	}
}

// Round 8 of the review (R8-1, positional), against Gradle 9.9.3 (the
// reviewer's fixtures b05, b06, b07, b13): the two-argument (notation,
// configuring action) overload, the action not a lambda written in the
// parentheses, is no (group, name) call: a call is positional when it has
// three or more parts or its second part is a written string. 0.29.316
// read these, and so does the reader.
func TestKotlinPositionalRoundEight(t *testing.T) {
	root := writeTree(t, map[string]string{
		"settings.gradle.kts":       "include(\"a\")\n",
		"gradle/libs.versions.toml": "[libraries]\nfoo = \"com.cat:foo:1.0\"\n",
		"a/build.gradle.kts": `plugins { java }
val coord = "com.v:b07:1.0"
val cfg: ExternalModuleDependency.() -> Unit = { isTransitive = false }
fun noTransitive(): Action<ExternalModuleDependency> = Action { isTransitive = false }
dependencies {
  implementation(libs.foo, noTransitive())
  implementation(libs.foo, cfg)
  implementation(coord, cfg)
  implementation("g", "keep", "2.0")
}
`,
	})
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(root+"/a/build.gradle.kts", Options{})
	var out []string
	for _, x := range d.Deps {
		out = append(out, x.Name+":"+x.Version)
	}
	sort.Strings(out)
	if got := strings.Join(out, " "); d.Failure != nil || got != "com.cat:foo:1.0 com.cat:foo:1.0 com.v:b07:1.0 g:keep:2.0" {
		t.Errorf("a notation and a configuring action: %q (failure %v)", got, d.Failure)
	}
}

// Round 9 of the review (positional R9-1), against Gradle 9.9.3 (the
// reviewer's fixtures t01, t10, t22): two parts are (group, name) where the
// first is one written string with no ':' (Gradle refuses it as a
// notation) or the second is a name = argument (the action's parameter is
// dependencyConfiguration): round 8's rule dropped these rows in silence.
func TestKotlinPositionalRoundNine(t *testing.T) {
	root := writeTree(t, map[string]string{
		"settings.gradle.kts":       "include(\"a\")\n",
		"gradle/libs.versions.toml": "[libraries]\nfoo = \"com.cat:foo:1.0\"\n",
		"a/build.gradle.kts": `plugins { java }
val art = "t01"
val grp = "g"
val cfg: ExternalModuleDependency.() -> Unit = { isTransitive = false }
dependencies {
  implementation("g", art)
  implementation("g", name = "t10")
  implementation(grp, name = "t11")
  testImplementation("g", art)
  implementation(libs.foo, cfg)
}
`,
	})
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(root+"/a/build.gradle.kts", Options{})
	var out []string
	for _, x := range d.Deps {
		out = append(out, x.Name+":"+x.Version)
	}
	sort.Strings(out)
	if got := strings.Join(out, " "); d.Failure != nil || got != "com.cat:foo:1.0 g:t01: g:t01: g:t10: g:t11:" {
		t.Errorf("two parts, (group, name): %q (failure %v)", got, d.Failure)
	}
}
