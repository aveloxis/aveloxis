// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// A plugins {} entry is a dependency of the project's build script, as a
// buildscript { classpath } one is (0.29.317, operator: store both). Gradle
// puts the plugin's marker, <id>:<id>.gradle.plugin:<version>, on the
// project's buildscript classpath. Every expectation below is Gradle
// 9.9.3's declared row (summary/_g0lab/oracle-fixtures/
// 0317-plugins-positional-custom.json and 0317-plugin-inheritance.json),
// or, for the Kotlin DSL's own accessors, the G0 lab's run of Apache
// Calcite (buildSrc: `embedded-kotlin`, `kotlin-dsl` apply false).
//
//   - a version written, apply false or not: a row of that version;
//   - no version, an ancestor already asked for the plugin: no row (it is on
//     the ancestor's classpath);
//   - no version, the settings' pluginManagement { plugins { } } gives one:
//     a row of that version;
//   - a core plugin (java, `java-library`, org.gradle.*): no row;
//   - alias(libs.plugins.x): the catalogue's id and version; kotlin("jvm"):
//     org.jetbrains.kotlin.jvm.
func pluginRows(t *testing.T, files map[string]string, rel string) string {
	t.Helper()
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
	var out []string
	for _, x := range d.Deps {
		if strings.HasSuffix(x.Name, ".gradle.plugin") {
			out = append(out, x.Name+":"+x.Version+"/"+x.VersionReason+" "+x.Type)
		}
	}
	if d.Failure != nil {
		out = append(out, "FAILED")
	}
	sort.Strings(out)
	return strings.Join(out, " | ")
}

func TestPluginsBlockEntriesAreRowsAsGradleDeclaresThem(t *testing.T) {
	const m = "com.example.alpha:com.example.alpha.gradle.plugin"
	const b = "com.example.beta:com.example.beta.gradle.plugin"
	groovy := map[string]string{
		"settings.gradle": "pluginManagement {\n  repositories { maven { url 'file:///fx/m2' } }\n  plugins { id 'com.example.beta' version '2.0' }\n}\ninclude 'a', 'b', 'c'\n",
		"build.gradle":    "plugins {\n  id 'com.example.alpha' version '1.0' apply false\n  id 'java'\n  id 'org.gradle.java-library'\n}\n",
		"a/build.gradle":  "plugins { id 'java' }\n",
		"b/build.gradle":  "plugins { id 'com.example.beta' apply false }\n",
		"c/build.gradle":  "plugins { id 'com.example.beta' version '2.0' apply false }\n",
	}
	for rel, want := range map[string]string{
		"build.gradle":   m + ":1.0/ build",
		"a/build.gradle": "",
		"b/build.gradle": b + ":2.0/ build",
		"c/build.gradle": b + ":2.0/ build",
	} {
		if got := pluginRows(t, groovy, rel); got != want {
			t.Errorf("groovy %s: %q; want %q", rel, got, want)
		}
	}

	kts := map[string]string{
		"settings.gradle.kts":       "pluginManagement { repositories { maven { url = uri(\"file:///fx/m2\") } } }\ninclude(\"a\")\n",
		"gradle/libs.versions.toml": "[plugins]\nalpha = { id = \"com.example.alpha\", version = \"1.0\" }\n",
		"build.gradle.kts":          "plugins {\n  alias(libs.plugins.alpha) apply false\n  kotlin(\"jvm\") version \"9.9\" apply false\n  id(\"com.example.beta\").version(\"2.0\").apply(false)\n  `java-library`\n}\n",
		"a/build.gradle.kts":        "plugins { java }\n",
	}
	want := strings.Join([]string{m + ":1.0/ build", b + ":2.0/ build", "org.jetbrains.kotlin.jvm:org.jetbrains.kotlin.jvm.gradle.plugin:9.9/ build"}, " | ")
	if got := pluginRows(t, kts, "build.gradle.kts"); got != want {
		t.Errorf("kts root: %q; want %q", got, want)
	}
	if got := pluginRows(t, kts, "a/build.gradle.kts"); got != "" {
		t.Errorf("kts a: %q; want none (java is Gradle's)", got)
	}
}

// Gradle 9.9.3 (0317-plugin-inheritance.json): a versionless id is the
// ancestor's plugin when an ancestor asked for it, applied or not; the
// settings' version answers only when no ancestor did; a plugin an
// ancestor's buildscript classpath holds gives no row of its own.
func TestPluginsBlockInheritanceAsGradleDeclaresIt(t *testing.T) {
	const r = "com.example.rbeta:com.example.rbeta.gradle.plugin"
	pm := "pluginManagement {\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.rbeta' version '2.0' }\n}\ninclude 'a'\n"
	for _, c := range []struct {
		name          string
		files         map[string]string
		root, childOf string
	}{
		{"parent apply false", map[string]string{"settings.gradle": "include 'a'\n",
			"build.gradle": "plugins { id 'com.example.ralpha' version '1.0' apply false }\n", "a/build.gradle": "plugins { id 'com.example.ralpha' }\n"},
			"com.example.ralpha:com.example.ralpha.gradle.plugin:1.0/ build", ""},
		{"parent applied", map[string]string{"settings.gradle": "include 'a'\n",
			"build.gradle": "plugins { id 'com.example.ralpha' version '1.0' }\n", "a/build.gradle": "plugins { id 'com.example.ralpha' }\n"},
			"com.example.ralpha:com.example.ralpha.gradle.plugin:1.0/ build", ""},
		{"settings version, parent asks", map[string]string{"settings.gradle": pm,
			"build.gradle": "plugins { id 'com.example.rbeta' apply false }\n", "a/build.gradle": "plugins { id 'com.example.rbeta' }\n"},
			r + ":2.0/ build", ""},
		{"settings version, only the child", map[string]string{"settings.gradle": pm,
			"build.gradle": "", "a/build.gradle": "plugins { id 'com.example.rbeta' }\n"},
			"", r + ":2.0/ build"},
		{"an ancestor's classpath", map[string]string{"settings.gradle": "include 'a'\n",
			"build.gradle":   "buildscript { dependencies { classpath 'org.example.plugins:real-alpha:1.0' } }\n",
			"a/build.gradle": "plugins { id 'com.example.ralpha' }\n"},
			"", ""},
	} {
		if got := pluginRows(t, c.files, "build.gradle"); got != c.root {
			t.Errorf("%s: root %q; want %q", c.name, got, c.root)
		}
		if got := pluginRows(t, c.files, "a/build.gradle"); got != c.childOf {
			t.Errorf("%s: a %q; want %q", c.name, got, c.childOf)
		}
	}
}

// The Kotlin DSL's own accessors carry the version of the Kotlin DSL
// plugins that ships with the running Gradle (Gradle 9.9.3's
// expectedKotlinDslPluginsVersion is 6.7.13; Calcite's 8.14.8 build
// declared 5.2.0): which Gradle runs the build is not read, so the row says
// its version was not read. Ids from Gradle 9.9.3's
// KotlinDependencyExtensionsKt. Any other backtick accessor is Gradle's own
// plugin or a precompiled script plugin of the build: no row.
func TestKotlinDslAccessorsAreRowsWithTheirVersionNotRead(t *testing.T) {
	files := map[string]string{
		"buildSrc/settings.gradle.kts": "",
		"buildSrc/build.gradle.kts":    "plugins {\n    `embedded-kotlin`\n    `kotlin-dsl` apply false\n    `java-gradle-plugin`\n}\n",
	}
	want := "org.gradle.kotlin.embedded-kotlin:org.gradle.kotlin.embedded-kotlin.gradle.plugin:/value_not_read build | " +
		"org.gradle.kotlin.kotlin-dsl:org.gradle.kotlin.kotlin-dsl.gradle.plugin:/value_not_read build"
	if got := pluginRows(t, files, "buildSrc/build.gradle.kts"); got != want {
		t.Errorf("%q; want %q", got, want)
	}
}

// A version the reader cannot read is no version, said: the row stands
// with value_not_read. And settings whose pluginManagement plugins the
// reader does not read (Calcite's idv(..) helper) leave a versionless id's
// version unknown: a row, withheld, never a silent drop. A precompiled
// script plugin of buildSrc gives no row (Gradle takes it from buildSrc,
// with no marker).
func TestPluginVersionsTheReaderCannotRead(t *testing.T) {
	files := map[string]string{
		"settings.gradle.kts":                                "pluginManagement {\n  plugins {\n    fun String.v() = extra[\"$this.version\"].toString()\n    fun PluginDependenciesSpec.idv(id: String) = id(id) version id.v()\n    idv(\"com.example.x\")\n  }\n}\ninclude(\"a\", \"b\")\n",
		"gradle.properties":                                  "xv=3.0\n",
		"build.gradle.kts":                                   "plugins {\n  id(\"com.example.y\") version System.getenv(\"V\")\n  id(\"com.example.z\") version \"${property(\"xv\")}\"\n}\n",
		"a/build.gradle.kts":                                 "plugins { id(\"com.example.x\") }\n",
		"b/build.gradle.kts":                                 "plugins { id(\"my-conventions\") }\n",
		"buildSrc/build.gradle.kts":                          "plugins { `kotlin-dsl` }\n",
		"buildSrc/src/main/kotlin/my-conventions.gradle.kts": "plugins { java }\n",
	}
	// (Operator, 2026-12-11, R29-2: an entry the unread block may give
	// gives no row, as 0.29.316 gave none; the withheld row here was the
	// accepted loss when phantom rows for the build's own plugins went.)
	if got := pluginRows(t, files, "a/build.gradle.kts"); got != "" {
		t.Errorf("a: %q; want no row (the settings' unread block, R29-2)", got)
	}
	if got := pluginRows(t, files, "b/build.gradle.kts"); got != "" {
		t.Errorf("b: %q; want none (a precompiled script plugin of buildSrc)", got)
	}
	root := pluginRows(t, files, "build.gradle.kts")
	if !strings.Contains(root, "com.example.y:com.example.y.gradle.plugin:/value_not_read build") {
		t.Errorf("root: %q; want y withheld", root)
	}
	if strings.Contains(root, "com.example.z") && !strings.Contains(root, "com.example.z:com.example.z.gradle.plugin:/value_not_read") &&
		!strings.Contains(root, "com.example.z:com.example.z.gradle.plugin:3.0/") {
		t.Errorf("root: %q; z must be 3.0 or withheld, never another value", root)
	}
}

// The settings' own plugins { } block puts plugins on the SETTINGS'
// classpath: no project's build file declares them (the lab's init script
// records none for any project).
func TestSettingsPluginsAreNoProjectRows(t *testing.T) {
	files := map[string]string{
		"settings.gradle": "plugins { id 'org.gradle.toolchains.foojay-resolver-convention' version '0.8.0' }\n",
		"build.gradle":    "apply plugin: 'java'\n",
	}
	if got := pluginRows(t, files, "build.gradle"); got != "" {
		t.Errorf("%q; want none", got)
	}
}

// Two catalogue plugin aliases that normalize alike (a-b and a_b): two ids,
// no entry (the accessor finds none: no row); one id at two versions, the
// row withheld. Whatever order the catalogue's map gives them in: read many
// times, the answer is one.
func TestCataloguePluginAliasesThatNormalizeAlike(t *testing.T) {
	for _, c := range []struct{ toml, alias, want string }{
		{"[plugins]\na-b = { id = \"com.example.one\", version = \"1.0\" }\na_b = { id = \"com.example.two\", version = \"1.0\" }\n", "a.b", ""},
		{"[plugins]\na-b = { id = \"com.example.one\", version = \"1.0\" }\na_b = { id = \"com.example.one\", version = \"2.0\" }\n", "a.b",
			"com.example.one:com.example.one.gradle.plugin:/value_not_read build"},
		{"[versions]\npv = \"3.0\"\n[plugins]\nab = { id = \"com.example.one\", version.ref = \"pv\" }\n", "ab",
			"com.example.one:com.example.one.gradle.plugin:3.0/ build"},
		{"[plugins]\nab = \"com.example.one:4.0\"\n", "ab", "com.example.one:com.example.one.gradle.plugin:4.0/ build"},
	} {
		files := map[string]string{
			"settings.gradle.kts":       "",
			"gradle/libs.versions.toml": c.toml,
			"build.gradle.kts":          "plugins { alias(libs.plugins." + c.alias + ") apply false }\n",
		}
		for n := 0; n < 20; n++ {
			if got := pluginRows(t, files, "build.gradle.kts"); got != c.want {
				t.Fatalf("%q, read %d: %q; want %q", c.toml, n, got, c.want)
			}
		}
	}
}

// A build file whose project the reader cannot tell (settings it does not
// evaluate: opensearch-sql's doctest/build.gradle in the G0 lab's fifth
// run) is read without its build, and every row's version is withheld.
// Its plugins {} entries with a version written are rows too, withheld
// alike; a versionless one is not (whether it is an ancestor's plugin is
// not known), nor alias(..) (no catalogue is read there).
func TestPluginRowsOfAFileWhoseProjectIsNotKnown(t *testing.T) {
	files := map[string]string{
		"settings.gradle": "file('.').eachDir { include it.name }\n",
		"doctest/build.gradle": "plugins {\n    id 'base'\n    id 'com.wiredforcode.spawn'\n    id \"de.undercouch.download\" version \"5.3.0\"\n}\n" +
			"dependencies { implementation 'g:lib:1.0' }\n",
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, "doctest", "build.gradle"), Options{})
	var got []string
	for _, x := range d.Deps {
		got = append(got, x.Name+":"+x.Version+"/"+x.VersionReason+" "+x.Type)
	}
	sort.Strings(got)
	want := "de.undercouch.download:de.undercouch.download.gradle.plugin:/value_not_read build | g:lib:/value_not_read runtime"
	if strings.Join(got, " | ") != want || d.Failure != nil {
		t.Errorf("%q (failure %v); want %q", strings.Join(got, " | "), d.Failure, want)
	}
}

// A plugin alias into a catalogue the reader does not read (vscode-gradle's
// settings: plugin('spotless', ..).version(<a condition on the JVM>)) gives
// no row of its own, and costs the file nothing: before 0.29.317 the alias
// was never read; resolving it through the accessor held the whole build
// file, every right row with it (the G0 lab's fifth run, a regression the
// measurement found). Its name is not known, so it has no row: a known
// difference (docs/architecture/analysis.md).
func TestAPluginAliasTheReaderCannotResolveCostsOnlyItsOwnRow(t *testing.T) {
	files := map[string]string{
		"settings.gradle": "dependencyResolutionManagement {\n  versionCatalogs {\n    libs {\n" +
			"      plugin('spotless', 'com.diffplug.spotless').version(JavaVersion.current().isJava8() ? '6.13.0' : '6.22.0')\n" +
			"    }\n  }\n}\ninclude('a')\n",
		"build.gradle": "plugins {\n  id 'java'\n  id 'com.google.protobuf' version '0.9.6'\n  alias(libs.plugins.spotless)\n}\n" +
			"dependencies { implementation 'g:lib:1.0' }\n",
		"a/build.gradle": "dependencies { implementation 'g:a:2.0' }\n",
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, "build.gradle"), Options{})
	var got []string
	for _, x := range d.Deps {
		got = append(got, x.Name+":"+x.Version+"/"+x.VersionReason)
	}
	sort.Strings(got)
	want := "com.google.protobuf:com.google.protobuf.gradle.plugin:0.9.6/ | g:lib:1.0/"
	if d.Failure != nil || strings.Join(got, " | ") != want {
		t.Errorf("%q (failure %v); want %q", strings.Join(got, " | "), d.Failure, want)
	}
}

// The review of 0.29.317's plugin rows (PL1 to PL9), each against Gradle
// 9.9.3 (the reviewer's fixtures f1 to f4; f3 with versions listed so a
// dynamic one resolves). want "" is no row of the plugin; a row must never
// carry a version Gradle would not declare there.
func TestPluginRowsReview(t *testing.T) {
	const x = "com.example.x:com.example.x.gradle.plugin"
	pm := func(v string) string {
		return "pluginManagement { plugins { id 'com.example.x' version '" + v + "' } }\ninclude 'a'\n"
	}
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  string
	}{
		// PL1: the plugin is already on the ancestor's classpath: no row,
		// a version written or not (the catalogue's common pattern).
		{"PL1 alias in root and child", map[string]string{"settings.gradle.kts": "include(\"a\")\n",
			"gradle/libs.versions.toml": "[plugins]\nxp = { id = \"com.example.x\", version = \"1.0\" }\n",
			"build.gradle.kts":          "plugins { alias(libs.plugins.xp) apply false }\n", "a/build.gradle.kts": "plugins { alias(libs.plugins.xp) }\n"},
			"a/build.gradle.kts", ""},
		{"PL1 same version in the child", map[string]string{"settings.gradle": "include 'a'\n",
			"build.gradle": "plugins { id 'com.example.x' version '1.0' apply false }\n", "a/build.gradle": "plugins { id 'com.example.x' version '1.0' }\n"},
			"a/build.gradle", ""},
		// PL2: a catalogue version that is no one version is the row,
		// withheld, as the same written in the file is; never dropped, and
		// never the settings' version in its place.
		{"PL2 dynamic", map[string]string{"settings.gradle.kts": "",
			"gradle/libs.versions.toml": "[plugins]\nxp = { id = \"com.example.x\", version = \"1.+\" }\n", "build.gradle.kts": "plugins { alias(libs.plugins.xp) }\n"},
			"build.gradle.kts", x + ":/value_not_read build"},
		{"PL2 dynamic beside a settings version", map[string]string{"settings.gradle": pm("1.0"),
			"gradle/libs.versions.toml": "[plugins]\nxp = { id = \"com.example.x\", version = \"1.+\" }\n", "build.gradle": "plugins { alias(libs.plugins.xp) }\n"},
			"build.gradle", x + ":/value_not_read build"},
		{"PL2 a range through a ref", map[string]string{"settings.gradle": pm("1.0"),
			"gradle/libs.versions.toml": "[versions]\nxv = \"[1.0,2.0)\"\n[plugins]\nxp = { id = \"com.example.x\", version.ref = \"xv\" }\n", "build.gradle": "plugins { alias(libs.plugins.xp) }\n"},
			"build.gradle", x + ":/value_not_read build"},
		// PL3: a prefer-only rich version is no version for a plugin: the
		// settings' version answers.
		{"PL3 prefer only", map[string]string{"settings.gradle": pm("1.1"),
			"gradle/libs.versions.toml": "[plugins]\nxp = { id = \"com.example.x\", version = { prefer = \"1.0\" } }\n", "build.gradle": "plugins { alias(libs.plugins.xp) }\n"},
			"build.gradle", x + ":1.1/ build"},
		// PL4: a catalogue accessor on an ancestor's buildscript classpath
		// may be the plugin, as a written coordinate may.
		{"PL4 classpath by accessor", map[string]string{"settings.gradle": pm("1.0"),
			"gradle/libs.versions.toml": "[libraries]\nra = \"org.example.plugins:real-x:1.0\"\n",
			"build.gradle":              "buildscript { dependencies { classpath libs.ra } }\n", "a/build.gradle": "plugins { id 'com.example.x' }\n"},
			"a/build.gradle", x + ":/value_not_read build"},
		// PL5: buildSrc's dependencies are on every project's classpath.
		{"PL5 buildSrc", map[string]string{"settings.gradle": pm("1.0"),
			"buildSrc/build.gradle": "repositories { mavenCentral() }\ndependencies { implementation 'org.example.plugins:real-x:1.0' }\n",
			"build.gradle":          "plugins { id 'com.example.x' }\n"},
			"build.gradle", x + ":/value_not_read build"},
		// PL6: a child the build asks for before its parent
		// (evaluationDependsOn): Gradle configures the parent first, so the
		// parent's plugin is inherited, and the child has no row.
		{"PL6 evaluated before its parent", map[string]string{"settings.gradle": "pluginManagement { plugins { id 'com.example.x' version '1.0' } }\ninclude 'a', 'a:b'\n",
			"build.gradle": "evaluationDependsOn(':a:b')\n", "a/build.gradle": "plugins { id 'com.example.x' }\n", "a/b/build.gradle": "plugins { id 'com.example.x' }\n"},
			"a/b/build.gradle", ""}, // Gradle 9.9.3: only :a's marker (round 2, R2-1: Gradle configures :a first)
		// PL7: a pluginManagement the reader does not read whole.
		{"PL7 plugins under a condition", map[string]string{"settings.gradle": "pluginManagement { if (true) { plugins { id 'com.example.x' version '1.0' } } }\n",
			"build.gradle": "plugins { id 'com.example.x' }\n"},
			"build.gradle", ""}, // no row, as 0.29.316 (R29-2, operator 2026-12-11)
		{"PL7 a local of pluginManagement", map[string]string{"settings.gradle.kts": "pluginManagement {\n  val v = \"1.0\"\n  plugins { id(\"com.example.x\") version v }\n}\n",
			"gradle.properties": "v=1.1\n", "build.gradle.kts": "plugins { id(\"com.example.x\") }\n"},
			"build.gradle.kts", x + ":/value_not_read build"},
		// PL8: the Kotlin DSL's other accessors, with Gradle 9.9.3's ids.
		{"PL8 kotlin-dsl-base", map[string]string{"settings.gradle.kts": "", "build.gradle.kts": "plugins { `kotlin-dsl-base` }\n"},
			"build.gradle.kts", "org.gradle.kotlin.kotlin-dsl.base:org.gradle.kotlin.kotlin-dsl.base.gradle.plugin:/value_not_read build"},
		{"PL8 precompiled script plugins", map[string]string{"settings.gradle.kts": "", "build.gradle.kts": "plugins { `kotlin-dsl-precompiled-script-plugins` }\n"},
			"build.gradle.kts", "org.gradle.kotlin.kotlin-dsl.precompiled-script-plugins:org.gradle.kotlin.kotlin-dsl.precompiled-script-plugins.gradle.plugin:/value_not_read build"},
		{"PL8 embeddedKotlin", map[string]string{"settings.gradle.kts": "", "build.gradle.kts": "plugins { embeddedKotlin(\"jvm\") }\n"},
			"build.gradle.kts", "org.jetbrains.kotlin.jvm:org.jetbrains.kotlin.jvm.gradle.plugin:/value_not_read build"},
		// PL9: a plugin's accessor given to a configuration is refused by
		// Gradle: no marker row there.
		{"PL9 plugin accessor as a dependency", map[string]string{"settings.gradle": "",
			"gradle/libs.versions.toml": "[plugins]\nxp = { id = \"com.example.x\", version = \"1.0\" }\n",
			"build.gradle":              "apply plugin: 'java'\ndependencies { compileOnly libs.plugins.xp }\n"},
			"build.gradle", ""},
	} {
		if got := pluginRows(t, c.files, c.rel); got != c.want {
			t.Errorf("%s: %s %q; want %q", c.name, c.rel, got, c.want)
		}
	}
}

// Review of 0.29.317, round 2 (R2-1, R2-2, R2-3), each against Gradle 9.9.3
// (the reviewer's fixtures c01 to c16).
//   - Gradle configures every ancestor before a project, evaluationDependsOn
//     or not: the child's own versioned plugin is its row (c04); one its
//     parent asks for too is not (c05).
//   - val v: String by settings, in pluginManagement, is the settings'
//     property v (c01); a plugin pluginManagement does not list gets no
//     row for it (c13).
//   - Only buildSrc's runtime dependencies are on a project's classpath: an
//     empty buildSrc, one of precompiled scripts or of compileOnly, and an
//     included build leave the settings' version standing (c02, c03, c16,
//     c10, c14); buildSrc's implementation may be the plugin (c15).
func TestPluginRowsRoundTwo(t *testing.T) {
	const x = "com.example.x:com.example.x.gradle.plugin"
	const y = "com.example.y:com.example.y.gradle.plugin"
	pm := "pluginManagement { plugins { id 'com.example.x' version '1.0' } }\n"
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  string
	}{
		{"c04 evaluated early, its own plugin", map[string]string{"settings.gradle": "include 'a', 'a:b'\n",
			"build.gradle": "evaluationDependsOn(':a:b')\n", "a/build.gradle": "", "a/b/build.gradle": "plugins { id 'com.example.y' version '1.0' }\n"},
			"a/b/build.gradle", y + ":1.0/ build"},
		{"c05 evaluated early, the parent's plugin", map[string]string{"settings.gradle": "include 'a', 'a:b'\n",
			"build.gradle": "evaluationDependsOn(':a:b')\n", "a/build.gradle": "plugins { id 'com.example.x' version '1.0' }\n",
			"a/b/build.gradle": "plugins { id 'com.example.x' version '1.0' }\n"},
			"a/b/build.gradle", ""},
		{"PL6 corrected: the grandchild of a parent that asks", map[string]string{"settings.gradle": pm + "include 'a', 'a:b'\n",
			"build.gradle": "evaluationDependsOn(':a:b')\n", "a/build.gradle": "plugins { id 'com.example.x' }\n", "a/b/build.gradle": "plugins { id 'com.example.x' }\n"},
			"a/b/build.gradle", ""},
		{"c01 by settings", map[string]string{"settings.gradle.kts": "pluginManagement {\n  val xVersion: String by settings\n  repositories { mavenCentral() }\n  plugins { id(\"com.example.x\") version xVersion }\n}\ninclude(\"a\")\n",
			"gradle.properties": "xVersion=1.0\n", "a/build.gradle.kts": "plugins { id(\"com.example.x\") }\n"},
			"a/build.gradle.kts", x + ":1.0/ build"},
		{"c12 dotted repositories", map[string]string{"settings.gradle": "pluginManagement {\n  repositories.mavenCentral()\n  plugins { id 'com.example.x' version '1.0' }\n}\n",
			"build.gradle": "plugins { id 'com.example.x' }\n"},
			"build.gradle", x + ":1.0/ build"},
		{"c13 a plugin pluginManagement does not list", map[string]string{"settings.gradle.kts": "pluginManagement {\n  val xVersion: String by settings\n  includeBuild(\"build-logic\")\n  plugins { id(\"com.example.x\") version xVersion }\n}\n",
			"gradle.properties": "xVersion=1.0\n", "build.gradle.kts": "plugins { id(\"my.local\") }\n"},
			"build.gradle.kts", ""},
		{"c02 buildSrc of precompiled scripts", map[string]string{"settings.gradle": pm, "buildSrc/build.gradle": "plugins { id 'groovy-gradle-plugin' }\n",
			"buildSrc/src/main/groovy/conv.gradle": "", "build.gradle": "plugins { id 'com.example.x' }\n"},
			"build.gradle", x + ":1.0/ build"},
		{"c03 empty buildSrc", map[string]string{"settings.gradle": pm, "buildSrc/build.gradle": "", "build.gradle": "plugins { id 'com.example.x' }\n"},
			"build.gradle", x + ":1.0/ build"},
		// c16 (buildSrc of compileOnly only): Gradle 9.9.3 gives 1.0; round 4
		// of the review made any buildSrc dependencies {} block withhold
		// (R4-1: a rule over its declarations needed three narrowings), so
		// it is withheld: honest, not wrong.
		{"c16 buildSrc compileOnly", map[string]string{"settings.gradle": pm,
			"buildSrc/build.gradle": "apply plugin: 'java'\ndependencies { compileOnly 'org.example.plugins:real-x:1.0' }\n", "build.gradle": "plugins { id 'com.example.x' }\n"},
			"build.gradle", x + ":/value_not_read build"},
		{"c14 an included build", map[string]string{"settings.gradle": "pluginManagement {\n  includeBuild('build-logic')\n  plugins { id 'com.example.x' version '1.0' }\n}\n",
			"build-logic/settings.gradle": "", "build-logic/build.gradle": "apply plugin: 'java'\ndependencies { implementation 'org.example.plugins:real-x:1.0' }\n",
			"build.gradle": "plugins { id 'com.example.x' }\n"},
			"build.gradle", x + ":1.0/ build"},
		{"c15 buildSrc implementation", map[string]string{"settings.gradle": pm,
			"buildSrc/build.gradle": "apply plugin: 'java'\ndependencies { implementation 'org.example.plugins:real-x:1.0' }\n", "build.gradle": "plugins { id 'com.example.x' }\n"},
			"build.gradle", x + ":/value_not_read build"},
	} {
		if got := pluginRows(t, c.files, c.rel); got != c.want {
			t.Errorf("%s: %s %q; want %q", c.name, c.rel, got, c.want)
		}
	}
}

// Round 3 of the review (R3-1, R3-2, plugins), against Gradle 9.9.3 (the
// reviewer's fixtures d06 and b01, b02, b06, b12).
func TestPluginRowsRoundThree(t *testing.T) {
	// R3-1: a project its parent evaluates while the parent is evaluated
	// (evaluationDependsOnChildren) runs once, as Gradle configures it once:
	// its row is the one of that moment, g:m:1.0, and no other.
	files := map[string]string{
		"settings.gradle":  "include 'a', 'a:b'\n",
		"build.gradle":     "evaluationDependsOn(':a:b')\n",
		"a/build.gradle":   "ext.n = 'm'\nevaluationDependsOnChildren()\next.n = 'n'\n",
		"a/b/build.gradle": "apply plugin: 'java'\ndependencies { implementation \"g:${n}:1.0\" }\n",
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	d := w.Read(filepath.Join(root, "a", "b", "build.gradle"), Options{})
	w.Close()
	var rows []string
	for _, x := range d.Deps {
		rows = append(rows, x.Name+":"+x.Version+"/"+x.VersionReason)
	}
	sort.Strings(rows)
	if strings.Join(rows, " ") != "g:m:1.0/" {
		t.Errorf("a project evaluated by its parent mid-evaluation: %v; want g:m:1.0 only", rows)
	}
	// R3-2: buildSrc whose runtime dependencies the reader does not read as
	// literal rows (a catalogue's accessor, an applied script, a loop over
	// add) may hold the plugin: the settings' version is withheld, never
	// stored where Gradle declares no marker.
	const x = "com.example.x:com.example.x.gradle.plugin"
	pm := "pluginManagement { plugins { id 'com.example.x' version '1.0' } }\n"
	// A Kotlin buildSrc with only its own plugins (the kotlin-dsl plugin):
	// no runtime dependency, the settings' version stands (Gradle 9.9.3:
	// round 2's c02 shape).
	kdsl := map[string]string{"settings.gradle": pm, "build.gradle": "plugins { id 'com.example.x' }\n",
		"buildSrc/build.gradle.kts": "plugins { `kotlin-dsl` }\nrepositories { gradlePluginPortal() }\n"}
	if got := pluginRows(t, kdsl, "build.gradle"); got != x+":1.0/ build" {
		t.Errorf("a Kotlin buildSrc of its own plugins only: %q; want 1.0", got)
	}
	for name, bs := range map[string]map[string]string{
		"a catalogue accessor (Kotlin)": {"buildSrc/settings.gradle.kts": "dependencyResolutionManagement { versionCatalogs { create(\"libs\") { from(files(\"../gradle/libs.versions.toml\")) } } }\n",
			"buildSrc/build.gradle.kts": "plugins { `kotlin-dsl` }\ndependencies { implementation(libs.xplug) }\n",
			"gradle/libs.versions.toml": "[libraries]\nxplug = \"org.example.plugins:real-x:1.0\"\n"},
		"an applied script": {"buildSrc/build.gradle": "apply plugin: 'java'\napply from: 'deps.gradle'\n",
			"buildSrc/deps.gradle": "dependencies { implementation 'org.example.plugins:real-x:1.0' }\n"},
		"a loop over add": {"buildSrc/build.gradle": "apply plugin: 'java'\n['implementation'].each { c -> dependencies.add(c, 'org.example.plugins:real-x:1.0') }\n"},
		"a catalogue accessor (Groovy, no plugins block)": {"buildSrc/settings.gradle": "dependencyResolutionManagement { versionCatalogs { libs { from(files('../gradle/libs.versions.toml')) } } }\n",
			"buildSrc/build.gradle":     "apply plugin: 'java'\ndependencies { implementation libs.xplug }\n",
			"gradle/libs.versions.toml": "[libraries]\nxplug = \"org.example.plugins:real-x:1.0\"\n"},
	} {
		files := map[string]string{"settings.gradle": pm, "build.gradle": "plugins { id 'com.example.x' }\n"}
		for k, v := range bs {
			files[k] = v
		}
		if got := pluginRows(t, files, "build.gradle"); got != x+":/value_not_read build" {
			t.Errorf("buildSrc with %s: %q; want the settings' version withheld", name, got)
		}
	}
}

// Round 4 of the review (plugins R4-1, R4-2), against Gradle 9.9.3 (the
// reviewer's fixtures f01 to f11). buildSrc with a dependencies {} block, a
// configurations block or an applied script may put the plugin on the
// classpath: the settings' version is withheld, never stored where Gradle
// declares no marker. buildSrc with none of them (its own plugins, its
// repositories, compiler options) leaves the settings' version standing.
func TestPluginRowsRoundFour(t *testing.T) {
	const x = "com.example.x:com.example.x.gradle.plugin"
	pm := "pluginManagement { plugins { id 'com.example.x' version '1.0' } }\n"
	for name, c := range map[string]struct{ bs, want string }{
		"files(..)":             {"apply plugin: 'java'\ndependencies { implementation files('libs/x.jar') }\n", x + ":/value_not_read build"},
		"kotlin(gradle-plugin)": {"plugins { `kotlin-dsl` }\ndependencies { implementation(kotlin(\"gradle-plugin\", \"1.0\")) }\n", x + ":/value_not_read build"},
		"project(..)":           {"apply plugin: 'java'\ndependencies { implementation project(':sub') }\n", x + ":/value_not_read build"},
		"another catalogue":     {"apply plugin: 'java'\ndependencies { implementation buildLibs.xplug }\n", x + ":/value_not_read build"},
		"apply { from }":        {"apply plugin: 'java'\napply { from 'deps.gradle' }\n", x + ":/value_not_read build"},
		"dependencies.x":        {"apply plugin: 'java'\ndependencies.implementation 'org.example.plugins:real-x:1.0'\n", x + ":/value_not_read build"},
		"compiler options":      {"apply plugin: 'java'\ntasks.withType(JavaCompile) { options.compilerArgs.add('-Xlint') }\n", x + ":1.0/ build"},
	} {
		name := name
		if strings.HasPrefix(c.bs, "plugins { `") {
			name += " (kts)"
		}
		bsFile := "buildSrc/build.gradle"
		if strings.Contains(name, "kts") {
			bsFile = "buildSrc/build.gradle.kts"
		}
		files := map[string]string{"settings.gradle": pm, "build.gradle": "plugins { id 'com.example.x' }\n", bsFile: c.bs}
		if got := pluginRows(t, files, "build.gradle"); got != c.want {
			t.Errorf("buildSrc %s: %q; want %q", name, got, c.want)
		}
	}
}

// Round 5 of the review (plugins R5-1 to R5-5), against Gradle 9.9.3 (the
// reviewer's fixtures g02, g04, g05, g06, g07, g08, g09): where the plugin
// may be on the classpath already, the settings' version is never stored.
func TestPluginRowsRoundFive(t *testing.T) {
	const x = "com.example.x:com.example.x.gradle.plugin"
	pm := "pluginManagement { plugins { id 'com.example.x' version '1.0' } }\n"
	withheld := x + ":/value_not_read build"
	for name, c := range map[string]struct {
		files map[string]string
		rel   string
		want  string
	}{
		"R5-1 project.dependencies.add in buildSrc": {map[string]string{"settings.gradle": pm, "build.gradle": "plugins { id 'com.example.x' }\n",
			"buildSrc/build.gradle": "apply plugin: 'java'\nproject.dependencies.add('implementation', 'org.example.plugins:real-x:1.0')\n"}, "build.gradle", withheld},
		"R5-2 a plugin buildSrc defines": {map[string]string{"settings.gradle": pm, "build.gradle": "plugins { id 'com.example.x' }\n",
			"buildSrc/build.gradle": "plugins { id 'java-gradle-plugin' }\ngradlePlugin { plugins { x { id = 'com.example.x'; implementationClass = 'X' } } }\n"}, "build.gradle", withheld},
		"R5-2 a plugin descriptor in buildSrc": {map[string]string{"settings.gradle": pm, "build.gradle": "plugins { id 'com.example.x' }\n",
			"buildSrc/src/main/resources/META-INF/gradle-plugins/com.example.x.properties": "implementation-class=X\n"}, "build.gradle", withheld},
		"R5-3 the settings' buildscript classpath": {map[string]string{"settings.gradle": pm + "buildscript { dependencies { classpath 'org.example.plugins:real-x:1.0' } }\n",
			"build.gradle": "plugins { id 'com.example.x' }\n"}, "build.gradle", withheld},
		"R5-3 the settings' own plugins": {map[string]string{"settings.gradle": pm + "plugins { id 'com.example.x' }\n",
			"build.gradle": "plugins { id 'com.example.x' }\n"}, "build.gradle", ""},
		"R5-4 a marker on an ancestor's classpath": {map[string]string{"settings.gradle": "pluginManagement { plugins { id 'com.example.x' version '1.1' } }\ninclude 'a'\n",
			"build.gradle":   "buildscript { dependencies { classpath 'com.example.x:com.example.x.gradle.plugin:1.0' } }\n",
			"a/build.gradle": "plugins { id 'com.example.x' }\n"}, "a/build.gradle", ""},
		"R5-5 a plugin applied in buildSrc": {map[string]string{"settings.gradle": pm, "build.gradle": "plugins { id 'com.example.x' }\n",
			"buildSrc/build.gradle": "plugins { id 'conv' }\n"}, "build.gradle", withheld},
	} {
		if got := pluginRows(t, c.files, c.rel); got != c.want {
			t.Errorf("%s: %s %q; want %q", name, c.rel, got, c.want)
		}
	}
}

// Round 6 of the review (plugins L1 to L3), against Gradle 9.9.3 (the
// reviewer's fixtures r6c, r6d, g12): a classpath of the settings written
// any way, buildSrc's jar or sources taken from elsewhere, and a buildSrc
// build file the reader may not read (a link out of the clone) may put the
// plugin on the classpath: the settings' version is withheld. A settings
// buildscript of repositories alone leaves it standing.
func TestPluginRowsRoundSix(t *testing.T) {
	const x = "com.example.x:com.example.x.gradle.plugin"
	pm := "pluginManagement { plugins { id 'com.example.x' version '1.0' } }\n"
	withheld := x + ":/value_not_read build"
	for name, c := range map[string]struct {
		files map[string]string
		want  string
	}{
		"settings add('classpath', ..)":   {map[string]string{"settings.gradle": pm + "buildscript { dependencies { add('classpath', 'org.example.plugins:real-x:1.0') } }\n"}, withheld},
		"settings dependencies.classpath": {map[string]string{"settings.gradle": pm + "buildscript { dependencies.classpath 'org.example.plugins:real-x:1.0' }\n"}, withheld},
		"settings repositories only":      {map[string]string{"settings.gradle": pm + "buildscript { repositories { mavenCentral() } }\n"}, x + ":1.0/ build"},
		"buildSrc jar from zipTree": {map[string]string{"settings.gradle": pm,
			"buildSrc/build.gradle": "apply plugin: 'java'\njar { from(zipTree('libs/x.jar')) }\n"}, withheld},
		"buildSrc sources from elsewhere": {map[string]string{"settings.gradle": pm,
			"buildSrc/build.gradle": "plugins { id 'groovy-gradle-plugin' }\nsourceSets { main { resources { srcDir '../x-plugin/src/main/resources' } } }\n"}, withheld},
	} {
		c.files["build.gradle"] = "plugins { id 'com.example.x' }\n"
		if got := pluginRows(t, c.files, "build.gradle"); got != c.want {
			t.Errorf("%s: %q; want %q", name, got, c.want)
		}
	}
	// L3: buildSrc's build file a link out of the clone: there, not read.
	root := writeTree(t, map[string]string{"settings.gradle": pm, "build.gradle": "plugins { id 'com.example.x' }\n", "buildSrc/.keep": ""})
	outside := filepath.Join(t.TempDir(), "build.gradle")
	if err := os.WriteFile(outside, []byte("dependencies { implementation 'org.example.plugins:real-x:1.0' }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "buildSrc", "build.gradle")); err != nil {
		t.Fatal(err)
	}
	w := NewWalk(root, nil)
	d := w.Read(filepath.Join(root, "build.gradle"), Options{})
	w.Close()
	for _, r := range d.Deps {
		if r.Name == x && r.Version != "" {
			t.Errorf("buildSrc's build file a link out of the clone: %s at %q; want withheld", r.Name, r.Version)
		}
	}
}

// Round 7 of the review, R7-1 (plugins), against Gradle 9.9.3 (the
// reviewer's fixtures s01, s02): pluginManagement's resolutionStrategy
// (useVersion, useModule) overrides a version written in the build file: a
// pluginManagement the reader does not read whole withholds a written
// version too, never stores the written one.
func TestPluginRowsRoundSeven(t *testing.T) {
	const x = "com.example.x:com.example.x.gradle.plugin"
	for name, settings := range map[string]string{
		"useVersion": "pluginManagement { resolutionStrategy { eachPlugin { if (requested.id.id == 'com.example.x') { useVersion('1.1') } } } }\n",
		"useModule":  "pluginManagement { resolutionStrategy { eachPlugin { if (requested.id.id == 'com.example.x') { useModule(\"org.example.plugins:real-x:${requested.version}\") } } } }\n",
	} {
		files := map[string]string{"settings.gradle": settings, "build.gradle": "plugins { id 'com.example.x' version '1.0' }\n"}
		if got := pluginRows(t, files, "build.gradle"); got != x+":/value_not_read build" {
			t.Errorf("%s: %q; want the written version withheld", name, got)
		}
	}
}

// Round 8 of the review (R8-1 to R8-3, plugins), against Gradle 9.9.3 (the
// reviewer's fixtures p08, p10, c3, q08): only a resolutionStrategy (or
// eachPlugin, useVersion, useModule, or a script the settings apply, which
// may hold one) overrides a version written in a build file, wherever the
// settings write it (a settingsEvaluated hook too). An unread
// pluginManagement plugins entry or local cannot: the written version is
// kept, as Gradle keeps it.
func TestPluginRowsRoundEight(t *testing.T) {
	const kx = "org.jetbrains.kotlin.jvm:org.jetbrains.kotlin.jvm.gradle.plugin"
	kept := map[string]map[string]string{
		"Quarkus's template (an unread pluginManagement plugins entry)": {
			"settings.gradle.kts": "pluginManagement {\n  val quarkusPluginVersion: String by settings\n  val quarkusPluginId: String by settings\n  repositories { mavenCentral(); gradlePluginPortal() }\n  plugins { id(quarkusPluginId) version quarkusPluginVersion }\n}\n",
			"build.gradle.kts":    "plugins { kotlin(\"jvm\") version \"2.0.0\" }\n"},
		"Flutter's local (def x = { .. }())": {
			"settings.gradle": "pluginManagement {\n  def flutterSdkPath = { def p = new Properties(); p.getProperty('flutter.sdk') }()\n  repositories { google(); mavenCentral() }\n}\n",
			"build.gradle":    "plugins { id 'org.jetbrains.kotlin.jvm' version '2.0.0' }\n"},
	}
	for name, files := range kept {
		rel := "build.gradle"
		if _, ok := files["build.gradle.kts"]; ok {
			rel = "build.gradle.kts"
		}
		if got := pluginRows(t, files, rel); got != kx+":2.0.0/ build" {
			t.Errorf("%s: %q; Gradle keeps the written 2.0.0", name, got)
		}
	}
	hook := map[string]string{
		"settings.gradle": "gradle.settingsEvaluated { s -> s.pluginManagement.resolutionStrategy.eachPlugin { if (requested.id.id == 'org.jetbrains.kotlin.jvm') { useVersion('2.1.0') } } }\n",
		"build.gradle":    "plugins { id 'org.jetbrains.kotlin.jvm' version '2.0.0' }\n"}
	if got := pluginRows(t, hook, "build.gradle"); got != kx+":/value_not_read build" {
		t.Errorf("a settingsEvaluated hook's useVersion: %q; Gradle declares 2.1.0, so the written 2.0.0 is withheld", got)
	}
}

// Round 9 of the review (plugins F2, F3), against Gradle 9.9.3 (the
// reviewer's fixtures t02, t03, t04): only a script apply (apply from:,
// apply(from = ..)) may override a written version, not apply false or
// Kotlin's .apply { } scope function; refreshVersions' placeholder '_' is
// no version (Gradle's comes from the settings plugin): withheld.
func TestPluginRowsRoundNine(t *testing.T) {
	const kx = "org.jetbrains.kotlin.jvm:org.jetbrains.kotlin.jvm.gradle.plugin"
	written := "plugins { id 'org.jetbrains.kotlin.jvm' version '2.0.0' }\n"
	for name, c := range map[string]struct{ file, settings, want string }{
		// (Round 10: any apply withholds again, a lost precision: round 9's
		// apply-from rule stored a wrong version for the other spellings.)
		"apply false in the settings' plugins": {"settings.gradle", "plugins { id 'com.example.q' version '1.0' apply false }\n", kx + ":/value_not_read build"},
		"Kotlin's .apply { }":                  {"settings.gradle.kts", "val p = java.util.Properties().apply { }\n", kx + ":/value_not_read build"},
		"apply from:":                          {"settings.gradle", "apply from: 'gradle/repos.gradle'\n", kx + ":/value_not_read build"},
		"apply(from = ..)":                     {"settings.gradle.kts", "apply(from = \"gradle/repos.gradle.kts\")\n", kx + ":/value_not_read build"},
	} {
		files := map[string]string{c.file: c.settings, "build.gradle": written}
		if got := pluginRows(t, files, "build.gradle"); got != c.want {
			t.Errorf("%s: %q; want %q", name, got, c.want)
		}
	}
	files := map[string]string{"settings.gradle": "", "build.gradle": "plugins { id 'org.jetbrains.kotlin.jvm' version '_' }\n"}
	if got := pluginRows(t, files, "build.gradle"); got != kx+":/value_not_read build" {
		t.Errorf("version '_': %q; want withheld", got)
	}
}

// Round 10 of the review (plugins R10-1, R10-2), against Gradle 9.9.3 (the
// reviewer's fixtures a21, a04, a13, a02, u03, u01): any apply in the
// settings withholds a written version (a script applied in any spelling may
// set a resolution strategy; round 9's apply-from rule stored 1.0 where
// Gradle declares 1.1), and refreshVersions' '_' is withheld wherever it
// comes from (a catalogue entry, pluginManagement), not only a build file.
func TestPluginRowsRoundTen(t *testing.T) {
	const x = "com.example.x:com.example.x.gradle.plugin"
	written := "plugins { id 'com.example.x' version '1.0' }\n"
	for name, c := range map[string]struct{ file, settings string }{
		"a formatter-wrapped apply(from = ..)": {"settings.gradle.kts", "apply(\n  from = \"pm.gradle.kts\"\n)\n"},
		"apply { from 'x' }":                   {"settings.gradle", "apply { from 'pm.gradle' }\n"},
		"Kotlin apply { from(..) }":            {"settings.gradle.kts", "apply { from(\"pm.gradle.kts\") }\n"},
		"apply([from: 'x'])":                   {"settings.gradle", "apply([from: 'pm.gradle'])\n"},
	} {
		files := map[string]string{c.file: c.settings, "build.gradle": written}
		if got := pluginRows(t, files, "build.gradle"); got != x+":/value_not_read build" {
			t.Errorf("%s: %q; want the written version withheld", name, got)
		}
	}
	for name, files := range map[string]map[string]string{
		"a catalogue entry at '_'": {
			"settings.gradle":           "",
			"gradle/libs.versions.toml": "[plugins]\nxx = { id = \"com.example.x\", version = \"_\" }\n",
			"build.gradle":              "plugins { alias(libs.plugins.xx) }\n"},
		"pluginManagement at '_'": {
			"settings.gradle": "pluginManagement { plugins { id 'com.example.x' version '_' } }\n",
			"build.gradle":    "plugins { id 'com.example.x' }\n"},
	} {
		if got := pluginRows(t, files, "build.gradle"); got != x+":/value_not_read build" {
			t.Errorf("%s: %q; want withheld", name, got)
		}
	}
}

// Round 11 of the review (plugins R11-1), against Gradle 9.9.3 (the
// reviewer's fixtures v01, v02, v04): a resolution strategy outside the
// pluginManagement block (an applied script, a dotted statement) overrides
// the version pluginManagement's plugins give a versionless entry too:
// withheld, one rule for written and versionless entries.
func TestPluginRowsRoundEleven(t *testing.T) {
	const x = "com.example.x:com.example.x.gradle.plugin"
	pm := "pluginManagement { plugins { id 'com.example.x' version '1.0' } }\n"
	for name, c := range map[string]struct{ file, settings string }{
		"apply from: (v01)":             {"settings.gradle", pm + "apply from: 'pm.gradle'\n"},
		"a dotted statement (v02)":      {"settings.gradle", pm + "pluginManagement.resolutionStrategy.eachPlugin { if (requested.id.id == 'com.example.x') { useVersion('1.1') } }\n"},
		"Kotlin apply(from = ..) (v04)": {"settings.gradle.kts", "pluginManagement { plugins { id(\"com.example.x\") version \"1.0\" } }\napply(from = \"pm.gradle.kts\")\n"},
	} {
		files := map[string]string{c.file: c.settings, "build.gradle": "plugins { id 'com.example.x' }\n"}
		if got := pluginRows(t, files, "build.gradle"); got != x+":/value_not_read build" {
			t.Errorf("%s: %q; want withheld", name, got)
		}
	}
}

// Round 29 of the review (R29-2), operator decision 2026-12-11: where the
// settings' pluginManagement holds what the reader does not read, a
// versionless plugins {} entry its plugins block does not list gives NO
// row, as 0.29.316 gave none: a withheld row there named plugins the
// build's own buildSrc or included build defines, which Gradle never
// declares (spring-boot +795 rows, grails-core +1,361; Gradle 9.9.3 on the
// reviewer's p1 and fxF2: 0 rows). An entry the block lists keeps its row.
func TestPluginRowsRoundTwentyNine(t *testing.T) {
	strategy := "pluginManagement { resolutionStrategy { eachPlugin { } } }\n"
	for name, files := range map[string]map[string]string{
		"buildSrc's own plugin (p1)": {"settings.gradle": strategy,
			"buildSrc/build.gradle": "plugins { id 'java-gradle-plugin' }\ngradlePlugin { plugins { conv { id = 'org.example.conv'; implementationClass = 'C' } } }\n",
			"build.gradle":          "plugins { id 'org.example.conv' }\n"},
		"an external plugin, versionless": {"settings.gradle": strategy, "build.gradle": "plugins { id 'com.example.x' }\n"},
	} {
		if got := pluginRows(t, files, "build.gradle"); got != "" {
			t.Errorf("%s: %q; want no row (0.29.316's answer; Gradle declares none for p1)", name, got)
		}
	}
	listed := map[string]string{"settings.gradle": "pluginManagement { resolutionStrategy { eachPlugin { } }\n plugins { id 'com.example.x' version '1.0' } }\n",
		"build.gradle": "plugins { id 'com.example.x' }\n"}
	if got := pluginRows(t, listed, "build.gradle"); got != "com.example.x:com.example.x.gradle.plugin:/value_not_read build" {
		t.Errorf("an entry pluginManagement lists, under an unread strategy: %q; want its row, version withheld", got)
	}
}

// 0.29.318 (worklist summary/43 section 8.6; review of 0.29.317, round 30,
// R30-1), against Gradle 9.9.3 (round 30's t10_flutter_316_faithful: Gradle
// declares no marker on app): where the settings include a build the reader
// cannot read, a plugins {} entry with no version whose version is not known
// either gives no row, since that build may define it. A version
// pluginManagement gives is kept, as 0.29.317 kept it (review of 0.29.318,
// round 1, R1-1: Gradle 9.9.3 declares com.example.x.gradle.plugin:1.0 on a
// for includeBuild(file('build-logic')), pluginManagement's
// includeBuild("$rootDir/build-logic") and Kotlin's
// includeBuild(rootDir.resolve("build-logic")), fixtures p1, p2, p7).
func TestPluginRowsFlutterIncludedBuild(t *testing.T) {
	settings := `pluginManagement {
    def flutterSdkPath = {
        def properties = new Properties()
        file("local.properties").withInputStream { properties.load(it) }
        def flutterSdkPath = properties.getProperty("flutter.sdk")
        assert flutterSdkPath != null, "flutter.sdk not set in local.properties"
        return flutterSdkPath
    }
    settings.ext.flutterSdkPath = flutterSdkPath()

    includeBuild("${settings.ext.flutterSdkPath}/packages/flutter_tools/gradle")

    repositories {
        google()
        mavenCentral()
    }

    plugins {
        id "dev.flutter.flutter-gradle-plugin" version "1.0.0" apply false
    }
}
include ":app"
`
	files := map[string]string{"settings.gradle": settings,
		"app/build.gradle": "plugins {\n    id \"dev.flutter.flutter-gradle-plugin\"\n}\n"}
	if got := pluginRows(t, files, "app/build.gradle"); got != "" {
		t.Errorf("Flutter 3.16's template (the SDK not in the clone): app rows %q; Gradle declares no marker (the included build defines it)", got)
	}
	// One includeBuild each: a literal directory the clone does not hold,
	// with pluginManagement's version withheld (a local in the block).
	absent := map[string]string{"settings.gradle": "pluginManagement {\n  def v = '1.0'\n  includeBuild('../flutter/packages/flutter_tools/gradle')\n  plugins { id 'com.example.x' version '1.0' apply false }\n}\ninclude 'a'\n",
		"a/build.gradle": "plugins { id 'com.example.x' }\n"}
	if got := pluginRows(t, absent, "a/build.gradle"); got != "" {
		t.Errorf("an included build outside the clone, version withheld: rows %q; want none", got)
	}
	const want = "com.example.x:com.example.x.gradle.plugin:1.0/ build"
	for name, c := range map[string]struct{ settings, file, build string }{
		"p1 includeBuild(file('build-logic'))": {"pluginManagement {\n  plugins { id 'com.example.x' version '1.0' }\n}\nincludeBuild(file('build-logic'))\ninclude 'a'\n", "a/build.gradle", "plugins { id 'com.example.x' }\n"},
		"p2 pluginManagement's $rootDir":       {"pluginManagement {\n  includeBuild(\"$rootDir/build-logic\")\n  plugins { id 'com.example.x' version '1.0' }\n}\ninclude 'a'\n", "a/build.gradle", "plugins { id 'com.example.x' }\n"},
		"p7 Kotlin's rootDir.resolve":          {"pluginManagement {\n  plugins { id(\"com.example.x\") version \"1.0\" }\n}\nincludeBuild(rootDir.resolve(\"build-logic\"))\ninclude(\"a\")\n", "a/build.gradle.kts", "plugins { id(\"com.example.x\") }\n"},
	} {
		settingsName := "settings.gradle"
		if strings.HasSuffix(c.file, ".kts") {
			settingsName = "settings.gradle.kts"
		}
		fs := map[string]string{settingsName: c.settings, c.file: c.build,
			"build-logic/settings.gradle": "rootProject.name = 'build-logic'\n", "build-logic/build.gradle": "\n"}
		if got := pluginRows(t, fs, c.file); got != want {
			t.Errorf("%s (a build Gradle includes, pluginManagement's version 1.0): %q; want %q", name, got, want)
		}
	}
	// Rows 0.29.317 stored with the version withheld stay where the rule
	// does not reach them (review of 0.29.318, round 2; Gradle 9.9.3
	// declares 1.0 in both, the withhold is older): f4, an included build
	// the reader lists, with a classpath above (only an unread one sets
	// the flag: R2-4); f6, a version written in the build file under a
	// resolutionStrategy (only an entry with no version goes: R2-3).
	const withheld = "com.example.x:com.example.x.gradle.plugin:/value_not_read build"
	// refreshVersions' "_" from pluginManagement is a withheld version too:
	// no row under an unread included build (round 3, R3-1: the check runs
	// after the "_" withhold; above it, the placeholder kept a row). The
	// included build is absent from the clone, as Flutter's SDK is: since
	// round 4 of the review of 0.29.315 to 0.29.322 (O-1), file('x') of a
	// directory the clone holds is read, not unread.
	k12 := map[string]string{"settings.gradle": "pluginManagement {\n  plugins { id 'com.example.x' version '_' }\n}\nincludeBuild(file('build-logic'))\ninclude 'a'\n",
		"a/build.gradle": "plugins { id 'com.example.x' }\n"}
	if got := pluginRows(t, k12, "a/build.gradle"); got != "" {
		t.Errorf("k12 pluginManagement's version '_', an unread included build: %q; want no row", got)
	}
	f4 := map[string]string{"settings.gradle": "pluginManagement {\n  includeBuild('build-logic')\n  plugins { id 'com.example.x' version '1.0' }\n}\ninclude 'a'\n",
		"build.gradle":                "buildscript {\n  dependencies { classpath 'com.example:lib:1.0' }\n}\n",
		"build-logic/settings.gradle": "rootProject.name = 'build-logic'\n", "build-logic/build.gradle": "\n",
		"a/build.gradle": "plugins { id 'com.example.x' }\n"}
	if got := pluginRows(t, f4, "a/build.gradle"); got != withheld {
		t.Errorf("f4 a listed included build, a classpath above: %q; want 0.29.317's %q", got, withheld)
	}
	f6 := map[string]string{"settings.gradle": "pluginManagement {\n  includeBuild(\"$rootDir/build-logic\")\n  resolutionStrategy { eachPlugin { } }\n  plugins { id 'com.example.x' version '1.0' }\n}\ninclude 'a'\n",
		"build-logic/settings.gradle": "rootProject.name = 'build-logic'\n", "build-logic/build.gradle": "\n",
		"a/build.gradle": "plugins { id 'com.example.x' version '1.0' }\n"}
	if got := pluginRows(t, f6, "a/build.gradle"); got != withheld {
		t.Errorf("f6 a written version under a resolutionStrategy, an unread included build: %q; want 0.29.317's %q", got, withheld)
	}
	control := map[string]string{"settings.gradle": "pluginManagement { plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
		"a/build.gradle": "plugins { id 'com.example.x' }\n"}
	if got := pluginRows(t, control, "a/build.gradle"); got != want {
		t.Errorf("a listed id with no included build: %q; want its row at pluginManagement's 1.0", got)
	}
}
