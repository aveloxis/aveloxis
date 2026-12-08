// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The whole-chunk review's round 6 (G6-1 to G6-6, R6-D5, R6-I1, G6-I8).
// Every expected list is what Gradle 9.9.1 printed, offline, for the same
// files (a task printing configurations.implementation.dependencies as
// group:name:version); the case names are the review's probes
// (PAR/rv6-gradle-work/r6, PAR/rv6-docs-work) or this fix's
// (PAR/fixG6-mut/cases).

// gR6Catalogues is a settings file whose versionCatalogs block is body.
func gR6Catalogues(body string) string {
	return "rootProject.name = 'r'\ninclude 'app'\ndependencyResolutionManagement {\n  versionCatalogs {\n" + body + "  }\n}\n"
}

// gR6App names each entry in the app's dependencies block, with g:w:3.0.
func gR6App(names ...string) string {
	var sb strings.Builder
	sb.WriteString("plugins { id 'java' }\ndependencies {\n")
	for _, n := range names {
		sb.WriteString("  implementation " + n + "\n")
	}
	sb.WriteString("  implementation 'g:w:3.0'\n}\n")
	return sb.String()
}

// gR6Settings is a build of the settings, the default file, an empty root
// script and the app's script, read for the app.
func gR6Settings(settings, toml, app string, extra ...string) map[string]string {
	files := map[string]string{"settings.gradle": settings, "build.gradle": "", "app/build.gradle": app}
	if toml != "" {
		files["gradle/libs.versions.toml"] = toml
	}
	for i := 0; i+1 < len(extra); i += 2 {
		files[extra[i]] = extra[i+1]
	}
	return files
}

// G6-2. Two settings blocks of one catalogue's name (tools { } twice, or
// create('tools') { } then tools { }) configure the one catalogue Gradle
// builds: what each declares counts (M15, M16, M17: the second replaced
// the first in 0.29.313, and g:a was dropped). Gradle builds the
// statements in the order they run: a version declared twice keeps the
// first, a library, a bundle or a plugin the last, and the entry a later
// one replaces is resolved then, so a version reference not yet declared
// refuses the catalogue. A form the reader does not model (a from() beside
// other statements, a duplicate under an undecided condition) and one
// Gradle refuses (create twice) leave the catalogue unread.
func TestSettingsBlocksOfOneCatalogueNameAreOneCatalogue(t *testing.T) {
	file := gScopeTOML
	tools := gR6App("tools.aa")
	x := func(name, settings, app string, want []string, fail error, extra ...string) gR4Case {
		return gR4Case{name, gR6Settings(gR6Catalogues(settings), file, app, extra...), "app/build.gradle", want, fail}
	}
	gR4Run(t, []gR4Case{
		// M15, M16, M17: DEPS=[g:a:1.0, g:b:1.0, g:w:3.0].
		x("M15: libs twice", "    libs { library('aa', 'g:a:1.0') }\n    libs { library('bb', 'g:b:1.0') }\n", gR6App("libs.aa", "libs.bb"),
			[]string{"g:a:1.0/", "g:b:1.0/", "g:w:3.0/"}, nil),
		x("M16: tools twice", "    tools { library('aa', 'g:a:1.0') }\n    tools { library('bb', 'g:b:1.0') }\n", gR6App("tools.aa", "tools.bb"),
			[]string{"g:a:1.0/", "g:b:1.0/", "g:w:3.0/"}, nil),
		x("M17: create, then the name", "    create('tools') { library('aa', 'g:a:1.0') }\n    tools { library('bb', 'g:b:1.0') }\n", gR6App("tools.aa", "tools.bb"),
			[]string{"g:a:1.0/", "g:b:1.0/", "g:w:3.0/"}, nil),
		// Q1, Q2, Q13: the last library stands (DEPS=[g:b:2.0, g:w:3.0]),
		// across blocks, in one, and for aliases that normalize alike.
		x("Q1: a library replaced by a later block", "    tools { library('aa', 'g:a:1.0') }\n    tools { library('aa', 'g:b:2.0') }\n", tools,
			[]string{"g:b:2.0/", "g:w:3.0/"}, nil),
		x("Q2: a library replaced in its block", "    tools { library('aa', 'g:a:1.0'); library('aa', 'g:b:2.0') }\n", tools,
			[]string{"g:b:2.0/", "g:w:3.0/"}, nil),
		x("Q13: aliases that normalize alike", "    tools { library('a-a', 'g:a:1.0') }\n    tools { library('a_a', 'g:b:2.0') }\n", gR6App("tools.a.a"),
			[]string{"g:b:2.0/", "g:w:3.0/"}, nil),
		// Q6, Q23: a reference to another block's version (DEPS=[g:a:2.0],
		// [g:a:1.0]); Q8, Q24: a bundle naming another block's library,
		// before or after it (DEPS=[g:a:1.0]); Q25: the last bundle stands
		// (DEPS=[g:c:1.0]).
		x("Q6: a version of an earlier block", "    tools { version('vv', '2.0') }\n    tools { library('aa', 'g', 'a').versionRef('vv') }\n", tools,
			[]string{"g:a:2.0/", "g:w:3.0/"}, nil),
		x("Q23: a version of a later block", "    tools { library('aa', 'g', 'a').versionRef('vv') }\n    tools { version('vv', '1.0') }\n", tools,
			[]string{"g:a:1.0/", "g:w:3.0/"}, nil),
		x("Q8: a bundle of an earlier block's library", "    tools { library('aa', 'g:a:1.0') }\n    tools { bundle('bb', ['aa']) }\n", gR6App("tools.bundles.bb"),
			[]string{"g:a:1.0/", "g:w:3.0/"}, nil),
		x("Q24: a bundle before the library", "    tools { bundle('bb', ['aa']) }\n    tools { library('aa', 'g:a:1.0') }\n", gR6App("tools.bundles.bb"),
			[]string{"g:a:1.0/", "g:w:3.0/"}, nil),
		x("Q25: a bundle replaced", "    tools { library('aa', 'g:a:1.0'); bundle('bb', ['aa']) }\n    tools { bundle('bb', ['cc']); library('cc', 'g:c:1.0') }\n", gR6App("tools.bundles.bb"),
			[]string{"g:c:1.0/", "g:w:3.0/"}, nil),
		// Q9, Q27, Q28, Q29, Q30: a version declared twice keeps the first
		// (DEPS=[g:a:1.0]).
		x("Q9: a version declared again in a later block", "    tools { version('vv', '1.0'); library('aa', 'g', 'a').versionRef('vv') }\n    tools { version('vv', '2.0') }\n", tools,
			[]string{"g:a:1.0/", "g:w:3.0/"}, nil),
		x("Q27: a version declared twice, then referred to", "    tools { version('vv', '1.0'); version('vv', '2.0'); library('aa', 'g', 'a').versionRef('vv') }\n", tools,
			[]string{"g:a:1.0/", "g:w:3.0/"}, nil),
		x("Q28: referred to, then declared twice", "    tools { library('aa', 'g', 'a').versionRef('vv'); version('vv', '1.0'); version('vv', '2.0') }\n", tools,
			[]string{"g:a:1.0/", "g:w:3.0/"}, nil),
		x("Q29: versions that normalize alike", "    tools { version('v-v', '1.0'); version('v_v', '2.0'); library('aa', 'g', 'a').versionRef('v.v') }\n", tools,
			[]string{"g:a:1.0/", "g:w:3.0/"}, nil),
		x("Q30: a later block's version", "    tools { version('vv', '1.0') }\n    tools { version('vv', '2.0'); library('aa', 'g', 'a').versionRef('vv') }\n", tools,
			[]string{"g:a:1.0/", "g:w:3.0/"}, nil),
		// Q18: the replaced library's version is declared by then
		// (DEPS=[g:b:2.0]); Q19, Q20, Q26: it is not, and Gradle refuses
		// the settings ("version reference 'vv' doesn't exist").
		x("Q18: replaced after its version", "    tools { library('aa', 'g', 'a').versionRef('vv'); version('vv', '1.0') }\n    tools { library('aa', 'g:b:2.0') }\n", tools,
			[]string{"g:b:2.0/", "g:w:3.0/"}, nil),
		x("Q19: replaced before its version", "    tools { library('aa', 'g', 'a').versionRef('vv') }\n    tools { library('aa', 'g:b:2.0'); version('vv', '1.0') }\n", tools,
			nil, errGradleCatalogueBlockRefused),
		x("Q20: replaced, its version never declared", "    tools { library('aa', 'g', 'a').versionRef('nope') }\n    tools { library('aa', 'g:b:2.0') }\n", tools,
			nil, errGradleCatalogueBlockRefused),
		x("Q26: a plugin replaced before its version", "    tools { plugin('pp', 'org.x').versionRef('vv') }\n    tools { plugin('pp', 'org.y').version('1.0') }\n    tools { library('aa', 'g:a:1.0') }\n", tools,
			nil, errGradleCatalogueBlockRefused),
		// Q10: create twice: "Cannot add a VersionCatalogBuilder with name
		// 'tools' ... already exists".
		x("Q10: create twice", "    create('tools') { library('aa', 'g:a:1.0') }\n    create('tools') { library('bb', 'g:b:1.0') }\n", tools,
			nil, errGradleCatalogueBlockRefused),
		// Q3, Q4, Q11: a from() beside other statements builds both
		// (DEPS=[g:a:1.0, g:b:1.0, g:w:3.0]), which the reader does not
		// model: not read (Q4 dropped bb in 0.29.313).
		x("Q3: from, then a block", "    tools { from(files('x.toml')) }\n    tools { library('bb', 'g:b:1.0') }\n", gR6App("tools.aa", "tools.bb"),
			nil, errGradleCatalogueUnread, "x.toml", "[libraries]\naa = \"g:a:1.0\"\n"),
		x("Q4: from and a library in one block", "    tools { from(files('x.toml')); library('bb', 'g:b:1.0') }\n", gR6App("tools.aa", "tools.bb"),
			nil, errGradleCatalogueUnread, "x.toml", "[libraries]\naa = \"g:a:1.0\"\n"),
		x("Q11: a block, then from", "    tools { library('aa', 'g:a:1.0') }\n    tools { from(files('x.toml')) }\n", gR6App("tools.aa", "tools.bb"),
			nil, errGradleCatalogueUnread, "x.toml", "[libraries]\nbb = \"g:b:1.0\"\n"),
		// Kept: from() alone is read.
		x("from alone", "    tools { from(files('x.toml')) }\n", gR6App("tools.aa"),
			[]string{"g:a:1.0/", "g:w:3.0/"}, nil, "x.toml", "[libraries]\naa = \"g:a:1.0\"\n"),
		// Q34: a gradle/tools.versions.toml is not the catalogue the settings
		// create as tools (Gradle fails on tools.bb: no row for it); Q35:
		// DEPS=[g:a:1.0, g:w:3.0], the block's own version.
		x("Q34: a file of the created catalogue's name", "    tools { library('aa', 'g:a:1.0') }\n", gR6App("tools.aa", "tools.bb"),
			[]string{"g:a:1.0/", "g:w:3.0/"}, nil, "gradle/tools.versions.toml", "[versions]\nvv = \"7.0\"\n[libraries]\nbb = \"g:b:1.0\"\n"),
		x("Q35: the block's version, not the file's", "    tools { library('aa', 'g', 'a').versionRef('vv'); version('vv', '1.0') }\n", gR6App("tools.aa", "\"g:v:${tools.versions.vv.get()}\""),
			[]string{"g:a:1.0/", "g:v:1.0/", "g:w:3.0/"}, nil, "gradle/tools.versions.toml", "[versions]\nvv = \"7.0\"\n[libraries]\nbb = \"g:b:1.0\"\n"),
		// Q12: two libs blocks and the default file: the file's kx stands
		// (DEPS=[g:a:1.0, g:y:1.0, g:w:3.0]).
		x("Q12: libs twice with the default file", "    libs { library('aa', 'g:a:1.0') }\n    libs { library('kx', 'g:q:7.0') }\n", gR6App("libs.aa", "libs.kx"),
			[]string{"g:a:1.0/", "g:w:3.0/", "g:y:1.0/"}, nil),
		// Not decided: a block of the name under a condition the reader does
		// not decide replaces another's entry, or may.
		{"an undecided block replaces an entry", gR6Settings("rootProject.name = 'r'\ninclude 'app'\ndependencyResolutionManagement { versionCatalogs { tools { library('aa', 'g:a:1.0') } } }\nif (System.getenv('X')) {\n  dependencyResolutionManagement { versionCatalogs { tools { library('aa', 'g:b:2.0') } } }\n}\n", file, tools),
			"app/build.gradle", nil, errGradleCatalogueUnread},
	})
}

// Standing rule 2 over the catalogue files: a .toml file that declares a
// key or a table twice is refused by Gradle's TOML parser (Q5: "kx
// previously defined"; Q17: "libraries previously defined"), and the build
// does not run. 0.29.313 kept the last key, and merged the tables.
func TestACatalogueFileThatDeclaresANameTwiceIsRefused(t *testing.T) {
	gR4Run(t, []gR4Case{
		{"Q5: a key twice", gR6Settings("rootProject.name = 'r'\ninclude 'app'\n", "[libraries]\nkx = \"g:y:1.0\"\nkx = \"g:y:2.0\"\n", gR6App("libs.kx")),
			"app/build.gradle", nil, errGradleCatalogueRefused},
		{"Q17: a table twice", gR6Settings("rootProject.name = 'r'\ninclude 'app'\n", "[libraries]\nkx = \"g:y:1.0\"\n[libraries]\nkz = \"g:z:2.0\"\n", gR6App("libs.kx", "libs.kz")),
			"app/build.gradle", nil, errGradleCatalogueRefused},
		{"a quoted key and a bare one", gR6Settings("rootProject.name = 'r'\ninclude 'app'\n", "[libraries]\nkx = \"g:y:1.0\"\n\"kx\" = \"g:y:2.0\"\n", gR6App("libs.kx")),
			"app/build.gradle", nil, errGradleCatalogueRefused},
		// Kept: one of each is read.
		{"each once", gR6Settings("rootProject.name = 'r'\ninclude 'app'\n", "[versions]\nkk = \"1.0\"\n[libraries]\nkx = \"g:y:1.0\"\nkz = \"g:z:2.0\"\n", gR6App("libs.kx", "libs.kz")),
			"app/build.gradle", []string{"g:w:3.0/", "g:y:1.0/", "g:z:2.0/"}, nil},
	})
}

// G6-5. Gradle adds the default file to the catalogue the settings create
// under the default catalogue's name, its libraries and plugins before its
// versions: an entry of the block the file replaces is resolved then, and a
// version reference the block's own versions do not declare refuses the
// catalogue, a version only the file has among them (M2, N4, N5, N6:
// "version reference 'kotlin' doesn't exist"; 0.29.313 read them). A block
// entry the file does not replace finds the file's version (Q7, DEPS=[g:a:
// 1.0]), and one replaced with its version declared by the block is read
// (Q22, DEPS=[g:y:1.0]).
func TestAReplacedBlockEntryWithAVersionOnlyTheFileHasIsRefused(t *testing.T) {
	plugin := "[versions]\nkotlin = \"1.0\"\n[libraries]\nkx = \"g:y:1.0\"\n[plugins]\npp = { id = \"org.y\", version = \"2.0\" }\n"
	pluginRef := "[versions]\nkotlin = \"1.0\"\n[libraries]\nkx = \"g:y:1.0\"\n[plugins]\npp = { id = \"org.y\", version.ref = \"kotlin\" }\n"
	x := func(name, settings, toml, app string, want []string, fail error) gR4Case {
		return gR4Case{name, gR6Settings(gR6Catalogues(settings), toml, app), "app/build.gradle", want, fail}
	}
	gR4Run(t, []gR4Case{
		x("M2: a plugin the file replaces", "    create('libs') { plugin('pp', 'org.x').versionRef('kotlin'); library('aa', 'g:a:1.0') }\n", plugin, gR6App("libs.aa"),
			nil, errGradleCatalogueBlockRefused),
		x("N4: the file's plugin refers to the version too", "    create('libs') { plugin('pp', 'org.x').versionRef('kotlin'); library('aa', 'g:a:1.0') }\n", pluginRef, gR6App("libs.aa"),
			nil, errGradleCatalogueBlockRefused),
		x("N5: a library the file replaces", "    create('libs') { library('aa', 'g', 'a').versionRef('kotlin') }\n", gScopeTOML+"aa = \"g:z:5.0\"\n", gR6App("libs.aa"),
			nil, errGradleCatalogueBlockRefused),
		x("N6: the file's kx", "    create('libs') { library('kx', 'g', 'q').versionRef('kotlin') }\n", gScopeTOML, gR6App("libs.kx"),
			nil, errGradleCatalogueBlockRefused),
		x("Q7: a library the file does not replace", "    create('libs') { library('aa', 'g', 'a').versionRef('kotlin') }\n", gScopeTOML, gR6App("libs.aa"),
			[]string{"g:a:1.0/", "g:w:3.0/"}, nil),
		x("Q22: replaced, its version the block's", "    create('libs') { library('kx', 'g', 'q').versionRef('k2'); version('k2', '3.0') }\n", gScopeTOML, gR6App("libs.kx"),
			[]string{"g:w:3.0/", "g:y:1.0/"}, nil),
		x("Q14: a plugin only the block has", "    create('libs') { plugin('pp', 'org.x').versionRef('kotlin') }\n", gScopeTOML, gR6App("libs.kx"),
			[]string{"g:w:3.0/", "g:y:1.0/"}, nil),
	})
}

// R6-D5. A build file not read because the settings give the default
// catalogue a name the reader cannot read says so in its own words, and is
// still one of errGradleCatalogueUnread's; a settings block the reader
// does not read keeps its words. M19: a created catalogue's library refers
// to a version only the default file has: its row has no version (and
// Gradle refuses the catalogue unless it is the default one), the file
// read.
func TestTheUnknownDefaultNameSaysItsOwnReason(t *testing.T) {
	unknown := "rootProject.name = 'r'\ninclude 'app'\ndef n = 'deps'\ndependencyResolutionManagement {\n  defaultLibrariesExtensionName = n\n"
	for _, c := range []struct {
		name, settings, app string
		want                error
	}{
		{"libs, the name unknown", unknown + "}\n", gR6App("libs.kx"), errGradleCatalogueNameUnknown},
		{"a name the default file may be", unknown + "}\n", gR6App("coords.kx"), errGradleCatalogueNameUnknown},
		{"a created catalogue sharing the file's alias", unknown + "  versionCatalogs { tools { library('kx', 'g:q:2.0') } }\n}\n", gR6App("tools.kx"), errGradleCatalogueNameUnknown},
		{"a settings block not read", "rootProject.name = 'r'\ninclude 'app'\ndependencyResolutionManagement { versionCatalogs { tools { library('aa', foo) } } }\n", gR6App("tools.aa"), errGradleCatalogueUnread},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := gR3Read(t, gR6Settings(c.settings, gScopeTOML, c.app), "app/build.gradle")
			if !errors.Is(err, c.want) || !errors.Is(err, errGradleCatalogueUnread) || len(got) != 0 {
				t.Fatalf("rows %v, err %v; want none and %v", got, err, c.want)
			}
			if c.want == errGradleCatalogueUnread && errors.Is(err, errGradleCatalogueNameUnknown) {
				t.Errorf("err %v: a block not read is not the unknown name", err)
			}
			if c.want == errGradleCatalogueNameUnknown && strings.Contains(err.Error(), "a form of its settings block") {
				t.Errorf("err %v: the unknown name's reason is not the block's form", err)
			}
		})
	}
	notRead := "g:o:/" + model.VersionReasonValueNotRead
	gR4Run(t, []gR4Case{{"M19: a library's version only the file has", gR6Settings(unknown+"  versionCatalogs {\n    other { library('ox', 'g', 'o').versionRef('kotlin') }\n  }\n}\n", gScopeTOML, gR6App("other.ox")),
		"app/build.gradle", []string{notRead, "g:w:3.0/"}, nil}})
}

// gR6Projects is a build of app, core and util, read for the app (Groovy,
// or Kotlin with kts), the app's script body.
func gR6Projects(app string, kts bool) (map[string]string, string) {
	if kts {
		return map[string]string{"settings.gradle.kts": "rootProject.name = \"r\"\ninclude(\"app\")\ninclude(\"core\", \"util\")\n",
			"gradle/libs.versions.toml": gScopeTOML, "build.gradle.kts": "", "core/build.gradle.kts": "plugins { java }\n",
			"util/build.gradle.kts": "plugins { java }\n", "app/build.gradle.kts": "plugins { java }\n" + app}, "app/build.gradle.kts"
	}
	return map[string]string{"settings.gradle": "rootProject.name = 'r'\ninclude 'app'\ninclude 'core', 'util'\n",
		"gradle/libs.versions.toml": gScopeTOML, "build.gradle": "", "core/build.gradle": "plugins { id 'java' }\n",
		"util/build.gradle": "plugins { id 'java' }\n", "app/build.gradle": "plugins { id 'java' }\n" + app}, "app/build.gradle"
}

// G6-1. A loop in a dependencies block, or a local or an extra property,
// whose body or value can declare no external dependency (the repository's
// own project or files, println, nothing) leaves the file read (P1-P9,
// P16, P24, X3: 0.29.313 did not read it; the project rows are Gradle's
// own, not the reader's). A loop over a list of plain strings whose body
// is plain declarations is read once per element (D6x, F1-F5, F9, L10).
// What can declare one through a value the reader does not evaluate stays
// unread (P10, P19, D1x, D9, F7, L6), and a for loop over values it does
// not iterate is no longer a silent drop.
func TestALoopOrAValueOfNoExternalCoordinateIsRead(t *testing.T) {
	const w = "  implementation 'g:w:3.0'\n"
	const kw = "  implementation(\"g:w:3.0\")\n"
	g := func(name, body string, want []string, fail error) gR4Case {
		files, rel := gR6Projects(body, false)
		return gR4Case{name, files, rel, want, fail}
	}
	k := func(name, body string, want []string, fail error) gR4Case {
		files, rel := gR6Projects(body, true)
		return gR4Case{name, files, rel, want, fail}
	}
	wOnly := []string{"g:w:3.0/"}
	ab := []string{"g:a:1.0/", "g:b:1.0/", "g:w:3.0/"}
	gR4Run(t, []gR4Case{
		// P1, P2, P24, P3, P4, P16, X3 (DEPS=[g:w:3.0, ..project rows]).
		g("P1: each over project names", "dependencies {\n"+w+"  ['core', 'util'].each { implementation project(\":$it\") }\n}\n", wOnly, nil),
		g("P2: a named parameter", "dependencies {\n"+w+"  [':core', ':util'].each { p -> implementation project(p) }\n}\n", wOnly, nil),
		g("P24: testImplementation of a project", "configurations.all { c -> c.resolutionStrategy { } }\ndependencies {\n"+w+"  ['core'].each { name -> testImplementation project(\":$name\") }\n}\n", wOnly, nil),
		g("P3: fileTree's files", "dependencies {\n"+w+"  fileTree('libs').each { implementation files(it) }\n}\n", wOnly, nil),
		g("P4: println", "dependencies {\n"+w+"  configurations.each { c -> println c.name }\n}\n", wOnly, nil),
		g("P16: an empty body", "dependencies {\n"+w+"  3.times { }\n}\n", wOnly, nil),
		g("X3: an empty body over a list", "dependencies {\n"+w+"  [':x'].each { }\n}\n", wOnly, nil),
		k("P5: Kotlin's forEach of projects", "dependencies {\n"+kw+"  listOf(\":core\", \":util\").forEach { implementation(project(it)) }\n}\n", wOnly, nil),
		g("F11: projects and files", "dependencies {\n"+w+"  ['core'].each { implementation project(\":$it\") ; testImplementation files('x.jar') }\n}\n", wOnly, nil),
		g("F12: a project's configuring closure", "dependencies {\n"+w+"  ['core'].each { implementation(project(\":$it\")) { exclude group: 'x' } }\n}\n", wOnly, nil),
		g("F13: project with a map", "dependencies {\n"+w+"  ['core'].each { implementation project(path: \":$it\", configuration: 'default') }\n}\n", wOnly, nil),
		// P6, P8, P9, P7, V1, V2 (DEPS=[g:w:3.0, ..]); V3: reassigned to a
		// coordinate (DEPS=[g:w:3.0, g:q:2.0]).
		g("P6: def p = project", "def coreProject = project(':core')\ndependencies {\n"+w+"  implementation coreProject\n}\n", wOnly, nil),
		g("P8: ext.p = project", "ext.coreProject = project(':core')\ndependencies {\n"+w+"  implementation coreProject\n}\n", wOnly, nil),
		k("P9: val p = project", "val coreProject = project(\":core\")\ndependencies {\n"+kw+"  implementation(coreProject)\n}\n", wOnly, nil),
		g("P7: def jars = files", "def jars = files('a.jar')\ndependencies {\n"+w+"  implementation jars\n}\n", wOnly, nil),
		g("V2: def p = fileTree", "def p = fileTree('libs')\ndependencies {\n"+w+"  implementation p\n}\n", wOnly, nil),
		g("V3: reassigned", "def p = project(':core')\np = 'g:q:2.0'\ndependencies {\n"+w+"  implementation p\n}\n", []string{"g:q:2.0/", "g:w:3.0/"}, nil),
		// D6x, F1-F5, F9 (DEPS=[g:w:3.0, g:a:1.0, g:b:1.0]; F4 [.., g:b:2.0]);
		// F6: an empty list; F8: a version the reader does not evaluate.
		g("D6x: each over names", "dependencies {\n"+w+"  ['a', 'b'].each { implementation \"g:$it:1.0\" }\n}\n", ab, nil),
		g("F2: a named parameter", "dependencies {\n"+w+"  ['a', 'b'].each { n -> implementation \"g:${n}:1.0\" }\n}\n", ab, nil),
		k("F3: Kotlin's forEach", "dependencies {\n"+kw+"  listOf(\"a\", \"b\").forEach { implementation(\"g:$it:1.0\") }\n}\n", ab, nil),
		g("F4: each over coordinates", "dependencies {\n"+w+"  ['g:a:1.0', 'g:b:2.0'].each { implementation it }\n}\n", []string{"g:a:1.0/", "g:b:2.0/", "g:w:3.0/"}, nil),
		g("F5: two statements", "dependencies {\n"+w+"  ['a', 'b'].each { implementation \"g:$it:1.0\"; testImplementation project(':core') }\n}\n", ab, nil),
		g("F6: an empty list", "dependencies {\n"+w+"  [].each { implementation \"g:$it:1.0\" }\n}\n", wOnly, nil),
		g("F8: a version over the element", "dependencies {\n"+w+"  ['a', 'b'].each { implementation \"g:$it:${it == 'a' ? '1.0' : '2.0'}\" }\n}\n",
			[]string{"g:a:/" + model.VersionReasonValueNotRead, "g:b:/" + model.VersionReasonValueNotRead, "g:w:3.0/"}, nil),
		g("F9: a for loop", "dependencies {\n"+w+"  for (d in ['a', 'b']) { implementation \"g:$d:1.0\" }\n}\n", ab, nil),
		g("F10: a for loop of projects", "dependencies {\n"+w+"  for (d in [':core', ':util']) { implementation project(d) }\n}\n", wOnly, nil),
		g("L10: each over a list's name", "def deps = ['g:q:2.0', 'g:r:3.0']\ndependencies {\n"+w+"  deps.each { implementation it }\n}\n", []string{"g:q:2.0/", "g:r:3.0/", "g:w:3.0/"}, nil),
		// Kept unread: what can declare an external dependency through a
		// value the reader does not evaluate.
		g("P10: dependencies.create", "def api = dependencies.create('g:q:2.0')\ndependencies {\n"+w+"  implementation api\n}\n", nil, errGradleDependencyUnread),
		g("P19: variantOf a catalogue entry", "dependencies {\n"+w+"  implementation(variantOf(libs.kx) { classifier('x') })\n}\n", nil, errGradleDependencyUnread),
		g("D1x: a local holding a catalogue entry", "def lib = libs.kx\ndependencies {\n"+w+"  implementation lib\n}\n", nil, errGradleDependencyUnread),
		g("D9: a catalogue entry's text", "dependencies {\n"+w+"  implementation libs.kx.get().toString()\n}\n", nil, errGradleDependencyUnread),
		g("F7: a condition in the body", "dependencies {\n"+w+"  ['a'].each { if (it == 'a') { implementation \"g:$it:1.0\" } }\n}\n", nil, errGradleDependencyUnread),
		g("an arrow after a declaration on the body's first line", "dependencies {\n"+w+"  ['a'].each { implementation \"g:$it:1.0\"; configurations.each { c -> println c } }\n}\n", nil, errGradleDependencyUnread),
		g("a loop over a name the reader does not read", "dependencies {\n"+w+"  names.each { implementation \"g:$it:1.0\" }\n}\n", nil, errGradleDependencyUnread),
		g("a for loop over a name", "def names = foo()\ndependencies {\n"+w+"  for (d in names) { implementation \"g:$d:1.0\" }\n}\n", nil, errGradleDependencyUnread),
	})
}

// G6-6. A Groovy list held by a local or an extra property, given to a
// configuration, declares each element (P12, L1, L2, L5, L7, L12: no row,
// in silence, before). One the build may change (L3 <<, L4 +=, L9 add),
// one with an element the reader does not read (L11, a map), and Kotlin's
// list (L6: Gradle refuses it) leave the file unread.
func TestAListGivenToAConfigurationDeclaresEachElement(t *testing.T) {
	const w = "  implementation 'g:w:3.0'\n"
	g := func(name, pre, use string, want []string, fail error) gR4Case {
		files, rel := gR6Projects(pre+"dependencies {\n"+w+"  "+use+"\n}\n", false)
		return gR4Case{name, files, rel, want, fail}
	}
	qr := []string{"g:q:2.0/", "g:r:3.0/", "g:w:3.0/"}
	q := []string{"g:q:2.0/", "g:w:3.0/"}
	files6, rel6 := gR6Projects("val deps = listOf(\"g:q:2.0\")\ndependencies {\n  implementation(\"g:w:3.0\")\n  implementation(deps)\n}\n", true)
	gR4Run(t, []gR4Case{
		g("P12: def deps = [..]", "def deps = ['g:q:2.0']\n", "implementation deps", q, nil),
		g("L1: two elements", "def deps = ['g:q:2.0', 'g:r:3.0']\n", "implementation deps", qr, nil),
		g("L2: ext.deps", "ext.deps = ['g:q:2.0']\n", "implementation deps", q, nil),
		g("L5: a project among them", "def deps = [project(':core'), 'g:q:2.0']\n", "implementation deps", q, nil),
		g("L7: an interpolated element", "def v = '2.0'\ndef deps = [\"g:q:$v\"]\n", "implementation deps", q, nil),
		g("L8: an empty list", "def deps = []\n", "implementation deps", []string{"g:w:3.0/"}, nil),
		g("L12: in parentheses", "def deps = ['g:q:2.0']\n", "implementation(deps)", q, nil),
		g("L3: <<", "def deps = ['g:q:2.0']\ndeps << 'g:r:3.0'\n", "implementation deps", nil, errGradleDependencyUnread),
		g("L4: +=", "def deps = ['g:q:2.0']\ndeps += ['g:r:3.0']\n", "implementation deps", nil, errGradleDependencyUnread),
		g("L9: add", "def deps = ['g:q:2.0']\ndeps.add('g:r:3.0')\n", "implementation deps", nil, errGradleDependencyUnread),
		g("push, which no write the reader models covers", "def deps = ['g:q:2.0']\ndeps.push('g:r:3.0')\n", "implementation deps", nil, errGradleDependencyUnread),
		g("L11: a map element", "def deps = [[group: 'g', name: 'q', version: '2.0']]\n", "implementation deps", nil, errGradleDependencyUnread),
		g("an element not read", "def deps = [foo()]\n", "implementation deps", nil, errGradleDependencyUnread),
		{"L6: Kotlin's list", files6, rel6, nil, errGradleDependencyUnread},
		// Kept: a map is no list (its entries are read by name).
		g("a map", "def coords = [w: 'g:z:1.0']\n", "implementation coords.w", []string{"g:w:3.0/", "g:z:1.0/"}, nil),
	})
}

// R6-I1. In a closure that names its parameter Groovy gives no it: C8,
// afterEvaluate { p -> it.dependencies { .. } }, fails Gradle's build
// ("Could not get unknown property 'it' for project"), where 0.29.313 gave
// the block's row. An enclosing closure's it would answer instead, which
// the reader does not follow: the file is not read. The parameter's own
// block is read, as before.
func TestAClosuresItWhereItNamesItsParameterIsNotRead(t *testing.T) {
	gR4Run(t, []gR4Case{
		{"C8", gR3App("", "", "plugins { id 'java' }\nafterEvaluate { p -> it.dependencies { implementation 'g:a:1.0' } }\n"), "app/build.gradle", nil, errGradleDependencyUnread},
		// C8p, C8i: DEPS=[g:a:1.0].
		{"C8p: the parameter's block", gR3App("", "", "plugins { id 'java' }\nafterEvaluate { p -> p.dependencies { implementation 'g:a:1.0' } }\n"), "app/build.gradle",
			[]string{"g:a:1.0/"}, nil},
		{"C8i: it of a closure without a parameter", gR3App("", "", "plugins { id 'java' }\nafterEvaluate { it.dependencies { implementation 'g:a:1.0' } }\n"), "app/build.gradle",
			[]string{"g:a:1.0/"}, nil},
		// C8n: the enclosing closure's it, the root project, answers (Gradle
		// fails there: the root has no implementation configuration).
		{"C8n: an enclosing closure's it", gR3App("", "allprojects { afterEvaluate { p -> it.dependencies { implementation 'g:a:1.0' } } }\n", "plugins { id 'java' }\n"), "build.gradle",
			nil, errGradleDependencyUnread},
	})
}

// G6-I8. gradle.projectsLoaded is given the Gradle object, not a project:
// its parameter's ext is not the project's (0.29.313 set the project's).
func TestProjectsLoadedsParameterIsNotTheProject(t *testing.T) {
	root := writeTree(t, map[string]string{"settings.gradle": "rootProject.name = 'r'\ngradle.projectsLoaded { g -> g.ext.v = '2.0' }\n",
		"build.gradle": "apply plugin: 'java'\n"})
	tr := newGradleTree(root, nil)
	defer tr.Close()
	e := tr.evalFor(filepath.Join(root, "build.gradle"))
	if _, set := e.projects[":"].ext["v"]; set {
		t.Errorf("the root project holds v; gradle.projectsLoaded's g.ext.v is the Gradle object's")
	}
}

// Standing rule 1: the rows a build's loops and lists give, read once per
// element, are bounded (gradleUnrolledRowsMax): past it the file is held,
// never read to the heap's end (4,000,000 unrolled rows took 8,157 MiB).
func TestUnrolledRowsPastTheBoundLeaveTheFileUnread(t *testing.T) {
	list := func(n int) string {
		var sb strings.Builder
		sb.WriteString("def deps = [")
		for i := 0; i < n; i++ {
			if i > 0 {
				sb.WriteString(",")
			}
			sb.WriteString("'g:a" + strconv.Itoa(i) + ":1'")
		}
		return sb.String() + "]\n"
	}
	half := gradleUnrolledRowsMax / 2
	at, _ := gR6Projects(list(half)+"dependencies {\n  implementation deps\n  implementation deps\n}\n", false)
	past, rel := gR6Projects(list(half+1)+"dependencies {\n  implementation deps\n  implementation deps\n}\n", false)
	got, err := gR3Read(t, at, rel)
	if err != nil || len(got) != 2*half {
		t.Errorf("at the bound: %d rows, %v; want %d", len(got), err, 2*half)
	}
	got, err = gR3Read(t, past, rel)
	if !errors.Is(err, errGradleDependencyUnread) || len(got) != 0 {
		t.Errorf("past the bound: %d rows, %v; want none, not read", len(got), err)
	}
}
