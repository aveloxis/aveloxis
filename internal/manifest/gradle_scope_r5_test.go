// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The whole-chunk review's round 5 (G5-1 to G5-7). Round 5 found the
// conservative rules of round 4 withholding answers they could give; each
// rule here is narrowed to the cases where the answer truly depends on
// something the reader does not model, and those stay withheld. Every
// expected list is what Gradle 9.9.1 printed, offline, for the same files
// (a task printing configurations.implementation.dependencies as
// group:name:version); the case names are the review's probes
// (PAR/rv5-gradle-work, PAR/rv5-docs-work/gcases) or this fix's
// (PAR/fixG5-mut/cases).

const gR5W = "dependencies {\n  implementation 'g:w:3.0'\n}\n"

// G5-1. An afterEvaluate registered inside a closure Gradle runs later
// (plugins.withId and the like) runs once the project is evaluated, and so
// does one that registers such a closure: the project is evaluated by
// then, whenever the outer closure ran, so its catalogue answers before
// any ancestor's property (catalogueScope). Only the time of a closure run
// on a project not yet evaluated is not known.
func TestAnAfterEvaluateInsideALaterClosureReadsTheCatalogue(t *testing.T) {
	notRead := "g:y:/" + model.VersionReasonValueNotRead
	root := "ext.libs = [kx: 'g:q:2.0']\n"
	app := "plugins { id 'java' }\n" + gR5W
	gR4Run(t, []gR4Case{
		// N2: DEPS=[g:w:3.0, g:y:1.0] (0.29.312: not read).
		{"N2: withId, then afterEvaluate", gR3App("", root, app+"plugins.withId('java') { afterEvaluate { dependencies { implementation libs.kx } } }\n"),
			"app/build.gradle", []string{"g:w:3.0/", "g:y:1.0/"}, nil},
		// N4: DEPS=[g:w:3.0, g:y:1.0] (0.29.312: not read): the withId in
		// the afterEvaluate keeps its version unknown, as every closure
		// Gradle runs later does.
		{"N4: afterEvaluate, then withId", gR3App("", root, app+"afterEvaluate { plugins.withId('java') { dependencies { implementation libs.kx } } }\n"),
			"app/build.gradle", []string{"g:w:3.0/", notRead}, nil},
		// N6, N7: the same from the root's subprojects block: DEPS=[g:w:3.0,
		// g:y:1.0] (0.29.312: not read).
		{"N6: subprojects, afterEvaluate, then withId", gR3App("", root+"subprojects { afterEvaluate { plugins.withId('java') { dependencies { implementation libs.kx } } } }\n", app),
			"build.gradle", []string{notRead}, nil},
		{"N7: subprojects, withId, then afterEvaluate", gR3App("", root+"subprojects { plugins.withId('java') { afterEvaluate { dependencies { implementation libs.kx } } } }\n", app),
			"build.gradle", []string{"g:y:1.0/"}, nil},
		// Kept: the withId itself, with no afterEvaluate, may run before the
		// app is evaluated, where the root's property answers (W31 of round
		// 4; F1: DEPS=[g:w:2.0] when the root applied the plugin first).
		{"W31: withId alone stays not read", gR3App("", root+"subprojects { plugins.withId('java') { dependencies { implementation libs.kx } } }\n", app),
			"build.gradle", nil, errGradleCatalogueLate},
	})
}

// G5-2. A closure Gradle runs later that is read on a project whose
// evaluation has begun (the project's own script) runs then or after, when
// the project's catalogue answers before any ancestor's property: no
// ancestor clashes with it, a property it holds (Y1) or a write the
// reader does not model (Z1, Z4, Z5, Q4: 0.29.312 did not read the file,
// and said a parent held a property no project held). A closure the root
// runs on a child before the child is evaluated may run before the child's
// catalogue exists (W31; F1 of round 4 gave the root's property): an
// ancestor's property clashes there, and a write the reader does not model
// that may set the name is said in its own words (Q3, P3, P8).
func TestOnlyAClosureReadBeforeTheProjectIsEvaluatedClashes(t *testing.T) {
	notRead := "g:y:/" + model.VersionReasonValueNotRead
	app := "plugins { id 'java' }\n" + gR5W
	withID := "plugins.withId('java') { dependencies { implementation libs.kx } }\n"
	props := "def props = new Properties()\nprops.setProperty('fooVersion', '1')\nprops.each { k, v -> ext[k] = v }\n"
	computed := "def k = 'foo'\next[\"${k}Version\"] = '1'\n"
	ternary := "def x = true ? (ext.libs = [kx: 'g:q:2.0']) : null\n"
	sub := "subprojects { " + withID + "}\n"
	gR4Run(t, []gR4Case{
		// Z1, Z4, Z5: DEPS=[g:w:3.0, g:v:4.0, g:y:1.0] (0.29.312: not read).
		{"Z1: a computed ext name", gR3App("", computed, app+withID), "app/build.gradle", []string{"g:w:3.0/", notRead}, nil},
		{"Z4: ext.set in a loop", gR3App("", "['fooVersion': '1'].each { k, v -> ext.set(k, v) }\n", app+withID), "app/build.gradle", []string{"g:w:3.0/", notRead}, nil},
		{"Z5: properties copied", gR3App("", props, app+withID), "app/build.gradle", []string{"g:w:3.0/", notRead}, nil},
		// Q1, Q2: DEPS=[g:w:3.0, g:y:1.0] (0.29.312: not read).
		{"Q1: withId, afterEvaluate", gR3App("", props, app+"plugins.withId('java') { afterEvaluate { dependencies { implementation libs.kx } } }\n"),
			"app/build.gradle", []string{"g:w:3.0/", "g:y:1.0/"}, nil},
		{"Q2: withPlugin, afterEvaluate", gR3App("", props, app+"pluginManager.withPlugin('java') { afterEvaluate { dependencies { implementation libs.kx } } }\n"),
			"app/build.gradle", []string{"g:w:3.0/", "g:y:1.0/"}, nil},
		// Q4: DEPS=[g:w:3.0, g:y:1.0] (0.29.312: not read).
		{"Q4: withType", gR3App("", props, app+"tasks.named('jar') { }\nplugins.withType(JavaPlugin) { dependencies { implementation libs.kx } }\n"),
			"app/build.gradle", []string{"g:w:3.0/", notRead}, nil},
		// Y1, Y2: the root's real ext.libs, the app's own closure:
		// DEPS=[g:w:3.0, g:v:4.0, g:y:1.0] (0.29.312: not read). P7, P2 of
		// this fix: DEPS=[g:w:3.0, g:y:1.0].
		{"Y1: the root's ext.libs, withId", gR3App("", "ext.libs = [kx: 'g:q:2.0']\n", app+withID), "app/build.gradle", []string{"g:w:3.0/", notRead}, nil},
		{"Y2: the root's ext.libs, withPlugin", gR3App("", "ext.libs = [kx: 'g:q:2.0']\n", app+"pluginManager.withPlugin('java') { dependencies { implementation libs.kx } }\n"),
			"app/build.gradle", []string{"g:w:3.0/", notRead}, nil},
		{"P7: an assignment inside an expression", gR3App("", ternary, app+withID), "app/build.gradle", []string{"g:w:3.0/", notRead}, nil},
		{"P2: a map's put", gR3App("", "ext.libs = [:]\nlibs.put('kx', 'g:q:2.0')\n", app+withID), "app/build.gradle", []string{"g:w:3.0/", notRead}, nil},
		// Kept, the root's closure on the child: W31 (a real property:
		// DEPS=[g:y:1.0] here, the root's had the root applied the plugin
		// first), Q3 (DEPS=[g:y:1.0, g:w:3.0]), P3 and P8 of this fix
		// (DEPS=[g:y:1.0, g:w:3.0]): a write the reader does not model may
		// have set libs on the root, and answers when the root applies the
		// plugin first (P9 of this fix: DEPS=[g:q:2.0, g:w:3.0]).
		{"W31: a real property", gR3App("", "ext.libs = [kx: 'g:q:2.0']\n"+sub, app), "build.gradle", nil, errGradleCatalogueLate},
		{"Q3: a project any of whose names may be set", gR3App("", props+"subprojects { plugins.withType(JavaPlugin) { dependencies { implementation libs.kx } } }\n", app),
			"build.gradle", nil, errGradleCatalogueLateUnmodelled},
		{"P3: a computed name", gR3App("", computed+sub, app), "build.gradle", nil, errGradleCatalogueLateUnmodelled},
		{"P8: a write onto libs inside an expression", gR3App("", ternary+sub, app), "build.gradle", nil, errGradleCatalogueLateUnmodelled},
		// Kept: a task's configuration closure, in the app's own script:
		// Y3 (tasks.register, never run: DEPS=[g:w:3.0, g:v:4.0]) and N8
		// (configureEach: DEPS=[g:w:3.0]); the row the reader would keep
		// there is no row of Gradle's.
		{"Y3: tasks.register", gR3App("", "ext.libs = [kx: 'g:q:2.0']\n", app+"tasks.register('zz') { project.dependencies { implementation libs.kx } }\n"),
			"app/build.gradle", nil, errGradleCatalogueLate},
		{"N8: configureEach", gR3App("", "ext.libs = [kx: 'g:q:2.0']\n", app+"tasks.withType(JavaCompile).configureEach { project.dependencies { implementation libs.kx } }\n"),
			"app/build.gradle", nil, errGradleCatalogueLate},
		{"P9: the same, the root applying the plugin", gR3App("", ternary+"subprojects { apply plugin: 'java'\n "+withID+"}\n", gR5W), "build.gradle", nil, errGradleCatalogueLateUnmodelled},
	})
}

// gR5Created is a build whose settings create catalogues (block, inside
// versionCatalogs { }, after pre in dependencyResolutionManagement { })
// beside the default file toml, and an app that declares deps.
func gR5Created(pre, block, toml, deps string) map[string]string {
	f := gR3App("rootProject.name = 'r'\ninclude 'app'\ndependencyResolutionManagement {\n"+pre+"  versionCatalogs {\n    "+block+"\n  }\n}\n", "",
		"plugins { id 'java' }\ndependencies {\n"+deps+"}\n")
	f["gradle/libs.versions.toml"] = toml
	return f
}

const gR5RefTOML = "[versions]\nkotlin = \"1.0\"\n[libraries]\nkx = { module = \"g:y\", version.ref = \"kotlin\" }\n"

// G5-3, G5-4. The default catalogue is the settings' block with the
// default file added to it, built as one: an alias both declare is the
// block's for a version and the file's for a library or a bundle, and a
// bundle's members and a plugin's version reference are looked up in the
// two together (Gradle 9.9.1). 0.29.312 did not read a block that shared
// any alias with the file, nor one whose bundle or plugin named the
// file's.
func TestTheDefaultCatalogueIsTheBlockWithTheFileAdded(t *testing.T) {
	impl := func(names ...string) string {
		out := ""
		for _, n := range names {
			out += "  implementation " + n + "\n"
		}
		return out
	}
	gR4Run(t, []gR4Case{
		// G5-3. C3: DEPS=[g:y:1.0]; C3b: DEPS=[g:a:1.0]; C4: DEPS=[g:y:1.0,
		// g:a:1.0] (0.29.312: each not read).
		{"C3: a bundle of the file's library", gR5Created("", "create('libs') { bundle('bb', ['kx']) }", gScopeTOML, impl("libs.bundles.bb")),
			"app/build.gradle", []string{"g:y:1.0/"}, nil},
		{"C3b: the block's library beside it", gR5Created("", "create('libs') { library('aa', 'g:a:1.0'); bundle('bb', ['kx', 'aa']) }", gScopeTOML, impl("libs.aa")),
			"app/build.gradle", []string{"g:a:1.0/"}, nil},
		{"C4: a plugin's reference to the file's version", gR5Created("", "create('libs') { plugin('pp', 'org.x').versionRef('kotlin'); library('aa', 'g:a:1.0') }", gScopeTOML, impl("libs.kx", "libs.aa")),
			"app/build.gradle", []string{"g:a:1.0/", "g:y:1.0/"}, nil},
		// O4: DEPS=[g:a:1.0]; O5: DEPS=[g:y:1.0, g:a:1.0]; O14:
		// DEPS=[g:y:7.0]: a reference either way.
		{"O4: the block's library, the file's version", gR5Created("", "create('libs') { library('aa', 'g', 'a').versionRef('kotlin') }", gScopeTOML, impl("libs.aa")),
			"app/build.gradle", []string{"g:a:1.0/"}, nil},
		{"O5: the file's bundle, the block's library", gR5Created("", "create('libs') { library('aa', 'g:a:1.0') }", gScopeTOML+"[bundles]\nbb = [\"kx\", \"aa\"]\n", impl("libs.bundles.bb")),
			"app/build.gradle", []string{"g:a:1.0/", "g:y:1.0/"}, nil},
		{"O14: the file's library, the block's version", gR5Created("", "create('libs') { version('vv', '7.0') }", "[versions]\nkotlin = \"1.0\"\n[libraries]\nkx = { module = \"g:y\", version.ref = \"vv\" }\n", impl("libs.kx")),
			"app/build.gradle", []string{"g:y:7.0/"}, nil},
		// G5-4, versions: the block's. C24: DEPS=[g:y:9.0]; O1 (normalized
		// alike): DEPS=[g:y:9.0]; C13: DEPS=[g:y:1.0, g:a:9.0]; O11:
		// DEPS=[g:z:9.0] (0.29.312: each not read; 0.29.311 gave 1.0).
		{"C24: a version both declare", gR5Created("", "create('libs') { version('kotlin', '9.0') }", gR5RefTOML, impl("libs.kx")),
			"app/build.gradle", []string{"g:y:9.0/"}, nil},
		{"O1: a version both declare, spelled apart", gR5Created("", "create('libs') { version('kotlin-v', '9.0') }",
			"[versions]\nkotlin_v = \"1.0\"\n[libraries]\nkx = { module = \"g:y\", version.ref = \"kotlin_v\" }\n", impl("libs.kx")),
			"app/build.gradle", []string{"g:y:9.0/"}, nil},
		{"C13: the block's library on the redefined version", gR5Created("", "create('libs') { version('kotlin', '9.0'); library('aa', 'g', 'a').versionRef('kotlin') }", gScopeTOML, impl("libs.kx", "libs.aa")),
			"app/build.gradle", []string{"g:a:9.0/", "g:y:1.0/"}, nil},
		// O20: a version both declare that is no single version
		// (DEPS=[g:z:[1.0,2.0)]): not the file's 1.0.
		{"O20: the block's range over the file's version", gR5Created("", "create('libs') { version('kotlin', '[1.0,2.0)') }", gScopeTOML, "  implementation \"g:z:${libs.versions.kotlin.get()}\"\n"),
			"app/build.gradle", []string{"g:z:/" + model.VersionReasonValueNotRead}, nil},
		{"O11: the version read as text", gR5Created("", "create('libs') { version('kotlin', '9.0') }", gScopeTOML, "  implementation \"g:z:${libs.versions.kotlin.get()}\"\n"),
			"app/build.gradle", []string{"g:z:9.0/"}, nil},
		// G5-4, libraries and bundles: the file's. C2: DEPS=[g:y:1.0]; C12
		// (spelled apart, another alias named): DEPS=[g:y:1.0]; O7 (spelled
		// apart): DEPS=[g:c:1.0]; O2: DEPS=[g:y:1.0].
		{"C2: a library both declare", gR5Created("", "create('libs') { library('kx', 'g:q:2.0') }", gScopeTOML, impl("libs.kx")),
			"app/build.gradle", []string{"g:y:1.0/"}, nil},
		{"C12: spelled apart, another named", gR5Created("", "create('libs') { library('kx-core', 'g:q:2.0') }", gScopeTOML+"kx_core = \"g:c:1.0\"\n", impl("libs.kx")),
			"app/build.gradle", []string{"g:y:1.0/"}, nil},
		{"O7: spelled apart, it named", gR5Created("", "create('libs') { library('kx-core', 'g:q:2.0') }", gScopeTOML+"kx_core = \"g:c:1.0\"\n", impl("libs.kx.core")),
			"app/build.gradle", []string{"g:c:1.0/"}, nil},
		{"O2: a bundle both declare", gR5Created("", "create('libs') { library('aa', 'g:a:1.0'); bundle('bb', ['aa']) }", gScopeTOML+"[bundles]\nbb = [\"kx\"]\n", impl("libs.bundles.bb")),
			"app/build.gradle", []string{"g:y:1.0/"}, nil},
		// C11c: the renamed default: DEPS=[g:y:1.0].
		{"C11c: renamed, a library both declare", gR5Created("  defaultLibrariesExtensionName = 'deps'\n", "create('deps') { library('kx', 'g:q:2.0') }", gScopeTOML, impl("deps.kx")),
			"app/build.gradle", []string{"g:y:1.0/"}, nil},
		// D15, D15b (the docs review): DEPS=[g:e:5.0, g:w:3.0], [g:y:9.0,
		// g:e:5.0].
		{"D15: a version both declare, the block's library", gR5Created("", "libs {\n      version('kotlin', '9.0')\n      library('ex', 'g', 'e').version('5.0')\n    }", gScopeTOML, impl("libs.ex", "'g:w:3.0'")),
			"app/build.gradle", []string{"g:e:5.0/", "g:w:3.0/"}, nil},
		{"D15b: the file's library on the block's version", gR5Created("", "libs {\n      version('kotlin', '9.0')\n      library('ex', 'g', 'e').version('5.0')\n    }", gR5RefTOML, impl("libs.kx", "libs.ex")),
			"app/build.gradle", []string{"g:e:5.0/", "g:y:9.0/"}, nil},
		// Kept: from() under the default name is refused (T3 of round 4),
		// and a reference to no alias of either is refused (O16 for another
		// catalogue: "declares a dependency on 'kx' which doesn't exist").
		{"a bundle of no library of either", gR5Created("", "create('libs') { bundle('bb', ['zz']) }", gScopeTOML, impl("libs.kx")),
			"app/build.gradle", nil, errGradleCatalogueUnread},
		{"O16: another catalogue's bundle of the file's library", gR5Created("", "create('tools') { bundle('bb', ['kx']) }", gScopeTOML, impl("tools.bundles.bb")),
			"app/build.gradle", nil, errGradleCatalogueUnread},
	})
}

// G5-5, D5-1. The default catalogue's name not known: a name whose head
// could be it is not read only where the default file has the entry it
// names (U8b); else the head is no catalogue wherever Gradle builds (U8,
// U8d, Y6). A catalogue the settings create may be the default one: it is
// read where that changes nothing it declares (D2b, O18), and not where
// it shares a library's alias with the file (D2) or a build file names an
// entry only the file has (O17, O19: Gradle fails here, n being deps, and
// builds it were n other).
func TestAnUnknownDefaultNameWithholdsOnlyWhatMayChange(t *testing.T) {
	variable := "rootProject.name = 'r'\ninclude 'app'\ndef n = 'deps'\ndependencyResolutionManagement {\n  defaultLibrariesExtensionName = n\n%s}\n"
	other := func(block string) string {
		return fmt.Sprintf(variable, "  versionCatalogs {\n    other {\n      "+block+"\n    }\n  }\n")
	}
	app := func(deps string) string {
		return "plugins { id 'java' }\ndependencies {\n" + deps + "  implementation 'g:w:3.0'\n}\n"
	}
	gR4Run(t, []gR4Case{
		// U8, U8d: DEPS=[g:w:3.0]; Y6: DEPS=[g:w:3.0, g:v:4.0] (0.29.312:
		// not read).
		{"U8: coords.w", gR3App(fmt.Sprintf(variable, ""), "ext.coords = [w: 'g:w:3.0']\n", "plugins { id 'java' }\ndependencies { implementation coords.w }\n"),
			"app/build.gradle", []string{"g:w:3.0/"}, nil},
		{"U8d: project.coords.w", gR3App(fmt.Sprintf(variable, ""), "ext.coords = [w: 'g:w:3.0']\n", "plugins { id 'java' }\ndependencies { implementation project.coords.w }\n"),
			"app/build.gradle", []string{"g:w:3.0/"}, nil},
		// Kept: U8b, coords.kx (DEPS=[g:w:3.0] here, [g:y:1.0] were n coords).
		{"U8b: coords.kx, an entry of the file", gR3App(fmt.Sprintf(variable, ""), "ext.coords = [kx: 'g:w:3.0']\n", "plugins { id 'java' }\ndependencies { implementation coords.kx }\n"),
			"app/build.gradle", nil, errGradleCatalogueUnread},
		// D2b: DEPS=[g:o:5.0, g:w:3.0]; O18: DEPS=[g:o:9.0, g:w:3.0]
		// (0.29.312: not read).
		{"D2b: another catalogue, an alias of its own", gR3App(other("library('ox', 'g', 'o').version('5.0')"), "", app("  implementation other.ox\n")),
			"app/build.gradle", []string{"g:o:5.0/", "g:w:3.0/"}, nil},
		{"O18: another catalogue, a version both declare", gR3App(other("version('kotlin', '9.0')\n      library('ox', 'g', 'o').versionRef('kotlin')"), "", app("  implementation other.ox\n")),
			"app/build.gradle", []string{"g:o:9.0/", "g:w:3.0/"}, nil},
		// Kept: D2 (DEPS=[g:o:5.0, g:w:3.0] here, [g:y:1.0, g:w:3.0] were n
		// other), O17, O19.
		{"D2: another catalogue, an alias of the file", gR3App(other("library('kx', 'g', 'o').version('5.0')"), "", app("  implementation other.kx\n")),
			"app/build.gradle", nil, errGradleCatalogueUnread},
		{"O17: an entry only the file has", gR3App(other("library('ox', 'g', 'o').version('5.0')"), "", app("  implementation other.kx\n")),
			"app/build.gradle", nil, errGradleCatalogueUnread},
		{"O19: a version only the file has", gR3App(other("library('ox', 'g', 'o').version('5.0')"), "", app("  implementation \"g:z:${other.versions.kotlin.get()}\"\n")),
			"app/build.gradle", nil, errGradleCatalogueUnread},
	})
}

// gR5Kts is gR3App for the Kotlin DSL: settings, root and app scripts.
func gR5Kts(settings, root, app string) map[string]string {
	if settings == "" {
		settings = "rootProject.name = \"r\"\ninclude(\"app\")\n"
	}
	return map[string]string{
		"settings.gradle.kts":       settings,
		"gradle/libs.versions.toml": gScopeTOML,
		"build.gradle.kts":          root,
		"app/build.gradle.kts":      app,
	}
}

// G5-6 (a). afterEvaluate { p -> .. } runs with the project as p: its
// p.dependencies { } is the project's dependencies block, and p.libs the
// project's catalogue. 0.29.312 read the parameter as nothing, and the
// block as another object's: no row, in silence.
func TestAnAfterEvaluateParameterIsTheProject(t *testing.T) {
	app := "plugins { id 'java' }\n" + gR5W
	gR4Run(t, []gR4Case{
		// W18: DEPS=[g:y:1.0]; Y5 (with plain rows): DEPS=[g:w:3.0,
		// g:y:1.0]; P4: DEPS=[g:w:3.0, g:q:2.0]; P5: DEPS=[g:w:3.0,
		// g:y:1.0] (0.29.312: the catalogue's row dropped, each).
		{"W18: p.dependencies, p.libs", gR3App("", "", "plugins { id 'java' }\nafterEvaluate { p -> p.dependencies { implementation p.libs.kx } }\n"),
			"app/build.gradle", []string{"g:y:1.0/"}, nil},
		{"Y5: beside plain rows", gR3App("", "", app+"afterEvaluate { p -> p.dependencies { implementation p.libs.kx } }\n"),
			"app/build.gradle", []string{"g:w:3.0/", "g:y:1.0/"}, nil},
		{"P4: p.dependencies, a coordinate", gR3App("", "", app+"afterEvaluate { p -> p.dependencies { implementation 'g:q:2.0' } }\n"),
			"app/build.gradle", []string{"g:q:2.0/", "g:w:3.0/"}, nil},
		{"P5: dependencies, p.libs", gR3App("", "", app+"afterEvaluate { p -> dependencies { implementation p.libs.kx } }\n"),
			"app/build.gradle", []string{"g:w:3.0/", "g:y:1.0/"}, nil},
		// L13 of round 4's corpus: DEPS=[g:z:2.0] (0.29.312: no version).
		{"L13: p's property in the coordinate", map[string]string{"settings.gradle": "rootProject.name = 'r'\n", "gradle/libs.versions.toml": gScopeTOML,
			"build.gradle": "plugins { id 'java' }\next.v = '2.0'\nafterEvaluate { p ->\n  p.dependencies {\n    implementation \"g:z:${p.v}\"\n  }\n}\n"},
			"build.gradle", []string{"g:z:2.0/"}, nil},
		// Kept: V13, it.dependencies { .. it.libs.kx }: it is the
		// DependencyHandler in that closure, and Gradle fails ("Could not
		// get unknown property 'libs' for object of type
		// DefaultDependencyHandler"); the file is not read, as before.
		{"V13: it.dependencies stays another object's", gR3App("", "", "plugins { id 'java' }\nafterEvaluate { it.dependencies { implementation it.libs.kx } }\n"),
			"app/build.gradle", nil, errGradleCatalogueUnresolved},
	})
}

// G5-6 (b). The settings forms 0.29.312 did not recognise, which left
// what a build file named through them unread in silence: read where they
// are simple (X6, X7, X8, C11, UE, UF), the catalogue noted not read
// otherwise (X3, X10).
func TestTheSettingsFormsOfACatalogueAreReadOrSaidUnread(t *testing.T) {
	deps := "plugins { id 'java' }\ndependencies { implementation deps.kx }\n"
	tools := "plugins { id 'java' }\ndependencies { implementation tools.kx }\n"
	set := func(body string) string { return "rootProject.name = 'r'\ninclude 'app'\n" + body }
	gR4Run(t, []gR4Case{
		// X6, X7, X8: DEPS=[g:y:1.0] (0.29.312: no row).
		{"X6: settings.dependencyResolutionManagement", gR3App(set("settings.dependencyResolutionManagement { defaultLibrariesExtensionName = 'deps' }\n"), "", deps),
			"app/build.gradle", []string{"g:y:1.0/"}, nil},
		{"X7: the name's value()", gR5Kts("rootProject.name = \"r\"\ninclude(\"app\")\ndependencyResolutionManagement { defaultLibrariesExtensionName.value(\"deps\") }\n", "",
			"plugins { java }\ndependencies { \"implementation\"(deps.kx) }\n"), "app/build.gradle.kts", []string{"g:y:1.0/"}, nil},
		{"X8: the name's convention()", gR5Kts("rootProject.name = \"r\"\ninclude(\"app\")\ndependencyResolutionManagement { defaultLibrariesExtensionName.convention(\"deps\") }\n", "",
			"plugins { java }\ndependencies { \"implementation\"(deps.kx) }\n"), "app/build.gradle.kts", []string{"g:y:1.0/"}, nil},
		// UE, UF: a set name over the convention, either order:
		// DEPS=[g:y:1.0].
		{"UE: convention, then a name", gR3App(set("dependencyResolutionManagement {\n  defaultLibrariesExtensionName.convention('deps')\n  defaultLibrariesExtensionName = 'other'\n}\n"), "",
			"plugins { id 'java' }\ndependencies { implementation other.kx }\n"), "app/build.gradle", []string{"g:y:1.0/"}, nil},
		{"UF: a name, then convention", gR3App(set("dependencyResolutionManagement {\n  defaultLibrariesExtensionName = 'other'\n  defaultLibrariesExtensionName.convention('deps')\n}\n"), "",
			"plugins { id 'java' }\ndependencies { implementation other.kx }\n"), "app/build.gradle", []string{"g:y:1.0/"}, nil},
		// C11: the name set inside versionCatalogs { }: DEPS=[g:y:1.0,
		// g:a:1.0] (0.29.312: deps.kx dropped).
		{"C11: the name inside versionCatalogs", gR3App(set("dependencyResolutionManagement {\n  versionCatalogs {\n    create('deps') { library('aa', 'g:a:1.0') }\n    defaultLibrariesExtensionName = 'deps'\n  }\n}\n"), "",
			"plugins { id 'java' }\ndependencies { implementation deps.kx; implementation deps.aa }\n"), "app/build.gradle", []string{"g:a:1.0/", "g:y:1.0/"}, nil},
		// X3, X10: DEPS=[g:z:2.0]: a catalogue made by a form not read
		// (0.29.312: no row).
		{"X3: maybeCreate", gR3App(set("dependencyResolutionManagement {\n  versionCatalogs {\n    maybeCreate('tools').library('kx', 'g:z:2.0')\n  }\n}\n"), "", tools),
			"app/build.gradle", nil, errGradleCatalogueUnread},
		{"X10: create with the closure an argument", gR3App(set("dependencyResolutionManagement {\n  versionCatalogs {\n    create('tools', { library('kx', 'g:z:2.0') })\n  }\n}\n"), "", tools),
			"app/build.gradle", nil, errGradleCatalogueUnread},
	})
}

// G5-6 (c), G5-7. A dependency held by a value the reader does not read
// (a local of a closure Gradle runs later, a local or a property holding a
// catalogue's entry, a loop's element, a closure's parameter, an
// expression over an entry, a string it cannot interpolate) is not known:
// the file is not read. 0.29.312 gave no row for it, in silence. A map's
// entry (coords['w'], Kotlin's coords["w"]!!) is read.
func TestADependencyThroughAValueIsReadOrSaidUnread(t *testing.T) {
	unread := errGradleDependencyUnread
	j := "plugins { id 'java' }\n"
	k := "plugins { java }\n"
	gR4Run(t, []gR4Case{
		// V3, S2: DEPS=[g:q:2.0].
		{"V3: a local of withId", gR3App("", "", j+"plugins.withId('java') {\n  def w = 'g:q:2.0'\n  dependencies { implementation w }\n}\n"), "app/build.gradle", nil, unread},
		{"S2: a local of withId, an afterEvaluate", gR3App("", "", j+"plugins.withId('java') {\n  def w = 'g:q:2.0'\n  afterEvaluate { dependencies { implementation w } }\n}\n"), "app/build.gradle", nil, unread},
		// W2, W3, W4, W6, W7, W15, W16: DEPS=[g:y:1.0].
		{"W2: def lib = libs.kx", gR3App("", "", j+"def lib = libs.kx\ndependencies { implementation lib }\n"), "app/build.gradle", nil, unread},
		{"W3: [libs.kx].each", gR3App("", "", j+"dependencies { [libs.kx].each { implementation it } }\n"), "app/build.gradle", nil, unread},
		{"W4: for (d in [libs.kx])", gR3App("", "", j+"dependencies { for (d in [libs.kx]) { implementation d } }\n"), "app/build.gradle", nil, unread},
		{"W6: a GString of the entry", gR3App("", "", j+"dependencies { implementation \"${libs.kx.get()}\" }\n"), "app/build.gradle", nil, unread},
		{"W7: a stored closure's parameter", gR3App("", "", j+"def withLib = { lib -> dependencies { implementation lib } }\nwithLib(libs.kx)\n"), "app/build.gradle", nil, unread},
		// O21 of this fix: a condition over an entry, DEPS=[g:y:1.0].
		{"O21: a condition over the entry", gR3App("", "", j+"dependencies { implementation true ? libs.kx : 'g:q:2.0' }\n"), "app/build.gradle", nil, unread},
		{"W15: an expression over the entry", gR3App("", "", j+"dependencies { implementation(libs.kx.get().toString()) }\n"), "app/build.gradle", nil, unread},
		{"W16: ext.lib = libs.kx", gR3App("", "", j+"ext.lib = libs.kx\ndependencies { implementation lib }\n"), "app/build.gradle", nil, unread},
		// W13, W14: the Kotlin DSL, DEPS=[g:y:1.0].
		{"W13: val lib = libs.kx", gR5Kts("", "", k+"val lib = libs.kx\ndependencies { \"implementation\"(lib) }\n"), "app/build.gradle.kts", nil, unread},
		{"W14: listOf(libs.kx).forEach", gR5Kts("", "", k+"dependencies { listOf(libs.kx).forEach { \"implementation\"(it) } }\n"), "app/build.gradle.kts", nil, unread},
		// L1 of this fix: a loop over coordinates, DEPS=[g:a:1.0, g:b:1.0]
		// (0.29.312: no row, in silence; 0.29.313: not read). From round 6
		// (G6-1, D6x) a loop over a list of plain strings is read once per
		// element.
		{"a loop over coordinates", gR3App("", "", j+"dependencies { ['a', 'b'].each { implementation \"g:$it:1.0\" } }\n"), "app/build.gradle",
			[]string{"g:a:1.0/", "g:b:1.0/"}, nil},
		// U13b: DEPS=[g:w:3.0]; UA: DEPS=[g:w:3.0] (0.29.312: no row).
		{"U13b: coords[\"w\"]!!", gR5Kts("", "", k+"val coords = mapOf(\"w\" to \"g:w:3.0\")\ndependencies { \"implementation\"(coords[\"w\"]!!) }\n"),
			"app/build.gradle.kts", []string{"g:w:3.0/"}, nil},
		{"UA: coords['w']", gR3App("", "ext.coords = [w: 'g:w:3.0']\n", j+"dependencies { implementation coords['w'] }\n"), "app/build.gradle", []string{"g:w:3.0/"}, nil},
		// Kept: what names no library is no row, and no failure: a project
		// (projects.core, project(':x')), Gradle's own API.
		{"a project accessor, a project, the API", gR3App("", "", j+"dependencies {\n  implementation projects.core\n  implementation project(':x')\n  implementation gradleApi()\n  implementation 'g:w:3.0'\n}\n"),
			"app/build.gradle", []string{"g:w:3.0/"}, nil},
	})
}
