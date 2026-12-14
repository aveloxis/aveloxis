// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The whole-chunk review's round 4 (G4-1, G4-3, G4-4, G4-6, G4-7, G4-8).
// Every expected list is what Gradle 9.9.1 printed, offline, for the same
// files (a task printing configurations.implementation.dependencies as
// group:name:version); the case names are the review's probes, or this
// fix's (PAR/fixG4-cases). Where the reader cannot tell what Gradle reads,
// the row has no version and says why, or the build file is not read:
// never a value Gradle does not give, never a row dropped in silence.

// gR4Case is one probe: its files, the file read, and the rows wanted, or
// the failure wanted (the file not read, no rows).
type gR4Case struct {
	name  string
	files map[string]string
	rel   string
	want  []string
	fail  error
}

func gR4Run(t *testing.T, cases []gR4Case) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := gR3Read(t, c.files, c.rel)
			if c.fail != nil {
				if !errors.Is(err, c.fail) || len(got) != 0 {
					t.Errorf("rows %v, err %v; want no rows and %v", got, err, c.fail)
				}
				return
			}
			if err != nil {
				t.Fatalf("failure %v", err)
			}
			if strings.Join(got, " ") != strings.Join(c.want, " ") {
				t.Errorf("rows %v; want %v", got, c.want)
			}
		})
	}
}

// G4-1. A closure Gradle runs later (a plugin's listener, the end of the
// configuration) is read where it is written, but it runs when the projects
// are evaluated, or may: what answers for the catalogue's name is what the
// project holds then, not what it held when the reader passed.
func TestADeferredClosureReadsTheCatalogueAsItRuns(t *testing.T) {
	notRead := []string{"g:y:/" + model.VersionReasonValueNotRead}
	root := func(block string) string { return "ext.libs = [kx: 'g:w:2.0']\n" + block }
	app := "plugins { id 'java' }\n"
	deps := "dependencies {\n    implementation libs.kx\n  }\n"
	late := errGradleCatalogueLate
	gR4Run(t, []gR4Case{
		// A17, W36: DEPS=[g:y:1.0]: every project is evaluated by then
		// (0.29.311: the root's g:w:2.0).
		{"A17: projectsEvaluated, a project block", gR3App("", root("gradle.projectsEvaluated {\n  project(':app') {\n  apply plugin: 'java'\n  "+deps+"  }\n}\n"), ""), "build.gradle", []string{"g:y:1.0/"}, nil},
		{"W36: projectsEvaluated, a subprojects block", gR3App("", root("gradle.projectsEvaluated {\n  subprojects {\n  "+deps+"  }\n}\n"), app), "build.gradle", []string{"g:y:1.0/"}, nil},
		// W31, W32, W33, W35, N4: DEPS=[g:y:1.0]: the closure runs when
		// the app applies the plugin, in its own script; F1: DEPS=[g:w:2.0]:
		// the root applied it first, the closure ran at once, and the
		// root's property answered. Which, the reader cannot tell: the
		// file is not read (0.29.311: no row in silence, or the root's).
		{"W31: plugins.withId", gR3App("", root("subprojects {\n  plugins.withId('java') {\n  "+deps+"  }\n}\n"), app), "build.gradle", nil, late},
		{"W32: pluginManager.withPlugin", gR3App("", root("subprojects {\n  pluginManager.withPlugin('java') {\n  "+deps+"  }\n}\n"), app), "build.gradle", nil, late},
		{"W33: plugins.withType", gR3App("", root("subprojects {\n  plugins.withType(JavaPlugin) {\n  "+deps+"  }\n}\n"), app), "build.gradle", nil, late},
		// W35: run on the root first, where the root's own property holds
		// the name inside the closure, its value not read there: the file
		// is not read for that (G4-5) before the app's clash is reached.
		{"W35: in an allprojects block", gR3App("", root("allprojects {\n  plugins.withId('java') {\n  "+deps+"  }\n}\n"), app), "build.gradle", nil, errGradleCatalogueUnresolved},
		{"N4: a closure with a parameter", gR3App("", root("subprojects {\n  plugins.withId('java') { plugin ->\n  "+deps+"  }\n}\n"), app), "build.gradle", nil, late},
		{"F1: the plugin applied before", gR3App("", root("subprojects {\n  apply plugin: 'java'\n  plugins.withId('java') {\n    "+deps+"  }\n}\n"), ""), "build.gradle", nil, late},
		// No ancestor holds the name: the catalogue answers whenever the
		// closure runs (N1 of set9: DEPS=[g:y:1.0]; the version in a
		// closure run later is withheld, as in 0.29.310).
		{"N1: no property of the name", gR3App("", "subprojects {\n  plugins.withId('java') {\n  "+deps+"  }\n}\n", app), "build.gradle", notRead, nil},
	})
}

// G4-3, G4-8. A default catalogue's name the reader cannot read (not a
// literal, a provider, under a condition): libs may still be its name, or
// any other name may be. A file that names libs, or a name of a
// catalogue's form that nothing else answers, is not read; one that names
// neither is.
func TestAnUnknownDefaultCatalogueNameLeavesWhatMayNameItUnread(t *testing.T) {
	settings := func(set string) string {
		return "rootProject.name = 'r'\ninclude 'app'\n" + set
	}
	variable := settings("def n = 'deps'\ndependencyResolutionManagement {\n  defaultLibrariesExtensionName = n\n}\n")
	libsApp := "plugins { id 'java' }\ndependencies {\n  implementation libs.kx\n  implementation 'g:w:3.0'\n}\n"
	depsApp := "plugins { id 'java' }\ndependencies {\n  implementation deps.kx\n  implementation 'g:w:3.0'\n}\n"
	gR4Run(t, []gR4Case{
		// N13: DEPS=[g:y:1.0] (0.29.311: the root's 2.0).
		{"N13: a provider", gR3App(settings("dependencyResolutionManagement {\n  defaultLibrariesExtensionName = providers.gradleProperty('catName').getOrElse('libs')\n}\n"),
			"ext.libs = [kx: 'g:y:2.0']\n", libsApp), "app/build.gradle", nil, errGradleCatalogueUnread},
		// N4: DEPS=[g:y:1.0] (0.29.311: 2.0).
		{"N4: a variable", gR3App(settings("def n = 'libs'\ndependencyResolutionManagement {\n  defaultLibrariesExtensionName = n\n}\n"),
			"ext.libs = [kx: 'g:y:2.0']\n", libsApp), "app/build.gradle", nil, errGradleCatalogueUnread},
		// P1, P3: DEPS=[g:y:1.0, g:w:3.0] (0.29.311: g:q:2.0).
		{"P1: under a condition", gR3App(settings("if (System.getenv('RV4_NOT_SET') != null) {\n  dependencyResolutionManagement {\n    defaultLibrariesExtensionName = 'deps'\n  }\n}\n"),
			"ext.libs = [kx: 'g:q:2.0']\n", libsApp), "app/build.gradle", nil, errGradleCatalogueUnread},
		{"P3: a provider, the root's property", gR3App(settings("dependencyResolutionManagement {\n  defaultLibrariesExtensionName = providers.gradleProperty('catName').getOrElse('libs')\n}\n"),
			"ext.libs = [kx: 'g:q:2.0']\n", libsApp), "app/build.gradle", nil, errGradleCatalogueUnread},
		// P4, N3 of the docs review: DEPS=[g:y:1.0, g:w:3.0] (no row for
		// deps.kx before, in silence); N1: DEPS=[g:y:1.0] (the root's 2.0
		// before).
		{"P4: deps named, the name a variable", gR3App(variable, "", depsApp), "app/build.gradle", nil, errGradleCatalogueUnread},
		{"N1: deps named, the root's property", gR3App(variable, "ext.deps = [kx: 'g:y:2.0']\n", depsApp), "app/build.gradle", nil, errGradleCatalogueUnread},
		{"T9: a concatenation", gR3App(settings("dependencyResolutionManagement {\n  defaultLibrariesExtensionName = 'd' + 'eps'\n}\n"), "", depsApp), "app/build.gradle", nil, errGradleCatalogueUnread},
		// R2: DEPS=[g:y:1.0]: deps is libs.versions.toml, not the
		// gradle/deps.versions.toml beside it (g:y:3.0 before).
		{"R2: a gradle/deps.versions.toml beside it", func() map[string]string {
			f := gR3App(variable, "", "plugins { id 'java' }\ndependencies {\n  implementation deps.kx\n}\n")
			f["gradle/deps.versions.toml"] = "[libraries]\nkx = \"g:y:3.0\"\n"
			return f
		}(), "app/build.gradle", nil, errGradleCatalogueUnread},
		// E3: DEPS=[g:w:3.0]: a file that names no catalogue is read.
		{"E3: a file naming none", gR3App(variable, "", "plugins { id 'java' }\ndependencies {\n  implementation 'g:w:3.0'\n}\n"), "app/build.gradle", []string{"g:w:3.0/"}, nil},
		// E1b, E4: DEPS=[g:z:2.0], [g:z:4.0]: the project's own property
		// and a local answer whatever the name is.
		{"E1b: the project's own property", gR3App(variable, "", "plugins { id 'java' }\next.libs = [kx: 'g:z:2.0']\ndependencies {\n  implementation libs.kx\n}\n"), "app/build.gradle", []string{"g:z:2.0/"}, nil},
		{"E4: a local", gR3App(variable, "", "plugins { id 'java' }\ndef deps = [kx: 'g:z:4.0']\ndependencies {\n  implementation deps.kx\n}\n"), "app/build.gradle", []string{"g:z:4.0/"}, nil},
		// E2, E2b: DEPS=[g:y:2.0]: no default catalogue file, nothing is
		// made of it, and the root's property answers.
		{"E2: no default catalogue file", func() map[string]string {
			f := gR3App(variable, "ext.libs = [kx: 'g:y:2.0']\n", "plugins { id 'java' }\ndependencies {\n  implementation libs.kx\n}\n")
			delete(f, "gradle/libs.versions.toml")
			return f
		}(), "app/build.gradle", []string{"g:y:2.0/"}, nil},
		{"E2b: no default catalogue file, deps", func() map[string]string {
			f := gR3App(variable, "ext.deps = [kx: 'g:y:2.0']\n", "plugins { id 'java' }\ndependencies {\n  implementation deps.kx\n}\n")
			delete(f, "gradle/libs.versions.toml")
			return f
		}(), "app/build.gradle", []string{"g:y:2.0/"}, nil},
		// N5: DEPS=[g:y:1.0]: a literal name is read, as before.
		{"N5: a literal name", gR3App(settings("dependencyResolutionManagement {\n  defaultLibrariesExtensionName = 'deps'\n}\n"), "ext.deps = [kx: 'g:y:2.0']\n",
			"plugins { id 'java' }\ndependencies {\n  implementation deps.kx\n}\n"), "app/build.gradle", []string{"g:y:1.0/"}, nil},
	})
}

// G4-7. A catalogue the settings create under the default catalogue's name
// is the one Gradle adds gradle/libs.versions.toml to: a library both
// declare is the file's (T8, T8d: DEPS=[g:y:1.0, g:w:3.0]; the block's
// g:q:7.0 before 0.29.312, not read in 0.29.312; read as Gradle builds the
// two since round 5, G5-4), and a from() there is refused (T3). The two
// are read together (T4, T4b, T8b).
func TestACatalogueOfTheDefaultNameTakesTheDefaultFile(t *testing.T) {
	with := func(set, app string) map[string]string {
		return gR3App("rootProject.name = 'r'\ninclude 'app'\ndependencyResolutionManagement {\n"+set+"}\n", "", "plugins { id 'java' }\ndependencies {\n  implementation "+app+"\n  implementation 'g:w:3.0'\n}\n")
	}
	gR4Run(t, []gR4Case{
		{"T8: renamed, an alias of the file", with("  defaultLibrariesExtensionName = 'deps'\n  versionCatalogs {\n    deps {\n      library('kx', 'g', 'q').version('7.0')\n    }\n  }\n", "deps.kx"), "app/build.gradle", []string{"g:w:3.0/", "g:y:1.0/"}, nil},
		{"T8d: libs, an alias of the file", with("  versionCatalogs {\n    libs {\n      library('kx', 'g', 'q').version('7.0')\n    }\n  }\n", "libs.kx"), "app/build.gradle", []string{"g:w:3.0/", "g:y:1.0/"}, nil},
		{"T3: libs, from the file itself", with("  versionCatalogs {\n    libs {\n      from(files('gradle/libs.versions.toml'))\n    }\n  }\n", "libs.kx"), "app/build.gradle", nil, errGradleCatalogueUnread},
		// T4, T4b: DEPS=[g:y:1.0, g:w:3.0], [g:e:5.0, g:w:3.0].
		{"T4: libs, the file's alias", with("  versionCatalogs {\n    libs {\n      library('ex', 'g', 'e').version('5.0')\n    }\n  }\n", "libs.kx"), "app/build.gradle", []string{"g:w:3.0/", "g:y:1.0/"}, nil},
		{"T4b: libs, the block's alias", with("  versionCatalogs {\n    libs {\n      library('ex', 'g', 'e').version('5.0')\n    }\n  }\n", "libs.ex"), "app/build.gradle", []string{"g:e:5.0/", "g:w:3.0/"}, nil},
		// T8b: DEPS=[g:ot:9.0, g:w:3.0]; and the file's alias under the new
		// name (DEPS=[g:y:1.0, g:w:3.0]: the reader found nothing before).
		{"T8b: renamed, the block's alias", with("  defaultLibrariesExtensionName = 'deps'\n  versionCatalogs {\n    deps {\n      library('ot', 'g', 'ot').version('9.0')\n    }\n  }\n", "deps.ot"), "app/build.gradle", []string{"g:ot:9.0/", "g:w:3.0/"}, nil},
		{"renamed, the file's alias", with("  defaultLibrariesExtensionName = 'deps'\n  versionCatalogs {\n    deps {\n      library('ot', 'g', 'ot').version('9.0')\n    }\n  }\n", "deps.kx"), "app/build.gradle", []string{"g:w:3.0/", "g:y:1.0/"}, nil},
	})
}

// G4-4. The settings DSL's plugins and Kotlin's lists: a catalogue that
// declares a plugin, or a bundle written with listOf, is read (T1, T1b, U5,
// U1: DEPS=[g:y:1.0, g:w:3.0]; 0.29.311 left the file unread). Where Gradle
// refuses the block, it is not read, or refused as Gradle refuses it.
func TestSettingsCataloguePluginsAndKotlinListsAreRead(t *testing.T) {
	groovy := func(block string) map[string]string {
		return map[string]string{
			"settings.gradle":  "rootProject.name = 'r'\ninclude 'app'\ndependencyResolutionManagement {\n  versionCatalogs {\n    deps {\n      library('kx', 'g', 'y').version('1.0')\n" + block + "    }\n  }\n}\n",
			"build.gradle":     "",
			"app/build.gradle": "plugins { id 'java' }\ndependencies {\n  implementation deps.kx\n  implementation 'g:w:3.0'\n}\n",
		}
	}
	kotlin := func(block string) map[string]string {
		return map[string]string{
			"settings.gradle.kts":  "rootProject.name = \"r\"\ninclude(\"app\")\ndependencyResolutionManagement {\n  versionCatalogs {\n    create(\"deps\") {\n      library(\"kx\", \"g\", \"y\").version(\"1.0\")\n      library(\"kk\", \"g\", \"k\").version(\"1.0\")\n" + block + "    }\n  }\n}\n",
			"build.gradle.kts":     "",
			"app/build.gradle.kts": "plugins { java }\ndependencies {\n  implementation(deps.kx)\n  implementation(\"g:w:3.0\")\n}\n",
		}
	}
	both := []string{"g:w:3.0/", "g:y:1.0/"}
	gR4Run(t, []gR4Case{
		{"T1: a plugin with a version", groovy("      plugin('kt', 'org.jetbrains.kotlin.jvm').version('1.9.0')\n"), "app/build.gradle", both, nil},
		{"T1b: a plugin with a version reference", groovy("      version('kt', '1.9.0')\n      plugin('kt', 'org.jetbrains.kotlin.jvm').versionRef('kt')\n"), "app/build.gradle", both, nil},
		{"U5: Kotlin, a plugin", kotlin("      plugin(\"kt\", \"org.jetbrains.kotlin.jvm\").version(\"1.9.0\")\n"), "app/build.gradle.kts", both, nil},
		{"U1: Kotlin, listOf", kotlin("      bundle(\"bb\", listOf(\"kx\", \"kk\"))\n"), "app/build.gradle.kts", both, nil},
		{"K2: Kotlin, mutableListOf", kotlin("      bundle(\"bb\", mutableListOf(\"kx\", \"kk\"))\n"), "app/build.gradle.kts", both, nil},
		{"K5: Kotlin, arrayListOf", kotlin("      bundle(\"bb\", arrayListOf(\"kx\"))\n"), "app/build.gradle.kts", both, nil},
		{"K4: Kotlin, an empty list", kotlin("      bundle(\"bb\", listOf())\n"), "app/build.gradle.kts", both, nil},
		{"G2: Groovy, an empty list", groovy("      bundle('bb', [])\n"), "app/build.gradle", both, nil},
		// Gradle refuses these. U1 of set4: "invalid bundle alias 'b'"; C3:
		// "invalid plugin alias 'k'".
		{"U1 (set4): a bundle alias Gradle refuses", kotlin("      bundle(\"b\", listOf(\"kx\", \"kk\"))\n"), "app/build.gradle.kts", nil, errGradleCatalogueRefused},
		{"C3: a plugin alias Gradle refuses", groovy("      plugin('k', 'org.x').version('1.0')\n"), "app/build.gradle", nil, errGradleCatalogueRefused},
		// C1: "version reference 'nope' doesn't exist"; C2: "alias builder
		// 'kt' was not finished"; C4: no withoutVersion() for a plugin;
		// K3, G1: a bundle member that is no library. Not read.
		{"C1: a plugin's reference to no version", groovy("      plugin('kt', 'org.x').versionRef('nope')\n"), "app/build.gradle", nil, errGradleCatalogueUnread},
		{"C2: a plugin with no version", groovy("      plugin('kt', 'org.x')\n"), "app/build.gradle", nil, errGradleCatalogueUnread},
		{"C4: a plugin withoutVersion", groovy("      plugin('kt', 'org.x').withoutVersion()\n"), "app/build.gradle", nil, errGradleCatalogueUnread},
		{"K3: Kotlin, a member that is no library", kotlin("      bundle(\"bb\", listOf(\"kx\", \"nope\"))\n"), "app/build.gradle.kts", nil, errGradleCatalogueUnread},
		{"G1: Groovy, a member that is no library", groovy("      bundle('bb', ['kx', 'nope'])\n"), "app/build.gradle", nil, errGradleCatalogueUnread},
		// C7: DEPS=[g:y:1.0, g:w:3.0]: a rich version the reader does not
		// read; the file is not read (as before).
		{"C7: a plugin's rich version", groovy("      plugin('kt', 'org.x').version { strictly '1.0' }\n"), "app/build.gradle", nil, errGradleCatalogueUnread},
	})
}

// G4-6. A typed declaration (Map libs = .., List<..> v = ..) declares a
// local, as def does (D6, M2, X3-X6, H1, H2: Gradle 9.9.1 gives the
// local's value; the catalogue's before, or no version).
func TestATypedDeclarationIsALocal(t *testing.T) {
	one := func(build string) map[string]string {
		return map[string]string{"settings.gradle": "rootProject.name = 'r'\n", "gradle/libs.versions.toml": gScopeTOML, "build.gradle": build}
	}
	dep := "dependencies {\n  implementation libs.kx\n}\n"
	z := []string{"g:z:2.0/"}
	gR4Run(t, []gR4Case{
		{"D6: in a dependencies block", one("plugins { id 'java' }\ndependencies {\n  Map libs = [kx: 'g:z:2.0']\n  implementation libs.kx\n}\n"), "build.gradle", z, nil},
		{"M2: at the top", one("plugins { id 'java' }\nMap libs = [kx: 'g:z:2.0']\n" + dep), "build.gradle", z, nil},
		{"X3: type arguments", one("plugins { id 'java' }\nMap<String, String> libs = [kx: 'g:z:2.0']\n" + dep), "build.gradle", z, nil},
		{"X4: Object", one("plugins { id 'java' }\nObject libs = [kx: 'g:z:2.0']\n" + dep), "build.gradle", z, nil},
		{"X5: after final", one("plugins { id 'java' }\nfinal Map libs = [kx: 'g:z:2.0']\n" + dep), "build.gradle", z, nil},
		{"X6: a qualified type", one("plugins { id 'java' }\njava.util.Map libs = [kx: 'g:z:2.0']\n" + dep), "build.gradle", z, nil},
		{"H1: in a block, then the catalogue after it", one("plugins { id 'java' }\nif (true) {\n  Map libs = [kx: 'g:z:2.0']\n  dependencies {\n    implementation libs.kx\n  }\n}\n" + dep), "build.gradle", []string{"g:y:1.0/", "g:z:2.0/"}, nil},
		{"H2: String and int", one("plugins { id 'java' }\nint n = 2\nString v = '2.0'\ndependencies {\n  implementation \"g:z:$v\"\n}\n"), "build.gradle", z, nil},
		// H3: DEPS=[g:w:3.0]: nested type arguments.
		{"H3: nested type arguments", one("plugins { id 'java' }\nList<Map<String, String>> libs = [[kx: 'g:z:2.0']]\ndependencies {\n  implementation 'g:w:3.0'\n}\n"), "build.gradle", []string{"g:w:3.0/"}, nil},
	})
}

// G4-5 (and the class G4-6 left: a local of the catalogue's name whose
// value is not read). A dependency written as a catalogue's entry the
// reader cannot resolve gave no row, in silence: through a receiver it
// does not know, or held by a value it does not read. The file is not
// read now. Each Gradle 9.9.1 answer is a row (A16, B37, B40, W37:
// DEPS=[g:y:1.0]; L5, F2: DEPS=[g:w:2.0]; B01, B03: DEPS=[g:y:2.0]).
func TestACatalogueEntryTheReaderCannotResolveLeavesTheFileUnread(t *testing.T) {
	unresolved := errGradleCatalogueUnresolved
	one := func(build string) map[string]string {
		return map[string]string{"settings.gradle": "rootProject.name = 'r'\n", "gradle/libs.versions.toml": gScopeTOML, "build.gradle": build}
	}
	gR4Run(t, []gR4Case{
		{"A16: p.afterEvaluate", gR3App("", "ext.libs = [kx: 'g:w:2.0']\nsubprojects { p ->\n  p.afterEvaluate {\n  apply plugin: 'java'\n  dependencies {\n    implementation p.libs.kx\n  }\n  }\n}\n", ""), "build.gradle", nil, unresolved},
		{"B37: p.plugins.withId", gR3App("", "ext.libs = [kx: 'g:y:2.0']\nsubprojects { p ->\n  p.plugins.withId('java') {\n  dependencies {\n    implementation p.libs.kx\n  }\n  }\n}\n", "plugins { id 'java' }\n"), "build.gradle", nil, unresolved},
		{"B40: gradle.afterProject { p -> }", gR3App("", "ext.libs = [kx: 'g:y:2.0']\ngradle.afterProject { p ->\n  if (p.path == ':app') {\n    p.dependencies {\n      implementation p.libs.kx\n    }\n  }\n}\n", "plugins { id 'java' }\n"), "build.gradle", nil, unresolved},
		{"L5: a typed closure parameter", one("plugins { id 'java' }\n[[kx: 'g:w:2.0']].each { Map libs ->\n  dependencies {\n    implementation libs.kx\n  }\n}\n"), "build.gradle", nil, unresolved},
		{"F2: the project's own property, in plugins.withId", gR3App("", "", "plugins { id 'java' }\next.libs = [kx: 'g:w:2.0']\nplugins.withId('java') {\n  dependencies {\n    implementation libs.kx\n  }\n}\n"), "app/build.gradle", nil, unresolved},
		{"B01: a for loop's variable", one("plugins { id 'java' }\nfor (libs in [[kx: 'g:y:2.0']]) {\n  dependencies {\n    implementation libs.kx\n  }\n}\n"), "build.gradle", nil, unresolved},
		{"B03: a closure's parameter", one("plugins { id 'java' }\n[[kx: 'g:y:2.0']].each { libs ->\n  dependencies {\n    implementation libs.kx\n  }\n}\n"), "build.gradle", nil, unresolved},
		{"KL6: a Kotlin lambda's parameter", map[string]string{
			"settings.gradle.kts": "rootProject.name = \"r\"\n", "gradle/libs.versions.toml": gScopeTOML,
			"build.gradle.kts": "plugins { java }\nlistOf(object { val kx = \"g:y:2.0\" }).forEach { libs ->\n  dependencies {\n    implementation(libs.kx)\n  }\n}\n",
		}, "build.gradle.kts", nil, unresolved},
		// A file that names no catalogue keeps its rows, and the
		// catalogue's own entries answer (controls).
		{"a closure's parameter of another name", one("plugins { id 'java' }\n[1].each { n ->\n  dependencies {\n    implementation libs.kx\n  }\n}\n"), "build.gradle", []string{"g:y:1.0/"}, nil},
	})
}

// A catalogue entry whose alias begins with another catalogue's name, read
// in a closure of another object, is its own catalogue's (a control of
// the G4-5 rule: the receiver is the catalogue, not an unknown object; K9:
// DEPS=[g:k:1.0]).
func TestAnEntryNamedLikeAnotherCatalogueIsItsCataloguesInAClosure(t *testing.T) {
	gR4Run(t, []gR4Case{{"K9: libs.kotlin.xy beside a kotlin catalogue", map[string]string{
		"settings.gradle":             "rootProject.name = 'r'\n",
		"gradle/libs.versions.toml":   "[libraries]\nkotlin-xy = \"g:k:1.0\"\n",
		"gradle/kotlin.versions.toml": "[libraries]\nxy = \"g:o:2.0\"\n",
		"build.gradle":                "plugins { id 'java' }\n[1].each {\n  dependencies {\n    implementation libs.kotlin.xy\n  }\n}\n",
	}, "build.gradle", []string{"g:k:1.0/"}, nil}})
}
