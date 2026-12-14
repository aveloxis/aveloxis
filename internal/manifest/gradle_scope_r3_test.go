// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// What answers for a catalogue's name, and where a local is seen
// (whole-chunk review round 3, items G3-F1 to G3-F6). Every expected list
// is what Gradle 9.9.1 printed, offline, for the same files (a task
// printing configurations.implementation.dependencies as
// group:name:version); the case names are the review's probes. Where this
// reader cannot read what Gradle reads, the row has no version and says
// why, there is no row (no coordinate is known), or the build file is not
// read; never a value Gradle does not give.

// gR3Read is every row the read of rel stores, as name:version/reason,
// sorted, and the read's failure.
func gR3Read(t *testing.T, files map[string]string, rel string) ([]string, error) {
	t.Helper()
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
	var rows []string
	for _, x := range d.Deps {
		rows = append(rows, x.Name+":"+x.Version+"/"+x.VersionReason)
	}
	sort.Strings(rows)
	if d.Failure != nil {
		return rows, d.Failure.Err
	}
	return rows, nil
}

// gR3Case is one probe: its files, the file read, and the rows wanted
// (nil: the file is not read, errGradleCatalogueUnread).
type gR3Case struct {
	name  string
	files map[string]string
	rel   string
	want  []string
}

func gR3Run(t *testing.T, cases []gR3Case) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := gR3Read(t, c.files, c.rel)
			if c.want == nil {
				if !errors.Is(err, errGradleCatalogueUnread) || len(got) != 0 {
					t.Errorf("rows %v, err %v; want no rows and %v", got, err, errGradleCatalogueUnread)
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

// gR3App is a two-project build: the root's build file, the app's, and
// the default catalogue.
func gR3App(settings, root, app string) map[string]string {
	if settings == "" {
		settings = "rootProject.name = 'r'\ninclude 'app'\n"
	}
	return map[string]string{
		"settings.gradle":           settings,
		"gradle/libs.versions.toml": gScopeTOML,
		"build.gradle":              root,
		"app/build.gradle":          app,
	}
}

const gR3Deps = "plugins { id 'java' }\ndependencies {\n  implementation deps.kx\n}\n"

// G3-F1. Two library aliases of one coordinate that normalize alike, one
// with a version.ref: Gradle 9.9.1 keeps one of them by an order of its
// own (not the file's) and refuses the catalogue only when the alias it
// drops has the ref ("Undefined version reference"; X1, Y2); when the
// kept one has it, the build is read (V10, V10b, Y3, X2: DEPS=[g:a:1.0]).
// Which alias Gradle keeps is not modelled, so the row stays without a
// version, and says why. Unchanged behaviour, pinned: a reader that keeps
// the ref's version would be right here and wrong for X1 and Y2.
func TestCatalogueAliasesWithAVersionRefStayUnknownWhereGradleBuildsThem(t *testing.T) {
	one := func(lib string) map[string]string {
		return map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": "[versions]\nvv = \"1.0\"\n[libraries]\n" + lib,
			"build.gradle":              "plugins { id 'java' }\ndependencies {\n  implementation libs.foo.bar\n}\n",
		}
	}
	notRead := []string{"g:a:/" + model.VersionReasonValueNotRead}
	gR3Run(t, []gR3Case{
		{"V10: the ref first", one("foo-bar = { module = \"g:a\", version.ref = \"vv\" }\nfoo_bar = \"g:a:1.0\"\n"), "build.gradle", notRead},
		{"V10b: the ref second", one("foo_bar = \"g:a:1.0\"\nfoo-bar = { module = \"g:a\", version.ref = \"vv\" }\n"), "build.gradle", notRead},
		{"Y3: a ref table", one("foo-bar = { module = \"g:a\", version = { ref = \"vv\" } }\nfoo_bar = \"g:a:1.0\"\n"), "build.gradle", notRead},
		{"X2: three separators, versions that disagree", map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": "[versions]\nvv = \"1.0\"\n[libraries]\nab-cd_ef = \"g:a:2.0\"\nab_cd-ef = { module = \"g:a\", version.ref = \"vv\" }\n",
			"build.gradle":              "plugins { id 'java' }\ndependencies {\n  implementation libs.ab.cd.ef\n}\n",
		}, "build.gradle", notRead},
	})
}

// G3-F2. defaultLibrariesExtensionName renames the catalogue Gradle makes
// of gradle/libs.versions.toml: there is no libs extension then, and the
// catalogue is the named one.
func TestTheDefaultCatalogueTakesTheNameTheSettingsGiveIt(t *testing.T) {
	rename := "rootProject.name = 'r'\ninclude 'app'\ndependencyResolutionManagement {\n  defaultLibrariesExtensionName = 'deps'\n}\n"
	libsApp := "plugins { id 'java' }\ndependencies {\n  implementation libs.kx\n}\n"
	gR3Run(t, []gR3Case{
		// I9: DEPS=[g:y:2.0].
		{"I9: libs is no extension; the root's property answers", gR3App(rename, "ext.libs = [kx: 'g:y:2.0']\n", libsApp), "app/build.gradle", []string{"g:y:2.0/"}},
		// F2d, F2e: DEPS=[g:y:2.0].
		{"the setting written dotted", gR3App("rootProject.name = 'r'\ninclude 'app'\ndependencyResolutionManagement.defaultLibrariesExtensionName = 'deps'\n", "ext.libs = [kx: 'g:y:2.0']\n", libsApp), "app/build.gradle", []string{"g:y:2.0/"}},
		{"the setting written with set", gR3App("rootProject.name = 'r'\ninclude 'app'\ndependencyResolutionManagement {\n  defaultLibrariesExtensionName.set('deps')\n}\n", "ext.libs = [kx: 'g:y:2.0']\n", libsApp), "app/build.gradle", []string{"g:y:2.0/"}},
		// F2a: DEPS=[g:y:1.0]: deps is libs.versions.toml.
		{"the new name is the default catalogue", gR3App(rename, "", gR3Deps), "app/build.gradle", []string{"g:y:1.0/"}},
		// F2c: DEPS=[g:y:1.0].
		{"the Kotlin DSL", map[string]string{
			"settings.gradle.kts":       "rootProject.name = \"r\"\ninclude(\"app\")\ndependencyResolutionManagement {\n  defaultLibrariesExtensionName = \"deps\"\n}\n",
			"gradle/libs.versions.toml": gScopeTOML,
			"app/build.gradle.kts":      "plugins { java }\ndependencies {\n  implementation(deps.kx)\n}\n",
		}, "app/build.gradle.kts", []string{"g:y:1.0/"}},
		// F2b: DEPS=[g:y:1.0], not deps.versions.toml's 3.0: which the
		// reader holds under the name is not Gradle's, so a file that
		// names it is not read.
		{"a gradle/deps.versions.toml beside it", func() map[string]string {
			f := gR3App(rename, "", gR3Deps)
			f["gradle/deps.versions.toml"] = "[libraries]\nkx = \"g:y:3.0\"\n"
			return f
		}(), "app/build.gradle", nil},
		// Control (A2 of round 2): no setting, libs is imported.
		{"no setting", gR3App("", "ext.libs = [kx: 'g:y:2.0']\n", libsApp), "app/build.gradle", []string{"g:y:1.0/"}},
	})
}

// G3-F3. A catalogue is an extension of a project from its evaluation on
// (Gradle 9.9.1 registers it then): a name read through the project
// (project., it., a block's parameter) is looked up as a plain name is,
// the project's own properties first, then the catalogue; on a project not
// yet evaluated (a block the root runs on a child) the child has no such
// extension, and what it inherits answers, the evaluated ancestor's own
// properties before its catalogue.
func TestACatalogueReadThroughTheProjectHasTheScopeOfAPlainName(t *testing.T) {
	app := func(expr string) string {
		return "plugins { id 'java' }\ndependencies {\n  implementation " + expr + "\n}\n"
	}
	sub := func(block string) string {
		return "ext.libs = [kx: 'g:y:2.0']\n" + block
	}
	gR3Run(t, []gR3Case{
		// E1: DEPS=[g:y:1.0].
		{"E1: project.libs, the root's ext map", gR3App("", "ext.libs = [kx: 'g:y:2.0']\n", app("project.libs.kx")), "app/build.gradle", []string{"g:y:1.0/"}},
		// F3a: DEPS=[g:y:1.0] (no row before).
		{"project.libs alone", gR3App("", "", app("project.libs.kx")), "app/build.gradle", []string{"g:y:1.0/"}},
		// E3: DEPS=[g:x:1.0] (no version before): a catalogue version
		// read through the project.
		{"E3: project.libs.versions, the root's ext map", gR3App("", "ext.libs = [versions: [kotlin: '2.0']]\n", app("\"g:x:${project.libs.versions.kotlin.get()}\"")), "app/build.gradle", []string{"g:x:1.0/"}},
		// F3f: DEPS=[g:y:1.0]: a local is not the project's.
		{"project.libs beside a local", gR3App("", "ext.libs = [kx: 'g:y:2.0']\n", "plugins { id 'java' }\ndef libs = [kx: 'g:y:3.0']\ndependencies {\n  implementation project.libs.kx\n}\n"), "app/build.gradle", []string{"g:y:1.0/"}},
		// F3e: DEPS=[g:y:3.0]: the project's own property first.
		{"project.libs, the project's own ext map", gR3App("", "ext.libs = [kx: 'g:y:2.0']\n", "plugins { id 'java' }\next.libs = [kx: 'g:y:3.0']\ndependencies {\n  implementation project.libs.kx\n}\n"), "app/build.gradle", []string{"g:y:3.0/"}},
		// F3b: DEPS=[g:y:2.0]: the root's own property.
		{"rootProject.libs", gR3App("", "ext.libs = [kx: 'g:y:2.0']\n", app("rootProject.libs.kx")), "app/build.gradle", []string{"g:y:2.0/"}},
		// F3h, F3i, F3j, F3k: DEPS=[g:y:2.0]: the root runs the block on
		// the app before the app is evaluated.
		{"a parameter, in a subprojects block", gR3App("", sub("subprojects { p ->\n  apply plugin: 'java'\n  dependencies {\n    implementation p.libs.kx\n  }\n}\n"), ""), "build.gradle", []string{"g:y:2.0/"}},
		{"a parameter, in a project block", gR3App("", sub("project(':app') { p ->\n  apply plugin: 'java'\n  dependencies {\n    implementation p.libs.kx\n  }\n}\n"), ""), "build.gradle", []string{"g:y:2.0/"}},
		{"project., in a project block", gR3App("", sub("project(':app') {\n  apply plugin: 'java'\n  dependencies {\n    implementation project.libs.kx\n  }\n}\n"), ""), "build.gradle", []string{"g:y:2.0/"}},
		{"a plain name, in a project block", gR3App("", sub("project(':app') {\n  apply plugin: 'java'\n  dependencies {\n    implementation libs.kx\n  }\n}\n"), ""), "build.gradle", []string{"g:y:2.0/"}},
	})
}

// G3-F4. A def, val or var inside dependencies { }, repositories { } or a
// management block declares a local of that block (the Android idiom).
func TestALocalDeclaredInADependenciesBlockIsThatBlocks(t *testing.T) {
	one := func(build string) map[string]string {
		return map[string]string{"settings.gradle": "rootProject.name = 'r'\n", "gradle/libs.versions.toml": gScopeTOML, "build.gradle": build}
	}
	gR3Run(t, []gR3Case{
		// B28: DEPS=[g:z:2.0].
		{"B28: the local alone", one("plugins { id 'java' }\ndependencies {\n  def v = '2.0'\n  implementation \"g:z:$v\"\n}\n"), "build.gradle", []string{"g:z:2.0/"}},
		// B27: DEPS=[g:z:2.0].
		{"B27: beside the project's property", one("plugins { id 'java' }\next.v = '1.0'\ndependencies {\n  def v = '2.0'\n  implementation \"g:z:$v\"\n}\n"), "build.gradle", []string{"g:z:2.0/"}},
		// B13: DEPS=[g:z:2.0, g:y:1.0].
		{"B13: hides the catalogue in its block only", one("plugins { id 'java' }\ndependencies {\n  def libs = [kx: 'g:z:2.0']\n  implementation libs.kx\n}\ndependencies {\n  implementation libs.kx\n}\n"), "build.gradle", []string{"g:y:1.0/", "g:z:2.0/"}},
		{"Kotlin: a val", map[string]string{
			"settings.gradle.kts": "rootProject.name = \"r\"\n",
			"build.gradle.kts":    "plugins { java }\ndependencies {\n  val v = \"2.0\"\n  implementation(\"g:z:$v\")\n}\n",
		}, "build.gradle.kts", []string{"g:z:2.0/"}},
		{"a repositories block", one("plugins { id 'java' }\next.v = '1.0'\nrepositories {\n  def v = '2.0'\n}\ndependencies {\n  implementation \"g:z:$v\"\n}\n"), "build.gradle", []string{"g:z:1.0/"}},
	})
}

// G3-F6. A loop's variable and a closure's parameter are locals of the
// loop's or the closure's block; a closure Gradle runs later
// (afterEvaluate) sees the locals declared before it, not after.
func TestLoopVariablesAndClosureParametersAreLocals(t *testing.T) {
	one := func(build string) map[string]string {
		return map[string]string{"settings.gradle": "rootProject.name = 'r'\n", "gradle/libs.versions.toml": gScopeTOML, "build.gradle": build}
	}
	gR3Run(t, []gR3Case{
		// B01, B03, KL6 (DEPS=[g:y:2.0]: the element is not known to the
		// reader, so no coordinate is; never the catalogue's): the file is
		// not read since round 4 (G4-5; no row, in silence, before):
		// TestACatalogueEntryTheReaderCannotResolveLeavesTheFileUnread.
		{"a version from a loop's variable", one("plugins { id 'java' }\nfor (String v in ['2.0']) {\n  dependencies {\n    implementation \"g:z:$v\"\n  }\n}\n"), "build.gradle", []string{"g:z:/" + model.VersionReasonValueNotRead}},
		// C1, C2, C3: DEPS=[g:y:1.0]: in a closure of another object, a
		// parameter of another name hides nothing.
		{"a closure of another object", one("plugins { id 'java' }\nproject.with {\n  dependencies {\n    implementation libs.kx\n  }\n}\n"), "build.gradle", []string{"g:y:1.0/"}},
		{"a closure with no parameter", one("plugins { id 'java' }\n[1].each {\n  dependencies {\n    implementation libs.kx\n  }\n}\n"), "build.gradle", []string{"g:y:1.0/"}},
		{"a parameter of another name", one("plugins { id 'java' }\n[1].each { n ->\n  dependencies {\n    implementation libs.kx\n  }\n}\n"), "build.gradle", []string{"g:y:1.0/"}},
		{"a Kotlin block of another object", map[string]string{
			"settings.gradle.kts": "rootProject.name = \"r\"\n", "gradle/libs.versions.toml": gScopeTOML,
			"build.gradle.kts": "plugins { java }\nkotlin {\n  sourceSets {\n    commonMain {\n      dependencies {\n        implementation(libs.kx)\n      }\n    }\n  }\n}\n",
		}, "build.gradle.kts", []string{"g:y:1.0/"}},
		// The parameter is the closure's: after it, the catalogue answers
		// (K4 of round 2).
		{"after the closure", one("plugins { id 'java' }\n[[kx: 'g:y:2.0']].each { libs -> println libs }\ndependencies {\n  implementation libs.kx\n}\n"), "build.gradle", []string{"g:y:1.0/"}},
		// B25, B26: DEPS=[g:y:1.0].
		{"B25: a local declared after an afterEvaluate", one("plugins { id 'java' }\nafterEvaluate {\n  dependencies {\n    implementation libs.kx\n  }\n}\ndef libs = [kx: 'g:y:2.0']\n"), "build.gradle", []string{"g:y:1.0/"}},
		{"B26: the same, in a block", one("plugins { id 'java' }\nif (true) {\n  def a = 1\n  afterEvaluate {\n    dependencies {\n      implementation libs.kx\n    }\n  }\n  def libs = [kx: 'g:y:2.0']\n}\n"), "build.gradle", []string{"g:y:1.0/"}},
		// Control: a local declared before the afterEvaluate is seen in it.
		{"a local declared before an afterEvaluate", one("plugins { id 'java' }\ndef libs = [kx: 'g:z:2.0']\nafterEvaluate {\n  dependencies {\n    implementation libs.kx\n  }\n}\n"), "build.gradle", []string{"g:z:2.0/"}},
	})
}

// G3-F5. The settings DSL a catalogue is created with: the dotted forms
// and a call without parentheses. A catalogue the settings create that
// the reader cannot read leaves every build file that names it unread
// (SR-5): never an ancestor's property in its place, never a silent drop.
func TestEveryFormOfASettingsCatalogueIsReadOrSaid(t *testing.T) {
	ext := "ext.deps = [kx: 'g:y:2.0']\n"
	toml := map[string]string{"cat/deps.toml": gScopeTOML}
	with := func(settings, root string, extra map[string]string) map[string]string {
		f := map[string]string{
			"settings.gradle":  "rootProject.name = 'r'\ninclude 'app'\n" + settings,
			"build.gradle":     root,
			"app/build.gradle": gR3Deps,
		}
		for k, v := range extra {
			f[k] = v
		}
		return f
	}
	gR3Run(t, []gR3Case{
		// I6, I7, I7b, I11, F5d: DEPS=[g:y:1.0].
		{"I6: dependencyResolutionManagement.versionCatalogs.create", with("dependencyResolutionManagement.versionCatalogs.create('deps') {\n  from(files('cat/deps.toml'))\n}\n", ext, toml), "app/build.gradle", []string{"g:y:1.0/"}},
		{"I7: from files without parentheses", with("dependencyResolutionManagement {\n  versionCatalogs {\n    deps {\n      from files('cat/deps.toml')\n    }\n  }\n}\n", ext, toml), "app/build.gradle", []string{"g:y:1.0/"}},
		{"I7b: the same, no property", with("dependencyResolutionManagement {\n  versionCatalogs {\n    deps {\n      from files('cat/deps.toml')\n    }\n  }\n}\n", "", toml), "app/build.gradle", []string{"g:y:1.0/"}},
		{"I11: versionCatalogs.create", with("dependencyResolutionManagement {\n  versionCatalogs.create('deps') {\n    from(files('cat/deps.toml'))\n  }\n}\n", ext, toml), "app/build.gradle", []string{"g:y:1.0/"}},
		{"dependencyResolutionManagement.versionCatalogs { }", with("dependencyResolutionManagement.versionCatalogs {\n  deps {\n    from files('cat/deps.toml')\n  }\n}\n", ext, toml), "app/build.gradle", []string{"g:y:1.0/"}},
		// F5c: DEPS=[g:y:1.0].
		{"version and library without parentheses", with("dependencyResolutionManagement {\n  versionCatalogs {\n    deps {\n      version 'vv', '1.0'\n      library 'kx', 'g:y:1.0'\n    }\n  }\n}\n", ext, nil), "app/build.gradle", []string{"g:y:1.0/"}},
		// F5b: DEPS=[g:y:1.0]; the reader does not read a rich version:
		// the file is not read (it gave the root's 2.0).
		{"a catalogue the reader cannot read", with("dependencyResolutionManagement {\n  versionCatalogs {\n    deps {\n      library('kx', 'g', 'y').version { strictly '1.0' }\n    }\n  }\n}\n", ext, nil), "app/build.gradle", nil},
		{"the same, no property", with("dependencyResolutionManagement {\n  versionCatalogs {\n    deps {\n      library('kx', 'g', 'y').version { strictly '1.0' }\n    }\n  }\n}\n", "", nil), "app/build.gradle", nil},
		// A file that does not name it is read.
		{"a file that does not name it", map[string]string{
			"settings.gradle":  "rootProject.name = 'r'\ninclude 'app'\ndependencyResolutionManagement {\n  versionCatalogs {\n    deps {\n      library('kx', 'g', 'y').version { strictly '1.0' }\n    }\n  }\n}\n",
			"build.gradle":     "",
			"app/build.gradle": "plugins { id 'java' }\ndependencies {\n  implementation 'g:w:3.0'\n}\n",
		}, "app/build.gradle", []string{"g:w:3.0/"}},
		// A local of the name hides it: the file is read.
		{"a local of the name", with("dependencyResolutionManagement {\n  versionCatalogs {\n    deps {\n      library('kx', 'g', 'y').version { strictly '1.0' }\n    }\n  }\n}\n", "", map[string]string{
			"app/build.gradle": "plugins { id 'java' }\ndef deps = [kx: 'g:y:4.0']\ndependencies {\n  implementation deps.kx\n}\n",
		}), "app/build.gradle", []string{"g:y:4.0/"}},
	})
}
