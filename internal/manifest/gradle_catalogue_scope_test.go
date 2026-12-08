// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// What answers for a name a catalogue also has, and where (whole-chunk
// review round 2, items G2-1, G2-2, G2-3, G2-4). Every expected list is
// what Gradle 9.9.1 printed, offline, for the same files (a task printing
// configurations.implementation.dependencies as group:name:version); where
// this reader cannot read what Gradle reads, the row has no version and
// says why.

// gScopeRows is every row the read of rel stores, as name:version/reason,
// sorted: two rows of one name are both seen.
func gScopeRows(t *testing.T, files map[string]string, rel string) []string {
	t.Helper()
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
	if d.Failure != nil {
		t.Fatalf("%s: failure %v", rel, d.Failure.Err)
	}
	var rows []string
	for _, x := range d.Deps {
		rows = append(rows, x.Name+":"+x.Version+"/"+x.VersionReason)
	}
	sort.Strings(rows)
	return rows
}

const gScopeTOML = "[versions]\nkotlin = \"1.0\"\n[libraries]\nkx = \"g:y:1.0\"\n"

// G2-1. Gradle looks a plain name up on the project: its own extra
// properties (gradle.properties among them), then its extensions (an
// imported catalogue is one), and only then what it inherits from its
// parent. An ancestor's extra property named as an imported catalogue does
// not answer; one named as a catalogue Gradle would not import (read by
// the reader's known difference) does, as nothing else holds that name.
func TestAnImportedCatalogueAnswersBeforeAnAncestorsProperty(t *testing.T) {
	app := "plugins { id 'java' }\ndependencies {\n  implementation libs.kx\n}\n"
	multi := func(root string) map[string]string {
		return map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\ninclude 'app'\n",
			"gradle/libs.versions.toml": gScopeTOML,
			"build.gradle":              root,
			"app/build.gradle":          app,
		}
	}
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  []string
	}{
		// A: DEPS=[g:y:1.0, g:x:1.0].
		{"A: the root's ext map, an entry and a version", map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\ninclude 'app'\n",
			"gradle/libs.versions.toml": gScopeTOML,
			"build.gradle":              "ext.libs = [versions: [kotlin: '2.0'], kx: 'g:y:2.0']\n",
			"app/build.gradle":          "plugins { id 'java' }\ndependencies {\n  implementation libs.kx\n  implementation \"g:x:${libs.versions.kotlin.get()}\"\n}\n",
		}, "app/build.gradle", []string{"g:x:1.0/", "g:y:1.0/"}},
		// A2: DEPS=[g:y:1.0].
		{"A2: the root's ext map", multi("ext.libs = [kx: 'g:y:2.0']\n"), "app/build.gradle", []string{"g:y:1.0/"}},
		// A3: DEPS=[g:y:2.0]. deps.versions.toml is not imported (the
		// settings do not name it): the root's property is all Gradle has.
		{"A3: a catalogue Gradle does not import", map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\ninclude 'app'\n",
			"gradle/deps.versions.toml": gScopeTOML,
			"build.gradle":              "ext.deps = [kx: 'g:y:2.0']\n",
			"app/build.gradle":          "plugins { id 'java' }\ndependencies {\n  implementation deps.kx\n}\n",
		}, "app/build.gradle", []string{"g:y:2.0/"}},
		// C, D: DEPS=[g:y:2.0]: the root gives the project its OWN extra
		// property.
		{"C: subprojects { ext }", multi("subprojects { ext.libs = [kx: 'g:y:2.0'] }\n"), "app/build.gradle", []string{"g:y:2.0/"}},
		{"D: allprojects { ext }", multi("allprojects { ext.libs = [kx: 'g:y:2.0'] }\n"), "app/build.gradle", []string{"g:y:2.0/"}},
		// E: DEPS=[g:y:2.0].
		{"E: buildscript { ext } of the project itself", map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": gScopeTOML,
			"build.gradle":              "buildscript { ext.libs = [kx: 'g:y:2.0'] }\nplugins { id 'java' }\ndependencies {\n  implementation libs.kx\n}\n",
		}, "build.gradle", []string{"g:y:2.0/"}},
		// J: DEPS=[g:y:1.0]: the property is set after the declaration.
		{"J: the project's ext, set after", map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": gScopeTOML,
			"build.gradle":              "plugins { id 'java' }\ndependencies {\n  implementation libs.kx\n}\next.libs = [kx: 'g:y:2.0']\n",
		}, "build.gradle", []string{"g:y:1.0/"}},
		// Q1: DEPS=[g:z:map(valueof(DependencyValueSource))]: in a
		// string, libs.kx is still the catalogue's (a provider's text), not
		// the root's entry; no version, and why.
		{"Q1: the root's map entry, read in a string", multi("ext.libs = [kx: '2.0']\n"), "app/build.gradle", nil},
		// A catalogue the settings create is an extension too.
		{"a catalogue the settings create, the root's ext map", map[string]string{
			"settings.gradle":  "rootProject.name = 'r'\ninclude 'app'\ndependencyResolutionManagement {\n  versionCatalogs {\n    deps {\n      from(files('cat/deps.toml'))\n    }\n  }\n}\n",
			"cat/deps.toml":    gScopeTOML,
			"build.gradle":     "ext.deps = [kx: 'g:y:2.0']\n",
			"app/build.gradle": "plugins { id 'java' }\ndependencies {\n  implementation deps.kx\n}\n",
		}, "app/build.gradle", []string{"g:y:1.0/"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			if c.want == nil {
				c.files["app/build.gradle"] = "plugins { id 'java' }\ndependencies {\n  implementation \"g:z:${libs.kx}\"\n}\n"
				c.want = []string{"g:z:/" + model.VersionReasonValueNotRead}
			}
			if got := gScopeRows(t, c.files, c.rel); strings.Join(got, " ") != strings.Join(c.want, " ") {
				t.Errorf("rows %v; want %v (Gradle 9.9.1)", got, c.want)
			}
		})
	}
}

// G2-2. In the Kotlin DSL a catalogue's accessor is a static extension
// property of the project: an extra property or a gradle.properties entry
// of the name never hides it; a Kotlin local does.
func TestAKotlinCatalogueAccessorIsHiddenOnlyByALocal(t *testing.T) {
	build := func(pre string) string {
		return "plugins { java }\n" + pre + "dependencies {\n  implementation(libs.kx)\n  implementation(\"g:x:${libs.versions.kotlin.get()}\")\n}\n"
	}
	for _, c := range []struct {
		name  string
		files map[string]string
		want  []string
	}{
		// F: DEPS=[g:y:1.0, g:x:1.0].
		{"F: a gradle.properties entry", map[string]string{
			"settings.gradle.kts": "rootProject.name = \"r\"\n", "gradle/libs.versions.toml": gScopeTOML,
			"gradle.properties": "libs=x\n", "build.gradle.kts": build(""),
		}, []string{"g:x:1.0/", "g:y:1.0/"}},
		// G: DEPS=[g:y:1.0, g:x:1.0].
		{"G: an extra property", map[string]string{
			"settings.gradle.kts": "rootProject.name = \"r\"\n", "gradle/libs.versions.toml": gScopeTOML,
			"build.gradle.kts": build("extra[\"libs\"] = mapOf(\"kx\" to \"g:y:2.0\")\n"),
		}, []string{"g:x:1.0/", "g:y:1.0/"}},
		{"an extra property of the root, in a subproject", map[string]string{
			"settings.gradle.kts": "rootProject.name = \"r\"\ninclude(\"app\")\n", "gradle/libs.versions.toml": gScopeTOML,
			"build.gradle.kts": "extra[\"libs\"] = \"x\"\n", "app/build.gradle.kts": build(""),
		}, []string{"g:x:1.0/", "g:y:1.0/"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			rel := "build.gradle.kts"
			if _, ok := c.files["app/build.gradle.kts"]; ok {
				rel = "app/build.gradle.kts"
			}
			if got := gScopeRows(t, c.files, rel); strings.Join(got, " ") != strings.Join(c.want, " ") {
				t.Errorf("rows %v; want %v (Gradle 9.9.1)", got, c.want)
			}
		})
	}
	// A Kotlin local named as the catalogue does hide it: the accessor
	// is not the catalogue's, and what the local holds is not read here.
	// Since round 4 (G4-5) the file is not read for that, rather than the
	// accessor naming nothing in silence (Gradle 9.9.1 does not compile
	// libs.kx on a String).
	files := map[string]string{
		"settings.gradle.kts": "rootProject.name = \"r\"\n", "gradle/libs.versions.toml": gScopeTOML,
		"build.gradle.kts": build("val libs = \"x\"\n"),
	}
	rows, err := gR3Read(t, files, "build.gradle.kts")
	for _, row := range rows {
		if strings.HasSuffix(row, ":1.0/") {
			t.Errorf("a Kotlin local named libs: row %s took the catalogue's version", row)
		}
	}
	if !errors.Is(err, errGradleCatalogueUnresolved) || len(rows) != 0 {
		t.Errorf("a Kotlin local named libs: rows %v, err %v; want none and %v", rows, err, errGradleCatalogueUnresolved)
	}
}

// G2-3. A local declared inside a block (an if's, a closure's) is not
// seen after the block: it does not hide the catalogue there. K1, K2:
// DEPS=[g:y:1.0]; the controls K3 (a method's parameter), K4 (a closure's
// parameter) and K5 (a local of a closure that runs after) too.
func TestALocalOfAnEarlierBlockDoesNotHideTheCatalogue(t *testing.T) {
	deps := "dependencies {\n  implementation libs.kx\n}\n"
	for _, c := range []struct{ name, before, after string }{
		{"K1: a tasks.register closure", "tasks.register('foo') { def libs = 'x' }\n", ""},
		{"K2: an if block", "if (true) { def libs = 'x' }\n", ""},
		{"an else block", "if (false) { } else { def libs = 'x' }\n", ""},
		{"a block nested in a block", "if (true) { if (true) { def libs = 'x' } }\n", ""},
		{"K3: a method's parameter", "def f(libs) { return libs }\n", ""},
		{"K4: a closure's parameter", "[1].each { libs -> println libs }\n", ""},
		{"K5: a local of afterEvaluate", "", "afterEvaluate { def libs = 1 }\n"},
	} {
		t.Run(c.name, func(t *testing.T) {
			files := map[string]string{
				"settings.gradle": "rootProject.name = 'r'\n", "gradle/libs.versions.toml": gScopeTOML,
				"build.gradle": "plugins { id 'java' }\n" + c.before + deps + c.after,
			}
			if got := gScopeRows(t, files, "build.gradle"); strings.Join(got, " ") != "g:y:1.0/" {
				t.Errorf("rows %v; want [g:y:1.0/] (Gradle 9.9.1)", got)
			}
		})
	}
	// A local of the block the declaration is in, or of one around it, is
	// seen: it hides the catalogue (the local holds a coordinate here).
	for _, c := range []struct{ name, build string }{
		{"the same block", "if (true) {\n  def libs = [kx: 'g:y:2.0']\n  dependencies {\n    implementation libs.kx\n  }\n}\n"},
		{"the script's, read in a block", "def libs = [kx: 'g:y:2.0']\nif (true) {\n  dependencies {\n    implementation libs.kx\n  }\n}\n"},
	} {
		t.Run(c.name, func(t *testing.T) {
			files := map[string]string{
				"settings.gradle": "rootProject.name = 'r'\n", "gradle/libs.versions.toml": gScopeTOML,
				"build.gradle": "plugins { id 'java' }\n" + c.build,
			}
			if got := gScopeRows(t, files, "build.gradle"); strings.Join(got, " ") != "g:y:2.0/" {
				t.Errorf("rows %v; want [g:y:2.0/]", got)
			}
		})
	}
	// A local of an earlier block does not answer for a name read later
	// either: the project's extra property of the name does. Gradle 9.9.1:
	// DEPS=[g:z:1.0].
	files := map[string]string{
		"settings.gradle": "rootProject.name = 'r'\n",
		"build.gradle":    "plugins { id 'java' }\next.w = '1.0'\nif (true) { def w = '2.0' }\ndependencies {\n  implementation \"g:z:$w\"\n}\n",
	}
	if got := gScopeRows(t, files, "build.gradle"); strings.Join(got, " ") != "g:z:1.0/" {
		t.Errorf("a block's own local leaked: rows %v; want [g:z:1.0/]", got)
	}
}

// G2-4. Two aliases Gradle normalizes alike do not fail its build: it
// keeps one of them, with a warning (DefaultVersionCatalogBuilder), by an
// order of its own and not the file's (round 3, G3-F1). Which one it kept
// is not this reader's to say. M1: DEPS=[g:a:1.0] and the bundle
// [g:a:1.0, g:o:4.0]; M2: DEPS=[g:b:1.0, g:a:1.0].
func TestCatalogueAliasClashesThatGradleAcceptsKeepTheirRows(t *testing.T) {
	t.Run("M1: one coordinate, two versions; a bundle that names it", func(t *testing.T) {
		files := map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": "[libraries]\nfoo-bar = \"g:a:1.0\"\nfoo_bar = \"g:a:2.0\"\nok = \"g:o:4.0\"\n[bundles]\nbb = [\"foo-bar\", \"ok\"]\n",
			"build.gradle":              "plugins { id 'java' }\ndependencies {\n  implementation libs.foo.bar\n}\nconfigurations { other }\ndependencies { other libs.bundles.bb }\n",
		}
		want := []string{"g:a:/" + model.VersionReasonValueNotRead, "g:a:/" + model.VersionReasonValueNotRead, "g:o:4.0/"}
		for i := 0; i < 20; i++ {
			if got := gScopeRows(t, files, "build.gradle"); strings.Join(got, " ") != strings.Join(want, " ") {
				t.Fatalf("read %d: rows %v; want %v", i, got, want)
			}
		}
	})
	t.Run("M2: two bundles with the same members in another order", func(t *testing.T) {
		files := map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": "[libraries]\nliba = \"g:a:1.0\"\nlibb = \"g:b:1.0\"\n[bundles]\nxx-yy = [\"liba\", \"libb\"]\nxx_yy = [\"libb\", \"liba\"]\n",
			"build.gradle":              "plugins { id 'java' }\ndependencies {\n  implementation libs.bundles.xx.yy\n}\n",
		}
		for i := 0; i < 20; i++ {
			if got := gScopeRows(t, files, "build.gradle"); strings.Join(got, " ") != "g:a:1.0/ g:b:1.0/" {
				t.Fatalf("read %d: rows %v; want [g:a:1.0/ g:b:1.0/]", i, got)
			}
		}
	})
	t.Run("one coordinate, one version written two ways", func(t *testing.T) {
		// P1: DEPS=[g:a:1.0].
		files := map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": "[libraries]\nfoo-bar = \"g:a:1.0\"\nfoo_bar = { module = \"g:a\", version = \"1.0\" }\n",
			"build.gradle":              "plugins { id 'java' }\ndependencies {\n  implementation libs.foo.bar\n}\n",
		}
		if got := gScopeRows(t, files, "build.gradle"); strings.Join(got, " ") != "g:a:1.0/" {
			t.Errorf("rows %v; want [g:a:1.0/]", got)
		}
	})
	t.Run("one coordinate, one of them with a version.ref", func(t *testing.T) {
		// Gradle 9.9.1 refuses this catalogue, the version agreeing or not
		// ("Undefined version reference in version catalog", whichever
		// alias comes first in the file: it drops foo_bar, which has the
		// ref). Where it drops the alias without the ref it builds it
		// (G3-F1: the V10 pin in gradle_scope_r3_test.go): no version, and
		// why, either way.
		for _, lib := range []string{
			"foo-bar = \"g:a:1.0\"\nfoo_bar = { module = \"g:a\", version.ref = \"vv\" }\n",
			"foo_bar = { module = \"g:a\", version.ref = \"vv\" }\nfoo-bar = \"g:a:1.0\"\n",
		} {
			files := map[string]string{
				"settings.gradle":           "rootProject.name = 'r'\n",
				"gradle/libs.versions.toml": "[versions]\nvv = \"1.0\"\n[libraries]\n" + lib,
				"build.gradle":              "plugins { id 'java' }\ndependencies {\n  implementation libs.foo.bar\n}\n",
			}
			if got := gScopeRows(t, files, "build.gradle"); strings.Join(got, " ") != "g:a:/"+model.VersionReasonValueNotRead {
				t.Errorf("rows %v; want [g:a:/%s]", got, model.VersionReasonValueNotRead)
			}
		}
	})
	t.Run("one coordinate, a version and none", func(t *testing.T) {
		// Which one Gradle kept is not known, so a platform's version is
		// not taken either: no version, and why.
		files := map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": "[libraries]\nfoo-bar = \"g:a:1.0\"\nfoo_bar = { module = \"g:a\" }\n",
			"build.gradle":              "plugins { id 'java' }\ndependencies {\n  implementation platform('t:shared:1')\n  implementation libs.foo.bar\n}\n",
			"shared/pom.xml":            r6Bom("shared", "g", "a", "3.0"),
		}
		got := r6Read(t, files, "build.gradle", nil)
		if d := got["g:a"]; d.Version != "" || d.VersionReason != model.VersionReasonValueNotRead {
			t.Errorf("g:a version %q reason %q; want no version, %s", d.Version, d.VersionReason, model.VersionReasonValueNotRead)
		}
	})
	t.Run("a bundle that names a library two coordinates clash on", func(t *testing.T) {
		// The clashed alias is a library Gradle has (one of the two): the
		// bundle is not refused, its other members keep their versions, and
		// the clashed one, whose coordinate is not known, gives no row.
		files := map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": "[libraries]\nfoo-bar = \"g:a:1.0\"\nfoo_bar = \"g:b:2.0\"\nok = \"g:o:4.0\"\n[bundles]\nbb = [\"foo-bar\", \"ok\"]\n",
			"build.gradle":              "plugins { id 'java' }\ndependencies {\n  implementation libs.bundles.bb\n}\n",
		}
		if got := gScopeRows(t, files, "build.gradle"); strings.Join(got, " ") != "g:o:4.0/" {
			t.Errorf("rows %v; want [g:o:4.0/]", got)
		}
	})
	t.Run("two bundles that name different libraries", func(t *testing.T) {
		// Unchanged: which one Gradle kept is not known; nothing is taken.
		files := map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": "[libraries]\nliba = \"g:a:1.0\"\nlibb = \"g:b:1.0\"\n[bundles]\nxx-yy = [\"liba\"]\nxx_yy = [\"libb\", \"liba\"]\n",
			"build.gradle":              "plugins { id 'java' }\ndependencies {\n  implementation libs.bundles.xx.yy\n}\n",
		}
		if got := gScopeRows(t, files, "build.gradle"); len(got) != 0 {
			t.Errorf("rows %v; want none", got)
		}
	})
}

// G2-5. A build file of no project whose stat is refused (a descriptor
// limit, a permission: not the resolver's own rule) was not read: that is
// not "declares nothing" (SR-5).
func TestABuildFileOfNoProjectWhoseStatIsRefusedIsUnread(t *testing.T) {
	small := "dependencies {\n  implementation 'g:x:1.0'\n}\n"
	for _, c := range []struct {
		name string
		err  error
	}{
		{"EMFILE", syscall.EMFILE},
		{"EACCES", syscall.EACCES},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{"settings.gradle": "rootProject.name = 'r'\n", "other/build.gradle": small})
			old := gradleStatHook
			t.Cleanup(func() { gradleStatHook = old })
			gradleStatHook = func(r *os.Root, name string) (os.FileInfo, error) {
				if filepath.Base(name) == "build.gradle" { // the only one: other/build.gradle
					return nil, &os.PathError{Op: "statat", Path: name, Err: c.err}
				}
				return r.Stat(name)
			}
			w := NewWalk(root, nil)
			defer w.Close()
			rows, err := w.gradle.declared(filepath.Join(root, "other", "build.gradle"))
			if !errors.Is(err, errGradleBuildPartUnread) || len(rows) != 0 {
				t.Errorf("rows %v, err %v; want no rows and %v", rows, err, errGradleBuildPartUnread)
			}
			if err != nil && !strings.Contains(err.Error(), "other/build.gradle") {
				t.Errorf("err %v does not name the file", err)
			}
		})
	}
	// The controls: not there, and a directory of the name, declare nothing.
	for _, c := range []struct {
		name  string
		files map[string]string
	}{
		{"not there", map[string]string{"settings.gradle": "rootProject.name = 'r'\n"}},
		{"a directory", map[string]string{"settings.gradle": "rootProject.name = 'r'\n", "other/build.gradle/x": "y"}},
	} {
		root := writeTree(t, c.files)
		w := NewWalk(root, nil)
		rows, err := w.gradle.declared(filepath.Join(root, "other", "build.gradle"))
		w.Close()
		if err != nil || len(rows) != 0 {
			t.Errorf("%s: rows %v, err %v; want none and no error", c.name, rows, err)
		}
	}

}
