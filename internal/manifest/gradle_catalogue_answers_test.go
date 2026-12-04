// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// What a version catalogue answers, and what answers before it (whole-chunk
// review round 1, items G-F1, G-F2, G-F4, G-F5). Each expected value is
// Gradle 9.9.1's, run offline on the same files (a task printing
// configurations.implementation.dependencies, or the catalogue's own
// accessors); where this reader cannot read what Gradle reads, the row has
// no version and says why.

// gCatWant is one expected row: its version, and why it has none.
type gCatWant struct{ version, reason string }

func gCatCheck(t *testing.T, label string, got map[string]model.LibyearDep, want map[string]gCatWant) {
	t.Helper()
	for name, w := range want {
		d, ok := got[name]
		if !ok {
			t.Errorf("%s: %s was not declared; want version %q reason %q (got %v)", label, name, w.version, w.reason, gCatRows(got))
			continue
		}
		if d.Version != w.version || d.VersionReason != w.reason {
			t.Errorf("%s: %s version %q reason %q; want version %q reason %q", label, name, d.Version, d.VersionReason, w.version, w.reason)
		}
	}
	for name := range got {
		if _, ok := want[name]; !ok {
			t.Errorf("%s: %s declared; want only %v", label, name, want)
		}
	}
}

func gCatRows(got map[string]model.LibyearDep) string {
	var parts []string
	for n, d := range got {
		parts = append(parts, fmt.Sprintf("%s@%q/%q", n, d.Version, d.VersionReason))
	}
	return strings.Join(parts, " ")
}

// G-F1. Gradle looks a name up among the project's own extra properties
// (and its locals before them) before its extensions, and a catalogue is an
// extension: a property of the project named as a catalogue is answered by
// the property, imported catalogue or not. Gradle: DEPS=[g:x:2.0, g:y:2.0]
// for the first two builds. What the project inherits from its parent
// comes after its extensions (round 2, G2-1): an ancestor's property hides
// only a catalogue Gradle does not import. The reader does not
// read a map nested in a map, so g:x has no version and says why; it is not
// the catalogue's 1.0.
func TestAnExtraPropertyNamedAsACatalogueAnswersBeforeIt(t *testing.T) {
	toml := "[versions]\nkotlin = \"1.0\"\n[libraries]\nkx = \"g:y:1.0\"\n"
	for _, c := range []struct {
		name, catalogue, build string
		want                   map[string]gCatWant
	}{
		{"an ext map named as an imported catalogue", "libs",
			"plugins { id 'java' }\next.libs = [versions: [kotlin: '2.0'], kx: 'g:y:2.0']\ndependencies {\n  implementation \"g:x:${libs.versions.kotlin.get()}\"\n  implementation libs.kx\n}\n",
			map[string]gCatWant{"g:x": {"", model.VersionReasonValueNotRead}, "g:y": {"2.0", ""}}},
		{"an ext map named as a catalogue the settings do not import", "deps",
			"plugins { id 'java' }\next.deps = [versions: [kotlin: '2.0'], kx: 'g:y:2.0']\ndependencies {\n  implementation \"g:x:${deps.versions.kotlin.get()}\"\n  implementation deps.kx\n}\n",
			map[string]gCatWant{"g:x": {"", model.VersionReasonValueNotRead}, "g:y": {"2.0", ""}}},
		{"an ext block", "deps",
			"ext { deps = [kx: 'g:y:2.0'] }\ndependencies {\n  implementation deps.kx\n}\n",
			map[string]gCatWant{"g:y": {"2.0", ""}}},
		{"a local of the script", "libs",
			"plugins { id 'java' }\ndef libs = [kx: 'g:y:2.0']\ndependencies {\n  implementation libs.kx\n}\n",
			map[string]gCatWant{"g:y": {"2.0", ""}}},
		{"a property of gradle.properties", "libs",
			"plugins { id 'java' }\ndependencies {\n  implementation \"g:x:${libs.versions.kotlin.get()}\"\n}\n",
			map[string]gCatWant{"g:x": {"", model.VersionReasonValueNotRead}}},
		// Gradle 9.9.1: DEPS=[g:y:1.0] (round 2, A2): the imported
		// catalogue, an extension of the project, comes before what the
		// project inherits.
		{"an ext map of the root, inherited", "libs", "",
			map[string]gCatWant{"g:y": {"1.0", ""}}},
		// Gradle 9.9.1: DEPS=[g:y:2.0] (round 2, A3): deps.versions.toml
		// is not imported, and the inherited property is all there is.
		{"an ext map of the root, inherited, named as a catalogue not imported", "deps", "",
			map[string]gCatWant{"g:y": {"2.0", ""}}},
		// A project that code the reader does not run may have given any
		// name (a metaclass write): the name is not KNOWN to be held, and
		// the catalogue's accessor answers, as before this change (a
		// catalogue version there was not known before it either).
		{"a project any name of which may be set", "libs",
			"plugins { id 'java' }\nproject.metaClass.foo = 'x'\ndependencies {\n  implementation \"g:x:${libs.versions.kotlin.get()}\"\n  implementation libs.kx\n}\n",
			map[string]gCatWant{"g:x": {"", model.VersionReasonValueNotRead}, "g:y": {"1.0", ""}}},
		// Nothing of the project named so: the catalogue answers.
		{"no property of the name", "libs",
			"plugins { id 'java' }\ndependencies {\n  implementation \"g:x:${libs.versions.kotlin.get()}\"\n  implementation libs.kx\n}\n",
			map[string]gCatWant{"g:x": {"1.0", ""}, "g:y": {"1.0", ""}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			files := map[string]string{
				"settings.gradle":                          "rootProject.name = 'r'\n",
				"gradle/" + c.catalogue + ".versions.toml": toml,
				"build.gradle":                             c.build,
			}
			rel := "build.gradle"
			switch c.name {
			case "a property of gradle.properties":
				files["gradle.properties"] = "libs=x\n"
			case "an ext map of the root, inherited", "an ext map of the root, inherited, named as a catalogue not imported":
				files["settings.gradle"] = "rootProject.name = 'r'\ninclude 'app'\n"
				files["build.gradle"] = "ext." + c.catalogue + " = [kx: 'g:y:2.0']\n"
				files["app/build.gradle"] = "plugins { id 'java' }\ndependencies {\n  implementation " + c.catalogue + ".kx\n}\n"
				rel = "app/build.gradle"
			}
			gCatCheck(t, c.name, r6Read(t, files, rel, nil), c.want)
		})
	}
}

// G-F2. A library's version.ref and a bundle's members name their version
// and libraries by the alias as Gradle normalizes it ('-', '_' and '.' are
// one separator). Gradle: LIB=g:x:1.5 BUNDLE=[g:y:3.0] for the first. A
// reference to nothing, or a bundle member that is no library, fails
// Gradle's build (InvalidUserDataException,
// "Undefined version reference", "declares a dependency on non-existent
// alias"): no version, and why.
func TestCatalogueReferencesAreMatchedByTheirNormalizedAlias(t *testing.T) {
	settings := "rootProject.name = 'r'\n"
	for _, c := range []struct {
		name, toml, build string
		extra             map[string]string
		want              map[string]gCatWant
	}{
		{"version.ref and a bundle member, written with another separator",
			"[versions]\nfoo-ver = \"1.5\"\n[libraries]\nxx-lib = { module = \"g:x\", version.ref = \"foo_ver\" }\nyy-lib = \"g:y:3.0\"\n[bundles]\nbb = [\"yy_lib\"]\n",
			"dependencies {\n  implementation libs.xx.lib\n  implementation libs.bundles.bb\n}\n", nil,
			map[string]gCatWant{"g:x": {"1.5", ""}, "g:y": {"3.0", ""}}},
		{"version.ref beside a platform that manages the library",
			"[versions]\nfoo-ver = \"1.5\"\n[libraries]\nxx-lib = { module = \"g:x\", version.ref = \"foo_ver\" }\n",
			"dependencies {\n  implementation platform('t:shared:1')\n  implementation libs.xx.lib\n}\n",
			map[string]string{"shared/pom.xml": r6Bom("shared", "g", "x", "1.0")},
			map[string]gCatWant{"t:shared": {"1", ""}, "g:x": {"1.5", ""}}},
		{"a version.ref to no version",
			"[versions]\nfoo-ver = \"1.5\"\n[libraries]\nxx-lib = { module = \"g:x\", version.ref = \"nope\" }\n",
			"dependencies {\n  implementation libs.xx.lib\n}\n", nil,
			map[string]gCatWant{"g:x": {"", model.VersionReasonValueNotRead}}},
		{"a version.ref to no version, beside a platform that manages the library",
			"[libraries]\nxx-lib = { module = \"g:x\", version.ref = \"nope\" }\n",
			"dependencies {\n  implementation platform('t:shared:1')\n  implementation libs.xx.lib\n}\n",
			map[string]string{"shared/pom.xml": r6Bom("shared", "g", "x", "1.0")},
			map[string]gCatWant{"t:shared": {"1", ""}, "g:x": {"", model.VersionReasonValueNotRead}}},
		{"a bundle with a member that is no library",
			"[libraries]\nyy-lib = \"g:y:3.0\"\n[bundles]\nbb = [\"yy_lib\", \"zz\"]\n",
			"dependencies {\n  implementation libs.bundles.bb\n  implementation libs.yy.lib\n}\n", nil,
			map[string]gCatWant{"g:y": {"", model.VersionReasonValueNotRead}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			files := map[string]string{"settings.gradle": settings, "gradle/libs.versions.toml": c.toml, "build.gradle": c.build}
			for k, v := range c.extra {
				files[k] = v
			}
			got := r6Read(t, files, "build.gradle", nil)
			if c.name == "a bundle with a member that is no library" {
				// The bundle's row for g:y has no version; the library's
				// own accessor declares it again, at 3.0. One name, two
				// rows: read them apart.
				root := writeTree(t, files)
				d := NewWalk(root, nil).Read(filepath.Join(root, "build.gradle"), Options{})
				var seen []string
				for _, x := range d.Deps {
					seen = append(seen, x.Name+"@"+x.Version+"/"+x.VersionReason)
				}
				want := []string{"g:y@/" + model.VersionReasonValueNotRead, "g:y@3.0/"}
				if strings.Join(seen, " ") != strings.Join(want, " ") {
					t.Errorf("rows %v; want %v", seen, want)
				}
				return
			}
			gCatCheck(t, c.name, got, c.want)
		})
	}
}

// G-F2. What a bundle Gradle refuses names has no version, and a platform
// that manages it does not give it one: a version beside the reason would
// say two things.
func TestARefusedBundleTakesNoVersionFromAPlatform(t *testing.T) {
	for _, c := range []struct {
		name, bundle string
		want         gCatWant
	}{
		{"every member a library", `["jd"]`, gCatWant{"2.15.3", ""}},
		{"a member that is no library", `["jd", "zz"]`, gCatWant{"", model.VersionReasonValueNotRead}},
	} {
		files := map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": "[libraries]\njd = { module = \"com.fasterxml.jackson.core:jackson-databind\" }\n[bundles]\nbb = " + c.bundle + "\n",
			"build.gradle":              "dependencies {\n  implementation platform('org.springframework.boot:spring-boot-dependencies:3.2.0')\n  implementation libs.bundles.bb\n}\n",
		}
		_, by, _ := gradlePlatformDeps(t, bootPoms(), files, "build.gradle")
		if d := by["com.fasterxml.jackson.core:jackson-databind"]; d.Version != c.want.version || d.VersionReason != c.want.reason {
			t.Errorf("%s: version %q reason %q; want %q %q", c.name, d.Version, d.VersionReason, c.want.version, c.want.reason)
		}
	}
}

// G-F4. Two aliases that Gradle normalizes alike are one accessor, and
// which one it keeps is not this reader's to say (Gradle 9.9.1 printed
// LIB=g:a:1.0 VER=2.0 for the first pair below, with a warning): the
// accessor is left unknown, the same on every read, and so is a pair of
// bundles that normalize alike and name different libraries (two
// libraries of ONE coordinate keep their row: round 2, G2-4, in
// gradle_catalogue_scope_test.go). Two aliases that agree are one accessor
// with their one value, and what is stored as written is the first alias's
// as written (by its spelling), not the map's pick; two libraries one of
// which has a version.ref are a catalogue Gradle 9.9.1 refuses ("Undefined
// version reference in version catalog", round 2), so g:r has no version.
func TestCatalogueAliasesThatNormalizeAlikeAreLeftUnknown(t *testing.T) {
	files := map[string]string{
		"settings.gradle": "rootProject.name = 'r'\n",
		"gradle/libs.versions.toml": "[versions]\nfoo-ver = \"1.0\"\nfoo_ver = \"2.0\"\nsame-v = \"3.0\"\nsame_v = \"3.0\"\nv-x = \"6.0\"\n" +
			"[libraries]\nfoo-bar = \"g:a:1.0\"\nfoo_bar = \"g:b:2.0\"\nok-lib = \"g:o:4.0\"\nok_lib = \"g:o:4.0\"\n" +
			"ref-a = { module = \"g:r\", version.ref = \"v_x\" }\nref_a = { module = \"g:r\", version.ref = \"v-x\" }\n" +
			"p-lib = \"g:p:5.0\"\nq-lib = \"g:q:7.0\"\nu-lib = \"g:u:8.0\"\n" +
			"[bundles]\nbb = [\"foo-bar\"]\nbx-a = [\"q-lib\"]\nbx_a = [\"u-lib\"]\nby-a = [\"p-lib\"]\nby_a = [\"p_lib\"]\n",
		"build.gradle": "dependencies {\n  implementation libs.foo.bar\n  implementation \"g:c:${libs.versions.foo.ver.get()}\"\n  implementation \"g:s:${libs.versions.same.v.get()}\"\n" +
			"  implementation libs.ok.lib\n  implementation libs.ref.a\n  implementation libs.bundles.bx.a\n  implementation libs.bundles.by.a\n}\n",
	}
	want := map[string]gCatWant{
		"g:c": {"", model.VersionReasonValueNotRead},
		"g:s": {"3.0", ""},
		"g:o": {"4.0", ""},
		"g:r": {"", model.VersionReasonValueNotRead},
		"g:p": {"5.0", ""},
	}
	// Forty reads: the reader's maps are walked in a different order each
	// time, and the answer may not depend on it.
	for i := 0; i < 40; i++ {
		got := r6Read(t, files, "build.gradle", nil)
		gCatCheck(t, fmt.Sprintf("read %d", i), got, want)
		if r := got["g:r"].Requirement; r != "g:r:${libs.versions.v_x}" {
			t.Errorf("read %d: g:r stored as written %q; want ref-a's, g:r:${libs.versions.v_x}", i, r)
		}
		if t.Failed() {
			return
		}
	}
}

// G-F5. A catalogue version is a provider: in a string it is the provider's
// text ("provider(?)"), and only .get() is the version. Gradle:
// DEPS=[g:x:provider(?), g:y:1.0] for the first build.
func TestACatalogueVersionWithoutGetIsNotTheVersion(t *testing.T) {
	for _, c := range []struct {
		file, build string
		withGet     gCatWant
	}{
		{"build.gradle", "plugins { id 'java' }\ndependencies {\n  implementation \"g:x:${libs.versions.kotlin}\"\n  implementation \"g:y:${libs.versions.kotlin.get()}\"\n}\n",
			gCatWant{"1.0", ""}},
		{"build.gradle.kts", "plugins { java }\ndependencies {\n  implementation(\"g:x:${libs.versions.kotlin}\")\n  implementation(\"g:y:${libs.versions.kotlin.get()}\")\n}\n",
			gCatWant{"1.0", ""}},
		// The map's version: the provider is not a version either. A call
		// in a map's value (.get() there) is not evaluated by this reader,
		// before this change and after: no version, and why (Gradle: 1.0).
		{"build.gradle", "plugins { id 'java' }\ndependencies {\n  implementation group: 'g', name: 'x', version: libs.versions.kotlin\n  implementation group: 'g', name: 'y', version: libs.versions.kotlin.get()\n}\n",
			gCatWant{"", model.VersionReasonValueNotRead}},
	} {
		files := map[string]string{
			"settings.gradle":           "rootProject.name = 'r'\n",
			"gradle/libs.versions.toml": "[versions]\nkotlin = \"1.0\"\n",
			c.file:                      c.build,
		}
		gCatCheck(t, c.file+": "+strings.SplitN(c.build, "\n", 3)[2], r6Read(t, files, c.file, nil), map[string]gCatWant{
			"g:x": {"", model.VersionReasonValueNotRead},
			"g:y": c.withGet,
		})
	}
}

// G-F3. A build file that is no project's and is larger than a build file
// is (MaxBuildFileBytes) is a manifest that was not read, as before
// 0.29.294 (errBuildFileTooLarge): its declarations are not known, and an
// empty list says they are none. One that is there and could not be read is
// not read either (SR-5).
func TestABuildFileOfNoProjectThatWasNotReadIsAFailure(t *testing.T) {
	small := "dependencies {\n  implementation 'g:x:1.0'\n}\n"
	big := small + "// " + strings.Repeat("a", int(MaxBuildFileBytes)) + "\n"
	for _, c := range []struct {
		name, content string
		wantErr       error
	}{
		{"within the bound", small, nil},
		{"larger than a build file is", big, errBuildFileTooLarge},
	} {
		root := writeTree(t, map[string]string{"settings.gradle": "rootProject.name = 'r'\n", "other/build.gradle": c.content})
		w := NewWalk(root, nil)
		d := w.Read(filepath.Join(root, "other", "build.gradle"), Options{})
		w.Close()
		switch {
		case c.wantErr == nil:
			if d.Failure != nil || len(d.Deps) != 1 || d.Deps[0].VersionReason != model.VersionReasonNotAProject {
				t.Errorf("%s: failure %v, rows %+v; want the one row, not_a_project", c.name, d.Failure, d.Deps)
			}
		case d.Failure == nil || !errors.Is(d.Failure.Err, c.wantErr) || len(d.Deps) != 0:
			t.Errorf("%s: failure %v, rows %d; want %v and no rows", c.name, d.Failure, len(d.Deps), c.wantErr)
		}
	}
	// One the walk's own read could not open (the roster reads a manifest
	// before its kind does, so the gradle reader is asked directly).
	root := writeTree(t, map[string]string{"settings.gradle": "rootProject.name = 'r'\n", "other/build.gradle": small})
	path := filepath.Join(root, "other", "build.gradle")
	if err := os.Chmod(path, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(path, 0o644) })
	w := NewWalk(root, nil)
	defer w.Close()
	rows, err := w.gradle.declared(path)
	if os.Geteuid() == 0 {
		// Root reads a file of mode 000: it was read.
		if err != nil || len(rows) != 1 {
			t.Errorf("as root: rows %v, err %v; want the one row", rows, err)
		}
		return
	}
	if !errors.Is(err, errGradleBuildPartUnread) || len(rows) != 0 {
		t.Errorf("an unreadable build file of no project: rows %v, err %v; want %v", rows, err, errGradleBuildPartUnread)
	}
}

// G-I6. buildSrc's sources are constants every project may name: a
// directory of them that could not be listed is a part of the build that
// was not read, and the build says so (it was skipped in silence); the
// sources past the bound on how many are read (gradleBuildSrcFiles) are
// named in the log.
func TestBuildSrcThatIsNotReadWholeIsSaid(t *testing.T) {
	build := "plugins { id 'java' }\ndependencies {\n  implementation \"g:m:${Vers.M}\"\n}\n"
	t.Run("a directory that cannot be listed", func(t *testing.T) {
		root := writeTree(t, map[string]string{
			"settings.gradle":                      "rootProject.name = 'r'\n",
			"buildSrc/src/main/java/Vers.java":     "public class Vers {\n    public static final String M = \"2.0\";\n}\n",
			"buildSrc/src/main/java/locked/X.java": "public class X {}\n",
			"build.gradle":                         build,
		})
		locked := filepath.Join(root, "buildSrc", "src", "main", "java", "locked")
		if err := os.Chmod(locked, 0); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
		w := NewWalk(root, nil)
		defer w.Close()
		d := w.Read(filepath.Join(root, "build.gradle"), Options{})
		if os.Geteuid() == 0 {
			// Root lists a directory of mode 000: read whole.
			if d.Failure != nil || len(d.Deps) != 1 || d.Deps[0].Version != "2.0" {
				t.Errorf("as root: %+v", d)
			}
			return
		}
		if d.Failure == nil || !errors.Is(d.Failure.Err, errGradleBuildPartUnread) || !strings.Contains(d.Failure.Err.Error(), "buildSrc/src/main/java/locked") {
			t.Errorf("failure %v, rows %+v; want %v naming the directory", d.Failure, d.Deps, errGradleBuildPartUnread)
		}
	})
	t.Run("more sources than are read", func(t *testing.T) {
		files := map[string]string{
			"settings.gradle": "rootProject.name = 'r'\n",
			"build.gradle":    build,
		}
		for i := 0; i <= gradleBuildSrcFiles; i++ {
			files[fmt.Sprintf("buildSrc/src/main/java/C%03d.java", i)] = "public class C {}\n"
		}
		files["buildSrc/src/main/java/Vers.java"] = "public class Vers {\n    public static final String M = \"2.0\";\n}\n"
		root := writeTree(t, files)
		var log bytes.Buffer
		w := NewWalk(root, slog.New(slog.NewTextHandler(&log, nil)))
		defer w.Close()
		d := w.Read(filepath.Join(root, "build.gradle"), Options{})
		if d.Failure != nil || len(d.Deps) != 1 {
			t.Fatalf("%+v", d)
		}
		// Vers.java is walked after the 201 C files: not read, and so not
		// known.
		if d.Deps[0].Version != "" || d.Deps[0].VersionReason != model.VersionReasonValueNotRead {
			t.Errorf("row %+v; want no version, value_not_read", d.Deps[0])
		}
		if s := log.String(); !strings.Contains(s, "level=WARN") || !strings.Contains(s, "buildSrc") || !strings.Contains(s, fmt.Sprintf("read=%d", gradleBuildSrcFiles)) {
			t.Errorf("log %q; want a warning naming buildSrc and the %d read", s, gradleBuildSrcFiles)
		}
	})
}
