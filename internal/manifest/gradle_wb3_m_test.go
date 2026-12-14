// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"testing"
)

// wb3MRead reads rel of the fixture build files: its rows (as wb1Read
// gives them), or "UNREAD" when it fails as one naming a catalogue the
// reader did not read (errGradleCatalogueUnread), "REFUSED" when the build
// fails as one with a catalogue Gradle refuses (errGradleCatalogueRefused),
// and "FAILED: <error>" for any other failure.
func wb3MRead(t *testing.T, files map[string]string, rel string) string {
	t.Helper()
	rows, failure := wb1Read(t, files, rel)
	switch {
	case failure == nil:
		return rows
	case rows != "":
		return "FAILED WITH ROWS: " + rows
	case errors.Is(failure, errGradleCatalogueUnread):
		return "UNREAD"
	case errors.Is(failure, errGradleCatalogueRefused):
		return "REFUSED"
	}
	return "FAILED: " + failure.Error()
}

const (
	wb3MPM  = "pluginManagement { repositories { maven { url \"file:///fx/m2\" } } }\n"
	wb3MS   = "rootProject.name='h'\n"
	wb3MLib = "plugins { id 'java' }\ndependencies { implementation(libs.foo) }\n"
	wb3MPlg = "plugins { id 'java'\n alias(libs.plugins.xp) }\ndependencies { implementation 'com.example:lib:1.0' }\n"
	wb3MX   = "com.example.x:com.example.x.gradle.plugin"
)

// wb3MLibBuild is a build whose root declares libs.foo beside the default
// catalogue toml; wb3MPlgBuild one whose root applies libs.plugins.xp and
// declares com.example:lib:1.0 outright. A plugin alias that names a
// catalogue the reader did not read gives no row, and the file's other
// rows stand (pluginRow: a known difference, decided with 0.29.317's plugin
// rows), so its row lists com.example:lib:1.0 alone; the plugin's oracle
// row is cited from the reviewer's fixture, which declares the plugin
// alone.
func wb3MLibBuild(toml string) map[string]string {
	return map[string]string{"settings.gradle": wb3MS, "build.gradle": wb3MLib, "gradle/libs.versions.toml": toml}
}

func wb3MPlgBuild(settings, toml string) map[string]string {
	return map[string]string{"settings.gradle": wb3MPM + settings, "build.gradle": wb3MPlg, "gradle/libs.versions.toml": toml}
}

// The whole-branch review of 0.29.315 to 0.29.321, round 3, M-2: a settings
// catalogue block read under a condition the reader does not decide was
// read as if it ran, wherever its entries did not collide inside the block.
// Beside the default file, its version replaced the file's: the reader
// stored 2.0 for the library (pre-existing) and the plugin (0.29.317's
// rows). Gradle 9.9.3 (WB/r3-M/out-m6v, w_ver_lib, w_ver_plugin; NOPE_X
// unset) declares the file's 1.0, and 2.0 when the condition holds: which
// one is not known. Such a catalogue is not read now (finish), and a build
// file that names it is not read. The cost, accepted: a poisoned block
// with no collision (f16, Gradle 1.0: WB/fix7/fx/oracle-f7.txt) is not
// read either; no real tree has one (WB/fix7, the 64-tree diff). A
// poisoned catalogue of another name (f28: Gradle fails when the condition
// does not hold) is not read either; a decided condition is (f27: 2.0;
// WB/fix7/fx/oracle-f7b.txt).
func TestWB3MAPoisonedSettingsCatalogueIsNotRead(t *testing.T) {
	cond := "if (System.getenv('NOPE_X')) { dependencyResolutionManagement { versionCatalogs { libs { version('xv', '2.0') } } } }\n"
	open := "dependencyResolutionManagement { versionCatalogs { libs { version('xv', '2.0') } } }\n"
	toml := "[versions]\nxv = \"1.0\"\n[libraries]\nfoo = { module = \"com.example:lib\", version.ref = \"xv\" }\n" +
		"[plugins]\nxp = { id = \"com.example.x\", version.ref = \"xv\" }\n"
	lib := func(settings string) map[string]string {
		return map[string]string{"settings.gradle": wb3MPM + settings, "build.gradle": wb3MLib, "gradle/libs.versions.toml": toml}
	}
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"w_ver_lib", lib(cond), "UNREAD"},
		{"w_ver_plugin", wb3MPlgBuild(cond, toml), "com.example:lib:1.0"},
		{"f16 no collision", lib("if (System.getenv('NOPE_X')) { dependencyResolutionManagement { versionCatalogs { libs { library('bar', 'com.example:lib:2.0') } } } }\n"), "UNREAD"},
		{"poisoned other catalogue", map[string]string{"settings.gradle": "if (System.getenv('NOPE_X')) { dependencyResolutionManagement { versionCatalogs { other { library('foo', 'com.example:lib:1.0') } } } }\n",
			"build.gradle": "plugins { id 'java' }\ndependencies { implementation(other.foo) }\n"}, "UNREAD"},
		// What must still work: the block that runs replaces the file's
		// version (Gradle 9.9.1, C24 of whole-chunk review round 5), and
		// the file alone gives its own.
		{"open block lib", lib(open), "com.example:lib:2.0"},
		{"open block plugin", wb3MPlgBuild(open, toml), wb3MX + ":2.0 com.example:lib:1.0"},
		{"no block", lib(""), "com.example:lib:1.0"},
		{"decided condition", lib("if (true) { " + open + " }\n"), "com.example:lib:2.0"},
	} {
		if got := wb3MRead(t, c.files, "build.gradle"); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// The whole-branch review of 0.29.315 to 0.29.321, round 3, M-3: a basic
// string's escapes were not decoded, and a multi-line string was read as a
// one-line one. id = "com.ex\u0061mple.x" gave a plugin whose id is the
// escape's text, xv = "1.0\u0030" a version 1.0\u0030, """1.0""" a library
// with no version and no reason, and """com.example.x""" no row. Gradle
// 9.9.3 decodes them (WB/r3-M/oracle-m1a.txt t12, t13; oracle-m1b.txt t36:
// 1.00; oracle-m3.txt u21, u21c; WB/fix7/fx/oracle-f7.txt f08: a key). The
// reader does not decode them: such a catalogue is not read, and a build
// file that names it is not read. A literal string's backslash is its
// text, and one in a comment is no string (f13, f18; u23: CRLF). Gradle
// 9.9.3 declares com.example:lib:1.0 for each case below that names it
// (WB/fix7/fx/oracle-f7b.txt f18-f26, oracle-f7.txt f10, f13).
func TestWB3MTOMLEscapesAndMultilineStringsLeaveTheCatalogueUnread(t *testing.T) {
	plain := "[libraries]\nfoo = \"com.example:lib:1.0\"\n"
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"t12 plugin id", wb3MPlgBuild("", "[plugins]\nxp = { id = \"com.ex\\u0061mple.x\", version = \"1.0\" }\n"), "com.example:lib:1.0"},
		{"t13 library module", wb3MLibBuild("[libraries]\nfoo = { module = \"com.ex\\u0061mple:lib\", version = \"1.0\" }\n"), "UNREAD"},
		{"t36 version", wb3MPlgBuild("", "[versions]\nxv = \"1.0\\u0030\"\n[plugins]\nxp = { id = \"com.example.x\", version.ref = \"xv\" }\n"), "com.example:lib:1.0"},
		{"t36 library version", wb3MLibBuild("[versions]\nxv = \"1.0\\u0030\"\n[libraries]\nfoo = { module = \"com.example:lib\", version.ref = \"xv\" }\n"), "UNREAD"},
		{"u21 multi-line version", wb3MLibBuild("[versions]\nvv = \"\"\"1.0\"\"\"\n[libraries]\nfoo = { module = \"com.example:lib\", version.ref = \"vv\" }\n"), "UNREAD"},
		{"u21c multi-line id", wb3MPlgBuild("", "[plugins]\nxp = { id = \"\"\"com.example.x\"\"\", version = \"1.0\" }\n"), "com.example:lib:1.0"},
		{"literal multi-line", wb3MLibBuild("[libraries]\nfoo = '''com.example:lib:1.0'''\n"), "UNREAD"},
		{"multi-line over lines", wb3MLibBuild("[versions]\nvv = \"\"\"\nfoo = 1\n\"\"\"\n" + plain), "UNREAD"},
		{"f08 key", wb3MLibBuild("[libraries]\n\"f\\u006fo\" = \"com.example:lib:1.0\"\n"), "UNREAD"},
		{"escape in a section not read", wb3MLibBuild("[metadata]\nnote = \"a\\tb\"\n" + plain), "UNREAD"},
		{"escape after an apostrophe", wb3MLibBuild("[metadata]\nnote = \"it's \\t\"\n" + plain), "UNREAD"},
		// The default catalogue added to a settings block of its name: the
		// file is not read, so neither is the catalogue.
		{"merged with a block", map[string]string{"settings.gradle": "dependencyResolutionManagement { versionCatalogs { libs { version('zz', '1.0') } } }\n",
			"build.gradle": wb3MLib, "gradle/libs.versions.toml": "[libraries]\nfoo = { module = \"com.ex\\u0061mple:lib\", version = \"1.0\" }\n"}, "UNREAD"},
		{"merged, escape in a section the merge drops", map[string]string{"settings.gradle": "dependencyResolutionManagement { versionCatalogs { libs { version('zz', '1.0') } } }\n",
			"build.gradle": wb3MLib, "gradle/libs.versions.toml": "[metadata]\nnote = \"a\\tb\"\n" + plain}, "UNREAD"},
		// What must still work.
		// An escape on a line of a value that runs over lines.
		{"escape in an array over lines", map[string]string{"settings.gradle": wb3MS, "build.gradle": wb3MLib,
			"gradle/libs.versions.toml": plain + "[bundles]\nbb = [\n  \"fo\\u006f\",\n]\n"}, "UNREAD"},
		// The default catalogue's name not known (a variable), or another
		// than libs: a catalogue the settings create is or may be the one
		// the file is added to, and the file holds a form the reader does
		// not read (Gradle 9.9.3 reads [libraries.foo], WB/r3-M t04).
		{"default name unknown", map[string]string{"settings.gradle": "def n = System.getenv('N')\ndependencyResolutionManagement { defaultLibrariesExtensionName = n\n versionCatalogs { deps { version('zz', '1.0') } } }\n",
			"build.gradle": "plugins { id 'java' }\ndependencies { implementation(deps.foo) }\n", "gradle/libs.versions.toml": "[libraries.foo]\nmodule = \"com.example:lib\"\nversion = \"1.0\"\n"}, "UNREAD"},
		{"default named deps", map[string]string{"settings.gradle": "dependencyResolutionManagement { defaultLibrariesExtensionName = 'deps'\n versionCatalogs { deps { version('zz', '1.0') } } }\n",
			"build.gradle": "plugins { id 'java' }\ndependencies { implementation(deps.foo) }\n", "gradle/libs.versions.toml": "[libraries.foo]\nmodule = \"com.example:lib\"\nversion = \"1.0\"\n"}, "UNREAD"},
		{"f18 a literal string's backslash", wb3MLibBuild("[metadata]\nnote = 'a\\tb'\n" + plain), "com.example:lib:1.0"},
		{"f13 literal, comment", wb3MLibBuild("[libraries]\nfoo = { module = 'com.example:lib', version = '1.0' } # a \\ comment\n"), "com.example:lib:1.0"},
		{"u23 CRLF", wb3MLibBuild("[versions]\r\nvv = \"1.0\"\r\n[libraries]\r\nfoo = { module = \"com.example:lib\", version.ref = \"vv\" } # c\r\n"), "com.example:lib:1.0"},
		{"plain", wb3MLibBuild(plain), "com.example:lib:1.0"},
		// f10: a gradle/other.versions.toml the reader does not read, under
		// the name of a catalogue the settings create: Gradle takes the
		// block's (it imports no such file), and so does the reader.
		{"f10 block over an unread file", map[string]string{"settings.gradle": "dependencyResolutionManagement { versionCatalogs { other { library('foo', 'com.example:lib:1.0') } } }\n",
			"build.gradle":               "plugins { id 'java' }\ndependencies { implementation(other.foo) }\n",
			"gradle/other.versions.toml": "[libraries]\nfoo = \"com.ex\\u0061mple:lib:2.0\"\n"}, "com.example:lib:1.0"},
	} {
		if got := wb3MRead(t, c.files, "build.gradle"); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// The whole-branch review of 0.29.315 to 0.29.321, round 3, M-4: catalogues
// Gradle refuses gave rows. Gradle 9.9.3 refuses (WB/r3-M/oracle-m1a.txt,
// oracle-m1b.txt, oracle-m3.txt; WB/fix7/fx/oracle-f7.txt):
//
//	t26 xp = "com.example.x:1.0:extra", t10b xp = "com.example.x",
//	f14 xp = "com.example.x::1.0"     "Invalid version catalog plugin notation"
//	f12 foo = "com.example", f12b foo = "com.example:lib:1.0:x",
//	f30 foo = "com.example:lib", f31 library('foo', 'com.example:lib')
//	                                  "not a valid dependency notation"
//	f33 foo = "com.example:lib:"      "Version for 'foo' must not be empty"
//	u43 [[plugins]]                   "Value of 'plugins' is a array"
//	u66 [pluginz]                     "unknown top level elements [pluginz]"
//	t14 xv = 1.0, f04 xv = ["1.0"]    "expected a version as a String or a table"
//	f01 foo = 1.0, f02 xp = 1         "Alias definition '...' is invalid"
//	f03 bb = "foo"                    "Unexpected type for bundle 'bb'"
//
// (f30-f33: WB/fix7/fx/oracle-f7b.txt, oracle-f7c.txt.) The reader stored
// the plugin at 1.0:extra (t26) and the library at 1.0 (f12b), and read
// the others. It refuses each now, as it refuses a key declared twice.
func TestWB3MCataloguesGradleRefusesAreRefused(t *testing.T) {
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"t26", wb3MPlgBuild("", "[plugins]\nxp = \"com.example.x:1.0:extra\"\n"), "REFUSED"},
		{"t10b", wb3MPlgBuild("", "[plugins]\nxp = \"com.example.x\"\n"), "REFUSED"},
		{"f14", wb3MPlgBuild("", "[plugins]\nxp = \"com.example.x::1.0\"\n"), "REFUSED"},
		{"f12", wb3MLibBuild("[libraries]\nfoo = \"com.example\"\n"), "REFUSED"},
		{"f12b", wb3MLibBuild("[libraries]\nfoo = \"com.example:lib:1.0:x\"\n"), "REFUSED"},
		{"f30", wb3MLibBuild("[libraries]\nfoo = \"com.example:lib\"\n"), "REFUSED"},
		{"f33", wb3MLibBuild("[libraries]\nfoo = \"com.example:lib:\"\n"), "REFUSED"},
		{"f31 the settings' library", map[string]string{"settings.gradle": "dependencyResolutionManagement { versionCatalogs { other { library('foo', 'com.example:lib') } } }\n",
			"build.gradle": "plugins { id 'java' }\ndependencies { implementation(other.foo) }\n"}, "REFUSED"},
		{"u43", wb3MPlgBuild("", "[[plugins]]\nxp = { id = \"com.example.x\", version = \"1.0\" }\n"), "REFUSED"},
		{"u66", wb3MPlgBuild("", "[pluginz]\nyp = \"a:b\"\n[plugins]\nxp = { id = \"com.example.x\", version = \"1.0\" }\n"), "REFUSED"},
		{"t14", wb3MPlgBuild("", "[versions]\nxv = 1.0\n[plugins]\nxp = { id = \"com.example.x\", version.ref = \"xv\" }\n"), "REFUSED"},
		{"t14b", wb3MLibBuild("[versions]\nxv = 1.0\n[libraries]\nfoo = { module = \"com.example:lib\", version.ref = \"xv\" }\n"), "REFUSED"},
		{"f04", wb3MLibBuild("[versions]\nxv = [\"1.0\"]\n[libraries]\nfoo = { module = \"com.example:lib\", version.ref = \"xv\" }\n"), "REFUSED"},
		{"f01", wb3MLibBuild("[libraries]\nfoo = 1.0\n"), "REFUSED"},
		{"f02", wb3MPlgBuild("", "[plugins]\nxp = 1\n"), "REFUSED"},
		{"f03", map[string]string{"settings.gradle": wb3MS, "build.gradle": "plugins { id 'java' }\ndependencies { implementation(libs.bundles.bb) }\n",
			"gradle/libs.versions.toml": "[libraries]\nfoo = \"com.example:lib:1.0\"\n[bundles]\nbb = \"foo\"\n"}, "REFUSED"},
		// A plain plugin string with an empty version, "id:", is refused
		// (whole-branch review round 4, P-1; Gradle 9.9.3: "Empty version for
		// plugin alias 'xp'", rc 1, WB/r4-P/fx/oracle-e.txt e01; round 3 had
		// pinned pluginManagement's 2.0 here, confusing it with the table form
		// version = "", u49, which Gradle does read at 2.0).
		{"u49b", map[string]string{"settings.gradle": "pluginManagement { repositories { maven { url \"file:///fx/m2\" } }\n plugins { id \"com.example.x\" version \"2.0\" } }\n",
			"build.gradle": wb3MPlg, "gradle/libs.versions.toml": "[plugins]\nxp = \"com.example.x:\"\n"}, "REFUSED"},
		// What must still work (Gradle 9.9.3): the plain forms, [metadata]'s
		// dotted keys (u65), a bundle's array over lines, a header with
		// spaces (f29: WB/fix7/fx/oracle-f7b.txt).
		{"plain plugin", wb3MPlgBuild("", "[plugins]\nxp = \"com.example.x:1.0\"\n"), wb3MX + ":1.0 com.example:lib:1.0"},
		{"u65", wb3MPlgBuild("", "[metadata]\nformat.version = \"1.1\"\n[plugins]\nxp = { id = \"com.example.x\", version = \"1.0\" }\n"), wb3MX + ":1.0 com.example:lib:1.0"},
		{"bundle over lines", map[string]string{"settings.gradle": wb3MS, "build.gradle": "plugins { id 'java' }\ndependencies { implementation(libs.bundles.bb) }\n",
			"gradle/libs.versions.toml": "[libraries]\nfoo = \"com.example:lib:1.0\"\n[bundles]\nbb = [\n  \"foo\",\n]\n"}, "com.example:lib:1.0"},
		// A dotted key's value is a field, not a plain library (spock's
		// catalogue: junit-jupiter.module = "g:a"; Gradle 9.9.3 reads the
		// form, WB/r3-M/oracle-m1a.txt t05): the catalogue is not refused.
		{"dotted key beside", wb3MLibBuild("[libraries]\nfoo = { module = \"com.example:lib\", version = \"1.0\" }\nbar.module = \"com.example:other\"\n"), "com.example:lib:1.0"},
		{"header with spaces", wb3MLibBuild("[ libraries ]\nfoo = \"com.example:lib:1.0\"\n"), "com.example:lib:1.0"},
	} {
		if got := wb3MRead(t, c.files, "build.gradle"); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// The whole-branch review of 0.29.315 to 0.29.321, round 3, M-5: TOML forms
// the reader does not read were read as declaring nothing: [libraries.foo]
// (t04), ["libraries"] (t30), and their plugin and version forms (t07,
// t30b, f17), where Gradle 9.9.3 declares com.example:lib:1.0 and the
// plugin at 1.0 (WB/r3-M/oracle-m1a.txt, oracle-m1b.txt, oracle-m3.txt
// u63; WB/fix7/fx/oracle-f7.txt f17); a build file that names one dropped
// its row in silence (SR-5). Such a catalogue is not read now, and a build
// file that names it is not read. Not taken: a dotted key (foo.module =
// .., t05, t06), which spock's real catalogue writes; not reading it
// withheld right rows (fixer 7's 64-tree diff). It goes to the worklist.
func TestWB3MTOMLFormsTheReaderDoesNotReadLeaveTheCatalogueUnread(t *testing.T) {
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"t04", wb3MLibBuild("[libraries.foo]\nmodule = \"com.example:lib\"\nversion = \"1.0\"\n"), "UNREAD"},
		{"t30", wb3MLibBuild("[\"libraries\"]\nfoo = \"com.example:lib:1.0\"\n"), "UNREAD"},
		{"t07", wb3MPlgBuild("", "[plugins.xp]\nid = \"com.example.x\"\nversion = \"1.0\"\n"), "com.example:lib:1.0"},
		{"t30b", wb3MPlgBuild("", "[\"plugins\"]\nxp = { id = \"com.example.x\", version = \"1.0\" }\n"), "com.example:lib:1.0"},
		{"f17", wb3MLibBuild("[versions.xv]\nstrictly = \"1.0\"\n[libraries]\nfoo = { module = \"com.example:lib\", version.ref = \"xv\" }\n"), "UNREAD"},
		// What must still work: the version table's dotted key inside an
		// inline table (t17, t33-t35 of oracle-m1b.txt), and the nested
		// table on one line, and an inline table over lines (f15: Gradle
		// reads the array inside it, com.example:lib:1.0; t08, t09 it
		// refuses, a known difference).
		{"f15", wb3MLibBuild("[libraries]\nfoo = { module = \"com.example:lib\", version = { strictly = \"1.0\", reject = [\n \"2.0\" ] } }\n"), "com.example:lib:1.0"},
		{"version.ref in a table", wb3MLibBuild("[versions]\nxv = \"1.0\"\n[libraries]\nfoo = { module = \"com.example:lib\", version.ref = \"xv\" }\n"), "com.example:lib:1.0"},
		{"version table", wb3MLibBuild("[libraries]\nfoo = { module = \"com.example:lib\", version = { strictly = \"1.0\" } }\n"), "com.example:lib:1.0"},
	} {
		if got := wb3MRead(t, c.files, "build.gradle"); got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}
