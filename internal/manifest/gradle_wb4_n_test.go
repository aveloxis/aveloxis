// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"strings"
	"testing"
)

// Round 4 of the whole-branch review of 0.29.315 to 0.29.322, N-1 to N-3:
// the settings trust gate (valuesMayChange). Every expectation is the
// reader's answer under Gradle 9.9.3's own (cited per test); the fixtures
// are the reviewer's (WB/r4-N/fx/n1N.json, n3.json, n4b.json, n1F.json,
// n2.json) and fixer 9's (WB/fix9/fx/w4.json, Gradle's answers in
// WB/fix9/fx/oracle-w4.txt and oracle-w4b.txt). The harness is wb2hCheck:
// "-" not claimed, "FAIL" claimed with errGradleNameUntrusted, otherwise
// the rows.

// N-1: a list the walk holds escapes into an alias or an anonymous value
// ([mods], (mods), a cast, a ternary, a method pointer, a closure's value,
// inject's seed, a second name, a settings ext, an interpolation, each's
// value taken) and is changed there. Gradle 9.9.3 includes a and b only
// (WB/r4-N/or-n1N.txt, or-n3.txt, or-n4b.txt; WB/fix9/fx/oracle-w4.txt W5,
// W6, oracle-w4d.txt W9; W13, an element list emptied through a parameter
// named as a string the settings hold, includes none: oracle-w4e.txt); 0.29.322 still read the
// phantom c/c.gradle with versions. The
// settings are untrusted now, so 0.29.316's answer stands: no loop-named
// file is read, and none is claimed (0.29.316 named none: Q-1).
func TestWB4NListEscapingIntoAnotherValueUntrustsTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "N07_method_pointer", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\ndef rm = mods.&remove\nrm('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "N12_for_in_listlit", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nfor (l in [mods]) { l.remove('c') }\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "N13_spread_listlit", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\n[mods]*.remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "N20_iterator_lambda_alias", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\ndef getL = { -> mods }\ngetL().remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "N21_def_then_bare_alias", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\ndef m\nm = mods\nm.remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "N22_settings_ext_alias", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nsettings.ext.lst = mods\nlst.remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "N23_paren_receiver", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\n(mods).remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "N24_gstring_call", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nprintln \"${mods.remove('c')}\"\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "N25_listlit_first", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\n[mods].first().remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "N26_cast_receiver", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\n(mods as List).remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "N32_ternary_receiver", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\n(true ? mods : []).remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "N40_inject_self", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nmods.inject(mods) { a, x -> a }.remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "W5_each_value_taken", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\ndef m = mods.each { }\nm.remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "W6_ternary_not_key", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\ndef m = true ? mods : []\nm.remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "W9_each_value_to_settings_ext", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nsettings.ext.lst = mods.each { }\nlst.remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "W13_param_named_as_ext_string", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.l = 'x'\ndef mods = [['a'], ['b'], ['c']]\nmods.each { l -> l.removeIf { true } }\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
	})
}

// N-2: the settings' binding (binding.n, binding.variables.n, its put) and
// an assignment inside an interpolation ("${n = ..}", "${n += ..}") change
// a name the walk holds. Gradle 9.9.3 evaluates the second value's file
// (WB/r4-N/or-n1N.txt N05, or-n3.txt N27, N28; WB/fix9/fx/oracle-w4.txt W7,
// W8); 0.29.322 read a/a.gradle with versions. Now untrusted: 0.29.316's
// own name, a/a.gradle, is claimed as failed and nothing is read.
func TestWB4NBindingAndInterpolatedWritesUntrustTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "N05_binding_ext", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nbinding.n = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "N27_gstring_assign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef n = 'a.gradle'\nprintln \"${n = 'z.gradle'}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "N28_binding_variables", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nbinding.variables.n = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "W7_gstring_plusplus", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef n = 'a.gradle'\nprintln \"${n += 'x'}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/a.gradlex"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/a.gradlex": "-"}},
		{name: "W8_binding_setVariable", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nbinding.variables.put('n', 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// N-3, what must still work: reads that 0.29.322 took for writes keep the
// settings trusted, so the named files are read as Gradle 9.9.3 reads them
// (WB/r4-N/or-n1F.txt, or-n2.txt; WB/fix9/fx/oracle-w4.txt, oracle-w4b.txt
// W1 to W3): a named argument's key (group:, version:), a Kotlin delegate
// with no argument (by settings, by extra), a string passed to a call
// (useVersion(v), url v, credentials, logger.info(.., v)), a call on a
// string (toInt, isNumber, toUpperCase, replace), the reads of a list
// (toSorted, stream, contains, size, println, "${mods}", each at a
// statement's start, a map key, mods*.f(), mods?.f(): oracle-w4d.txt W10,
// W14; a delegate read used as the name: oracle-w4f.txt W16, the
// property's z file).
func TestWB4NReadsKeepTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "F01_map_key_args", settingsFile: "settings.gradle", settings: "rootProject.name='p'\nbuildscript {\n  repositories { maven { url 'file:///fx/m2' } }\n  dependencies { classpath group: 'com.example', name: 'lib', version: libv }\n}\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\n", props: "libv=1.0\ngroup=com.example\nversion=1.0\n",
			projects: []string{"a/a.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read}},
		{name: "F02_kt_by_settings", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\npluginManagement {\n  val libv: String by settings\n  repositories { gradlePluginPortal() }\n}\ninclude(\"a\")\nproject(\":a\").buildFileName = \"a.gradle.kts\"\n",
			projects: []string{"a/a.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "com.example:lib:1.0/"}},
		{name: "F03b_useVersion", settingsFile: "settings.gradle", settings: "pluginManagement { resolutionStrategy { eachPlugin { if (requested.id.id == 'no.such') { useVersion(libv) } } } }\nrootProject.name='p'\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\n",
			projects: []string{"a/a.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read}},
		{name: "F04_url_cmd", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndependencyResolutionManagement { repositories { maven { url repoUrl } } }\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\n", props: "libv=1.0\nrepoUrl=file:///fx/m2\n",
			projects: []string{"a/a.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read}},
		{name: "F06b_kt_toInt", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval v = \"3\"\nval i = v.toInt()\ninclude(\"a\")\nproject(\":a\").buildFileName = \"a.gradle.kts\"\n",
			projects: []string{"a/a.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "com.example:lib:1.0/"}},
		{name: "F07_sort_false", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['b', 'a']\ndef s = mods.toSorted()\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read, "b/b.gradle": wb3Read}},
		{name: "F08_stream", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nprintln mods.stream().count()\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read, "b/b.gradle": wb3Read}},
		{name: "F12_credentials_cmd", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndependencyResolutionManagement { repositories { maven { url 'file:///fx/m2'; credentials { username repoUser; password repoPass } } } }\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\n", props: "libv=1.0\nrepoUser=u\nrepoPass=p\n",
			projects: []string{"a/a.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read}},
		{name: "F13_kt_extra_by", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval libv: String by extra\ninclude(\"a\")\nproject(\":a\").buildFileName = \"a.gradle.kts\"\n",
			projects: []string{"a/a.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "com.example:lib:1.0/"}},
		{name: "F15_named_arg_version_cmd", settingsFile: "settings.gradle", settings: "rootProject.name='p'\nprintln([version: version])\nlogger.info('v {}', version)\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\n", props: "libv=1.0\nversion=1.0\n",
			projects: []string{"a/a.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read}},
		{name: "F17_assert_tostring", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef parts = libv.toString().tokenize('.')\nif (libv.isNumber()) { println 'n' }\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\n",
			projects: []string{"a/a.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read}},
		{name: "W1_list_reads_kept", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nprintln mods\nprintln \"${mods} ${mods.size()}\"\ndef s = mods.toSorted()\nif (mods.contains('a') && !mods.isEmpty()) { println mods.size() }\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read, "b/b.gradle": wb3Read, "c/c.gradle": "-"}},
		{name: "W2_each_stmt_kept", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nmods.each { println it }\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read, "b/b.gradle": wb3Read, "c/c.gradle": "-"}},
		{name: "W3_scalar_calls_args", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef v = 'x'\nprintln v.toUpperCase().replace('X', 'y')\nlogger.info('v {}', v)\nprintln libv.isNumber()\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\n",
			projects: []string{"a/a.gradle", "a/build.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read, "a/build.gradle": "com.example:lib:/not_a_project com.example:other:/not_a_project"}},
		{name: "W10_list_name_as_map_key", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nprintln([mods: 1])\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read, "b/b.gradle": wb3Read, "c/c.gradle": "-"}},
		{name: "W14_separate_dot_reads", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nprintln mods*.toUpperCase()\nprintln mods?.size()\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": wb3Read, "b/b.gradle": wb3Read, "c/c.gradle": "-"}},
		{name: "W16_kt_by_settings_used", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval bn: String by settings\ninclude(\"a\")\nproject(\":a\").buildFileName = bn\n", props: "libv=1.0\nbn=z.gradle.kts\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "-", "a/z.gradle.kts": "com.example:lib:1.0/"}},
		{name: "W16_kt_by_extra_used", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval bn: String by extra\ninclude(\"a\")\nproject(\":a\").buildFileName = bn\n", props: "libv=1.0\nbn=z.gradle.kts\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "-", "a/z.gradle.kts": "com.example:lib:1.0/"}},
	})
}

// N-3, what must not happen: a delegate that holds a value of its own
// (by lazy { .. }, by a map, by extra("..")) is a declaration of the name,
// not a read of the property. Gradle 9.9.3 evaluates a/z.gradle.kts
// (WB/fix9/fx/oracle-w4.txt W4, oracle-w4d.txt W11, W12; W15, a delegate
// of another object, fails the build: oracle-w4e.txt); the settings stay untrusted, and 0.29.316's own name (the
// property's a.gradle.kts) is claimed as failed.
func TestWB4NLazyDelegateIsNoRead(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "W4_kt_by_lazy_shadows", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval bn: String by lazy { \"z.gradle.kts\" }\ninclude(\"a\")\nproject(\":a\").buildFileName = bn\n", props: "libv=1.0\nbn=a.gradle.kts\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "FAIL", "a/z.gradle.kts": "-"}},
		{name: "W11_kt_by_map_delegate", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval m = mapOf(\"bn\" to \"z.gradle.kts\")\nval bn: String by m\ninclude(\"a\")\nproject(\":a\").buildFileName = bn\n", props: "libv=1.0\nbn=a.gradle.kts\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "FAIL", "a/z.gradle.kts": "-"}},
		{name: "W12_kt_by_extra_value", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval bn: String by extra(\"z.gradle.kts\")\ninclude(\"a\")\nproject(\":a\").buildFileName = bn\n", props: "libv=1.0\nbn=a.gradle.kts\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "FAIL", "a/z.gradle.kts": "-"}},
		{name: "W15_kt_by_gradle_extra", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval bn: String by gradle.extra\ninclude(\"a\")\nproject(\":a\").buildFileName = bn\n", props: "libv=1.0\nbn=a.gradle.kts\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "FAIL", "a/z.gradle.kts": "-"}},
	})
}

// wb4GStringSettings is a settings file of a children loop, a held list and
// one interpolated (interp) or single-quoted string of n expressions: the
// two kinds have the same length and the same statements.
func wb4GStringSettings(n int, interp bool) map[string]string {
	q := "\""
	if !interp {
		q = "'"
	}
	return map[string]string{
		"settings.gradle": "rootProject.name='p'\ndef mods = ['a']\nmods.each { include it }\n" +
			"println " + q + strings.Repeat("${mods.size()} ", n) + q + "\n" +
			"rootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
		"a/a.gradle": "dependencies { implementation 'g:a:1.0' }\n",
	}
}

// The scan of interpolations (scanGString) is charged by the bytes and
// tokens it reads: an interpolated string's work exceeds a single-quoted
// one's of the same length (no scan) by at least its bytes.
func TestWB4NInterpolationScanIsCharged(t *testing.T) {
	work := func(files map[string]string) int {
		root := writeTree(t, files)
		tr := newGradleTree(root, nil)
		defer tr.Close()
		e := tr.evalFor(filepath.Join(root, "a", "a.gradle"))
		if e.over || e.broken != nil {
			t.Fatalf("not read: over %t, broken %v", e.over, e.broken)
		}
		return e.work
	}
	const n = 2_000
	plain, interp := work(wb4GStringSettings(n, false)), work(wb4GStringSettings(n, true))
	if bytes := n * len("mods.size()"); interp-plain < bytes {
		t.Errorf("an interpolated string of %d expressions charged %d more than a plain one; want at least %d", n, interp-plain, bytes)
	}
}

// The hostile shapes, as bound probes (gradleJudgeProbe's bounds): one
// interpolated string of 900 KB of expressions, and one whose first
// expression holds a quote (the rest of the string is read as one).
func TestWB4NInterpolationScanStaysInsideTheChildsLimits(t *testing.T) {
	big := wb4GStringSettings(60_000, true)
	quoted := map[string]string{
		"settings.gradle": "rootProject.name='p'\ndef mods = ['a']\nmods.each { include it }\nprintln \"${'q'} " +
			strings.Repeat("${mods.size()} ", 60_000) + "\"\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
		"a/a.gradle": "dependencies { implementation 'g:a:1.0' }\n",
	}
	for _, p := range []gradleProbe{
		{"N-1: a 900 KB interpolated string", big, "a/a.gradle"},
		{"N-1: an interpolated string after a quoted expression", quoted, "a/a.gradle"},
	} {
		size := 0
		for _, b := range p.files {
			size += len(b)
		}
		// The time is judged under the race detector too: each probe takes
		// under 20 ms (as TestABundleGivenToAPluginAliasStaysInsideTheChildsLimits).
		t.Run(p.name, func(t *testing.T) { gradleJudgeProbe(t, p, size, true) })
	}
}
