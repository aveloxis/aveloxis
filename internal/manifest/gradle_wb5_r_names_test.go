// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"strings"
	"testing"
)

// Round 5 of the whole-branch review of 0.29.315 to 0.29.323, subject R:
// the settings trust gate (valuesMayChange, gradleSettingsMayMoveFiles).
// The fixtures are the reviewer's (WB/r5-R/fx/r1.json, r2.json, r34.json;
// Gradle 9.9.3's answers in WB/r5-R/or-r1.txt, or-r2.txt, or-r34.txt) and
// fixer 12's (WB/fix12/gen/fx12a.json, WB/fix12/or/oracle-a.txt). In every
// R case Gradle reads a/z.gradle (or a/z.gradle.kts) and 0.29.323 read
// a/a.gradle with versions. None of the shapes is in the 544 real settings
// files of the corpus, so each takes the broad rule (operator, 2026-12-12):
// the settings are untrusted, and 0.29.316's answer stands (its own name,
// a/a.gradle, claimed as failed; nothing read).

// R-1 to R-3: a name-setting call or subscript whose key is not a plain
// string literal (a variable, a gradle.properties name, a closure or loop
// parameter, a concatenation), a call on the binding other than a read or
// a literal-keyed set (putAll, <<), a named argument of putAll, and
// evaluate(..) (a script, as apply). Gradle 9.9.3: a/z.gradle in each
// (or-r1.txt R01 to R03, R45, R50 to R53, R57, R58; or-r2.txt R59;
// or-r34.txt R14, R15, R54, R56, Q01, Q02, Q04 to Q06, Q08).
func TestWB5RComputedNameKeysUntrustTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "R01_ext_set_var_key", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\next.set(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R02_setProperty_var_key", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\nsetProperty(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R03_binding_setVariable_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\nbinding.setVariable(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R45_props_then_ext_set_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef key = 'bn'\next.set(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = bn\n", props: "libv=1.0\nbn=a.gradle\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R50_ext_setProperty_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\next.setProperty(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R51_extraProperties_set_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\nextensions.extraProperties.set(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R52_settings_ext_set_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\nsettings.ext.set(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R53_binding_variables_put_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\nbinding.variables.put(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R57_props_key", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\next.set(keyProp, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n", props: "libv=1.0\nkeyProp=n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R58_kt_by_settings_extra_set_var", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval bn: String by settings\nval key = \"bn\"\nextra.set(key, \"z.gradle.kts\")\ninclude(\"a\")\nproject(\":a\").buildFileName = bn\n", props: "libv=1.0\nbn=a.gradle.kts\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "FAIL", "a/z.gradle.kts": "-"}},
		{name: "R59_binding_putAll_named", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nbinding.variables.putAll(n: 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R14_binding_variables_putAll", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nbinding.variables.putAll([n: 'z.gradle'])\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R15_binding_variables_ls", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nbinding.variables << [n: 'z.gradle']\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R54_concat_literal_key", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\next.set('' + 'n', 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R56_evaluate_string", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nevaluate(\"n = 'z.gradle'\")\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Q01_closure_param_set", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef f = { k -> ext.set(k, 'z.gradle') }\nf('n')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Q02_closure_param_subscript", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef f = { k -> ext[k] = 'z.gradle' }\nf('n')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Q04_lit_list_each_subscript", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\n['n'].each { ext[it] = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Q05_map_each_setVariable", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\n[n: 'z.gradle'].each { k, v -> binding.setVariable(k, v) }\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Q06_props_each_setProperty", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\n[n: 'z.gradle'].each { k, v -> setProperty(k, v) }\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Q08_fn_def_set", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nvoid put2(String k) { ext.set(k, 'z.gradle') }\nput2('n')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// R-4: a map the walk holds changed through its entries (an iteration
// call's closure that writes or calls a setter: it.value =, e.value =,
// it.setValue(..)) or through a chained call's result (cfg.find { }.value
// = ..). Gradle 9.9.3: a/z.gradle (or-r34.txt R28 to R31, R33, R34, R65,
// R66, R69, R72), and a/a.gradlex for a compound assignment of the entry
// (it.value += 'x': WB/fix12/or/oracle-d.txt r4_map_each_compound).
func TestWB5RMapEntryWritesUntrustTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "R28_map_find_value", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.find { it.key == 'a' }.value = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R29_map_each_it_value", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { it.value = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R30_map_each_e_value", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { e -> e.value = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R31_map_each_setValue", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { it.setValue('z.gradle') }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R33_map_collect_value", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.collect { it.value = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R34_ext_map_each", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.cfg = [a: 'a.gradle']\ncfg.each { it.value = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R65_map_findAll_value", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.findAll { it.value = 'z.gradle'; true }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R66_map_any_value", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.any { it.value = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R69_map_inject_value", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.inject(0) { acc, e -> e.value = 'z.gradle'; acc }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "R72_map_each_entry_kv_name", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.eachWithIndex { e, i -> e.value = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "r4_map_each_compound", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { it.value += 'x' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/a.gradlex"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/a.gradlex": "-"}},
	})
}

// R-5: the settings object itself reaching another name: settings.with {
// it.ext.n = .. } and a closure given ext (f(ext)). Gradle 9.9.3:
// a/z.gradle (or-r34.txt E05, E08).
func TestWB5RSettingsObjectEscapingUntrustsTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "E05_settings_with_it_ext", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nsettings.with { it.ext.n = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "E08_closure_param_ext", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef f = { x -> x.n = 'z.gradle' }\nf(ext)\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// R-6: an assignment inside an interpolated string nested in another's
// ${..}. Gradle 9.9.3: a/z.gradle (or-r1.txt R18).
func TestWB5RNestedInterpolationUntrustsTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "R18_nested_gstring_assign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef n = 'a.gradle'\nprintln \"${\"${n = 'z.gradle'}\"}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// What must still work: the controls (a decided name through ext, a map
// value, a children loop over a list: or-r1.txt C01, C02, C04), a list's
// no-argument read in an interpolation (or-r2.txt F12), a string passed
// to a benign call (F16) and a Kotlin read of extra by a computed key
// (extra["versions.$it"].toString(), the shape of robfletcher/strikt's
// real settings: WB/fix12/or/oracle-c.txt k1, a/a.gradle.kts) keep the
// settings trusted, so the named files are read as Gradle 9.9.3 reads them
// (k1's property("libv") row is not given, as in 0.29.323: C03).
func TestWB5RReadsKeepTheNamesTrusted(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "C01_ext_n", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
		{name: "C02_map_value", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
		{name: "C04_list_loop", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "c/c.gradle": "-"}},
		{name: "F12_gstring_size", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nmods.each { include it }\nprintln \"n=${mods.size()}\"\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "c/c.gradle": "-"}},
		{name: "F16_scalar_key_benign_call", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef n = 'a.gradle'\ndef label = 'x'\nlogger.lifecycle(label)\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
		{name: "k1_kts_extra_computed_read", settingsFile: "settings.gradle.kts", settings: "rootProject.name = \"p\"\nval versions = mapOf<String, String>().withDefault { extra[\"versions.$it\"].toString() }\ninclude(\"a\")\nproject(\":a\").buildFileName = \"a.gradle.kts\"\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "com.example:lib:1.0/", "a/z.gradle.kts": "-"}},
	})
}

// R-7: a list only read, in an interpolation with an argument
// ("${mods.join(', ')}"), by a literal index ("${mods[0]}") or by in
// ('a' in mods), untrusted the settings (0.29.316's answer, a lost gain).
// Gradle 9.9.3 reads a/a.gradle and b/b.gradle (or-r2.txt F03, F05, F13),
// as 0.29.322 did; they are reads again.
func TestWB5RAListOnlyReadKeepsTheNamesTrusted(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "F03_gstring_join_arg", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nmods.each { include it }\nprintln \"mods: ${mods.join(', ')}\"\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "c/c.gradle": "-"}},
		{name: "F05_gstring_index", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nmods.each { include it }\nprintln \"first: ${mods[0]}\"\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "c/c.gradle": "-"}},
		{name: "F13_in_op", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nmods.each { include it }\nif ('a' in mods) { println 'yes' }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "c/c.gradle": "-"}},
	})
}

// U-8: a list read on the next line (mods NEWLINE .size(), ?.size())
// untrusted the settings: Groovy continues the chain over the line end.
// Gradle 9.9.3 reads a and b (WB/fix12/or/oracle-a.txt
// u8_read_over_newline, u8_safe_read_over_newline). What must still be a
// change: a remove on the next line (u8_remove_over_newline, Gradle a and
// b only) and a bare name followed by a list literal on the next line,
// which begins a new statement (u8_list_literal_next_line): untrusted, so
// no loop-named file is read (c/c.gradle is never read with versions).
func TestWB5UAListReadOverALineEndKeepsTheNamesTrusted(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "u8_read_over_newline", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nmods\n    .size()\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		{name: "u8_safe_read_over_newline", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nmods\n    ?.size()\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		{name: "u8_remove_over_newline", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nmods\n    .remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		{name: "u8_list_literal_next_line", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nmods\n['x'].each { println it }\nmods.remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
	})
}

// R-8: a decided project(':a').buildFileName that a later statement
// overrides (a children loop naming ${p.name}-x.gradle, which the reader
// does not read beside the decided name) left a/a.gradle claimed as failed
// every cycle, so an earlier collection's a/a.gradle rows were carried
// forever, where Gradle 9.9.3 reads a/a-x.gradle (WB/r5-R/or-declo.txt;
// WB/fix12/or/oracle-b.txt r8_decided_then_loop). A decided name is now
// claimed only when no later file-name mention is one no statement
// consumed or one the loop or a root name consumed: here nothing is
// claimed (0.29.316's answer). A later setter for another project
// (r8_decided_then_setter_b, Gradle a/a.gradle and b/b.gradle) names b's
// file alone and keeps a's claim (round 6, X-2, V-6).
// What must still work: the loop BEFORE the decided name, which the
// decided name overrides (Gradle reads a/a.gradle, r8_loop_then_decided),
// keeps a/a.gradle claimed. A decided project(':').buildFileName that a
// later rootProject.buildFileName overrides, in settings untrusted by a
// computed key (WB/fix12/or/oracle-c.txt r8_root_untrusted: Gradle reads
// other.gradle), claims neither file.
func TestWB5RADecidedNameALaterStatementOverridesIsNotClaimed(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "r8_decided_then_loop", settingsFile: "settings.gradle", settings: "include 'a'\nproject(':a').buildFileName = 'a.gradle'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}-x.gradle\" }\n",
			projects: []string{"a/a-x.gradle", "a/a.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "a/a-x.gradle": "-"}},
		{name: "r8_loop_then_decided", settingsFile: "settings.gradle", settings: "include 'a'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}-x.gradle\" }\nproject(':a').buildFileName = 'a.gradle'\n",
			projects: []string{"a/a-x.gradle", "a/a.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/a-x.gradle": "-"}},
		{name: "r8_decided_then_setter_b", settingsFile: "settings.gradle", settings: "include 'a', 'b'\nproject(':a').buildFileName = 'a.gradle'\nproject(':b').setBuildFileName('b.gradle')\n",
			projects: []string{"a/a.gradle", "b/b.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "b/b.gradle": "-"}},
		{name: "r8_root_untrusted", settingsFile: "settings.gradle", settings: "include 'a'\nproject(':').buildFileName = 'main.gradle'\nrootProject.buildFileName = 'other.gradle'\ndef key = 'q'\next.set(key, 'x')\n",
			projects: []string{"a/build.gradle", "main.gradle", "other.gradle"},
			want:     map[string]string{"main.gradle": "-", "other.gradle": "-", "a/build.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
	})
}

// gradleSettingsComputedAt's edges (round 5, R-1, R-3, R-5): what is a write
// the reader cannot name, judged at the token that begins src. The shapes
// kept false are in real settings files the corpus keeps trusted: a word of
// a backticked plugin id (`java-gradle-plugin`: JLLeitschuh/ktlint-gradle;
// `gradle-enterprise`: nuhkoca/kotlin-modular-tdd-coroutines-mvvm), a
// Kotlin delegate (val v: String by settings) and a read of extra by a
// computed key (robfletcher/strikt). The trust count over the 193 real
// settings of WB/r3-J/ext stays 69.
func TestWB5RComputedWriteEdges(t *testing.T) {
	for _, c := range []struct {
		src  string
		at   int // the token judged
		want bool
	}{
		{"ext.set(key, 'z.gradle')", 0, true},
		{"ext.set('n', 'z.gradle')", 0, false},
		{"ext.set(\"n\", 'z.gradle')", 0, false},
		{"ext.set(\"$k\", 'z.gradle')", 0, true},
		{"ext.set('' + 'n', 'z.gradle')", 0, true},
		{"setProperty(k, v)", 0, true},
		{"setProperty('n', v)", 0, false},
		{"System.setProperty(k, v)", 0, false},
		{"termsOfUseUrl.set(\"https://x\")", 0, false},
		{"binding.variables.putAll([n: 'z'])", 0, true},
		{"binding.variables.get('n')", 0, false},
		{"binding.getVariable('n')", 0, false},
		{"binding.variables << [n: 'z']", 0, true},
		{"settings.with { it.ext.n = 'z' }", 0, true},
		{"gradle.settingsEvaluated { }", 0, false},
		{"f(ext)", 2, true},
		{"def s = settings", 3, true},
		{"val v: String by settings", 5, false},
		{"`java-gradle-plugin`", 3, false},
		{"`gradle-enterprise`", 1, false},
		{"ext[it] = 'z'", 0, true},
		{"ext[k] += 'z'", 0, true},
		{"ext['n'] = 'z'", 0, false},
		{"extra[\"versions.$it\"].toString()", 0, false},
		{"ext[k] == 'z'", 0, false},
		{"ext { n = 'z' }", 0, false},
		{"ext.n = 'z'", 0, false},
		{"ext\n  .n = 'z'", 0, false},
		{"ext?.n = 'z'", 0, false},
	} {
		toks := gradleTokens(c.src, gradleGroovy)
		if c.at >= len(toks) {
			t.Fatalf("%q: no token %d", c.src, c.at)
		}
		got, _ := gradleSettingsComputedAt(toks, c.at, false)
		if got != c.want {
			t.Errorf("%q at %q: %v; want %v", c.src, toks[c.at].text, got, c.want)
		}
	}
	// An index past the bound is taken for a write, and its steps are
	// counted for the charge.
	long := "ext[" + strings.Repeat("a + ", gradleParamTokens) + "a]"
	if got, steps := gradleSettingsComputedAt(gradleTokens(long, gradleGroovy), 0, false); !got || steps <= gradleParamTokens {
		t.Errorf("an index past the bound: %v after %d steps; want a write after more than %d", got, steps, gradleParamTokens)
	}
}
