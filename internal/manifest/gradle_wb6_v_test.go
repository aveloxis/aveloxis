// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// Round 6 of the whole-branch review of 0.29.315 to 0.29.324, subject V:
// the settings trust gate. The fixtures are the reviewer's (WB/r6-V/fx/v1.json,
// v2.json, v3.json; Gradle 9.9.3's answers in WB/r6-V/or-v1.txt, or-v2.txt,
// or-v3.txt). In every untrusting case below Gradle reads a/z.gradle (or
// a/z.gradle.kts) and 0.29.324 read a/a.gradle with versions. None of the
// shapes is in the 544 real settings files of the corpus, so each takes the
// broad rule (operator, 2026-12-12): the settings are untrusted, and
// 0.29.316's answer stands (its own name, a/a.gradle, claimed as failed;
// nothing read).

// V-1: a for-in loop over a held map whose body writes through the loop
// variable (e.value = .., e.setValue(..), the brace-less body, e.with {
// value = .. }). The right side of in was taken for a read (round 5, R-7) in
// a for header too. Gradle 9.9.3: a/z.gradle (or-v1.txt V24 to V26,
// or-v3.txt X11). A for-in header over a held list or map is now a use.
func TestWB6V1ForInOverAHeldMapUntrustsTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "V24_for_in_map_entry_value", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\nfor (e in cfg) { e.value = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V25_for_in_map_setValue", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\nfor (e in cfg) { e.setValue('z.gradle') }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V26_for_in_map_nobrace", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\nfor (e in cfg) e.value = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "X11_for_in_map_with", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\nfor (e in cfg) { e.with { value = 'z.gradle' } }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// V-2: a keyed write inside an interpolation's ${..}: ext.set, setProperty,
// binding.setVariable, ext.putAt, binding.variables.put, a triple-quoted or
// slashy string, Kotlin extra.set over a gradle.properties name. The scan of
// writes never ran inside ${..}. Gradle 9.9.3: a/z.gradle (or-v1.txt V01 to
// V04, V07, V09, V10; or-v3.txt X01, X08, X09). In V06
// (ext.properties.put(..), a copy of the map) Gradle keeps a/a.gradle: the
// broad rule withholds it (a lost row; the claim keeps an earlier
// collection's rows, never a wrong value).
func TestWB6V2KeyedWritesInsideAnInterpolationUntrustTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "V01_gs_ext_set_lit", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nprintln \"${ext.set('n', 'z.gradle')}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V02_gs_ext_set_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\nprintln \"${ext.set(key, 'z.gradle')}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V03_gs_setProperty_lit", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nprintln \"${setProperty('n', 'z.gradle')}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V04_gs_binding_setVariable", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nprintln \"${binding.setVariable('n', 'z.gradle')}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V07_gs_ext_putAt", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nprintln \"${ext.putAt('n','z.gradle')}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V09_gs_bindvar_put", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nprintln \"${binding.variables.put('n','z.gradle')}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V10_gs_triple_set", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nprintln \"\"\"${ext.set('n', 'z.gradle')}\"\"\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "X12_gs_slashy_set", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nprintln(/${ext.set('n', 'z.gradle')}/)\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "X01_kt_gs_extra_set_props", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nprintln(\"${extra.set(\"bn\", \"z.gradle.kts\")}\")\ninclude(\"a\")\nval bn: String by settings\nproject(\":a\").buildFileName = bn\n", props: "libv=1.0\nbn=a.gradle.kts\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "FAIL", "a/z.gradle.kts": "-"}},
		{name: "X08_gs_props_ext_set", settingsFile: "settings.gradle", settings: "rootProject.name='p'\nprintln \"${ext.set('bn', 'z.gradle')}\"\ninclude 'a'\nproject(':a').buildFileName = bn\n", props: "libv=1.0\nbn=a.gradle\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "X09_kt_gs_extra_index_props", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nprintln(\"${extra.set(\"bn\", \"z.gradle.kts\").toString()}\")\ninclude(\"a\")\nval bn: String by settings\nproject(\":a\").buildFileName = bn\n", props: "libv=1.0\nbn=a.gradle.kts\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "FAIL", "a/z.gradle.kts": "-"}},
		{name: "V06_gs_ext_put", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nprintln \"${ext.properties.put('n','z.gradle')}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// V-3: a keyed write through a receiver a call reached
// (extensions.getExtraProperties().set(key, ..), getByName('ext').set,
// getBinding().setVariable, getExtensions().getExtraProperties().set,
// binding.getVariables().put, Kotlin getByType<..>().set and a cast's
// result) and ext.invokeMethod('set', [..]). Gradle 9.9.3: a/z.gradle
// (or-v1.txt V11 to V13, V16, V20; or-v3.txt X02, X05). The Kotlin V22 and
// V23 read their name through val n: String by extra, which the reader does
// not decide: no name is claimed there, as in 0.29.316 and 0.29.324.
func TestWB6V3KeyedWritesThroughAReachedReceiverUntrustTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "V11_getExtraProperties_set_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\nextensions.getExtraProperties().set(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V12_getByName_ext_set_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\nextensions.getByName('ext').set(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V13_getBinding_setVariable_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\ngetBinding().setVariable(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V16_getExtensions_set_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\ngetExtensions().getExtraProperties().set(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V20_ext_invokeMethod_lit", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\next.invokeMethod('set', ['n', 'z.gradle'])\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V22_kt_getByType_set_var", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nextra[\"n\"] = \"a.gradle.kts\"\nval key = \"n\"\nextensions.getByType<ExtraPropertiesExtension>().set(key, \"z.gradle.kts\")\nval n: String by extra\ninclude(\"a\")\nproject(\":a\").buildFileName = n\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "-", "a/z.gradle.kts": "-"}},
		{name: "V23_kt_getByName_set_var", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nextra[\"n\"] = \"a.gradle.kts\"\nval key = \"n\"\n(extensions.getByName(\"ext\") as ExtraPropertiesExtension).set(key, \"z.gradle.kts\")\nval n: String by extra\ninclude(\"a\")\nproject(\":a\").buildFileName = n\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "-", "a/z.gradle.kts": "-"}},
		{name: "X02_kt_getByType_set_var_props", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval key = \"bn\"\nextensions.getByType<ExtraPropertiesExtension>().set(key, \"z.gradle.kts\")\ninclude(\"a\")\nval bn: String by settings\nproject(\":a\").buildFileName = bn\n", props: "libv=1.0\nbn=a.gradle.kts\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "FAIL", "a/z.gradle.kts": "-"}},
		{name: "X05_binding_getVariables_put_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\nbinding.getVariables().put(key, 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// V-4: a held map's entries changed by a closure the iteration call takes
// by name (def f = { it.value = .. }; cfg.each(f)), or in its closure by a
// subscript assignment or a scope call on the parameter (e['value'] = ..,
// it.with { value = .. }). Gradle 9.9.3: a/z.gradle (or-v1.txt V29, V30;
// or-v3.txt X06).
func TestWB6V4EntryWritesByNameSubscriptOrScopeUntrustTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "V29_each_closure_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ndef f = { it.value = 'z.gradle' }\ncfg.each(f)\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "V30_each_entry_subscript", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { e -> e['value'] = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "X06_map_each_it_with", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { it.with { value = 'z.gradle' } }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// V-5 and what must still work: a dotted write in a held list's read
// closure whose root is not the closure's parameter (mods.each {
// gradle.ext.seen = it }, W05) changes no entry of the list: Gradle 9.9.3
// reads a/a.gradle (or-v3.txt W05), as 0.29.323 did. A Kotlin read of a
// gradle.properties name with no write (X03, a/a.gradle.kts; the
// property("libv") row is not given, as in 0.29.323), a dotted write in such
// a closure under a named parameter whose root is not that parameter, and
// hibernate's settings.ext.find(name) (a read;
// r29/real/hibernate_hibernate-orm) keep the settings trusted.
func TestWB6V5ReadsAndOtherWritesInAReadClosureKeepTheNamesTrusted(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "W05_held_scalar_each_closure_dotted", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef mods = ['a']\nmods.each { include it }\nmods.each { gradle.ext.seen = it }\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
		{name: "X03_kt_control_props", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\ninclude(\"a\")\nval bn: String by settings\nproject(\":a\").buildFileName = bn\n", props: "libv=1.0\nbn=a.gradle.kts\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "com.example:lib:1.0/", "a/z.gradle.kts": "-"}},
		{name: "v5_named_param_other_dotted", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef mods = ['a']\nmods.each { m -> gradle.ext.seen = m }\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
		{name: "v5_ext_find_name", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef settingName = 'x'\nString overridden = settings.ext.find(settingName)\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
	})
}

// Fixer 15's shapes around V-1 to V-5 (WB/fix15/or/f15.json, f15b.json,
// f15c.json; Gradle 9.9.3, WB/fix15/or/oracle-f15.txt, oracle-f15b.txt,
// oracle-f15c.txt): a call on the binding inside an interpolation that is
// not a keyed write ("${binding.variables.putAll([n: ..])}", g01:
// a/z.gradle), a getter root written through (getBinding().variables.n =
// .., f01: a/z.gradle), a
// parameter of an enclosing read closure written from a closure inside it
// (it, f04 and f08; e, f07: a/z.gradle) untrust the settings. The accepted
// cost of V-1's broad rule: a for-in over a held list (f03) untrusts too,
// where Gradle reads a/a.gradle and b/b.gradle (the children loop's names
// are then not read: 0.29.316's answer). A closure's parameter is bound only
// inside it: a later closure's write through the same name, there not a
// parameter, changes no entry (g02: a/a.gradle).
func TestWB6VFixerShapes(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "g01_gs_binding_putAll", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nprintln \"${binding.variables.putAll([n: 'z.gradle'])}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "g02_param_scope_ends", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef mods = ['a']\nmods.each { gradle -> println gradle.toString() }\nmods.each { gradle.ext.seen = it }\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
		{name: "f01_getBinding_variables_n", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ngetBinding().variables.n = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "f04_nested_it_outer", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { ['x'].each { y -> it.value = 'z.gradle' } }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "f07_nested_outer_param", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ndef xs = ['x']\ncfg.each { e -> xs.each { y -> e.value = 'z.gradle' } }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "f08_nested_outer_it", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ndef xs = ['x']\ncfg.each { xs.each { y -> it.value = 'z.gradle' } }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "f03_for_in_list_include", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nfor (m in mods) { include m }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-"}},
	})
}

// gradleClosureParams' edges (V-4, V-5): the names before a closure's ->,
// it when none is written, not known past gradleParamTokens.
func TestWB6VClosureParams(t *testing.T) {
	long := "{ " + strings.Repeat("p, ", gradleParamTokens) + "q -> }"
	for _, c := range []struct {
		src   string
		want  string
		known bool
	}{
		{"{ e -> e.value = 1 }", "e", true},
		{"{ k, v -> }", "k v", true},
		{"{ (k, v) -> }", "k v", true},
		{"{ Map.Entry<String, String> e -> }", "Map.Entry String String e", true},
		{"{\n  e ->\n }", "e", true},
		{"{ it.value = 1 }", "it", true},
		{"{ include it }", "it", true},
		{"{ -> }", "it", true},
		{long, "", false},
	} {
		toks := gradleTokens(c.src)
		got, known := gradleClosureParams(toks, 0)
		if strings.Join(got, " ") != c.want || known != c.known {
			t.Errorf("%q: %q (known %v); want %q (known %v)", c.src, got, known, c.want, c.known)
		}
	}
	// A parameter list past the bound binds every name: a dotted write in
	// its closure is an entry's, as 0.29.324 read any dotted write there.
	wb2hCheck(t, []wb2hCase{
		{name: "v5_params_past_the_bound", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.inject(0) { " + strings.Repeat("Object ", gradleParamTokens) + "acc, e -> e.value = 'z.gradle'; acc }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// The scans V-1 to V-5 added are linear and charged: nested read closures
// whose parameters are written at every depth, many closures with long
// parameter lists, for-in headers, keyed writes inside interpolations and
// through chained receivers. Twice the statements costs about twice the
// work (an equal-baseline comparison: each shape against itself), within
// the work bound. (100,000 of each read in under a second with the reader:
// WB/fix15/hy.)
func TestWB6VScansAreLinear(t *testing.T) {
	named := "include 'a'\nproject(':a').buildFileName = 'a.gradle'\ndef cfg = [a: 'x']\n"
	shapes := map[string]func(n int) string{
		"nested parameters": func(n int) string {
			return named + strings.Repeat("cfg.each { e ->\n e.x = 1\n", n) + strings.Repeat("}\n", n)
		},
		"long parameter lists": func(n int) string {
			return named + strings.Repeat("cfg.each { "+strings.Repeat("p, ", 30)+"q -> q.x = 1 }\n", n)
		},
		"for-in headers":    func(n int) string { return named + strings.Repeat("for (e in cfg) { e.x = 1 }\n", n) },
		"interpolated sets": func(n int) string { return named + strings.Repeat("println \"${ext.set('n', 'z')}\"\n", n) },
		"chained sets":      func(n int) string { return named + strings.Repeat("extensions.getByName('ext').set(k, 'z')\n", n) },
		"named closures":    func(n int) string { return named + "def f = {}\n" + strings.Repeat("cfg.each(f)\n", n) },
	}
	for name, shape := range shapes {
		work := func(n int) int {
			root := gradleWriteFiles(t, map[string]string{"settings.gradle": shape(n), "build.gradle": "", "a/a.gradle": "dependencies { implementation 'g:a:1.0' }\n"})
			start := time.Now()
			d, _, w := gradleWork(t, root, "a/a.gradle")
			if el := time.Since(start); el > 10*time.Second {
				t.Errorf("%s x %d: %v", name, n, el)
			}
			if errors.Is(d.Failure, errGradleBuildTooCostly) {
				t.Errorf("%s x %d: refused by the work bound", name, n)
			}
			return w
		}
		w1, w2 := work(3000), work(6000)
		if w2 > 3*w1 {
			t.Errorf("%s: work %d for 3,000, %d for 6,000; want about twice", name, w1, w2)
		}
	}
}

// Fixer 15's shapes for the mutation proofs (WB/fix15/or/f15d.json to
// f15f.json; Gradle 9.9.3, WB/fix15/or/oracle-f15d.txt to oracle-f15f.txt):
// the binding reached through its getter and given to a closure
// (getBinding().with { setVariable(key, ..) }, h06: a/z.gradle), a bare
// invokeMethod inside an interpolation (h04: a/z.gradle), a read call's
// closure written as an argument (cfg.each({ it.value = .. }), h05;
// cfg.inject(0, { acc, e -> e.value = .. }), h07: a/z.gradle; 0.29.324 read
// a/a.gradle) untrust the settings; an inject with a number for its first
// value that only reads (h01: a/a.gradle) keeps them trusted.
func TestWB6VMutationShapes(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "h06_getBinding_with_setVariable", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\ndef key = 'n'\ngetBinding().with { setVariable(key, 'z.gradle') }\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "h04_gs_bare_invokeMethod", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\nprintln \"${invokeMethod('setProperty', ['n', 'z.gradle'] as Object[])}\"\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "h05_each_paren_closure", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each({ it.value = 'z.gradle' })\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "h07_inject_closure_arg", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.inject(0, { acc, e -> e.value = 'z.gradle'; acc })\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "h01_inject_read", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\nprintln cfg.inject(0) { acc, e -> acc + 1 }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
	})
}
