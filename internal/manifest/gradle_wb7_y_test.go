// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "testing"

// Round 7 of the whole-branch review of 0.29.315 to 0.29.325, subject Y:
// custom build-file names. The fixtures are the reviewer's (WB/r7-Y/fx/y1.json;
// Gradle 9.9.3's answers in WB/r7-Y/or-y1.txt) and fixer 17's
// (WB/fix17/or/f17.json; WB/fix17/or/oracle-f17.txt). None of the shapes is
// in the 544 real settings files of the corpus: each takes the broad rule
// (operator, 2026-12-12), whose answer is 0.29.316's (the named file claimed
// as failed, nothing read).

// Y-1 (a regression of round 6's V-5 against 0.29.324): a held map's entry
// written through a name the closure's parameter reached (an alias, a list
// of it, a closure given it, a default value, a typed alias,
// eachWithIndex). Gradle 9.9.3 reads a/z.gradle in each (or-y1.txt);
// 0.29.325 read a/a.gradle with versions. V-5's model of parameters is
// reverted to 0.29.324's broad rule: any dotted write or setter in a read
// call's closure over a held name.
func TestWB7Y1AWriteInAReadClosureUntrustsWhateverItsRoot(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "Y01_alias", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { e -> def x = e; x.value = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Y02_list_each", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { e -> [e].each { it.value = 'z.gradle' } }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Y04_closure_call", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { e -> def f = { x -> x.value = 'z.gradle' }; f(e) }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Y06_default_param", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { e = null -> e.value = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Y08_it_alias", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { def x = it; x.value = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Y23_alias_typed", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { Map.Entry e -> Map.Entry x = e; x.value = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Y25_withIndex_alias", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.eachWithIndex { e, i -> def x = e; x.setValue('z.gradle') }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// Y-2 (0.29.324 the same): the read calls that take a closure by name were
// the iterations only (cfg.toSorted(f), cfg.inject(0, f): Y10, y52), and in
// a read closure a write through a read closure inside it over another
// receiver (e.each { it.value = .. }, e.collect: Y03, Y22; [e].collect {
// it.setValue(..) }: y51), a quoted property (e.'value' = ..: Y07), the
// parameter passed to a method (f(it): Y09; f x after a closure's ->, y57,
// WB/fix17/or/oracle-f17b.txt), an alias's subscript (y50) and
// ++ or -- (Y13, y54) were missed. Gradle 9.9.3 reads a/z.gradle (Y13:
// a/a.gradlf, y54: a/a.gradld, neither present) in each.
func TestWB7Y2EveryWayAnEntryIsReachedUntrustsTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "Y03_obj_each", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { e -> e.each { it.value = 'z.gradle' } }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Y07_quoted_prop", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { e -> e.'value' = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Y09_method", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ndef f(e) { e.value = 'z.gradle' }\ncfg.each { f(it) }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Y10_toSorted_byname", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle', b: 'b.gradle']\ndef f = { it.value = 'z.gradle'; 0 }\ncfg.toSorted(f)\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Y13_incr", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { it.value++ }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "Y22_obj_collect", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { e -> e.collect { it.value = 'z.gradle' } }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "y50_subscript_alias", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { def x = it; x['value'] = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "y51_listOf_param", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { e -> [e].collect { it.setValue('z.gradle') } }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "y52_inject_byname", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ndef f = { acc, e -> e.value = 'z.gradle'; acc }\ncfg.inject(0, f)\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "y54_decr_subscript", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { it['value']-- }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "y57_method_cmd_after_arrow", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ndef f(e) { e.value = 'z.gradle' }\ncfg.each { x -> f x }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// What must still work: a held map read and never written (Y00b), a held
// list of strings included by a named parameter (Y43), a read closure that
// only reads its entries (y55: println it.value; y56: a local of it; y58:
// inject's parameters acc, e, which are no command expression,
// WB/fix17/or/oracle-f17b.txt):
// Gradle 9.9.3 reads a/a.gradle (Y43: a/a2.gradle), and so does the reader.
func TestWB7YReadClosuresThatOnlyReadKeepTheNamesTrusted(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "Y00b_control_none", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
		{name: "Y43_each_list_strings_param", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a']\nmods.each { m -> include m }\nproject(':a').buildFileName = 'a2.gradle'\n",
			projects: []string{"a/a2.gradle"},
			want:     map[string]string{"a/a2.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		{name: "y55_read_closure_print", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { println it.value }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
		{name: "y56_read_closure_local", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\ncfg.each { def v = it.value; println v }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
		{name: "y58_inject_params_read", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\nprintln cfg.inject(0) { acc, e -> acc + e.value.size() }\ninclude 'a'\nproject(':a').buildFileName = cfg.a\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}},
	})
}

// Y-3 (a regression of round 6's X-2, Low): a later mention took for a read
// kept a decided name's claim on a file Gradle does not read, carried every
// cycle: project(':a').buildFileName -= 'a' (C01, C32), *= (c42), a prefix
// ++ (c41), invokeMethod('setBuildFileName', ..) (C02),
// metaClass.setProperty(.., 'buildFileName', ..) (C34), and the name held in
// a local and used as a key (c40). Gradle 9.9.3 reads a/z.gradle (c41:
// a/a2.gradlf); the claim is dropped (0.29.324's answer: no file claimed).
func TestWB7Y3OnlyAProvenReadKeepsAClaim(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "C01_minus_assign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'az.gradle'\nproject(':a').buildFileName -= 'a'\n",
			projects: []string{"a/az.gradle", "a/z.gradle"},
			want:     map[string]string{"a/az.gradle": "-", "a/z.gradle": "-"}},
		{name: "C02_invokeMethod", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\nproject(':a').invokeMethod('setBuildFileName', 'z.gradle')\n",
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "-", "a/z.gradle": "-"}},
		{name: "C32_mult_assign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'z.gradle.gradle'\nproject(':a').buildFileName -= '.gradle'\n",
			projects: []string{"a/z.gradle", "a/z.gradle.gradle"},
			want:     map[string]string{"a/z.gradle": "-", "a/z.gradle.gradle": "-"}},
		{name: "C34_metaclass_setProperty", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\nproject(':a').metaClass.setProperty(project(':a'), 'buildFileName', 'z.gradle')\n",
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "-", "a/z.gradle": "-"}},
		{name: "c40_string_via_local", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\ndef k = 'buildFileName'\nproject(':a')[k] = 'z.gradle'\n",
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "-", "a/z.gradle": "-"}},
		{name: "c41_prefix_incr", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\n++project(':a').buildFileName\n",
			projects: []string{"a/a2.gradle", "a/a2.gradlf", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "-", "a/a2.gradlf": "-", "a/z.gradle": "-"}},
		{name: "c42_times_assign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'z.gradle'\nproject(':a').buildFileName *= 1\n",
			projects: []string{"a/z.gradle"},
			want:     map[string]string{"a/z.gradle": "-"}},
	})
}

// What must still work (Y-3): a later mention in a proven read form keeps
// the claim (the control C00; a value read, printed or compared, k01 to
// k03; a string printed or compared, k04 to k06; a local of the name, k07).
// Gradle 9.9.3 reads a/a2.gradle in each; the settings are untrusted
// (rootProject.setBuildFileName), so a/a2.gradle is claimed as failed.
func TestWB7Y3AProvenReadKeepsTheClaim(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "C00_claim_control", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\n",
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "k01_later_read_assign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\ndef x = project(':a').buildFileName\nprintln x\n",
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "k02_later_print", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\nprintln project(':a').buildFileName\n",
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "k03_later_compare", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\nif (project(':a').buildFileName == 'x') { println 'y' }\n",
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "k04_print_string", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\nprintln 'buildFileName'\n",
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "k05_compare_string", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\nif ('buildFileName' == 'x') { println 'y' }\n",
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "k06_print_paren_string", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\nprintln('buildFileName')\n",
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "k07_local_decl", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nrootProject.setBuildFileName('build.gradle')\nproject(':a').buildFileName = 'a2.gradle'\ndef buildFileName = 'q.gradle'\nprintln buildFileName\n",
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}
