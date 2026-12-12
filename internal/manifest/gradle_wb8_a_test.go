// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "testing"

// Round 8 of the whole-branch review of 0.29.315 to 0.29.326, subject A:
// custom build-file names. The fixtures are the reviewer's (WB/r8-A/fx/a1.json
// to a3.json; Gradle 9.9.3's answers in WB/r8-A/or-a1.txt to or-a3.txt) and
// fixer 19's (WB/fix19/or/f19.json; WB/fix19/or/oracle-f19.txt). None of the
// shapes is in the 544 real settings files of the corpus: each takes the
// broad rule (operator, 2026-12-12), whose answer is 0.29.316's (the named
// file claimed as failed, nothing read).

const wb8aHead = "rootProject.name='p'\ndef cfg = [a: 'a.gradle']\n"
const wb8aTail = "include 'a'\nproject(':a').buildFileName = cfg.a\n"

// wb8aUntrusted: Gradle 9.9.3 reads a/z.gradle; the reader gives 0.29.316's
// answer, a/a.gradle claimed as failed.
func wb8aUntrusted(name, body string) wb2hCase {
	return wb2hCase{name: name, settingsFile: "settings.gradle", settings: wb8aHead + body + wb8aTail,
		projects: []string{"a/a.gradle", "a/z.gradle"},
		want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}}
}

// wb8aRead: Gradle 9.9.3 reads a/a.gradle, and so does the reader.
func wb8aRead(name, body string) wb2hCase {
	return wb2hCase{name: name, settingsFile: "settings.gradle", settings: wb8aHead + body + wb8aTail,
		projects: []string{"a/a.gradle", "a/z.gradle"},
		want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/z.gradle": "-"}}
}

// A8-1: a read call given a closure by name took its receiver's root from
// the callee's own token only, so a chain over ?. or a line end escaped
// (A01, A02, A19; F05: ?. after a line end). Gradle 9.9.3 reads a/z.gradle
// (or-a1.txt; oracle-f19.txt F05).
func TestWB8A1AReadCallGivenANameThroughAChainUntrusts(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		wb8aUntrusted("A01_safe_byname", "def f = { it.value = 'z.gradle' }\ncfg?.each(f)\n"),
		wb8aUntrusted("A02_nl_chain_byname", "def f = { it.value = 'z.gradle' }\ncfg\n    .each(f)\n"),
		wb8aUntrusted("A19_cmd_safe_byname", "def f = { it.value = 'z.gradle' }\ncfg?.each f\n"),
		wb8aUntrusted("F05_nl_safe_chain", "def f = { it.value = 'z.gradle' }\ncfg\n    ?.each(f)\n"),
	})
}

// A8-2: inside a read closure, a name given to a read call over a parameter
// or a list literal was exempt (A08, A20, A21; F04: the command form).
// Gradle 9.9.3 reads a/z.gradle (or-a1.txt; oracle-f19.txt F04).
func TestWB8A2InAReadClosureANameGivenToAReadCallUntrusts(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		wb8aUntrusted("A08_nested_list_byname", "def f = { it.value = 'z.gradle' }\ncfg.each { e -> [e].each(f) }\n"),
		wb8aUntrusted("A20_nested_e_each_byname", "def f = { it.value = 'z.gradle' }\ncfg.each { e -> e.each(f) }\n"),
		wb8aUntrusted("A21_nested_it_find_byname", "def f = { it.value = 'z.gradle' }\ncfg.each { [it].find(f) }\n"),
		wb8aUntrusted("F04_mark_list_cmd", "def f = { it.value = 'z.gradle' }\ncfg.each { e -> [e].each f }\n"),
	})
}

// A8-3: a name or a closure inside parentheses or a ternary within a read
// call's arguments was not "given" (A03, A04, A12, A13; F01: a ternary in
// the command form; F02: ?. and parentheses; F03, F06: a parameter in a
// ternary given to a method, in parentheses and in the command form).
// Gradle 9.9.3 reads a/z.gradle (or-a1.txt; oracle-f19.txt).
func TestWB8A3ANameAnywhereInAReadCallsArgumentsUntrusts(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		wb8aUntrusted("A03_paren_byname", "def f = { it.value = 'z.gradle' }\ncfg.each((f))\n"),
		wb8aUntrusted("A04_ternary_byname", "def f = { it.value = 'z.gradle' }\ncfg.each(true ? f : null)\n"),
		wb8aUntrusted("A12_paren_closure", "cfg.each((({ it.value = 'z.gradle' })))\n"),
		wb8aUntrusted("A13_ternary_closure", "cfg.each(true ? { it.value = 'z.gradle' } : null)\n"),
		wb8aUntrusted("F01_cmd_ternary", "def f = { it.value = 'z.gradle' }\ncfg.each true ? f : null\n"),
		wb8aUntrusted("F02_safe_paren", "def f = { it.value = 'z.gradle' }\ncfg?.each((f))\n"),
		wb8aUntrusted("F03_mark_call_ternary", "def g(x) { x.value = 'z.gradle' }\ncfg.each { e -> g(true ? e : null) }\n"),
		wb8aUntrusted("F06_mark_cmd_ternary", "def g(x) { x.value = 'z.gradle' }\ncfg.each { e -> g true ? e : null }\n"),
	})
}

// A8-4 (a defect in round 7's gradleClosureArrow): the arrow scan walked
// past a call's "(" and took a lambda's -> inside its arguments (A09, A09b)
// for the closure's own, so it was taken for a parameter. Gradle 9.9.3 reads
// a/z.gradle (or-a1.txt). Closed by A8-3's rule, which asks no arrow: in a
// read closure, a name anywhere in the parentheses of a call other than the
// settings' own is given to it (a stop in the arrow scan was redundant
// beside it: its mutant survived every pin, so it is not made).
func TestWB8A4ALambdaInACallIsNoClosureParameterList(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		wb8aUntrusted("A09_lambda_arg", "def f(e, g) { e.value = 'z.gradle' }\ncfg.each { f(it, (x) -> x) }\n"),
		wb8aUntrusted("A09b_lambda_arg_noparen", "def f(e, g) { e.value = 'z.gradle' }\ncfg.each { f(it, x -> x) }\n"),
	})
}

// What must still work (Gradle 9.9.3 reads a/a.gradle, G01 and G06
// a/a2.gradle: oracle-f19.txt; the reader as at 0.29.326): a parameter
// included through parentheses (G01), a print of a parenthesised entry
// (G02), a literal given to a read call (G03), a parameter list over a line
// end (G04) or on the line after the brace (G05), a ternary given to
// include (G06, read as at 0.29.326: value_not_read). And the controls the
// reviewer ran: a closure given by name to a plain chain (A00, untrusted at
// 0.29.326), a reassigned entry read by a print (C04).
func TestWB8AReadsThatGiveNothingKeepTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "G01_mods_paren_include", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a']\nmods.each { m -> include(m) }\nproject(':a').buildFileName = 'a2.gradle'\n",
			projects: []string{"a/a2.gradle"},
			want:     map[string]string{"a/a2.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		wb8aRead("G02_print_nested_paren", "cfg.each { println((it.value)) }\n"),
		wb8aRead("G03_containsKey_literal", "if (cfg.containsKey('a')) { println 'x' }\n"),
		wb8aRead("G04_params_nl", "cfg.each { k,\n v -> println v }\n"),
		wb8aRead("G05_param_after_brace_nl", "cfg.each {\n    e ->\n        println e.value\n}\n"),
		{name: "G06_include_ternary", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a']\nmods.each { m -> include(m == 'a' ? m : 'a') }\nproject(':a').buildFileName = 'a2.gradle'\n",
			projects: []string{"a/a2.gradle", "a/build.gradle"},
			want:     map[string]string{"a/a2.gradle": "-", "a/build.gradle": "com.example:lib:/value_not_read com.example:other:/value_not_read"}},
		wb8aUntrusted("A00_ctrl_byname", "def f = { it.value = 'z.gradle' }\ncfg.each(f)\n"),
	})
}

// A8-5 (Low): a mention followed by a line end was taken for a read, so an
// assignment on the next line kept the earlier name's claim on a file
// Gradle does not read (C01, C02, C03; C05: two line ends). Gradle 9.9.3
// reads a/z.gradle (C02: a/a2.gradlex, absent: or-a3.txt; oracle-f19.txt
// C05); the claim is dropped (0.29.324's answer: no file claimed). A read
// over a line end keeps it (C04: println; C06: == on the next line; Gradle
// reads a/a2.gradle).
func TestWB8A5AnAssignmentOnTheNextLineIsNoRead(t *testing.T) {
	const pre = "rootProject.name='p'\ninclude 'a'\nproject(':a').buildFileName = 'a2.gradle'\n"
	c := func(name, body, a2 string) wb2hCase {
		return wb2hCase{name: name, settingsFile: "settings.gradle", settings: pre + body,
			projects: []string{"a/a2.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a2.gradle": a2, "a/z.gradle": "-"}}
	}
	wb2hCheck(t, []wb2hCase{
		c("C01_nl_assign", "project(':a').buildFileName\n    = 'z.gradle'\n", "-"),
		c("C02_nl_compound", "project(':a').buildFileName\n    += 'x'\n", "-"),
		c("C03_word_nl_assign", "project(':a').with {\n    buildFileName\n        = 'z.gradle'\n}\n", "-"),
		c("C05_two_nl_assign", "project(':a').buildFileName\n\n    = 'z.gradle'\n", "-"),
		c("C04_ctrl_read", "println project(':a').buildFileName\n", "FAIL"),
		c("C06_nl_eq_compare", "println(project(':a').buildFileName\n    == 'x')\n", "FAIL"),
	})
}
