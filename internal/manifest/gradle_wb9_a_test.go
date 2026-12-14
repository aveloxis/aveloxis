// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// Round 9 of the whole-branch review of 0.29.315 to 0.29.327, subject A:
// custom build-file names. The fixtures are the reviewer's (WB/r9-A/fx/g2.json,
// g8.json; Gradle 9.9.3's answers in WB/r9-A/or-g2.txt, or-g8.txt) and fixer
// 21's (WB/fix21/fx/f21.json; WB/fix21/or/oracle-f21.txt). None of the shapes
// is in the 544 real settings files of the corpus: each takes the broad rule
// (operator, 2026-12-12), whose answer is 0.29.316's (the named file claimed
// as failed, nothing read). The head and tail are round 8's (wb8aHead,
// wb8aTail).

// wb9aUntrustedG: as wb8aUntrusted, with the reviewer's g8 head (a method
// that writes its argument's entry).
func wb9aUntrustedG(name, body string) wb2hCase {
	return wb8aUntrusted(name, "def g(e) { e.value = 'z.gradle' }\n"+body)
}

// A9-1: a read call's closure written on the next line (after a line end, a
// backslash and a line end, or the call's empty parentheses and a line end)
// was not attached to the call. Gradle 9.9.3 reads a/z.gradle (or-g2.txt H28,
// H29, H30).
func TestWB9A1AReadCallsClosureOnTheNextLineUntrusts(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		wb8aUntrusted("H28_backslash_closure", "cfg.each \\\n { it.value = 'z.gradle' }\n"),
		wb8aUntrusted("H29_nl_closure", "cfg.each\n{ it.value = 'z.gradle' }\n"),
		wb8aUntrusted("H30_parens_nl_closure", "cfg.each()\n{ it.value = 'z.gradle' }\n"),
		// Two line ends (fixer 21: Gradle 9.9.3 reads a/z.gradle,
		// oracle-f21.txt F21_nl2_closure).
		wb8aUntrusted("F21_nl2_closure", "cfg.each\n\n{ it.value = 'z.gradle' }\n"),
	})
}

// A9-2: a read command's arguments continued past a line end (after a
// backslash, ?, :, ?: or ,) were cut at the line end. Gradle 9.9.3 reads
// a/z.gradle (or-g2.txt H07, H20, H21, H22, H24, H26).
func TestWB9A2AReadCommandContinuedPastALineEndUntrusts(t *testing.T) {
	const f = "def f = { it.value = 'z.gradle' }\n"
	wb2hCheck(t, []wb2hCase{
		wb8aUntrusted("H07_backslash_cmd", f+"cfg.each \\\n  f\n"),
		wb8aUntrusted("H20_ternary_cmd_nl", f+"cfg.each true ?\n f : null\n"),
		wb8aUntrusted("H21_inject_comma_nl", "def f = { acc, e -> e.value = 'z.gradle'; acc }\ncfg.inject 0,\n f\n"),
		wb8aUntrusted("H22_ternary_else_nl", f+"cfg.each false ? null :\n f\n"),
		wb8aUntrusted("H24_elvis_nl", f+"cfg.each null ?:\n f\n"),
		wb8aUntrusted("H26_ternary_closure_nl", "cfg.each true ?\n { it.value = 'z.gradle' } : null\n"),
		// In a read closure, a command given a parameter over a line end
		// (fixer 21: Gradle 9.9.3 reads a/z.gradle, oracle-f21.txt
		// F21_mark_cmd_comma_nl, F21_mark_cmd_backslash).
		wb9aUntrustedG("F21_mark_cmd_comma_nl", "def h(x, e) { g(e) }\ncfg.each { h 1,\n it }\n"),
		wb9aUntrustedG("F21_mark_cmd_backslash", "cfg.each { g \\\n it }\n"),
	})
}

// A9-3: in a read closure, a command expression after a braceless if (..),
// else, for (..), while (..) was not given its arguments. Gradle 9.9.3 reads
// a/z.gradle (or-g8.txt S04 to S07; S00 to S02 and S08, untrusted before, kept).
func TestWB9A3InAReadClosureACommandAfterAControlHeadUntrusts(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		wb9aUntrustedG("S00_ctrl_cmd_in_closure", "cfg.each { g it }\n"),
		wb9aUntrustedG("S01_semicolon_cmd_in_closure", "cfg.each { def x = 1; g it }\n"),
		wb9aUntrustedG("S02_semicolon_cmd_in_closure_param", "cfg.each { e -> def x = 1; g e }\n"),
		wb9aUntrustedG("S04_if_cmd_in_closure", "cfg.each { if (true) g it }\n"),
		wb9aUntrustedG("S05_else_cmd_in_closure", "cfg.each { if (false) println 'x' else g it }\n"),
		wb9aUntrustedG("S06_for_cmd_in_closure", "cfg.each { e -> for (i in [1]) g e }\n"),
		wb9aUntrustedG("S07_while_cmd_in_closure", "cfg.each { e -> def n = 1; while (n-- > 0) g e }\n"),
		wb9aUntrustedG("S08_ifelse_top_read_cmd", "if (false) println 'x' else cfg.each { g it }\n"),
	})
}

// The rest of round 9's untrusted shapes (fixer 21; Gradle 9.9.3 reads
// a/z.gradle, oracle-f21.txt): a command after case ..: in a read closure
// (A9-3), and a read call's closure after its parentheses and a line end
// when the call is given an argument (A9-1).
func TestWB9AMoreShapesUntrust(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		wb9aUntrustedG("F21_mark_case_cmd", "cfg.each { switch (1) { case 1: g it } }\n"),
		wb8aUntrusted("F21_inject_parens_nl_closure", "cfg.inject(0)\n{ acc, e -> e.value = 'z.gradle'; acc }\n"),
	})
}

// What must still work (Gradle 9.9.3 reads a/a.gradle: oracle-f21.txt P01
// to P09, oracle-f21b.txt P10; the reader as at 0.29.327): a brace on the
// line after a condition (P01, P05), an operator at a line end with nothing
// given to a read (P02, P06, P10: a backslash), a print after a braceless
// if, else or for in a read closure (P03, P04, P07: println gives nothing),
// a read call's closure on the next line, or in a ternary continued over a
// line end, that writes no entry (P08, P09).
func TestWB9AReadsThatGiveNothingKeepTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		wb8aRead("P01_if_brace_nl", "if (cfg.a)\n{ println 'x' }\n"),
		wb8aRead("P02_print_ternary_nl", "println true ?\n cfg.a : null\n"),
		wb8aRead("P03_mark_if_println", "cfg.each { if (it.value) println it.value }\n"),
		wb8aRead("P04_mark_else_println", "cfg.each { e -> if (false) println 'x' else println e.value }\n"),
		wb8aRead("P05_size_nl_brace", "if (cfg.size() > 0)\n{ println 'y' }\n"),
		wb8aRead("P06_mark_print_plus_nl", "cfg.each { println 'x' +\n it.value }\n"),
		wb8aRead("P07_mark_for_println", "cfg.each { e -> for (i in [1]) println e.value }\n"),
		wb8aRead("P08_read_cmd_ternary_closure_print", "cfg.each true ?\n { println it.value } : null\n"),
		wb8aRead("P09_each_nl_brace_print", "cfg.each\n{ println it.value }\n"),
		wb8aRead("P10_print_backslash", "println 'x' + \\\n cfg.a\n"),
	})
}

// wb9aDeepAnswers is wb2hAnswers with the whole build (gradle.properties
// too) under dir, a path below the test's temporary directory.
func wb9aDeepAnswers(t *testing.T, dir, settings string, projects []string) map[string]string {
	t.Helper()
	files := map[string]string{path.Join(dir, "settings.gradle"): settings, path.Join(dir, "gradle.properties"): "libv=1.0\n"}
	for _, p := range projects {
		files[path.Join(dir, p)] = wb2hProject(p)
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	defer w.Close()
	got := map[string]string{}
	for _, rel := range projects {
		d := w.Read(filepath.Join(root, filepath.FromSlash(path.Join(dir, rel))), Options{DevBuildDeps: true})
		var rows []string
		for _, x := range d.Deps {
			rows = append(rows, x.Name+":"+x.Version+"/"+x.VersionReason)
		}
		sort.Strings(rows)
		got[rel] = fmt.Sprintf("claimed=%v failure=%v %s", d.Claimed, d.Failure, strings.Join(rows, " "))
	}
	return got
}

// A9-4 (Low): a list held at most the settings file's own bytes, so a value
// not written in the file (the clone's $rootDir; a local used ten times)
// made the answer hang on the clone path's length. Gradle 9.9.3 reads
// x/build.gradle (oracle-f21b.txt L3h), as 0.29.316 did; 0.29.327 left both
// files value_not_read under a long path. L1h: ten values of 51 bytes from
// one local, in a 292-byte file: 0.29.316's answer (each project's
// build.gradle read with versions; the loop's names are not followed),
// which 0.29.327 left value_not_read at any path.
func TestWB9A4AListHoldsAValueTheFileDoesNotWrite(t *testing.T) {
	const l3 = "rootProject.name='p'\ndef dirs = [\"$rootDir/x\"]\ninclude 'a'\ndirs.each { project(':a').projectDir = file(it) }\n"
	deep := strings.Repeat("d", 120) + "/" + strings.Repeat("e", 120) + "/" + strings.Repeat("f", 120)
	const read = "claimed=true failure=<nil> com.example:lib:1.0/ com.example:other:1.0/"
	for _, dir := range []string{"s", deep} {
		got := wb9aDeepAnswers(t, dir, l3, []string{"a/build.gradle", "x/build.gradle"})
		if got["x/build.gradle"] != read {
			t.Errorf("L3h under %d bytes: x/build.gradle %q; want %q", len(dir), got["x/build.gradle"], read)
		}
		if want := "claimed=true failure=<nil> com.example:lib:/not_a_project com.example:other:/not_a_project"; got["a/build.gradle"] != want {
			t.Errorf("L3h under %d bytes: a/build.gradle %q; want %q", len(dir), got["a/build.gradle"], want)
		}
	}
	m := strings.Repeat("m", 50)
	var items []string
	var projects []string
	for i := 0; i < 10; i++ {
		items = append(items, fmt.Sprintf("\"${pre}%d\"", i))
		projects = append(projects, fmt.Sprintf("%s%d/build.gradle", m, i), fmt.Sprintf("%s%d/%s%d.gradle", m, i, m, i))
	}
	l1 := "rootProject.name='p'\ndef pre = '" + m + "'\ndef mods = [" + strings.Join(items, ", ") + "]\nmods.each { include it }\nmods.each { project(\":$it\").buildFileName = \"${it}.gradle\" }\n"
	got := wb9aDeepAnswers(t, "s", l1, projects)
	for i := 0; i < 10; i++ {
		if b := fmt.Sprintf("%s%d/build.gradle", m, i); got[b] != read {
			t.Errorf("L1h: %s %q; want %q", b, got[b], read)
		}
	}
}
