// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The whole-branch review of 0.29.315 to 0.29.321, round 3, J-1 to J-3 and
// L-1: settings that change a value the walk holds, by a form it did not
// count, were trusted, and a custom build-file name read from the stale
// value stored the wrong file's rows with versions (a/a.gradle where Gradle
// 9.9.3 reads a/z.gradle; c/c.gradle for a c Gradle never includes). Such
// settings are now untrusted (valuesMayChange), so 0.29.316's answer
// stands: it reads none of the named files. L-1: each file the names gave
// (other than build.gradle, build.gradle.kts) is claimed as a failed
// manifest, so the rows an earlier collection stored for it are kept, not
// deleted as fixed. Gradle's answers: WB/r3-J/or1.txt, or2.txt, or3.txt,
// orf.txt and WB/fix6/fx/oracle-fx6a.txt to oracle-fx6d.txt; the fixtures are the reviewer's
// (WB/r3-J/fx/j.json, k.json, l.json).

const wb3Read = "com.example:lib:1.0/ com.example:other:1.0/"

func wb3ZCase(name, settings string) wb2hCase {
	return wb2hCase{name: name, settingsFile: "settings.gradle", settings: settings,
		projects: []string{"a/a.gradle", "a/z.gradle"},
		want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}}
}

// J-1: ext.n (and gradle.ext.n) written where the walk's assignment arm
// did not apply it, or by a literal-named form. Gradle 9.9.3 evaluates
// a/z.gradle in every case; the old value named a/a.gradle.
func TestWB3SettingsExtWrittenOutsideTheWalkUntrustsTheNames(t *testing.T) {
	const pre = "rootProject.name='p'\next.n = 'a.gradle'\n"
	const post = "include 'a'\nproject(':a').buildFileName = n\n"
	wb2hCheck(t, []wb2hCase{
		wb3ZCase("J05_ext_set", pre+"ext.set('n', 'z.gradle')\n"+post),
		wb3ZCase("J06_setProperty", pre+"setProperty('n', 'z.gradle')\n"+post),
		wb3ZCase("J09_closure_ext", pre+"def f = { ext.n = 'z.gradle' }\nf()\n"+post),
		wb3ZCase("J11_method_ext", pre+"void setup() { ext.n = 'z.gradle' }\nsetup()\n"+post),
		wb3ZCase("J24_ext_subscript", pre+"ext['n'] = 'z.gradle'\n"+post),
		wb3ZCase("J25_settings_ext", pre+"settings.ext.n = 'z.gradle'\n"+post),
		wb3ZCase("J31_try_ext", pre+"try { ext.n = 'z.gradle' } catch (e) { }\n"+post),
		wb3ZCase("J41_ext_quoted", pre+"ext.'n' = 'z.gradle'\n"+post),
		wb3ZCase("J44_settings_with_ext", pre+"settings.with { ext.n = 'z.gradle' }\n"+post),
		wb3ZCase("K07_times_ext", pre+"1.times { ext.n = 'z.gradle' }\n"+post),
		wb3ZCase("K15_ext_n_in_loop_closure_var", pre+"def c = { ext.n = 'z.gradle' }\n['x'].each { c() }\n"+post),
		wb3ZCase("L06_ext_setProperty", pre+"ext.setProperty('n', 'z.gradle')\n"+post),
		// A computed name: any name (WB/fix6/fx/oracle-fx6c.txt).
		wb3ZCase("J1_computed_set", "rootProject.name='p'\ndef k = 'n'\next.n = 'a.gradle'\next.set(\"${k}\", 'z.gradle')\n"+post),
		wb3ZCase("K05_gext_subscript", "rootProject.name='p'\ngradle.ext.n = 'a.gradle'\ngradle.ext['n'] = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = gradle.ext.n\n"),
		wb3ZCase("L05_gext_in_closure", "rootProject.name='p'\ngradle.ext.n = 'a.gradle'\ndef f = { gradle.ext.n = 'z.gradle' }\nf()\ninclude 'a'\nproject(':a').buildFileName = gradle.ext.n\n"),
		// The accepted cost: an ext write in a block whose own ext it is.
		// Gradle 9.9.3 evaluates a/a.gradle (J32, J45), which 0.29.321 read
		// and this reader now withholds (a lost precision).
		wb3ZCase("J32_drm_ext", pre+"dependencyResolutionManagement { ext.n = 'z.gradle' }\n"+post),
		wb3ZCase("J45_buildCache_ext", pre+"buildCache { ext.n = 'z.gradle' }\n"+post),
	})
}

// J-2: a list the walk holds changed by a call it does not count. Gradle
// 9.9.3 includes a and b only; the walk's list still held c. 0.29.316's
// answer reads none of the loop-named files, and claims none (round 4 of
// the review of 0.29.315 to 0.29.322, Q-1: 0.29.316 named no loop file;
// a claimed c/c.gradle Gradle never reads was carried forever).
func TestWB3SettingsListChangedByACallUntrustsTheNames(t *testing.T) {
	const loop = "mods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n"
	abc := []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"}
	all := map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}
	c := func(name, settings string) wb2hCase {
		return wb2hCase{name: name, settingsFile: "settings.gradle", settings: settings, projects: abc, want: all}
	}
	wb2hCheck(t, []wb2hCase{
		c("J16_removeIf_children", "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nmods.removeIf { it == 'c' }\n"+loop),
		c("J17_removeAt_children", "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nmods.removeAt(2)\n"+loop),
		c("J18_removeLast_children", "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nmods.removeLast()\n"+loop),
		c("J19_pop_children", "rootProject.name='p'\ndef mods = ['c', 'a', 'b']\nmods.pop()\n"+loop),
		c("K11_removeElement", "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nmods.removeElement('c')\n"+loop),
		c("K12_subList_clear", "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nmods.subList(2, 3).clear()\n"+loop),
		c("K16_list_ext_set", "rootProject.name='p'\next.mods = ['a', 'b', 'c']\next.set('mods', ['a', 'b'])\n"+loop),
		// A call chained on a call that returns the list itself, and the
		// list passed to a closure, with and without parentheses (Gradle
		// 9.9.3 includes a and b: WB/fix6/fx/oracle-fx6b.txt).
		c("J2_chain", "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nmods.each { }.removeAll { it == 'c' }\n"+loop),
		c("J2_closure_cmd_arg", "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\ndef drop = { x, l -> l.remove(x) }\ndrop 'c', mods\n"+loop),
		c("J2_closure_paren_arg", "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\ndef drop = { x, l -> l.remove(x) }\ndrop('c', mods)\n"+loop),
		// A safe, a spread and a next-line call (Gradle 9.9.3 includes a
		// and b, nothing, and a and b: oracle-fx6d.txt).
		c("P1_safe_call", "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nmods?.removeIf { it == 'c' }\n"+loop),
		c("P2_spread_call", "rootProject.name='p'\ndef mods = [['a'], ['b'], ['c']]\nmods*.clear()\n"+loop),
		c("P9_multiline_call", "rootProject.name='p'\ndef mods = ['a', 'b', 'c']\nmods\n    .removeIf { it == 'c' }\n"+loop),
		// A command expression's first argument (Gradle 9.9.3 includes a
		// only: oracle-fx6b.txt).
		{name: "J2_cmd_arg", settingsFile: "settings.gradle", projects: abc,
			settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nCollections.fill mods, 'a'\n" + loop,
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		// The held name passed to a call: the walk's list named c, never b.
		{name: "J20_collections_children", settingsFile: "settings.gradle", projects: abc,
			settings: "rootProject.name='p'\ndef mods = ['a', 'c']\nCollections.replaceAll(mods, 'c', 'b')\n" + loop,
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
	})
}

// J-3: a typed declaration of a gradle.properties name, which the walk does
// not apply, made it read the property's value. Gradle 9.9.3 evaluates
// the declared z file (K08, K09); K10 is the same through ext.set.
func TestWB3SettingsTypedDeclarationOfAPropertyUntrustsTheNames(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "K08_props_typed_local", settingsFile: "settings.gradle", props: "libv=1.0\nbn=a.gradle\n",
			settings: "rootProject.name='p'\nString bn = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = bn\n",
			projects: []string{"a/a.gradle", "a/z.gradle"}, want: map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		{name: "K09_kt_props_typed_val", settingsFile: "settings.gradle.kts", props: "libv=1.0\nbn=a.gradle.kts\n",
			settings: "rootProject.name=\"p\"\nval bn: String = \"z.gradle.kts\"\ninclude(\"a\")\nproject(\":a\").buildFileName = bn\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"}, want: map[string]string{"a/a.gradle.kts": "FAIL", "a/z.gradle.kts": "-"}},
		{name: "K10_props_ext_set", settingsFile: "settings.gradle", props: "libv=1.0\nbn=a.gradle\n",
			settings: "rootProject.name='p'\next.set('bn', 'z.gradle')\ninclude 'a'\nproject(':a').buildFileName = bn\n",
			projects: []string{"a/a.gradle", "a/z.gradle"}, want: map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// What must still work: the forms the walk applies, and the reads and
// calls that change nothing, keep the settings trusted. Each answer is
// Gradle 9.9.3's (J34, J40, K14: WB/r3-J/or2.txt, or3.txt; the T cases:
// WB/fix6/fx/oracle-fx6a.txt, oracle-fx6c.txt).
func TestWB3SettingsAppliedWritesAndReadsKeepTheNames(t *testing.T) {
	z := map[string]string{"a/a.gradle": "-", "a/z.gradle": wb3Read}
	loop := "rootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n"
	wb2hCheck(t, []wb2hCase{
		{name: "J34_props_ext_override", settingsFile: "settings.gradle", projects: []string{"a/a.gradle", "a/z.gradle"}, want: z,
			settings: "rootProject.name='p'\next.bn = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = bn\n"},
		{name: "J40_ext_in_if_block_true", settingsFile: "settings.gradle", projects: []string{"a/a.gradle", "a/z.gradle"}, want: z,
			settings: "rootProject.name='p'\next.n = 'a.gradle'\nif (true) { ext.n = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = n\n"},
		{name: "K14_props_def_local", settingsFile: "settings.gradle", props: "libv=1.0\nbn=a.gradle\n", projects: []string{"a/a.gradle", "a/z.gradle"}, want: z,
			settings: "rootProject.name='p'\ndef bn = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = bn\n"},
		{name: "T1_read_only_calls", settingsFile: "settings.gradle", projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			settings: "rootProject.name='p'\ndef mods = ['a', 'b']\nif (mods.contains('a')) { println mods.size() }\nmods.each { include it }\n" + loop,
			want:     map[string]string{"a/a.gradle": wb3Read, "b/b.gradle": wb3Read, "c/c.gradle": "-"}},
		{name: "T2_closure_decl_other", settingsFile: "settings.gradle", projects: []string{"a/a.gradle", "a/z.gradle"}, want: z,
			settings: "rootProject.name='p'\next.n = 'z.gradle'\ndef f = { String other = 'x' }\ninclude 'a'\nproject(':a').buildFileName = n\n"},
		{name: "T3_println_arg", settingsFile: "settings.gradle", projects: []string{"a/a.gradle", "a/z.gradle"}, want: z,
			settings: "rootProject.name='p'\next.n = 'z.gradle'\nprintln(n)\nprintln n\ninclude 'a'\nproject(':a').buildFileName = n\n"},
		{name: "T3b_read_call_arg", settingsFile: "settings.gradle", projects: []string{"a/a.gradle", "a/z.gradle"}, want: z,
			settings: "rootProject.name='p'\next.n = 'z.gradle'\nprintln(['x'].contains(n))\ninclude 'a'\nproject(':a').buildFileName = n\n"},
		{name: "T4_gext_top", settingsFile: "settings.gradle", projects: []string{"a/a.gradle", "a/z.gradle"}, want: z,
			settings: "rootProject.name='p'\ngradle.ext.n = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = gradle.ext.n\n"},
	})
}

// L-1: untrusted settings claim the file a decided
// project(':x').buildFileName named, the one name 0.29.316 followed, as a
// failed manifest, so an earlier collection's rows are kept (Gradle 9.9.3
// reads a/a.gradle: WB/r4-Q/fx/oracle1.txt lit_c2). Since round 4 of the
// review of 0.29.315 to 0.29.322 (Q-1), the cycle-2 shape (Spring's
// children loop and an unrelated reassignment; Gradle 9.9.3 reads
// a/a.gradle and b/b.gradle) and a root's dropped name claim nothing: the
// names were this reader's own, which 0.29.316 never gave, and a claim of a
// stale or invented file was carried forever. A default-named file is read
// as 0.29.316 read it (what is read is unchanged).
// WB/fix6/fx/oracle-fx6a.txt.
func TestWB3UntrustedSettingsClaimTheNamedFilesAsFailed(t *testing.T) {
	const reassign = "rootProject.name='p'\ndef n = 'q'\nn = 'r'\n"
	wb2hCheck(t, []wb2hCase{
		{name: "L1_cycle2", settingsFile: "settings.gradle", projects: []string{"a/a.gradle", "b/b.gradle"},
			settings: reassign + "include 'a', 'b'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-"}},
		{name: "L1_literal_named", settingsFile: "settings.gradle", projects: []string{"a/a.gradle", "a/build.gradle"},
			settings: reassign + "include 'a'\nproject(':a').buildFileName = 'a.gradle'\n",
			want:     map[string]string{"a/a.gradle": "FAIL", "a/build.gradle": "com.example:lib:/not_a_project com.example:other:/not_a_project"}},
		{name: "L1_default_named", settingsFile: "settings.gradle", projects: []string{"a/build.gradle"},
			settings: reassign + "include 'a'\nproject(':a').buildFileName = 'build.gradle'\n",
			want:     map[string]string{"a/build.gradle": wb3Read}},
		{name: "L1_root_named", settingsFile: "settings.gradle", projects: []string{"main.gradle", "a/build.gradle"},
			settings: reassign + "rootProject.buildFileName = 'main.gradle'\ninclude 'a'\n",
			want:     map[string]string{"main.gradle": "-", "a/build.gradle": wb3Read}},
		// A default-named file a dropped root name gave is read as 0.29.316
		// read it, versionless (oracle-fx6c.txt: Gradle reads it as the
		// root's script; 0.29.316's answer stands, the operator's decision
		// of 2026-12-10), not claimed as failed.
		{name: "L1_root_default_elsewhere", settingsFile: "settings.gradle", projects: []string{"build.gradle", "b/build.gradle"},
			settings: reassign + "rootProject.buildFileName = 'b/build.gradle'\n",
			want:     map[string]string{"b/build.gradle": "com.example:lib:/value_not_read com.example:other:/value_not_read"}},
		// What must still work: trusted settings read the named files.
		{name: "L1_trusted", settingsFile: "settings.gradle", projects: []string{"a/a.gradle", "b/b.gradle"},
			settings: "rootProject.name='p'\ninclude 'a', 'b'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			want:     map[string]string{"a/a.gradle": wb3Read, "b/b.gradle": wb3Read}},
	})
}

// wb3Answers reads the files rels of a fixture as wb2hAnswers does: "-"
// not claimed, "FAIL" failed, otherwise the rows, sorted.
func wb3Answers(t *testing.T, files map[string]string, rels []string) map[string]string {
	t.Helper()
	root := writeTree(t, files)
	rels = append([]string(nil), rels...)
	sort.Strings(rels)
	w := NewWalk(root, nil)
	defer w.Close()
	got := map[string]string{}
	for _, rel := range rels {
		d := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{DevBuildDeps: true})
		switch {
		case !d.Claimed:
			got[rel] = "-"
		case d.Failure != nil && errors.Is(d.Failure, errGradleNameUntrusted):
			got[rel] = "FAIL"
		case d.Failure != nil:
			got[rel] = "BROKEN: " + d.Failure.Error() // round 4, Q-6, as wb2hAnswers
		default:
			var rows []string
			for _, x := range d.Deps {
				rows = append(rows, x.Name+":"+x.Version+"/"+x.VersionReason)
			}
			sort.Strings(rows)
			got[rel] = strings.Join(rows, " ")
		}
	}
	return got
}

// M-1: hasProperty('p') of the settings answered "there" for any name the
// settings hold, a def local or an ext written under a condition the
// reader does not decide; Gradle's hasProperty sees the settings'
// properties, never a script's local. It now answers "there" only for a
// gradle.properties name, and "not known" for the rest. Gradle 9.9.3
// (WB/r3-M/oracle-m4.txt v04, oracle-m2b.txt c01d, c12b, c12) takes the
// else branch in each; 0.29.321 took the then branch and stored the other
// file's version.
func TestWB3SettingsHasPropertyOfALocalIsNotKnown(t *testing.T) {
	v1 := "plugins { id 'java' }\ndependencies { implementation 'com.example:lib:1.0' }\n"
	v2 := "plugins { id 'java' }\ndependencies { implementation 'com.example:lib:2.0' }\n"
	for _, c := range []struct {
		name  string
		files map[string]string
		want  map[string]string
	}{
		// Gradle reads build.gradle (2.0); 0.29.321 read main.gradle (1.0).
		{"v04_deflocal_rootname", map[string]string{
			"settings.gradle": "def p = 'x'\nif (hasProperty('p')) { rootProject.buildFileName = 'main.gradle' }\n",
			"build.gradle":    v2, "main.gradle": v1},
			map[string]string{"build.gradle": "com.example:lib:2.0/", "main.gradle": "-"}},
		// Gradle reads a/build.gradle (2.0); 0.29.321 read a/x.gradle (1.0).
		{"c01d_def_local_hasproperty_buildfilename", map[string]string{
			"settings.gradle": "include 'a'\ndef p = 'x'\nif (hasProperty('p')) { project(':a').buildFileName = 'x.gradle' }\n",
			"build.gradle":    "", "a/x.gradle": v1, "a/build.gradle": v2},
			map[string]string{"a/build.gradle": "com.example:lib:2.0/", "a/x.gradle": "-"}},
		// Gradle includes b (2.0); 0.29.321 included a and stored 1.0. Both
		// are now withheld (the include is not known).
		{"c12_poisoned_ext_hasproperty", map[string]string{
			"settings.gradle": "if (System.getenv('NOPE_X')) { ext.p = 1 }\nif (hasProperty('p')) { include 'a' } else { include 'b' }\n",
			"build.gradle":    "", "a/build.gradle": v1, "b/build.gradle": v2},
			map[string]string{"a/build.gradle": "com.example:lib:/value_not_read", "b/build.gradle": "com.example:lib:/value_not_read"}},
		// Gradle reads b/b.gradle (2.0); 0.29.321 read a/a.gradle (1.0).
		// Neither is read now (the project set is not known).
		{"c12b_poisoned_ext_childloop", map[string]string{
			"settings.gradle": "if (System.getenv('NOPE_X')) { ext.p = 1 }\nif (hasProperty('p')) { include 'a' } else { include 'b' }\n" +
				"rootProject.children.each { it.buildFileName = \"${it.name}.gradle\" }\n",
			"build.gradle": "", "a/a.gradle": v1, "b/b.gradle": v2},
			map[string]string{"a/a.gradle": "-", "b/b.gradle": "-"}},
		// What must still work: a gradle.properties name is there (Gradle
		// 9.9.3 takes the then branch, review 46, M2).
		{"props_hasproperty", map[string]string{
			"settings.gradle":   "if (hasProperty('p')) { include 'a' } else { include 'b' }\n",
			"gradle.properties": "p=1\n", "build.gradle": "", "a/build.gradle": v1, "b/build.gradle": v2},
			map[string]string{"a/build.gradle": "com.example:lib:1.0/", "b/build.gradle": "com.example:lib:/not_a_project"}},
	} {
		var rels []string
		for rel := range c.want {
			rels = append(rels, rel)
		}
		got := wb3Answers(t, c.files, rels)
		for rel, want := range c.want {
			if got[rel] != want {
				t.Errorf("%s %s: %q; want %q", c.name, rel, got[rel], want)
			}
		}
	}
}
